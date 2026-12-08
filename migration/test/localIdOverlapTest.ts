import { afterEach, describe, expect, it } from 'vitest'
import { MigrationSystem } from '../src/system.ts'

// Local identifiers are namespaced per side and derived from the stable job number. Even if two
// databases handed out the same local id, the correlation key everywhere outside one database is
// jobKey, so different logical jobs can never overwrite each other.

const systems: MigrationSystem[] = []
afterEach(async () => {
  await Promise.all(systems.splice(0).map(s => s.stop()))
})

function makeSystem (): MigrationSystem {
  const system = new MigrationSystem({
    leaseMs: 800,
    expireInSeconds: 30,
    oldWorker: { batchSize: 2, pollIntervalMs: 50, heartbeatMs: 250, renderMs: 30 },
    newWorker: { batchSize: 2, pollIntervalMs: 50, heartbeatMs: 250, renderMs: 30 }
  })
  systems.push(system)
  return system
}

describe('cross-database local-id overlap safety', () => {
  it('envelopes on both sides carry distinct local ids for the same logical job', async () => {
    const system = makeSystem()
    await system.start()

    await system.service.submit({ jobKey: 'job-alpha', payload: {} })
    await system.broker.waitForDrain()
    await system.service.waitForResult('job-alpha')

    const oldRows = await system.oldQueue.pglite.query<{ id: string, data: unknown }>(
      `SELECT id, data FROM pgboss.job LIMIT 5`
    )
    const newRows = await system.newQueue.pglite.query<{ id: string, data: unknown }>(
      `SELECT id, data FROM pgboss.job LIMIT 5`
    )

    expect(oldRows.rows).toHaveLength(1)
    expect(newRows.rows).toHaveLength(1)
    expect(oldRows.rows[0].id).not.toBe(newRows.rows[0].id)

    // The stable job number inside the payload is the same; the local ids are not.
    expect((oldRows.rows[0].data as any).jobKey).toBe('job-alpha')
    expect((newRows.rows[0].data as any).jobKey).toBe('job-alpha')
  })

  it('a forced identical local id on both databases never aliases the results', async () => {
    const system = makeSystem()
    await system.start()

    const sharedLocalId = '11111111-1111-5111-8111-111111111111'
    await system.coordinator.acceptJob('job-x')
    await system.coordinator.acceptJob('job-y')

    // Write two DIFFERENT logical jobs, one per database, reusing the exact same local id.
    await system.oldQueue.enqueue({ jobKey: 'job-x', payload: { who: 'x' }, origin: 'old' }, sharedLocalId)
    await system.newQueue.enqueue({ jobKey: 'job-y', payload: { who: 'y' }, origin: 'new' }, sharedLocalId)

    const oldRow = await system.oldQueue.pglite.query<{ id: string }>(
      'SELECT id FROM pgboss.job WHERE id = $1', [sharedLocalId]
    )
    const newRow = await system.newQueue.pglite.query<{ id: string }>(
      'SELECT id FROM pgboss.job WHERE id = $1', [sharedLocalId]
    )
    expect(oldRow.rows).toHaveLength(1)
    expect(newRow.rows).toHaveLength(1)

    // Results are keyed by jobKey and stay attached to the right logical job despite the id clash.
    await system.switchTo('draining')
    const resultX = await system.service.waitForResult('job-x', 10_000)
    const resultY = await system.service.waitForResult('job-y', 10_000)

    expect(resultX.jobKey).toBe('job-x')
    expect(resultY.jobKey).toBe('job-y')
    expect(resultX).not.toMatchObject({ jobKey: 'job-y' })
    expect(resultY).not.toMatchObject({ jobKey: 'job-x' })

    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.results).toBe(2)
  })

  it('re-enqueuing the same logical job reuses its deterministic local id (idempotent)', async () => {
    const system = makeSystem()
    await system.start()
    await system.coordinator.acceptJob('job-z')

    const first = await system.oldQueue.enqueue(
      { jobKey: 'job-z', payload: {}, origin: 'old' },
      '22222222-2222-5222-8222-222222222222'
    )
    const second = await system.oldQueue.enqueue(
      { jobKey: 'job-z', payload: {}, origin: 'old' },
      '22222222-2222-5222-8222-222222222222'
    )

    expect(first.duplicated).toBe(false)
    expect(second.duplicated).toBe(true)

    const rows = await system.oldQueue.pglite.query<{ n: number }>(
      'SELECT count(*)::int AS n FROM pgboss.job'
    )
    expect(rows.rows[0].n).toBe(1)
  })
})
