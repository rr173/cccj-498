import { afterEach, describe, expect, it } from 'vitest'
import { randomUUID } from 'node:crypto'
import { MigrationSystem } from '../src/system.ts'

const systems: MigrationSystem[] = []

afterEach(async () => {
  await Promise.all(systems.splice(0).map(s => s.stop()))
})

function makeSystem (): MigrationSystem {
  const system = new MigrationSystem({
    leaseMs: 800,
    expireInSeconds: 30,
    oldWorker: { batchSize: 4, pollIntervalMs: 60, heartbeatMs: 300, renderMs: 50 },
    newWorker: { batchSize: 4, pollIntervalMs: 60, heartbeatMs: 300, renderMs: 50 }
  })
  systems.push(system)
  return system
}

describe('smoke: end-to-end happy path', () => {
  it('dual-writes, claims on OLD, completes exactly once and is queryable by jobKey', async () => {
    const system = makeSystem()
    await system.start()

    const jobKey = `job-${randomUUID()}`
    await system.service.submit({ jobKey, payload: { frame: 1 } })
    await system.broker.waitForDrain()

    const result = await system.service.waitForResult(jobKey, 10_000)
    expect(result.state).toBe('completed')
    expect(result.side).toBe('old')
    expect(result.epoch).toBe(1)
    expect(result.output).toMatchObject({ renderedBy: expect.any(String) })

    // Both queues received their own local copy with distinct local ids.
    expect(system.ingress.stats.oldEnqueued).toBe(1)
    expect(system.ingress.stats.newEnqueued).toBe(1)
  })

  it('tolerates broker redelivery without duplicating envelopes', async () => {
    const system = makeSystem()
    await system.start()

    const jobKey = `job-${randomUUID()}`
    // Same logical job delivered twice (at-least-once broker semantics).
    await system.service.submit({ jobKey, payload: { frame: 2 } })
    await system.service.submit({ jobKey, payload: { frame: 2 } })
    await system.broker.waitForDrain()

    const result = await system.service.waitForResult(jobKey, 10_000)
    expect(result.state).toBe('completed')
    expect(system.ingress.stats.accepted + system.ingress.stats.replays).toBeGreaterThanOrEqual(1)
    expect(system.ingress.stats.oldEnqueued).toBe(1)
    expect(system.ingress.stats.newEnqueued).toBe(1)

    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.jobs).toBe(1)
    expect(snapshot.results).toBe(1)
  })
})
