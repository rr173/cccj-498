import { afterEach, describe, expect, it } from 'vitest'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { MigrationSystem } from '../src/system.ts'
import type { JobResult } from '../src/types.ts'

// End-to-end archiving over the real coordinator (persistent PGlite) + portable archive directory.
// These tests exercise the full admission/idempotency contract and the "body released, query
// unchanged" guarantee, including results whose output was originally JSON null.

const systems: MigrationSystem[] = []
const dirs: string[] = []

afterEach(async () => {
  await Promise.all(systems.splice(0).map(s => s.stop()))
  await Promise.all(dirs.splice(0).map(d => rm(d, { recursive: true, force: true })))
})

async function makeSystem (): Promise<MigrationSystem> {
  const archiveDir = await mkdtemp(join(tmpdir(), 'sys-archive-'))
  const controlDir = await mkdtemp(join(tmpdir(), 'sys-control-'))
  dirs.push(archiveDir, controlDir)
  const system = new MigrationSystem({
    leaseMs: 900,
    expireInSeconds: 30,
    controlDataDir: controlDir,
    archiveDir,
    oldWorker: { batchSize: 4, pollIntervalMs: 50, heartbeatMs: 300, renderMs: 20 },
    newWorker: { batchSize: 4, pollIntervalMs: 50, heartbeatMs: 300, renderMs: 20 }
  })
  systems.push(system)
  await system.start()
  return system
}

async function completeJobs (system: MigrationSystem, keys: string[]): Promise<void> {
  for (const jobKey of keys) {
    await system.service.submit({ jobKey, payload: { jobKey } })
  }
  await system.broker.waitForDrain()
  await Promise.all(keys.map(k => system.service.waitForResult(k, 15_000)))
}

describe('archive batch admission', () => {
  it('accepts a batch only when every job is completed', async () => {
    const system = await makeSystem()
    const done = [`done-${randomUUID()}`, `done2-${randomUUID()}`]
    await completeJobs(system, done)

    const receipt = await system.service.archive('batch-A', done)
    expect(receipt.batchId).toBe('batch-A')
    expect(receipt.memberCount).toBe(2)
    expect(receipt.jobKeys.sort()).toEqual([...done].sort())
    expect(receipt.replayed).toBe(false)

    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.archiveBatches).toBe(1)
    expect(snapshot.archivedJobs).toBe(2)
  })

  it('rejects the whole batch when one job is unknown', async () => {
    const system = await makeSystem()
    const done = [`done-${randomUUID()}`]
    await completeJobs(system, done)

    await expect(system.service.archive('batch-B', [...done, `ghost-${randomUUID()}`]))
      .rejects.toMatchObject({ code: 'unknown-job' })

    // Nothing was archived: the known job's body is still in the coordinator database.
    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.archiveBatches).toBe(0)
    expect(snapshot.archivedJobs).toBe(0)
    const result = await system.service.query(done[0])
    expect(result.state).toBe('completed')
    expect(result.output).not.toBeNull()
  })

  it('rejects the whole batch when one job is not yet completed', async () => {
    const system = await makeSystem()
    const done = [`done-${randomUUID()}`]
    await completeJobs(system, done)
    const pending = `pending-${randomUUID()}`
    await system.service.submit({ jobKey: pending, payload: {} })
    await system.broker.waitForDrain() // accepted into a queue, but deliberately not awaited to completion

    await expect(system.service.archive('batch-C', [done[0], pending]))
      .rejects.toMatchObject({ code: 'job-not-completed' })

    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.archiveBatches).toBe(0)
    expect(snapshot.archivedJobs).toBe(0)

    // The pending job can still finish and the later identical archive succeeds (convergence).
    await system.service.waitForResult(pending, 15_000)
    const receipt = await system.service.archive('batch-C', [done[0], pending])
    expect(receipt.replayed).toBe(false)
    expect(receipt.memberCount).toBe(2)
  })
})

describe('archive idempotency and conflicts', () => {
  it('re-sending the same batch id with the same set returns the original result', async () => {
    const system = await makeSystem()
    const keys = [`k-${randomUUID()}`, `k2-${randomUUID()}`]
    await completeJobs(system, keys)

    const first = await system.service.archive('idem-1', keys)
    const second = await system.service.archive('idem-1', [...keys].reverse())
    expect(second.replayed).toBe(true)
    expect(second.seq).toBe(first.seq)
    expect(second.segment).toBe(first.segment)
    expect(second.memberCount).toBe(first.memberCount)

    const batches = await system.service.listArchiveBatches()
    expect(batches).toEqual(['idem-1'])
  })

  it('rejects the same batch id with a different member set', async () => {
    const system = await makeSystem()
    const a = `a-${randomUUID()}`
    const b = `b-${randomUUID()}`
    await completeJobs(system, [a, b])

    await system.service.archive('conflict-1', [a])
    await expect(system.service.archive('conflict-1', [a, b]))
      .rejects.toMatchObject({ code: 'archive-conflict' })
    await expect(system.service.archive('conflict-1', [b]))
      .rejects.toMatchObject({ code: 'archive-conflict' })

    // The original batch is untouched and still lists exactly its first member set.
    expect(await system.service.getArchiveBatchMembers('conflict-1')).toEqual([a])
  })
})

describe('archived body release and transparent query', () => {
  it('releases output in the coordinator but keeps querying the identical full result', async () => {
    const system = await makeSystem()
    const key = `release-${randomUUID()}`
    await completeJobs(system, [key])
    const before = await system.service.query(key)
    expect(before.state).toBe('completed')
    const originalOutput = before.output

    await system.service.archive('rel-1', [key])

    // The coordinator row no longer stores the body, but retains identity and metadata.
    const raw = await system.controlDb.query<{ output: unknown, archived: boolean, owner_batch: string | null }>(
      'SELECT output, archived, owner_batch FROM migration_results WHERE job_key = $1',
      [key]
    )
    expect(raw.rows[0].output).toBeNull()
    expect(raw.rows[0].archived).toBe(true)
    expect(raw.rows[0].owner_batch).toBe('rel-1')

    // The customer-facing stable-job-number query returns the identical complete result.
    const after = await system.service.query(key)
    expect(after).toEqual(before)
    expect(after.output).toEqual(originalOutput)
    expect(after.state).toBe('completed')
    expect(after.completedAt).toBe(before.completedAt)
    expect(after.side).toBe(before.side)
    expect(after.epoch).toBe(before.epoch)
  })

  it('preserves an output that was originally null', async () => {
    const system = await makeSystem()
    const key = `nullout-${randomUUID()}`
    // Drive the job, then overwrite its stored output with genuine JSON null before archiving.
    await completeJobs(system, [key])
    await system.controlDb.query(
      'UPDATE migration_results SET output = $2 WHERE job_key = $1',
      [key, JSON.stringify(null)]
    )

    await system.service.archive('null-1', [key])
    const released = await system.controlDb.query<{ output: unknown, archived: boolean }>(
      'SELECT output, archived FROM migration_results WHERE job_key = $1',
      [key]
    )
    expect(released.rows[0].archived).toBe(true)
    expect(released.rows[0].output).toBeNull() // indistinguishable at the SQL layer

    // The archive marker + frame restore the semantic null rather than treating it as missing.
    const queried = await system.service.query(key)
    expect(queried.state).toBe('completed')
    expect(queried.output).toBeNull()
  })

  it('shares one archived body across batches that contain the same job', async () => {
    const system = await makeSystem()
    const shared = `shared-${randomUUID()}`
    const onlyA = `only-a-${randomUUID()}`
    const onlyB = `only-b-${randomUUID()}`
    await completeJobs(system, [shared, onlyA, onlyB])

    await system.service.archive('share-A', [shared, onlyA])
    const second = await system.service.archive('share-B', [shared, onlyB])
    expect(second.replayed).toBe(false)

    // Both batches list the shared job as a member and resolve it to the same single body.
    const tx = system.service.openArchive()
    expect(tx.listMembers('share-A').sort()).toEqual([shared, onlyA].sort())
    expect(tx.listMembers('share-B').sort()).toEqual([shared, onlyB].sort())
    const fromA: JobResult = tx.read('share-A', shared)
    const fromB: JobResult = tx.read('share-B', shared)
    expect(fromB).toEqual(fromA)
    tx.close()

    // The shared job was indexed once, against its owning batch only.
    const owners = await system.controlDb.query<{ owner_batch: string }>(
      'SELECT owner_batch FROM migration_archive_job WHERE job_key = $1',
      [shared]
    )
    expect(owners.rows).toHaveLength(1)
    expect(owners.rows[0].owner_batch).toBe('share-A')

    // Querying through the service still works for every member of either batch.
    for (const k of [shared, onlyA, onlyB]) {
      const r = await system.service.query(k)
      expect(r.state).toBe('completed')
      expect(r.output).not.toBeUndefined()
    }
  })

  it('reads the archive offline from its directory alone', async () => {
    const system = await makeSystem()
    const archiveDir = (system.archive as { directory: string }).directory
    const keys = [`off-${randomUUID()}`, `off2-${randomUUID()}`]
    await completeJobs(system, keys)
    await system.service.archive('offline-1', keys)

    const txLive = system.service.openArchive()
    const expected = txLive.readBatch('offline-1')
    txLive.close()
    await system.stop()

    // Reopen with only the filesystem; no PGlite, no broker, no render service.
    const { ArchiveStore } = await import('../src/archiveStore.ts')
    const offline = await ArchiveStore.open(archiveDir)
    const tx = offline.openReadTransaction()
    expect(tx.listBatchIds()).toEqual(['offline-1'])
    expect(tx.listMembers('offline-1').sort()).toEqual([...keys].sort())
    expect(tx.readBatch('offline-1')).toEqual(expected)
    tx.close()
    await offline.close()
  })
})

describe('archive and live serving together', () => {
  it('normal rendering and result queries stay available while batches commit', async () => {
    const system = await makeSystem()
    const firstWave = Array.from({ length: 4 }, (_, i) => `wave1-${i}-${randomUUID()}`)
    await completeJobs(system, firstWave)
    await system.service.archive('live-1', firstWave)

    // New work submitted after archiving still flows through broker, queues and workers normally.
    const secondWave = Array.from({ length: 4 }, (_, i) => `wave2-${i}-${randomUUID()}`)
    for (const k of secondWave) {
      await system.service.submit({ jobKey: k, payload: { k } })
    }
    const results: JobResult[] = []
    for (const k of secondWave) {
      results.push(await system.service.waitForResult(k, 15_000))
    }
    expect(results.every(r => r.state === 'completed')).toBe(true)

    // Archived jobs remain queryable with full bodies while the new wave completes around them.
    for (const k of firstWave) {
      const r = await system.service.query(k)
      expect(r.state).toBe('completed')
      expect(r.output).not.toBeNull()
    }
    expect(system.service.counters.unexpectedErrors).toBe(0)
  })

  it('the manifest on disk names every committed batch with its member set', async () => {
    const system = await makeSystem()
    const keys = [`m-${randomUUID()}`, `m2-${randomUUID()}`]
    await completeJobs(system, keys)
    await system.service.archive('manifest-1', keys)

    const archiveDir = (system.archive as { directory: string }).directory
    const manifest = JSON.parse(await readFile(join(archiveDir, 'MANIFEST.json'), 'utf8'))
    expect(manifest.batches['manifest-1'].jobKeys.sort()).toEqual([...keys].sort())
    expect(manifest.owners[keys[0]]).toBe('manifest-1')
    expect(manifest.owners[keys[1]]).toBe('manifest-1')
  })
})
