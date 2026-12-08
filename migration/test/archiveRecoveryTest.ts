import { afterEach, describe, expect, it } from 'vitest'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { MigrationSystem } from '../src/system.ts'
import { ArchiveCrashSimulated, ArchiveStore } from '../src/archiveStore.ts'
import { ServiceError } from '../src/types.ts'

// Crash/restart recovery across the two durable stores together: the persistent coordinator
// (PGlite data directory) and the portable archive directory. A simulated process exit must never
// lose a confirmed batch, must never leave a job with two different archived bodies, and an
// un-acknowledged batch must either be fully visible or absent and replayable to convergence.

const systems: MigrationSystem[] = []
const dirs: string[] = []

afterEach(async () => {
  await Promise.all(systems.splice(0).map(s => s.stop().catch(() => {})))
  await Promise.all(dirs.splice(0).map(d => rm(d, { recursive: true, force: true })))
})

interface Paths {
  controlDir: string
  archiveDir: string
}

async function makePaths (): Promise<Paths> {
  const controlDir = await mkdtemp(join(tmpdir(), 'recover-control-'))
  const archiveDir = await mkdtemp(join(tmpdir(), 'recover-archive-'))
  dirs.push(controlDir, archiveDir)
  return { controlDir, archiveDir }
}

async function startSystem (paths: Paths, faults?: { tearNextAppend?: boolean, crashBeforeManifest?: boolean }): Promise<MigrationSystem> {
  const system = new MigrationSystem({
    leaseMs: 900,
    expireInSeconds: 30,
    controlDataDir: paths.controlDir,
    archiveDir: paths.archiveDir,
    archiveFaults: faults,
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

describe('archive crash recovery', () => {
  it('reopens both durable stores and keeps every confirmed batch and its results', async () => {
    const paths = await makePaths()
    const sys1 = await startSystem(paths)
    const keys = [`keep-${randomUUID()}`, `keep2-${randomUUID()}`]
    await completeJobs(sys1, keys)
    const receipt = await sys1.service.archive('durable-1', keys)
    expect(receipt.replayed).toBe(false)

    // Capture the full results before the simulated process exit.
    const before = await Promise.all(keys.map(k => sys1.service.query(k)))
    await sys1.stop()

    // Brand new process: reopen the same persistent coordinator and the same archive directory.
    const sys2 = await startSystem(paths)
    const batches = await sys2.service.listArchiveBatches()
    expect(batches).toEqual(['durable-1'])
    expect(await sys2.service.getArchiveBatchMembers('durable-1')).toEqual(keys)

    // Bodies were already released in the coordinator; queries still return the identical results.
    const after = await Promise.all(keys.map(k => sys2.service.query(k)))
    expect(after).toEqual(before)
    after.forEach(r => {
      expect(r.state).toBe('completed')
      expect(r.output).not.toBeUndefined()
    })

    const tx = sys2.service.openArchive()
    expect(tx.listBatchIds()).toEqual(['durable-1'])
    expect(tx.readBatch('durable-1').map(m => m.jobKey)).toEqual(keys)
    tx.close()
  })

  it('a torn final write-unit leaves no half batch and the replay converges', async () => {
    const paths = await makePaths()
    const sys1 = await startSystem(paths)
    const safeKeys = [`safe-${randomUUID()}`]
    const tornKeys = [`torn-${randomUUID()}`]
    await completeJobs(sys1, [...safeKeys, ...tornKeys])
    await sys1.service.archive('confirmed-batch', safeKeys)

    // Arm the one-shot filesystem fault for the next archive frame, then kill the process.
    if (!sys1.archive) throw new Error('archive missing')
    sys1.archive.faults.tearNextAppend = true
    await expect(sys1.service.archive('maybe-torn', tornKeys))
      .rejects.toBeInstanceOf(ArchiveCrashSimulated)
    await sys1.stop()

    const sys2 = await startSystem(paths)
    // The confirmed batch survived; the un-acknowledged batch has no record at all.
    expect(await sys2.service.listArchiveBatches()).toEqual(['confirmed-batch'])
    expect(await sys2.coordinator.getArchiveBatchMembers('maybe-torn')).toBeNull()

    // The job whose frame was torn is still fully queryable (its body was never released because the
    // coordinator transaction rolled back).
    const tornResult = await sys2.service.query(tornKeys[0])
    expect(tornResult.state).toBe('completed')
    expect(tornResult.output).not.toBeNull()

    // Re-send the same batch id + set: it now commits exactly once and converges.
    const replay = await sys2.service.archive('maybe-torn', tornKeys)
    expect(replay.replayed).toBe(false)
    const again = await sys2.service.archive('maybe-torn', tornKeys)
    expect(again.replayed).toBe(true)
    expect(again.seq).toBe(replay.seq)

    const tx = sys2.service.openArchive()
    expect(tx.listBatchIds().sort()).toEqual(['confirmed-batch', 'maybe-torn'].sort())
    expect(tx.read('maybe-torn', tornKeys[0]).output).toEqual(tornResult.output)
    tx.close()
  })

  it('a frame durable before its manifest commit is treated as uncommitted and replays cleanly', async () => {
    const paths = await makePaths()
    const sys1 = await startSystem(paths)
    const keys = [`orphan-${randomUUID()}`]
    await completeJobs(sys1, keys)
    if (!sys1.archive) throw new Error('archive missing')
    sys1.archive.faults.crashBeforeManifest = true

    await expect(sys1.service.archive('pending-manifest', keys))
      .rejects.toBeInstanceOf(ArchiveCrashSimulated)
    await sys1.stop()

    const sys2 = await startSystem(paths)
    expect(await sys2.service.listArchiveBatches()).toEqual([])
    // No body was released: the coordinator only mutates after the archive frame is durably tracked.
    const result = await sys2.service.query(keys[0])
    expect(result.state).toBe('completed')
    expect(result.output).not.toBeNull()

    const receipt = await sys2.service.archive('pending-manifest', keys)
    expect(receipt.replayed).toBe(false)
    const tx = sys2.service.openArchive()
    expect(tx.listBatchIds()).toEqual(['pending-manifest'])
    tx.close()
  })

  it('never produces two different bodies for one job across recovery and shared batches', async () => {
    const paths = await makePaths()
    const sys1 = await startSystem(paths)
    const shared = `shared-${randomUUID()}`
    const other = `other-${randomUUID()}`
    await completeJobs(sys1, [shared, other])
    await sys1.service.archive('first', [shared, other])
    const originalBody = (await sys1.service.query(shared)).output
    await sys1.stop()

    const sys2 = await startSystem(paths)
    // A later batch referencing the same job must point at the single owning body, not store a new one.
    const extra = `extra-${randomUUID()}`
    await completeJobs(sys2, [extra])
    await sys2.service.archive('second', [shared, extra])

    const tx = sys2.service.openArchive()
    expect(tx.read('first', shared).output).toEqual(originalBody)
    expect(tx.read('second', shared).output).toEqual(originalBody)
    tx.close()

    // Exactly one owner row for the shared job survives restart + re-archival.
    const owners = await sys2.controlDb.query<{ owner_batch: string }>(
      'SELECT owner_batch FROM migration_archive_job WHERE job_key = $1',
      [shared]
    )
    expect(owners.rows).toEqual([{ owner_batch: 'first' }])

    // And the service query returns the same single body every time.
    expect((await sys2.service.query(shared)).output).toEqual(originalBody)
  })

  it('reopens and recovers even when the manifest itself is reopened after compaction', async () => {
    const paths = await makePaths()
    const sys1 = await startSystem(paths, {})
    const keys = Array.from({ length: 3 }, (_, i) => `compact-${i}-${randomUUID()}`)
    await completeJobs(sys1, keys)
    await sys1.service.archive('pre-compact', keys)
    await sys1.compactArchive()
    const expected = sys1.service.openArchive().readBatch('pre-compact')
    await sys1.stop()

    const sys2 = await startSystem(paths)
    const tx = sys2.service.openArchive()
    expect(tx.listBatchIds()).toEqual(['pre-compact'])
    expect(tx.readBatch('pre-compact')).toEqual(expected)
    tx.close()
    // New batches still commit onto the compacted log after restart.
    const more = [`after-${randomUUID()}`]
    await completeJobs(sys2, more)
    const r = await sys2.service.archive('post-compact', more)
    expect(r.replayed).toBe(false)
  })

  it('flags a corrupted committed segment instead of silently returning a wrong render result', async () => {
    const paths = await makePaths()
    const sys1 = await startSystem(paths)
    const keys = [`corrupt-${randomUUID()}`]
    await completeJobs(sys1, keys)
    await sys1.service.archive('corrupt-batch', keys)
    const archiveDir = paths.archiveDir
    await sys1.stop()

    // Flip a byte inside a committed frame body on disk (simulating storage damage).
    const segDir = join(archiveDir, 'segments')
    const { readdir } = await import('node:fs/promises')
    const seg = (await readdir(segDir))[0]
    const segPath = join(segDir, seg)
    const bytes = await readFile(segPath)
    bytes[HEADER_OFFSET] = bytes[HEADER_OFFSET] ^ 0x01
    await writeFile(segPath, bytes)

    // The archive refuses to present unverifiable data; the error is classified, not a wrong body.
    await expect(ArchiveStore.open(archiveDir))
      .rejects.toBeInstanceOf(ServiceError)
    await expect(ArchiveStore.open(archiveDir))
      .rejects.toMatchObject({ code: 'archive-corrupt' })
  })
})

// First body byte sits just past the 8-byte frame header.
const HEADER_OFFSET = 8
