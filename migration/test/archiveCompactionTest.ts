import { afterEach, describe, expect, it } from 'vitest'
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { MigrationSystem } from '../src/system.ts'

// Online compaction concurrency contract: while a log compaction runs, (1) read transactions opened
// before it keep serving their pinned view from superseded files, (2) brand-new legal archive
// batches commit successfully without waiting for those readers to close, and (3) normal rendering
// and stable-job-number queries stay available the whole time.

const systems: MigrationSystem[] = []
const dirs: string[] = []

afterEach(async () => {
  await Promise.all(systems.splice(0).map(s => s.stop().catch(() => {})))
  await Promise.all(dirs.splice(0).map(d => rm(d, { recursive: true, force: true })))
})

async function makeSystem (): Promise<MigrationSystem> {
  const controlDir = await mkdtemp(join(tmpdir(), 'compact-ctl-'))
  const archiveDir = await mkdtemp(join(tmpdir(), 'compact-arc-'))
  dirs.push(controlDir, archiveDir)
  // Small segment threshold forces several physical segments before compaction.
  const system = new MigrationSystem({
    leaseMs: 900,
    expireInSeconds: 30,
    controlDataDir: controlDir,
    archiveDir,
    archiveMaxSegmentBytes: 240,
    oldWorker: { batchSize: 4, pollIntervalMs: 40, heartbeatMs: 300, renderMs: 15 },
    newWorker: { batchSize: 4, pollIntervalMs: 40, heartbeatMs: 300, renderMs: 15 }
  })
  systems.push(system)
  await system.start()
  return system
}

async function renderAndArchive (system: MigrationSystem, prefix: string, n: number): Promise<string[]> {
  const keys = Array.from({ length: n }, (_, i) => `${prefix}-${i}-${randomUUID()}`)
  for (const k of keys) await system.service.submit({ jobKey: k, payload: { k } })
  await system.broker.waitForDrain()
  await Promise.all(keys.map(k => system.service.waitForResult(k, 15_000)))
  await system.service.archive(`batch-${prefix}`, keys)
  return keys
}

describe('online archive compaction concurrency', () => {
  it('keeps pre-compaction readers correct while new batches commit and rendering continues', async () => {
    const system = await makeSystem()
    const wave1 = await renderAndArchive(system, 'w1', 3)
    const wave2 = await renderAndArchive(system, 'w2', 3)

    const before = system.archive?.liveSegments()
    expect(before?.length ?? 0).toBeGreaterThan(1)

    // Readers opened before compaction pin the old generation, including its superseded segments.
    const readerA = system.service.openArchive()
    const readerB = system.service.openArchive()
    const pinnedBatches = readerA.listBatchIds()
    expect(pinnedBatches.sort()).toEqual(['batch-w1', 'batch-w2'].sort())

    // Run compaction while both readers remain open and rendering of a new wave is in flight.
    const wave3Jobs = Array.from({ length: 3 }, (_, i) => `w3-${i}-${randomUUID()}`)
    for (const k of wave3Jobs) await system.service.submit({ jobKey: k, payload: { k } })

    const compactResult = await system.compactArchive()
    expect(compactResult.retiredSegments.length).toBeGreaterThan(0)
    expect(system.archive?.liveSegments()).toHaveLength(1)

    // Pinned readers still see exactly their opening view and read intact bodies from retired files.
    expect(readerA.listBatchIds()).toEqual(pinnedBatches)
    expect(readerB.listBatchIds()).toEqual(pinnedBatches)
    for (const k of wave1) {
      expect(readerA.read('batch-w1', k).state).toBe('completed')
    }
    for (const k of wave2) {
      expect(readerB.read('batch-w2', k).state).toBe('completed')
    }

    // The in-flight render wave finishes normally and a new batch commits onto the compacted log
    // without waiting for the old readers to close.
    await system.broker.waitForDrain()
    const wave3 = await Promise.all(wave3Jobs.map(k => system.service.waitForResult(k, 15_000)))
    expect(wave3.every(r => r.state === 'completed')).toBe(true)
    const newReceipt = await system.service.archive('batch-w3', wave3Jobs)
    expect(newReceipt.replayed).toBe(false)

    // A fresh reader sees all three batches in commit order through the single compacted segment.
    const readerC = system.service.openArchive()
    expect(readerC.listBatchIds().sort()).toEqual(['batch-w1', 'batch-w2', 'batch-w3'].sort())
    for (const k of wave3Jobs) {
      expect(readerC.read('batch-w3', k).state).toBe('completed')
    }

    // Superseded files remain on disk until the pinned readers close, then are reclaimed.
    expect(await readdir(join((system.archive as { directory: string }).directory, 'obsolete')))
      .toHaveLength(compactResult.retiredSegments.length)
    readerA.close()
    readerB.close()
    await waitUntil(async () =>
      (await readdir(join((system.archive as { directory: string }).directory, 'obsolete'))).length === 0)
    readerC.close()

    // Stable-job-number queries for archived and fresh jobs all still return full results.
    for (const k of [...wave1, ...wave2, ...wave3Jobs]) {
      const r = await system.service.query(k)
      expect(r.state).toBe('completed')
      expect(r.output).not.toBeUndefined()
    }
    expect(system.service.counters.unexpectedErrors).toBe(0)
  })

  it('supports many concurrent read transactions over different generations without blocking writes', async () => {
    const system = await makeSystem()
    const readers: ReturnType<MigrationSystem['service']['openArchive']>[] = []

    for (let wave = 0; wave < 4; wave++) {
      await renderAndArchive(system, `cw${wave}`, 2)
      // Each generation gets its own pinned reader before the next wave/compact changes the view.
      readers.push(system.service.openArchive())
      if (wave >= 1) await system.compactArchive()
    }

    // Every pinned reader still answers from its own immutable generation.
    readers.forEach((tx, i) => {
      const expected = Array.from({ length: i + 1 }, (_, w) => `batch-cw${w}`).sort()
      expect(tx.listBatchIds().sort()).toEqual(expected)
    })

    // Writes never had to wait for all these readers; a final commit still succeeds.
    const last = [`final-${randomUUID()}`]
    for (const k of last) await system.service.submit({ jobKey: k, payload: {} })
    await system.broker.waitForDrain()
    await system.service.waitForResult(last[0], 15_000)
    const receipt = await system.service.archive('batch-final', last)
    expect(receipt.replayed).toBe(false)

    readers.forEach(tx => tx.close())
  })
})

async function waitUntil (condition: () => Promise<boolean>, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await condition()) return
    await new Promise(resolve => setTimeout(resolve, 15))
  }
  throw new Error('waitUntil timed out')
}
