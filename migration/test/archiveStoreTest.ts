import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ArchiveCrashSimulated, ArchiveStore } from '../src/archiveStore.ts'
import { ServiceError } from '../src/types.ts'
import type { ArchiveFrameMember, JobResult } from '../src/types.ts'

// ArchiveStore contract tests. The store is pure local-filesystem: every scenario here runs with no
// database and no render service, and the "offline" suites prove a copied directory reads on its own.

function result (jobKey: string, output: unknown, completedAt = 1000): JobResult {
  return { jobKey, state: 'completed', side: 'old', epoch: 1, output, completedAt }
}

function inline (jobKey: string, output: unknown): ArchiveFrameMember {
  return { jobKey, result: result(jobKey, output) }
}

async function waitFor (condition: () => Promise<boolean>, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await condition()) return
    await new Promise(resolve => setTimeout(resolve, 10))
  }
  throw new Error('waitFor timed out')
}

describe('ArchiveStore frame log', () => {
  let dir: string
  let store: ArchiveStore

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'archive-'))
    store = await ArchiveStore.open(dir)
  })

  afterEach(async () => {
    await store.close().catch(() => {})
    await rm(dir, { recursive: true, force: true })
  })

  it('commits a batch and reads it back through a read transaction', async () => {
    const receipt = await store.submitBatch('batch-1', [
      inline('job-a', { frame: 1 }),
      inline('job-b', null),
      inline('job-c', { nested: { x: [1, 2, 3] } })
    ])
    expect(receipt.batchId).toBe('batch-1')
    expect(receipt.memberCount).toBe(3)
    expect(receipt.seq).toBe(1)
    expect(receipt.replayed).toBe(false)

    const tx = store.openReadTransaction()
    expect(tx.generation).toBe(2)
    expect(tx.listBatchIds()).toEqual(['batch-1'])
    expect(tx.listMembers('batch-1')).toEqual(['job-a', 'job-b', 'job-c'])

    const members = tx.readBatch('batch-1')
    expect(members.map(m => m.jobKey)).toEqual(['job-a', 'job-b', 'job-c'])
    expect(members[0].result.output).toEqual({ frame: 1 })
    // An output that is genuinely null must round-trip as null, not undefined.
    expect(members[1].result.output).toBeNull()
    expect(tx.read('batch-1', 'job-c').output).toEqual({ nested: { x: [1, 2, 3] } })
    tx.close()
  })

  it('re-sending the same batch id and member set returns the original receipt (idempotent)', async () => {
    const first = await store.submitBatch('batch-1', [inline('job-a', { v: 1 })])
    const second = await store.submitBatch('batch-1', [inline('job-a', { v: 1 })])

    expect(second.replayed).toBe(true)
    expect(second.seq).toBe(first.seq)
    expect(second.segment).toBe(first.segment)
    expect(second.memberCount).toBe(1)

    const tx = store.openReadTransaction()
    expect(tx.listBatchIds()).toEqual(['batch-1'])
    tx.close()
  })

  it('rejects the same batch id with a different member set and writes nothing', async () => {
    await store.submitBatch('batch-1', [inline('job-a', {})])
    await expect(store.submitBatch('batch-1', [inline('job-a', {}), inline('job-b', {})]))
      .rejects.toMatchObject({ code: 'archive-conflict' })
    await expect(store.submitBatch('batch-1', [inline('job-z', {})]))
      .rejects.toMatchObject({ code: 'archive-conflict' })

    const tx = store.openReadTransaction()
    expect(tx.listBatchIds()).toEqual(['batch-1'])
    expect(tx.listMembers('batch-1')).toEqual(['job-a'])
    tx.close()
  })

  it('rejects invalid requests', async () => {
    await expect(store.submitBatch('', [inline('a', {})]))
      .rejects.toMatchObject({ code: 'invalid-archive-request' })
    await expect(store.submitBatch('b', []))
      .rejects.toMatchObject({ code: 'invalid-archive-request' })
    await expect(store.submitBatch('b', [inline('a', {}), inline('a', {})]))
      .rejects.toMatchObject({ code: 'invalid-archive-request' })
  })

  it('stores a shared job as a ref so both batches resolve to the single owner body', async () => {
    await store.submitBatch('batch-1', [
      inline('job-shared', { only: 'body' }),
      inline('job-a', {})
    ])
    // The second batch references the owner batch for the shared job instead of inlining it.
    const receipt2 = await store.submitBatch('batch-2', [
      { jobKey: 'job-shared', ref: 'batch-1' },
      inline('job-b', {})
    ])
    expect(receipt2.replayed).toBe(false)

    const tx = store.openReadTransaction()
    expect(tx.listBatchIds()).toEqual(['batch-1', 'batch-2'])
    expect(tx.read('batch-1', 'job-shared').output).toEqual({ only: 'body' })
    // The ref resolves transparently to the same archived body.
    expect(tx.read('batch-2', 'job-shared').output).toEqual({ only: 'body' })
    expect(tx.read('batch-2', 'job-shared')).toEqual(tx.read('batch-1', 'job-shared'))
    expect(tx.listMembers('batch-2')).toEqual(['job-shared', 'job-b'])
    tx.close()
  })

  it('refuses a ref that does not name the recorded owning batch', async () => {
    await store.submitBatch('batch-1', [inline('job-a', {})])
    await expect(store.submitBatch('batch-2', [{ jobKey: 'job-a', ref: 'batch-9' }]))
      .rejects.toMatchObject({ code: 'archive-corrupt' })
  })

  it('orders batches by commit sequence and keeps multiple segments addressable', async () => {
    const small = await ArchiveStore.open(join(dir, 'roll'), { maxSegmentBytes: 200 })
    const r1 = await small.submitBatch('b1', [inline('j1', { a: 1 })])
    const r2 = await small.submitBatch('b2', [inline('j2', { b: 2 })])
    const r3 = await small.submitBatch('b3', [inline('j3', { c: 3 })])
    expect(new Set([r1.segment, r2.segment, r3.segment]).size).toBeGreaterThan(1)

    const tx = small.openReadTransaction()
    expect(tx.listBatchIds()).toEqual(['b1', 'b2', 'b3'])
    expect(tx.read('b3', 'j3').output).toEqual({ c: 3 })
    expect(tx.read('b1', 'j1').output).toEqual({ a: 1 })
    tx.close()
    await small.close()
  })
})

describe('ArchiveStore read transactions', () => {
  let dir: string
  let store: ArchiveStore

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'archive-'))
    store = await ArchiveStore.open(dir)
    await store.submitBatch('b1', [inline('j1', { v: 1 })])
  })

  afterEach(async () => {
    await store.close().catch(() => {})
    await rm(dir, { recursive: true, force: true })
  })

  it('each transaction pins the view it opened and never sees later commits', async () => {
    const first = store.openReadTransaction()
    expect(first.generation).toBe(2)
    expect(first.listBatchIds()).toEqual(['b1'])

    await store.submitBatch('b2', [inline('j2', { v: 2 })])
    await store.submitBatch('b3', [inline('j3', { v: 3 })])

    // The old transaction still sees exactly its opening snapshot.
    expect(first.listBatchIds()).toEqual(['b1'])
    expect(() => first.listMembers('b2')).toThrow(ServiceError)

    const second = store.openReadTransaction()
    expect(second.listBatchIds()).toEqual(['b1', 'b2', 'b3'])
    expect(second.read('b3', 'j3').output).toEqual({ v: 3 })

    first.close()
    second.close()
  })

  it('supports many concurrent readers while commits continue', async () => {
    const readers = Array.from({ length: 8 }, () => store.openReadTransaction())
    for (let i = 0; i < 5; i++) {
      await store.submitBatch(`concurrent-${i}`, [inline(`cj-${i}`, { i })])
    }
    for (const tx of readers) {
      expect(tx.listBatchIds()).toEqual(['b1'])
    }
    const fresh = store.openReadTransaction()
    expect(fresh.listBatchIds()).toHaveLength(6)
    readers.forEach(tx => tx.close())
    fresh.close()
  })

  it('never exposes a half batch: reads throw classified errors on unknown keys', async () => {
    const tx = store.openReadTransaction()
    expect(() => tx.read('b1', 'missing')).toThrow(ServiceError)
    expect(() => tx.read('nope', 'j1')).toThrow(ServiceError)
    tx.close()
    expect(() => tx.read('b1', 'j1')).toThrow(ServiceError)
  })
})

describe('ArchiveStore offline portability', () => {
  it('reopens a closed directory with no service/database and reads every batch', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'archive-offline-'))
    const first = await ArchiveStore.open(dir)
    await first.submitBatch('offline-1', [
      inline('k1', { hello: 'world' }),
      inline('k2', null)
    ])
    await first.submitBatch('offline-2', [{ jobKey: 'k1', ref: 'offline-1' }, inline('k3', { z: 9 })])
    await first.close()

    // Simulate carrying the directory to another machine/process: brand new handle, nothing else.
    const reopened = await ArchiveStore.open(dir)
    const tx = reopened.openReadTransaction()
    expect(tx.listBatchIds()).toEqual(['offline-1', 'offline-2'])
    expect(tx.listMembers('offline-1')).toEqual(['k1', 'k2'])
    expect(tx.listMembers('offline-2')).toEqual(['k1', 'k3'])
    expect(tx.read('offline-1', 'k1').output).toEqual({ hello: 'world' })
    expect(tx.read('offline-1', 'k2').output).toBeNull()
    expect(tx.read('offline-2', 'k1').output).toEqual({ hello: 'world' })
    expect(tx.read('offline-2', 'k3').output).toEqual({ z: 9 })
    tx.close()
    await reopened.close()
    await rm(dir, { recursive: true, force: true })
  })

  it('reads from a byte-copied directory with no original handle open', async () => {
    const source = await mkdtemp(join(tmpdir(), 'archive-src-'))
    const target = await mkdtemp(join(tmpdir(), 'archive-dst-'))
    const store = await ArchiveStore.open(source)
    await store.submitBatch('portable', [inline('p1', { copy: true })])
    await store.close()

    // Copy only the portable files; no sockets, locks or live handles.
    const manifest = await readFile(join(source, 'MANIFEST.json'))
    await writeFile(join(target, 'MANIFEST.json'), manifest)
    const segDir = join(target, 'segments')
    await rm(segDir, { recursive: true, force: true })
    const { mkdir } = await import('node:fs/promises')
    await mkdir(segDir)
    for (const name of await readdir(join(source, 'segments'))) {
      await writeFile(join(segDir, name), await readFile(join(source, 'segments', name)))
    }

    const copy = await ArchiveStore.open(target)
    const tx = copy.openReadTransaction()
    expect(tx.read('portable', 'p1').output).toEqual({ copy: true })
    tx.close()
    await copy.close()
    await rm(source, { recursive: true, force: true })
    await rm(target, { recursive: true, force: true })
  })
})

describe('ArchiveStore online compaction', () => {
  let dir: string

  afterEach(async () => {
    await rm(dir, { recursive: true, force: true })
  })

  it('rewrites frames into one segment while pinned readers keep the old view', async () => {
    dir = await mkdtemp(join(tmpdir(), 'archive-compact-'))
    const store = await ArchiveStore.open(dir, { maxSegmentBytes: 220 })
    await store.submitBatch('c1', [inline('a', { 1: 'x'.repeat(40) })])
    await store.submitBatch('c2', [inline('b', { 2: 'y'.repeat(40) })])
    await store.submitBatch('c3', [inline('c', { 3: 'z'.repeat(40) })])
    const before = store.liveSegments()
    expect(before.length).toBeGreaterThan(1)

    const oldReader = store.openReadTransaction()
    expect(oldReader.listBatchIds()).toEqual(['c1', 'c2', 'c3'])

    const result = await store.compact()
    expect(result.retiredSegments.sort()).toEqual(before.sort())
    expect(store.liveSegments()).toHaveLength(1)

    // Old reader still resolves every frame through the retired-but-pinned files.
    expect(oldReader.read('c1', 'a').output).toEqual({ 1: expect.any(String) })
    expect(oldReader.read('c3', 'c').output).toEqual({ 3: expect.any(String) })

    const newReader = store.openReadTransaction()
    expect(newReader.listBatchIds()).toEqual(['c1', 'c2', 'c3'])
    expect(newReader.read('c2', 'b').output).toEqual({ 2: expect.any(String) })

    // Only after the old reader closes can the superseded files be reclaimed. The unlink itself is
    // asynchronous, so poll for the physical release rather than assuming one timer tick suffices.
    const obsoleteBefore = await readdir(join(dir, 'obsolete'))
    expect(obsoleteBefore).toHaveLength(result.retiredSegments.length)
    oldReader.close()
    await waitFor(async () => (await readdir(join(dir, 'obsolete'))).length === 0)
    expect(await readdir(join(dir, 'obsolete'))).toHaveLength(0)
    newReader.close()
    await store.close()
  })

  it('accepts new commits during and after compaction, and serving reads stay correct', async () => {
    dir = await mkdtemp(join(tmpdir(), 'archive-compact2-'))
    const store = await ArchiveStore.open(dir, { maxSegmentBytes: 220 })
    await store.submitBatch('c1', [inline('a', {})])
    await store.submitBatch('c2', [inline('b', {})])

    await store.compact()
    const after = await store.submitBatch('c3', [inline('c', { after: true })])
    expect(after.replayed).toBe(false)

    const tx = store.openReadTransaction()
    expect(tx.listBatchIds()).toEqual(['c1', 'c2', 'c3'])
    expect(tx.read('c3', 'c').output).toEqual({ after: true })
    // Reopening after compaction must reconcile the single live segment cleanly.
    tx.close()
    await store.close()

    const reopened = await ArchiveStore.open(dir)
    const tx2 = reopened.openReadTransaction()
    expect(tx2.listBatchIds()).toEqual(['c1', 'c2', 'c3'])
    expect(tx2.read('c3', 'c').output).toEqual({ after: true })
    tx2.close()
    await reopened.close()
  })
})

describe('ArchiveStore crash recovery', () => {
  let dir: string

  afterEach(async () => {
    await rm(dir, { recursive: true, force: true })
  })

  it('truncates a torn final write-unit and keeps every confirmed batch', async () => {
    dir = await mkdtemp(join(tmpdir(), 'archive-crash-'))
    const store = await ArchiveStore.open(dir)
    await store.submitBatch('safe-1', [inline('s1', { good: true })])

    // Arm the one-shot fault only now, so the process dies while appending the NEXT batch.
    store.faults.tearNextAppend = true
    // The process dies mid write-unit: the call rejects and no answer is ever returned.
    await expect(store.submitBatch('torn', [inline('t1', {})]))
      .rejects.toBeInstanceOf(ArchiveCrashSimulated)
    await store.close()

    const reopened = await ArchiveStore.open(dir)
    const tx = reopened.openReadTransaction()
    // Confirmed batch is intact; the torn batch has no record at all.
    expect(tx.listBatchIds()).toEqual(['safe-1'])
    expect(tx.read('safe-1', 's1').output).toEqual({ good: true })
    expect(() => tx.listMembers('torn')).toThrow(ServiceError)
    tx.close()

    // Re-sending the never-acknowledged batch converges normally.
    const receipt = await reopened.submitBatch('torn', [inline('t1', {})])
    expect(receipt.replayed).toBe(false)
    const tx2 = reopened.openReadTransaction()
    expect(tx2.listBatchIds()).toEqual(['safe-1', 'torn'])
    tx2.close()
    await reopened.close()
  })

  it('treats a durable frame whose manifest commit was lost as uncommitted and allows replay', async () => {
    dir = await mkdtemp(join(tmpdir(), 'archive-crash2-'))
    const store = await ArchiveStore.open(dir)
    await store.submitBatch('committed-1', [inline('c1', {})])

    store.faults.crashBeforeManifest = true
    await expect(store.submitBatch('orphan-frame', [inline('o1', {})]))
      .rejects.toBeInstanceOf(ArchiveCrashSimulated)
    await store.close()

    const reopened = await ArchiveStore.open(dir)
    const tx = reopened.openReadTransaction()
    expect(tx.listBatchIds()).toEqual(['committed-1'])
    expect(() => tx.read('orphan-frame', 'o1')).toThrow(ServiceError)
    tx.close()

    const receipt = await reopened.submitBatch('orphan-frame', [inline('o1', { now: true })])
    expect(receipt.replayed).toBe(false)
    const tx2 = reopened.openReadTransaction()
    expect(tx2.read('orphan-frame', 'o1').output).toEqual({ now: true })
    tx2.close()
    await reopened.close()
  })

  it('reopens cleanly after compaction and reclaims obsolete files on the next start', async () => {
    dir = await mkdtemp(join(tmpdir(), 'archive-crash3-'))
    let store = await ArchiveStore.open(dir, { maxSegmentBytes: 200 })
    await store.submitBatch('x1', [inline('a', { pad: 'p'.repeat(50) })])
    await store.submitBatch('x2', [inline('b', { pad: 'q'.repeat(50) })])

    // A pinned reader keeps the superseded segments physically present through compaction.
    const reader = store.openReadTransaction()
    const retired = (await store.compact()).retiredSegments
    expect(retired.length).toBeGreaterThan(0)
    reader.close()
    await new Promise(resolve => setImmediate(resolve))

    // Simulate an abrupt process exit: leave a stale file in obsolete/ that never got unlinked.
    await store.close()
    const { writeFile: wf, mkdir: md } = await import('node:fs/promises')
    await md(join(dir, 'obsolete'), { recursive: true })
    await wf(join(dir, 'obsolete', 'seg-99999.log'), Buffer.from('stale'))

    store = await ArchiveStore.open(dir)
    expect(await readdir(join(dir, 'obsolete'))).toHaveLength(0)
    const tx = store.openReadTransaction()
    expect(tx.listBatchIds()).toEqual(['x1', 'x2'])
    expect(tx.read('x2', 'b').output).toEqual({ pad: expect.any(String) })
    tx.close()
    await store.close()
  })

  it('detects real corruption of a committed frame instead of silently returning wrong data', async () => {
    dir = await mkdtemp(join(tmpdir(), 'archive-crash4-'))
    const store = await ArchiveStore.open(dir)
    await store.submitBatch('good', [inline('g1', { v: 1 })])
    await store.close()

    const seg = (await readdir(join(dir, 'segments')))[0]
    const path = join(dir, 'segments', seg)
    const bytes = await readFile(path)
    bytes[bytes.length - 1] ^= 0xff // flip a CRC byte
    await writeFile(path, bytes)

    await expect(ArchiveStore.open(dir)).rejects.toMatchObject({ code: 'archive-corrupt' })
  })
})
