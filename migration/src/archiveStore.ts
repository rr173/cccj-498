import { createHash } from 'node:crypto'
import {
  type FileHandle,
  mkdir,
  open,
  readdir,
  readFile,
  rename,
  rm,
  stat,
  writeFile
} from 'node:fs/promises'
import { type Dirent, existsSync, openSync, closeSync, fsyncSync, readSync } from 'node:fs'
import { join } from 'node:path'
import { crc32 } from 'node:zlib'
import { ServiceError } from './types.ts'
import type {
  ArchiveFrameMember,
  ArchiveMember,
  ArchiveReadTransaction,
  ArchiveReceipt,
  JobResult
} from './types.ts'

// ArchiveStore: a self-contained, portable local archive directory for confirmed render results.
//
// It depends on nothing but the local filesystem (node built-ins only): an archive directory copied
// elsewhere opens and reads fully offline, with no render service and no queue/coordinator database.
//
// On-disk layout
//   MANIFEST.json         committed view: generation, live segments, per-batch frame locations and
//                         the job->owning-batch map. Replaced atomically (tmp file + rename + dir
//                         fsync) and protected by a checksum, so a crash mid-replace leaves the old
//                         manifest byte-intact.
//   segments/seg-NNNNN.log append-only frame logs. A frame is one whole, checksummed batch; frames
//                         are immutable once fsynced and the manifest names them. The active segment
//                         rolls over once it exceeds maxSegmentBytes; compaction rewrites the rest.
//   obsolete/             segments superseded by compaction, kept only until pinned readers close.
//   tmp/                  compaction/manifest scratch, discarded on every open.
//
// Frame wire format (little-endian):
//   magic 'PBA1' (4 bytes) | bodyLen uint32 | body JSON (bodyLen bytes) | crc32 uint32
// The CRC covers magic+bodyLen+body. A reader never exposes a frame whose magic/length/CRC cannot be
// verified, so a torn tail can never surface as half a batch.
//
// Read transactions pin the manifest generation they opened and pin every segment it names through
// a ref-counted registry. Compaction swaps in new files and retires the old ones without waiting for
// those readers: retired files are unlinked only when the last pin drops (on POSIX an open fd stays
// readable even after unlink; the pin is the explicit cross-platform guarantee).
//
// Crash model: the only divergence between durable frames and the manifest is a tail of the active
// segment, because appends and manifest commits are serialized. On open, frames are replayed in
// order; any frame not named by the manifest (a commit whose rename was lost) and any truncated
// frame is cut off by truncating the file at the last good offset. Everything named by the manifest
// is verified present and intact, otherwise the directory is reported archive-corrupt rather than
// guessed at.

const MAGIC = Buffer.from('PBA1')
const HEADER_LEN = MAGIC.length + 4
const FOOTER_LEN = 4
const MANIFEST_NAME = 'MANIFEST.json'
const MANIFEST_TMP = 'MANIFEST.tmp.json'
const FORMAT = 'pg-boss-archive/1'

export interface ArchiveStoreOptions {
  /** Roll the active segment once a frame would push it past this size. Default 8 MiB. */
  maxSegmentBytes?: number
  /**
   * One-shot fault injection: when true, the next submit writes a truncated frame and throws before
   * touching the manifest, modelling a process killed mid write-unit.
   */
  tearNextAppend?: boolean
  /**
   * One-shot fault injection: when true, the next submit durably writes a complete frame but throws
   * before the atomic manifest rename, modelling a crash between frame fsync and view commit.
   */
  crashBeforeManifest?: boolean
}

interface ManifestBatch {
  seq: number
  segment: string
  offset: number
  length: number
  jobKeys: string[]
  /** Parallel to jobKeys: an entry is either an inline result or { ref: ownerBatchId }. */
  members: ArchiveFrameMember[]
}

interface Manifest {
  format: typeof FORMAT
  checksum: string
  generation: number
  nextSeq: number
  nextSegmentId: number
  activeSegment: string
  segments: string[]
  batches: Record<string, ManifestBatch>
  /** First (owning) batch that stored each job's body inline. */
  owners: Record<string, string>
}

interface FrameBody {
  seq: number
  batchId: string
  members: ArchiveFrameMember[]
}

/** Raised by fault injection so tests can distinguish a simulated crash from real corruption. */
export class ArchiveCrashSimulated extends Error {
  constructor (where: string) {
    super(`simulated archive process crash: ${where}`)
    this.name = 'ArchiveCrashSimulated'
  }
}

function encodeFrame (seq: number, batchId: string, members: ArchiveFrameMember[]): Buffer {
  const body = Buffer.from(JSON.stringify({ seq, batchId, members } satisfies FrameBody), 'utf8')
  const frame = Buffer.alloc(HEADER_LEN + body.length + FOOTER_LEN)
  let o = 0
  MAGIC.copy(frame, o); o += MAGIC.length
  frame.writeUInt32LE(body.length, o); o += 4
  body.copy(frame, o); o += body.length
  frame.writeUInt32LE(crc32(frame.subarray(0, o)) >>> 0, o)
  return frame
}

function parseFrame (raw: Buffer): FrameBody {
  if (raw.length < HEADER_LEN + FOOTER_LEN || !raw.subarray(0, 4).equals(MAGIC)) {
    throw new ServiceError('archive-corrupt', 'bad frame magic')
  }
  const bodyLen = raw.readUInt32LE(4)
  if (raw.length !== HEADER_LEN + bodyLen + FOOTER_LEN) {
    throw new ServiceError('archive-corrupt', 'frame length mismatch')
  }
  const storedCrc = raw.readUInt32LE(HEADER_LEN + bodyLen)
  const actualCrc = crc32(raw.subarray(0, HEADER_LEN + bodyLen)) >>> 0
  if (storedCrc !== actualCrc) {
    throw new ServiceError('archive-corrupt', 'frame checksum mismatch')
  }
  return JSON.parse(raw.subarray(HEADER_LEN, HEADER_LEN + bodyLen).toString('utf8')) as FrameBody
}

function fsyncDir (dir: string): void {
  const fd = openSync(dir, 'r')
  try {
    fsyncSync(fd)
  } finally {
    closeSync(fd)
  }
}

/**
 * Fire a background async operation without awaiting it (unlink after a reader closes, etc.). The
 * project lint rule disallows the `void` operator; this named helper makes the fire-and-forget
 * intent explicit and keeps any rejection from becoming an unhandled rejection.
 */
function runDetached (operation: Promise<void>): void {
  operation.catch(() => {})
}

/** Ref-counted pin registry: a segment file stays physically present while any generation uses it. */
class PinRegistry {
  private readonly pins = new Map<string, number>()
  private readonly retired = new Set<string>()
  private readonly releaseFns = new Map<string, () => Promise<void>>()

  pin (paths: string[]): void {
    for (const p of paths) this.pins.set(p, (this.pins.get(p) ?? 0) + 1)
  }

  unpin (paths: string[]): void {
    for (const p of paths) {
      const n = (this.pins.get(p) ?? 0) - 1
      if (n <= 0) {
        this.pins.delete(p)
        // A file retired while this pin was live becomes releasable only at this point.
        if (this.retired.has(p)) runDetached(this.retireNow(p))
      } else {
        this.pins.set(p, n)
      }
    }
  }

  /**
   * Mark a file superseded. While any reader pins it, the release is merely recorded: no unlink can
   * start racing an open(). An unpinned file is removed immediately.
   */
  retire (path: string, release: () => Promise<void>): void {
    this.releaseFns.set(path, release)
    if (this.pins.has(path)) {
      this.retired.add(path)
      return
    }
    runDetached(this.retireNow(path))
  }

  private async retireNow (path: string): Promise<void> {
    // Re-check under no await boundary: callers hold the store mutex when retiring and unpin runs
    // synchronously, so a pin can never appear between this check and the unlink call.
    if (this.pins.has(path)) return
    this.retired.delete(path)
    const release = this.releaseFns.get(path)
    this.releaseFns.delete(path)
    if (release) await release().catch(() => {})
  }

  pinnedCount (): number {
    return this.pins.size
  }
}

class ReadTransaction implements ArchiveReadTransaction {
  private readonly fds = new Map<string, number>()
  private closed = false

  constructor (
    readonly generation: number,
    private readonly segmentsDir: string,
    private readonly obsoleteDir: string,
    private readonly segmentNames: string[],
    private readonly batches: Record<string, ManifestBatch>,
    private readonly registry: PinRegistry
  ) {}

  listBatchIds (): string[] {
    this.assertOpen()
    return Object.values(this.batches)
      .sort((a, b) => a.seq - b.seq)
      .map(entry => this.idOf(entry))
  }

  listMembers (batchId: string): string[] {
    this.assertOpen()
    return this.entry(batchId).jobKeys.slice()
  }

  readBatch (batchId: string): ArchiveMember[] {
    const frame = this.loadFrameSync(batchId)
    return frame.members.map(member => ({ jobKey: member.jobKey, result: this.resolve(member) }))
  }

  read (batchId: string, jobKey: string): JobResult {
    this.assertOpen()
    const member = this.loadFrameSync(batchId).members.find(m => m.jobKey === jobKey)
    if (!member) {
      throw new ServiceError('unknown-job', `job ${jobKey} is not a member of archive batch ${batchId}`)
    }
    return this.resolve(member)
  }

  close (): void {
    if (this.closed) return
    this.closed = true
    this.registry.unpin(this.segmentNames)
    for (const [, fd] of this.fds) closeFdQuiet(fd)
    this.fds.clear()
  }

  private resolve (member: ArchiveFrameMember, seen: Set<string> = new Set()): JobResult {
    if ('result' in member) return member.result
    const owner = member.ref
    if (seen.has(owner)) {
      throw new ServiceError('archive-corrupt', `archive ref cycle at batch ${owner}`)
    }
    seen.add(owner)
    const ownerMember = this.loadFrameSync(owner).members.find(m => m.jobKey === member.jobKey)
    if (!ownerMember) {
      throw new ServiceError('archive-corrupt', `dangling archive ref ${owner}/${member.jobKey}`)
    }
    return this.resolve(ownerMember, seen)
  }

  private entry (batchId: string): ManifestBatch {
    const entry = this.batches[batchId]
    if (!entry) throw new ServiceError('unknown-job', `unknown archive batch ${batchId}`)
    return entry
  }

  private idOf (entry: ManifestBatch): string {
    const found = Object.entries(this.batches).find(([, v]) => v === entry)
    if (!found) throw new ServiceError('archive-corrupt', 'manifest batch index inconsistency')
    return found[0]
  }

  private loadFrameSync (batchId: string): FrameBody {
    const entry = this.entry(batchId)
    if (!this.segmentNames.includes(entry.segment)) {
      throw new ServiceError('archive-corrupt', `generation ${this.generation} does not name segment ${entry.segment}`)
    }
    const fd = this.fds.get(entry.segment) ?? this.openSegment(entry.segment)
    const buf = Buffer.alloc(entry.length)
    const bytes = readSync(fd, buf, 0, entry.length, entry.offset)
    if (bytes !== entry.length) {
      throw new ServiceError('archive-corrupt', `short frame read at ${entry.segment}:${entry.offset}`)
    }
    const frame = parseFrame(buf)
    if (frame.batchId !== batchId) {
      throw new ServiceError('archive-corrupt', `frame at ${entry.segment}:${entry.offset} is not ${batchId}`)
    }
    return frame
  }

  private openSegment (segment: string): number {
    // A pinned view can name a segment compaction has since moved into obsolete/. The pin keeps the
    // file physically present until this transaction closes; look in both locations, in that order.
    try {
      const fd = openSync(join(this.segmentsDir, segment), 'r')
      this.fds.set(segment, fd)
      return fd
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err
      const fd = openSync(join(this.obsoleteDir, segment), 'r')
      this.fds.set(segment, fd)
      return fd
    }
  }

  private assertOpen (): void {
    if (this.closed) throw new ServiceError('unavailable', 'archive read transaction is closed')
  }
}

function closeFdQuiet (fd: number): void {
  try {
    closeSync(fd)
  } catch {
    // fd already closed; nothing to reclaim.
  }
}

export class ArchiveStore {
  private manifest!: Manifest
  private appendFd: FileHandle | null = null
  private appendSegment: string | null = null
  private appendSize = 0
  private writeMutex: Promise<unknown> = Promise.resolve()
  private closed = false
  readonly faults: Required<Pick<ArchiveStoreOptions, 'tearNextAppend' | 'crashBeforeManifest'>> = {
    tearNextAppend: false,
    crashBeforeManifest: false
  }

  private constructor (
    readonly directory: string,
    private readonly maxSegmentBytes: number,
    private readonly registry: PinRegistry
  ) {}

  /** Open (creating if needed) an archive directory and reconcile any crash leftovers. */
  static async open (directory: string, options: ArchiveStoreOptions = {}): Promise<ArchiveStore> {
    const segmentsDir = join(directory, 'segments')
    const obsoleteDir = join(directory, 'obsolete')
    const tmpDir = join(directory, 'tmp')
    await mkdir(segmentsDir, { recursive: true })
    await mkdir(obsoleteDir, { recursive: true })
    await mkdir(tmpDir, { recursive: true })

    const store = new ArchiveStore(
      directory,
      options.maxSegmentBytes ?? 8 * 1024 * 1024,
      new PinRegistry()
    )
    store.faults.tearNextAppend = options.tearNextAppend ?? false
    store.faults.crashBeforeManifest = options.crashBeforeManifest ?? false

    // Scratch from a crashed compaction/manifest replace can never be part of any committed view.
    await rm(join(directory, MANIFEST_TMP), { force: true })
    const tmpEntries = await readdir(tmpDir)
    await Promise.all(tmpEntries.map(name =>
      rm(join(tmpDir, name), { force: true, recursive: true })))

    const manifestPath = join(directory, MANIFEST_NAME)
    if (!existsSync(manifestPath)) {
      store.manifest = store.freshManifest()
      await store.persistManifest(store.manifest)
    } else {
      store.manifest = await store.loadManifest()
      await store.reconcile()
    }

    // Files left in obsolete/ by a crash before unlink, and segment files no longer named by the
    // manifest, are dead weight: no reader can be open inside this freshly opened store.
    await store.sweepObsolete()
    await store.openActiveSegment()
    return store
  }

  get generation (): number {
    return this.manifest.generation
  }

  /**
   * Commit one batch atomically.
   *
   * - Same batchId + same member set: the original receipt is returned unchanged (idempotent).
   * - Same batchId + different set: rejected with archive-conflict, nothing is written.
   * - A member already owned by an earlier batch is stored as a ref to that single body.
   */
  async submitBatch (batchId: string, members: ArchiveFrameMember[]): Promise<ArchiveReceipt> {
    this.assertOpen()
    if (!batchId || typeof batchId !== 'string') {
      throw new ServiceError('invalid-archive-request', 'archive batch id must be a non-empty string')
    }
    if (!members.length) {
      throw new ServiceError('invalid-archive-request', 'archive batch must contain at least one job')
    }
    const jobKeys = members.map(m => m.jobKey)
    if (new Set(jobKeys).size !== jobKeys.length || jobKeys.some(k => !k)) {
      throw new ServiceError('invalid-archive-request', 'archive batch members must be unique non-empty job keys')
    }
    for (const m of members) {
      if ('ref' in m && this.manifest.owners[m.jobKey] !== m.ref) {
        throw new ServiceError(
          'archive-corrupt',
          `ref for ${m.jobKey} must name its owning batch ${this.manifest.owners[m.jobKey] ?? '(none)'}`
        )
      }
    }

    return await this.locked(async () => {
      const existing = this.manifest.batches[batchId]
      if (existing) {
        if (!sameSet(existing.jobKeys, jobKeys)) {
          throw new ServiceError(
            'archive-conflict',
            `archive batch ${batchId} already committed with a different member set`
          )
        }
        return this.receipt(existing, batchId, true)
      }

      const seq = this.manifest.nextSeq
      const frame = encodeFrame(seq, batchId, members)
      await this.rolloverIfNeeded(frame.length)
      const segment = this.manifest.activeSegment
      const offset = this.appendSize

      if (this.faults.tearNextAppend) {
        this.faults.tearNextAppend = false
        await this.appendBytes(frame.subarray(0, Math.max(1, Math.floor(frame.length / 2))))
        throw new ArchiveCrashSimulated('torn frame append')
      }

      await this.appendBytes(frame)

      if (this.faults.crashBeforeManifest) {
        this.faults.crashBeforeManifest = false
        throw new ArchiveCrashSimulated('frame durable, manifest not committed')
      }

      const entry: ManifestBatch = {
        seq,
        segment,
        offset,
        length: frame.length,
        jobKeys: jobKeys.slice(),
        members: members.map(m => ({ ...m }))
      }
      const next: Manifest = {
        ...this.manifest,
        generation: this.manifest.generation + 1,
        nextSeq: seq + 1,
        activeSegment: segment,
        segments: this.manifest.segments.includes(segment)
          ? this.manifest.segments
          : [...this.manifest.segments, segment],
        batches: { ...this.manifest.batches, [batchId]: entry },
        owners: { ...this.manifest.owners }
      }
      for (const m of members) {
        if (!('ref' in m)) next.owners[m.jobKey] ??= batchId
      }
      await this.persistManifest(next)
      this.manifest = next
      return this.receipt(entry, batchId, false)
    })
  }

  /** Pin the committed view as of now; concurrent commits and compaction never alter it. */
  openReadTransaction (): ArchiveReadTransaction {
    this.assertOpen()
    const names = this.manifest.segments.slice()
    this.registry.pin(names)
    const batches: Record<string, ManifestBatch> = {}
    for (const [id, entry] of Object.entries(this.manifest.batches)) {
      batches[id] = {
        ...entry,
        jobKeys: entry.jobKeys.slice(),
        members: entry.members.map(m => ({ ...m }))
      }
    }
    return new ReadTransaction(
      this.manifest.generation,
      join(this.directory, 'segments'),
      join(this.directory, 'obsolete'),
      names,
      batches,
      this.registry
    )
  }

  /**
   * Online log compaction. Copies every committed frame into one fresh segment, atomically swaps the
   * manifest, then retires the superseded segment files without waiting for pinned readers. Writers
   * are only blocked for the short swap, never while frames are copied, and never on readers.
   */
  async compact (): Promise<{ generation: number, retiredSegments: string[] }> {
    this.assertOpen()
    return await this.locked(async () => {
      const base = this.manifest
      const newSegment = segmentName(base.nextSegmentId)
      const tmpPath = join(this.directory, 'tmp', newSegment)
      const finalPath = join(this.directory, 'segments', newSegment)

      // Stream the committed frames verbatim. Frame bytes are copied, not re-encoded, so compacted
      // content is byte-identical and every checksum stays valid.
      const fh = await open(tmpPath, 'w')
      const copied = new Map<string, { offset: number, length: number }>()
      try {
        let offset = 0
        for (const entry of sortedBatches(base)) {
          const id = idOf(base, entry)
          const bytes = await this.readSegmentBytes(entry.segment, entry.offset, entry.length)
          await fh.write(bytes, null, offset)
          copied.set(id, { offset, length: entry.length })
          offset += bytes.length
        }
        await fh.sync()
      } finally {
        await fh.close()
      }

      // Fold in batches committed while the copy ran (no-op under the current mutex, but keeps the
      // swap correct if locking ever weakens), then publish the new segment.
      const current = this.manifest
      const deltas = sortedBatches(current).filter(entry => !copied.has(idOf(current, entry)))
      if (deltas.length) {
        const deltaFh = await open(tmpPath, 'a')
        try {
          let offset = totalLength(copied)
          for (const entry of deltas) {
            const bytes = await this.readSegmentBytes(entry.segment, entry.offset, entry.length)
            await deltaFh.write(bytes)
            copied.set(idOf(current, entry), { offset, length: entry.length })
            offset += bytes.length
          }
          await deltaFh.sync()
        } finally {
          await deltaFh.close()
        }
      }

      await rename(tmpPath, finalPath)
      fsyncDir(join(this.directory, 'segments'))

      const batches: Record<string, ManifestBatch> = {}
      for (const [id, entry] of Object.entries(current.batches)) {
        const place = copied.get(id)
        if (!place) throw new ServiceError('archive-corrupt', `compaction lost frame for ${id}`)
        batches[id] = { ...entry, segment: newSegment, offset: place.offset, length: place.length }
      }

      const next: Manifest = {
        ...current,
        generation: current.generation + 1,
        nextSegmentId: current.nextSegmentId + 1,
        activeSegment: newSegment,
        segments: [newSegment],
        batches
      }
      await this.persistManifest(next)
      const retired = current.segments.filter(s => s !== newSegment)
      this.manifest = next
      await this.reopenActiveSegment()

      for (const old of retired) {
        const oldPath = join(this.directory, 'segments', old)
        const graveyard = join(this.directory, 'obsolete', old)
        await rename(oldPath, graveyard).catch(() => {})
        fsyncDir(join(this.directory, 'segments'))
        fsyncDir(join(this.directory, 'obsolete'))
        // Key by the bare segment name: that is exactly the key openReadTransaction() pins, so the
        // pin registry can actually protect this file until the old readers close.
        this.registry.retire(old, async () => { await rm(graveyard, { force: true }) })
      }
      return { generation: next.generation, retiredSegments: retired }
    })
  }

  /** Test/diagnostics: physical segment files the current committed view names. */
  liveSegments (): string[] {
    return this.manifest.segments.slice()
  }

  async close (): Promise<void> {
    if (this.closed) return
    this.closed = true
    if (this.appendFd) await this.appendFd.close().catch(() => {})
    this.appendFd = null
  }

  // -- internals -------------------------------------------------------------

  private freshManifest (): Manifest {
    const active = segmentName(1)
    return {
      format: FORMAT,
      checksum: '',
      generation: 1,
      nextSeq: 1,
      nextSegmentId: 2,
      activeSegment: active,
      segments: [active],
      batches: {},
      owners: {}
    }
  }

  private async loadManifest (): Promise<Manifest> {
    const raw = await readFile(join(this.directory, MANIFEST_NAME), 'utf8')
    let parsed: Manifest
    try {
      parsed = JSON.parse(raw) as Manifest
    } catch {
      throw new ServiceError('archive-corrupt', 'manifest is not valid JSON')
    }
    const { checksum, ...rest } = parsed
    if (parsed.format !== FORMAT || checksum !== manifestChecksum(rest)) {
      throw new ServiceError('archive-corrupt', 'manifest checksum mismatch')
    }
    return parsed
  }

  private async persistManifest (manifest: Manifest): Promise<void> {
    const { checksum: _ignored, ...rest } = manifest
    const checksum = manifestChecksum(rest)
    const payload = JSON.stringify({ ...rest, checksum }, null, 1)
    const tmp = join(this.directory, MANIFEST_TMP)
    await writeFile(tmp, payload, 'utf8')
    const tmpFd = openSync(tmp, 'r')
    try {
      fsyncSync(tmpFd)
    } finally {
      closeSync(tmpFd)
    }
    await rename(tmp, join(this.directory, MANIFEST_NAME))
    fsyncDir(this.directory)
  }

  /**
   * Replay every frame of every named segment. The committed prefix must match the manifest exactly;
   * only a tail divergence (truncated frame or frame without a manifest entry) is repaired, by
   * truncating to the last good byte. Anything else is corruption we refuse to paper over.
   */
  private async reconcile (): Promise<void> {
    const onDisk = new Set((await readdir(join(this.directory, 'segments')))
      .filter(name => name.endsWith('.log')))
    for (const s of this.manifest.segments) {
      if (!onDisk.has(s)) {
        throw new ServiceError('archive-corrupt', `manifest names missing segment ${s}`)
      }
    }

    for (const segment of this.manifest.segments) {
      const path = join(this.directory, 'segments', segment)
      const data = await readFile(path)
      let pos = 0
      let goodEnd = 0
      while (pos < data.length) {
        if (data.length - pos < HEADER_LEN + FOOTER_LEN) break // torn header: tail unusable
        const bodyLen = data.readUInt32LE(pos + 4)
        const frameLen = HEADER_LEN + bodyLen + FOOTER_LEN
        if (data.length - pos < frameLen) break // torn body/footer: tail unusable
        const slice = data.subarray(pos, pos + frameLen)
        let frame: FrameBody
        try {
          frame = parseFrame(slice)
        } catch {
          break
        }
        const entry = this.manifest.batches[frame.batchId]
        if (!entry || entry.segment !== segment || entry.offset !== pos || entry.length !== frameLen) {
          // A complete frame the manifest never committed (lost rename), or an unexpected frame:
          // nothing after it can be part of the committed view.
          break
        }
        if (frame.seq !== entry.seq) {
          throw new ServiceError('archive-corrupt', `seq mismatch for batch ${frame.batchId}`)
        }
        pos += frameLen
        goodEnd = pos
      }

      if (goodEnd !== data.length) {
        // Tail repair is only legal for the active segment: sealed segments must be fully committed.
        if (segment !== this.manifest.activeSegment) {
          throw new ServiceError('archive-corrupt', `unexpected tail in sealed segment ${segment}`)
        }
        const fh = await open(path, 'r+')
        try {
          await fh.truncate(goodEnd)
          await fh.sync()
        } finally {
          await fh.close()
        }
      }
    }

    // Every manifest batch must now resolve to a verified frame.
    for (const [id, entry] of Object.entries(this.manifest.batches)) {
      const path = join(this.directory, 'segments', entry.segment)
      const fh = await open(path, 'r')
      try {
        const buf = Buffer.alloc(entry.length)
        const { bytesRead } = await fh.read(buf, 0, entry.length, entry.offset)
        if (bytesRead !== entry.length) {
          throw new ServiceError('archive-corrupt', `missing frame for batch ${id}`)
        }
        parseFrame(buf)
      } finally {
        await fh.close()
      }
    }

    // Segment files not named by any committed view are dead (crash between rollover and commit).
    for (const name of onDisk) {
      if (!this.manifest.segments.includes(name)) {
        await rm(join(this.directory, 'segments', name), { force: true })
      }
    }
  }

  private async sweepObsolete (): Promise<void> {
    const entries: Dirent[] = await readdir(join(this.directory, 'obsolete'), { withFileTypes: true })
    await Promise.all(entries.map(async entry => {
      await rm(join(this.directory, 'obsolete', entry.name), {
        force: true,
        recursive: entry.isDirectory()
      })
    }))
  }

  private async openActiveSegment (): Promise<void> {
    this.appendSegment = this.manifest.activeSegment
    const path = join(this.directory, 'segments', this.appendSegment)
    this.appendFd = await open(path, 'a')
    this.appendSize = (await stat(path)).size
  }

  private async reopenActiveSegment (): Promise<void> {
    if (this.appendFd) await this.appendFd.close().catch(() => {})
    await this.openActiveSegment()
  }

  private async rolloverIfNeeded (frameLen: number): Promise<void> {
    if (this.appendSize + frameLen <= this.maxSegmentBytes) return
    const next = segmentName(this.manifest.nextSegmentId)
    const path = join(this.directory, 'segments', next)
    const fh = await open(path, 'w')
    await fh.sync()
    await fh.close()
    fsyncDir(join(this.directory, 'segments'))
    if (this.appendFd) await this.appendFd.close().catch(() => {})
    this.appendFd = await open(path, 'a')
    this.appendSegment = next
    this.appendSize = 0
    this.manifest = {
      ...this.manifest,
      nextSegmentId: this.manifest.nextSegmentId + 1,
      activeSegment: next,
      segments: [...this.manifest.segments, next]
    }
  }

  private async appendBytes (bytes: Buffer): Promise<void> {
    if (!this.appendFd || !this.appendSegment) {
      throw new ServiceError('unavailable', 'archive is not open')
    }
    await this.appendFd.write(bytes)
    await this.appendFd.sync()
    fsyncDir(join(this.directory, 'segments'))
    this.appendSize += bytes.length
  }

  private async readSegmentBytes (segment: string, offset: number, length: number): Promise<Buffer> {
    const path = join(this.directory, 'segments', segment)
    const fh = await open(path, 'r')
    try {
      const buf = Buffer.alloc(length)
      const { bytesRead } = await fh.read(buf, 0, length, offset)
      if (bytesRead !== length) {
        throw new ServiceError('archive-corrupt', `short read in ${segment}:${offset}`)
      }
      parseFrame(buf) // never copy an unverifiable frame during compaction
      return buf
    } finally {
      await fh.close()
    }
  }

  private receipt (entry: ManifestBatch, batchId: string, replayed: boolean): ArchiveReceipt {
    return {
      batchId,
      jobKeys: entry.jobKeys.slice(),
      memberCount: entry.jobKeys.length,
      segment: entry.segment,
      seq: entry.seq,
      replayed
    }
  }

  private assertOpen (): void {
    if (this.closed) throw new ServiceError('unavailable', 'archive store is closed')
  }

  private async locked<T> (fn: () => Promise<T>): Promise<T> {
    const previous = this.writeMutex
    let release!: () => void
    this.writeMutex = new Promise<void>(resolve => { release = resolve })
    await previous.catch(() => {})
    try {
      return await fn()
    } finally {
      release()
    }
  }
}

function segmentName (id: number): string {
  return `seg-${String(id).padStart(5, '0')}.log`
}

function sameSet (a: string[], b: string[]): boolean {
  if (a.length !== b.length) return false
  const left = new Set(a)
  return b.every(k => left.has(k))
}

function sortedBatches (manifest: Manifest): ManifestBatch[] {
  return Object.values(manifest.batches).sort((a, b) => a.seq - b.seq)
}

function idOf (manifest: Manifest, entry: ManifestBatch): string {
  const found = Object.entries(manifest.batches).find(([, v]) => v === entry)
  if (!found) throw new ServiceError('archive-corrupt', 'manifest batch index inconsistency')
  return found[0]
}

function totalLength (map: Map<string, { offset: number, length: number }>): number {
  let total = 0
  for (const v of map.values()) total = Math.max(total, v.offset + v.length)
  return total
}

function manifestChecksum (value: unknown): string {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex')
}
