import { randomUUID } from 'node:crypto'
import { createReadStream, createWriteStream } from 'node:fs'
import { rm } from 'node:fs/promises'
import type { Readable, Writable } from 'node:stream'
import type { IDatabase } from './types.ts'
import * as plans from './plans.ts'

/**
 * Portable resume packages (pg-boss "resume package" binary format, v1).
 *
 * A package carries the closed set of unfinished jobs reachable from a set of
 * terminal seed jobs through `job_dependency` edges, plus the remaining
 * dependency edges between them. Completed prerequisites are omitted (their
 * condition is already satisfied); cancelled or finally-failed prerequisites
 * make the export fail with a clear chain error.
 *
 * The format is a streaming length-framed binary container: a fixed header,
 * then one self-delimiting record per job (parents-before-children order),
 * each record carrying its remaining parent refs. Every length is explicit and
 * bounds-checked, so a bad header, a truncated stream or a record whose
 * declared length does not match its body is reported as a package error.
 *
 * Import streams records inside one database transaction and commits only after
 * the whole package has been decoded and inserted; any format or database
 * failure rolls the transaction back, so a rejected package never makes a job
 * visible and the same process can immediately import a complete package.
 *
 * Both engines process the package in bounded batches: a 12,000-job package
 * with ~32 KiB inputs (~384 MiB) never has to reside in Node memory at once.
 */

export const RESUME_PACKAGE_MAGIC = Buffer.from('PGBOSRP1', 'ascii')
export const RESUME_PACKAGE_FORMAT_VERSION = 1
export const RESUME_PACKAGE_HEADER_SIZE = 128

// Frame/field length prefixes are uint32 big-endian; the queue name and the
// options blob use uint32 as well so every length is uniform and checked.
const U32_MAX = 0xffffffff

const UUID_INPUT = /^(?:\{[0-9a-fA-F]{4}(?:-?[0-9a-fA-F]{4}){7}\}|[0-9a-fA-F]{4}(?:-?[0-9a-fA-F]{4}){7})$/
const UUID_CANONICAL = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

const DEFAULT_META_BATCH = 64
const DEFAULT_DATA_BATCH = 4
const DEFAULT_JOB_INSERT_BATCH = 16
const DEFAULT_DEP_INSERT_BATCH = 500
const MAX_HEADER_EXTENSION = 64 * 1024
const MAX_OPTIONS_BYTES = 1024 * 1024
// Yield a GC hint every N records when the runtime exposes gc() (e.g. a
// measurement process started with --expose-gc). It is a no-op in a normal
// Node process; the streaming batches are sized so natural GC keeps the heap
// bounded without it.
const GC_HINT_EVERY_RECORDS = 256

function gcHint (): void {
  const gc = (globalThis as { gc?: () => void }).gc
  if (typeof gc === 'function') gc()
}

export type ResumePackageErrorCode =
  | 'bad_header'
  | 'truncated'
  | 'length_mismatch'
  | 'invalid_record'
  | 'invalid_package'
  | 'bad_request'
  | 'chain_unresolved'
  | 'chain_terminal'
  | 'queue_missing'
  | 'aborted'

export class ResumePackageError extends Error {
  readonly code: ResumePackageErrorCode

  constructor (message: string, code: ResumePackageErrorCode = 'invalid_package', options?: { cause?: unknown }) {
    super(message, options)
    this.name = 'ResumePackageError'
    this.code = code
  }
}

/** A source job identified by its source queue name and source job UUID. */
export interface ResumePackageRef {
  name: string
  id: string
}

export type ResumePackageSeedInput = ResumePackageRef | readonly [name: string, id: string]

/** The preserved, behavior-relevant subset of a source job's options. */
export interface ResumePackageJobOptions {
  priority?: number | null
  retryLimit?: number | null
  retryDelay?: number | null
  retryBackoff?: boolean | null
  retryDelayMax?: number | null
  expireInSeconds?: number | null
  deleteAfterSeconds?: number | null
  heartbeatSeconds?: number | null
  singletonKey?: string | null
  groupId?: string | null
  groupTier?: string | null
  deadLetter?: string | null
  /** True when another included job depends on this one (keeps the flow audit index). */
  blocking?: boolean
}

export interface ResumePackageProgress {
  phase: 'walk' | 'write' | 'decode' | 'insert'
  jobsDone: number
  jobCount?: number
  bytesWritten?: number
}

export interface ExportResumePackageOptions {
  /** Write the binary package to this file path (streamed, bounded memory). */
  file?: string
  /** Alias of `file`. */
  path?: string
  /** Write the package bytes into this writable stream. */
  output?: Writable
  /** Alias of `output`. */
  destination?: Writable
  signal?: AbortSignal
  /** Keys resolved per metadata query batch. Default 128. */
  batchSize?: number
  /** Full input rows fetched per data batch. Default 32. */
  dataBatchSize?: number
  onProgress?: (progress: ResumePackageProgress) => void
  /** Override the package id (defaults to a fresh UUID). */
  packageId?: string
  /** Override the package timestamp (defaults to now). */
  createdAt?: Date
}

export interface ExportResumePackageResult {
  packageId: string
  formatVersion: number
  byteLength: number
  jobCount: number
  edgeCount: number
  queues: string[]
  snapshotAt: Date
  /** Included source refs in package (parents-first) order. */
  jobs: ResumePackageRef[]
  /** Set when the caller asked for a file destination. */
  file?: string
  /** Set only when no destination was given and the package was buffered in memory. */
  buffer?: Buffer
}

export interface ResumePackageMapping {
  source: ResumePackageRef
  target: ResumePackageRef
  sourceName: string
  sourceId: string
  targetName: string
  targetId: string
}

export interface ImportResumePackageOptions {
  signal?: AbortSignal
  /** Job records accumulated per insert batch. Default 16. */
  jobBatchSize?: number
  /** Dependency rows accumulated per insert batch. Default 500. */
  depBatchSize?: number
  /** Emit transactional NOTIFY for affected queues after inserts. Default true. */
  notify?: boolean
  onProgress?: (progress: ResumePackageProgress) => void
}

export interface ImportResumePackageResult {
  packageId: string | null
  formatVersion: number
  jobCount: number
  edgeCount: number
  queues: string[]
  /** One mapping per imported job, in package record order. */
  jobs: ResumePackageMapping[]
  /** Source key (`name\0id`) -> mapping. */
  mappings: Map<string, ResumePackageMapping>
  /**
   * Flat lookup distinguished by source queue name and UUID:
   * key `${sourceQueueName}:${sourceJobId}` -> target job UUID.
   */
  targets: Record<string, string>
  /** Source job UUID -> freshly generated target job UUID (UUIDs are globally unique). */
  targetIdsBySourceId: Record<string, string>
}

/** One-request form accepted by `PgBoss.exportResumePackage({ jobs, file, ... })`. */
export interface ExportResumePackageRequest extends ExportResumePackageOptions {
  jobs?: ResumePackageSeedInput[]
  seeds?: ResumePackageSeedInput[]
  refs?: ResumePackageSeedInput[]
}

/**
 * The database context the engines need. A PgBoss instance is accepted too
 * (it exposes getDb() and the resolved schema), which lets the standalone
 * functions be called as `exportResumePackage(boss, seeds)`.
 */
export type ResumePackageContext =
  | { db: IDatabase; schema: string }
  | (IDatabase & { schema?: string })
  | { getDb (): IDatabase; schema: string }

export type PackageSourceInput =
  | string
  | Buffer
  | Uint8Array
  | Readable
  | AsyncIterable<Buffer | Uint8Array>
  | {
    file?: string
    path?: string
    source?: PackageSourceInput
    package?: PackageSourceInput
    data?: Buffer | Uint8Array
    buffer?: Buffer | Uint8Array
    stream?: Readable | AsyncIterable<Buffer | Uint8Array>
  }

/** One-request form accepted by `PgBoss.importResumePackage({ file, ... })`. */
export interface ImportResumePackageRequest extends ImportResumePackageOptions {
  file?: string
  path?: string
  source?: PackageSourceInput
  package?: PackageSourceInput
  data?: Buffer | Uint8Array
  buffer?: Buffer | Uint8Array
  stream?: Readable | AsyncIterable<Buffer | Uint8Array>
}

interface Executor {
  executeSql (text: string, values?: unknown[]): Promise<{ rows: any[] }>
}

interface TransactionHandle extends Executor {
  commit (): Promise<void>
  rollback (): Promise<void>
}

interface JobMeta {
  key: string
  name: string
  id: string
  state: string
  priority: number | null
  retryLimit: number | null
  retryDelay: number | null
  retryBackoff: boolean | null
  retryDelayMax: number | null
  expireInSeconds: number | null
  deleteAfterSeconds: number | null
  heartbeatSeconds: number | null
  singletonKey: string | null
  groupId: string | null
  groupTier: string | null
  deadLetter: string | null
  /** Parent refs as found in job_dependency, before filtering completed ones. */
  parentsRaw: ResumePackageRef[]
  /** Remaining parents that are themselves included in the package. */
  parents: ResumePackageRef[]
  blocking: boolean
}

// ---------------------------------------------------------------------------
// Ref / UUID helpers
// ---------------------------------------------------------------------------

function canonicalUuid (value: string): string {
  if (UUID_CANONICAL.test(value)) return value.toLowerCase()
  const hex = value.replace(/[{}-]/g, '').toLowerCase()
  if (!/^[0-9a-f]{32}$/.test(hex)) return value
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

function assertUuid (value: string, what: string): string {
  if (typeof value !== 'string' || !UUID_INPUT.test(value)) {
    throw new ResumePackageError(`${what} must be a UUID, got ${String(value)}`, 'bad_request')
  }
  return canonicalUuid(value)
}

export function normalizeRef (input: unknown, what = 'job reference'): ResumePackageRef {
  let name: unknown
  let id: unknown

  if (Array.isArray(input)) {
    ;[name, id] = input
  } else if (input !== null && typeof input === 'object') {
    const ref = input as Record<string, unknown>
    name = ref.name ?? ref.queue ?? ref.queueName
    id = ref.id ?? ref.uuid ?? ref.jobId
  }

  if (typeof name !== 'string' || name.length === 0) {
    throw new ResumePackageError(`${what} requires a non-empty queue name (the "name" field)`, 'bad_request')
  }
  if (name.length > 1024) {
    throw new ResumePackageError(`${what} queue name is too long`, 'bad_request')
  }

  return { name, id: assertUuid(String(id), `${what} (queue "${name}")`) }
}

function refKey (name: string, id: string): string {
  return `${name}\u0000${id.toLowerCase()}`
}

function splitKey (key: string): [string, string] {
  const at = key.indexOf('\u0000')
  return [key.slice(0, at), key.slice(at + 1)]
}

function uuidToBytes (uuid: string): Buffer {
  return Buffer.from(uuid.replace(/-/g, ''), 'hex')
}

function bytesToUuid (bytes: Buffer, offset = 0): string {
  const hex = bytes.subarray(offset, offset + 16).toString('hex')
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

function positiveInt (value: unknown, fallback: number): number {
  if (value === undefined || value === null) return fallback
  const n = Number(value)
  if (!Number.isInteger(n) || n < 1 || n > 100000) {
    throw new ResumePackageError(`batch size must be an integer between 1 and 100000, got ${String(value)}`, 'bad_request')
  }
  return n
}

function errorMessage (err: unknown): string {
  if (err instanceof Error) return err.message
  return String(err)
}

function contextToDb (context: ResumePackageContext): { db: IDatabase; schema: string } {
  if (context && typeof context === 'object') {
    const maybe = context as Record<string, unknown>
    if (typeof maybe.getDb === 'function') {
      const boss = context as { getDb (): IDatabase; schema?: string }
      if (typeof boss.schema === 'string' && boss.schema.length > 0) {
        return { db: boss.getDb(), schema: boss.schema }
      }
    }
    if ('db' in maybe && typeof maybe.db === 'object' && maybe.db !== null && 'executeSql' in (maybe.db as object)) {
      const schema = typeof maybe.schema === 'string' ? maybe.schema : undefined
      if (schema) return { db: maybe.db as IDatabase, schema }
    }
    if ('executeSql' in context && typeof (context as IDatabase).executeSql === 'function') {
      const schema = (context as IDatabase & { schema?: string }).schema
      if (typeof schema === 'string' && schema.length > 0) {
        return { db: context as IDatabase, schema }
      }
    }
  }
  throw new ResumePackageError(
    'resume package engine needs a database context: pass { db, schema }, a PgBoss instance, or a db adapter with a schema',
    'bad_request'
  )
}

// ---------------------------------------------------------------------------
// Argument normalization for the PgBoss methods / standalone functions
// ---------------------------------------------------------------------------

function pickSeedInput (value: unknown): unknown {
  if (Array.isArray(value)) return value
  if (value !== null && typeof value === 'object') {
    const req = value as Record<string, unknown>
    if (Array.isArray(req.jobs)) return req.jobs
    if (Array.isArray(req.seeds)) return req.seeds
    if (Array.isArray(req.refs)) return req.refs
    if (Array.isArray(req.inputs)) return req.inputs
    // A single { name, id } seed.
    if (typeof req.name === 'string' && (typeof req.id === 'string' || typeof req.uuid === 'string')) return [value]
  }
  return undefined
}

function normalizeExportOptions (raw: Record<string, unknown> | undefined): ExportResumePackageOptions {
  const opts: ExportResumePackageOptions = {}
  if (!raw) return opts

  // Destination accepts a file path under any common key, or a writable stream.
  const pathCandidate = [raw.file, raw.path, raw.out, raw.output, raw.destination]
    .find((value): value is string => typeof value === 'string' && value.length > 0)
  if (pathCandidate) opts.file = pathCandidate
  const streamCandidate = [raw.output, raw.destination]
    .find((value): value is Writable => value !== null && typeof value === 'object' && typeof (value as Writable).write === 'function')
  if (streamCandidate) opts.output = streamCandidate

  if (raw.signal instanceof AbortSignal) opts.signal = raw.signal
  if (raw.batchSize !== undefined) opts.batchSize = positiveInt(raw.batchSize, DEFAULT_META_BATCH)
  if (raw.dataBatchSize !== undefined) opts.dataBatchSize = positiveInt(raw.dataBatchSize, DEFAULT_DATA_BATCH)
  if (typeof raw.packageId === 'string') opts.packageId = raw.packageId
  if (raw.createdAt instanceof Date) opts.createdAt = raw.createdAt
  if (typeof raw.onProgress === 'function') opts.onProgress = raw.onProgress as ExportResumePackageOptions['onProgress']
  return opts
}

export function normalizeExportCallArgs (args: unknown[]): { seeds: ResumePackageRef[]; options: ExportResumePackageOptions } {
  let seedsRaw: unknown
  let optionsRaw: Record<string, unknown> | undefined

  if (args.length >= 1) {
    const first = args[0]
    const requestSeeds = args.length === 1 ? pickSeedInput(first) : undefined
    if (requestSeeds !== undefined) {
      seedsRaw = requestSeeds
      optionsRaw = first as Record<string, unknown>
    } else {
      seedsRaw = first
      optionsRaw = (args[1] ?? {}) as Record<string, unknown>
    }
  }

  const seeds: ResumePackageRef[] = Array.isArray(seedsRaw)
    ? seedsRaw.map(item => normalizeRef(item, 'seed job'))
    : seedsRaw === undefined
      ? []
      : [normalizeRef(seedsRaw, 'seed job')]

  return { seeds, options: normalizeExportOptions(optionsRaw) }
}

function unwrapSource (value: unknown): PackageSourceInput {
  if (value === undefined || value === null) {
    throw new ResumePackageError('importResumePackage requires a package path, Buffer, stream, or package request', 'bad_request')
  }
  if (typeof value === 'string' || Buffer.isBuffer(value) || value instanceof Uint8Array) return value as PackageSourceInput
  if (typeof (value as Readable)?.pipe === 'function' || typeof (value as AsyncIterable<Buffer>)?.[Symbol.asyncIterator] === 'function') {
    return value as PackageSourceInput
  }
  if (typeof value === 'object') {
    const req = value as Record<string, unknown>
    if (typeof req.file === 'string') return req.file
    if (typeof req.path === 'string') return req.path
    if (req.source !== undefined) return unwrapSource(req.source)
    if (req.package !== undefined) return unwrapSource(req.package)
    if (Buffer.isBuffer(req.data) || req.data instanceof Uint8Array) return req.data as Buffer
    if (Buffer.isBuffer(req.buffer) || req.buffer instanceof Uint8Array) return req.buffer as Buffer
    if (req.stream && typeof (req.stream as AsyncIterable<Buffer>)[Symbol.asyncIterator] === 'function') return req.stream as Readable
  }
  throw new ResumePackageError('importResumePackage source must be a file path, Buffer/Uint8Array, or readable stream', 'bad_request')
}

export function normalizeImportCallArgs (args: unknown[]): { source: PackageSourceInput; options: ImportResumePackageOptions } {
  let sourceRaw: unknown
  let optionsRaw: Record<string, unknown> | undefined

  if (args.length >= 1) {
    const first = args[0]
    if (args.length === 1 && first !== null && typeof first === 'object' && !Buffer.isBuffer(first) && !(first instanceof Uint8Array) &&
      typeof (first as Readable).pipe !== 'function' && typeof (first as AsyncIterable<Buffer>)[Symbol.asyncIterator] !== 'function') {
      // Request object: its fields double as options.
      sourceRaw = unwrapSource(first)
      optionsRaw = first as Record<string, unknown>
    } else {
      sourceRaw = first
      optionsRaw = (args[1] ?? {}) as Record<string, unknown>
    }
  }

  const options: ImportResumePackageOptions = {}
  if (optionsRaw) {
    if (optionsRaw.signal instanceof AbortSignal) options.signal = optionsRaw.signal
    if (optionsRaw.jobBatchSize !== undefined) options.jobBatchSize = positiveInt(optionsRaw.jobBatchSize, DEFAULT_JOB_INSERT_BATCH)
    if (optionsRaw.depBatchSize !== undefined) options.depBatchSize = positiveInt(optionsRaw.depBatchSize, DEFAULT_DEP_INSERT_BATCH)
    if (typeof optionsRaw.notify === 'boolean') options.notify = optionsRaw.notify
    if (typeof optionsRaw.onProgress === 'function') options.onProgress = optionsRaw.onProgress as ImportResumePackageOptions['onProgress']
  }

  return { source: unwrapSource(sourceRaw), options }
}

// ---------------------------------------------------------------------------
// Transaction helper
// ---------------------------------------------------------------------------

async function beginTransaction (db: IDatabase): Promise<TransactionHandle> {
  if (typeof db.beginTransaction === 'function') {
    const handle = await db.beginTransaction()
    return {
      executeSql: (text, values) => handle.db.executeSql(text, values),
      commit: () => handle.commit(),
      rollback: () => handle.rollback()
    }
  }

  // Single-connection adapters (PGlite) have no transaction handle; drive the
  // one session directly. Pooled adapters shipped with pg-boss all implement
  // beginTransaction(), so this fallback is only for embedded backends.
  await db.executeSql('BEGIN')
  let settled = false
  return {
    executeSql: (text, values) => db.executeSql(text, values),
    commit: async () => {
      if (settled) return
      settled = true
      await db.executeSql('COMMIT')
    },
    rollback: async () => {
      if (settled) return
      settled = true
      try {
        await db.executeSql('ROLLBACK')
      } catch {
        // The connection/transaction may already be gone; the error path owns the original failure.
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Sinks (streaming output)
// ---------------------------------------------------------------------------

interface PackageSink {
  readonly kind: 'file' | 'stream' | 'buffer'
  readonly bytes: number
  write (chunk: Buffer): Promise<void>
  end (): Promise<void>
  destroy (): Promise<void>
}

class BufferSink implements PackageSink {
  readonly kind = 'buffer' as const
  private chunks: Buffer[] = []
  private total = 0

  get bytes (): number {
    return this.total
  }

  async write (chunk: Buffer): Promise<void> {
    this.chunks.push(chunk)
    this.total += chunk.length
  }

  async end (): Promise<void> {}

  async destroy (): Promise<void> {
    this.chunks = []
    this.total = 0
  }

  getBuffer (): Buffer {
    return Buffer.concat(this.chunks, this.total)
  }
}

class WritableSink implements PackageSink {
  readonly kind = 'stream' as const
  private total = 0
  private ended = false
  private readonly stream: Writable

  constructor (stream: Writable) {
    this.stream = stream
  }

  get bytes (): number {
    return this.total
  }

  write (chunk: Buffer): Promise<void> {
    this.total += chunk.length
    return new Promise<void>((resolve, reject) => {
      const onError = (err: Error): void => {
        this.stream.off('drain', onDrain)
        reject(err)
      }
      const onDrain = (): void => {
        this.stream.off('error', onError)
        resolve()
      }
      this.stream.once('error', onError)
      const ok = this.stream.write(chunk, () => {})
      if (ok) {
        this.stream.off('error', onError)
        resolve()
      } else {
        this.stream.once('drain', onDrain)
      }
    })
  }

  end (): Promise<void> {
    if (this.ended) return Promise.resolve()
    this.ended = true
    return new Promise<void>((resolve, reject) => {
      const onError = (err: Error): void => reject(err)
      this.stream.once('error', onError)
      this.stream.end(() => {
        this.stream.off('error', onError)
        resolve()
      })
    })
  }

  async destroy (): Promise<void> {
    this.stream.destroy?.()
  }
}

class FileSink implements PackageSink {
  readonly kind = 'file' as const
  private stream: WriteStreamLike
  private total = 0
  private opened: Promise<void>
  readonly file: string

  constructor (file: string) {
    this.file = file
    this.stream = createWriteStream(file, { flags: 'w' }) as unknown as WriteStreamLike
    this.opened = new Promise<void>((resolve, reject) => {
      this.stream.once('open', () => resolve())
      this.stream.once('error', reject)
    })
  }

  get bytes (): number {
    return this.total
  }

  async ready (): Promise<void> {
    await this.opened
  }

  write (chunk: Buffer): Promise<void> {
    this.total += chunk.length
    return new Promise<void>((resolve, reject) => {
      const onError = (err: Error): void => {
        this.stream.off('drain', onDrain)
        reject(err)
      }
      const onDrain = (): void => {
        this.stream.off('error', onError)
        resolve()
      }
      this.stream.once('error', onError)
      const ok = this.stream.write(chunk)
      if (ok) {
        this.stream.off('error', onError)
        resolve()
      } else {
        this.stream.once('drain', onDrain)
      }
    })
  }

  end (): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const onError = (err: Error): void => reject(err)
      this.stream.once('error', onError)
      this.stream.end(() => {
        this.stream.off('error', onError)
        resolve()
      })
    })
  }

  async destroy (): Promise<void> {
    this.stream.destroy?.()
    await rm(this.file, { force: true }).catch(() => {})
  }
}

interface WriteStreamLike {
  write (chunk: Buffer): boolean
  end (cb?: () => void): void
  destroy (): void
  once (event: string, listener: (...args: any[]) => void): unknown
  off (event: string, listener: (...args: any[]) => void): unknown
}

function createSink (options: ExportResumePackageOptions): { sink: PackageSink; file?: string } {
  const file = options.file ?? options.path
  if (file) return { sink: new FileSink(file), file }
  const writable = options.output ?? options.destination
  if (writable) return { sink: new WritableSink(writable) }
  return { sink: new BufferSink() }
}

// ---------------------------------------------------------------------------
// Binary encoding
// ---------------------------------------------------------------------------

interface EncodedHeaderInput {
  packageId: string
  createdAt: Date
  schema: string
  jobCount: number
  edgeCount: number
}

function encodeHeader (input: EncodedHeaderInput): Buffer {
  const header = Buffer.alloc(RESUME_PACKAGE_HEADER_SIZE)
  RESUME_PACKAGE_MAGIC.copy(header, 0)
  header.writeUInt16BE(RESUME_PACKAGE_FORMAT_VERSION, 8)
  header.writeUInt16BE(RESUME_PACKAGE_HEADER_SIZE, 10)
  header.writeUInt32BE(0, 12) // flags
  header.writeUInt32BE(input.jobCount, 16)
  header.writeUInt32BE(input.edgeCount, 20)
  header.writeBigInt64BE(BigInt(input.createdAt.getTime()), 24)
  uuidToBytes(input.packageId).copy(header, 32)
  const schemaBytes = Buffer.from(input.schema, 'utf8')
  if (schemaBytes.length > 64) {
    throw new ResumePackageError(`schema name is too long for the package header (${schemaBytes.length} > 64 bytes)`, 'bad_request')
  }
  schemaBytes.copy(header, 48)
  // 112..127 reserved zero
  return header
}

function u32Buffer (value: number): Buffer {
  const b = Buffer.alloc(4)
  b.writeUInt32BE(value, 0)
  return b
}

/**
 * Writes one framed job record as a sequence of chunks straight into the sink.
 * The ~32 KiB input Buffer fetched from the database is handed to the sink
 * directly (no contiguous record frame and no copy of the body), so peak memory
 * stays bounded by the stream's backpressure rather than the package size. The
 * byte sequence is identical to the length-framed layout the decoder reads.
 */
async function writeJobRecord (sink: PackageSink, meta: JobMeta, dataBytes: Buffer): Promise<void> {
  const nameBuf = Buffer.from(meta.name, 'utf8')
  const idBuf = uuidToBytes(meta.id)
  const options: ResumePackageJobOptions = {
    priority: meta.priority,
    retryLimit: meta.retryLimit,
    retryDelay: meta.retryDelay,
    retryBackoff: meta.retryBackoff,
    retryDelayMax: meta.retryDelayMax,
    expireInSeconds: meta.expireInSeconds,
    deleteAfterSeconds: meta.deleteAfterSeconds,
    heartbeatSeconds: meta.heartbeatSeconds,
    singletonKey: meta.singletonKey,
    groupId: meta.groupId,
    groupTier: meta.groupTier,
    deadLetter: meta.deadLetter,
    blocking: meta.blocking || undefined
  }
  const optionsBuf = Buffer.from(JSON.stringify(options), 'utf8')
  if (optionsBuf.length > MAX_OPTIONS_BYTES) {
    throw new ResumePackageError(`job ${meta.name}/${meta.id} options blob is too large`, 'invalid_record')
  }
  const parentNameBufs = meta.parents.map(parent => Buffer.from(parent.name, 'utf8'))

  // Exact size of the record body (everything after the outer uint32 length).
  const parentSectionLength = 4 + parentNameBufs.reduce((sum, pn) => sum + 4 + pn.length + 16, 0)
  const bodyLength =
    4 + // queue name length prefix
    nameBuf.length +
    16 + // source job UUID
    4 + // input length prefix
    dataBytes.length +
    4 + // options length prefix
    optionsBuf.length +
    parentSectionLength
  if (bodyLength > U32_MAX) throw new ResumePackageError('job record exceeds the uint32 length limit', 'invalid_record')

  // Outer frame length + first body field (queue name length) in one 8-byte chunk.
  const head = Buffer.alloc(8)
  head.writeUInt32BE(bodyLength, 0)
  head.writeUInt32BE(nameBuf.length, 4)
  await sink.write(head)
  await sink.write(nameBuf)
  await sink.write(idBuf)
  await sink.write(u32Buffer(dataBytes.length))
  await sink.write(dataBytes)
  await sink.write(u32Buffer(optionsBuf.length))
  await sink.write(optionsBuf)
  await sink.write(u32Buffer(meta.parents.length))
  for (let i = 0; i < meta.parents.length; i++) {
    const parent = meta.parents[i]
    await sink.write(u32Buffer(parentNameBufs[i].length))
    await sink.write(parentNameBufs[i])
    await sink.write(uuidToBytes(parent.id))
  }
}

// ---------------------------------------------------------------------------
// Binary decoding (streaming, bounded)
// ---------------------------------------------------------------------------

class PackageReader {
  private readonly iterator: AsyncIterator<Buffer>
  private chunk: Buffer = Buffer.alloc(0)

  constructor (iterable: AsyncIterable<Buffer | Uint8Array>) {
    const generator = (async function * (): AsyncGenerator<Buffer> {
      for await (const part of iterable) {
        yield Buffer.isBuffer(part) ? part : Buffer.from(part)
      }
    })()
    this.iterator = generator[Symbol.asyncIterator]()
  }

  async readExactly (n: number): Promise<Buffer> {
    if (!Number.isSafeInteger(n) || n < 0) {
      throw new ResumePackageError(`invalid record length: ${String(n)}`, 'length_mismatch')
    }
    if (n === 0) return Buffer.alloc(0)

    const parts: Buffer[] = []
    let remaining = n
    while (remaining > 0) {
      if (this.chunk.length === 0) {
        const next = await this.iterator.next()
        if (next.done) {
          throw new ResumePackageError(
            `package byte stream is truncated: ${n - remaining} of ${n} requested byte(s) available`,
            'truncated'
          )
        }
        this.chunk = next.value
      }
      const take = Math.min(remaining, this.chunk.length)
      parts.push(this.chunk.subarray(0, take))
      this.chunk = this.chunk.subarray(take)
      remaining -= take
    }
    return parts.length === 1 ? parts[0] : Buffer.concat(parts, n)
  }

  async readU32 (): Promise<number> {
    return (await this.readExactly(4)).readUInt32BE(0)
  }

  /** True if no bytes remain (including a possible buffered tail). */
  async atEnd (): Promise<boolean> {
    if (this.chunk.length > 0) return false
    const next = await this.iterator.next()
    if (next.done) return true
    this.chunk = next.value
    return false
  }

  async close (): Promise<void> {
    await this.iterator.return?.().catch(() => {})
  }
}

interface DecodedHeader {
  packageId: string | null
  formatVersion: number
  jobCount: number
  edgeCount: number
  schema: string
  createdAt: Date | null
}

async function readHeader (reader: PackageReader): Promise<DecodedHeader> {
  let header: Buffer
  try {
    header = await reader.readExactly(RESUME_PACKAGE_HEADER_SIZE)
  } catch (err) {
    if (err instanceof ResumePackageError && err.code === 'truncated') {
      throw new ResumePackageError(`invalid resume package header: the header is truncated (need ${RESUME_PACKAGE_HEADER_SIZE} bytes)`, 'bad_header', { cause: err })
    }
    throw err
  }

  if (!header.subarray(0, RESUME_PACKAGE_MAGIC.length).equals(RESUME_PACKAGE_MAGIC)) {
    throw new ResumePackageError('invalid resume package header: bad magic signature (not a pg-boss resume package)', 'bad_header')
  }

  const formatVersion = header.readUInt16BE(8)
  if (formatVersion !== RESUME_PACKAGE_FORMAT_VERSION) {
    throw new ResumePackageError(`unsupported resume package format version ${formatVersion}; this build supports version ${RESUME_PACKAGE_FORMAT_VERSION}`, 'bad_header')
  }

  const headerSize = header.readUInt16BE(10)
  if (headerSize < RESUME_PACKAGE_HEADER_SIZE) {
    throw new ResumePackageError(`invalid resume package header: declared header size ${headerSize} is smaller than ${RESUME_PACKAGE_HEADER_SIZE}`, 'bad_header')
  }
  if (headerSize > RESUME_PACKAGE_HEADER_SIZE + MAX_HEADER_EXTENSION) {
    throw new ResumePackageError(`invalid resume package header: declared header size ${headerSize} is implausible`, 'bad_header')
  }

  const flags = header.readUInt32BE(12)
  if (flags !== 0) {
    throw new ResumePackageError(`unsupported resume package header flags: 0x${flags.toString(16)}`, 'bad_header')
  }

  const jobCount = header.readUInt32BE(16)
  const edgeCount = header.readUInt32BE(20)
  const createdAtMs = Number(header.readBigInt64BE(24))
  const packageIdBytes = header.subarray(32, 48)
  const packageId = bytesToUuid(packageIdBytes)
  const schema = header.subarray(48, 112).toString('utf8').replace(/\0+$/, '')

  // Skip any forward-compatible header extension bytes.
  const extension = headerSize - RESUME_PACKAGE_HEADER_SIZE
  if (extension > 0) {
    await reader.readExactly(extension)
  }

  return {
    packageId: packageId && UUID_CANONICAL.test(packageId) ? packageId : null,
    formatVersion,
    jobCount,
    edgeCount,
    schema,
    createdAt: Number.isFinite(createdAtMs) && createdAtMs > 0 ? new Date(createdAtMs) : null
  }
}

interface DecodedJobRecord {
  name: string
  id: string
  data: unknown
  options: ResumePackageJobOptions
  parents: ResumePackageRef[]
  bodyLength: number
}

async function readJobRecord (reader: PackageReader, index: number): Promise<DecodedJobRecord> {
  const bodyLength = await reader.readU32()
  if (bodyLength === 0) {
    throw new ResumePackageError(`record ${index}: empty job record body (record length mismatch)`, 'length_mismatch')
  }

  let consumed = 0
  const take = async (length: number, label: string): Promise<Buffer> => {
    if (!Number.isSafeInteger(length) || length < 0 || consumed + length > bodyLength) {
      throw new ResumePackageError(
        `record ${index} length mismatch: ${label} declares ${length} byte(s) but only ${bodyLength - consumed} remain in the ${bodyLength}-byte record body`,
        'length_mismatch'
      )
    }
    const chunk = await reader.readExactly(length)
    consumed += length
    return chunk
  }

  const nameLength = (await take(4, 'queue name length')).readUInt32BE(0)
  const name = (await take(nameLength, 'queue name')).toString('utf8')
  if (name.length === 0) {
    throw new ResumePackageError(`record ${index}: job has an empty queue name`, 'invalid_record')
  }

  const id = bytesToUuid(await take(16, 'source job id'))

  const dataLength = (await take(4, 'input length')).readUInt32BE(0)
  const dataJson = (await take(dataLength, 'job input')).toString('utf8')
  let data: unknown = null
  try {
    data = dataLength === 0 ? null : JSON.parse(dataJson)
  } catch (cause) {
    throw new ResumePackageError(`record ${index} (queue "${name}", job ${id}): job input is not valid JSON`, 'invalid_record', { cause })
  }

  const optionsLength = (await take(4, 'options length')).readUInt32BE(0)
  if (optionsLength > MAX_OPTIONS_BYTES) {
    throw new ResumePackageError(`record ${index} (queue "${name}", job ${id}): options blob exceeds ${MAX_OPTIONS_BYTES} bytes`, 'invalid_record')
  }
  let options: ResumePackageJobOptions = {}
  if (optionsLength > 0) {
    try {
      const parsed = JSON.parse((await take(optionsLength, 'options')).toString('utf8'))
      if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
        options = parsed as ResumePackageJobOptions
      } else {
        throw new Error('options must be a JSON object')
      }
    } catch (cause) {
      if (cause instanceof ResumePackageError) throw cause
      throw new ResumePackageError(`record ${index} (queue "${name}", job ${id}): options are not a valid JSON object`, 'invalid_record', { cause })
    }
  }

  const parentCount = (await take(4, 'parent count')).readUInt32BE(0)
  if (parentCount > 100000) {
    throw new ResumePackageError(`record ${index} (queue "${name}", job ${id}): implausible parent count ${parentCount}`, 'length_mismatch')
  }
  const parents: ResumePackageRef[] = []
  const seenParents = new Set<string>()
  for (let p = 0; p < parentCount; p++) {
    const parentNameLength = (await take(4, 'parent name length')).readUInt32BE(0)
    const parentName = (await take(parentNameLength, 'parent queue name')).toString('utf8')
    if (parentName.length === 0) {
      throw new ResumePackageError(`record ${index} (queue "${name}", job ${id}): parent has an empty queue name`, 'invalid_record')
    }
    const parentId = bytesToUuid(await take(16, 'parent job id'))
    const parentKey = refKey(parentName, parentId)
    if (!seenParents.has(parentKey)) {
      seenParents.add(parentKey)
      parents.push({ name: parentName, id: parentId })
    }
  }

  if (consumed !== bodyLength) {
    throw new ResumePackageError(
      `record ${index} (queue "${name}", job ${id}): record length mismatch - frame declares ${bodyLength} body bytes, fields account for ${consumed}`,
      'length_mismatch'
    )
  }

  return { name, id, data, options, parents, bodyLength }
}

// ---------------------------------------------------------------------------
// Source -> byte iterable
// ---------------------------------------------------------------------------

async function sourceToIterable (source: PackageSourceInput): Promise<{ iterable: AsyncIterable<Buffer>; cleanup?: () => Promise<void> }> {
  if (typeof source === 'string') {
    const stream = createReadStream(source, { highWaterMark: 1 << 20 })
    return {
      iterable: stream as unknown as AsyncIterable<Buffer>,
      cleanup: async () => { stream.destroy() }
    }
  }
  if (Buffer.isBuffer(source) || source instanceof Uint8Array) {
    const buf = Buffer.isBuffer(source) ? source : Buffer.from(source)
    return {
      iterable: (async function * (): AsyncGenerator<Buffer> { yield buf })()
    }
  }
  if (typeof (source as Readable)?.pipe === 'function' || typeof (source as AsyncIterable<Buffer | Uint8Array>)[Symbol.asyncIterator] === 'function') {
    return { iterable: source as AsyncIterable<Buffer> }
  }
  throw new ResumePackageError('unsupported package source', 'bad_request')
}

// ---------------------------------------------------------------------------
// Export: graph walk + streaming encode
// ---------------------------------------------------------------------------

interface JobMetaRow {
  name: string
  id: string
  state: string
  priority: number | string | null
  retry_limit: number | string | null
  retry_delay: number | string | null
  retry_backoff: boolean | null
  retry_delay_max: number | string | null
  expire_seconds: number | string | null
  deletion_seconds: number | string | null
  heartbeat_seconds: number | string | null
  singleton_key: string | null
  group_id: string | null
  group_tier: string | null
  dead_letter: string | null
}

function numOrNull (value: number | string | null | undefined): number | null {
  if (value === null || value === undefined) return null
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function metaFromRow (row: JobMetaRow): JobMeta {
  const id = canonicalUuid(String(row.id))
  return {
    key: refKey(row.name, id),
    name: row.name,
    id,
    state: String(row.state),
    priority: numOrNull(row.priority),
    retryLimit: numOrNull(row.retry_limit),
    retryDelay: numOrNull(row.retry_delay),
    retryBackoff: typeof row.retry_backoff === 'boolean' ? row.retry_backoff : row.retry_backoff === null ? null : Boolean(row.retry_backoff),
    retryDelayMax: numOrNull(row.retry_delay_max),
    expireInSeconds: numOrNull(row.expire_seconds),
    deleteAfterSeconds: numOrNull(row.deletion_seconds),
    heartbeatSeconds: numOrNull(row.heartbeat_seconds),
    singletonKey: row.singleton_key ?? null,
    groupId: row.group_id ?? null,
    groupTier: row.group_tier ?? null,
    deadLetter: row.dead_letter ?? null,
    parentsRaw: [],
    parents: [],
    blocking: false
  }
}

function pairsClause (keys: string[], startIndex = 1): { sql: string; values: unknown[] } {
  const values: unknown[] = []
  const tuples = keys.map((key, i) => {
    const [name, id] = splitKey(key)
    values.push(name, id)
    return `($${startIndex + i * 2}::text, $${startIndex + i * 2 + 1}::uuid)`
  })
  return { sql: tuples.join(', '), values }
}

async function fetchJobMetaRows (tx: TransactionHandle, schema: string, keys: string[]): Promise<JobMetaRow[]> {
  const { sql: pairs, values } = pairsClause(keys)
  const sql = `
    SELECT name, id::text AS id, state, priority,
           retry_limit, retry_delay, retry_backoff, retry_delay_max,
           expire_seconds, deletion_seconds, heartbeat_seconds,
           singleton_key, group_id, group_tier, dead_letter
    FROM ${schema}.job
    WHERE (name, id) IN (VALUES ${pairs})
  `
  const { rows } = await tx.executeSql(sql, values)
  return rows as JobMetaRow[]
}

interface EdgeRow {
  child_name: string
  child_id: string
  parent_name: string
  parent_id: string
}

async function fetchDependencyEdges (tx: TransactionHandle, schema: string, childKeys: string[]): Promise<EdgeRow[]> {
  const { sql: pairs, values } = pairsClause(childKeys)
  const sql = `
    SELECT child_name, child_id::text AS child_id,
           parent_name, parent_id::text AS parent_id
    FROM ${schema}.job_dependency
    WHERE (child_name, child_id) IN (VALUES ${pairs})
  `
  const { rows } = await tx.executeSql(sql, values)
  return rows as EdgeRow[]
}

async function fetchJobDataRows (tx: TransactionHandle, schema: string, metas: JobMeta[]): Promise<Map<string, Buffer | null>> {
  if (metas.length === 0) return new Map()
  const keys = metas.map(m => m.key)
  const { sql: pairs, values } = pairsClause(keys)
  // jsonb -> canonical JSON text -> exact UTF-8 bytes via convert_to (a plain
  // text::bytea cast would parse the JSON as a bytea escape literal and mangle
  // backslashes). The driver returns bytea as a Buffer (external memory) rather
  // than a parsed/stringified ~32 KiB V8 string, so the large input body never
  // inflates the JS heap or its GC high-water mark.
  const sql = `
    SELECT name, id::text AS id, convert_to(data::text, 'UTF8') AS "dataBytes"
    FROM ${schema}.job
    WHERE (name, id) IN (VALUES ${pairs})
  `
  const { rows } = await tx.executeSql(sql, values)
  const map = new Map<string, Buffer | null>()
  for (const row of rows as Array<{ name: string; id: string; dataBytes: Buffer | Uint8Array | null }>) {
    const bytes = row.dataBytes == null
      ? null
      : Buffer.isBuffer(row.dataBytes) ? row.dataBytes : Buffer.from(row.dataBytes)
    map.set(refKey(row.name, canonicalUuid(String(row.id))), bytes)
  }
  return map
}

/** Parents-before-children ordering via Kahn's algorithm; cycles fall back to discovery order. */
function topologicalOrder (metas: Map<string, JobMeta>): string[] {
  const indegree = new Map<string, number>()
  const childrenOf = new Map<string, string[]>()
  for (const meta of metas.values()) {
    indegree.set(meta.key, meta.parents.length)
    for (const parent of meta.parents) {
      const pk = refKey(parent.name, parent.id)
      const children = childrenOf.get(pk) ?? []
      children.push(meta.key)
      childrenOf.set(pk, children)
    }
  }

  const ready: string[] = []
  for (const meta of metas.values()) {
    if ((indegree.get(meta.key) ?? 0) === 0) ready.push(meta.key)
  }

  const order: string[] = []
  while (ready.length > 0) {
    const key = ready.shift()!
    order.push(key)
    for (const childKey of childrenOf.get(key) ?? []) {
      const next = (indegree.get(childKey) ?? 0) - 1
      indegree.set(childKey, next)
      if (next === 0) ready.push(childKey)
    }
  }

  if (order.length < metas.size) {
    for (const key of metas.keys()) {
      if (!order.includes(key)) order.push(key)
    }
  }
  return order
}

export async function exportResumePackage (
  context: ResumePackageContext,
  seedsInput: readonly ResumePackageRef[],
  options: ExportResumePackageOptions = {}
): Promise<ExportResumePackageResult> {
  const { db, schema } = contextToDb(context)
  const seeds = (seedsInput ?? []).map(ref => normalizeRef(ref, 'seed job'))
  if (seeds.length === 0) {
    throw new ResumePackageError('exportResumePackage requires at least one terminal seed job { name, id }', 'bad_request')
  }
  options.signal?.throwIfAborted()

  const metaBatch = positiveInt(options.batchSize, DEFAULT_META_BATCH)
  const dataBatch = positiveInt(options.dataBatchSize, DEFAULT_DATA_BATCH)
  const packageId = options.packageId ?? randomUUID()
  const createdAt = options.createdAt ?? new Date()
  const { sink, file } = createSink(options)
  const isFileSink = sink.kind === 'file'

  const tx = await beginTransaction(db)
  try {
    // Pin one committed snapshot for every traversal and data read, so the whole
    // package reflects a single point in time even though source workers keep
    // claiming and completing jobs. REPEATABLE READ gives that snapshot on
    // PostgreSQL; the transaction issues only SELECTs.
    await tx.executeSql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')

    const metas = new Map<string, JobMeta>()
    const satisfied = new Set<string>()
    const frontier: string[] = []
    const queued = new Set<string>()

    for (const seed of seeds) {
      const key = refKey(seed.name, seed.id)
      if (queued.has(key)) continue
      queued.add(key)
      frontier.push(key)
    }

    // ---- graph walk in bounded batches ------------------------------------
    while (frontier.length > 0) {
      options.signal?.throwIfAborted()
      const batch = frontier.splice(0, metaBatch)
      const rows = await fetchJobMetaRows(tx, schema, batch)
      const rowByKey = new Map(rows.map(row => [refKey(row.name, canonicalUuid(String(row.id))), row]))
      const edgeChildren: string[] = []

      for (const key of batch) {
        const row = rowByKey.get(key)
        if (!row) {
          const [name, id] = splitKey(key)
          throw new ResumePackageError(
            `cannot resolve job in source schema "${schema}": queue "${name}" job ${id} no longer exists ` +
            '(its row was removed by retention or the dependency points at a missing job). ' +
            'The package scope is limited to chains the source database still retains.',
            'chain_unresolved'
          )
        }

        const state = String(row.state)
        if (state === 'cancelled') {
          const [name, id] = splitKey(key)
          throw new ResumePackageError(
            `refusing to export chain: prerequisite job ${name}/${id} is cancelled. ` +
            'Cancelled prerequisites never satisfy downstream dependencies; resolve the chain in the source or remove the edge before exporting.',
            'chain_terminal'
          )
        }
        if (state === 'failed') {
          const [name, id] = splitKey(key)
          throw new ResumePackageError(
            `refusing to export chain: prerequisite job ${name}/${id} is in the final "failed" state (retries exhausted). ` +
            'A finally-failed prerequisite cannot be resumed as a condition; retry or repair it in the source first.',
            'chain_terminal'
          )
        }

        if (state === 'completed') {
          // A successful prerequisite is a satisfied condition: omit it and do
          // not walk its own parents (they were satisfied for it to complete).
          satisfied.add(key)
          continue
        }

        if (!metas.has(key)) {
          metas.set(key, metaFromRow(row))
        }
        edgeChildren.push(key)
      }

      if (edgeChildren.length > 0) {
        const edges = await fetchDependencyEdges(tx, schema, edgeChildren)
        const edgesByChild = new Map<string, ResumePackageRef[]>()
        for (const edge of edges) {
          const childKey = refKey(edge.child_name, canonicalUuid(String(edge.child_id)))
          const parent: ResumePackageRef = { name: edge.parent_name, id: canonicalUuid(String(edge.parent_id)) }
          let list = edgesByChild.get(childKey)
          if (!list) {
            list = []
            edgesByChild.set(childKey, list)
          }
          if (!list.some(ref => refKey(ref.name, ref.id) === refKey(parent.name, parent.id))) {
            list.push(parent)
          }
          const parentKey = refKey(parent.name, parent.id)
          if (!queued.has(parentKey)) {
            queued.add(parentKey)
            frontier.push(parentKey)
          }
        }
        for (const childKey of edgeChildren) {
          const meta = metas.get(childKey)
          if (meta) meta.parentsRaw = edgesByChild.get(childKey) ?? []
        }
      }

      options.onProgress?.({ phase: 'walk', jobsDone: metas.size, bytesWritten: sink.bytes })
    }

    // ---- classify edges: included (unfinished) vs satisfied (completed) ----
    let edgeCount = 0
    for (const meta of metas.values()) {
      const remaining: ResumePackageRef[] = []
      for (const parent of meta.parentsRaw) {
        const parentKey = refKey(parent.name, parent.id)
        if (metas.has(parentKey)) {
          remaining.push(parent)
          edgeCount += 1
          const parentMeta = metas.get(parentKey)!
          parentMeta.blocking = true
        } else if (satisfied.has(parentKey)) {
          // Completed prerequisite: condition already met on the source; the
          // target must not wait on or re-run it.
        } else {
          throw new ResumePackageError(
            `internal graph error: edge from ${meta.name}/${meta.id} to ${parent.name}/${parent.id} was neither included nor marked satisfied`,
            'chain_unresolved'
          )
        }
      }
      meta.parents = remaining
    }

    const order = topologicalOrder(metas)

    // ---- write header + records ------------------------------------------
    if (isFileSink) await (sink as FileSink).ready()
    await sink.write(encodeHeader({ packageId, createdAt, schema, jobCount: metas.size, edgeCount }))

    let written = 0
    for (let i = 0; i < order.length; i += dataBatch) {
      options.signal?.throwIfAborted()
      const sliceKeys = order.slice(i, i + dataBatch)
      const sliceMetas = sliceKeys.map(key => metas.get(key)!)
      const dataByKey = await fetchJobDataRows(tx, schema, sliceMetas)

      for (const key of sliceKeys) {
        const meta = metas.get(key)!
        // dataBytes are the canonical JSON bytes from the source; a NULL input
        // is encoded as the JSON literal `null`.
        const dataBytes = dataByKey.get(key) ?? Buffer.from('null', 'utf8')
        await writeJobRecord(sink, meta, dataBytes)
        written += 1
        if (written % GC_HINT_EVERY_RECORDS === 0) gcHint()
        options.onProgress?.({ phase: 'write', jobsDone: written, jobCount: order.length, bytesWritten: sink.bytes })
      }
    }

    await sink.end()
    await tx.rollback()

    const result: ExportResumePackageResult = {
      packageId,
      formatVersion: RESUME_PACKAGE_FORMAT_VERSION,
      byteLength: sink.bytes,
      jobCount: metas.size,
      edgeCount,
      queues: [...new Set(order.map(key => metas.get(key)!.name))].sort(),
      snapshotAt: createdAt,
      jobs: order.map(key => {
        const meta = metas.get(key)!
        return { name: meta.name, id: meta.id }
      })
    }
    if (file) result.file = file
    if (sink.kind === 'buffer') result.buffer = (sink as BufferSink).getBuffer()
    return result
  } catch (err) {
    await tx.rollback().catch(() => {})
    await sink.destroy().catch(() => {})
    if (err instanceof ResumePackageError) throw err
    throw new ResumePackageError(`export resume package failed: ${errorMessage(err)}`, 'invalid_package', { cause: err })
  }
}

// ---------------------------------------------------------------------------
// Import: streaming decode + atomic transactional insert
// ---------------------------------------------------------------------------

interface JobInsertEntry {
  record: DecodedJobRecord
  targetId: string
  dependencyRows: Array<{ child_name: string; child_id: string; parent_name: string; parent_id: string }>
}

function recordToInsertPayload (entry: JobInsertEntry): Record<string, unknown> {
  const { record, targetId, dependencyRows } = entry
  const o = record.options ?? {}
  return {
    id: targetId,
    data: record.data,
    priority: o.priority ?? undefined,
    // No startAfter: every imported job begins a fresh attempt at import time;
    // dependency gating (blocked) keeps downstream work unclaimable.
    singletonKey: o.singletonKey ?? undefined,
    singletonSeconds: undefined,
    groupId: o.groupId ?? undefined,
    groupTier: o.groupTier ?? undefined,
    expireInSeconds: o.expireInSeconds ?? undefined,
    deleteAfterSeconds: o.deleteAfterSeconds ?? undefined,
    retentionSeconds: undefined,
    retryLimit: o.retryLimit ?? undefined,
    retryDelay: o.retryDelay ?? undefined,
    retryBackoff: o.retryBackoff ?? undefined,
    retryDelayMax: o.retryDelayMax ?? undefined,
    heartbeatSeconds: o.heartbeatSeconds ?? undefined,
    deadLetter: o.deadLetter ?? undefined,
    blocked: dependencyRows.length > 0,
    blocking: o.blocking === true,
    pendingDependencies: dependencyRows.length || undefined,
    __traceContext: null
  }
}

export async function importResumePackage (
  context: ResumePackageContext,
  sourceInput: PackageSourceInput,
  options: ImportResumePackageOptions = {}
): Promise<ImportResumePackageResult> {
  const { db, schema } = contextToDb(context)
  options.signal?.throwIfAborted()

  const jobBatchSize = positiveInt(options.jobBatchSize, DEFAULT_JOB_INSERT_BATCH)
  const depBatchSize = positiveInt(options.depBatchSize, DEFAULT_DEP_INSERT_BATCH)
  const notify = options.notify !== false

  const { iterable, cleanup } = await sourceToIterable(sourceInput)
  const reader = new PackageReader(iterable)
  const tx = await beginTransaction(db)

  const mappings: ResumePackageMapping[] = []
  const mappingBySource = new Map<string, ResumePackageMapping>()
  const queueTables = new Map<string, string>()
  const queueNames = new Set<string>()
  let jobBuffer: JobInsertEntry[] = []
  let depBuffer: Array<{ child_name: string; child_id: string; parent_name: string; parent_id: string }> = []
  let totalEdges = 0
  let decodedJobs = 0
  let header: DecodedHeader

  const resolveQueueTable = async (queueName: string): Promise<string> => {
    const cached = queueTables.get(queueName)
    if (cached) return cached
    const { rows } = await tx.executeSql(
      `SELECT table_name FROM ${schema}.queue WHERE name = $1`,
      [queueName]
    )
    const tableName = rows[0]?.table_name
    if (typeof tableName !== 'string' || tableName.length === 0) {
      throw new ResumePackageError(
        `target queue "${queueName}" does not exist in schema "${schema}"; create the same-named ordinary queue first (pg-boss createQueue) and retry the import`,
        'queue_missing'
      )
    }
    queueTables.set(queueName, tableName)
    return tableName
  }

  const flushJobs = async (): Promise<void> => {
    if (jobBuffer.length === 0) return
    const byQueue = new Map<string, Record<string, unknown>[]>()
    for (const entry of jobBuffer) {
      const payload = recordToInsertPayload(entry)
      const list = byQueue.get(entry.record.name) ?? []
      list.push(payload)
      byQueue.set(entry.record.name, list)
    }
    for (const [queueName, payloads] of byQueue) {
      const table = await resolveQueueTable(queueName)
      const sql = plans.insertJobs(schema, { table, name: queueName, returnId: false })
      await tx.executeSql(sql, [JSON.stringify(payloads)])
    }
    jobBuffer = []
  }

  const flushDependencies = async (): Promise<void> => {
    if (depBuffer.length === 0) return
    const rows = depBuffer
    depBuffer = []
    const sql = plans.insertDependencies(schema)
    await tx.executeSql(sql, [JSON.stringify(rows)])
  }

  try {
    header = await readHeader(reader)

    for (let i = 0; i < header.jobCount; i++) {
      options.signal?.throwIfAborted()
      const record = await readJobRecord(reader, i)

      const sourceKey = refKey(record.name, record.id)
      if (mappingBySource.has(sourceKey)) {
        throw new ResumePackageError(
          `invalid package: duplicate job record for source queue "${record.name}" UUID ${record.id}`,
          'invalid_package'
        )
      }

      const targetId = randomUUID()
      const dependencyRows: JobInsertEntry['dependencyRows'] = []
      for (const parent of record.parents) {
        const parentMapping = mappingBySource.get(refKey(parent.name, parent.id))
        if (!parentMapping) {
          throw new ResumePackageError(
            `invalid package record ${i} (queue "${record.name}", job ${record.id}): ` +
            `dependency on ${parent.name}/${parent.id} is missing or ordered after its child; packages must list parents first`,
            'invalid_package'
          )
        }
        dependencyRows.push({
          child_name: record.name,
          child_id: targetId,
          parent_name: parentMapping.target.name,
          parent_id: parentMapping.target.id
        })
      }

      const mapping: ResumePackageMapping = {
        source: { name: record.name, id: record.id },
        target: { name: record.name, id: targetId },
        sourceName: record.name,
        sourceId: record.id,
        targetName: record.name,
        targetId
      }
      mappings.push(mapping)
      mappingBySource.set(sourceKey, mapping)
      queueNames.add(record.name)

      jobBuffer.push({ record, targetId, dependencyRows })
      for (const row of dependencyRows) {
        depBuffer.push(row)
        totalEdges += 1
      }
      decodedJobs += 1

      if (jobBuffer.length >= jobBatchSize) {
        await flushJobs()
        gcHint()
        options.onProgress?.({ phase: 'insert', jobsDone: decodedJobs, jobCount: header.jobCount })
      }
      if (depBuffer.length >= depBatchSize) {
        await flushDependencies()
      }
    }

    // The declared counts must match what the records actually carried.
    if (decodedJobs !== header.jobCount) {
      throw new ResumePackageError(`package job count mismatch: header says ${header.jobCount}, decoded ${decodedJobs}`, 'length_mismatch')
    }
    if (totalEdges !== header.edgeCount) {
      throw new ResumePackageError(`package dependency count mismatch: header says ${header.edgeCount}, records carry ${totalEdges}`, 'length_mismatch')
    }

    // No trailing bytes beyond the final record.
    if (!(await reader.atEnd())) {
      throw new ResumePackageError('invalid package: trailing bytes after the final job record (record length mismatch)', 'length_mismatch')
    }

    await flushJobs()
    await flushDependencies()

    if (notify) {
      for (const queueName of queueNames) {
        await tx.executeSql(plans.notifyQueue(schema, queueName))
      }
    }

    await tx.commit()

    const targets: Record<string, string> = {}
    const targetIdsBySourceId: Record<string, string> = {}
    for (const mapping of mappings) {
      targets[`${mapping.sourceName}:${mapping.sourceId}`] = mapping.targetId
      targetIdsBySourceId[mapping.sourceId] = mapping.targetId
    }

    return {
      packageId: header.packageId,
      formatVersion: header.formatVersion,
      jobCount: mappings.length,
      edgeCount: totalEdges,
      queues: [...queueNames].sort(),
      jobs: mappings,
      mappings: mappingBySource,
      targets,
      targetIdsBySourceId
    }
  } catch (err) {
    await tx.rollback().catch(() => {})
    if (err instanceof ResumePackageError) throw err
    throw new ResumePackageError(`import resume package failed: ${errorMessage(err)}`, 'invalid_package', { cause: err })
  } finally {
    await reader.close().catch(() => {})
    await cleanup?.().catch(() => {})
  }
}
