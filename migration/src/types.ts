// Shared domain types for the online queue-migration project.
//
// The system moves live render jobs from an OLD pg-boss-backed PostgreSQL queue to a NEW one while
// customers keep submitting through a separate broker (RabbitMQ in production, an in-process broker
// in these tests). Every public identifier in this file is deliberately independent of the local
// ids the two PostgreSQL databases hand out: those ids can overlap across databases, so they must
// never be used to correlate the same logical job or to key a result.

/** The two queue databases. Values are persisted as text and compared verbatim. */
export type Side = 'old' | 'new'

/**
 * Migration phases of the claim-ownership state machine.
 *
 * - old-only: only OLD-side workers may acquire claims (pre-migration steady state).
 * - draining: claims stay OLD-side; jobs still unclaimed after cutover are drained by NEW workers
 *   once their OLD-side lease is gone. NEW-side claims are allowed, so this is the switch moment.
 * - new-only: only NEW-side workers may acquire claims (post-migration steady state).
 */
export type Phase = 'old-only' | 'draining' | 'new-only'

/** Lifecycle of one logical job as recorded by the coordinator. */
export type JobState = 'accepted' | 'claimed' | 'completed'

/** A render request as it travels through the customer-facing broker. */
export interface RenderRequest {
  /** Stable, globally unique logical job number, assigned once at ingress. Key of every result. */
  jobKey: string
  /** Opaque render payload. */
  payload: Record<string, unknown>
}

/** The envelope the ingress writes into both pg-boss queues. */
export interface QueueEnvelope {
  jobKey: string
  payload: Record<string, unknown>
  /** Side the envelope was written for, embedded so a worker never has to infer it. */
  origin: Side
}

/** A claim record handed out by the coordinator. */
export interface Claim {
  jobKey: string
  side: Side
  /** Monotone fencing epoch. Every re-claim gets a strictly larger one. */
  epoch: number
  /** Token the worker must present on every renew/complete/fail. */
  token: string
  leaseExpiresAt: number
}

/** One durable result, keyed by the stable job number. */
export interface JobResult {
  jobKey: string
  state: JobState
  side: Side | null
  epoch: number | null
  output: unknown
  completedAt: number | null
}

/** Error codes the service surfaces. Callers retry only on transient ones. */
export type ServiceErrorCode =
  | 'not-current-claim'
  | 'unknown-job'
  | 'side-not-allowed'
  | 'not-claimed'
  | 'bad-phase'
  | 'unavailable'
  | 'job-not-completed'
  | 'archive-conflict'
  | 'already-archived'
  | 'invalid-archive-request'
  | 'archive-corrupt'

export class ServiceError extends Error {
  readonly code: ServiceErrorCode
  readonly retryable: boolean

  constructor (code: ServiceErrorCode, message: string, retryable = false) {
    super(message)
    this.name = 'ServiceError'
    this.code = code
    this.retryable = retryable
  }
}

/** Result of a claim attempt. */
export type ClaimOutcome =
  | { ok: true, claim: Claim }
  | { ok: false, reason: 'side-not-allowed' | 'claimed-elsewhere' | 'unavailable' }

/** Snapshot of coordinator state used by tests and the switch controller. */
export interface CoordinatorSnapshot {
  phase: Phase
  configVersion: number
  jobs: number
  claims: number
  results: number
  /** Result rows whose body storage has been released into the archive. */
  archivedJobs: number
  /** Accepted archive batches. */
  archiveBatches: number
}

/** Runtime tunables for one side's worker, reloadable online via the config-version watcher. */
export interface WorkerRuntimeConfig {
  batchSize: number
  pollIntervalMs: number
  heartbeatMs: number
  /** Base render duration; individual jobs jitter above it, some beyond one lease. */
  renderMs: number
}

// ---------------------------------------------------------------------------
// Result archiving
//
// Confirmed results accumulate in the coordinator database. Operations moves a batch of them,
// keyed by an archive batch id, into a self-contained local directory that can be carried away and
// opened offline (no render service, no queue/coordinator database). The coordinator keeps the
// completion identity and metadata afterwards; only the result body (migration_results.output) is
// released there, and stable-job-number queries still return the identical full result because the
// coordinator transparently reads the body back from the archive.
// ---------------------------------------------------------------------------

/**
 * One frame member as persisted in the archive log. A job appearing in a second batch stores only a
 * reference to the batch that owns its single inline body, so shared jobs across batches never
 * carry (or drift between) two copies.
 */
export type ArchiveFrameMember =
  | { jobKey: string, result: JobResult }
  | { jobKey: string, ref: string }

/** One member of an archive batch: the stable job number plus its full confirmed result. */
export interface ArchiveMember {
  jobKey: string
  result: JobResult
}

/** Acknowledgement returned when an archive batch is durably committed. */
export interface ArchiveReceipt {
  batchId: string
  /** Member job keys in the batch's canonical stored order (submission order, de-duplicated). */
  jobKeys: string[]
  memberCount: number
  /** Segment file holding this batch's committed frame. */
  segment: string
  /** Monotone position of the batch frame inside the whole log. */
  seq: number
  /** True when an identical request had already been committed (idempotent replay). */
  replayed: boolean
}

/** One member as read back from an offline archive directory. */
export interface ArchiveEntry {
  batchId: string
  seq: number
  result: JobResult
}

/**
 * Read transaction over an archive directory. It pins the committed view that existed when the
 * transaction was opened: later batch commits and online compaction never change what it sees, and
 * it can never observe a half-written batch. Multiple readers coexist and never block writers.
 */
export interface ArchiveReadTransaction {
  /** Committed view generation this transaction pins. */
  readonly generation: number
  /** All committed batch ids in commit order. */
  listBatchIds (): string[]
  /** Full member list (stable job numbers) of one batch, in canonical order. */
  listMembers (batchId: string): string[]
  /** Read one member's full result. Throws 'unknown-job' for an unknown batch/job. */
  read (batchId: string, jobKey: string): JobResult
  /** Read every member of a batch as { jobKey, result } pairs, in canonical order. */
  readBatch (batchId: string): ArchiveMember[]
  /** Release the pinned view. After close() the transaction must not be used. */
  close (): void
}
