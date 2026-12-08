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
}

/** Runtime tunables for one side's worker, reloadable online via the config-version watcher. */
export interface WorkerRuntimeConfig {
  batchSize: number
  pollIntervalMs: number
  heartbeatMs: number
  /** Base render duration; individual jobs jitter above it, some beyond one lease. */
  renderMs: number
}
