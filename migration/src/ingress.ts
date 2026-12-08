import { Coordinator } from './coordinator.ts'
import { QueueStore } from './queueStore.ts'
import type { RenderRequest, Side } from './types.ts'

// Ingress: consumes customer render requests from the independent broker and dual-writes them.
//
// Order of operations on every (possibly redelivered) request:
//   1. coordinator.acceptJob(jobKey)  — idempotent logical registration, source of truth
//   2. OLD queue enqueue, then NEW queue enqueue — each idempotent on its own local id
//
// Local ids are derived deterministically (uuid5-style hash) from jobKey+side rather than random,
// because broker redelivery must hit the SAME local id for enqueue idempotency instead of silently
// creating a second copy of the envelope. The two sides use different namespaces, so even an id
// collision inside one database cannot point at a different logical job.

import { createHash } from 'node:crypto'

function deterministicLocalId (jobKey: string, side: Side): string {
  // UUID v5 shape (13 hex nibbles prefix + version/variant bits) from a SHA-1 digest.
  const digest = createHash('sha1').update(`render-migration:${side}:${jobKey}`).digest('hex')
  return [
    digest.slice(0, 8),
    digest.slice(8, 12),
    `5${digest.slice(13, 16)}`,
    `8${digest.slice(17, 20)}`,
    digest.slice(20, 32)
  ].join('-')
}

export interface IngressOptions {
  /** Retry budget per side before the broker message is nacked for redelivery. */
  maxAttempts?: number
  retryDelayMs?: number
}

export class Ingress {
  private readonly maxAttempts: number
  private readonly retryDelayMs: number
  readonly stats = {
    accepted: 0,
    replays: 0,
    oldEnqueued: 0,
    newEnqueued: 0,
    brokerNacks: 0,
    unexpectedErrors: 0
  }

  constructor (
    private readonly coordinator: Coordinator,
    private readonly oldQueue: QueueStore,
    private readonly newQueue: QueueStore,
    options: IngressOptions = {}
  ) {
    this.maxAttempts = options.maxAttempts ?? 5
    this.retryDelayMs = options.retryDelayMs ?? 20
  }

  /**
   * Handle one broker delivery. Throws only after exhausting retries, in which case the broker
   * nacks and redelivers; duplicate deliveries of an already fully-ingested jobKey are idempotent.
   */
  async handle (request: RenderRequest): Promise<void> {
    const seenBefore = await this.coordinator.existsJob(request.jobKey)

    let attempt = 0
    for (;;) {
      try {
        await this.coordinator.acceptJob(request.jobKey)

        const oldResult = await this.oldQueue.enqueue(
          { jobKey: request.jobKey, payload: request.payload, origin: 'old' },
          deterministicLocalId(request.jobKey, 'old')
        )
        const newResult = await this.newQueue.enqueue(
          { jobKey: request.jobKey, payload: request.payload, origin: 'new' },
          deterministicLocalId(request.jobKey, 'new')
        )

        if (!oldResult.duplicated) this.stats.oldEnqueued++
        if (!newResult.duplicated) this.stats.newEnqueued++

        if (seenBefore) this.stats.replays++
        else this.stats.accepted++
        return
      } catch (err) {
        attempt++
        if (attempt >= this.maxAttempts) {
          this.stats.brokerNacks++
          throw err
        }
        await new Promise(resolve => setTimeout(resolve, this.retryDelayMs * attempt))
      }
    }
  }
}
