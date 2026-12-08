import { createHash } from 'node:crypto'
import { Coordinator } from './coordinator.ts'
import { QueueStore } from './queueStore.ts'
import { ServiceError } from './types.ts'
import type { Claim, Side, WorkerRuntimeConfig } from './types.ts'

// Worker: polls ONE side's pg-boss queue and turns local deliveries into fenced render work.
//
// Claim flow per local job:
//   fetch local envelope -> coordinator.claim(jobKey, side)
//     side-not-allowed : this side no longer owns claims; locally requeue (fail+retry) so the copy
//                        on the owning side drives the job; nothing is recorded here.
//     existing claim   : same side re-fetching its own delivery gets the same epoch/token back.
//     expired claim    : epoch+1 is minted for whoever asks; the old token is fenced forever.
//
// While the handler runs, a heartbeat renews the coordinator lease. A renew rejection means another
// side re-claimed after expiry: the handler is aborted and every later settle from this attempt is
// refused by the coordinator fence (not-current-claim), guaranteeing only the current claim wins.

export interface RenderContext {
  jobKey: string
  side: Side
  /** When true, the worker suppresses heartbeats for this attempt so its coordinator lease lapses. */
  stall: boolean
  signal: AbortSignal
}

export type RenderFn = (ctx: RenderContext) => Promise<unknown>

export interface WorkerOptions {
  side: Side
  queue: QueueStore
  coordinator: Coordinator
  config: WorkerRuntimeConfig
  /** Injectable render function; defaults to a CPU-light hash over the stable job number. */
  render?: RenderFn
  /** Fraction of handlers that freeze heartbeats, modeling a stalled worker whose lease expires. */
  stallRate?: number
}

export class Worker {
  private running = false
  private pollTimer: NodeJS.Timeout | null = null
  private observedConfigVersion = 0
  private config: WorkerRuntimeConfig
  private forceStallOnce = false
  readonly stats = {
    fetched: 0,
    claimsGranted: 0,
    claimsReused: 0,
    sideNotAllowed: 0,
    renewals: 0,
    renewFailures: 0,
    /** Settles refused by the coordinator epoch/token fence after a cross-side re-claim. */
    fencedCompletions: 0,
    completed: 0,
    requeued: 0,
    reloads: 0,
    /** Local delivery arrived before control-plane registration; requeued for self-healing. */
    unknownJobRequeues: 0,
    /** Genuine faults that are not a classified, recoverable path. */
    unexpectedErrors: 0
  }
  constructor (private readonly opts: WorkerOptions) {
    this.config = { ...opts.config }
  }

  get side (): Side {
    return this.opts.side
  }

  get currentConfig (): WorkerRuntimeConfig {
    return { ...this.config }
  }

  /** Replace the render function at runtime (used by deterministic re-claim tests). */
  setRender (render: RenderFn): void {
    this.opts.render = render
  }

  /** Make exactly the next fetched attempt suppress heartbeats, so its coordinator lease lapses. */
  stallNext (): void {
    this.forceStallOnce = true
  }

  start (): void {
    if (this.running) return
    this.running = true
    this.pollTimer = setInterval(() => { void this.tick() }, this.config.pollIntervalMs)
    // Immediate first tick plus a watcher that smooth-reloads when the coordinator version bumps.
    void this.tick()
    void this.watchConfig()
  }

  async stop (): Promise<void> {
    this.running = false
    if (this.pollTimer) clearInterval(this.pollTimer)
    this.pollTimer = null
    // Unblock any in-flight render/heartbeat so the drain below cannot wait on a long stalled render.
    for (const controller of this.activeControllers) controller.abort()
    // Let in-flight handlers finish; they keep fencing semantics while draining.
    await Promise.allSettled([...this.inFlight].map(p => p))
  }

  private readonly inFlight = new Set<Promise<unknown>>()
  private readonly activeControllers = new Set<AbortController>()

  private async watchConfig (): Promise<void> {
    while (this.running) {
      try {
        const version = await this.opts.coordinator.getConfigVersion()
        if (this.observedConfigVersion !== 0 && version !== this.observedConfigVersion) {
          // Smooth reload: pick up new runtime parameters without dropping any in-flight claim.
          const reloaded = await this.loadRuntimeConfig()
          if (reloaded) this.stats.reloads++
        }
        this.observedConfigVersion = version
      } catch {
        // A failed config poll must never kill the worker; the next poll retries.
      }
      await new Promise(resolve => setTimeout(resolve, Math.max(100, this.config.pollIntervalMs)))
    }
  }

  /**
   * Runtime config source. In production this would be the same config key the operator bumps
   * during the migration; here it is derived from the coordinator's reload payload with safe
   * defaults, so a reload never produces an invalid worker configuration.
   */
  private async loadRuntimeConfig (): Promise<boolean> {
    const patch = this.opts.coordinator.getLastReload()
    const next: WorkerRuntimeConfig = { ...this.config }
    let changed = false
    for (const key of ['batchSize', 'pollIntervalMs', 'heartbeatMs', 'renderMs'] as const) {
      const value = patch[key]
      if (typeof value === 'number' && Number.isFinite(value) && value > 0 && value !== next[key]) {
        next[key] = value
        changed = true
      }
    }
    if (changed) {
      this.config = next
      if (this.pollTimer) {
        clearInterval(this.pollTimer)
        this.pollTimer = setInterval(() => { void this.tick() }, next.pollIntervalMs)
      }
    }
    return changed
  }

  private async tick (): Promise<void> {
    if (!this.running) return
    let jobs
    try {
      jobs = await this.opts.queue.fetch(this.config.batchSize)
    } catch (err) {
      // Fetch must surface real outages; the caller treats them as a serving failure to retry,
      // never as a silent empty queue.
      this.stats.unexpectedErrors++
      throw err
    }

    for (const job of jobs) {
      this.stats.fetched++
      const task = this.process(job)
      this.inFlight.add(task)
      void task.finally(() => this.inFlight.delete(task))
    }
  }

  private async process (job: Awaited<ReturnType<QueueStore['fetch']>>[number]): Promise<void> {
    const envelope = job.data
    const localId = job.id
    const attempt = job.retryCount

    let outcome
    try {
      outcome = await this.opts.coordinator.claim(envelope.jobKey, this.opts.side)
    } catch (err) {
      if (err instanceof ServiceError && err.code === 'unknown-job') {
        // A local delivery raced ahead of its control-plane registration. This is a recoverable
        // transient: requeue locally and the (idempotent) ingress redelivery path repairs it.
        this.stats.unknownJobRequeues++
        await this.safeLocalFail(localId, attempt, err)
        return
      }
      // Anything else is a genuine fault worth surfacing as an unexpected serving failure.
      this.stats.unexpectedErrors++
      await this.safeLocalFail(localId, attempt, err as Error)
      return
    }

    if (!outcome.ok) {
      if (outcome.reason === 'side-not-allowed') this.stats.sideNotAllowed++
      this.stats.requeued++
      // Local requeue without taking a coordinator claim:
      //  - side-not-allowed: this side's ownership window is closed; the owning side's copy wins.
      //  - claimed-elsewhere: a live claim on the other side owns the job for now.
      // Both requeue the local delivery so it can be reconsidered after the owner's lease passes.
      await this.safeLocalFail(localId, attempt, new Error(`claim ${outcome.reason} on ${this.opts.side}`))
      return
    }

    const claim = outcome.claim
    // epoch 1 is a first-ever claim; anything higher is either a same-side re-fetch (same epoch)
    // or a re-claim after lease expiry (a new, fencing epoch).
    if (claim.epoch === 1) this.stats.claimsGranted++
    else this.stats.claimsReused++

    const controller = new AbortController()
    this.activeControllers.add(controller)
    // A custom render may force this attempt to stall; otherwise the configured random rate decides.
    const forcedStall = this.forceStallOnce === true
    this.forceStallOnce = false
    const stall = forcedStall || Math.random() < (this.opts.stallRate ?? 0)
    const heartbeat = this.startHeartbeat(claim, controller, stall)

    try {
      const render = this.opts.render ?? defaultRender
      const output = await render({ jobKey: envelope.jobKey, side: this.opts.side, stall, signal: controller.signal })

      try {
        await this.opts.coordinator.complete(claim, output)
      } catch (err) {
        if (err instanceof ServiceError && err.code === 'not-current-claim') {
          // Superseded by a re-claim after lease expiry. This result is refused by design; the
          // current claimant produces the one accepted result.
          this.stats.fencedCompletions++
          await this.safeLocalFail(localId, attempt, err)
          return
        }
        throw err
      }

      // Authoritative result is durable; settle the local copy with its attempt fence. A no-op
      // because the local attempt already moved on is fine.
      await this.opts.queue.complete(localId, attempt, output).catch(() => {})
      this.stats.completed++
    } catch (err) {
      if ((err as Error).name === 'AbortError') {
        this.stats.requeued++
        await this.safeLocalFail(localId, attempt, err as Error)
      } else {
        this.stats.unexpectedErrors++
        await this.safeLocalFail(localId, attempt, err as Error)
      }
    } finally {
      controller.abort()
      this.activeControllers.delete(controller)
      await heartbeat
    }
  }

  private startHeartbeat (claim: Claim, controller: AbortController, frozen: boolean): Promise<void> {
    if (frozen) {
      // A stalled worker: no renewals at all, so the coordinator lease expires and another side
      // re-claims. Its eventual settle must be fenced.
      return new Promise(resolve => {
        const timer = setInterval(() => {
          if (!this.running || controller.signal.aborted) {
            clearInterval(timer)
            resolve()
          }
        }, this.config.heartbeatMs)
      })
    }

    return new Promise(resolve => {
      const timer = setInterval(async () => {
        if (!this.running || controller.signal.aborted) {
          clearInterval(timer)
          resolve()
          return
        }
        try {
          await this.opts.coordinator.renew(claim)
          this.stats.renewals++
        } catch (err) {
          if (err instanceof ServiceError && err.code === 'not-current-claim') {
            this.stats.renewFailures++
            clearInterval(timer)
            controller.abort()
            resolve()
          }
        }
      }, this.config.heartbeatMs)
    })
  }

  private async safeLocalFail (localId: string, attempt: number, err: Error): Promise<void> {
    try {
      await this.opts.queue.fail(localId, attempt, err)
    } catch {
      // Attempt-fence no-op (the local attempt already moved on) is expected; anything else would
      // surface on the next fetch, so it is not counted as a serving failure here.
    }
  }
}

async function defaultRender (ctx: RenderContext): Promise<unknown> {
  // A stalled render deliberately runs long (well past both leases) without heartbeating, so the
  // other side can re-claim it at a higher epoch. Normal renders are short and finish in one lease.
  const ms = ctx.stall ? 4_000 : 30 + Math.floor(Math.random() * 250)
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(resolve, ms)
    ctx.signal.addEventListener('abort', () => {
      clearTimeout(timer)
      reject(Object.assign(new Error('aborted: claim superseded'), { name: 'AbortError' }))
    }, { once: true })
  })
  return {
    renderedBy: createHash('sha256').update(ctx.jobKey).digest('hex').slice(0, 16),
    durationMs: ms
  }
}
