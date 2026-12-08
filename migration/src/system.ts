import { PGlite } from '@electric-sql/pglite'
import { ArchiveStore } from './archiveStore.ts'
import { InMemoryBroker } from './broker.ts'
import { Coordinator } from './coordinator.ts'
import { Ingress } from './ingress.ts'
import { QueueStore } from './queueStore.ts'
import { RenderService } from './service.ts'
import { Worker } from './worker.ts'
import type { Phase, Side, WorkerRuntimeConfig } from './types.ts'

// MigrationSystem: composition root wiring the independent broker, two independent pg-boss
// databases, the coordinator control plane, the dual-write ingress, the per-side workers and the
// serving facade. All components start and stop explicitly so a stress run is fully deterministic.

export interface SystemOptions {
  queueName?: string
  /** Coordinator cross-database lease. Short so re-claims are observable inside the test window. */
  leaseMs?: number
  /** Local pg-boss lease; deliberately longer than the coordinator lease. */
  expireInSeconds?: number
  retryLimit?: number
  /** Backoff between local requeues (side-not-allowed / claimed-elsewhere). */
  retryDelaySeconds?: number
  oldWorker: WorkerRuntimeConfig
  newWorker: WorkerRuntimeConfig
  stallRate?: number
  /**
   * Persistent directory for the coordinator control-plane database. Omit for the default
   * in-memory PGlite; supply a path for crash/restart scenarios that reopen the same durable state.
   */
  controlDataDir?: string
  /**
   * Portable local archive directory. When supplied, the system opens (creating if needed) the
   * result archive and attaches it to the coordinator. The same directory can later be reopened
   * standalone with ArchiveStore.open() and read fully offline.
   */
  archiveDir?: string
  /** Size threshold for archive segment rollover / compaction tests. */
  archiveMaxSegmentBytes?: number
  /** Fault injection forwarded to the archive store (one-shot). */
  archiveFaults?: { tearNextAppend?: boolean, crashBeforeManifest?: boolean }
}

const DEFAULTS = {
  queueName: 'renders',
  leaseMs: 1_500,
  expireInSeconds: 30,
  retryLimit: 100,
  retryDelaySeconds: 1
}

export class MigrationSystem {
  readonly broker = new InMemoryBroker()
  readonly controlDb: PGlite
  readonly coordinator: Coordinator
  readonly oldQueue: QueueStore
  readonly newQueue: QueueStore
  readonly ingress: Ingress
  readonly service: RenderService
  readonly workers: Record<Side, Worker>
  /** Archive handle; null when the system was constructed without an archive directory. */
  archive: ArchiveStore | null = null
  private readonly archiveDir?: string
  private readonly archiveMaxSegmentBytes?: number
  private readonly archiveFaults?: SystemOptions['archiveFaults']
  private consumerIds: number[] = []
  private started = false

  constructor (options: SystemOptions) {
    const settings = { ...DEFAULTS, ...options }
    this.controlDb = options.controlDataDir
      ? new PGlite(options.controlDataDir)
      : new PGlite()
    this.coordinator = new Coordinator(this.controlDb, { leaseMs: settings.leaseMs })
    this.archiveDir = options.archiveDir
    this.archiveMaxSegmentBytes = options.archiveMaxSegmentBytes
    this.archiveFaults = options.archiveFaults
    this.oldQueue = new QueueStore('old', {
      queueName: settings.queueName,
      expireInSeconds: settings.expireInSeconds,
      retryLimit: settings.retryLimit,
      retryDelaySeconds: settings.retryDelaySeconds
    })
    this.newQueue = new QueueStore('new', {
      queueName: settings.queueName,
      expireInSeconds: settings.expireInSeconds,
      retryLimit: settings.retryLimit,
      retryDelaySeconds: settings.retryDelaySeconds
    })
    this.ingress = new Ingress(this.coordinator, this.oldQueue, this.newQueue)
    this.service = new RenderService(this.broker, this.coordinator, this.ingress)
    this.workers = {
      old: new Worker({
        side: 'old',
        queue: this.oldQueue,
        coordinator: this.coordinator,
        config: options.oldWorker,
        stallRate: options.stallRate
      }),
      new: new Worker({
        side: 'new',
        queue: this.newQueue,
        coordinator: this.coordinator,
        config: options.newWorker,
        stallRate: options.stallRate
      })
    }
  }

  async start (): Promise<void> {
    if (this.started) return
    await this.coordinator.start()

    if (this.archiveDir) {
      this.archive = await ArchiveStore.open(this.archiveDir, {
        maxSegmentBytes: this.archiveMaxSegmentBytes,
        tearNextAppend: this.archiveFaults?.tearNextAppend,
        crashBeforeManifest: this.archiveFaults?.crashBeforeManifest
      })
      await this.coordinator.attachArchive(this.archive)
    }

    await this.oldQueue.start()
    await this.newQueue.start()

    // Two ingress consumers model independent receiver replicas; each handles redeliveries safely.
    for (let i = 0; i < 2; i++) {
      const { consumerId } = this.broker.subscribe(
        request => this.ingress.handle(request),
        4
      )
      this.consumerIds.push(consumerId)
    }

    this.workers.old.start()
    this.started = true
  }

  /**
   * Drive the ownership state machine online while jobs keep flowing.
   *
   * old-only -> draining : start NEW-side workers; both sides may claim per the coordinator gate.
   * draining -> new-only  : stop OLD workers first (in-flight local jobs are requeued), then flip
   *                         the phase so no OLD-side claim can ever be granted afterward.
   */
  async switchTo (phase: Phase): Promise<number> {
    const current = await this.coordinator.getPhase()
    const order: Phase[] = ['old-only', 'draining', 'new-only']
    if (order.indexOf(phase) <= order.indexOf(current)) {
      // Idempotent/no-op switches still bump nothing; same-phase call is harmless.
      if (phase === current) return await this.coordinator.getConfigVersion()
      throw new Error(`phase cannot move backwards: ${current} -> ${phase}`)
    }

    if (phase === 'draining' || current === 'old-only') {
      this.workers.new.start()
    }

    if (phase === 'new-only') {
      await this.workers.old.stop()
    }

    return await this.coordinator.setPhase(phase)
  }

  /** Operator smooth-reload: new runtime params propagate to both workers via config-version watch. */
  async reload (patch: Partial<WorkerRuntimeConfig>): Promise<number> {
    return await this.coordinator.reloadConfig(patch)
  }

  async getPhase (): Promise<Phase> {
    return await this.coordinator.getPhase()
  }

  /** Test helper: stop one worker abruptly (crash simulation) without touching the queue. */
  async crashWorker (side: Side): Promise<void> {
    await this.workers[side].stop()
  }

  /**
   * Online archive log compaction: rewrites live frames into one fresh segment and reclaims
   * superseded files once old read transactions close. Serving, queries and new archive commits
   * stay available throughout; readers keep their pinned view.
   */
  async compactArchive (): Promise<{ generation: number, retiredSegments: string[] }> {
    if (!this.archive) {
      throw new Error('this system has no archive directory configured')
    }
    return await this.archive.compact()
  }

  async stop (): Promise<void> {
    if (!this.started) return
    this.consumerIds.splice(0).forEach(id => this.broker.unsubscribe(id))
    await Promise.allSettled([
      this.workers.old.stop(),
      this.workers.new.stop()
    ])
    await this.oldQueue.stop()
    await this.newQueue.stop()
    if (this.archive) await this.archive.close()
    await this.controlDb.close()
    this.started = false
  }
}
