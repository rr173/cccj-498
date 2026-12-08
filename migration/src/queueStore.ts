import { randomUUID } from 'node:crypto'
import { PGlite } from '@electric-sql/pglite'
import { PgBoss, fromPglite } from '../../src/index.ts'
import type { QueueEnvelope, Side } from './types.ts'

// One pg-boss-backed PostgreSQL queue. In production each side is an independent database cluster;
// here each side is an independent embedded PGlite instance, with zero shared state. A local job id
// is only ever meaningful inside its own side: envelopes carry the stable jobKey, and every result
// is keyed by it, so identical local ids across the two databases can never alias different jobs.

export interface QueueStoreOptions {
  /** pg-boss queue/table name. */
  queueName: string
  /**
   * Local pg-boss lease. Kept longer than the coordinator lease so the coordinator's cross-database
   * fence is the authority; pg-boss's own attempt fence remains a second line of defense.
   */
  expireInSeconds: number
  retryLimit: number
  /** Backoff between local requeues (side-not-allowed / claimed-elsewhere), avoids hot loops. */
  retryDelaySeconds: number
}

export class QueueStore {
  readonly pglite: PGlite
  readonly boss: PgBoss
  readonly localIds = new Set<string>()

  constructor (readonly side: Side, private readonly options: QueueStoreOptions) {
    this.pglite = new PGlite()
    this.boss = new PgBoss({
      backend: 'pglite',
      db: fromPglite(this.pglite),
      // Deterministic stress runs: no internal supervisor reaper competing with our lease logic.
      supervise: false,
      schedule: false
    })
  }

  async start (): Promise<void> {
    this.boss.on('error', () => {})
    await this.boss.start()
    await this.boss.createQueue(this.options.queueName)
  }

  /** Dual-write sink. Idempotent on the local id so at-least-once redelivery never duplicates. */
  async enqueue (envelope: QueueEnvelope, localId: string): Promise<{ duplicated: boolean }> {
    try {
      // pg-boss's insert plan is ON CONFLICT DO NOTHING: a redelivered local id inserts nothing
      // and send() resolves null instead of throwing 23505. Both shapes are the replay path.
      const id = await this.boss.send(this.options.queueName, envelope, {
        id: localId,
        expireInSeconds: this.options.expireInSeconds,
        retryLimit: this.options.retryLimit,
        retryDelay: this.options.retryDelaySeconds
      })

      if (id === null) return { duplicated: true }

      this.localIds.add(localId)
      return { duplicated: false }
    } catch (err: any) {
      if (err?.code === '23505') return { duplicated: true }
      throw err
    }
  }

  /** Fetch up to batchSize local jobs; returns [] on an empty queue without throwing. */
  async fetch (batchSize: number) {
    return await this.boss.fetch<QueueEnvelope>(this.options.queueName, {
      batchSize,
      includeMetadata: true
    })
  }

  /** Local settle. The attempt fence ({id, retryCount}) makes a stale local settle a no-op. */
  async complete (localId: string, retryCount: number, output: unknown): Promise<void> {
    await this.boss.complete(
      this.options.queueName,
      { id: localId, retryCount },
      output as object
    )
  }

  async fail (localId: string, retryCount: number, error: Error): Promise<void> {
    await this.boss.fail(this.options.queueName, { id: localId, retryCount }, error)
  }

  /** Read a local row directly (used to observe re-claim after local expiry). */
  async getLocalJob (localId: string) {
    return await this.boss.getJobById<QueueEnvelope>(this.options.queueName, localId)
  }

  async stop (): Promise<void> {
    await this.boss.stop({ graceful: false })
    await this.pglite.close()
  }
}

export function newLocalId (): string {
  return randomUUID()
}
