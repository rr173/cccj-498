import { randomUUID } from 'node:crypto'
import type { PGliteLike } from '../../src/adapters/pglite.ts'
import { ServiceError } from './types.ts'
import type { Claim, ClaimOutcome, CoordinatorSnapshot, JobResult, JobState, Phase, Side } from './types.ts'

// Coordinator: the independent control-plane database that owns migration truth.
//
// It is deliberately a *third* database, separate from both pg-boss queue databases, so no queue
// database is ever authoritative about cross-database identity. All fencing decisions are plain
// SQL transactions here; the queue databases only provide delivery and their local attempt fence.
//
// Tables:
//   migration_config : single-row phase + monotonically increasing config version
//   migration_jobs   : one row per logical job, keyed by the stable jobKey
//   migration_claims : zero-or-one live claim per job; epoch is the cross-database fence
//   migration_results: exactly-once result store, unique on jobKey
//
// The embedded PGlite is single-connection, so every multi-statement operation runs inside one
// transaction and a JS-level mutex additionally serializes callers, matching the row-lock semantics
// a pooled PostgreSQL deployment would get from SELECT ... FOR UPDATE.

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS migration_config (
  id             integer PRIMARY KEY DEFAULT 1,
  phase          text NOT NULL,
  config_version bigint NOT NULL,
  CHECK (id = 1)
);
INSERT INTO migration_config (id, phase, config_version)
VALUES (1, 'old-only', 1)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS migration_jobs (
  job_key      text PRIMARY KEY,
  state        text NOT NULL,
  accepted_at  bigint NOT NULL,
  CHECK (state IN ('accepted', 'claimed', 'completed'))
);

CREATE TABLE IF NOT EXISTS migration_claims (
  job_key         text PRIMARY KEY REFERENCES migration_jobs(job_key),
  side            text NOT NULL,
  epoch           bigint NOT NULL,
  token           text NOT NULL,
  lease_expires_at bigint NOT NULL,
  settled         boolean NOT NULL DEFAULT false,
  CHECK (side IN ('old', 'new'))
);

CREATE TABLE IF NOT EXISTS migration_results (
  job_key      text PRIMARY KEY REFERENCES migration_jobs(job_key),
  side         text,
  epoch        bigint,
  output       jsonb,
  completed_at bigint NOT NULL
);
`

export interface CoordinatorOptions {
  leaseMs: number
  /** Injectable clock for deterministic tests. */
  now?: () => number
}

export class Coordinator {
  private mutex: Promise<unknown> = Promise.resolve()
  private readonly now: () => number
  readonly leaseMs: number

  constructor (private readonly db: PGliteLike, options: CoordinatorOptions) {
    this.now = options.now ?? Date.now
    this.leaseMs = options.leaseMs
  }

  async start (): Promise<void> {
    await this.db.exec(SCHEMA_SQL)
  }

  // Serialize a block against every other coordinator mutation/transaction.
  private async locked<T> (fn: () => Promise<T>): Promise<T> {
    const previous = this.mutex
    let release!: () => void
    this.mutex = new Promise<void>(resolve => { release = resolve })
    await previous.catch(() => {})
    try {
      return await fn()
    } finally {
      release()
    }
  }

  async getPhase (): Promise<Phase> {
    return await this.locked(async () => {
      const { rows } = await this.db.query<{ phase: Phase }>(
        'SELECT phase FROM migration_config WHERE id = 1'
      )
      return rows[0].phase
    })
  }

  async getConfigVersion (): Promise<number> {
    return await this.locked(async () => {
      const { rows } = await this.db.query<{ config_version: string }>(
        'SELECT config_version FROM migration_config WHERE id = 1'
      )
      return Number(rows[0].config_version)
    })
  }

  /**
   * Register a logical job. Idempotent: redelivery from the broker (at-least-once) or dual-write
   * retries may present the same jobKey any number of times; the first registration wins and the
   * call never errors for a duplicate.
   */
  async acceptJob (jobKey: string): Promise<void> {
    await this.locked(async () => {
      await this.db.query(
        `INSERT INTO migration_jobs (job_key, state, accepted_at)
         VALUES ($1, 'accepted', $2)
         ON CONFLICT (job_key) DO NOTHING`,
        [jobKey, this.now()]
      )
    })
  }

  /**
   * Atomically acquire a claim for a job on behalf of a side.
   *
   * Ownership gate: OLD may claim only in old-only/draining, NEW only in draining/new-only.
   * Fence: an existing, unexpired claim is returned as-is (a fetch that races the same side must
   * not mint a second epoch); an expired claim is replaced with epoch+1 and a new token, which
   * permanently fences every token from the stale attempt on either database.
   */
  async claim (jobKey: string, side: Side): Promise<ClaimOutcome> {
    return await this.locked(async () => {
      try {
        await this.db.query('BEGIN')
        const phase = (await this.db.query<{ phase: Phase }>(
          'SELECT phase FROM migration_config WHERE id = 1'
        )).rows[0].phase

        const allowed = side === 'old'
          ? phase === 'old-only' || phase === 'draining'
          : phase === 'draining' || phase === 'new-only'

        if (!allowed) {
          await this.db.query('ROLLBACK')
          return { ok: false, reason: 'side-not-allowed' }
        }

        const job = (await this.db.query<{ state: JobState }>(
          'SELECT state FROM migration_jobs WHERE job_key = $1',
          [jobKey]
        )).rows[0]

        if (!job) {
          await this.db.query('ROLLBACK')
          throw new ServiceError('unknown-job', `no registered job ${jobKey}`)
        }

        if (job.state === 'completed') {
          await this.db.query('ROLLBACK')
          return { ok: false, reason: 'unavailable' }
        }

        const existing = (await this.db.query<{
          side: Side, epoch: string, token: string, lease_expires_at: string
        }>(
          'SELECT side, epoch, token, lease_expires_at FROM migration_claims WHERE job_key = $1',
          [jobKey]
        )).rows[0]

        const t = this.now()

        if (existing && Number(existing.lease_expires_at) > t) {
          await this.db.query('COMMIT')

          // A live claim owned by ANOTHER side: the requester must back off and let the owner
          // finish. Handing over the other side's token would let two workers render the same job
          // and blur the fence, so the local copy is requeued instead.
          if (existing.side !== side) {
            return { ok: false, reason: 'claimed-elsewhere' }
          }

          return {
            ok: true,
            claim: {
              jobKey,
              side: existing.side,
              epoch: Number(existing.epoch),
              token: existing.token,
              leaseExpiresAt: Number(existing.lease_expires_at)
            }
          }
        }

        const epoch = existing ? Number(existing.epoch) + 1 : 1
        const token = randomUUID()
        const leaseExpiresAt = t + this.leaseMs

        await this.db.query(
          `INSERT INTO migration_claims (job_key, side, epoch, token, lease_expires_at)
           VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (job_key) DO UPDATE
             SET side = EXCLUDED.side,
                 epoch = EXCLUDED.epoch,
                 token = EXCLUDED.token,
                 lease_expires_at = EXCLUDED.lease_expires_at`,
          [jobKey, side, epoch, token, leaseExpiresAt]
        )
        await this.db.query(
          `UPDATE migration_jobs SET state = 'claimed' WHERE job_key = $1 AND state <> 'completed'`,
          [jobKey]
        )
        await this.db.query('COMMIT')

        return { ok: true, claim: { jobKey, side, epoch, token, leaseExpiresAt } }
      } catch (err) {
        await this.db.query('ROLLBACK').catch(() => {})
        throw err
      }
    })
  }

  /** Extend a lease. Only the current epoch+token may renew; a stale lease is rejected. */
  async renew (claim: Pick<Claim, 'jobKey' | 'epoch' | 'token'>): Promise<number> {
    return await this.locked(async () => {
      try {
        await this.db.query('BEGIN')
        const row = (await this.db.query<{ epoch: string, token: string }>(
          'SELECT epoch, token FROM migration_claims WHERE job_key = $1',
          [claim.jobKey]
        )).rows[0]

        if (!row || Number(row.epoch) !== claim.epoch || row.token !== claim.token) {
          await this.db.query('ROLLBACK')
          throw new ServiceError('not-current-claim', `renew rejected for ${claim.jobKey} epoch ${claim.epoch}`)
        }

        const leaseExpiresAt = this.now() + this.leaseMs
        await this.db.query(
          'UPDATE migration_claims SET lease_expires_at = $1 WHERE job_key = $2',
          [leaseExpiresAt, claim.jobKey]
        )
        await this.db.query('COMMIT')
        return leaseExpiresAt
      } catch (err) {
        await this.db.query('ROLLBACK').catch(() => {})
        throw err
      }
    })
  }

  /**
   * Record the exactly-once result. The current claim wins; results from a superseded epoch are
   * rejected with a non-retryable fence error so a re-claimed job only ever accepts the result of
   * the claim that is current now. Idempotent for the winning claim (a retried complete is fine).
   */
  async complete (
    claim: Pick<Claim, 'jobKey' | 'side' | 'epoch' | 'token'>,
    output: unknown
  ): Promise<{ inserted: boolean }> {
    return await this.locked(async () => {
      try {
        await this.db.query('BEGIN')

        const current = (await this.db.query<{ epoch: string, token: string }>(
          'SELECT epoch, token FROM migration_claims WHERE job_key = $1',
          [claim.jobKey]
        )).rows[0]

        if (!current || Number(current.epoch) !== claim.epoch || current.token !== claim.token) {
          await this.db.query('ROLLBACK')
          throw new ServiceError(
            'not-current-claim',
            `stale result rejected for ${claim.jobKey} epoch ${claim.epoch}`
          )
        }

        const result = await this.db.query(
          `INSERT INTO migration_results (job_key, side, epoch, output, completed_at)
           VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (job_key) DO NOTHING`,
          [claim.jobKey, claim.side, claim.epoch, JSON.stringify(output ?? null), this.now()]
        )

        // Mark the live claim settled rather than deleting it: a network-blip retry of the SAME
        // epoch+token must still pass idempotently, while a different (superseded) claim is fenced.
        // The job-state='completed' gate in claim() prevents this row from being re-granted.
        await this.db.query(
          `UPDATE migration_claims
              SET settled = true
            WHERE job_key = $1 AND epoch = $2 AND token = $3`,
          [claim.jobKey, claim.epoch, claim.token]
        )

        await this.db.query(
          `UPDATE migration_jobs SET state = 'completed' WHERE job_key = $1`,
          [claim.jobKey]
        )
        await this.db.query('COMMIT')
        // PGlite exposes affectedRows; an ON CONFLICT DO NOTHING no-op reports 0, which is how a
        // retried complete from the still-current claim is detected as an idempotent replay.
        const inserted = (result as { affectedRows?: number }).affectedRows !== 0
        return { inserted }
      } catch (err) {
        await this.db.query('ROLLBACK').catch(() => {})
        throw err
      }
    })
  }

  /** A worker that discovers it can no longer be current releases the lease for faster re-claim. */
  async release (claim: Pick<Claim, 'jobKey' | 'epoch' | 'token'>): Promise<void> {
    await this.locked(async () => {
      await this.db.query(
        'DELETE FROM migration_claims WHERE job_key = $1 AND epoch = $2 AND token = $3',
        [claim.jobKey, claim.epoch, claim.token]
      )
    })
  }

  async existsJob (jobKey: string): Promise<boolean> {
    return await this.locked(async () => {
      const { rows } = await this.db.query(
        'SELECT 1 FROM migration_jobs WHERE job_key = $1',
        [jobKey]
      )
      return rows.length > 0
    })
  }

  /** Read the live claim row (if any) without touching lease state. */
  async getActiveClaim (jobKey: string): Promise<Claim | null> {
    return await this.locked(async () => {
      const row = (await this.db.query<{
        side: Side, epoch: string, token: string, lease_expires_at: string
      }>(
        'SELECT side, epoch, token, lease_expires_at FROM migration_claims WHERE job_key = $1',
        [jobKey]
      )).rows[0]

      if (!row) return null
      return {
        jobKey,
        side: row.side,
        epoch: Number(row.epoch),
        token: row.token,
        leaseExpiresAt: Number(row.lease_expires_at)
      }
    })
  }

  /** Stable-job-number lookup, the only query surface customers use to read a result. */
  async getResult (jobKey: string): Promise<JobResult | null> {
    return await this.locked(async () => {
      const result = (await this.db.query<{
        job_key: string, side: Side | null, epoch: string | null,
        output: unknown, completed_at: string, state: JobState
      }>(
        `SELECT j.job_key, j.state, r.side, r.epoch, r.output, r.completed_at
           FROM migration_jobs j
           LEFT JOIN migration_results r ON r.job_key = j.job_key
          WHERE j.job_key = $1`,
        [jobKey]
      )).rows[0]

      if (!result) return null

      return {
        jobKey: result.job_key,
        state: result.state,
        side: result.side,
        epoch: result.epoch === null ? null : Number(result.epoch),
        output: result.output,
        completedAt: result.completed_at === null ? null : Number(result.completed_at)
      }
    })
  }

  /** Online ownership switch. Bumps the config version so workers can observe and reload. */
  async setPhase (phase: Phase): Promise<number> {
    return await this.locked(async () => {
      const { rows } = await this.db.query<{ config_version: string }>(
        `UPDATE migration_config
            SET phase = $1, config_version = config_version + 1
          WHERE id = 1
          RETURNING config_version`,
        [phase]
      )
      return Number(rows[0].config_version)
    })
  }

  /** Apply an arbitrary reload payload; bumps the version to signal smooth reload to workers. */
  async reloadConfig (patch: Record<string, unknown>): Promise<number> {
    return await this.locked(async () => {
      const { rows } = await this.db.query<{ config_version: string }>(
        `UPDATE migration_config
            SET config_version = config_version + 1
          WHERE id = 1
          RETURNING config_version`
      )
      this.lastReload = patch
      return Number(rows[0].config_version)
    })
  }

  private lastReload: Record<string, unknown> = {}

  getLastReload (): Record<string, unknown> {
    return { ...this.lastReload }
  }

  async snapshot (): Promise<CoordinatorSnapshot> {
    return await this.locked(async () => {
      const config = (await this.db.query<{ phase: Phase, config_version: string }>(
        'SELECT phase, config_version FROM migration_config WHERE id = 1'
      )).rows[0]
      const counts = (await this.db.query<{ jobs: string, claims: string, results: string }>(
        `SELECT
           (SELECT count(*) FROM migration_jobs) AS jobs,
           (SELECT count(*) FROM migration_claims) AS claims,
           (SELECT count(*) FROM migration_results) AS results`
      )).rows[0]

      return {
        phase: config.phase,
        configVersion: Number(config.config_version),
        jobs: Number(counts.jobs),
        claims: Number(counts.claims),
        results: Number(counts.results)
      }
    })
  }
}
