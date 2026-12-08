import { randomUUID } from 'node:crypto'
import type { PGliteLike } from '../../src/adapters/pglite.ts'
import { ArchiveStore } from './archiveStore.ts'
import { ServiceError } from './types.ts'
import type {
  ArchiveReadTransaction,
  ArchiveReceipt,
  Claim,
  ClaimOutcome,
  CoordinatorSnapshot,
  JobResult,
  JobState,
  Phase,
  Side
} from './types.ts'

// Coordinator: the independent control-plane database that owns migration truth.
//
// It is deliberately a *third* database, separate from both pg-boss queue databases, so no queue
// database is ever authoritative about cross-database identity. All fencing decisions are plain
// SQL transactions here; the queue databases only provide delivery and their local attempt fence.
//
// Tables:
//   migration_config       : single-row phase + monotonically increasing config version
//   migration_jobs         : one row per logical job, keyed by the stable jobKey
//   migration_claims       : zero-or-one live claim per job; epoch is the cross-database fence
//   migration_results      : exactly-once result store, unique on jobKey. After archiving, output is
//                            released (set NULL) and archive_* columns name the body's location; the
//                            full result stays queryable because the body is read back from there.
//   migration_archive_batch: one row per accepted archive batch id, with its canonical member set
//   migration_archive_job  : job -> owning batch, enforces one archived body per job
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
  job_key       text PRIMARY KEY REFERENCES migration_jobs(job_key),
  side          text,
  epoch         bigint,
  output        jsonb,
  completed_at  bigint NOT NULL,
  archived      boolean NOT NULL DEFAULT false,
  archive_batch text,
  owner_batch   text
);

CREATE TABLE IF NOT EXISTS migration_archive_batch (
  batch_id     text PRIMARY KEY,
  member_count integer NOT NULL,
  member_keys  jsonb NOT NULL,
  segment      text NOT NULL,
  seq          bigint NOT NULL,
  archived_at  bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS migration_archive_job (
  job_key      text PRIMARY KEY REFERENCES migration_results(job_key),
  owner_batch  text NOT NULL REFERENCES migration_archive_batch(batch_id),
  archived_at  bigint NOT NULL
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
  /** Local, portable result archive. Null until attachArchive() wires a directory. */
  private archiveStore: ArchiveStore | null = null

  constructor (private readonly db: PGliteLike, options: CoordinatorOptions) {
    this.now = options.now ?? Date.now
    this.leaseMs = options.leaseMs
  }

  async start (): Promise<void> {
    await this.db.exec(SCHEMA_SQL)
  }

  /**
   * Wire (or re-wire after a process restart) the local archive directory. Reopening the same
   * directory against the same persistent coordinator database restores every confirmed batch; the
   * archive itself is the durable body store, the database only holds the index/metadata.
   */
  async attachArchive (store: ArchiveStore): Promise<void> {
    this.archiveStore = store
  }

  get archive (): ArchiveStore | null {
    return this.archiveStore
  }

  /** Public accessor used by the serving facade and offline readers. */
  requireArchiveReader (): ArchiveStore {
    return this.requireArchive()
  }

  /** Convenience: open a pinned read transaction on the attached archive. */
  openArchiveRead (): ArchiveReadTransaction {
    return this.requireArchive().openReadTransaction()
  }

  private requireArchive (): ArchiveStore {
    if (!this.archiveStore) {
      throw new ServiceError('unavailable', 'no archive directory is attached to this coordinator')
    }
    return this.archiveStore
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
          'UPDATE migration_jobs SET state = \'claimed\' WHERE job_key = $1 AND state <> \'completed\'',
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
          'UPDATE migration_jobs SET state = \'completed\' WHERE job_key = $1',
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

  /**
   * Stable-job-number lookup, the only query surface customers use to read a result.
   *
   * An archived job keeps its completion identity and metadata in this database; only output was
   * released. When archived is set the body is read back from the owning archive batch, so callers
   * observe the identical full result - including an output that was originally JSON null, which the
   * database can no longer distinguish from the released NULL without the archive marker.
   */
  async getResult (jobKey: string): Promise<JobResult | null> {
    return await this.locked(async () => {
      const result = (await this.db.query<{
        job_key: string,
        side: Side | null,
        epoch: string | null,
        output: unknown,
        completed_at: string,
        state: JobState,
        archived: boolean,
        owner_batch: string | null
      }>(
        `SELECT j.job_key, j.state, r.side, r.epoch, r.output, r.completed_at,
                r.archived, r.owner_batch
           FROM migration_jobs j
           LEFT JOIN migration_results r ON r.job_key = j.job_key
          WHERE j.job_key = $1`,
        [jobKey]
      )).rows[0]

      if (!result) return null

      let output = result.output
      if (result.archived) {
        const store = this.requireArchive()
        const tx = store.openReadTransaction()
        try {
          output = tx.read(result.owner_batch as string, jobKey).output
        } finally {
          tx.close()
        }
      }

      return {
        jobKey: result.job_key,
        state: result.state,
        side: result.side,
        epoch: result.epoch === null ? null : Number(result.epoch),
        output,
        completedAt: result.completed_at === null ? null : Number(result.completed_at)
      }
    })
  }

  /**
   * Submit one archive batch.
   *
   * All-or-nothing admission: every requested job must exist and be completed; one unknown or
   * unfinished job rejects the whole batch before anything is written. Idempotent: the same batch id
   * with the same member set returns the original receipt; the same id with a different set is an
   * explicit archive-conflict. A job shared with an earlier batch references that batch's single
   * archived body instead of storing a second copy.
   */
  async archiveBatch (batchId: string, jobKeys: string[]): Promise<ArchiveReceipt> {
    const store = this.requireArchive()
    const keys = [...new Set(jobKeys)]
    if (!batchId) {
      throw new ServiceError('invalid-archive-request', 'archive batch id must be a non-empty string')
    }
    if (!keys.length || keys.length !== jobKeys.length) {
      throw new ServiceError(
        'invalid-archive-request',
        'archive batch must contain at least one unique job key'
      )
    }

    return await this.locked(async () => {
      // Idempotency/conflict gate first: a re-send never re-validates or re-writes anything.
      const prior = (await this.db.query<{
        member_keys: string, member_count: string, segment: string, seq: string
      }>(
        `SELECT member_keys, member_count, segment, seq
           FROM migration_archive_batch WHERE batch_id = $1`,
        [batchId]
      )).rows[0]

      if (prior) {
        const priorKeys = prior.member_keys as unknown as string[]
        if (sameKeySet(priorKeys, keys)) {
          return {
            batchId,
            jobKeys: priorKeys.slice(),
            memberCount: Number(prior.member_count),
            segment: prior.segment,
            seq: Number(prior.seq),
            replayed: true
          }
        }
        throw new ServiceError(
          'archive-conflict',
          `archive batch ${batchId} was already committed with a different member set`
        )
      }

      try {
        await this.db.query('BEGIN')

        // Whole-batch admission gate: all members must be known AND completed. Missing and
        // not-yet-completed jobs are surfaced with distinct, classified errors; either rejects all.
        const rows = (await this.db.query<{
          job_key: string, state: JobState
        }>(
          `SELECT job_key, state FROM migration_jobs
            WHERE job_key = ANY($1)`,
          [keys]
        )).rows

        const found = new Set(rows.map(r => r.job_key))
        const unknown = keys.filter(k => !found.has(k))
        if (unknown.length) {
          await this.db.query('ROLLBACK')
          throw new ServiceError(
            'unknown-job',
            `archive batch rejected: unknown job(s) ${unknown.join(', ')}`
          )
        }
        const unfinished = rows.filter(r => r.state !== 'completed').map(r => r.job_key)
        if (unfinished.length) {
          await this.db.query('ROLLBACK')
          throw new ServiceError(
            'job-not-completed',
            `archive batch rejected: job(s) not completed ${unfinished.join(', ')}`
          )
        }

        // Full result rows for every member, including any previously archived ones (their output is
        // already NULL here; those members become refs instead of inline bodies).
        const resultRows = (await this.db.query<{
          job_key: string,
          side: Side | null,
          epoch: string | null,
          output: unknown,
          completed_at: string,
          archived: boolean,
          owner_batch: string | null
        }>(
          `SELECT job_key, side, epoch, output, completed_at, archived, owner_batch
             FROM migration_results
            WHERE job_key = ANY($1)`,
          [keys]
        )).rows

        const byKey = new Map(resultRows.map(r => [r.job_key, r]))
        const frameMembers = keys.map(key => {
          const row = byKey.get(key)
          if (!row) throw new ServiceError('unknown-job', `archive batch rejected: unknown job ${key}`)
          if (row.archived) {
            return { jobKey: key, ref: row.owner_batch as string }
          }
          return {
            jobKey: key,
            result: {
              jobKey: key,
              state: 'completed' as JobState,
              side: row.side,
              epoch: row.epoch === null ? null : Number(row.epoch),
              // JSONB round-trip preserves a genuine null distinctly from "column released" because
              // archived=false on this path; the value is persisted verbatim into the archive frame.
              output: row.output,
              completedAt: Number(row.completed_at)
            }
          }
        })

        const receipt = await store.submitBatch(batchId, frameMembers)

        await this.db.query(
          `INSERT INTO migration_archive_batch
             (batch_id, member_count, member_keys, segment, seq, archived_at)
           VALUES ($1, $2, $3, $4, $5, $6)`,
          [batchId, keys.length, JSON.stringify(keys), receipt.segment, receipt.seq, this.now()]
        )

        for (const member of frameMembers) {
          if ('ref' in member) continue // already indexed against its owning batch
          await this.db.query(
            `INSERT INTO migration_archive_job (job_key, owner_batch, archived_at)
             VALUES ($1, $2, $3)`,
            [member.jobKey, batchId, this.now()]
          )
          // Release the body storage in the coordinator database, keeping identity + metadata.
          await this.db.query(
            `UPDATE migration_results
                SET output = NULL, archived = true,
                    archive_batch = $2, owner_batch = $2
              WHERE job_key = $1`,
            [member.jobKey, batchId]
          )
        }

        await this.db.query('COMMIT')
        return receipt
      } catch (err) {
        await this.db.query('ROLLBACK').catch(() => {})
        throw err
      }
    })
  }

  /** Read-only archive index: every accepted batch id in commit order. */
  async listArchiveBatches (): Promise<string[]> {
    return await this.locked(async () => {
      const { rows } = await this.db.query<{ batch_id: string }>(
        'SELECT batch_id FROM migration_archive_batch ORDER BY seq'
      )
      return rows.map(r => r.batch_id)
    })
  }

  /** Read-only archive index: canonical member keys of one accepted batch. */
  async getArchiveBatchMembers (batchId: string): Promise<string[] | null> {
    return await this.locked(async () => {
      const { rows } = await this.db.query<{ member_keys: string }>(
        'SELECT member_keys FROM migration_archive_batch WHERE batch_id = $1',
        [batchId]
      )
      return rows.length ? (rows[0].member_keys as unknown as string[]) : null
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
      const counts = (await this.db.query<{
        jobs: string,
        claims: string,
        results: string,
        archivedJobs: string,
        archiveBatches: string
      }>(
        `SELECT
           (SELECT count(*) FROM migration_jobs) AS jobs,
           (SELECT count(*) FROM migration_claims) AS claims,
           (SELECT count(*) FROM migration_results) AS results,
           (SELECT COALESCE(count(*), 0) FROM migration_results WHERE archived) AS "archivedJobs",
           (SELECT COALESCE(count(*), 0) FROM migration_archive_batch) AS "archiveBatches"`
      )).rows[0]

      return {
        phase: config.phase,
        configVersion: Number(config.config_version),
        jobs: Number(counts.jobs),
        claims: Number(counts.claims),
        results: Number(counts.results),
        archivedJobs: Number(counts.archivedJobs ?? 0),
        archiveBatches: Number(counts.archiveBatches ?? 0)
      }
    })
  }
}

function sameKeySet (a: string[], b: string[]): boolean {
  if (a.length !== b.length) return false
  const left = new Set(a)
  return b.every(k => left.has(k))
}
