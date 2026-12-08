import assert from 'node:assert'
import type { PgBoss } from './index.ts'
import * as plans from './plans.ts'
import { decodeMessage, formatLsn, type CommitMessage, type InsertMessage, type RelationMessage, type TupleValue } from './pgoutput.ts'
import type { IDatabase, JobInsert } from './types.ts'

/**
 * An error raised by the receiver itself rather than by the binary decoder: a message sequence
 * pgoutput would never produce, a published table whose shape does not match the contract, a row
 * whose event_id or payload cannot be used, or a call made while the receiver is failed. Like a
 * decode error, it fails the receiver until reset() and is never confirmed past.
 */
export class ReplicationError extends Error {
  constructor (message: string, options?: { cause?: unknown }) {
    super(message, options)
    this.name = 'ReplicationError'
  }
}

export interface ReplicationReceiverOptions {
  /** The started pg-boss instance the decoded events are enqueued into. */
  boss: PgBoss
  /**
   * Name of the source logical replication slot. It identifies the receiver's ledger row, so a
   * receiver restarted with the same slot name resumes exactly where the durable high-water mark
   * says, and two receivers must never share one.
   */
  slot: string
  /** The pg-boss queue every decoded event is sent to. */
  queue: string
  /**
   * The published table to consume, `public.render_events` or just `render_events` (public is
   * assumed). It must be an append-only table with an `event_id` uuid column and a `payload`
   * jsonb column; inserts into it become jobs, and nothing else in the stream produces work.
   */
  table: string
  /** The pg-boss schema the ledger table lives in. Defaults to `pgboss`. */
  schema?: string
  /** Extra pg-boss job options applied to every enqueued job (retry limits, expiration, ...). */
  jobOptions?: Omit<JobInsert, 'id' | 'data'>
  /**
   * Called with the receiver's confirmed LSN every time it advances: the position a replication
   * connection may report back to the source as flushed. Everything at or before it is either
   * durably enqueued (and recorded in the ledger) or carried no events. Awaited, so a feedback
   * channel that applies backpressure slows the receive loop instead of dropping confirmations;
   * a rejection fails the receiver like any other error.
   */
  onConfirm?: (lsn: bigint) => void | Promise<void>
}

interface TargetTable {
  namespace: string
  name: string
}

interface RelationState {
  relation: RelationMessage
  /** Column indexes of event_id / payload, or -1 when this relation is not the target table. */
  eventIdIndex: number
  payloadIndex: number
}

interface BufferedEvent {
  eventId: string
  payload: object
}

const IDENTIFIER = /^[a-zA-Z_][a-zA-Z0-9_$]*$/
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

function parseTable (table: string): TargetTable {
  const parts = table.split('.')
  assert(parts.length <= 2 && parts.every(part => IDENTIFIER.test(part)),
    `table must be an unquoted identifier, optionally schema-qualified: ${table}`)
  return parts.length === 2
    ? { namespace: parts[0], name: parts[1] }
    : { namespace: 'public', name: parts[0] }
}

// Runs fn inside a transaction on db. pg-boss's own pool and adapters with beginTransaction get a
// pinned connection; a single-connection adapter (PGlite) has no checkout to pin, so BEGIN/COMMIT
// on the adapter itself already reaches the one session.
async function withTransaction<T> (db: IDatabase, fn: (tx: IDatabase) => Promise<T>): Promise<T> {
  const withTx = (db as { withTransaction?: (fn: (tx: IDatabase) => Promise<T>) => Promise<T> }).withTransaction
  if (typeof withTx === 'function') {
    return await withTx.call(db, fn)
  }

  if (typeof db.beginTransaction === 'function') {
    const tx = await db.beginTransaction()
    try {
      const result = await fn(tx.db)
      await tx.commit()
      return result
    } catch (err) {
      await tx.rollback()
      throw err
    }
  }

  await db.executeSql('BEGIN')
  try {
    const result = await fn(db)
    await db.executeSql('COMMIT')
    return result
  } catch (err) {
    await db.executeSql('ROLLBACK').catch(() => {})
    throw err
  }
}

/**
 * Turns the pgoutput v1 stream of one logical replication slot into pg-boss jobs.
 *
 * The receiver is fed one binary pgoutput message at a time (the payload of one replication
 * protocol data row). Events are buffered per source transaction and enqueued only when its
 * Commit arrives: the whole transaction's events become visible as one batch, committed in a
 * single database transaction together with the ledger row that records the transaction's end
 * LSN. That ledger is the exactly-once anchor: if the process dies after the enqueue commits but
 * before the source slot sees the confirmation, the replayed transaction is recognized as already
 * applied and produces no jobs, even if the original jobs have since been worked and deleted.
 *
 * A message that cannot be decoded fails the receiver: the transaction in flight is discarded,
 * the confirmed LSN stops advancing, and every later receive() rejects until reset() prepares the
 * receiver for a fresh stream from the slot's confirmed position.
 */
export class ReplicationReceiver {
  #boss: PgBoss
  #slot: string
  #queue: string
  #table: TargetTable
  #schema: string
  #jobOptions?: Omit<JobInsert, 'id' | 'data'>
  #onConfirm?: (lsn: bigint) => void | Promise<void>
  #db: IDatabase
  #started = false
  /** The error that failed this receiver, while it latched. */
  #failed: Error | null = null
  #inTransaction = false
  #events: BufferedEvent[] = []
  #relations = new Map<number, RelationState>()
  /** Durable high-water mark: end LSN of the last transaction whose jobs are committed. */
  #appliedLsn: bigint | null = null
  /** What the source slot may be told is consumed. */
  #confirmedLsn: bigint | null = null
  // receive() calls are serialized through this chain so a pipelining caller cannot interleave
  // one message's enqueue with the next message's decode.
  #chain: Promise<void> = Promise.resolve()

  constructor (options: ReplicationReceiverOptions) {
    assert(options?.boss, 'ReplicationReceiver: boss is required')
    assert(typeof options.slot === 'string' && options.slot.length > 0, 'ReplicationReceiver: slot is required')
    assert(typeof options.queue === 'string' && options.queue.length > 0, 'ReplicationReceiver: queue is required')
    assert(typeof options.table === 'string' && options.table.length > 0, 'ReplicationReceiver: table is required')

    const schema = options.schema ?? plans.DEFAULT_SCHEMA
    assert(IDENTIFIER.test(schema), `ReplicationReceiver: schema must be an unquoted identifier: ${schema}`)

    this.#boss = options.boss
    this.#slot = options.slot
    this.#queue = options.queue
    this.#table = parseTable(options.table)
    this.#schema = schema
    this.#jobOptions = options.jobOptions
    this.#onConfirm = options.onConfirm
    this.#db = options.boss.getDb()
  }

  /** End LSN of the last source transaction whose jobs are durably enqueued. */
  get appliedLsn (): bigint | null {
    return this.#appliedLsn
  }

  /** The LSN up to which the source slot may be confirmed. */
  get confirmedLsn (): bigint | null {
    return this.#confirmedLsn
  }

  /** Whether a decode or protocol error has failed this receiver until reset(). */
  get failed (): boolean {
    return this.#failed !== null
  }

  /** Creates the ledger table if needed and loads this slot's durable high-water mark. */
  async start (): Promise<void> {
    if (this.#started) return
    await this.#db.executeSql(plans.createReplicationSlotStateTable(this.#schema))
    await this.#loadLedger()
    this.#started = true
  }

  /**
   * Processes one pgoutput v1 message. Rejects with PgoutputDecodeError for a malformed message
   * and with ReplicationError for a message sequence or row the receiver cannot use; either way
   * the receiver is failed until reset().
   */
  async receive (message: Buffer): Promise<void> {
    const run = this.#chain.then(async () => await this.#receive(message))
    // The chain itself must survive a rejection so later calls still serialize behind this one.
    this.#chain = run.catch(() => {})
    return await run
  }

  /**
   * Clears the failed latch and the transaction in flight, then re-reads the ledger so a commit
   * the database landed but this process never learned about is not enqueued twice. Call it after
   * reconnecting to the slot; the fresh stream re-sends its Relation metadata from the slot's
   * confirmed position. Serialized behind any receive() still in flight.
   */
  async reset (): Promise<void> {
    assert(this.#started, 'ReplicationReceiver: call start() before reset()')
    const run = this.#chain.then(async () => await this.#reset())
    this.#chain = run.catch(() => {})
    return await run
  }

  async #reset (): Promise<void> {
    this.#failed = null
    this.#inTransaction = false
    this.#events = []
    this.#relations.clear()
    await this.#loadLedger()
  }

  async #receive (message: Buffer): Promise<void> {
    assert(this.#started, 'ReplicationReceiver: call start() before receive()')
    assert(Buffer.isBuffer(message), 'ReplicationReceiver: message must be a Buffer holding one pgoutput message')

    if (this.#failed) {
      throw new ReplicationError(
        `replication receiver for slot "${this.#slot}" is failed after a previous error and cannot continue: ${this.#failed.message} Call reset() to resume from the slot's confirmed position.`,
        { cause: this.#failed }
      )
    }

    try {
      await this.#apply(decodeMessage(message))
    } catch (err) {
      // The transaction in flight is discarded: nothing from it was or will be enqueued, and the
      // confirmed LSN stays at or before the last good transaction, so the slot replays it.
      this.#failed = err instanceof Error ? err : new Error(String(err))
      this.#inTransaction = false
      this.#events = []
      throw err
    }
  }

  async #apply (message: ReturnType<typeof decodeMessage>): Promise<void> {
    switch (message.type) {
      case 'begin':
        if (this.#inTransaction) {
          throw new ReplicationError('pgoutput: Begin received while another transaction is open')
        }
        this.#inTransaction = true
        this.#events = []
        break

      case 'relation':
        this.#relations.set(message.id, this.#describe(message))
        break

      case 'insert':
        this.#assertInTransaction('Insert')
        this.#onInsert(message)
        break

      case 'update':
        // Decoded strictly but out of scope: the consumed table is append-only, so only inserts
        // carry events. These still must sit inside a transaction to be well-formed pgoutput.
        this.#assertInTransaction('Update')
        break

      case 'delete':
        this.#assertInTransaction('Delete')
        break

      case 'truncate':
        this.#assertInTransaction('Truncate')
        break
      case 'type':
      case 'origin':
        break

      case 'commit':
        if (!this.#inTransaction) {
          throw new ReplicationError('pgoutput: Commit received without a Begin')
        }
        await this.#commit(message)
        break
    }
  }

  #assertInTransaction (what: string) {
    if (!this.#inTransaction) {
      throw new ReplicationError(`pgoutput: ${what} received outside a transaction`)
    }
  }

  #describe (relation: RelationMessage): RelationState {
    const { namespace, name } = this.#table
    if (relation.namespace !== namespace || relation.name !== name) {
      return { relation, eventIdIndex: -1, payloadIndex: -1 }
    }

    const eventIdIndex = relation.columns.findIndex(column => column.name === 'event_id')
    const payloadIndex = relation.columns.findIndex(column => column.name === 'payload')

    if (eventIdIndex === -1 || payloadIndex === -1) {
      throw new ReplicationError(
        `pgoutput: published table ${namespace}.${name} must have event_id and payload columns; ` +
        `received columns: ${relation.columns.map(column => column.name).join(', ') || '(none)'}`
      )
    }

    return { relation, eventIdIndex, payloadIndex }
  }

  #onInsert (message: InsertMessage) {
    const state = this.#relations.get(message.relationId)
    if (!state) {
      throw new ReplicationError(`pgoutput: Insert references relation id ${message.relationId} before any Relation message for it`)
    }
    if (state.eventIdIndex === -1) return // some other table in the publication

    const { columns } = state.relation
    if (message.tuple.length !== columns.length) {
      throw new ReplicationError(
        `pgoutput: Insert for ${state.relation.namespace}.${state.relation.name} carries ${message.tuple.length} column(s), ` +
        `but the Relation message described ${columns.length}`
      )
    }

    this.#events.push({
      eventId: this.#readEventId(message.tuple[state.eventIdIndex]),
      payload: this.#readPayload(message.tuple[state.payloadIndex])
    })
  }

  #readEventId (value: TupleValue): string {
    if (value.kind !== 'text') {
      throw new ReplicationError(`pgoutput: event_id is ${value.kind === 'null' ? 'NULL' : 'an unchanged TOAST value'}; a non-null text value is required`)
    }
    if (!UUID.test(value.value)) {
      throw new ReplicationError(`pgoutput: event_id is not a UUID: ${JSON.stringify(value.value)}`)
    }
    return value.value.toLowerCase()
  }

  #readPayload (value: TupleValue): object {
    if (value.kind !== 'text') {
      throw new ReplicationError(`pgoutput: payload is ${value.kind === 'null' ? 'NULL' : 'an unchanged TOAST value'}; a non-null jsonb value is required`)
    }

    let payload: unknown
    try {
      payload = JSON.parse(value.value)
    } catch (err) {
      throw new ReplicationError(`pgoutput: payload is not valid JSON: ${(err as Error).message}`, { cause: err })
    }

    if (typeof payload !== 'object' || payload === null || Array.isArray(payload)) {
      throw new ReplicationError('pgoutput: payload must be a JSON object')
    }

    return payload
  }

  async #commit (message: CommitMessage): Promise<void> {
    this.#inTransaction = false
    const events = this.#events
    this.#events = []

    const endLsn = message.endLsn

    // A transaction at or below the high-water mark is a replay: its jobs are already durable
    // (the ledger committed with them), so it is only re-confirmed, never enqueued again.
    if (events.length > 0 && (this.#appliedLsn === null || endLsn > this.#appliedLsn)) {
      const jobs = events.map(event => ({
        ...this.#jobOptions,
        id: event.eventId,
        data: { eventId: event.eventId, payload: event.payload }
      }))

      await withTransaction(this.#db, async (tx) => {
        await this.#boss.insert(this.#queue, jobs, { db: tx })
        await tx.executeSql(plans.setReplicationSlotState(this.#schema), [this.#slot, endLsn.toString()])
      })

      this.#appliedLsn = endLsn
    }

    // Empty transactions and replays land here too: the slot may advance past them without any
    // database write, since reprocessing them is a no-op by construction.
    if (this.#confirmedLsn === null || endLsn > this.#confirmedLsn) {
      this.#confirmedLsn = endLsn
      await this.#onConfirm?.(endLsn)
    }
  }

  async #loadLedger (): Promise<void> {
    const { rows } = await this.#db.executeSql(plans.getReplicationSlotState(this.#schema), [this.#slot])

    let applied: bigint | null = null
    if (rows.length > 0) {
      const raw = String(rows[0].applied_lsn)
      if (!/^\d+$/.test(raw)) {
        throw new ReplicationError(`replication ledger for slot "${this.#slot}" holds an unreadable applied_lsn: ${raw}`)
      }
      applied = BigInt(raw)
    }

    this.#appliedLsn = applied
    // Everything at or below the mark is durably enqueued, so the slot may be confirmed that far
    // immediately, before any new message arrives.
    if (applied !== null && (this.#confirmedLsn === null || applied > this.#confirmedLsn)) {
      this.#confirmedLsn = applied
      await this.#onConfirm?.(applied)
    }
  }

  toString (): string {
    return `ReplicationReceiver(slot=${this.#slot}, queue=${this.#queue}, table=${this.#table.namespace}.${this.#table.name}, confirmed=${this.#confirmedLsn === null ? 'none' : formatLsn(this.#confirmedLsn)})`
  }
}
