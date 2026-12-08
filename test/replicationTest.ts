import { expect } from 'vitest'
import { randomUUID } from 'node:crypto'
import * as helper from './testHelper.ts'
import { ctx } from './hooks.ts'
import * as plans from '../src/plans.ts'
import { delay } from '../src/tools.ts'
import {
  ReplicationReceiver,
  ReplicationError,
  PgoutputDecodeError,
  decodePgoutputMessage,
  formatLsn,
  parseLsn
} from '../src/index.ts'

// ---------------------------------------------------------------------------
// pgoutput v1 message encoders: the receiving end of the protocol, built by hand
// so tests can produce both well-formed streams and precisely corrupted ones.
// ---------------------------------------------------------------------------

const RELATION_ID = 16384
const EVENT_TABLE = 'render_events'
const EVENT_COLUMNS = [
  { name: 'event_id', typeOid: 2950 }, // uuid
  { name: 'payload', typeOid: 3802 } // jsonb
]

function cstring (value: string): Buffer {
  return Buffer.concat([Buffer.from(value, 'utf8'), Buffer.from([0])])
}

function beginMessage (finalLsn: bigint, xid = 1): Buffer {
  const buf = Buffer.alloc(21)
  buf.writeUInt8(0x42, 0) // 'B'
  buf.writeBigUInt64BE(finalLsn, 1)
  buf.writeBigInt64BE(0n, 9)
  buf.writeUInt32BE(xid, 17)
  return buf
}

function commitMessage (commitLsn: bigint, endLsn: bigint): Buffer {
  const buf = Buffer.alloc(26)
  buf.writeUInt8(0x43, 0) // 'C'
  buf.writeUInt8(0, 1)
  buf.writeBigUInt64BE(commitLsn, 2)
  buf.writeBigUInt64BE(endLsn, 10)
  buf.writeBigInt64BE(0n, 18)
  return buf
}

interface ColumnDef { name: string, typeOid: number, flags?: number, typeModifier?: number }

function relationMessage (id: number, name: string, columns: ColumnDef[], namespace = 'public'): Buffer {
  const head = Buffer.alloc(5)
  head.writeUInt8(0x52, 0) // 'R'
  head.writeUInt32BE(id, 1)

  const tail = Buffer.alloc(3)
  tail.writeUInt8(0, 0) // replica identity
  tail.writeUInt16BE(columns.length, 1)

  const parts = [head, cstring(namespace), cstring(name), tail]

  for (const column of columns) {
    const flags = Buffer.alloc(1)
    flags.writeUInt8(column.flags ?? 0, 0)
    const rest = Buffer.alloc(8)
    rest.writeUInt32BE(column.typeOid, 0)
    rest.writeInt32BE(column.typeModifier ?? -1, 4)
    parts.push(flags, cstring(column.name), rest)
  }

  return Buffer.concat(parts)
}

function insertMessage (relationId: number, values: (string | null)[]): Buffer {
  const head = Buffer.alloc(8)
  head.writeUInt8(0x49, 0) // 'I'
  head.writeUInt32BE(relationId, 1)
  head.writeUInt8(0x4e, 5) // 'N'
  head.writeUInt16BE(values.length, 6)

  const parts = [head]

  for (const value of values) {
    if (value === null) {
      parts.push(Buffer.from([0x6e])) // 'n'
    } else {
      const data = Buffer.from(value, 'utf8')
      const field = Buffer.alloc(5)
      field.writeUInt8(0x74, 0) // 't'
      field.writeUInt32BE(data.length, 1)
      parts.push(field, data)
    }
  }

  return Buffer.concat(parts)
}

const eventRelation = (id = RELATION_ID) => relationMessage(id, EVENT_TABLE, EVENT_COLUMNS)
const eventInsert = (eventId: string, payload: object, id = RELATION_ID) => insertMessage(id, [eventId, JSON.stringify(payload)])

// One committed source transaction's message sequence: Begin, the relation metadata (re-sent the
// way a fresh replication connection sends it), one Insert per event, Commit. endLsn is the LSN
// just past the commit record.
const COMMIT_RECORD_LENGTH = 0x28n
const endLsnOf = (commitLsn: bigint) => commitLsn + COMMIT_RECORD_LENGTH

interface TestEvent { eventId: string, payload: object }

function transaction (commitLsn: bigint, events: TestEvent[]): Buffer[] {
  return [
    beginMessage(commitLsn),
    eventRelation(),
    ...events.map(event => eventInsert(event.eventId, event.payload)),
    commitMessage(commitLsn, endLsnOf(commitLsn))
  ]
}

// Monotonic LSN source: every transaction gets a distinct commit LSN, spaced so endLsns never overlap.
let lsnCounter = 0
function nextLsn (): bigint {
  lsnCounter += 1
  return 0x016BC000n + BigInt(lsnCounter) * 0x1000n
}

function event (payload: object = { render: true }): TestEvent {
  return { eventId: randomUUID(), payload }
}

async function feed (receiver: ReplicationReceiver, messages: Buffer[]): Promise<void> {
  for (const message of messages) {
    await receiver.receive(message)
  }
}

async function jobCount (): Promise<number> {
  return await helper.countJobs(ctx.schema, 'job', 'true')
}

describe('pgoutput decoder', function () {
  it('decodes a Begin message', function () {
    const message = decodePgoutputMessage(beginMessage(0x016BC050n, 777))
    expect(message).toEqual({ type: 'begin', finalLsn: 0x016BC050n, commitTimestamp: 0n, xid: 777 })
  })

  it('decodes a Relation message with its columns', function () {
    const message = decodePgoutputMessage(eventRelation())
    expect(message.type).toBe('relation')
    if (message.type !== 'relation') return
    expect(message.id).toBe(RELATION_ID)
    expect(message.namespace).toBe('public')
    expect(message.name).toBe(EVENT_TABLE)
    expect(message.columns.map(c => [c.name, c.typeOid])).toEqual([['event_id', 2950], ['payload', 3802]])
  })

  it('decodes an Insert message with text and null values', function () {
    const id = randomUUID()
    const message = decodePgoutputMessage(insertMessage(RELATION_ID, [id, null]))
    expect(message).toEqual({
      type: 'insert',
      relationId: RELATION_ID,
      tuple: [{ kind: 'text', value: id }, { kind: 'null' }]
    })
  })

  it('decodes a Commit message', function () {
    const message = decodePgoutputMessage(commitMessage(0x016BC050n, 0x016BC078n))
    expect(message).toEqual({ type: 'commit', flags: 0, commitLsn: 0x016BC050n, endLsn: 0x016BC078n, commitTimestamp: 0n })
  })

  it('throws a decode error on an empty message', function () {
    expect(() => decodePgoutputMessage(Buffer.alloc(0))).toThrow(PgoutputDecodeError)
    expect(() => decodePgoutputMessage(Buffer.alloc(0))).toThrow(/empty message/)
  })

  it('throws a decode error on an unknown message type', function () {
    expect(() => decodePgoutputMessage(Buffer.from([0x5a, 1, 2, 3]))).toThrow(PgoutputDecodeError)
    expect(() => decodePgoutputMessage(Buffer.from([0x5a, 1, 2, 3]))).toThrow(/unknown message type tag 0x5a/)
  })

  it('throws a decode error on a truncated Begin message', function () {
    const truncated = beginMessage(0x016BC050n).subarray(0, 10)
    expect(() => decodePgoutputMessage(truncated)).toThrow(PgoutputDecodeError)
    expect(() => decodePgoutputMessage(truncated)).toThrow(/truncated commit timestamp/)
  })

  it('throws a decode error on a truncated Relation message', function () {
    const truncated = eventRelation().subarray(0, 12)
    expect(() => decodePgoutputMessage(truncated)).toThrow(PgoutputDecodeError)
    expect(() => decodePgoutputMessage(truncated)).toThrow(/truncated relation name/)
  })

  it('throws a decode error when a tuple value length exceeds the remaining bytes', function () {
    const truncated = eventInsert(randomUUID(), { a: 1 }).subarray(0, 30)
    expect(() => decodePgoutputMessage(truncated)).toThrow(PgoutputDecodeError)
    expect(() => decodePgoutputMessage(truncated)).toThrow(/truncated column 1 value/)
  })

  it('throws a decode error on a negative tuple value length', function () {
    const head = Buffer.alloc(8)
    head.writeUInt8(0x49, 0)
    head.writeUInt32BE(RELATION_ID, 1)
    head.writeUInt8(0x4e, 5)
    head.writeUInt16BE(1, 6)
    const field = Buffer.alloc(5)
    field.writeUInt8(0x74, 0)
    field.writeInt32BE(-1, 1)

    expect(() => decodePgoutputMessage(Buffer.concat([head, field]))).toThrow(PgoutputDecodeError)
    expect(() => decodePgoutputMessage(Buffer.concat([head, field]))).toThrow(/negative length/)
  })

  it('throws a decode error on trailing bytes after the last field', function () {
    const message = Buffer.concat([commitMessage(0x016BC050n, 0x016BC078n), Buffer.from([1, 2, 3])])
    expect(() => decodePgoutputMessage(message)).toThrow(PgoutputDecodeError)
    expect(() => decodePgoutputMessage(message)).toThrow(/3 trailing byte\(s\)/)
  })

  it('round-trips LSNs between text and bigint', function () {
    expect(formatLsn(0x016BC050n)).toBe('0/16BC050')
    expect(formatLsn(0x16B374D848n)).toBe('16/B374D848')
    expect(formatLsn(0n)).toBe('0/0')
    expect(parseLsn('0/16BC050')).toBe(0x016BC050n)
    expect(parseLsn('16/B374D848')).toBe(0x16B374D848n)
    expect(parseLsn(formatLsn(0x16B374D848n))).toBe(0x16B374D848n)
    expect(() => parseLsn('not-an-lsn')).toThrow(/invalid LSN/)
  })
})

describe('ReplicationReceiver', function () {
  const QUEUE = 'render'
  const SLOT = 'render_slot'
  const TABLE = `public.${EVENT_TABLE}`

  async function startReceiver (options: Partial<ConstructorParameters<typeof ReplicationReceiver>[0]> = {}): Promise<ReplicationReceiver> {
    const receiver = new ReplicationReceiver({
      boss: ctx.boss!,
      slot: SLOT,
      queue: QUEUE,
      table: TABLE,
      schema: ctx.schema,
      ...options
    })
    await receiver.start()
    return receiver
  }

  async function startBossWithQueue () {
    ctx.boss = await helper.start(ctx.bossConfig)
    await ctx.boss.createQueue(QUEUE)
  }

  it('rejects messages before start()', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const receiver = new ReplicationReceiver({ boss: ctx.boss, slot: SLOT, queue: QUEUE, table: TABLE, schema: ctx.schema })
    await expect(receiver.receive(beginMessage(nextLsn()))).rejects.toThrow(/start\(\)/)
  })

  it('turns a committed transaction\'s events into fetchable jobs carrying the event id and payload', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const eventA = event({ url: 'https://example.com/a.png', width: 800 })
    const eventB = event({ url: 'https://example.com/b.png', width: 1024 })
    const lsn = nextLsn()

    await feed(receiver, transaction(lsn, [eventA, eventB]))

    expect(receiver.confirmedLsn).toBe(endLsnOf(lsn))
    expect(receiver.appliedLsn).toBe(endLsnOf(lsn))

    const jobs = await ctx.boss!.fetch(QUEUE, { batchSize: 2 })
    expect(jobs.length).toBe(2)

    const byId = new Map(jobs.map(job => [job.id, job]))
    const jobA = byId.get(eventA.eventId)!
    const jobB = byId.get(eventB.eventId)!

    expect(jobA.data).toEqual({ eventId: eventA.eventId, payload: eventA.payload })
    expect(jobB.data).toEqual({ eventId: eventB.eventId, payload: eventB.payload })
  })

  it('keeps a transaction\'s jobs invisible until its commit arrives, then publishes them as one batch', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const lsn = nextLsn()
    await receiver.receive(beginMessage(lsn))
    await receiver.receive(eventRelation())
    await receiver.receive(eventInsert(event().eventId, {}))
    await receiver.receive(eventInsert(event().eventId, {}))

    // the transaction is still open: nothing may be claimed yet
    expect(await jobCount()).toBe(0)
    expect(receiver.confirmedLsn).toBeNull()

    await receiver.receive(commitMessage(lsn, endLsnOf(lsn)))

    expect(await jobCount()).toBe(2)
    expect(receiver.confirmedLsn).toBe(endLsnOf(lsn))
  })

  it('produces no jobs for a transaction without events but still advances the confirmed LSN', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const lsn = nextLsn()
    await feed(receiver, transaction(lsn, []))

    expect(await jobCount()).toBe(0)
    expect(receiver.appliedLsn).toBeNull()
    expect(receiver.confirmedLsn).toBe(endLsnOf(lsn))
  })

  it('ignores inserts into tables other than the configured one', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const lsn = nextLsn()
    await receiver.receive(beginMessage(lsn))
    await receiver.receive(relationMessage(999, 'other_table', EVENT_COLUMNS))
    await receiver.receive(insertMessage(999, [randomUUID(), JSON.stringify({ ignore: true })]))
    await receiver.receive(commitMessage(lsn, endLsnOf(lsn)))

    expect(await jobCount()).toBe(0)
    expect(receiver.confirmedLsn).toBe(endLsnOf(lsn))
  })

  it('reports a decode error for a truncated row change, produces no jobs for that transaction, and holds the slot position', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const goodEvent = event()
    const lsn1 = nextLsn()
    await feed(receiver, transaction(lsn1, [goodEvent]))
    expect(receiver.confirmedLsn).toBe(endLsnOf(lsn1))

    // a truncated Insert inside the next transaction
    const lsn2 = nextLsn()
    const truncated = eventInsert(event().eventId, { broken: true }).subarray(0, 30)

    await receiver.receive(beginMessage(lsn2))
    await receiver.receive(eventRelation())
    await expect(receiver.receive(truncated)).rejects.toThrow(PgoutputDecodeError)
    await expect(receiver.receive(truncated)).rejects.toThrow(/truncated/)

    // the bad transaction produced nothing, the confirmed position did not pass the last good
    // transaction, and the previously enqueued job is still there
    expect(receiver.failed).toBe(true)
    expect(receiver.confirmedLsn).toBe(endLsnOf(lsn1))
    expect(await jobCount()).toBe(1)

    // while failed, every further message is rejected
    await expect(receiver.receive(commitMessage(lsn2, endLsnOf(lsn2)))).rejects.toThrow(ReplicationError)
    await expect(receiver.receive(commitMessage(lsn2, endLsnOf(lsn2)))).rejects.toThrow(/reset\(\)/)
  })

  it('resumes from the same slot after a decode error and backfills the transactions that were not enqueued', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const eventA = event()
    const lsn1 = nextLsn()
    await feed(receiver, transaction(lsn1, [eventA]))

    // tx2 arrives truncated; tx3 is never reached on this connection
    const eventB = event()
    const lsn2 = nextLsn()
    await receiver.receive(beginMessage(lsn2))
    await receiver.receive(eventRelation())
    await expect(receiver.receive(eventInsert(eventB.eventId, eventB.payload).subarray(0, 30))).rejects.toThrow(PgoutputDecodeError)
    expect(await jobCount()).toBe(1)

    // reconnecting to the same slot replays from the confirmed position: tx2 again, then tx3
    await receiver.reset()
    expect(receiver.failed).toBe(false)

    const eventC = event()
    const lsn3 = nextLsn()
    await feed(receiver, transaction(lsn2, [eventB]))
    await feed(receiver, transaction(lsn3, [eventC]))

    expect(await jobCount()).toBe(3)
    expect(receiver.confirmedLsn).toBe(endLsnOf(lsn3))

    const jobs = await ctx.boss!.fetch(QUEUE, { batchSize: 3 })
    expect(new Set(jobs.map(job => job.id))).toEqual(new Set([eventA.eventId, eventB.eventId, eventC.eventId]))
  })

  it('reports a decode error for a truncated relation metadata message and fails the transaction', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const lsn = nextLsn()
    await receiver.receive(beginMessage(lsn))
    await expect(receiver.receive(eventRelation().subarray(0, 12))).rejects.toThrow(PgoutputDecodeError)

    expect(receiver.failed).toBe(true)
    expect(await jobCount()).toBe(0)
    expect(receiver.confirmedLsn).toBeNull()
  })

  it('reports a decode error for a truncated commit message and produces no jobs', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const lsn = nextLsn()
    await receiver.receive(beginMessage(lsn))
    await receiver.receive(eventRelation())
    await receiver.receive(eventInsert(event().eventId, {}))
    await expect(receiver.receive(commitMessage(lsn, endLsnOf(lsn)).subarray(0, 20))).rejects.toThrow(PgoutputDecodeError)

    expect(receiver.failed).toBe(true)
    expect(await jobCount()).toBe(0)
    expect(receiver.confirmedLsn).toBeNull()
  })

  it('reports a decode error when a declared field length does not match the message bytes', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    // a commit message carrying three bytes too many
    const lsn = nextLsn()
    await receiver.receive(beginMessage(lsn))
    await expect(receiver.receive(Buffer.concat([commitMessage(lsn, endLsnOf(lsn)), Buffer.from([1, 2, 3])])))
      .rejects.toThrow(/trailing byte/)

    expect(receiver.failed).toBe(true)
    expect(await jobCount()).toBe(0)
  })

  it('rejects an insert that references a relation no Relation message described', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const lsn = nextLsn()
    await receiver.receive(beginMessage(lsn))
    await expect(receiver.receive(eventInsert(randomUUID(), {}, 777)))
      .rejects.toThrow(/relation id 777/)

    expect(receiver.failed).toBe(true)
    expect(await jobCount()).toBe(0)
  })

  it('rejects a row whose event_id is null or not a UUID', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const lsn = nextLsn()
    await receiver.receive(beginMessage(lsn))
    await receiver.receive(eventRelation())
    await expect(receiver.receive(insertMessage(RELATION_ID, [null, '{}'])))
      .rejects.toThrow(/event_id is NULL/)

    await receiver.reset()

    const lsn2 = nextLsn()
    await receiver.receive(beginMessage(lsn2))
    await receiver.receive(eventRelation())
    await expect(receiver.receive(insertMessage(RELATION_ID, ['not-a-uuid', '{}'])))
      .rejects.toThrow(/event_id is not a UUID/)

    expect(await jobCount()).toBe(0)
  })

  it('rejects a payload that is not a JSON object', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    const lsn = nextLsn()
    await receiver.receive(beginMessage(lsn))
    await receiver.receive(eventRelation())
    await expect(receiver.receive(insertMessage(RELATION_ID, [randomUUID(), '[1,2,3]'])))
      .rejects.toThrow(/payload must be a JSON object/)

    expect(await jobCount()).toBe(0)
  })

  it('rolls the jobs back when the ledger write fails, and recovers on the next stream', async function () {
    await startBossWithQueue()
    const receiver = await startReceiver()

    // break the ledger after start: the enqueue transaction cannot complete
    const db = await helper.getDb()
    await db.executeSql(`DROP TABLE ${ctx.schema}.replication_slot_state`)
    await db.close()

    const theEvent = event()
    const lsn = nextLsn()
    await expect(feed(receiver, transaction(lsn, [theEvent]))).rejects.toThrow()

    // jobs and ledger are one transaction: nothing is visible and nothing was applied
    expect(await jobCount()).toBe(0)
    expect(receiver.appliedLsn).toBeNull()
    expect(receiver.confirmedLsn).toBeNull()

    // repair the ledger and re-receive from the slot
    const repair = await helper.getDb()
    await repair.executeSql(plans.createReplicationSlotStateTable(ctx.schema))
    await repair.close()

    await receiver.reset()
    await feed(receiver, transaction(lsn, [theEvent]))

    expect(await jobCount()).toBe(1)
    expect(receiver.appliedLsn).toBe(endLsnOf(lsn))
    expect(receiver.confirmedLsn).toBe(endLsnOf(lsn))
  })

  it('does not re-enqueue replayed transactions after a crash, even if their jobs were worked and deleted', async function () {
    await startBossWithQueue()

    const eventA = event()
    const eventB = event()
    const eventC = event()
    const lsn1 = nextLsn()
    const lsn2 = nextLsn()

    const receiver1 = await startReceiver()
    await feed(receiver1, transaction(lsn1, [eventA, eventB]))
    await feed(receiver1, transaction(lsn2, [eventC]))

    // the jobs are claimable, but the process exits before the source slot sees the confirmation
    expect(await jobCount()).toBe(3)
    expect(receiver1.confirmedLsn).toBe(endLsnOf(lsn2))

    // the jobs are worked and removed by the queue's retention policy
    const db = await helper.getDb()
    await db.executeSql(`DELETE FROM ${ctx.schema}.job`)
    await db.close()
    expect(await jobCount()).toBe(0)

    // reconnect with the same slot: the durable ledger already covers both transactions, so the
    // slot may advance to the end of the last enqueued transaction immediately
    const receiver2 = await startReceiver()
    expect(receiver2.appliedLsn).toBe(endLsnOf(lsn2))
    expect(receiver2.confirmedLsn).toBe(endLsnOf(lsn2))

    // the replay must not produce new jobs
    await feed(receiver2, transaction(lsn1, [eventA, eventB]))
    await feed(receiver2, transaction(lsn2, [eventC]))
    expect(await jobCount()).toBe(0)
    expect(receiver2.confirmedLsn).toBe(endLsnOf(lsn2))

    // a transaction committed after them still enqueues, and the slot keeps advancing
    const eventD = event()
    const lsn3 = nextLsn()
    await feed(receiver2, transaction(lsn3, [eventD]))

    expect(await jobCount()).toBe(1)
    expect(receiver2.appliedLsn).toBe(endLsnOf(lsn3))
    expect(receiver2.confirmedLsn).toBe(endLsnOf(lsn3))

    const [job] = await ctx.boss!.fetch(QUEUE)
    expect(job.id).toBe(eventD.eventId)
    expect(job.data).toEqual({ eventId: eventD.eventId, payload: eventD.payload })
  })

  it('reports each advance of the confirmed LSN through onConfirm', async function () {
    await startBossWithQueue()

    const confirmed: bigint[] = []
    const receiver = await startReceiver({ onConfirm: lsn => { confirmed.push(lsn) } })

    const lsn1 = nextLsn()
    const lsn2 = nextLsn()
    await feed(receiver, transaction(lsn1, [event()]))
    await feed(receiver, transaction(lsn2, []))

    expect(confirmed).toEqual([endLsnOf(lsn1), endLsnOf(lsn2)])
  })

  it('awaits an async onConfirm callback before resolving receive()', async function () {
    await startBossWithQueue()

    const confirmed: bigint[] = []
    const receiver = await startReceiver({
      onConfirm: async lsn => {
        await delay(20)
        confirmed.push(lsn)
      }
    })

    const lsn = nextLsn()
    await feed(receiver, transaction(lsn, [event()]))

    expect(confirmed).toEqual([endLsnOf(lsn)])
  })

  it('keeps ledgers of different slots independent', async function () {
    await startBossWithQueue()

    const eventA = event()
    const lsn1 = nextLsn()
    const receiverA = await startReceiver({ slot: 'slot_a' })
    await feed(receiverA, transaction(lsn1, [eventA]))

    // a second slot starts empty: the same transaction is not a replay for it
    const receiverB = await startReceiver({ slot: 'slot_b' })
    expect(receiverB.appliedLsn).toBeNull()
    expect(receiverB.confirmedLsn).toBeNull()

    // but the event id is already taken, so its insert conflicts away and only its ledger moves
    await feed(receiverB, transaction(lsn1, [eventA]))
    expect(await jobCount()).toBe(1)
    expect(receiverB.appliedLsn).toBe(endLsnOf(lsn1))
  })
})
