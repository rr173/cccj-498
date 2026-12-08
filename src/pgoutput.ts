// Decoder for PostgreSQL's logical replication `pgoutput` plugin, protocol version 1.
//
// A walsender delivers one pgoutput message per replication protocol data row, so the input here
// is exactly one complete message per call. The decoder is strict on purpose: a replication
// stream that has lost alignment cannot be resynchronized from inside a message, so truncation,
// a length prefix that disagrees with the byte count, trailing bytes, or an unknown type tag all
// raise PgoutputDecodeError instead of returning a best-effort parse. Callers treat that error as
// fatal for the transaction in flight and resume from the slot's confirmed position.

export class PgoutputDecodeError extends Error {
  constructor (message: string) {
    super(message)
    this.name = 'PgoutputDecodeError'
  }
}

export interface BeginMessage {
  type: 'begin'
  /** LSN of the transaction's commit record. */
  finalLsn: bigint
  /** Commit timestamp as microseconds since 2000-01-01 00:00:00 UTC. */
  commitTimestamp: bigint
  xid: number
}

export interface CommitMessage {
  type: 'commit'
  flags: number
  /** LSN of the commit record. */
  commitLsn: bigint
  /** LSN just past the commit record: the position a consumer confirms to advance the slot. */
  endLsn: bigint
  commitTimestamp: bigint
}

export interface RelationColumn {
  /** Bitmask; 1 marks the column as part of the relation's replica identity key. */
  flags: number
  name: string
  typeOid: number
  typeModifier: number
}

export interface RelationMessage {
  type: 'relation'
  /** Relation id matching the one row-change messages carry. Not a stable oid across sessions. */
  id: number
  namespace: string
  name: string
  replicaIdentity: number
  columns: RelationColumn[]
}

/** One column of a row-change tuple: SQL NULL, an unchanged TOAST value, or the text-format value. */
export type TupleValue =
  | { kind: 'null' }
  | { kind: 'unchanged' }
  | { kind: 'text', value: string }

export interface InsertMessage {
  type: 'insert'
  relationId: number
  tuple: TupleValue[]
}

export interface UpdateMessage {
  type: 'update'
  relationId: number
  /** Replica identity key tuple, present when the message carried a 'K' selector. */
  key: TupleValue[] | null
  /** Full old row, present only for REPLICA IDENTITY FULL relations ('O' selector). */
  old: TupleValue[] | null
  new: TupleValue[]
}

export interface DeleteMessage {
  type: 'delete'
  relationId: number
  /** Whether the tuple is the replica identity key ('K') or the full old row ('O'). */
  kind: 'key' | 'old'
  tuple: TupleValue[]
}

export interface TruncateMessage {
  type: 'truncate'
  relationIds: number[]
  cascade: boolean
  restartIdentity: boolean
}

export interface TypeMessage {
  type: 'type'
  id: number
  namespace: string
  name: string
}

export interface OriginMessage {
  type: 'origin'
  lsn: bigint
  name: string
}

export type PgoutputMessage =
  | BeginMessage
  | CommitMessage
  | RelationMessage
  | InsertMessage
  | UpdateMessage
  | DeleteMessage
  | TruncateMessage
  | TypeMessage
  | OriginMessage

// Message type tags, as sent by the plugin.
const TAG_BEGIN = 0x42 // 'B'
const TAG_COMMIT = 0x43 // 'C'
const TAG_DELETE = 0x44 // 'D'
const TAG_INSERT = 0x49 // 'I'
const TAG_ORIGIN = 0x4f // 'O'
const TAG_RELATION = 0x52 // 'R'
const TAG_TRUNCATE = 0x54 // 'T'
const TAG_UPDATE = 0x55 // 'U'
const TAG_TYPE = 0x59 // 'Y'

// Tuple column kind tags.
const COLUMN_NULL = 0x6e // 'n'
const COLUMN_UNCHANGED = 0x75 // 'u'
const COLUMN_TEXT = 0x74 // 't'

// Update tuple selectors / old-row markers shared by updates and deletes.
const TUPLE_KEY = 0x4b // 'K'
const TUPLE_OLD = 0x4f // 'O'
const TUPLE_NEW = 0x4e // 'N'

// Bounds-checked cursor over one message. Every read names what it is reading so a failure
// reports the field that did not fit, not just an offset.
class Reader {
  #buf: Buffer
  #offset = 0
  #label: string

  constructor (buf: Buffer, label: string) {
    this.#buf = buf
    this.#label = label
  }

  get remaining (): number {
    return this.#buf.length - this.#offset
  }

  #fail (message: string): PgoutputDecodeError {
    return new PgoutputDecodeError(`pgoutput: ${this.#label}: ${message}`)
  }

  #need (length: number, what: string) {
    if (this.remaining < length) {
      throw this.#fail(`truncated ${what}: ${length} byte(s) needed at offset ${this.#offset}, only ${this.remaining} remain`)
    }
  }

  uint8 (what: string): number {
    this.#need(1, what)
    const value = this.#buf.readUInt8(this.#offset)
    this.#offset += 1
    return value
  }

  uint16 (what: string): number {
    this.#need(2, what)
    const value = this.#buf.readUInt16BE(this.#offset)
    this.#offset += 2
    return value
  }

  uint32 (what: string): number {
    this.#need(4, what)
    const value = this.#buf.readUInt32BE(this.#offset)
    this.#offset += 4
    return value
  }

  int32 (what: string): number {
    this.#need(4, what)
    const value = this.#buf.readInt32BE(this.#offset)
    this.#offset += 4
    return value
  }

  uint64 (what: string): bigint {
    this.#need(8, what)
    const value = this.#buf.readBigUInt64BE(this.#offset)
    this.#offset += 8
    return value
  }

  int64 (what: string): bigint {
    this.#need(8, what)
    const value = this.#buf.readBigInt64BE(this.#offset)
    this.#offset += 8
    return value
  }

  cstring (what: string): string {
    const end = this.#buf.indexOf(0, this.#offset)
    if (end === -1) {
      throw this.#fail(`truncated ${what}: no terminating NUL in the ${this.remaining} remaining byte(s)`)
    }
    const value = this.#buf.toString('utf8', this.#offset, end)
    this.#offset = end + 1
    return value
  }

  text (length: number, what: string): string {
    this.#need(length, what)
    const value = this.#buf.toString('utf8', this.#offset, this.#offset + length)
    this.#offset += length
    return value
  }

  // A message that did not consume its buffer exactly is as misaligned as a short one.
  done () {
    if (this.remaining !== 0) {
      throw this.#fail(`${this.remaining} trailing byte(s) after the last field`)
    }
  }
}

function decodeTuple (reader: Reader): TupleValue[] {
  const count = reader.uint16('tuple column count')
  const tuple: TupleValue[] = []

  for (let i = 0; i < count; i++) {
    const column = `column ${i + 1}`
    const kind = reader.uint8(`${column} kind`)

    switch (kind) {
      case COLUMN_NULL:
        tuple.push({ kind: 'null' })
        break
      case COLUMN_UNCHANGED:
        tuple.push({ kind: 'unchanged' })
        break
      case COLUMN_TEXT: {
        const length = reader.int32(`${column} value length`)
        if (length < 0) {
          throw new PgoutputDecodeError(`pgoutput: ${column} value declares a negative length of ${length}`)
        }
        tuple.push({ kind: 'text', value: reader.text(length, `${column} value`) })
        break
      }
      default:
        throw new PgoutputDecodeError(`pgoutput: ${column} has unknown kind tag 0x${kind.toString(16).padStart(2, '0')}`)
    }
  }

  return tuple
}

function decodeBegin (buf: Buffer): BeginMessage {
  const reader = new Reader(buf, 'Begin message')
  reader.uint8('message type')
  const finalLsn = reader.uint64('final LSN')
  const commitTimestamp = reader.int64('commit timestamp')
  const xid = reader.uint32('transaction id')
  reader.done()
  return { type: 'begin', finalLsn, commitTimestamp, xid }
}

function decodeCommit (buf: Buffer): CommitMessage {
  const reader = new Reader(buf, 'Commit message')
  reader.uint8('message type')
  const flags = reader.uint8('flags')
  const commitLsn = reader.uint64('commit LSN')
  const endLsn = reader.uint64('end LSN')
  const commitTimestamp = reader.int64('commit timestamp')
  reader.done()
  return { type: 'commit', flags, commitLsn, endLsn, commitTimestamp }
}

function decodeRelation (buf: Buffer): RelationMessage {
  const reader = new Reader(buf, 'Relation message')
  reader.uint8('message type')
  const id = reader.uint32('relation id')
  const namespace = reader.cstring('namespace')
  const name = reader.cstring('relation name')
  const replicaIdentity = reader.uint8('replica identity')
  const columnCount = reader.uint16('column count')

  const columns: RelationColumn[] = []
  for (let i = 0; i < columnCount; i++) {
    const flags = reader.uint8(`column ${i + 1} flags`)
    const columnName = reader.cstring(`column ${i + 1} name`)
    const typeOid = reader.uint32(`column ${i + 1} ("${columnName}") type oid`)
    const typeModifier = reader.int32(`column ${i + 1} ("${columnName}") type modifier`)
    columns.push({ flags, name: columnName, typeOid, typeModifier })
  }

  reader.done()
  return { type: 'relation', id, namespace, name, replicaIdentity, columns }
}

function decodeInsert (buf: Buffer): InsertMessage {
  const reader = new Reader(buf, 'Insert message')
  reader.uint8('message type')
  const relationId = reader.uint32('relation id')
  const marker = reader.uint8('new tuple marker')
  if (marker !== TUPLE_NEW) {
    throw new PgoutputDecodeError(`pgoutput: Insert message: expected new tuple marker 'N', found 0x${marker.toString(16).padStart(2, '0')}`)
  }
  const tuple = decodeTuple(reader)
  reader.done()
  return { type: 'insert', relationId, tuple }
}

function decodeUpdate (buf: Buffer): UpdateMessage {
  const reader = new Reader(buf, 'Update message')
  reader.uint8('message type')
  const relationId = reader.uint32('relation id')
  const selector = reader.uint8('tuple selector')

  let key: TupleValue[] | null = null
  let old: TupleValue[] | null = null

  if (selector === TUPLE_KEY) {
    key = decodeTuple(reader)
  } else if (selector === TUPLE_OLD) {
    old = decodeTuple(reader)
  } else if (selector !== TUPLE_NEW) {
    throw new PgoutputDecodeError(`pgoutput: Update message: unexpected tuple selector 0x${selector.toString(16).padStart(2, '0')}`)
  }

  if (selector !== TUPLE_NEW) {
    const marker = reader.uint8('new tuple marker')
    if (marker !== TUPLE_NEW) {
      throw new PgoutputDecodeError(`pgoutput: Update message: expected new tuple marker 'N', found 0x${marker.toString(16).padStart(2, '0')}`)
    }
  }

  const newTuple = decodeTuple(reader)
  reader.done()
  return { type: 'update', relationId, key, old, new: newTuple }
}

function decodeDelete (buf: Buffer): DeleteMessage {
  const reader = new Reader(buf, 'Delete message')
  reader.uint8('message type')
  const relationId = reader.uint32('relation id')
  const selector = reader.uint8('tuple selector')

  let kind: DeleteMessage['kind']
  if (selector === TUPLE_KEY) {
    kind = 'key'
  } else if (selector === TUPLE_OLD) {
    kind = 'old'
  } else {
    throw new PgoutputDecodeError(`pgoutput: Delete message: unexpected tuple selector 0x${selector.toString(16).padStart(2, '0')}`)
  }

  const tuple = decodeTuple(reader)
  reader.done()
  return { type: 'delete', relationId, kind, tuple }
}

function decodeTruncate (buf: Buffer): TruncateMessage {
  const reader = new Reader(buf, 'Truncate message')
  reader.uint8('message type')
  const count = reader.uint32('relation count')
  const flags = reader.uint8('flags')

  const relationIds: number[] = []
  for (let i = 0; i < count; i++) {
    relationIds.push(reader.uint32(`relation id ${i + 1}`))
  }

  reader.done()
  return {
    type: 'truncate',
    relationIds,
    cascade: (flags & 1) !== 0,
    restartIdentity: (flags & 2) !== 0
  }
}

function decodeType (buf: Buffer): TypeMessage {
  const reader = new Reader(buf, 'Type message')
  reader.uint8('message type')
  const id = reader.uint32('type id')
  const namespace = reader.cstring('namespace')
  const name = reader.cstring('type name')
  reader.done()
  return { type: 'type', id, namespace, name }
}

function decodeOrigin (buf: Buffer): OriginMessage {
  const reader = new Reader(buf, 'Origin message')
  reader.uint8('message type')
  const lsn = reader.uint64('origin LSN')
  const name = reader.cstring('origin name')
  reader.done()
  return { type: 'origin', lsn, name }
}

/**
 * Decodes one pgoutput v1 message. Throws PgoutputDecodeError when the buffer is not exactly one
 * well-formed message: truncated fields, a value length that disagrees with the byte count,
 * trailing bytes, or an unknown type tag.
 */
export function decodeMessage (buf: Buffer): PgoutputMessage {
  if (!Buffer.isBuffer(buf)) {
    throw new TypeError('pgoutput: message must be a Buffer')
  }

  if (buf.length === 0) {
    throw new PgoutputDecodeError('pgoutput: empty message')
  }

  switch (buf[0]) {
    case TAG_BEGIN: return decodeBegin(buf)
    case TAG_COMMIT: return decodeCommit(buf)
    case TAG_RELATION: return decodeRelation(buf)
    case TAG_INSERT: return decodeInsert(buf)
    case TAG_UPDATE: return decodeUpdate(buf)
    case TAG_DELETE: return decodeDelete(buf)
    case TAG_TRUNCATE: return decodeTruncate(buf)
    case TAG_TYPE: return decodeType(buf)
    case TAG_ORIGIN: return decodeOrigin(buf)
    default:
      throw new PgoutputDecodeError(`pgoutput: unknown message type tag 0x${buf[0].toString(16).padStart(2, '0')}`)
  }
}

/** Formats an LSN the way PostgreSQL prints it, e.g. `16/B374D848`. */
export function formatLsn (lsn: bigint): string {
  const high = lsn >> 32n
  const low = lsn & 0xffffffffn
  return `${high.toString(16).toUpperCase()}/${low.toString(16).toUpperCase()}`
}

/** Parses PostgreSQL's `X/Y` LSN text back into a bigint. */
export function parseLsn (text: string): bigint {
  const match = /^([0-9a-fA-F]+)\/([0-9a-fA-F]+)$/.exec(text)
  if (!match) {
    throw new Error(`invalid LSN format: ${text}`)
  }
  return (BigInt(`0x${match[1]}`) << 32n) | BigInt(`0x${match[2]}`)
}
