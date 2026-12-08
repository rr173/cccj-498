# Replication

`ReplicationReceiver` turns a PostgreSQL logical replication slot into a job producer. It consumes the slot's `pgoutput` v1 stream and enqueues each committed transaction's events as ordinary pg-boss jobs, so an application can hand work to a queue living in another PostgreSQL database without calling pg-boss itself: it just inserts into an outbox table inside its own database transaction.

```
app database                          pg-boss database
┌──────────────────┐  logical slot   ┌──────────────────────────────┐
│ outbox table     │ ──────────────▶ │ ReplicationReceiver → queue  │
│ (event_id,       │   pgoutput v1   │                              │
│  payload jsonb)  │                 │ worker.fetch() → render      │
└──────────────────┘                 └──────────────────────────────┘
```

## Source table contract

The receiver consumes one append-only published table with two columns:

| Column | Type | Becomes |
| --- | --- | --- |
| `event_id` | `uuid` | the job's id, and `data.eventId` |
| `payload` | `jsonb` (a JSON object) | `data.payload` |

```sql
create table render_events (
  event_id uuid primary key,
  payload jsonb not null
);

create publication render_events_pub for table render_events;
-- created with the pgoutput plugin, protocol version 1
select * from pg_create_logical_replication_slot('render_slot', 'pgoutput');
```

Every committed source transaction's inserts become jobs in the configured queue, visible as one batch once the transaction's commit arrives. A transaction with no inserts into the table produces no jobs. Updates and deletes are out of scope (the table is append-only) and never produce jobs.

## Usage

The receiver is fed one binary `pgoutput` message at a time — the payload of one replication protocol data row — as delivered by your replication connection. It does not open the connection itself.

```js
import { PgBoss, ReplicationReceiver } from 'pg-boss'

const boss = await new PgBoss(process.env.QUEUE_DATABASE_URL).start()
await boss.createQueue('render')

const receiver = new ReplicationReceiver({
  boss,
  slot: 'render_slot',            // the source slot's name
  queue: 'render',                // the queue events become jobs in
  table: 'public.render_events',  // the published outbox table
  onConfirm: async lsn => {
    // report the LSN back to the source as a standby status update
    await connection.confirm(lsn)
  }
})

await receiver.start()

for await (const message of connection.stream('render_slot')) {
  await receiver.receive(message) // one pgoutput message
}
```

A worker on the same queue then receives each event with its original id and body:

```js
await boss.work('render', async ([job]) => {
  const { eventId, payload } = job.data
  // job.id === eventId
})
```

### Options

| Option | Description |
| --- | --- |
| `boss` | The started `PgBoss` instance to enqueue into |
| `slot` | Source replication slot name; identifies the receiver's ledger row |
| `queue` | Queue the events are enqueued into |
| `table` | Published table, `public.render_events` or `render_events` (`public` assumed) |
| `schema` | pg-boss schema holding the receiver's ledger table. Defaults to `pgboss` |
| `jobOptions` | Extra job options (retry, expiration, ...) applied to every enqueued job |
| `onConfirm` | Called with the confirmed LSN each time it advances |

### `start()`

Creates the receiver's ledger table (`replication_slot_state`) in the pg-boss schema if needed and loads the slot's durable high-water mark. Call once before `receive()`.

### `receive(message)`

Decodes and applies one `pgoutput` v1 message. Events are buffered per source transaction and enqueued only when its commit arrives: the whole transaction's jobs and the ledger update commit in a single database transaction.

### `reset()`

Clears a failure and re-reads the ledger. Call it after reconnecting to the slot before feeding the fresh stream.

### `confirmedLsn`, `appliedLsn`

`appliedLsn` is the end LSN of the last source transaction whose jobs are durably enqueued. `confirmedLsn` is the position the source slot may be confirmed to: everything at or before it is either enqueued or carried no events.

## Exactly-once and recovery

The enqueue and the ledger row recording the transaction's end LSN commit atomically. If the process exits after the jobs are claimable but before the source slot sees the confirmation, the slot replays the transaction on reconnect — and the receiver, seeing it at or below the ledger's high-water mark, confirms it without enqueueing again, even if the original jobs were already worked and deleted by retention. Transactions committed later still enqueue normally, and the slot advances to the end of the last enqueued transaction.

## Decode errors

A truncated relation, row change, or commit message — or a field length that disagrees with the message's bytes — rejects `receive()` with a `PgoutputDecodeError` describing the field that did not fit. The transaction carrying the bad message produces no jobs, and the confirmed LSN does not advance past it, so the slot replays it. Previously enqueued transactions are unaffected. The receiver then rejects every further `receive()` until `reset()` prepares it for a fresh stream from the slot's confirmed position:

```js
try {
  await receiver.receive(message)
} catch (err) {
  await reconnect()   // the slot replays from its confirmed position
  await receiver.reset()
}
```
