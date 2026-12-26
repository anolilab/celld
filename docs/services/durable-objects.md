# Durable Objects / Cells

A Durable Object is a single-threaded actor with its own SQLite database, and
celld calls each running Durable Object a cell. celld replicates the database
to the fleet. Read the
[Cloudflare Durable Objects documentation](https://developers.cloudflare.com/durable-objects/)
for the standard API.

## Example

The [counter example](../../examples/counter) keeps a counter in the key-value
storage of a Durable Object, and it uses `idFromName()` to give each name a
separate counter. A name that the caller already has is the case for
`idFromName()`; to create a new object per session, see
[Create a new agent with `newUniqueId()`](#create-a-new-agent-with-newuniqueid).

<!-- celld-example: counter -->

## API

- `env.AGENT.newUniqueId()` creates a new object with a random id, and
  `env.AGENT.get(id)` returns a stub. `id.toString()` and `idFromString()`
  convert the id to text and back.
- `env.COUNTER.idFromName(name)` returns the id for a stable name, and
  `getByName(name)` performs both steps.
- `ctx.storage.get()`, `put()`, `delete()`, `list()`, and `deleteAll()` are
  the key-value methods.
- `ctx.storage.sql.exec()` runs SQL on the database of the object. An input that
  holds no statement (empty, blank, or only semicolons and comments) fails with
  workerd's sentence, `SQL code did not contain a statement.`, with no
  `SQL error:` before it. A `true` or `false` that is bound is stored as the text
  `'true'` or `'false'`, as in workerd (see
  [Upgrading: booleans bound in SQL](#upgrading-booleans-bound-in-sql)).
- `transaction()` and `transactionSync()` group several writes.
- `storage.setAlarm()`, `getAlarm()`, and `deleteAlarm()` manage one alarm per
  object, and celld calls the `alarm(alarmInfo)` handler.
- `ctx.acceptWebSocket()` accepts a hibernatable WebSocket, and celld calls
  `webSocketMessage()` for each frame.
- `blockConcurrencyWhile()` closes the input gate.
- `storage.sync()` waits for the durability of the earlier committed writes.

## Identity and addressing

celld creates the object at the first call on a stub, not at `get()`.

`idFromName()` derives a 64-digit hexadecimal id with HMAC-SHA-256 over the
name, under a key that celld builds from the script name and the class name.
One name therefore reaches one object from every node. `ctx.id.name` holds the
name when it is 1024 UTF-8 bytes or less, as on Cloudflare; a longer name still
routes correctly.

`newUniqueId()` draws random bytes, so keep its `toString()` form to reach the
object again. `idFromString()` verifies the HMAC, so celld refuses an id from a
different namespace.

### Create a new agent with `newUniqueId()`

`newUniqueId()` is the default way to create a new agent: one object per
session, conversation, upload, or job. Make the first call to the object in
the same request that creates the id, and return `id.toString()` so that the
client can come back to the object later.

```js
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method === "POST" && url.pathname === "/agents") {
      const id = env.AGENT.newUniqueId();
      // The first call to the new object happens in this request.
      const stub = env.AGENT.get(id);
      const init = await stub.fetch("https://agent/init", { method: "POST", body: await request.text() });
      if (!init.ok) return init;
      return Response.json({ id: id.toString() });
    }
    // Check here that the caller may use this agent; see below.
    const id = env.AGENT.idFromString(url.searchParams.get("id"));
    return env.AGENT.get(id).fetch(request);
  },
};
```

An id is a reference, not a permission: anyone who holds `id.toString()` can
reach the object through a route like the one above. For a private session or
conversation, authenticate the caller and check that it may use that id before
forwarding, for example by storing the owner with the id.

Use `idFromName()` when the caller already has a stable name for the object,
such as a room name or a user key, so that every request derives the same id
and no one has to store it. `idFromName()` stays supported and is the right
choice in that case.

Calling the new object in the request that creates its id is the recommended
pattern, because celld can then set the object up as part of that request. celld
also supports ids that are minted ahead of time in batches, or handed out and
first used much later, such as after the node restarted. Those first calls
work, but they take a slower path and cost more bucket requests than a first
call in the request that minted the id.

A rename of the Worker script therefore reaches new, empty objects, and the old
objects keep their storage under the old ids.

## Ownership and the single-threaded model

Exactly one node serves a cell at a time. A node claims a cell with a
conditional write of an ownership record to the fleet bucket. Each activation
advances a fencing epoch that appears in the storage prefix, so a node that
lost the cell writes only into a superseded prefix. The
[guarantees](../guarantees.md) page gives the full mechanism. celld forwards
each stub call to the owner node.

Inside the cell, one synchronous turn runs at a time. An event that awaits can
overlap another event. While `blockConcurrencyWhile()` closes the input gate, no
new event starts. While a `transaction()` is open, only its own code runs: other
code that resumes from a timer, a call, or a fetch waits until the transaction
ends, also when it is code of the same event.
celld holds a response until a durability proof covers every write that the
response can reveal, as the Cloudflare
[output gate](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)
does, so an application does not have to `await` a `put()`.

The output gate holds each WebSocket frame only for its own proof, so a
`webSocketMessage()` handler that sends and then awaits delivers that frame
while it runs. On one socket, celld starts message handlers in arrival order
but does not wait for one to finish before the next starts, so an incoming
message can cancel work that an earlier handler awaits. A hibernatable socket
delivers frames in send order across WebSocket handlers and RPC methods.

A cell keeps no in-memory state across an eviction, so the constructor runs
again at the next event. Ownership can also move when a node stops or drains,
or when idle rebalancing moves a hibernated cell. A hibernatable WebSocket
survives hibernation on the same node, and it closes when the cell moves, so
the client must reconnect.

## Durable storage and alarms

A class that a `new_sqlite_classes` migration declares can use the key-value
methods and `ctx.storage.sql.exec()`. The `transactionSync()` callback receives
no argument, as in workerd, and a throw rolls it back. A transaction can start
a nested transaction; a failed nested transaction discards only its own
writes, and the enclosing transaction can still commit.

The synchronous `ctx.storage.kv.list()` iterator reads one entry per step and
does not block later writes. Each step resumes after the last returned key, so
it can observe a change to an entry that it has not returned yet. A new call to
`kv.list()` invalidates the previous iterator for that object.

celld captures each write as an LTX segment and replicates it to
`cells/<cell>/ltx/e<epoch>/` in the fleet bucket. In a fleet of two or more
nodes, the owner answers when each of its one or two followers holds the write
on disk, and the bucket upload follows. On a single node, every write waits for the object
store.

celld does not answer a successful `setAlarm()` until a durable wake entry in
the bucket covers the alarm. A hibernated cell fires its alarm on its owner
node. One node holds the waker role, and it wakes only a cell whose owner
stopped.

## Differences from Cloudflare

- celld makes no placement, migration, or jurisdiction promise. A cell runs on
  a node of your fleet, and `newUniqueId({ jurisdiction })` and
  `namespace.jurisdiction()` throw.
- The key of a namespace contains the script name, so a rename of the script
  changes every id that `idFromName()` derives.
- A `migrations` entry accepts `tag` and `new_sqlite_classes` only. A class
  rename, a class delete, and a class transfer stop the deployment.
- A Durable Object event keeps pending I/O active after the handler returns, so
  a timer or a subrequest does not require `ctx.waitUntil()`.
- The imported `waitUntil()` and `ctx.waitUntil()` can add work while previously
  registered background work remains active.
- An RPC stub cannot cross an isolate boundary. See
  [RPC](../cloudflare-compat.md#rpc).
- An outbound WebSocket does not continue after the object moves to another
  node.
- `SqlStorage.Cursor.toArray()` gives a celld-specific error near the V8 heap
  limit.
- `storage.sync()` waits for the object store or the fleet ensemble to hold all
  earlier committed writes. The operation uses the shorter of the 10-second
  `CELLD_LTX_DURABILITY_TIMEOUT_SECS` default and the 15-second
  `CELLD_OPERATION_DEADLINE_MS` default.
- `storage.sync()` rejects during an open transaction and after an object abort.
  Without an object store, it resolves after the local commit.
- A transaction and `blockConcurrencyWhile()` have a 30-second limit. A timeout
  resets the object and rolls back an open transaction.
- A transaction is a `blockConcurrencyWhile()` block, as in workerd. Blocks and
  transactions start one at a time, in the order they were called. A call that
  belongs to the block that holds the gate nests under it: one the event that
  opened the block makes, or one a stub the block created makes. Any other call
  waits for its turn, so a block that awaits a transaction another event starts
  after the block began never sees it run. The block ends at the 30-second limit
  and the object resets.
- Code that resumes while a transaction is open that it is no part of waits for
  the end of it, as in workerd, and what waits resumes in the order in which the
  operations finished. That holds for other events and for the other work of the
  event that opened the transaction. The handler budget of a waiting event still
  runs, and a client that goes still ends it. The code of a transaction is its
  callback, what the callback starts, nested transactions, and the calls of a
  stub that it created. A transaction that awaits work from before it started
  cannot end, since that work waits for it, and it fails at the 30-second limit;
  see [how to write it instead](../cloudflare-compat.md#durable-object-transactions).
  The error then says how many operations the
  transaction held back, and the node logs `transaction_limit`. The object is
  reset, so an event that waited gets that error as the result of its operation,
  or, after a timer, an error from its next storage call.
- A call that waits for its turn is refused when its event is aborted or
  retired, or when its client has gone before the event answered, so a client
  that retries does not run it twice. The exception for `waitUntil` is per event,
  not per call: an event with any `waitUntil` work keeps all its queued calls,
  and a retry of such an event can run them twice. A block that the constructor
  takes is never refused for a client that goes, since a half-built object
  would be built again over what the running block changes. Only the retirement
  of its event refuses it, and then the object is dropped for the next event to
  build.
- After an object is reset or aborted, every storage and SQL call of its
  callbacks that still run fails with "storage is closed" before it queues
  anything. Every reset of the object (an abort, `process.exit`, a failed or
  timed-out block, the retirement of the event that holds the gate) rolls back
  the transaction that is open, before the next event can read through it, and
  a callback of the old object that settles later neither commits nor rolls
  back anything.
- When a constructor throws, the blocks and transactions it asked for never
  start, and its `storage.put()` calls that are still queued are dropped. What it
  wrote with `sql.exec()` or `transactionSync()` before it threw is stored, where
  workerd discards it.
- A failed handler still waits for the durability of any value or write that it
  can expose. A celld-generated failure that exposes no object value returns
  immediately.
- Outside an explicit transaction, a SQL write cursor must finish before a
  response, an outbound effect, or `storage.sync()`. An unfinished `RETURNING`
  cursor holds uncommitted writes, so celld rejects that output with an error.
  A read cursor can remain open.

The [Cloudflare compatibility](../cloudflare-compat.md#services) page
lists the runtime APIs and the unsupported services.

## Upgrading: booleans bound in SQL

**This is a breaking change.** `ctx.storage.sql.exec()` of a Durable Object, of
a facet and of every other path to that API now binds `true` as the text `'true'`
and `false` as the text `'false'`, on every compatibility date, as workerd does.
Before, it bound the integers 1 and 0. D1 is not changed: there `true` is 1 and
`false` is 0, as in Cloudflare's D1, and so are the tables that celld keeps for
KV, Queues, Workflows and the rest of its own.

What an existing application sees: the rows it wrote earlier hold 1 and 0, and a
bound boolean does not find them. `WHERE done = ?` with `true` finds a row that
holds `'true'` and misses one that holds `1`. A new row is found by `= 'true'`
and no longer by `= 1`, and `typeof(done)` is `'text'` for it. A column with
`INTEGER` or `REAL` affinity keeps the text a boolean binds (SQLite cannot turn
`'true'` into a number), and a `STRICT` column of type `INTEGER` or `REAL` refuses
it, as in workerd.

How to go on, either way:

- Bind the number: `sql.exec("... WHERE done = ?", Number(flag))` finds the old
  rows and stores 1 and 0, as before.
- Or rewrite the stored rows once, then bind booleans. For a table `todos` with a
  column `done`, run this once, from a migration that is guarded by a version of
  its own:

  ```sql
  UPDATE todos
  SET done = CASE WHEN done = 1 THEN 'true' ELSE 'false' END
  WHERE done IN (1, 0);
  ```

  It finds the old values as the column kept them: 1 in most columns, `1.0` in a
  `REAL` one and the text `'1'` in a `TEXT` one. `NULL` and other values stay, and
  a second run changes nothing. A `STRICT` column of a number type cannot take
  the text, so bind `Number(flag)` there.
  Run it for every column that was ever bound as a boolean, and read the values
  back as text afterwards (`row.done === "true"`): workerd returns them as text
  too, so a Worker that runs on both sees the same.

Statements that worked with 1 and 0 and now fail or answer otherwise, as in
workerd:

- A `STRICT` table refuses a boolean in a column of type `INT`, `INTEGER`, `REAL`
  or `BLOB` (`TEXT` and `ANY` store it). An `INTEGER PRIMARY KEY` refuses it.
- A `CHECK (c IN (0, 1))` refuses it. Write `CHECK (c IN ('true', 'false'))`, or
  bind `Number(flag)`.
- `CASE WHEN ? THEN ...` and `WHERE ?` with `true` are false, since `'true'` is
  not a number; a number is what they test. Arithmetic on it (`? + 1`) treats the
  text as 0.

A column that holds both kinds at once is matched by `= 1` for one and by
`= 'true'` for the other, so do not leave one in that state. A bare `WHERE done`
finds neither `'true'` nor `'false'`, since neither is a number: write
`WHERE done = 'true'`.
