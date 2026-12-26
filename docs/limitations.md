# Limitations

celld v0.6.3 is a beta release with these operational limits. See
[Cloudflare compatibility](cloudflare-compat.md) for the supported services,
APIs, and Wrangler configuration.

## Fleets

- A fleet runs one application. celld has no account service, multi-tenant
  scheduler, or managed ingress.
- A fleet stores its durable state in an S3-compatible bucket, a Google Cloud
  Storage bucket, or an Azure Blob Storage container. Only `celld dev` can use
  the local SQLite object store.
- `celld dev` runs several projects in one node, with one listener for the first.
  A project that no loaded project binds is not loaded, cron triggers run for
  the first project only, and `celld d1 --local` reads the first project's
  state and supports only its databases. Two loaded projects cannot export a
  Durable Object class of the same name.
- Ownership balancing counts cells by node weight, not by CPU or memory use.
  It moves only hibernated cells, so a fleet without idle eviction balances
  only the cells that hibernate on their own.

## Deployments

- After a deploy, the previous deployment keeps serving the requests it
  already holds. It lives at most `CELLD_RETIRE_DEADLINE_S` (default:
  `CELLD_HANDLER_BUDGET_S` plus the longer of 60 seconds and
  `CELLD_DEPLOY_MAX_AGE_S`). Then celld ends what was still running
  there at that moment, including `waitUntil` work and open streams, answers those requests
  with an error, logs `retire_deadline_forced`, and frees the isolates. Finish
  background work within that time, or start it again from the new deployment.
  A request that starts on a cell after the deadline, before the cell has moved
  to the new deployment, is not ended by the deadline. A setting at or below
  `CELLD_HANDLER_BUDGET_S` or `CELLD_DEPLOY_MAX_AGE_S` is refused at start, so a
  handler within its budget is never cut short by it.
- When an event is ended (by the deadline, a move, a restart, a shutdown or a
  client that hung up), the operations it still had pending are rejected with
  the reason it was ended, and an operation a stale continuation of it starts
  is rejected too. A promise that another event holds for that work therefore
  rejects, not waits for ever. The timers of a Durable Object (`setTimeout`,
  `setInterval` and `AbortSignal.timeout`), and of a facet, do not end with
  their event: the object keeps them, and their callbacks never run before
  their deadline. A live event of the object that has work in hand takes the
  timers due within the next second, and arms them again for the time they have
  left, unless it holds the object's input gate or waits in its line for it (a
  callback would join its transaction or block). Any other timer runs at its
  deadline in an event of the object's own, which waits for the gate as every
  event does, and what it writes before it answers opens the durability barrier
  a WebSocket lifecycle handler's write does; what a callback writes after an
  `await` is gated as a later request's is. A live event that has taken a timer
  and then opens a transaction can have the callback's write rolled back with
  it, as on a platform where the callback runs in that event. A callback runs in the async context it was made in,
  with the budgets of the event that runs it, and its timer does not keep that
  event open or extend the time its `waitUntil` work may take. Timers due
  together run in the order they were made. A timer holds no isolate,
  admission slot or generation. It does not keep the object loaded either, and
  here it differs from the platform, where a pending timer can keep an object
  from being evicted for up to 15 minutes: an object that is evicted or moves
  to another node drops its timers, and they never run after it wakes, while
  an object that stays loaded runs them, so an interval left behind runs until
  the object leaves the node (idle eviction is off unless `CELLD_IDLE_EVICT_S`
  is set). The same holds when `ctx.abort()`, a failed `blockConcurrencyWhile`
  or a constructor that throws drops the instance: the timers it made never run
  for the next one. Only the timers whose event has ended go then. A call that
  is still running on a timer of its own goes on, as on an object that was not
  reset, and what it arms from then on is the old instance's: it stops with the
  call, and does not run for the next instance. The instance is the one the
  event was given (the one being built, for work a constructor starts), and
  rides on the async context of the event's code, so it goes with the last of
  that code; work that no event of the object started, a call back into it
  through a stub, arms for the instance that is current. A timer that is already
  running when its instance is reset runs until the event that holds it ends,
  and an interval holds an answered event open, as it does on a node without
  this change; it ends with the object's eviction or the node's leaving. An `AbortSignal.timeout` is such
  a timer, and it holds nothing at all: it lets an answered event end, and any call, listener or
  `fetch` that later uses the signal still sees it abort. A timer that a
  continuation of an ended event starts never fires. A stateless Worker keeps no
  timer past its request: its callbacks do not run for another request, and a
  promise built on one stays pending for whoever awaits it. An object keeps at
  most 1024 timers whose events ended, and an isolate 16384 (a quarter more
  between two counts); past that the timers that are not due go, the timeout
  signals' first and the oldest first, and a timer that is due goes last, and
  the node logs `orphaned_timers_dropped`. What events that end in their first
  turn leave is counted every 256 timers armed, so up to 255 more can be kept
  between two counts. A wake of an object is no use of it, so a timer left
  behind does not put off its idle eviction, and a wake that arrives while the
  object is being evicted is refused, and asked for again once it is not. An
  interval that goes on writing keeps its object in memory all the same: each
  round's write is on the output gate until it is durable, a write that is on
  the gate keeps its request active, and a cell with an active request is not
  evicted, so rounds that come faster than the store proves them are never
  idle. At most 8 rounds of one interval run at once: the object skips a round of its own
  that finds the limit, with a warning, and an interval whose callback never
  settles stops itself and nothing else. A timer can run a little after its
  deadline when the isolate is busy. A timeout signal passed to an entrypoint
  call of the same Worker (`ctx.exports`) is not mistaken for one that can never
  settle. An operation that cannot keep an event alive, such as a retained
  container exec read, is dropped with the event and not rejected, since its
  holder subscribes again in a later event; `container.monitor()` is rejected,
  as every other operation is. A write the
  ended event had not committed is not acknowledged. The handlers that rejection runs cannot write: a storage
  or SQL call there throws the same reason, and an operation they start is
  rejected. Rolling back an open transaction, dropping queued puts and closing
  a cursor stay allowed, so the unwinding leaves nothing open. Work a client
  hang-up leaves in `waitUntil` is not ended, so it keeps its access. It is ended
  by a time limit instead, counted from the moment celld released the reply
  to the client, with a `background_budget_forced` log line. An HTTP fetch to a
  Worker and a Worker entrypoint RPC call get `CELLD_BACKGROUND_BUDGET_S`
  (default 30, the Workers limit). A Durable Object may run far longer, so a
  Durable Object fetch or RPC call, a queue batch, an inbound email, a
  WebSocket message and an alarm get `CELLD_HANDLER_BUDGET_S`. A tail delivery
  to a Worker named in `tail_consumers` ends after 30 s from its start, or at
  that budget if it is shorter; a `tail()` that a Dynamic Worker names in
  `WorkerCode.tails` is an ordinary call, bounded by the handler budget and not
  by 30 s. An event that loads a Dynamic Worker with `tails` must outlive the
  child, whose report exists only after the child's own `waitUntil` work has
  ended, so all of its `waitUntil` work, not only the delivery, gets the longer
  of `CELLD_HANDLER_BUDGET_S` and `CELLD_BACKGROUND_BUDGET_S` plus 5 s, counted
  from its answer, whatever kind of event it is. At the defaults that is the
  handler budget, as for any other event. An answer that carries a streamed body, a
  WebSocket the request asked for, or a Durable Object RPC reply with a stream
  or stub has no limit but the work itself, and that exemption is not withdrawn
  when the stream ends, the client leaves or the host refuses the upgrade. A
  method's own `waitUntil` work that a plain RPC reply waits for is not covered.
  An answered event whose `waitUntil` work
  waits only on a promise another request resolves stays alive until that
  request settles it or its limit runs out.
  An isolate remembers the ids of the last 262144 events it ended; a
  continuation of an event that completed normally is never refused. Past that
  many in one isolate, the continuations of older events are refused as well,
  so a stale write fails closed.
- `/state` reports `deployment.retiring`: how many superseded deployments still
  hold isolates, and the age in milliseconds of the oldest. A cell that has not
  yet moved to the new deployment keeps its isolate until it does.

## Durable Object events

- While an event holds the input gate by a `blockConcurrencyWhile()` block with
  no transaction open, an event that is already inside the object still resumes
  from a timer, a call, or a fetch. In workerd it waits for the end of the block.
- While an event has a transaction open, a write of another event that a shared
  JavaScript promise resumed is refused with an error, and a read is not. In
  workerd that write is part of the transaction.
  So a loop that one event started cannot write for the transaction of another.
- Other work of the event that opened the transaction is part of it, even when it
  started outside the callback, and ends with its rollback. In workerd that work
  waits for the end of the transaction. Await the transaction before you start
  other writes in the same event.
- A transaction that awaits a call of a stub which was already running when it
  began cannot end, since that call waits for it. It fails at the 30-second
  limit, as in workerd.

## Storage limits

Each cell and each D1 database has its own SQLite file. Two limits bound it,
and both match Cloudflare where Cloudflare documents a value.

| Limit | Default | Setting | At the limit |
| --- | --- | --- | --- |
| Time of one SQL statement | 30 seconds | `CELLD_SQL_STATEMENT_TIMEOUT_MS` | SQLite interrupts the statement. The call fails with `SQL statement exceeded the time limit of N ms and was interrupted`. |
| Size of one database | 10 GiB | `CELLD_MAX_DATABASE_BYTES` | The write that would grow the file past the limit fails with `storage limit exceeded`. Deleting rows makes room again. |

A value of `0` removes the limit. A setting that is not a whole number, or a
size below one 4096-byte page, stops celld at startup and names the variable
and its value.

- The time bound covers application SQL: `ctx.storage.sql.exec()`, a cursor
  step, and each statement of a D1 `prepare`, `batch`, `exec`, or migration.
  It does not cover the key-value API or celld's own statements.
- The clock starts before the statement is prepared, the same on every path:
  the first and later statements of an `exec`, `ctx.storage.sql.ingest`, D1,
  and a multi-statement batch. Preparing counts against the bound, and the
  time a statement records in the [statistics](telemetry.md#sql-statements)
  runs on that same clock. Each statement of a batch has its own bound, not
  one shared by the call. A cursor step has its own, from the call that
  steps it. With the bound at `0`, celld installs no SQLite check at all.
- A statement interrupted outside a transaction, or a read inside one, is an
  ordinary error and the cell keeps serving. A write interrupted inside a
  `transaction()` or `transactionSync()` makes SQLite discard the whole
  transaction, so the cell restarts as described in
  [Guarantees](guarantees.md). A D1 `batch`, `exec`, or migration rolls back
  and the database keeps serving.
- The check runs between SQLite's virtual-machine instructions, so one long
  instruction (a large sort, `CREATE INDEX`, an extension's scan) can run past
  the bound before it is interrupted.
- The size limit counts database pages, so it includes indexes and free pages
  inside the file. The write-ahead log is not counted: it is transient and
  reclaimed at checkpoints. A write that would grow the file past the limit
  fails with the message above and SQLite rolls back the statement. Outside an
  application transaction that restarts nothing: the database stays consistent
  and keeps serving reads and writes that fit. Only the engine's own D1 `batch`,
  `exec` and migration brackets roll back without a restart; see the next item
  for a transaction the application opens.
- A cap hit inside an application `transaction()` or `transactionSync()`
  makes SQLite discard the whole transaction, so the object restarts as
  described in [Guarantees](guarantees.md): the application could otherwise
  catch the error and commit later writes outside the transaction. A Workflow
  cell at its cap therefore restarts repeatedly until space is freed; it cannot
  write anyway. A full disk, which raises the same error code while the file is
  below the limit, fails the cell closed the same way.
- Each database has its own limit: a Durable Object, each of its facets, and
  each D1 database.
- A limit set below the size of an existing database does not stop it opening,
  for a Durable Object or a facet. celld's own opening writes (the schema, a
  facet's scope rewrite) are not refused, and neither are the first pages of a
  new database, even under a tiny limit. Reads work, and an application write
  that needs a new page fails until deletes free pages inside the file.

## Networking and security

- celld does not terminate TLS. Terminate public TLS at an ingress proxy, and
  put the internal listener on a private network or an encrypted overlay.
- Peer traffic is plaintext HTTP. The fleet HMAC authenticates tunnel
  establishment and control requests but does not encrypt data, so the network
  must provide confidentiality.
- The fleet bucket controls the fleet. Give its credentials access to one fleet
  only. See [Security](security.md).
- The host sets the framing headers of every request it sends, to an origin and
  to a peer: a `Content-Length`, `Transfer-Encoding`, `Connection`,
  `Keep-Alive`, `TE`, `Trailer` or `Upgrade` (other than a WebSocket handshake)
  that a Worker sets on a request is not sent, nor is one it sets on its own
  response. A Worker that sets `Host` on an outbound `fetch()` to reach a virtual
  host loses it, as on workerd: the request names the host of its URL. A request
  that a Worker makes with no body states a length of zero, unless it is a `GET`
  or a `HEAD`. A client's request with a chunked body that a Worker forwards goes
  out chunked, as on workerd.
- A redirect that a `fetch()` follows goes through one follower: up to 20 hops,
  a relative `Location`, and the `Authorization` header removed on a change of
  origin and no other header, as on workerd. The first hop goes where the
  request went, and so does every hop after it: a request to a service binding,
  an object's stub or a loaded Worker comes back to that service, object or
  Worker, whatever host the `Location` names, so a header never leaves for the
  network that way. A redirect from an object's stub or a loaded Worker was
  returned unfollowed before; it is followed now, as on workerd, and a Worker
  that handled the `302` itself gets the answer of its target instead (use
  `redirect: "manual"` to keep the `302`). `Authorization` is removed on every
  change of origin; workerd does that from 2025-09-01 under
  `strip_authorization_on_cross_origin_redirect`, and celld does it without the
  date. As on workerd, every other header of the request goes with a redirect to
  another origin, `Cookie` and `Proxy-Authorization` included, where celld
  removed those two before;
  `CELLD_FETCH_STRIP_REDIRECT_CREDENTIALS=1` removes them again (see
  [Credentials on a redirect](security.md#credentials-on-a-redirect)).
  The credentials in an address (`user:password@`) are not sent, as on
  workerd. A body that can be read once (a stream) is not sent again: a 303
  drops it, any other redirect that needs it is a `TypeError`.
  `redirect: "error"` needs the `fetch_redirect_error` flag (on from
  2026-12-22). A request on a connection the peer had already
  closed, which got no answer, is sent again once on a new connection when
  nothing of it reached the connection, whatever its method, or when it is
  idempotent (`GET`, `HEAD`, `OPTIONS`, `TRACE`, `PUT`, `DELETE`) and its body
  is a buffer or none. A `POST` or a `PATCH` of which some was sent fails with
  `Network connection lost.`, since the peer may have acted on it; the Worker
  decides what to do. A streamed body is never sent again.
- A `Request` and a `Response` check what workerd checks: a status outside 200
  to 599 (a 101 only with a `webSocket`), a body for a 204, 205 or 304, a
  `statusText` with a control character, a body for a `GET` or a `HEAD`, and a
  body stream that is held by a reader, was read from or was cancelled. A body
  is read once, and `new Request(prior)` takes the body of `prior`. A string
  body gives `content-type: text/plain;charset=UTF-8`. A URL that is not
  absolute is refused by a `Request` from 2024-06-03 (`fetch_standard_url`). A
  `fetch()` aborted while its body is read fails the reads with an error made
  from the reason, not the reason itself, and closes the connection; a body that was passed on to the client reaches it as one that was cut off, not as a whole one. The signal of another request, or of an object's earlier call, does the same to a fetch that this one is reading. An answer of 204, 205 or 304 has no body, whoever gives it (an object, a service, a loaded Worker, the assets, or the network). Before 2024-06-03 an
  address that does not parse is answered by workerd with an internal error that
  carries a reference of its own; celld says `Invalid URL`.
- `CELLD_FETCH_TIMEOUT_S` (120 s) bounds a `fetch()` from its start until the
  head of the response has arrived, which includes sending a request body that
  is a stream: a producer that is slow past it fails the fetch. A chain of
  redirects shares that one budget. The body of the response is bounded by
  `CELLD_FETCH_BODY_IDLE_S` (120 s without a chunk while the script waits
  for one, which is what the whole request had before) and by nothing else, so a
  long stream is not cut at a fixed time. The time in which the script does not
  read is not counted.
  An upload that is still sending when the handler returns goes on as
  `waitUntil` work, bounded by `CELLD_BACKGROUND_BUDGET_S` (`CELLD_HANDLER_BUDGET_S`
  for an object); when that ends, the body fails instead of ending, so the peer
  does not take the part it has for the whole. An event that answered with a
  stream has no such limit while the stream goes on, and the budget counts from
  the moment the stream has ended or failed, or the client has left.
- `fetch()` decodes a `gzip` or `br` response with two differences from workerd
  that are errors there. A `200` with an empty body and a `Content-Encoding` reads
  as an empty body here; workerd fails the read. A `br` body that has bytes after
  the end of the compressed data reads as the decoded bytes here, and the bytes
  after it are dropped; workerd fails the read.

## Object storage credentials

- The credential methods differ by provider. See
  [Configure object storage](README.md#configure-object-storage).
- Azure identity works only in the public Azure cloud. A managed identity from
  Azure App Service or Azure Container Apps does not work. Use a workload
  identity or a storage account key there.

## Isolate memory

- An isolate holds at most `CELLD_V8_EXTERNAL_LIMIT_MB` of `ArrayBuffer`
  memory, four times its V8 heap limit by default. An allocation past it throws
  a `RangeError`, and a buffer that celld builds for the Worker, such as a request
  body, is refused the same way. A refused row of a SQL statement that writes
  with `RETURNING` reports that the write was applied.
- The limit does not cover resizable `ArrayBuffer`s, growable
  `SharedArrayBuffer`s or `WebAssembly.Memory`: V8 allocates them from platform
  pages, outside the isolate allocator. `CELLD_MAX_RSS_MB` still sheds a node
  that grows through them.
- An isolate keeps at most 10,000 `performance.mark()` and `measure()` entries,
  for as long as the isolate lives and nothing clears them. When the list is
  full, the older half goes first, so `getEntries()` returns the newest. The
  bound counts entries, not bytes: the `detail` of each is a structured clone of
  what the Worker gave, and 10,000 large details are held in full.
- A script that reaches its V8 heap limit (`CELLD_V8_HEAP_LIMIT_MB`) is ended
  with "Worker exceeded memory limit", and its isolate is reset: it runs no
  script again, and it is replaced (a Worker Loader's Worker is built again for
  the next call). Every Durable Object that shared the isolate restarts on a
  fresh one with what it had committed, not only the one that overran. What a
  neighbour had open in a transaction rolls back whole, and the events that were
  running in the isolate end with "Durable Object's isolate exceeded its memory
  limit and was reset". The object that overran waits for the restart back-off
  of five seconds if it overruns again within it; its neighbours do not wait.
  An object is not placed apart from the ones it shares an isolate with because
  it overran before.
- A script that is ended for its CPU limit has its isolate reset, as it is for
  the heap, when the stop fell inside V8's loop of promise jobs, which is where
  the code of a handler runs after the handler starts. A stop there makes V8 drop
  the queue of jobs, and nobody can say whose continuations it held: another
  event's, or a promise that an idle object keeps in a field. So the isolate
  runs no script again and is replaced; every Durable Object that shared it
  restarts on a fresh one with what it had committed, a transaction that a
  neighbour had open rolls back whole, and the events that were running in it end
  at once with "Durable Object's isolate was reset: an event exceeded its CPU
  limit, and the work that waited in the isolate was lost" (a Worker's events:
  "Worker's isolate was reset: ..."). The object that overran waits for the
  restart back-off if it overruns again within five seconds; its neighbours do
  not. The same happens when the cleanup after a stop is cut off by its budget of
  100 ms. A stop that falls in synchronous code, where no promise job of the
  turn has run yet, leaves the queue as it was, and only the stopped event ends:
  the open transaction of its object is rolled back and its instance discarded,
  and so is any other transaction that no asynchronous callback waits in. Where
  that is depends on who calls the code:
  - A stateless Worker (an entrypoint of a Worker Loader's Worker) is called
    straight from the host: a loop before its first `await` leaves the requests
    in flight in its isolate alone, and one after an `await` resets it.
  - A facet's handler is called from the harness inside the promise jobs, so
    any stop in a handler, even before its first `await`, resets the isolate.
    Telling that stop apart would need the host to call the handler directly.
  - The constructor of a facet runs before any job: a stop there leaves the
    isolate and the other objects alone.
  - An object of the main script has no CPU limit; it is its heap limit that
    resets the isolate.
- An object that overruns twice within five seconds keeps the facets of its root
  closed for the next five: a request to one is refused at once, with "the
  Durable Object facet exceeded its limits again and waits before it runs",
  instead of resetting the isolate once more. A neighbour that loops for 20
  seconds sees about 7 resets in them, not 35. A Worker that a Worker Loader
  built has no such hold: each of its stops resets its isolate, which the Worker
  Loader builds again, and the requests in flight in it end with the reset.
- `ctx.abort()` and `process.exit()` end the event that called them, and
  nothing else: the call throws an error with the abort's reason, the event
  fails with it whatever the handler returns, the object's storage ends and its
  instance is dropped, and what the event held is released. V8 is not stopped,
  so the other events of the isolate go on, with the promises that the aborting
  event settled. The error can be caught, as any other can, but the event is
  over: its storage, alarm, WebSocket and gate calls are refused (a rollback is
  allowed), and its code has 100 ms of CPU for the rest of the turn, after which
  the isolate is reset as after a cleanup that ran too long. workerd resets
  every object of the isolate for an abort and tells the events that wait;
  celld does not.
- The caller of a script that was stopped is told which limit it was: "Worker
  exceeded CPU limit of N ms", "Worker exceeded memory limit", or, for the
  objects of an isolate that was reset for its heap, "Durable Object's isolate
  exceeded its memory limit and was reset"; the events of the other objects of an
  isolate that was reset for a CPU stop are told that instead. A Durable Object that overruns the
  heap limit is not catchable by the script, as in Workers; a caller that
  reaches it through a stub sees it as an `Error`.
- The heap limit is raised by about one more limit while the script is ended. A
  single heap allocation larger than that room is not covered: V8 refuses it
  itself, and the node process stops. Keep `CELLD_V8_HEAP_LIMIT_MB` (128 by
  default) and the memory of the node well above the largest single value that
  your Workers build.
- `Atomics.wait` throws a `TypeError`, as on Workers: it would block the isolate
  without spending CPU, so the CPU limit could not end it.
- A Queue batch whose message bodies do not fit the consumer isolate's budget,
  or that finds no stateless slot to run in, is refused before the handler runs.
  That is not a delivery, so the broker releases the lease without spending an
  attempt and offers the batch again after a delay that doubles from one second
  (five seconds when the node had no slot) up to five minutes. Batches refused
  within one delay count as one refusal. A batch that found no slot never
  spends an attempt: it waits until there is one, or until retention ends it.
  For a batch that does not fit, the free releases stop after six refusals in a
  row, or one minute after the first: each further refusal spends an attempt,
  so a batch that never fits reaches `max_retries` and its dead-letter queue. A
  batch whose bodies exceed the whole budget spends the attempt at once. A
  handler that throws, `retry()` and a lease that expires unsettled still spend
  an attempt, and a delivery that runs clears the count.

## WebSockets

- An outbound Durable Object WebSocket keeps its cell resident. It closes when
  the cell moves to another node, so the application must store the
  connection intent and reconnect.
- A node limits the resident cells and outbound WebSockets.
- A client that stops reading is given up on once celld has to end the
  connection, and only then. Two events start the clock:
  - The queue for the client passes 16 MiB. From that moment the client has to
    take what is queued, the 1011 close included.
  - The client closes. Then the frame celld is writing, the frames queued
    behind it and the close echo have to go out.

  In both cases celld ends the connection when the connection accepts no byte
  for 5 s, or when 60 s have passed since the queue passed 16 MiB or since the
  close, whichever comes first. If both happened, the earlier one starts the 60
  s. The wait for the frame in flight and the frames and echo behind it share
  those 60 s, and so does the time the cell's close handler takes. A frame that
  the connection takes at once is still written when the 60 s are over.
  When a limit runs out, celld drops the connection without finishing the frame
  or the close, and the client sees 1006. The cell's close handler runs either
  way.
- What counts as a byte that the connection accepts depends on the host. On
  Linux the kernel reports a socket writable only after a large part of its send
  buffer, which grows to megabytes, is free, so a client that reads at 150 KiB/s
  would show no accepted byte for tens of seconds. celld therefore limits the
  unsent bytes of every connection that carries an `Upgrade` request, on every
  listener (a WebSocket and a peer tunnel), and of an outbound WebSocket, also
  under TLS, to 128 KiB (`TCP_NOTSENT_LOWAT`), whatever the host's
  `net.ipv4.tcp_notsent_lowat` is. Each byte that the client's window lets
  through then lets the next write through. In a local test on Linux with the
  kernel's default for that setting, a client that closed during a frame and
  read at 50, 150, 250 KiB/s and 1 MiB/s, frames that it takes about 50 s or
  less to read, got them whole and with a clean close, and a client that read
  nothing after it had closed was given up on 5.2 s later. Without the limit
  the same clients at 150 KiB/s, 250 KiB/s and 1 MiB/s were cut off. The limit
  has a floor, because the kernel lets a write through in steps and the client's
  window grows in steps too: a client that reads below about 30 KiB/s over a
  network with 100 ms of round trip, and below about 100 KiB/s for a client on
  the same host with a receive buffer of 1 to 2 MiB, can show 5 s without a byte
  while it is still reading, and is given up on. A reverse proxy on the same
  machine is such a client. A client that reads in bursts more than 5 s apart
  can be given up on as well, and one that reads too slowly to finish inside the
  60 s is given up on at the end of them.
  On other systems celld sets no such limit and counts the writes that the
  kernel accepts. This was not measured there.
- A WebSocket that lives on another node is served through the peer tunnel. The
  node that owns the cell applies the limits above to the tunnel. The node that
  the client connected to copies bytes between the client and the tunnel and has
  no limit of its own, so a client that stops reading holds that copy until the
  owner ends the socket.
- A ping from the client is answered between frames, never in the middle of
  one, and celld keeps only the newest unanswered ping, as RFC 6455 section
  5.5.3 allows. A frame the client is slow to take therefore never delays
  reading its later messages, a close among them, and a burst of pings does
  not lengthen any limit above.
- Without either event there is no time limit. A client that stops reading in
  the middle of a frame, with less than 16 MiB queued, keeps the connection
  and the registration until it reads again or goes away. This includes a
  cell that closes the socket first: its close waits behind the frame that is
  stuck, and nothing bounds that wait until the queue passes 16 MiB. This is
  the same as before and is not bounded yet.

## Platforms

- [Install](../README.md#install) lists the platforms the release workflow
  builds. The ARM64 container image uses 4 KiB pages. Windows is not supported.
