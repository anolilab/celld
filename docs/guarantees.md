# What celld guarantees

celld makes two promises. Exactly one node serves a cell at a time, so two
machines never write the same database. celld does not acknowledge a write
until the write survives a failure, so an acknowledged write is never lost. Both
promises require a bucket with working conditional writes and ranged reads, and
a supervisor that restarts the process.

## What the bucket must provide

- A conditional create: the write must fail when the object exists.
- A conditional overwrite: the write must fail when the object changed after the
  read.
- Read-after-write consistency: a read after a successful write must return that
  write.
- Ranged reads: a read must return the requested byte range and the bytes from
  that range.
- List-after-write consistency: a listing after a successful write must include
  the written object. A takeover restores a cell by listing the bucket for its
  epochs and files, and epoch GC (`CELLD_LTX_RETENTION_SECS`) deletes by what
  it lists. Amazon S3, Cloudflare R2, Google Cloud Storage, and Azure Blob
  Storage provide it. A Tigris Global or Dual-region bucket provides it only in
  the region of the write, so a node in another region can restore from a
  listing that misses a recent write. Such a bucket is supported only when all
  fleet nodes are in one region.
- No dependence on a token that differs when the same bytes are written twice.
  A store whose token is a hash of the body (the same token for equal bytes) is
  supported: celld never writes one body twice to the same key, and a write that
  returns an error is settled by a read that compares what the record says, never
  by sending the body again. `celld diagnose` reports whether the store repeats a
  token for equal bytes (`cas token repeats for equal bytes: yes|no`); it is
  information, not a failure.

The qualified stores are Amazon S3, Cloudflare R2, Tigris, Google Cloud Storage,
and Azure Blob Storage; a Tigris Global or Dual-region bucket only with all
fleet nodes in one region. The release tests run against R2; the S3 path uses
the same client and headers. Azure was qualified on 2026-08-18, single-node, under
an account key, a VM managed identity, and an AKS workload identity. A managed
identity on Azure App Service or Azure Container Apps does not work; see
[limitations](limitations.md).

Backblaze B2, Hetzner Object Storage, and DigitalOcean Spaces do not implement
the required conditional writes, so two nodes can own one cell on them. A store
that accepts the conditional headers but ignores the condition fails late and
silently, so run the storage test.

MinIO (the community edition) passes the storage test but is not qualified for
production. RELEASE.2025-09-06T17-38-46Z answers the conditional create of an
absent object with `NoSuchKey`, so the first deploy fails (denoland/celld#162).
Use RELEASE.2025-09-07T16-13-09Z or later.

A `gs://` bucket uses the Cloud Storage XML API with
`x-goog-if-generation-match` and OAuth credentials, because Cloud Storage does
not apply `If-Match` to a PUT. For an `az://` bucket, the NAME is the container.

## The storage test

`celld diagnose` sends four conditional writes to the bucket, then races eight
writers on one create and eight on one update:

```
ok bucket conditional write (create, reject-create, update, reject-stale, one racing create, one racing update)
```

Two of the four must fail, and exactly one racing writer of each race may apply;
if the store accepts a write it must reject, or applies more than one racing
write, the command exits with an error that names the store. Use
`celld diagnose --read-only` with a credential that cannot write.

Each node runs the same writes before it serves, then reads a range of a second
object and verifies the range and bytes. A node cannot disable this test. It
makes at most three attempts, with new objects, when an operation fails without
a clear cause; then the node starts with a warning, because a temporary outage
can end. The node stops immediately when a required conditional write or ranged
read is unsupported, when the store ignores a condition, when it applies more
than one of several racing conditional writes, when it ignores the `Range`
header, or when it returns a wrong range or wrong bytes.

A process that stops mid-test can leave a small object under `probe/`; celld
never reads it.

celld reserves `probe/`, `cells/`, `nodes/`, `node-cells/`, `fleet/`, `deploy/`,
`deploy-blobs/`, `log/`, `wake/`, and `telemetry/`, and deletes objects under
some of them. An application must not write under any of them.

An operator must not delete, expire, or overwrite an object under these
prefixes, except under `probe/` and `telemetry/`. celld reads these objects to
fence and restore cells, and celld deletes the objects that it no longer needs.
A bucket lifecycle rule therefore must not select an object under another
reserved prefix. In particular, it must exclude all of `cells/`: a rule that
expires `cells/*/own.json` and `cells/*/ltx/claim.json` together removes both
traces of a claim. A copy of a bucket must include every object under the
reserved prefixes, except `probe/` and `telemetry/`, and must be made while no
node runs. With a key
prefix, each reserved prefix follows the key prefix, for example
`PREFIX/telemetry/`.

## The supervisor

Run celld under a supervisor that restarts the process, such as systemd, Docker
with a restart policy, or Kubernetes. A node that loses its lease fences itself
and exits, and without a restart the fleet loses that capacity. The supervisor
must restart without an attempt limit and wait at least one lease lifetime
between attempts.

## The mechanism

### The ownership record

Each cell has one ownership record in the bucket. It names the owner node's
session and carries a fencing epoch. A node acquires a cell with a conditional
create when no record exists, or a compare-and-swap on an existing record, so
two nodes cannot acquire the same cell. Every activation, a takeover or a local
wake, advances the epoch, so an epoch never has two writers.

The record is `cells/<cell>/own.json`. celld never deletes it, and it must stay
in the bucket for the life of the cell. The first claim also leaves a second
trace, after the record and before the cell runs: a claim marker,
`cells/<cell>/ltx/claim.json`. celld never changes or deletes it. The record of a
first claim and its marker carry the same nonce, and a node whose first claim
finds a marker with another nonce does not run the cell. A later claim replaces
the nonce in the record with `marked`. `storage_counters.claim_marker` in `/state`
counts the markers that the node wrote at a first claim, the ones it finished for
a claim that had stopped, the backfills, the backfills that failed, the marker
reads, and the refusals because a marker held another claim. A refusal because
the record is missing is not in this count.

Two kinds of first claim write no marker, because the minting session's chunk
under `fleet/sessions/` is their trace: an id that a `CELLD_LAZY_BIRTH=read`
session granted, and a claim that is entered in the chunk's taken table. A later
claim of such a cell can still write one. A missing record next to a marker or
LTX under `cells/<cell>/ltx/` means that the record was lost, for example to a
manual deletion. celld then refuses to acquire the cell, because a new record at
epoch 1 would start it with an empty database. The first claim of an id that
`newUniqueId` drew in the same process less than 5 seconds ago does not look for
these traces, while a fleet sample at most 20 seconds old shows that every live
node writes the marker. Its create-only writes take the place of the check: if
another claim's record was lost in that time, the marker refuses the cell. If
that claim was made by a node of a build that writes no marker, which joined
after the sample, the loss is not detected. Each request that must read the
record, to acquire the cell or to find its owner, fails, and the node writes
`celld ownership record lost` to stderr. The node then refuses the cell for 10
seconds without a bucket request, so it writes the line at most once in that
interval. A node that still serves the cell keeps serving it and keeps writing
LTX until it stops. That node cannot acknowledge a write that a bucket proof
covers, because the record no longer names it, so the write fails and the node
writes `celld output gate` to stderr. With `CELLD_DURABILITY=bucket`, every
write takes a bucket proof.

A record can also be present and refused: when the marker holds another claim,
the line is `celld ownership record lost: <cell>: the claim marker holds another
claim`. The repair below applies, and it replaces that record.

celld cannot detect the loss while the cell has no trace: no marker, no entry in
a session's chunk, and no LTX. That is so when the marker was lost with the
record, and for a cell whose claims were all made by a build that writes no
marker. Such a cell gets its marker at the next claim by a build that writes it,
unless that write fails. In that state a lost record lets another node claim the
cell as new while the first owner still serves it: the cell can start empty, and
a write that either node acknowledged after the loss can be overwritten. The
protection is to never delete an object under `cells/`. While a node of a build
that writes no marker is live, its own claims have this gap.

After an upgrade from a build that writes no marker, the next claim of each
existing cell writes its marker: one more PUT per cell, once. If that PUT fails
or takes longer than 5 seconds, the claim goes on without `marked`, the node logs
it once for the cell and counts it as `backfill_failed`, and the next claim tries
again. The cell keeps serving. A first claim that must write a marker does not go
on without it: it fails, and the read that settles it finishes the marker. The
takeover of a cell that a `CELLD_LAZY_BIRTH=read` session granted, after its node
died, can follow the same rule: while the marker cannot be written, that cell
does not serve.

A build that reads neither `claim` nor `marked` (v0.6.3 and earlier) also drops
what a newer one wrote: the record that it writes over one has neither field. It
does not compare the nonces, so it can run a refused cell at once. A newer node
that then claims the cell takes the marker that is there as the trace, writes
`marked`, and the refusal is gone. Repair every refused cell before you start
such a build in the fleet.

If the cell never writes and the record is lost, the cell has a marker and no
LTX, and celld refuses it, although it holds no data. A node writes the record
and then the marker, and the cell runs only after both. The repair below applies:
with no `e<epoch>` prefix, the released record is at epoch 1048576.

To restore the cell, first stop each node that served the cell with SIGTERM, not
with `POST /shutdown?handoff=preserve`. A preserved restart resumes its cells
without a read of the record, so the node keeps serving the cell. No peer can
acquire the cell, so its handoff cannot complete: the stop can take the whole
`CELLD_SHUTDOWN_TOTAL_MS` and log `shutdown_handoff_stalled`.

A stopped process can still hold acknowledged writes in its node log, outside
the per-cell prefixes, so wait until that log is recovered. A new process with
the same `CELLD_NODE` recovers it during startup, so the log is recovered when
that process reports healthy. Without the same `CELLD_NODE`, a running node
with `CELLD_DURABILITY=fleet`, the default, recovers it after the lease of the
stopped process expires. In that case, wait until `nodes/<node>.json` of the
stopped process is absent, has no `log` object, or shows `"state": "sealed"` in
it. A stop that logs `node-log close: sealed epoch` has already sealed its log.

Then write a released record, which names no node, and replace a record that is
there. Its epoch is the numerically highest `e<epoch>` prefix under
`cells/<cell>/ltx/` plus 1048576, or 1048576 when there is no such prefix. For a
newest epoch of 7, the record is `{"node": "", "epoch": 1048583}`. The distance
matters: the lost record can have named a later epoch that wrote no LTX, and an
epoch must never run twice. After the refusal interval
ends, the next request acquires the cell at the next epoch and restores it from
the bucket. A released record skips the recovery of the node log of the
previous owner. A record that is written before these logs are recovered can
therefore lose acknowledged writes, and a node that still serves the cell
becomes a second writer.

#### A birth-form record that no grant covers

With `CELLD_LAZY_BIRTH=read`, a session that minted an id writes its first record
without reading first (a birth-form record, `"birth": true`, at epoch 1). If the
session's sealed chunk holds no grant for the id and the cell has a claim marker
or LTX under `cells/<cell>/ltx/`, the record may hide a claim that another node
made and that was then lost, so a node refuses the cell. The line is `celld
ownership record lost: <cell>: a birth-form record over a claimed cell`, the hold
is the same 10 seconds, and the node counts each refusal as `p3_refusals` under
`storage_counters.lazy_birth_session` in `/state`. celld does not repair it by
itself: the repair is the one above. Stop each node that served the cell, wait
until its node log is recovered, and write the released record described there.
A cell with neither a marker nor LTX is not refused: the record is replaced at
epoch 2.

Once `read` has run in a fleet, an older binary (one that advertises no session
format, or format 1) must not join it. It ignores `birth` and runs none of these
rules, so it could claim a cell whose record was lost. A node of this build
treats a live older lease as a reason not to grant: while one is live, a session
waives every new id and takes the standard path. A node that runs with the flag
`off` advertises no format either, so it closes the grant gate for the whole fleet
while it is live. Rolling back the flag to `shadow` is safe; rolling back the
binary is not.

### The epoch prefix

The replicator copies each cell's SQLite data to `cells/<cell>/ltx/e<epoch>/`
with unconditional PUTs. The epoch in the key is the fence: a node that lost
ownership can keep writing, but only into a superseded prefix, and a restore
selects the current lineage. The tiering path can first combine segments from
many cells into a node bundle and drain each segment into its per-cell prefix
later. A bundle is deleted only when the per-cell prefixes cover every segment
in it. A failed compaction retries after 30 seconds, backing off to at most 300
seconds.

### The acknowledgement rule (RPO=0)

A gate holds each response until a durability proof covers every write it can
reveal: a write response; a read-only response when the object has an uncovered
committed write; an error response, because a thrown message can carry a value
the handler read; an R2 mutation, so it cannot change the application bucket
before the source write is durable; a raw TCP connect, write, TLS upgrade, or
shutdown; and each chunk of a streamed body. A client therefore cannot act on a
value that a crash can still lose.

After a bucket proof, celld reads the ownership record once and acknowledges
only if it still names this node at this epoch. Concurrent writes on one cell
share that read: a write whose proof lands while a read is in flight joins it
when its position is at or below the position of the write that issued the
read, and issues its own read at once otherwise, so sharing never delays a
write. Positions strictly increase with every committing write, so a joiner
committed before the issuer did and the issuer's completed proof captured it.
A write at a position a verified proof already covers releases without a new
read at all. The read is always issued after a proof that captured the writes
it answers completed, so a takeover that orphans the prefix fails the gates it
touches instead of acknowledging into them, and a failed read fails every gate
it answered. The record check (the node and the session tag it names) runs once
on the one record every joiner shares. A partitioned node can commit
locally and replicate into its superseded prefix, but it does not acknowledge.
The check reads the record instead of a clock, so a paused process or a skewed
clock cannot pass it.

A fleet proof needs no such read. The owner sends each write to one or two other
nodes, its followers (together, the ensemble), and every follower must fsync it.
A takeover seals the prior node-log session before it restores, so a stale owner
cannot complete another fleet proof.

An unfinished SQL write cursor can return rows before SQLite commits. Outside an
explicit transaction, the application must consume those rows before output or
`storage.sync()`; celld rejects output while a write cursor is unfinished.

A full disk, an I/O error, an out-of-memory error, or an interrupt can make
SQLite discard a whole transaction, in a request, an alarm handler, a facet, or
work that outlives the response. The discarded transaction may or may not have
reached the disk, but celld never acknowledges it. The cell then fails every
call until it restarts, so it cannot serve state that disagrees with its
database. celld restarts it on its own, at the same epoch and without a
restore: it cancels the cell's running work, waits for any write still
awaiting its proof, then reopens the database. The next request runs on the
restarted cell and succeeds once the fault is gone; writes acknowledged earlier
are unchanged. A node-wide fault restarts a bounded number of cells at a time,
and a cell is not restarted again within five seconds; its requests fail with
the same error meanwhile.

If the restart itself fails because the fault persists (the database cannot
reopen), the requests waiting on it fail with a runtime failure and the cell
stays on this node, idle, with its record and local database. A later request
starts it again, and that succeeds once the fault is gone.

### The ensemble needs two nodes

A node never counts itself as a follower, and one follower is enough, therefore
a fleet needs two running celld nodes before any node can complete a fleet
proof. `CELLD_DURABILITY=fleet` is the default, so a one-node fleet requests the
fleet posture and does not get it.

A node recruits up to two followers, so a fleet of three or more nodes holds
three copies of an acknowledged write. The ensemble keeps acknowledging while
one follower remains. A node with one follower recruits a second one when
another node becomes available. Until then, a write that is not yet in the
bucket is only on the owner and on that one follower.

A node without an ensemble stays correct. It acknowledges each write on a bucket
proof instead, at the cost of latency: an object store round trip is much slower
than a follower fsync.

### The takeover recovery gate

In fleet mode, celld can acknowledge a write before its bucket upload completes.
Each process session therefore creates a conditional node-log record before its
first fleet-durable acknowledgement.

A cold activation checks the prior owner's log records before it reads the
bucket. An absent record proves that the session never acknowledged past the
bucket; a sealed record proves that recovery completed. An open or recovering
record forces recovery before the restore: compare-and-swap the record to fence
it, seal the reachable followers, upload their retained segments and bundles
into the per-cell prefixes, and mark the record sealed.

A cell can stop while its node session stays open; its next activation gathers
any acknowledged tail outside its per-cell prefix. Once the log epoch is
active (before its first fleet proof), at least one current follower must
return its complete retained range, or the activation fails and keeps the
recovery requirement.

Recovery has these limits:

- A follower's HTTP error does not prove its data is absent, even when its
  lease has expired, so persistent errors can block recovery and startup.
- A restarted follower cannot certify a range with a damaged batch or a gap
  until valid data covers it.
- An older node's entries-only tail (`CLT1`) proves neither completeness nor
  loss, so recovery or startup can stall during a mixed-version update.
- A deleted final batch is undetectable if no later batch or persisted end
  records its range.
- A torn batch with an unacknowledged write looks like damage after an
  acknowledgement, so the loss record can report an uncertified range when no
  acknowledged write is missing.

A restarting node serves authenticated follower seal and tail requests before
its own predecessor recovery completes, so nodes that restart together can
recover acknowledged writes from surviving follower disks. It accepts
application requests and new follower appends only after startup completes.

Recovery of a large dead node can take minutes. It reads retained bundles in
windows of at most 512 MiB and uploads and releases each window before the next,
so memory does not grow with the session; a cell with rows in several windows
receives one object per window. A failed or timed-out attempt does not fail
waiting requests: the cell retries with a backoff (`CELLD_RECOVERY_RETRY_MS`,
default 1000), and the requests fail with a resolve error only after
`CELLD_RECOVERY_RETRIES` (default 240) attempts.

### Epoch-chain restore

A restore chains the epoch prefixes that contain LTX data, from the newest down
to an epoch that opened with a whole-database snapshot. An epoch that paged in
continues its predecessor from the cut it paged from, and a predecessor that
does not end exactly at that cut is not part of the chain. A legacy
`e<epoch>.seal.json` object does not limit the chain.

With epoch GC on (`CELLD_LTX_RETENTION_SECS`) and `CELLD_LTX_TRIM_SUPERSEDED=1`,
an eviction that publishes a handoff snapshot lets the node delete, later, the epoch's per-cell L0 and L1
objects whose last transaction the snapshot covers. It names them from the keys
this residency uploaded, so it lists nothing. The maintenance pass deletes them
only when the retention grace has passed since the snapshot, measured on the
monotonic clock, and the ownership record then shows that the cell has not
moved: it still names this node at that epoch, or it is the released form this
node wrote for that epoch (no node, the same epoch, this node's session tag or one
it carries for the cell; without a session, no node at that epoch). The
ownership reads run eight at a time, ten seconds each. A
record that names another node or another epoch drops the delete, and a failed
read keeps it and tries it again after a back-off. With the trim on, the epoch's
older snapshot is deleted under the same grace and ownership check, so a
successor's chain always keeps a base. A cell evicted again during the read
keeps its new objects for their own grace. The objects go in bulk requests of up to 1,000
keys, at most four in flight on the node, and the rest are abandoned when the
node stops. A restore anchors on the epoch's newest snapshot and reads only the
objects past it. While the cell has not moved, no restore plan reads a deleted
object: a successor claims a higher epoch only after the record leaves this
node, and it plans after the snapshot exists. A node that lost the cell and
publishes a late snapshot above the position its successor's chain cuts the
epoch at must not delete the objects below that snapshot, because a restore
bounded to that cut reads them, and the ownership check is what prevents it. A
restore that planned against the objects before the snapshot existed and reads
them after the delete plans once more from a fresh listing. A failed or
abandoned delete leaves garbage that no restore reads, is logged with its first
cause and its count by kind, and never fails the eviction. Without both
settings, for a facet stream, and for an eviction without a snapshot, nothing is
deleted.

An eviction publishes no snapshot for a short chain born in its epoch: one
that starts at transaction 1 in this epoch's prefix with every object uploaded
by this residency, that the per-cell prefix covers through every acknowledged
row, and that holds at most 16 objects. The eviction then ends in its L0-chain
proof, which reads the position without a capture because the WAL holds nothing
the prefix lacks, so no row is given up that the bucket cannot restore. A cell
restored from the bucket, paged in, resumed at its own epoch, or carrying rows
the per-cell prefix lacks, in the WAL or otherwise, keeps the snapshot,
as does a chain of more than 16 objects, so a restore reads a bounded number
of objects. The decision is `celld_logic::handoff::handoff_snapshot_needed`.

A paged cell reads no chain up front. It opens over a sparse local file, reads
each page from the objects on first use, and fills the rest in the background; a
filled cell reads only its local file. A chain smaller than
`CELLD_LTX_PAGED_MIN_MB` is downloaded whole.

### Epoch GC

When `CELLD_LTX_RETENTION_SECS` is positive, the owner of a cell deletes the
epoch prefixes that no restore reads, in both `CELLD_DURABILITY` modes:

1. It builds the chain over every epoch prefix and continues only when the
   newest epoch is its own. Its first object is then in the listing, so a later
   owner restores from a base at the same epoch or higher.
2. A paged cell waits until its local file is complete.
3. It continues only when the ownership record names this node at this epoch.
4. It writes `retired.json` with the base and deletes the prefixes below it,
   keeping its own epoch, the one before, and each epoch younger than the
   configured time.

The order matters: otherwise a fenced owner could delete its successor's base.
A late delete is safe because an epoch below the base never rejoins a chain.
This relies on list-after-write consistency.

A fenced node can append an unacknowledged tail to an older prefix. After a
snapshot successor, a later restore can expose that tail; this does not violate
the contract, because a missing acknowledgement does not prove a write absent.
After a paged successor, the chain clips the older prefix at the cut, and the
takeover recovery gate seals the prior node-log session before the successor
restores, so no write past the cut can be acknowledged.

### Self-fencing

Each node holds a lease in the bucket with an expiry, renewed after one third of
the lifetime (`CELLD_TTL_MS`, default 10000 ms). A failed renewal is retried
while the published expiry has not passed.

When the expiry passes, the node fences itself: it stops each active cell and
fails every incomplete request. It also fences at once when its lease record is
gone or no longer matches what it published. The fence writes nothing; peers
already read the lease as dead or replaced and acquire the cells through the
ownership records. celld checks the published expiry on every routed request,
so a request is safe even before the fence runs.

An ingress checks a cached remote route against the observed lease deadline on
each new request and rereads ownership at the deadline, even if the old owner
holds connections open. Recovery still needs the bucket and the required durable
data. A draining ingress can forward to a live remote owner but refuses new
ownership of an unowned cell or one with an expired owner. The ingress does not
replay a request already sent to the old owner, because the handler can have
committed a write; the caller can cancel it.

A fenced node logs a line starting with `SELF-FENCE:` and exits with code 3.
Other internal failures share the prefix and code; the line names the cause:
`node_lease_watchdog_fence` (expired), `node_lease_record_missing_fence`, or
`node_lease_record_mismatch_fence` (which names no author, because the node
cannot prove who wrote the record). The fenced state is terminal: only a restart
returns the node, through the normal cold-activation path. The
[testing page](testing.md) shows the kill tests for this path.

`RUST_LOG=celld=info,store=debug` logs a `node_lease_read` or `node_lease_write`
event for each store request against the node's own lease record, with an
`outcome` of `found`, `missing`, `applied`, `rejected`, or `error`. An `error`
carries the store failure in an `error` field; a `found` carries the record's
`generation`. The target costs nothing at other filters.

## Alarm discovery and the wake format

SQLite stores the alarm deadline, consumption, retry state, and installation
identity. An alarm hint only makes celld read SQLite; it never authorizes a
handler to run.

Each committed installation has an object under `wake/entries/`, identified by
the ownership epoch and a persistent SQLite sequence. An alarm response waits
for its publication PUT and the output proof; an update within the same minute
also needs a new PUT.

Cleanup publishes a retirement record under `wake/retired/` with conditional
writes. The record needs a durability proof, a current owner, and, if an alarm
remains armed, a confirmed replacement publication. Cleanup deletes only older
identities or a proven consumed one, so an old DELETE cannot remove a later
installation and the bucket needs no conditional DELETE. Deletes of obsolete
publications do not block an alarm response.

Each cleanup pass lists at most 128 objects and processes at most eight cells
concurrently, continuing the listing on the next pass and restarting after the
last page. A failed DELETE or a late PUT can need another full scan. The
interval defaults to 60 seconds; `CELLD_WAKER_TICK_MS` sets it. The same value is
the longest gap between due scans: a scan runs sooner when the next alarm minute
comes first. A large inventory can take many intervals, and each extra node can
repeat the same reads and deletes.

`wake/format.json` selects format 2; `wake/waker.json` holds the advisory lease
for the waker role. A new node initializes an empty fleet or upgrades a stopped
v0.4.1 fleet automatically. An unsupported format, or the old
`wake-format.json`, `wake-v2/`, or `wake-retired-v2/` names, prevents startup.
Application objects outside the reserved namespaces do not.

### Start a fleet with this format

An empty fleet initializes this format automatically. An upgrade from v0.4.1
keeps the bucket and node data directories but needs a stopped fleet, because
v0.4.1 cannot read the new discovery entries.

1. Stop application traffic and deployment writers. Stop every old node and its
   supervisor, then wait for every node lease to expire.
2. Back up the bucket and node data. Keep the node names, peer addresses, and
   data directories. A follower disk can hold acknowledged writes that the
   bucket does not yet hold.
3. Prevent the old binaries from restarting or writing to the bucket: revoke
   their credentials or access. The format marker cannot stop them.
4. Start the new binary on every node with the same configuration, data, and
   addresses. Wait for the fleet to become healthy, then resume traffic.

The nodes can start together. A live node lease blocks the migration, and the
operator must keep old writers from returning.

The migration preserves databases, node logs, ownership records, deployments,
and application objects. It creates a discovery seed for each stored cell, in
pages of at most 128 entries. A seed makes recovery derive the installation
identity from SQLite without changing the deadline or retry state, and it is
removed only after durable recovery, so an interrupted migration cannot discard
an alarm. Recovery can load cells with future alarms while it processes seeds.

If a node stops mid-migration, another starting node resumes it. No node serves
until the full inventory succeeds, so alarms can run late. Later starts do not
migrate again.

To roll back, restore the full stopped-fleet backup; never start an old binary
against the upgraded fleet. The restore loses writes made after the backup, so
preserve those separately.

Restarts and ownership transfers preserve alarm history. Each restored writer
takes a new epoch and keeps the stored sequence and consumed state, so an old
mutation cannot target a later installation.
