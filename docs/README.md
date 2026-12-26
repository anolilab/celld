# celld

celld is a stateful distributed system. It runs server-side JavaScript on
your machines, and it stores the long-term state in a bucket that you own:
S3-compatible, Google Cloud Storage, or Azure Blob Storage. The JavaScript
API and the configuration follow Cloudflare Workers: Workers, Durable
Objects, KV, Queues, D1, R2, Workflows, Cron Triggers, and static assets.

## Cells and nodes

In Cloudflare terms, a cell is a Durable Object: a small server with a
name and a private SQLite database. You make one cell for each user,
document, chat room, or AI agent. A cell serves HTTP, holds WebSocket
connections, sets alarms, and makes outbound connections. Cells share no
database. Each cell runs on one thread: a second request interleaves only
while the first awaits, and storage operations are synchronous.

You run celld as one process on each machine. That process is a **node**,
and the nodes that share one bucket are a **fleet**. Any node can serve
any cell, so you add capacity by starting another node against the same
bucket.

## Cell lifecycle

A cell has the same states as a Durable Object. A **resident** cell is in
memory: it is **active** while it does work, and **idle** when it waits.
celld removes an idle cell from memory after `CELLD_IDLE_EVICT_S` seconds
without work, and earlier under memory pressure or at the residency cap.
Without `CELLD_IDLE_EVICT_S`, only pressure or the cap removes an idle
cell. A cell that keeps its hibernatable WebSocket clients on its node is
**hibernated**. A cell that no node holds is **inactive**: it is only an
object in the bucket and costs almost zero. Every cell starts inactive.

The constructor runs again on each activation, because a cell keeps no
memory across these transitions. A hibernated cell wakes like a cold start,
but its WebSocket clients stay connected and it stays on its node.

Each activation can add a new epoch prefix to the bucket. celld deletes
the older prefixes only when `CELLD_LTX_RETENTION_SECS` enables epoch GC,
so without it the bytes of a cell increase with each activation. See
[epoch GC](guarantees.md#epoch-gc).

One 8 GB node holds 1,000 resident cells, so one resident cell costs
approximately $0.05 each month.

## Ownership and durability

Exactly one node serves a cell at a time. A node claims a cell with a
conditional write of a small record to the bucket, so the bucket decides
who wins. There is no leader election and no membership list. The claim
expires unless the node renews it, so a failed machine releases its cells.

celld does not answer a write until the data survives a failure (RPO=0).
`CELLD_DURABILITY` selects how celld proves that a write is durable:

- `bucket`: the node answers after the write reaches the bucket. Each write
  costs one object store round trip.
- `fleet` (the default): the node sends each write to one or two other
  nodes, and it answers when they hold it on disk or when the bucket upload
  finishes, whichever comes first.

A single node has no peer, so a one-node fleet in `fleet` mode waits for the
bucket on every write, as `bucket` mode does. Two or more
nodes are faster, because a follower fsync is much faster than an object
store write. Run two or more nodes if write latency
matters. A fleet that loses all but one node falls back to the bucket in the
same way, and it stays correct. Set `bucket` to wait for the bucket on every
write, even when peers are available.

When a node stops, another node takes its cells over, and first collects
the data that the stopped node had not uploaded. See
[what celld guarantees](guarantees.md) for the mechanism and the bucket
requirements.

## Alarms

When an event sets an alarm before its response boundary, celld does not
send a successful response until a durable wake entry covers the alarm. A
later `waitUntil` alarm does not delay the response of another event.

A hibernated cell fires its alarm on the node that owns it. One node holds
the waker role, and it wakes only the cells whose owner node has stopped.

## What do you build with cells

- **Real-time applications.** A multiplayer game, a chat room, or a
  collaborative document is one cell. The room needs no lock and no
  external message bus.
- **Agents.** Each AI agent is one cell with its memory, schedule, and
  inbox in its own SQLite database. An inactive agent costs almost nothing.
- **Sharded web applications.** One cell for each user, tenant, or device
  shards the application from the start, so no shared database exists.

## Contents

- [Cells and nodes](#cells-and-nodes)
- [Cell lifecycle](#cell-lifecycle)
- [Ownership and durability](#ownership-and-durability)
- [Alarms](#alarms)
- [What do you build with cells](#what-do-you-build-with-cells)
- [Install](#install)
- [Configure object storage](#configure-object-storage)
- [Deploy an application](#deploy-an-application)
- [Develop an application locally](#develop-an-application-locally)
- [Operate D1, KV, and R2](#operate-d1-kv-and-r2)
- [Start a node](#start-a-node)
- [Add nodes](#add-nodes)
- [Feed an autoscaler](#feed-an-autoscaler)
- [Shut down and roll out a node](#shut-down-and-roll-out-a-node)
- [Upgrade notes](#upgrade-notes)
- [Diagnose a fleet](#diagnose-a-fleet)
- [List Durable Objects](#list-durable-objects)
- [Hot-cell overload](#hot-cell-overload)
- [Environment variables](#environment-variables)
- [Services](#services)
- [Cloudflare compatibility](cloudflare-compat.md)
- [What celld guarantees](guarantees.md)
- [Limitations](limitations.md)
- [Security](security.md)
- [Telemetry](telemetry.md)
- [Testing](testing.md)
  - [Test baseline](test-baseline.md)
  - [Conformance harness](conformance.md)
- [WebAssembly](wasm.md)
- [Roadmap](roadmap.md)
- [Python Workers](services/workers.md#python-workers)

## Services

Each service page contains a runnable example and the known differences from
the Cloudflare service.

- [Workers](services/workers.md)
- [Durable Objects / Cells](services/durable-objects.md)
- [Durable Object Facets](services/durable-object-facets.md)
- [KV](services/kv.md)
- [Queues](services/queues.md)
- [Rate Limiting](services/ratelimit.md)
- [Email](services/email.md)
- [D1](services/d1.md)
- [R2](services/r2.md)
- [Hyperdrive](services/hyperdrive.md)
- [Workflows](services/workflows.md)
- [Cron Triggers](services/cron-triggers.md)
- [Static assets](services/static-assets.md)
- [Dynamic Workers](services/dynamic-workers.md)
- [Containers](services/containers.md)

## Install

Build `celld` from source; this repository does not publish release binaries
yet:

```sh
cargo build --release --locked -p celld
install -m 755 target/release/celld ~/.local/bin/celld
```

Replication runs inside the process, so a node needs no external replicator.
Add `~/.local/bin` to `PATH` if it is not there already.

## Configure object storage

The `s3://`, `gs://`, and `az://` scheme names are case-insensitive, and
celld ignores leading and trailing whitespace in `CELLD_BUCKET`.

For an S3-compatible bucket, celld uses the standard AWS credential chain,
including an EC2 instance role and Amazon EKS Pod Identity. For Cloudflare
R2, create a bucket and an S3 API token with access to it, and set:

```sh
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_REGION=auto
export S3_ENDPOINT=https://ACCOUNT_ID.r2.cloudflarestorage.com
export CELLD_BUCKET=s3://YOUR-BUCKET
```

For Google Cloud Storage, celld uses Application Default Credentials. Run
`gcloud auth application-default login`, or point
`GOOGLE_APPLICATION_CREDENTIALS` at a service-account key. Then set
`CELLD_BUCKET=gs://YOUR-BUCKET`. On Compute Engine, the default instance
scope permits only storage reads, so create the instance with the
`cloud-platform` scope.

For Azure Blob Storage, the bucket name is the container:

```sh
export AZURE_STORAGE_ACCOUNT_NAME=YOUR-ACCOUNT
export AZURE_STORAGE_ACCOUNT_KEY=...
export CELLD_BUCKET=az://YOUR-CONTAINER
```

You must configure exactly one Azure credential family: an account key, a
managed identity, or a workload identity. A system-assigned managed
identity needs only the account name. A user-assigned managed identity
needs exactly one of `AZURE_CLIENT_ID`, `AZURE_OBJECT_ID`, and
`AZURE_MSI_RESOURCE_ID`. An identity needs the
[`Storage Blob Data Contributor`](https://learn.microsoft.com/azure/role-based-access-control/built-in-roles#storage-blob-data-contributor)
role or equal permissions. A managed identity works on an Azure VM and an
AKS node, but not on App Service or Container Apps; use a workload
identity or an account key there. The AKS workload identity environment
(`AZURE_AUTHORITY_HOST`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
`AZURE_FEDERATED_TOKEN_FILE`) must use the public authority host,
`https://login.microsoftonline.com`. celld rejects every other recognized
Azure configuration variable, such as another credential source or an
endpoint override. For local development against Azurite, set
`AZURE_STORAGE_USE_EMULATOR=true`. celld does not qualify Azurite for a
fleet.

A `gs://` or `az://` bucket takes no `S3_ENDPOINT` and no `AWS_*`
credentials, and celld ignores the storage region.

The bucket credentials give full control of the fleet, so keep them safe.

A bucket value can add a key prefix, `s3://YOUR-BUCKET/PREFIX`, so two
fleets can share one bucket. Without a prefix, the objects stay at the
bucket root.

The store must provide conditional writes, exact ranged reads, and
read-after-write and list-after-write consistency. Amazon S3, Cloudflare
R2, Google Cloud Storage, Tigris, and Azure Blob Storage qualify; a Tigris
Global or Dual-region bucket only with all fleet nodes in one region.
Backblaze B2, Hetzner, and DigitalOcean Spaces do not. MinIO (community
edition) passes the storage test but is not qualified for production; do not use
RELEASE.2025-09-06T17-38-46Z, which rejects the first deploy
(denoland/celld#162). See [what celld guarantees](guarantees.md).

## Deploy an application

Install `esbuild` on `PATH` if the project contains Worker code. Then run
`celld deploy` in a Wrangler project:

```sh
git clone https://github.com/anolilab/celld
cd celld/examples/counter
celld deploy . \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

`celld deploy` accepts module Workers, Durable Object bindings, service
bindings, variables, cron triggers, D1 databases, KV namespaces, Queues,
R2 buckets, Workflows, WebAssembly modules, and static assets. An unknown
Wrangler configuration key stops the deploy. See
[Cloudflare compatibility](cloudflare-compat.md) for the complete boundary.
A node verifies the SHA-256 digest of each module before it builds a
deployment.

`celld deploy` and `celld dev` fail when `compatibility_flags` holds a flag
that celld does not support, and name each. A flag celld does not know or does
not handle yet is a warning; `--strict-compat-flags` makes it an error. The
[compatibility flags table](cloudflare-compat.md#compatibility-flags) gives the
status of each known flag.

`celld deploy` lists each `node:` module the bundle imports that celld does
not implement, with the module to use instead where there is one. The list is
a warning; `--strict` makes it an error. Importing such a module still works
and the first call throws, so a bundle that names one in code it never runs is
unaffected. `celld dev` prints the same warning at startup.

With `no_bundle`, esbuild reads the prebuilt entry's imports without changing
it. Without esbuild the entry's text is scanned instead; that list is marked
approximate, and `--strict` fails, because the scan can miss an import. If
esbuild is there but cannot parse the entry, the warning (or the `--strict`
error) shows esbuild's message.

`celld deploy --sourcemap PATH` writes the entry's source map to `PATH`, for
an error tracker or a stack-trace decoder. The map is not part of the
deployment: the deployed module and its version are the same with or without
the flag. Its `sources` are relative to the project directory. With
`no_bundle: true`, the map is `<main>.map`, the file the entry's own build
wrote beside it; celld refuses it when it is missing, a symbolic link, not a
regular file, outside the project, or over 64 MiB. A Python Worker has no map
to write.

A running node does not restart for a new deployment. Each node reads
`deploy/current.json` every `CELLD_DEPLOY_POLL_S` seconds (default 30) and
adopts a new deployment in place. `POST /reload` on the internal listener
adopts it now, and also rebuilds an unchanged deployment. A request that
started on the previous deployment finishes on it. A deployment that does
not build leaves the current one serving, and the node reports the error
in its log and in the `/reload` response.

An inactive Durable Object runs the new deployment at its next activation.
A resident one moves when no request, alarm handler, or regular WebSocket
is active, and it keeps its storage and its hibernatable WebSockets. A
request that arrives during the move waits for the new code. An outbound
call from a request that already runs in the object does not wait, so that
request can finish on the old code. After
`CELLD_DEPLOY_MAX_AGE_S` seconds (default 60; 0 forces at once), celld
forces the move: it cancels the running work and closes regular WebSockets
with code 1012, as Cloudflare does. A request cancelled this way answers
`503` with `Retry-After: 1` and a body that names the move; ask again. During the move, a request on one
deployment can call a Durable Object on the other, so two adjacent
versions must accept each other's calls. `/state` reports the deployment
of each resident object.

### Deploy several Workers into one fleet

One script serves requests: the primary script. `celld deploy` does not
change it unless you ask:

- The first deploy into an empty fleet makes its script the primary, so a
  single-Worker fleet needs no flag.
- Later, `celld deploy` of the primary script moves the primary to the new
  version.
- `celld deploy` of any other script uploads it and lists it in the component
  map of the fleet pointer (which it creates when the fleet has none) at the
  new version, so running nodes rebuild and service bindings resolve it. The
  primary stays as it was, and the command says which script serves.
- `celld deploy --primary` also makes the script the primary. The previous
  primary stays selected at the version it served.

`--primary` does not combine with `--no-activate`, which selects nothing; the
command refuses the pair. To stage a version and make it primary later, use
`celld activate SCRIPT=VERSION --primary SCRIPT`.

Requests reach the primary script only. A fleet pointer that cannot be
decoded, which no node can read, is repaired by the next `celld deploy`, and
that script becomes the primary. An older pointer that decodes but names no
script keeps serving the script of its manifest; if that manifest cannot be
read, a plain deploy refuses and asks for `--primary`. `celld dev` runs one project and deploys it as
the primary.

Cron triggers run only for the primary script. A plain deploy of another
script that declares `triggers.crons` succeeds, but its schedule does not fire
while another script is primary; the command warns, and `--primary` fixes it.

The managed deploy of the control plane differs: it makes the deployed script
the primary on every deploy.

### Stage a deployment and activate it later

`celld deploy --no-activate` uploads and validates a version and selects
nothing. It moves no pointer and attaches no queue consumer, so the fleet
keeps serving what it served. The command prints the version it staged.

```sh
celld deploy . --no-activate --bucket "$CELLD_BUCKET"
celld activate api=3f9c2a71b0d4e8a5 worker=91ab04c2d7e6f318 --bucket "$CELLD_BUCKET"
```

`celld activate SCRIPT=VERSION...` selects one or several uploaded versions
with one conditional write of `deploy/current.json`. A node never serves
one new script beside an old one, because it reads the pointer once and the
pointer names every script. The pointer holds a `components` map from script
name to version. A service binding of the primary script resolves a target
through that map first, and through the target's own pointer for a script the
map does not list. A node adopts a selection that changes only a component,
as it adopts a new primary.

The primary script is the one that serves requests. An activation never
changes it by accident:

- The serving primary stays primary, whether or not you list it.
- `--primary SCRIPT` names another one. It must be among the listed scripts,
  and the previous primary stays selected at the version it served.
- When nothing serves yet, a single listed script becomes primary. Several
  listed scripts need `--primary`.

Activation checks that every listed version is uploaded and that no queue
has a competing consumer before it writes anything. It then attaches queue
consumers, writes the fleet pointer, and last writes each script's own
pointer. If the fleet pointer was written and a script pointer was not, the
command says so; run it again with the same arguments. A concurrent deploy
or activation makes one of the two fail, never lose a write.

`celld discard SCRIPT=VERSION...` deletes the objects of uploaded versions.
It refuses a version that the fleet pointer (as primary or component), the
script's own pointer, or a queue consumer attachment names, and then deletes
nothing, even for the other versions in the list. Asset bodies and container
images are shared between versions and stay. Do not run `celld discard` and
`celld activate` for the same version at the same time: the check and the
deletion are not one atomic step.

`celld invoke SCRIPT=VERSION [PATH]` checks a staged version before you
activate it: the node answers one HTTP request on it and retires the
version again, and nothing that serves changes.

```sh
export CELLD_OPERATOR_TOKEN=...   # the same value as on the nodes
export APP_API_KEY=...            # a secret the staged request needs
celld invoke api=3f9c2a71b0d4e8a5 /health \
  --header-env x-api-key=APP_API_KEY --bucket "$CELLD_BUCKET"
```

The command prints the response body on standard output and the status and
headers on standard error; `--json` prints one object with the base64 body.
`-X`, `-H`, `-d` and `--data-file` set the method, a header and the body.
`--header-env NAME=VAR` reads a header value from the environment so a secret
never appears in the process list. The command needs the node's operator token, from `CELLD_OPERATOR_TOKEN`
or the token file of a node on this machine; the request is also signed with
the fleet secret. The staged version runs with its own declared variables and service
bindings against the fleet's real data. Durable Object, D1, KV and queue cells
run the serving version's code, so a version that adds a class or a first
storage binding fails when it reaches the new one. See [Run a request on a staged
version](security.md#run-a-request-on-a-staged-version).

Both `celld activate` and `celld discard` take the fleet flags of `celld deploy` and `--json`. A
`celld deploy` without `--no-activate` keeps the `components` map of a fleet
that uses it, and follows a listed script when you deploy that script. A managed deployment writes the pointer without the map, so a
fleet that uses managed deployments does not stage.

## Develop an application locally

```sh
celld dev [PROJECT_DIR_OR_CONFIG...] [-c CONFIG]...
```

The command starts a local object store, deploys the application, and runs
one node. It does not need Docker or a cloud bucket. The Worker listener
is `http://127.0.0.1:9876` by default.

### Several projects

List several projects, as arguments or with `-c`/`--config`, to run Workers that
call each other through service bindings. One node runs them; the first serves
requests and the others are reached through bindings. See
[Service bindings in development](services/workers.md#service-bindings-in-development).

| flag | effect |
| --- | --- |
| `--port PORT` | The Worker listener port. `0` picks a free port, named on the `ready` line and kept across rebuilds |
| `--host ADDR` | The Worker listener interface. The operator listener stays on loopback |
| `--logs` | Show the node warning and information logs |
| `--state-dir DIR` | Keep the local state in `DIR/<project hash>/.celld/dev` instead of the project, so projects can share `DIR`. `DIR/<project hash>` is created private (mode 0700), and `--clean` refuses it when it, `.celld` or `.celld/dev` is a symbolic link or owned by another user. `CELLD_DEV_STATE_DIR` sets the same; the flag wins |
| `--clean` | Delete the local state (`.celld/dev`) before the start |
| `--watch-ignore GLOB` | Ignore one more project-relative glob. Repeatable. Not valid with `--no-watch` |
| `--no-watch` | Disable automatic builds and restarts |

Set `NO_COLOR` to disable color, or `FORCE_COLOR` to enable it when the
output is not a terminal. `NO_COLOR` takes priority.

The command reads `.dev.vars` beside the Wrangler configuration, as
`wrangler dev` does. Without `.dev.vars`, it reads `.env` and then
`.env.local`, which overrides `.env`. Each `NAME=value` entry becomes a
Worker variable and overrides `vars`. A line can start with `export`, and
a quoted value can span lines, for example a PEM key. Comments after a
value and variable references are not supported. In `.env` files, the
command skips, with a warning, an entry that is not a valid binding name
or that collides with another binding; in `.dev.vars` such an entry stops
the build. With `secrets.required` in the config, only the listed plain variables are read (a Secrets Store or Hyperdrive value is not limited), and a missing one prints a warning
([Require secrets](services/workers.md#require-secrets)). `celld deploy` does not read these files; for production secrets see
[Secrets](services/workers.md#secrets). Add `.dev.vars`,
`.env`, `.env.local`, and `.celld/` to `.gitignore`.

The command keeps the local state in `.celld/dev`, across restarts and
configuration changes. celld does not migrate stored state, so a stored
value from an earlier configuration can make the application fail with an
error that looks unrelated. Use `--clean` to start from an empty state.
`--clean` deletes nothing else under `.celld`.

The command watches each project directory and rebuilds on a source,
configuration, or dotenv change. The current application serves during the
build, and a failed build does not replace it. The watcher ignores
`.celld`, `.git`, `.wrangler`, `node_modules`, and `target` at each depth,
and it does not watch files outside the projects. `--watch-ignore` globs are
relative to the project directory that holds the changed file.

The local object store is not available to a fleet node; it needs a supported
cloud bucket. `celld d1 ... --local` is the one operator subcommand that
reaches `celld dev`: it runs against the dev node's database, from the same
project (and `--state-dir`), while `celld dev` is running.
A state directory that group or other users can write to is refused, by `celld dev` too, because
whoever can write there can replace the store and the token file.

## Operate D1, KV, and R2

These commands use the fleet bucket. `celld d1` and `celld kv` reach the
database cell through a node.

```sh
celld d1 migrations apply ledger --bucket "$CELLD_BUCKET"
celld d1 migrations apply ledger --local   # the database of `celld dev`
celld kv bulk put sessions wrangler-export.json --bucket "$CELLD_BUCKET"
```

The `migrations_dir` value must be a relative path inside the project,
without a `..` component. The KV bulk commands use the Wrangler file
format. `celld kv bulk get` streams; a named output file changes only
after the export completes, and a failed stdout export leaves an
incomplete JSON array.

`celld r2` reads and writes the objects of an `r2_buckets` binding under
the reserved `r2/<bucket_name>/` prefix. It needs no running node, so a
release pipeline can publish an artifact before it deploys.

```sh
celld r2 put assets app.zip --path dist/app.zip \
  --content-type application/zip \
  --metadata '{"release":"1.2.3"}' \
  --bucket "$CELLD_BUCKET"
```

The first argument is the `bucket_name`, not the binding name. `--metadata`
becomes `customMetadata`, and the content flags become `httpMetadata`. An
object that another tool writes into the prefix is also readable, without
`cacheExpiry` or checksums. `celld r2 get` streams the body to stdout, and
`celld r2 head` prints the stored record; with `--json`, the
`http` and `custom` fields hold `httpMetadata` and `customMetadata`.
For a key that is not there, `get` and `head` fail with the same message and
exit status as before; with `--json` they also print
`{"error":"not_found","bucket":...,"key":...}` on stdout.

`celld kv list` and `celld r2 list` print at most 1000 keys and print the
`--after KEY` that continues the listing on stderr. Pass `--all` for every
key and `--json` for one JSON object per key.

`celld r2 list --page` prints one page as a single JSON object with
`objects`, `delimitedPrefixes`, `truncated` and `cursor`. `--limit` sets the
page size and `--after CURSOR` continues from a returned `cursor`.
`--delimiter D` groups the keys under their first `D` after the `--prefix`,
as R2's `delimiter` option does, and needs `--page`.

Every celld command writes data to stdout and messages to stderr. A closed
stdout pipe is a successful stop.

## Start a node

For local development, the default listener is sufficient:

```sh
celld \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

For a fleet node, bind the public and internal listeners separately. A node
whose internal listener is not on loopback refuses to start without
`CELLD_OPERATOR_TOKEN`, so give every node the same value:

```sh
export CELLD_OPERATOR_TOKEN=...   # one value for the whole fleet
celld \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION" \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 \
  --advertise node-a.internal:8081
```

`--advertise` requires an explicit `--internal-listen`, and so does a
non-loopback `--listen`. You must route the advertised address to the
internal listener, not to the public listener; celld cannot verify this.

## Add nodes

Start each node with the same bucket settings, the same
`CELLD_OPERATOR_TOKEN`, and its own reachable `--advertise` address. The nodes find each other through leases in the
bucket; there is no join command.

Peer traffic has no TLS, cell fetch and RPC traffic is not signed, and the
operator token travels in clear text. Put the
advertised addresses on a trusted private network or an encrypted overlay
such as WireGuard or Tailscale, and never expose the internal listener to
the internet. See [security](security.md).

The node that receives a request activates a new cell, so a load balancer
must include a new node in its rotation. A node at its residency cap or
under memory pressure hands the activation to the least-loaded peer. A
pressure eviction releases the ownership record
(`CELLD_PRESSURE_OWNERSHIP=release`, the default), so the cell can move.
An idle eviction keeps the record, so the cell wakes on its own node. An
idle eviction must stop the runtime within `CELLD_OPERATION_DEADLINE_MS`,
or the cell stays resident until the next idle period.

A new node also receives idle cells. Every node reads a shared fleet
sample, `fleet/capacity-v1.json`, every `CELLD_REBALANCE_INTERVAL_MS`
(default 5000; `0` disables balancing). Each node gets a share of the
owned cells in proportion to `CELLD_PLACEMENT_WEIGHT` (default: the CPU
count). The most loaded node hands at most 32 idle cells at a time to the
node furthest below its target, and a receiver fills to 2% below its
target. Only a hibernated cell moves; its hibernatable WebSockets close
with code 1012 so that the clients reconnect. A fleet without
`CELLD_IDLE_EVICT_S` therefore balances only the cells that hibernate on
their own. A draining node and a node with a cold-activation backlog
(`restoring`) receive no cells. Nothing moves while a node reports a lease
without a weight, so a rolling upgrade to this version completes first.
`POST /rebalance/pause` on any node pauses balancing for the fleet, and
`POST /rebalance/resume` on the same node resumes it.

## Feed an autoscaler

celld does not scale itself. An external system starts and stops the
nodes, and celld hands the cells off.

Each node writes its lease to `nodes/<node>.json` in the bucket. The lease
lives `CELLD_TTL_MS` (default 10000) and renews at one third of that. Its
load block, dated by `sampled_ms`, contains `owned_cells`,
`placement_weight`, `resident_cells`, `host_websockets`, `rss_bytes`,
`in_use_bytes`, `cpu_percent_x100`, `open_fds`, `pressured`,
`memory_headroom`, `shed_cells`, and `restoring`. `owned_cells` includes
dormant cells; a restarted node omits it until it has read its ownership
records. `resident_cells` counts only cells in memory. The memory and CPU
values are sampled every second.

`GET /state` on the internal listener reports the live counters. Its
`node_load` object is the lease load block.

| field | meaning |
| --- | --- |
| `capacity_waiting` | Activations queued behind the residency cap. Positive means add a node |
| `activation_waiting`, `restoring` | Cold activations that wait for or hold a permit |
| `owned_cells`, `occupied`, `shedding` | Ownership, residency, and pressure shedding |
| `handed_off`, `rebalanced`, `rebalance_failed` | Cells given to peers, the part balancing moved, and the balancing moves no peer took |
| `remote_route_refreshes` | Cached routes that expired and started a new lookup. Normal lease renewal increases it |
| `allocator` | Rust allocator bytes: `allocated_bytes`, `resident_bytes`, `mapped_bytes`, `retained_bytes`. V8 heaps are not included |
| `storage_counters` | Per process, since it started: `ids_minted` (ids drawn by `newUniqueId`), `claims` and `first_claims` (accepted claims of a cell's record, and the create-only ones among them), `evictions` by how they were proven (`snapshot`, `paged`, `over_budget`, `publish_failed`, `empty`, `chain`), and `claim_marker` (`written` at a first claim, `finished` for a claim that had stopped, `backfilled`, `read`, `refused` because a marker held another claim, `backfill_failed`, and `skipped_reads`, the first claims of an id drawn moments ago that skipped the read and the listing), and `retained_bundles` (`count` and `oldest_age_ms` of the node-log bundles this node wrote and bundle GC has not deleted; null without a node log). The storage bench sums them; see [benchmarks](benchmarks.md) |
| `libc_malloc` | Linux only: `in_use_bytes` and `free_bytes` of the C allocator that SQLite and V8 use |
| `deployment.isolates`, `deployment.draining` | Per Worker script (`cells`, `stateless`, `services`): `live`, `live_empty`, `retiring`, `freed`, `heap_bytes`, `external_bytes` |

A `live_empty` count that persists for more than 30 seconds means that
isolate maintenance does not run. A persistent `retiring` count means that
a turn or a request still holds the heap.

A positive `capacity_waiting` or a `pressured` lease is the signal to add
a node. Scale down only when every remaining node reports
`memory_headroom` and a small `restoring` backlog. A drain into a full
fleet leaves the cells dormant on the survivors, and each later activation
must shed a resident cell.

`/.well-known/celld/health` on the public listener is a boolean. It
reports 503 during a drain and before a joining node settles.

## Shut down and roll out a node

celld shuts down gracefully on SIGTERM or SIGINT. The health path reports
503, new public requests receive 503 with the connection closed, and
accepted requests finish. The node hands its cells off in batches: it
cancels running alarms (the successor retries them), proves the data
durable, publishes a final snapshot, and releases each ownership record to
a peer. The peer keeps the cell dormant until a request arrives. A
database larger than the durability deadline can upload (80 MiB at the
default 10 seconds) hands off without the snapshot. Busy cells move first.
`POST /shutdown` on the internal listener starts the same handoff.

| variable | default | effect |
| --- | --- | --- |
| `CELLD_SHUTDOWN_TOTAL_MS` | 40000 | The complete stop bound. The drain-token wait is 3/4 of it (30000) and the handoff no-progress interval is 5/8 (25000) |
| `CELLD_RELEASES` | 128 | Concurrent complete handoffs |
| `CELLD_ACTIVATIONS` | see [table](#environment-variables) | Demand-driven restores and startup work |
| `CELLD_READY_FLEET_GATE_MS` | 120000 | The first-readiness gate deadline; `0` disables the gate |

You must set the orchestrator stop grace (systemd `TimeoutStopSec`,
Kubernetes `terminationGracePeriodSeconds`) above
`CELLD_SHUTDOWN_TOTAL_MS`, or SIGKILL can interrupt the handoff. celld
rejects the removed `CELLD_SHUTDOWN_DRAIN_MS` and
`CELLD_DRAIN_TOKEN_WAIT_MS` at startup.

Concurrent stops do not flood the survivors: a draining node claims a
fleet drain token, so nodes hand off one at a time. A node that cannot
claim the token within its wait proceeds without it.

A new process does not report healthy until the fleet settles: no node
drains, every node is below its memory low watermark, the restore backlogs
are small, and ownership is balanced. At `CELLD_READY_FLEET_GATE_MS`,
celld logs `ready_gate_expired` once, but readiness stays closed, so set
an orchestrator rollout deadline. After the first healthy response, fleet
state does not remove readiness.

A cut handoff can leave the log of the stopped process for its
replacement to recover. Another process can replace a recovery that does
not respond for 30 seconds.

A remote call to a cell that is changing owner waits for the new owner,
for at most `CELLD_OPERATION_DEADLINE_MS` (default 15000). celld retries
only an attempt that provably did not start. An application must keep one
stable operation ID when it retries an ambiguous fetch, RPC, D1, or
service operation. A WebSocket client must reconnect.

To roll out a new version, use the rolling update of your orchestrator:
stop each node with SIGTERM, wait for its replacement to report healthy,
and then move to the next node. celld paces the handoffs and readiness
itself.

`POST /shutdown?handoff=preserve` prepares a same-node restart that keeps
the ownership records. It cancels cold activations and uploads each
stopped database first. If an upload fails, the next process uses normal
recovery. The internal operator API is alpha and can change in any
release, so keep operator tooling and celld releases together.

## Upgrade notes

- **v0.1.0 to v0.2.0: stop all.** Stop every v0.1.0 node, then start
  v0.2.0. The two versions use different peer addresses and data formats,
  so a fleet must not mix them.
- **v0.2.1 to v0.3.0: rolling.** The default durability changes from
  `bucket` to `fleet`. Do not start a v0.2.x binary after a node runs
  v0.3.0 unless its shutdown log contains
  `node-log close: sealed epoch`. Otherwise, the downgrade can lose
  acknowledged writes.
- **v0.3.0 to v0.4.0: stop all.** The peer protocol changes, and a v0.3.0
  node cannot read new large KV values, so a mixed fleet can make
  committed KV values unavailable.
- **v0.4.0 to v0.4.1: rolling.** Paged restore starts one lease lifetime
  after the last v0.4.0 node stops. Do not start a v0.4.0 binary after
  that: it cannot restore a paged cell.
- **v0.5.1 to v0.6.0: stop all with `fleet` durability.** A v0.6.0 node
  refuses to start against a v0.5.1 follower. A `bucket` durability fleet
  can roll.
- **v0.6.0 to v0.6.1: rolling.** Until every node runs v0.6.1, do not set
  `CELLD_LTX_RETENTION_SECS`, do not deploy a Python Worker, and do not
  raise `CELLD_MAX_ASSET_FILE_BYTES` above 25 MiB. A rollback to v0.6.0
  can roll after you unset `CELLD_LTX_RETENTION_SECS` on every node.
- **v0.6.1 to v0.6.2: rolling.** Until every node runs v0.6.2, a handler
  failure on the owner of a forwarded Durable Object fetch can reach the
  caller as a 500 response. A v0.6.2 pair rejects the caller's `stub.fetch()`
  instead, as a local owner does. A rollback to v0.6.1 can also roll.
- **v0.6.2 to v0.6.3: rolling.** A v0.6.3 node no longer trusts the
  emSign ECC Root CA - G3 certificate or the eight compromised eMudhra
  intermediate CA certificates for outbound TLS, so upgrade each node
  promptly. Until every node runs v0.6.3, a v0.6.2 node can still acquire a
  cell whose ownership record was lost and start the cell with an empty
  database. A rollback to v0.6.2 can also roll.
- **v0.6.3 to v0.7.0: rolling.** A v0.7.0 node no longer imports facet
  storage that v0.5.1 or earlier wrote. Up to v0.6.3, that import ran the
  first time a facet opened, so a facet that no v0.6 node has opened since
  starts with an empty database on v0.7.0. Before the upgrade, open each
  such facet once on v0.6.3.
- **Staged activation: rolling.** A node that predates `celld activate` does
  not read the `components` map of the fleet pointer. It resolves service
  bindings through each script's own pointer, which `celld activate` also
  writes, so it serves the selection once it adopts the pointer, but it
  adopts a selection that changes only a component at its next primary change
  or `POST /reload`. Upgrade every node before you use `celld activate`.
- **Framing headers: rolling.** The sending node sets the framing headers of a
  call between two nodes, so the rule in [Limitations](limitations.md) holds
  for every call only when each node runs this version. Finish the upgrade
  before you run Workers that you do not trust.
- **Container images in parts: rolling.** A node that predates the ranged read
  loads the tar of an image with one request that ends after 15 seconds, so a
  large image that was uploaded in parts does not load on it over a slow link.
  Upgrade every node before you deploy such an image.

## Diagnose a fleet

`celld diagnose` reads the node leases and probes each live peer. It does
not take a lease or change ownership. Use `--peer NODE_ID`, repeatable, to
probe only some nodes.

```sh
celld diagnose \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

The report shows expired leases, bad advertised addresses, unreachable
peers, authentication failures, and protocol mismatches. Each node line
shows `restoring`, the cold activations in progress. During a rolling
update, wait for `restoring=0` on every node before you restart the next.

## List Durable Objects

```sh
celld cell list \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

Each line is a `Class:ID` scope. Give a class name to list only that
class, and pass `--json` for one JSON object per line. An instance appears
after its first event; an ID that is only derived does not appear. D1
databases, KV namespaces, and Workflows are cells in reserved classes whose
names start with `__`. The `--json` output marks them `"reserved": true`:

```sh
celld cell list --all --json --bucket "$CELLD_BUCKET" |
  jq -r 'select(.reserved | not) | .scope'
```

The command stops at 1000 instances and prints the continuation on stderr:

```
1000 cells shown; more exist. Continue with --after Room:d99d9174b25e46310694dd931b47fbde70a7460bb7b210b546060651ea2ff6e0
```

Pass that `--after SCOPE` for the next page, `--limit N` for a different
page size, or `--all` for everything (one request per 1000, with progress
on stderr). The listing is not a snapshot, but a sequence of `--after`
commands lists each existing instance once.

`celld cell gc --dry-run` takes the same options and prints, for each cell,
the epoch prefixes that epoch GC can delete, their bytes, and the restore
base. It writes nothing, and it exits with an error at the end if it could
not read a cell.

```sh
celld cell gc --dry-run --bucket "$CELLD_BUCKET" --grace-secs 3600
```

The real deletion can come later or not at all. Only a node with a
positive `CELLD_LTX_RETENTION_SECS` deletes, with that grace instead of
`--grace-secs`. A cell deletes only while it is active, after its
activation has a write and, if paged, after its local file is complete.
With `CELLD_LTX_COMPACTION=0`, a cell on a fleet node waits for a handoff
snapshot. One pass deletes at most 64 epochs of a cell.

## Hot-cell overload

celld admits at most 64 concurrent fetch events for one Durable Object
(`CELLD_MAX_CELL_REQUESTS`). A Queue broker admits 256 concurrent producer
calls, commits at most 64 in one transaction, and overlaps up to four
transactions.

Over the limit, celld returns `503` with `Retry-After: 1` and
`X-Celld-Overload: cell`, and does not start the event. The Queue response
body is `{"error":"cell admission refused"}`, and a caught Queue producer
error contains `cell overload: admission refused`. A load generator must
count these responses as rejected work. celld logs `cell_overload_refused`
with the cell scope, node, region, in-flight count, and limit.

## Environment variables

For the full list, including advanced tuning switches, run `celld -h`. An
unset variable selects its default. A Boolean variable accepts only `0` or
`1`. celld exits at startup on an invalid value.

| variable | purpose |
| --- | --- |
| `CELLD_BUCKET` | The fleet bucket, and an optional key prefix. The same as `--bucket` |
| `CELLD_CELL_DIRECTORY_SHADOW` | `1` records every cell that has stored state in a fleet directory and logs `cell_directory_mismatch` when it disagrees with the claim's listing, and counts each answer against the listing's result under `cell_directory_answers` in the node's `/state`. The listing still decides. A cell is queued for registration when its first claim creates its ownership record, and a background flusher writes the queue as one create-only segment under `fleet/dir/v2/born/` every `CELLD_CELL_DIRECTORY_BATCH_MS`; a cell queued at its claim waits for that flush before it first writes stored state, for at most 1.5 times the window, and then flushes the queue itself; a cell that was never queued (a restore, a takeover, a recovery upload) flushes the queue at once, with no window. Only the one node that holds the compactor lease lists or reads segments: every 60 s it folds them into runs of 64-bit fingerprints, split into 256 partitions under `fleet/dir/v2/`, publishes a freshness marker (`fleet/dir/v2/fresh`: a generation, and how old its oldest unfolded segment was, as a duration), and deletes a folded segment five minutes later. Other nodes never read a segment. A node keeps its own registrations in memory until a marker covers them, and a lookup is that set, the marker (cached for 5 s), the cell's partition head, and one ranged read per tier. **Blind window:** a cell that another node, or an earlier process of this node, registered less than 180 s ago, counted from when its segment became durable (up to `CELLD_CELL_DIRECTORY_BATCH_MS` after its claim), may not be folded yet, and its lookup can read `new` while the cell has stored state. No clock is compared with another machine's. A node counts a marker's age on its own monotonic clock from its last read before the marker changed, so a node that has seen a marker only once, or since its last empty read, can not say how old it is. A cell the runs hold answers `exists` whatever the marker says, since a registration never ends. A cell they do not hold answers `new` only while the time since that read plus the marker's unfolded backlog is within the window; a missing or unreadable marker, one that has not changed (a dead compactor shows as a generation that stops advancing), one seen for the first time, or any failed read answers `unknown` for it, and the claim uses the listing. A node therefore answers `unknown` for absent cells until the compactor's second pass after its first lookup, up to about two minutes. No deletion path writes a tombstone yet, so an entry never ends. Everything the directory keeps is under `fleet/dir/v2/`, its segments and lease as well, and it never lists, reads, writes or deletes the keys of an earlier layout (the 4096-partition one, and the 256-partition one of the first release, which kept its ledger, heads, runs and marker at `fleet/dir/k256/`, its segments at `fleet/born/` and its lease at `fleet/dir/compactor-lease`), so they can run in one fleet during a rollout. A marker without this layout's version is not read. Each knows only the cells that nodes of its own version registered, so during a rollout a cell first written by a node of the other version can read `new` here and there; the old data is ignored, not migrated. Default `0`, since the directory only adds requests until it replaces the listing |
| `CELLD_BIRTH_REGISTRY` | `off` (default) reads and writes no registry object. `shadow` (fleet durability only; a node with bucket durability or memory ownership logs once that it ignores it) records every applied claim, and every activation that no claim preceded, in a bucket registry under `fleet/reg/v1/`; the node that holds the compactor role folds it in the background; each absent cell is looked up beside the claim's listing, the answers are counted under `registry_answers` in `/state`, and `registry_mismatch` is logged when the registry calls a cell new while the listing finds LTX (`lost=true` when the record is still absent after the listing, which is also what the `mismatches` counter counts). The compactor also samples one page of `cells/` a minute and logs `registry_incomplete` for a cell with LTX that the registry does not know. The listing still decides. A first write of a cell the node has no evidence for waits for coverage, for at most 4 s, or one second under half of `CELLD_LTX_DURABILITY_TIMEOUT_SECS` if that is less (4 s against a half of 5 s at the default of 10 s; a budget of 2 s or less does not wait at all); startup fails if the wait would reach half of it. `CELLD_REGISTRY_WAIT=0` only counts the waits, and `CELLD_REGISTRY_JOB_PACING=0` lifts the request and byte limits of spills and base merges. `CELLD_REGISTRY_PARTITIONS`, `_PASS_MS`, `_PASS_READ_MS`, `_BATCH_MS`, `_SPILL_MS` and `_BASE_DAYS` tune the constants. It can run beside `CELLD_CELL_DIRECTORY_SHADOW=1`, and a first write may then wait for both |
| `CELLD_CELL_DIRECTORY_BATCH_MS` | With the directory on, how long the background flusher lets queued registrations gather before it writes their segment (default `0`). **The window is on the first write's path:** a cell queued at its claim waits for that flush before its first stored write, up to 1.5 times the window, so the window also bounds the latency of the first write of every new cell (with `CELLD_DURABILITY=bucket`, the first request of a new agent; with fleet durability the first stored write is usually the eviction, a minute or more after the claim, and does not wait). A longer window means fewer, larger segments (one PUT per node per window) and a longer claim-to-durable delay, which the blind window adds to. A write for a cell that was never queued does not wait for the window. Startup fails when the longest wait, 1.5 times the window, would use three quarters of `CELLD_LTX_DURABILITY_TIMEOUT_SECS` or more, which is a window of half the deadline or more: the wait and the write's own segment upload must fit in the deadline, or nothing is tiered. A window with `0` flushes as soon as a cell is queued and adds no wait |
| `S3_ENDPOINT` | The S3-compatible endpoint. The same as `--endpoint` |
| `AWS_REGION`, `AWS_DEFAULT_REGION` | The storage region |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | Explicit AWS credentials. The standard AWS credential chain is also available |
| `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT_KEY` | Google credentials for a `gs://` bucket. Application Default Credentials are also available |
| `AZURE_STORAGE_ACCOUNT_NAME` | The storage account for an `az://` bucket |
| `AZURE_STORAGE_ACCOUNT_KEY` | The storage account key. Do not combine it with an identity selector |
| `AZURE_AUTHORITY_HOST`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_FEDERATED_TOKEN_FILE` | The AKS workload identity environment. The authority must be the public Azure host |
| `AZURE_STORAGE_USE_EMULATOR` | Set to `true` to develop against Azurite |
| `CELLD_ADDR` | The public Worker listener. The same as `--listen` |
| `CELLD_INTERNAL_ADDR` | The peer and operator listener. The same as `--internal-listen` |
| `CELLD_ADVERTISE` | The internal address that peers can reach. The same as `--advertise` |
| `CELLD_OPERATOR_TOKEN` | Every request to the internal listener must send `Authorization: Bearer <token>`, and every celld command that calls it sends the token. Set the same value on every node and in each operator command. celld refuses an empty value, whitespace, or non-printable characters. Unset: a node whose internal listener binds and advertises only loopback generates a token into a file that only its owner can read and logs the file's path; a node bound to or advertising another address refuses to start. See [Require an operator token](security.md#require-an-operator-token) |
| `CELLD_OPERATOR_TOKEN_FILE` | The path of the file a node keeps its generated operator token in, and that the celld commands read when `CELLD_OPERATOR_TOKEN` is unset. Default: `operator-token` in the celld configuration directory (`CELLD_CONFIG_DIR`, else `$XDG_CONFIG_HOME/celld`, else `~/.config/celld`, else `.celld` in the working directory); `celld dev` keeps its node's file in `.celld/dev` and only `celld dev` and `celld d1 --local` read it. celld refuses a file that is a symbolic link, that another user owns, or that other users can read, and a directory that other users can write to or that another user owns (the configuration directory is tightened instead; a loose `.celld` or `.celld/dev` is tightened by `celld dev` and refused by `celld d1 --local` if it stays loose) |
| `CELLD_SECRETS_KEY` | The secrets key for Worker secrets: 32 bytes in base64. A node uses it to decrypt the secrets of a deployment when it loads it, and `celld secret put` uses it to encrypt. A node refuses to load a deployment whose script has secrets when no key is set, and refuses to start on a malformed one. Set the same key on every node. See [Secrets](services/workers.md#secrets) |
| `CELLD_SECRETS_KEY_FILE` | The path of a file that holds the secrets key, in place of `CELLD_SECRETS_KEY`. Setting both is an error. celld reads the file once, at the first load of a deployment whose script has secrets, so a missing file stops no other script, and accepts a symbolic link, as a mounted secret is. It logs a warning when other users can read the file. See [Keep the secrets key](security.md#keep-the-secrets-key) |
| `CELLD_SECRETS_KEY_PREVIOUS` | The key a rotation replaces, in the same format. A node opens an entry sealed under it, and never seals with it. `celld secret rotate` uses it to open and re-seals under `CELLD_SECRETS_KEY`, and refuses to run without it. A malformed or unreadable value stops the node at start. Set it while you rotate, on every node and in every environment that runs `celld secret`, then drop it. See [Rotate the secrets key](services/workers.md#rotate-the-secrets-key) |
| `CELLD_SECRETS_KEY_PREVIOUS_FILE` | The path of a file that holds the previous key, in place of `CELLD_SECRETS_KEY_PREVIOUS`, read as `CELLD_SECRETS_KEY_FILE` is. Setting both is an error |
| `CELLD_UNSAFE_PUBLIC_ADVERTISE` | Set to `1` to permit a literal public IP in `CELLD_ADVERTISE`. It does not resolve a DNS name or restrict the internal listener |
| `CELLD_EGRESS` | `public` (default; `open` for `celld dev` unless set) or `open`. `public` refuses a Worker's `fetch()`, `connect()` and outbound WebSocket dials to loopback, private, link-local, CGNAT, unique-local, unspecified, multicast and reserved addresses, the metadata addresses, IPv4 addresses carried in IPv6 and the node's own addresses, on the resolved address and on every redirect hop. `open` turns the check off. `public` also stops a Worker's `fetch()` from using `HTTP_PROXY` or `ALL_PROXY`, so a node whose only route out is a proxy needs `open` (a breaking change from the old default). See [Limit Worker egress](security.md#limit-worker-egress) |
| `CELLD_AI_BASE_URL` | The root of the OpenAI-compatible API behind the Workers AI binding, such as `https://api.openai.com/v1`. Setting `CELLD_AI_MODELS` without it is an error. The egress policy does not apply to this address. See [Workers AI](services/workers-ai.md) |
| `CELLD_AI_MODELS` | A JSON object from a Workers AI model name to the model name the endpoint knows, such as `{"@cf/meta/llama-3.1-8b-instruct":"gpt-4o-mini"}`. Required with `CELLD_AI_BASE_URL` |
| `CELLD_AI_API_KEY_FILE`, `CELLD_AI_API_KEY` | The bearer token for the endpoint, read from a file or taken from the variable; set at most one. Neither is needed for an endpoint that takes no key. celld never logs the key and never hands it to a Worker |
| `CELLD_EGRESS_ALLOW` | Exceptions to `CELLD_EGRESS=public`, separated by commas: CIDR ranges and `host:port` destinations. Setting it with `CELLD_EGRESS=open` is an error |
| `CELLD_EXTRA_CA_CERTS` | A PEM file of certificates that outbound TLS trusts in addition to the bundled public roots, for a Worker's `fetch()`, `connect()` and `startTls()` and outbound `wss://`. celld reads it once and refuses to start when the file is unreadable, holds no certificate, or holds one that cannot be a trust anchor. Only Workers' dials trust them: celld's own connections, the control-plane WebSocket and the HTTP clients that reach storage, the control plane API and telemetry, trust the bundled roots only |
| `CELLD_SMTP_HOST` | The SMTP server that the `send_email` binding delivers through. Unset means the node has no relay. A `CELLD_SMTP_*` variable set without it is an error. See [Email](services/email.md) |
| `CELLD_SMTP_PORT` | The relay's port (default: 587 for `starttls`, 465 for `tls`, 25 for `off`) |
| `CELLD_SMTP_TLS` | `starttls` (default), `tls` or `off`. TLS is required unless this is `off`, and the relay's certificate must chain to the bundled public roots |
| `CELLD_SMTP_USERNAME` | The relay account. Set it with `CELLD_SMTP_PASSWORD` or `CELLD_SMTP_PASSWORD_FILE` |
| `CELLD_SMTP_PASSWORD` | The relay password. A Worker never sees it, and it is kept out of logs and errors |
| `CELLD_SMTP_PASSWORD_FILE` | The path of a file that holds the relay password, in place of `CELLD_SMTP_PASSWORD`. Setting both is an error. celld reads it at startup, with the other settings, and warns when other users can read it |
| `CELLD_SMTP_HELO_NAME` | The name celld gives in `EHLO` (default: `localhost`) |
| `CELLD_EMAIL_INBOUND_TOKEN` | A token that opens `POST /email/inbound` on the internal listener and no other route, for the relay that posts mail. The operator token also opens that route. Without either, the route needs the operator token. See [Email](services/email.md#the-route) |
| `CELLD_EMAIL_INBOUND_TOKEN_FILE` | The path of a file that holds that token, in place of `CELLD_EMAIL_INBOUND_TOKEN`. Setting both is an error. The node reads it at start, accepts a symbolic link, drops one trailing line end and warns (`email_inbound_token_file_shared`) when other users can read it |
| `CELLD_EMAIL_FORWARD_ALLOW` | The destinations an `email()` handler's `forward()` may send to: comma-separated addresses and `@domain` entries. Unset: `forward()` is refused. celld refuses to start on a malformed list. See [Email](services/email.md#forward-and-reply) |
| `CELLD_EMAIL_INBOUND_DEADLINE_S` | How many seconds `POST /email/inbound` waits to read a message (408 after) and then for the `email()` handler (504 after, and the handler is cancelled). Default: 60 |
| `CELLD_NODE` | An explicit node-session ID: 1 to 128 ASCII letters, numbers, dots, dashes, or underscores, but not `.` or `..` |
| `CELLD_WATCH` | The local work directory for SQLite and replication |
| `CELLD_ESBUILD` | The path of the esbuild executable |
| `CELLD_ACTIVATIONS` | Concurrent cold-cell activations (default: 8 per CPU, at least 16, at most 128) |
| `CELLD_CRON_REFRESH_S` | How long a node trusts that it armed its cron schedule before it arms it again, in seconds (default: 300). Another node can disarm the schedule of the whole fleet, for instance by adopting a deployment without `triggers.crons` that the bucket no longer names; this bounds how long a schedule stays silent when no deployment tells the node |
| `CELLD_DEPLOY_POLL_S` | The deployment pointer poll interval in seconds (default: 30) |
| `CELLD_DEPLOY_MAX_AGE_S` | Seconds before celld forces a resident Durable Object onto a new deployment (default: 60; 0 forces at once) |
| `CELLD_RECOVERY_LOSS_HOLD_MS` | An extra time bound on how long after boot a node keeps a long-dead, unreachable follower undecided when it recovers its own predecessor log. The rule itself does not depend on it: only the last of the four boot attempts can declare a bounded loss for such a member, whatever time the earlier attempts took, and the bound adds that the last attempt must also start after this many milliseconds (default: five lease terms). 0 removes only that extra bound, not the final-attempt rule. It must stay below six lease terms, the start of the last attempt; the node refuses to start with a larger value. A fleet that starts one node at a time has the first node wait for its peers. A follower that is really gone costs a booting node about 60 to 90 seconds at the default 10 s lease term (the last attempt starts at six lease terms, plus the time of the earlier attempts) before the bounded loss is declared; to end that wait sooner for a member that really is gone, use `CELLD_RECOVERY_GONE_MEMBERS` |
| `CELLD_RECOVERY_GONE_MEMBERS` | Node names, separated by commas, that the operator declares permanently gone (their disks lost) for this boot's recovery of the node's own predecessor log. Recovery probes each member as usual first. It counts a member as absent only when the member is unreachable or answers without a complete fragment, and its lease was read and has expired; a member that answers with a complete fragment is used and the declaration ignored for it, and a live or unreadable lease refuses the declaration (each case is logged). If no other follower holds the log, recovery records the bounded loss and names the declared members in it. Use it when a boot keeps refusing with "member(s) undecided" because the address of a gone follower now belongs to another celld node, which answers forever. The node logs a warning for each declared member. Remove it after the boot |
| `CELLD_OPERATION_DEADLINE_MS` | The deadline for a non-restore operation (default: 15000) |
| `CELLD_FETCH_TIMEOUT_S` | How long an outbound `fetch()` may take to connect, send its request body and receive the head of the response, in seconds (default: 120, at most 86400). A chain of redirects shares one such budget. It does not bound a response body that keeps arriving, so a long stream is not cut by it |
| `CELLD_FETCH_BODY_IDLE_S` | How long the body of a fetched response may send nothing while the script waits for it to, before it ends with an error, in seconds (default: 120, at most 86400). The clock runs only while the script waits in a read, and every chunk starts it again; the time in which the script does not read is not counted, as the peer is not at fault then. A body the script does not read at all is expired by the stream registry after 60 s without an operation, as any HTTP stream is |
| `CELLD_FETCH_STRIP_REDIRECT_CREDENTIALS` | `1` removes `Cookie` and `Proxy-Authorization`, as well as `Authorization`, from a `fetch()`, also one of a binding, that is redirected to another origin (default: off, which removes only `Authorization`, as on Workers). It applies to every Worker on the node. See [Credentials on a redirect](security.md#credentials-on-a-redirect) |
| `CELLD_HANDLER_BUDGET_S` | How long one JavaScript handler may run (default: 300). A Durable Object alarm may run this long, a Workflow turn yields to a new turn after half of it, and an alarm is aborted only when it has not reported back `CELLD_OPERATION_DEADLINE_MS` after that |
| `CELLD_BACKGROUND_BUDGET_S` | How long an HTTP fetch to a Worker, or a Worker entrypoint RPC call, may keep running for `waitUntil` work after its reply has been released to the client, in seconds (default: 30, the Workers limit for a plain Worker). The clock starts when the reply leaves, so a slow output gate does not spend it. When it runs out, celld logs `background_budget_forced` and ends the event: the work it still had pending is rejected with the reason and its sockets close. A client that hangs up does not end this work earlier. A Durable Object may run far longer, so a Durable Object fetch or RPC call, a queue batch, an inbound email, a WebSocket message and an alarm keep `CELLD_HANDLER_BUDGET_S` instead, counted from the answer; a tail delivery to a `tail_consumers` Worker keeps it from its start, and is ended after 30 s, or at the handler budget if that is shorter, while a `tail()` named in `WorkerCode.tails` is bounded by the handler budget and not by 30 s. An event that loads a Dynamic Worker with `tails` gets the longer of the handler budget and this budget plus 5 s for all of its `waitUntil` work, counted from its answer, so the child's report, which exists only after the child's own work ended, is delivered in the usual case (a handler budget shorter than or equal to this one does not cut it). The limit counts from the parent's answer, not the child's, so a parent that answers before its child can still lose the report: when the child answers later than about 5 s after the parent and the handler budget is not much longer than this budget (at the defaults the child has about 270 s). With a short handler budget a `tail()` has only about 5 s after a child that was cut. An event that answered with a streamed body is not bounded while the stream goes on, since `waitUntil` work can be feeding it; the budget counts from the moment the stream has ended, failed or been left by the client. An event that answered with a WebSocket the request asked for, or (for a Durable Object RPC call) a reply that carries a stream or stub, is not bounded by either. A method's own `waitUntil` work that a plain RPC reply waits for is not covered by this limit |
| `CELLD_RETIRE_DEADLINE_S` | How long a superseded deployment's isolates may live after a deploy, in seconds (default: `CELLD_HANDLER_BUDGET_S` plus the longer of 60 and `CELLD_DEPLOY_MAX_AGE_S`). It must exceed both `CELLD_HANDLER_BUDGET_S` and `CELLD_DEPLOY_MAX_AGE_S`, or celld refuses to start. Work still running there is ended with an error and the isolates are freed. See [limitations](limitations.md) |
| `CELLD_MAX_CELL_REQUESTS` | Concurrent fetch events for one Durable Object (default: 64) |
| `CELLD_MAX_CELLS_PER_ISOLATE` | Cells that one V8 isolate may host before celld starts another isolate (default: 32). Lower it for heavy objects that share a heap badly |
| `CELLD_V8_EXTERNAL_LIMIT_MB` | The most `ArrayBuffer` memory one V8 isolate may hold, in MiB (default: four times the V8 heap limit, 512 MiB at the default 128 MB heap). Buffers a Worker creates and buffers celld builds for it (request and response bodies, WebSocket messages, `/tmp` reads, D1 BLOBs, crypto and compression output) are charged against it, and past it the allocation fails with a catchable `RangeError`. See [limitations](limitations.md) |
| `CELLD_MAX_REQUEST_BODY_BYTES` | The body limit for a public Worker request or a direct Durable Object request (default: 1 GiB) |
| `CELLD_TEE_STALL_MS` | A teed body (`body.tee()`, `clone()`) buffers what one branch has read and the other has not. One tee may hold 32 MiB between its two branches and one isolate 64 MiB across all its tees; past either, the pump waits for the readers. If nothing is taken from the tee for this many milliseconds while one reader is starved, the copy that holds the buffer is failed. A copy whose request has ended and that nobody has read since is failed without waiting for this window when another tee needs its room, and when nothing is read anywhere in the isolate for this long, the largest unread copy is failed (default: 30000, at most 30000: a larger value is lowered, with a warning, so the copy fails with the tee error before the stream registry's 60 s idle timeout removes it) |
| `CELLD_MAX_RESIDENT_CELLS` | The hard limit for resident cells, enforced at admission. `0` makes an ingress-only node: it serves and forwards requests, never holds the waker role, and never receives a placed, drained or rebalanced cell |
| `CELLD_MAX_DATABASE_BYTES` | The size cap of each Durable Object, facet and D1 database; a write that needs a page past it fails with `storage limit exceeded` (default: 10 GiB; 0 disables). See [limitations](limitations.md#storage-limits) |
| `CELLD_SQL_STATEMENT_TIMEOUT_MS` | The time bound of one application SQL statement in a Durable Object or D1 (default: 30000; 0 disables). See [limitations](limitations.md#storage-limits) |
| `CELLD_SQL_SLOW_LOG_MS` | Log a Durable Object or D1 statement that ran at least this many milliseconds, or that failed, as one line with its fingerprint. Unset: nothing is logged (`0` logs every statement). See [telemetry](telemetry.md#sql-statements) |
| `CELLD_IDLE_EVICT_S` | Seconds after which an idle cell leaves memory and hibernates (unset: only pressure or the residency cap removes an idle cell) |
| `CELLD_RESUME_DORMANT_LOCAL` | `1`: a cell that left memory by an idle, room or pressure eviction while its node kept its ownership wakes at the epoch it held, from the database its eviction kept on local disk. The wake reads and writes no ownership record. The kept database and its LTX metadata are files, not an open handle, so a shed cell frees its descriptors and page cache as before. The database file counts against `CELLD_LOCAL_CACHE_MAX_BYTES` like any preserved database, and the cache removes the files beside it when it removes the database; the metadata directory and WAL files are not counted. Each eviction that has new rows publishes a full snapshot of the database, and the epoch no longer ends at each wake, so those snapshots add up: with `CELLD_LTX_RETENTION_SECS` set, the owner deletes a snapshot once a newer one has been listed for that many seconds; without it they stay until the epoch ends. A wake that cannot reopen them, because the cache removed them or the cell was paged in, claims the next epoch as before. Default `0` |
| `CELLD_LAZY_BIRTH` | `off` (default), `shadow` or `read`; `on` is refused. `shadow` records which ids a session grants and changes nothing a client sees. `read` lets a session that minted an id write its first record without reading first, once every live node advertises the session format. The flag is read when the process starts. Roll it back to `shadow` and restart. Bundles carry `Leaving` and `Left` marks of the session (session format 3). A build from before them skips such a mark when it recovers or seals, so it records no left entry for it: rolling back below this release loses left entries, which a future mode `on` would read as a false refusal of the cell. Roll back only to `shadow` of this release or later. Once `read` has run, do not start a binary from before this flag in the fleet: see "A birth-form record that no grant covers" in the guarantees for the refusal and its repair, and `p3_refusals` in `/state` |
| `CELLD_STEP0_SAMPLE` | Sample one claimed id in this many into the rings that `/state/step0` serves (default: 64; `0` turns the rings off). The counters under `storage_counters` do not depend on it. See [benchmarks](benchmarks.md#ownership-claim-provenance) |
| `CELLD_PLACEMENT_WEIGHT` | The ownership share of this node, relative to the other nodes (default: the CPU count) |
| `CELLD_REBALANCE_INTERVAL_MS` | The fleet sample interval and maximum age (default: 5000; 0 disables balancing) |
| `CELLD_MAX_RSS_MB` | The memory threshold for pressure shedding, on the allocator-adjusted RSS, bounded by the active cgroup working set when one is readable (default: 80% of the available memory; 0 disables the threshold and the absolute cap) |
| `CELLD_DURABILITY` | `fleet` (default): the node sends each write to one or two other nodes and answers when they hold it on disk or the bucket upload finishes. A single node has no peer, so every write waits for the bucket. `bucket`: always wait for the bucket |
| `CELLD_LOG_PIPELINE` | Fleet log rounds in flight (default: 4) |
| `CELLD_LOG_HEDGE_MS` | The wait before a second copy of a slow log append. The default is adaptive: 4 times the slowest recent append, at least 250 ms. `0` disables the copy |
| `CELLD_LTX_TRUNCATE_PAGES` | The WAL size, in pages, at which celld truncates the WAL at the next checkpoint (default: 128, 512 KiB). A database larger than 4 MiB waits until the WAL is larger than the database. `0` disables it |
| `CELLD_LTX_RETENTION_SECS` | Unset or `0` (default): celld deletes no epoch prefix. A positive value enables [epoch GC](guarantees.md#epoch-gc): the owner deletes the prefixes below the restore base, but keeps its own epoch, the one before it, and each epoch younger than this many seconds. A pass runs at most every 5 minutes. With `CELLD_LTX_HYDRATE_MBPS=0`, a paged cell never qualifies. Epoch GC skips facet streams and needs [list-after-write consistency](guarantees.md#what-the-bucket-must-provide) |
| `CELLD_LTX_TRIM_SUPERSEDED` | `1`, with a positive `CELLD_LTX_RETENTION_SECS`: an eviction that publishes a handoff snapshot lets the owner delete the per-cell L0 and L1 objects the snapshot covers, once the retention grace has passed and the ownership record shows the cell has not moved, in bulk delete requests of up to 1,000 objects. Off by default, because a bulk delete is a class A request on R2 and free on S3, and epoch GC alone does not turn it on. See [epoch GC](guarantees.md#epoch-gc). Default `0` |
| `CELLD_LTX_COMPACTION` | `1` (default) creates additive L1 objects, so a takeover reads tens of objects instead of thousands. Set `0` on every node of a mixed fleet until all nodes read v0.5.2 block objects |
| `CELLD_LTX_COMPACTION_MIN_TXIDS` | The TXID distance that queues an L1 compaction (default: 256) |
| `CELLD_LTX_COMPACTION_MIN_MB` | The L0 MiB that queue an L1 compaction (default: 32, at most 64) |
| `CELLD_LTX_COMPACTIONS` | Concurrent L1 compactions per node (default: 2) |
| `CELLD_LTX_PAGED` | `1` (default): a takeover of a chain of at least `CELLD_LTX_PAGED_MIN_MB` reads pages from the bucket on first use instead of a full download. Until the background fill completes, a page fault blocks the cell's isolate, so a large query can take minutes. Set `0` to download every chain. Set `0` on every node of a mixed fleet with a node before v0.4.1, which permanently refuses a paged cell. The `paged_gate` log event reports when paging turns on or off |
| `CELLD_LTX_PAGED_MIN_MB` | The chain size, in MiB, from which a restore pages (default: 256; `0` pages every chain) |
| `CELLD_LTX_HYDRATE_MBPS` | The background fill rate of a paged cell, in MiB per second, one cell at a time per node (default: 16; `0` keeps the cell sparse) |
| `CELLD_LTX_DURABILITY_TIMEOUT_SECS` | The budget for one durability proof, and for the final snapshot of a handoff (default: 10). A queued write waits at most six budgets. A slow store can need more |
| `CELLD_FENCE_NODE_NETNS` | `off` (default) or `auto`. For a node that runs in a container's network namespace: the [container fence](services/containers.md#a-node-in-a-container) then lets the replies of a container to the node's own addresses through. `auto` acts when the node finds `/.dockerenv` or `/run/.containerenv`, or when `CELLD_FENCE_NODE_ADDRS` is set. `off` leaves the fence as it is |
| `CELLD_FENCE_NODE_ADDRS` | With `CELLD_FENCE_NODE_NETNS=auto`: the node's own IP addresses, comma-separated, such as `172.17.0.2,fd00::2`. The fence admits replies to these addresses only, and does not look for a container marker. Without it, a node that finds a marker uses the unicast addresses of its own interfaces, and exits at startup if it has none. Nodes that share one container engine must all set the same list, since each node's fence replaces the one table of the host. celld exits at startup on a value that is not a list of unicast IP addresses, or when this is set without `auto` |
| `CELLD_ALLOW_CORE_DUMPS` | `0` (default): a node and the `celld dev` supervisor mark themselves non-dumpable as they start, so a process of the same user cannot read their environment, memory or maps. `1` keeps them dumpable, for a debugger, `perf` or a core dump. [What it changes](security.md#a-serving-process-is-not-dumpable) |
| `CELLD_TOKIO_THREADS` | Host Tokio worker threads (default: the CPU count). The `host_runtime` log event at startup reports `worker_count` |
| `RUST_LOG` | The runtime log filter |

`CELLD_VERSION` is read when celld is built, not when it runs. A build with
`CELLD_VERSION=0.6.3+ci.5` reports `celld 0.6.3+ci.5` from `celld --version`;
without it the crate's own version is reported. The build fails on a value
with a character outside `0-9`, `A-Z`, `a-z`, `.`, `_`, `+` and `-`, and an
empty value counts as unset.

An L1 compaction merges at most 256 source objects within a 64 MiB buffer.
A larger source object spills to temporary files in the cell's local LTX
directory, so the node needs free disk for the source and the output.

These settings are removed. Remove them from the environment, including an
empty value or the former default:

| removed setting | current behavior |
| --- | --- |
| `CELLD_OUTPUT_GATE` | celld always waits for the durability proof before it acknowledges a write |
| `CELLD_SHUTDOWN_DRAIN_MS`, `CELLD_DRAIN_TOKEN_WAIT_MS` | Rejected at startup. Use `CELLD_SHUTDOWN_TOTAL_MS` |
| `CELLD_OTEL_SINK` | Set `CELLD_OTEL=1` for the fleet bucket or set `CELLD_OTEL` to the collector base URL for OTLP |
| `CELLD_AI_BINDING`, `CELLD_AI_URL` | Removed. Declare `ai` in the project config and set `CELLD_AI_BASE_URL`, `CELLD_AI_MODELS` and `CELLD_AI_API_KEY_FILE` instead. See [Workers AI](services/workers-ai.md) |
| `CELLD_CLOUD_RESTART_ON_DEPLOY` | A managed deployment adopts the new code in place. Credential rotation can still restart the process |
| `CELLD_STORAGE_PROBE` | A node always checks the storage contract. A violation prevents startup; an ambiguous transport error produces a warning |
| `CELLD_EVICTIONS` | A node runs at most four concurrent evictions |
| `CELLD_LOG_CAPTURE_WORKERS` | A node uses at most eight log capture workers |
| `CELLD_REBALANCE_BATCH_CELLS` | A balancing batch moves at most 32 idle cells |
| `CELLD_PRESENCE_SHADOW` | A managed node sends its serving status and owned-cell count. Use `celld diagnose --read-only` to check leases |
| `CELLD_LOG_BUNDLE` | Fleet durability always bundles uploads |
| `CELLD_QUEUE_PRODUCER_GROUP_MS` | A Queue owner groups producer calls with a 4 ms timer |
| `CELLD_LOG_GROUP_COMMIT_MS` | A node waits 1 ms before a fleet log capture when Queue writes are pending |
| `CELLD_PACED_HANDOFF` | A node always attempts the handoff within `CELLD_SHUTDOWN_TOTAL_MS` |
