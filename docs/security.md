# Security

celld v0.6.3 is a beta release. It is not safe for hostile multi-tenant use.
Only the latest release receives security fixes.

## Security boundary

One fleet runs one application. celld trusts the application code, the fleet
nodes, and the operators. Application code can use its configured bindings and
can consume shared node resources. Do not run code from mutually distrusting
tenants in one fleet.

Application code cannot reach the engine's host functions. An internal script
receives them as function parameters, and `globalThis` carries no
`__`-prefixed property. A Worker Loader worker with `globalOutbound: null`
therefore reaches the host only through the capabilities in its `env`.

celld depends on two external boundaries: a trusted private network protects
the internal listener, and object storage credentials control the fleet.

## Separate the listeners

celld opens two HTTP listeners and terminates TLS on neither.

| Listener | Serves | Required protection |
| --- | --- | --- |
| `--listen` (public) | The deployed Worker | Terminate TLS and authenticate users in a proxy or the application. |
| `--internal-listen` (default `127.0.0.1:0`, a free loopback port) | The peer protocol and the operator API | Restrict access to trusted operators and fleet nodes. Never expose it to the public internet. Use an encrypted overlay such as WireGuard or Tailscale when the network does not provide confidentiality. |

`--advertise` gives peers the internal address. celld rejects an explicit
`--advertise` or a non-loopback `--listen` without an explicit
`--internal-listen`. celld cannot verify a hostname or a translated port, so
you must route the advertised address to the internal listener.

The public listener reserves only `/.well-known/celld/health`: 200 with
`{"ok":true}` when healthy, 503 otherwise. The Worker owns every other public
path, including `/health`. The internal listener returns 404 for an unknown
path, so an operator request cannot become an application request.

The internal listener has three request groups, and all three require the
trusted private network:

- Every route but the signed probe requires the
  [operator token](#require-an-operator-token), which is on by default.
- `/peer/tunnel` opens a tunnel for cell fetch, RPC, and WebSocket calls. The
  establishment request carries the fleet HMAC, a clock limit, and replay
  protection. The calls inside the tunnel are plain, unsigned HTTP.
- The peer-control and reserved-cell routes sign each request with the fleet
  HMAC, a clock limit, and replay protection.

Every path to a runtime class therefore demands the fleet secret. The HMAC
does not authenticate tunnel bytes after establishment and does not encrypt
traffic, so it does not replace the private network.

## Require an operator token

Every request to the internal listener must carry
`Authorization: Bearer <token>`. The token is on by default; there is no
setting that turns it off. A node takes the token from `CELLD_OPERATOR_TOKEN`:

- With `CELLD_OPERATOR_TOKEN` set, the node uses that value. Set the same
  value on every node of a fleet.
- With it unset, and the internal listener bound to and advertised on a
  loopback address only (the default), the node generates a random token on
  its first start and keeps it in a file that only its owner can read. It logs
  the path of that file, never the token. The file is `operator-token` in the
  per-user configuration directory (`CELLD_CONFIG_DIR`, else
  `$XDG_CONFIG_HOME/celld`, else `~/.config/celld`, else `.celld` in the
  working directory when `HOME` is unset), or the path in
  `CELLD_OPERATOR_TOKEN_FILE`. A later start reuses the file. celld refuses a
  token file that is a symbolic link, that another user owns, or that other
  users can read. celld creates its own directories (the configuration
  directory and `.celld/dev`) with mode 0700 and tightens the configuration
  directory when group or other users can write to it. `celld dev` and
  `celld d1 --local` refuse a directory that is not private. `celld dev` first
  sets mode 0700 on a `.celld` or `.celld/dev` of its own in the project (a
  real directory, never through a link) that
  group or others can write to, and refuses it only if it stays loose (a
  filesystem that keeps no modes, such as a Windows drive under WSL: use
  `--state-dir` on another one). A `--state-dir` directory is never tightened,
  only checked. `celld d1 --local` sends a credential, so it never tightens: it
  refuses a loose one, and any directory that another user owns.
- With it unset and the internal listener bound to, or the node advertising,
  any other address, the node refuses to start. A generated file cannot reach
  the other machines, so a fleet needs one shared value.
  Several loopback nodes on one host also share one token only when they
  resolve the same file (the same user and config directory); nodes that run
  as different users or with different `CELLD_CONFIG_DIR` values must set
  `CELLD_OPERATOR_TOKEN`, or their calls to each other are refused.
- `celld dev` is the exception to the file's location: it keeps its node's
  file in `.celld/dev` and sets `CELLD_OPERATOR_TOKEN_FILE` for the node. Its
  node never takes `CELLD_OPERATOR_TOKEN`, so a token the shell holds for a
  fleet does not become the development token. `celld dev` and
  `celld d1 --local` read that file. A node's lease outlives the node, so
  `celld d1 --local` first sends the signed probe, without the token, to the
  address in the lease. It sends the token only when the answer is signed with
  the probe key the lease names, which only that node process holds. Another
  user who has bound the port since the node stopped gets the probe and no
  token, and the command says to start `celld dev`. The token request goes
  out on the same client and takes the connection the probe was answered on.
  The proof covers that connection, not the port: if the connection closes
  between the probe and the request, the client opens a new one, and a
  process that took the port in that moment would receive the token. The
  window is the gap between two requests of one command.

The check runs before routing, so each route answers 401 without the token:
the operator routes, the peer routes, the `/runtime/<SCOPE>` route, and a
path celld does not serve. One route is exempt: the signed probe
`/peer/probe` on the internal listener, because a client that holds the token
uses it to check the node before sending the token (see above). The probe still
demands the fleet HMAC and answers with nothing secret. It takes a GET
without a body and refuses anything else before it reads a byte, so an unsigned
caller cannot hold a task open with a slow body. Use the public health
endpoint, `/.well-known/celld/health`, for probes. The public listener does not check
the token. Peer routes still verify the fleet HMAC after the token.

```sh
export CELLD_OPERATOR_TOKEN="$(openssl rand -hex 32)"
celld --bucket s3://my-bucket ...
curl -H "Authorization: Bearer $CELLD_OPERATOR_TOKEN" http://127.0.0.1:8081/state
```

The value must be printable ASCII with no whitespace. celld refuses to start
on an empty value, on surrounding whitespace, and on any other unusable
value, so a mistake does not leave the listener open. celld compares the
token in constant time.

The operator token opens every route. A relay that posts inbound mail needs
one route only, so give it `CELLD_EMAIL_INBOUND_TOKEN` (or
`CELLD_EMAIL_INBOUND_TOKEN_FILE`): that token opens `POST /email/inbound` and
every other route refuses it with 401. See [Email](services/email.md#the-route).

Every in-tree client reads `CELLD_OPERATOR_TOKEN`, or else the file named by
`CELLD_OPERATOR_TOKEN_FILE` or the one in the configuration directory, and
sends the token: peer forwarding, handoff, abort, the log tier, the signed
probe, `celld diagnose`, `celld d1`, `celld kv`, `celld queue` and
`celld invoke`; `celld dev` sends it on its own shutdown request. A command
reads the file only when it needs the token, so a damaged file stops those
commands and not `celld --version` or `celld deploy`. For a fleet, set the
same value on every node and in the environment of every operator command.
During a rolling change, nodes with different values answer 401 to each other,
so set the value on all nodes in one step, or stop the fleet first. A node on
a release that predates this variable never sends the token, so it gets 401
from a node that has it set.

**Upgrade note:** earlier releases left the internal listener open when no
token was set. A node on a loopback address now generates a token and needs no
change, and the celld commands on the same machine find it. A node bound to a
non-loopback address now refuses to start until `CELLD_OPERATOR_TOKEN` is set,
and a script or monitor that called the internal listener without a token now
gets 401. The route `/do/<ID>` no longer exists; send the request through the
public listener.

celld removes the `Authorization` header from an accepted internal request
before it reaches a handler, so the token never travels to a cell.

The token authenticates the caller of the internal listener. It does not
encrypt traffic, so keep the listener on a trusted private network. By
default tenant code cannot reach the listener at all: a Worker's `fetch()`,
`connect()` and WebSocket dials refuse the node's own addresses, including its
loopback and advertised ones (see [Limit Worker egress](#limit-worker-egress)).
The token is the second barrier there. Under `CELLD_EGRESS=open`, which `celld
dev` uses by default, a Worker can dial the node's own addresses, and the token
is the only barrier.

## Keep the secrets key

Worker secrets are encrypted under one key that the bucket never holds; see
[Secrets](services/workers.md#secrets). The key is 32 random bytes in base64, in
`CELLD_SECRETS_KEY` or in the file `CELLD_SECRETS_KEY_FILE` names. Give every
node and every `celld secret put` the same key, and keep it in your secret
manager: a lost key cannot be recovered, and the values must be put again.

A node reads and parses the key once per process and clears its copy of the
decoded bytes and of the file text from memory when it is done with them; the
key stays in memory while the node runs. A key file may be a symbolic link,
because a mounted secret is one. celld reads at most 4 KiB from it, and logs a
warning, without refusing, when other users can read it. The same holds for the
previous key and its file.

To rotate the key, change it in this order:

1. Set the new key as `CELLD_SECRETS_KEY` and the old one as
   `CELLD_SECRETS_KEY_PREVIOUS` (or `CELLD_SECRETS_KEY_PREVIOUS_FILE`)
   everywhere: on every node, which you restart or redeploy, and in every
   environment that runs `celld secret`. The previous key only opens entries;
   it never seals.
2. Run `celld secret rotate`. It re-seals every secret of every Worker and
   store under `CELLD_SECRETS_KEY`, opening with the previous key, checks the
   fleet again afterwards, and can be run again if it stops. It refuses to run
   without a previous key.
3. Drop the previous key.

From step 1 every `put` seals under the new key, so no new object appears under
the old one. Each entry names its key by a short id; in the rare case that the
new key's id matches the old one's, a node and `rotate` refuse the pair, and
you generate another new key. See [Rotate the secrets key](services/workers.md#rotate-the-secrets-key).

## Limit Worker egress

A Worker's `fetch()` and sockets start on the node, so without a limit they
could reach everything the node reaches: the internal listener, other services
on the host network, and the cloud metadata endpoint. By default
(`CELLD_EGRESS=public`) celld refuses a Worker's `fetch()`, `connect()` and
outbound WebSocket dials to any address that is not on the public internet, and
to the node's own addresses. `CELLD_EGRESS=open` turns the limit off. `celld
dev` defaults to `open` and prints a line saying so, because developers fetch
local services; set `CELLD_EGRESS=public` or `CELLD_EGRESS_ALLOW` to apply the
limit there. A refused `fetch()` or WebSocket
dial rejects with a `TypeError` whose message begins `egress refused:`, and a
refused `connect()` rejects its `opened` promise with the same message.

celld refuses these address classes:

| Class | Ranges |
| --- | --- |
| Unspecified, loopback | `0.0.0.0/8`, `127.0.0.0/8`, `::`, `::1` |
| Private | `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16` |
| CGNAT | `100.64.0.0/10` |
| Link-local | `169.254.0.0/16`, `fe80::/10` |
| Metadata | `169.254.169.254`, `169.254.170.2`, `100.100.100.200`, `192.0.0.192`, `fd00:ec2::254` |
| Unique-local | `fc00::/7` |
| Multicast | `224.0.0.0/4`, `ff00::/8` |
| Reserved | `240.0.0.0/4` including the broadcast address, `192.0.0.0/24`, `192.0.2.0/24`, `192.88.99.0/24`, `198.18.0.0/15`, `198.51.100.0/24`, `203.0.113.0/24`, `2001::/23`, `2001:db8::/32`, `3fff::/20`, `100::/64`, `fec0::/10`, `64:ff9b:1::/48`, and every IPv6 address outside `2000::/3` |
| The node's own addresses | What the node's listeners bind (every interface address, for a wildcard bind such as `0.0.0.0`), the address it advertises (a hostname in `--advertise` is resolved once at startup, waiting at most 2 seconds) and the addresses in `CELLD_FENCE_NODE_ADDRS`, even when public. Loopback and these addresses are refused on every port a listener of the node binds and on the port it advertises, whatever `CELLD_EGRESS_ALLOW` says. The hostname in `--advertise` is also refused on those ports, whether or not it resolved at startup. Other ports follow the exceptions, except that a name looked up by `fetch()` has no port yet, so it is refused when it resolves to any address of the node: use the IP literal or a `host:port` entry for a service of the host. The same address written as IPv4 inside IPv6 is the same address. With a wildcard bind the interface addresses are re-read every 5 seconds, so an address the host gains is learned within that time, and an address once known is never forgotten, even if the host loses it, so a partial listing cannot weaken the fence (a node that cannot list its interfaces at startup refuses to start; a failed re-read changes nothing), and a public address that a NAT or an elastic IP maps to the node is on no interface, so the node knows it only when it is advertised (`--advertise`) or, with `CELLD_FENCE_NODE_NETNS=auto`, listed in `CELLD_FENCE_NODE_ADDRS`, which also changes the [container fence](services/containers.md#a-node-in-a-container) |
| IPv4 inside IPv6 | IPv4-mapped (`::ffff:a.b.c.d`), NAT64 (`64:ff9b::/96`) and 6to4 (`2002::/16`) addresses are public only when the embedded IPv4 address is. An ISATAP address (`::5efe:a.b.c.d`) is public only when its prefix and its embedded IPv4 address both are. Teredo (`2001::/32`) is always refused |

The check runs on the address celld connects to, not on the hostname. A name
that resolves to a refused address is refused, and celld connects only to the
addresses that passed, so a name cannot answer with a public address for the
check and a private one for the connection. An IP literal skips DNS, so celld
checks it before the request. `fetch()` checks every redirect hop, so a public
server cannot redirect a Worker to `http://169.254.169.254/`. With
`redirect: "manual"`, the Worker receives the redirect and its next `fetch()`
is checked as a new request.

`CELLD_EGRESS_ALLOW` lists exceptions, separated by commas or whitespace. The
list applies to every Worker on the node; an exception cannot be limited to one
Worker or binding yet, except through a Hyperdrive binding (below).

| Entry | Effect |
| --- | --- |
| `10.0.0.0/8`, `fd00::/8` | Permits every address in the range on every port, however the Worker names it. A name that resolves into the range needs the range here: use `10.0.0.5/32` for one address. |
| `10.0.0.5:5432`, `[fd00::5]:5432` | Permits that address on that port when the request names the address itself. |
| `db.internal:5432` | Permits any address the name resolves to, on that port only. The name is refused on every other port, so the exception does not open the rest of the host. |

A [Hyperdrive](services/hyperdrive.md) binding is the one exception that
belongs to a single Worker: that Worker's `connect()` to the host and port of
its own binding may use a private address, because the operator put the
connection string there. Loopback (outside `celld dev`), link-local, metadata
and the node's own listeners stay refused, and no other Worker or destination
gains from it. A database on the node's own host needs an explicit
`CELLD_EGRESS_ALLOW` entry on a fleet node, as for any destination; `celld dev`
allows it.

A destination that is one of the node's own addresses and a port celld
listens on (the ingress and internal listeners) is always refused, whatever
`CELLD_EGRESS_ALLOW` says, so an exception cannot reach the operator API. That
includes every loopback address, and a hostname that resolves to a node address
when the port is not known, as for `fetch()`; use an IP literal or a
`host:port` exception to reach a service on another port of the node. For the
same reason, a name allowed on a listener port and on another port cannot be
fetched by name on the other port (allow the IP literal with that port), and
`fetch()` cannot reach a container's published loopback port by hostname (use
the container API or the IP literal). `connect()` and WebSockets know the port,
so they decide it. Another
port of a node address is refused like a private address and an exception can
open it, for a database on the same host.

celld refuses to start on an invalid value, on `CELLD_EGRESS_ALLOW` with
`CELLD_EGRESS=open`, and on a mode other than `open` or `public`. An entry that
covers a node address lets the Worker reach it, so list only what you mean.

These do not use the filter:

- celld's own traffic: peers, the bucket, the control plane and telemetry.
- The endpoints of the node's running containers. `getTcpPort()` reaches a
  container on its private bridge address or its published loopback port, and
  celld permits exactly those addresses.

The public policy also stops a Worker's `fetch()` from using an `HTTP_PROXY` or
`ALL_PROXY` proxy. A proxy receives the name and resolves it where the filter
cannot see the address.

### Credentials on a redirect

When a server on the network redirects a `fetch()` to another origin (another
scheme, host or port), celld removes `Authorization` and sends every other
header of the request on, as Workers do. A `Cookie`, a `Proxy-Authorization` or
a header of your own, such as `X-Api-Key`, therefore reaches the server that the
`Location` names, and the server that answers the redirect chooses that name.

`CELLD_FETCH_STRIP_REDIRECT_CREDENTIALS=1` on a node removes `Cookie` and
`Proxy-Authorization` there too, for every Worker on the node. A header of your
own is still sent, because celld cannot know that it holds a secret. A Worker
that sends one to a server it does not trust uses `redirect: "manual"` and
checks the `Location` itself.

A redirect that a service binding, an object's stub or a loaded Worker answers
goes back to that same target, whatever host the `Location` names. The target can
pass the request on to that host, as a proxy does, so the setting removes the two
headers there too.

### Upgrade note

`CELLD_EGRESS` now defaults to `public`; before, an unset value meant `open`.
After the upgrade:

- A Worker that fetches a private, loopback, link-local or metadata address, or
  the node's own address, is refused. Set `CELLD_EGRESS=open` to keep the old
  behaviour, or list the destinations in `CELLD_EGRESS_ALLOW`.
- A node whose only route to the internet is an `HTTP_PROXY` or `ALL_PROXY`
  proxy can no longer fetch, because the public policy does not use the proxy.
  Set `CELLD_EGRESS=open` on such a node, which lets Workers use the proxy
  again and turns the address checks off.
- `CELLD_EGRESS_ALLOW` alone is valid now and applies to the default policy;
  with `CELLD_EGRESS=open` it is still an error.

The filter does not apply to what a container does. A container has its own
network: use `enableInternet: false`, or a firewall on the container network.
It also does not replace a firewall: it stops a Worker, not another process on
the node.

## Run a request on a staged version

`celld invoke SCRIPT=VERSION [PATH]` runs one HTTP request on a version that
`celld deploy --no-activate` uploaded, on one node, and prints the answer.
It executes code that no pointer selects, so it asks for more than any other
operator command:

- **The request needs the node's operator token.** The listener gate
  answers 401 to a request without it, before the route runs.
- **The request needs the token and the fleet HMAC.** The token is the
  bearer credential every internal route needs. The HMAC signs the request
  body, the node name and a timestamp, with replay protection, as on
  `/runtime/<SCOPE>`. Neither alone runs code: a leaked token without the
  fleet secret gets 401, and a leaked fleet secret without the token gets 401
  at the listener.
- **The application's request is inside the signed body.** Its method, path,
  headers and body travel as JSON, so an `Authorization` header of the
  application never shares a header with the operator token, and the node
  removes only the operator one.
- **Secret headers stay off the command line.** `--header-env NAME=VAR` sends
  header `NAME` with the value of the environment variable `VAR`, read by the
  `celld invoke` process. The value is never an argument, so it does not
  appear in `ps` or shell history. An unset variable stops the command, and
  neither that error nor the one for an invalid value repeats the variable's
  name or the value. `-H` puts the value on the command line; use it only for
  values that are not secret.

What the staged version can reach:

- The node builds the version into a generation of its own with the
  bindings its own configuration declares, answers the one request and
  retires the generation. No pointer, serving generation, cron schedule or
  container specification changes, and the request is not routed anywhere
  else.
- Durable Object, D1, KV and queue bindings reach the **real data** of the
  fleet. A request that writes through one of them writes real data, so
  invoke only what you would let write.
- Those cells **run the serving version's code**, not the staged
  version's: a cell belongs to the serving generation. A staged class that
  differs from the serving one is not exercised through its own cell, and a
  staged version that declares a Durable Object class the serving version
  lacks, or a first D1, KV or queue binding, fails when it reaches that cell.
  Invoke checks what a version does on its own, not a new storage class.
- Service bindings resolve through the serving selection with the staged
  script in place, so the staged version calls the versions that serve now.
- The staged module's top-level code runs when the node builds the
  generation, before the request.
- A request body and a response body are limited to 8 MiB, and a request
  that runs longer than 60 seconds is abandoned.

## Use the internal operator API

The operator API is an alpha interface. A release can change its paths or
response formats. These routes authenticate the caller only with the
operator token:

- `/state` reports node state.
- `/cell/<SCOPE>` resolves or activates a cell.
- `/evict/<SCOPE>` tries to evict a resident cell and reports the result.
- `POST /shutdown` starts a graceful ownership handoff. `handoff=preserve`
  prepares a same-node reload.

The protocols of the reserved runtime classes, such as D1, Workflows, KV, and
Queues, can access application data. They are reachable only through the
HMAC-authenticated `/runtime/<SCOPE>` route.

`/peer/probe` returns a signed diagnostic response. Do not call the other
reserved peer paths directly.

### Operator-only branches of KV and Queue cells

The KV namespace cell and the Queue cell answer their `fetch` only to a
request that the host marked as the operator's: the signed `/runtime/<SCOPE>`
route, or the host's own queue settlement. A Worker that holds a stub of one of
these cells through its binding cannot read, write or list every key, and
cannot purge, pause, redrive or settle a queue. A stub answers only the
methods its binding calls over RPC: `__kvGet`, `__kvPut`, `__kvDelete` and
`__kvList` for KV, and `__queueSend`, `__queueMetrics` and
`__queueDlqAcceptBatch` for a queue. D1 follows the same rule for its export,
migrate and row-returning branches.

#### Upgrading: operator-only branches

The next release (placeholder: the version that ships this note) marks the
host's own queue settlement, so every KV and Queue call reaches the cell with
the mark or is refused. During a rolling upgrade, a node that has not upgraded
sends neither the mark on a forwarded operator call nor the mark on a queue
settlement. An upgraded owner then answers `403` to `celld kv` and `celld
queue` commands that an older node forwarded: run them through an upgraded
node. It also refuses the settlement that an older node made for a batch it
delivered, so the batch's lease expires and the messages are delivered again.
A consumer must already tolerate redelivery, and the window closes when the
last node upgrades. Upgrade every node before you rely on `celld queue`
against a mixed fleet.

### Read an eviction result

An accepted eviction waits for the operation to finish, and a refused one
returns at once. Concurrent callers can join one eviction, so the success
count does not equal the stop count.

The Rust method `AppHandle::evict` returns `Result<EvictSuccess, EvictError>`.
`Evicted` confirms a completed runtime stop, and `AlreadyAbsent` confirms
settled local absence. A caller that needs a completed eviction must check for
`Evicted`. Over HTTP, both return 200 with `{"ok":true}`. `kind()` and
`reason()` on the error match the HTTP error body. A later request can
reactivate the cell before the response arrives.

A missing cell or a settled `Inactive`, `Dormant`, or `Remote` cell is locally
absent. A pending activation, stop, or ownership transfer prevents that
result. The request does not evict a remote runtime. A dormant cell keeps its
ownership and its hibernated host sockets. The node refuses during
preservation, reload, or local inventory confirmation, or when it lacks
authority.

An error body has this form:

```json
{"ok":false,"error":{"kind":"refused","reason":"cell_active"}}
```

| Status | Kind | Reason | Cause |
| --- | --- | --- | --- |
| 409 | `refused` | `cell_active` | The cell has active work or a socket that requires a runtime. |
| 409 | `refused` | `cell_transitioning` | The cell has another lifecycle transition. |
| 409 | `refused` | `alarm_imminent` | The alarm residency policy retains the cell. |
| 409 | `refused` | `alarm_uncovered` | The alarm coverage is unconfirmed, or a firing alarm blocks eviction during pressure shedding. |
| 503 | `refused` | `node_unavailable` | The node cannot accept the eviction. |
| 503 | `refused` | `eviction_limit` | The node has reached its eviction concurrency limit. |
| 409 | `cancelled` | `new_activity` | A new request cancels an accepted eviction. |
| 409 | `cancelled` | `alarm_activity` | An alarm observation or firing cancels an accepted eviction. |
| 409 | `cancelled` | `node_fenced` | The node loses its authority during the eviction. |
| 503 | `failed` | `actor_unavailable` | The request cannot reach the Actor. |
| 500 | `failed` | `reply_lost` | A delivered request loses its reply, so its outcome is unknown. |
| 500 | `failed` | `durability_failed` | The durability verification fails. |
| 500 | `failed` | `durability_timeout` | The durability verification exceeds its operation deadline. |
| 500 | `failed` | `runtime_stop_failed` | The runtime stop reports a failure. |

A malformed scope returns 400. An error does not prove that the runtime is
still resident. The runtime stop has no overall timeout, so a stop that never
returns keeps the request pending.

## Set the forwarded-header policy

celld ignores `X-Forwarded-Host` and `X-Forwarded-Proto` by default. Set
`--trust-forwarded-headers` or `CELLD_TRUST_FORWARDED_HEADERS=1` only when a
trusted proxy replaces both headers. celld uses the last value in each header,
so an earlier client value cannot override the proxy value.

celld takes the path and query from the request target and ignores the scheme
and authority of an absolute-form target. Without a trusted proxy, the `Host`
header sets the hostname in `request.url`. celld accepts a hostname, an IPv4
address, or a bracketed IPv6 address, with an optional port. It rejects
malformed and noncanonical values and falls back to `celld.local`.

The hostname is still client-controlled. Do not use an unchecked hostname for
an authorization decision. Use a trusted proxy, or check the hostname against a
list in the Worker.

## Limit request bodies

The public listener limits a request body to 1 GiB by default.
Set `CELLD_MAX_REQUEST_BODY_BYTES` to a smaller positive value to lower it.
celld returns 413 for a declared oversized body and when a Worker reads past
the limit.

For a method other than `GET` or `HEAD`, the public listener streams a body of
unknown length or of at least 1 MiB. It collects a smaller body before
dispatch.

## Protect the fleet bucket

The fleet bucket is the root of authority. It stores the deployments, the cell
state, the ownership and node leases, and the shared peer-authentication
secret. A holder of the bucket credentials controls the fleet. Give each
credential access to one fleet bucket only, and rotate it after a suspected
disclosure.

## Runtime cells

A D1 database, a KV namespace and a Queue are cells of classes that celld
supplies, and they hold the data of every script that binds them. They run in
isolates of their own, loaded with the engine's code and none of a
deployment's: no bundle, binding, variable or module. A script's globals,
prototypes and hooks therefore never run in the heap that handles another
script's rows, keys or messages. Workflow and cron cells stay with their script,
because they run its code.

### Upgrading: runtime cells

The next release (placeholder: the version that ships this note) starts these
isolates the first time a node activates a D1, KV or Queue cell, so a node that
uses them holds at least one more isolate than before, and its resident-memory
use rises by that isolate's heap. A node that uses none of them starts none.
A cell that is resident when a node upgrades moves to the new isolates as it
does for any generation swap. The data, the cell scopes and the operator
commands do not change, and nothing crosses nodes, so a rolling upgrade has no
mixed-version window for this change.

## Socket ownership

A WebSocket or TCP socket answers only the party that opened it:

- A Durable Object's WebSocket answers that object's events. Another object,
  facet, or Worker request that holds its id cannot send on it, close it,
  read its attachment, list it, or accept it.
- A Worker's own WebSocket and every TCP socket answer the request that
  opened them. Another request in the same isolate that writes the id on a
  socket of its own gets an error: a read or write on a TCP socket of another
  request fails as a closed socket, and a WebSocket operation throws.
- A Worker can bind to a Durable Object's socket, or answer an upgrade with
  one, only when celld handed that exact socket to the request as the response
  of its own `stub.fetch()` or service-binding call. A changed scope or tunnel
  is a different target.
- An id that no socket holds yet can be taken only by the event that
  allocated it.

celld takes the caller's identity from the running event, never from an id or
scope that the script passes. This matches Cloudflare, where a Worker cannot
use an I/O object that another request created.

### Upgrading: socket ids

The next release (placeholder: the version that ships this note) enforces
these rules. A Worker that opened a socket in one request and used it from
another now fails; before, celld allowed it, and Cloudflare does not. Open the
socket in the request that uses it. Nothing else changes: sockets a Durable
Object accepts, sockets a Worker returns in a `101` response, and sockets a
Worker obtains from a `stub.fetch()` upgrade work as before. The rules apply
inside one process, so a rolling upgrade has no mixed-version window.

## Declared cells

A scope, a namespace key and a Durable Object id are strings a script can
write down, and the id key is derived from the namespace key, so any script can
compute a valid id for any namespace. celld therefore does not treat them as
proof of a right to reach a cell. Two rules come from the host:

- An operation that acts on "the cell" acts on the cell whose event is
  running: storage, SQL, alarms, a facet's parent, and containers refuse a
  scope that names another cell, and a SQL or key-listing cursor answers only
  the cell that opened it.
- A call to another cell goes only to a cell the script declared: an instance
  of one of its Durable Object classes whose id that class's own namespace
  derived, or exactly the D1 database, KV namespace or Queue that one of its
  bindings (or queue consumers) names. A namespace built by hand, or an id
  built for another namespace key, reaches nothing it does not already declare.

A call to a capability another cell minted (an `RpcTarget` or a function that a
cell returned) acts on that cell for the length of the call, because a
same-isolate stub runs the target's code inside the caller's event. The D1, KV
and Queue cells are exempt from the declared-cell rule, as they route to other
cells of their class by design. A workflow or cron cell is not: it runs the
application's code.

### Upgrading: declared cells

The next release (placeholder: the version that ships this note) enforces
both rules inside each node. Application code that worked only because celld
did not check, such as a script that points `ctx.storage` at another cell's
scope or builds a `DurableObjectNamespace` by hand for a database it has no
binding for, now fails with an error. Stubs received over RPC or read back from
storage keep working: celld does not change the stored encoding, so rows
written earlier decode as before, and a stub reaches the same cell because its
class is the receiver's own. Nothing crosses nodes, so a rolling upgrade has no
mixed-version window for these rules.

## Declared services and buckets

A service binding and an R2 binding carry the target's name, and a script can
write the same name itself. celld checks the target on the host:

- A call to another script goes only to the entrypoint a `[[services]]` binding
  names, with no props of its own, or to the exact route (script, entrypoint and
  props) that a Worker Loader delegated to it. Only a script's own entrypoints,
  through `ctx.exports`, take any entrypoint and props. A Worker Loader refuses
  to hand a loaded Worker a service route, in its `env` or as `globalOutbound`,
  that the loading Worker could not call itself.
- An R2 operation addresses only a bucket that one of the script's `r2_buckets`
  bindings resolves to. A streaming write or a multipart upload continues only
  for a caller that declared the bucket it was opened on.
- The tables the harness keeps for these routes, and for what an RPC stub or a
  Durable Object stub stands for, are read through primitives it captured at
  start-up, so a script that replaces `WeakMap.prototype.get`, `set` or `has`
  does not receive them.
- A call that names a loaded Worker by id, including the Worker that runs a
  facet, reaches only a Worker that the calling isolate loaded; any other
  number is an unknown Worker. The assets binding serves the script's own
  assets, and a Queue dispatch leaves the cell of the queue it names.
- The id of a call that an `AbortSignal` can cancel, and of a timer, belongs to
  the isolate that made it: another isolate's cancel leaves the call running,
  and an id another isolate has armed cannot be armed again.

### Upgrading: declared services and buckets

The next release (placeholder: the version that ships this note) enforces
these rules inside each node. A script that reached a service or bucket it did
not declare now gets an error that names it; one that uses its bindings, its
`ctx.exports` and the routes its loader delegated works as before. Nothing
crosses nodes, so a rolling upgrade has no mixed-version window.

## HTMLRewriter ownership

A rewriter answers only the isolate that created it. Its id is random, and an
op that carries another isolate's id behaves as if the rewriter did not exist:
it reads nothing, writes nothing and frees nothing. The requests of one isolate
share its rewriters, because a stateless request carries no identity of its
own: a rewriter whose handler waits on a promise another request started is
still driven to the end of its body. Retiring a request frees the rewriters it
created.

## Streams belong to the isolate that made them

A body, a response stream, an RPC signal and a container process are named by a
number. The number says nothing about who may use it:

- A stream belongs to the isolate that made it. The host reads, tees, writes,
  closes and ends a stream only for its owner; a stream of another isolate
  answers as one that does not exist (a write fails as if its consumer had left,
  a close succeeds), and is not disturbed by the question.
- The body that a stateless request came with is also that request's. It is
  checked against the request only when the running code carries a token that
  names the request, which stateless code does once the Worker has loaded
  `node:fs`; code that does not is held to its isolate. The body of an event of
  a Durable Object is held to the isolate that runs the object, not to the one
  event, so an object that reads the bodies of the events it has queued, in one
  batch, keeps working.
- A stream that no request claimed, such as the body of a `fetch()` response,
  stays usable by the later requests of its isolate.
- A stream changes hands only where the host moves it: an incoming body when
  the request starts, the copies of a tee, and a body that a call carries to its
  callee, which the calling request must own.
- The ids of streams, signals, processes, and of R2 streaming writes and multipart
  uploads are random and not a count. An RPC
  signal can be watched by whoever it was sent to, and aborted or released only
  by the isolate that made it. A process answers only the isolate that started
  it. The live signals of an isolate end with it; its streams end at their idle
  timeout, and its processes when they are dropped or their container stops.
- A body stream keeps its id where a script cannot write it, so the id a script
  can set on a stream is one nothing reads.

### Upgrading: streams

The next release (placeholder: the version that ships this note) enforces these
rules inside each node. Application code that held a stream in a global and read
it in a later request of the same Worker keeps working, and so do batching
objects and requests that resume after waiting on each other. Two uses stop
working: a stream of another isolate, and, in a Worker that loads `node:fs`, a
stateless request that reads the body of another request. Nothing crosses nodes,
so a rolling upgrade has no mixed-version window for these rules.

## Reserved response headers

The headers that nodes use to talk to each other are never taken from a Worker.
The whole `x-cells-` namespace, `x-celld-overload` and `x-celld-retryable-cancel`
are dropped from a Worker's response, including the answer to a tunnelled
WebSocket upgrade, before celld adds its own. A Worker that set one of them
(an application header should not use the prefix) no longer sends it. Other
`x-celld-` names are not reserved.

The headers are filtered on the node that runs the Worker, so a rolling
upgrade has a mixed-version window: until every node is upgraded, a node that
still runs the old release passes these headers through from a Worker's
response, so the rule holds for a Worker's response only when the node that
runs the Worker is upgraded, and for the fleet only once every node is.

## Node log cell names

A row of the node log names a cell, and recovery turns that name into the path
`cells/<cell>/`. A row decodes only if its cell passes the scope charset
(ASCII letters and digits, `_ - . : $`, at most 255 bytes, not `.` or `..`) or
is a facet stream, `<scope>/facets/<32 hex digits>`, at any depth. These are all
the forms celld writes. A mark keeps its own name format: it names a hold, not
a path.

An append that a peer sends is refused whole when one row fails this check. A
row that was stored earlier, or that a tail reply carries back, is an
acknowledged write, so one bad name does not hide the rows around it: the batch
and the reply are read as they are, and recovery sets that row aside. It logs an
error, counts the row, builds no path or key from the name, and applies every
other row. The seal goes ahead, but it is not reported as one that left nothing
out: a permanent record, `log/<leader>.e<epoch>.set-aside.json`, lists each row
that was set aside and the member or bundle that returned it. Rows of a retained
bundle are held to the same check; a bundle that carries such a row is kept, not
collected. The count is the metric `celld_log_rows_set_aside_total`.

## Cell ownership

Each cell is a SQLite database with one writer. An ownership epoch fences each
cell, so a node that loses its lease cannot modify the current state. This
fencing protects storage consistency. It does not isolate hostile
applications. See [what celld guarantees](guarantees.md) and
[limitations](limitations.md).

## Limits on what one call can ask of the node

A script can call the host for more than it should take. These limits keep one
call from growing the process:

| What | Limit | Past it |
| --- | --- | --- |
| Decompressed output of one `node:zlib` call or `DecompressionStream` push | 128 MiB, or what the isolate has left of its backing-store budget | `RangeError`; a stream ends |
| Parser threads of `HTMLRewriter` | 256 per script and generation, Workers it loaded through a Worker Loader included, and 512 per node | `RangeError` from `transform()` at once, without waiting; a thread that cannot start is the same error |
| Output of one PBKDF2 derivation | 1 MiB | `RangeError` |
| Output of HKDF | 255 times the digest's length, checked before it is allocated | the usual `OperationError` |
| Body of a refused WebSocket upgrade a Worker reads | 1 MiB; none is read if the Worker did not ask for the response | the status and headers arrive, and reading the body throws a `TypeError` that names the limit |

SQLite runs in defensive mode on every connection that runs Worker SQL. A
Worker cannot write the shadow tables of an FTS5 or vec0 table, and it cannot
rename a vec0 table, which would leave it bound to tables the Worker made. An
FTS5 table renames its own shadow tables, so it can be renamed, which is the
last step of the usual rebuild. A vec0 table that is dropped and made again as
an ordinary one stays unrenamable until its cell reopens. `TRUSTED_SCHEMA` stays on, so triggers and views keep
calling the functions they call today.

A request path that holds an ASCII control byte names no asset, and a `_redirects`
rule whose capture would turn its destination into another host is skipped.
A rule an owner writes with an off-site host keeps that host.

On macOS and other platforms where the node reaches a container through a
published port, the port is published on 127.0.0.1 only.

### Upgrading: limits

The next release (placeholder: the version that ships this note) enforces these
limits inside each node. A script that decompressed more than 128 MiB in one
call, derived more than 1 MiB with PBKDF2, or ran more than 256 HTMLRewriter
parser threads at once (per script and generation, Workers it loaded included)
now gets a `RangeError`; each limit is above what the corresponding API needs
for ordinary use. A cell that renames a vec0 table in a migration must create
the new table and copy its rows. Nothing crosses nodes, so a rolling
upgrade has no mixed-version window.

## What a cell takes from a caller, and what a value may carry

A cell does not trust what reaches it over RPC, from a stub or from a script
that holds a binding:

- A Queue checks every entry it is handed, whoever built it. A size is the
  length of the body, the content type is `text`, `bytes`, `json` or `v8`, and
  the bounds of a message, a batch and a delay hold. An entry that breaks one is
  refused with a `QUEUE_ERROR`, and so is the whole batch it came in. A
  dead-letter transfer is checked the same way.
- Storage, a Queue message of content type `v8` and an RPC call to another
  isolate refuse an object that celld owns (a `CryptoKey`, a stream, a `File`, a
  `Response` or `Request` with a body, `FormData`, a `URL`, an `AbortSignal` and
  the like) with a `DataCloneError` that names the type, as workerd does. The
  object is not written as an empty one, and nothing is stored. Storage keeps
  what workerd keeps: `Headers`, a `Blob`, and a `Request` or a `Response` with
  no body. A `DOMException` comes back from storage as an `Error` with its
  message and without its name, because V8 writes an error itself.
- A key that spells one of the markers celld writes into a value it sends (any
  key that begins `__celld$`) is data, as in workerd. The sender lists beside
  the value, in the same clone, the objects that are its own markers, and a
  value revives only the stubs and host objects that its sender put in. A class
  instance or an object with a borrowed prototype that carries such a key is
  data too.
- A message from another Worker (a service binding, a dynamic Worker, a facet of
  one) never revives anything that is live, whatever it lists: no stub, service,
  stream, Durable Object stub or disposer.
- A stub names the isolate that made it by sixteen random bytes that the node
  draws from the operating system for that isolate alone. A script can learn the
  name of its own isolate, which says nothing about another one, and no name lets
  it make a stub that works in another Worker.
- The runtime's own scripts run in strict mode, so code that a script puts in the
  place of a builtin cannot read the arguments of the functions that call it, or
  the functions themselves. The objects that hold them have no prototype that a script could
  put an accessor on.
- The ops that flush or drop the puts a cell has queued, and the one that closes
  an SQL cursor, act only for the cell whose event runs, or for one whose
  capability the event holds, like the ops that read and write storage. The
  harness says whose puts or cursor it means when it drops them while another
  cell's event is running (a reset of an object, the collector).
- What the harness keeps in tables of its own (the stubs, the markers it builds,
  the facets a cell holds, the processes a signal watches, the sockets of the
  isolate) is read, written and walked through functions captured before any
  script runs, and arrays it hands back are built with their elements, so a
  method or an index setter that a script put on a prototype never receives
  them. The call of a method of an object that an RPC reached goes through a
  captured `Reflect.apply`, and the object and its method are passed as an object
  and not as an array, so neither `Function.prototype.apply`, `Reflect.apply`,
  the array iterator nor `Symbol.species` of `Array` is handed the instance.
- A Queue's dead-letter hand-off (`__queueDlqAcceptBatch`) is a call between
  Queues. A Worker that holds a Queue's stub and calls it is answered as if the
  method did not exist.

### Upgrading: what a value may carry

The next release (placeholder: the version that ships this note) enforces these
rules inside each node. A script that stored a `CryptoKey` or a `FormData` (it
came back as an empty object) or sent one in a Queue message of content type
`v8` now gets a `DataCloneError`. An object with a `__celld$` key that was
refused in the previous release is data now.

A node reads what an older node wrote, and an older node reads what this one
writes. Three things differ while both exist, and after:

- A message or a row from an older version has no list of markers, so a key of
  their shape in it is read as before: it can revive a stub that its sender did
  not put in. For calls between nodes this ends with the last older node.
- For a row it ends when the row is written again. A script that stored a stub
  beside data it did not check should write such rows again after the upgrade.
- An older node stops before the list and reads every message and row in the old
  way. It reads a row that stores `Headers`, a `Blob`, a `Request` or a
  `Response` as a plain object with the keys of the marker, so finish the
  upgrade of a fleet before a script depends on those rows.

## A serving process is not dumpable

A node holds the credentials of its deployment in its environment (the bucket's
keys, the operator token, the variables of the Workers), and a host that runs
other work under the same user, such as a build, can read them from
`/proc/<pid>/environ`, `mem` and `maps` of any process of that user that the
kernel calls dumpable.

A node (`celld` with no command) and the `celld dev` supervisor therefore call
`prctl(PR_SET_DUMPABLE, 0)` as the first thing they do. The kernel then:

- refuses `/proc/<pid>/environ`, `mem`, `maps`, `smaps`, `io`, `fd`, `cwd` and
  `exe` to every process without `CAP_SYS_PTRACE`, so `lsof` and a metrics agent
  that runs as the same user see less of the node;
- refuses `ptrace` from a process of the same user, so `gdb -p`, `strace -p` and
  `perf record -p` cannot attach to the node;
- writes no core dump when the node crashes, so `coredumpctl` and a crash
  reporter find nothing of it.

Root on the host, and a process that holds `CAP_SYS_PTRACE`, keep all of it.
Root inside a container does not hold that capability by default, so
`docker exec` needs `--privileged` or the container `--cap-add SYS_PTRACE`.

The flag does not protect a node in a rootless container (rootless Podman or
Docker) from its host user. That user created the container's user namespace and
holds every capability over it, so any process of the user on the host still reads
the node's environment. Run the builds of tenants under another user there.

The commands an operator runs (`celld deploy`, `d1`, `kv`, `r2` and the rest) stay dumpable.

To debug a node, or to keep its core dumps, start it with
`CELLD_ALLOW_CORE_DUMPS=1`: the node then stays dumpable, and the rest of this
section does not apply to it. The e2e suite starts every node it runs this way.

The flag holds from the first instruction of `main`, not from `execve`: between
the two the process is still dumpable, and so is a node that `celld dev`
respawns, or the node that re-executes itself to take rotated credentials,
until it reaches `main` again. A launcher that sets the flag before the image
runs closes the window; celld does not ship one.

A child of the node is dumpable again after its own `execve`, and it inherits the
environment. The processes celld starts that need none of the node's variables
(esbuild when a node builds or scans a bundle, and `hostname`) start with an
emptied environment that holds `PATH`, `HOME`, `TMPDIR`, `NODE_PATH` and
`ESBUILD_BINARY_PATH`. `docker` and
`podman`, which read their own settings from the environment, are not among
them.

### Upgrading: dumpable

The next release (placeholder: the version that ships this note) makes a node
non-dumpable by default. A node run under a crash reporter, a profiler that
attaches by pid, or an interactive debugger needs `CELLD_ALLOW_CORE_DUMPS=1`.
Nothing crosses nodes, so a rolling upgrade has no mixed-version window.
