# Testing

celld makes three promises:

- An acknowledged write is durable.
- A cell has one writer at a time.
- Code written for Cloudflare Workers and Durable Objects operates the same on
  celld.

We test the API contract by differential execution against workerd, the
coordination protocol by model checking and deterministic simulation, and the
full system by fault injection on live fleets.

## What runs today

Not every method below has its assets in this repository yet. These run on
every pull request:

- **End-to-end tests** (`crates/celld/tests/e2e/`): fixture Workers served by
  the real `celld dev` binary. They cover Durable Object storage, SQL, alarms,
  input gates and ids, plus regressions for alarms, isolate sharing and facets.
  A WebCrypto test checks sign, verify, encrypt, decrypt, digest, derive and
  key generation for each implemented algorithm, against outputs and keys
  from Node's WebCrypto (`tests/fixtures/webcrypto/gen-vectors.mjs`), and
  JWK, PKCS#8 and SPKI round trips for generated keys. A `node:crypto` test
  runs the same deterministic code under Node and celld and compares the
  answers (`tests/fixtures/node-crypto/gen-reference.mjs`).
- **Hyperdrive tests** (`crates/celld/tests/e2e/hyperdrive.rs`): a Worker reads
  its binding and dials a local TCP server through it, under the public egress
  policy. One more test runs the `postgres` driver, unchanged, against a real
  database. It runs when `CELLD_TEST_POSTGRES_URL` names a database that the
  test may create a table in, and `CELLD_TEST_POSTGRES_DRIVER` names a
  directory whose `node_modules` holds `postgres@3.4.5`, and it needs esbuild
  (`CELLD_ESBUILD`). Otherwise it skips. For example, start
  `docker run -d -p 127.0.0.1:55432:5432 -e POSTGRES_USER=app -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=shop postgres:16-alpine`
  and use `postgres://app:pw@127.0.0.1:55432/shop`.
- **Container tests** (`crates/celld/tests/e2e/`): fixture Workers with a
  `containers` class run against a fake container engine
  (`tests/e2e/fake_engine.rs`), which speaks the part of the Docker Engine API
  that celld uses over a unix socket and runs `exec()` processes in memory. It
  models container ids and the reuse of a name, as a daemon does: a request
  for the id of a removed container finds nothing even when a newer container
  holds its name, so a test can tell a call that reached the wrong run.
  They need no daemon, no image and no privileged fence container, and they
  cover the `ctx.container` surface and the engine calls behind it, not the
  kernel boundary. The unit tests of `container.rs` run the node's engine
  against the same fake in process, with the engine's call limits cut to a few
  hundred milliseconds, to cover a create that the engine does not answer in
  time and the removals the node retries.
- **Unit tests** in the crates, such as the input gate's admission decisions in
  `celld-logic` and the known-answer tests of node-to-node authentication.
- **The object-store contract** (`crates/celld/tests/store_contract.rs`)
  against a local RustFS; see [below](#object-store-contract).
- **Format, clippy and multi-platform builds.**

The nightly workflow adds end-to-end [benchmarks](benchmarks.md).

The sections below describe the full method. Each one says whether its assets
are present. The [test baseline](test-baseline.md) lists the internal test
hooks that were removed because the files they included are missing, and the
ticket that owns each one.

## Conformance: two runtimes, one output

*Status: a first slice of the differential harness runs nightly; see [Conformance harness](conformance.md). The rest is
tracked in [#5](https://github.com/anolilab/celld/issues/5), and the
Web Platform Tests and workerd API tests in [#6](https://github.com/anolilab/celld/issues/6). The end-to-end contract tests
check documented behavior, not workerd's output.*

We run the same Workers and Durable Objects programs on workerd, Cloudflare's
production runtime, and on celld, and the outputs must match. workerd supplies
the reference output, so the expected behavior does not depend on celld.

Each new API adds fixtures to the corpus. We also port the workerd Durable
Objects contract tests, its web-platform globals tests, and the upstream Web
Platform Tests. Before a release, we replay storage, SQL, alarm, stream,
WebSocket, and lifecycle scenarios through the full `celld` binary in each
deployment mode.

## Specification: exhaustive at small size

*Status: no TLA+ specification is in this repository. A clean-room
specification is tracked in [#4](https://github.com/anolilab/celld/issues/4).
In the meantime `crates/logic` holds an exhaustive explorer that runs in
`cargo test`; see [the explorer](#the-explorer-in-the-repository) below.*

The coordination protocol is specified in TLA+. Heyang Zhou wrote the
specifications against celld v0.1.0. His model checking found four bugs and a
split-brain that lost an acknowledged write. All are fixed. None had surfaced
in our own review or testing.

At a small configuration, the checker visits every reachable state. The model
grants a linearizable object store and perfect shared clocks, so a violation
needs no clock skew or storage anomaly. The invariants are one writer for each
epoch and no lost acknowledged write. The checker also verifies that the epoch
in the key stops a stale owner's late writes from losing an acknowledged write.

Each configuration pins an expected verdict, and most verdicts are failures:
each models a past protocol bug or a deliberately broken checker, and must
produce its counterexample.

A redesign of the write-acknowledgment fence was checked before it was built.
The check found an eight-state counterexample against the old version: a
dormant cell resumes at its old epoch while its release is in flight,
acknowledges a write, and the following takeover restores without it. The fix
shipped, and the counterexample stays as a pinned failure.

The checker also removed code. celld once sealed a cell's durable history at
restore. The verdicts showed that the seal only prevented the return of an
unacknowledged write, which celld does not promise, and that it could turn a
recoverable ordering error into permanent data loss.

We update the specifications by hand with protocol changes. They do not run in
continuous integration. A separate record tracks what the model does not yet
describe, including guarantees weaker than the code's.

### The explorer in the repository

`explorer.rs`, `ownership_model.rs` and their tests in `crates/logic` visit
every interleaving of a small configuration of today's ownership protocol. Each
node is the real decision core, fed through `on_event`. The model supplies only
the effects: a store with create-only and token-guarded writes, an error that
does not say whether a write applied, a write that lands after its writer
crashed, node-log sessions, lease expiry, record loss, a drain and a preserved
restart. A node that is paused is a node whose steps are not chosen.

It checks that no epoch has two writers, that no acknowledged write is lost,
that a stale owner never acknowledges, and that a lost record is not answered
as a new cell. Each run prints its state count, its depth, the bound it hit and
its time. The pass runs are exhaustive and fit a debug build. Shell-side
mutants, each removing one rule, must each break an invariant that their
control keeps, so a pass cannot come from a checker that cannot fail.

The model finds no violation in this design. The marker closes one window: a
first claim that read the record as absent and lands after the record was lost is
refused by the marker and does not activate. The shell refuses an absent record
when the bucket holds the marker or rows. `lazy_birth_model.rs` explores a proposed change to how a cell is born: the
node that minted an id grants the first epoch without writing an ownership
record, and the grant is sealed into its session record. It is an abstract
protocol model, because the decision core knows nothing of tagged ids, and its
rules are pure functions of a `Design` value of knobs in `lazy_birth.rs`. Two
earlier revisions of the design are knob sets, and each failure recorded
against them is found as a counterexample and printed. Each mutant flips one
knob and runs beside a control in the same configuration; the survivors and
the reason for each are listed at the top of `lazy_birth_tests.rs`. The
runtime does not contain this design.

A longer configuration runs with
`CELLD_EXPLORE=large cargo test -p celld-logic --lib explore_large -- --ignored
--nocapture`. What each model leaves out is listed at the top of its file.

## Simulation: the protocol under adversarial schedules

*Status: the simulator is not in this repository. `celld-logic` is still a
pure decision core; the simulation harness is tracked in [#3](https://github.com/anolilab/celld/issues/3).*

The dangerous bugs are in coordination: a crash during an ownership handoff, a
lease renewal that races a takeover, an alarm against a partially restored
cell. These windows are too narrow and too rare to wait for.

The coordination protocol is therefore a
[pure decision core](https://github.com/anolilab/celld/tree/main/crates/logic)
with no I/O. The clock, the randomness, and the object store are interfaces
that a simulator drives. The simulated store injects latency, compare-and-swap
races, and lost responses. The clocks drift, and a node can crash at each
await point. Scripted adversaries play the cells, such as a handler that never
returns or a write stream that stops halfway. V8 is not deterministic, so it
stays out of the simulation.

A seeded scheduler drives each run, so a failure reproduces exactly. We check
safety (two writers in one epoch, a lost acknowledged write, an expired lease
that returns) and liveness (each armed alarm fires, ownership settles on one
node after a crash). A property must survive tens of thousands of seeds, and
the core protocols have run through millions of schedules. Deliberately broken
protocol variants verify that the checkers detect the faults.

## Live fleets: what simulation cannot see

*Status: the fleet lab and its archived runs are not in this repository. A
fleet chaos lab is tracked in [#9](https://github.com/anolilab/celld/issues/9), and object-store fault injection in [#7](https://github.com/anolilab/celld/issues/7).*

Simulation cannot see real S3 tail latency, real kernel and filesystem
behavior, or V8 under memory pressure. A permanent fleet lab runs standard VMs
from standard providers against a real bucket. Workloads rotate: chat rooms
with many WebSocket connections, working sets that shift across tens of
thousands of checksummed cells, deployment cutovers under load, and nodes
filled to the memory limit. The lab qualifies each release. We archive each
run's configuration, verification sweeps, node journals, kernel logs, and
phase timings, including failed runs.

Faults land between verification passes. A pass fetches each cell through
different nodes and compares the status, the body, and the full message
ledger. A cell can be briefly unavailable while ownership moves, but its
committed state must stay complete and a live node must serve it again.

The scenarios:

- `SIGKILL` a node mid-write-stream and delete its local database, so recovery
  comes only from the bucket. Every acknowledged write returns, because the
  output gate held each response until the write was durable.
- Freeze an owner, write to its cells through other nodes, and unfreeze it.
  The node sees that its lease moved and refuses to serve the old state. Each
  write lands exactly once.
- Cut a node off from the bucket. It fences itself.
- Throttle the bucket to 429 on every request. The engine slows to the store's
  rate and does not amplify the throttle.
- Stop a full host at the provider level mid-workload. Its cells move to other
  nodes, and the returning host rejoins with no duplicate residency.

Across every run of every scenario, the verification sweeps show zero body
faults, zero status faults, and zero lost messages.

## A few numbers we trust

*Status: these figures come from fleet runs whose data is not in this
repository. The benchmark harness with a workerd baseline and published raw
data is tracked in [#10](https://github.com/anolilab/celld/issues/10).*

- **The epoch fence holds under contention.** Five hundred concurrent
  claimants made 5,500 attempts on the same cells: one writer for each epoch,
  zero violations.
- **A warm resident request is local.** A request to a resident cell does zero
  bucket operations and returns in p50 ~1.1 ms and p99 ~7 ms (a fixed-host
  measurement). Only a cold activation touches object storage.
- **A durable write waits for a durability proof.** A single node proves each
  write through the bucket, so one storage round trip is the minimum. A fleet
  of two or more nodes can instead prove a write when each follower holds it
  on disk. A lab fleet measured about 600 ms for a bucket proof and about 25 ms
  for a fleet proof. The bucket upload races every fleet proof, so a slow
  follower cannot make a write slower than a bucket proof. Concurrent writes
  to one cell share one upload.
- **A restore is normal work.** Placement treats the restore of an inactive
  cell as ordinary work. The measured restore times come from the retired
  external replicator, so this page gives no number until a fleet run measures
  `celld-ltx`.
- **Ten small nodes held real scale.** Ten nodes, each with 4 vCPU and 8 GB,
  held 10,000 resident cells and 20,000 concurrent WebSocket connections. With
  two of the ten nodes stopped, every cell was available again on another node
  in ~11 s at the tail (with reserve headroom).

The nightly workflow also measures throughput and latency of the real binary
over HTTP. It reports the numbers and never gates on them; see
[Benchmarks](benchmarks.md).

## Object-store contract

celld fences cell ownership with conditional writes, so it is only safe on a
store whose conditional writes behave as compare-and-swap. The contract suite
checks that against a real bucket:

- a create-only put applies once, and a second one is a clean rejection;
- an update applies only with the current token, and a stale token is a clean
  rejection that leaves the object unchanged;
- of 16 writers racing one create, or one update on the same token, exactly
  one applies and the rest are clean rejections, never errors;
- a listing shows every completed put and drops a completed delete.

Conditional deletes are not checked, because celld does not issue them.

Run it against any bucket celld can open:

```sh
CELLD_STORE_CONTRACT_BUCKET=s3://my-bucket/some-prefix \
AWS_ENDPOINT_URL=https://… AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=… \
cargo test -p celld --test store_contract
```

Without `CELLD_STORE_CONTRACT_BUCKET` the tests pass after saying they were
skipped. Each test writes under its own prefix and deletes what it wrote.

| Store | Version | Result | Where |
| --- | --- | --- | --- |
| RustFS | `1.0.5` | pass | every pull request and nightly |
| SeaweedFS | `3.97` | **fail**: racing creates and racing updates each let several writers apply (4 to 16 of 16 in repeated runs); everything else passes | nightly |
| MinIO | | not tested: no pullable image | |

SeaweedFS does not serialize conditional writes, so celld must not run its
ownership records on it. The startup probe also races eight writers on one
create and eight on one update, and refuses a store that lets more than one of
either apply, so a node does not start on it. The probe is small (16 extra
conditional writes per boot), so a store that lets a second writer through only
rarely can still pass; this suite is the full proof. When the store throttles
a racer, the probe reads the object back once and refuses the store if a
throttled racer had applied anyway. MinIO could not be tested
because neither Docker Hub nor quay.io served a MinIO tag on 2026-11-13.
Start a store locally with
`crates/celld/tests/stores/run.sh rustfs|seaweedfs`, which brings the store up
with Docker Compose, creates the bucket and runs the suite. The nightly job
runs the same script and writes each store's line to its job summary, from
which this table is updated.

### Store faults

The same test binary also runs the bucket client through a proxy that injects
store failures into its requests, and checks the result with a direct client.
It needs a plain-HTTP endpoint in `AWS_ENDPOINT_URL`, so CI runs it against
RustFS. It pins these outcomes:

| Fault on the request | Conditional write | Plain write |
| --- | --- | --- |
| 503 once | error, not retried, reported as possibly committed | retried, applies |
| connection reset before the store | error, not retried, reported as possibly committed | |
| store applies, response lost | error reported as possibly committed; the object is there | |
| 429 | error, never a clean rejection | |
| 429 on every request | | error after one attempt and two retries |
| 403 | error reported as not committed | |
| no answer | error within the 15 s request bound | |
| 409 on an update | clean rejection, the same as a lost race | |

A 409 on an update means other conditional writes were in flight, not that
another writer won. A rejected node-lease renewal is read back before the node
decides anything, but other callers of conditional writes take a rejection as
final. That is tracked in [#36](https://github.com/anolilab/celld/issues/36).

The fleet-level outage scenarios are tracked in
[#7](https://github.com/anolilab/celld/issues/7).

## Known failure edges

A fleet at its resident limit has no space for a lost node's cells, so losing
multiple nodes degrades service. We test recovery with and without reserve
capacity to measure this limit.

Report a schedule that breaks a guarantee, an untested fault, or a measurement
that you cannot reproduce in the
[issue tracker](https://github.com/anolilab/celld/issues).

The e2e harness starts every node with `CELLD_ALLOW_CORE_DUMPS=1`, so a node that
crashes during a test leaves a core dump for `coredumpctl` and a debugger can
attach to it. A test of the default passes `0`.
