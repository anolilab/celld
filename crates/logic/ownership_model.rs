//! The ownership protocol with the claim marker, explored exhaustively.
//!
//! This model describes the protocol of the code: a first claim writes the
//! record, then the marker `cells/<cell>/ltx/claim.json` with the same nonce, and
//! the cell acts only after the marker. The shell implements it (the writer, the
//! checks, the three answers of the listing, the two record fields), and takes the
//! decisions of `claim_marker` that this model takes. The claims of a session's
//! ids, whose trace is its chunk, are in `lazy_birth_model`.
//!
//! Each node is the real decision core: a [`State`] fed through [`on_event`]
//! with no change to what it decides. This module models only the effects the
//! core asks for, against one shared store of objects:
//!
//! - `cells/<cell>/own.json`, created only when absent and replaced only on a
//!   token, with a token that is either new for every write or a hash of the
//!   body (the two kinds the bucket contract allows). The record carries the two
//!   fields of the marker: `claim`, the nonce of a first claim whose marker it
//!   does not confirm yet, and `marked`, which says that permanent proof exists;
//! - the marker `claim.json`, created only when absent, never changed and never
//!   deleted;
//! - the node-lease record of each node, with its log state;
//! - the per-cell epoch prefixes that hold the rows a cell wrote;
//! - one node-log session per process, whose rows stand for the writes that a
//!   fleet proof acknowledged and the bucket does not hold yet.
//!
//! A conditional write is two steps: it lands in the store at some moment, and
//! its answer reaches the writer at some later moment, or never. A write whose
//! answer was an error stays in flight and can still land, after its writer
//! crashed, after its cell moved on, or after its epoch was taken. This holds
//! for the record and for the marker, which are separate writes. A node that is
//! paused is a node whose steps are not chosen; every other step may run while
//! it waits.
//!
//! The decisions about the marker are the ones of `claim_marker`, which the
//! shell uses: what a record needs before a claim over it, and what the marker
//! said. The model adds the order of the writes, the checks' places (the read
//! that settles a claim, and the claim over another node's record), the
//! backfill of a marker for a record that names neither field, and the hold that
//! a refusal sets.
//!
//! # Invariants
//!
//! | name | meaning |
//! | --- | --- |
//! | `epoch_two_claims` | two different writers hold one epoch of a cell |
//! | `epoch_prefix_two_writers` | one epoch prefix holds rows of two writers |
//! | `stale_ack` | a write is acknowledged at an epoch below the record's |
//! | `lost_ack` | a restore misses a write acknowledged at a lower epoch |
//! | `new_over_data` | a first claim activates over rows its claimer could see |
//! | `stalled_create_over_lost_record` | a first claim activates over a cell that an earlier claim activated: its claimer read the record as absent before the record existed (a stalled claim) or after the loss while nothing marked the cell. Judged when the cell becomes active, not when its record lands: a late record that the marker refuses never activates |
//! | `refused_without_loss` | a claim is refused, by the marker or by a record that is absent next to a trace, although no record was lost. It catches the wrong order of the two writes |
//! | `marked_without_proof` | a record says that permanent proof exists and the marker does not |
//! | `record_without_trace` | a record that this build wrote names neither field |
//! | `core_panic` | the decision core refused an event it was sent |
//!
//! A record that names neither field, which only a node of an older binary
//! writes, is as exposed as it was: after the loss of such a record the two
//! invariants about a first claim are not judged, because the design promises
//! nothing against a claim that stalled across it. A later read still finds the
//! rows, and refuses. The next claim by a node of this build backfills its marker. The same
//! holds for a first claim that a node of an older binary activates, which does
//! not know the marker: its stalled create-only write lands over a lost record
//! and nothing stops it. Both are the exposure of a fleet that still runs an older
//! binary, and they end when the last such node does.
//!
//! # What the model leaves out
//!
//! These are the model's gaps, which a reader must know before it trusts a
//! pass:
//!
//! - One cell, or two. The core's cross-cell policies (admission, shedding,
//!   placement on a peer) are configured away, so the model asks nothing about
//!   them.
//! - A node's lease is a record in the store whose liveness is a small integer
//!   era. A node does not fence itself at its expiry: the model lets a node
//!   act past its lease, which is stricter than the product, where a read
//!   answer rests on the lease clock.
//! - Recovery of a dead owner's log, and the start of a process, are single
//!   steps. They are idempotent in the product, and A-set's seal is modelled
//!   step by step where its design needs that.
//! - The rows of a cell are a set of write ids, with no order and no content.
//! - A forwarded request is not delivered: a request that routes to another
//!   node ends there.
//! - Alarms, websockets and the capacity lookup are not driven.
//! - A runtime start fails only as a budgeted fault of the first starts of the
//!   run, which fall on a fresh or restored file and never on a swap. The file
//!   is marked as one that did not open, and the stop that follows removes it
//!   in one step. The invariants are that no process parks the cell with its
//!   database open, and that nothing uploads a file that did not open. A start
//!   that fails after rows were written at its epoch, and a file left by a
//!   crashed predecessor, are not explored.
//! - A preserved restart runs through the core's lease start and its local
//!   resume, but the predecessor's quiesce is one step, taken only when every
//!   row its log holds is already in the bucket.
//! - A recovery that fails and is retried, a follower that errs, and a
//!   partial tail are not modelled: a fleet proof either completes or the
//!   session is sealed.
//! - A write that the store applies twice is outside the model, as it is
//!   outside the protocol.
//! - A read of the record, the read of the marker with the write that finishes
//!   it, and the backfill are each one step. Only the claim's own two writes
//!   are steps with a landing and an answer of their own. A finishing write that
//!   errs is not modelled.
//! - A refusal's hold of ten seconds lasts for the life of the process: the
//!   model has no clock for it, and nothing a later read could see differently
//!   is reachable inside it.
//! - A record or a marker lost together with the other, a marker lost alone, a
//!   lifecycle rule and a partial copy are outside it: `losses` loses the record
//!   only, the case the marker is for.
//! - The session chunk, the birth-form record and the guard that reads it have
//!   their own model (`lazy_birth_model`), which carries the marker for the takers
//!   that claim on the standard path. The claims whose trace is the chunk write no
//!   marker, and are not driven here.

use crate::claim_marker::{self as marker, Confirm, MarkerRead, Marks, Need};
use crate::explorer::{Model, Step, Violation};
use crate::*;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

/// The kind of token the store hands out for a conditional write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TokenKind {
    /// A new token for every write, as an ETag of S3 or a generation of GCS.
    PerWrite,
    /// A hash of the body: two writes of the same bytes share a token.
    BodyHash,
}

/// How a write is made durable before it is acknowledged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Durability {
    Fleet,
    Bucket,
    /// Either, chosen by the schedule: a degraded ensemble falls back.
    Mixed,
}

/// A change to the shell side of the protocol. Each one removes a rule that
/// the guarantees depend on, and each must make an invariant fail: a model
/// that passes with one of them present cannot see what it claims to check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ShellMutant {
    None,
    /// The ownership read after a bucket proof is skipped.
    SkipVerifyOwnership,
    /// A takeover claims without recovering the dead owner's log.
    SkipLogRecovery,
    /// An absent record next to data is answered as a new cell.
    AbsentIsNew,
    /// The compare-and-swap ignores its guard.
    IgnoreGuard,
    /// A sealed log still gives fleet proofs.
    SealedLogStillProves,
    /// An eviction releases the record without making its rows durable.
    ReleaseWithoutFlush,
    /// The marker is written before the record.
    MarkerFirst,
    /// The record and the marker are sent together, and the claim waits for both.
    MarkerWithRecord,
    /// The cell activates once its record applied, before the marker did.
    ActivateBeforeMarker,
    /// A claim over another node's record does not read the marker, and writes
    /// `marked: true`.
    SkipCheckAtTakeover,
    /// The read that settles a claim, over a record that names the reader,
    /// does not read the marker.
    SkipCheckAtSettle,
    /// A release writes `marked: true` whatever the record said.
    ReleasePromotes,
    /// A claim writes neither the marker nor its nonce: the protocol without it.
    NoMarker,
    /// The marker is looked for and not compared.
    MarkerNotCompared,
    /// A claim over a record that names neither field does not write the marker.
    SkipBackfill,
    /// A node of an older binary does not refuse a missing record next to the
    /// marker, which real older code does: its listing finds the key.
    LegacyIgnoresMarker,
    /// The stop of a failed start proves the file that did not open, as a
    /// cleanup does, instead of removing it.
    FailedStartUploads,
    /// The stop of a failed start leaves its database open.
    FailedStartLeavesOpen,
    /// A refused capture does not fail the proofs of the cell: it goes on
    /// proving, and uploads, from a log that no longer continues what was
    /// captured.
    ProveAfterRefusal,
    /// The capture refused inside the stop of an eviction is not reported to
    /// the core: the stop only gives up.
    StopRefusalNotReported,
    /// A capture that could not read the frame of a write still proves it: the
    /// proof is given, and the row is not in what the capture uploaded.
    AckUnreadRow,
    /// A stop that is retried after the replicator took the handles at the
    /// drain deadline finds no stream, takes that for a stop that ended, and
    /// releases the record without a proof.
    StopAfterDeadlineReleases,
}

#[derive(Clone, Debug)]
pub(crate) struct ModelConfig {
    pub nodes: usize,
    pub requests: u8,
    pub writes: u8,
    pub crashes: u8,
    pub advances: u8,
    pub ambiguous: u8,
    pub losses: u8,
    pub evicts: u8,
    pub drains: u8,
    pub preserved: u8,
    pub flushes: u8,
    /// How many runtime starts fail, the first ones of the run: the file will
    /// not open. A failed start stops the runtime and removes the file without
    /// a capture.
    pub start_failures: u8,
    /// How many times a capture of the resident cell is refused because its
    /// log no longer continues the captured position. The shell then fails
    /// every later proof of that runtime, and the core stops the cell.
    pub refusals: u8,
    /// A refusal lands inside the stop of an eviction, and the host gives up on
    /// that stop with the database still open.
    pub refuse_in_stop: bool,
    /// How many times the frame of a row that was committed and not yet proven
    /// is damaged, so that no capture can read it.
    pub damages: u8,
    /// The report of that refusal reaches the core after the stop's failure.
    pub report_late: bool,
    /// The drain may reach its deadline, where the replicator shuts down and
    /// takes the handles it still holds, whatever they have proven.
    pub deadline: bool,
    /// An eviction's gate proves by the fleet alone, and its stop uploads the
    /// rows to the bucket before it ends.
    pub upload_at_stop: bool,
    /// Nodes may renew their leases, and a renewal that finds its lease
    /// fenced ends the process.
    pub renew: bool,
    pub token: TokenKind,
    pub durability: Durability,
    pub mutant: ShellMutant,
    /// A node of an older binary: it writes no marker and no field, and drops
    /// the fields of a record it replaces. A preserved restart replaces it by
    /// this build.
    pub legacy: Option<usize>,
}

impl ModelConfig {
    /// The configuration a pass run uses in CI.
    pub(crate) fn small() -> Self {
        Self {
            nodes: 2,
            requests: 3,
            writes: 2,
            crashes: 1,
            advances: 1,
            ambiguous: 1,
            losses: 0,
            evicts: 1,
            drains: 0,
            preserved: 0,
            flushes: 0,
            start_failures: 0,
            refusals: 0,
            refuse_in_stop: false,
            damages: 0,
            report_late: false,
            deadline: false,
            upload_at_stop: false,
            renew: false,
            token: TokenKind::PerWrite,
            durability: Durability::Mixed,
            mutant: ShellMutant::None,
            legacy: None,
        }
    }
}

type Node = usize;
type WriteId = u8;
type Nonce = u16;

fn nonce_text(nonce: Nonce) -> String {
    format!("n{nonce}")
}

fn marks_of(record: &Record) -> Marks {
    Marks {
        claim: record.claim.map(nonce_text),
        marked: record.marked,
    }
}

/// A first claim that activates over a cell that an earlier claim activated.
/// The design holds it, and the model's results are checked against that.
pub(crate) const STALLED_CREATE: &str = "stalled_create_over_lost_record";

const CELL: &str = "c";
const BASE_MS: u64 = 1_000_000;
const ERA_MS: u64 = 31_000;
const TTL_ERAS: u8 = 1;

fn name(node: Node) -> String {
    format!("n{node}")
}

fn node_of(name: &str) -> Node {
    name[1..].parse().expect("node name")
}

fn era_ms(era: u8) -> u64 {
    BASE_MS + u64::from(era) * ERA_MS
}

/// The writer of an epoch: a node and the lineage of its processes. A
/// successor of a preserved restart keeps the lineage.
type Writer = (Node, u8);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Record {
    node: Option<Node>,
    epoch: Epoch,
    token: u16,
    /// The nonce of a first claim whose marker the record does not confirm.
    claim: Option<Nonce>,
    /// Permanent proof of the claim exists.
    marked: bool,
    /// Not a field of the record: the first claim that wrote it landed over a
    /// cell that an earlier claim had activated (the record was lost, or the
    /// claim stalled across it).
    gap: bool,
    /// Not a field either: a node of an older binary wrote it.
    legacy: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LogSt {
    /// No session of this lease opened a log: nothing was acknowledged past
    /// the bucket.
    None,
    Open,
    Sealed,
}

#[derive(Clone, Debug)]
struct Lease {
    generation: u8,
    /// The lease is live while the era is below this one.
    expires: u8,
    log: LogSt,
}

#[derive(Clone, Debug, Default)]
struct Session {
    /// Rows a fleet proof acknowledged: (epoch, write).
    rows: BTreeSet<(Epoch, WriteId)>,
}

#[derive(Clone, Debug)]
struct Store {
    owner: Option<Record>,
    /// `cells/<cell>/ltx/claim.json`: the nonce it holds.
    marker: Option<Nonce>,
    next_token: u16,
    leases: Vec<Lease>,
    /// The rows under each epoch prefix, with the writer of each prefix.
    bucket: BTreeMap<Epoch, BTreeSet<WriteId>>,
    prefix_writers: BTreeMap<Epoch, BTreeSet<Writer>>,
    /// Node-log sessions by (node, generation).
    sessions: BTreeMap<(Node, u8), Session>,
}

/// The write of a record that claims the cell.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ClaimWrite {
    guard: CasGuard,
    epoch: Epoch,
    takeover: bool,
    /// What the body carries.
    claim: Option<Nonce>,
    marked: bool,
    legacy: bool,
}

/// How a first claim sequences its two writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flow {
    /// A write that has no marker step of its own.
    Alone,
    /// The record first, the marker after it, and the cell acts after both.
    RecordFirst,
    /// The marker first (a mutant).
    MarkerFirst,
    /// Both together (a mutant), and the claim waits for both.
    Together,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum WriteKind {
    Claim {
        write: ClaimWrite,
        flow: Flow,
    },
    /// The create-only write of the marker. In a marker-first claim it carries
    /// the record write that follows it.
    Marker {
        nonce: Nonce,
        flow: Flow,
        then: Option<ClaimWrite>,
    },
    Release {
        epoch: Epoch,
        /// A node of an older binary writes neither field.
        legacy: bool,
    },
}

/// A conditional write in flight, by node, generation, operation and part:
/// the record or release is part 0, the marker part 1.
type Wid = (Node, u8, OpId, u8);

/// A conditional write in flight.
#[derive(Clone, Debug)]
struct Wr {
    node: Node,
    generation: u8,
    lineage: u8,
    op: OpId,
    part: u8,
    kind: WriteKind,
    /// Set when the store applied or rejected it. A marker that holds another
    /// nonce reads as rejected.
    landed: Option<CasOutcome>,
    /// The record this write landed is over a gap.
    gap: bool,
    /// The writer has been given an answer, so only a landing is left.
    answered: bool,
}

/// One answer of a claim whose two writes were sent together.
#[derive(Clone, Debug)]
enum Join {
    Waiting {
        part: u8,
        outcome: CasOutcome,
        gap: bool,
    },
    /// The claim was answered with an error: the other answer is dropped.
    Abandoned,
}

#[derive(Clone, Debug)]
struct Local {
    epoch: Epoch,
    rows: BTreeSet<WriteId>,
    unproven: BTreeSet<WriteId>,
    /// A restore or a resume opened the database, and no stop has closed it.
    /// Nothing but a stop closes it, and a cell that is not running holds none
    /// open.
    open: bool,
    /// The runtime failed to start on this file, which is how a damaged file
    /// shows itself: nothing may certify it, so an upload of it is a defect.
    unopened: bool,
    /// A capture of this runtime was refused: its log does not continue the
    /// captured position, so no proof of it may succeed and nothing may be
    /// uploaded from it.
    refused: bool,
    /// Rows whose frame no capture can read. A proof that covers one has read
    /// nothing of it.
    damaged: BTreeSet<WriteId>,
}

#[derive(Clone, Debug)]
struct Req {
    active: bool,
    released: bool,
    write: Option<WriteId>,
    wrote_epoch: Epoch,
}

/// What this process read of the record it last read, as the claim that follows
/// needs it: the record's token, its two fields, and whether the read already
/// confirmed the marker.
#[derive(Clone, Debug)]
struct Seen {
    token: u16,
    marks: Marks,
    confirmed: bool,
}

#[derive(Clone, Debug)]
struct Proc {
    state: State,
    /// A node of an older binary.
    legacy: bool,
    /// This process refused the cell, and holds the refusal.
    held: bool,
    seen: Option<Seen>,
    /// The store held rows of the cell when the first claim was asked for.
    claim_saw_rows: bool,
    /// The record of the first claim landed over a cell that an earlier claim
    /// had activated: the record was lost, or this claim stalled across it.
    claim_over_gap: bool,
    /// The marker was there when the first claim was asked for.
    claim_saw_marker: bool,
    generation: u8,
    lineage: u8,
    /// Effects whose answer the schedule chooses the moment of.
    pending: Vec<Effect>,
    reqs: BTreeMap<RequestId, Req>,
    next_request: RequestId,
    local: Option<Local>,
    /// The cells a preserved restart left on disk for this process.
    marker: Vec<LocalCell>,
    pred_log_sealed: bool,
    /// The replicator shut down at the drain deadline and took the handles.
    taken: bool,
}

#[derive(Clone, Debug, Default)]
struct Budget {
    requests: u8,
    writes: u8,
    crashes: u8,
    advances: u8,
    ambiguous: u8,
    losses: u8,
    evicts: u8,
    drains: u8,
    preserved: u8,
    flushes: u8,
    start_failures: u8,
    refusals: u8,
    damages: u8,
}

#[derive(Clone, Debug, Default)]
struct Ghost {
    next_write: WriteId,
    /// The writer of each epoch of the cell, by the claim that applied.
    claimed: BTreeMap<Epoch, Writer>,
    /// Every write that was acknowledged, with its epoch.
    acked: BTreeMap<WriteId, Epoch>,
    /// A record loss happened while data was only in a node log.
    caveat: bool,
    /// The records lost so far.
    lost: u8,
    /// The record lost named neither field and no marker stood beside it: a
    /// claim by an older binary, which the design leaves as exposed as it was.
    exposed: bool,
    next_nonce: Nonce,
    /// The writer that activated each epoch, by the claim that applied.
    activated: BTreeMap<Epoch, Writer>,
    /// The writers that activated the cell as a new one, with the epoch.
    fresh: BTreeMap<Writer, Epoch>,
    panic: Option<String>,
    violations: Vec<Violation>,
}

#[derive(Clone, Debug)]
pub(crate) struct World {
    era: u8,
    store: Store,
    procs: Vec<Option<Proc>>,
    /// The last lineage and generation used by each node, so a restart can
    /// continue the count while its node is down.
    last: Vec<(u8, u8)>,
    writes: Vec<Wr>,
    joins: BTreeMap<(Node, u8, OpId), Join>,
    budget: Budget,
    ghost: Ghost,
}

#[derive(Clone, Debug)]
pub(crate) enum Action {
    Request(Node),
    /// Prove a write durable by the fleet, by the bucket, or fail the proof.
    Prove(Node, OpId, Option<ProofSource>),
    /// Let a conditional write reach the store.
    Land(Wid),
    /// Tell the writer the outcome of a write that landed.
    AnswerReal(Wid),
    /// Tell the writer that the write failed in a way that does not say whether
    /// it applied. The write stays in flight if it has not landed.
    AnswerAmbiguous(Wid),
    Write(Node, RequestId),
    Finish(Node, RequestId),
    Evict(Node),
    /// A capture of the resident cell is refused for its log.
    Refuse(Node),
    /// The frame of a row that was committed and not proven is damaged.
    Damage(Node),
    /// The drain reaches its deadline: the replicator shuts down.
    Deadline(Node),
    Drain(Node),
    /// A planned replacement of the process that keeps its cells.
    PreservedRestart(Node),
    Crash(Node),
    Start(Node),
    Advance,
    Renew(Node),
    LoseRecord,
    Flush(Node),
}

pub(crate) struct Ownership {
    pub cfg: ModelConfig,
}

fn core_config() -> crate::Config {
    let mut config = crate::test_support::config();
    config.require_node_lease = false;
    config.max_resident = 2;
    config.max_activations = 2;
    config.operation_deadline_ms = None;
    config
}

impl Ownership {
    pub(crate) fn new(cfg: ModelConfig) -> Self {
        Self { cfg }
    }

    fn fresh_proc(&self, node: Node, generation: u8, lineage: u8, legacy: bool) -> Proc {
        Proc {
            state: State::new(name(node), core_config()),
            legacy,
            held: false,
            seen: None,
            claim_saw_rows: false,
            claim_over_gap: false,
            claim_saw_marker: false,
            generation,
            lineage,
            pending: Vec::new(),
            reqs: BTreeMap::new(),
            next_request: 1,
            local: None,
            marker: Vec::new(),
            pred_log_sealed: false,
            taken: false,
        }
    }

    fn token(
        &self,
        store: &mut Store,
        body_node: Option<Node>,
        epoch: Epoch,
        marks: (Option<Nonce>, bool),
    ) -> u16 {
        match self.cfg.token {
            TokenKind::PerWrite => {
                store.next_token += 1;
                store.next_token
            }
            // The hash covers the whole body, the two fields included.
            TokenKind::BodyHash => {
                let (claim, marked) = marks;
                let fields = claim.map_or(0, |nonce| nonce + 1) * 2 + u16::from(marked);
                1000 + (fields * 8 + body_node.map_or(0, |n| n as u16 + 1)) * 16 + epoch as u16
            }
        }
    }

    fn etag(token: u16) -> String {
        format!("t{token}")
    }

    fn parse_etag(etag: &str) -> u16 {
        etag[1..].parse().expect("etag")
    }

    fn marker_read(world: &World) -> MarkerRead {
        world.store.marker.map_or(MarkerRead::Absent, |nonce| {
            MarkerRead::Holds(nonce_text(nonce))
        })
    }

    /// A claim was refused. If nothing was lost, the refusal is wrong.
    fn refuse(world: &mut World, node: Node, why: &str, labels: &mut Vec<&'static str>) {
        if world.ghost.lost == 0 {
            world.ghost.violations.push(Violation::new(
                "refused_without_loss",
                format!(
                    "{} refused the cell, and no record was lost: {why}",
                    name(node)
                ),
            ));
        }
        world.procs[node].as_mut().expect("proc").held = true;
        labels.push("refused");
    }

    /// Compare the marker with the nonce of a record, and finish it when it is
    /// absent: the read and the create-only write are one step here. `Err`: the
    /// marker holds another nonce, and the cell is refused.
    fn check_marker(
        &self,
        world: &mut World,
        node: Node,
        nonce: &str,
        labels: &mut Vec<&'static str>,
    ) -> Result<(), ()> {
        let proven = match marker::confirm(nonce, &Self::marker_read(world)) {
            Confirm::Proven => true,
            Confirm::Finish => {
                let applied = world.store.marker.is_none();
                if applied {
                    world.store.marker = Some(nonce[1..].parse().expect("nonce"));
                    labels.push("marker_finished");
                }
                marker::finished(nonce, applied, &Self::marker_read(world)) == Confirm::Proven
            }
            Confirm::Refuse => self.cfg.mutant == ShellMutant::MarkerNotCompared,
            // Never read from a marker that exists or does not: only a rejected
            // write that left nothing behind, which this store does not do.
            Confirm::Unsettled => false,
        };
        if proven {
            Ok(())
        } else {
            labels.push("marker_refused");
            Self::refuse(world, node, "the marker holds another claim", labels);
            Err(())
        }
    }

    /// What the shell does before it sends a claim, and the claim it sends: its
    /// body, the order of its writes, the nonce of its marker. The check over
    /// another node's record is here. `Err`: the check refused the claim.
    fn plan_claim(
        &self,
        world: &mut World,
        node: Node,
        guard: &CasGuard,
        epoch: Epoch,
        takeover: bool,
        labels: &mut Vec<&'static str>,
    ) -> Result<(ClaimWrite, Flow, Option<Nonce>), ()> {
        let proc = world.procs[node].as_ref().expect("proc");
        let legacy = proc.legacy;
        let write = |claim, marked| ClaimWrite {
            guard: guard.clone(),
            epoch,
            takeover,
            claim,
            marked,
            legacy,
        };
        if legacy || self.cfg.mutant == ShellMutant::NoMarker {
            return Ok((write(None, false), Flow::Alone, None));
        }
        match guard {
            CasGuard::Absent => {
                let nonce = world.ghost.next_nonce;
                world.ghost.next_nonce += 1;
                let flow = match self.cfg.mutant {
                    ShellMutant::MarkerFirst => Flow::MarkerFirst,
                    ShellMutant::MarkerWithRecord => Flow::Together,
                    _ => Flow::RecordFirst,
                };
                Ok((write(Some(nonce), false), flow, Some(nonce)))
            }
            CasGuard::Match(etag) => {
                let seen = proc
                    .seen
                    .clone()
                    .filter(|seen| seen.token == Self::parse_etag(etag));
                let (marks, confirmed) = seen.map_or((Marks::default(), false), |seen| {
                    (seen.marks, seen.confirmed)
                });
                let written = if confirmed {
                    marker::promoted(&marks, true)
                } else {
                    match marker::need(&marks) {
                        Need::Marker(_) if self.cfg.mutant == ShellMutant::SkipCheckAtTakeover => {
                            // Without the check, the claim promotes what it
                            // did not prove.
                            Marks {
                                claim: None,
                                marked: true,
                            }
                        }
                        Need::Marker(nonce) => {
                            self.check_marker(world, node, &nonce, labels)?;
                            marker::promoted(&marks, true)
                        }
                        Need::Nothing => marker::promoted(&marks, false),
                        // A record that names neither field: this build writes
                        // the marker if it is absent, and then says so.
                        Need::Backfill if self.cfg.mutant == ShellMutant::SkipBackfill => {
                            Marks::default()
                        }
                        Need::Backfill => {
                            if world.store.marker.is_none() {
                                world.store.marker = Some(world.ghost.next_nonce);
                                world.ghost.next_nonce += 1;
                                labels.push("marker_backfilled");
                            }
                            Marks {
                                claim: None,
                                marked: true,
                            }
                        }
                    }
                };
                Ok((write(None, written.marked), Flow::Alone, None))
            }
        }
    }

    /// The activation of a cell: the moment it can serve, judged for two
    /// writers.
    fn judge_activation(world: &mut World, node: Node, epoch: Epoch, fresh: bool) {
        let writer = Self::writer_of(world, node);
        let (saw_rows, over_gap, legacy, saw_marker) = {
            let proc = world.procs[node].as_ref().expect("proc");
            (
                proc.claim_saw_rows,
                proc.claim_over_gap,
                proc.legacy,
                proc.claim_saw_marker,
            )
        };
        // A node of an older binary that read no marker is not judged: its stalled
        // create-only write cannot know of one. One that read the marker and went on
        // is: real older code refuses there.
        let judged = !legacy || saw_marker;
        if fresh {
            if saw_rows {
                world.ghost.violations.push(Violation::new(
                    "new_over_data",
                    format!("a first claim at epoch {epoch} activated over rows"),
                ));
            } else if judged
                && !world.ghost.exposed
                && (over_gap
                    || world
                        .ghost
                        .fresh
                        .iter()
                        .any(|(other, at)| *other != writer || *at != epoch))
            {
                // Two writers of a new cell. A record existed and is gone, and
                // the claimer saw no rows: it read the record before it existed
                // (a stalled claim), or after a loss that left no rows and no
                // marker. A first claim that only lost the race for the marker
                // never activates, and is not here.
                world.ghost.violations.push(Violation::new(
                    STALLED_CREATE,
                    format!(
                        "a first claim by {writer:?} activated a cell that was activated at epochs {:?} and as a new one by {:?}, with rows {:?}",
                        world.ghost.activated.keys().collect::<Vec<_>>(),
                        world.ghost.fresh,
                        world.store.bucket
                    ),
                ));
            }
            // An older binary's activation is not counted against this build's.
            if !legacy {
                world.ghost.fresh.insert(writer, epoch);
            }
        } else if over_gap && judged && !world.ghost.exposed {
            world.ghost.violations.push(Violation::new(
                STALLED_CREATE,
                format!(
                    "{writer:?} activated epoch {epoch} over a record that landed over a lost one"
                ),
            ));
        } else if let Some(other) = world
            .ghost
            .activated
            .get(&epoch)
            .copied()
            .filter(|other| *other != writer)
        {
            world.ghost.violations.push(Violation::new(
                "epoch_two_claims",
                format!("epoch {epoch} activated by {other:?} and {writer:?}"),
            ));
        }
        world.ghost.activated.insert(epoch, writer);
    }

    /// The read of the record for a claim. A record that names this node is
    /// checked here, because the core activates it without another write.
    fn read_record(
        &self,
        world: &mut World,
        node: Node,
        labels: &mut Vec<&'static str>,
    ) -> Result<Option<OwnerRecord>, Failure> {
        if world.procs[node].as_ref().expect("proc").held {
            labels.push("held_refusal");
            return Err(Failure::Definite);
        }
        let Some(record) = world.store.owner.clone() else {
            let legacy_blind = self.cfg.mutant == ShellMutant::LegacyIgnoresMarker
                && world.procs[node].as_ref().expect("proc").legacy;
            if (Self::has_data(world) || (world.store.marker.is_some() && !legacy_blind))
                && self.cfg.mutant != ShellMutant::AbsentIsNew
            {
                labels.push("record_loss_refused");
                Self::refuse(world, node, "no record next to a trace", labels);
                return Err(Failure::Definite);
            }
            return Ok(None);
        };
        let marks = marks_of(&record);
        let legacy = world.procs[node].as_ref().expect("proc").legacy;
        let mut confirmed = false;
        if !legacy && record.node == Some(node) && self.cfg.mutant != ShellMutant::SkipCheckAtSettle
        {
            if let Need::Marker(nonce) = marker::need(&marks) {
                self.check_marker(world, node, &nonce, labels)
                    .map_err(|()| Failure::Definite)?;
                confirmed = true;
            }
        }
        let proc = world.procs[node].as_mut().expect("proc");
        proc.seen = Some(Seen {
            token: record.token,
            marks,
            confirmed,
        });
        if record.node == Some(node) {
            // A cell that is activated from this record, as the claim that
            // settled is, is judged by the record's gap.
            proc.claim_over_gap = record.gap;
        }
        Ok(Some(OwnerRecord {
            node: record.node.map(name),
            epoch: record.epoch,
            by: None,
            etag: Self::etag(record.token),
        }))
    }

    // ---- driving the core ----

    /// Send an event to the node's core and interpret every effect it asks
    /// for, including the effects of the events those answers cause.
    fn send(&self, world: &mut World, node: Node, event: Event) -> Vec<&'static str> {
        let mut labels = Vec::new();
        let mut queue = vec![event];
        while let Some(event) = queue.pop() {
            let Some(proc) = world.procs[node].as_mut() else {
                return labels;
            };
            // A panic leaves the core half-updated, so the world is reported
            // and never expanded: nothing reads the state it left.
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                on_event(&mut proc.state, event.clone())
            }));
            let effects = match outcome {
                Ok(effects) => effects,
                Err(payload) => {
                    let text = payload
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_default();
                    world.ghost.panic = Some(format!("{event:?}: {text}"));
                    return labels;
                }
            };
            for effect in effects {
                self.interpret(world, node, effect, &mut queue, &mut labels);
            }
        }
        labels
    }

    fn interpret(
        &self,
        world: &mut World,
        node: Node,
        effect: Effect,
        queue: &mut Vec<Event>,
        labels: &mut Vec<&'static str>,
    ) {
        let era = world.era;
        match effect {
            Effect::Complete { request, result } => {
                let proc = world.procs[node].as_mut().expect("proc");
                match result {
                    Ok(Route::Local) => {
                        if let Some(req) = proc.reqs.get_mut(&request) {
                            req.active = true;
                        }
                        if proc.local.as_ref().is_some_and(|local| local.refused) {
                            world.ghost.violations.push(Violation::new(
                                "served_from_refused_database",
                                format!(
                                    "node {node} served a request from a database whose capture was refused"
                                ),
                            ));
                        }
                    }
                    Ok(Route::Remote { .. }) => {
                        labels.push("routed_to_owner");
                        proc.reqs.remove(&request);
                    }
                    Err(_) => {
                        labels.push("request_failed");
                        proc.reqs.remove(&request);
                    }
                }
            }
            Effect::Release {
                request, result, ..
            } => {
                if result.is_ok() {
                    self.acknowledge(world, node, request, labels);
                }
                if let Some(req) = world.procs[node]
                    .as_mut()
                    .and_then(|proc| proc.reqs.get_mut(&request))
                {
                    req.released = true;
                }
            }
            Effect::ReadOwner { .. }
            | Effect::ReadNodeLease { .. }
            | Effect::RecoverNodeLog { .. }
            | Effect::Restore { .. }
            | Effect::VerifyOwnership { .. } => {
                let event = self.read_effect(world, node, effect, labels);
                queue.push(event);
            }
            Effect::AwaitDurable { .. } => {
                world.procs[node]
                    .as_mut()
                    .expect("proc")
                    .pending
                    .push(effect);
            }
            Effect::CasOwner {
                op,
                guard,
                epoch,
                takeover,
                ..
            } => {
                let saw_rows = Self::has_data(world);
                let saw_marker = world.store.marker.is_some();
                let proc = world.procs[node].as_mut().expect("proc");
                if matches!(guard, CasGuard::Absent) {
                    proc.claim_saw_rows = saw_rows;
                    proc.claim_over_gap = false;
                    proc.claim_saw_marker = saw_marker;
                }
                let (generation, lineage) = (proc.generation, proc.lineage);
                let planned = self.plan_claim(world, node, &guard, epoch, takeover, labels);
                let Ok((write, flow, nonce)) = planned else {
                    // The check refused the claim: the answer is an error, as
                    // any failure of the claim is, and the refusal is held.
                    queue.push(Event::OwnerCasCompleted {
                        op,
                        result: Err(Failure::Ambiguous),
                    });
                    return;
                };
                let first = |kind| Wr {
                    node,
                    generation,
                    lineage,
                    op,
                    part: 0,
                    kind,
                    landed: None,
                    gap: false,
                    answered: false,
                };
                let marker_write = |flow, then| Wr {
                    part: 1,
                    ..first(WriteKind::Marker {
                        nonce: nonce.expect("a marker step has a nonce"),
                        flow,
                        then,
                    })
                };
                match flow {
                    Flow::MarkerFirst => world.writes.push(marker_write(flow, Some(write))),
                    Flow::Together => {
                        world.writes.push(first(WriteKind::Claim { write, flow }));
                        world.writes.push(marker_write(flow, None));
                    }
                    Flow::RecordFirst | Flow::Alone => {
                        world.writes.push(first(WriteKind::Claim { write, flow }));
                    }
                }
            }
            Effect::ReleaseOwner { op, epoch, .. } => {
                // A record is released only for a cell whose rows the bucket
                // holds: the stop that precedes the release is the proof.
                if let Some(local) = world.procs[node]
                    .as_ref()
                    .and_then(|proc| proc.local.as_ref())
                    .filter(|local| local.epoch == epoch)
                {
                    let held = world.store.bucket.get(&epoch);
                    if local
                        .rows
                        .iter()
                        .any(|row| !held.is_some_and(|rows| rows.contains(row)))
                    {
                        world.ghost.violations.push(Violation::new(
                            "released_without_proof",
                            format!(
                                "node {node} released epoch {epoch} with rows the bucket lacks"
                            ),
                        ));
                    }
                }
                let proc = world.procs[node].as_ref().expect("proc");
                let (generation, lineage, legacy) = (proc.generation, proc.lineage, proc.legacy);
                world.writes.push(Wr {
                    node,
                    generation,
                    lineage,
                    op,
                    part: 0,
                    kind: WriteKind::Release { epoch, legacy },
                    landed: None,
                    gap: false,
                    answered: false,
                });
            }
            Effect::StartRuntime { op, .. } => {
                let fails = world.budget.start_failures > 0;
                if fails {
                    world.budget.start_failures -= 1;
                    labels.push("start_failed");
                    if let Some(local) = world.procs[node].as_mut().and_then(|p| p.local.as_mut()) {
                        local.unopened = true;
                    }
                }
                queue.push(Event::RuntimeStarted {
                    now_mono_ms: 0,
                    op,
                    isolate: None,
                    generation: 0,
                    result: if fails {
                        Err(Failure::Definite)
                    } else {
                        Ok(())
                    },
                });
            }
            Effect::Publish { op, .. } => queue.push(Event::Published { op, result: Ok(()) }),
            Effect::StopRuntime {
                op, epoch, cause, ..
            } => {
                // The replicator shut down at the drain deadline and took the
                // handles. A stop that retries now finds no stream. It never
                // ends: the process is going, and the record stays for the
                // next owner. The old shell took the missing stream for one
                // that had stopped, and reported it.
                if world.procs[node].as_ref().is_some_and(|proc| proc.taken)
                    && !matches!(cause, StopCause::Fence)
                {
                    labels.push("stop_after_deadline");
                    if self.cfg.mutant == ShellMutant::StopAfterDeadlineReleases {
                        if let Some(local) =
                            world.procs[node].as_mut().and_then(|p| p.local.as_mut())
                        {
                            local.open = false;
                        }
                        queue.push(Event::RuntimeStopped { op });
                    }
                    return;
                }
                if self.cfg.upload_at_stop && matches!(cause, StopCause::Evict { .. }) {
                    self.upload_local(world, node, epoch);
                }
                if self.cfg.mutant == ShellMutant::FailedStartLeavesOpen
                    && matches!(cause, StopCause::StartFailed { .. })
                {
                    // The database stays open: the stop reports without
                    // closing it, and the file is not removed.
                    if let Some(local) = world.procs[node].as_mut().and_then(|p| p.local.as_mut()) {
                        local.open = true;
                    }
                    queue.push(Event::RuntimeStopped { op });
                    return;
                }
                let refused_here = self.cfg.refuse_in_stop
                    && world.budget.refusals > 0
                    && matches!(cause, StopCause::Evict { .. })
                    && world.procs[node]
                        .as_ref()
                        .and_then(|p| p.local.as_ref())
                        .is_some_and(|local| !local.refused);
                if refused_here {
                    // The capture inside the stop is refused, so the host gives
                    // up on the stop and keeps the database open.
                    world.budget.refusals -= 1;
                    labels.push("capture_refused_in_stop");
                    if let Some(local) = world.procs[node].as_mut().and_then(|p| p.local.as_mut()) {
                        local.refused = true;
                    }
                    // The queue is last in, first out: the report that is pushed
                    // last reaches the core first.
                    let report =
                        (self.cfg.mutant != ShellMutant::StopRefusalNotReported).then(|| {
                            Event::CaptureRefused {
                                cell: CELL.into(),
                                epoch,
                            }
                        });
                    if self.cfg.report_late {
                        queue.extend(report);
                        queue.push(Event::RuntimeStopFailed { op });
                    } else {
                        queue.push(Event::RuntimeStopFailed { op });
                        queue.extend(report);
                    }
                    return;
                }
                match cause {
                    // A stop that proves the database durable before it closes it.
                    StopCause::Cleanup | StopCause::StartFailed { after_swap: true } => {
                        self.upload_local(world, node, epoch);
                    }
                    // The application never ran at this epoch: the file is
                    // removed, and nothing is captured from it.
                    StopCause::StartFailed { after_swap: false } => {
                        if self.cfg.mutant == ShellMutant::FailedStartUploads {
                            self.upload_local(world, node, epoch);
                        }
                        if let Some(proc) = world.procs[node].as_mut() {
                            proc.local = None;
                        }
                    }
                    _ => {}
                }
                if let Some(local) = world.procs[node].as_mut().and_then(|p| p.local.as_mut()) {
                    local.open = false;
                }
                queue.push(Event::RuntimeStopped { op });
            }
            Effect::EnsureDurable { op, epoch, .. } => {
                // An eviction's proof: everything committed is in the bucket.
                let unread = Self::unread(world.procs[node].as_ref().expect("proc"))
                    && self.cfg.mutant != ShellMutant::AckUnreadRow;
                if unread {
                    labels.push("proof_unread");
                    if let Some(local) = world.procs[node].as_mut().and_then(|p| p.local.as_mut()) {
                        local.refused = true;
                    }
                    queue.push(Event::CaptureRefused {
                        cell: CELL.into(),
                        epoch,
                    });
                    queue.push(Event::DurabilityChecked {
                        op,
                        result: Err(Failure::Definite),
                    });
                    return;
                }
                if self.cfg.mutant != ShellMutant::ReleaseWithoutFlush && !self.cfg.upload_at_stop {
                    self.upload_local(world, node, epoch);
                }
                queue.push(Event::DurabilityChecked { op, result: Ok(()) });
            }
            Effect::AdoptReleased { op, .. } => {
                labels.push("adopt_failed");
                queue.push(Event::SuccessorAdopted {
                    op,
                    result: Err(Failure::Definite),
                });
            }
            Effect::ReadSelfNodeLease { op, .. } => {
                let record = self.predecessor_lease(world, node);
                queue.push(Event::SelfNodeLeaseRead {
                    op,
                    now_ms: era_ms(world.era),
                    now_mono_ms: era_ms(world.era),
                    result: Ok(Some(record)),
                });
            }
            Effect::CasNodeLease { op, .. } => queue.push(Event::NodeLeaseCasCompleted {
                op,
                now_mono_ms: era_ms(world.era),
                now_ms: era_ms(world.era),
                result: Ok(LeaseCasOutcome::Applied { etag: "e".into() }),
                stamped_log_state: None,
            }),
            Effect::ReadLocalCells => {
                let cells = world.procs[node].as_ref().expect("proc").marker.clone();
                queue.push(Event::LocalCellsRead { result: Ok(cells) });
            }
            Effect::Halt { .. } => {
                labels.push("halted");
                world.procs[node] = None;
            }
            // Timers, wake entries, cancellations and eviction answers need no
            // answer in this model.
            Effect::ScheduleTimer { .. }
            | Effect::ReconcileWakeEntry { .. }
            | Effect::CancelCellActivity { .. }
            | Effect::EvictionAdmission { .. }
            | Effect::EvictionFinished { .. }
            | Effect::AbandonEvictionStop { .. }
            | Effect::CloseWebSocket { .. }
            | Effect::CompleteWorker { .. }
            | Effect::AbortAlarm { .. } => {}
            other => panic!("the model does not answer {other:?} (era {era})"),
        }
    }

    // ---- the store ----

    fn writer_of(world: &World, node: Node) -> Writer {
        let lineage = world.procs[node].as_ref().map_or(0, |p| p.lineage);
        (node, lineage)
    }

    fn put_bucket(world: &mut World, epoch: Epoch, row: WriteId, author: Writer) {
        world.store.bucket.entry(epoch).or_default().insert(row);
        let writers = world.store.prefix_writers.entry(epoch).or_default();
        writers.insert(author);
        if writers.len() > 1 {
            world.ghost.violations.push(Violation::new(
                "epoch_prefix_two_writers",
                format!("epoch {epoch} holds rows of {writers:?}"),
            ));
        }
    }

    /// Upload every row the process committed at `epoch` and has not proven.
    fn upload_local(&self, world: &mut World, node: Node, epoch: Epoch) {
        let author = Self::writer_of(world, node);
        let Some(local) = world.procs[node].as_mut().and_then(|p| p.local.as_mut()) else {
            return;
        };
        if local.epoch != epoch {
            return;
        }
        let rows: Vec<_> = local
            .rows
            .iter()
            .copied()
            .filter(|row| !local.damaged.contains(row))
            .collect();
        local.unproven.clear();
        if local.refused {
            world.ghost.violations.push(Violation::new(
                "uploaded_after_refusal",
                format!("node {node} uploaded epoch {epoch} after its capture was refused"),
            ));
        }
        if local.unopened {
            world.ghost.violations.push(Violation::new(
                "uploaded_unopened_database",
                format!("node {node} uploaded epoch {epoch} from a database that did not open"),
            ));
        }
        for row in rows {
            Self::put_bucket(world, epoch, row, author);
        }
    }

    fn lease_record(&self, world: &World, node: Node) -> NodeLeaseRecord {
        let lease = &world.store.leases[node];
        NodeLeaseRecord {
            node: name(node),
            addr: format!("{}:8081", name(node)),
            expires_ms: era_ms(lease.expires),
            peer_protocol: 1,
            generation: format!("g{}", lease.generation),
            log_state: match lease.log {
                LogSt::None => None,
                LogSt::Open => Some(log_tier::LogState::Open),
                LogSt::Sealed => Some(log_tier::LogState::Sealed),
            },
            tags: Vec::new(),
            etag: format!("l{}", lease.generation),
        }
    }

    /// Recover the log of `owner`: fence its lease, and upload every row its
    /// session holds that the bucket lacks.
    fn recover_log(&self, world: &mut World, owner: Node) {
        let lease = &mut world.store.leases[owner];
        let generation = lease.generation;
        if lease.log == LogSt::Sealed {
            return;
        }
        lease.log = LogSt::Sealed;
        let rows: Vec<_> = world
            .store
            .sessions
            .get(&(owner, generation))
            .map(|s| s.rows.iter().copied().collect())
            .unwrap_or_default();
        let lineage = world.last[owner].0;
        for (epoch, row) in rows {
            Self::put_bucket(world, epoch, row, (owner, lineage));
        }
    }

    /// The record a preserved restart's successor finds: the predecessor's
    /// lease, still unexpired, with its log sealed.
    fn predecessor_lease(&self, world: &World, node: Node) -> NodeLeaseRecord {
        let generation = world.procs[node].as_ref().expect("proc").generation - 1;
        NodeLeaseRecord {
            node: name(node),
            addr: format!("{}:8081", name(node)),
            expires_ms: era_ms(world.era) + 30_000,
            peer_protocol: 1,
            generation: format!("g{generation}"),
            log_state: world.procs[node]
                .as_ref()
                .and_then(|p| p.pred_log_sealed.then_some(log_tier::LogState::Sealed)),
            tags: Vec::new(),
            etag: "previous".into(),
        }
    }

    fn has_data(world: &World) -> bool {
        world.store.bucket.values().any(|rows| !rows.is_empty())
    }

    fn acknowledge(
        &self,
        world: &mut World,
        node: Node,
        request: RequestId,
        labels: &mut Vec<&'static str>,
    ) {
        let proc = world.procs[node].as_mut().expect("proc");
        let Some(req) = proc.reqs.get(&request) else {
            return;
        };
        let Some(write) = req.write else {
            return;
        };
        let epoch = req.wrote_epoch;
        world.ghost.acked.insert(write, epoch);
        labels.push("acknowledged");
        if world.store.owner.as_ref().is_some_and(|r| r.epoch > epoch) {
            world.ghost.violations.push(Violation::new(
                "stale_ack",
                format!(
                    "write {write} acknowledged at epoch {epoch}, record at {:?}",
                    world.store.owner
                ),
            ));
        }
    }

    // ---- actions ----

    /// Answer a read of the store, or a step that is atomic in this model.
    ///
    /// A read is answered at the step that asked for it. What a read can see
    /// that matters is how old it is when the write that rests on it lands, and
    /// that gap stays: the write is a separate step. Recovery, restore and the
    /// ownership check after a proof are atomic for the same reason: no step
    /// of another actor can fall between them and change what they decide
    /// without also being reachable just before or just after.
    fn read_effect(
        &self,
        world: &mut World,
        node: Node,
        effect: Effect,
        labels: &mut Vec<&'static str>,
    ) -> Event {
        let now = era_ms(world.era);
        let event = match effect {
            Effect::ReadOwner { op, .. } => {
                let result = self.read_record(world, node, labels);
                Event::OwnerRead {
                    op,
                    now_ms: now,
                    result,
                }
            }
            Effect::ReadNodeLease { op, owner, .. } => Event::NodeLeaseRead {
                op,
                now_ms: now,
                result: Ok(Some(self.lease_record(world, node_of(&owner)))),
            },
            Effect::RecoverNodeLog { op, owner, .. } => {
                let owner = node_of(&owner);
                if world.store.leases[owner].expires > world.era {
                    // The lease is live again: the log is not fenced.
                    Event::NodeLogRecovered {
                        op,
                        result: Err(Failure::Definite),
                    }
                } else {
                    labels.push("log_recovered");
                    if self.cfg.mutant != ShellMutant::SkipLogRecovery {
                        self.recover_log(world, owner);
                    }
                    Event::NodeLogRecovered { op, result: Ok(()) }
                }
            }
            Effect::Restore { op, spec, .. } => {
                if spec.resume.is_none() {
                    Self::judge_activation(world, node, spec.epoch, spec.fresh);
                }
                let max_used = world
                    .store
                    .bucket
                    .iter()
                    .filter(|(_, r)| !r.is_empty())
                    .map(|(e, _)| *e)
                    .max();
                let proc = world.procs[node].as_mut().expect("proc");
                if spec.resume.is_some() {
                    labels.push("resumed");
                    if let Some(local) = proc.local.as_mut() {
                        local.open = true;
                    }
                    Event::RestoreCompleted {
                        now_mono_ms: 0,
                        op,
                        result: Ok(RestoreOutcome {
                            restored: false,
                            alarm: None,
                        }),
                    }
                } else if spec.fresh {
                    proc.local = Some(Local {
                        epoch: spec.epoch,
                        rows: BTreeSet::new(),
                        unproven: BTreeSet::new(),
                        open: true,
                        unopened: false,
                        refused: false,
                        damaged: BTreeSet::new(),
                    });
                    Event::RestoreCompleted {
                        now_mono_ms: 0,
                        op,
                        result: Ok(RestoreOutcome {
                            restored: false,
                            alarm: None,
                        }),
                    }
                } else if max_used.is_some_and(|used| used >= spec.epoch) {
                    labels.push("restore_refused_used_epoch");
                    Event::RestoreCompleted {
                        now_mono_ms: 0,
                        op,
                        result: Err(Failure::Definite),
                    }
                } else {
                    let mut rows = BTreeSet::new();
                    for (epoch, set) in &world.store.bucket {
                        if *epoch < spec.epoch {
                            rows.extend(set.iter().copied());
                        }
                    }
                    let missing: Vec<_> = world
                        .ghost
                        .acked
                        .iter()
                        .filter(|(write, epoch)| **epoch < spec.epoch && !rows.contains(write))
                        .map(|(write, _)| *write)
                        .collect();
                    if !missing.is_empty() && !world.ghost.caveat {
                        world.ghost.violations.push(Violation::new(
                            "lost_ack",
                            format!(
                                "a restore at epoch {} misses acknowledged writes {missing:?}",
                                spec.epoch
                            ),
                        ));
                    }
                    let proc = world.procs[node].as_mut().expect("proc");
                    proc.local = Some(Local {
                        epoch: spec.epoch,
                        rows,
                        unproven: BTreeSet::new(),
                        open: true,
                        unopened: false,
                        refused: false,
                        damaged: BTreeSet::new(),
                    });
                    Event::RestoreCompleted {
                        now_mono_ms: 0,
                        op,
                        result: Ok(RestoreOutcome {
                            restored: true,
                            alarm: None,
                        }),
                    }
                }
            }
            Effect::VerifyOwnership { op, epoch, .. } => {
                let named =
                    self.cfg.mutant == ShellMutant::SkipVerifyOwnership
                        || world.store.owner.as_ref().is_some_and(|record| {
                            record.node == Some(node) && record.epoch == epoch
                        });
                if !named {
                    labels.push("verify_refused");
                }
                Event::OwnershipVerified {
                    op,
                    result: if named {
                        Ok(())
                    } else {
                        Err(Failure::Definite)
                    },
                }
            }
            other => unreachable!("{other:?} is not a read"),
        };
        event
    }
}

fn effect_op(effect: &Effect) -> Option<OpId> {
    match effect {
        Effect::ReadOwner { op, .. }
        | Effect::ReadNodeLease { op, .. }
        | Effect::RecoverNodeLog { op, .. }
        | Effect::Restore { op, .. }
        | Effect::AwaitDurable { op, .. }
        | Effect::VerifyOwnership { op, .. } => Some(*op),
        _ => None,
    }
}

impl Ownership {
    fn resident_epoch(proc: &Proc) -> Option<Epoch> {
        match proc.state.phase(CELL) {
            Some(Phase::Resident { epoch }) => Some(*epoch),
            _ => None,
        }
    }

    fn prove(
        &self,
        world: &mut World,
        node: Node,
        op: OpId,
        source: Option<ProofSource>,
    ) -> Vec<&'static str> {
        let proc = world.procs[node].as_mut().expect("proc");
        let Some(index) = proc.pending.iter().position(|e| effect_op(e) == Some(op)) else {
            return Vec::new();
        };
        let Effect::AwaitDurable {
            epoch, position, ..
        } = proc.pending.remove(index)
        else {
            return Vec::new();
        };
        let generation = proc.generation;
        let refused = proc.local.as_ref().is_some_and(|local| local.refused)
            && self.cfg.mutant != ShellMutant::ProveAfterRefusal;
        let unread =
            source.is_some() && Self::unread(proc) && self.cfg.mutant != ShellMutant::AckUnreadRow;
        let mut labels = Vec::new();
        let result = match source {
            _ if refused => {
                labels.push("proof_refused");
                Err(Failure::Definite)
            }
            // The capture did not read the rows of the write it is to prove:
            // the proof fails, and the capture is refused.
            _ if unread => {
                labels.push("proof_unread");
                if let Some(local) = world.procs[node].as_mut().and_then(|p| p.local.as_mut()) {
                    local.refused = true;
                }
                Err(Failure::Definite)
            }
            None => {
                labels.push("proof_failed");
                Err(Failure::Definite)
            }
            Some(ProofSource::Fleet) => {
                let lease = &mut world.store.leases[node];
                labels.push("fleet_proof");
                if lease.log == LogSt::None {
                    lease.log = LogSt::Open;
                }
                let local = world.procs[node].as_mut().and_then(|p| p.local.as_mut());
                let rows: Vec<_> = local
                    .map(|l| {
                        let rows = l
                            .unproven
                            .iter()
                            .copied()
                            .filter(|row| !l.damaged.contains(row))
                            .collect::<Vec<_>>();
                        l.unproven.clear();
                        rows
                    })
                    .unwrap_or_default();
                let session = world.store.sessions.entry((node, generation)).or_default();
                for row in rows {
                    session.rows.insert((epoch, row));
                }
                Ok(position)
            }
            Some(ProofSource::Bucket) => {
                labels.push("bucket_proof");
                self.upload_local(world, node, epoch);
                Ok(position)
            }
        };
        let event = Event::DurableReached {
            op,
            result,
            source: source.unwrap_or(ProofSource::Fleet),
        };
        labels.extend(self.send(world, node, event));
        if unread {
            labels.extend(self.send(
                world,
                node,
                Event::CaptureRefused {
                    cell: CELL.into(),
                    epoch,
                },
            ));
        }
        labels
    }

    /// Whether the cell holds a row that was committed, is not proven, and
    /// whose frame no capture can read.
    fn unread(proc: &Proc) -> bool {
        proc.local
            .as_ref()
            .is_some_and(|local| local.unproven.iter().any(|row| local.damaged.contains(row)))
    }

    fn fleet_possible(&self, world: &World, node: Node, proc: &Proc) -> bool {
        let lease = &world.store.leases[node];
        matches!(self.cfg.durability, Durability::Fleet | Durability::Mixed)
            && lease.generation == proc.generation
            && (lease.log != LogSt::Sealed || self.cfg.mutant == ShellMutant::SealedLogStillProves)
    }

    fn find(world: &World, id: Wid) -> Option<usize> {
        let (node, generation, op, part) = id;
        world.writes.iter().position(|w| {
            w.node == node && w.generation == generation && w.op == op && w.part == part
        })
    }

    fn land(&self, world: &mut World, id: Wid) -> Vec<&'static str> {
        let Some(index) = Self::find(world, id) else {
            return Vec::new();
        };
        let wr = world.writes[index].clone();
        let mut labels = Vec::new();
        let mut landed_gap = false;
        let outcome = match &wr.kind {
            WriteKind::Claim { write, .. } => {
                let ClaimWrite {
                    guard,
                    epoch,
                    takeover,
                    claim,
                    marked,
                    legacy,
                } = write;
                let allowed = self.cfg.mutant == ShellMutant::IgnoreGuard
                    || match guard {
                        CasGuard::Absent => world.store.owner.is_none(),
                        CasGuard::Match(etag) => world
                            .store
                            .owner
                            .as_ref()
                            .is_some_and(|r| r.token == Self::parse_etag(etag)),
                    };
                if allowed {
                    let writer = (wr.node, wr.lineage);
                    let earlier = world.ghost.claimed.get(epoch).copied();
                    let gap;
                    if matches!(guard, CasGuard::Absent) {
                        if world.store.owner.is_some() {
                            world.ghost.violations.push(Violation::new(
                                "epoch_two_claims",
                                format!("a create-only claim landed over a live record at epoch {epoch}"),
                            ));
                        }
                        // A first claim over a cell that was claimed is judged
                        // when it activates, not now: a record that the marker
                        // then refuses never does.
                        gap = Self::has_data(world) || !world.ghost.activated.is_empty();
                    } else {
                        // A claim over a record that is over a gap is over it too.
                        gap = world
                            .store
                            .owner
                            .as_ref()
                            .is_some_and(|r| r.gap && !r.legacy);
                        if let Some(other) = earlier.filter(|other| *other != writer) {
                            world.ghost.violations.push(Violation::new(
                                "epoch_two_claims",
                                format!("epoch {epoch} claimed by {other:?} and {writer:?}"),
                            ));
                        }
                    }
                    world.ghost.claimed.insert(*epoch, writer);
                    if *takeover {
                        labels.push("takeover_applied");
                    }
                    let token =
                        self.token(&mut world.store, Some(wr.node), *epoch, (*claim, *marked));
                    world.store.owner = Some(Record {
                        node: Some(wr.node),
                        epoch: *epoch,
                        token,
                        claim: *claim,
                        marked: *marked,
                        gap,
                        legacy: *legacy,
                    });
                    landed_gap = gap;
                    CasOutcome::Applied
                } else {
                    labels.push("claim_rejected");
                    CasOutcome::Rejected
                }
            }
            WriteKind::Marker { nonce, .. } => match world.store.marker {
                None => {
                    world.store.marker = Some(*nonce);
                    labels.push("marker_written");
                    CasOutcome::Applied
                }
                Some(held) if held == *nonce => CasOutcome::Applied,
                Some(_) => {
                    labels.push("marker_rejected");
                    CasOutcome::Rejected
                }
            },
            WriteKind::Release { epoch, legacy } => {
                let allowed = world
                    .store
                    .owner
                    .as_ref()
                    .is_some_and(|r| r.node == Some(wr.node) && r.epoch == *epoch);
                if allowed {
                    // The release copies the fields it read. An older binary
                    // drops them; the mutant promotes.
                    let read = world.store.owner.as_ref().map(marks_of).unwrap_or_default();
                    let written = if *legacy {
                        Marks::default()
                    } else if self.cfg.mutant == ShellMutant::ReleasePromotes {
                        Marks {
                            claim: None,
                            marked: true,
                        }
                    } else {
                        marker::copied(&read)
                    };
                    let claim = written
                        .claim
                        .as_deref()
                        .map(|text| text[1..].parse().expect("nonce"));
                    let token = self.token(&mut world.store, None, *epoch, (claim, written.marked));
                    let gap = world.store.owner.as_ref().is_some_and(|r| r.gap);
                    let author = world.store.owner.as_ref().is_some_and(|r| r.legacy);
                    world.store.owner = Some(Record {
                        node: None,
                        epoch: *epoch,
                        token,
                        claim,
                        marked: written.marked,
                        gap,
                        legacy: author || *legacy,
                    });
                    labels.push("released");
                    CasOutcome::Applied
                } else {
                    CasOutcome::Rejected
                }
            }
        };
        if wr.answered {
            world.writes.remove(index);
            labels.push("late_landing");
        } else {
            world.writes[index].landed = Some(outcome);
            // Only a record has a gap; a marker keeps the one of the record it
            // follows.
            if matches!(wr.kind, WriteKind::Claim { .. }) {
                world.writes[index].gap = landed_gap;
            }
        }
        labels
    }

    /// Give the core the answer of a claim. `gap`: the record that applied is
    /// over a gap, which the activation that follows is judged by.
    fn deliver(
        &self,
        world: &mut World,
        node: Node,
        op: OpId,
        result: Result<CasOutcome, Failure>,
        gap: bool,
    ) -> Vec<&'static str> {
        if let Some(proc) = world.procs[node].as_mut() {
            proc.claim_over_gap = gap;
        }
        self.send(world, node, Event::OwnerCasCompleted { op, result })
    }

    fn answer(&self, world: &mut World, id: Wid, ambiguous: bool) -> Vec<&'static str> {
        let Some(index) = Self::find(world, id) else {
            return Vec::new();
        };
        let wr = world.writes[index].clone();
        let (node, generation, op, _) = id;
        let together = matches!(
            &wr.kind,
            WriteKind::Claim {
                flow: Flow::Together,
                ..
            } | WriteKind::Marker {
                flow: Flow::Together,
                ..
            }
        );
        let mut labels = Vec::new();
        if ambiguous {
            world.budget.ambiguous -= 1;
            labels.push("ambiguous_answer");
            if wr.landed.is_some() {
                labels.push("ambiguous_after_apply");
                world.writes.remove(index);
            } else {
                world.writes[index].answered = true;
            }
            let event = match wr.kind {
                WriteKind::Release { .. } => Event::OwnerReleased {
                    op,
                    result: Err(Failure::Ambiguous),
                },
                _ => {
                    // A claim that was sent in two parts is answered once.
                    if together {
                        world.joins.insert((node, generation, op), Join::Abandoned);
                    }
                    Event::OwnerCasCompleted {
                        op,
                        result: Err(Failure::Ambiguous),
                    }
                }
            };
            labels.extend(self.send(world, node, event));
            return labels;
        }
        world.writes.remove(index);
        let outcome = wr.landed.expect("landed");
        match wr.kind {
            WriteKind::Release { .. } => {
                labels.extend(self.send(
                    world,
                    node,
                    Event::OwnerReleased {
                        op,
                        result: Ok(outcome),
                    },
                ));
            }
            WriteKind::Claim { write, flow } => match (flow, outcome) {
                (Flow::Alone, outcome) => {
                    labels.extend(self.deliver(world, node, op, Ok(outcome), wr.gap))
                }
                (Flow::RecordFirst, CasOutcome::Applied) => {
                    let nonce = write.claim.expect("a first claim carries its nonce");
                    let early = self.cfg.mutant == ShellMutant::ActivateBeforeMarker;
                    world.writes.push(Wr {
                        node,
                        generation,
                        lineage: wr.lineage,
                        op,
                        part: 1,
                        kind: WriteKind::Marker {
                            nonce,
                            flow,
                            then: None,
                        },
                        landed: None,
                        // The marker's answer is judged by the record it
                        // follows.
                        gap: wr.gap,
                        // The mutant answers the claim now, so the marker
                        // is written with nobody waiting for it.
                        answered: early,
                    });
                    if early {
                        labels.extend(self.deliver(
                            world,
                            node,
                            op,
                            Ok(CasOutcome::Applied),
                            wr.gap,
                        ));
                    }
                }
                (Flow::RecordFirst, outcome) => {
                    labels.extend(self.deliver(world, node, op, Ok(outcome), wr.gap))
                }
                (Flow::Together, outcome) => {
                    labels.extend(self.join(world, id, 0, outcome, wr.gap));
                }
                (Flow::MarkerFirst, _) => {
                    unreachable!("the record of a marker-first claim is alone")
                }
            },
            WriteKind::Marker { flow, then, .. } => match flow {
                Flow::MarkerFirst => match (outcome, then) {
                    (CasOutcome::Applied, Some(write)) => world.writes.push(Wr {
                        node,
                        generation,
                        lineage: wr.lineage,
                        op,
                        part: 0,
                        kind: WriteKind::Claim {
                            write,
                            flow: Flow::Alone,
                        },
                        landed: None,
                        gap: false,
                        answered: false,
                    }),
                    _ => {
                        labels.push("marker_refused");
                        Self::refuse(world, node, "the marker holds another claim", &mut labels);
                        labels.extend(self.deliver(
                            world,
                            node,
                            op,
                            Err(Failure::Ambiguous),
                            false,
                        ));
                    }
                },
                Flow::Together => labels.extend(self.join(world, id, 1, outcome, false)),
                _ => match outcome {
                    CasOutcome::Applied => labels.extend(self.deliver(
                        world,
                        node,
                        op,
                        Ok(CasOutcome::Applied),
                        wr.gap,
                    )),
                    CasOutcome::Rejected => {
                        labels.push("marker_refused");
                        Self::refuse(world, node, "the marker holds another claim", &mut labels);
                        labels.extend(self.deliver(
                            world,
                            node,
                            op,
                            Err(Failure::Ambiguous),
                            false,
                        ));
                    }
                },
            },
        }
        labels
    }

    /// One of the two answers of a claim that sent its writes together.
    fn join(
        &self,
        world: &mut World,
        id: Wid,
        part: u8,
        outcome: CasOutcome,
        gap: bool,
    ) -> Vec<&'static str> {
        let (node, generation, op, _) = id;
        let key = (node, generation, op);
        let mut labels = Vec::new();
        match world.joins.remove(&key) {
            Some(Join::Abandoned) => {}
            None => {
                world
                    .joins
                    .insert(key, Join::Waiting { part, outcome, gap });
            }
            Some(Join::Waiting {
                part: first,
                outcome: other,
                gap: other_gap,
            }) => {
                let (record, marker) = if first == 0 {
                    (other, outcome)
                } else {
                    (outcome, other)
                };
                let gap = if first == 0 { other_gap } else { gap };
                let result = if marker == CasOutcome::Rejected {
                    labels.push("marker_refused");
                    Self::refuse(world, node, "the marker holds another claim", &mut labels);
                    Err(Failure::Ambiguous)
                } else {
                    Ok(record)
                };
                labels.extend(self.deliver(world, node, op, result, gap));
            }
        }
        labels
    }
}

impl Model for Ownership {
    type World = World;
    type Action = Action;

    fn init(&self) -> World {
        let n = self.cfg.nodes;
        let mut world = World {
            era: 0,
            store: Store {
                owner: None,
                marker: None,
                next_token: 0,
                leases: (0..n)
                    .map(|_| Lease {
                        generation: 1,
                        expires: TTL_ERAS,
                        log: LogSt::None,
                    })
                    .collect(),
                bucket: BTreeMap::new(),
                prefix_writers: BTreeMap::new(),
                sessions: BTreeMap::new(),
            },
            procs: Vec::new(),
            last: vec![(1, 1); n],
            writes: Vec::new(),
            joins: BTreeMap::new(),
            budget: Budget {
                requests: self.cfg.requests,
                writes: self.cfg.writes,
                crashes: self.cfg.crashes,
                advances: self.cfg.advances,
                ambiguous: self.cfg.ambiguous,
                losses: self.cfg.losses,
                evicts: self.cfg.evicts,
                drains: self.cfg.drains,
                preserved: self.cfg.preserved,
                flushes: self.cfg.flushes,
                start_failures: self.cfg.start_failures,
                refusals: self.cfg.refusals,
                damages: self.cfg.damages,
            },
            ghost: Ghost::default(),
        };
        for node in 0..n {
            let legacy = self.cfg.legacy == Some(node);
            world.procs.push(Some(self.fresh_proc(node, 1, 1, legacy)));
        }
        world
    }

    fn actions(&self, world: &World) -> Vec<Action> {
        let mut actions = Vec::new();
        for node in 0..self.cfg.nodes {
            let Some(proc) = world.procs[node].as_ref() else {
                actions.push(Action::Start(node));
                continue;
            };
            if world.budget.requests > 0 {
                actions.push(Action::Request(node));
            }
            for effect in &proc.pending {
                let Some(op) = effect_op(effect) else {
                    continue;
                };
                if matches!(effect, Effect::AwaitDurable { .. }) {
                    let fleet = self.fleet_possible(world, node, proc);
                    let bucket =
                        matches!(self.cfg.durability, Durability::Bucket | Durability::Mixed);
                    if fleet {
                        actions.push(Action::Prove(node, op, Some(ProofSource::Fleet)));
                    }
                    if bucket {
                        actions.push(Action::Prove(node, op, Some(ProofSource::Bucket)));
                    }
                    if !fleet && !bucket {
                        actions.push(Action::Prove(node, op, None));
                    }
                }
            }
            if let Some(epoch) = Self::resident_epoch(proc) {
                if world.budget.writes > 0 && proc.local.as_ref().is_some_and(|l| l.epoch == epoch)
                {
                    for (request, req) in &proc.reqs {
                        if req.active && req.write.is_none() {
                            actions.push(Action::Write(node, *request));
                        }
                    }
                }
                if world.budget.evicts > 0 {
                    actions.push(Action::Evict(node));
                }
                if world.budget.refusals > 0 && proc.local.as_ref().is_some_and(|l| !l.refused) {
                    actions.push(Action::Refuse(node));
                }
                if world.budget.damages > 0
                    && proc.local.as_ref().is_some_and(|l| {
                        !l.refused && l.unproven.iter().any(|row| !l.damaged.contains(row))
                    })
                {
                    actions.push(Action::Damage(node));
                }
            }
            for (request, req) in &proc.reqs {
                if req.active && (req.write.is_none() || req.released) {
                    actions.push(Action::Finish(node, *request));
                }
            }
            if world.budget.drains > 0 && !proc.state.draining() {
                actions.push(Action::Drain(node));
            }
            if self.cfg.deadline && !proc.taken && proc.state.draining() {
                actions.push(Action::Deadline(node));
            }
            if world.budget.preserved > 0 && !proc.state.draining() {
                let covered = world
                    .store
                    .sessions
                    .get(&(node, proc.generation))
                    .is_none_or(|s| {
                        s.rows
                            .iter()
                            .all(|(e, r)| world.store.bucket.get(e).is_some_and(|b| b.contains(r)))
                    });
                let quiet = !world
                    .writes
                    .iter()
                    .any(|w| w.node == node && w.generation == proc.generation);
                if covered && quiet {
                    actions.push(Action::PreservedRestart(node));
                }
            }
            if world.budget.crashes > 0 {
                actions.push(Action::Crash(node));
            }
            if self.cfg.renew && world.store.leases[node].expires < world.era + TTL_ERAS {
                actions.push(Action::Renew(node));
            }
            if world.budget.flushes > 0 {
                let session = world.store.sessions.get(&(node, proc.generation));
                if session.is_some_and(|s| {
                    s.rows
                        .iter()
                        .any(|(e, r)| !world.store.bucket.get(e).is_some_and(|b| b.contains(r)))
                }) {
                    actions.push(Action::Flush(node));
                }
            }
        }
        for wr in &world.writes {
            let alive = world.procs[wr.node]
                .as_ref()
                .is_some_and(|p| p.generation == wr.generation);
            let id = (wr.node, wr.generation, wr.op, wr.part);
            if wr.landed.is_none() {
                actions.push(Action::Land(id));
            } else if !wr.answered && alive {
                actions.push(Action::AnswerReal(id));
            }
            if !wr.answered && alive && world.budget.ambiguous > 0 {
                actions.push(Action::AnswerAmbiguous(id));
            }
        }
        if world.budget.advances > 0 {
            actions.push(Action::Advance);
        }
        if world.budget.losses > 0 && world.store.owner.is_some() {
            actions.push(Action::LoseRecord);
        }
        actions
    }

    fn apply(&self, world: &World, action: &Action) -> Step<World> {
        let mut world = world.clone();
        let mut labels = Vec::new();
        match action {
            Action::Request(node) => {
                world.budget.requests -= 1;
                let era = world.era;
                let proc = world.procs[*node].as_mut().expect("proc");
                let request = proc.next_request;
                proc.next_request += 1;
                proc.reqs.insert(
                    request,
                    Req {
                        active: false,
                        released: false,
                        write: None,
                        wrote_epoch: 0,
                    },
                );
                labels.extend(self.send(
                    &mut world,
                    *node,
                    Event::RequestAt {
                        request,
                        cell: CELL.into(),
                        now_mono_ms: era_ms(era),
                    },
                ));
            }
            Action::Prove(node, op, source) => {
                labels.extend(self.prove(&mut world, *node, *op, *source))
            }
            Action::Land(id) => labels.extend(self.land(&mut world, *id)),
            Action::AnswerReal(id) => labels.extend(self.answer(&mut world, *id, false)),
            Action::AnswerAmbiguous(id) => labels.extend(self.answer(&mut world, *id, true)),
            Action::Write(node, request) => {
                world.budget.writes -= 1;
                let write = world.ghost.next_write;
                world.ghost.next_write += 1;
                let proc = world.procs[*node].as_mut().expect("proc");
                let epoch = Self::resident_epoch(proc).expect("resident");
                let local = proc.local.as_mut().expect("local");
                local.rows.insert(write);
                local.unproven.insert(write);
                let req = proc.reqs.get_mut(request).expect("request");
                req.write = Some(write);
                req.wrote_epoch = epoch;
                labels.extend(self.send(
                    &mut world,
                    *node,
                    Event::Output {
                        request: *request,
                        channel: Channel::Response,
                        position: Some(u64::from(write) + 1),
                        observed: None,
                        epoch: None,
                    },
                ));
            }
            Action::Finish(node, request) => {
                world.procs[*node]
                    .as_mut()
                    .expect("proc")
                    .reqs
                    .remove(request);
                labels.extend(self.send(
                    &mut world,
                    *node,
                    Event::ActivityFinished { request: *request },
                ));
            }
            Action::Damage(node) => {
                world.budget.damages -= 1;
                labels.push("row_damaged");
                let local = world.procs[*node]
                    .as_mut()
                    .and_then(|proc| proc.local.as_mut())
                    .expect("a local with a row to damage");
                let row = *local
                    .unproven
                    .iter()
                    .find(|row| !local.damaged.contains(row))
                    .expect("a row to damage");
                local.damaged.insert(row);
            }
            Action::Refuse(node) => {
                world.budget.refusals -= 1;
                labels.push("capture_refused");
                let proc = world.procs[*node].as_mut().expect("proc");
                let epoch = Self::resident_epoch(proc).expect("resident");
                if let Some(local) = proc.local.as_mut() {
                    local.refused = true;
                }
                labels.extend(self.send(
                    &mut world,
                    *node,
                    Event::CaptureRefused {
                        cell: CELL.into(),
                        epoch,
                    },
                ));
            }
            Action::Evict(node) => {
                world.budget.evicts -= 1;
                labels.extend(self.send(&mut world, *node, Event::Evict { cell: CELL.into() }));
            }
            Action::Deadline(node) => {
                labels.push("drain_deadline");
                world.procs[*node].as_mut().expect("proc").taken = true;
            }
            Action::Drain(node) => {
                world.budget.drains -= 1;
                labels.extend(self.send(&mut world, *node, Event::ReleaseAll));
            }
            Action::PreservedRestart(node) => {
                world.budget.preserved -= 1;
                labels.push("preserved_restart");
                let proc = world.procs[*node].as_ref().expect("proc");
                let (generation, lineage) = (proc.generation, proc.lineage);
                let epoch = proc.state.accepted_epoch(CELL);
                if let Some(epoch) = epoch {
                    self.upload_local(&mut world, *node, epoch);
                }
                let lease = &mut world.store.leases[*node];
                let sealed = lease.log == LogSt::Open;
                if sealed {
                    lease.log = LogSt::Sealed;
                }
                let old = world.procs[*node].take().expect("proc");
                world.writes.retain(|w| {
                    !(w.node == *node && w.generation == generation && w.landed.is_some())
                });
                // The successor is this build, whatever its predecessor was.
                let mut next = self.fresh_proc(*node, generation + 1, lineage, false);
                next.pred_log_sealed = sealed;
                next.local = old.local.map(|mut local| {
                    local.unproven.clear();
                    local.open = false;
                    local
                });
                if let (Some(epoch), Some(_)) = (epoch, next.local.as_ref()) {
                    next.marker = vec![LocalCell {
                        id: CELL.into(),
                        epoch,
                        live: true,
                    }];
                }
                world.last[*node] = (lineage, generation + 1);
                world.store.leases[*node] = Lease {
                    generation: generation + 1,
                    expires: world.era + TTL_ERAS,
                    log: LogSt::None,
                };
                world.procs[*node] = Some(next);
                let era = world.era;
                labels.extend(self.send(
                    &mut world,
                    *node,
                    Event::StartNodeLease {
                        now_ms: era_ms(era),
                        now_mono_ms: era_ms(era),
                        spec: NodeLeaseSpec {
                            addr: format!("{}:8081", name(*node)),
                            peer_protocol: 1,
                            generation: format!("g{}", generation + 1),
                            resume_generation: Some(format!("g{generation}")),
                            ttl_ms: 30_000,
                        },
                    },
                ));
            }
            Action::Crash(node) => {
                world.budget.crashes -= 1;
                labels.push("crash");
                let generation = world.procs[*node].as_ref().map(|p| p.generation);
                world.procs[*node] = None;
                for wr in world.writes.iter_mut().filter(|w| {
                    w.node == *node && Some(w.generation) == generation && w.landed.is_none()
                }) {
                    wr.answered = true;
                }
                world.writes.retain(|w| {
                    !(w.node == *node && Some(w.generation) == generation && w.landed.is_some())
                });
            }
            Action::Start(node) => {
                let (lineage, generation) = (world.last[*node].0 + 1, world.last[*node].1 + 1);
                // The new process recovers its predecessor before it installs.
                self.recover_log(&mut world, *node);
                world.last[*node] = (lineage, generation);
                world.store.leases[*node] = Lease {
                    generation,
                    expires: world.era + TTL_ERAS,
                    log: LogSt::None,
                };
                let legacy = self.cfg.legacy == Some(*node);
                world.procs[*node] = Some(self.fresh_proc(*node, generation, lineage, legacy));
                labels.push("restart");
            }
            Action::Advance => {
                world.budget.advances -= 1;
                world.era += 1;
            }
            Action::Renew(node) => {
                let proc_generation = world.procs[*node].as_ref().expect("proc").generation;
                let lease = &mut world.store.leases[*node];
                if lease.generation == proc_generation && lease.log != LogSt::Sealed {
                    lease.expires = world.era + TTL_ERAS;
                } else {
                    // A renewal that finds its lease fenced ends the process.
                    labels.push("fenced");
                    world.procs[*node] = None;
                }
            }
            Action::LoseRecord => {
                world.budget.losses -= 1;
                world.ghost.lost += 1;
                // A record that names neither field, with no marker next to it, is
                // a claim that an older binary made: a claim that stalled across
                // its loss is as it was, and only a later read finds the rows.
                if world.store.marker.is_none()
                    && world
                        .store
                        .owner
                        .as_ref()
                        .is_some_and(|r| r.legacy && r.claim.is_none() && !r.marked)
                {
                    world.ghost.exposed = true;
                }
                let unflushed = world
                    .ghost
                    .acked
                    .iter()
                    .any(|(w, e)| !world.store.bucket.get(e).is_some_and(|b| b.contains(w)));
                if unflushed {
                    world.ghost.caveat = true;
                }
                world.store.owner = None;
                labels.push("record_lost");
            }
            Action::Flush(node) => {
                world.budget.flushes -= 1;
                let generation = world.procs[*node].as_ref().expect("proc").generation;
                let lineage = world.procs[*node].as_ref().expect("proc").lineage;
                let rows: Vec<_> = world
                    .store
                    .sessions
                    .get(&(*node, generation))
                    .map(|s| s.rows.iter().copied().collect())
                    .unwrap_or_default();
                for (epoch, row) in rows {
                    Self::put_bucket(&mut world, epoch, row, (*node, lineage));
                }
            }
        }
        Step { world, labels }
    }

    fn check(&self, world: &World) -> Vec<Violation> {
        let mut found = world.ghost.violations.clone();
        for (node, proc) in world.procs.iter().enumerate() {
            let Some(proc) = proc else { continue };
            let parked = matches!(
                proc.state.phase(CELL),
                Some(Phase::Dormant { .. } | Phase::Inactive)
            );
            if parked && proc.local.as_ref().is_some_and(|local| local.open) {
                found.push(Violation::new(
                    "open_database_in_parked_cell",
                    format!("node {node} parked the cell with its database still open"),
                ));
            }
        }
        // A record that this build wrote names a claim or says that proof exists. The
        // mutant that writes no marker at all is judged by what it allows instead.
        if self.cfg.mutant != ShellMutant::NoMarker
            && world
                .store
                .owner
                .as_ref()
                .is_some_and(|r| !r.legacy && r.claim.is_none() && !r.marked)
        {
            found.push(Violation::new(
                "record_without_trace",
                format!(
                    "a record of this build names neither field: {:?}",
                    world.store.owner
                ),
            ));
        }
        if world.store.marker.is_none() && world.store.owner.as_ref().is_some_and(|r| r.marked) {
            found.push(Violation::new(
                "marked_without_proof",
                format!(
                    "the record {:?} says that proof exists, and no marker does",
                    world.store.owner
                ),
            ));
        }
        if let Some(text) = &world.ghost.panic {
            found.push(Violation::new("core_panic", text.clone()));
        }
        found
    }
}
