// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Bucket ownership effect adapter, over either conditional-write dialect.
//!
//! This module deliberately contains serialization, wall-clock sampling, SDK
//! configuration and error classification only. Ownership decisions remain in
//! `celld-logic`.

use crate::bucket::Bucket;
use crate::host_services::HostMetricsSample;
use anyhow::Context;
use celld_logic::claim_marker::{self, Listing, Marks};
use celld_logic::{
    CapacityPeer, CasGuard, CasOutcome, LeaseCasOutcome, NodeLeaseRecord, OwnerRecord,
};
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// Who reads the ownership record, and for what. The reader is an input of
/// [`BucketOwnership::resolve_owner`]; the epoch is the one the reader expects
/// the record to name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordReader {
    /// The claim path: the first read of a cell that is asked for.
    Claim,
    /// The read after a listing found LTX and the first read found no record.
    ClaimReread,
    /// The read after a bucket proof, before a write is acknowledged.
    BucketProof { epoch: u64 },
    /// The probe of a cell's owner while electing a wake or alarm node.
    WakeDiscovery,
    /// The check that a wake entry may be retired.
    WakeRetirement { epoch: u64 },
    /// The owner check of epoch GC.
    EpochGc { epoch: u64 },
    /// A release of the record.
    Release { epoch: u64 },
    /// A re-tag before a preserved restart.
    Retag { epoch: u64 },
    /// The naming of a resident cell in the certificate of a preserved restart.
    Reload { epoch: u64 },
}

#[derive(Serialize)]
struct OwnerWire<'a> {
    node: &'a str,
    epoch: u64,
    /// The tag of the session that writes the record. Absent for a process
    /// with `CELLD_LAZY_BIRTH=off`, so its bytes are those of an older binary.
    #[serde(skip_serializing_if = "Option::is_none")]
    by: Option<&'a str>,
    /// A first-form record: 8 random bytes, new for every write, and the
    /// nonces of the records it replaced.
    #[serde(skip_serializing_if = "Option::is_none")]
    nonce: Option<&'a str>,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    over: &'a [String],
    /// A leave-form record: the nonce the session announced before it wrote.
    #[serde(skip_serializing_if = "Option::is_none")]
    leave: Option<&'a str>,
    /// A birth-form record: the minting session's record at epoch 1 that it wrote
    /// without reading first (P1). It reads as a plain record beside the guard
    /// that a reader runs over it when no grant covers it (P3).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    birth: bool,
    /// A first claim whose claim marker this record does not confirm yet: the
    /// marker's nonce. See `celld_logic::claim_marker`.
    #[serde(skip_serializing_if = "Option::is_none")]
    claim: Option<&'a str>,
    /// Permanent proof of the record's claim exists: the marker, or the session's
    /// chunk. Set only from a record that says so, or from a marker that this
    /// claim has just confirmed.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    marked: bool,
}

#[derive(Deserialize)]
struct OwnerWireOwned {
    node: String,
    epoch: u64,
    #[serde(default)]
    by: Option<String>,
    #[serde(default)]
    nonce: Option<String>,
    #[serde(default)]
    over: Vec<String>,
    #[serde(default)]
    leave: Option<String>,
    #[serde(default)]
    birth: bool,
    #[serde(default)]
    claim: Option<String>,
    #[serde(default)]
    marked: bool,
}

/// The form of a record beyond its node, epoch and `by`: a first-form record
/// has a nonce and the nonces it replaced, a leave-form record a leave nonce.
/// `claim` and `marked` are the two fields of the claim marker, which every
/// writer of a record carries over as the rules of `claim_marker` say.
#[derive(Clone, Debug, Default)]
pub(crate) struct OwnerForm {
    pub(crate) nonce: Option<String>,
    pub(crate) over: Vec<String>,
    pub(crate) leave: Option<String>,
    pub(crate) birth: bool,
    pub(crate) claim: Option<String>,
    pub(crate) marked: bool,
}

impl OwnerForm {
    /// The two fields of the claim marker.
    pub(crate) fn marks(&self) -> Marks {
        Marks {
            claim: self.claim.clone(),
            marked: self.marked,
        }
    }
}

/// The claim marker object, `cells/<cell>/ltx/claim.json`. Only `nonce` decides;
/// the rest is for an operator who reads it.
#[derive(Serialize)]
struct MarkerWire<'a> {
    v: u32,
    nonce: &'a str,
    node: &'a str,
    epoch: u64,
}

#[derive(Deserialize)]
struct MarkerWireOwned {
    nonce: String,
}

/// What the claim path read of a record, which the compare-and-swap that
/// replaces it needs: the record's two fields, and whether the read already
/// compared its marker.
#[derive(Clone, Debug)]
struct SeenRecord {
    etag: String,
    epoch: u64,
    marks: Marks,
    confirmed: bool,
    /// The session's chunk is the trace of this record's claim: a first-form
    /// record whose nonce is the taken entry, or a granted birth-form record.
    proven: bool,
    /// A birth-form record: the session wrote it without reading first.
    birth: bool,
    /// When the claim path read it, in monotonic milliseconds.
    read_ms: u64,
}

/// The records the claim path read, by cell. A form travels from the read to the
/// write by the record's etag, as the first-form plan does. A write whose read
/// is not here reads the record again.
#[derive(Default)]
pub(crate) struct SeenRecords {
    records: std::sync::Mutex<std::collections::HashMap<String, SeenRecord>>,
    /// The etag of a record whose claim the session's chunk proves, noted by the
    /// judgement of the record and taken by the read that follows it.
    proofs: std::sync::Mutex<std::collections::HashMap<String, String>>,
}

/// The most records kept.
const SEEN_RECORDS_CAP: usize = 4_096;

/// How old the fleet sample may be for a claim to rely on it. The sample is taken
/// every few seconds, so a sample older than this means the tick failed.
pub(crate) const MARKER_FLEET_MAX_AGE_MS: u64 = 20_000;

/// The most claims remembered as confirmed; past it the map starts again.
const CONFIRMED_CLAIMS_CAP: usize = 4_096;

/// How long a record is kept for the claim that follows its read. A claim over a
/// record waits at most for the recovery of the node log of the record's owner.
/// Every read of a cell leaves a record here, also those of a cell that is only
/// forwarded to its owner and is never claimed here, so what is older than this
/// goes when the map is full.
const SEEN_RECORDS_KEEP_MS: u64 = 120_000;

impl SeenRecords {
    fn note_proof(&self, cell: &str, etag: &str) {
        let mut proofs = self.proofs.lock().unwrap();
        if proofs.len() >= SEEN_RECORDS_CAP {
            proofs.clear();
        }
        proofs.insert(cell.to_string(), etag.to_string());
    }

    fn set(&self, cell: &str, mut seen: SeenRecord) {
        let proven = self.proofs.lock().unwrap().remove(cell);
        seen.proven = proven.as_deref() == Some(seen.etag.as_str());
        let mut map = self.records.lock().unwrap();
        if map.len() >= SEEN_RECORDS_CAP && !map.contains_key(cell) {
            map.retain(|_, kept| seen.read_ms.saturating_sub(kept.read_ms) < SEEN_RECORDS_KEEP_MS);
            // Reads of more cells than the cap inside one keep time: the claims of
            // those cells read their record again, one request each.
            if map.len() >= SEEN_RECORDS_CAP {
                map.clear();
            }
        }
        map.insert(cell.to_string(), seen);
    }

    /// The read of the record with this etag, used once.
    fn take(&self, cell: &str, etag: &str) -> Option<SeenRecord> {
        let mut map = self.records.lock().unwrap();
        match map.get(cell) {
            Some(seen) if seen.etag == etag => map.remove(cell),
            _ => None,
        }
    }
}

/// What the comparison of a record's claim with the marker found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MarkerCheck {
    /// The marker holds the record's nonce, or this check wrote it.
    Proven,
    /// The marker holds another nonce: the record is not the claim that it
    /// proves, and the cell is refused.
    Refused,
}

/// The session a node lease advertises: its tag, the tags of a preserved
/// restart that it carries, and its mode. A lease with this field has the
/// capability to read records that name a session.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct LeaseSessionWire {
    pub(crate) tag: String,
    #[serde(default)]
    pub(crate) carried: Vec<String>,
    pub(crate) mode: crate::session::Mode,
    /// What the process reads: 1 is the format of `Grant` marks in the log and
    /// of first-form records with a nonce. A lease without it (a build that
    /// writes a session and reads neither) is not capable, however many tags it
    /// carries.
    #[serde(default)]
    pub(crate) format: u32,
}

/// What one refresh read of a member's lease says about marks.
struct MemberCap {
    generation: String,
    capable: bool,
    /// The session format its lease advertises.
    format: u32,
    read_ms: u64,
    expires_ms: u64,
}

/// How long a refreshed answer about a member may be used at ship time.
const MEMBER_CAP_FRESH_MS: u64 = 5_000;

/// How long after the last need for a member's answer the refresh keeps reading:
/// a grant that was asked, or a round that wanted to carry marks. As long as an
/// answer may be used, so a burst of grants finds the answers kept fresh, and no
/// longer: a node that grants nothing reads nothing.
const MEMBER_CAP_KEEP_WARM_MS: u64 = 5_000;

/// The longest one lease read of the refresh may take.
const MEMBER_CAP_READ: std::time::Duration = std::time::Duration::from_secs(2);

/// The format of `Grant` marks in the log and of first-form records with a nonce.
/// A node that advertises at least this reads both.
pub(crate) const SESSION_FORMAT: u32 = 1;

/// The format that adds the birth-form record and the reader rules that guard it
/// (B3, B7, P3, P4), which every build from A5 on runs in every mode. A session
/// grants an id without a read only while every live lease advertises this: a
/// node of format 1 ignores `birth` and runs no P3, so it could claim an id
/// whose record was lost.
pub(crate) const BIRTH_FORMAT: u32 = 2;

/// The format that adds the `Leaving` and `Left` marks (K3) to the log and the
/// bundles, with the K1 holds on them. A leave mark rides a round only to members
/// that advertise it. An older build reads such a mark as the name of a cell that
/// no id matches, and skips it.
pub(crate) const LEAVE_FORMAT: u32 = 3;

/// Whether a lease read from the bucket is live and advertises the session
/// format.
fn lease_capable(lease: &NodeLeaseWire, now: u64) -> bool {
    lease_format(lease, now) >= SESSION_FORMAT
}

/// The session format a lease advertises: 0 for a lease that has expired, that
/// carries no session, or that predates the field.
fn lease_format(lease: &NodeLeaseWire, now: u64) -> u32 {
    if lease.expires_ms <= now {
        return 0;
    }
    lease.session.as_ref().map_or(0, |session| session.format)
}

/// Whether the refresh of the members' answers has anything to read: a mark
/// waits, or the answers were last needed (`need`, 0 for never) within
/// [`MEMBER_CAP_KEEP_WARM_MS`] of `now`.
fn member_caps_wanted(need: u64, now: u64, mark_waiting: bool) -> bool {
    mark_waiting || (need != 0 && now.saturating_sub(need) <= MEMBER_CAP_KEEP_WARM_MS)
}

/// What a read of a member's lease, begun at `read_ms`, says about marks.
fn member_cap(lease: &NodeLeaseWire, wall: u64, read_ms: u64) -> MemberCap {
    MemberCap {
        generation: lease.generation.clone(),
        capable: lease_capable(lease, wall),
        format: lease_format(lease, wall),
        read_ms,
        expires_ms: lease.expires_ms,
    }
}

/// The lowest session format among the live leases, and whether the leases were
/// really read. A read that fails answers 0 with `false`: it fails closed, but
/// says nothing about the leases, where a lease that advertises no format is a
/// real 0.
async fn lowest_lease_format(bucket: &Bucket, reads: &AtomicU64, lists: &AtomicU64) -> (u32, bool) {
    let wall = now_ms();
    lists.fetch_add(1, Ordering::Relaxed);
    let Ok(listed) = bucket.list("nodes/").await else {
        return (0, false);
    };
    let nodes: Vec<String> = listed
        .iter()
        .filter_map(|meta| {
            meta.location
                .as_ref()
                .rsplit('/')
                .next()
                .and_then(|name| name.strip_suffix(".json"))
                .map(str::to_string)
        })
        .collect();
    // The leases are read together, not one after the other: each read is a round
    // trip.
    let leases = nodes.iter().map(|node| {
        reads.fetch_add(1, Ordering::Relaxed);
        load_lease_wire(bucket, node)
    });
    let mut lowest = u32::MAX;
    let mut real = true;
    for lease in futures_util::future::join_all(leases).await {
        match lease {
            Ok(Some(lease)) if lease.expires_ms > wall => {
                lowest = lowest.min(lease_format(&lease, wall));
            }
            Ok(_) => {}
            Err(_) => {
                lowest = 0;
                real = false;
            }
        }
    }
    (lowest, real)
}

async fn load_lease_wire(bucket: &Bucket, node: &str) -> anyhow::Result<Option<NodeLeaseWire>> {
    Ok(
        load_json::<NodeLeaseWire>(bucket, &format!("nodes/{node}.json"))
            .await?
            .map(|(lease, _)| lease),
    )
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(from = "NodeLeaseWireRaw")]
pub(crate) struct NodeLeaseWire {
    pub(crate) node: String,
    pub(crate) expires_ms: u64,
    #[serde(default)]
    pub(crate) addr: String,
    #[serde(default)]
    pub(crate) probe_public_key: String,
    #[serde(default)]
    pub(crate) peer_protocol: u16,
    /// This node accepts a signed shutdown-adoption request and responds only
    /// after it publishes the requested cell. The default keeps old node
    /// records readable during a mixed-version rollout.
    #[serde(default)]
    pub(crate) paced_handoff: bool,
    /// The process generation has the same value as `probe_public_key` in
    /// production. Keep writing both names while older nodes read this one.
    /// `NodeLeaseWireRaw` reads the probe key when this field is absent, so
    /// a later format can omit the duplicate after mixed-version support ends.
    #[serde(default, rename = "ownership_index_generation")]
    pub(crate) generation: String,
    /// The folded node log: absent until the
    /// session's first fleet open. Every writer of this record carries it
    /// through unchanged except the log tier itself and recovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) log: Option<NodeLogWire>,
    #[serde(default)]
    pub(crate) load: NodeLoadWire,
    /// The session of this process. Absent from an older binary and from a
    /// process with `CELLD_LAZY_BIRTH=off`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) session: Option<LeaseSessionWire>,
    /// This node writes the claim marker at a first claim, and compares it at a
    /// claim over a record that carries one. A lease without it belongs to a node
    /// that leaves no marker; the fleet may rely on a marker only while every live
    /// lease advertises this.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) claim_marker: bool,
}

// A separate, versioned key keeps advisory samples out of the node-lease
// namespace. Neither a cached lease nor the refresh claim grants authority.
const CAPACITY_SAMPLE_KEY: &str = "fleet/capacity-v1.json";
const CAPACITY_REFRESH_TIMEOUT_MS: u64 = 30_000;

/// How many sample intervals a reader still accepts the displaced sample
/// for while a refresh claim stands. `read_or_claim_capacity_sample` applies
/// it to the previous sample, and `capacity_claim_ms` to the claim itself.
const CAPACITY_PREVIOUS_INTERVALS: u64 = 3;

/// How long one refresh claim can stand before another node takes it over.
///
/// A reader that meets a standing claim answers from the sample the claim
/// displaces, and refuses that sample after `CAPACITY_PREVIOUS_INTERVALS`
/// intervals. A claim that outlives its own displaced sample therefore
/// leaves every other node with nothing at all. A refresher that dies inside
/// its claim never releases it, so under the flat timeout alone the whole
/// fleet lost the sample for 30 s: its format gate closed and its balancing
/// stopped, and on 2026-09-07 a rolling update's first takeover after the
/// old release expired cloned a whale that had to page. Bind the claim to
/// the interval the displaced sample already covers, and a dead refresher
/// costs no more than the reader's own tolerance. The flat timeout stays as
/// the ceiling for a fleet whose interval is minutes; a scan that outlasts
/// this bound produces a sample every reader would have refused anyway.
fn capacity_claim_ms(sample_ms: u64) -> u64 {
    sample_ms
        .saturating_mul(CAPACITY_PREVIOUS_INTERVALS)
        .min(CAPACITY_REFRESH_TIMEOUT_MS)
}

/// One fleet scan. The lease bodies are kept as the refresher read them,
/// uninterpreted, so the refresher's release never mediates a peer's record:
/// a field a newer release added survives a refresh by an older one, where a
/// typed copy would have dropped it and every newer reader would have seen
/// the default for the length of a rollout.
#[derive(Clone, Deserialize, Serialize)]
struct CapacitySample {
    started_ms: u64,
    leases: Vec<Box<RawValue>>,
}

impl CapacitySample {
    fn age_ms(&self, now: u64) -> Option<u64> {
        now.checked_sub(self.started_ms)
    }

    /// The instant this sample was taken, and its peers.
    fn taken(&self) -> anyhow::Result<(u64, Vec<CapacityPeer>)> {
        Ok((self.started_ms, self.peers()?))
    }

    fn peers(&self) -> anyhow::Result<Vec<CapacityPeer>> {
        self.leases
            .iter()
            .map(|lease| {
                let lease: NodeLeaseWire = serde_json::from_str(lease.get())
                    .context("decode a lease in the fleet sample")?;
                Ok(lease.into_capacity_peer())
            })
            .collect()
    }
}

// Externally tagged on purpose: an internally tagged enum buffers its body
// before it picks the variant, and a `RawValue` cannot be read back out of
// that buffer.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum CapacitySampleWire {
    /// A refresh is in flight. `previous` is the sample it replaces, so a
    /// reader whose tick lands inside the refresh keeps the view it had a
    /// tick ago instead of closing its format gate for an interval.
    Refreshing {
        expires_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        previous: Option<CapacitySample>,
    },
    Ready(CapacitySample),
}

impl NodeLeaseWire {
    fn into_capacity_peer(self) -> CapacityPeer {
        CapacityPeer {
            node: self.node,
            addr: self.addr,
            expires_ms: self.expires_ms,
            peer_protocol: self.peer_protocol,
            sampled_ms: self.load.sampled_ms,
            owned_cells: self.load.owned_cells,
            placement_weight: self.load.placement_weight,
            bucket_format: self.load.bucket_format,
            resident_cells: self.load.resident_cells,
            host_websockets: self.load.host_websockets,
            rss_bytes: self.load.rss_bytes,
            in_use_bytes: self.load.in_use_bytes,
            pressured: self.load.pressured,
            memory_headroom: self.load.memory_headroom,
            restoring: self.load.restoring,
            paced_handoff: self.paced_handoff,
            rebalance_paused: self.load.rebalance_paused.unwrap_or(false),
            draining: self.load.draining.unwrap_or(false),
            ingress_only: self.load.ingress_only.unwrap_or(false),
            claim_marker: self.claim_marker,
            generation: self.generation,
        }
    }
}

/// The lease as it sits in the bucket. Deserialization goes through this
/// shape so a record written without `ownership_index_generation` still
/// yields a generation: a writer that has completed part 2 above publishes
/// only the probe key, and an empty generation would make its peers treat
/// a live node as a pre-generation one for the length of a rollout.
#[derive(Deserialize)]
struct NodeLeaseWireRaw {
    node: String,
    expires_ms: u64,
    #[serde(default)]
    addr: String,
    #[serde(default)]
    probe_public_key: String,
    #[serde(default)]
    peer_protocol: u16,
    #[serde(default)]
    paced_handoff: bool,
    #[serde(default, rename = "ownership_index_generation")]
    generation: String,
    #[serde(default)]
    log: Option<NodeLogWire>,
    #[serde(default)]
    load: NodeLoadWire,
    #[serde(default)]
    session: Option<LeaseSessionWire>,
    #[serde(default)]
    claim_marker: bool,
}

impl From<NodeLeaseWireRaw> for NodeLeaseWire {
    fn from(raw: NodeLeaseWireRaw) -> Self {
        let generation = if raw.generation.is_empty() {
            raw.probe_public_key.clone()
        } else {
            raw.generation
        };
        Self {
            node: raw.node,
            expires_ms: raw.expires_ms,
            addr: raw.addr,
            probe_public_key: raw.probe_public_key,
            peer_protocol: raw.peer_protocol,
            paced_handoff: raw.paced_handoff,
            generation,
            log: raw.log,
            load: raw.load,
            session: raw.session,
            claim_marker: raw.claim_marker,
        }
    }
}

/// The folded log fields, exactly the old log/<session>.json body: the
/// record moved into the lease, the shape did not change.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct NodeLogWire {
    pub(crate) state: String,
    pub(crate) epoch: u64,
    pub(crate) ensemble: Vec<String>,
    pub(crate) tiered: u64,
    /// False means this epoch has no fleet acknowledgements. True means it
    /// can have them: the lease writer persists this marker before the first
    /// fleet credit, and bucket coverage never clears it within that epoch.
    /// The Rust field was originally named `active`. It was renamed to
    /// `may_have_fleet_acks` to distinguish acknowledgement history from liveness.
    /// The JSON key remains `active` for compatibility with existing records.
    #[serde(default, rename = "active")]
    pub(crate) may_have_fleet_acks: bool,
    /// The node recovering this log and its last heartbeat, while the state
    /// is `recovering`. Absent from records older than the claim.
    #[serde(default)]
    pub(crate) claimant: Option<String>,
    #[serde(default)]
    pub(crate) claimed_ms: Option<u64>,
}

pub(crate) fn log_state_from_wire(
    log: &Option<NodeLogWire>,
) -> Option<celld_logic::log_tier::LogState> {
    match log.as_ref().map(|log| log.state.as_str()) {
        Some("open") => Some(celld_logic::log_tier::LogState::Open),
        Some("recovering") => Some(celld_logic::log_tier::LogState::Recovering),
        Some("sealed") => Some(celld_logic::log_tier::LogState::Sealed),
        _ => None,
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct NodeLoadWire {
    pub sampled_ms: u64,
    /// Confirmed ownership, including cells that are dormant and consume no
    /// residency slot. `None` keeps an older node distinct from an empty one.
    #[serde(default)]
    pub owned_cells: Option<usize>,
    /// The share of fleet ownership this node wants, relative to the other
    /// nodes' weights. `None` from a node that predates rebalancing.
    #[serde(default)]
    pub placement_weight: Option<u64>,
    /// The newest bucket format this node reads
    /// (`celld_logic::format::BUCKET_FORMAT`). `None` from a release before
    /// the field, which reads format 1. A node writes a newer format only
    /// while every live lease reads it, so a rolling update never leaves a
    /// cell an old node cannot restore.
    #[serde(default)]
    pub bucket_format: Option<u16>,
    /// The node follows the registry's writer rule: this process installed a
    /// registry and attached it to its ownership store. Always written, so a lease without the key
    /// is told from a node that is outside the rule: the first is a binary from
    /// before the registry, and neither may write per-cell objects while the
    /// registry's gate is open.
    #[serde(default)]
    pub registry: bool,
    pub resident_cells: usize,
    pub host_websockets: usize,
    pub rss_bytes: u64,
    /// The allocator-adjusted RSS fallback, published next to `rss_bytes` so a
    /// gap between the two is visible.
    ///
    /// `None` means the node did not report it, which a node before this field
    /// existed does not. That is not the same as zero, and a consumer that
    /// ranks nodes must not read a silent zero as the emptiest node in the
    /// fleet for the length of a rolling upgrade.
    #[serde(default)]
    pub in_use_bytes: Option<u64>,
    /// The cgroup working set (`memory.current - inactive_file`).
    #[serde(default)]
    pub cgroup_working_set_bytes: Option<u64>,
    /// The complete cgroup charge from `memory.current`.
    #[serde(default)]
    pub cgroup_current_bytes: Option<u64>,
    pub cpu_percent_x100: u64,
    pub open_fds: u64,
    pub fd_limit: u64,
    pub pressured: bool,
    /// Every configured memory measurement is below its low watermark. `None`
    /// means that a peer predates this field.
    #[serde(default)]
    pub memory_headroom: Option<bool>,
    pub shed_cells: u64,
    /// Cold demand queued behind the activation ceiling. Zero in steady
    /// state; positive only while a restore burst saturates the node, so a
    /// rollout waits it out before it restarts the next node.
    #[serde(default)]
    pub restoring: u64,
    /// An operator paused balancing here (`POST /rebalance/pause`). `None`
    /// from a node that predates the switch, which reads as not paused.
    #[serde(default)]
    pub rebalance_paused: Option<bool>,
    /// The node is draining. `None` from a node that predates the field.
    #[serde(default)]
    pub draining: Option<bool>,
    /// The node hosts no cells (`max_resident = 0`), so no peer hands it
    /// one. `None` from a node that predates the field, which reads as a
    /// node that hosts cells.
    #[serde(default)]
    pub ingress_only: Option<bool>,
    /// The running containers this node holds, per class. Peers sum this
    /// across the fleet sample to enforce a class's `max_instances`. Absent
    /// from a node with no running container, and from one that predates the
    /// field, both of which read as no containers.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub container_instances: std::collections::BTreeMap<String, u64>,
}

/// A node record older than this is not worth reading. Three lease
/// lifetimes, floored, so a fleet with a short TTL does not discard records
/// a slow renewal would have refreshed.
const CAPACITY_RECORD_RECENCY_FLOOR_MS: u64 = 60_000;

fn capacity_record_is_recent(last_modified_secs: i64, now_ms: u64, lease_ttl_ms: u64) -> bool {
    let window_ms = lease_ttl_ms
        .saturating_mul(3)
        .max(CAPACITY_RECORD_RECENCY_FLOOR_MS);
    last_modified_secs >= (now_ms.saturating_sub(window_ms) / 1_000) as i64
}

pub fn now_ms() -> u64 {
    crate::asyncrt::wall_ms().max(0) as u64
}

/// Why a node-lease conditional write did not apply.
///
/// The core decides from this class alone, so the class is a variant and
/// not a flag beside one error type: every failure on this lane has to
/// name which one it is, and a guard added later cannot inherit the
/// wrong answer by saying nothing.
///
/// [`Self::NotCommitted`] means the record in the store still holds what
/// the prior attempt left: either no request byte reached the store, or
/// the store answered in a way that proves it wrote no object. The core
/// keeps its prior authority and retries with the ETag it already has.
/// [`Self::Ambiguous`] means the request reached the store, or can have,
/// so only a readback decides what the record now holds. Ambiguous is the
/// safe default of the two: it costs a readback round trip out of the
/// remaining authority, while a wrong `NotCommitted` sends the next
/// attempt in with a stale ETag.
#[derive(Debug)]
pub enum LeaseCasError {
    NotCommitted(anyhow::Error),
    Ambiguous(anyhow::Error),
}

impl LeaseCasError {
    pub fn error(&self) -> &anyhow::Error {
        match self {
            Self::NotCommitted(error) | Self::Ambiguous(error) => error,
        }
    }

    pub fn into_error(self) -> anyhow::Error {
        match self {
            Self::NotCommitted(error) | Self::Ambiguous(error) => error,
        }
    }
}

impl std::fmt::Display for LeaseCasError {
    /// Forwards the formatter, so `{:#}` still prints anyhow's context
    /// chain — the reason a lease-CAS log line names its cause.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self.error(), f)
    }
}

/// How long a node refuses a cell whose record it found lost before it reads
/// the bucket again. A due alarm of a dormant cell retries its wake every
/// 100 ms, and a draining donor retries a handoff every 250 ms, so without a
/// hold a lost record costs two GETs and a LIST, and one stderr line, per
/// retry until an operator repairs it. The hold stays below the default 25 s
/// no-progress window of a shutdown handoff and the default 60 s wake scan,
/// so a repair takes effect well within either.
pub(crate) const LOST_RECORD_RECHECK_MS: u64 = 10_000;

/// How long the answer to "may a `Grant` be appended" holds.
const MARKS_GATE_MS: u64 = 5_000;

/// How old the answer about the leases may be when a session grants an id. Shorter
/// than the judging cache: an older build whose lease appeared since must close
/// the grant gate within a second, while one read still serves every id granted
/// in that second.
const GRANT_LEASES_MAX_AGE_MS: u64 = 1_000;

/// How long one read of every live lease may take. A read that takes longer
/// publishes format 0, so the callers waiting on it decline.
const RECORDS_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// How long a caller that needs a read that began after it arrived waits for
/// it: the read in flight when it arrived, and then its own.
const RECORDS_FRESH_WAIT_MS: u64 = 6_000;

/// The reads of one gate of leases (the records gate, the marks gate). They run
/// in tasks of their own, one at a time, so a caller that is cancelled or gives
/// up does not take its read with it. `A` is what a read answers.
struct GateReads<A> {
    /// The newest answer and when its read began. The kept answer that a caller
    /// takes without a read of its own.
    gate: Arc<std::sync::Mutex<(u64, A)>>,
    /// How many reads have begun.
    started: AtomicU64,
    /// The number of the last read that published.
    done: tokio::sync::watch::Sender<u64>,
    /// Decides which read a caller joins or starts.
    start: std::sync::Mutex<()>,
    /// The answers of the last few reads, by number. A caller that waited for
    /// read N takes N's answer, not whatever a later read has since written to
    /// the shared gate: reads run one at a time, so a later one can publish
    /// before the caller is scheduled, and it may have failed. The flag says
    /// whether the read really observed the leases: a read that failed or timed
    /// out answers no, but says nothing about the leases.
    recent: std::sync::Mutex<std::collections::VecDeque<(u64, u64, A, bool)>>,
}

/// How many published reads are kept for the callers that waited for them.
const RECORDS_RECENT_KEPT: usize = 16;

impl<A: Clone> GateReads<A> {
    fn new(gate: Arc<std::sync::Mutex<(u64, A)>>) -> Self {
        Self {
            gate,
            started: AtomicU64::new(0),
            done: tokio::sync::watch::channel(0).0,
            start: std::sync::Mutex::new(()),
            recent: std::sync::Mutex::default(),
        }
    }

    /// Publish read `seq`: its answer to the gate and the ring, then its number.
    /// `real` is false for a read that failed or ran past its bound.
    fn publish(&self, seq: u64, began: u64, answer: A, real: bool) {
        *self.gate.lock().unwrap() = (began, answer.clone());
        {
            let mut recent = self.recent.lock().unwrap();
            if recent.len() == RECORDS_RECENT_KEPT {
                recent.pop_front();
            }
            recent.push_back((seq, began, answer, real));
        }
        self.done.send_replace(seq);
    }

    /// The `(began, answer)` of read `seq`, or of the newest read when it has
    /// left the ring (only a caller that was not scheduled for sixteen reads).
    ///
    /// A later read that really observed the leases and said no beats the answer
    /// of `seq`: `overrule` folds each such answer into it. A later read that
    /// failed is not folded in, it says nothing about the leases.
    fn answer_of(&self, seq: u64, overrule: impl Fn(&mut A, &A)) -> (u64, A) {
        let recent = self.recent.lock().unwrap();
        let Some((_, began, own, _)) = recent.iter().find(|(number, ..)| *number == seq) else {
            return self.gate.lock().unwrap().clone();
        };
        let mut answer = own.clone();
        for (_, _, later, _) in recent
            .iter()
            .filter(|(number, _, _, real)| *number > seq && *real)
        {
            overrule(&mut answer, later);
        }
        (*began, answer)
    }

    /// Answer a caller from the kept answer, or from a read: the one in flight,
    /// or one that `begin` starts in a task of its own. `fresh` takes only a read
    /// that began after the caller arrived. `judge` turns the answer of the read
    /// the caller waited for, with when it began, into the caller's answer, or
    /// `None` when that read does not answer the caller's question (another
    /// ensemble), and the caller waits for the next. `None` also when the
    /// caller's bound of `wait_ms` runs out first: the caller declines.
    async fn ask<R>(
        &self,
        fresh: bool,
        wait_ms: u64,
        kept: impl Fn() -> Option<R>,
        begin: impl Fn(u64),
        overrule: impl Fn(&mut A, &A),
        judge: impl Fn(u64, A) -> Option<R>,
    ) -> Option<R> {
        let arrival_seq = self.started.load(Ordering::SeqCst);
        if let Some(answer) = kept() {
            return Some(answer);
        }
        let deadline = crate::asyncrt::mono_ms() + wait_ms;
        let mut done = self.done.subscribe();
        loop {
            // The read this caller needs: one that began after it arrived if it
            // must be fresh, any that is in flight otherwise; started now when
            // there is none.
            let (target, needed) = {
                let _start = self.start.lock().unwrap();
                let started = self.started.load(Ordering::SeqCst);
                let in_flight = started > *done.borrow();
                if fresh && started > arrival_seq {
                    (arrival_seq + 1, true)
                } else if in_flight {
                    (started, !fresh)
                } else if let Some(answer) = kept() {
                    return Some(answer);
                } else {
                    self.started.store(started + 1, Ordering::SeqCst);
                    begin(started + 1);
                    (started + 1, true)
                }
            };
            let wait = deadline.saturating_sub(crate::asyncrt::mono_ms());
            let finished = crate::asyncrt::timeout(
                std::time::Duration::from_millis(wait),
                done.wait_for(|finished| *finished >= target),
            )
            .await;
            if !matches!(finished, Ok(Ok(_))) {
                return None;
            }
            if needed {
                let (began, answer) = self.answer_of(target, &overrule);
                if let Some(answer) = judge(began, answer) {
                    return Some(answer);
                }
            }
        }
    }
}

/// Answers the members of the installed ensemble, as `(node, generation)`.
type EnsembleMembers = Box<dyn Fn() -> Vec<(String, String)> + Send + Sync>;

/// The separator in a member key that names a process: `node`, then `generation`.
/// Control characters are not part of a node name or a generation.
const MEMBER_KEY_SEPARATOR: char = '\u{1f}';

/// How the marks gate names a member of an ensemble whose process matters.
fn member_key(node: &str, generation: &str) -> String {
    format!("{node}{MEMBER_KEY_SEPARATOR}{generation}")
}

/// The node of a member key, and the generation it names when it names one.
fn split_member_key(key: &str) -> (&str, Option<&str>) {
    match key.split_once(MEMBER_KEY_SEPARATOR) {
        Some((node, generation)) => (node, Some(generation)),
        None => (key, None),
    }
}

/// What a read of the members' leases answers for the marks gate.
#[derive(Clone, Default)]
struct MarksAnswer {
    /// Every member is live and advertises the format.
    allowed: bool,
    /// The members the read was for.
    ensemble: Vec<String>,
    /// The soonest expiry of the leases it saw: the answer is not kept past it.
    soonest: u64,
}

/// How long a caller of the marks gate waits for a read of the members' leases:
/// the bound of the read itself and a margin. Past it the caller declines.
const MARKS_WAIT_MS: u64 = RECORDS_READ_TIMEOUT.as_millis() as u64 + 500;

/// The answer is read again in the background when it is this old, so that a grant
/// finds one younger than [`GRANT_LEASES_MAX_AGE_MS`]; and for this long after the
/// last grant was asked.
const GRANT_GATE_REFRESH_AFTER_MS: u64 = 300;
const GRANT_GATE_KEEP_WARM_MS: u64 = 2_000;

/// How long a record waits for the fleet proof of its `Grant`
/// (`CELLD_LAZY_BIRTH_PROOF_WAIT_MS`, 10 s by default).
/// The longest a request in `shadow` waits for the proof of a grant.
const SHADOW_PROOF_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

/// How long a request for an id decided as a birth waits for an ensemble that can
/// prove its mark, when the one that could has gone since: about the time that
/// the node log needs to replace a member and for the new ensemble to settle
/// (`PROVING_SETTLE_MS`). A test shortens it.
fn birth_ensemble_wait() -> std::time::Duration {
    #[cfg(test)]
    {
        let ms = BIRTH_ENSEMBLE_WAIT_OVERRIDE_MS.load(Ordering::SeqCst);
        if ms != 0 {
            return std::time::Duration::from_millis(ms);
        }
    }
    std::time::Duration::from_millis(3_500)
}

#[cfg(test)]
static BIRTH_ENSEMBLE_WAIT_OVERRIDE_MS: AtomicU64 = AtomicU64::new(0);

/// How long a request for an id decided as a birth may spend on the ensemble and
/// on the proof of its mark together: less than the 15 s after which the core
/// gives a claim up and reads the record back.
fn birth_claim_budget() -> std::time::Duration {
    #[cfg(test)]
    {
        let ms = BIRTH_BUDGET_OVERRIDE_MS.load(Ordering::SeqCst);
        if ms != 0 {
            return std::time::Duration::from_millis(ms);
        }
    }
    std::time::Duration::from_secs(11)
}

#[cfg(test)]
static BIRTH_BUDGET_OVERRIDE_MS: AtomicU64 = AtomicU64::new(0);

fn mark_proof_wait() -> std::time::Duration {
    std::time::Duration::from_millis(
        std::env::var("CELLD_LAZY_BIRTH_PROOF_WAIT_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(10_000),
    )
}

/// The production-compatible conditional object store used by ownership
/// effects. A failed write is reported to the core as ambiguous unless the
/// store definitively returned HTTP 412, or the attempt provably wrote no
/// object. See [`LeaseCasError`].
pub struct BucketOwnership {
    bucket: Bucket,
    lease_bucket: Bucket,
    node: String,
    probe_public_key: String,
    live: Arc<LiveLoad>,
    lease_ttl_ms: u64,
    /// The shared fleet sample's interval and maximum age, the balancing
    /// interval in production. Placement and recruitment read the sample
    /// through it so a burst of either costs one GET each, not a fleet scan.
    fleet_sample_ms: u64,
    /// The full folded log object this node's OWN lease record carries,
    /// tagged with a publish sequence.
    /// Renewals snapshot (seq, object) ONCE when they serialize the wire
    /// body, and the applied notification reports the seq of the body
    /// that actually landed — never a re-read of this slot. A confirmation
    /// must carry the identity of the write it confirms.
    own_log: std::sync::Mutex<(u64, Option<NodeLogWire>)>,
    /// Every APPLIED write of our own lease record, as (etag, the publish
    /// seq its body carried). A waiter that published seq S is satisfied
    /// only by applied seq >= S; combined with the OwnLog write lock
    /// (one publish outstanding at a time), >= S implies the applied body
    /// IS the waiter's object.
    applied: tokio::sync::watch::Sender<(String, u64)>,
    /// Each cell whose record this node found lost, with the monotonic time
    /// at which its hold ends. See [`LOST_RECORD_RECHECK_MS`].
    lost_records: std::sync::Mutex<std::collections::BTreeMap<String, u64>>,
    /// The fleet directory of cells with LTX, when this node writes LTX. It
    /// only shadows the lost-record listing; see [`Self::directory_answer`].
    cell_directory: Option<Arc<crate::cell_directory::CellDirectory>>,
    directory_answers: DirectoryAnswers,
    /// The birth registry, which only shadows the lost-record listing.
    registry: Option<Arc<crate::registry::Registry>>,
    registry_answers: RegistryAnswers,
    /// Claims and own-record writes wait on this until the registry's gate is
    /// closed, on a node outside its writer rule.
    gate_hold: &'static crate::registry_seed::GateHold,
    /// The first-form record that the next conditional write of a cell carries.
    pub(crate) k5: crate::session_reader::K5Plans,
    /// The epoch at which the reader rules said a cell is claimed.
    pub(crate) expected: crate::session_reader::Expected,
    /// The record the claim path last read of each cell, which its replacement
    /// carries the two fields of the claim marker from.
    seen_records: SeenRecords,
    /// The claim marker's nonce of each cell that this process confirmed, so that
    /// the wake of a cell whose record still says `claim` does not read the marker
    /// again. A marker never changes, so a hit is safe; a miss costs one read.
    confirmed_claims: std::sync::Mutex<std::collections::HashMap<String, String>>,
    /// The cells whose backfill failed and was logged, so each is logged once.
    backfill_failed: std::sync::Mutex<std::collections::HashSet<String>>,
    /// The latest shared fleet sample's verdict on the claim marker: the instant
    /// the sample was taken (wall milliseconds) and whether every live lease in it
    /// writes the marker. See [`Self::skips_reads_of_fresh_id`].
    marker_fleet: std::sync::Mutex<(u64, bool)>,
    /// Whether the leases of an ensemble carry the capability, and when that was
    /// read, for which members: at most every [`MARKS_GATE_MS`]. Liveness is not
    /// cached; see `ensemble_live`.
    marks_gate: Arc<std::sync::Mutex<(u64, MarksAnswer)>>,
    /// The reads of the marks gate: one at a time, in a task of their own with a
    /// bound, so a stalled read declines its callers and never queues them.
    marks: Arc<GateReads<MarksAnswer>>,
    /// Whether the node log has an installed ensemble that proves marks now: the
    /// state the ship loop proves with. Set once by the process that owns the log;
    /// without it the stored log record alone decides.
    ensemble_live: std::sync::OnceLock<Box<dyn Fn() -> bool + Send + Sync>>,
    /// The members of the installed ensemble, each with the generation of the
    /// process whose lease named it. The ship gate compares generations, so the
    /// grant gate must too. Set once, beside `ensemble_live`.
    ensemble_members: std::sync::OnceLock<EnsembleMembers>,
    /// Members of the installed ensemble whose lease, as the grant gate read it,
    /// now names another process (the member restarted): `(node, generation the
    /// ensemble names)`. The node log takes them to form the ensemble again.
    replaced_members: Arc<std::sync::Mutex<std::collections::BTreeSet<(String, String)>>>,
    /// What the last refresh read of each member's lease: its process
    /// generation (the identity of the lease), whether it can read marks, when
    /// it was read and when it expires. Consulted at ship time; never filled
    /// there.
    member_caps: Arc<std::sync::Mutex<std::collections::HashMap<String, MemberCap>>>,
    /// When (monotonic ms, 0 for never) the answers of the members were last
    /// needed: by a grant that asked whether its ensemble can prove a mark, or by
    /// a round of the ship loop that had marks to carry. The refresh reads only
    /// while that is recent or a mark waits.
    cap_need: std::sync::atomic::AtomicU64,
    /// The members of rounds that the ship loop asked about, so that the refresh
    /// reads their leases too.
    wanted_members: std::sync::Mutex<std::collections::BTreeSet<String>>,
    /// A pause before each lease read, so a test can make the reads slow.
    #[cfg(test)]
    lease_read_delay: std::sync::Mutex<std::time::Duration>,
    /// The same before the read of a session chunk on the claim path.
    #[cfg(test)]
    chunk_read_delay: std::sync::Mutex<std::time::Duration>,
    /// The same for the capability of every live lease, for the records that an
    /// older build would misread.
    /// The lowest session format among the live leases, with the time it was read.
    records_gate: Arc<std::sync::Mutex<(u64, u32)>>,
    /// The reads of the records gate.
    records: Arc<GateReads<u32>>,
    /// How many lists and lease reads the gates made, for the tests of the single
    /// flight.
    lease_reads: Arc<AtomicU64>,
    lease_lists: Arc<AtomicU64>,
    /// When a session last asked whether it may grant, for the refresh that keeps
    /// the answer warm. 0: never.
    last_grant_ask: std::sync::atomic::AtomicU64,
}

/// How often the fleet directory answered a claim guard, by its answer and by
/// whether the listing beside it found LTX. `New` with LTX found counts a
/// cell whose first claim raced on another node as well as a lost record; the
/// guard's re-read of the record tells them apart after the count.
#[derive(Debug, Default)]
pub(crate) struct DirectoryAnswers {
    counts: [[AtomicU64; 2]; 3],
}

impl DirectoryAnswers {
    fn record(&self, answer: celld_logic::cell_directory::DirectoryAnswer, ltx_found: bool) {
        use celld_logic::cell_directory::DirectoryAnswer;
        let row = match answer {
            DirectoryAnswer::New => 0,
            DirectoryAnswer::Exists => 1,
            DirectoryAnswer::Unknown => 2,
        };
        self.counts[row][usize::from(ltx_found)].fetch_add(1, Ordering::Relaxed);
    }

    fn to_json(&self) -> serde_json::Value {
        let pair = |row: &[AtomicU64; 2]| {
            serde_json::json!({
                "no_ltx": row[0].load(Ordering::Relaxed),
                "ltx": row[1].load(Ordering::Relaxed),
            })
        };
        serde_json::json!({
            "new": pair(&self.counts[0]),
            "exists": pair(&self.counts[1]),
            "unknown": pair(&self.counts[2]),
        })
    }
}

/// What the claim guard found beside the registry's lookup of the same cell.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ShadowVerdict {
    /// The listing found LTX.
    pub listed: bool,
    pub list_us: u64,
    /// The record was still absent after the listing found LTX.
    pub lost: bool,
}

/// How often the birth registry answered a claim guard, by its answer and by
/// whether the listing beside it found LTX, with the latencies of both.
#[derive(Debug, Default)]
pub(crate) struct RegistryAnswers {
    counts: [[AtomicU64; 2]; 3],
    mismatches: AtomicU64,
    lookup_us: LatencyHistogram,
    list_us: LatencyHistogram,
}

/// Latencies in microseconds by power-of-two bucket: bucket `i` holds values
/// below `2^i`, the last one everything above. Fixed size, no lock.
#[derive(Debug)]
struct LatencyHistogram {
    buckets: [AtomicU64; 32],
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl LatencyHistogram {
    fn record(&self, micros: u64) {
        let at = (u64::BITS - micros.leading_zeros()).min(31) as usize;
        self.buckets[at].fetch_add(1, Ordering::Relaxed);
    }

    /// The upper bound, in microseconds, of the bucket the `p`th percentile
    /// falls in, or `None` with no samples.
    fn percentile(counts: &[u64], p: f64) -> Option<u64> {
        let total: u64 = counts.iter().sum();
        if total == 0 {
            return None;
        }
        let rank = ((total as f64) * p / 100.0).ceil().max(1.0) as u64;
        let mut seen = 0;
        for (at, count) in counts.iter().enumerate() {
            seen += count;
            if seen >= rank {
                return Some(1_u64 << at);
            }
        }
        None
    }

    fn to_json(&self) -> serde_json::Value {
        let counts: Vec<u64> = self
            .buckets
            .iter()
            .map(|bucket| bucket.load(Ordering::Relaxed))
            .collect();
        serde_json::json!({
            "count": counts.iter().sum::<u64>(),
            "p50_us": Self::percentile(&counts, 50.0),
            "p99_us": Self::percentile(&counts, 99.0),
            "buckets_log2_us": counts,
        })
    }
}

impl RegistryAnswers {
    fn record(
        &self,
        answer: celld_logic::lost_record::Answer,
        ltx_found: bool,
        lookup_us: u64,
        list_us: u64,
    ) {
        use celld_logic::lost_record::Answer;
        let row = match answer {
            Answer::New => 0,
            Answer::Exists(_) => 1,
            Answer::Unknown(_) => 2,
        };
        self.counts[row][usize::from(ltx_found)].fetch_add(1, Ordering::Relaxed);
        self.lookup_us.record(lookup_us);
        self.list_us.record(list_us);
    }

    fn to_json(&self) -> serde_json::Value {
        let pair = |row: &[AtomicU64; 2]| {
            serde_json::json!({
                "no_ltx": row[0].load(Ordering::Relaxed),
                "ltx": row[1].load(Ordering::Relaxed),
            })
        };
        serde_json::json!({
            "new": pair(&self.counts[0]),
            "exists": pair(&self.counts[1]),
            "unknown": pair(&self.counts[2]),
            "mismatches": self.mismatches.load(Ordering::Relaxed),
            "lookup_us": self.lookup_us.to_json(),
            "list_us": self.list_us.to_json(),
        })
    }
}

/// What this node currently looks like, for peers deciding where to place a
/// cell. The executor owns these numbers and publishes them on every lease
/// renewal; nothing here decides anything locally.
pub fn set_node_load(load: std::sync::Arc<LiveLoad>) {
    crate::asyncrt::services().set_node_load(load);
}

/// Pause or resume balancing on this node. False when nothing publishes
/// load (no bucket), which is also when there is no fleet to balance.
pub fn set_rebalance_paused(paused: bool) -> bool {
    crate::asyncrt::services()
        .node_load()
        .map(|load| {
            load.rebalance_paused
                .store(paused, std::sync::atomic::Ordering::Relaxed)
        })
        .is_some()
}

/// Is this node over a resource ceiling and recovering? False when nothing
/// publishes load (no bucket), which is also when there is no pressure
/// sampler to say otherwise.
pub fn node_is_shedding() -> bool {
    crate::asyncrt::services()
        .node_load()
        .is_some_and(|load| load.pressured.load(std::sync::atomic::Ordering::Relaxed))
}

#[derive(Debug, Default)]
pub struct LiveLoad {
    /// Keep telemetry together: a torn RSS/in-use pair reads as allocator retention.
    sample: Mutex<Option<HostMetricsSample>>,
    pub owned_cells: AtomicUsize,
    /// False until the actor has confirmed every record on its own disk
    /// after a start. The lease publishes no owned count until then, so a
    /// peer never balances against a node that only looks empty.
    pub ownership_confirmed: AtomicBool,
    /// Zero until the actor installs the configured weight, and published
    /// as absent until then, so a peer never balances against a default.
    pub placement_weight: AtomicU64,
    pub resident_cells: AtomicUsize,
    pub host_websockets: AtomicUsize,
    pub pressured: AtomicBool,
    /// Stricter than not pressured: the last sample cleared every resume line.
    pub memory_headroom: AtomicBool,
    /// Cells shed since this process started. Monotonic, and only ever read
    /// by a human or a diagnostic -- placement uses the levels, not the rate.
    pub shed_cells: AtomicU64,
    /// Cold demand queued behind the activation ceiling, republished on every
    /// lease renewal for a rollout to pace on.
    pub restoring: AtomicU64,
    /// Set by `POST /rebalance/pause`. Published in the lease, where one
    /// paused node stops every donor in the fleet.
    pub rebalance_paused: AtomicBool,
    /// Set for the rest of the process once a drain begins, so a peer never
    /// hands a cell to a node that is giving its own away.
    pub draining: AtomicBool,
    /// Set for the rest of the process once a graceful stop begins, of either
    /// kind. A preserved stop gives no cell away, so the core never sets
    /// `draining` for it, yet the process stops answering its followers' peers
    /// all the same. The lease publishes it as `draining`, so that a node that
    /// recruits log members stops naming this one before it exits.
    pub stopping: AtomicBool,
    /// Set once from the configured residency; the node hosts no cells.
    pub ingress_only: AtomicBool,
}

impl LiveLoad {
    pub fn store_sample(&self, sample: HostMetricsSample) {
        *self.sample.lock().unwrap() = Some(sample);
    }

    /// The stored sample, or `None` before the first one arrives.
    pub(crate) fn stored_sample(&self) -> Option<HostMetricsSample> {
        *self.sample.lock().unwrap()
    }

    pub(crate) fn sample(&self) -> HostMetricsSample {
        self.sample.lock().unwrap().unwrap_or_default()
    }
}

impl BucketOwnership {
    /// Creates an adapter with an isolated lease pool and the process key
    /// advertised for challenge-bound direct probes.
    pub fn new(
        bucket: Bucket,
        lease_bucket: Bucket,
        node: String,
        probe_public_key: String,
    ) -> Self {
        let marks_gate = Arc::new(std::sync::Mutex::new((0, MarksAnswer::default())));
        let records_gate = Arc::new(std::sync::Mutex::new((0, 0)));
        Self {
            bucket,
            lease_bucket,
            node,
            probe_public_key,
            live: Arc::new(LiveLoad::default()),
            lease_ttl_ms: 0,
            fleet_sample_ms: 5_000,
            own_log: std::sync::Mutex::new((0, None)),
            applied: tokio::sync::watch::channel((String::new(), 0)).0,
            lost_records: std::sync::Mutex::default(),
            cell_directory: None,
            directory_answers: DirectoryAnswers::default(),
            registry: None,
            registry_answers: RegistryAnswers::default(),
            gate_hold: crate::registry_seed::hold(),
            k5: crate::session_reader::K5Plans::default(),
            expected: crate::session_reader::Expected::default(),
            seen_records: SeenRecords::default(),
            confirmed_claims: std::sync::Mutex::default(),
            backfill_failed: std::sync::Mutex::default(),
            marker_fleet: std::sync::Mutex::new((0, false)),
            marks_gate: marks_gate.clone(),
            marks: Arc::new(GateReads::new(marks_gate)),
            ensemble_live: std::sync::OnceLock::new(),
            ensemble_members: std::sync::OnceLock::new(),
            replaced_members: Arc::default(),
            member_caps: Arc::default(),
            cap_need: std::sync::atomic::AtomicU64::new(0),
            wanted_members: std::sync::Mutex::default(),
            #[cfg(test)]
            lease_read_delay: std::sync::Mutex::new(std::time::Duration::ZERO),
            #[cfg(test)]
            chunk_read_delay: std::sync::Mutex::new(std::time::Duration::ZERO),
            records_gate: records_gate.clone(),
            records: Arc::new(GateReads::new(records_gate)),
            lease_reads: Arc::new(AtomicU64::new(0)),
            lease_lists: Arc::new(AtomicU64::new(0)),
            last_grant_ask: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Use another hold than the process's, for a test that must not hold every
    /// other claim in the process.
    #[cfg(test)]
    pub(crate) fn with_gate_hold(mut self, hold: &'static crate::registry_seed::GateHold) -> Self {
        self.gate_hold = hold;
        self
    }

    pub fn with_registry(mut self, registry: Option<Arc<crate::registry::Registry>>) -> Self {
        self.registry = registry;
        self
    }

    pub fn with_cell_directory(
        mut self,
        directory: Option<Arc<crate::cell_directory::CellDirectory>>,
    ) -> Self {
        self.cell_directory = directory;
        self
    }

    /// The lease lifetime this fleet renews on, used to decide which node
    /// records are still worth reading.
    pub fn with_fleet_sample_ms(mut self, sample_ms: u64) -> Self {
        self.fleet_sample_ms = sample_ms;
        self
    }

    pub fn with_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.lease_ttl_ms = ttl_ms;
        self
    }

    pub fn lease_ttl_ms(&self) -> u64 {
        self.lease_ttl_ms
    }

    /// The store's own transport, shared with the log tier. A fresh client
    /// costs tens of milliseconds of rustls setup at boot, and boot speed is
    /// load-bearing: the clean-reload resume window is the predecessor's
    /// remaining lease TTL, and two extra client constructions can consume
    /// enough of a short lease to prevent a clean reload.
    pub fn bucket_client(&self) -> Bucket {
        self.bucket.clone()
    }

    /// The counters this node publishes to its peers.
    pub fn live(&self) -> Arc<LiveLoad> {
        self.live.clone()
    }

    /// The storage scheme this adapter coordinates through (`s3` or `gs`),
    /// for the startup banner.
    pub fn storage_scheme(&self) -> &'static str {
        self.bucket.scheme()
    }

    /// Stable identity for this exact lease-writing process.
    pub fn process_generation(&self) -> Option<&str> {
        (!self.probe_public_key.is_empty()).then_some(self.probe_public_key.as_str())
    }

    /// The one way to read the ownership record of a cell. Every reader goes
    /// through here and says which reader it is, so a rule about what a record
    /// means for that reader has one place to live.
    pub async fn resolve_owner(
        &self,
        cell: &str,
        reader: RecordReader,
    ) -> anyhow::Result<Option<OwnerRecord>> {
        Ok(self
            .resolve_owner_form(cell, reader)
            .await?
            .map(|(record, _)| record))
    }

    /// [`Self::resolve_owner`] with the form of the record beyond its node,
    /// epoch and `by`.
    pub(crate) async fn resolve_owner_form(
        &self,
        cell: &str,
        reader: RecordReader,
    ) -> anyhow::Result<Option<(OwnerRecord, OwnerForm)>> {
        // Nothing depends on the reader yet.
        let _ = reader;
        self.fetch_owner_form(cell).await
    }

    async fn fetch_owner_form(
        &self,
        cell: &str,
    ) -> anyhow::Result<Option<(OwnerRecord, OwnerForm)>> {
        let key = format!("cells/{cell}/own.json");
        let Some((owner, etag)) = load_json::<OwnerWireOwned>(&self.bucket, &key).await? else {
            return Ok(None);
        };
        let form = OwnerForm {
            nonce: owner.nonce,
            over: owner.over,
            leave: owner.leave,
            birth: owner.birth,
            claim: owner.claim,
            marked: owner.marked,
        };
        let record = OwnerRecord {
            node: (!owner.node.is_empty()).then_some(owner.node),
            epoch: owner.epoch,
            by: owner.by,
            etag,
        };
        Ok(Some((record, form)))
    }

    /// What the bucket holds under `cells/<cell>/ltx/`: nothing, the claim marker
    /// only, or LTX. LTX exists only under an epoch that a claim opened, and the
    /// claim writes the ownership record first, so LTX proves that a record
    /// existed before the listing. So does the marker, which a first claim
    /// writes after its record. One listing of at most two objects answers: the
    /// marker sorts before every epoch prefix, and the first other object ends it.
    pub async fn ltx_listing(&self, cell: &str) -> anyhow::Result<Listing> {
        // The first object that is not the marker answers, so a cell with LTX
        // takes one name of the listing, as it did before the marker.
        let names = self
            .bucket
            .list_names(&format!("cells/{cell}/ltx"), 2, |name| {
                name != claim_marker::MARKER_NAME
            })
            .await?;
        Ok(Listing::classify(names.iter().map(String::as_str)))
    }

    fn marker_key(cell: &str) -> String {
        format!("cells/{cell}/ltx/{}", claim_marker::MARKER_NAME)
    }

    /// The create-only write of the marker. `true`: it applied.
    async fn write_marker(&self, cell: &str, nonce: &str, epoch: u64) -> anyhow::Result<bool> {
        let body = serde_json::to_vec(&MarkerWire {
            v: 1,
            nonce,
            node: &self.node,
            epoch,
        })?;
        Ok(self
            .bucket
            .put_cas(&Self::marker_key(cell), body, None)
            .await?
            .is_some())
    }

    fn remember_claim(&self, cell: &str, nonce: &str) {
        let mut confirmed = self.confirmed_claims.lock().unwrap();
        if confirmed.len() >= CONFIRMED_CLAIMS_CAP {
            confirmed.clear();
        }
        confirmed.insert(cell.to_string(), nonce.to_string());
    }

    fn claim_confirmed(&self, cell: &str, nonce: &str) -> bool {
        self.confirmed_claims
            .lock()
            .unwrap()
            .get(cell)
            .is_some_and(|confirmed| confirmed == nonce)
    }

    /// Compare the marker with the nonce of a record's claim. An absent marker is
    /// written with that nonce, create-only: the claimer of the record stopped
    /// between its two writes. A failed read or write is an error; the claim is
    /// then settled by a read, and the check runs again. A claim that this
    /// process confirmed before is not read again.
    pub(crate) async fn confirm_marker(
        &self,
        cell: &str,
        nonce: &str,
        epoch: u64,
    ) -> anyhow::Result<MarkerCheck> {
        if self.claim_confirmed(cell, nonce) {
            return Ok(MarkerCheck::Proven);
        }
        crate::storage_counters::marker_event(crate::storage_counters::MarkerEvent::Read);
        let read = self.read_marker(&Self::marker_key(cell)).await?;
        let proven = match claim_marker::confirm(nonce, &read) {
            claim_marker::Confirm::Proven => true,
            claim_marker::Confirm::Refuse => false,
            // `confirm` reads a marker that is there or is not; only the write that
            // follows can be unsettled, and it is handled there.
            claim_marker::Confirm::Unsettled => unreachable!("confirm never says so"),
            claim_marker::Confirm::Finish => {
                let applied = self.write_marker(cell, nonce, epoch).await?;
                let after = if applied {
                    claim_marker::MarkerRead::Absent
                } else {
                    self.read_marker(&Self::marker_key(cell)).await?
                };
                let finished = claim_marker::finished(nonce, applied, &after);
                if finished == claim_marker::Confirm::Unsettled {
                    anyhow::bail!(
                        "the write of the claim marker of {cell} was rejected and it is absent"
                    );
                }
                let proven = finished == claim_marker::Confirm::Proven;
                if proven && applied {
                    crate::storage_counters::marker_event(
                        crate::storage_counters::MarkerEvent::Finished,
                    );
                }
                proven
            }
        };
        if proven {
            self.remember_claim(cell, nonce);
        }
        Ok(if proven {
            MarkerCheck::Proven
        } else {
            MarkerCheck::Refused
        })
    }

    /// The marker of a first claim, written right after its record. The marker
    /// holds the nonce, or the claim is refused: another claim wrote it.
    async fn write_claim_marker(
        &self,
        cell: &str,
        nonce: &str,
        epoch: u64,
    ) -> anyhow::Result<MarkerCheck> {
        let applied = self.write_marker(cell, nonce, epoch).await?;
        let after = if applied {
            claim_marker::MarkerRead::Absent
        } else {
            self.read_marker(&Self::marker_key(cell)).await?
        };
        match claim_marker::finished(nonce, applied, &after) {
            claim_marker::Confirm::Proven => {}
            claim_marker::Confirm::Unsettled => {
                anyhow::bail!(
                    "the write of the claim marker of {cell} was rejected and it is absent"
                )
            }
            _ => return Ok(MarkerCheck::Refused),
        }
        if applied {
            crate::storage_counters::marker_event(crate::storage_counters::MarkerEvent::Written);
        }
        self.remember_claim(cell, nonce);
        Ok(MarkerCheck::Proven)
    }

    /// The marker for a record that names neither field, which an older binary
    /// wrote. What is there already is fine: any marker is a trace of a claim. A
    /// rejected write is not "it exists" until a read shows an object.
    async fn backfill_marker(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        let applied = self
            .write_marker(cell, &crate::session_reader::new_nonce(), epoch)
            .await?;
        if applied {
            crate::storage_counters::marker_event(crate::storage_counters::MarkerEvent::Backfilled);
        } else if self.read_marker(&Self::marker_key(cell)).await?
            == claim_marker::MarkerRead::Absent
        {
            anyhow::bail!(
                "the backfill of the claim marker of {cell} was rejected and it is absent"
            );
        }
        Ok(())
    }

    /// The backfill of a claim over an existing, working cell, which must not stop
    /// the cell: a failure, or one that outlasts the bound of a step, goes on
    /// without `marked`, and the next claim tries again. Logged once for each cell.
    async fn backfill_or_go_on(&self, cell: &str, epoch: u64) -> bool {
        let done = crate::asyncrt::timeout(
            crate::session_reader::taker_step_wait(),
            self.backfill_marker(cell, epoch),
        )
        .await;
        let error = match done {
            Ok(Ok(())) => return true,
            Ok(Err(error)) => format!("{error:#}"),
            Err(_) => "it did not finish in time".to_owned(),
        };
        crate::storage_counters::marker_event(crate::storage_counters::MarkerEvent::BackfillFailed);
        let first = {
            let mut failed = self.backfill_failed.lock().unwrap();
            if failed.len() >= CONFIRMED_CLAIMS_CAP {
                failed.clear();
            }
            failed.insert(cell.to_owned())
        };
        if first {
            eprintln!(
                "celld could not write the claim marker of {cell}: {error}; the cell goes on \
                 without it and the next claim tries again"
            );
        }
        false
    }

    /// The fleet sample's verdict: at `view_ms`, every live lease writes the marker
    /// (`open`). A sample that could not be read is `open = false`. The answer is
    /// the verdict that was in force before.
    pub fn set_marker_fleet(&self, view_ms: u64, open: bool) -> bool {
        std::mem::replace(&mut *self.marker_fleet.lock().unwrap(), (view_ms, open)).1
    }

    /// Whether the latest sample is at most [`MARKER_FLEET_MAX_AGE_MS`] old and
    /// shows the marker on every live lease.
    fn marker_fleet_open(&self, now_ms: u64) -> bool {
        let (view_ms, open) = *self.marker_fleet.lock().unwrap();
        open && now_ms.saturating_sub(view_ms) <= MARKER_FLEET_MAX_AGE_MS
    }

    /// Whether the claim of this cell skips the read of its record and the listing
    /// of its `ltx/` prefix: an id that `newUniqueId` drew in this process less than
    /// five seconds ago, claimed for the first time, while every live lease writes
    /// the marker. The id has 128 random bits, so no record can be there but one
    /// that a claim made in those seconds wrote, and that claim left a marker that
    /// ours loses against; the create-only write of the record takes the place of
    /// the read. The id is taken, so a create that was rejected goes the ordinary
    /// way.
    ///
    /// One case is accepted: an older node joins the fleet, claims the id and loses
    /// its record, all within one sample. Without a recent sample, or with an older
    /// lease live, the claim reads and lists as it always did. A tagged id has its
    /// own rules.
    pub(crate) fn skips_reads_of_fresh_id(&self, cell: &str) -> bool {
        if crate::session::id_tag_of_scope(cell).is_some() {
            return false;
        }
        let Some(id) = cell
            .rsplit_once(':')
            .and_then(|(_, id)| crate::engine_api::decode_durable_object_id(id))
        else {
            return false;
        };
        if !self.marker_fleet_open(now_ms()) {
            return false;
        }
        let skipped = crate::fresh_ids::take(&id, crate::asyncrt::mono_ms());
        if skipped {
            crate::storage_counters::marker_event(crate::storage_counters::MarkerEvent::Skipped);
        }
        skipped
    }

    /// The session's chunk is the trace of the claim of this record, so the claim
    /// over it needs no marker.
    pub(crate) fn note_proof(&self, cell: &str, etag: &str) {
        self.seen_records.note_proof(cell, etag);
    }

    async fn read_marker(&self, key: &str) -> anyhow::Result<claim_marker::MarkerRead> {
        Ok(
            match load_json::<MarkerWireOwned>(&self.bucket, key).await? {
                None => claim_marker::MarkerRead::Absent,
                Some((marker, _)) => claim_marker::MarkerRead::Holds(marker.nonce),
            },
        )
    }

    /// Remember what the claim path read of a record, for the write that
    /// replaces it.
    pub(crate) fn note_record_read(
        &self,
        cell: &str,
        record: &OwnerRecord,
        form: &OwnerForm,
        confirmed: bool,
    ) {
        self.seen_records.set(
            cell,
            SeenRecord {
                etag: record.etag.clone(),
                epoch: record.epoch,
                marks: form.marks(),
                confirmed,
                proven: false,
                birth: form.birth,
                read_ms: crate::asyncrt::mono_ms(),
            },
        );
    }

    /// The refusal of a cell whose marker names another claim: held and logged
    /// like any lost record.
    pub(crate) fn refuse_marker(&self, cell: &str) {
        eprintln!(
            "celld ownership record lost: {cell}: the claim marker holds another claim; \
             refusing the cell for {} s. See the ownership record repair in docs/guarantees.md.",
            LOST_RECORD_RECHECK_MS / 1_000
        );
        crate::storage_counters::marker_event(crate::storage_counters::MarkerEvent::Refused);
        self.hold_lost_record(cell, crate::asyncrt::mono_ms());
    }

    /// What the fleet directory says about `cell`, or `None` on a node without
    /// one. A lookup this node's own registrations do not settle reads the
    /// freshness marker, which is cached, and the cell's partition, at most
    /// four more requests. The claim guard compares the answer with the listing
    /// and decides by the listing alone.
    pub(crate) async fn directory_answer(
        &self,
        cell: &str,
    ) -> Option<celld_logic::cell_directory::DirectoryAnswer> {
        let directory = self.cell_directory.as_ref()?;
        Some(directory.lookup(cell, crate::asyncrt::mono_ms()).await)
    }

    /// Start the birth registry's lookup of `cell` beside the claim's listing, or
    /// `None` on a node without one. The lookup runs detached, so the claim never
    /// waits for it; the claim sends its [`ShadowVerdict`] when it knows what the
    /// listing found, and the answer is counted then.
    pub(crate) fn start_registry_shadow(
        self: &Arc<Self>,
        cell: &str,
    ) -> Option<tokio::sync::oneshot::Sender<ShadowVerdict>> {
        let registry = self.registry.clone()?;
        let slot = registry.shadow_slot()?;
        let (verdict, arrived) = tokio::sync::oneshot::channel::<ShadowVerdict>();
        let (this, cell) = (self.clone(), cell.to_owned());
        let spawned = crate::asyncrt::mono_us();
        crate::asyncrt::spawn(async move {
            let _slot = slot;
            registry
                .counters
                .shadow_start_delay_us
                .record(crate::asyncrt::mono_us().saturating_sub(spawned));
            let result = registry
                .lookup_as(
                    &crate::registry_objects::key_of(&cell),
                    crate::registry::LookupKind::Shadow,
                )
                .await;
            tracing::debug!(
                gets = result.gets,
                bytes = result.bytes,
                micros = result.micros,
                "birth registry lookup"
            );
            // A claim that failed before it knew drops the sender: nothing to compare.
            let Ok(verdict) = arrived.await else {
                return;
            };
            this.record_registry_answer(
                result.answer,
                verdict.listed,
                result.micros,
                verdict.list_us,
            );
            let decision = celld_logic::lost_record::decide(
                false,
                Some(result.answer),
                celld_logic::lost_record::Packs::Absent,
                0,
            );
            if verdict.listed && decision == celld_logic::lost_record::Decision::ClaimNew {
                // `lost`: the record is still absent after the listing found LTX,
                // which is the gap that matters. Without it a first claim on
                // another node can have written the record in between.
                if verdict.lost {
                    this.record_registry_mismatch();
                }
                tracing::error!(
                    event = "registry_mismatch",
                    cell,
                    lost = verdict.lost,
                    "the birth registry called a cell new while its LTX exists"
                );
            }
        });
        Some(verdict)
    }

    /// Count one answer of the registry beside the listing of the same claim.
    pub(crate) fn record_registry_answer(
        &self,
        answer: celld_logic::lost_record::Answer,
        ltx_found: bool,
        lookup_us: u64,
        list_us: u64,
    ) {
        self.registry_answers
            .record(answer, ltx_found, lookup_us, list_us);
    }

    /// The registry called a cell new while its LTX exists and its record is
    /// still absent after a re-read: a record lost beside LTX that the registry
    /// did not know.
    pub(crate) fn record_registry_mismatch(&self) {
        self.registry_answers
            .mismatches
            .fetch_add(1, Ordering::Relaxed);
        if let Some(registry) = &self.registry {
            registry.counters.mismatches.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// This node recovered the node log of `node`: the registry may take the
    /// compactor role from it at once.
    pub(crate) fn note_node_recovered(&self, node: &str) {
        if let Some(registry) = &self.registry {
            registry.note_recovered(node);
        }
    }

    /// The registry's role, queue and counters, or `None` on a node without one.
    pub(crate) fn registry_state(&self) -> Option<serde_json::Value> {
        self.registry.as_ref().map(|registry| registry.state())
    }

    /// The registry answers counted so far, or `None` on a node without one.
    pub(crate) fn registry_answers(&self) -> Option<serde_json::Value> {
        self.registry
            .is_some()
            .then(|| self.registry_answers.to_json())
    }

    /// Count one answer of the directory beside the listing of the same claim.
    pub(crate) fn record_directory_answer(
        &self,
        answer: celld_logic::cell_directory::DirectoryAnswer,
        ltx_found: bool,
    ) {
        self.directory_answers.record(answer, ltx_found);
    }

    /// The answers counted so far, or `None` on a node without a directory.
    pub(crate) fn directory_answers(&self) -> Option<serde_json::Value> {
        self.cell_directory
            .is_some()
            .then(|| self.directory_answers.to_json())
    }

    /// Whether this node found the record of `cell` lost less than
    /// [`LOST_RECORD_RECHECK_MS`] ago. An ended hold is dropped, so the
    /// caller reads the bucket again.
    pub(crate) fn lost_record_held(&self, cell: &str, now_mono_ms: u64) -> bool {
        let mut lost = self.lost_records.lock().unwrap();
        match lost.get(cell) {
            Some(until) if now_mono_ms < *until => true,
            Some(_) => {
                lost.remove(cell);
                false
            }
            None => false,
        }
    }

    /// Hold a confirmed loss of the record of `cell`. Ended holds are dropped
    /// here as well, so the map keeps only the cells refused within the last
    /// hold interval.
    pub(crate) fn hold_lost_record(&self, cell: &str, now_mono_ms: u64) {
        let mut lost = self.lost_records.lock().unwrap();
        lost.retain(|_, until| now_mono_ms < *until);
        lost.insert(
            cell.to_string(),
            now_mono_ms.saturating_add(LOST_RECORD_RECHECK_MS),
        );
    }

    pub async fn read_node_lease(&self, owner: &str) -> anyhow::Result<Option<NodeLeaseRecord>> {
        load_node_lease(&self.bucket, owner).await
    }

    /// Read this process's authority record through the isolated lease pool.
    pub async fn read_self_node_lease(
        &self,
        owner: &str,
    ) -> anyhow::Result<Option<NodeLeaseRecord>> {
        let started_us = lease_request_started_us();
        let result = load_node_lease(&self.lease_bucket, owner).await;
        log_lease_request(
            "node_lease_read",
            format_args!("nodes/{owner}.json"),
            self.lease_bucket.scheme(),
            started_us,
            match &result {
                // The generation is the field that separates "our own record
                // came back" from "another writer's record came back", which
                // is the distinction a fence on a readback turns on.
                Ok(Some(record)) => LeaseRequestOutcome::Found {
                    generation: &record.generation,
                },
                Ok(None) => LeaseRequestOutcome::Missing,
                Err(error) => LeaseRequestOutcome::Error(error),
            },
        );
        result
    }

    /// Enumerate the fleet membership records used for advisory placement.
    /// The adapter owns pagination and bounded I/O concurrency; the core gets
    /// every decoded observation and owns all filtering and selection policy.
    pub async fn read_capacity_peers(&self) -> anyhow::Result<Vec<CapacityPeer>> {
        Ok(self
            .read_capacity_leases()
            .await?
            .into_iter()
            .map(NodeLeaseWire::into_capacity_peer)
            .collect())
    }

    async fn read_capacity_leases(&self) -> anyhow::Result<Vec<NodeLeaseWire>> {
        self.read_capacity_lease_bodies()
            .await?
            .iter()
            .map(|body| {
                serde_json::from_str(body.get()).with_context(|| {
                    format!(
                        "decode {}://{}/nodes/",
                        self.bucket.scheme(),
                        self.bucket.name
                    )
                })
            })
            .collect()
    }

    /// Every live lease record's body, checked to be JSON and nothing more.
    async fn read_capacity_lease_bodies(&self) -> anyhow::Result<Vec<Box<RawValue>>> {
        const READ_CONCURRENCY: usize = 16;
        let current_ms = now_ms();
        let mut nodes = Vec::new();
        for object in self.bucket.list("nodes/").await? {
            // A record nothing has rewritten in several lease lifetimes
            // belongs to a node that is not coming back. Skipping it here
            // is the difference between reading the live fleet and
            // reading every node that has ever run: the listing is what
            // the placement decision costs, and it is paid on every
            // unowned cell.
            if !capacity_record_is_recent(
                object.last_modified.timestamp(),
                current_ms,
                self.lease_ttl_ms,
            ) {
                continue;
            }
            let Some(node) = object
                .location
                .as_ref()
                .strip_prefix("nodes/")
                .and_then(|key| key.strip_suffix(".json"))
            else {
                continue;
            };
            if !node.is_empty() {
                nodes.push(node.to_string());
            }
        }
        nodes.sort();
        nodes.dedup();

        let mut reads = stream::iter(nodes.into_iter().map(|node| async move {
            let key = format!("nodes/{node}.json");
            Ok::<_, anyhow::Error>(
                load_json::<Box<RawValue>>(&self.bucket, &key)
                    .await?
                    .map(|(lease, _)| lease),
            )
        }))
        .buffer_unordered(READ_CONCURRENCY);
        let mut peers = Vec::new();
        while let Some(peer) = reads.next().await {
            if let Some(peer) = peer? {
                peers.push(peer);
            }
        }
        Ok(peers)
    }

    /// The shared fleet sample at the configured interval, for a reader that
    /// is not the balancing tick: a placement. Each costs one GET, and a
    /// burst of them under a shed or a cap costs one GET each instead of one
    /// fleet scan each, which on a hundred nodes was a hundred GETs per
    /// queued activation at the moment the bucket was already busiest. A
    /// stale sample makes this reader the refresher, so the scan still
    /// happens once per interval whoever asks first. Follower recruitment
    /// stays on the direct read: it is bounded by eviction events, and the
    /// store operations a shared read adds inside the maintenance tick shift
    /// every scripted fault ordinal in the generative S3 worlds.
    pub async fn read_shared_capacity_view(&self) -> anyhow::Result<(u64, Vec<CapacityPeer>)> {
        self.read_shared_capacity_peers(self.fleet_sample_ms).await
    }

    /// Read the periodic fleet sample shared by balancing and format checks.
    /// One conditional claim admits a refresher; other nodes read its result.
    /// This bounds periodic lease GETs to one fleet scan instead of one scan
    /// per node. Placement, readiness and lease authority use direct reads.
    /// An unavailable sample is an error, never permission to use stale data
    /// or fall back to a fleet scan on every reader.
    ///
    /// Returns the instant the sample was taken with the peers. A caller
    /// judges lease expiry at that instant, not at its own clock: the copied
    /// leases age while the real nodes keep renewing, and nodes started
    /// together renew in lock-step, so a view a few seconds old shows every
    /// lease dead in the same second. On the 2026-09-05 fleet a reader that
    /// judged at its own clock closed its format gate on a third of its
    /// ticks and skipped balancing on them.
    pub async fn read_shared_capacity_peers(
        &self,
        sample_ms: u64,
    ) -> anyhow::Result<(u64, Vec<CapacityPeer>)> {
        anyhow::ensure!(sample_ms > 0, "the fleet sample interval must be positive");
        // Two attempts: a node that loses the claim race re-reads once, so it
        // takes the winner's previous view or result instead of reporting the
        // sample unavailable. Ticks on nodes started together stay aligned
        // for hours, so the race is the common case, not the exception: on
        // the 2026-09-05 fleet two of three nodes lost it every other tick
        // and closed their format gate each time.
        for attempt in 0..2 {
            match self.read_or_claim_capacity_sample(sample_ms).await? {
                Some(peers) => return Ok(peers),
                None if attempt == 0 => continue,
                None => anyhow::bail!("another node claimed the fleet sample refresh"),
            }
        }
        unreachable!("the attempt loop returns or bails")
    }

    /// One pass of `read_shared_capacity_peers`: `Ok(None)` when another
    /// node won the claim in the same instant.
    async fn read_or_claim_capacity_sample(
        &self,
        sample_ms: u64,
    ) -> anyhow::Result<Option<(u64, Vec<CapacityPeer>)>> {
        let current = load_json::<CapacitySampleWire>(&self.bucket, CAPACITY_SAMPLE_KEY).await?;
        let now = now_ms();
        let (token, previous) = match current {
            Some((CapacitySampleWire::Ready(sample), _))
                if sample.age_ms(now).is_some_and(|age| age < sample_ms) =>
            {
                return sample.taken().map(Some);
            }
            Some((
                CapacitySampleWire::Refreshing {
                    expires_ms,
                    previous,
                },
                _,
            )) if expires_ms > now => {
                // A tick that lands inside a refresh keeps the sample the
                // refresh replaces. Nodes started together tick in one
                // cluster, so a sample the cluster found fresh at 4.9 s sits
                // until the next cluster at 9.9 s, and the view the claim
                // then carries is already two intervals old; readers in that
                // cluster keep it while it is younger than three. Past that
                // a stalled refresher cannot keep granting format permission
                // from an old membership. On the 2026-09-05 fleet a
                // two-interval bound failed about one tick a minute on the
                // nodes that never won the claim. `capacity_claim_ms` retires
                // the claim at the same bound, so a reader that refuses this
                // sample can take the claim over instead of waiting.
                return match previous {
                    Some(sample)
                        if sample
                            .age_ms(now)
                            .is_some_and(|age| age < CAPACITY_PREVIOUS_INTERVALS * sample_ms) =>
                    {
                        sample.taken().map(Some)
                    }
                    _ => anyhow::bail!("the fleet sample is being refreshed"),
                };
            }
            Some((CapacitySampleWire::Ready(sample), token)) => (Some(token), Some(sample)),
            Some((CapacitySampleWire::Refreshing { previous, .. }, token)) => {
                (Some(token), previous)
            }
            None => (None, None),
        };
        let expires_ms = now.saturating_add(capacity_claim_ms(sample_ms));
        let claim = CapacitySampleWire::Refreshing {
            expires_ms,
            previous: previous.clone(),
        };
        let Some(claim_token) = self
            .bucket
            .put_cas(
                CAPACITY_SAMPLE_KEY,
                serde_json::to_vec(&claim)?,
                token.as_deref(),
            )
            .await?
        else {
            return Ok(None);
        };
        anyhow::ensure!(
            now_ms() < expires_ms,
            "the fleet sample refresh claim expired"
        );

        // Stamp before the listing, not after the GETs: slow I/O must not
        // turn an old membership view into a newly fresh format permission.
        let started_ms = now_ms();
        // An empty scan is a lost fleet, never an empty one. The refresher is
        // itself a live member, so its own record is always there to read, and
        // a scan that returns nothing means the listing did not answer for the
        // prefix rather than that the fleet has no nodes. Published as a fresh
        // sample the empty result is worse than no sample at all: every reader
        // believes it for a whole interval, a node at its residency cap finds
        // no peer with room, and it sheds a live resident for a placement a
        // peer would have taken -- which leaves that cell unowned with its
        // epoch retained. Fail the refresh instead, which restores the
        // previous sample under the claim and makes the next reader scan
        // again at once.
        let scan = self.read_capacity_lease_bodies().await.and_then(|leases| {
            anyhow::ensure!(
                !leases.is_empty(),
                "the fleet sample scan found no live node lease",
            );
            Ok(leases)
        });
        let leases = match scan {
            Ok(leases) => leases,
            Err(error) => {
                // Give the previous sample back under the claim. The next
                // reader then claims again at once instead of every node
                // waiting out the claim with a closed gate.
                if let Some(previous) = previous {
                    let restored = CapacitySampleWire::Ready(previous);
                    let _ = self
                        .bucket
                        .put_cas(
                            CAPACITY_SAMPLE_KEY,
                            serde_json::to_vec(&restored)?,
                            Some(&claim_token),
                        )
                        .await;
                }
                return Err(error);
            }
        };
        let sample = CapacitySample { started_ms, leases };
        // An expired refresher can finish after its successor. Matching the
        // claim token prevents it from overwriting that successor's sample.
        self.bucket
            .put_cas(
                CAPACITY_SAMPLE_KEY,
                serde_json::to_vec(&CapacitySampleWire::Ready(sample.clone()))?,
                Some(&claim_token),
            )
            .await?
            .context("the fleet sample refresh claim was replaced")?;
        let now = now_ms();
        anyhow::ensure!(
            now < expires_ms && sample.age_ms(now).is_some_and(|age| age < sample_ms),
            "the fleet sample expired during refresh",
        );
        tracing::info!(
            event = "fleet_sample_refreshed",
            leases = sample.leases.len(),
            elapsed_ms = now.saturating_sub(started_ms),
            "refreshed the shared fleet sample"
        );
        sample.taken().map(Some)
    }

    /// Publish a cell as unowned, keeping its epoch.
    ///
    /// Read-then-conditional-write, because the release is only safe against
    /// the exact record this node wrote: a takeover in the meantime means the
    /// cell is someone else's now, and blanking it would strip a live owner's
    /// claim. Rejection is an ordinary outcome, not an error -- the record
    /// keeps naming whoever it names, and nothing was lost.
    pub async fn release_owner(&self, cell: &str, epoch: u64) -> anyhow::Result<CasOutcome> {
        self.gate_hold.wait().await;
        let Some((current, form)) = self
            .resolve_owner_form(cell, RecordReader::Release { epoch })
            .await?
        else {
            return Ok(CasOutcome::Rejected);
        };
        if !crate::session::names_this_process(&self.node, cell, &current) || current.epoch != epoch
        {
            return Ok(CasOutcome::Rejected);
        }
        // A release lets another node claim the cell, and that claim must rest
        // on a trace in the bucket that the cell had a record.
        if let Some(session) = crate::session::current() {
            let trace = if session.is_claimed_scope(cell) {
                session.leave_trace(&self.bucket, cell).await
            } else if session.expects_record(cell) {
                crate::session::wait_until_checkpointed(cell).await
            } else {
                Ok(())
            };
            crate::session::tolerate(session, "release_trace", trace)?;
        }
        let key = format!("cells/{cell}/own.json");
        let by = crate::session::current().map(|session| session.tag());
        // A release writes the fields it read. It never promotes: this process
        // may not have seen the marker, as after a preserved restart that resumed
        // a cell that an older binary claimed.
        let marks = claim_marker::copied(&form.marks());
        let body = serde_json::to_vec(&OwnerWire {
            node: "",
            epoch,
            by: by.as_deref(),
            nonce: None,
            over: &[],
            leave: None,
            birth: false,
            claim: marks.claim.as_deref(),
            marked: marks.marked,
        })?;
        match self.bucket.put_cas(&key, body, Some(&current.etag)).await? {
            Some(_) => Ok(CasOutcome::Applied),
            None => Ok(CasOutcome::Rejected),
        }
    }

    /// Whether `record` names this node at `epoch`, not released.
    pub(crate) fn serves(&self, record: &OwnerRecord, epoch: u64) -> bool {
        record.node.as_deref() == Some(self.node.as_str()) && record.epoch == epoch
    }

    /// Replace the tag in the record of a cell that this process serves, and
    /// nothing else: the record must name this node, `epoch` and `from`. One
    /// conditional write; an answer that is an error is settled by one read,
    /// and the write is never sent again.
    pub async fn retag_owner(
        &self,
        cell: &str,
        epoch: u64,
        from: &str,
        to: &str,
    ) -> anyhow::Result<bool> {
        // A record that waits for the gate waits here too.
        self.gate_hold.wait().await;
        let key = format!("cells/{cell}/own.json");
        let names = |record: &OwnerRecord, by: &str| {
            record.node.as_deref() == Some(self.node.as_str())
                && record.epoch == epoch
                && record.by.as_deref() == Some(by)
        };
        let reader = RecordReader::Retag { epoch };
        let Some((current, form)) = self.resolve_owner_form(cell, reader).await? else {
            return Ok(false);
        };
        if !names(&current, from) {
            return Ok(false);
        }
        // Only `by` changes: the nonce and the nonces it replaced, or the leave
        // nonce, stay, so a reader still judges the record as the form it is.
        // The two fields of the claim marker stay as they were read.
        let marks = claim_marker::copied(&form.marks());
        let body = serde_json::to_vec(&OwnerWire {
            node: &self.node,
            epoch,
            by: Some(to),
            nonce: form.nonce.as_deref(),
            over: &form.over,
            leave: form.leave.as_deref(),
            birth: form.birth,
            claim: marks.claim.as_deref(),
            marked: marks.marked,
        })?;
        match self.bucket.put_cas(&key, body, Some(&current.etag)).await {
            Ok(applied) => Ok(applied.is_some()),
            Err(_) => Ok(self
                .resolve_owner(cell, reader)
                .await?
                .is_some_and(|record| names(&record, to))),
        }
    }

    /// This node's name.
    pub(crate) fn node_name(&self) -> &str {
        &self.node
    }

    /// The pause a test put before the reads of the claim path.
    #[cfg(test)]
    pub(crate) fn read_delay(&self) -> std::time::Duration {
        *self.chunk_read_delay.lock().unwrap()
    }

    /// B1, the conditions under which this session may grant an id, read at the
    /// moment a request first asks for it: the ensemble is open and proves marks,
    /// and every live lease advertises the format, so the record about to be
    /// written is read by every live node.
    ///
    /// The answer about the leases is at most [`GRANT_LEASES_MAX_AGE_MS`] old (one
    /// second). While grants are being asked it is kept that fresh in the
    /// background ([`Self::refresh_grant_gate`]), and the grant reads only that
    /// answer: if it is older than the bound the grant is not made (the id takes
    /// the standard path), and never waits on the store. After an idle spell, when
    /// nothing keeps the answer warm, the first grant reads the leases itself, once.
    pub(crate) async fn may_grant(&self) -> bool {
        let now = crate::asyncrt::mono_ms().max(1);
        let before = self
            .last_grant_ask
            .swap(now, std::sync::atomic::Ordering::Relaxed);
        if !self.marks_allowed().await {
            return false;
        }
        let warm = before != 0 && now.saturating_sub(before) <= GRANT_GATE_KEEP_WARM_MS;
        if warm {
            // The age is measured now, after the wait above, not at the ask.
            let now = crate::asyncrt::mono_ms();
            let gate = *self.records_gate.lock().unwrap();
            return gate.0 != 0
                && now.saturating_sub(gate.0) < GRANT_LEASES_MAX_AGE_MS
                && gate.1 >= BIRTH_FORMAT;
        }
        self.all_leases_at(BIRTH_FORMAT, GRANT_LEASES_MAX_AGE_MS)
            .await
    }

    /// Keep the answer that a grant reads fresh while grants are being asked: a
    /// request that finds it older than [`GRANT_LEASES_MAX_AGE_MS`] reads the
    /// leases itself, a list and one read for each node, which is two round trips
    /// on the first response of a minted agent. Run every few hundred milliseconds
    /// by the task that refreshes the members, off the request path. It reads
    /// nothing when no grant was asked for in the last two seconds, so an idle node
    /// pays nothing, and the bound of the answer does not change.
    pub async fn refresh_grant_gate(&self) {
        let now = crate::asyncrt::mono_ms();
        let asked = self
            .last_grant_ask
            .load(std::sync::atomic::Ordering::Relaxed);
        if asked == 0 || now.saturating_sub(asked) > GRANT_GATE_KEEP_WARM_MS {
            return;
        }
        let read_at = self.records_gate.lock().unwrap().0;
        if read_at != 0 && now.saturating_sub(read_at) < GRANT_GATE_REFRESH_AFTER_MS {
            return;
        }
        let _ = self.all_leases_at(BIRTH_FORMAT, 0).await;
    }

    /// Whether a `Grant` may be appended now: the node log is open with an
    /// ensemble, and every member of the ensemble advertises the capability in
    /// its lease. Without that the id is granted by the chunk alone.
    async fn marks_allowed(&self) -> bool {
        // The id is granted only into an ensemble that can prove the mark now: the
        // shipper is installed and not degraded. A stored record that says `open`
        // outlives a failed member for as long as the maintenance pass needs to
        // replace it, and a grant made in that time cannot be proven.
        if self.ensemble_live.get().is_some_and(|live| !live()) {
            return false;
        }
        let ensemble = match &self.own_log.lock().unwrap().1 {
            Some(log) if log.state == "open" && !log.ensemble.is_empty() => log.ensemble.clone(),
            _ => return false,
        };
        // The members as the ship loop sees them, each with its process: a member
        // that restarted has the same name and another generation, and a mark to
        // it would be dropped at ship time, so the gate must not say yes.
        let ensemble = match self.ensemble_members.get() {
            Some(installed) => {
                let installed = installed();
                if installed.is_empty() {
                    return false;
                }
                installed
                    .iter()
                    .map(|(node, generation)| member_key(node, generation))
                    .collect()
            }
            None => ensemble,
        };
        self.members_read_marks(&ensemble).await
    }

    /// Whether a `Grant` may be appended before `wait` has passed: the question of
    /// [`Self::marks_allowed`] asked again every 100 ms until it says yes or the
    /// time is up. It makes no read of its own beyond that question's.
    async fn marks_allowed_within(&self, wait: std::time::Duration) -> bool {
        let deadline = crate::asyncrt::mono_ms()
            .saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX));
        loop {
            crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
            if self.marks_allowed().await {
                return true;
            }
            if crate::asyncrt::mono_ms() >= deadline {
                return false;
            }
        }
    }

    /// What the ship loop may use: `Some` when a fresh read of each member's
    /// lease answers for the very process that the round goes to (the lease's
    /// generation is the member's), `None` when any member has no fresh answer or
    /// another process holds its name now. Reads nothing: the answers come from
    /// [`Self::refresh_member_capability`] and from the read that decides a grant
    /// ([`Self::start_marks_read`]), which both run off the ship path. A round that
    /// finds none after an idle spell goes without its marks, and whoever queued
    /// one asks again, as a grant does.
    ///
    /// The members must advertise at least `min_format`.
    pub fn members_cached_at(&self, members: &[(String, String)], min_format: u32) -> Option<bool> {
        {
            let mut wanted = self.wanted_members.lock().unwrap();
            wanted.extend(members.iter().map(|(node, _)| node.clone()));
        }
        let now = crate::asyncrt::mono_ms();
        self.cap_need
            .store(now.max(1), std::sync::atomic::Ordering::Relaxed);
        let wall = now_ms();
        let caps = self.member_caps.lock().unwrap();
        let mut all_capable = true;
        for (node, generation) in members {
            let cap = caps.get(node)?;
            if cap.generation != *generation
                || now.saturating_sub(cap.read_ms) > MEMBER_CAP_FRESH_MS
                || cap.expires_ms <= wall
            {
                return None;
            }
            all_capable &= cap.format >= min_format && cap.capable;
        }
        Some(all_capable)
    }

    /// Read the leases of the ensemble's members and of the nodes the ship loop
    /// asked about, together, each under a bound, and keep what they say. Run
    /// periodically by a task of its own, so the ship loop never waits on the
    /// bucket for it.
    ///
    /// It reads only while the answers are wanted: a grant asked within
    /// [`MEMBER_CAP_KEEP_WARM_MS`], a round that had marks to carry, or a mark that
    /// waits now. A node that grants nothing reads nothing. A grant after an idle
    /// spell needs no read of this task: the read that decides it
    /// ([`Self::start_marks_read`]) leaves the members' answers here, as fresh as
    /// it is itself.
    pub async fn refresh_member_capability(&self) {
        self.refresh_member_capability_for(crate::session::marks_pending())
            .await;
    }

    /// [`Self::refresh_member_capability`], told whether a mark waits.
    async fn refresh_member_capability_for(&self, mark_waiting: bool) {
        let need = self.cap_need.load(std::sync::atomic::Ordering::Relaxed);
        if !member_caps_wanted(need, crate::asyncrt::mono_ms(), mark_waiting) {
            return;
        }
        let mut nodes: std::collections::BTreeSet<String> =
            self.wanted_members.lock().unwrap().clone();
        if let Some(log) = &self.own_log.lock().unwrap().1 {
            nodes.extend(log.ensemble.iter().cloned());
        }
        let reads = nodes.into_iter().map(|node| async move {
            #[cfg(test)]
            {
                let delay = *self.lease_read_delay.lock().unwrap();
                crate::asyncrt::sleep(delay).await;
            }
            let read =
                crate::asyncrt::timeout(MEMBER_CAP_READ, load_lease_wire(&self.bucket, &node))
                    .await;
            (node, read)
        });
        for (node, read) in futures_util::future::join_all(reads).await {
            let wall = now_ms();
            let mut caps = self.member_caps.lock().unwrap();
            match read {
                Ok(Ok(Some(lease))) => {
                    caps.insert(node, member_cap(&lease, wall, crate::asyncrt::mono_ms()));
                }
                // A lease that is gone, or a read that failed or timed out, leaves
                // no fresh answer: what was kept goes stale.
                Ok(Ok(None)) => {
                    caps.remove(&node);
                }
                Ok(Err(_)) | Err(_) => {}
            }
        }
    }

    /// Whether every one of `ensemble` is live and advertises the session
    /// format, so that a round to them may carry marks. Asked when a grant is
    /// made and again when a round is shipped. The answer is kept for a few
    /// seconds for the same members, never past the soonest expiry it saw.
    ///
    /// The leases are read by the same machinery as the records gate (see
    /// [`Self::all_leases_at`]): a task of its own, one read at a time, with a
    /// bound of [`RECORDS_READ_TIMEOUT`]. A caller waits for the read for at most
    /// [`MARKS_WAIT_MS`]. A read that fails, runs past its bound, or is not
    /// finished by then declines the caller: nothing is granted on it, and no
    /// caller queues behind another's read.
    pub async fn members_read_marks(&self, ensemble: &[String]) -> bool {
        if ensemble.is_empty() {
            return false;
        }
        self.cap_need.store(
            crate::asyncrt::mono_ms().max(1),
            std::sync::atomic::Ordering::Relaxed,
        );
        let ensemble = ensemble.to_vec();
        let kept = || {
            let now = crate::asyncrt::mono_ms();
            let gate = self.marks_gate.lock().unwrap();
            (gate.0 != 0
                && now.saturating_sub(gate.0) < MARKS_GATE_MS
                && gate.1.ensemble == ensemble
                && now_ms() < gate.1.soonest)
                .then_some(gate.1.allowed)
        };
        let judge = |began: u64, answer: MarksAnswer| {
            // A read for other members says nothing about these.
            (answer.ensemble == ensemble).then(|| {
                answer.allowed
                    && crate::asyncrt::mono_ms().saturating_sub(began) < MARKS_GATE_MS
                    && now_ms() < answer.soonest
            })
        };
        // A newer read that really found a member wanting beats an older yes.
        let overrule = |own: &mut MarksAnswer, later: &MarksAnswer| {
            if later.ensemble == own.ensemble && !later.allowed {
                own.allowed = false;
            }
        };
        self.marks
            .ask(
                false,
                MARKS_WAIT_MS,
                kept,
                |seq| self.start_marks_read(seq, ensemble.clone()),
                overrule,
                judge,
            )
            .await
            .unwrap_or(false)
    }

    /// Begin read number `seq` of the marks gate, for `ensemble`, in a task of its
    /// own. Every member must advertise the format and be live. The answer is
    /// kept for a few seconds, but never past the soonest expiry it saw.
    fn start_marks_read(&self, seq: u64, ensemble: Vec<String>) {
        let (bucket, marks, reads, caps, replaced) = (
            self.bucket.clone(),
            self.marks.clone(),
            self.lease_reads.clone(),
            self.member_caps.clone(),
            self.replaced_members.clone(),
        );
        #[cfg(test)]
        let delay = *self.lease_read_delay.lock().unwrap();
        crate::asyncrt::spawn(async move {
            let began = crate::asyncrt::mono_ms().max(1);
            let wall = now_ms();
            // The members' leases are read together, not one after the other.
            let read = async {
                let leases = ensemble.iter().map(|key| {
                    let (bucket, reads) = (&bucket, &reads);
                    async move {
                        reads.fetch_add(1, Ordering::Relaxed);
                        // A test makes the read slow here.
                        #[cfg(test)]
                        crate::asyncrt::sleep(delay).await;
                        load_lease_wire(bucket, split_member_key(key).0).await
                    }
                });
                futures_util::future::join_all(leases).await
            };
            let (allowed, soonest, real) =
                match crate::asyncrt::timeout(RECORDS_READ_TIMEOUT, read).await {
                    Ok(leases) => {
                        let (mut allowed, mut soonest, mut real) = (true, u64::MAX, true);
                        for (key, lease) in ensemble.iter().zip(leases) {
                            let (node, named) = split_member_key(key);
                            // The answers that these reads gave are what the ship
                            // loop needs for the round that carries the mark, so
                            // the members' leases are not read a second time for it.
                            if let Ok(Some(lease)) = &lease {
                                caps.lock()
                                    .unwrap()
                                    .insert(node.to_string(), member_cap(lease, wall, began));
                            }
                            match lease {
                                // The lease names another process than the one the
                                // ensemble was built with: the member restarted.
                                Ok(Some(lease))
                                    if named.is_some_and(|named| lease.generation != named) =>
                                {
                                    allowed = false;
                                    if let Some(named) = named {
                                        replaced
                                            .lock()
                                            .unwrap()
                                            .insert((node.to_string(), named.to_string()));
                                    }
                                }
                                Ok(Some(lease)) if lease_capable(&lease, wall) => {
                                    soonest = soonest.min(lease.expires_ms);
                                }
                                Ok(_) => allowed = false,
                                Err(_) => {
                                    allowed = false;
                                    real = false;
                                }
                            }
                        }
                        (allowed, soonest, real)
                    }
                    Err(_) => (false, u64::MAX, false),
                };
            // A read that failed or ran past its bound says nothing about the
            // members: its "no" is not kept for the next caller.
            let soonest = if real { soonest } else { 0 };
            marks.publish(
                seq,
                began,
                MarksAnswer {
                    allowed,
                    ensemble,
                    soonest,
                },
                real,
            );
        })
        .detach();
    }

    /// Tell the store how to ask whether the node log's ensemble can prove a mark
    /// now. Called once, where the log is built.
    pub fn set_ensemble_probe(&self, live: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.ensemble_live.set(Box::new(live));
    }

    /// Tell the store which members the installed ensemble has, each with the
    /// generation of the process that the ensemble was built with. Called once,
    /// where the log is built.
    pub fn set_ensemble_members(
        &self,
        members: impl Fn() -> Vec<(String, String)> + Send + Sync + 'static,
    ) {
        let _ = self.ensemble_members.set(Box::new(members));
    }

    /// The members that the grant gate found restarted since the last call, as
    /// `(node, generation the ensemble names)`.
    pub fn take_replaced_members(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.replaced_members.lock().unwrap())
            .into_iter()
            .collect()
    }

    /// Whether every live lease advertises the session format. A first-form
    /// record is written only then: a node of an older build reads it as a plain
    /// record and would ignore the nonce. The positive answer is cached for
    /// [`MARKS_GATE_MS`] for judging; the write itself asks again with `fresh`.
    pub(crate) async fn all_leases_capable(&self, fresh: bool) -> bool {
        self.all_leases_at(SESSION_FORMAT, if fresh { 0 } else { MARKS_GATE_MS })
            .await
    }

    /// Whether every live lease advertises at least `format`. A lease that cannot
    /// be read counts as format 0. A kept answer older than `max_age_ms` is read
    /// again (0 always reads, and takes only a read that began after it arrived).
    ///
    /// The leases are read by a task of its own, one read at a time, that
    /// publishes the answer and the number of the read whatever becomes of the
    /// callers: a caller that is cancelled or gives up does not take the read with
    /// it, and the next one finds it published. The read has a bound of its own
    /// ([`RECORDS_READ_TIMEOUT`]) and publishes format 0 when it is past it.
    ///
    /// A caller waits no longer than its own bound: `max_age_ms`, or
    /// [`RECORDS_FRESH_WAIT_MS`] for one that needs a fresh read. Past it, or when
    /// the answer it waited for began more than `max_age_ms` before, it declines.
    /// So an answer that a caller takes began at most `max_age_ms` before it
    /// returned, and a fresh one began after the caller arrived (compared by the
    /// number of the read, never by the clock).
    pub(crate) async fn all_leases_at(&self, format: u32, max_age_ms: u64) -> bool {
        let fresh = max_age_ms == 0;
        let wait_ms = if fresh {
            RECORDS_FRESH_WAIT_MS
        } else {
            max_age_ms
        };
        let kept = || {
            let now = crate::asyncrt::mono_ms();
            let gate = self.records_gate.lock().unwrap();
            (gate.0 != 0 && now.saturating_sub(gate.0) < max_age_ms).then_some(gate.1 >= format)
        };
        let judge = |began: u64, lowest: u32| {
            let now = crate::asyncrt::mono_ms();
            Some((fresh || now.saturating_sub(began) < max_age_ms) && lowest >= format)
        };
        // A newer read that really observed a lower format beats this one's.
        let overrule = |own: &mut u32, later: &u32| *own = (*own).min(*later);
        self.records
            .ask(
                fresh,
                wait_ms,
                kept,
                |seq| self.start_records_read(seq),
                overrule,
                judge,
            )
            .await
            .unwrap_or(false)
    }

    /// Begin read number `seq` of the records gate in a task of its own.
    fn start_records_read(&self, seq: u64) {
        let (bucket, records) = (self.bucket.clone(), self.records.clone());
        let (reads, lists) = (self.lease_reads.clone(), self.lease_lists.clone());
        #[cfg(test)]
        let delay = *self.lease_read_delay.lock().unwrap();
        crate::asyncrt::spawn(async move {
            let began = crate::asyncrt::mono_ms().max(1);
            let read = async {
                // A test makes the read slow here, so that an answer that is kept
                // never pays it.
                #[cfg(test)]
                crate::asyncrt::sleep(delay).await;
                lowest_lease_format(&bucket, &reads, &lists).await
            };
            let (lowest, real) = crate::asyncrt::timeout(RECORDS_READ_TIMEOUT, read)
                .await
                .unwrap_or((0, false));
            records.publish(seq, began, lowest, real);
        })
        .detach();
    }

    /// What happens to the id of `cell` after its create-only record applied.
    ///
    /// The waive is decided before the append. While no capable ensemble
    /// exists the id is waived in memory and takes the standard path with no
    /// bit; the session then acts on its record only with evidence that it was
    /// not sealed when the write applied, a read of its own header that says
    /// `open`, started after the write returned, and without that evidence the
    /// cell is not activated by this write.
    ///
    /// Otherwise the session appends the `Grant`, and from the append the id is
    /// granted: its bit is set, and it never takes the standard path in this
    /// session, whatever becomes of the proof. The request waits (bounded) for
    /// the fleet proof. If it gives up first, it fails with an error that the
    /// caller may retry, the cell does not activate, and the grant is pending:
    /// a proof that comes later changes nothing, and later requests for the
    /// cell fail the same way (the wake of a pending grant at a new epoch is
    /// not built).
    ///
    /// In `shadow` none of this may fail or hold a request for more than a short
    /// bound: a step that fails is logged and counted and the request goes on as
    /// it would without a session. `read` and `on` fail closed.
    async fn after_first_record(
        &self,
        session: &crate::session::Session,
        cell: &str,
    ) -> anyhow::Result<()> {
        let Some(counter) = session.own_counter_of_scope(cell) else {
            return Ok(());
        };
        // In `shadow` the whole step, the reads of the members' leases included,
        // is bounded: when it does not finish in time the request goes on without
        // marks and the failure is counted.
        let granted = if session.fails_closed() {
            self.grant_or_waive(session, cell, counter).await
        } else {
            match crate::asyncrt::timeout(
                SHADOW_PROOF_WAIT,
                self.grant_or_waive(session, cell, counter),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(anyhow::anyhow!(
                    "the grant of {cell} did not finish in time"
                )),
            }
        };
        // The test knob: announce and confirm a leave for the id that was just
        // granted, so that the marks of K3 travel the log, the bundles and the
        // recovery.
        if granted.is_ok() && session.is_granted(counter) && crate::session::test_leave_marks() {
            if let Ok((nonce, _proof)) = session.queue_leaving(cell, 1) {
                let _ = session.queue_left(cell, &nonce);
            }
        }
        crate::session::tolerate(session, "grant", granted)
    }

    async fn grant_or_waive(
        &self,
        session: &crate::session::Session,
        cell: &str,
        counter: u64,
    ) -> anyhow::Result<()> {
        // An id decided as waived at its first request is never granted later
        // (K4), and an id decided as a birth is granted or not activated: if the
        // ensemble can no longer prove the mark, that is a failed proof, never a
        // waive (P2).
        // The wait for the ensemble and the wait for the proof share one budget,
        // inside the time the core gives a claim before it reads the record back.
        let budget_ends = crate::asyncrt::mono_ms()
            .saturating_add(u64::try_from(birth_claim_budget().as_millis()).unwrap_or(u64::MAX));
        let birth = session.is_birth(counter);
        let granting = if session.is_waived(counter) {
            false
        } else {
            birth || self.marks_allowed().await
        };
        // The ensemble that could prove the mark when the id was decided may be
        // gone by now (a member stopped, a member was evicted). The mark is not
        // appended yet, so nothing rests on it: this is the question B1 asks again
        // at the append, and the request waits a bounded time for the next
        // ensemble before it answers no. It is a wait, never a waive (P2): the
        // record already written is a birth-form record, which no node accepts
        // without its grant, so this request ends in the grant or in a cell that
        // is pending; the claim that waits here is marked so that nothing
        // activates the cell meanwhile (see `Session::settle_birth`). A mark that
        // was appended and not proven is not this case and fails as before.
        if birth && !self.marks_allowed().await {
            let left = std::time::Duration::from_millis(
                budget_ends.saturating_sub(crate::asyncrt::mono_ms()),
            )
            .min(birth_ensemble_wait());
            // The bound covers the reads of the members' leases too.
            let recovered = session.fails_closed()
                && crate::asyncrt::timeout(left, self.marks_allowed_within(left))
                    .await
                    .unwrap_or(false);
            if !recovered {
                if session.fails_closed() {
                    session.mark_pending(counter);
                }
                anyhow::bail!("the ensemble can no longer prove the grant of {cell}");
            }
        }
        if granting {
            // The grant is held only while the session is open: a session that
            // began its seal has taken its gather, and a bit added now would
            // never reach a chunk.
            if !session.grant_scope(cell) {
                if session.fails_closed() {
                    session.mark_pending(counter);
                }
                anyhow::bail!("the session closed before the grant of {cell} was recorded");
            }
            // A round that failed because a member of the ensemble was gone says
            // nothing about the next ensemble: the same mark is sent again, until
            // the wait ends. The `Grant` of a counter is idempotent, and only a
            // proof that covers it activates the cell.
            let wait = if session.fails_closed() {
                mark_proof_wait()
            } else {
                mark_proof_wait().min(SHADOW_PROOF_WAIT)
            };
            let deadline = crate::asyncrt::mono_ms()
                .saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX))
                .min(budget_ends);
            loop {
                let left = deadline.saturating_sub(crate::asyncrt::mono_ms());
                if left == 0 {
                    break;
                }
                let proof = crate::session::enqueue_mark(cell, counter);
                match crate::asyncrt::timeout(std::time::Duration::from_millis(left), proof).await {
                    Ok(Ok(true)) => {
                        session.note_settled(counter);
                        return Ok(());
                    }
                    Ok(_) => crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await,
                    Err(_) => break,
                }
            }
            // Only a session that rests on the grant leaves the cell pending.
            if session.fails_closed() {
                session.mark_pending(counter);
            }
            tracing::warn!(
                event = "pending_grant",
                cell,
                "no fleet proof of the grant in time"
            );
            anyhow::bail!("no fleet proof of the grant of {cell}: the grant is pending");
        }
        // The waive: the session wrote the standard-path record of this id, and
        // must know that its header was not sealed when the write applied. With
        // no such evidence the cell is pending like a grant without a proof, so
        // that a retry cannot activate it.
        let evidence = match crate::session_store::read_header(&self.bucket, &session.tag()).await {
            Ok(crate::session_store::Read::Found(header, _))
                if header.state == crate::session_store::State::Open =>
            {
                Ok(())
            }
            Ok(_) => Err(anyhow::anyhow!(
                "no evidence that the record of {cell} was written before a seal"
            )),
            Err(error) => Err(error),
        };
        match evidence {
            Ok(()) => {
                session.note_claimed(counter);
                session.note_settled(counter);
                Ok(())
            }
            Err(error) => {
                if session.fails_closed() {
                    session.mark_pending(counter);
                }
                Err(error)
            }
        }
    }

    /// The read-back of a create-only write of the session's own id whose
    /// answer was an error. A record that is this session's at epoch 1 applied,
    /// and its grant is done now. A read that itself failed says nothing: in
    /// `read` and `on` the cell is left pending, so that it cannot activate
    /// without a bit; `shadow` goes on.
    async fn settle_ambiguous_first_record(
        &self,
        session: &crate::session::Session,
        cell: &str,
        by: Option<&str>,
        readback: anyhow::Result<Option<OwnerRecord>>,
    ) -> anyhow::Result<()> {
        match readback {
            Ok(Some(record))
                if record.epoch == 1
                    && record.node.as_deref() == Some(self.node.as_str())
                    && record.by.as_deref() == by =>
            {
                self.after_first_record(session, cell).await
            }
            // Another record is there: a create-only write cannot apply over it,
            // so this session's write never will, and nothing is pending. The id
            // is read as usual and belongs to whoever wrote that record.
            Ok(Some(_)) => {
                if let Some(counter) = session.own_counter_of_scope(cell) {
                    session.note_settled(counter);
                }
                Ok(())
            }
            // The write is not seen now, and it may still land: a create-only write
            // that was sent and whose answer was lost applies at any later time.
            // A session whose reads trust its bits cannot let the cell act on a
            // record that may appear without its grant: the id is left pending for
            // the life of the session, and every request for it is refused. The
            // record, if it lands, is a birth-form record that no grant covers,
            // and a reader treats it as absent (the guard of the standard path).
            // `shadow` goes on.
            Ok(None) | Err(_) => {
                if let Some(counter) = session.own_counter_of_scope(cell) {
                    if session.fails_closed() {
                        session.mark_pending(counter);
                    }
                }
                Ok(())
            }
        }
    }

    pub async fn cas_owner(
        &self,
        cell: &str,
        guard: CasGuard,
        epoch: u64,
    ) -> anyhow::Result<CasOutcome> {
        // A node outside the writer rule claims nothing before the gate is closed.
        self.gate_hold.wait().await;
        // A claim over the record that the reader rules made up (B3: no record yet,
        // the minting node decides) is over nothing: it writes nothing and is lost,
        // so the cell is read and judged again.
        if matches!(&guard, CasGuard::Match(etag) if etag.is_empty()) {
            return Ok(CasOutcome::Rejected);
        }
        let _ = self.expected.check(cell, &guard, epoch);
        let key = format!("cells/{cell}/own.json");
        let session = crate::session::current();
        let by = session.map(|session| session.tag());
        // The claim of a cell by the rules of a sealed session: a first-form
        // record with a new nonce, and then that nonce in the chunk.
        let plan = self.k5.take(cell);
        // A plan belongs to the record it was judged against. A write that is
        // not that record's replacement is lost: the core reads the cell again
        // and it is judged again. So is a write over a cell whose chunk already
        // holds an entry that the plan does not account for.
        if let Some(plan) = &plan {
            if !plan.applies_to(&guard) {
                return Ok(CasOutcome::Rejected);
            }
            // The read is bounded like every step of this path; one that does not
            // finish loses the claim, and the cell is judged again (and refused if
            // the bucket is still too slow).
            let Ok(chunk) =
                crate::asyncrt::timeout(crate::session_reader::taker_step_wait(), async {
                    #[cfg(test)]
                    {
                        let delay = *self.chunk_read_delay.lock().unwrap();
                        crate::asyncrt::sleep(delay).await;
                    }
                    crate::session_store::read_chunk(
                        &self.bucket,
                        &plan.tag,
                        plan.counter / crate::session_store::CHUNK,
                    )
                    .await
                })
                .await
            else {
                return Ok(CasOutcome::Rejected);
            };
            if let crate::session_store::Read::Found(chunk, _) = chunk? {
                if plan.conflicts_with(chunk.taken.get(&plan.counter)) {
                    return Ok(CasOutcome::Rejected);
                }
            }
        }
        // A first-form record is written only while every live lease advertises
        // the format, asked again now: a lease that changed since the cell was
        // judged turns the claim into one that is judged again.
        if plan.is_some()
            && !crate::asyncrt::timeout(
                crate::session_reader::taker_step_wait(),
                self.all_leases_capable(true),
            )
            .await
            .unwrap_or(false)
        {
            return Ok(CasOutcome::Rejected);
        }
        // A first claim carries a nonce, and writes the marker with it right after
        // its record, unless the session's chunk is the trace of the claim: a
        // first-form record (its nonce goes in the taken table) and a granted
        // birth-form record. A claim over a record carries the two fields as the
        // rules of `claim_marker` say, after comparing the record's claim with the
        // marker.
        let birth = matches!(guard, CasGuard::Absent)
            && epoch == 1
            && session.is_some_and(|session| session.is_birth_scope(cell));
        let marks = match &guard {
            CasGuard::Absent => Marks {
                claim: (plan.is_none() && !birth).then(crate::session_reader::new_nonce),
                marked: false,
            },
            CasGuard::Match(etag) => {
                match self.marks_of_replaced(cell, etag, plan.is_some()).await? {
                    Some(marks) => marks,
                    None => return Ok(CasOutcome::Rejected),
                }
            }
        };
        let body = serde_json::to_vec(&OwnerWire {
            node: &self.node,
            epoch,
            by: by.as_deref(),
            nonce: plan.as_ref().map(|plan| plan.nonce.as_str()),
            over: plan.as_ref().map_or(&[], |plan| plan.over.as_slice()),
            leave: None,
            birth,
            claim: marks.claim.as_deref(),
            marked: marks.marked,
        })?;
        let etag = match &guard {
            CasGuard::Absent => None,
            CasGuard::Match(etag) => Some(etag.as_str()),
        };
        let written = match self.bucket.put_cas(&key, body, etag).await {
            Ok(written) => written,
            Err(error) => {
                // A create-only write of the session's own id whose answer was
                // an error may have applied. The core settles it by a read and
                // would activate the cell, so the grant is settled first: if the
                // record is there, this session's, the grant or the waive is
                // done before the error is reported.
                if let (CasGuard::Absent, 1, Some(session)) = (&guard, epoch, session) {
                    if session.own_counter_of_scope(cell).is_some() {
                        // In `shadow` the read-back is bounded too: a slow store ends
                        // it as a failed read, which `shadow` goes past.
                        let reading = self.resolve_owner(cell, RecordReader::ClaimReread);
                        let readback = if session.fails_closed() {
                            reading.await
                        } else {
                            crate::asyncrt::timeout(SHADOW_PROOF_WAIT, reading)
                                .await
                                .unwrap_or_else(|_| {
                                    Err(anyhow::anyhow!("the read-back of {cell} timed out"))
                                })
                        };
                        self.settle_ambiguous_first_record(session, cell, by.as_deref(), readback)
                            .await?;
                    }
                }
                return Err(error);
            }
        };
        match written {
            Some(_) => {
                // The record now carries this process's own tag.
                if let Some(session) = session {
                    session.forget_resumed(cell);
                }
                // The cell acts only after its nonce is in the chunk. If the
                // mark fails, the answer is an error and the claim is settled by
                // a read, which finishes the mark before it returns the record.
                if let Some(plan) = &plan {
                    // Bounded, and an error when it does not finish: the cell does
                    // not act, and the settling read finishes the mark.
                    let marked = crate::asyncrt::timeout(
                        crate::session_reader::taker_step_wait(),
                        crate::session_store::mark_taken(
                            &self.bucket,
                            &plan.tag,
                            plan.counter,
                            &plan.nonce,
                        ),
                    )
                    .await
                    .map_err(|_| anyhow::anyhow!("the mark of {cell} did not finish in time"))??;
                    anyhow::ensure!(
                        marked == crate::session_store::Marked::Ours,
                        "the first record of {cell} was marked by another nonce"
                    );
                }
                // The marker of a first claim, after its record and before the cell
                // acts, and the session's step of a first record at epoch one: the
                // evidence that it was open when the record applied, or the grant.
                self.settle_applied_claim(
                    session,
                    cell,
                    epoch,
                    matches!(guard, CasGuard::Absent) && epoch == 1,
                    marks.claim.as_deref(),
                )
                .await?;
                if matches!(guard, CasGuard::Absent) {
                    if let Some(directory) = &self.cell_directory {
                        directory.register_at_claim(cell);
                    }
                }
                // Every applied claim queues the cell in the registry: a create,
                // a wake and a takeover alike.
                if let Some(registry) = &self.registry {
                    registry.register_at_claim(cell, epoch);
                }
                Ok(CasOutcome::Applied)
            }
            None => Ok(CasOutcome::Rejected),
        }
    }

    /// What follows a claim whose record applied: the marker of a first claim, and
    /// the session's step (`after_first_record`) for the first record of an id of
    /// the session.
    ///
    /// The marker is bounded, and an error when it does not finish: the cell does
    /// not act, and the read that settles the claim finishes the marker. The
    /// session's step runs whatever became of the marker, because the cell can act
    /// on this record only with the evidence that the step gathers: a header read
    /// that says open after the write, or the grant. Without it, the read that
    /// settles the claim would activate a cell that a sealed session could have
    /// lost. The marker's error is returned after the step; an error of the step
    /// wins, since it is what holds the cell. A marker that holds another claim
    /// keeps its refusal and its hold.
    async fn settle_applied_claim(
        &self,
        session: Option<&crate::session::Session>,
        cell: &str,
        epoch: u64,
        first_record: bool,
        nonce: Option<&str>,
    ) -> anyhow::Result<()> {
        let marker = match nonce {
            None => Ok(()),
            Some(nonce) => match crate::asyncrt::timeout(
                crate::session_reader::taker_step_wait(),
                self.write_claim_marker(cell, nonce, epoch),
            )
            .await
            {
                Err(_) => Err(anyhow::anyhow!(
                    "the claim marker of {cell} did not finish in time"
                )),
                Ok(Err(error)) => Err(error),
                Ok(Ok(MarkerCheck::Refused)) => {
                    self.refuse_marker(cell);
                    Err(anyhow::anyhow!(
                        "the claim marker of {cell} holds another claim"
                    ))
                }
                Ok(Ok(MarkerCheck::Proven)) => Ok(()),
            },
        };
        // A create-only write is the cell's first claim, at epoch one: the record
        // exists, and LTX can follow. Queueing the registration now lets the cell's
        // first LTX write find its segment already written. A claim whose answer
        // was lost, or that reaches LTX another way, registers when it writes.
        if first_record {
            if let Some(session) = session {
                self.after_first_record(session, cell).await?;
            }
        }
        marker
    }

    /// The two fields of the record that a claim over the record with this etag
    /// writes: the fields it read, promoted only from a record that says so or
    /// from a marker that this claim confirmed. A record whose claim the marker
    /// does not confirm is refused: the error is the claim's answer, and the
    /// hold makes the read that settles it refuse too. The record is read again
    /// when the claim path did not leave its read here, and the claim is lost
    /// when that read finds another record (`None`).
    async fn marks_of_replaced(
        &self,
        cell: &str,
        etag: &str,
        first_form: bool,
    ) -> anyhow::Result<Option<Marks>> {
        let seen = match self.seen_records.take(cell, etag) {
            Some(seen) => seen,
            None => match self.resolve_owner_form(cell, RecordReader::Claim).await? {
                Some((record, form)) if record.etag == etag => SeenRecord {
                    etag: record.etag,
                    epoch: record.epoch,
                    marks: form.marks(),
                    confirmed: false,
                    proven: false,
                    birth: form.birth,
                    read_ms: crate::asyncrt::mono_ms(),
                },
                _ => return Ok(None),
            },
        };
        if seen.confirmed {
            return Ok(Some(claim_marker::promoted(&seen.marks, true)));
        }
        match claim_marker::need(&seen.marks) {
            claim_marker::Need::Nothing => Ok(Some(claim_marker::promoted(&seen.marks, false))),
            // A record that names neither field. The session's chunk may be the
            // trace of its claim; otherwise an older binary wrote it, and this
            // claim writes the marker, once for the cell.
            claim_marker::Need::Backfill => {
                // An ungranted birth-form record is not a claim that an older
                // binary made: it can hide one that was lost, and a marker written
                // before the record is replaced would refuse the cell for ever
                // beside a record that nothing replaces. The claim over it is a
                // first claim. A first-form claim leaves the taken entry as its
                // trace; any other writes its record first, with a nonce, and the
                // marker after it.
                if seen.birth && !seen.proven {
                    return Ok(Some(if first_form {
                        Marks::default()
                    } else {
                        Marks {
                            claim: Some(crate::session_reader::new_nonce()),
                            marked: false,
                        }
                    }));
                }
                let marked = seen.proven || self.backfill_or_go_on(cell, seen.epoch).await;
                Ok(Some(Marks {
                    claim: None,
                    marked,
                }))
            }
            claim_marker::Need::Marker(nonce) => {
                match self.confirm_marker(cell, &nonce, seen.epoch).await? {
                    MarkerCheck::Proven => Ok(Some(claim_marker::promoted(&seen.marks, true))),
                    MarkerCheck::Refused => {
                        self.refuse_marker(cell);
                        anyhow::bail!("the claim marker of {cell} holds another claim")
                    }
                }
            }
        }
    }

    pub async fn cas_node_lease(
        &self,
        guard: CasGuard,
        record: &NodeLeaseRecord,
        stamped: &mut Option<celld_logic::log_tier::LogState>,
    ) -> Result<LeaseCasOutcome, LeaseCasError> {
        // Both guards below stop the attempt before the transport, so the
        // record in the store is untouched and the core needs no readback
        // to learn that.
        if self.probe_public_key.is_empty() {
            return Err(LeaseCasError::NotCommitted(anyhow::anyhow!(
                "refusing to publish a node lease without a signed-probe key"
            )));
        }
        let key = format!("nodes/{}.json", self.node);
        // Snapshot the folded log ONCE, before serialization: the applied
        // notification below reports THIS seq — the identity of the body
        // that landed — never a re-read of the slot.
        let (log_seq, log) = self.own_log.lock().unwrap().clone();
        // Report the stamp through the out-parameter, synchronously,
        // before the first await: a caller that times this future out
        // still learns what the possibly-landed body carried.
        *stamped = log_state_from_wire(&log);
        let body = serde_json::to_vec(&NodeLeaseWire {
            node: record.node.clone(),
            expires_ms: record.expires_ms,
            addr: record.addr.clone(),
            probe_public_key: self.probe_public_key.clone(),
            peer_protocol: record.peer_protocol,
            paced_handoff: true,
            // Part 2, after 2026-10-01: delete this line. Every reader since
            // part 1 falls back to `probe_public_key`, which is the same
            // value. See the field's doc on `NodeLeaseWire`.
            generation: record.generation.clone(),
            load: self.process_load(),
            claim_marker: true,
            // The CORE's lease writes carry the folded log through
            // UNCHANGED: the full object lives in own_log, written only by
            // the log tier's own core-mediated updates.
            log,
            session: crate::session::current().map(|session| {
                // The core carries the predecessor's tags only when it
                // resumes; a lease with its own tag alone ends the resumption.
                if record.tags.len() <= 1 {
                    session.settle_resumed(None);
                }
                LeaseSessionWire {
                    tag: session.tag(),
                    carried: record.tags.iter().skip(1).cloned().collect(),
                    mode: session.mode(),
                    format: LEAVE_FORMAT,
                }
            }),
        })
        .map_err(|error| LeaseCasError::NotCommitted(error.into()))?;
        let etag = match &guard {
            CasGuard::Absent => None,
            CasGuard::Match(etag) => Some(etag.as_str()),
        };
        let started_us = lease_request_started_us();
        let written = self.lease_bucket.put_cas_verdict(&key, body, etag).await;
        log_lease_request(
            "node_lease_write",
            format_args!("{key}"),
            self.lease_bucket.scheme(),
            started_us,
            match &written {
                Ok(crate::bucket::CasPut::Applied(_)) => LeaseRequestOutcome::Applied,
                Ok(crate::bucket::CasPut::Rejected { conflict }) => LeaseRequestOutcome::Rejected {
                    conflict: *conflict,
                },
                Err(error) => LeaseRequestOutcome::Error(error),
            },
        );
        // A clean 412/409 arrives as `Rejected`, so every failure left here
        // either carries a store answer that proves no object was written,
        // or describes a write that can have committed.
        let applied = written.map_err(|error| {
            if crate::bucket::cas_write_did_not_commit(&error) {
                LeaseCasError::NotCommitted(error)
            } else {
                LeaseCasError::Ambiguous(error)
            }
        })?;
        match applied {
            crate::bucket::CasPut::Applied(etag) => {
                let _ = self.applied.send((etag.clone(), log_seq));
                Ok(LeaseCasOutcome::Applied { etag })
            }
            // A 409-style conflict keeps the attempted guard: the core
            // retries it unchanged instead of spending a readback on an
            // ETag it already holds.
            crate::bucket::CasPut::Rejected { conflict: true } => Ok(LeaseCasOutcome::Conflict),
            crate::bucket::CasPut::Rejected { conflict: false } => Ok(LeaseCasOutcome::Rejected),
        }
    }

    fn process_load(&self) -> NodeLoadWire {
        process_load(&self.live)
    }
}

impl BucketOwnership {
    /// Replace the folded log object the next lease write carries and
    /// return its publish seq. The caller nudges a renewal and awaits
    /// `applied_log` reaching that seq; the store never initiates writes.
    pub(crate) fn set_own_log(&self, log: Option<NodeLogWire>) -> u64 {
        let mut slot = self.own_log.lock().unwrap();
        slot.0 += 1;
        slot.1 = log;
        slot.0
    }

    pub(crate) fn own_log(&self) -> Option<NodeLogWire> {
        self.own_log.lock().unwrap().1.clone()
    }

    pub(crate) fn applied_log(&self) -> tokio::sync::watch::Receiver<(String, u64)> {
        self.applied.subscribe()
    }
}

/// The class of a completed node-lease store request.
///
/// A fence names the lease state the core observed, not the store request
/// that produced it. A removed record, a replaced record and a failed read
/// are three different operator problems, so the class has to survive to the
/// log line.
enum LeaseRequestOutcome<'a> {
    Found {
        generation: &'a str,
    },
    Missing,
    Applied,
    /// A clean CAS rejection; `conflict` is the transient 409 kind that a
    /// same-guard retry may clear.
    Rejected {
        conflict: bool,
    },
    Error(&'a anyhow::Error),
}

impl LeaseRequestOutcome<'_> {
    fn class(&self) -> &'static str {
        match self {
            Self::Found { .. } => "found",
            Self::Missing => "missing",
            Self::Applied => "applied",
            Self::Rejected { .. } => "rejected",
            Self::Error(_) => "error",
        }
    }
}

/// Sample the domain clock only when the `store` target is on.
///
/// The lease path runs a few requests per TTL, so the sample is not a
/// throughput concern. It is a determinism concern: an unconditional clock
/// read in the adapter is an execution-domain effect that the simulator would
/// have to account for on every run, including the runs that never log.
fn lease_request_started_us() -> Option<u64> {
    lease_request_logging_on().then(crate::asyncrt::mono_us)
}

fn lease_request_logging_on() -> bool {
    tracing::enabled!(target: "store", tracing::Level::DEBUG)
}

/// Report one completed node-lease store request on the opt-in `store` target.
///
/// The target is off under the default `info` filter, and
/// `RUST_LOG=celld=info,store=debug` turns it on. A dedicated target rather
/// than a `CELLD_*` variable keeps the switch on the mechanism operators
/// already use for the `timing` target, so this adds no configuration surface.
fn log_lease_request(
    event: &'static str,
    key: std::fmt::Arguments<'_>,
    scheme: &str,
    started_us: Option<u64>,
    outcome: LeaseRequestOutcome<'_>,
) {
    let Some(started_us) = started_us else {
        return;
    };
    // The full chain, because the class an operator needs is usually in a
    // source: a 403 and a connection reset both arrive as a read error.
    let error = match &outcome {
        LeaseRequestOutcome::Error(error) => Some(format!("{error:#}")),
        _ => None,
    };
    tracing::debug!(
        target: "store",
        event,
        outcome = outcome.class(),
        key = %key,
        scheme,
        duration_us = crate::asyncrt::mono_us().saturating_sub(started_us),
        generation = match &outcome {
            LeaseRequestOutcome::Found { generation } => Some(*generation),
            _ => None,
        },
        conflict = match &outcome {
            LeaseRequestOutcome::Rejected { conflict } => Some(*conflict),
            _ => None,
        },
        error = error.as_deref(),
        "node lease store request completed"
    );
}

pub(crate) async fn load_node_lease(
    bucket: &Bucket,
    owner: &str,
) -> anyhow::Result<Option<NodeLeaseRecord>> {
    let key = format!("nodes/{owner}.json");
    Ok(load_json::<NodeLeaseWire>(bucket, &key)
        .await?
        .map(|(lease, etag)| NodeLeaseRecord {
            log_state: log_state_from_wire(&lease.log),
            node: lease.node,
            addr: lease.addr,
            expires_ms: lease.expires_ms,
            peer_protocol: lease.peer_protocol,
            generation: lease.generation,
            tags: lease.session.map_or_else(Vec::new, |session| {
                std::iter::once(session.tag)
                    .chain(session.carried)
                    .collect()
            }),
            etag,
        }))
}

/// The running containers of `class` on every fleet node except
/// `exclude_node`, summed from the shared capacity sample. The caller adds
/// its own live count, which the sample may not carry yet, so a node always
/// sees its own containers. One read of the sample, no per-node fetch: the
/// sample already holds every lease body. Best effort, and at most one
/// refresh interval stale, so two nodes starting the same class at once can
/// briefly exceed `max_instances` and converge on the next refresh, which
/// the container design accepts. A missing or unreadable sample counts no
/// peers.
pub async fn fleet_class_instances(bucket: &Bucket, class: &str, exclude_node: &str) -> u64 {
    let sample = match load_json::<CapacitySampleWire>(bucket, CAPACITY_SAMPLE_KEY).await {
        Ok(Some((CapacitySampleWire::Ready(sample), _))) => sample,
        // A reader inside a refresh window counts the displaced sample.
        Ok(Some((
            CapacitySampleWire::Refreshing {
                previous: Some(previous),
                ..
            },
            _,
        ))) => previous,
        _ => return 0,
    };
    sample
        .leases
        .iter()
        .filter_map(|lease| serde_json::from_str::<NodeLeaseWire>(lease.get()).ok())
        .filter(|lease| lease.node != exclude_node)
        .filter_map(|lease| lease.load.container_instances.get(class).copied())
        .sum()
}

async fn load_json<T: for<'de> Deserialize<'de>>(
    bucket: &Bucket,
    key: &str,
) -> anyhow::Result<Option<(T, String)>> {
    let Some((bytes, etag)) = bucket.get(key).await? else {
        return Ok(None);
    };
    let value = serde_json::from_slice(&bytes)
        .with_context(|| format!("decode {}://{}/{key}", bucket.scheme(), bucket.name))?;
    Ok(Some((value, etag)))
}

fn owned_cells(live: &LiveLoad) -> Option<usize> {
    live.ownership_confirmed
        .load(Ordering::Relaxed)
        .then(|| live.owned_cells.load(Ordering::Relaxed))
}

fn placement_weight(live: &LiveLoad) -> Option<u64> {
    let weight = live.placement_weight.load(Ordering::Relaxed);
    (weight > 0).then_some(weight)
}

/// Build the node load record from live counters and stored resource values.
/// `/state` uses this record for `node_load`, and reports raw memory separately.
pub(crate) fn process_load(live: &LiveLoad) -> NodeLoadWire {
    // One stored sample for both numbers. Resampling RSS here would pair two
    // instants and report allocator retention that never occurred.
    let sample = live.sample();
    // A 1-byte floor is the sentinel before a sample or on a platform without /proc.
    // Both numbers take it, so the in-use figure can never read as zero beside
    // a real resident set size.
    let rss_bytes = sample.rss_bytes.max(1);
    let in_use_bytes = sample.in_use_bytes.max(1).min(rss_bytes);

    NodeLoadWire {
        // Version the whole record, including live counters. Reusing the resource
        // sample's time would retain peers' capacity reservations across renewals.
        sampled_ms: now_ms(),
        owned_cells: owned_cells(live),
        placement_weight: placement_weight(live),
        bucket_format: Some(celld_logic::format::BUCKET_FORMAT),
        registry: crate::registry_seed::follows_rule(),
        rss_bytes,
        in_use_bytes: Some(in_use_bytes),
        cgroup_working_set_bytes: sample.cgroup_working_set_bytes,
        cgroup_current_bytes: sample.cgroup_current_bytes,
        open_fds: sample.open_fds,
        fd_limit: sample.fd_limit,
        cpu_percent_x100: sample.cpu_percent_x100,
        resident_cells: live.resident_cells.load(Ordering::Relaxed),
        host_websockets: live.host_websockets.load(Ordering::Relaxed),
        pressured: live.pressured.load(Ordering::Relaxed),
        memory_headroom: Some(live.memory_headroom.load(Ordering::Relaxed)),
        shed_cells: live.shed_cells.load(Ordering::Relaxed),
        restoring: live.restoring.load(Ordering::Relaxed),
        rebalance_paused: Some(live.rebalance_paused.load(Ordering::Relaxed)),
        draining: Some(
            live.draining.load(Ordering::Relaxed) || live.stopping.load(Ordering::Relaxed),
        ),
        ingress_only: Some(live.ingress_only.load(Ordering::Relaxed)),
        // Published each renewal, so a peer sees a start or stop within a
        // renewal and a sample refresh. Empty on a node with no engine.
        container_instances: crate::container::running_instances_by_class(),
    }
}

#[cfg(test)]
mod registry_answer_tests {
    use super::*;
    use celld_logic::lost_record::Answer;

    #[test]
    fn latencies_fill_a_fixed_histogram_and_report_counts_and_percentiles() {
        let answers = RegistryAnswers::default();
        for micros in 0..10_000_u64 {
            answers.record(Answer::New, false, 100 + micros % 50, 3_000);
        }
        answers.record(Answer::New, false, u64::MAX, 3_000);
        let json = answers.to_json();
        assert_eq!(json["lookup_us"]["count"], 10_001);
        assert_eq!(json["lookup_us"]["p50_us"], 128, "below 2^7 microseconds");
        assert_eq!(json["list_us"]["p99_us"], 4_096);
        assert_eq!(json["new"]["no_ltx"], 10_001);
        assert!(
            json["lookup_us"]["buckets_log2_us"]
                .as_array()
                .unwrap()
                .len()
                == 32
        );
        assert!(RegistryAnswers::default().to_json()["lookup_us"]["p50_us"].is_null());
    }
}

#[cfg(test)]
mod session_wire_tests {
    use super::*;

    /// With no session (the flag `off`, or an older binary) the bytes of the
    /// ownership record and of the lease are the ones written before sessions.
    #[test]
    fn without_a_session_the_wire_bytes_are_unchanged() {
        let body = serde_json::to_vec(&OwnerWire {
            node: "n1",
            epoch: 7,
            by: None,
            nonce: None,
            over: &[],
            leave: None,
            birth: false,
            claim: None,
            marked: false,
        })
        .unwrap();
        assert_eq!(body, br#"{"node":"n1","epoch":7}"#);
        let body = serde_json::to_vec(&OwnerWire {
            node: "n1",
            epoch: 7,
            by: Some("ab"),
            nonce: None,
            over: &[],
            leave: None,
            birth: false,
            claim: None,
            marked: false,
        })
        .unwrap();
        assert_eq!(body, br#"{"node":"n1","epoch":7,"by":"ab"}"#);

        let lease: NodeLeaseWire = serde_json::from_value(serde_json::json!({
            "node": "n1", "expires_ms": 5, "addr": "a",
            "probe_public_key": "k", "peer_protocol": 1,
        }))
        .unwrap();
        assert!(lease.session.is_none());
        let body = serde_json::to_string(&lease).unwrap();
        assert_eq!(
            body,
            r##"{"node":"n1","expires_ms":5,"addr":"a","probe_public_key":"k","peer_protocol":1,"paced_handoff":false,"ownership_index_generation":"k","load":{"sampled_ms":0,"owned_cells":null,"placement_weight":null,"bucket_format":null,"registry":false,"resident_cells":0,"host_websockets":0,"rss_bytes":0,"in_use_bytes":null,"cgroup_working_set_bytes":null,"cgroup_current_bytes":null,"cpu_percent_x100":0,"open_fds":0,"fd_limit":0,"pressured":false,"memory_headroom":null,"shed_cells":0,"restoring":0,"rebalance_paused":null,"draining":null,"ingress_only":null}}"##
        );
    }

    /// A node that begins a graceful stop says so in its lease, whether or not the
    /// core has begun to give cells away: a preserved stop gives none away, and a
    /// peer that recruits log members must still pass over it.
    #[test]
    fn a_stopping_node_publishes_draining_in_its_lease() {
        let live = LiveLoad::default();
        assert_eq!(process_load(&live).draining, Some(false));
        live.stopping.store(true, Ordering::Relaxed);
        assert_eq!(process_load(&live).draining, Some(true));
        let live = LiveLoad::default();
        live.draining.store(true, Ordering::Relaxed);
        assert_eq!(process_load(&live).draining, Some(true));
    }

    #[test]
    fn a_lease_session_round_trips_and_a_record_without_by_reads() {
        let lease: NodeLeaseWire = serde_json::from_value(serde_json::json!({
            "node": "n1", "expires_ms": 5, "probe_public_key": "k",
            "session": {"tag": "aa", "carried": ["bb"], "mode": "shadow"},
        }))
        .unwrap();
        let again: NodeLeaseWire =
            serde_json::from_slice(&serde_json::to_vec(&lease).unwrap()).unwrap();
        assert_eq!(again.session, lease.session);
        let owner: OwnerWireOwned = serde_json::from_str(r#"{"node":"n","epoch":1}"#).unwrap();
        assert_eq!(owner.by, None);
    }
}

#[cfg(test)]
mod grant_tests {
    use super::*;
    use crate::bucket::Bucket;
    use crate::session::{Mode, Session};

    const NODE: &str = "node-a";

    /// The tests that shorten the bound of a claim step share one process-wide
    /// setting, so they run one at a time.
    static SHORT_WAIT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn world() -> (tempfile::TempDir, Bucket, BucketOwnership) {
        crate::asyncrt::install_test_host_runtime();
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::open_dev(&dir.path().join("bucket.db")).unwrap();
        let ownership = BucketOwnership::new(
            bucket.clone(),
            bucket.clone(),
            NODE.to_owned(),
            "key".to_owned(),
        );
        (dir, bucket, ownership)
    }

    fn lease(expires_ms: u64, format: Option<u32>) -> NodeLeaseWire {
        let mut value = serde_json::json!({
            "node": "m", "expires_ms": expires_ms, "probe_public_key": "k",
        });
        if let Some(format) = format {
            value["session"] = serde_json::json!(
                {"tag": "aa", "mode": "shadow", "format": format}
            );
        }
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn a_lease_is_capable_only_with_the_format_and_while_it_lives() {
        assert!(lease_capable(&lease(10_000, Some(SESSION_FORMAT)), 5_000));
        assert!(
            !lease_capable(&lease(10_000, Some(0)), 5_000),
            "a build without it"
        );
        assert!(!lease_capable(&lease(10_000, None), 5_000), "no session");
        assert!(
            !lease_capable(&lease(4_000, Some(SESSION_FORMAT)), 5_000),
            "expired"
        );
        // A lease written before the field existed reads as format 0.
        let older: NodeLeaseWire = serde_json::from_value(serde_json::json!({
            "node": "m", "expires_ms": 10_000, "probe_public_key": "k",
            "session": {"tag": "aa", "carried": ["bb"], "mode": "shadow"},
        }))
        .unwrap();
        assert!(!lease_capable(&older, 5_000));
    }

    async fn put_lease(bucket: &Bucket, node: &str, lease: &NodeLeaseWire) {
        let body = serde_json::to_vec(lease).unwrap();
        bucket
            .put_cas(&format!("nodes/{node}.json"), body, None)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn the_first_record_waits_for_leases_that_read_it() {
        let (_dir, bucket, ownership) = world();
        let future = now_ms() + 60_000;
        put_lease(&bucket, "m", &lease(future, Some(SESSION_FORMAT))).await;
        assert!(ownership.all_leases_capable(true).await);
        // A build that writes a session and reads neither marks nor nonces.
        put_lease(&bucket, "older", &lease(future, Some(0))).await;
        assert!(!ownership.all_leases_capable(true).await);
        // The judging cache still says no for a while, and a fresh read agrees.
        assert!(!ownership.all_leases_capable(false).await);
    }

    /// A build from before the birth-form record ignores `birth` and runs no P3, so
    /// it must not stand beside a session that grants without a read: a live lease
    /// that advertises the marks format only closes the grant gate, though it
    /// still reads marks and first-form records.
    /// While grants are being asked, the answer about the leases is kept fresh off
    /// the request path, so a grant does not read the leases itself; with no grant
    /// asked for a while nothing is read.
    #[tokio::test]
    async fn the_grant_gate_is_kept_warm_only_while_grants_are_asked() {
        let (_dir, bucket, ownership) = world();
        let future = now_ms() + 60_000;
        put_lease(&bucket, "m", &lease(future, Some(BIRTH_FORMAT))).await;
        // The test clock starts at the process: let it pass the refresh age.
        crate::asyncrt::sleep(std::time::Duration::from_millis(1_700)).await;
        let stale = crate::asyncrt::mono_ms().saturating_sub(GRANT_LEASES_MAX_AGE_MS + 500);
        assert!(stale > 0);
        // Never asked: the refresh reads nothing.
        *ownership.records_gate.lock().unwrap() = (stale.max(1), BIRTH_FORMAT);
        ownership.refresh_grant_gate().await;
        assert_eq!(ownership.records_gate.lock().unwrap().0, stale.max(1));
        // A grant was asked: the refresh reads, and the answer is young again.
        let _ = ownership.may_grant().await;
        *ownership.records_gate.lock().unwrap() = (stale.max(1), BIRTH_FORMAT);
        ownership.refresh_grant_gate().await;
        let read_at = ownership.records_gate.lock().unwrap().0;
        assert!(read_at > stale.max(1), "refreshed");
        // A young answer is not read again.
        ownership.refresh_grant_gate().await;
        assert_eq!(ownership.records_gate.lock().unwrap().0, read_at);
        // The refresh sees an older build that appeared: the gate closes.
        put_lease(&bucket, "a4", &lease(future, Some(SESSION_FORMAT))).await;
        *ownership.records_gate.lock().unwrap() = (stale.max(1), BIRTH_FORMAT);
        ownership.refresh_grant_gate().await;
        assert_eq!(ownership.records_gate.lock().unwrap().1, SESSION_FORMAT);
    }

    /// Many first requests of minted agents ask for a grant at once, on a node
    /// whose gates are cold. Each lease is read once for all of them, not once
    /// for each caller.
    #[tokio::test]
    async fn concurrent_grant_asks_on_a_cold_gate_read_each_lease_once() {
        let (_dir, bucket, ownership) = world();
        *ownership.own_log.lock().unwrap() = (
            1,
            Some(NodeLogWire {
                state: "open".into(),
                epoch: 1,
                ensemble: vec!["m".into(), "n".into()],
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            }),
        );
        let future = now_ms() + 60_000;
        put_lease(&bucket, "m", &lease(future, Some(BIRTH_FORMAT))).await;
        put_lease(&bucket, "n", &lease(future, Some(BIRTH_FORMAT))).await;
        crate::asyncrt::sleep(std::time::Duration::from_millis(1_700)).await;
        // A read takes long enough for every caller to arrive while it is in flight.
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_millis(100);
        let asks = (0..200).map(|_| ownership.may_grant());
        futures_util::future::join_all(asks).await;
        // Two members for the marks gate, and the listing's two leases for the
        // records gate.
        let reads = ownership
            .lease_reads
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            reads, 4,
            "each lease once for each gate, not once per caller"
        );
    }

    /// A caller that needs a fresh answer never takes a read that began before it
    /// arrived, even when both are in the same millisecond.
    #[tokio::test]
    async fn a_fresh_ask_does_not_take_a_read_that_began_before_it() {
        let (_dir, bucket, ownership) = world();
        put_lease(&bucket, "m", &lease(now_ms() + 60_000, Some(BIRTH_FORMAT))).await;
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_millis(100);
        let mut first = Box::pin(ownership.all_leases_at(BIRTH_FORMAT, GRANT_LEASES_MAX_AGE_MS));
        // The first read has begun.
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        let second = ownership.all_leases_at(BIRTH_FORMAT, 0);
        let (_, _) = futures_util::future::join(first, second).await;
        assert_eq!(
            ownership.lease_reads.load(Ordering::Relaxed),
            2,
            "the fresh ask reads for itself"
        );
    }

    /// Reads run one at a time and a later one can publish before a waiting
    /// caller is scheduled. The caller takes the answer of the read it waited for,
    /// not the later read's, which here failed.
    #[tokio::test]
    async fn a_caller_takes_the_answer_of_the_read_it_waited_for() {
        let (_dir, _bucket, ownership) = world();
        // Read 1 is in flight: the caller waits for it.
        ownership.records.started.store(1, Ordering::SeqCst);
        let mut caller = Box::pin(ownership.all_leases_at(BIRTH_FORMAT, GRANT_LEASES_MAX_AGE_MS));
        assert!(futures_util::poll!(caller.as_mut()).is_pending());

        let began = crate::asyncrt::mono_ms().max(1);
        ownership.records.publish(1, began, BIRTH_FORMAT, true);
        ownership.records.publish(2, began, 0, false);

        assert_eq!(
            ownership.records_gate.lock().unwrap().1,
            0,
            "later read failed"
        );
        assert!(caller.await, "the first read's answer, not the second's");
    }

    /// A later read that really answers no (a lease below the format, not a read
    /// that failed) beats the yes of the read a waiting caller was told to wait
    /// for: the yes is older than a no that is already published.
    #[tokio::test]
    async fn a_real_no_of_a_later_read_beats_the_yes_a_waiter_waited_for() {
        let (_dir, _bucket, ownership) = world();
        ownership.records.started.store(1, Ordering::SeqCst);
        let mut caller = Box::pin(ownership.all_leases_at(BIRTH_FORMAT, GRANT_LEASES_MAX_AGE_MS));
        assert!(futures_util::poll!(caller.as_mut()).is_pending());

        let began = crate::asyncrt::mono_ms().max(1);
        ownership.records.publish(1, began, BIRTH_FORMAT, true);
        // Read 2 listed a lease that advertises no format: a real no.
        ownership.records.publish(2, began, 0, true);
        assert!(!caller.await, "a newer real no wins");
    }

    /// Twenty callers ask whether the members read marks while one lease read
    /// stalls. Every caller declines within its bound, and the read is made once.
    #[tokio::test]
    async fn a_stalled_lease_read_declines_every_marks_caller_within_the_bound() {
        let (_dir, bucket, ownership) = world();
        put_lease(
            &bucket,
            "m",
            &lease(now_ms() + 60_000, Some(SESSION_FORMAT)),
        )
        .await;
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_secs(30);
        let ensemble = vec!["m".to_string()];
        let began = crate::asyncrt::mono_ms();
        let asks = (0..20).map(|_| ownership.members_read_marks(&ensemble));
        let answers = crate::asyncrt::timeout(
            std::time::Duration::from_secs(8),
            futures_util::future::join_all(asks),
        )
        .await
        .expect("every caller returned within the bound");
        assert!(
            answers.iter().all(|answer| !answer),
            "a stalled read grants"
        );
        assert!(crate::asyncrt::mono_ms() - began < 5_000, "bounded");
        assert_eq!(
            ownership.lease_reads.load(Ordering::Relaxed),
            1,
            "one read for all callers"
        );
    }

    /// A caller that needs the answer within a bound does not take a read that
    /// takes longer: it declines at the bound, and the read still publishes.
    #[tokio::test]
    async fn a_caller_does_not_wait_for_a_read_past_its_bound() {
        let (_dir, bucket, ownership) = world();
        put_lease(&bucket, "m", &lease(now_ms() + 60_000, Some(BIRTH_FORMAT))).await;
        crate::asyncrt::sleep(std::time::Duration::from_millis(1_700)).await;
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_millis(1_500);
        let first = ownership.all_leases_at(BIRTH_FORMAT, GRANT_LEASES_MAX_AGE_MS);
        let second = ownership.all_leases_at(BIRTH_FORMAT, GRANT_LEASES_MAX_AGE_MS);
        let (reader, waiter) = futures_util::future::join(first, second).await;
        assert!(!reader && !waiter, "a read past the bound grants nothing");
        // The read was not lost with its callers.
        crate::asyncrt::sleep(std::time::Duration::from_millis(700)).await;
        assert_eq!(ownership.lease_reads.load(Ordering::Relaxed), 1);
        assert_ne!(ownership.records_gate.lock().unwrap().0, 0, "published");
    }

    /// One read of a store that is slower than the callers' own timeout, and a
    /// caller every 100 ms that is cancelled before it ends: the read is not
    /// cancelled with them, so it publishes, and the callers that come after it
    /// are answered.
    #[tokio::test]
    async fn a_slow_read_publishes_although_every_caller_is_cancelled() {
        let (_dir, bucket, ownership) = world();
        put_lease(
            &bucket,
            "m",
            &lease(now_ms() + 60_000, Some(SESSION_FORMAT)),
        )
        .await;
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_millis(800);
        let callers = (0..15).map(|index| {
            let ownership = &ownership;
            async move {
                crate::asyncrt::sleep(std::time::Duration::from_millis(100 * index)).await;
                crate::asyncrt::timeout(
                    std::time::Duration::from_millis(500),
                    ownership.all_leases_capable(true),
                )
                .await
                .is_ok()
            }
        });
        let answered = futures_util::future::join_all(callers).await;
        assert!(
            ownership.records_gate.lock().unwrap().0 != 0,
            "a read published although its callers were cancelled"
        );
        // After the arrivals stop a fresh ask is answered, and so is one that takes
        // what is kept.
        assert!(ownership.all_leases_capable(true).await);
        assert!(ownership.all_leases_capable(false).await);
        let _ = answered;
    }

    /// A read past its own bound publishes format 0, so the callers decline
    /// instead of waiting on it.
    #[tokio::test]
    async fn a_read_past_its_own_bound_publishes_no() {
        let (_dir, bucket, ownership) = world();
        put_lease(
            &bucket,
            "m",
            &lease(now_ms() + 60_000, Some(SESSION_FORMAT)),
        )
        .await;
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_secs(30);
        let began = crate::asyncrt::mono_ms();
        assert!(!ownership.all_leases_capable(false).await);
        assert!(!ownership.all_leases_capable(true).await);
        assert!(crate::asyncrt::mono_ms() - began < 8_000);
        assert_eq!(ownership.records_gate.lock().unwrap().1, 0);
    }

    /// Callers that take what is kept share one read of the records gate: a
    /// listing and one read for each lease.
    #[tokio::test]
    async fn concurrent_cold_records_reads_make_one_listing() {
        let (_dir, bucket, ownership) = world();
        let future = now_ms() + 60_000;
        put_lease(&bucket, "m", &lease(future, Some(SESSION_FORMAT))).await;
        put_lease(&bucket, "n", &lease(future, Some(SESSION_FORMAT))).await;
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_millis(100);
        let asks = (0..200).map(|_| ownership.all_leases_capable(false));
        for answer in futures_util::future::join_all(asks).await {
            assert!(answer);
        }
        assert_eq!(ownership.lease_lists.load(Ordering::Relaxed), 1);
        assert_eq!(ownership.lease_reads.load(Ordering::Relaxed), 2);
    }

    /// The grant path reads only the answer it holds: while grants are being asked,
    /// a fresh answer is used with no read of the store (a slow store changes
    /// nothing), and one older than the bound fails closed, also without a read.
    #[tokio::test]
    async fn a_warm_grant_gate_reads_nothing_and_a_stale_one_fails_closed() {
        let (_dir, _bucket, ownership) = world();
        *ownership.own_log.lock().unwrap() = (
            1,
            Some(NodeLogWire {
                state: "open".into(),
                epoch: 1,
                ensemble: vec!["m".into()],
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            }),
        );
        let future = now_ms() + 60_000;
        put_lease(&_bucket, "m", &lease(future, Some(BIRTH_FORMAT))).await;
        crate::asyncrt::sleep(std::time::Duration::from_millis(1_700)).await;
        // The first ask after an idle spell reads the leases itself.
        assert!(ownership.may_grant().await);
        // Now grants are being asked, and every read of the store is slow: the
        // answer that is held is used, and nothing waits.
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_secs(30);
        let began = crate::asyncrt::mono_ms();
        assert!(ownership.may_grant().await, "a fresh answer");
        assert!(crate::asyncrt::mono_ms() - began < 2_000, "no read");
        // The answer ages past the bound with nothing refreshing it: the grant is
        // not made, again without a read.
        let aged = crate::asyncrt::mono_ms().saturating_sub(GRANT_LEASES_MAX_AGE_MS + 100);
        *ownership.records_gate.lock().unwrap() = (aged.max(1), BIRTH_FORMAT);
        let began = crate::asyncrt::mono_ms();
        assert!(!ownership.may_grant().await, "a stale answer fails closed");
        assert!(crate::asyncrt::mono_ms() - began < 2_000, "no read");
        // A fresh answer that says an older build is live also closes it.
        *ownership.records_gate.lock().unwrap() =
            (crate::asyncrt::mono_ms().max(1), SESSION_FORMAT);
        assert!(!ownership.may_grant().await);
    }

    #[tokio::test]
    async fn a_live_lease_below_the_birth_format_closes_the_grant_gate() {
        let (_dir, bucket, ownership) = world();
        // The test clock starts at the process: let it pass the bound.
        crate::asyncrt::sleep(std::time::Duration::from_millis(1_700)).await;
        let future = now_ms() + 60_000;
        *ownership.own_log.lock().unwrap() = (
            1,
            Some(NodeLogWire {
                state: "open".into(),
                epoch: 1,
                ensemble: vec!["m".into()],
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            }),
        );
        put_lease(&bucket, "m", &lease(future, Some(BIRTH_FORMAT))).await;
        assert!(ownership.may_grant().await);
        // A node that reads marks and nonces but not the birth form.
        put_lease(&bucket, "a4", &lease(future, Some(SESSION_FORMAT))).await;
        *ownership.records_gate.lock().unwrap() = (0, 0);
        ownership
            .last_grant_ask
            .store(0, std::sync::atomic::Ordering::Relaxed);
        assert!(!ownership.may_grant().await, "a format-1 member");
        assert!(
            ownership.all_leases_capable(true).await,
            "first-form records are still read by it"
        );
        // Its lease ending reopens the gate.
        bucket.delete("nodes/a4.json").await.unwrap();
        *ownership.records_gate.lock().unwrap() = (0, 0);
        ownership
            .last_grant_ask
            .store(0, std::sync::atomic::Ordering::Relaxed);
        assert!(ownership.may_grant().await);
        // An older node that starts after the last read closes the gate within
        // `GRANT_LEASES_MAX_AGE_MS`, not after the five seconds of the judging cache.
        put_lease(&bucket, "a4", &lease(future, Some(SESSION_FORMAT))).await;
        let aged = crate::asyncrt::mono_ms().saturating_sub(GRANT_LEASES_MAX_AGE_MS + 500);
        *ownership.records_gate.lock().unwrap() = (aged.max(1), BIRTH_FORMAT);
        assert!(
            !ownership.may_grant().await,
            "an answer older than a second"
        );
    }

    /// A member that advertises the older format reads grants and not leave marks:
    /// the answer for the format of the leave marks is no, and for the grants yes.
    #[tokio::test]
    async fn a_member_of_the_older_format_gets_no_leave_marks() {
        let (_dir, bucket, ownership) = world();
        let future = now_ms() + 60_000;
        put_lease(&bucket, "m", &lease(future, Some(LEAVE_FORMAT))).await;
        put_lease(&bucket, "old", &lease(future, Some(BIRTH_FORMAT))).await;
        let members = |names: &[&str]| -> Vec<(String, String)> {
            names
                .iter()
                .map(|n| (n.to_string(), "k".to_string()))
                .collect()
        };
        let both = members(&["m", "old"]);
        // The first call names the members to read; the refresh reads them.
        let _ = ownership.members_cached_at(&both, SESSION_FORMAT);
        ownership.refresh_member_capability().await;
        assert_eq!(
            ownership.members_cached_at(&both, SESSION_FORMAT),
            Some(true)
        );
        assert_eq!(
            ownership.members_cached_at(&both, LEAVE_FORMAT),
            Some(false),
            "a format-2 member gets no leave marks"
        );
        assert_eq!(
            ownership.members_cached_at(&members(&["m"]), LEAVE_FORMAT),
            Some(true)
        );
    }

    /// A node that asks for no grant reads no lease for the members' answers, and
    /// the read that decides a grant leaves those answers fresh, so the first
    /// grant after an idle spell needs no read of the refresh.
    #[tokio::test]
    async fn the_members_answers_are_read_only_while_a_grant_wants_them() {
        let (_dir, bucket, ownership) = world();
        *ownership.own_log.lock().unwrap() = (
            1,
            Some(NodeLogWire {
                state: "open".into(),
                epoch: 1,
                ensemble: vec!["m".into()],
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            }),
        );
        put_lease(
            &bucket,
            "m",
            &lease(now_ms() + 60_000, Some(SESSION_FORMAT)),
        )
        .await;
        let members = vec![("m".to_string(), "k".to_string())];
        // Idle: nothing was asked, so the refresh reads nothing and no answer is kept.
        ownership.refresh_member_capability_for(false).await;
        assert!(ownership.member_caps.lock().unwrap().is_empty());
        // A grant is decided: its own read leaves the member's answer.
        assert!(ownership.members_read_marks(&["m".to_string()]).await);
        assert!(ownership.member_caps.lock().unwrap().contains_key("m"));
        // The grant alone wakes the refresh, which goes on reading for a while. No
        // round has asked yet: that would wake it as well.
        ownership.member_caps.lock().unwrap().clear();
        ownership.refresh_member_capability_for(false).await;
        assert!(ownership.member_caps.lock().unwrap().contains_key("m"));
        // A round that carries the mark finds the answer.
        assert_eq!(
            ownership.members_cached_at(&members, SESSION_FORMAT),
            Some(true)
        );
    }

    #[test]
    fn the_refresh_goes_quiet_once_nothing_has_asked_for_a_while() {
        let ago = MEMBER_CAP_KEEP_WARM_MS;
        assert!(!member_caps_wanted(0, 1_000_000, false), "never asked");
        assert!(
            member_caps_wanted(999_000, 1_000_000, false),
            "asked lately"
        );
        assert!(member_caps_wanted(1_000_000 - ago, 1_000_000, false));
        assert!(!member_caps_wanted(1_000_000 - ago - 1, 1_000_000, false));
        assert!(member_caps_wanted(0, 1_000_000, true), "a mark waits");
    }

    /// An ensemble member whose lease has expired cannot prove a mark, however
    /// many tags it carries.
    #[tokio::test]
    async fn an_expired_member_does_not_open_the_gate_for_marks() {
        let (_dir, bucket, ownership) = world();
        *ownership.own_log.lock().unwrap() = (
            1,
            Some(NodeLogWire {
                state: "open".into(),
                epoch: 1,
                ensemble: vec!["m".into()],
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            }),
        );
        put_lease(
            &bucket,
            "m",
            &lease(now_ms() + 60_000, Some(SESSION_FORMAT)),
        )
        .await;
        assert!(ownership.marks_allowed().await);
        // The same member, expired: the cached answer is not reused.
        *ownership.marks_gate.lock().unwrap() = (0, MarksAnswer::default());
        bucket.delete("nodes/m.json").await.unwrap();
        put_lease(
            &bucket,
            "m",
            &lease(now_ms().saturating_sub(1), Some(SESSION_FORMAT)),
        )
        .await;
        assert!(!ownership.marks_allowed().await);
    }

    /// A member without the format joins the ensemble after a grant: the round
    /// to the new set may not carry marks.
    #[tokio::test]
    async fn a_member_without_the_format_that_joins_later_closes_the_gate_for_marks() {
        let (_dir, bucket, ownership) = world();
        let future = now_ms() + 60_000;
        put_lease(&bucket, "m", &lease(future, Some(SESSION_FORMAT))).await;
        put_lease(&bucket, "older", &lease(future, Some(0))).await;
        assert!(ownership.members_read_marks(&["m".to_string()]).await);
        // The ensemble now names the older node as well.
        assert!(
            !ownership
                .members_read_marks(&["m".to_string(), "older".to_string()])
                .await
        );
        // And an empty ensemble reads nothing.
        assert!(!ownership.members_read_marks(&[]).await);
    }

    /// A slow read of the members' leases does not hold a request in `shadow`
    /// beyond its bound: the step is cut, counted, and the request goes on.
    #[tokio::test]
    async fn slow_lease_reads_do_not_hold_a_shadow_request_past_its_bound() {
        let (_dir, bucket, ownership) = world();
        *ownership.own_log.lock().unwrap() = (
            1,
            Some(NodeLogWire {
                state: "open".into(),
                epoch: 1,
                ensemble: vec!["m".into(), "n".into()],
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            }),
        );
        let future = now_ms() + 60_000;
        put_lease(&bucket, "m", &lease(future, Some(SESSION_FORMAT))).await;
        put_lease(&bucket, "n", &lease(future, Some(SESSION_FORMAT))).await;
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_secs(30);
        let session = Session::with_tag(Mode::Shadow, [8; 8], &[]);
        let scope = scope_of(&session, 0);
        let began = crate::asyncrt::mono_ms();
        ownership
            .after_first_record(&session, &scope)
            .await
            .expect("a slow store does not fail a shadow request");
        assert!(
            crate::asyncrt::mono_ms() - began < 2_000,
            "bounded by the shadow wait, not by the lease reads"
        );
        assert!(!session.is_pending_scope(&scope));
    }

    #[tokio::test]
    async fn a_waive_without_evidence_fails_closed_in_read_and_goes_on_in_shadow() {
        let (_dir, _bucket, ownership) = world();
        // No header was ever written: there is no evidence that the record was
        // written before a seal.
        let shadow = Session::with_tag(Mode::Shadow, [1; 8], &[]);
        let strict = Session::with_tag(Mode::On, [2; 8], &[]);
        for (session, fails_closed) in [(&shadow, false), (&strict, true)] {
            let scope = scope_of(session, 0);
            let outcome = ownership.after_first_record(session, &scope).await;
            assert_eq!(outcome.is_err(), fails_closed, "{:?}", session.mode());
            assert_eq!(
                session.is_pending_scope(&scope),
                fails_closed,
                "a retry of a cell without evidence must not activate it"
            );
        }
    }

    /// With an ensemble whose member never proves the mark, a request in
    /// `shadow` waits at most a short bound, does not fail and leaves the cell
    /// able to activate.
    #[tokio::test]
    async fn a_mark_that_is_never_proven_does_not_hold_or_wedge_a_request_in_shadow() {
        let (_dir, bucket, ownership) = world();
        *ownership.own_log.lock().unwrap() = (
            1,
            Some(NodeLogWire {
                state: "open".into(),
                epoch: 1,
                ensemble: vec!["m".into()],
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            }),
        );
        put_lease(
            &bucket,
            "m",
            &lease(now_ms() + 60_000, Some(SESSION_FORMAT)),
        )
        .await;
        let session = Session::with_tag(Mode::Shadow, [3; 8], &[]);
        let scope = scope_of(&session, 0);
        let began = crate::asyncrt::mono_ms();
        ownership
            .after_first_record(&session, &scope)
            .await
            .expect("a failing grant does not fail a request in shadow");
        assert!(crate::asyncrt::mono_ms() - began < 3_000);
        assert!(!session.is_pending_scope(&scope), "never wedged");
        assert!(session.is_granted(0), "the grant stays recorded");
    }

    /// An ensemble open, with one capable member.
    async fn world_with_an_ensemble() -> (tempfile::TempDir, BucketOwnership) {
        let (dir, bucket, ownership) = world();
        *ownership.own_log.lock().unwrap() = (
            1,
            Some(NodeLogWire {
                state: "open".into(),
                epoch: 1,
                ensemble: vec!["m".into()],
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            }),
        );
        put_lease(
            &bucket,
            "m",
            &lease(now_ms() + 60_000, Some(SESSION_FORMAT)),
        )
        .await;
        (dir, ownership)
    }

    /// An id decided as a birth whose ensemble is lost between the decision and the
    /// append of its mark waits for the next ensemble: the mark is not appended
    /// yet, so nothing rests on it, and the request is not refused.
    #[tokio::test]
    async fn a_birth_whose_ensemble_is_replaced_before_its_mark_is_appended_is_not_refused() {
        static LIVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        let (_dir, ownership) = world_with_an_ensemble().await;
        ownership.set_ensemble_probe(|| LIVE.load(Ordering::SeqCst));
        let session = Session::with_tag(Mode::Read, [4; 8], &[]);
        let scope = scope_of(&session, 0);
        session.decide_birth(0, true);
        let raise = crate::asyncrt::spawn(async {
            crate::asyncrt::sleep(std::time::Duration::from_millis(400)).await;
            LIVE.store(true, Ordering::SeqCst);
        });
        // The mark of the grant waits for a proof that no test ship loop gives; the
        // request is cut off once it has been appended.
        let appended = async {
            while !session.is_granted(0) {
                crate::asyncrt::sleep(std::time::Duration::from_millis(20)).await;
            }
        };
        let run = Box::pin(ownership.after_first_record(&session, &scope));
        let until = Box::pin(crate::asyncrt::timeout(
            std::time::Duration::from_secs(8),
            appended,
        ));
        futures_util::future::select(run, until).await;
        raise.await.unwrap();
        assert!(
            session.is_granted(0),
            "the mark was appended once the ensemble was back"
        );
        assert!(
            !session.is_pending_scope(&scope),
            "the cell is not left pending"
        );
        let _ = crate::session::take_marks();
    }

    /// The claim of a birth that is being settled refuses a read of its record, and
    /// a claim that ends without being finished (an error, a cancel, a timeout of
    /// the caller) leaves the id pending: a record may be in the bucket that no
    /// grant covers, and nothing may activate the cell on it.
    #[test]
    fn a_claim_that_settles_refuses_a_read_and_a_claim_that_is_dropped_leaves_the_id_pending() {
        let session = Session::with_tag(Mode::Read, [7; 8], &[]);
        let scope = scope_of(&session, 0);
        session.decide_birth(0, true);
        assert!(!session.refuses_claim_read(&scope));
        // Finished: the id is as the rules left it.
        let settling = session.settle_birth(&scope).expect("a birth settles");
        assert!(
            session.refuses_claim_read(&scope),
            "refused while it settles"
        );
        settling.finish();
        assert!(!session.refuses_claim_read(&scope));
        assert!(!session.is_pending_scope(&scope));
        // Dropped without being finished: pending, and never a moment with neither.
        drop(session.settle_birth(&scope).unwrap());
        assert!(session.is_pending_scope(&scope));
        assert!(session.refuses_claim_read(&scope));
        // A waived id settles too; an error after its step is done leaves it healthy.
        let other = scope_of(&session, 1);
        session.decide_birth(1, false);
        let settling = session.settle_birth(&other).unwrap();
        assert!(session.refuses_claim_read(&other));
        session.note_settled(1);
        drop(settling);
        assert!(!session.refuses_claim_read(&other));
        drop(session.settle_birth(&other).unwrap());
        assert!(session.is_pending_scope(&other));
        // `shadow` rests on no grant and settles nothing.
        let shadow = Session::with_tag(Mode::Shadow, [8; 8], &[]);
        let shadow_scope = scope_of(&shadow, 0);
        shadow.decide_birth(0, true);
        assert!(shadow.settle_birth(&shadow_scope).is_none());
    }

    /// The wait for the ensemble and the wait for the proof share one budget.
    #[tokio::test]
    async fn the_wait_for_the_ensemble_and_the_proof_share_one_budget() {
        let (_dir, ownership) = world_with_an_ensemble().await;
        ownership.set_ensemble_probe(|| true);
        BIRTH_BUDGET_OVERRIDE_MS.store(1_500, Ordering::SeqCst);
        let session = Session::with_tag(Mode::Read, [9; 8], &[]);
        let scope = scope_of(&session, 0);
        session.decide_birth(0, true);
        let began = crate::asyncrt::mono_ms();
        // No ship loop proves the mark; the default proof wait is ten seconds.
        let outcome = ownership.after_first_record(&session, &scope).await;
        BIRTH_BUDGET_OVERRIDE_MS.store(0, Ordering::SeqCst);
        let _ = crate::session::take_marks();
        assert!(outcome.is_err());
        assert!(
            crate::asyncrt::mono_ms() - began < 4_000,
            "held {} ms",
            crate::asyncrt::mono_ms() - began
        );
        assert!(session.is_pending_scope(&scope));
    }

    /// A failed read of the members' leases is not kept as "no": the next ask reads
    /// again, so a wait for the ensemble can recover from it.
    #[tokio::test]
    async fn a_failed_read_of_the_members_is_not_kept() {
        let (_dir, bucket, ownership) = world();
        let members = vec!["m".to_string()];
        // A lease that cannot be read: the read fails, and says nothing about the member.
        bucket
            .put_cas("nodes/m.json", b"not a lease".to_vec(), None)
            .await
            .unwrap();
        assert!(!ownership.members_read_marks(&members).await);
        let (_, etag) = bucket.get("nodes/m.json").await.unwrap().unwrap();
        let body = serde_json::to_vec(&lease(now_ms() + 60_000, Some(SESSION_FORMAT))).unwrap();
        bucket
            .put_cas("nodes/m.json", body, Some(&etag))
            .await
            .unwrap();
        assert!(
            ownership.members_read_marks(&members).await,
            "the answer of the failed read was kept"
        );
    }

    /// With no ensemble that can prove the mark for the whole wait, the request fails
    /// closed as it did: the cell is pending, and the mark is never appended.
    #[tokio::test]
    async fn a_birth_with_no_ensemble_for_the_whole_wait_fails_closed() {
        let (_dir, ownership) = world_with_an_ensemble().await;
        ownership.set_ensemble_probe(|| false);
        BIRTH_ENSEMBLE_WAIT_OVERRIDE_MS.store(600, Ordering::SeqCst);
        let session = Session::with_tag(Mode::Read, [5; 8], &[]);
        let scope = scope_of(&session, 0);
        session.decide_birth(0, true);
        let began = crate::asyncrt::mono_ms();
        let outcome = ownership.after_first_record(&session, &scope).await;
        BIRTH_ENSEMBLE_WAIT_OVERRIDE_MS.store(0, Ordering::SeqCst);
        assert!(outcome.is_err());
        assert!(
            crate::asyncrt::mono_ms() - began >= 600,
            "it waited the whole bound"
        );
        assert!(session.is_pending_scope(&scope), "the cell is pending");
        assert!(!session.is_granted(0), "no mark was appended");
    }

    /// A member that restarted has the same name and another generation. The ship
    /// loop drops every mark to it, so the grant gate must not say yes, and the
    /// node log is told which member to replace.
    #[tokio::test]
    async fn a_member_that_restarted_does_not_open_the_gate_and_is_reported() {
        let (_dir, bucket, ownership) = world();
        put_lease(
            &bucket,
            "m",
            &lease(now_ms() + 60_000, Some(SESSION_FORMAT)),
        )
        .await;
        // The ensemble was built with the process whose generation was "old"; the
        // lease names the process "k".
        let built_with = vec![member_key("m", "old")];
        assert!(!ownership.members_read_marks(&built_with).await);
        assert_eq!(
            ownership.take_replaced_members(),
            vec![("m".to_string(), "old".to_string())]
        );
        assert!(ownership.take_replaced_members().is_empty(), "taken once");
        // The same process: yes, and nothing to replace.
        let same = vec![member_key("m", "k")];
        assert!(ownership.members_read_marks(&same).await);
        assert!(ownership.take_replaced_members().is_empty());
    }

    /// The write of a first-form record asks for a fresh read of the leases. When
    /// that read does not finish in time the write is not sent: the claim is lost
    /// and judged again, and the request is not held beyond the bound.
    #[tokio::test]
    async fn a_first_form_write_is_not_sent_when_the_capability_check_does_not_finish() {
        let (_dir, _bucket, ownership) = world();
        let _short = SHORT_WAIT.lock().await;
        crate::session_reader::TAKER_WAIT_OVERRIDE_MS.store(100, Ordering::SeqCst);
        *ownership.lease_read_delay.lock().unwrap() = std::time::Duration::from_secs(30);
        ownership.k5.set(
            "Agent:cell",
            crate::session_reader::K5Plan {
                nonce: "n1".into(),
                over: Vec::new(),
                tag: "aa".into(),
                counter: 0,
                etag: None,
            },
        );
        let began = crate::asyncrt::mono_ms();
        let outcome = ownership
            .cas_owner("Agent:cell", celld_logic::CasGuard::Absent, 2)
            .await
            .unwrap();
        crate::session_reader::TAKER_WAIT_OVERRIDE_MS.store(0, Ordering::SeqCst);
        assert!(matches!(outcome, celld_logic::CasOutcome::Rejected));
        assert!(crate::asyncrt::mono_ms() - began < 2_000, "bounded");
        assert!(
            ownership
                .resolve_owner("Agent:cell", RecordReader::Claim)
                .await
                .unwrap()
                .is_none(),
            "nothing was written"
        );
    }

    /// The read of the chunk that a first-form claim checks before it writes is
    /// bounded too: a slow one loses the claim and nothing is written.
    #[tokio::test]
    async fn a_first_form_write_is_not_sent_when_the_chunk_read_does_not_finish() {
        let (_dir, _bucket, ownership) = world();
        let _short = SHORT_WAIT.lock().await;
        crate::session_reader::TAKER_WAIT_OVERRIDE_MS.store(100, Ordering::SeqCst);
        *ownership.chunk_read_delay.lock().unwrap() = std::time::Duration::from_secs(30);
        ownership.k5.set(
            "Agent:cell",
            crate::session_reader::K5Plan {
                nonce: "n1".into(),
                over: Vec::new(),
                tag: "aa".into(),
                counter: 0,
                etag: None,
            },
        );
        let began = crate::asyncrt::mono_ms();
        let outcome = ownership
            .cas_owner("Agent:cell", celld_logic::CasGuard::Absent, 2)
            .await
            .unwrap();
        crate::session_reader::TAKER_WAIT_OVERRIDE_MS.store(0, Ordering::SeqCst);
        assert!(matches!(outcome, celld_logic::CasOutcome::Rejected));
        assert!(crate::asyncrt::mono_ms() - began < 2_000, "bounded");
        assert!(ownership
            .resolve_owner("Agent:cell", RecordReader::Claim)
            .await
            .unwrap()
            .is_none());
    }

    /// A judge that does not finish in time is a timeout with a reason of its own,
    /// not a lost record.
    #[tokio::test]
    async fn a_judge_that_does_not_finish_in_time_is_a_timeout_not_a_lost_record() {
        let (_dir, _bucket, ownership) = world();
        let _short = SHORT_WAIT.lock().await;
        crate::session_reader::TAKER_WAIT_OVERRIDE_MS.store(100, Ordering::SeqCst);
        *ownership.chunk_read_delay.lock().unwrap() = std::time::Duration::from_secs(30);
        let other = Session::with_tag(Mode::Shadow, [9; 8], &[]);
        let scope = scope_of(&other, 0);
        let verdict = ownership.judge_tagged(&scope, None).await.unwrap();
        crate::session_reader::TAKER_WAIT_OVERRIDE_MS.store(0, Ordering::SeqCst);
        assert_eq!(verdict, crate::session_reader::Verdict::TimedOut);
    }

    /// A failed read-back of an ambiguous first record leaves the cell pending in
    /// `read` and `on` and lets `shadow` go on; a read that shows the record
    /// finishes its grant.
    #[tokio::test]
    async fn a_failed_readback_of_a_first_record_leaves_a_strict_cell_pending() {
        let (_dir, _bucket, ownership) = world();
        let shadow = Session::with_tag(Mode::Shadow, [4; 8], &[]);
        let strict = Session::with_tag(Mode::On, [5; 8], &[]);
        for (session, pending) in [(&shadow, false), (&strict, true)] {
            let scope = scope_of(session, 0);
            let failed: anyhow::Result<Option<OwnerRecord>> = Err(anyhow::anyhow!("read failed"));
            ownership
                .settle_ambiguous_first_record(session, &scope, None, failed)
                .await
                .unwrap();
            assert_eq!(
                session.is_pending_scope(&scope),
                pending,
                "{:?}",
                session.mode()
            );
        }
        // A read-back that finds nothing does not show that the write did not
        // apply: it may land later. The cell of a session that trusts its bits is
        // left pending for good; shadow goes on.
        let scope = scope_of(&strict, 1);
        ownership
            .settle_ambiguous_first_record(&strict, &scope, None, Ok(None))
            .await
            .unwrap();
        assert!(
            strict.is_pending_scope(&scope),
            "a write that may land later"
        );
        let scope = scope_of(&shadow, 1);
        ownership
            .settle_ambiguous_first_record(&shadow, &scope, None, Ok(None))
            .await
            .unwrap();
        assert!(!shadow.is_pending_scope(&scope));
        // Another node's record is there: the create-only write can never apply, so
        // nothing is pending and the id is read as usual.
        let scope = scope_of(&strict, 2);
        let theirs = OwnerRecord {
            node: Some("other".into()),
            epoch: 2,
            etag: "e".into(),
            by: Some("bb".into()),
        };
        ownership
            .settle_ambiguous_first_record(&strict, &scope, None, Ok(Some(theirs)))
            .await
            .unwrap();
        assert!(
            !strict.is_pending_scope(&scope),
            "another record is not a write that may land"
        );
    }

    /// The scope of the id with counter `counter` of `session`.
    fn scope_of(session: &Session, counter: u64) -> String {
        crate::session::register_class("script", "Agent");
        let key = crate::engine_api::durable_object_id_key(&crate::engine_api::namespace_key(
            "script", "Agent",
        ));
        let id = crate::engine_api::tagged_object_id(
            &key,
            session.tag_bytes(),
            crate::session::encrypt_counter(session.counter_key_for_tests(), counter),
        );
        format!("Agent:{}", crate::engine_api::durable_object_id_hex(&id))
    }
}

#[cfg(test)]
#[path = "ownership_store_marker_tests.rs"]
mod claim_marker_tests;
