// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! v0 of the in-fleet replicated log tier (`CELLD_DURABILITY=fleet`).
//!
//! Each node streams the per-cell L0 LTX segments it has captured but not
//! yet uploaded to a small follower ensemble over the signed peer
//! transport. A write acknowledges when every member holds its segment on
//! disk — write-all, ack-all — or when the ordinary bucket upload proves
//! it first, whichever wins. The bucket upload path is unchanged and
//! remains the tiering mechanism, so node-log recovery re-creates exactly
//! the objects the dead leader would have uploaded and every per-cell
//! restore and compaction mechanism stays byte-for-byte as it is.
//!
//! `log/<node>.json` is the CAS-guarded root of truth for the ensemble and
//! the log epoch. It is created before the node's first fleet-durable ack
//! and never deleted, so a takeover that finds no record may treat the
//! bucket as complete. The decisions are `celld_logic::log_tier`; this
//! module is their executor.
//!
//! v0 limits, deliberate: entries travel as base64 JSON; a follower
//! failure degrades the node to bucket-proof acks until a periodic
//! re-recruit CASes a fresh ensemble; recovery gathers from every
//! reachable sealed member and requires at least one.

use crate::ownership_store::RecordReader;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use anyhow::anyhow;
use anyhow::Context;
use celld_logic::log_tier;
use celld_logic::log_tier::LogState;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use futures_util::FutureExt;
use futures_util::StreamExt;

use crate::bucket::Bucket;
use crate::ltx_repl::ShipEntry;
use crate::peer_auth::PeerAuth;

mod recovery_progress;

/// The one peer-POST boundary used by the node log.
///
/// Production installs the signed `reqwest` implementation below. A
/// scheduler-controlled implementation can replace the transport while all
/// codecs and follower handlers remain the shipping ones.
pub trait LogTransport: Send + Sync + 'static {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    >;

    /// Open one long-lived ordered byte stream to a member
    /// (the ordered-transport design). The default refuses, so
    /// every test transport keeps its request-shaped world unless a test
    /// opts in.
    fn open_stream<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<LogStreamIo>> + Send + 'a>>
    {
        let _ = (node, addr, path);
        Box::pin(async { anyhow::bail!("transport does not support ordered streams") })
    }
}

/// The duplex an ordered stream rides. Anything tokio-readable and
/// -writable serves: a reqwest upgrade in production, a `tokio::io::duplex`
/// in the twins.
pub trait LogStreamDuplex: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
impl<T> LogStreamDuplex for T where T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
pub type LogStreamIo = Box<dyn LogStreamDuplex>;

/// One stream frame: a little-endian length prefix and the payload.
/// Leader-to-follower payloads are `encode_append` bodies; follower-to-
/// leader payloads are JSON `AppendResp`s, answered strictly in arrival
/// order. The cap bounds a corrupt or hostile length prefix.
const STREAM_FRAME_CAP: usize = 64 * 1024 * 1024;

#[doc(hidden)]
pub async fn read_frame<R>(io: &mut R) -> anyhow::Result<Option<Vec<u8>>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut len = [0_u8; 4];
    match io.read_exact(&mut len).await {
        Ok(_) => {}
        // EOF on a frame boundary is the peer closing; mid-frame EOF below
        // is an error, exactly like a torn append body.
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let len = u32::from_le_bytes(len) as usize;
    if len > STREAM_FRAME_CAP {
        anyhow::bail!("stream frame of {len} bytes exceeds the cap");
    }
    let mut payload = vec![0_u8; len];
    io.read_exact(&mut payload).await?;
    Ok(Some(payload))
}

#[doc(hidden)]
pub async fn write_frame<W>(io: &mut W, payload: &[u8]) -> anyhow::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    io.write_all(&u32::try_from(payload.len())?.to_le_bytes())
        .await?;
    io.write_all(payload).await?;
    io.flush().await?;
    Ok(())
}

/// Frames one commit may carry from one stream. The leader's window holds
/// eight frames per lane, so an honest burst is eight; the bound only keeps
/// a misbehaving peer from building an unbounded commit.
const SERVE_BATCH_FRAMES: usize = 64;

/// The bytes one serve read asks for: enough that a burst of small frames
/// arrives in one read rather than one read per frame.
const SERVE_READ_CHUNK: usize = 64 * 1024;

/// One complete frame from the front of `buf`, when it holds one. A partial
/// frame stays put for the next read; a header past the cap is the same
/// error `read_frame` reports.
fn take_buffered_frame(buf: &mut Vec<u8>) -> anyhow::Result<Option<Vec<u8>>> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if len > STREAM_FRAME_CAP {
        anyhow::bail!("stream frame of {len} bytes exceeds the cap");
    }
    if buf.len() < 4 + len {
        return Ok(None);
    }
    let frame = buf[4..4 + len].to_vec();
    buf.drain(..4 + len);
    Ok(Some(frame))
}

/// Serve one ordered append stream as a group commit: block for the next
/// frame, take every further frame the socket has ALREADY delivered, commit
/// them as one batch, and answer each in order. Apply order equals arrival
/// order because this loop is the stream's only reader — that single fact
/// is what lets the leader keep several frames in flight without the
/// follower needing reorder state. Any error or EOF ends the stream with no
/// cleanup: the contiguity rule already treats a half-received stream
/// exactly like a half-delivered round, and the seal marks fence a zombie
/// leader's frames here just as they fence its one-shot appends.
///
/// Why the commit is grouped (the 2026-09-01 write-latency ledger, 131k
/// served frames): the leader pipelines up to eight frames per lane, this
/// loop served them one at a time, and each `store.append` paid its own
/// fsync chain — ~4 ms of a ~5.8 ms serial service interval. A burst of
/// eight rounds therefore drained at eight chains, and the leader billed
/// every frame behind the head its queue position times that interval.
/// The frames a burst leaves on the socket are exactly the ones that can
/// share a chain. Merging at the leader instead was tried and refuted: the
/// lane drains its queue into the socket immediately, so there is never a
/// backlog on that side to merge.
pub async fn serve_log_stream<IO>(mut io: IO, store: Arc<FollowerStore>) -> anyhow::Result<()>
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut buf: Vec<u8> = Vec::new();
    // A delivered frame that belongs to another fragment: it could not ride
    // the batch it arrived with, so it opens the next one.
    let mut carried: Option<AppendReq> = None;
    let mut cycle_started = mono_us();
    loop {
        let head = match carried.take() {
            Some(req) => req,
            None => {
                let frame = loop {
                    if let Some(frame) = take_buffered_frame(&mut buf)? {
                        break frame;
                    }
                    buf.reserve(SERVE_READ_CHUNK);
                    if io.read_buf(&mut buf).await? == 0 {
                        // EOF on a frame boundary is the peer closing;
                        // mid-frame EOF is an error, exactly like a torn
                        // append body.
                        if buf.is_empty() {
                            return Ok(());
                        }
                        anyhow::bail!("stream closed mid-frame");
                    }
                };
                decode_append(&frame)?
            }
        };
        // The cycle split is the follower-side latency ledger: `read_ms`
        // is time waiting for (and reading) the batch head, and the rest
        // is this loop's serial service — the lane's throughput ceiling.
        let read_done = mono_us();
        // The reader-idle ledger: a long read wait is either no traffic or a
        // starved reader task; paired with the leader's head-stall event it
        // tells which. One second is far past any honest inter-frame gap on
        // a loaded lane.
        let idle_ms = read_done.saturating_sub(cycle_started) / 1000;
        if idle_ms >= 1_000 {
            warn!(
                event = "log_serve_idle",
                idle_ms, "stream reader idle past one second"
            );
        }
        let mut batch = AppendBatch::new(head);
        // The drain takes only what has already arrived. A single poll of
        // `read_buf` is cancel-safe — a pending read consumes nothing — so
        // the drain never waits on the wire and never tears a frame, which
        // `read_frame` (a `read_exact` of the header, then the body) could
        // not promise if it were polled once and dropped.
        while batch.frame_count() < SERVE_BATCH_FRAMES {
            let frame = match take_buffered_frame(&mut buf)? {
                Some(frame) => frame,
                None => {
                    buf.reserve(SERVE_READ_CHUNK);
                    match io.read_buf(&mut buf).now_or_never() {
                        // Nothing more delivered, or EOF: commit what is
                        // here. The blocking read above reports the EOF.
                        None | Some(Ok(0)) => break,
                        Some(Ok(_)) => continue,
                        Some(Err(error)) => return Err(error.into()),
                    }
                }
            };
            if let Err(other) = batch.try_push(decode_append(&frame)?) {
                carried = Some(other);
                break;
            }
        }
        let decode_done = mono_us();
        let frames = batch.frame_count();
        let entries = batch.entry_count();
        let answers = store.append_batch(batch).await;
        let append_done = mono_us();
        for resp in &answers {
            write_frame(&mut io, &serde_json::to_vec(resp)?).await?;
        }
        let ack_done = mono_us();
        info!(
            event = "log_serve_cycle",
            frames,
            entries,
            read_ms = read_done.saturating_sub(cycle_started) / 1000,
            decode_ms = decode_done.saturating_sub(read_done) / 1000,
            append_ms = append_done.saturating_sub(decode_done) / 1000,
            ack_ms = ack_done.saturating_sub(append_done) / 1000,
            "served one stream append commit"
        );
        cycle_started = ack_done;
    }
}

/// Followers a node recruits: three copies of an acknowledged write. The
/// ensemble keeps acknowledging on fewer (`NodeLogManager::healthy`), and
/// `maintain` grows it back to this width when peers allow.
const RECRUIT_FOLLOWERS: usize = 2;

/// Concurrent per-cell upload lanes during node-log recovery. The
/// sequential version cost ~47 s for 180 entries on the lab fleet; more
/// than a few lanes multiplied across RACING recoverers (self-recovery
/// plus every survivor's eager sweep) tripped R2's same-object 429 rate
/// limit into a livelock, so the lanes are modest and each upload retries
/// 429-class refusals with backoff.
/// Recovery uploads one merged segment per cell epoch after one watermark
/// lookup each. A dead session on a loaded fleet holds thousands of cells,
/// and at eight in flight the 2026-09-03 restart spent 388 s of its 403 s
/// recovery in this phase; the bucket takes far more in flight than that.
const RECOVERY_UPLOAD_CONCURRENCY: usize = 32;
/// How many bytes of retained bundles one recovery gather window reads
/// before it folds that window's rows into the per-cell layout and releases
/// them. The whole-session gather held every row of every retained bundle
/// until the last bundle was read: about 0.95 GB of process memory per GB
/// of session, 7 GB for a ten-minute session at 2 MiB writes, and past 15 GB
/// the kernel OOM cascade of #964, where each killed gatherer became the
/// next dead session (#957). The fold holds at most about twice this budget
/// (the window's rows plus the per-cell merges in flight), whatever the
/// session's age. The cost is one L0 object per cell for each window the
/// cell has rows in, instead of one for the whole session; a session under
/// the budget folds exactly as before.
const RECOVERY_GATHER_WINDOW_BYTES: u64 = 512 * 1024 * 1024;
/// Per-cell coverage reads of the graceful seal and the uncovered-row scan
/// stay below a small fleet's cell count, so a close does not fan out one
/// listing per cell at once.
const COVERAGE_READ_CONCURRENCY: usize = 16;
const BUNDLE_ROW_INDEX_CAPACITY: usize = 512;
const BUNDLE_GC_EXAMINED_PER_TICK: usize = 512;

struct IndexedBundle {
    /// When this node wrote the bundle, on the monotonic clock.
    written_mono_ms: u64,
    cells: BTreeSet<String>,
    rows: Option<Vec<celld_ltx::bundle::BundleRow>>,
}

#[derive(Default)]
struct BundleIndex {
    bundles: BTreeMap<String, IndexedBundle>,
    by_cell: BTreeMap<String, BTreeSet<String>>,
    recent: std::collections::VecDeque<String>,
    /// The highest txid whose row metadata left `recent`, per cell epoch. A
    /// cell needs its evicted bundles only until its per-cell coverage passes
    /// this cut, so a covered cell costs no bundle read.
    evicted: BTreeMap<(String, u64), u64>,
    /// What the marks that each bundle carries wait for. Bundle GC keeps a bundle
    /// until every one of them is in a chunk (K1).
    marks: HashMap<String, Vec<crate::session::Hold>>,
}

/// One cell epoch's view of the index. The rows, the evicted bundles, and
/// their cut come from one lock: an eviction between two reads could drop a
/// bundle from both the rows and the evicted set.
struct CellBundleRows {
    located: Vec<celld_ltx::LocatedRow>,
    evicted: Vec<String>,
    evicted_through: Option<u64>,
}

impl BundleIndex {
    fn insert(&mut self, key: String, rows: Vec<celld_ltx::bundle::BundleRow>) {
        let cells: BTreeSet<String> = rows.iter().map(|row| row.cell.clone()).collect();
        for cell in &cells {
            self.by_cell
                .entry(cell.clone())
                .or_default()
                .insert(key.clone());
        }
        self.recent.push_back(key.clone());
        let previous = self.bundles.insert(
            key.clone(),
            IndexedBundle {
                written_mono_ms: mono_ms(),
                cells,
                rows: Some(rows),
            },
        );
        debug_assert!(
            previous.is_none(),
            "bundle keys are unique within a session"
        );
        while self.recent.len() > BUNDLE_ROW_INDEX_CAPACITY {
            let oldest = self
                .recent
                .pop_front()
                .expect("an over-capacity bundle row index is not empty");
            let rows = self
                .bundles
                .get_mut(&oldest)
                .and_then(|bundle| bundle.rows.take());
            for row in rows.into_iter().flatten() {
                let through = self.evicted.entry((row.cell, row.cell_epoch)).or_default();
                *through = (*through).max(row.txid);
            }
        }
    }

    fn rows(&self, key: &str) -> Option<Vec<celld_ltx::bundle::BundleRow>> {
        self.bundles.get(key).and_then(|bundle| bundle.rows.clone())
    }

    /// How many bundles this node still holds, and how long ago it wrote the
    /// oldest of them.
    fn retained(&self, now_mono_ms: u64) -> (usize, Option<u64>) {
        let oldest = self
            .bundles
            .values()
            .map(|bundle| bundle.written_mono_ms)
            .min();
        (
            self.bundles.len(),
            oldest.map(|written| now_mono_ms.saturating_sub(written)),
        )
    }

    fn bundles_for(&self, cell: &str) -> Vec<(String, Option<Vec<celld_ltx::bundle::BundleRow>>)> {
        self.by_cell.get(cell).map_or_else(Vec::new, |keys| {
            keys.iter()
                .filter_map(|key| {
                    self.bundles
                        .get(key)
                        .map(|bundle| (key.clone(), bundle.rows.clone()))
                })
                .collect()
        })
    }

    fn cell_rows(&self, cell: &str, epoch: u64) -> CellBundleRows {
        let mut located = Vec::new();
        let mut evicted = Vec::new();
        for key in self.by_cell.get(cell).into_iter().flatten() {
            let Some(bundle) = self.bundles.get(key) else {
                continue;
            };
            match &bundle.rows {
                Some(rows) => located.extend(
                    rows.iter()
                        .filter(|row| row.cell == cell && row.cell_epoch == epoch)
                        .map(|row| celld_ltx::LocatedRow {
                            source: key.clone(),
                            row: row.clone(),
                        }),
                ),
                None => evicted.push(key.clone()),
            }
        }
        CellBundleRows {
            located,
            evicted,
            evicted_through: self.evicted.get(&(cell.to_string(), epoch)).copied(),
        }
    }

    fn set_marks(&mut self, key: &str, holds: Vec<crate::session::Hold>) {
        if !holds.is_empty() {
            self.marks.insert(key.to_string(), holds);
        }
    }

    fn marks_of(&self, key: &str) -> Vec<crate::session::Hold> {
        self.marks.get(key).cloned().unwrap_or_default()
    }

    fn remove(&mut self, keys: &[String]) {
        let removed: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
        for key in &removed {
            self.marks.remove(*key);
            let Some(bundle) = self.bundles.remove(*key) else {
                continue;
            };
            for cell in bundle.cells {
                let empty = self.by_cell.get_mut(&cell).is_some_and(|cell_keys| {
                    cell_keys.remove(*key);
                    cell_keys.is_empty()
                });
                if empty {
                    self.by_cell.remove(&cell);
                }
            }
        }
        self.recent.retain(|key| !removed.contains(key.as_str()));
    }
}

/// A contender observes a live recovery before it tries to replace it. The
/// node-log tail is bounded to the flush window, so thirty seconds is enough
/// for the elected reader in normal operation and still leaves ninety seconds
/// inside the default rollout readiness bound after a crashed recoverer.
/// A recovery claim whose heartbeat is older than this is stale and may be
/// taken over. The claimant beats every `RECOVERY_HEARTBEAT`, so a live
/// claimant is never mistaken for a dead one by a slow bucket round trip.
pub(crate) const RECOVERY_CLAIM_TTL: std::time::Duration = std::time::Duration::from_secs(30);
const RECOVERY_CLAIM_POLL: std::time::Duration = std::time::Duration::from_millis(250);
const RECOVERY_HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(5);
/// How long a boot waits behind another node's live claim before it says
/// so again in the log.
const RECOVERY_WAIT_REPORT: std::time::Duration = std::time::Duration::from_secs(30);

/// What a recovery does when another node holds a live claim on the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecoverMode {
    /// A maintenance sweep: another node is on it, so there is nothing to
    /// do here. Every peer used to take the claim over after a fixed wait
    /// and repeat the same gather.
    Sweep,
    /// A boot, or a cold route that needs the seal: this node cannot go on
    /// until the log is sealed, so it waits behind the claimant and takes
    /// the claim over only once its heartbeat is stale.
    Boot,
    /// A boot recovering this node's own predecessor session, before the
    /// node's lease exists: the registry's gate cannot close until it is done,
    /// so its uploads pass the gate. A boot recovering another node's log, and
    /// a sweep, stay behind the gate.
    Predecessor,
}

impl RecoverMode {
    /// Whether this recovery's per-cell uploads pass a closed registry gate.
    pub(crate) fn passes_gate(self) -> bool {
        self == Self::Predecessor
    }
}

/// The claimant's heartbeat while it gathers, beaten cooperatively at each
/// step of the gather and the upload. A cooperative beat cannot race the
/// seal, and it is deterministic under the simulated clock.
struct ClaimBeat {
    last_mono_ms: u64,
}

impl ClaimBeat {
    fn new() -> Self {
        Self {
            last_mono_ms: mono_ms(),
        }
    }
}

/// Process-monotonic milliseconds for follower-health bookkeeping: latency
/// windows and quarantine arithmetic must not jump with the wall clock.
fn mono_ms() -> u64 {
    crate::asyncrt::mono_ms()
}

fn mono_us() -> u64 {
    crate::asyncrt::mono_us()
}

/// The eviction policy, defaults per the design doc, every constant an E8
/// target the lab can override.
pub fn eviction_policy_from_env() -> anyhow::Result<celld_logic::log_evict::EvictionPolicy> {
    let default = celld_logic::log_evict::EvictionPolicy::default();
    Ok(celld_logic::log_evict::EvictionPolicy {
        budget_ms: crate::env_vars::with_default("CELLD_LOG_EVICT_BUDGET_MS", default.budget_ms)?,
        sibling_factor: default.sibling_factor,
        sustain_ms: crate::env_vars::with_default(
            "CELLD_LOG_EVICT_SUSTAIN_MS",
            default.sustain_ms,
        )?,
        backstop_ms: crate::env_vars::with_default(
            "CELLD_LOG_EVICT_BACKSTOP_MS",
            default.backstop_ms,
        )?,
        quarantine_ms: crate::env_vars::with_default(
            "CELLD_LOG_EVICT_QUARANTINE_MS",
            default.quarantine_ms,
        )?,
        min_swap_interval_ms: default.min_swap_interval_ms,
        window_ms: default.window_ms,
        min_samples: default.min_samples,
        hedge_floor_ms: default.hedge_floor_ms,
        hedge_factor: default.hedge_factor,
    })
}

// ── The record ──────────────────────────────────────────────────────────────
//
// Since the lease-fold, the log record LIVES in the node lease record:
// nodes/<node>.json carries a folded `log` object
// beside its authority fields, and a session's identity is the record's
// generation. Reading "session X/G" means reading X's lease and answering
// None unless it still carries generation G — a replaced record is a
// recovered-then-superseded session, and absence keeps meaning complete.
// Writes here are for DEAD sessions only (recovery's fence and seal): they
// CAS the full wire record, carrying every authority field through
// unchanged and never touching expiry. A LIVE session's own writes go
// through the core's lease chain instead (write_own_log below), because
// the lease has exactly one writer per process and a second one would
// race the renewal guard.

fn lease_key(node: &str) -> String {
    format!("nodes/{node}.json")
}

/// Where a booting node says it serves follower requests, written before it
/// recovers its predecessor. The lease record keeps the dead process's
/// address until the install that follows recovery, so a fleet restarted onto
/// new addresses could otherwise not reach one another's retained logs.
fn boot_addr_key(node: &str) -> String {
    format!("log/{node}.addr.json")
}

/// The published boot address, with the identity of the boot that wrote it.
#[derive(serde::Serialize, serde::Deserialize)]
struct BootAddr {
    node: String,
    /// Set by the retirement of a dead node: the record names no address.
    #[serde(default)]
    retired: bool,
    /// `<node>/<generation>` of the process that published.
    session: String,
    /// Wall clock at publication.
    boot_at_ms: u64,
    addr: String,
}

fn encode_boot_addr(node: &str, session: &str, boot_at_ms: u64, addr: &str) -> Vec<u8> {
    serde_json::to_vec(&BootAddr {
        node: node.to_string(),
        retired: false,
        session: session.to_string(),
        boot_at_ms,
        addr: addr.to_string(),
    })
    .expect("a boot address encodes")
}

/// Write this boot's address over whatever record is there, whoever wrote it,
/// with a compare-and-swap on the etag that was read: a node name has one live
/// process at a time, so the record of any other session is a dead boot's, and
/// a late write from a dead process lands on a stale etag and loses. Boots
/// are not ordered by wall clock, which two hosts need not share.
async fn publish_boot_addr_to(
    bucket: &Bucket,
    node: &str,
    session: &str,
    addr: &str,
    boot_at_ms: u64,
) -> anyhow::Result<()> {
    publish_boot_addr_racing(bucket, node, session, addr, boot_at_ms, async {}).await
}

/// `publish_boot_addr_to`, with `first_between` run inside the first
/// attempt's read-and-swap window. Each attempt reads the record afresh and
/// swaps on its etag, so a record that another session wrote meanwhile (a
/// dead earlier boot's late write, say) is read and replaced, and the boot
/// ends with its own address published or with an error for the caller's
/// retry and failure rule: it never returns Ok with another session's record
/// standing.
async fn publish_boot_addr_racing(
    bucket: &Bucket,
    node: &str,
    session: &str,
    addr: &str,
    boot_at_ms: u64,
    first_between: impl std::future::Future<Output = ()>,
) -> anyhow::Result<()> {
    if publish_boot_addr_attempt(bucket, node, session, addr, boot_at_ms, first_between).await? {
        return Ok(());
    }
    for attempt in 2..=3 {
        warn!(
            node,
            attempt, "the boot address changed under the write; reading it again"
        );
        if publish_boot_addr_attempt(bucket, node, session, addr, boot_at_ms, async {}).await? {
            return Ok(());
        }
    }
    anyhow::bail!("the boot address kept changing under the write")
}

/// One read-and-swap. `between` runs after the read and before the write: the
/// window a concurrent write can land in. Returns whether the write landed.
async fn publish_boot_addr_attempt(
    bucket: &Bucket,
    node: &str,
    session: &str,
    addr: &str,
    boot_at_ms: u64,
    between: impl std::future::Future<Output = ()>,
) -> anyhow::Result<bool> {
    let key = boot_addr_key(node);
    let current = bucket.get(&key).await?;
    between.await;
    let etag = current.as_ref().map(|(_, etag)| etag.as_str());
    let body = encode_boot_addr(node, session, boot_at_ms, addr);
    Ok(bucket.put_cas(&key, body, etag).await?.is_some())
}

/// How many corrupt published records this process has read.
static CORRUPT_BOOT_ADDRS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The address a published record names for `node`. A record that does not
/// parse names no address: it is logged and counted, and the member's lease
/// address is still asked, so one damaged object cannot hold a member
/// undecided for good. (A failed READ of the object is different, and stays
/// undecided.) A record that names another node, or a session of another
/// node, is not this node's.
fn decode_boot_addr(node: &str, bytes: &[u8]) -> Option<String> {
    let Ok(record) = serde_json::from_slice::<BootAddr>(bytes) else {
        let total = CORRUPT_BOOT_ADDRS.fetch_add(1, Ordering::Relaxed) + 1;
        warn!(
            node,
            total, "a published boot address is corrupt and is ignored"
        );
        return None;
    };
    if record.retired {
        return None;
    }
    let own_session = record
        .session
        .split('/')
        .next()
        .is_some_and(|session_node| session_node == node);
    (record.node == node && own_session).then_some(record.addr)
}

/// The record that replaces a retired node's boot address.
fn retired_boot_addr(node: &str) -> Vec<u8> {
    serde_json::to_vec(&BootAddr {
        node: node.to_string(),
        retired: true,
        session: String::new(),
        boot_at_ms: 0,
        addr: String::new(),
    })
    .expect("a retired boot address encodes")
}

/// Retire a dead node's boot address: replace it with a tombstone, but only
/// the exact record that was read, and only if it is the one the retired
/// lease's own process published (`session` is `<node>/<generation>`), or is
/// damaged. A successor that published during the old lease's term has
/// another session and keeps its address; the compare-and-swap loses to a
/// publish that lands after the read. Returns whether the tombstone landed.
pub(crate) async fn retire_boot_addr(
    bucket: &Bucket,
    node: &str,
    session: &str,
) -> anyhow::Result<bool> {
    retire_boot_addr_racing(bucket, node, session, async {}).await
}

/// `retire_boot_addr`, with `between` run after the read and before the
/// write: the window a concurrent publish can land in.
async fn retire_boot_addr_racing(
    bucket: &Bucket,
    node: &str,
    session: &str,
    between: impl std::future::Future<Output = ()>,
) -> anyhow::Result<bool> {
    let key = boot_addr_key(node);
    let Some((bytes, etag)) = bucket.get(&key).await? else {
        return Ok(false);
    };
    between.await;
    let ours = match serde_json::from_slice::<BootAddr>(&bytes) {
        Ok(record) => !record.retired && record.session == session,
        // Damaged: nothing can read it, so it goes.
        Err(_) => true,
    };
    if !ours {
        return Ok(false);
    }
    Ok(bucket
        .put_cas(&key, retired_boot_addr(node), Some(&etag))
        .await?
        .is_some())
}

/// How long, counted from the start of the boot's own predecessor recovery
/// (after the address publish, see `boot_hold_origin`), a long-dead,
/// unreachable member stays undecided instead of gone. The boot ladder waits
/// one, two and three lease terms between its four attempts, so its last
/// attempt starts six terms in; the default hold is five terms. The hold is an
/// extra time bound on top of the rule that only the ladder's final attempt
/// may judge such a member gone (`boot_hold_blocks`).
/// `CELLD_RECOVERY_LOSS_HOLD_MS` overrides it; 0 removes only this time bound.
fn boot_hold_ms(lease_ttl_ms: u64, configured: Option<u64>) -> u64 {
    let term = ladder_term_ms(lease_ttl_ms);
    let default = term.saturating_mul(RecoveryLadder::final_attempt_terms().saturating_sub(1));
    configured
        .unwrap_or(default)
        .min(final_attempt_start_ms(lease_ttl_ms).saturating_sub(1))
}

/// Where the boot ladder's last attempt starts, from the first.
fn final_attempt_start_ms(lease_ttl_ms: u64) -> u64 {
    ladder_term_ms(lease_ttl_ms).saturating_mul(RecoveryLadder::final_attempt_terms())
}

/// The lease term the boot ladder waits in: the node's term, at least a
/// second. The hold's check at start and its clamp both use it.
fn ladder_term_ms(lease_ttl_ms: u64) -> u64 {
    lease_ttl_ms.max(1_000)
}

/// How long past its lease's expiry a member stays "not conclusively gone":
/// recovery's grace for member fate, and the dead-node GC's before it retires
/// the member's published address.
pub(crate) fn member_loss_grace_ms(lease_ttl_ms: u64) -> u64 {
    lease_ttl_ms.saturating_mul(3).max(20_000)
}

/// Whether a boot that could not publish its address may go on: a node with
/// no lease record has no predecessor to recover, and one whose address is the
/// lease record's is still found by it. A failed lease read, or a changed
/// address, may not.
fn unpublished_boot_may_continue(
    lease_addr: Option<&str>,
    lease_read_ok: bool,
    addr: &str,
) -> bool {
    lease_read_ok && lease_addr.is_none_or(|lease_addr| lease_addr == addr)
}

/// What the operator's declaration did for one member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Declaration {
    /// Not declared.
    None,
    /// Declared, and the member holds a complete fragment: used as usual.
    Ignored,
    /// Declared, but its lease is live.
    Refused,
    /// Declared, but the member proved it holds the fragment and only its
    /// tail could not be read: never declared gone, and stays undecided.
    Held,
    /// Declared, but its lease or its published boot address could not be
    /// read, so nothing proves it expired or that it was asked where it now
    /// listens: not applied, and the member stays undecided.
    Unproven,
    /// Declared, and the member is unreachable or holds no complete
    /// fragment: counted as absent.
    Applied,
}

/// A declaration applies only to a member that was probed first and gave no
/// complete witness, and whose lease and published boot address were both read
/// and whose lease is not live. `unread` is true when either read failed.
fn apply_declaration(
    declared: bool,
    witness: bool,
    lease_live: bool,
    unread: bool,
    held_unread: bool,
) -> Declaration {
    if !declared {
        Declaration::None
    } else if witness {
        Declaration::Ignored
    } else if held_unread {
        Declaration::Held
    } else if unread {
        Declaration::Unproven
    } else if lease_live {
        Declaration::Refused
    } else {
        Declaration::Applied
    }
}

/// The declaration in force for a recovery: only the boot's own predecessor
/// recovery uses it, never a sweep or a later recovery.
fn declared_for_mode(declared: &BTreeSet<String>, mode: RecoverMode) -> BTreeSet<String> {
    if mode == RecoverMode::Predecessor {
        declared.clone()
    } else {
        BTreeSet::new()
    }
}

/// The record of a declared bounded loss. `operator_declared_gone` names the
/// members the operator's declaration counted as absent, and is empty when
/// none did.
fn loss_record(
    dead: &str,
    epoch: u64,
    declared_at_ms: u64,
    declared_by: &str,
    ensemble: &BTreeSet<String>,
    operator_declared_gone: &[String],
) -> serde_json::Value {
    let note = if operator_declared_gone.is_empty() {
        "no complete true witness survived; acked writes within the final flush window \
         may be unrecovered"
            .to_string()
    } else {
        format!(
            "no complete true witness survived, with the operator's declaration that {} \
             is permanently gone (CELLD_RECOVERY_GONE_MEMBERS); acked writes within the \
             final flush window may be unrecovered",
            operator_declared_gone.join(", ")
        )
    };
    serde_json::json!({
        "leader": dead,
        "epoch": epoch,
        "declared_at_ms": declared_at_ms,
        "declared_by": declared_by,
        "ensemble": ensemble.iter().collect::<Vec<_>>(),
        "operator_declared_gone": operator_declared_gone,
        "note": note,
    })
}

/// Fold the rows one member returned into what recovery gathers: its marks
/// into `granted_marks`, its rows into `gathered`, by cell. A row that names no
/// cell is never made into a key: it is set aside, listed in `left_out` with
/// the member, and the rest of the member's rows are gathered.
fn gather_member_rows(
    member: &str,
    rows: Vec<Entry>,
    gathered: &mut BTreeMap<(String, u64, u64), Vec<u8>>,
    granted_marks: &mut BTreeSet<String>,
    left_out: &mut Vec<(String, SetAside)>,
) {
    let (usable, aside) = split_set_aside(rows);
    left_out.extend(aside.into_iter().map(|row| (member.to_string(), row)));
    for entry in usable {
        if entry.is_mark() {
            granted_marks.insert(entry.cell);
            continue;
        }
        gathered.insert((entry.cell, entry.cell_epoch, entry.txid), entry.bytes);
    }
}

/// Write the record of the rows recovery of `dead`'s `epoch` set aside, beside
/// the log record and next to its loss records. It is no session data: the
/// scans that find a surviving session and the garbage collections read only
/// the `bundle/` and `recovered/` keys under a session.
async fn write_set_aside_record(
    bucket: &Bucket,
    dead: &str,
    epoch: u64,
    recorded_by: &str,
    left_out: &[(String, SetAside)],
) -> anyhow::Result<()> {
    bucket
        .put(
            &format!("log/{dead}.e{epoch}.set-aside.json"),
            serde_json::to_vec(&set_aside_record(
                dead,
                epoch,
                crate::ownership_store::now_ms(),
                recorded_by,
                left_out,
            ))?,
        )
        .await?;
    Ok(())
}

/// The record of rows recovery set aside because they name no cell: which
/// member returned each, and enough of it to find it. The names are escaped
/// and cut short, and the rows' bytes are not kept.
fn set_aside_record(
    dead: &str,
    epoch: u64,
    recorded_at_ms: u64,
    recorded_by: &str,
    left_out: &[(String, SetAside)],
) -> serde_json::Value {
    serde_json::json!({
        "leader": dead,
        "epoch": epoch,
        "recorded_at_ms": recorded_at_ms,
        "recorded_by": recorded_by,
        "note": "rows that name no cell were returned by a member and left out of this \
                 recovery; recovery applies every other row",
        "rows": left_out
            .iter()
            .map(|(member, row)| serde_json::json!({
                "member": member,
                "seq": row.seq,
                "cell_epoch": row.cell_epoch,
                "txid": row.txid,
                "len": row.len,
                "name": row.name_preview,
            }))
            .collect::<Vec<_>>(),
    })
}

/// Parse `CELLD_RECOVERY_GONE_MEMBERS`: node names separated by commas.
pub fn parse_declared_gone(value: &str) -> anyhow::Result<BTreeSet<String>> {
    value
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(|name| {
            crate::machine::validate_node_name(name)
                .with_context(|| format!("CELLD_RECOVERY_GONE_MEMBERS names {name:?}"))?;
            Ok(name.to_string())
        })
        .collect()
}

/// Refuse a hold that would keep every attempt inside it: each restart resets
/// the hold, so a boot would then loop without ever reaching a verdict.
pub fn validate_boot_hold(lease_ttl_ms: u64, configured: Option<u64>) -> anyhow::Result<()> {
    let Some(hold) = configured else {
        return Ok(());
    };
    let last = final_attempt_start_ms(lease_ttl_ms);
    anyhow::ensure!(
        hold < last,
        "CELLD_RECOVERY_LOSS_HOLD_MS={hold} is not below the start of the last boot recovery \
         attempt ({last} ms, {} lease terms of {} ms): no attempt could ever \
         decide, so the node would never finish booting. Use a smaller value, or 0 to turn \
         the hold off",
        RecoveryLadder::final_attempt_terms(),
        ladder_term_ms(lease_ttl_ms)
    );
    Ok(())
}

/// Record when the boot's recovery began, once: the ladder's retries call
/// again and must not move it. The value 0 means "not yet".
fn note_recovery_started(slot: &std::sync::atomic::AtomicU64, now_mono_ms: u64) {
    let _ = slot.compare_exchange(0, now_mono_ms.max(1), Ordering::SeqCst, Ordering::SeqCst);
}

/// What the hold counts from: the start of the boot's recovery once it has
/// begun (after the address publish), else the manager's own start.
fn boot_hold_origin(manager_started_ms: u64, recovery_started_ms: u64) -> u64 {
    if recovery_started_ms == 0 {
        manager_started_ms
    } else {
        recovery_started_ms
    }
}

/// Whether the hold keeps a long-dead, unreachable member undecided. The boot's
/// own predecessor recovery judges such a member gone only on the ladder's
/// final attempt, and then only once the hold has elapsed too: an attempt that
/// waited behind another node's live claim for longer than the hold still
/// leaves it undecided. A sweep and a later recovery have no ladder and keep
/// the time rule alone.
fn boot_hold_blocks(mode: RecoverMode, final_attempt: bool, hold_running: bool) -> bool {
    if mode == RecoverMode::Predecessor {
        !final_attempt || hold_running
    } else {
        hold_running
    }
}

fn in_boot_hold(now_mono_ms: u64, started_mono_ms: u64, hold_ms: u64) -> bool {
    now_mono_ms.saturating_sub(started_mono_ms) < hold_ms
}

/// The addresses recovery asks a member at, in order, and whether reading the
/// published one failed, which leaves the member undecided.
struct Candidates {
    addrs: Vec<String>,
    read_failed: bool,
}

fn candidate_addrs(
    member: &str,
    lease_addr: Option<&str>,
    published: anyhow::Result<Option<String>>,
) -> Candidates {
    let mut addrs = Vec::new();
    let mut read_failed = false;
    match published {
        Ok(Some(published)) => addrs.push(published),
        Ok(None) => {}
        Err(error) => {
            warn!(member, %error, "could not read a member's published boot address");
            read_failed = true;
        }
    }
    if let Some(lease_addr) = lease_addr {
        if !addrs.iter().any(|addr| addr == lease_addr) {
            addrs.push(lease_addr.to_string());
        }
    }
    Candidates { addrs, read_failed }
}

/// Why a member is undecided, for the refusal that names it.
fn undecided_reason(lease_unread: bool, address_unread: bool, fate: &MemberFate) -> &'static str {
    if lease_unread {
        "its lease could not be read"
    } else if address_unread {
        "its published address could not be read"
    } else if fate.answered || fate.unresolved {
        "it answered without a complete witness"
    } else {
        "no answer"
    }
}

/// Whether a member that no address reached stays undecided. Only a member
/// that is long dead, silent, and past the boot hold is gone.
fn unreached_is_undecided(
    answered: bool,
    lease_live: bool,
    lease_long_dead: bool,
    in_boot_hold: bool,
) -> bool {
    answered || lease_live || !lease_long_dead || in_boot_hold
}

/// Whether a failed seal request leaves the member possibly alive: any reply
/// of the peer protocol does, at any version, because a live member can refuse
/// a request for reasons of its own (clock skew, a replayed nonce, a version
/// difference) and no refusal is authenticated as coming from a particular
/// node. Only a reply that is not celld's at all (the address now belongs to
/// something else) does not.
fn member_answered(error: &anyhow::Error) -> bool {
    if let Some(http) = error.downcast_ref::<PeerHttpError>() {
        return http.peer;
    }
    error.downcast_ref::<serde_json::Error>().is_some()
}

/// What every address of one member said.
struct MemberFate {
    /// An address supplied a complete, consistent fragment.
    witness: bool,
    /// Reading the published address failed, or a reached address returned
    /// missing evidence rather than conclusive absence.
    unresolved: bool,
    reached_any: bool,
    /// A failed request proves the member itself answered.
    answered: bool,
    /// A member proved it holds the fragment, and its tail was not read.
    held_unread: bool,
    /// Rows of the fragment being recovered, from the one address chosen.
    entries: Vec<Entry>,
    /// The chosen address gave the complete witness.
    entries_complete: bool,
    /// Rows of other fragments that were not taken.
    discarded_rows: usize,
}

impl MemberFate {
    fn new(read_failed: bool) -> Self {
        Self {
            witness: false,
            unresolved: read_failed,
            reached_any: false,
            answered: false,
            held_unread: false,
            entries: Vec::new(),
            entries_complete: false,
            discarded_rows: 0,
        }
    }

    /// Fold in what one address said. An address that seals but cannot supply
    /// a complete fragment does not end the search: the member may hold the
    /// intact fragment behind its other address.
    fn absorb(&mut self, probe: Probe) {
        match probe {
            Probe::Unreached { answered } => self.answered |= answered,
            Probe::Reached(reached) => {
                self.reached_any = true;
                self.unresolved |= reached.inconclusive;
                self.witness |= reached.complete;
                self.held_unread |= reached.held_unread;
                // Rows come from exactly one address of a member, never merged:
                // two copies of one fragment can differ in the txid they hold
                // for a sequence, and both would survive an upload keyed by
                // txid. Only an address that named the fragment being
                // recovered qualifies; a complete one wins, else the one with
                // the most rows.
                let better = reached.epoch_match
                    && (reached.complete
                        || (!self.entries_complete && reached.entries.len() > self.entries.len()));
                if better {
                    self.discarded_rows += self.entries.len();
                    self.entries = reached.entries;
                    self.entries_complete = reached.complete;
                } else {
                    self.discarded_rows += reached.entries.len();
                }
            }
        }
    }

    /// A member is conclusive only with a complete witness for the decided
    /// fragment, or when every candidate was unreachable past the hold. Any
    /// reply of the peer protocol without a complete witness (a refusal from
    /// the real member behind a stale address that did answer, say) keeps it
    /// undecided.
    fn undecided(&self, lease_live: bool, lease_long_dead: bool, in_boot_hold: bool) -> bool {
        self.unresolved
            || self.answered
            || (!self.reached_any
                && unreached_is_undecided(self.answered, lease_live, lease_long_dead, in_boot_hold))
    }
}

/// What one address of a member said.
enum Probe {
    Unreached { answered: bool },
    Reached(Reached),
}

struct Reached {
    /// The tail proves every retained sequence of the current fragment.
    complete: bool,
    /// Missing evidence, not conclusive absence.
    inconclusive: bool,
    /// The seal and the tail both name the fragment of the epoch being
    /// recovered. Rows of any other fragment are not recovery's to merge.
    epoch_match: bool,
    /// The seal proved this member holds the fragment of the epoch being
    /// recovered, but its tail could not be read or judged.
    held_unread: bool,
    entries: Vec<Entry>,
}

/// Seal one member at one address and read its tail, judging the two
/// together: the seal answer alone carries no data.
async fn probe_member(
    transport: &Arc<dyn LogTransport>,
    dead: &str,
    epoch: u64,
    member: &str,
    addr: &str,
) -> Probe {
    let seal = SealReq {
        leader: dead.to_string(),
        epoch,
    };
    let sealed = match transport
        .post(
            member,
            addr,
            "/peer/log/seal",
            serde_json::to_vec(&seal).unwrap_or_default(),
            None,
        )
        .await
        .and_then(|bytes| Ok(serde_json::from_slice::<SealResp>(&bytes)?))
    {
        Ok(sealed) => sealed,
        // Startup serves follower requests before it renews the lease. An
        // HTTP error proves a response, not a missing fragment: a transient
        // scan failure on an expired member must not seal away its intact
        // rows.
        Err(error) => {
            return Probe::Unreached {
                answered: member_answered(&error),
            }
        }
    };
    // An older follower omits the fragment it holds, and then `fragment_epoch`
    // stands in for it, which is 0 for an incomplete retained range. The held
    // epoch is unknown there, not a mismatch: its rows are judged by the
    // tail's own epoch, and the member is conclusive only with a complete
    // witness.
    let held_known = sealed.held_fragment_epoch.is_some();
    let held_fragment_epoch = sealed.held_fragment_epoch.unwrap_or(sealed.fragment_epoch);
    let tail_req = TailReq {
        leader: dead.to_string(),
    };
    let tail_body = match serde_json::to_vec(&TailWireReq::ranged(tail_req)) {
        Ok(body) => body,
        Err(_) => {
            return Probe::Reached(Reached {
                complete: false,
                inconclusive: true,
                epoch_match: false,
                held_unread: held_known && held_fragment_epoch == epoch,
                entries: Vec::new(),
            })
        }
    };
    let mut tail = match transport
        .post(member, addr, "/peer/log/tail", tail_body, None)
        .await
        .and_then(|bytes| decode_tail_resp(&bytes))
    {
        Ok(TailReply::Ranged(tail)) => tail,
        Ok(TailReply::Legacy { .. }) => {
            // A legacy body has no retained range, even when the seal claims
            // an empty or different fragment. Do not turn missing evidence
            // into conclusive amnesia.
            warn!(
                member,
                dead, epoch, "recovery received a legacy tail without range evidence"
            );
            return Probe::Reached(Reached {
                complete: false,
                inconclusive: true,
                epoch_match: false,
                held_unread: held_known && held_fragment_epoch == epoch,
                entries: Vec::new(),
            });
        }
        Err(error) => {
            // The seal answer and the fragment are TWO requests, and only the
            // second carries the data. Counting the witness on the first let
            // a fragment this pass never read satisfy the certify guard:
            // recovery sealed the record as "the bucket is complete" while
            // the acked frames sat fsync'd on a member that had just
            // answered, and the fragment GC then deleted the last copy. A
            // member that sealed has a live disk, so its fate is open, not
            // conclusive.
            warn!(
                member,
                dead,
                epoch,
                %error,
                "recovery could not read a sealed member's tail"
            );
            return Probe::Reached(Reached {
                complete: false,
                inconclusive: !held_known || held_fragment_epoch == epoch,
                epoch_match: false,
                held_unread: held_known && held_fragment_epoch == epoch,
                entries: Vec::new(),
            });
        }
    };
    tail.entries.sort_by_key(|entry| entry.seq);
    let mut complete = false;
    let mut inconclusive = false;
    // A matching fragment epoch identifies the right fragment, but it does
    // not prove that every retained sequence is still readable. The seal and
    // tail responses must describe the same range, and the ranged tail must
    // certify its own complete read.
    if held_fragment_epoch == epoch {
        match sealed.base {
            Some(base)
                if tail.range.fragment_epoch == held_fragment_epoch
                    && tail.range.base == base
                    && tail.range.end == sealed.end
                    && tail.range.complete
                    && sealed.fragment_epoch == held_fragment_epoch
                    && tail_covers_sealed_range(base, sealed.end, &tail.entries) =>
            {
                complete = true;
            }
            Some(base)
                if tail.range.fragment_epoch == held_fragment_epoch
                    && tail.range.base == base
                    && tail.range.end == sealed.end
                    && (!tail.range.complete
                        || !tail_covers_sealed_range(base, sealed.end, &tail.entries)) =>
            {
                warn!(
                    dead,
                    member,
                    base,
                    end = sealed.end,
                    "sealed follower returned an incomplete tail"
                );
            }
            Some(base) => {
                inconclusive = true;
                warn!(
                    dead,
                    member,
                    base,
                    end = sealed.end,
                    tail_epoch = tail.range.fragment_epoch,
                    tail_base = tail.range.base,
                    tail_end = tail.range.end,
                    tail_complete = tail.range.complete,
                    "sealed follower returned inconsistent tail metadata"
                );
            }
            None => {
                inconclusive = true;
                warn!(
                    dead,
                    member, "sealed follower did not report its retained range"
                );
            }
        }
    }
    // Without a held epoch, nothing but a complete witness is conclusive.
    if !held_known && !complete {
        inconclusive = true;
    }
    // The rows' fragment: the held epoch where it is known, else the tail's
    // own epoch; a tail that names none (0) keeps its rows, as before.
    let epoch_match = if held_known {
        held_fragment_epoch == epoch && tail.range.fragment_epoch == epoch
    } else {
        tail.range.fragment_epoch == epoch || tail.range.fragment_epoch == 0
    };
    Probe::Reached(Reached {
        complete,
        inconclusive,
        epoch_match,
        held_unread: held_known && inconclusive && held_fragment_epoch == epoch,
        entries: tail.entries,
    })
}

pub(crate) struct FoldedRead {
    pub(crate) record: log_tier::LogRecord,
    /// Persisted acknowledgement history for `record.epoch`, not liveness.
    /// The marker precedes the first fleet credit and survives bucket tiering.
    pub(crate) may_have_fleet_acks: bool,
    pub(crate) token: String,
    pub(crate) wire: crate::ownership_store::NodeLeaseWire,
}

fn log_from_wire(log: &crate::ownership_store::NodeLogWire) -> anyhow::Result<log_tier::LogRecord> {
    Ok(log_tier::LogRecord {
        epoch: log.epoch,
        ensemble: log.ensemble.iter().cloned().collect(),
        tiered: log.tiered,
        state: match log.state.as_str() {
            "open" => LogState::Open,
            "recovering" => LogState::Recovering,
            "sealed" => LogState::Sealed,
            other => return Err(anyhow!("unknown log record state {other:?}")),
        },
        claimant: log.claimant.clone(),
        claimed_ms: log.claimed_ms,
    })
}

pub(crate) fn log_to_wire(
    record: &log_tier::LogRecord,
    may_have_fleet_acks: bool,
) -> crate::ownership_store::NodeLogWire {
    crate::ownership_store::NodeLogWire {
        state: match record.state {
            LogState::Open => "open",
            LogState::Recovering => "recovering",
            LogState::Sealed => "sealed",
        }
        .to_string(),
        epoch: record.epoch,
        ensemble: record.ensemble.iter().cloned().collect(),
        tiered: record.tiered,
        may_have_fleet_acks,
        claimant: record.claimant.clone(),
        claimed_ms: record.claimed_ms,
    }
}

pub(crate) async fn read_record(
    bucket: &Bucket,
    session: &str,
) -> anyhow::Result<Option<FoldedRead>> {
    Ok(match read_record_full(bucket, session).await? {
        RecordRead::Present(folded) => Some(*folded),
        RecordRead::Superseded | RecordRead::Absent => None,
    })
}

/// What `read_record_full` found: the folded log, or why there is none.
/// Fragment GC acts on the one terminal absence.
pub(crate) enum RecordRead {
    Present(Box<FoldedRead>),
    /// The lease carries a different generation: the session was recovered
    /// and replaced, so no new epoch will ever adopt its leftovers.
    Superseded,
    /// No lease, or a lease that names the session with no log yet.
    Absent,
}

/// The key recovery writes once a session's tail is safely uploaded, before
/// it marks the lease record sealed. It outlives the lease record, which a
/// successor generation overwrites.
fn recovered_marker_key(session: &str) -> String {
    format!("log/{session}.recovered.json")
}

/// Whether recovery finished for `session` (`<node>/<generation>`): the one
/// case in which a follower's copy is redundant after the lease moved on. A
/// recovery that declares a loss still runs to the end and writes the marker;
/// a loss record on its own, above all a bundle-level one, proves nothing
/// about the session's other rows.
async fn session_settled(bucket: &Bucket, session: &str) -> anyhow::Result<bool> {
    Ok(bucket.head(&recovered_marker_key(session)).await?.is_some())
}

pub(crate) async fn read_record_full(bucket: &Bucket, session: &str) -> anyhow::Result<RecordRead> {
    let (node, generation) = session.split_once('/').unwrap_or((session, ""));
    let Some((bytes, token)) = bucket.get(&lease_key(node)).await? else {
        return Ok(RecordRead::Absent);
    };
    let wire: crate::ownership_store::NodeLeaseWire = serde_json::from_slice(&bytes)?;
    // A bare node name reads whatever session the record carries; a full
    // <node>/<generation> pins it, and a superseded generation is a
    // recovered-then-replaced session whose absence means complete.
    if !generation.is_empty() && wire.generation != generation {
        return Ok(RecordRead::Superseded);
    }
    let Some(log) = wire.log.as_ref() else {
        return Ok(RecordRead::Absent);
    };
    Ok(RecordRead::Present(Box::new(FoldedRead {
        record: log_from_wire(log)?,
        may_have_fleet_acks: log.may_have_fleet_acks,
        token,
        wire,
    })))
}

/// CAS a DEAD session's folded log fields. Authority fields ride through
/// from the wire the caller read; expiry is never extended, so this write
/// can only fence, never revive.
pub(crate) async fn write_dead_record(
    bucket: &Bucket,
    session: &str,
    prior: &crate::ownership_store::NodeLeaseWire,
    record: &log_tier::LogRecord,
    may_have_fleet_acks: bool,
    token: &str,
) -> anyhow::Result<Option<String>> {
    let (node, _) = session.split_once('/').unwrap_or((session, ""));
    let mut wire = prior.clone();
    wire.log = Some(log_to_wire(record, may_have_fleet_acks));
    let body = serde_json::to_vec(&wire)?;
    bucket.put_cas(&lease_key(node), body, Some(token)).await
}

/// Seal the absent log of a node whose lease carries none.
///
/// A lease that never opened a log proves nothing by itself: the session may
/// still be running past the expiry the caller read, and a renewal could open
/// a log and acknowledge writes into an epoch a takeover is about to
/// supersede. Writing a sealed record into the lease by compare-and-set makes
/// that renewal's own conditional write lose. The seal refuses a lease that
/// reads live, so it can only fence an owner that peers already treat as dead.
/// A lease that has gained a log meanwhile, or is gone, is left to the
/// ordinary recovery.
pub(crate) async fn seal_absent_log(bucket: &Bucket, node: &str) -> anyhow::Result<()> {
    for _attempt in 0..5 {
        let Some((bytes, token)) = bucket.get(&lease_key(node)).await? else {
            // No lease and no record. A session that never existed leaves
            // nothing behind; a session whose lease an operator deleted
            // leaves its objects. Sealing "absent" over leftover objects
            // would orphan acked rows with no record and no line: look under
            // the session prefix, and declare the bounded loss loudly when
            // anything survives.
            let generations = surviving_generations(bucket, node).await?;
            if generations.is_empty() {
                return Ok(());
            }
            if declare_absent_loss(bucket, node, &generations).await? {
                return Ok(());
            }
            // A lease appeared meanwhile: judge it as any other lease.
            continue;
        };
        let wire: crate::ownership_store::NodeLeaseWire = serde_json::from_slice(&bytes)?;
        if wire.log.is_some() {
            return Ok(());
        }
        let now = crate::ownership_store::now_ms();
        anyhow::ensure!(
            wire.expires_ms <= now,
            "refusing to seal the absent log of {node}: its lease is live (expires in {}ms)",
            wire.expires_ms.saturating_sub(now)
        );
        let sealed = log_tier::LogRecord {
            epoch: 0,
            ensemble: BTreeSet::new(),
            tiered: 0,
            state: LogState::Sealed,
            claimant: None,
            claimed_ms: None,
        };
        if write_dead_record(bucket, node, &wire, &sealed, false, &token)
            .await?
            .is_some()
        {
            return Ok(());
        }
        // A lost CAS is a concurrent write to the lease: read it again.
    }
    Err(anyhow!(
        "sealing the absent log of {node} lost every CAS race"
    ))
}

/// The generations under `log/<node>/` that still hold bundles or recovery
/// checkpoints. Loss records (`<generation>.e<epoch>.loss.json`,
/// `<generation>.bundle-<name>.loss.json`) and the other keys of the prefix
/// are not session data, the same cut every cleanup makes.
pub(crate) async fn surviving_objects(
    bucket: &Bucket,
    node: &str,
) -> anyhow::Result<Vec<(String, String)>> {
    let prefix = format!("log/{node}/");
    let mut objects = Vec::new();
    for meta in bucket.list(&prefix).await? {
        let key = meta.location.as_ref();
        let Some((generation, tail)) = key
            .strip_prefix(&prefix)
            .and_then(|rest| rest.split_once('/'))
        else {
            continue;
        };
        if tail.starts_with("bundle/") || tail.starts_with("recovered/") {
            objects.push((generation.to_string(), key.to_string()));
        }
    }
    Ok(objects)
}

pub(crate) async fn surviving_generations(
    bucket: &Bucket,
    node: &str,
) -> anyhow::Result<BTreeSet<String>> {
    Ok(surviving_objects(bucket, node)
        .await?
        .into_iter()
        .map(|(generation, _)| generation)
        .collect())
}

/// Settle what earlier generations of a node left under `log/<node>/` before
/// the dead-node sweep retires the node's log-less lease record. Nothing is
/// deleted: with the lease gone those objects would read as a lost session,
/// and nothing here proves they were recovered. Each leftover generation gets
/// its per-session loss record, so the seal that follows finds the loss
/// already declared and the objects stay for an operator or a boot cleanup.
///
/// `lease_etag` is the dead record the sweep read. The scan runs after that
/// read, so a successor that installed its lease in between, and wrote a
/// bundle, is alive: the lease is read again, and nothing is declared once it
/// no longer carries that etag. A generation equal to `keep` (the record's
/// own) may hold rows no record points at, and parks the record. True when
/// the record may retire.
pub(crate) async fn settle_leftover_generations(
    bucket: &Bucket,
    node: &str,
    keep: &str,
    lease_etag: &str,
) -> anyhow::Result<bool> {
    let mut generations = surviving_generations(bucket, node).await?;
    if generations.contains(keep) {
        return Ok(false);
    }
    if generations.is_empty() {
        return Ok(true);
    }
    match bucket.get(&lease_key(node)).await? {
        Some((_, token)) if token == lease_etag => {}
        _ => return Ok(false),
    }
    generations.remove(keep);
    write_loss_records(bucket, node, &generations).await?;
    Ok(true)
}

/// Declare the loss of each generation whose lease is gone but whose
/// objects survive. A record is keyed by its session, so a later real loss
/// of another generation of the same node is its own record. It marks the
/// FIRST declaration: its `declared_at_ms` and `declared_by` are the
/// forensics of when the loss was found, so a later pass over the
/// still-deleted session keeps them. A conditional create wins the first
/// write and loses every later one; a create that is rejected must read back
/// before the seal may stand, because a transient conflict does not prove
/// that a record exists. A failure is an error the takeover retries, never a
/// silent seal.
async fn declare_absent_loss(
    bucket: &Bucket,
    node: &str,
    generations: &BTreeSet<String>,
) -> anyhow::Result<bool> {
    // The scan that found these generations ran after the lease read that
    // found it missing. A successor that installed its lease in between, and
    // wrote a bundle, is alive, not lost: read the lease again, and declare
    // nothing once one exists. Any generation whose bundle was written before
    // the scan installed its lease before the scan too, so it shows here.
    if bucket.get(&lease_key(node)).await?.is_some() {
        return Ok(false);
    }
    write_loss_records(bucket, node, generations).await?;
    Ok(true)
}

/// Write the per-session loss record of each generation, keeping the first
/// declaration of one that already has a record.
async fn write_loss_records(
    bucket: &Bucket,
    node: &str,
    generations: &BTreeSet<String>,
) -> anyhow::Result<()> {
    for generation in generations {
        let key = format!("log/{node}/{generation}.loss.json");
        let loss = serde_json::json!({
            "leader": format!("{node}/{generation}"),
            "declared_at_ms": crate::ownership_store::now_ms(),
            "declared_by": "seal_absent_log",
            "note": "no lease or log record survived for this session, but objects remain \
                     under its prefix; nothing shows they were recovered, so acked writes in \
                     those objects may be unrecoverable",
        });
        let body = serde_json::to_vec(&loss)?;
        let mut declared = false;
        for attempt in 1..=3u64 {
            if bucket.put_cas(&key, body.clone(), None).await?.is_some() {
                warn!(
                    node,
                    generation,
                    "declared bounded loss: the session's lease and record are gone but its \
                     objects survive; acked writes in those objects are unrecoverable"
                );
                declared = true;
                break;
            }
            if bucket.get(&key).await?.is_some() {
                declared = true;
                break;
            }
            crate::asyncrt::sleep(std::time::Duration::from_millis(20 * attempt)).await;
        }
        anyhow::ensure!(
            declared,
            "loss record {key} is rejected but reads absent; \
             refusing to seal the session absent without it"
        );
    }
    Ok(())
}

/// The LIVE session's writer for its own folded log: publish the desired
/// object to the ownership store, nudge the core into an immediate
/// renewal, and wait until an APPLIED lease write carries it. The lease
/// chain stays single-writer — this is how open, activation, and the
/// graceful seal become durable without racing the renewal guard. A
/// fenced node's renewals stop applying, so the wait times out and the
/// caller refuses, which is the fence doing its job.
pub struct OwnLog {
    pub ownership: Arc<crate::ownership_store::BucketOwnership>,
    pub nudge: Box<dyn Fn() + Send + Sync>,
    /// One publish outstanding at a time: with the seq-tagged applied
    /// notification, "applied seq >= mine" then implies the applied body
    /// IS my object. The live transition capability holds its wider guard
    /// across this publication and the decision that produced it.
    pub write_lock: tokio::sync::Mutex<()>,
}

impl OwnLog {
    async fn write(&self, log: Option<crate::ownership_store::NodeLogWire>) -> anyhow::Result<()> {
        let _serialized = self.write_lock.lock().await;
        let mut rx = self.ownership.applied_log();
        let seq = self.ownership.set_own_log(log);
        (self.nudge)();
        let deadline = crate::asyncrt::mono_ms().saturating_add(10_000);
        loop {
            if rx.borrow_and_update().1 >= seq {
                return Ok(());
            }
            crate::asyncrt::select_biased! {
                "an applied-log change wins a tie so a completed write does not time out";
                changed = rx.changed() => {
                    anyhow::ensure!(changed.is_ok(), "the lease writer is gone");
                },
                _ = crate::asyncrt::sleep_until(deadline) => {
                    anyhow::bail!(
                        "no lease write carried the folded log within 10s;                          treating this session as fenced"
                    );
                }
            }
        }
    }

    fn current(&self) -> Option<crate::ownership_store::NodeLogWire> {
        self.ownership.own_log()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeLogLifecycle {
    Running,
    Quiescing,
}

/// The one capability for a live session's record transitions. The guard
/// covers the current-record read, the transition decision, the durable
/// publication, and any in-memory value coupled to that publication. A
/// separate check before this guard cannot enforce shutdown because close
/// can start between that check and the record write.
struct LiveLogTransitions {
    own_log: Arc<OwnLog>,
    lifecycle: tokio::sync::Mutex<NodeLogLifecycle>,
}

struct LiveLogTransition<'a> {
    transitions: &'a LiveLogTransitions,
    lifecycle: tokio::sync::MutexGuard<'a, NodeLogLifecycle>,
}

impl LiveLogTransitions {
    fn new(own_log: Arc<OwnLog>) -> Self {
        Self {
            own_log,
            lifecycle: tokio::sync::Mutex::new(NodeLogLifecycle::Running),
        }
    }

    async fn lock(&self) -> LiveLogTransition<'_> {
        LiveLogTransition {
            transitions: self,
            lifecycle: self.lifecycle.lock().await,
        }
    }

    async fn activate(&self, expected: &log_tier::LogRecord) -> anyhow::Result<bool> {
        let transition = self.lock().await;
        if !transition.is_running() {
            return Ok(false);
        }
        let Some(current) = transition.current() else {
            return Ok(false);
        };
        let current_record = log_from_wire(&current)?;
        if current_record != *expected {
            return Ok(false);
        }
        transition.write(Some(log_to_wire(expected, true))).await?;
        Ok(true)
    }
}

impl LiveLogTransition<'_> {
    fn is_running(&self) -> bool {
        *self.lifecycle == NodeLogLifecycle::Running
    }

    fn begin_quiescing(&mut self) -> bool {
        if !self.is_running() {
            return false;
        }
        *self.lifecycle = NodeLogLifecycle::Quiescing;
        true
    }

    fn current(&self) -> Option<crate::ownership_store::NodeLogWire> {
        self.transitions.own_log.current()
    }

    async fn write(&self, log: Option<crate::ownership_store::NodeLogWire>) -> anyhow::Result<()> {
        self.transitions.own_log.write(log).await
    }
}

// ── Wire types for the peer endpoints ───────────────────────────────────────
//
// The two byte-dominated messages — the append request and the tail
// response — travel as a small binary framing; every control message
// (append response, seal, tail request) stays JSON. The same entry
// encoding is the follower's on-disk `<seq>.entry` format, so one decoder
// serves the wire and the disk. All integers little-endian:
//
//   append body:   "CLA1" u16 leader_len leader u64 epoch u64 truncate_to
//                  u32 count entry*
//   legacy tail:   "CLT1" u32 count entry*
//   ranged tail:   "CLT2" u64 fragment_epoch u64 base u64 end
//                  u8 complete u32 count entry*
//   entry:         "CLE1" u64 seq u16 cell_len cell u64 cell_epoch
//                  u64 txid u32 len bytes
//   mark entry:    "CLG1", the same fields with txid `MARK_TXID`: a mark of the
//                  session (a `Grant`) is not a row. A decoder that does not know
//                  the magic rejects the whole body, so marks are appended only
//                  while every member of the ensemble advertises the capability.

const APPEND_MAGIC: &[u8; 4] = b"CLA1";
// Keep distinct layouts and decoded variants: reading an old peer's entries
// does not prove that its retained range is complete.
const LEGACY_TAIL_MAGIC: &[u8; 4] = b"CLT1";
const TAIL_MAGIC: &[u8; 4] = b"CLT2";
const ENTRY_MAGIC: &[u8; 4] = b"CLE1";
const MARK_MAGIC: &[u8; 4] = b"CLG1";

/// The `txid` of a mark entry, which no transaction has.
pub const MARK_TXID: u64 = u64::MAX;

pub struct Entry {
    pub seq: u64,
    pub cell: String,
    pub cell_epoch: u64,
    pub txid: u64,
    pub bytes: Vec<u8>,
}

pub struct AppendReq {
    pub leader: String,
    pub epoch: u64,
    /// Follower may drop entries at or below this sequence; they are in the
    /// bucket.
    pub truncate_to: u64,
    pub entries: Vec<Entry>,
}

fn validate_log_leader(leader: &str) -> anyhow::Result<()> {
    let validate = |name| crate::machine::validate_node_name(name);
    match leader.split_once('/') {
        Some((node, generation)) => {
            validate(node)?;
            validate(generation)?;
        }
        None => validate(leader)?,
    }
    Ok(())
}

fn deserialize_log_leader<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let leader = <String as serde::Deserialize>::deserialize(deserializer)?;
    validate_log_leader(&leader).map_err(|error| {
        serde::de::Error::custom(format!("invalid log leader identity: {error}"))
    })?;
    Ok(leader)
}

fn take<'a>(buf: &mut &'a [u8], n: usize, what: &str) -> anyhow::Result<&'a [u8]> {
    if buf.len() < n {
        return Err(anyhow!("log wire: truncated {what}"));
    }
    let (head, rest) = buf.split_at(n);
    *buf = rest;
    Ok(head)
}

fn take_u16(buf: &mut &[u8], what: &str) -> anyhow::Result<u16> {
    Ok(u16::from_le_bytes(take(buf, 2, what)?.try_into().unwrap()))
}

fn take_u32(buf: &mut &[u8], what: &str) -> anyhow::Result<u32> {
    Ok(u32::from_le_bytes(take(buf, 4, what)?.try_into().unwrap()))
}

fn take_u64(buf: &mut &[u8], what: &str) -> anyhow::Result<u64> {
    Ok(u64::from_le_bytes(take(buf, 8, what)?.try_into().unwrap()))
}

fn take_string(buf: &mut &[u8], what: &str) -> anyhow::Result<String> {
    let len = take_u16(buf, what)? as usize;
    Ok(std::str::from_utf8(take(buf, len, what)?)
        .map_err(|_| anyhow!("log wire: {what} not utf-8"))?
        .to_string())
}

impl Entry {
    /// Whether this is a mark of the session and not a row of a cell.
    pub fn is_mark(&self) -> bool {
        self.txid == MARK_TXID
    }
}

#[doc(hidden)]
pub fn encode_entry(entry: &Entry, out: &mut Vec<u8>) {
    out.extend_from_slice(if entry.is_mark() {
        MARK_MAGIC
    } else {
        ENTRY_MAGIC
    });
    out.extend_from_slice(&entry.seq.to_le_bytes());
    out.extend_from_slice(&(entry.cell.len() as u16).to_le_bytes());
    out.extend_from_slice(entry.cell.as_bytes());
    out.extend_from_slice(&entry.cell_epoch.to_le_bytes());
    out.extend_from_slice(&entry.txid.to_le_bytes());
    out.extend_from_slice(&(entry.bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&entry.bytes);
}

/// Whether `cell` names a cell the log may carry rows for: a scope that
/// passes [`celld_logic::cell::valid_cell_scope`], or a facet stream nested
/// under one, `<scope>/facets/<32 hex>` per level, the form
/// [`crate::engine_api::facet_cell`] builds. A row's cell becomes the
/// `cells/<cell>/` path of recovery, and the tail reply that carries it is an
/// unauthenticated body, so a name that is not a cell is refused at decode.
fn valid_log_cell(cell: &str) -> bool {
    let mut levels = cell.split("/facets/");
    let root = levels.next().unwrap_or("");
    celld_logic::cell::valid_cell_scope(root)
        && levels.all(|level| level.len() == 32 && level.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Where a decoded row came from, which decides what a name that is not a
/// cell means.
#[derive(Clone, Copy)]
enum RowSource<'a> {
    /// An append a peer sends now. Nothing has acknowledged it yet, so a row
    /// that names no cell is refused with the whole frame.
    Incoming,
    /// A row already stored on this node's disk, or a tail reply that carries
    /// such rows to recovery. Each is an acknowledged write: the structure of
    /// the batch is what matters, and a row that names no cell is set aside
    /// by itself (see [`SetAside`]), not the rows around it. The text says
    /// where it was read.
    Stored(&'a str),
}

/// How many rows have been set aside because they name no cell, in this
/// process.
static SET_ASIDE_ROWS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The rows set aside so far in this process.
pub fn set_aside_rows_total() -> u64 {
    SET_ASIDE_ROWS.load(Ordering::Relaxed)
}

/// A row that names no cell, left out of recovery. Its sequence, epoch and
/// txid identify it; its bytes and its name are not kept, and no path or key
/// is built from the name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SetAside {
    /// The log sequence of a row of a follower's log; none for a row of a bundle.
    pub seq: Option<u64>,
    pub cell_epoch: u64,
    pub txid: u64,
    pub len: usize,
    /// The name, escaped and cut short, for the log and the record only.
    pub name_preview: String,
}

impl SetAside {
    fn of(entry: &Entry) -> Self {
        let preview: String = entry.cell.chars().take(64).collect();
        Self {
            seq: Some(entry.seq),
            cell_epoch: entry.cell_epoch,
            txid: entry.txid,
            len: entry.bytes.len(),
            name_preview: format!("{preview:?}"),
        }
    }

    fn of_bundle_row(row: &celld_ltx::bundle::BundleRow) -> Self {
        Self {
            seq: None,
            cell_epoch: row.cell_epoch,
            txid: row.txid,
            len: row.len as usize,
            name_preview: format!("{:?}", row.cell.chars().take(64).collect::<String>()),
        }
    }
}

/// The rows already reported, so that a row read again on every pass (a retained
/// bundle is scanned on each collection tick) is counted and logged once. The
/// set is bounded: past the bound a row is reported each time it is read.
static NOTED_SET_ASIDE: std::sync::Mutex<std::collections::BTreeSet<NotedRow>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

/// Where a row was read, its sequence, its cell epoch and its txid.
type NotedRow = (String, Option<u64>, u64, u64);

/// The most rows remembered as reported.
const MAX_NOTED_SET_ASIDE: usize = 4096;

/// Count and report a row that names no cell, loudly: it is an acknowledged
/// write that recovery cannot apply. A row is reported once per process.
fn note_set_aside(source: &str, row: &SetAside) {
    {
        let mut noted = NOTED_SET_ASIDE.lock().unwrap();
        let key = (source.to_string(), row.seq, row.cell_epoch, row.txid);
        if noted.contains(&key) {
            return;
        }
        if noted.len() < MAX_NOTED_SET_ASIDE {
            noted.insert(key);
        }
    }
    let total = SET_ASIDE_ROWS.fetch_add(1, Ordering::Relaxed) + 1;
    error!(
        source,
        seq = ?row.seq,
        cell_epoch = row.cell_epoch,
        txid = row.txid,
        len = row.len,
        name = %row.name_preview,
        total,
        "a stored log row names no cell and is set aside; the rows around it are kept"
    );
}

/// Decode one row. The structure is always checked. A row that names no cell
/// is refused when it arrives in an append, and set aside when it is read back.
fn decode_entry_from(buf: &mut &[u8], source: RowSource) -> anyhow::Result<Entry> {
    let magic = take(buf, 4, "entry magic")?;
    let mark = magic == MARK_MAGIC;
    if magic != ENTRY_MAGIC && !mark {
        return Err(anyhow!("log wire: bad entry magic"));
    }
    let seq = take_u64(buf, "entry seq")?;
    let cell = take_string(buf, "entry cell")?;
    let cell_epoch = take_u64(buf, "entry cell_epoch")?;
    let txid = take_u64(buf, "entry txid")?;
    let len = take_u32(buf, "entry len")? as usize;
    let bytes = take(buf, len, "entry bytes")?.to_vec();
    anyhow::ensure!(
        mark == (txid == MARK_TXID),
        "log wire: a mark and a row differ by txid"
    );
    let entry = Entry {
        seq,
        cell,
        cell_epoch,
        txid,
        bytes,
    };
    // A mark names a hold, not a path: its suffix is a leave nonce, and a name
    // that does not parse is ignored by every reader. Only a row is a cell.
    if !mark && !valid_log_cell(&entry.cell) {
        match source {
            RowSource::Incoming => anyhow::bail!("log wire: a row names no valid cell"),
            // Kept as read, so the sequence stays whole and a tail can carry
            // the row on; whoever turns a row into a key sets it aside first.
            RowSource::Stored(from) => note_set_aside(from, &SetAside::of(&entry)),
        }
    }
    Ok(entry)
}

/// An incoming row: see [`RowSource::Incoming`].
#[cfg(test)]
fn decode_entry(buf: &mut &[u8]) -> anyhow::Result<Entry> {
    decode_entry_from(buf, RowSource::Incoming)
}

/// Split the rows of a bundle read for `source` into those that name a cell and
/// those set aside, as [`split_set_aside`] does for a follower's rows. A bundle
/// is bucket data, so its rows are held to the same check where they become a
/// key.
pub(crate) fn split_bundle_rows(
    rows: Vec<celld_ltx::bundle::BundleRow>,
    source: &str,
) -> (Vec<celld_ltx::bundle::BundleRow>, Vec<SetAside>) {
    let (usable, aside): (Vec<_>, Vec<_>) =
        rows.into_iter().partition(|row| valid_log_cell(&row.cell));
    let aside: Vec<SetAside> = aside.iter().map(SetAside::of_bundle_row).collect();
    for row in &aside {
        note_set_aside(source, row);
    }
    (usable, aside)
}

/// Split `rows` into those that name a cell (or are marks) and those set
/// aside. Only the first are ever turned into a path or a key.
pub(crate) fn split_set_aside(rows: Vec<Entry>) -> (Vec<Entry>, Vec<SetAside>) {
    let (usable, aside): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .partition(|row| row.is_mark() || valid_log_cell(&row.cell));
    (usable, aside.iter().map(SetAside::of).collect())
}

pub fn encode_append(req: &AppendReq) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(APPEND_MAGIC);
    out.extend_from_slice(&(req.leader.len() as u16).to_le_bytes());
    out.extend_from_slice(req.leader.as_bytes());
    out.extend_from_slice(&req.epoch.to_le_bytes());
    out.extend_from_slice(&req.truncate_to.to_le_bytes());
    out.extend_from_slice(&(req.entries.len() as u32).to_le_bytes());
    for entry in &req.entries {
        encode_entry(entry, &mut out);
    }
    out
}

pub fn decode_append(mut body: &[u8]) -> anyhow::Result<AppendReq> {
    let buf = &mut body;
    if take(buf, 4, "append magic")? != APPEND_MAGIC {
        return Err(anyhow!("log wire: bad append magic"));
    }
    let leader = take_string(buf, "append leader")?;
    validate_log_leader(&leader).context("invalid log leader identity")?;
    let epoch = take_u64(buf, "append epoch")?;
    let truncate_to = take_u64(buf, "append truncate_to")?;
    let entries = decode_entries(buf, "append", RowSource::Incoming)?;
    Ok(AppendReq {
        leader,
        epoch,
        truncate_to,
        entries,
    })
}

/// The shared tail of both framed bodies: a count, that many entries,
/// and nothing after them.
fn decode_entries(buf: &mut &[u8], what: &str, source: RowSource) -> anyhow::Result<Vec<Entry>> {
    let count = take_u32(buf, what)? as usize;
    let mut entries = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        entries.push(decode_entry_from(buf, source)?);
    }
    if !buf.is_empty() {
        return Err(anyhow!("log wire: trailing bytes after {what}"));
    }
    Ok(entries)
}

pub fn encode_tail_resp(resp: &TailResp) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(TAIL_MAGIC);
    out.extend_from_slice(&resp.range.fragment_epoch.to_le_bytes());
    out.extend_from_slice(&resp.range.base.to_le_bytes());
    out.extend_from_slice(&resp.range.end.to_le_bytes());
    out.push(u8::from(resp.range.complete));
    out.extend_from_slice(&(resp.entries.len() as u32).to_le_bytes());
    for entry in &resp.entries {
        encode_entry(entry, &mut out);
    }
    out
}

pub fn decode_tail_resp(mut body: &[u8]) -> anyhow::Result<TailReply> {
    let buf = &mut body;
    match take(buf, 4, "tail magic")? {
        magic if magic == LEGACY_TAIL_MAGIC => {
            return Ok(TailReply::Legacy {
                entries: decode_entries(buf, "tail", RowSource::Stored("tail reply"))?,
            });
        }
        magic if magic == TAIL_MAGIC => {}
        _ => return Err(anyhow!("log wire: bad tail magic")),
    }
    let fragment_epoch = take_u64(buf, "tail fragment_epoch")?;
    let base = take_u64(buf, "tail base")?;
    let end = take_u64(buf, "tail end")?;
    anyhow::ensure!(base <= end, "log wire: tail base is above its end");
    let complete = match take(buf, 1, "tail completeness")?[0] {
        0 => false,
        1 => true,
        _ => anyhow::bail!("log wire: invalid tail completeness"),
    };
    let range = TailRange {
        fragment_epoch,
        base,
        end,
        complete,
    };
    let entries = decode_entries(buf, "tail", RowSource::Stored("tail reply"))?;
    if range.complete && !tail_covers_sealed_range(range.base, range.end, &entries) {
        anyhow::bail!("log wire: complete tail does not cover its range");
    }
    Ok(TailReply::Ranged(TailResp { range, entries }))
}

/// The frames one commit may carry: consecutive stream frames of ONE
/// fragment. Growing a batch is the only way to build one, and it hands
/// back a frame for another leader or epoch, so `append_batch` never has to
/// decide what a mixed batch means — the caller keeps the refused frame and
/// opens the next batch with it.
pub struct AppendBatch {
    frames: Vec<AppendReq>,
}

impl AppendBatch {
    pub fn new(first: AppendReq) -> Self {
        Self {
            frames: vec![first],
        }
    }

    /// Add a frame of the same fragment, or hand it back untouched.
    pub fn try_push(&mut self, req: AppendReq) -> Result<(), AppendReq> {
        let head = &self.frames[0];
        if req.leader != head.leader || req.epoch != head.epoch {
            return Err(req);
        }
        self.frames.push(req);
        Ok(())
    }

    pub fn frame_count(&self) -> usize {
        self.frames.len()
    }

    pub fn entry_count(&self) -> usize {
        self.frames.iter().map(|frame| frame.entries.len()).sum()
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct AppendResp {
    pub ok: bool,
    pub end: u64,
    /// The fragment epoch the reported `end` belongs to. A refusal whose
    /// echo matches the request epoch and whose end covers the batch still
    /// confirms durability — the retransmission case — while a refusal
    /// from another fragment says nothing about these sequences. Absent
    /// from binaries that predate hedging, which reads as unconfirmable.
    #[serde(default)]
    pub epoch: Option<u64>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SealReq {
    #[serde(deserialize_with = "deserialize_log_leader")]
    pub leader: String,
    pub epoch: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SealResp {
    pub end: u64,
    /// The highest sequence that this follower already removed after the
    /// bucket covered it. Recovery must receive every sequence in
    /// `(base, end]` before this follower is complete evidence. An older
    /// follower omits this field, so it cannot certify a recovery pass.
    #[serde(default)]
    pub base: Option<u64>,
    /// The fragment epoch that this response can certify. A name-reused
    /// machine with a fresh disk answers 0. A follower with an incomplete
    /// retained range also answers 0, so an older recovery caller cannot
    /// count a successful-looking response with a gap.
    #[serde(default)]
    pub fragment_epoch: u64,
    /// The fragment epoch that this follower actually holds. Recovery uses
    /// this field to distinguish an incomplete current fragment from a
    /// different fragment. An older follower omits it.
    #[serde(default)]
    pub held_fragment_epoch: Option<u64>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct TailReq {
    #[serde(deserialize_with = "deserialize_log_leader")]
    pub leader: String,
}

#[derive(Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "u8", into = "u8")]
enum TailFormat {
    #[default]
    Legacy,
    Ranged,
}

impl TryFrom<u8> for TailFormat {
    type Error = &'static str;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Legacy),
            2 => Ok(Self::Ranged),
            _ => Err("unsupported tail_format"),
        }
    }
}

impl From<TailFormat> for u8 {
    fn from(value: TailFormat) -> Self {
        match value {
            TailFormat::Legacy => 1,
            TailFormat::Ranged => 2,
        }
    }
}

/// The wire envelope keeps response negotiation out of internal disk reads.
/// Old requests omit `tail_format`, so they must receive the CLT1 layout.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct TailWireReq {
    #[serde(flatten)]
    pub request: TailReq,
    #[serde(default)]
    tail_format: TailFormat,
}

impl TailWireReq {
    pub fn ranged(request: TailReq) -> Self {
        Self {
            request,
            tail_format: TailFormat::Ranged,
        }
    }

    pub fn encode_response(&self, response: &TailResp) -> anyhow::Result<Vec<u8>> {
        match self.tail_format {
            TailFormat::Ranged => Ok(encode_tail_resp(response)),
            TailFormat::Legacy => {
                // A legacy reader cannot see an incomplete range or an absent
                // fragment epoch. Stripping that evidence into a successful
                // entries-only response would revive silent partial recovery.
                anyhow::ensure!(
                    response.range.fragment_epoch != 0
                        && response.range.complete
                        && tail_covers_sealed_range(
                            response.range.base,
                            response.range.end,
                            &response.entries,
                        ),
                    "log wire: legacy tail cannot certify the retained range"
                );
                let mut out = Vec::new();
                out.extend_from_slice(LEGACY_TAIL_MAGIC);
                out.extend_from_slice(&(response.entries.len() as u32).to_le_bytes());
                for entry in &response.entries {
                    encode_entry(entry, &mut out);
                }
                Ok(out)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TailRange {
    pub fragment_epoch: u64,
    pub base: u64,
    pub end: u64,
    /// True only when the response contains every retained sequence and no
    /// unreadable batch can hide a sequence that the process forgot on restart.
    pub complete: bool,
}

pub struct TailResp {
    pub range: TailRange,
    pub entries: Vec<Entry>,
}

/// An old response is decodable data, not evidence of either completeness
/// or loss. Never synthesize a retained range from its returned entries.
pub enum TailReply {
    Legacy { entries: Vec<Entry> },
    Ranged(TailResp),
}

// ── The follower side ───────────────────────────────────────────────────────

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct FollowerState {
    pub fragment_epoch: u64,
    pub base: u64,
    pub end: u64,
    pub sealed_to: u64,
}

// A committed follower batch carries the state transition that its entries
// make durable. The SHA-256 footer distinguishes a complete fsynced batch from
// a crash-torn direct write, so the batch itself can be the recovery commit
// point without a second state-file fsync and rename.
//
//   batch: "CLB1" fragment_epoch base end sealed_to count entry* sha256
const COMMITTED_BATCH_MAGIC: &[u8; 4] = b"CLB1";
const COMMITTED_BATCH_DIGEST_LEN: usize = 32;

struct CommittedBatch {
    state: FollowerState,
    entries: Vec<Entry>,
}

struct CommittedBatchScan {
    batches: Vec<CommittedBatch>,
    unreadable_ranges: Vec<(u64, u64)>,
    unknown_unreadable_range: bool,
}

#[derive(Clone, Copy)]
enum SuspectEnd {
    Known(u64),
    Unknown,
}

#[derive(Clone, Copy)]
struct DiskRecoveryGap {
    fragment_epoch: u64,
    suspect_end: SuspectEnd,
}

#[derive(Clone, Copy)]
struct LoadedFollowerState {
    state: FollowerState,
    disk_recovery_gap: Option<DiskRecoveryGap>,
}

impl CommittedBatchScan {
    fn recovery_gap(&self, state: FollowerState) -> Option<DiskRecoveryGap> {
        if state.fragment_epoch == 0 {
            return None;
        }
        if self.unknown_unreadable_range {
            return Some(DiskRecoveryGap {
                fragment_epoch: state.fragment_epoch,
                suspect_end: SuspectEnd::Unknown,
            });
        }
        let suspect_end = self
            .batches
            .iter()
            .filter(|batch| batch.state.fragment_epoch == state.fragment_epoch)
            .map(|batch| batch.state.end)
            .chain(self.unreadable_ranges.iter().map(|(_, last)| *last))
            .max()
            .filter(|end| *end > state.end)?;
        Some(DiskRecoveryGap {
            fragment_epoch: state.fragment_epoch,
            suspect_end: SuspectEnd::Known(suspect_end),
        })
    }
}

fn encode_committed_batch(state: FollowerState, entries: &[Entry]) -> Vec<u8> {
    use sha2::Digest as _;

    let mut out = Vec::new();
    out.extend_from_slice(COMMITTED_BATCH_MAGIC);
    out.extend_from_slice(&state.fragment_epoch.to_le_bytes());
    out.extend_from_slice(&state.base.to_le_bytes());
    out.extend_from_slice(&state.end.to_le_bytes());
    out.extend_from_slice(&state.sealed_to.to_le_bytes());
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for entry in entries {
        encode_entry(entry, &mut out);
    }
    let digest = sha2::Sha256::digest(&out);
    out.extend_from_slice(&digest);
    out
}

fn decode_committed_batch(bytes: &[u8]) -> anyhow::Result<CommittedBatch> {
    use sha2::Digest as _;

    let payload_len = bytes
        .len()
        .checked_sub(COMMITTED_BATCH_DIGEST_LEN)
        .ok_or_else(|| anyhow!("follower batch is shorter than its digest"))?;
    let (payload, stored_digest) = bytes.split_at(payload_len);
    let actual_digest = sha2::Sha256::digest(payload);
    if actual_digest.as_slice() != stored_digest {
        anyhow::bail!("follower batch digest mismatch");
    }

    let mut buf = payload;
    if take(&mut buf, 4, "follower batch magic")? != COMMITTED_BATCH_MAGIC {
        anyhow::bail!("bad follower batch magic");
    }
    let state = FollowerState {
        fragment_epoch: take_u64(&mut buf, "follower batch epoch")?,
        base: take_u64(&mut buf, "follower batch base")?,
        end: take_u64(&mut buf, "follower batch end")?,
        sealed_to: take_u64(&mut buf, "follower batch seal")?,
    };
    let entries = decode_entries(
        &mut buf,
        "follower batch",
        RowSource::Stored("follower batch"),
    )?;
    let Some(first) = entries.first() else {
        anyhow::bail!("follower batch has no entries");
    };
    let last = entries.last().expect("a non-empty batch has a last entry");
    if state.fragment_epoch == 0 || state.base > state.end || state.end != last.seq {
        anyhow::bail!("follower batch state does not cover its entries");
    }
    if entries
        .windows(2)
        .any(|pair| pair[1].seq != pair[0].seq.saturating_add(1))
    {
        anyhow::bail!("follower batch entries are not contiguous");
    }
    if first.seq <= state.base {
        anyhow::bail!("follower batch starts at or below its base");
    }
    Ok(CommittedBatch { state, entries })
}

fn follower_batch_range(name: &str, suffix: &str) -> Option<(u64, u64)> {
    let stem = name.strip_suffix(suffix)?;
    let (first, last) = stem.split_once('-')?;
    Some((first.parse().ok()?, last.parse().ok()?))
}

#[derive(Default)]
struct FollowerPersistTiming {
    write_us: u64,
    fsync_us: u64,
    rename_us: u64,
    directory_us: u64,
}

/// One node's store of the log fragments that it follows.
///
/// Each follower session uses `<root>/peerlog/<node>/<generation>/`. The store
/// persists the seal mark before it sends the response, so the mark survives a
/// follower restart. The store also reads the former flat layout during an
/// upgrade.
pub struct FollowerStore {
    root: PathBuf,
    filesystem: Arc<dyn celld_ltx::FileSystem>,
    bucket: Option<Arc<Bucket>>,
    node: String,
    /// A fresh process can recover a smaller end after it finds a damaged
    /// batch or a gap between valid batches. Keep that evidence beside the
    /// recovered state, so an empty recovered range cannot certify completeness.
    logs: Mutex<HashMap<String, LoadedFollowerState>>,
    /// Per-leader mutual exclusion over the whole read-modify-write of a
    /// fragment. Without it, an append that loaded state before a seal
    /// persists writes the stale `sealed_to` back afterwards — the seal
    /// mark is atomic in the model and must be atomic here.
    guards: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Leaders whose directory chain this process has already fsynced to
    /// the data root. Ancestor directory entries only change when the
    /// leader directory is created, so re-syncing them on every state
    /// persist was one serial fsync chain per append — the write-latency
    /// floor the 2026-08-25 gate decomposition landed on. A restart
    /// starts empty and conservatively re-syncs each chain once.
    synced_namespaces: Mutex<std::collections::BTreeSet<String>>,
}

impl FollowerStore {
    pub fn new(root: &Path, bucket: Option<Arc<Bucket>>, node: &str) -> Self {
        let filesystem = crate::asyncrt::fs();
        Self {
            root: root.join("peerlog"),
            filesystem,
            bucket,
            node: node.to_string(),
            logs: Mutex::new(HashMap::new()),
            guards: Mutex::new(HashMap::new()),
            synced_namespaces: Mutex::new(std::collections::BTreeSet::new()),
        }
    }

    fn sync_directory(&self, path: &Path) -> std::io::Result<()> {
        self.filesystem.sync_all(path)
    }

    /// Barrier every directory entry from the session leaf through the data
    /// root. A follower session is `<node>/<generation>`, so the chain is
    /// four directories deep, and a leaf-only fsync leaves the two
    /// intermediate entries outside the barrier the acknowledgment claims.
    ///
    /// The chain is walked on every persist, not only when `create_dir_all`
    /// reports a fresh directory. A predecessor process can create the
    /// chain and die before its own barrier completes; this process would
    /// then find the directories present, skip the fsync, and acknowledge
    /// over a chain that was never durable. The price is four directory
    /// fsyncs for each persist — nine for a steady-state append, which
    /// persists twice for the truncate and syncs the leaf once more for the
    /// entry files.
    fn sync_namespace_to_data_root(&self, leaf: &Path) -> anyhow::Result<()> {
        let data_root = self
            .root
            .parent()
            .ok_or_else(|| anyhow!("peerlog root has no data-root parent"))?;
        for directory in leaf.ancestors() {
            self.sync_directory(directory)?;
            if directory == data_root {
                return Ok(());
            }
        }
        Err(anyhow!(
            "follower directory {} is outside data root {}",
            leaf.display(),
            data_root.display()
        ))
    }

    /// Make the leader directory durable, and the first time this process
    /// commits anything for `leader`, its ancestor chain as well. The leaf
    /// sync makes a rename or a new batch file durable on every commit; the
    /// ancestor chain only holds the directory's creation, so it is synced
    /// once per (process, leader) rather than on every append serve cycle,
    /// and a failed chain sync re-arms so the next commit retries it. A
    /// predecessor can create the chain and die before its own barrier
    /// completes, so a directory that already exists proves nothing. Both
    /// the state chain and the batch commit go through here: a batch
    /// acknowledged over a chain this process never synced would claim a
    /// durability its directory entries do not have.
    fn sync_leader_directory(&self, leader: &str, dir: &Path) -> anyhow::Result<()> {
        let first_commit = self
            .synced_namespaces
            .lock()
            .unwrap()
            .insert(leader.to_string());
        if first_commit {
            if let Err(error) = self.sync_namespace_to_data_root(dir) {
                self.synced_namespaces.lock().unwrap().remove(leader);
                return Err(error);
            }
            return Ok(());
        }
        self.sync_directory(dir)?;
        Ok(())
    }

    fn guard(&self, leader: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.guards
            .lock()
            .unwrap()
            .entry(leader.to_string())
            .or_default()
            .clone()
    }

    fn dir(&self, leader: &str) -> PathBuf {
        self.root.join(leader)
    }

    fn followed_sessions(&self) -> Vec<String> {
        let mut sessions = Vec::new();
        let Ok(nodes) = self.filesystem.read_dir(&self.root) else {
            return sessions;
        };
        for node in nodes.into_iter().filter(|item| item.is_dir) {
            let Some(node_name) = node.file_name.to_str().map(str::to_string) else {
                continue;
            };
            if self
                .filesystem
                .metadata(&node.path.join("state.json"))
                .is_ok_and(|metadata| metadata.is_file)
            {
                // Keep fragments written by the former flat leader identity
                // reachable during an upgrade.
                sessions.push(node_name.clone());
            }
            let Ok(generations) = self.filesystem.read_dir(&node.path) else {
                continue;
            };
            for generation in generations.into_iter().filter(|item| item.is_dir) {
                let Some(generation_name) = generation.file_name.to_str().map(str::to_string)
                else {
                    continue;
                };
                if self
                    .filesystem
                    .metadata(&generation.path.join("state.json"))
                    .is_ok_and(|metadata| metadata.is_file)
                {
                    sessions.push(format!("{node_name}/{generation_name}"));
                }
            }
        }
        sessions.sort();
        sessions.dedup();
        sessions
    }

    fn scan_committed_batches(&self, leader: &str) -> anyhow::Result<CommittedBatchScan> {
        let dir = self.dir(leader);
        let read = match self.filesystem.read_dir(&dir) {
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            // A failed observation is retryable, not evidence of a damaged
            // batch. Caching it as an unknown gap would reject healthy tails
            // for the rest of the epoch and could declare a false loss.
            Err(error) => return Err(error.into()),
        };
        let mut batches = Vec::new();
        let mut unreadable_ranges = Vec::new();
        let mut unknown_unreadable_range = false;
        for item in read {
            let Some(name) = item.file_name.to_str() else {
                if item
                    .path
                    .extension()
                    .is_some_and(|suffix| suffix == "batch")
                {
                    unknown_unreadable_range = true;
                    warn!(
                        leader,
                        path = %item.path.display(),
                        "follower batch has a non-UTF-8 name"
                    );
                }
                continue;
            };
            if !name.ends_with(".batch") {
                continue;
            }
            let Some((named_first, named_last)) = follower_batch_range(name, ".batch") else {
                unknown_unreadable_range = true;
                warn!(
                    leader,
                    path = %item.path.display(),
                    "follower batch name does not contain a valid range"
                );
                continue;
            };
            if named_first > named_last {
                unknown_unreadable_range = true;
                warn!(
                    leader,
                    path = %item.path.display(),
                    "follower batch name contains a reversed range"
                );
                continue;
            }
            let decoded = self
                .filesystem
                .read(&item.path)
                .map_err(anyhow::Error::from)
                .and_then(|bytes| decode_committed_batch(&bytes));
            match decoded {
                Ok(batch)
                    if batch.entries.first().map(|entry| entry.seq) == Some(named_first)
                        && batch.entries.last().map(|entry| entry.seq) == Some(named_last) =>
                {
                    batches.push(batch);
                }
                Ok(_) => {
                    unreadable_ranges.push((named_first, named_last));
                    warn!(
                        leader,
                        path = %item.path.display(),
                        "follower batch filename does not match its committed range"
                    );
                }
                Err(error) => {
                    unreadable_ranges.push((named_first, named_last));
                    warn!(
                        leader,
                        path = %item.path.display(),
                        %error,
                        "invalid committed follower batch ignored"
                    );
                }
            }
        }
        batches.sort_by_key(|batch| batch.entries.first().map_or(0, |entry| entry.seq));
        Ok(CommittedBatchScan {
            batches,
            unreadable_ranges,
            unknown_unreadable_range,
        })
    }

    /// Recover the newest checksum-valid state whose live suffix is complete.
    /// The durable state file proves its prefix. A later batch can advance the
    /// base past a missing prefix because its `base` is a bucket watermark;
    /// every sequence above that base must still be present without a gap.
    fn recover_committed_state(
        &self,
        seed: FollowerState,
        batches: &[CommittedBatch],
    ) -> FollowerState {
        if seed.fragment_epoch == 0 {
            return seed;
        }
        let mut candidates: Vec<&CommittedBatch> = batches
            .iter()
            .filter(|batch| {
                batch.state.fragment_epoch == seed.fragment_epoch && batch.state.end > seed.end
            })
            .collect();
        candidates.sort_by_key(|batch| std::cmp::Reverse(batch.state.end));
        for candidate in candidates {
            let mut covered = seed.end.max(candidate.state.base);
            for batch in batches
                .iter()
                .filter(|batch| batch.state.fragment_epoch == seed.fragment_epoch)
            {
                let first = batch
                    .entries
                    .first()
                    .expect("committed batches are non-empty")
                    .seq;
                let last = batch
                    .entries
                    .last()
                    .expect("committed batches are non-empty")
                    .seq;
                if last <= covered {
                    continue;
                }
                if first > covered.saturating_add(1) {
                    break;
                }
                covered = covered.max(last);
            }
            if covered >= candidate.state.end {
                return FollowerState {
                    fragment_epoch: seed.fragment_epoch,
                    base: seed.base.max(candidate.state.base),
                    end: candidate.state.end,
                    sealed_to: seed.sealed_to.max(candidate.state.sealed_to),
                };
            }
        }
        seed
    }

    #[doc(hidden)]
    pub fn load(&self, leader: &str) -> anyhow::Result<FollowerState> {
        if let Some(loaded) = self.logs.lock().unwrap().get(leader) {
            return Ok(loaded.state);
        }
        let seed = self
            .filesystem
            .read(&self.dir(leader).join("state.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default();
        // Use one directory observation for both recovery and its evidence.
        // A second scan could lose the invalid or later file that explains why
        // recovery stopped, then certify the shortened state as complete.
        let batch_scan = self.scan_committed_batches(leader)?;
        let state = self.recover_committed_state(seed, &batch_scan.batches);
        self.logs.lock().unwrap().insert(
            leader.to_string(),
            LoadedFollowerState {
                state,
                disk_recovery_gap: batch_scan.recovery_gap(state),
            },
        );
        Ok(state)
    }

    fn cache_state(&self, leader: &str, state: FollowerState) {
        let mut logs = self.logs.lock().unwrap();
        let disk_recovery_gap = logs.get(leader).and_then(|loaded| {
            let gap = loaded.disk_recovery_gap?;
            (gap.fragment_epoch == state.fragment_epoch
                && !matches!(gap.suspect_end, SuspectEnd::Known(end) if state.end >= end))
            .then_some(gap)
        });
        logs.insert(
            leader.to_string(),
            LoadedFollowerState {
                state,
                disk_recovery_gap,
            },
        );
    }

    fn recovered_disk_range_complete(&self, leader: &str) -> bool {
        self.logs
            .lock()
            .unwrap()
            .get(leader)
            .is_none_or(|loaded| loaded.disk_recovery_gap.is_none())
    }

    #[doc(hidden)]
    pub fn persist(&self, leader: &str, state: FollowerState) -> anyhow::Result<()> {
        self.persist_timed(leader, state).map(|_| ())
    }

    fn persist_timed(
        &self,
        leader: &str,
        state: FollowerState,
    ) -> anyhow::Result<FollowerPersistTiming> {
        let dir = self.dir(leader);
        self.filesystem.create_dir_all(&dir)?;
        let path = dir.join("state.json");
        let tmp = dir.join("state.json.tmp");
        let write_started = mono_us();
        self.filesystem.write(&tmp, &serde_json::to_vec(&state)?)?;
        let write_us = mono_us().saturating_sub(write_started);
        let fsync_started = mono_us();
        self.filesystem.sync_all(&tmp)?;
        let fsync_us = mono_us().saturating_sub(fsync_started);
        let rename_started = mono_us();
        self.filesystem.rename(&tmp, &path)?;
        let rename_us = mono_us().saturating_sub(rename_started);
        let dir_started = mono_us();
        self.sync_leader_directory(leader, &dir)?;
        let directory_us = mono_us().saturating_sub(dir_started);
        self.cache_state(leader, state);
        Ok(FollowerPersistTiming {
            write_us,
            fsync_us,
            rename_us,
            directory_us,
        })
    }

    /// Adopt a new fragment epoch — only against the record. A leader's
    /// stream announcing an epoch is not authority: a fenced leader could
    /// invent one above our seal mark and talk past the fence, so the view
    /// change is verified against `log/<leader>.json` before any entry at
    /// the new epoch is accepted.
    async fn adopt(&self, leader: &str, epoch: u64, first_seq: u64) -> bool {
        let Some(bucket) = &self.bucket else {
            return false;
        };
        let record = match read_record(bucket, leader).await {
            Ok(Some(folded)) => folded.record,
            _ => return false,
        };
        let member = record.ensemble.contains(&self.node);
        let Ok(state) = self.load(leader) else {
            return false;
        };
        if record.epoch != epoch
            || record.state != LogState::Open
            || !member
            || state.sealed_to >= epoch
            || first_seq != 1
        {
            return false;
        }
        // A new fragment has no durable records before its first append.
        // Starting above sequence 1 would let its seal response certify an
        // epoch whose missing prefix cannot be gathered during recovery.
        // Old-fragment entries are garbage the record no longer references.
        // A damaged old batch has no readable epoch. If cleanup fails, its
        // range can poison the new fragment's completeness evidence. Refuse
        // adoption until cleanup succeeds; persist also syncs these deletions.
        if let Err(error) = self.remove_entries_below(leader, u64::MAX) {
            warn!(leader, epoch, %error, "fragment adoption could not remove the old files");
            return false;
        }
        self.persist(
            leader,
            FollowerState {
                fragment_epoch: epoch,
                base: first_seq.saturating_sub(1),
                end: first_seq.saturating_sub(1),
                sealed_to: state.sealed_to,
            },
        )
        .is_ok()
    }

    fn remove_entries_below(&self, leader: &str, seq: u64) -> anyhow::Result<()> {
        let dir = self.dir(leader);
        let read = match self.filesystem.read_dir(&dir) {
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for item in read {
            let name = item.file_name;
            let Some(name) = name.to_str() else { continue };
            if let Some(stem) = name.strip_suffix(".entry") {
                if stem.parse::<u64>().is_ok_and(|s| s <= seq) {
                    self.filesystem.remove_file(&item.path)?;
                }
            } else if let Some(stem) = name.strip_suffix(".entries") {
                // A batch file goes only when its WHOLE range is behind the
                // watermark. A straddling batch keeps its covered entries:
                // truncation is space reclamation, not a correctness
                // boundary, so retaining them is free.
                if stem
                    .split_once('-')
                    .and_then(|(_, last)| last.parse::<u64>().ok())
                    .is_some_and(|last| last <= seq)
                {
                    self.filesystem.remove_file(&item.path)?;
                }
            } else if follower_batch_range(name, ".batch").is_some_and(|(_, last)| last <= seq) {
                self.filesystem.remove_file(&item.path)?;
            }
        }
        Ok(())
    }

    /// One frame through the batch commit: the stream and the one-shot
    /// `/peer/log/append` share a single implementation, so an answer
    /// means the same thing on both transports.
    pub async fn append(&self, req: AppendReq) -> AppendResp {
        let mut answers = self.append_batch(AppendBatch::new(req)).await;
        debug_assert_eq!(answers.len(), 1, "one frame in, one answer out");
        answers.pop().expect("append_batch answers every frame")
    }

    /// Commit a batch of consecutive frames of one fragment as ONE
    /// durability chain and answer every frame from the committed end.
    ///
    /// Each frame's answer is its own: confirmed when the committed end
    /// reaches its last sequence, refused otherwise — exactly what it
    /// would have received alone, because the contiguity rule accepts the
    /// batch's entries in the order the frames arrived and a refusal stops
    /// the batch where a lone frame would have been refused. The cost this
    /// removes is one fsync chain per frame; see `serve_log_stream`.
    pub async fn append_batch(&self, batch: AppendBatch) -> Vec<AppendResp> {
        fn refusals(count: usize, state: FollowerState) -> Vec<AppendResp> {
            (0..count)
                .map(|_| AppendResp {
                    ok: false,
                    end: state.end,
                    epoch: Some(state.fragment_epoch),
                })
                .collect()
        }
        let frames = batch.frames;
        let leader = frames[0].leader.clone();
        let epoch = frames[0].epoch;
        let total_entries: usize = frames.iter().map(|frame| frame.entries.len()).sum();
        let handled = mono_us();
        let guard = self.guard(&leader);
        let guard_started = mono_us();
        let _held = guard.lock().await;
        let guard_us = mono_us().saturating_sub(guard_started);
        let _emit = HandleTiming {
            handled,
            guard_us,
            entries: total_entries,
        };
        let mut state = match self.load(&leader) {
            Ok(state) => state,
            Err(error) => {
                warn!(leader, %error, "append could not recover the follower state");
                return refusals(frames.len(), FollowerState::default());
            }
        };
        if state.fragment_epoch != epoch {
            if total_entries == 0 {
                // An idle probe at an epoch we do not hold: adopting here
                // would fix the fragment base at zero and poison the next
                // real append, so refuse — the probe measured the guard
                // lock and nothing else.
                return refusals(frames.len(), state);
            }
            let first = frames
                .iter()
                .flat_map(|frame| frame.entries.first())
                .map(|entry| entry.seq)
                .next()
                .unwrap_or(0);
            if !self.adopt(&leader, epoch, first).await {
                // A refusal here degrades the leader to bucket acks; the
                // silent version cost the lab an unattributed 85 s window.
                warn!(
                    leader,
                    epoch,
                    held_epoch = state.fragment_epoch,
                    sealed_to = state.sealed_to,
                    "append refused: fragment adoption failed against the record"
                );
                return refusals(frames.len(), state);
            }
            // Successful adoption installed its state in the cache.
            state = match self.load(&leader) {
                Ok(state) => state,
                Err(_) => return refusals(frames.len(), state),
            };
        }
        // The shipping decision is celld_logic::log_tier::FollowerLog; drive
        // it entry by entry so the seal and contiguity refusals are exactly
        // the modeled ones.
        let mut log = log_tier::FollowerLog {
            fragment_epoch: state.fragment_epoch,
            base: state.base,
            end: state.end,
            sealed_to: state.sealed_to,
        };
        let dir = self.dir(&leader);
        if self.filesystem.create_dir_all(&dir).is_err() {
            return refusals(frames.len(), state);
        }
        // The accepted prefix of every frame in the burst persists as ONE
        // checksum-protected commit file. It carries the entries and their
        // resulting follower state, so one file fsync plus the directory
        // barrier makes the whole transition recoverable — per burst, not
        // per frame. A crash-torn direct write has no valid digest and is
        // ignored; a later state-file rewrite is not on the hot append path.
        let persist_started = mono_ms();
        let mut entry_write_us = 0_u64;
        let mut entry_fsync_us = 0_u64;
        let mut entry_directory_us = 0_u64;
        // Each frame's answer needs its own last sequence after the frames
        // have given up their entries to the commit below.
        let frame_count = frames.len();
        let lasts: Vec<Option<u64>> = frames
            .iter()
            .map(|frame| frame.entries.last().map(|entry| entry.seq))
            .collect();
        let truncate_to = frames
            .iter()
            .map(|frame| frame.truncate_to)
            .max()
            .unwrap_or(0);
        let mut accepted: Vec<Entry> = Vec::new();
        'accept: for frame in frames {
            // A frame the fragment already covers confirms from the end
            // without reapplying — the resume rule's follower half. The
            // model refuses a covered sequence as a contiguity break, and
            // alone that refusal is harmless because the frame's answer is
            // read off the end anyway; in a batch it must not stop the
            // frames behind it, which a retransmission delivers in the same
            // burst as the duplicate. Only a real gap or seal stops the
            // batch, where it would have refused the lone frame too.
            if frame
                .entries
                .last()
                .is_none_or(|entry| entry.seq <= log.end)
            {
                continue;
            }
            for entry in frame.entries {
                if !log.accept_append(epoch, entry.seq) {
                    warn!(
                        leader,
                        epoch,
                        seq = entry.seq,
                        end = log.end,
                        sealed_to = log.sealed_to,
                        "append refused: seal or contiguity"
                    );
                    break 'accept;
                }
                accepted.push(entry);
            }
        }
        let mut new_state = FollowerState {
            fragment_epoch: log.fragment_epoch,
            base: log.base,
            end: log.end,
            sealed_to: log.sealed_to,
        };
        // The truncate folds into the commit file's state. The watermark is
        // monotone per lane, so the burst's newest value is what applying
        // each frame's in turn would leave — capped below the burst's first
        // accepted sequence, because `decode_committed_batch` rejects a
        // file whose first entry is at or below its base, and a later
        // frame's watermark can cover an earlier frame's range once the
        // bucket proves it mid-burst. The rest of the truncation arrives
        // with the next round's watermark.
        let truncate_to = match accepted.first() {
            Some(first) => truncate_to.min(first.seq.saturating_sub(1)),
            None => truncate_to,
        };
        if truncate_to > 0 {
            let mut truncated = log_tier::FollowerLog {
                fragment_epoch: new_state.fragment_epoch,
                base: new_state.base,
                end: new_state.end,
                sealed_to: new_state.sealed_to,
            };
            truncated.truncate(truncate_to.min(new_state.end));
            new_state.base = truncated.base;
        }

        let mut commit_ok = true;
        if !accepted.is_empty() {
            let first = accepted
                .first()
                .expect("an accepted batch has a first entry")
                .seq;
            let last = accepted
                .last()
                .expect("an accepted batch has a last entry")
                .seq;
            let path = dir.join(format!("{first}-{last}.batch"));
            let encoded = encode_committed_batch(new_state, &accepted);
            let write_started = mono_us();
            let write = self.filesystem.write(&path, &encoded);
            entry_write_us = mono_us().saturating_sub(write_started);
            let write = write.and_then(|()| {
                let fsync_started = mono_us();
                let result = self.filesystem.sync_all(&path);
                entry_fsync_us = mono_us().saturating_sub(fsync_started);
                result
            });
            if write.is_err() {
                commit_ok = false;
            } else {
                let directory_started = mono_us();
                if let Err(error) = self.sync_leader_directory(&leader, &dir) {
                    // The complete file can survive despite a failed barrier.
                    // Recovering it is safe because its own fsync finished; if
                    // its name disappears, the failed append was never acked.
                    warn!(
                        leader,
                        epoch,
                        end = state.end,
                        %error,
                        "append refused: batch directory sync failed"
                    );
                    commit_ok = false;
                }
                entry_directory_us = mono_us().saturating_sub(directory_started);
            }
        }
        let handle_ms = mono_us().saturating_sub(_emit.handled) / 1000;
        let persist_ms = mono_ms().saturating_sub(persist_started);
        let state_started = mono_ms();
        let state_persist = if !commit_ok {
            Err(anyhow!("the follower batch did not reach its commit point"))
        } else if !accepted.is_empty() {
            self.cache_state(&leader, new_state);
            // Reclaim committed ranges only after the new base is durable.
            // The deletion is best-effort and needs no second directory sync:
            // a crash can retain covered files, which `tail` already hides.
            let _ = self.remove_entries_below(&leader, new_state.base);
            Ok(FollowerPersistTiming::default())
        } else if new_state != state {
            // A duplicate append can still advance only the bucket watermark.
            // With no new batch to carry it, retain the ordinary state chain.
            self.persist_timed(&leader, new_state)
        } else {
            Ok(FollowerPersistTiming::default())
        };
        let state_ok = state_persist.is_ok();
        let state_timing = state_persist.unwrap_or_default();
        info!(
            event = "log_append_serve",
            leader,
            frames = frame_count,
            entries = total_entries,
            guard_ms = _emit.guard_us / 1000,
            handle_ms,
            persist_ms,
            state_ms = mono_ms().saturating_sub(state_started),
            entry_write_us,
            entry_fsync_us,
            entry_directory_us,
            state_write_us = state_timing.write_us,
            state_fsync_us = state_timing.fsync_us,
            state_rename_us = state_timing.rename_us,
            state_directory_us = state_timing.directory_us,
            "follower persisted an append batch"
        );
        if !state_ok {
            return refusals(frame_count, state);
        }
        lasts
            .into_iter()
            .map(|last| {
                let last = last.unwrap_or(new_state.end);
                AppendResp {
                    ok: new_state.end >= last,
                    end: new_state.end,
                    epoch: Some(new_state.fragment_epoch),
                }
            })
            .collect()
    }

    /// Persist the seal mark BEFORE answering: once the response leaves,
    /// this follower must refuse the sealed epoch forever, including across
    /// a restart.
    pub async fn seal(&self, req: &SealReq) -> anyhow::Result<SealResp> {
        let guard = self.guard(&req.leader);
        let _held = guard.lock().await;
        let state = self.load(&req.leader)?;
        let mut log = log_tier::FollowerLog {
            fragment_epoch: state.fragment_epoch,
            base: state.base,
            end: state.end,
            sealed_to: state.sealed_to,
        };
        let end = log.seal(req.epoch);
        self.persist(
            &req.leader,
            FollowerState {
                sealed_to: log.sealed_to,
                ..state
            },
        )?;
        // `fragment_epoch` is the field that older recovery callers already
        // use as their certificate. Inspect the frozen tail before returning
        // it, so a torn current fragment fails closed even when the caller
        // ignores the newer range fields. The actual epoch travels
        // separately so a new caller can still gather the readable prefix
        // and classify the incomplete fragment conclusively.
        let tail = self.read_tail(&TailReq {
            leader: req.leader.clone(),
        })?;
        let range = tail.range;
        let retained_complete = range.fragment_epoch == state.fragment_epoch
            && range.base == state.base
            && range.end == end
            && range.complete
            && tail_covers_sealed_range(range.base, range.end, &tail.entries);
        if !retained_complete {
            warn!(
                leader = req.leader,
                fragment_epoch = state.fragment_epoch,
                base = state.base,
                end,
                "sealed follower cannot certify its incomplete retained range"
            );
        }
        Ok(SealResp {
            end,
            base: Some(state.base),
            fragment_epoch: if retained_complete {
                state.fragment_epoch
            } else {
                0
            },
            held_fragment_epoch: Some(state.fragment_epoch),
        })
    }

    /// One fragment-GC pass over every leader this node follows. A
    /// fragment is garbage when its epoch is closed: the record moved past
    /// it (reconfiguration or a reopened incarnation force-tiered or
    /// recovered it away), or the record at its epoch is Sealed (recovery
    /// certified and uploaded the tail, so this copy is redundant by
    /// write-all). The deletion runs under the per-leader guard, keeps the
    /// state file, and extends the seal mark over the closed epoch, so a
    /// straggling append at it is refused rather than resurrected.
    pub async fn gc_fragments(&self) {
        let Some(bucket) = &self.bucket else { return };
        let leaders = self.followed_sessions();
        for leader in leaders {
            // A read error retries next pass. A lease that moved to another
            // generation means the session was recovered and replaced (a
            // successor installs only after the predecessor is sealed), so
            // its fragments are garbage no new epoch will ever adopt. A
            // missing lease or one that names the session without a folded
            // log yet is not terminal: an unconditional lease delete can land
            // late, and the session may still open its log, so those stay.
            let record = match read_record_full(bucket, &leader).await {
                Err(_) => continue,
                Ok(RecordRead::Present(folded)) => Some(folded.record),
                Ok(RecordRead::Superseded) => None,
                Ok(RecordRead::Absent) => continue,
            };
            let guard = self.guard(&leader);
            let _held = guard.lock().await;
            let Ok(state) = self.load(&leader) else {
                continue;
            };
            if state.fragment_epoch == 0 {
                continue;
            }
            // A superseded session's copy is garbage only once its recovery
            // finished: the lease can name a successor without the
            // predecessor ever having been recovered (a late lease delete lets
            // the next generation install over a session that still held
            // acked rows only on its followers), and then these fragments are
            // the last copies. The seal mark is no proof: a follower is
            // sealed before recovery reads or uploads its tail.
            let closed = match &record {
                Some(record) => log_tier::fragment_closed(record, state.fragment_epoch),
                None => matches!(session_settled(bucket, &leader).await, Ok(true)),
            };
            if !closed {
                continue;
            }
            // A superseded session's directory is cleared outright: a crash
            // or a failed append cleanup can leave batch files behind a base
            // that already equals the end.
            if record.is_some()
                && state.base == state.end
                && self
                    .filesystem
                    .metadata(&self.dir(&leader).join("state.json"))
                    .is_ok_and(|metadata| metadata.is_file)
            {
                // Already empty; nothing to remove, and the state file
                // stays as the seal-mark carrier.
                let _ = self.persist(
                    &leader,
                    FollowerState {
                        sealed_to: state.sealed_to.max(state.fragment_epoch),
                        ..state
                    },
                );
                continue;
            }
            let _ = self.remove_entries_below(&leader, u64::MAX);
            if self
                .persist(
                    &leader,
                    FollowerState {
                        fragment_epoch: state.fragment_epoch,
                        base: state.end,
                        end: state.end,
                        sealed_to: state.sealed_to.max(state.fragment_epoch),
                    },
                )
                .is_ok()
            {
                info!(
                    leader,
                    epoch = state.fragment_epoch,
                    "fragment GC: closed epoch's fragments removed"
                );
            }
        }
    }

    /// Return the range and its entries while append, seal, adoption, and GC
    /// cannot change the fragment. The range and the data therefore describe
    /// one follower state rather than two observations around a concurrent write.
    pub async fn tail(&self, req: &TailReq) -> anyhow::Result<TailResp> {
        let guard = self.guard(&req.leader);
        let _held = guard.lock().await;
        self.read_tail(req)
    }

    fn read_tail(&self, req: &TailReq) -> anyhow::Result<TailResp> {
        // Entries above the persisted end are unacked debris a crash may
        // legitimately tear (the entry syncs before the state does), and
        // including or losing an unacked frame is free. A torn entry ABOVE
        // the base and AT OR BELOW the end would be an acked frame's only
        // local copy, so it is skipped LOUDLY — write-all means another
        // member still has it, and the line attributes the anomaly.
        let state = self.load(&req.leader)?;
        let base = state.base;
        let end = state.end;
        let batch_scan = self.scan_committed_batches(&req.leader)?;
        // A checksum-invalid batch above `base` is ambiguous after a restart:
        // it can be an unacknowledged interrupted write, or a committed batch
        // damaged after its acknowledgement. Treating it as complete can lose
        // data, so the recovered gap stays until retransmission covers its end.
        // Replay can use different batch boundaries and leave the torn file
        // behind. Sequence coverage, not the health of every overlapping file,
        // proves that its retained rows have replacements. An unparseable name
        // still has no bounded range that replacement coverage can discharge.
        let mut retained_files_complete =
            !batch_scan.unknown_unreadable_range && self.recovered_disk_range_complete(&req.leader);
        let mut entries: Vec<Entry> = batch_scan
            .batches
            .into_iter()
            .filter(|batch| batch.state.fragment_epoch == state.fragment_epoch)
            .flat_map(|batch| batch.entries)
            .filter(|entry| entry.seq > base)
            .collect();
        let dir = self.dir(&req.leader);
        match self.filesystem.read_dir(&dir) {
            Ok(read) => {
                for item in read {
                    let name = item.file_name;
                    let Some(name) = name.to_str() else { continue };
                    if let Some(stem) = name.strip_suffix(".entry") {
                        let Ok(sequence) = stem.parse::<u64>() else {
                            retained_files_complete = false;
                            warn!(
                                leader = req.leader,
                                path = %item.path.display(),
                                "follower entry file name does not contain a valid sequence"
                            );
                            continue;
                        };
                        match self.filesystem.read(&item.path) {
                            Ok(bytes) => match decode_entry_from(
                                &mut bytes.as_slice(),
                                RowSource::Stored("follower entry file"),
                            ) {
                                Ok(entry) => {
                                    if entry.seq != sequence {
                                        let retained = sequence > base && sequence <= end;
                                        retained_files_complete &= !retained;
                                        warn!(
                                            leader = req.leader,
                                            path = %item.path.display(),
                                            named = sequence,
                                            decoded = entry.seq,
                                            "follower entry name does not match its contents"
                                        );
                                    } else if entry.seq > base {
                                        entries.push(entry);
                                    }
                                }
                                Err(error) => {
                                    let retained = sequence > base && sequence <= end;
                                    retained_files_complete &= !retained;
                                    if retained {
                                        warn!(
                                            leader = req.leader,
                                            path = %item.path.display(),
                                            %error,
                                            "torn entry at or below the fragment end skipped in tail"
                                        );
                                    }
                                }
                            },
                            Err(error) => {
                                let retained = sequence > base && sequence <= end;
                                retained_files_complete &= !retained;
                                if retained {
                                    warn!(
                                        leader = req.leader,
                                        path = %item.path.display(),
                                        %error,
                                        "retained follower entry could not be read"
                                    );
                                }
                            }
                        }
                    } else if name.ends_with(".entries") {
                        let Some((named_first, named_last)) =
                            follower_batch_range(name, ".entries")
                                .filter(|(first, last)| first <= last)
                        else {
                            retained_files_complete = false;
                            warn!(
                                leader = req.leader,
                                path = %item.path.display(),
                                "follower batch file name does not contain a valid range"
                            );
                            continue;
                        };
                        let retained = named_first <= end && named_last > base;
                        let Ok(bytes) = self.filesystem.read(&item.path) else {
                            retained_files_complete &= !retained;
                            if retained {
                                warn!(
                                    leader = req.leader,
                                    path = %item.path.display(),
                                    "retained follower batch could not be read"
                                );
                            }
                            continue;
                        };
                        // Decode the batch until the tear, keeping every intact
                        // entry. The first undecoded sequence starts at the
                        // filename's range and follows the last decoded entry,
                        // so the retained-tear classification is exact.
                        let mut next = Some(named_first);
                        let mut buf = bytes.as_slice();
                        while !buf.is_empty() {
                            match decode_entry_from(
                                &mut buf,
                                RowSource::Stored("follower batch file"),
                            ) {
                                Ok(entry) => {
                                    next = Some(entry.seq + 1);
                                    if entry.seq > base {
                                        entries.push(entry);
                                    }
                                }
                                Err(error) => {
                                    let retained = next.is_some_and(|seq| seq > base && seq <= end);
                                    retained_files_complete &= !retained;
                                    if retained {
                                        warn!(
                                            leader = req.leader,
                                            path = %item.path.display(),
                                            %error,
                                            "torn batch at or below the fragment end skipped in tail"
                                        );
                                    }
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                retained_files_complete = false;
                if state.fragment_epoch != 0 {
                    warn!(
                        leader = req.leader,
                        %error,
                        "follower directory could not be read while building a tail"
                    );
                }
            }
            Err(error) => return Err(error.into()),
        }
        entries.sort_by_key(|entry| entry.seq);
        // Batch files can overlap: a torn batch leaves its file above the
        // persisted end, and the retransmission of its unanswered frames
        // commits again under whatever batch boundaries the socket had
        // then. One fragment sequence is one set of bytes — a leader
        // assigns each sequence once per epoch and adoption clears an old
        // epoch's files — so a repeated sequence is the same entry twice,
        // never a conflict.
        entries.dedup_by_key(|entry| entry.seq);
        let complete = retained_files_complete && tail_covers_sealed_range(base, end, &entries);
        Ok(TailResp {
            range: TailRange {
                fragment_epoch: state.fragment_epoch,
                base,
                end,
                complete,
            },
            entries,
        })
    }
}

/// Flush order of a retained bundle key, `log/<session>/bundle/e<epoch>-<seq>.ltxb`,
/// as the numeric (epoch, seq) pair: the shipper's sequence counter is
/// monotonic for the session and the epoch only rises, so this is the order
/// the rows were captured in. A key sort is not: `e10-` sorts before `e9-`.
/// A key that does not parse sorts last, after every bundle the shipper
/// named, so a foreign object under the prefix cannot move a real bundle.
fn bundle_flush_order(key: &str) -> (u64, u64, String) {
    let parsed = key
        .rsplit('/')
        .next()
        .and_then(|name| name.strip_prefix('e'))
        .and_then(|name| name.strip_suffix(".ltxb"))
        .and_then(|name| name.split_once('-'))
        .and_then(|(epoch, seq)| Some((epoch.parse::<u64>().ok()?, seq.parse::<u64>().ok()?)));
    match parsed {
        Some((epoch, seq)) => (epoch, seq, String::new()),
        None => (u64::MAX, u64::MAX, key.to_string()),
    }
}

/// Split the listed bundles, `(key, size)`, into the gather windows of a
/// recovery: consecutive bundles in flush order whose sizes sum to at most
/// `budget`. A bundle larger than the budget is a window of its own, so the
/// fold always advances, and an empty listing is one empty window, so the
/// follower tails still fold. The listing's size is the bound on the rows a
/// window's bundles can carry, so the plan needs no read.
fn gather_windows(mut bundles: Vec<(String, u64)>, budget: u64) -> Vec<Vec<String>> {
    bundles.sort_by_cached_key(|(key, _)| bundle_flush_order(key));
    let mut windows: Vec<Vec<String>> = vec![Vec::new()];
    let mut held = 0_u64;
    for (key, size) in bundles {
        let open = windows.last_mut().expect("a gather window is always open");
        if !open.is_empty() && held.saturating_add(size) > budget {
            windows.push(vec![key]);
            held = size;
        } else {
            open.push(key);
            held = held.saturating_add(size);
        }
    }
    windows
}

fn tail_covers_sealed_range(base: u64, end: u64, entries: &[Entry]) -> bool {
    if base > end {
        return false;
    }
    // `(base, end]` is empty here. `tail` can still expose an entry above
    // `end` because an entry-file sync precedes the state commit, but that
    // unacknowledged debris says nothing about this retained range.
    if base == end {
        return true;
    }
    let mut covered = base;
    for entry in entries {
        if entry.seq <= covered {
            continue;
        }
        if covered.checked_add(1) != Some(entry.seq) {
            return false;
        }
        covered = entry.seq;
        if covered == end {
            return true;
        }
    }
    covered == end
}

/// The signed production implementation. It preserves the previous request
/// construction, authentication, response validation, and timeout behavior.
struct SignedPeerTransport {
    http: reqwest::Client,
    auth: Arc<PeerAuth>,
}

impl SignedPeerTransport {
    fn new(auth: Arc<PeerAuth>) -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                // A dead address must not cost a whole request timeout.
                .connect_timeout(std::time::Duration::from_secs(5))
                .tcp_nodelay(true)
                .build()
                .expect("build log peer client"),
            auth,
        }
    }
}

impl LogTransport for SignedPeerTransport {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            let mut builder = self.http.post(format!("http://{addr}{path}"));
            if let Some(deadline) = deadline {
                builder = builder.timeout(deadline);
            }
            let request = self.auth.sign(builder, "POST", path, &body, node)?;
            let response = request.body(body).send().await?;
            // Status before response-auth: an older peer can answer an
            // unsigned route error, and callers need that status to classify
            // a protocol-incapable member separately from transport failure.
            if !response.status().is_success() {
                let status = response.status();
                return Err(anyhow::Error::new(PeerHttpError {
                    status,
                    peer: is_peer_reply(response.headers()),
                })
                .context(format!("peer {node} answered {status}")));
            }
            crate::peer_auth::validate_response(response.headers())?;
            Ok(response.bytes().await?)
        })
    }

    fn open_stream<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<LogStreamIo>> + Send + 'a>>
    {
        Box::pin(async move {
            // A dedicated client: the shared one carries a 10 s whole-request
            // timeout that would sever a healthy long-lived stream. The
            // handshake is authenticated both ways — the request by the
            // peer HMAC, the 101 by the response validation — and the
            // upgraded byte channel inherits that establishment, which is
            // the same trust shape as every other authenticated connection.
            let client = reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .tcp_nodelay(true)
                .build()?;
            let builder = client
                .post(format!("http://{addr}{path}"))
                .header(hyper::header::CONNECTION, "upgrade")
                .header(hyper::header::UPGRADE, "celld-log-stream");
            let request = self.auth.sign(builder, "POST", path, &[], node)?;
            let response = request.send().await?;
            if response.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS {
                let status = response.status();
                return Err(anyhow::Error::new(PeerHttpError {
                    status,
                    peer: is_peer_reply(response.headers()),
                })
                .context(format!("peer {node} refused the stream: {status}")));
            }
            crate::peer_auth::validate_response(response.headers())?;
            Ok(Box::new(response.upgrade().await?) as LogStreamIo)
        })
    }
}

/// Whether a reply came from a celld process, whatever version it speaks.
fn is_peer_reply(headers: &reqwest::header::HeaderMap) -> bool {
    headers.contains_key(crate::peer_auth::RESPONSE_VERSION_HEADER)
}

/// A peer answered with an HTTP error status: typed so callers can tell
/// "the route is not there" from transport silence.
#[derive(Debug)]
struct PeerHttpError {
    status: reqwest::StatusCode,
    /// The reply carried the peer protocol's version header, at any value: a
    /// celld process answered, possibly of another version and possibly not
    /// the member asked for. Nothing in a refusal proves which.
    peer: bool,
}

impl std::fmt::Display for PeerHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "peer answered {}", self.status)
    }
}

impl std::error::Error for PeerHttpError {}

/// Which live peers recruitment takes, and how many it passed over by reason.
/// Returns the members, the removed counts, and the number of live peers.
fn select_members(
    health: &celld_logic::log_evict::FollowerHealth,
    self_node: &str,
    peers: Vec<celld_logic::CapacityPeer>,
    now: u64,
    mono: u64,
    lease_ttl_ms: u64,
) -> (Vec<Member>, Removed, usize) {
    let mut removed = Removed::default();
    let mut members: Vec<Member> = Vec::new();
    let mut live_peers = 0;
    for peer in peers
        .into_iter()
        .filter(|peer| peer.node != self_node && peer.expires_ms > now)
    {
        live_peers += 1;
        // A peer that is draining is giving its work away and stops serving
        // soon, and a peer whose connection just failed is most likely
        // restarting with its old lease still live: recruiting either opens
        // an ensemble that fails its first append. A failed peer is
        // recruitable again once its lease belongs to a new process, or when
        // its sit-out has passed.
        if peer.draining {
            removed.draining += 1;
        } else if health.failed_recently(&peer.node, &peer.generation, now) {
            removed.sitting_out += 1;
        } else if health.quarantined(&peer.node, mono) {
            // Only a follower that cannot serve appends at all sits out a
            // term. A gray one is recruitable again at once, because the
            // latency rule can judge it again and the swap rate cap is what
            // bounds flapping.
            removed.quarantined += 1;
        } else if members.len() < RECRUIT_FOLLOWERS {
            // Replication factor and the in-sync floor are separate numbers:
            // recruit to the target, serve on one.
            members.push(Member {
                node: peer.node,
                addr: peer.addr,
                generation: peer.generation,
                lease_expires_ms: peer.expires_ms,
                lease_ttl_ms,
            });
        }
    }
    (members, removed, live_peers)
}

/// Is a selected member still the same live process, and not draining? Read
/// from a fresh capacity listing, which is a store read and so happens outside
/// the transition guard.
fn member_still_published_eligible(
    member: &Member,
    fresh: &[celld_logic::CapacityPeer],
    now: u64,
) -> bool {
    fresh.iter().any(|peer| {
        peer.node == member.node
            && peer.generation == member.generation
            && !peer.draining
            && peer.expires_ms > now
    })
}

/// Does the local ledger still allow this member: its process has not failed
/// an append that is still sitting out, and it is not quarantined? Local state
/// only, so it can run under the transition guard.
fn member_locally_eligible(
    health: &celld_logic::log_evict::FollowerHealth,
    member: &Member,
    now: u64,
    mono: u64,
) -> bool {
    !health.failed_recently(&member.node, &member.generation, now)
        && !health.quarantined(&member.node, mono)
}

/// The boot ladder's wait between recovery attempts. A refusal because the
/// predecessor's lease is live waits out what is left of that lease once,
/// without counting against the attempt limit. A second such refusal means the
/// predecessor keeps renewing, and from then on, like every other failure, the
/// ladder waits a full lease term times the attempt, so a live predecessor
/// still gets the whole old ladder.
pub struct RecoveryLadder {
    ttl_backoff: std::time::Duration,
    attempts: u32,
    live_seen: bool,
}

impl RecoveryLadder {
    const MAX_ATTEMPTS: u32 = 4;

    /// The lease terms from the first attempt to the start of the last: the
    /// waits between attempts are one, two, three... terms.
    const fn final_attempt_terms() -> u64 {
        (Self::MAX_ATTEMPTS as u64) * (Self::MAX_ATTEMPTS as u64 - 1) / 2
    }

    /// Whether the attempt about to run is the last one: a failure of it ends
    /// the ladder.
    pub fn is_final_attempt(&self) -> bool {
        self.attempts + 1 >= Self::MAX_ATTEMPTS
    }

    pub fn new(ttl_backoff: std::time::Duration) -> Self {
        Self {
            ttl_backoff,
            attempts: 0,
            live_seen: false,
        }
    }

    /// The wait before the next attempt after `error`, or `None` when the
    /// attempts are used up.
    pub fn next(&mut self, error: &anyhow::Error) -> Option<std::time::Duration> {
        if let Some(live) = error.downcast_ref::<LeaseLive>() {
            if !self.live_seen {
                self.live_seen = true;
                return Some(
                    (std::time::Duration::from_millis(live.remaining_ms)
                        + std::time::Duration::from_millis(250))
                    .min(self.ttl_backoff),
                );
            }
        }
        self.attempts += 1;
        (self.attempts < Self::MAX_ATTEMPTS).then(|| self.ttl_backoff.saturating_mul(self.attempts))
    }
}

/// How many live peers recruitment passed over, by reason.
#[derive(Clone, Copy, Default)]
struct Removed {
    draining: usize,
    sitting_out: usize,
    quarantined: usize,
}

/// Record a failed append, or a failed probe, against the member's process:
/// when the connection failed outright the peer is restarting or gone, and the
/// process that failed sits out until its lease lapses, or one lease lifetime
/// from now if that is later (a lease it renews). A timeout is not this: a
/// slow member stays on the gray path and recruitable at once. Returns whether
/// the member was sat out.
fn note_failed_append(
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    member: &Member,
    error: &anyhow::Error,
) -> bool {
    if !is_connection_failure(error) {
        return false;
    }
    let now = crate::ownership_store::now_ms();
    let newly = health.lock().unwrap().append_failed(
        &member.node,
        &member.generation,
        now,
        member
            .lease_expires_ms
            .max(now.saturating_add(member.lease_ttl_ms)),
    );
    // Once per sit-out: every unanswered frame of a stream and every repeated
    // probe reports the same failure.
    if newly {
        warn!(
            member = member.node,
            generation = member.generation,
            %error,
            "follower append failed; sitting out of recruitment while its lease lasts"
        );
    } else {
        tracing::debug!(
            member = member.node,
            generation = member.generation,
            %error,
            "follower append failed again; still sitting out"
        );
    }
    true
}

/// A peer connection that failed outright, as opposed to one that was slow.
#[derive(Debug)]
struct ConnectionLost(&'static str);

impl std::fmt::Display for ConnectionLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for ConnectionLost {}

/// Did this transport error come from the connection failing outright
/// (refused, reset, dial failed, closed before a response)? That is what a
/// restarting peer produces. A timeout is not: it is what a slow but live
/// follower produces, and the latency rule judges that one.
fn is_connection_failure(error: &anyhow::Error) -> bool {
    if error.downcast_ref::<ConnectionLost>().is_some() {
        return true;
    }
    for cause in error.chain() {
        if let Some(reqwest_error) = cause.downcast_ref::<reqwest::Error>() {
            if reqwest_error.is_timeout() {
                return false;
            }
            if reqwest_error.is_connect() {
                return true;
            }
        }
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            if matches!(
                io.kind(),
                std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::UnexpectedEof
            ) {
                return true;
            }
        }
    }
    false
}

/// Recovery refused to fence a session whose lease is still live. A caller
/// that retries may wait exactly `remaining_ms`.
#[derive(Debug)]
pub struct LeaseLive {
    pub dead: String,
    pub remaining_ms: u64,
}

impl std::fmt::Display for LeaseLive {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "refusing to fence {}: its lease is live again (expires in {}ms)",
            self.dead, self.remaining_ms
        )
    }
}

impl std::error::Error for LeaseLive {}

// ── The leader side ─────────────────────────────────────────────────────────

#[derive(Clone)]
#[doc(hidden)]
pub struct Member {
    pub node: String,
    pub addr: String,
    /// The process generation whose lease named this member when it was
    /// recruited. A failure of this lane is a failure of that process only.
    pub generation: String,
    /// That lease's expiry, wall clock, and the lease lifetime.
    pub lease_expires_ms: u64,
    pub lease_ttl_ms: u64,
}

/// One round's work for one member lane: the shared request and the slot
/// its answer lands in.
#[doc(hidden)]
pub struct LaneJob {
    pub req: Arc<AppendReq>,
    /// Submission time, for the lane-wait split in the rtt event.
    pub enqueued: u64,
    /// The request's entry bytes, released from the stream window when the
    /// member answers.
    pub bytes: u64,
    pub resp: tokio::sync::oneshot::Sender<Option<(String, u64)>>,
}

/// One outstanding round, counted from submission until its completion is
/// applied or discarded. The completion owns this guard after the network
/// future resolves, so cancellation releases every reservation exactly once.
/// Follower-side handler timing carrier for the serve event.
struct HandleTiming {
    handled: u64,
    guard_us: u64,
    #[allow(dead_code)]
    entries: usize,
}

struct OutstandingRound(Arc<std::sync::atomic::AtomicU64>);

impl Drop for OutstandingRound {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The fleet shipper for ONE ensemble at one epoch: assigns sequence
/// numbers, POSTs pipelined batches to every member, and reports all-acked.
/// Each member's ordered lane keeps its fragment contiguous. Membership and
/// epoch are immutable, so an ensemble change builds and swaps a new shipper.
/// The stream window (the stream-window design): per-member
/// append accounting and the fleet watermark. Each ordered lane keeps the
/// contiguous acked end its follower reports, the watermark is the minimum
/// across members, and admission is bounded per lane by appends and bytes,
/// so a slow member becomes bounded backpressure instead of unbounded
/// queueing. `CELLD_LOG_WINDOW=0` (the default) disables the stream and
/// the ship loop keeps today's round bound.
#[doc(hidden)]
pub struct StreamWindow {
    /// Appends one lane may hold in flight.
    window: u64,
    /// Request bytes one lane may hold in flight.
    byte_cap: u64,
    lanes: Vec<StreamLane>,
    /// The fleet watermark: the minimum contiguous acked end across
    /// members. Monotone by `fetch_max`; a concurrent stale minimum can
    /// only be conservative, never ahead.
    watermark: std::sync::atomic::AtomicU64,
}

struct StreamLane {
    inflight: std::sync::atomic::AtomicU64,
    bytes: std::sync::atomic::AtomicU64,
    /// This member's contiguous acked end. Monotone because the lane is
    /// one ordered worker and `append_confirms` only accepts an end that
    /// covers the batch at the leader's fragment epoch.
    acked: std::sync::atomic::AtomicU64,
}

impl StreamWindow {
    #[doc(hidden)]
    pub fn new(window: u64, byte_cap: u64, members: usize) -> Self {
        Self {
            window,
            byte_cap,
            lanes: (0..members)
                .map(|_| StreamLane {
                    inflight: std::sync::atomic::AtomicU64::new(0),
                    bytes: std::sync::atomic::AtomicU64::new(0),
                    acked: std::sync::atomic::AtomicU64::new(0),
                })
                .collect(),
            watermark: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// True while every lane has room for one more append. The slowest
    /// member closes the window; its lane refilling is what reopens it.
    #[doc(hidden)]
    pub fn admit(&self) -> bool {
        self.lanes.iter().all(|lane| {
            lane.inflight.load(Ordering::SeqCst) < self.window
                && lane.bytes.load(Ordering::SeqCst) < self.byte_cap
        })
    }

    #[doc(hidden)]
    pub fn submitted(&self, lane: usize, bytes: u64) {
        self.lanes[lane].inflight.fetch_add(1, Ordering::SeqCst);
        self.lanes[lane].bytes.fetch_add(bytes, Ordering::SeqCst);
    }

    #[doc(hidden)]
    pub fn answered(&self, lane: usize, bytes: u64) {
        self.lanes[lane].inflight.fetch_sub(1, Ordering::SeqCst);
        self.lanes[lane].bytes.fetch_sub(bytes, Ordering::SeqCst);
    }

    /// A confirmed append: advance the lane's acked end to what its
    /// follower reported and recompute the watermark. Returns the new
    /// watermark when it moved. A refusal or failure never reaches here,
    /// so a lagging or refusing member pins the watermark in place.
    #[doc(hidden)]
    pub fn confirmed(&self, lane: usize, end: u64) -> Option<u64> {
        self.lanes[lane].acked.fetch_max(end, Ordering::SeqCst);
        let minimum = self
            .lanes
            .iter()
            .map(|lane| lane.acked.load(Ordering::SeqCst))
            .min()
            .unwrap_or(0);
        let prior = self.watermark.fetch_max(minimum, Ordering::SeqCst);
        (minimum > prior).then_some(minimum)
    }
}

/// How the close looks at the per-cell layout before it decides to seal. A
/// process without a session looks once, with no wait: the close is what it has
/// always been. A session also writes its chunks, which releases the first
/// per-cell objects of granted cells, and looks again for a bounded time that
/// stays well inside the budget of a stop.
/// Run `step` for at most what is left until `deadline` (monotonic milliseconds).
/// `None` when nothing is left or the step does not finish in time.
async fn within<T>(deadline: u64, step: impl std::future::Future<Output = T>) -> Option<T> {
    let left = deadline.saturating_sub(mono_ms());
    if left == 0 {
        return None;
    }
    crate::asyncrt::timeout(std::time::Duration::from_millis(left), step)
        .await
        .ok()
}

struct CloseLooks {
    attempts: u32,
    budget_ms: u64,
}

fn close_looks(session: bool) -> CloseLooks {
    if session {
        CloseLooks {
            attempts: 20,
            budget_ms: 10_000,
        }
    } else {
        CloseLooks {
            attempts: 1,
            budget_ms: 0,
        }
    }
}

#[cfg(test)]
mod close_looks_tests {
    use super::{close_looks, mono_ms, within};

    #[test]
    fn a_close_without_a_session_looks_once_and_waits_for_nothing() {
        let looks = close_looks(false);
        assert_eq!((looks.attempts, looks.budget_ms), (1, 0));
    }

    /// A step that never finishes is cut at the deadline, and a step that is
    /// asked after it is not started: the loop of the close cannot outlive its
    /// budget by waiting on a slow store.
    #[tokio::test]
    async fn a_slow_step_of_the_close_is_cut_at_the_deadline() {
        crate::asyncrt::install_test_host_runtime();
        let began = mono_ms();
        let deadline = began + 300;
        let slow = within(
            deadline,
            crate::asyncrt::sleep(std::time::Duration::from_secs(60)),
        );
        assert!(slow.await.is_none());
        assert!(
            mono_ms() - began < 2_000,
            "returned within the budget and a margin"
        );
        assert!(
            within(deadline, async { 1 }).await.is_none(),
            "nothing is left"
        );
        assert_eq!(within(mono_ms() + 10_000, async { 1 }).await, Some(1));
    }

    #[test]
    fn a_close_with_a_session_is_bounded_well_inside_a_stop() {
        let looks = close_looks(true);
        assert!(looks.attempts > 1);
        assert!(looks.budget_ms <= 15_000, "{}", looks.budget_ms);
    }
}

/// How long an ensemble must have been active before a grant relies on it.
const PROVING_SETTLE_MS: u64 = 1_500;

/// The fleet shipper for ONE ensemble at one epoch: assigns sequence
/// numbers, POSTs one in-flight batch to every member, and reports
/// all-acked. One batch at a time is what keeps each follower's fragment
/// contiguous. Membership and epoch are immutable — an ensemble change
/// builds a new shipper and the manager swaps it.
pub struct FleetShipper {
    node: String,
    transport: Arc<dyn LogTransport>,
    live_log: Arc<LiveLogTransitions>,
    record: log_tier::LogRecord,
    /// True only after the authoritative record applies `may_have_fleet_acks`
    /// for this epoch. The first eligible batch publishes the marker before
    /// its acknowledgements are credited; a failed publication permanently
    /// degrades the shipper. Recovery uses the marker to distinguish an epoch
    /// without fleet credits from an all-amnesiac ensemble with possible acks.
    activated: Arc<std::sync::atomic::AtomicBool>,
    epoch: u64,
    members: Vec<Member>,
    /// One ordered lane per member: a single worker serves that member's
    /// rounds strictly in submission order, so pipelining across rounds
    /// can never reorder appends at a follower — contiguity holds by
    /// construction and the follower needs no reorder state.
    lanes: Vec<tokio::sync::mpsc::UnboundedSender<LaneJob>>,
    /// Rounds the ship loop may keep in flight at once.
    pipeline: usize,
    seq: std::sync::atomic::AtomicU64,
    /// A failed member degrades the shipper permanently: fleet proofs stop
    /// and every ack rides the bucket, which is always safe, until the
    /// maintenance loop CASes a fresh ensemble.
    degraded: Arc<std::sync::atomic::AtomicBool>,
    /// Batches between capture and credit, one count per round. The
    /// reconfigure barrier cannot see such a batch in the shipped/tiered
    /// counters — its frames credit only after the round completes — so
    /// `maintain` must refuse to step epochs while any is out, or a frame
    /// covered only by the old ensemble could ack under a record that no
    /// longer names its holders.
    outstanding: Arc<std::sync::atomic::AtomicU64>,
    /// The gray-follower ledger lives with the member lanes now: append
    /// timings feed it from each lane worker, and it outlives this shipper
    /// so quarantine survives the swap.
    policy: Arc<celld_logic::log_evict::EvictionPolicy>,
    /// The stream window, when `CELLD_LOG_WINDOW` enables it. `None` keeps
    /// the round-bounded ship loop unchanged.
    stream: Option<Arc<StreamWindow>>,
    /// When this shipper was installed, in monotonic milliseconds.
    installed_ms: u64,
}

impl crate::ltx_repl::Shipper for FleetShipper {
    fn members(&self) -> Vec<(String, String)> {
        self.members
            .iter()
            .map(|member| (member.node.clone(), member.generation.clone()))
            .collect()
    }

    fn ship(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        self.ship_batch(batch, covered_seq)
    }

    fn active(&self) -> bool {
        self.is_active()
    }

    fn epoch(&self) -> u64 {
        self.epoch
    }

    fn pipeline(&self) -> usize {
        self.pipeline
    }

    fn admit(&self) -> bool {
        self.stream.as_ref().is_none_or(|stream| stream.admit())
    }
}

impl FleetShipper {
    fn degrade(&self, why: &str) {
        degrade_shared(&self.degraded, self.epoch, why);
    }

    async fn post_append(&self, member: &Member, req: &AppendReq) -> AppendSend {
        post_append_to(&self.transport, &self.policy, member, req).await
    }

    fn is_active(&self) -> bool {
        !self.degraded.load(Ordering::SeqCst)
    }
}

/// One member's answer to one append POST, classified for the health
/// ledger: a parsed response, a protocol-level incapability (route
/// missing or body unparseable — quarantine), or a transient transport
/// failure (retry).
enum AppendSend {
    Answered(AppendResp),
    Incapable(anyhow::Error),
    Failed(#[allow(dead_code)] anyhow::Error),
}

/// Whether one member's answer confirms this append. Direct acceptance
/// confirms; a refusal still confirms when the follower echoes the same
/// fragment epoch and its contiguous end covers the batch — the entries are
/// durable there, which is all write-all needs, and it is exactly the shape
/// a hedged retransmission produces when the original landed first. The
/// epoch echo is what makes the refusal reading sound: a follower on
/// another fragment reports an end that says nothing about these sequences.
#[doc(hidden)]
pub fn append_confirms(req_epoch: u64, last: u64, resp: &AppendResp) -> bool {
    resp.ok || (resp.epoch == Some(req_epoch) && resp.end >= last)
}

/// Whether one ATTEMPT confirms this append. Only a well-formed answer can:
/// a transport failure and a protocol-level incapability report on the
/// attempt, not on what the follower holds.
fn send_confirms(req_epoch: u64, last: u64, send: &AppendSend) -> bool {
    matches!(send, AppendSend::Answered(resp) if append_confirms(req_epoch, last, resp))
}

fn degrade_shared(degraded: &std::sync::atomic::AtomicBool, epoch: u64, why: &str) {
    if !degraded.swap(true, Ordering::SeqCst) {
        warn!(epoch, why, "log ensemble degraded; acks ride the bucket");
    }
}

/// The append POST: a binary body (the entries dominate it), a JSON
/// response. Bounded by the eviction backstop, not the generic client
/// timeout: an append slower than the backstop triggers the evict
/// regardless, and a gray follower must not pin the in-flight batch
/// (and with it the reconfigure barrier) for ten seconds.
async fn post_append_to(
    transport: &Arc<dyn LogTransport>,
    policy: &celld_logic::log_evict::EvictionPolicy,
    member: &Member,
    req: &AppendReq,
) -> AppendSend {
    let deadline = std::time::Duration::from_millis(policy.backstop_ms + 100);
    let encode_started = mono_us();
    let body = encode_append(req);
    let encode_us = mono_us().saturating_sub(encode_started);
    let body_len = body.len();
    let bytes = match transport
        .post(
            &member.node,
            &member.addr,
            "/peer/log/append",
            body,
            Some(deadline),
        )
        .await
    {
        Ok(bytes) => bytes,
        // A missing or unimplemented route is a binary that does not
        // speak the log tier — the mixed-version seam. Everything
        // else (timeouts, resets, 5xx) stays a transient failure.
        Err(error) => {
            let incapable = error
                .downcast_ref::<PeerHttpError>()
                .is_some_and(|http| matches!(http.status.as_u16(), 404 | 405 | 501));
            return if incapable {
                AppendSend::Incapable(error)
            } else {
                AppendSend::Failed(error)
            };
        }
    };
    tracing::debug!(
        target: "timing",
        event = "log_append_encode",
        encode_us,
        body_len,
        "append body encoded"
    );
    match serde_json::from_slice(&bytes) {
        Ok(resp) => AppendSend::Answered(resp),
        // A 200 whose body is not an AppendResp is no celld follower.
        Err(error) => AppendSend::Incapable(error.into()),
    }
}

/// How the lane arms its hedge deadline. `Fixed` is the lab override
/// (`CELLD_LOG_HEDGE_MS`; 0 disables hedging); `Adaptive` derives the
/// deadline from the follower-health ledger per arming, so the deadline
/// tracks the fleet's measured honest tail instead of a constant that a
/// loaded fleet's tail can cross (the log-hedge-deadline design).
#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum HedgeMode {
    Fixed(u64),
    Adaptive,
}

fn resolve_hedge_ms(
    tuning: &LaneTuning,
    policy: &celld_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
) -> u64 {
    match tuning.hedge {
        HedgeMode::Fixed(ms) => ms,
        HedgeMode::Adaptive => health.lock().unwrap().hedge_deadline_ms(policy, mono_ms()),
    }
}

/// The per-lane knobs that ride beside the transport handles: the hedge
/// deadline, this lane's slot in the stream window when the window is on,
/// and whether the lane speaks the ordered stream transport.
#[doc(hidden)]
pub struct LaneTuning {
    pub hedge: HedgeMode,
    pub stream: Option<(Arc<StreamWindow>, usize)>,
    pub stream_transport: bool,
}

/// Resolve one append's answer: the health sample, the rtt event, the
/// confirmation reading, the window accounting, and the caller's oneshot.
/// Shared by the serial lane, the stream lane, and the stream lane's
/// hedge and fallback paths, so every transport reads an answer the same
/// way.
#[allow(clippy::too_many_arguments)]
fn resolve_append(
    member: &Member,
    policy: &celld_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    tuning: &LaneTuning,
    job: LaneJob,
    started: u64,
    write_ms: u64,
    resp: AppendSend,
) {
    let done = mono_ms();
    health.lock().unwrap().append_completed(
        &member.node,
        &member.generation,
        done,
        done.saturating_sub(started),
    );
    info!(
        event = "log_append_rtt",
        member = member.node,
        entries = job.req.entries.len(),
        lane_wait_ms = started.saturating_sub(job.enqueued),
        rtt_ms = done.saturating_sub(started),
        write_ms,
        "append round trip completed"
    );
    let last = job.req.entries.last().map_or(0, |entry| entry.seq);
    let outcome = match resp {
        AppendSend::Answered(resp) if append_confirms(job.req.epoch, last, &resp) => {
            Some((member.node.clone(), resp.end))
        }
        AppendSend::Incapable(error) => {
            // Fast rejections read as healthy latency samples, so
            // the gray verdicts never fire on this member and the
            // rebuild re-picks it forever (#95): quarantine it
            // here and the next rebuild recruits around it.
            warn!(
                member = member.node,
                %error,
                "follower cannot serve log appends; quarantined from recruitment"
            );
            health
                .lock()
                .unwrap()
                .append_incapable(policy, &member.node, done);
            None
        }
        AppendSend::Failed(error) => {
            note_failed_append(health, member, &error);
            None
        }
        AppendSend::Answered(_) => None,
    };
    // The window accounting settles BEFORE the round future can
    // resolve: by the time the ship loop sees a completed round, every
    // one of its lane slots is already released.
    if let Some((window, index)) = &tuning.stream {
        window.answered(*index, job.bytes);
        if let Some((_, end)) = &outcome {
            if let Some(watermark) = window.confirmed(*index, *end) {
                info!(
                    event = "log_watermark_advance",
                    watermark,
                    member = member.node,
                    "fleet watermark advanced"
                );
            }
        }
    }
    let _ = job.resp.send(outcome);
}

/// One job through the one-shot HTTP path, hedged: the serial lane's whole
/// step, also the stream lane's fallback for an old follower.
async fn http_append_job(
    member: &Member,
    transport: &Arc<dyn LogTransport>,
    policy: &celld_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    tuning: &LaneTuning,
    job: LaneJob,
) {
    let started = mono_ms();
    health
        .lock()
        .unwrap()
        .append_started(&member.node, &member.generation, started);
    let last = job.req.entries.last().map_or(0, |entry| entry.seq);
    // The hedge: appends are idempotent per sequence — a duplicate of a
    // persisted range refuses with an end that covers it, which
    // `append_confirms` reads as the ack — so a round trip stuck in a
    // platform tail is raced by a second copy. This is what keeps one
    // slow append from stalling its round and every round behind it
    // (#140).
    //
    // The race is for the first CONFIRMING answer, never for the first
    // answer: a duplicate may only ever turn a non-confirmation into a
    // confirmation, so in every other case the round's verdict and the
    // health-ledger classification are the ORIGINAL attempt's, exactly
    // as if no duplicate had been sent. Returning whichever attempt
    // merely resolved first instead lets a hedge that fails fast cancel
    // a healthy original — failing a round the original was about to
    // confirm, degrading the whole shipper onto bucket acks for a tail
    // it had already absorbed, and quarantining a live member for
    // `quarantine_ms` when the duplicate's answer is an `Incapable` one.
    // The lane therefore waits the loser out whenever the winner does
    // not confirm. That wait is bounded and small: both attempts carry
    // the same eviction-backstop deadline, so the lane holds a job for
    // at most `hedge_ms` longer than the un-hedged path did.
    let hedge_ms = resolve_hedge_ms(tuning, policy, health);
    let resp = if hedge_ms == 0 {
        post_append_to(transport, policy, member, &job.req).await
    } else {
        let mut original = std::pin::pin!(post_append_to(transport, policy, member, &job.req));
        let inside_deadline = crate::asyncrt::select_biased! {
            "the original response wins a tie with the hedge deadline so no duplicate is sent";
            resp = &mut original => Some(resp),
            _ = crate::asyncrt::sleep(std::time::Duration::from_millis(hedge_ms)) => None,
        };
        match inside_deadline {
            // Answered before the deadline: no duplicate is sent, and
            // the answer stands whether or not it confirms.
            Some(resp) => resp,
            None => {
                info!(
                    event = "log_append_hedge",
                    member = member.node,
                    entries = job.req.entries.len(),
                    hedge_ms,
                    "append hedged after the deadline"
                );
                let mut hedged =
                    std::pin::pin!(post_append_to(transport, policy, member, &job.req));
                let (winner, winner_is_original) = crate::asyncrt::select_biased! {
                    "the original attempt wins simultaneous replies so it retains the verdict";
                    resp = &mut original => (resp, true),
                    resp = &mut hedged => (resp, false),
                };
                if send_confirms(job.req.epoch, last, &winner) {
                    winner
                } else if winner_is_original {
                    // Give the duplicate the rest of its deadline, and
                    // take it only to upgrade a non-confirmation.
                    let late = hedged.await;
                    if send_confirms(job.req.epoch, last, &late) {
                        late
                    } else {
                        winner
                    }
                } else {
                    // The duplicate answered first and did not confirm:
                    // whatever it said, the original owns the verdict.
                    original.await
                }
            }
        }
    };
    resolve_append(member, policy, health, tuning, job, started, 0, resp);
}

/// One member's ordered append lane. A single worker serves the member's
/// rounds strictly in submission order, so several rounds in flight can
/// never reorder appends at this follower; the worker exits when its
/// shipper is dropped and the channel closes. With the stream transport
/// the same worker pumps one long-lived duplex instead of awaiting each
/// request round trip.
#[doc(hidden)]
pub async fn member_lane(
    member: Member,
    transport: Arc<dyn LogTransport>,
    policy: Arc<celld_logic::log_evict::EvictionPolicy>,
    health: Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    tuning: LaneTuning,
    mut jobs: tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
    stop: crate::ltx_repl::StopToken,
) {
    if tuning.stream_transport {
        stream_lane(
            &member, &transport, &policy, &health, &tuning, &mut jobs, &stop,
        )
        .await;
        return;
    }
    loop {
        let job = crate::asyncrt::select_biased! {
            "a stop signal that ties queued work prevents the lane from taking another job";
            _ = stop.stopped() => break,
            job = jobs.recv() => job,
        };
        let Some(job) = job else { break };
        let work = http_append_job(&member, &transport, &policy, &health, &tuning, job);
        tokio::pin!(work);
        crate::asyncrt::select_biased! {
            "a stop signal that ties one-shot completion ends the lane before more work";
            _ = stop.stopped() => break,
            _ = &mut work => {},
        }
    }
}

/// One frame the stream lane has written and not yet matched to a
/// response. `job` empties when the hedge answers first; the entry then
/// only holds the FIFO slot for the stream's late duplicate answer.
struct StreamInFlight {
    job: Option<LaneJob>,
    frame: Vec<u8>,
    /// When the frame was written — queue residency starts here.
    started: u64,
    /// How long the socket write itself blocked the lane worker. Nonzero
    /// values mean TCP backpressure paces the lane; ~zero means the lane
    /// waits on the follower's serve cycle, not on the wire.
    write_ms: u64,
    /// The head-stall event fired for this frame (once per frame).
    stall_reported: bool,
    /// When the frame became the pipeline head — the follower's service
    /// clock. The health ledger and the hedge run on THIS, not on the
    /// write time: with W frames queued, write-to-resolve includes up to
    /// W round trips of residency, and a ledger built for one-in-flight
    /// lanes reads that as grayness and evicts a healthy member (the
    /// 2026-08-21 stall attribution).
    head_started: Option<u64>,
    hedged: bool,
}

#[derive(Clone, Copy)]
enum StreamProgress {
    AwaitingFirstResponse,
    ReceivedResponse,
}

impl StreamProgress {
    fn after_response(self) -> Self {
        match self {
            Self::AwaitingFirstResponse => Self::ReceivedResponse,
            Self::ReceivedResponse => self,
        }
    }

    fn permits_replay(self) -> bool {
        matches!(self, Self::ReceivedResponse)
    }
}

/// The progress recovered by consuming and fully retiring one connection.
/// Replay code cannot carry progress away from a live connection.
struct RetiredStream {
    progress: StreamProgress,
}

impl RetiredStream {
    fn permits_replay(&self) -> bool {
        self.progress.permits_replay()
    }
}

/// One physical append stream, its reader, and the progress observed on that
/// stream. A new connection always starts without progress. Only a response
/// matched to a frame advances its state, so a one-shot answer cannot permit a
/// replay on a silent stream. Dropping `responses` closes the reader's sender;
/// `retire` then joins the reader before a replacement stream can start.
struct StreamConnection {
    write: tokio::io::WriteHalf<LogStreamIo>,
    responses: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
    reader: crate::asyncrt::TaskHandle<()>,
    progress: StreamProgress,
}

impl StreamConnection {
    fn new(
        write: tokio::io::WriteHalf<LogStreamIo>,
        responses: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
        reader: crate::asyncrt::TaskHandle<()>,
    ) -> Self {
        Self {
            write,
            responses,
            reader,
            progress: StreamProgress::AwaitingFirstResponse,
        }
    }

    fn record_matched_response(&mut self) {
        self.progress = self.progress.after_response();
    }

    async fn retire(self) -> RetiredStream {
        let Self {
            write,
            responses,
            reader,
            progress,
        } = self;
        drop(write);
        drop(responses);
        let _ = reader.await;
        RetiredStream { progress }
    }
}

/// Arm the service clock on the current head — the first unresolved
/// frame — and give the health ledger its start sample.
fn arm_head(
    member: &Member,
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    inflight: &mut std::collections::VecDeque<StreamInFlight>,
) {
    if let Some(head) = inflight.iter_mut().find(|entry| entry.job.is_some()) {
        if head.head_started.is_none() {
            let now = mono_ms();
            head.head_started = Some(now);
            health
                .lock()
                .unwrap()
                .append_started(&member.node, &member.generation, now);
        }
    }
}

/// The stream lane (the ordered-transport design): pump queued
/// jobs down one ordered duplex and match responses strictly FIFO, so W
/// frames ride the wire while the follower's single reader keeps apply
/// order equal to submission order. The resume rule: on a broken stream,
/// redial once and retransmit every unanswered frame in order — the
/// follower's covering-end reading turns duplicates into acks, so the
/// follower's own state decides what was persisted, never the leader's
/// sent count (BrokenStreamResumeBlind is the model tooth). A break with
/// no progress since the last dial fails every outstanding job instead,
/// which degrades the shipper exactly as a failed append does today. A
/// head frame stalled past the hedge deadline is raced by a one-shot
/// duplicate; an old follower without the route drops the lane to the
/// one-shot path for its lifetime.
async fn stream_lane(
    member: &Member,
    transport: &Arc<dyn LogTransport>,
    policy: &celld_logic::log_evict::EvictionPolicy,
    health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    tuning: &LaneTuning,
    jobs: &mut tokio::sync::mpsc::UnboundedReceiver<LaneJob>,
    stop: &crate::ltx_repl::StopToken,
) {
    let mut conn: Option<StreamConnection> = None;
    let mut inflight: std::collections::VecDeque<StreamInFlight> =
        std::collections::VecDeque::new();
    let mut hedge_rx: Option<tokio::sync::oneshot::Receiver<AppendSend>> = None;

    fn spawn_reader(
        read: tokio::io::ReadHalf<LogStreamIo>,
    ) -> (
        tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
        crate::asyncrt::TaskHandle<()>,
    ) {
        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        let reader = crate::asyncrt::spawn(async move {
            let mut read = read;
            loop {
                let frame = crate::asyncrt::select_biased! {
                    "reader cancellation wins a tie with a frame from the retired connection";
                    _ = send.closed() => return,
                    frame = read_frame(&mut read) => frame,
                };
                match frame {
                    Ok(Some(frame)) => {
                        if send.send(frame).is_err() {
                            return;
                        }
                    }
                    Ok(None) | Err(_) => return,
                }
            }
        });
        (receive, reader)
    }

    async fn dial(
        member: &Member,
        transport: &Arc<dyn LogTransport>,
    ) -> anyhow::Result<StreamConnection> {
        let io = transport
            .open_stream(&member.node, &member.addr, "/peer/log/stream")
            .await?;
        let (read, write) = tokio::io::split(io);
        let (responses, reader) = spawn_reader(read);
        Ok(StreamConnection::new(write, responses, reader))
    }

    async fn retire_connection(conn: &mut Option<StreamConnection>) {
        if let Some(conn) = conn.take() {
            let _ = conn.retire().await;
        }
    }

    /// Fail every unanswered frame; the round futures then fail and the
    /// shipper degrades through the existing path.
    ///
    /// `connection_lost` says the stream failed at the connection (the
    /// follower closed it, a write failed, a redial was refused), which sits
    /// the follower's process out of recruitment. A stop or a stalled stream's
    /// deadline is not that.
    fn fail_all(
        member: &Member,
        policy: &celld_logic::log_evict::EvictionPolicy,
        health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
        tuning: &LaneTuning,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
        connection_lost: bool,
    ) {
        for entry in inflight.drain(..) {
            if let Some(job) = entry.job {
                resolve_append(
                    member,
                    policy,
                    health,
                    tuning,
                    job,
                    entry.started,
                    entry.write_ms,
                    AppendSend::Failed(if connection_lost {
                        anyhow::Error::new(ConnectionLost("append stream closed"))
                    } else {
                        anyhow::anyhow!("append stream failed")
                    }),
                );
            }
        }
    }

    loop {
        // Disconnected: wait for work, then establish.
        if conn.is_none() {
            let job = crate::asyncrt::select_biased! {
                "a stop signal that ties queued work prevents a new stream connection";
                _ = stop.stopped() => None,
                job = jobs.recv() => job,
            };
            let Some(job) = job else { return };
            match dial(member, transport).await {
                Ok(established) => conn = Some(established),
                Err(error) => {
                    let incapable = error
                        .downcast_ref::<PeerHttpError>()
                        .is_some_and(|http| matches!(http.status.as_u16(), 404 | 405 | 501));
                    if incapable {
                        // An old follower: this lane speaks one-shot HTTP for
                        // its lifetime. The mixed fleet is safe and merely
                        // slow on this member.
                        info!(
                            member = member.node,
                            "follower has no stream route; lane falls back to one-shot appends"
                        );
                        http_append_job(member, transport, policy, health, tuning, job).await;
                        while let Some(job) = jobs.recv().await {
                            http_append_job(member, transport, policy, health, tuning, job).await;
                        }
                        return;
                    }
                    let started = mono_ms();
                    health.lock().unwrap().append_started(
                        &member.node,
                        &member.generation,
                        started,
                    );
                    resolve_append(
                        member,
                        policy,
                        health,
                        tuning,
                        job,
                        started,
                        0,
                        AppendSend::Failed(error),
                    );
                    continue;
                }
            }
            // Fall through with the job still to write.
            let write = &mut conn.as_mut().expect("just established").write;
            let frame = encode_append(&job.req);
            let started = mono_ms();
            if write_frame(write, &frame).await.is_err() {
                retire_connection(&mut conn).await;
                health
                    .lock()
                    .unwrap()
                    .append_started(&member.node, &member.generation, started);
                resolve_append(
                    member,
                    policy,
                    health,
                    tuning,
                    job,
                    started,
                    mono_ms().saturating_sub(started),
                    AppendSend::Failed(anyhow::Error::new(ConnectionLost(
                        "append stream write failed",
                    ))),
                );
                continue;
            }
            inflight.push_back(StreamInFlight {
                job: Some(job),
                frame,
                started,
                write_ms: mono_ms().saturating_sub(started),
                stall_reported: false,
                head_started: None,
                hedged: false,
            });
            arm_head(member, health, &mut inflight);
            continue;
        }

        // The hedge deadline for the head frame, when one is eligible.
        let armed_hedge_ms = if hedge_rx.is_none() {
            resolve_hedge_ms(tuning, policy, health)
        } else {
            0
        };
        let hedge_deadline = if armed_hedge_ms > 0 {
            inflight
                .iter()
                .find(|entry| entry.job.is_some())
                .filter(|entry| !entry.hedged)
                .and_then(|entry| Some(entry.head_started? + armed_hedge_ms))
        } else {
            None
        };
        // The head-stall ledger (the overload-stability design): a head
        // outstanding past half the backstop is on its way to evicting a
        // member, and this is the leader's only view of WHERE the frame
        // sat — write_ms says whether the socket write drained; a frame
        // that wrote in ~0 ms yet goes unanswered was not read.
        {
            let now = mono_ms();
            let queued = inflight.len();
            if let Some(head) = inflight.iter_mut().find(|entry| entry.job.is_some()) {
                if let Some(head_started) = head.head_started {
                    let age_ms = now.saturating_sub(head_started);
                    if !head.stall_reported && age_ms >= policy.backstop_ms / 2 {
                        head.stall_reported = true;
                        warn!(
                            event = "log_head_stall",
                            member = member.node,
                            age_ms,
                            queue_residency_ms = head_started.saturating_sub(head.started),
                            write_ms = head.write_ms,
                            entries = head.job.as_ref().map_or(0, |job| job.req.entries.len()),
                            bytes = head.frame.len(),
                            queued,
                            "stream head outstanding past half the backstop"
                        );
                    }
                }
            }
        }

        let responses = &mut conn.as_mut().expect("connected").responses;
        enum LaneEvent {
            Job(Option<LaneJob>),
            Response(Option<Vec<u8>>),
            HedgeFire,
            HedgeAnswer(AppendSend),
            Stopped,
        }
        let hedge_side = async {
            crate::asyncrt::select_biased! {
                "an armed hedge deadline wins a tie with the preceding hedge answer";
                fired = async {
                    match hedge_deadline {
                        Some(deadline) => {
                            let wait = deadline.saturating_sub(mono_ms());
                            crate::asyncrt::sleep(std::time::Duration::from_millis(wait)).await
                        }
                        None => std::future::pending().await,
                    }
                } => {
                    let () = fired;
                    LaneEvent::HedgeFire
                },
                answer = async {
                    match &mut hedge_rx {
                        Some(receiver) => match receiver.await {
                            Ok(answer) => answer,
                            Err(_) => AppendSend::Failed(anyhow::anyhow!("hedge task dropped")),
                        },
                        None => std::future::pending().await,
                    }
                } => LaneEvent::HedgeAnswer(answer),
            }
        };
        let event = crate::asyncrt::select_biased! {
            "a lane event wins a tie with hedge work so ordered stream progress runs first";
            event = async {
                crate::asyncrt::select_biased! {
                    "a stop signal that ties stream activity closes the lane first";
                    stopped = async {
                        stop.stopped().await;
                        LaneEvent::Stopped
                    } => stopped,
                    event = async {
                        crate::asyncrt::select_biased! {
                            "a queued append wins a tie with a response to preserve legacy lane order";
                            job = jobs.recv() => LaneEvent::Job(job),
                            response = responses.recv() => LaneEvent::Response(response),
                        }
                    } => event,
                }
            } => event,
            event = hedge_side => event,
        };

        match event {
            LaneEvent::Stopped => {
                fail_all(member, policy, health, tuning, &mut inflight, false);
                retire_connection(&mut conn).await;
                return;
            }
            LaneEvent::Job(None) => {
                retire_connection(&mut conn).await;
                return;
            }
            LaneEvent::Job(Some(job)) => {
                let write = &mut conn.as_mut().expect("connected").write;
                let frame = encode_append(&job.req);
                let started = mono_ms();
                let written = write_frame(write, &frame).await;
                let write_ms = mono_ms().saturating_sub(started);
                match written {
                    Ok(()) => {
                        inflight.push_back(StreamInFlight {
                            job: Some(job),
                            frame,
                            started,
                            write_ms,
                            stall_reported: false,
                            head_started: None,
                            hedged: false,
                        });
                        arm_head(member, health, &mut inflight);
                    }
                    Err(_) => {
                        inflight.push_back(StreamInFlight {
                            job: Some(job),
                            frame,
                            started,
                            write_ms,
                            stall_reported: false,
                            head_started: None,
                            hedged: false,
                        });
                        conn = reconnect(
                            conn.take().expect("connected"),
                            member,
                            transport,
                            policy,
                            health,
                            tuning,
                            &mut inflight,
                            true,
                        )
                        .await;
                    }
                }
            }
            LaneEvent::Response(Some(payload)) => {
                let Some(mut entry) = inflight.pop_front() else {
                    // A response with no frame outstanding is a protocol
                    // violation; drop the stream and let redial sort it out.
                    conn = reconnect(
                        conn.take().expect("connected"),
                        member,
                        transport,
                        policy,
                        health,
                        tuning,
                        &mut inflight,
                        false,
                    )
                    .await;
                    continue;
                };
                conn.as_mut().expect("connected").record_matched_response();
                let Some(job) = entry.job.take() else {
                    // The hedge already answered this frame; the stream's
                    // duplicate only frees the FIFO slot.
                    arm_head(member, health, &mut inflight);
                    continue;
                };
                let service_started = entry.head_started.unwrap_or(entry.started);
                match serde_json::from_slice::<AppendResp>(&payload) {
                    Ok(resp) => {
                        resolve_append(
                            member,
                            policy,
                            health,
                            tuning,
                            job,
                            service_started,
                            entry.write_ms,
                            AppendSend::Answered(resp),
                        );
                        arm_head(member, health, &mut inflight);
                    }
                    Err(error) => {
                        resolve_append(
                            member,
                            policy,
                            health,
                            tuning,
                            job,
                            service_started,
                            entry.write_ms,
                            AppendSend::Failed(error.into()),
                        );
                        conn = reconnect(
                            conn.take().expect("connected"),
                            member,
                            transport,
                            policy,
                            health,
                            tuning,
                            &mut inflight,
                            false,
                        )
                        .await;
                    }
                }
            }
            LaneEvent::Response(None) => {
                conn = reconnect(
                    conn.take().expect("connected"),
                    member,
                    transport,
                    policy,
                    health,
                    tuning,
                    &mut inflight,
                    true,
                )
                .await;
            }
            LaneEvent::HedgeFire => {
                if let Some(entry) = inflight
                    .iter_mut()
                    .find(|entry| entry.job.is_some())
                    .filter(|entry| !entry.hedged)
                {
                    entry.hedged = true;
                    info!(
                        event = "log_append_hedge",
                        member = member.node,
                        hedge_ms = armed_hedge_ms,
                        "stream head hedged after the deadline"
                    );
                    let (send, receive) = tokio::sync::oneshot::channel();
                    hedge_rx = Some(receive);
                    let transport = transport.clone();
                    let policy_owned = policy.clone();
                    let member_owned = member.clone();
                    let req = entry
                        .job
                        .as_ref()
                        .map(|job| job.req.clone())
                        .expect("checked job.is_some");
                    crate::asyncrt::spawn(async move {
                        let resp =
                            post_append_to(&transport, &policy_owned, &member_owned, &req).await;
                        let _ = send.send(resp);
                    })
                    .detach();
                }
            }
            LaneEvent::HedgeAnswer(resp) => {
                hedge_rx = None;
                let mut confirmed = None;
                if let Some(entry) = inflight
                    .iter_mut()
                    .find(|entry| entry.hedged && entry.job.is_some())
                {
                    // The one-shot duplicate may only ever turn a
                    // non-confirmation into a confirmation (the #199 race
                    // rule): a duplicate that failed fast or answered
                    // Incapable proves nothing about what the follower
                    // holds, and the stream's own answer — bounded by the
                    // reconnect deadline — owns the verdict.
                    let last = entry
                        .job
                        .as_ref()
                        .map(|job| job.req.entries.last().map_or(0, |entry| entry.seq))
                        .unwrap_or(0);
                    let epoch = entry.job.as_ref().map(|job| job.req.epoch).unwrap_or(0);
                    if send_confirms(epoch, last, &resp) {
                        if let Some(job) = entry.job.take() {
                            let service_started = entry.head_started.unwrap_or(entry.started);
                            confirmed = Some((job, service_started, entry.write_ms));
                        }
                    }
                }
                if let Some((job, service_started, write_ms)) = confirmed {
                    // A one-shot answer proves that the follower is reachable,
                    // but it is not progress on this stream connection. Retire
                    // the stalled connection now, so its complete unresolved
                    // queue shares one deadline. `reconnect` permits one ordered
                    // replay only when this stream previously returned a frame.
                    let retired = conn.take().expect("connected").retire().await;
                    resolve_append(
                        member,
                        policy,
                        health,
                        tuning,
                        job,
                        service_started,
                        write_ms,
                        resp,
                    );
                    conn = redial_after_retire(
                        retired,
                        member,
                        transport,
                        policy,
                        health,
                        tuning,
                        &mut inflight,
                        false,
                    )
                    .await;
                } else {
                    arm_head(member, health, &mut inflight);
                }
            }
        }
    }

    /// Redial once and retransmit every unanswered frame in order. The
    /// follower's reported state decides what those retransmissions mean:
    /// a persisted range refuses with a covering end, which reads as the
    /// ack. A break with no answer since the last dial fails everything
    /// instead of looping.
    #[allow(clippy::too_many_arguments)]
    async fn reconnect(
        established: StreamConnection,
        member: &Member,
        transport: &Arc<dyn LogTransport>,
        policy: &celld_logic::log_evict::EvictionPolicy,
        health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
        tuning: &LaneTuning,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
        closed: bool,
    ) -> Option<StreamConnection> {
        let retired = established.retire().await;
        redial_after_retire(
            retired, member, transport, policy, health, tuning, inflight, closed,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn redial_after_retire(
        retired: RetiredStream,
        member: &Member,
        transport: &Arc<dyn LogTransport>,
        policy: &celld_logic::log_evict::EvictionPolicy,
        health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
        tuning: &LaneTuning,
        inflight: &mut std::collections::VecDeque<StreamInFlight>,
        closed: bool,
    ) -> Option<StreamConnection> {
        if !retired.permits_replay() {
            fail_all(member, policy, health, tuning, inflight, closed);
            return None;
        }
        // Hedge-resolved slots have no response coming on the new stream.
        inflight.retain(|entry| entry.job.is_some());
        // The retransmission restarts every frame's service; a stale head
        // clock would bill the outage to the follower's health.
        for entry in inflight.iter_mut() {
            entry.head_started = None;
        }
        match dial(member, transport).await {
            Ok(mut conn) => {
                for entry in inflight.iter() {
                    if write_frame(&mut conn.write, &entry.frame).await.is_err() {
                        conn.retire().await;
                        fail_all(member, policy, health, tuning, inflight, true);
                        return None;
                    }
                }
                arm_head(member, health, inflight);
                Some(conn)
            }
            Err(error) => {
                fail_all(
                    member,
                    policy,
                    health,
                    tuning,
                    inflight,
                    is_connection_failure(&error),
                );
                None
            }
        }
    }
}

impl FleetShipper {
    /// Ship one batch to every member through its ordered lane.
    ///
    /// The synchronous prefix allocates the sequence range and enqueues the
    /// round on every member lane BEFORE returning the future, so submission
    /// order — not poll order — fixes the per-member append order. The
    /// returned future only collects the answers: `Some(last_seq)` when
    /// every member confirmed every entry fsync'd — the ack-all rule. Any
    /// failure degrades the shipper: fleet proofs stop and the gate rides
    /// the bucket upload, which is always safe. `covered_seq` rides along
    /// as the followers' truncate_to.
    fn ship_batch(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        if self.members.is_empty() || batch.is_empty() {
            return Box::pin(std::future::ready(
                crate::ltx_repl::ShipCompletion::unreserved(None),
            ));
        }
        // The count rises BEFORE the degraded check:
        // maintain sets degraded and then reads the outstanding count as
        // its drain barrier, so the old order let a batch slip past a
        // reconfiguration's decision and fleet-ack frames on the retired
        // ensemble that the barrier never counted.
        self.outstanding.fetch_add(1, Ordering::SeqCst);
        let outstanding = OutstandingRound(self.outstanding.clone());
        if self.degraded.load(Ordering::SeqCst) {
            return Box::pin(async move {
                crate::ltx_repl::ShipCompletion::reserved(None, outstanding)
            });
        }
        let first = self.seq.fetch_add(batch.len() as u64, Ordering::SeqCst) + 1;
        let entries: Vec<Entry> = batch
            .into_iter()
            .enumerate()
            .map(|(index, entry)| Entry {
                seq: first + index as u64,
                cell: entry.cell,
                cell_epoch: entry.epoch,
                txid: entry.txid,
                bytes: entry.bytes,
            })
            .collect();
        let last = first + entries.len() as u64 - 1;
        let req = Arc::new(AppendReq {
            leader: self.node.clone(),
            epoch: self.epoch,
            truncate_to: covered_seq,
            entries,
        });
        let req_bytes = req
            .entries
            .iter()
            .map(|entry| entry.bytes.len() as u64)
            .sum::<u64>();
        let receivers: Vec<tokio::sync::oneshot::Receiver<Option<(String, u64)>>> = self
            .lanes
            .iter()
            .enumerate()
            .map(|(index, lane)| {
                if let Some(stream) = &self.stream {
                    stream.submitted(index, req_bytes);
                }
                let (resp, receive) = tokio::sync::oneshot::channel();
                let _ = lane.send(LaneJob {
                    req: req.clone(),
                    enqueued: mono_ms(),
                    bytes: req_bytes,
                    resp,
                });
                receive
            })
            .collect();
        let view = log_tier::LeaderView {
            epoch: self.epoch,
            ensemble: self.record.ensemble.clone(),
        };
        let activated = self.activated.clone();
        let degraded = self.degraded.clone();
        let live_log = self.live_log.clone();
        let record = self.record.clone();
        let epoch = self.epoch;
        Box::pin(async move {
            // Write-all, ack-all is the core's decision: every ensemble
            // member must confirm a contiguous end at or past the batch — a
            // member that refused, errored, or answered short is a failed
            // batch.
            let ends: BTreeMap<String, u64> = futures_util::future::join_all(receivers)
                .await
                .into_iter()
                .flatten()
                .flatten()
                .collect();
            if log_tier::ack_fleet_allowed(&view, &ends, last) {
                // The activation fence: before the epoch's first fleet ack
                // is credited, the record must set `may_have_fleet_acks`, or
                // recovery meeting only amnesiac members would seal an empty
                // gather as if nothing had ever been acked.
                if !activated.load(Ordering::SeqCst) {
                    let activation_applied = live_log.activate(&record).await.unwrap_or(false);
                    // Through the core's lease chain (lease-fold): a fenced
                    // session's renewals stop applying, so the wait fails
                    // and the ack must not credit.
                    if activation_applied {
                        activated.store(true, Ordering::SeqCst);
                    } else {
                        degrade_shared(&degraded, epoch, "activation transition not applied");
                        return crate::ltx_repl::ShipCompletion::reserved(None, outstanding);
                    }
                }
                return crate::ltx_repl::ShipCompletion::reserved(Some(last), outstanding);
            }
            degrade_shared(&degraded, epoch, "member append failed");
            crate::ltx_repl::ShipCompletion::reserved(None, outstanding)
        })
    }
}

// ── Recovery and the takeover interlock ─────────────────────────────────────

/// The wait before epoch GC retries a cell whose last pass decided nothing
/// or left an epoch inside the grace.
pub(crate) const EPOCH_GC_RETRY_MS: u64 = 5 * 60 * 1000;

/// The period of the node-log maintenance loop, which runs epoch GC.
pub(crate) const LOG_MAINTENANCE_TICK_MS: u64 = 30 * 1000;

/// The wait before epoch GC looks again at a cell whose last pass deleted
/// everything it could.
const EPOCH_GC_SETTLED_RETRY_MS: u64 = 60 * 60 * 1000;

/// The most cells one maintenance pass examines for epoch GC. Each costs a
/// few bucket listings, and on a fleet node the pass shares the 30 s tick
/// with the lease and log maintenance, so a node holding thousands of cells
/// spreads them over several ticks instead of stalling the others behind
/// one pass. A bucket node runs the pass alone on the tick, and the bound
/// still keeps one tick from listing the bucket thousands of times.
pub(crate) const EPOCH_GC_CELLS_PER_PASS: usize = 32;

/// Everything node-log recovery needs from the node: the bucket, the signed
/// peer client, address resolution, and the raw per-cell upload.
pub struct NodeLogManager {
    node: String,
    /// The single-writer path for our own folded log state: publishes to
    /// the ownership store and rides the core's immediate renewal.
    live_log: Arc<LiveLogTransitions>,
    /// This process session's log identity: `<node>/<generation>`, the
    /// generation from the node lease record. Every self record, bundle,
    /// fragment, and loss key hangs off it.
    session: String,
    bucket: Arc<Bucket>,
    ownership: Arc<crate::ownership_store::BucketOwnership>,
    ltx: Arc<crate::ltx_repl::LtxRepl>,
    transport: Arc<dyn LogTransport>,
    /// The current ensemble's shipper, swapped whole by the maintenance
    /// loop. The manager itself is the installed `Shipper`, delegating here.
    inner: Mutex<Option<Arc<FleetShipper>>>,
    bundle_seq: std::sync::atomic::AtomicU64,
    /// The leader's own index of the bundles it wrote this run. Cell
    /// membership stays complete for the process session, while full row
    /// metadata stays bounded. A restart loses the index safely because it
    /// creates a new session and recovers the previous session as one unit.
    bundle_index: Mutex<BundleIndex>,
    /// Resume after examined bundles, including those not yet covered.
    /// Serialize passes so overlapping callers cannot move the cursor back.
    bundle_gc_cursor: tokio::sync::Mutex<Option<String>>,
    /// Sessions whose bundle subtree one sweep pass confirmed empty:
    /// a permanent tombstone (dead-lease GC never deletes a folded
    /// record) must not cost a bundle LIST on every sweep tick forever
    /// Process-local; a restart re-confirms once.
    gc_confirmed_empty: Mutex<std::collections::HashSet<String>>,
    /// When each resident (cell, epoch) pair is next due for an epoch-GC
    /// attempt, in monotonic milliseconds. A pair enters at the time a pass
    /// first sees it, so it waits behind the overdue pairs. A
    /// pass that decides nothing (an idle cell whose opener is not listed
    /// yet, a paged cell still filling, an epoch inside the grace) waits
    /// [`EPOCH_GC_RETRY_MS`] instead of listing the bucket every tick.
    epoch_gc_due: Mutex<BTreeMap<(String, u64), u64>>,
    /// Retained bundles this process has already declared unreadable. The
    /// record is the durable one; this only keeps one process from
    /// rewriting the same declaration on every scan.
    declared_bundle_losses: Mutex<BTreeSet<String>>,
    /// One-slot cache for the compactor's fetches: bundles are read many
    /// rows at a time, and re-GETting per row would refund the savings.
    bundle_cache: tokio::sync::Mutex<Option<(String, Arc<Vec<u8>>)>>,
    /// The gray-follower ledger: append timings in, eviction verdicts and
    /// the quarantine out. Outlives every shipper swap.
    health: Arc<Mutex<celld_logic::log_evict::FollowerHealth>>,
    policy: Arc<celld_logic::log_evict::EvictionPolicy>,
    /// A correlated member stall latched self-suspicion: every ensemble
    /// member stuck at once means our own connectivity is the suspect,
    /// so recruitment parks — no reopen CAS churn into a partition —
    /// until any peer answers anything successfully. Cleared by a probe
    /// or append Ok; 37 doomed epochs in one 45 s partition taught the
    /// alternative.
    suspect_self: Arc<std::sync::atomic::AtomicBool>,
    /// When we last said that the fleet posture is requested and not
    /// achieved. `maintain` runs on a ticker and used to return silently
    /// whenever it found no peer to recruit, so a fleet that never formed an
    /// ensemble logged nothing at all — only a fleet that formed one and lost
    /// it did. A single node then paid the bucket for every write with no
    /// line anywhere saying why, or that a second node changes it.
    shortfall_logged_ms: Arc<std::sync::atomic::AtomicU64>,
    /// The shutdown latch: once set, the bundle sink refuses new flushes
    /// so the graceful seal's uncovered-scan cannot go stale between the
    /// LIST and the seal CAS.
    closing: std::sync::atomic::AtomicBool,
    /// A bundle flush between its PUT and its credit; the graceful seal
    /// waits this out after latching `closing`.
    flush_in_flight: std::sync::atomic::AtomicBool,
    /// Every predecessor session's log is proven recovered; see
    /// `ensure_predecessors_recovered` for why this can latch.
    predecessors_clean: std::sync::atomic::AtomicBool,
    /// When this process built the manager, on the monotonic clock.
    started_ms: u64,
    /// Whether the boot ladder's current attempt is its last.
    final_attempt: std::sync::atomic::AtomicBool,
    /// When this boot's own predecessor recovery began (0: not yet), on the
    /// monotonic clock. The hold counts from here, after the address publish,
    /// so that publish retries do not use up the hold.
    recovery_started_ms: std::sync::atomic::AtomicU64,
    /// `CELLD_RECOVERY_LOSS_HOLD_MS`, when set.
    boot_hold_override_ms: Option<u64>,
    /// Members the operator declared permanently gone
    /// (`CELLD_RECOVERY_GONE_MEMBERS`).
    declared_gone: Mutex<BTreeSet<String>>,
    /// Process-local single-flight locks for dead-session recovery. The map
    /// stores weak values, so observing many historical sessions does not
    /// retain one allocation per session for the process lifetime.
    recovery_locks: Mutex<BTreeMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    /// Sessions for which this process won the Open -> Recovering CAS. A
    /// failed elected pass can retry immediately; other processes wait for
    /// the bounded claim before they compete to replace it.
    task_stop: crate::ltx_repl::StopToken,
    child_tasks: crate::ltx_repl::TaskGroup,
}

struct NodeLogTaskOwner {
    stop: crate::ltx_repl::StopToken,
    roots: crate::ltx_repl::TaskGroup,
    children: crate::ltx_repl::TaskGroup,
}

struct FollowerTaskOwner {
    store: Option<Arc<FollowerStore>>,
    follower_stop: crate::ltx_repl::StopToken,
    follower_tasks: crate::ltx_repl::TaskGroup,
}

struct OwnedDurabilityStack {
    ltx: Arc<crate::ltx_repl::LtxRepl>,
    manager: Arc<NodeLogManager>,
    registration: Option<crate::ltx_repl::DurabilityRegistration>,
    ltx_tasks: Option<crate::ltx_repl::LtxTaskOwner>,
    replica_close_task: Option<crate::asyncrt::TaskHandle<()>>,
    node_log_tasks: NodeLogTaskOwner,
    fleet: bool,
}

/// The daemon's unique owner for one local durability stack.
///
/// Cloneable runtime handles can borrow the replicator and the manager, but
/// only this value controls their coupled registration and background tasks.
/// A drop requests the local fallback but does not join tasks. Call
/// [`Self::shutdown_local`] to prove that all admitted tasks completed.
pub struct DurabilityOwner {
    stack: Option<OwnedDurabilityStack>,
    follower_tasks: FollowerTaskOwner,
}

impl DurabilityOwner {
    /// Creates the unique owner for a runtime durability stack.
    ///
    /// Set `fleet` to install the coupled node-log registration.
    /// The fleet shipper and bundle sink are always installed together.
    ///
    /// # Panics
    ///
    /// The function panics if another owner controls the LTX task set. It also
    /// panics if a fleet registration targets a stopped LTX service.
    pub fn new(manager: Arc<NodeLogManager>, fleet: bool) -> Self {
        let ltx = manager.ltx.clone();
        // Claim the unique lifecycle capability before changing the coupled
        // registration. A duplicate construction fails here, so its unwind
        // cannot supersede and then clear the live owner's generation.
        let ltx_tasks = ltx.take_task_owner();
        let registration = fleet.then(|| {
            ltx.register_durability(manager.clone())
                .expect("a new durability owner cannot install on a stopped LTX service")
        });
        Self::from_claimed_registration(manager, fleet, ltx, ltx_tasks, registration)
    }

    fn from_claimed_registration(
        manager: Arc<NodeLogManager>,
        fleet: bool,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        ltx_tasks: crate::ltx_repl::LtxTaskOwner,
        registration: Option<crate::ltx_repl::DurabilityRegistration>,
    ) -> Self {
        let follower_stop = crate::ltx_repl::StopToken::new();
        let node_log_stop = manager.task_stop.clone();
        let child_tasks = manager.child_tasks.clone();
        Self {
            stack: Some(OwnedDurabilityStack {
                ltx,
                manager,
                registration,
                ltx_tasks: Some(ltx_tasks),
                replica_close_task: None,
                node_log_tasks: NodeLogTaskOwner {
                    stop: node_log_stop.clone(),
                    roots: crate::ltx_repl::TaskGroup::new(node_log_stop),
                    children: child_tasks,
                },
                fleet,
            }),
            follower_tasks: FollowerTaskOwner {
                store: None,
                follower_stop: follower_stop.clone(),
                follower_tasks: crate::ltx_repl::TaskGroup::new(follower_stop),
            },
        }
    }

    /// Creates an owner for a follower store without a runtime durability stack.
    ///
    /// The owner starts and retains the follower fragment collector.
    ///
    /// # Panics
    ///
    /// The function panics outside the asynchronous runtime.
    pub fn new_follower(follower: Arc<FollowerStore>) -> Self {
        let follower_stop = crate::ltx_repl::StopToken::new();
        let follower_tasks = crate::ltx_repl::TaskGroup::new(follower_stop.clone());
        spawn_fragment_gc(follower.clone(), follower_stop.clone(), &follower_tasks);
        Self {
            stack: None,
            follower_tasks: FollowerTaskOwner {
                store: Some(follower),
                follower_stop,
                follower_tasks,
            },
        }
    }

    /// Starts the background tasks for a runtime durability stack.
    ///
    /// The optional follower store adds the follower fragment collector.
    ///
    /// # Panics
    ///
    /// The function panics for a follower-only owner or outside the asynchronous
    /// runtime. It also panics while node-log roots are active or when a
    /// follower store is already installed.
    pub fn start_background(&mut self, follower: Option<Arc<FollowerStore>>) {
        let stack = self
            .stack
            .as_ref()
            .expect("the durability stack must be installed");
        assert!(
            stack.node_log_tasks.roots.is_empty(),
            "node-log background tasks were already started"
        );
        // Every posture runs the maintenance loop, because epoch GC
        // (denoland/celld#240) does not depend on the posture: every
        // activation adds a whole-database image in either one. The loop
        // runs the fleet phases only on a fleet node.
        spawn_maintenance(
            stack.manager.clone(),
            stack.node_log_tasks.stop.clone(),
            &stack.node_log_tasks.roots,
            stack.fleet,
        );
        if let Some(follower) = follower {
            assert!(
                self.follower_tasks.store.is_none(),
                "follower background tasks were already started"
            );
            self.follower_tasks.store = Some(follower.clone());
            spawn_fragment_gc(
                follower,
                self.follower_tasks.follower_stop.clone(),
                &self.follower_tasks.follower_tasks,
            );
        }
    }

    /// Stops the node-log roots, seals covered data, and joins the roots.
    ///
    /// This method has no deadline. Use [`Self::quiesce_and_seal_within`] during
    /// a bounded process shutdown.
    pub async fn quiesce_and_seal(&mut self) {
        let Some(stack) = &self.stack else {
            return;
        };
        stack.node_log_tasks.stop.request_stop();
        stack.manager.close_gracefully().await;
        stack.node_log_tasks.roots.join().await;
    }

    /// Quiesces the durability stack within the specified remaining time.
    ///
    /// The method returns `true` after a complete quiesce. It runs the local
    /// fallback and returns `false` after a timeout.
    #[must_use]
    pub async fn quiesce_and_seal_within(&mut self, remaining: std::time::Duration) -> bool {
        if crate::asyncrt::timeout(remaining, self.quiesce_and_seal())
            .await
            .is_ok()
        {
            true
        } else {
            // Cancellation can drop a join while it holds an admitted task
            // handle. Publish the local stop state immediately, so no task or
            // registration can recreate a durability resource after the
            // process deadline. The process exits without requiring a join.
            self.stop_local_now();
            false
        }
    }

    /// Stops local admission and joins all admitted durability tasks.
    ///
    /// The caller must await this method to prove that all tasks completed and
    /// all registered managed replicas are closed. The caller must first stop
    /// and join the runtime operations that can open a replica. This method has
    /// no deadline. Use [`Self::shutdown_local_within`] during a bounded process
    /// shutdown.
    pub async fn shutdown_local(&mut self) {
        self.follower_tasks.follower_stop.request_stop();
        if let Some(stack) = &mut self.stack {
            stack.node_log_tasks.stop.request_stop();
            if let Some(tasks) = &stack.ltx_tasks {
                tasks.request_stop();
            }
            stack.registration.take();
            stack.manager.shutdown_local_fallback();
            stack.ltx.shutdown_local_fallback();
            stack.node_log_tasks.roots.join().await;
            if let Some(tasks) = &stack.ltx_tasks {
                tasks.join().await;
            }
            // Keep the owner installed until its join completes. A deadline
            // can cancel this future while one handle is claimed, and the
            // task group returns that handle for a later shutdown attempt.
            stack.ltx_tasks.take();
            stack.node_log_tasks.children.join().await;
            // A direct durability pass is not in an owned task group and can
            // still hold a replica mutex. Every admitted release close has
            // joined now. Snapshot the remaining registered replicas, run the
            // close loop off the executor, and retain its handle before await.
            if stack.replica_close_task.is_none() {
                stack.replica_close_task = stack.ltx.start_close_local_replicas();
            }
            if let Some(close) = &mut stack.replica_close_task {
                if let Err(error) = close.await {
                    warn!(%error, "managed replica close task stopped with an error");
                }
            }
            stack.replica_close_task.take();
        }
        self.follower_tasks.follower_tasks.join().await;
        self.follower_tasks.store.take();
    }

    /// Stops local admission and joins tasks within the specified remaining time.
    ///
    /// The method returns `true` after all admitted tasks complete and all
    /// registered managed replicas are closed. The caller must first stop and
    /// join the runtime operations that can open a replica. It runs the local
    /// fallback and returns `false` after a timeout.
    #[must_use]
    pub async fn shutdown_local_within(&mut self, remaining: std::time::Duration) -> bool {
        if crate::asyncrt::timeout(remaining, self.shutdown_local())
            .await
            .is_ok()
        {
            true
        } else {
            // A cancelled group join returns its claimed handle, and the owner
            // retains every admitted release close plus the final snapshot
            // close. Publish fallback without taking a replica mutex, so a
            // blocked capture cannot extend the process deadline a second time.
            self.stop_local_now();
            false
        }
    }

    /// Stops local admission and breaks component cycles without waiting.
    ///
    /// The daemon uses this fallback after its shutdown deadline. A completed
    /// [`Self::shutdown_local`] call proves that all admitted tasks completed
    /// and all registered managed replicas are closed. A `true` result from
    /// [`Self::shutdown_local_within`] gives the same proof.
    pub fn stop_local_now(&mut self) {
        self.shutdown_local_fallback();
    }

    fn shutdown_local_fallback(&mut self) {
        self.follower_tasks.follower_stop.request_stop();
        self.follower_tasks.store.take();
        if let Some(stack) = &mut self.stack {
            stack.node_log_tasks.stop.request_stop();
            stack.registration.take();
            stack.manager.shutdown_local_fallback();
            stack.ltx.shutdown_local_fallback();
        }
    }
}

impl Drop for DurabilityOwner {
    fn drop(&mut self) {
        self.shutdown_local_fallback();
    }
}

impl crate::ltx_repl::Shipper for NodeLogManager {
    fn ship(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        let epoch = self.epoch();
        self.ship_at_epoch(epoch, batch, covered_seq)
    }

    fn ship_at_epoch(
        &self,
        expected_epoch: u64,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::ltx_repl::ShipCompletion> + Send + 'static>,
    > {
        // Select the delegate and reserve its round under the same manager
        // lock that maintenance uses to replace it. A capture that finishes
        // after an epoch swap cannot reach the new followers with the old
        // epoch's truncation watermark.
        let round = self
            .inner
            .lock()
            .unwrap()
            .as_ref()
            .filter(|shipper| shipper.epoch == expected_epoch)
            .map(|shipper| shipper.ship_batch(batch, covered_seq));
        let suspect_self = self.suspect_self.clone();
        Box::pin(async move {
            let shipped = match round {
                Some(round) => round.await,
                None => crate::ltx_repl::ShipCompletion::unreserved(None),
            };
            if shipped.last_seq().is_some() {
                suspect_self.store(false, Ordering::SeqCst);
            }
            shipped
        })
    }

    fn pipeline(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map_or(1, |shipper| shipper.pipeline)
    }

    fn members(&self) -> Vec<(String, String)> {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map(|shipper| {
                shipper
                    .members
                    .iter()
                    .map(|member| (member.node.clone(), member.generation.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn active(&self) -> bool {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|shipper| shipper.is_active())
    }

    fn epoch(&self) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |shipper| shipper.epoch)
    }

    fn admit(&self) -> bool {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|shipper| shipper.stream.as_ref().is_none_or(|stream| stream.admit()))
    }
}

impl NodeLogManager {
    /// `session` is the process's full log identity, `<node>/<generation>`,
    /// with the generation taken from the node lease record.
    pub fn new(
        session: &str,
        bucket: Arc<Bucket>,
        own_log: Arc<OwnLog>,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        auth: Arc<PeerAuth>,
        policy: celld_logic::log_evict::EvictionPolicy,
    ) -> Self {
        Self::new_with_log_transport(
            session,
            bucket,
            own_log,
            ltx,
            Arc::new(SignedPeerTransport::new(auth)),
            policy,
        )
    }

    /// Override how long a long-dead, unreachable member stays undecided
    /// after boot (`CELLD_RECOVERY_LOSS_HOLD_MS`).
    pub fn with_boot_hold_ms(mut self, hold_ms: Option<u64>) -> Self {
        self.boot_hold_override_ms = hold_ms;
        self
    }

    /// Members the operator declares permanently gone
    /// (`CELLD_RECOVERY_GONE_MEMBERS`). Only this boot's own predecessor
    /// recovery uses it, and only for a member that is unreachable or answers
    /// without a complete fragment, with its lease not live.
    pub fn with_declared_gone(self, members: BTreeSet<String>) -> Self {
        *self.declared_gone.lock().unwrap() = members;
        self
    }

    fn new_with_log_transport(
        session: &str,
        bucket: Arc<Bucket>,
        own_log: Arc<OwnLog>,
        ltx: Arc<crate::ltx_repl::LtxRepl>,
        transport: Arc<dyn LogTransport>,
        policy: celld_logic::log_evict::EvictionPolicy,
    ) -> Self {
        let ownership = own_log.ownership.clone();
        let live_log = Arc::new(LiveLogTransitions::new(own_log));
        let task_stop = crate::ltx_repl::StopToken::new();
        let child_tasks = crate::ltx_repl::TaskGroup::new(task_stop.clone());
        Self {
            node: session.split('/').next().unwrap_or(session).to_string(),
            session: session.to_string(),
            live_log,
            bucket,
            ownership,
            ltx,
            transport,
            inner: Mutex::new(None),
            bundle_seq: std::sync::atomic::AtomicU64::new(0),
            bundle_index: Mutex::new(BundleIndex::default()),
            bundle_gc_cursor: tokio::sync::Mutex::new(None),
            bundle_cache: tokio::sync::Mutex::new(None),
            health: Arc::new(Mutex::new(celld_logic::log_evict::FollowerHealth::default())),
            policy: Arc::new(policy),
            suspect_self: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shortfall_logged_ms: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            closing: std::sync::atomic::AtomicBool::new(false),
            flush_in_flight: std::sync::atomic::AtomicBool::new(false),
            predecessors_clean: std::sync::atomic::AtomicBool::new(false),
            started_ms: mono_ms(),
            final_attempt: std::sync::atomic::AtomicBool::new(false),
            recovery_started_ms: std::sync::atomic::AtomicU64::new(0),
            boot_hold_override_ms: None,
            declared_gone: Mutex::new(BTreeSet::new()),
            recovery_locks: Mutex::new(BTreeMap::new()),
            gc_confirmed_empty: Mutex::new(std::collections::HashSet::new()),
            epoch_gc_due: Mutex::new(BTreeMap::new()),
            declared_bundle_losses: Mutex::new(BTreeSet::new()),
            task_stop,
            child_tasks,
        }
    }

    /// Recover the predecessor session's log, read from this NODE's own
    /// lease record: until our install replaces it, the record carries the
    /// predecessor's generation and folded state, and recovery-before-
    /// install is the invariant that lets a successor write log: None.
    /// DONE-ONCE per process: after one clean pass the latch holds — a
    /// predecessor state can only reappear if another process supersedes
    /// our lease, and then we are fenced regardless. The latch sets only
    /// on success; a failed pass retries on the next cold path.
    async fn ensure_predecessors_recovered(&self) -> anyhow::Result<()> {
        if self.predecessors_clean.load(Ordering::SeqCst) {
            return Ok(());
        }
        note_recovery_started(&self.recovery_started_ms, mono_ms());
        if let Some(folded) = read_record(&self.bucket, &self.node).await? {
            let session = format!("{}/{}", self.node, folded.wire.generation);
            if session != self.session
                && log_tier::takeover_gate(Some(&folded.record))
                    == log_tier::TakeoverGate::RecoverFirst
            {
                info!(session, "recovering a predecessor session's node log");
                self.recover_as(&session, RecoverMode::Predecessor).await?;
            }
        }
        // The install about to follow erases the record's only pointer to
        // the predecessor generation, and no GC path can rediscover a
        // sealed subtree with no pointer: the boot is
        // the one moment that knows every stale generation, so it sweeps
        // them here. Non-fatal — the leak is storage cost, not safety,
        // and the next restart retries.
        if let Err(error) = self.gc_stale_generation_bundles().await {
            warn!(%error, "stale-generation bundle GC failed; retried at the next restart");
        }
        // The declaration was for this recovery alone.
        self.declared_gone.lock().unwrap().clear();
        self.predecessors_clean.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Delete every bundle and recovery checkpoint under this node from a
    /// generation other than the running session's. Recovery-before-
    /// install has already sealed the predecessor by the time this runs,
    /// and a sealed session's bundles are garbage (recovery folded every
    /// acked row per-cell first). Its recovery checkpoints are obsolete too.
    /// Loss declarations and all other keys stay untouched.
    async fn gc_stale_generation_bundles(&self) -> anyhow::Result<()> {
        let prefix = format!("log/{}/", self.node);
        let mut stale: Vec<String> = Vec::new();
        for meta in self.bucket.list(&prefix).await? {
            let key = meta.location.as_ref().to_string();
            let Some(rest) = key.strip_prefix(&prefix) else {
                continue;
            };
            let Some((generation, tail)) = rest.split_once('/') else {
                continue;
            };
            if !tail.starts_with("bundle/") && !tail.starts_with("recovered/") {
                continue;
            }
            if format!("{}/{generation}", self.node) == self.session {
                continue;
            }
            stale.push(key);
        }
        if stale.is_empty() {
            return Ok(());
        }
        let count = stale.len();
        let gone = self.bucket.delete_many(&stale).await;
        if gone.len() != count {
            anyhow::bail!(
                "{} of {count} stale-generation recovery objects survived the delete",
                count - gone.len()
            );
        }
        info!(
            objects = count,
            "stale predecessor generations' recovery objects retired"
        );
        Ok(())
    }

    /// The fast eviction watch, one poll: any member the policy says to
    /// evict degrades the shipper now (acks fall to the bucket, which is
    /// always safe) and joins the quarantine; the caller runs `maintain`
    /// immediately so the swap costs detection plus flush plus CAS, not a
    /// maintenance tick. Returns whether anything was evicted.
    pub fn evict_gray_followers(&self) -> bool {
        let inner = self.inner.lock().unwrap().clone();
        let Some(shipper) = inner else { return false };
        if !shipper.is_active() {
            return false;
        }
        let now = mono_ms();
        let members: Vec<String> = shipper
            .members
            .iter()
            .map(|member| member.node.clone())
            .collect();
        let mut health = self.health.lock().unwrap();
        // Every member stuck at once is OUR fault, not theirs: degrade
        // without quarantining anyone, so the pool is intact the moment
        // connectivity returns.
        if health.correlated_stall(&self.policy, &members, now) {
            drop(health);
            self.suspect_self.store(true, Ordering::SeqCst);
            shipper.degrade("correlated member stall; suspecting ourselves");
            return true;
        }
        if !health.swap_allowed(&self.policy, now) {
            return false;
        }
        for member in &members {
            if health.verdict(&self.policy, member, &members, now)
                == celld_logic::log_evict::Verdict::Evict
            {
                // The evidence is a second, idempotent read of the same
                // ledger at the same instant: the eviction path is rare,
                // and the decision entry stays the one the DST drives.
                let (_, detail) = health.verdict_detailed(&self.policy, member, &members, now);
                health.evicted(&self.policy, member, now);
                drop(health);
                // The evidence, not just the sentence: which rule, and the
                // numbers it saw. Reconstructing this after the fact from
                // completed appends is impossible for the backstop, whose
                // evidence is the append that never completed.
                warn!(
                    event = "log_evict_verdict",
                    member,
                    rule = detail.rule,
                    outstanding_ms = detail.outstanding_ms,
                    own_median_ms = detail.own_median_ms,
                    samples = detail.samples,
                    sibling_median_ms = detail.sibling_median_ms,
                    threshold_ms = detail.threshold_ms,
                    suspect_ms = detail.suspect_ms,
                    backstop_ms = self.policy.backstop_ms,
                    budget_ms = self.policy.budget_ms,
                    "gray follower evicted"
                );
                shipper.degrade(&format!("gray follower {member} evicted"));
                return true;
            }
        }
        false
    }

    /// Idle disk probes: an empty append still persists (and fsyncs) the
    /// follower's state file, so a quiet fleet finds a dying follower disk
    /// before load does. One owned probe runs per quiet member per interval.
    /// A hanging probe marks the member outstanding and the backstop acts.
    pub fn probe_followers(self: &Arc<Self>) {
        const PROBE_QUIET_MS: u64 = 2_000;
        let inner = self.inner.lock().unwrap().clone();
        let Some(shipper) = inner else { return };
        // Probes run DEGRADED too — a degraded shipper is exactly when
        // connectivity evidence matters: the probe's signed 200 is what
        // lifts self-suspicion after a partition heals, and gating probes
        // on health once parked recruitment forever.
        let now = mono_ms();
        for member in &shipper.members {
            if !self
                .health
                .lock()
                .unwrap()
                .probe_due(&member.node, now, PROBE_QUIET_MS)
            {
                continue;
            }
            let shipper = shipper.clone();
            let node = member.node.clone();
            let health = self.health.clone();
            let suspect_self = self.suspect_self.clone();
            let stop = self.task_stop.clone();
            self.child_tasks
                .spawn_owned("node_log_follower_probe", async move {
                    let member = shipper
                        .members
                        .iter()
                        .find(|member| member.node == node)
                        .expect("probed member is in the ensemble");
                    let req = AppendReq {
                        leader: shipper.node.clone(),
                        epoch: shipper.epoch,
                        truncate_to: 0,
                        entries: Vec::new(),
                    };
                    let started = mono_ms();
                    health
                        .lock()
                        .unwrap()
                        .append_started(&node, &member.generation, started);
                    let outcome = crate::asyncrt::select_biased! {
                        "a stop signal that ties a probe response prevents recording stale health";
                        _ = stop.stopped() => return,
                        outcome = shipper.post_append(member, &req) => outcome,
                    };
                    let done = mono_ms();
                    health.lock().unwrap().append_completed(
                        &node,
                        &member.generation,
                        done,
                        done.saturating_sub(started),
                    );
                    // ANY well-formed peer response — even an append refusal,
                    // which is still a signed HTTP 200 — proves connectivity
                    // and lifts self-suspicion. An incapable answer proves
                    // the peer is the wrong binary, not that we are cut off,
                    // and it quarantines here exactly as a shipped batch
                    // would — an idle ensemble must not keep a 0.2.x member
                    // recruit-eligible just because no writes arrive.
                    match outcome {
                        AppendSend::Answered(_) => {
                            suspect_self.store(false, Ordering::SeqCst);
                        }
                        AppendSend::Incapable(error) => {
                            warn!(
                                member = node,
                                %error,
                                "follower cannot serve log appends; quarantined from recruitment"
                            );
                            health
                                .lock()
                                .unwrap()
                                .append_incapable(&shipper.policy, &node, done);
                        }
                        // A probe that cannot connect sits the process out like
                        // a failed batch; a timeout stays on the latency path.
                        AppendSend::Failed(error) => {
                            note_failed_append(&health, member, &error);
                        }
                    }
                });
        }
    }

    /// The tail POST: a JSON request, a binary response (the entries
    /// dominate it).
    async fn post_tail(&self, node: &str, addr: &str, req: &TailReq) -> anyhow::Result<TailReply> {
        let bytes = self
            .transport
            .post(
                node,
                addr,
                "/peer/log/tail",
                serde_json::to_vec(&TailWireReq::ranged(req.clone()))?,
                None,
            )
            .await?;
        decode_tail_resp(&bytes)
    }

    /// Node-log recovery, the model's StartRecovery/SealFollower/
    /// FinishRecovery in one pass: fence via CAS, seal every reachable
    /// member, gather their tails, require one matching member to return its
    /// complete retained range, upload each entry to the exact per-cell key
    /// the dead leader would have used, and CAS the record sealed. Every step
    /// is a CAS or an idempotent PUT, so racing recoverers re-run harmlessly.
    /// Upload gathered rows into the per-cell layout: grouped per
    /// (cell, epoch), each group's contiguous tail merged into ONE L0
    /// segment (per-row fallback for non-contiguous chains), skipping
    /// rows the per-cell watermark already covers. Shared by recovery's
    /// gather and `fold_cell`. Any failure propagates —
    /// callers must not seal past an incomplete fold. A recovery passes
    /// its claim and its progress record, which carries the watermarks
    /// from one gather window to the next.
    async fn upload_gathered(
        &self,
        gathered: BTreeMap<(String, u64, u64), Vec<u8>>,
        mut claim: Option<(&str, &mut ClaimBeat, &mut recovery_progress::Progress)>,
    ) -> anyhow::Result<usize> {
        if gathered.is_empty() {
            return Ok(0);
        }
        type CellRows = Vec<(u64, Vec<u8>)>;
        let mut groups: BTreeMap<(String, u64), CellRows> = BTreeMap::new();
        for ((cell, cell_epoch, txid), bytes) in gathered {
            groups
                .entry((cell, cell_epoch))
                .or_default()
                .push((txid, bytes));
        }
        if let Some((_, _, progress)) = claim.as_ref() {
            groups.retain(|(cell, epoch), rows| {
                if let Some(through) = progress.through(cell, *epoch) {
                    rows.retain(|(txid, _)| *txid > through);
                }
                !rows.is_empty()
            });
        }
        let uploads = groups.into_iter().map(|((cell, cell_epoch), rows)| {
            let ltx = self.ltx.clone();
            async move {
                let through = rows.last().expect("a gathered cell has at least one row").0;
                let watermark = ltx.covered_txid(&cell, cell_epoch, through).await;
                let rows: Vec<(u64, Vec<u8>)> = rows
                    .into_iter()
                    .filter(|(txid, _)| *txid > watermark)
                    .collect();
                if rows.is_empty() {
                    return anyhow::Ok((recovery_progress::CoveredCell { cell, epoch: cell_epoch, through }, 0_usize));
                }
                let uploaded = rows.len();
                let puts: Vec<(u64, u64, Vec<u8>)> =
                    match crate::ltx_repl::LtxRepl::merge_l0_rows(&rows) {
                        Some(merged) => {
                            vec![(rows[0].0, rows[uploaded - 1].0, merged)]
                        }
                        None => rows
                            .into_iter()
                            .map(|(txid, bytes)| (txid, txid, bytes))
                            .collect(),
                    };
                for (min_txid, max_txid, bytes) in puts {
                    // Racing recoverers PUT the same idempotent keys, and
                    // the object store answers the collision with a
                    // retryable refusal, not corruption — one recoverer
                    // backing off is all it takes to converge.
                    let mut attempt = 0_u32;
                    loop {
                        match ltx
                            .upload_raw_l0(&cell, cell_epoch, min_txid, max_txid, &bytes)
                            .await
                        {
                            Ok(()) => break,
                            Err(error) if attempt < 4 => {
                                attempt += 1;
                                let jitter = (min_txid.wrapping_mul(2654435761) >> 27) % 97;
                                let wait = 150_u64 * (1 << attempt) + jitter;
                                warn!(%error, cell, min_txid, attempt, "recovery upload refused; backing off");
                                crate::asyncrt::sleep(std::time::Duration::from_millis(wait)).await;
                            }
                            Err(error) => {
                                return Err(error).with_context(|| {
                                    format!(
                                        "recovery upload {cell} e{cell_epoch} \
                                         t{min_txid}-{max_txid}"
                                    )
                                });
                            }
                        }
                    }
                }
                anyhow::Ok((recovery_progress::CoveredCell { cell, epoch: cell_epoch, through }, uploaded))
            }
        });
        let mut count = 0_usize;
        let mut uploads =
            futures_util::stream::iter(uploads).buffer_unordered(RECOVERY_UPLOAD_CONCURRENCY);
        while let Some(uploaded) = futures_util::StreamExt::next(&mut uploads).await {
            let (cell, uploaded) = uploaded?;
            count += uploaded;
            if let Some((dead, beat, progress)) = claim.as_mut() {
                progress.completed(&self.bucket, cell).await;
                self.beat_claim(dead, beat, false).await?;
            }
        }
        Ok(count)
    }

    /// Recover one dead SESSION's log: `dead` is `<node>/<generation>`.
    pub async fn recover(&self, dead: &str) -> anyhow::Result<()> {
        self.recover_as(dead, RecoverMode::Sweep).await
    }

    pub(crate) async fn recover_as(&self, dead: &str, mode: RecoverMode) -> anyhow::Result<()> {
        let recovery_lock = {
            let mut locks = self.recovery_locks.lock().unwrap();
            locks.retain(|_, lock| lock.strong_count() > 0);
            match locks.get(dead).and_then(std::sync::Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(tokio::sync::Mutex::new(()));
                    locks.insert(dead.to_string(), Arc::downgrade(&lock));
                    lock
                }
            }
        };
        // A sweep that finds this process already recovering the session,
        // for a boot or a cold route, has nothing to add; waiting here held
        // the maintenance ticker for the length of the recovery.
        let _single_flight = match mode {
            RecoverMode::Boot | RecoverMode::Predecessor => recovery_lock.lock().await,
            RecoverMode::Sweep => match recovery_lock.try_lock() {
                Ok(guard) => guard,
                Err(_) => {
                    info!(dead, "this node is already recovering the log");
                    return Ok(());
                }
            },
        };
        let recovery = self.recover_serial(dead, mode);
        if mode.passes_gate() {
            crate::registry_seed::repairing_predecessor(recovery).await
        } else {
            recovery.await
        }
    }

    /// Refresh the claim's heartbeat once `RECOVERY_HEARTBEAT` has passed.
    /// An error means another node took the claim over because this one
    /// looked stale; the gather stops and the caller re-resolves.
    async fn beat_claim(
        &self,
        dead: &str,
        beat: &mut ClaimBeat,
        force: bool,
    ) -> anyhow::Result<()> {
        if !force
            && mono_ms().saturating_sub(beat.last_mono_ms) < RECOVERY_HEARTBEAT.as_millis() as u64
        {
            return Ok(());
        }
        let Some(folded) = read_record(&self.bucket, dead).await? else {
            return Ok(());
        };
        let now = crate::ownership_store::now_ms();
        let Some(refreshed) = log_tier::refresh_recovery(&folded.record, &self.node, now) else {
            anyhow::bail!("node-log recovery for {dead} was taken over by another node");
        };
        // A lost CAS is a concurrent record write, not a lost claim; the
        // next beat re-reads and refreshes again.
        let _ = write_dead_record(
            &self.bucket,
            dead,
            &folded.wire,
            &refreshed,
            folded.may_have_fleet_acks,
            &folded.token,
        )
        .await?;
        beat.last_mono_ms = mono_ms();
        Ok(())
    }

    async fn recover_serial(&self, dead: &str, mode: RecoverMode) -> anyhow::Result<()> {
        let stale_after_ms = RECOVERY_CLAIM_TTL.as_millis() as u64;
        for _attempt in 0..5 {
            let Some(folded) = read_record(&self.bucket, dead).await? else {
                return Ok(());
            };
            let FoldedRead {
                record,
                may_have_fleet_acks,
                token,
                wire,
            } = folded;
            // Re-judge deadness on the record actually being fenced: the
            // caller's verdict may be stale — an owner
            // can restart between the read that justified this call and
            // now, and the spec's RecoverLog is enabled only past expiry
            // AT the step. A live lease is an error, not a skip: the
            // caller's claim must refuse and re-resolve to routing.
            let now = crate::ownership_store::now_ms();
            if wire.expires_ms > now {
                return Err(LeaseLive {
                    dead: dead.to_string(),
                    remaining_ms: wire.expires_ms - now,
                }
                .into());
            }
            // No justification pin: the record is keyed by session, so a
            // revived process writes a NEW key and can never step this one.
            // The only concurrent writer is a rival recoverer, and every
            // recovery step is a CAS or an idempotent upload — a lost CAS
            // re-reads and converges on the rival's outcome.
            match record.state {
                LogState::Sealed => return Ok(()),
                LogState::Open => {
                    let Some(recovering) = log_tier::start_recovery(&record, &self.node, now)
                    else {
                        continue;
                    };
                    if write_dead_record(
                        &self.bucket,
                        dead,
                        &wire,
                        &recovering,
                        may_have_fleet_acks,
                        &token,
                    )
                    .await?
                    .is_none()
                    {
                        continue; // lost the CAS; re-read
                    }
                }
                LogState::Recovering if log_tier::recovery_claimed_by(&record, &self.node) => {}
                LogState::Recovering
                    if log_tier::recovery_claim_live(&record, now, stale_after_ms) =>
                {
                    // The Open -> Recovering CAS elects one reader, and its
                    // heartbeat is the proof it is still reading. A sweep
                    // leaves it alone. A boot cannot go on without the seal,
                    // so it waits; the wait ends when the log seals or the
                    // heartbeat goes stale, and the next pass takes over.
                    let claimant = record.claimant.clone().unwrap_or_default();
                    if mode == RecoverMode::Sweep {
                        info!(dead, claimant, "another node is recovering this log");
                        return Ok(());
                    }
                    let waited_from = mono_ms();
                    let mut reported = waited_from;
                    loop {
                        crate::asyncrt::sleep(RECOVERY_CLAIM_POLL).await;
                        let Some(current) = read_record(&self.bucket, dead).await? else {
                            return Ok(());
                        };
                        let now = crate::ownership_store::now_ms();
                        if current.record.state == LogState::Sealed {
                            return Ok(());
                        }
                        if !log_tier::recovery_claim_live(&current.record, now, stale_after_ms) {
                            break;
                        }
                        if mono_ms().saturating_sub(reported)
                            >= RECOVERY_WAIT_REPORT.as_millis() as u64
                        {
                            reported = mono_ms();
                            info!(
                                dead,
                                claimant,
                                waited_ms = mono_ms().saturating_sub(waited_from),
                                "waiting behind another node's live recovery"
                            );
                        }
                    }
                    continue;
                }
                LogState::Recovering => {
                    let Some(taken) =
                        log_tier::take_over_recovery(&record, &self.node, now, stale_after_ms)
                    else {
                        continue;
                    };
                    warn!(
                        dead,
                        stale_claimant = record.claimant.as_deref().unwrap_or("none"),
                        "taking over a stale recovery claim"
                    );
                    if write_dead_record(
                        &self.bucket,
                        dead,
                        &wire,
                        &taken,
                        may_have_fleet_acks,
                        &token,
                    )
                    .await?
                    .is_none()
                    {
                        continue; // lost the CAS; re-read
                    }
                }
            }
            let mut beat = ClaimBeat::new();
            let Some(folded) = read_record(&self.bucket, dead).await? else {
                return Ok(());
            };
            let FoldedRead {
                record,
                may_have_fleet_acks,
                token: _,
                wire: _,
            } = folded;
            if record.state == LogState::Sealed {
                return Ok(());
            }

            let now = crate::ownership_store::now_ms();
            let pass_started = mono_ms();
            let mut complete_witnesses = 0_usize;
            // A member is CONCLUSIVE when its fate is known: lease provably
            // expired and unreachable, reachable with a different fragment
            // epoch, or reachable with an explicitly incomplete retained
            // range. A failed tail or an old response without that range is
            // inconclusive. Only a fully conclusive, witness-free epoch with
            // possible fleet acknowledgements may declare bounded loss.
            let mut inconclusive = 0_usize;
            let mut gathered: BTreeMap<(String, u64, u64), Vec<u8>> = BTreeMap::new();
            // Rows a member returned that name no cell, by member.
            let mut left_out: Vec<(String, SetAside)> = Vec::new();
            // The cells whose `Grant` the followers hold.
            let mut granted_marks: BTreeSet<String> = BTreeSet::new();
            // "A blink is not death" applies to loss declaration too: a
            // member whose lease merely lapsed (a restart, a fleet-wide
            // power cycle) is NOT conclusively gone — its fsync'd fragments
            // boot back in seconds, and declaring loss against boot order
            // would discard acked writes sitting intact on disk — so a
            // 3x-TTL grace applies to MEMBER fate here, unrelated to the
            // sweep (which, under the fold, judges the record's own
            // published expiry with no grace).
            let grace_ms = member_loss_grace_ms(self.ownership.lease_ttl_ms());
            // A member that is long dead and unreachable counts as gone in
            // the boot's own recovery only on the ladder's final attempt, and
            // only once the hold (`boot_hold_ms`, counted from the start of
            // that recovery) has elapsed: the peers of a
            // fleet that starts one by one (a staggered rollout, image pulls,
            // an ordered start) are not listening yet, and their published
            // address is from their last boot. The hold covers the boot
            // ladder up to its final attempt (`boot_hold_ms`), so only the
            // last attempt can declare a loss for such a member, and a member
            // that really is gone still gets it declared.
            let in_boot_hold = boot_hold_blocks(
                mode,
                self.final_attempt.load(Ordering::SeqCst),
                in_boot_hold(
                    mono_ms(),
                    boot_hold_origin(
                        self.started_ms,
                        self.recovery_started_ms.load(Ordering::SeqCst),
                    ),
                    boot_hold_ms(self.ownership.lease_ttl_ms(), self.boot_hold_override_ms),
                ),
            );
            let mut undecided_members: Vec<String> = Vec::new();
            let mut declared_applied: Vec<String> = Vec::new();
            let declared = declared_for_mode(&self.declared_gone.lock().unwrap(), mode);
            for member in &record.ensemble {
                self.beat_claim(dead, &mut beat, false).await?;
                let lease = self.ownership.read_node_lease(member).await;
                let lease_live = matches!(&lease, Ok(Some(lease)) if lease.expires_ms > now);
                let lease_long_dead = matches!(
                    &lease,
                    Ok(Some(lease)) if lease.expires_ms.saturating_add(grace_ms) < now
                );
                let lease_addr = match &lease {
                    Ok(Some(lease)) => Some(lease.addr.as_str()),
                    _ => None,
                };
                // A member that restarted onto a new address has not yet
                // replaced its lease record, which still names the dead
                // process's address, so the address it published for its boot
                // is asked first, then the lease's. Every request is signed
                // for the member, and only an answer that proves the member
                // is the one speaking counts, so a stranger on either address
                // changes nothing.
                let candidates =
                    candidate_addrs(member, lease_addr, self.read_boot_addr(member).await);
                // Judge seal and tail together at each address, in order,
                // until one supplies a complete fragment. The claim is beaten
                // between probes: one probe can take as long as two request
                // timeouts, and a member has more than one address.
                let mut fate = MemberFate::new(candidates.read_failed);
                for addr in &candidates.addrs {
                    // Forced: one probe can take two request timeouts, so the
                    // heartbeat is refreshed right before each, not on a
                    // schedule.
                    self.beat_claim(dead, &mut beat, true).await?;
                    fate.absorb(
                        probe_member(&self.transport, dead, record.epoch, member, addr).await,
                    );
                    if fate.witness {
                        break;
                    }
                }
                let declaration = apply_declaration(
                    declared.contains(member),
                    fate.witness,
                    lease_live,
                    lease.is_err() || candidates.read_failed,
                    fate.held_unread,
                );
                match declaration {
                    Declaration::Ignored => warn!(
                        dead,
                        member,
                        "the operator declared this member gone \
                         (CELLD_RECOVERY_GONE_MEMBERS), but it holds a complete \
                         fragment: using it and ignoring the declaration"
                    ),
                    Declaration::Held => warn!(
                        dead,
                        member,
                        "NOT applying the operator's declaration that this member is gone \
                         (CELLD_RECOVERY_GONE_MEMBERS): it proved it holds the fragment and \
                         only its tail could not be read; it stays undecided"
                    ),
                    Declaration::Unproven => warn!(
                        dead,
                        member,
                        "NOT applying the operator's declaration that this member is gone \
                         (CELLD_RECOVERY_GONE_MEMBERS): its lease or its published boot \
                         address could not be read, so nothing proves it expired or that \
                         it was asked at its current address"
                    ),
                    Declaration::Refused => warn!(
                        dead,
                        member,
                        "REFUSING the operator's declaration that this member is gone \
                         (CELLD_RECOVERY_GONE_MEMBERS): its lease is live"
                    ),
                    Declaration::Applied => {
                        warn!(
                            dead,
                            member,
                            "the operator declared this member permanently gone \
                             (CELLD_RECOVERY_GONE_MEMBERS) and it holds no complete \
                             fragment: counting it as absent"
                        );
                        declared_applied.push(member.clone());
                    }
                    Declaration::None => {}
                }
                if fate.witness {
                    complete_witnesses += 1;
                } else if declaration == Declaration::Applied {
                    // Conclusive by the operator's declaration.
                } else if declaration == Declaration::Unproven
                    || fate.undecided(lease_live, lease_long_dead, in_boot_hold)
                {
                    inconclusive += 1;
                    undecided_members.push(format!(
                        "{member}: {}",
                        undecided_reason(lease.is_err(), candidates.read_failed, &fate)
                    ));
                }
                if fate.discarded_rows > 0 {
                    warn!(
                        dead,
                        member,
                        rows = fate.discarded_rows,
                        "recovery discarded rows of a fragment other than the one it is recovering"
                    );
                }
                gather_member_rows(
                    member,
                    fate.entries,
                    &mut gathered,
                    &mut granted_marks,
                    &mut left_out,
                );
            }
            let members_ms = mono_ms().saturating_sub(pass_started);
            // `may_have_fleet_acks` was CASed before the epoch's first fleet
            // credit, so this marker without a complete witness means that
            // acked frames can be missing. If any member's state remains
            // inconclusive, keep failing loudly because its data can still
            // become readable. If every member is conclusive, declare the
            // bounded loss AS A RECORD: a permanent object beside the log
            // record stating what was unrecoverable, then proceed to the
            // drain and the seal. "Loss is a record, never a prompt." The
            // verdict rests on the members alone, so it is reached before
            // the bundle drain: a pass that must refuse to seal refuses
            // before it reads the session, not after.
            if complete_witnesses == 0 && may_have_fleet_acks && !record.ensemble.is_empty() {
                anyhow::ensure!(
                    inconclusive == 0,
                    "node-log recovery for {dead}: no complete true witness among {:?} and \
                     {inconclusive} member(s) undecided ({}); refusing to seal while \
                     member state remains unverified. If an undecided member is permanently \
                     gone (its disk is lost), restart this node with \
                     CELLD_RECOVERY_GONE_MEMBERS=<member> to declare it absent and let \
                     recovery record the loss",
                    record.ensemble,
                    undecided_members.join(", ")
                );
                let loss = loss_record(
                    dead,
                    record.epoch,
                    now,
                    &self.node,
                    &record.ensemble,
                    &declared_applied,
                );
                self.bucket
                    .put(
                        &format!("log/{dead}.e{}.loss.json", record.epoch),
                        serde_json::to_vec(&loss)?,
                    )
                    .await?;
                warn!(
                    dead,
                    epoch = record.epoch,
                    "declared bounded loss: no complete true witness for an active log; \
                     recovery record written"
                );
            }
            // The dead leader's un-drained bundles are bucket-durable
            // coverage that recovery folds into the per-cell prefixes —
            // one GET per bundle, sliced locally, the same idempotent
            // per-cell PUTs as the follower gather. This runs regardless
            // of the witness outcome: even a declared loss drains what
            // the bucket already holds. EVERY retained bundle, not only
            // the record epoch's: a live reconfiguration steps the epoch
            // behind a barrier that counts bundle coverage as tiered, so
            // rows can be durable only in a prior epoch's bundle — an
            // epoch filter here sealed them out of the per-cell layout
            // forever (the RecoveryEpochFilter tooth). What bounds this
            // gather to the true un-drained window is bundle GC deleting
            // covered bundles, not a filter that can orphan acked rows;
            // the covered-txid check in the upload still bounds the
            // uploads. Concurrent GETs: the profiling round measured the
            // serial gather at 89-112 s over ~1,300 bundles — the whole
            // outage.
            //
            // The bundles fold in WINDOWS of `RECOVERY_GATHER_WINDOW_BYTES`,
            // each read, uploaded per cell, and released before the next is
            // read, so the process holds one window of the session and not
            // the session (#957: the whole-session gather cost 0.95 GB of
            // process memory per GB of session and OOM-killed a 16 GB node
            // past a 40-minute session). Windows make the fold ORDER-
            // DEPENDENT where the whole-session gather was not: a window
            // raises the per-cell watermark to the last txid it uploads,
            // and every later window skips rows at or below it, which is
            // correct only if every later window's rows for a cell epoch
            // lie at or above that txid. Flush order guarantees this: the
            // shipper reads each cell from its durable txid upward, so
            // consecutive bundles carry adjacent ranges (a credited flush)
            // or a repeat that extends the earlier one (an uncredited
            // flush re-read from the same durable txid), and never a lower
            // range. Flush order is numeric (epoch, seq) order — a key sort
            // puts `e10-` before `e9-` — and the follower tails, the newest
            // acked rows of the current epoch, fold with the LAST window;
            // folded first, their txids would have raised the watermark
            // over every bundled row behind them and orphaned the session.
            let bundle_metas = self
                .bucket
                .list(&format!("log/{dead}/bundle/"))
                .await
                .with_context(|| format!("list retained recovery bundles for {dead}"))?;
            let bundles_read = bundle_metas.len();
            let window_bytes = RECOVERY_GATHER_WINDOW_BYTES;
            let windows = gather_windows(
                bundle_metas
                    .into_iter()
                    .map(|meta| (meta.location.as_ref().to_string(), meta.size))
                    .collect(),
                window_bytes,
            );
            let window_count = windows.len();
            // Loaded ahead of the first upload, as before the windows: a
            // session with nothing to fold costs no checkpoint listing.
            let mut progress: Option<recovery_progress::Progress> = None;
            let mut count = 0_usize;
            let mut bundles_ms = 0_u64;
            let mut upload_ms = 0_u64;
            let mut gathered_bytes = 0_u64;
            // The bits of the marks that only the followers held go into the
            // chunks before any row from their tails becomes a per-cell object.
            let mut bits_added_for = 0_usize;
            if let Some(session) = wire.session.as_ref() {
                crate::session_store::add_granted_bits(&self.bucket, &session.tag, &granted_marks)
                    .await?;
                bits_added_for = granted_marks.len();
            }
            // Whether the dead session rested on its marks: only `read` and `on`
            // do.
            let marks_matter = wire
                .session
                .as_ref()
                .is_some_and(|session| session.mode != crate::session::Mode::Shadow);
            let mut tail = Some(std::mem::take(&mut gathered));
            for (index, window) in windows.into_iter().enumerate() {
                let fetch_started = mono_ms();
                let fetches = window.into_iter().map(|key| {
                    let bucket = self.bucket.clone();
                    async move {
                        let fetched = bucket
                            .get(&key)
                            .await
                            .with_context(|| format!("read retained recovery bundle {key}"))?;
                        let (bytes, _) = fetched
                            .ok_or_else(|| anyhow!("listed recovery bundle {key} disappeared"))?;
                        anyhow::Ok((key, bytes))
                    }
                });
                let mut fetches = futures_util::stream::iter(fetches)
                    .buffer_unordered(RECOVERY_UPLOAD_CONCURRENCY);
                while let Some(fetched) = futures_util::StreamExt::next(&mut fetches).await {
                    self.beat_claim(dead, &mut beat, false).await?;
                    let (key, bytes) = fetched?;
                    let rows = celld_ltx::bundle::decode_rows(&bytes)
                        .with_context(|| format!("decode retained recovery bundle {key}"))?;
                    match celld_ltx::bundle::decode_marks(&bytes) {
                        Ok(marks) => granted_marks.extend(marks),
                        // The rows are what recovery is for. Marks only matter to a
                        // session that rests on them (`read` and `on`); any other
                        // recovers the rows, counts the bundle, and goes on.
                        Err(error) if !marks_matter => {
                            crate::session::note_marks_unreadable(&key, &error);
                        }
                        Err(error) => {
                            return Err(error)
                                .with_context(|| format!("decode the marks of bundle {key}"));
                        }
                    }
                    let (rows, aside) = split_bundle_rows(rows, &key);
                    left_out.extend(aside.into_iter().map(|row| (format!("bundle {key}"), row)));
                    for row in rows {
                        let payload = celld_ltx::bundle::slice(&bytes, &row)
                            .with_context(|| format!("read a row from recovery bundle {key}"))?;
                        gathered
                            .entry((row.cell, row.cell_epoch, row.txid))
                            .or_insert_with(|| payload.to_vec());
                    }
                }
                drop(fetches);
                if index + 1 == window_count {
                    // The same bytes under the same key wherever a row is
                    // held; the follower's copy stays the one uploaded, as
                    // it was when the whole session folded at once.
                    for (key, bytes) in tail.take().into_iter().flatten() {
                        gathered.insert(key, bytes);
                    }
                }
                bundles_ms += mono_ms().saturating_sub(fetch_started);
                let held: u64 = gathered.values().map(|bytes| bytes.len() as u64).sum();
                gathered_bytes += held;
                // Skip rows the drain points already folded into the
                // per-cell prefix: one listing per cell bounds uploads to
                // the true un-drained tail, so recovery cost tracks the
                // flush window, not the epoch's age. LTX TXIDs are
                // contiguous per epoch, so coverage up to the listed
                // maximum is coverage of everything at or below it. Cells
                // drive concurrently — the sequential version cost the lab
                // ~47 s for 180 entries — while rows within a cell stay
                // ordered; any failure aborts the pass before the record
                // can seal.
                // The marks of the bundles of this window join the bits too, before
                // any row of these bundles becomes a per-cell object, and an
                // update that cannot be confirmed stops the uploads.
                if let Some(session) = wire.session.as_ref() {
                    if granted_marks.len() != bits_added_for {
                        crate::session_store::add_granted_bits(
                            &self.bucket,
                            &session.tag,
                            &granted_marks,
                        )
                        .await?;
                        bits_added_for = granted_marks.len();
                    }
                }
                if gathered.is_empty() {
                    continue;
                }
                let upload_started = mono_ms();
                if progress.is_none() {
                    progress =
                        Some(recovery_progress::Progress::load(self, dead, &mut beat).await?);
                }
                let loaded = progress
                    .as_mut()
                    .expect("the progress record is loaded before the first upload");
                count += self
                    .upload_gathered(
                        std::mem::take(&mut gathered),
                        Some((dead, &mut beat, loaded)),
                    )
                    .await?;
                upload_ms += mono_ms().saturating_sub(upload_started);
            }
            // Those rows are acknowledged writes that this recovery cannot
            // apply. The seal goes ahead with every other row, but it is not
            // a clean one: a permanent record beside the log record lists
            // what was left out, as the loss record does for a lost witness.
            // It is written once every row has been gathered, rows of the
            // bundles too, and before the session is sealed.
            if !left_out.is_empty() {
                error!(
                    dead,
                    epoch = record.epoch,
                    rows = left_out.len(),
                    "recovery will seal this log without {} row(s) that name no cell; \
                     they are listed in its set-aside record",
                    left_out.len()
                );
                write_set_aside_record(&self.bucket, dead, record.epoch, &self.node, &left_out)
                    .await?;
            }
            // The dead session's header and chunks are sealed after the gather
            // and before its log record is marked sealed.
            if let Some(session) = wire.session.as_ref() {
                crate::session_store::seal_session(
                    &self.bucket,
                    &session.tag,
                    &BTreeSet::new(),
                    &granted_marks,
                )
                .await?;
            }
            // The tail is uploaded and the session sealed: leave the proof
            // that outlives the lease record, so followers may drop their
            // copies even after a successor generation took the lease.
            self.bucket
                .put(
                    &recovered_marker_key(dead),
                    serde_json::to_vec(&serde_json::json!({
                        "session": dead,
                        "recovered_at_ms": crate::ownership_store::now_ms(),
                        "recovered_by": self.node,
                    }))?,
                )
                .await?;
            // The record is re-read for the token the beats moved.
            let mut sealed = false;
            for _ in 0..3 {
                let Some(current) = read_record(&self.bucket, dead).await? else {
                    return Ok(());
                };
                if current.record.state == LogState::Sealed {
                    return Ok(());
                }
                anyhow::ensure!(
                    log_tier::recovery_claimed_by(&current.record, &self.node),
                    "node-log recovery for {dead} was taken over by another node"
                );
                let Some(done) = log_tier::finish_recovery(&current.record, record.tiered) else {
                    break;
                };
                if write_dead_record(
                    &self.bucket,
                    dead,
                    &current.wire,
                    &done,
                    current.may_have_fleet_acks,
                    &current.token,
                )
                .await?
                .is_some()
                {
                    sealed = true;
                    break;
                }
            }
            if sealed {
                info!(
                    dead,
                    entries = count,
                    pass = _attempt,
                    members_ms,
                    bundles_read,
                    windows = window_count,
                    gathered_bytes,
                    bundles_ms,
                    upload_ms,
                    total_ms = mono_ms().saturating_sub(pass_started),
                    "node log recovered and sealed"
                );
                return Ok(());
            }
        }
        Err(anyhow!("node-log recovery for {dead} lost every CAS race"))
    }

    /// The takeover interlock: may this cell's takeover treat the bucket as
    /// complete? Runs before the restore reads or seals anything. `prior`
    /// arrives through the decision core's Claim, so an acquire confirmed by
    /// reconciliation names the displaced owner exactly like one confirmed
    /// by the CAS response — the v0 ambiguous-CAS window is closed. `None`
    /// means the consumed record was released or absent, which the release
    /// path already proved durable. Absence of a log record is a proof (the
    /// node never acked past the bucket); a sealed record means recovery
    /// already ran; anything else runs it now.
    pub async fn ensure_recovered(&self, prior: Option<&str>) -> anyhow::Result<()> {
        self.ensure_predecessors_recovered().await?;
        let Some(prior) = prior else {
            return Ok(());
        };
        if prior == self.node {
            return Ok(());
        }
        // ONE rule for every cold path, at the cost of ONE read the core
        // usually already performed: before restoring a cell last owned
        // by node X, X's folded log state must be sealed or absent. The
        // lease record holds at most one session's state — recovery-
        // before-install is what keeps a predecessor's Open state from
        // being replaced unrecovered — so a single GET decides.
        let mut folded = read_record(&self.bucket, prior).await?;
        if folded.is_none() {
            // No folded log is not yet proof; the lease itself decides.
            seal_absent_log(&self.bucket, prior).await?;
            folded = read_record(&self.bucket, prior).await?;
        }
        let session = folded
            .as_ref()
            .map(|folded| format!("{prior}/{}", folded.wire.generation));
        match log_tier::takeover_gate(folded.as_ref().map(|folded| &folded.record)) {
            log_tier::TakeoverGate::BucketComplete => {}
            log_tier::TakeoverGate::RecoverFirst => {
                self.recover_as(
                    &session.expect("a record implies a session"),
                    RecoverMode::Boot,
                )
                .await?
            }
        }
        Ok(())
    }

    fn shipper_batch_in_flight(shipper: &FleetShipper) -> bool {
        shipper.outstanding.load(Ordering::SeqCst) > 0
    }

    /// Seal the session's header and chunks when it has no log to seal. A
    /// failure leaves them open for the next process to seal.
    async fn seal_session_without_log(&self) {
        if let Some(session) = crate::session::current() {
            if let Err(error) = session.seal(&self.bucket).await {
                warn!(%error, "node-log close: the session could not be sealed");
            }
        }
    }

    /// The graceful-shutdown drain point: stop fleet acks, wait for the
    /// ticking bundle loop to tier what was shipped, then seal our own
    /// record. The next incarnation finds Sealed and opens a fresh epoch
    /// with no gather at all — without this, a routine restart hands
    /// recovery a whole epoch of already-drained bundles to re-fold.
    /// Best-effort: any failure leaves the record Open, and recovery
    /// does what it always does.
    pub async fn close_gracefully(&self) {
        let shipper = {
            let mut transition = self.live_log.lock().await;
            if !transition.begin_quiescing() {
                return;
            }
            // Quiesce the sink before degrading the shipper. The lifecycle
            // guard makes both decisions visible before any maintenance or
            // first-ack transition can enter its publication section.
            self.closing.store(true, Ordering::SeqCst);
            self.inner.lock().unwrap().clone()
        };
        let Some(shipper) = shipper else {
            // No shipper: this session never acknowledged past the bucket, so
            // no row is left for a gather and nothing gates the seal of its
            // header and chunks. A sealed header says that every acknowledged
            // row is a per-cell object, which holds here trivially.
            self.seal_session_without_log().await;
            return;
        };
        shipper.degrade("graceful shutdown");
        for _ in 0..50 {
            if self.ltx.all_shipped_tiered() {
                break;
            }
            crate::asyncrt::sleep(std::time::Duration::from_millis(200)).await;
        }
        for _ in 0..30 {
            if !self.flush_in_flight.load(Ordering::SeqCst) {
                break;
            }
            crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
        }
        let transition = self.live_log.lock().await;
        debug_assert!(!transition.is_running());
        // eprintln, not tracing: this runs on the way out of the process,
        // and buffered stdout may never flush before exit.
        let Some(current) = transition.current() else {
            eprintln!("node-log close: no folded log; nothing to seal");
            // No log means no acknowledgement past the bucket (see above).
            self.seal_session_without_log().await;
            return;
        };
        let Ok(record) = log_from_wire(&current) else {
            eprintln!("node-log close: folded log unreadable; left as is");
            return;
        };
        let may_have_fleet_acks = current.may_have_fleet_acks;
        // "Tiered" includes bundle coverage, but a sealed
        // record tells every future recovery there is nothing to gather —
        // so the seal requires every acked row as a per-cell object. The
        // barrier is the RETAINED BUNDLE SCAN, not a cell counter: the
        // gate's synced_seq is advanced by bundle credits (it must be —
        // it is the ack counter), so the old all_synced_per_cell check
        // never actually demanded the per-cell layout, and the class-A
        // hour sealed 1,300 acked rows into orphanhood behind epoch 156.
        // An Open record is always safe: the next incarnation's recovery
        // drains the bundles.
        // The first per-cell object of a cell that the session granted is held until
        // the grant is in a chunk: write the chunks first, which releases those
        // uploads, and look again for as long as they are still on their way.
        let mut tails_tiered = false;
        let mut uncovered_rows = None;
        let mut uncovered_cells: Option<Vec<(String, u64)>> = None;
        let looks = close_looks(crate::session::current().is_some());
        let deadline = mono_ms().saturating_add(looks.budget_ms);
        if looks.attempts == 1 && looks.budget_ms == 0 {
            // No session: one look, as the close has always taken it.
            tails_tiered = self.ltx.all_tails_tiered();
            if tails_tiered {
                uncovered_rows = self
                    .uncovered_bundle_rows()
                    .await
                    .ok()
                    .map(|uncovered| uncovered.len());
            }
        } else {
            for attempt in 0..looks.attempts {
                // Every wait of the loop is under the one deadline: a store that
                // answers slowly cannot take the close past its budget.
                if let Some(session) = crate::session::current() {
                    match within(deadline, session.checkpoint(&self.bucket)).await {
                        Some(Err(error)) => {
                            warn!(%error, "node-log close: the session could not write its chunks");
                        }
                        Some(Ok(())) => {}
                        None => {
                            warn!("node-log close: the budget ended while the session wrote its chunks");
                            break;
                        }
                    }
                }
                tails_tiered = self.ltx.all_tails_tiered();
                let Some(scanned) = within(deadline, self.uncovered_bundle_rows()).await else {
                    uncovered_rows = None;
                    warn!("node-log close: the budget ended while the bundles were scanned");
                    break;
                };
                uncovered_rows = match scanned {
                    Ok(uncovered) => {
                        if attempt + 1 == looks.attempts || (tails_tiered && uncovered.is_empty()) {
                            for (cell, epoch, txid) in uncovered.keys().take(3) {
                                let facts = crate::session::current().and_then(|session| {
                                    let counter = session.own_counter_of_scope(cell)?;
                                    Some((
                                        session.is_granted(counter),
                                        session.is_checkpointed(counter),
                                    ))
                                });
                                debug!(
                                    cell = %cell,
                                    epoch,
                                    txid,
                                    ?facts,
                                    watermarks = ?self.ltx.watermarks(cell, *epoch),
                                    "node-log close: a row of the bundles is not in its cell's objects"
                                );
                            }
                        }
                        uncovered_cells = Some(
                            uncovered
                                .keys()
                                .map(|(cell, epoch, _)| (cell.clone(), *epoch))
                                .collect::<BTreeSet<_>>()
                                .into_iter()
                                .collect(),
                        );
                        Some(uncovered.len())
                    }
                    Err(_) => None,
                };
                if let Some(cells) = &uncovered_cells {
                    // The rows of a cell that no per-cell object covers are put there by
                    // the direct pass that a handoff runs, with the grants in their chunks.
                    let left = deadline.saturating_sub(mono_ms());
                    let wait = std::time::Duration::from_millis(left.min(10_000));
                    let synced = futures_util::stream::iter(cells.iter().cloned())
                        .for_each_concurrent(16, |(cell, epoch)| async move {
                            self.ltx.sync_wait(&cell, epoch, wait).await;
                        });
                    if within(deadline, synced).await.is_none() {
                        break;
                    }
                }
                if tails_tiered && uncovered_rows == Some(0) {
                    if attempt > 0 {
                        debug!(attempt, "node-log close: the per-cell layout is complete");
                    }
                    break;
                }
                if within(
                    deadline,
                    crate::asyncrt::sleep(std::time::Duration::from_millis(250)),
                )
                .await
                .is_none()
                {
                    break;
                }
            }
        }
        let per_cell_complete = tails_tiered && uncovered_rows == Some(0);
        if !log_tier::graceful_seal_allowed(
            &record,
            shipper.epoch,
            Self::shipper_batch_in_flight(&shipper),
            per_cell_complete,
        ) {
            eprintln!(
                "node-log close: not sealable (record epoch {} state {:?}, shipper epoch {}, batch in flight {}, per-cell layout complete {per_cell_complete}: tails tiered {tails_tiered}, uncovered bundle rows {uncovered_rows:?}); record left open",
                record.epoch,
                record.state,
                shipper.epoch,
                Self::shipper_batch_in_flight(&shipper)
            );
            return;
        }
        // The seal of the session's header and chunks comes before the log is
        // marked sealed. A failure leaves both open for the next process.
        if let Some(session) = crate::session::current() {
            if let Err(error) = session.seal(&self.bucket).await {
                warn!(%error, "node-log close: the session could not be sealed");
                return;
            }
        }
        let sealed = log_tier::LogRecord {
            state: LogState::Sealed,
            ..record
        };
        match transition
            .write(Some(log_to_wire(&sealed, may_have_fleet_acks)))
            .await
        {
            Ok(()) => eprintln!("node-log close: sealed epoch {}", sealed.epoch),
            Err(error) => eprintln!("node-log close: seal not durable: {error:#}"),
        }
    }

    /// Publish the address this process serves follower seal and tail
    /// requests on, ahead of `recover_self`.
    ///
    /// Each attempt reads the record afresh and swaps on the etag it read, so
    /// a late write of a dead process loses; a lost swap re-reads and swaps
    /// again until this boot's own address stands. A failed write is retried
    /// with backoff for the length of the boot ladder. If it still has not
    /// landed, the boot continues (with a warning) only when its address is
    /// the one its lease record already names, which peers use; at any other
    /// address, or when the lease cannot be read, this returns an error and
    /// the boot aborts rather than run where no peer can find its follower
    /// disk.
    pub async fn publish_boot_addr(&self, addr: &str) -> anyhow::Result<()> {
        let ttl_ms = self.ownership.lease_ttl_ms();
        let started = mono_ms();
        let budget_ms = final_attempt_start_ms(ttl_ms);
        let mut backoff = std::time::Duration::from_millis(500);
        let failure = loop {
            let boot_at_ms = crate::ownership_store::now_ms();
            match publish_boot_addr_to(&self.bucket, &self.node, &self.session, addr, boot_at_ms)
                .await
            {
                Ok(()) => return Ok(()),
                Err(error) => {
                    if mono_ms().saturating_sub(started) >= budget_ms {
                        break error;
                    }
                    warn!(%error, "could not publish the boot address; retrying");
                    crate::asyncrt::sleep(backoff).await;
                    backoff = (backoff * 2).min(std::time::Duration::from_secs(5));
                }
            }
        };
        // Peers find this node by its lease address until its install. Only a
        // node whose address is unchanged can run unpublished.
        let lease = self.ownership.read_node_lease(&self.node).await;
        let lease_addr = match &lease {
            Ok(Some(lease)) => Some(lease.addr.as_str()),
            _ => None,
        };
        if unpublished_boot_may_continue(lease_addr, lease.is_ok(), addr) {
            warn!(%failure, "could not publish the boot address; peers use the unchanged lease address");
            Ok(())
        } else {
            Err(failure.context(format!(
                "could not publish this node's new address {addr}, which differs from its \
                 lease record's: peers could not recover from it"
            )))
        }
    }

    /// The address `node` published for its boot. An error leaves the member
    /// undecided: a failed read is not an absent address.
    async fn read_boot_addr(&self, node: &str) -> anyhow::Result<Option<String>> {
        let Some((bytes, _)) = self.bucket.get(&boot_addr_key(node)).await? else {
            return Ok(None);
        };
        Ok(decode_boot_addr(node, &bytes))
    }

    /// Startup: recover every predecessor session's open log — their
    /// acked tails may sit on our old followers or our own staged files,
    /// and nothing may ack against a fresh ensemble until those tails are
    /// in the bucket. Our own session's record cannot exist yet, so this
    /// is ordinary dead-session recovery under other keys.
    ///
    /// `final_attempt` is whether the boot ladder ends with this attempt: only
    /// then can a long-dead, unreachable member be judged gone (and the hold
    /// has elapsed as well), whatever wall time the earlier attempts spent.
    pub async fn recover_self(&self, final_attempt: bool) -> anyhow::Result<()> {
        self.final_attempt
            .store(final_attempt, std::sync::atomic::Ordering::SeqCst);
        self.ensure_predecessors_recovered().await
    }

    /// Is the fleet tier serving acknowledgements?
    ///
    /// One follower is the floor, not two. Recruitment still takes two, so a
    /// healthy fleet holds three copies; the floor is what the ensemble may
    /// shrink to and keep acknowledging, which is the shape an in-sync replica
    /// set has: Kafka recruits a replication factor and serves while at least
    /// `min.insync.replicas` are in sync, canonically three and two.
    ///
    /// Two copies is where surviving the loss of the leader begins, and the
    /// bucket upload races every fleet acknowledgement regardless. Requiring
    /// two followers put the fast tier one node past the guarantee that
    /// matters, and made a single eviction on a three-node fleet drop every
    /// acknowledgement to the bucket, because the ensemble fell under the
    /// floor with nothing left to recruit.
    /// Say that the fleet posture is requested and not achieved, at most
    /// once every five minutes.
    ///
    /// Silence is the failure that costs the most here. `log ensemble
    /// degraded` fires only when an ensemble that existed was lost, so a node
    /// that never formed one said nothing, and a single-node fleet ran the
    /// default fleet posture on bucket acknowledgements forever with no line
    /// explaining the latency or naming the fix.
    ///
    /// The two cases differ. No live peer is an ordinary single-node fleet and
    /// the message is an invitation: a second node acknowledges from a
    /// follower's disk instead of a storage round trip. Live peers that are
    /// all ineligible is a fault the operator can act on.
    fn report_fleet_shortfall(&self, live_peers: usize, removed: Removed, now_ms: u64) {
        const REPORT_INTERVAL_MS: u64 = 300_000;
        let last = match self.shortfall_logged_ms.load(Ordering::SeqCst) {
            0 => None,
            stamp => Some(stamp),
        };
        let Some(shortfall) =
            log_tier::fleet_shortfall(live_peers, now_ms, last, REPORT_INTERVAL_MS)
        else {
            return;
        };
        self.shortfall_logged_ms.store(now_ms, Ordering::SeqCst);
        match shortfall {
            log_tier::Shortfall::NoPeer => info!(
                live_peers,
                "fleet durability requested and no peer is available; writes \
                 wait for the bucket. A second node acknowledges a write when \
                 its follower holds it on disk, which is much faster"
            ),
            log_tier::Shortfall::NoEligiblePeer => warn!(
                live_peers,
                draining = removed.draining,
                sitting_out_after_failed_append = removed.sitting_out,
                quarantined_for_incapability = removed.quarantined,
                "fleet durability requested and no peer is eligible; writes \
                 wait for the bucket. Every live peer is draining, sitting \
                 out after a failed append, or quarantined for incapability, \
                 as counted here"
            ),
        }
    }

    /// Followers in the installed ensemble, whether or not it is active.
    fn ensemble_width(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |shipper| shipper.members.len())
    }

    pub fn healthy(&self) -> bool {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|shipper| shipper.is_active() && !shipper.members.is_empty())
    }

    /// Whether the installed ensemble can be expected to prove a mark: it is
    /// active and has outlived [`PROVING_SETTLE_MS`]. A member that is gone
    /// but whose lease has not expired fails the first append of every ensemble
    /// that names it, a second or less after the ensemble opens, so a mark
    /// taken by a younger ensemble would not be proven.
    pub fn proving(&self) -> bool {
        self.inner.lock().unwrap().as_ref().is_some_and(|shipper| {
            shipper.is_active()
                && !shipper.members.is_empty()
                && mono_ms().saturating_sub(shipper.installed_ms) >= PROVING_SETTLE_MS
        })
    }

    /// The members of the installed ensemble, each with the generation of the
    /// process that the ensemble named when it was built; empty without an
    /// active shipper. What the ship loop checks every round, so what the grant
    /// gate must check too.
    pub fn installed_members(&self) -> Vec<(String, String)> {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .filter(|shipper| shipper.is_active())
            .map(|shipper| {
                shipper
                    .members
                    .iter()
                    .map(|member| (member.node.clone(), member.generation.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Form the ensemble again when a member of it restarted. The lease of such a
    /// member names a new process, so no mark can be proven through it, and when
    /// nothing is appended nothing fails to say so: the grant gate finds it when a
    /// grant is asked and leaves the member here. A shipper that still names the
    /// old process is degraded, and the posture repair that follows takes the
    /// members from the leases as they are now.
    pub fn degrade_replaced_members(&self) {
        let replaced = self.ownership.take_replaced_members();
        if replaced.is_empty() {
            return;
        }
        let inner = self.inner.lock().unwrap();
        let Some(shipper) = inner.as_ref() else {
            return;
        };
        if shipper.members.iter().any(|member| {
            replaced
                .iter()
                .any(|(node, generation)| *node == member.node && *generation == member.generation)
        }) {
            shipper.degrade("a member restarted");
        }
    }

    fn shutdown_local_fallback(&self) {
        self.task_stop.request_stop();
        self.closing.store(true, Ordering::SeqCst);
        if let Some(shipper) = self.inner.lock().unwrap().take() {
            shipper.degrade("local durability shutdown");
        }
    }

    /// One ensemble-maintenance pass: if the shipper is absent, degraded,
    /// or under-strength while better peers exist, rebuild it. The order is
    /// the model's reconfiguration discipline, enforced against live
    /// uploads: deactivate (acks fall to the bucket), drain until every
    /// shipped frame is tiered (the force-tier barrier — old fragments
    /// become garbage), CAS the record at the next epoch, then install the
    /// new shipper. A lost CAS leaves us at bucket posture; the next pass
    /// re-reads and retries.
    pub async fn maintain(&self) -> anyhow::Result<()> {
        // Avoid every remote read after local ownership has ended. Shutdown
        // can still race a pass after this check, so publication has a second
        // check under the lifecycle transition below.
        if self.task_stop.is_stopped() {
            return Ok(());
        }
        // A healthy ensemble below the recruitment target still reads peers.
        // Returning on `healthy` alone kept a one-follower ensemble at one
        // forever, because one follower is healthy: a third node that was not
        // live when the ensemble formed never joined, and the acknowledged
        // tail had one witness on a three-node fleet (denoland/celld#245).
        // The width check below returns before any change when no further
        // peer is eligible, so the cost is one peer listing per tick.
        if self.healthy() && self.ensemble_width() >= RECRUIT_FOLLOWERS {
            return Ok(());
        }
        // Self-suspicion parks recruitment: opening epochs into our own
        // partition churns records and proves nothing. Any successful
        // peer response lifts it.
        if self.suspect_self.load(Ordering::SeqCst) {
            return Ok(());
        }
        let peers = self.ownership.read_capacity_peers().await?;
        let lease_ttl_ms = self.ownership.lease_ttl_ms();
        // `live_peers` is kept apart from the filters: a fleet with no peer at
        // all is a different message from a fleet whose peers are all
        // ineligible, and an operator needs to be told which one they have.
        let (members, removed, live_peers) = select_members(
            &self.health.lock().unwrap(),
            &self.node,
            peers,
            crate::ownership_store::now_ms(),
            mono_ms(),
            lease_ttl_ms,
        );
        let mono = mono_ms();
        // The peers were read before this pass waits for the transition and
        // the drain barrier. Read them again here, outside the guard (the
        // guard is what a graceful close needs, and a store read can be slow),
        // and end the pass if a selected member started draining or its lease
        // lapsed. Each selected member is checked on its own: another peer
        // recovering or a different read order does not matter, because the
        // pass publishes the members it selected.
        // A pass that cannot publish skips the read: the current ensemble is
        // active and the selection is no larger than it, which the guarded
        // check below would end anyway.
        let cannot_publish =
            self.inner.lock().unwrap().as_ref().is_some_and(|current| {
                current.is_active() && members.len() <= current.members.len()
            });
        if cannot_publish {
            // The unguarded look can be stale: a degrade in between must
            // still reach the repair below. Confirm under the guard, which
            // the repair check also takes, and take the shortcut only if the
            // ensemble is still active and no narrower than the selection.
            let transition = self.live_log.lock().await;
            let still = !transition.is_running()
                || self.inner.lock().unwrap().as_ref().is_some_and(|current| {
                    current.is_active() && members.len() <= current.members.len()
                });
            drop(transition);
            if still {
                return Ok(());
            }
        }
        if !members.is_empty() {
            let fresh = self.ownership.read_capacity_peers().await?;
            let now = crate::ownership_store::now_ms();
            let health = self.health.lock().unwrap();
            if !members.iter().all(|member| {
                member_still_published_eligible(member, &fresh, now)
                    && member_locally_eligible(&health, member, now, mono_ms())
            }) {
                info!("a recruited peer became ineligible; selecting again");
                return Ok(());
            }
        }
        // Peer discovery is intentionally outside the transition guard.
        // Recheck the lifecycle after that await, then keep the snapshot,
        // publication, and successor installation in one critical section.
        let transition = self.live_log.lock().await;
        if !transition.is_running() {
            return Ok(());
        }
        {
            let inner = self.inner.lock().unwrap().clone();
            if let Some(current) = inner {
                // Same strength available: nothing to improve.
                if current.is_active() && members.len() <= current.members.len() {
                    return Ok(());
                }
                // Deactivate first: acks fall to the bucket and pacing
                // stops, so the drain below converges.
                current.degraded.store(true, Ordering::SeqCst);
                // The reconfiguration barrier is a core decision: a batch
                // between capture and credit is invisible to the coverage
                // counters, and every fleet-shipped frame must be
                // bucket-covered before the old fragments become
                // abandonable. Wait it out; the next tick retries.
                if !log_tier::may_reconfigure(
                    current.outstanding.load(Ordering::SeqCst) > 0,
                    self.ltx.all_fragment_rows_tiered(),
                ) {
                    return Ok(());
                }
            }
        }
        if members.is_empty() {
            self.report_fleet_shortfall(live_peers, removed, mono);
            return Ok(());
        }
        if !self.ltx.all_fragment_rows_tiered() {
            return Ok(()); // re-checked: the drain may regress between locks
        }
        let ensemble: BTreeSet<String> = members.iter().map(|member| member.node.clone()).collect();
        // The in-process folded state IS the record (single lease writer):
        // no bucket read, and no CAS-lost re-read loop — the only
        // concurrent mutation is a peer's recovery of our EXPIRED lease,
        // and then our renewals stop applying and write_own_log fails.
        let prior = transition
            .current()
            .as_ref()
            .map(log_from_wire)
            .transpose()?;
        let step = log_tier::maintain_step(prior.as_ref());
        let record = match step {
            log_tier::MaintainStep::CreateFresh => log_tier::create_record(ensemble.clone(), 0)
                .ok_or_else(|| anyhow!("empty ensemble"))?,
            log_tier::MaintainStep::Wait => return Ok(()),
            // v0 tiers per cell, so the record's tiered offset stays 0
            // and the drain barrier above is what makes the old
            // fragments abandonable — the same precondition
            // plan_reconfigure encodes for the bundle tier. The reopen
            // healing pass is deleted with the per-session key: a
            // within-session reopen sits behind the drain barrier (every
            // shipped row tiered), and a new session recovers its
            // predecessors before its first open, so no reopen can strand
            // bundle rows behind a record it never owned.
            log_tier::MaintainStep::Reopen(epoch) => log_tier::LogRecord {
                epoch,
                ensemble: ensemble.clone(),
                tiered: 0,
                state: LogState::Open,
                claimant: None,
                claimed_ms: None,
            },
        };
        // A fresh epoch has no fleet acknowledgements: `may_have_fleet_acks`
        // flips through the lease chain before its first fleet credit. The
        // open itself rides an immediate renewal; a failure means our lease
        // is not applying and the posture stays bucket.
        // Keep this check under the transition guard and immediately before
        // the remote write. A pass stopped before this point cannot publish.
        // A write admitted here can finish after fallback, so dead-session
        // recovery remains responsible for that remote Open record.
        if self.task_stop.is_stopped() {
            return Ok(());
        }
        // Under the guard only local state is consulted: a member whose
        // process failed an append while this pass waited must not be
        // published. The next tick selects again.
        {
            let health = self.health.lock().unwrap();
            let now = crate::ownership_store::now_ms();
            if !members
                .iter()
                .all(|member| member_locally_eligible(&health, member, now, mono_ms()))
            {
                info!("a recruited peer became ineligible before the ensemble was published; selecting again");
                return Ok(());
            }
        }
        transition.write(Some(log_to_wire(&record, false))).await?;
        info!(
            epoch = record.epoch,
            members = ?record.ensemble,
            generations = ?members
                .iter()
                .map(|member| (member.node.as_str(), member.generation.as_str()))
                .collect::<Vec<_>>(),
            "log ensemble open; fleet acks enabled"
        );
        {
            let mut health = self.health.lock().unwrap();
            health.reset();
            for member in &members {
                health.activate(&member.node, &member.generation);
            }
        }
        // An unset override selects the adaptive deadline; a set value is
        // the lab's fixed override, and 0 disables hedging entirely.
        let hedge = match crate::env_vars::optional::<u64>("CELLD_LOG_HEDGE_MS")
            .ok()
            .flatten()
        {
            Some(ms) => HedgeMode::Fixed(ms),
            None => HedgeMode::Adaptive,
        };
        // Local shutdown publishes stop before it takes `inner`. Keep the
        // stop recheck and successor installation under that same mutex: an
        // install that wins is removed by shutdown, and an install that loses
        // cannot resurrect a shipper or its member lanes afterward.
        let mut installed = self.inner.lock().unwrap();
        if self.task_stop.is_stopped() {
            return Ok(());
        }
        // The stream window (the stream-window design): a nonzero
        // CELLD_LOG_WINDOW is the appends-per-lane bound and takes over the
        // ship loop's depth; zero keeps the round pipeline unchanged.
        let window = crate::env_vars::optional::<u64>("CELLD_LOG_WINDOW")
            .ok()
            .flatten()
            .unwrap_or(0);
        let byte_cap = crate::env_vars::optional::<u64>("CELLD_LOG_WINDOW_BYTES")
            .ok()
            .flatten()
            .unwrap_or(8 * 1024 * 1024);
        let stream = (window > 0)
            .then(|| Arc::new(StreamWindow::new(window, byte_cap.max(1), members.len())));
        // The ordered stream transport (the ordered-transport design)
        // ships dark: an unset or "http" value keeps the one-shot lanes.
        let stream_transport = crate::env_vars::value("CELLD_LOG_TRANSPORT")
            .ok()
            .flatten()
            .is_some_and(|value| value == "stream");
        let pipeline = if window > 0 {
            window as usize
        } else {
            crate::env_vars::positive_or("CELLD_LOG_PIPELINE", 4_usize).unwrap_or(4)
        };
        let mut lanes = Vec::with_capacity(members.len());
        for (index, member) in members.iter().enumerate() {
            let (send, receive) = tokio::sync::mpsc::unbounded_channel();
            self.child_tasks.spawn_owned(
                "node_log_member_lane",
                member_lane(
                    member.clone(),
                    self.transport.clone(),
                    self.policy.clone(),
                    self.health.clone(),
                    LaneTuning {
                        hedge,
                        stream: stream.clone().map(|window| (window, index)),
                        stream_transport,
                    },
                    receive,
                    self.task_stop.clone(),
                ),
            );
            lanes.push(send);
        }
        *installed = Some(Arc::new(FleetShipper {
            // The wire leader identity IS the session string: followers key
            // fragments and seal marks by it, so a restarted process's
            // appends can never collide with its predecessor's fragments.
            node: self.session.clone(),
            transport: self.transport.clone(),
            record: record.clone(),
            live_log: self.live_log.clone(),
            activated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            epoch: record.epoch,
            members,
            lanes,
            pipeline,
            seq: std::sync::atomic::AtomicU64::new(0),
            degraded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            outstanding: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            policy: self.policy.clone(),
            stream,
            installed_ms: mono_ms(),
        }));
        // The successor record and its in-memory shipper form one state
        // transition. Keep shutdown excluded until both values are visible.
        drop(transition);
        Ok(())
    }
}

impl NodeLogManager {
    /// Bundle GC: delete a bundle object once every row it carries is
    /// covered by the per-cell layout. The watermark is what keeps
    /// recovery's whole-prefix gather bounded to the true un-drained
    /// window without an epoch filter that could orphan acked rows — a
    /// bundle is deletable exactly when nothing could ever need to gather
    /// it. Bounded per tick; rows come from the in-memory index when this
    /// incarnation wrote the bundle, one GET otherwise. An unreadable
    /// bundle is never deleted on a guess: it stays, and stays cheap.
    /// Every retained bundle row above its (cell, epoch) per-cell
    /// covered watermark — the rows a sealed record would ORPHAN. The
    /// graceful seal refuses while any exist, and the reopen path folds
    /// them per-cell first (the healing pass). The previous barrier sealed
    /// over exactly this set: `all_synced_per_cell` counted
    /// bundle credits (the gate's counter must), so the old barrier
    /// never actually demanded the per-cell layout.
    pub async fn uncovered_bundle_rows(
        &self,
    ) -> anyhow::Result<BTreeMap<(String, u64, u64), Vec<u8>>> {
        self.uncovered_bundle_rows_for(None).await
    }

    /// The same scan bounded to one cell. The reactivation fold uses the
    /// complete process-session membership index, so it does not list the
    /// bundle prefix or read a bundle that cannot contain the named cell.
    async fn uncovered_bundle_rows_for(
        &self,
        only_cell: Option<&str>,
    ) -> anyhow::Result<BTreeMap<(String, u64, u64), Vec<u8>>> {
        let prefix = format!("log/{}/bundle/", self.session);
        let mut uncovered: BTreeMap<(String, u64, u64), Vec<u8>> = BTreeMap::new();
        // The index first, GETs only for the misses, and those
        // concurrently: the first cut GET every retained bundle serially
        // and blew systemd's stop budget — the graceful close timed out
        // into SIGKILL and the seal never happened at all.
        // Where one bundle's rows come from: its payload, or the bounded
        // index that already holds them.
        enum Fetched {
            Payload(bytes::Bytes),
            Indexed(Vec<celld_ltx::bundle::BundleRow>),
        }
        let candidates = match only_cell {
            Some(cell) => self.bundle_index.lock().unwrap().bundles_for(cell),
            None => self
                .bucket
                .list(&prefix)
                .await?
                .into_iter()
                .map(|meta| {
                    let key = meta.location.as_ref().to_string();
                    let rows = self.bundle_index.lock().unwrap().rows(&key);
                    (key, rows)
                })
                .collect(),
        };
        let fetches = candidates.into_iter().map(|(key, indexed)| {
            let bucket = self.bucket.clone();
            async move {
                // The rows travel WITH the index hit. Looking them up again
                // after the fetch let a rotation out of the bounded row index
                // drop the bundle from the scan between the two lookups, and a
                // dropped bundle reads as a bundle with no rows -- the same
                // silent gap a failed read used to leave.
                if let Some(rows) = indexed {
                    return anyhow::Ok(Some((key, Fetched::Indexed(rows))));
                }
                match bucket.get(&key).await {
                    Ok(Some((bytes, _))) => Ok(Some((key, Fetched::Payload(bytes)))),
                    // Absent IS an answer: bundle GC deletes a bundle only
                    // once the per-cell layout covers every row it carries,
                    // so a listed-then-absent bundle carries nothing this
                    // scan must report. A read FAILURE is not an answer.
                    // Reporting one as a bundle with no rows is what let the
                    // graceful seal call an unread bundle drained and orphan
                    // its acked rows behind a record that says the bucket is
                    // complete; the callers both fail closed on an error, so
                    // the error has to reach them.
                    Ok(None) => Ok(None),
                    Err(error) => Err(error.context(format!(
                        "read retained bundle {key} for the uncovered-row scan"
                    ))),
                }
            }
        });
        let mut fetched = Vec::new();
        let mut fetches =
            futures_util::stream::iter(fetches).buffer_unordered(COVERAGE_READ_CONCURRENCY);
        while let Some(item) = futures_util::StreamExt::next(&mut fetches).await {
            if let Some(item) = item? {
                fetched.push(item);
            }
        }
        drop(fetches);
        // Bundles whose bytes this pass read and could not use. They are
        // declared together below, before the scan answers, so no caller
        // proceeds past an undeclared loss.
        let mut unreadable: BTreeMap<String, (String, Vec<celld_ltx::bundle::BundleRow>)> =
            BTreeMap::new();
        let mut bundles = Vec::new();
        for (key, item) in fetched {
            let (rows, bytes) = match item {
                Fetched::Payload(bytes) => match celld_ltx::bundle::decode_rows(&bytes) {
                    Ok(rows) => (rows, Some(bytes)),
                    // The envelope is unreadable, so the object no longer
                    // says what it held and the declaration cannot name a
                    // row. Skipping it instead reported a bundle with no
                    // rows, which seals over whatever it carried.
                    Err(error) => {
                        unreadable
                            .entry(key)
                            .or_insert_with(|| (error.to_string(), Vec::new()));
                        continue;
                    }
                },
                Fetched::Indexed(rows) => (rows, None),
            };
            // A row that names no cell is set aside; no cell is listed or
            // keyed by its name.
            let (rows, _) = split_bundle_rows(rows, &key);
            bundles.push((key, rows, bytes));
        }

        // A coverage watermark for a cell this node does not hold costs at
        // most one object-store listing of the epoch's prefix, and a
        // retired-mark read for a row it does not cover. Awaiting every
        // distinct cell here serialized hundreds of pairs on the process-exit
        // path, after the handoff itself had completed. Collect the exact
        // unique set first and overlap it under the same bound recovery uses. An unbounded fan-out would trade the
        // shutdown delay for a store burst and recreate the recovery storm
        // this barrier exists to avoid.
        // Each key's highest row is what its coverage must reach.
        let mut cells: BTreeMap<(String, u64), u64> = BTreeMap::new();
        for row in bundles.iter().flat_map(|(_, rows, _)| rows.iter()) {
            if only_cell.is_some_and(|only| only != row.cell) {
                continue;
            }
            let needed = cells.entry((row.cell.clone(), row.cell_epoch)).or_insert(0);
            *needed = (*needed).max(row.txid);
        }
        let ltx = &self.ltx;
        let lookups = cells.into_iter().map(|((cell, epoch), needed)| async move {
            let watermark = ltx.covered_txid(&cell, epoch, needed).await;
            ((cell, epoch), watermark)
        });
        let mut lookups =
            futures_util::stream::iter(lookups).buffer_unordered(COVERAGE_READ_CONCURRENCY);
        let mut covered: HashMap<(String, u64), u64> = HashMap::new();
        while let Some((cell, watermark)) = lookups.next().await {
            covered.insert(cell, watermark);
        }
        drop(lookups);

        for (key, rows, mut bytes) in bundles {
            for row in rows {
                if only_cell.is_some_and(|only| only != row.cell) {
                    continue;
                }
                let cache_key = (row.cell.clone(), row.cell_epoch);
                let watermark = covered.get(&cache_key).copied().unwrap_or_default();
                // The twin-gated decision IS the predicate: a row the
                // per-cell layout covers is deletable; anything else is
                // exactly what a seal would orphan. Routing through
                // bundle_deletable keeps this barrier inside the ratchet
                // instead of an inline comparison free to drift again.
                if !log_tier::bundle_deletable([(row.txid, watermark)]) {
                    // Index-hit bundles were not fetched; an uncovered row
                    // forces the one lazy GET its payload needs.
                    if bytes.is_none() {
                        // Same rule as the first pass: absence is an answer,
                        // a failed read is not.
                        bytes = self
                            .bucket
                            .get(&key)
                            .await
                            .with_context(|| {
                                format!("read retained bundle {key} for the uncovered-row scan")
                            })?
                            .map(|(bytes, _)| bytes);
                    }
                    let Some(bytes) = bytes.as_ref() else {
                        continue;
                    };
                    match celld_ltx::bundle::slice(bytes, &row) {
                        Ok(payload) => {
                            uncovered
                                .entry((row.cell.clone(), row.cell_epoch, row.txid))
                                .or_insert_with(|| payload.to_vec());
                        }
                        // The envelope decoded, and this row does not lie
                        // inside the object. The row reached here only
                        // because the per-cell layout does not cover it, so
                        // this is one acknowledged row with no remaining
                        // bucket copy, and the declaration can name it.
                        Err(error) => {
                            let entry = unreadable
                                .entry(key.clone())
                                .or_insert_with(|| (error.to_string(), Vec::new()));
                            entry.1.push(row);
                        }
                    }
                }
            }
        }
        // Declare before answering. A caller that seals or restores on this
        // answer must do it against a durable record of what was lost.
        for (key, (reason, rows)) in unreadable {
            self.declare_bundle_loss(&key, &rows, &reason).await?;
        }
        Ok(uncovered)
    }

    /// Record a retained bundle that this session wrote and cannot read
    /// back.
    ///
    /// The scan reads `log/<session>/bundle/` only, so the writer is this
    /// process running this binary. Bytes that do not decode are therefore
    /// corruption, not a newer envelope this reader does not know, and no
    /// retry and no other reader can do better. That leaves a permanent
    /// refusal or a record. A refusal wedges every activation waiting on
    /// the fold, so the loss becomes a record and the scan continues --
    /// the shape the amnesiac ensemble already uses, and the reason "loss
    /// is a record, never a prompt" is a rule here.
    ///
    /// `rows` names what was lost when one row failed to slice out of an
    /// envelope that decoded. It is empty when the envelope itself was
    /// unreadable, because the object then no longer says what it held.
    ///
    /// The record sits beside `log/<session>/`, never inside its `bundle/`
    /// subtree, so no bundle listing tries to decode a declaration.
    async fn declare_bundle_loss(
        &self,
        key: &str,
        rows: &[celld_ltx::bundle::BundleRow],
        reason: &str,
    ) -> anyhow::Result<()> {
        if !self
            .declared_bundle_losses
            .lock()
            .unwrap()
            .insert(key.to_string())
        {
            return Ok(());
        }
        let name = key.rsplit('/').next().unwrap_or(key);
        let record = format!("log/{}.bundle-{name}.loss.json", self.session);
        let body = serde_json::json!({
            "session": self.session,
            "bundle": key,
            "declared_at_ms": crate::ownership_store::now_ms(),
            "declared_by": self.node,
            "reason": reason,
            "rows": rows
                .iter()
                .map(|row| {
                    serde_json::json!({
                        "cell": row.cell,
                        "cell_epoch": row.cell_epoch,
                        "txid": row.txid,
                    })
                })
                .collect::<Vec<_>>(),
            "note": "a retained bundle this session wrote could not be read \
                     back; an acknowledged row it carried that the per-cell \
                     layout does not cover is unrecovered",
        });
        if let Err(error) = self.bucket.put(&record, serde_json::to_vec(&body)?).await {
            // The scan must not answer until the record is durable, so a
            // failed declaration un-latches and the next pass retries it.
            self.declared_bundle_losses.lock().unwrap().remove(key);
            return Err(error.context(format!("declare the unreadable bundle {key}")));
        }
        warn!(
            bundle = key,
            reason,
            rows = rows.len(),
            "declared a retained bundle this session cannot read back"
        );
        Ok(())
    }

    /// Does the ownership record still name this node at `epoch`? Epoch GC
    /// reads it only after the owner's own opener is listed; see
    /// [`crate::ltx_repl::LtxRepl::gc_superseded_epochs`] for why that order
    /// is the fence.
    async fn owns_epoch(&self, cell: &str, epoch: u64) -> anyhow::Result<bool> {
        Ok(crate::session::owns_epoch(
            crate::session::current(),
            &self.node,
            cell,
            epoch,
            self.ownership
                .resolve_owner(cell, RecordReader::EpochGc { epoch })
                .await?
                .as_ref(),
        ))
    }

    /// May the superseded objects of `epoch` be deleted: the ownership record
    /// still names this node at `epoch`, or is the released form this node wrote
    /// for it. See [`crate::session::may_trim_epoch`].
    async fn may_trim_epoch(&self, cell: &str, epoch: u64) -> anyhow::Result<bool> {
        Ok(crate::session::may_trim_epoch(
            crate::session::current(),
            &self.node,
            cell,
            epoch,
            self.ownership
                .resolve_owner(cell, RecordReader::EpochGc { epoch })
                .await?
                .as_ref(),
        ))
    }

    /// The maintenance pass of epoch GC (denoland/celld#240): for each root
    /// cell this node holds, delete the epochs below its restore chain's
    /// base. Off unless `CELLD_LTX_RETENTION_SECS` is positive. A facet stream is
    /// skipped: it has no ownership record, its epochs are a sparse subset of
    /// its root's, and its own chain base is usually far below the root's.
    /// A per-cell failure does not stop the pass.
    pub async fn gc_superseded_epochs(&self) -> anyhow::Result<()> {
        let Some(grace_ms) = self.ltx.epoch_gc_grace_ms() else {
            return Ok(());
        };
        // The objects an eviction's snapshot superseded go first: they need
        // only the grace and the ownership record, not a resident cell.
        self.ltx
            .trim_superseded(grace_ms, |cell, epoch| async move {
                self.may_trim_epoch(&cell, epoch).await
            })
            .await;
        let resident: BTreeSet<(String, u64)> = self.ltx.resident_epochs().into_iter().collect();
        let now = mono_ms();
        // The cells that have been due longest go first. A cell this pass
        // sees for the first time is due from now, so it queues behind every
        // overdue cell and ages like them. Due time 0 for an unseen cell put
        // a node that gains more than `EPOCH_GC_CELLS_PER_PASS` cells per
        // tick ahead of every overdue cell for as long as the arrivals lasted.
        // Stamping `now` without recording it would restart the
        // wait of an unexamined cell on every pass, so the stamp is kept.
        let due: Vec<(String, u64)> = {
            let mut schedule = self.epoch_gc_due.lock().unwrap();
            schedule.retain(|key, _| resident.contains(key));
            let mut due: Vec<(u64, (String, u64))> = resident
                .into_iter()
                .filter(|(cell, _)| !crate::engine_api::is_facet_cell(cell))
                .map(|key| (*schedule.entry(key.clone()).or_insert(now), key))
                .filter(|(at, _)| *at <= now)
                .collect();
            due.sort();
            due.into_iter()
                .take(EPOCH_GC_CELLS_PER_PASS)
                .map(|(_, key)| key)
                .collect()
        };
        for (cell, epoch) in due {
            let next = match self
                .ltx
                .gc_superseded_epochs(&cell, epoch, grace_ms, || self.owns_epoch(&cell, epoch))
                .await
            {
                Ok(Some(outcome)) => {
                    if !outcome.deleted.is_empty() {
                        info!(
                            event = "ltx_epoch_gc",
                            cell = %cell,
                            epoch,
                            retired_below = outcome.retired_below,
                            deleted = ?outcome.deleted,
                            "deleted superseded epoch prefixes"
                        );
                    }
                    // A settled cell is looked at again later, because a
                    // recovery upload issued before the retirement can still
                    // recreate a deleted prefix.
                    mono_ms().saturating_add(if outcome.settled {
                        EPOCH_GC_SETTLED_RETRY_MS
                    } else {
                        EPOCH_GC_RETRY_MS
                    })
                }
                Ok(None) => mono_ms().saturating_add(EPOCH_GC_RETRY_MS),
                Err(error) => {
                    warn!(
                        event = "ltx_epoch_gc",
                        cell = %cell,
                        epoch,
                        %error,
                        "epoch GC pass failed"
                    );
                    mono_ms().saturating_add(EPOCH_GC_RETRY_MS)
                }
            };
            self.epoch_gc_due
                .lock()
                .unwrap()
                .insert((cell, epoch), next);
        }
        Ok(())
    }

    pub async fn gc_bundles(&self) -> anyhow::Result<()> {
        // Bound both the listing and the work. Restarting at the prefix
        // every tick starved newer, covered bundles behind an undrained
        // prefix forever. Advance after every examination, even a failed GET,
        // and wrap only when the page reaches the end of the session.
        const TICK_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);
        let mut cursor = self.bundle_gc_cursor.lock().await;
        let started = mono_ms();
        let prefix = format!("log/{}/bundle/", self.session);
        let page = self
            .bucket
            .list_page(
                &prefix,
                cursor.as_deref(),
                BUNDLE_GC_EXAMINED_PER_TICK,
                None,
            )
            .await?;
        let mut covered: HashMap<(String, u64), u64> = HashMap::new();
        let mut deletable: Vec<(String, usize)> = Vec::new();
        let mut exhausted = true;
        for (examined, meta) in page.objects.into_iter().enumerate() {
            // Always examine one object so a slow listing cannot prevent
            // progress. The budget can stop the remainder of the page.
            if examined > 0 && mono_ms().saturating_sub(started) > TICK_BUDGET.as_millis() as u64 {
                exhausted = false;
                break;
            }
            let key = meta.key;
            *cursor = Some(key.clone());
            let (indexed, mut marks) = {
                let index = self.bundle_index.lock().unwrap();
                (index.rows(&key), index.marks_of(&key))
            };
            let rows =
                match indexed {
                    Some(rows) => rows,
                    None => {
                        let Ok(Some((bytes, _))) = self.bucket.get(&key).await else {
                            continue;
                        };
                        // A bundle that this process did not index: its marks are
                        // in its footer.
                        if let (Some(session), Ok(cells)) = (
                            crate::session::current(),
                            celld_ltx::bundle::decode_marks(&bytes),
                        ) {
                            marks.extend(cells.iter().filter_map(|name| {
                                crate::session::hold_of_mark_cell(session, name)
                            }));
                        }
                        match celld_ltx::bundle::decode_rows(&bytes) {
                            Ok(rows) => rows,
                            Err(_) => continue,
                        }
                    }
                };
            // A bundle that carries a `Grant` is kept until its bit is in a
            // chunk: a `Grant` of a cell that never committed leaves no other
            // trace in the bucket.
            if !crate::session::marks_checkpointed(&marks) {
                continue;
            }
            let mut paired = Vec::with_capacity(rows.len());
            for row in &rows {
                // A row that names no cell has no per-cell layout to cover it,
                // and no key is built from its name: the bundle that carries
                // it stays.
                if !valid_log_cell(&row.cell) {
                    note_set_aside(&key, &SetAside::of_bundle_row(row));
                    paired.push((row.txid, 0));
                    break;
                }
                let cache_key = (row.cell.clone(), row.cell_epoch);
                // A cached watermark answers only the rows it reaches; a
                // higher row asks again, because only that question may read
                // the retired mark.
                let watermark = match covered.get(&cache_key) {
                    Some(watermark) if *watermark >= row.txid => *watermark,
                    cached => {
                        let cached = cached.copied().unwrap_or(0);
                        let watermark = self
                            .ltx
                            .covered_txid(&row.cell, row.cell_epoch, row.txid)
                            .await
                            .max(cached);
                        covered.insert(cache_key, watermark);
                        watermark
                    }
                };
                paired.push((row.txid, watermark));
                // One uncovered row retains the whole bundle. Do not pay
                // for every other cell before reaching the same answer.
                if !log_tier::bundle_deletable([(row.txid, watermark)]) {
                    break;
                }
            }
            if !log_tier::bundle_deletable(paired) {
                continue;
            }
            deletable.push((key, rows.len()));
        }
        if exhausted && !page.truncated {
            *cursor = None;
        }
        if deletable.is_empty() {
            return Ok(());
        }
        // One DeleteObjects request instead of one DELETE per bundle: the
        // lab priced the per-key path at 9k class A operations an hour.
        let keys: Vec<String> = deletable.iter().map(|(key, _)| key.clone()).collect();
        let gone = self.bucket.delete_many(&keys).await;
        if !gone.is_empty() {
            let rows: usize = deletable
                .iter()
                .filter(|(key, _)| gone.contains(key))
                .map(|(_, rows)| rows)
                .sum();
            self.bundle_index.lock().unwrap().remove(&gone);
            info!(
                bundles = gone.len(),
                rows, "bundle GC: drained bundles deleted in one batch"
            );
        }
        Ok(())
    }

    /// Eager recovery ("Recovery is one verb"): every maintenance tick,
    /// sweep `log/` for a foreign, unsealed record whose owner's lease has
    /// expired, and recover it — traffic or none. Lazy-only recovery left
    /// an idle dead owner's un-tiered tail on two follower disks for an
    /// unbounded time; the sweep bounds that exposure at roughly one tick
    /// past lease expiry. Every survivor sweeps; racing recoverers collapse
    /// onto the CAS like every other recovery race.
    pub async fn sweep_dead_leaders(&self) -> anyhow::Result<()> {
        let now = crate::ownership_store::now_ms();
        for meta in self.bucket.list("nodes/").await? {
            let Some(node) = meta
                .location
                .as_ref()
                .strip_prefix("nodes/")
                .and_then(|name| name.strip_suffix(".json"))
                .filter(|name| !name.contains('/'))
                .map(str::to_string)
            else {
                continue;
            };
            if node == self.node {
                continue;
            }
            // One unreadable record must not end the sweep for every node
            // sorted after it.
            let Ok(Some(folded)) = read_record(&self.bucket, &node).await else {
                continue;
            };
            let session = format!("{node}/{}", folded.wire.generation);
            let record = folded.record;
            // Under the fold, the lease we just read IS the record: a
            // session is dead the moment its published expiry passed. A
            // restarted node replaces the record (generation and all)
            // through recovery-before-install, so the sweep never
            // contends with a returning leader; an expired same-
            // generation lease is a process that self-fenced or is about
            // to, and recovery's CAS fences its remaining renewals.
            let dead = folded.wire.expires_ms <= now;
            if record.state == LogState::Sealed {
                // A dead session's sealed subtree is one GC unit: recovery
                // folded every acked row per-cell before the seal, so the
                // retained bundles are garbage, and deleting the record
                // afterwards keeps the invariant — absence means complete,
                // exactly as sealed did. Bundles go FIRST so a session
                // record never vanishes while its subtree still holds
                // objects; loss records are declarations and stay forever.
                // Racing sweepers double-delete idempotently. Without this,
                // log/ grows one record per restart for the fleet's
                // lifetime, and every sweep and takeover LIST scales with
                // restart history.
                if dead && !self.gc_confirmed_empty.lock().unwrap().contains(&session) {
                    match self.gc_sealed_session(&session).await {
                        Ok(empty) => {
                            if empty {
                                self.gc_confirmed_empty.lock().unwrap().insert(session);
                            }
                        }
                        Err(error) => warn!(session, %error, "sealed-session GC failed"),
                    }
                }
                continue;
            }
            if !dead {
                continue;
            }
            info!(session, "eager recovery: dead session with an open log");
            if let Err(error) = self.recover(&session).await {
                warn!(session, %error, "eager node-log recovery failed");
            }
        }
        info!("dead-leader sweep complete");
        Ok(())
    }

    /// Delete a dead, sealed session's retained bundles. Under the fold
    /// the record itself lives in the lease and is retired by dead-lease
    /// GC; a sealed session leaves bundles and recovery checkpoints behind.
    /// Recovery folded every acked row per-cell before the seal, so both
    /// subtrees are garbage. Batched: a session can retain hundreds, and
    /// the lab priced one-key-at-a-time GC at 9k class A operations an
    /// hour. A key that fails stays for the next sweep tick.
    async fn gc_sealed_session(&self, session: &str) -> anyhow::Result<bool> {
        let prefix = format!("log/{session}/");
        let keys: Vec<String> = self
            .bucket
            .list(&prefix)
            .await?
            .into_iter()
            .map(|meta| meta.location.as_ref().to_string())
            .filter(|key| {
                key.strip_prefix(&prefix).is_some_and(|tail| {
                    tail.starts_with("bundle/") || tail.starts_with("recovered/")
                })
            })
            .collect();
        if keys.is_empty() {
            return Ok(true);
        }
        let count = keys.len();
        let gone = self.bucket.delete_many(&keys).await;
        if gone.len() != count {
            anyhow::bail!(
                "{} of {count} recovery objects survived the delete; retrying next tick",
                count - gone.len()
            );
        }
        info!(
            session,
            objects = count,
            "sealed session's recovery objects retired"
        );
        Ok(true)
    }
}

/// The maintenance cadence: recruit at startup, repair forever after, and
/// sweep for dead leaders' open logs. Beside it, the fast eviction watch:
/// gray-follower detection cannot wait thirty seconds when one slow fsync
/// tail is every ack's tail, so verdicts poll at a sub-second cadence and
/// an eviction repairs the ensemble immediately.
///
/// Without `fleet`, the tick runs only epoch GC, and no eviction watch
/// starts. A bucket node installs no registration, so it has no ensemble
/// to recruit or repair, no bundles to collect, and no posture to watch.
/// Its acks wait for per-cell uploads, so its restore chain base already
/// holds every acknowledged row when epoch GC deletes below it. A fleet
/// predecessor's follower-only rows reach the bucket before this node can
/// hold the cell: the boot runs `recover_self` before it builds the owner
/// and starts this loop, and a takeover runs `ensure_recovered` before the
/// restore. The actor reaches that interlock through the manager in every
/// posture, so neither step depends on the fleet phases here.
fn spawn_maintenance(
    manager: Arc<NodeLogManager>,
    stop: crate::ltx_repl::StopToken,
    roots: &crate::ltx_repl::TaskGroup,
    fleet: bool,
) {
    let maintenance_manager = Arc::downgrade(&manager);
    let watcher = Arc::downgrade(&manager);
    let maintenance_stop = stop.clone();
    roots.spawn_owned("node_log_maintenance", async move {
        let mut tick =
            crate::asyncrt::interval(std::time::Duration::from_millis(LOG_MAINTENANCE_TICK_MS));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the maintenance tick prevents another maintenance pass";
                _ = maintenance_stop.stopped() => break,
                _ = tick.tick() => {},
            }
            let Some(manager) = maintenance_manager.upgrade() else {
                break;
            };
            // The watchdog for #490: on the 2026-08-28 fleet this loop's
            // heartbeat stopped mid-pass and never returned — no error, no
            // panic, no recovery line — and the silence cost the diagnosis.
            // Every phase must end; a phase that outlives the warning
            // budget names itself while it is still stuck, so the next
            // occurrence is a one-line diagnosis plus a stack, not an
            // archaeology session. The pass still runs to completion —
            // this observes, it does not cancel: an aborted maintenance
            // phase could orphan a half-installed ensemble.
            let mut phases = Vec::with_capacity(4);
            if fleet {
                phases.push(("maintain", manager.maintain().boxed()));
                phases.push(("dead-leader sweep", manager.sweep_dead_leaders().boxed()));
                phases.push(("bundle GC", manager.gc_bundles().boxed()));
            }
            phases.push(("epoch GC", manager.gc_superseded_epochs().boxed()));
            for (phase, work) in phases {
                let started = mono_ms();
                let mut work = work;
                loop {
                    match crate::asyncrt::timeout(std::time::Duration::from_secs(60), &mut work)
                        .await
                    {
                        Ok(Ok(())) => break,
                        Ok(Err(error)) => {
                            warn!(%error, phase, "log maintenance phase failed");
                            break;
                        }
                        Err(_) => {
                            warn!(
                                phase,
                                stuck_ms = mono_ms().saturating_sub(started),
                                "log maintenance phase has not returned; \
                                 the ticker is blocked behind it (#490)"
                            );
                        }
                    }
                }
            }
        }
    });
    if !fleet {
        return;
    }
    roots.spawn_owned("node_log_posture_watch", async move {
        let mut tick = crate::asyncrt::interval(std::time::Duration::from_millis(250));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        let mut repair_since: Option<u64> = None;
        let mut last_repair_try = mono_ms().saturating_sub(2_000);
        let mut repair_interval = std::time::Duration::from_secs(1);
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the posture tick prevents another repair attempt";
                _ = stop.stopped() => break,
                _ = tick.tick() => {},
            }
            let Some(watcher) = watcher.upgrade() else {
                break;
            };
            watcher.probe_followers();
            watcher.evict_gray_followers();
            watcher.degrade_replaced_members();
            // Posture repair does not wait for the 30 s maintenance tick:
            // while the shipper is absent or degraded, retry about once a
            // second — the first attempt after an eviction usually loses
            // to the drain barrier, and E8's first light measured a 22 s
            // hole where nothing retried until the tick. The repair
            // latency line is the E8 recruit-repair metric.
            if watcher.healthy() {
                if let Some(since) = repair_since.take() {
                    info!(
                        event = "posture_repair",
                        degraded_ms = mono_ms().saturating_sub(since),
                        "fleet posture repaired"
                    );
                }
                repair_interval = std::time::Duration::from_secs(1);
                continue;
            }
            repair_since.get_or_insert_with(mono_ms);
            // The first repair after a degrade is immediate — that is the
            // 0.7s swap — but successive failed repairs back off to the
            // swap rate cap: a full peer partition once opened seventeen
            // doomed epochs in twenty seconds at the flat retry rate.
            if mono_ms().saturating_sub(last_repair_try) >= repair_interval.as_millis() as u64 {
                last_repair_try = mono_ms();
                let epoch_before = crate::ltx_repl::Shipper::epoch(&*watcher);
                if let Err(error) = watcher.maintain().await {
                    warn!(%error, "posture repair failed");
                }
                let stepped = crate::ltx_repl::Shipper::epoch(&*watcher) != epoch_before;
                repair_interval = if watcher.healthy() {
                    std::time::Duration::from_secs(1)
                } else if stepped {
                    (repair_interval * 2).min(std::time::Duration::from_secs(10))
                } else {
                    std::time::Duration::from_secs(1)
                };
            }
        }
    });
}

/// The follower-side fragment GC: a fragment whose epoch the record has
/// moved past (a reconfiguration or a reopened incarnation), or whose
/// epoch's record is Sealed (recovery certified and uploaded the tail), is
/// garbage no gather will ever consult — without this sweep a follower
/// that is never re-recruited keeps one closed epoch's fragments per
/// leader forever. The seal mark is preserved and extended: a closed
/// epoch is refused from here on, which is also what makes the deletion
/// safe against any straggling append.
fn spawn_fragment_gc(
    store: Arc<FollowerStore>,
    stop: crate::ltx_repl::StopToken,
    tasks: &crate::ltx_repl::TaskGroup,
) {
    tasks.spawn_owned("follower_fragment_gc", async move {
        let mut tick = crate::asyncrt::interval(std::time::Duration::from_secs(600));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        loop {
            crate::asyncrt::select_biased! {
                "a stop signal that ties the fragment-GC tick prevents another deletion pass";
                _ = stop.stopped() => break,
                _ = tick.tick() => {},
            }
            store.gc_fragments().await;
        }
    });
}

impl NodeLogManager {
    /// One object per node-flush: `log/<node>/bundle/e<epoch>-<seq>.ltxb`,
    /// verbatim L0 segments plus the footer (`crate::bundle`). Keys are
    /// unique per (epoch, seq), so the PUT needs no condition; the epoch in
    /// the key scopes recovery's gather and the eventual GC sweep.
    pub(crate) async fn put_bundle(&self, entries: Vec<celld_ltx::bundle::BundleEntry>) -> bool {
        struct FlushGuard<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for FlushGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        self.flush_in_flight.store(true, Ordering::SeqCst);
        let _flush = FlushGuard(&self.flush_in_flight);
        let (epoch, flusher) = {
            let inner = self.inner.lock().unwrap();
            match inner.as_ref() {
                Some(shipper) => (shipper.epoch, shipper.clone()),
                None => return false,
            }
        };
        let seq = self.bundle_seq.fetch_add(1, Ordering::SeqCst);
        // The `Grant` marks that no chunk holds yet ride the bundle with its
        // rows, as entries with no bytes.
        let mut entries = entries;
        let mark_counters: Vec<crate::session::Hold> = match crate::session::current() {
            Some(session) => {
                let (names, holds) = crate::session::bundle_marks(session);
                for cell in names {
                    entries.push(celld_ltx::bundle::BundleEntry {
                        cell,
                        cell_epoch: 1,
                        txid: celld_ltx::bundle::MARK_TXID,
                        bytes: Vec::new(),
                    });
                }
                holds
            }
            None => Vec::new(),
        };
        let body = match celld_ltx::bundle::encode(&entries) {
            Ok(body) => body,
            Err(error) => {
                warn!(%error, "bundle encode failed");
                return false;
            }
        };
        let rows = match celld_ltx::bundle::decode_rows(&body) {
            Ok(rows) => rows,
            Err(error) => {
                warn!(%error, "bundle self-decode failed");
                return false;
            }
        };
        let key = format!("log/{}/bundle/e{epoch}-{seq:08}.ltxb", self.session);
        match self.bucket.put(&key, body).await {
            Ok(()) => {
                // The credit check: the PUT is unconditional, so by
                // itself it proves nothing to the ack path — a healed
                // zombie whose record a recoverer already sealed can
                // still land bundle objects, and crediting them would
                // ack rows no future takeover reads (the sealed record
                // says the bucket is complete, and takeovers read
                // per-cell prefixes). Durability credits only if the
                // record is still Open at this shipper's epoch AFTER
                // the PUT: any recovery that fences later must list
                // after this PUT completed and therefore gathers it.
                // A BUCKET read on purpose: the hazard is a peer's
                // recovery CAS fencing this record, which the
                // in-process copy cannot see.
                let credit = log_tier::bundle_credit_allowed(
                    read_record(&self.bucket, &self.session)
                        .await
                        .ok()
                        .flatten()
                        .as_ref()
                        .map(|folded| &folded.record),
                    epoch,
                );
                if !credit {
                    // Degrade the shipper that OWNED this flush's
                    // epoch, not whichever is installed now: a flush
                    // racing a legitimate reconfiguration must not
                    // poison the successor ensemble it knows nothing
                    // about. For a true zombie the flusher IS the
                    // installed shipper and stops exactly as before;
                    // for a swap race this degrades a retired object,
                    // which is the correct no-op — the lab measured
                    // the alternative as an epoch-churn loop.
                    flusher.degrade("record moved under a bundle flush");
                    warn!(key, "bundle flush not credited: record moved");
                    return false;
                }
                {
                    let mut index = self.bundle_index.lock().unwrap();
                    index.set_marks(&key, mark_counters);
                    index.insert(key, rows);
                }
                true
            }
            Err(error) => {
                warn!(%error, key, "bundle put failed");
                false
            }
        }
    }

    /// The bundles of this session that bundle GC has not deleted, and the age
    /// of the oldest in milliseconds.
    pub(crate) fn retained_bundles(&self) -> (usize, Option<u64>) {
        self.bundle_index.lock().unwrap().retained(mono_ms())
    }

    /// Whether a fleet ensemble is installed and not degraded.
    pub(crate) fn ensemble_active(&self) -> bool {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|shipper| shipper.is_active())
    }

    /// How many bundles this session holds. Unlike `retained_bundles`, it
    /// does not walk the index.
    pub(crate) fn retained_bundle_count(&self) -> usize {
        self.bundle_index.lock().unwrap().bundles.len()
    }

    pub(crate) fn bundle_active(&self) -> bool {
        // Draining rides the bundle path even while the shipper is
        // DEGRADED: degrade stops fleet proofs, not tiering. The credit
        // check against the record is the safety gate (a sealed or
        // stepped record refuses the credit), and demoting the
        // post-eviction drain to sequential per-cell PUTs was measured at
        // 57 s of bucket-posture acks under load — where the design
        // promised one flush. The one exception is the shutdown latch:
        // once the graceful close begins its seal scan, a new flush could
        // credit rows the scan never saw, so `closing` quiesces the sink
        // and late writes ride per-cell acks instead.
        !self.closing.load(Ordering::SeqCst) && self.inner.lock().unwrap().is_some()
    }

    /// One cell epoch's retained bundle rows, for the compaction overlay.
    /// A slow cell can outlive the bounded row index, so a row that left the
    /// index is read from the persisted bundles that the membership names.
    pub(crate) async fn rows_for(
        &self,
        cell: &str,
        epoch: u64,
    ) -> anyhow::Result<Vec<celld_ltx::LocatedRow>> {
        let CellBundleRows {
            mut located,
            evicted,
            evicted_through,
        } = self.bundle_index.lock().unwrap().cell_rows(cell, epoch);
        // The cell is normally resident for the whole compaction, so the
        // answer is its per-cell watermark; see `LtxRepl::covered_txid`.
        let covered = self
            .ltx
            .covered_txid(cell, epoch, evicted_through.unwrap_or(0))
            .await;
        if evicted_through.is_some_and(|through| covered < through) {
            // A cache is not the source of truth. A slow cell can lose its
            // first row long before it reaches the compaction threshold.
            // Fetch only the evicted bundles that contain the cell, with
            // bounded concurrency. A failed read must fail the compaction;
            // treating it as no rows would hide a gap or report false
            // completion.
            let fetches = evicted.into_iter().map(|key| async move {
                let rows = match self.bucket.get(&key).await? {
                    Some((bytes, _)) => celld_ltx::bundle::decode_rows(&bytes)?,
                    // GC removes only rows covered by the per-cell layout.
                    // A concurrent deletion is safe to omit.
                    None => Vec::new(),
                };
                anyhow::Ok((key, rows))
            });
            let mut fetches =
                futures_util::stream::iter(fetches).buffer_unordered(COVERAGE_READ_CONCURRENCY);
            while let Some(fetched) = fetches.next().await {
                let (key, rows) = fetched?;
                located.extend(
                    rows.into_iter()
                        .filter(|row| row.cell == cell && row.cell_epoch == epoch)
                        .map(|row| celld_ltx::LocatedRow {
                            source: key.clone(),
                            row,
                        }),
                );
            }
        }
        // A folded L0 can cover several rows still in the index. The
        // overlay deduplicates file starts, not interior transactions;
        // returning those rows merges the same transaction twice.
        located.retain(|located| located.row.txid > covered);
        Ok(located)
    }

    pub(crate) async fn fetch_bundle(&self, source: &str) -> anyhow::Result<Vec<u8>> {
        {
            let cache = self.bundle_cache.lock().await;
            if let Some((key, bytes)) = cache.as_ref() {
                if key == source {
                    return Ok(bytes.as_ref().clone());
                }
            }
        }
        let Some((bytes, _)) = self.bucket.get(source).await? else {
            anyhow::bail!("bundle {source} vanished");
        };
        let bytes: Vec<u8> = bytes.to_vec();
        *self.bundle_cache.lock().await = Some((source.to_string(), Arc::new(bytes.clone())));
        Ok(bytes)
    }

    /// Compaction can encounter a snapshot row larger than its input budget.
    /// Read only that row's requested bytes, without cloning or caching its
    /// complete bundle. The compactor validates the assembled LTX checksum.
    pub(crate) async fn fetch_bundle_range(
        &self,
        located: &celld_ltx::LocatedRow,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<Vec<u8>> {
        use crate::bucket::{BlobConditions, BlobRange, BlobRead};
        let len = len.min(located.row.len.saturating_sub(offset));
        if len == 0 {
            return Ok(Vec::new());
        }
        let offset = located
            .row
            .offset
            .checked_add(offset)
            .ok_or_else(|| anyhow!("bundle row range overflows"))?;
        let BlobRead::Hit(mut blob) = self
            .bucket
            .get_blob(
                &located.source,
                BlobRange::Bounded {
                    offset,
                    length: len,
                },
                &BlobConditions::default(),
            )
            .await?
        else {
            anyhow::bail!("bundle {} vanished", located.source);
        };
        let mut bytes = Vec::new();
        while let Some(chunk) = blob.body.next().await {
            bytes.extend_from_slice(&chunk.map_err(|error| anyhow!(error))?);
        }
        anyhow::ensure!(bytes.len() as u64 == len, "bundle row range is short");
        Ok(bytes)
    }

    /// Recovery's gather for one cell, run by the successor of a quiet
    /// ending before its restore. The tail can live in two places: this
    /// node's own retained bundles, and the live members' fragments — a
    /// fleet ack proves follower fsync, not a bundle flush, so the member
    /// gather is the one the field incident needed. No seal: the leader
    /// is alive, the cell's epoch is closed, and rows at or below the ack
    /// are immutable. An epoch with possible fleet acknowledgements needs a
    /// ranged tail proving that a current member returned every retained
    /// sequence. Without that proof, activation fails rather than exposing a
    /// database that is missing acknowledged data.
    /// `upload_gathered` skips rows the per-cell watermark covers and
    /// merges the contiguous tail into one object, so a re-run after a
    /// partial failure repeats no upload.
    pub(crate) async fn fold_cell(&self, cell: &str) -> anyhow::Result<()> {
        let mut gathered = BTreeMap::new();
        let folded = read_record(&self.bucket, &self.session)
            .await?
            .ok_or_else(|| anyhow!("fold session {} has no log record", self.session))?;
        let record = folded.record;
        let mut complete_witnesses = 0_usize;
        for member in &record.ensemble {
            let addr = match self.ownership.read_node_lease(member).await {
                Ok(Some(lease)) => lease.addr,
                Ok(None) => {
                    warn!(cell, member, "live-session fold member has no lease");
                    continue;
                }
                Err(error) => {
                    warn!(cell, member, %error, "live-session fold could not read a member lease");
                    continue;
                }
            };
            let mut tail = match self
                .post_tail(
                    member,
                    &addr,
                    &TailReq {
                        leader: self.session.clone(),
                    },
                )
                .await
            {
                Ok(TailReply::Ranged(tail)) => tail,
                Ok(TailReply::Legacy { .. }) => {
                    warn!(
                        cell,
                        member, "live-session fold received a legacy tail without range evidence"
                    );
                    continue;
                }
                Err(error) => {
                    warn!(cell, member, %error, "live-session fold could not read a follower tail");
                    continue;
                }
            };
            tail.entries.sort_by_key(|entry| entry.seq);
            let range = tail.range;
            if range.fragment_epoch != record.epoch {
                warn!(
                    cell,
                    member,
                    record_epoch = record.epoch,
                    tail_epoch = range.fragment_epoch,
                    "live-session fold received a different fragment epoch"
                );
                continue;
            }
            if range.complete && tail_covers_sealed_range(range.base, range.end, &tail.entries) {
                complete_witnesses += 1;
            } else {
                warn!(
                    cell,
                    member,
                    base = range.base,
                    end = range.end,
                    tail_complete = range.complete,
                    "live-session fold rejected an incomplete follower tail"
                );
            }
            for entry in tail.entries {
                if entry.cell != cell || entry.is_mark() {
                    continue;
                }
                gathered
                    .entry((entry.cell, entry.cell_epoch, entry.txid))
                    .or_insert(entry.bytes);
            }
        }
        // Activation is durable before the epoch's first fleet credit. An
        // epoch without fleet acknowledgements can credit a bundle PUT without
        // appending to any follower, so requiring a follower would strand a
        // bucket-only tail. Possible fleet acknowledgements need the proof.
        anyhow::ensure!(
            !folded.may_have_fleet_acks || complete_witnesses > 0,
            "fold session {} has no complete follower tail for {cell}",
            self.session
        );
        // Read the bundle index after the epoch and follower observations.
        // Publishing a bundle can permit epoch replacement or truncation of
        // the old fragments. An earlier snapshot could miss that bundle and
        // then accept a newer inactive epoch or already-truncated tail as
        // empty, losing the acknowledged rows that enabled the transition.
        gathered.extend(self.uncovered_bundle_rows_for(Some(cell)).await?);
        if gathered.is_empty() {
            return Ok(());
        }
        let uploaded = self.upload_gathered(gathered, None).await?;
        info!(
            cell,
            uploaded, "folded a quietly stranded tail before reactivation"
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "node_log/operator_token_tests.rs"]
mod operator_token_tests;

#[cfg(test)]
mod seal_absent_log_tests {
    use super::*;

    /// The local store runs on the process's execution domain, which a test
    /// binary has to bind once.
    fn run<T>(future: impl std::future::Future<Output = T>) -> T {
        crate::asyncrt::install_test_host_runtime().block_on(future)
    }

    async fn lease_in(bucket: &Bucket, expires_ms: u64) -> String {
        let wire: crate::ownership_store::NodeLeaseWire =
            serde_json::from_value(serde_json::json!({
                "node": "dead",
                "expires_ms": expires_ms,
                "ownership_index_generation": "g",
            }))
            .unwrap();
        bucket
            .put_cas(&lease_key("dead"), serde_json::to_vec(&wire).unwrap(), None)
            .await
            .unwrap()
            .expect("the lease is new")
    }

    fn bucket() -> (tempfile::TempDir, Bucket) {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::open_dev(&dir.path().join("bucket.db")).unwrap();
        (dir, bucket)
    }

    #[test]
    fn an_expired_lease_without_a_log_is_sealed_and_a_stale_renewal_loses() {
        run(async {
            let (_dir, bucket) = bucket();
            let stale_token = lease_in(&bucket, 1).await;

            seal_absent_log(&bucket, "dead").await.unwrap();

            let folded = read_record(&bucket, "dead").await.unwrap().expect("a log");
            assert_eq!(folded.record.state, LogState::Sealed);
            assert_eq!(
                log_tier::takeover_gate(Some(&folded.record)),
                log_tier::TakeoverGate::BucketComplete
            );
            // The stale session renews with the token it holds, to open a log.
            let mut renewal = folded.wire.clone();
            renewal.expires_ms = u64::MAX;
            renewal.log = None;
            let renewed = bucket
                .put_cas(
                    &lease_key("dead"),
                    serde_json::to_vec(&renewal).unwrap(),
                    Some(&stale_token),
                )
                .await;
            assert!(
                !matches!(renewed, Ok(Some(_))),
                "a renewal on the pre-seal token must not apply"
            );
        });
    }

    /// The error of one POST to `url` with a request timeout.
    async fn post_error(url: String, timeout: std::time::Duration) -> anyhow::Error {
        let error = reqwest::Client::new()
            .post(url)
            .timeout(timeout)
            .body("x")
            .send()
            .await
            .expect_err("the post fails");
        error.into()
    }

    #[test]
    fn a_refused_connection_is_a_connection_failure() {
        run(async {
            let port = {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                listener.local_addr().unwrap().port()
            };
            let error = post_error(
                format!("http://127.0.0.1:{port}/"),
                std::time::Duration::from_secs(5),
            )
            .await;
            assert!(is_connection_failure(&error), "{error:#}");
        });
    }

    #[test]
    fn a_timeout_is_not_a_connection_failure() {
        run(async {
            // A follower that takes the connection and never answers: the
            // kernel completes the handshake, and nothing reads the request.
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let error = post_error(
                format!("http://127.0.0.1:{port}/"),
                std::time::Duration::from_millis(150),
            )
            .await;
            drop(listener);
            assert!(!is_connection_failure(&error), "{error:#}");
            // Nor is an answer, a stalled stream's deadline, or a hedge.
            assert!(!is_connection_failure(&anyhow::anyhow!(
                "append stream failed"
            )));
            assert!(is_connection_failure(&anyhow::Error::new(ConnectionLost(
                "append stream write failed"
            ))));
        });
    }

    /// A transport whose one stream is the near end of a duplex the test
    /// holds the far end of.
    struct OneStream(Mutex<Option<LogStreamIo>>);

    impl LogTransport for OneStream {
        fn post<'a>(
            &'a self,
            _node: &'a str,
            _addr: &'a str,
            _path: &'a str,
            _body: Vec<u8>,
            _deadline: Option<std::time::Duration>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
        > {
            Box::pin(async { anyhow::bail!("no one-shot posts in this twin") })
        }

        fn open_stream<'a>(
            &'a self,
            _node: &'a str,
            _addr: &'a str,
            _path: &'a str,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = anyhow::Result<LogStreamIo>> + Send + 'a>,
        > {
            Box::pin(async move {
                self.0
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("the twin has one stream"))
            })
        }
    }

    /// One append goes out on a stream, and then `end` ends the exchange
    /// before any response. Reports whether the follower's process now sits
    /// out of recruitment.
    async fn sits_out_after(
        end: impl FnOnce(tokio::io::DuplexStream, crate::ltx_repl::StopToken),
    ) -> bool {
        use tokio::io::AsyncReadExt as _;
        let (near, mut far) = tokio::io::duplex(1 << 16);
        let transport = Arc::new(OneStream(Mutex::new(Some(Box::new(near)))));
        let now = crate::ownership_store::now_ms();
        let member = Member {
            node: "peer".into(),
            addr: "peer:1".into(),
            generation: "g1".into(),
            lease_expires_ms: now + 60_000,
            lease_ttl_ms: 10_000,
        };
        let health = Arc::new(Mutex::new(celld_logic::log_evict::FollowerHealth::default()));
        let (jobs, receive) = tokio::sync::mpsc::unbounded_channel();
        let (resp, answer) = tokio::sync::oneshot::channel();
        jobs.send(LaneJob {
            req: Arc::new(AppendReq {
                leader: "a/b".into(),
                epoch: 1,
                truncate_to: 0,
                entries: vec![Entry {
                    seq: 1,
                    cell: "c".into(),
                    cell_epoch: 1,
                    txid: 1,
                    bytes: vec![0; 8],
                }],
            }),
            enqueued: 0,
            bytes: 8,
            resp,
        })
        .unwrap();
        let stop = crate::ltx_repl::StopToken::new();
        let lane = member_lane(
            member.clone(),
            transport,
            Arc::new(celld_logic::log_evict::EvictionPolicy::default()),
            health.clone(),
            LaneTuning {
                hedge: HedgeMode::Fixed(0),
                stream: None,
                stream_transport: true,
            },
            receive,
            stop.clone(),
        );
        let exchange = async {
            let mut frame = [0_u8; 64];
            assert!(far.read(&mut frame).await.unwrap() > 0, "a frame went out");
            end(far, stop);
            answer.await
        };
        futures_util::pin_mut!(lane, exchange);
        let answered = match futures_util::future::select(lane, exchange).await {
            futures_util::future::Either::Right((answered, _)) => answered,
            // A stopped lane ends once it has failed what was in flight.
            futures_util::future::Either::Left((_, exchange)) => exchange.await,
        };
        assert!(matches!(answered, Ok(None)), "the append fails");
        let sits_out =
            health
                .lock()
                .unwrap()
                .failed_recently("peer", "g1", crate::ownership_store::now_ms());
        sits_out
    }

    #[test]
    fn a_stream_the_follower_closes_before_a_response_sits_it_out() {
        run(async {
            assert!(sits_out_after(|far, _stop| drop(far)).await);
        });
    }

    #[test]
    fn a_stream_failed_by_a_stop_does_not_sit_the_follower_out() {
        run(async {
            // The far end stays open, so only the stop ends the exchange.
            let held = std::sync::Mutex::new(None);
            let sits_out = sits_out_after(|far, stop| {
                *held.lock().unwrap() = Some(far);
                stop.request_stop();
            })
            .await;
            assert!(!sits_out);
        });
    }

    #[test]
    fn a_reset_or_incomplete_message_is_judged_by_its_cause_not_its_shape() {
        run(async {
            // A server that reads the request and closes without answering:
            // hyper reports an incomplete message, which it also reports when
            // a pooled keep-alive connection closes as it is reused. That
            // alone must not bench a live follower.
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = std::thread::spawn(move || {
                use std::io::Read as _;
                let (mut socket, _) = listener.accept().unwrap();
                let mut buffer = [0_u8; 1024];
                let _ = socket.read(&mut buffer);
            });
            let error = post_error(
                format!("http://127.0.0.1:{port}/"),
                std::time::Duration::from_secs(5),
            )
            .await;
            server.join().unwrap();
            assert!(!is_connection_failure(&error), "{error:#}");
        });
    }

    #[test]
    fn a_failed_probe_sits_out_only_for_a_connection_failure() {
        run(async {
            let now = crate::ownership_store::now_ms();
            let member = Member {
                node: "peer".into(),
                addr: "peer:1".into(),
                generation: "g1".into(),
                lease_expires_ms: now + 60_000,
                lease_ttl_ms: 10_000,
            };
            let health = Arc::new(Mutex::new(celld_logic::log_evict::FollowerHealth::default()));
            let sat_out = |health: &Arc<Mutex<celld_logic::log_evict::FollowerHealth>>| {
                health.lock().unwrap().failed_recently(
                    "peer",
                    "g1",
                    crate::ownership_store::now_ms(),
                )
            };
            // A probe that timed out is the latency path's business.
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let timeout = post_error(
                format!("http://127.0.0.1:{port}/"),
                std::time::Duration::from_millis(150),
            )
            .await;
            assert!(!note_failed_append(&health, &member, &timeout));
            assert!(!sat_out(&health));
            // A probe that is refused sits the process out until its lease.
            drop(listener);
            let refused = post_error(
                format!("http://127.0.0.1:{port}/"),
                std::time::Duration::from_secs(5),
            )
            .await;
            assert!(note_failed_append(&health, &member, &refused));
            assert!(sat_out(&health));
        });
    }

    #[test]
    fn a_predecessor_that_keeps_renewing_gets_at_least_the_old_ladder() {
        let ttl = std::time::Duration::from_secs(10);
        let live = || {
            anyhow::Error::new(LeaseLive {
                dead: "n/g".into(),
                remaining_ms: 3_000,
            })
        };
        let mut ladder = RecoveryLadder::new(ttl);
        let mut total = std::time::Duration::ZERO;
        let mut failures = 0;
        while let Some(wait) = ladder.next(&live()) {
            total += wait;
            failures += 1;
            assert!(failures < 10, "the ladder ends");
        }
        // The old ladder: one, two and three lease terms between four tries.
        assert!(total >= ttl * 6, "{total:?}");
        // The first refusal waited only for what the lease had left.
        let mut first = RecoveryLadder::new(ttl);
        assert_eq!(
            first.next(&live()),
            Some(std::time::Duration::from_millis(3_250))
        );
        // Another kind of failure is on the old ladder from the start.
        let other = anyhow::anyhow!("boom");
        let mut ladder = RecoveryLadder::new(ttl);
        assert_eq!(ladder.next(&other), Some(ttl));
        assert_eq!(ladder.next(&other), Some(ttl * 2));
        assert_eq!(ladder.next(&other), Some(ttl * 3));
        assert_eq!(ladder.next(&other), None);
    }

    fn peer(node: &str, generation: &str, draining: bool) -> celld_logic::CapacityPeer {
        celld_logic::CapacityPeer {
            node: node.into(),
            addr: format!("{node}:1"),
            expires_ms: 0,
            peer_protocol: 0,
            sampled_ms: 0,
            owned_cells: Some(0),
            placement_weight: None,
            bucket_format: None,
            resident_cells: 0,
            host_websockets: 0,
            rss_bytes: 0,
            in_use_bytes: None,
            pressured: false,
            memory_headroom: None,
            restoring: 0,
            paced_handoff: true,
            rebalance_paused: false,
            draining,
            ingress_only: false,
            claim_marker: true,
            generation: generation.into(),
        }
    }

    #[test]
    fn each_selected_member_is_checked_on_its_own() {
        let now = crate::ownership_store::now_ms();
        let live = |node: &str, generation: &str, draining: bool| {
            let mut peer = peer(node, generation, draining);
            peer.expires_ms = now + 10_000;
            peer
        };
        let health = celld_logic::log_evict::FollowerHealth::default();
        let selected = select_members(
            &health,
            "me",
            vec![live("a", "ga", false), live("b", "gb", false)],
            now,
            0,
            10_000,
        )
        .0;
        assert_eq!(selected.len(), 2);
        // More peers are eligible than slots, and the read order changed: a
        // recovered earlier peer comes first. The selected members are still
        // eligible, so nothing aborts.
        let reordered = vec![
            live("c", "gc", false),
            live("b", "gb", false),
            live("a", "ga", false),
        ];
        assert!(selected
            .iter()
            .all(|member| member_still_published_eligible(member, &reordered, now)));
        // One started draining, one restarted as another process, one lapsed.
        assert!(!member_still_published_eligible(
            &selected[0],
            &[live("a", "ga", true)],
            now
        ));
        assert!(!member_still_published_eligible(
            &selected[0],
            &[live("a", "ga2", false)],
            now
        ));
        let mut lapsed = live("a", "ga", false);
        lapsed.expires_ms = now - 1;
        assert!(!member_still_published_eligible(
            &selected[0],
            &[lapsed],
            now
        ));
    }

    #[test]
    fn a_member_that_recovered_from_its_sit_out_does_not_abort_the_publish() {
        let now = crate::ownership_store::now_ms();
        let member = Member {
            node: "a".into(),
            addr: "a:1".into(),
            generation: "ga".into(),
            lease_expires_ms: now + 10_000,
            lease_ttl_ms: 10_000,
        };
        let mut health = celld_logic::log_evict::FollowerHealth::default();
        health.append_failed("a", "ga", now, now + 1_000);
        // Still sitting out: the publish aborts.
        assert!(!member_locally_eligible(&health, &member, now, 0));
        // Its sit-out has passed (or it is another process): it publishes.
        assert!(member_locally_eligible(&health, &member, now + 1_000, 0));
        health.append_failed("a", "ga-old", now, now + 60_000);
        assert!(member_locally_eligible(&health, &member, now + 1_000, 0));
    }

    #[test]
    fn a_live_lease_is_not_sealed() {
        run(async {
            let (_dir, bucket) = bucket();
            lease_in(&bucket, crate::ownership_store::now_ms() + 60_000).await;

            let error = seal_absent_log(&bucket, "dead").await.unwrap_err();

            assert!(format!("{error:#}").contains("lease is live"));
            assert!(read_record(&bucket, "dead").await.unwrap().is_none());
        });
    }

    /// A session whose lease an operator deleted leaves its objects behind.
    /// Sealing it "absent" would orphan acked rows with no record and no
    /// line: the seal declares the loss in a record instead.
    #[test]
    fn a_deleted_lease_with_surviving_objects_declares_a_loss() {
        run(async {
            let (_dir, bucket) = bucket();
            bucket
                .put("log/dead/gen9/bundle/e1-1.ltxb", vec![0xA5u8; 64])
                .await
                .unwrap();

            seal_absent_log(&bucket, "dead").await.unwrap();

            let (bytes, _) = bucket
                .get("log/dead/gen9.loss.json")
                .await
                .unwrap()
                .expect("a deleted lease with objects leaves a loss record");
            let loss: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(loss["leader"], "dead/gen9");
        });
    }

    /// The record names the first declaration, not the latest pass.
    #[test]
    fn a_second_pass_keeps_the_first_loss_declaration() {
        run(async {
            let (_dir, bucket) = bucket();
            bucket
                .put("log/dead/gen9/bundle/e1-1.ltxb", vec![0xA5u8; 64])
                .await
                .unwrap();
            seal_absent_log(&bucket, "dead").await.unwrap();
            let (first, _) = bucket
                .get("log/dead/gen9.loss.json")
                .await
                .unwrap()
                .unwrap();

            seal_absent_log(&bucket, "dead").await.unwrap();

            let (again, _) = bucket
                .get("log/dead/gen9.loss.json")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(first, again);
        });
    }

    /// A loss is per session: a later generation of the same node that is
    /// lost on its own gets its own record, and the earlier one stays.
    #[test]
    fn a_later_generation_is_declared_apart_from_an_earlier_one() {
        run(async {
            let (_dir, bucket) = bucket();
            bucket
                .put("log/dead/gen1/bundle/e1-1.ltxb", vec![1u8; 8])
                .await
                .unwrap();
            seal_absent_log(&bucket, "dead").await.unwrap();
            let (first, _) = bucket
                .get("log/dead/gen1.loss.json")
                .await
                .unwrap()
                .unwrap();
            bucket
                .put("log/dead/gen2/bundle/e1-1.ltxb", vec![2u8; 8])
                .await
                .unwrap();

            seal_absent_log(&bucket, "dead").await.unwrap();

            let (second, _) = bucket
                .get("log/dead/gen2.loss.json")
                .await
                .unwrap()
                .unwrap();
            let second: serde_json::Value = serde_json::from_slice(&second).unwrap();
            assert_eq!(second["leader"], "dead/gen2");
            let (kept, _) = bucket
                .get("log/dead/gen1.loss.json")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(first, kept, "the earlier declaration stands");
        });
    }

    /// Other nodes' objects, and the permanent loss records current code
    /// writes under this node's prefix, are not a surviving session.
    #[test]
    fn loss_records_and_sibling_names_are_not_a_surviving_session() {
        run(async {
            let (_dir, bucket) = bucket();
            bucket
                .put("log/dead2/gen1/bundle/e1-1.ltxb", vec![1u8; 8])
                .await
                .unwrap();
            bucket
                .put("log/dead/gen1.e7.loss.json", b"{}".to_vec())
                .await
                .unwrap();
            bucket
                .put("log/dead/gen1.bundle-e1-1.loss.json", b"{}".to_vec())
                .await
                .unwrap();

            seal_absent_log(&bucket, "dead").await.unwrap();

            assert!(
                bucket
                    .get("log/dead/gen1.loss.json")
                    .await
                    .unwrap()
                    .is_none(),
                "no session data survives, so no loss is declared"
            );
        });
    }

    /// A successor that installs its lease and writes a bundle between the
    /// lease read and the scan is alive: nothing is declared for it.
    #[test]
    fn a_session_whose_lease_appeared_meanwhile_is_not_declared_lost() {
        run(async {
            let (_dir, bucket) = bucket();
            let scanned: BTreeSet<String> = ["gen2".to_string()].into_iter().collect();
            bucket
                .put("log/dead/gen2/bundle/e1-1.ltxb", vec![2u8; 8])
                .await
                .unwrap();
            lease_in(&bucket, crate::ownership_store::now_ms() + 60_000).await;

            let declared = declare_absent_loss(&bucket, "dead", &scanned)
                .await
                .unwrap();

            assert!(!declared);
            assert!(bucket
                .get("log/dead/gen2.loss.json")
                .await
                .unwrap()
                .is_none());
        });
    }

    /// A leftover generation nobody proved recovered keeps its objects, and
    /// gets a loss record so the retired lease does not turn it into a
    /// silent seal.
    #[test]
    fn leftovers_without_proof_are_declared_and_kept() {
        run(async {
            let (_dir, bucket) = bucket();
            let etag = lease_in(&bucket, 1).await;
            bucket
                .put("log/dead/gen1/bundle/e1-1.ltxb", vec![1u8; 8])
                .await
                .unwrap();

            let retire = settle_leftover_generations(&bucket, "dead", "gen2", &etag)
                .await
                .unwrap();

            assert!(retire);
            assert!(bucket
                .get("log/dead/gen1/bundle/e1-1.ltxb")
                .await
                .unwrap()
                .is_some());
            assert!(bucket
                .get("log/dead/gen1.loss.json")
                .await
                .unwrap()
                .is_some());
        });
    }

    /// A successor that installs its lease and writes a bundle after the
    /// sweep read the dead record is alive: nothing is declared for it.
    #[test]
    fn a_successor_installed_after_the_read_is_left_alone() {
        run(async {
            let (_dir, bucket) = bucket();
            let stale = lease_in(&bucket, 1).await;
            bucket
                .put("log/dead/gen2/bundle/e1-1.ltxb", vec![2u8; 8])
                .await
                .unwrap();
            // The successor replaces the lease the sweep read.
            let (bytes, token) = bucket.get(&lease_key("dead")).await.unwrap().unwrap();
            bucket
                .put_cas(&lease_key("dead"), bytes.to_vec(), Some(&token))
                .await
                .unwrap()
                .expect("the successor's lease lands");

            let retire = settle_leftover_generations(&bucket, "dead", "gen1", &stale)
                .await
                .unwrap();

            assert!(!retire);
            assert!(bucket
                .get("log/dead/gen2/bundle/e1-1.ltxb")
                .await
                .unwrap()
                .is_some());
            assert!(bucket
                .get("log/dead/gen2.loss.json")
                .await
                .unwrap()
                .is_none());
        });
    }

    #[test]
    fn a_missing_lease_is_left_alone() {
        run(async {
            let (_dir, bucket) = bucket();
            seal_absent_log(&bucket, "dead").await.unwrap();
            assert!(bucket.get(&lease_key("dead")).await.unwrap().is_none());
            assert!(
                surviving_generations(&bucket, "dead")
                    .await
                    .unwrap()
                    .is_empty(),
                "nothing was orphaned, so no loss is declared"
            );
        });
    }
}

#[cfg(test)]
mod recover_mode_tests {
    use super::RecoverMode;

    #[test]
    fn only_a_boots_own_predecessor_recovery_passes_the_registry_gate() {
        assert!(RecoverMode::Predecessor.passes_gate());
        assert!(
            !RecoverMode::Sweep.passes_gate(),
            "a sweep stays behind the gate"
        );
        assert!(
            !RecoverMode::Boot.passes_gate(),
            "another node's log recovered on a cold route stays behind the gate"
        );
    }
}

#[cfg(test)]
mod mark_wire_tests {
    use super::*;

    fn row() -> Entry {
        Entry {
            seq: 7,
            cell: "C:ab".into(),
            cell_epoch: 3,
            txid: 9,
            bytes: vec![1, 2, 3],
        }
    }

    fn mark() -> Entry {
        Entry {
            seq: 8,
            cell: "C:ab".into(),
            cell_epoch: 1,
            txid: MARK_TXID,
            bytes: vec![b'G'],
        }
    }

    /// A row is encoded as before marks existed: the bytes of a node with the
    /// flag `off` are unchanged.
    #[test]
    fn a_row_keeps_its_bytes() {
        let mut out = Vec::new();
        encode_entry(&row(), &mut out);
        let mut expected = Vec::new();
        expected.extend_from_slice(b"CLE1");
        expected.extend_from_slice(&7_u64.to_le_bytes());
        expected.extend_from_slice(&4_u16.to_le_bytes());
        expected.extend_from_slice(b"C:ab");
        expected.extend_from_slice(&3_u64.to_le_bytes());
        expected.extend_from_slice(&9_u64.to_le_bytes());
        expected.extend_from_slice(&3_u32.to_le_bytes());
        expected.extend_from_slice(&[1, 2, 3]);
        assert_eq!(out, expected);
    }

    #[test]
    fn a_mark_has_its_own_magic_and_round_trips_in_an_append_and_a_tail() {
        let mut out = Vec::new();
        encode_entry(&mark(), &mut out);
        assert_eq!(&out[..4], b"CLG1");
        let request = AppendReq {
            leader: "n/g".into(),
            epoch: 1,
            truncate_to: 0,
            entries: vec![row(), mark()],
        };
        let decoded = decode_append(&encode_append(&request)).unwrap();
        assert!(!decoded.entries[0].is_mark());
        assert!(decoded.entries[1].is_mark());
        assert_eq!(decoded.entries[1].cell, "C:ab");
        // A decoder that only knows `CLE1` rejects the body: the first entry of
        // a batch of marks is refused, and so is a mark behind a row.
        let body = encode_append(&request);
        let first_mark = body
            .windows(4)
            .position(|window| window == b"CLG1")
            .expect("a mark in the body");
        let mut old = body.clone();
        old[first_mark + 3] = b'E';
        assert!(decode_append(&old).is_err(), "a mark is not a row");
    }

    #[test]
    fn a_row_cannot_pose_as_a_mark_or_the_reverse() {
        let mut out = Vec::new();
        encode_entry(&mark(), &mut out);
        out[..4].copy_from_slice(b"CLE1");
        assert!(decode_entry(&mut out.as_slice()).is_err());
        let mut out = Vec::new();
        encode_entry(&row(), &mut out);
        out[..4].copy_from_slice(b"CLG1");
        assert!(decode_entry(&mut out.as_slice()).is_err());
    }
}

#[cfg(test)]
mod boot_addr_recovery_tests {
    use super::*;

    const DEAD: &str = "a/g1";
    const EPOCH: u64 = 3;

    #[derive(Clone)]
    enum Answer {
        Ok(bytes::Bytes),
        Http(u16, bool),
    }

    /// Scripted answers by (address, path).
    struct Script {
        answers: HashMap<(String, String), Answer>,
    }

    impl Script {
        fn new() -> Self {
            Self {
                answers: HashMap::new(),
            }
        }

        fn on(mut self, addr: &str, path: &str, answer: Answer) -> Self {
            self.answers.insert((addr.into(), path.into()), answer);
            self
        }

        fn transport(self) -> Arc<dyn LogTransport> {
            Arc::new(self)
        }
    }

    impl LogTransport for Script {
        fn post<'a>(
            &'a self,
            _node: &'a str,
            addr: &'a str,
            path: &'a str,
            _body: Vec<u8>,
            _deadline: Option<std::time::Duration>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
        > {
            let answer = match self.answers.get(&(addr.to_string(), path.to_string())) {
                Some(Answer::Ok(bytes)) => Ok(bytes.clone()),
                Some(Answer::Http(status, peer)) => Err(anyhow::Error::new(PeerHttpError {
                    status: reqwest::StatusCode::from_u16(*status).unwrap(),
                    peer: *peer,
                })
                .context("peer answered")),
                None => Err(anyhow!("connection refused")),
            };
            Box::pin(async move { answer })
        }
    }

    fn seal(base: u64, end: u64, epoch: u64) -> Answer {
        let resp = SealResp {
            end,
            base: Some(base),
            fragment_epoch: epoch,
            held_fragment_epoch: Some(epoch),
        };
        Answer::Ok(serde_json::to_vec(&resp).unwrap().into())
    }

    fn entry(seq: u64) -> Entry {
        Entry {
            seq,
            cell: "c".into(),
            cell_epoch: 1,
            txid: seq,
            bytes: vec![seq as u8],
        }
    }

    const STALE_BYTES: [u8; 1] = [99];

    /// A row of an old fragment: the same sequence, other contents.
    fn stale_entry(seq: u64) -> Entry {
        Entry {
            seq,
            cell: "c".into(),
            cell_epoch: 1,
            txid: seq,
            bytes: STALE_BYTES.to_vec(),
        }
    }

    fn tail(base: u64, end: u64, complete: bool, epoch: u64, entries: Vec<Entry>) -> Answer {
        let resp = TailResp {
            range: TailRange {
                fragment_epoch: epoch,
                base,
                end,
                complete,
            },
            entries,
        };
        Answer::Ok(encode_tail_resp(&resp).into())
    }

    fn refused(status: u16, peer: bool) -> Answer {
        Answer::Http(status, peer)
    }

    fn run<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn candidates(addrs: &[&str], read_failed: bool) -> Candidates {
        Candidates {
            addrs: addrs.iter().map(ToString::to_string).collect(),
            read_failed,
        }
    }

    const SEAL: &str = "/peer/log/seal";
    const TAIL: &str = "/peer/log/tail";

    /// Ask every candidate in order, as recovery does.
    fn probe_all(transport: &Arc<dyn LogTransport>, candidates: &Candidates) -> MemberFate {
        run(async {
            let mut fate = MemberFate::new(candidates.read_failed);
            for addr in &candidates.addrs {
                fate.absorb(probe_member(transport, DEAD, EPOCH, "m", addr).await);
                if fate.witness {
                    break;
                }
            }
            fate
        })
    }

    /// The local store runs on the process's execution domain, which a test
    /// binary has to bind once.
    fn run_store<T>(future: impl std::future::Future<Output = T>) -> T {
        crate::asyncrt::install_test_host_runtime().block_on(future)
    }

    fn store() -> (tempfile::TempDir, Bucket) {
        let dir = tempfile::TempDir::new().unwrap();
        let bucket = crate::dev::open_local_bucket(&dir.path().join("store.db")).unwrap();
        (dir, bucket)
    }

    async fn stored_addr(bucket: &Bucket) -> Option<String> {
        let (bytes, _) = bucket.get(&boot_addr_key("m")).await.unwrap()?;
        decode_boot_addr("m", &bytes)
    }

    // A failed read of the published address is not an absent one.
    #[test]
    fn a_failed_boot_address_read_leaves_the_member_undecided() {
        let read_failed = candidate_addrs("m", Some("lease:1"), Err(anyhow!("bucket unavailable")));
        assert!(read_failed.read_failed);
        // The lease address is still asked.
        assert_eq!(read_failed.addrs, ["lease:1"]);
        let transport = Script::new().transport();
        let fate = probe_all(&transport, &read_failed);
        assert!(!fate.witness);
        // Long dead, silent, past the hold: gone, unless the read failed.
        assert!(fate.undecided(false, true, false));
        let absent = candidate_addrs("m", Some("lease:1"), Ok(None));
        assert!(!absent.read_failed);
        assert!(!probe_all(&transport, &absent).undecided(false, true, false));
    }

    #[test]
    fn the_published_address_is_asked_first_and_not_twice() {
        let both = candidate_addrs("m", Some("old:1"), Ok(Some("new:2".into())));
        assert_eq!(both.addrs, ["new:2", "old:1"]);
        let same = candidate_addrs("m", Some("same:1"), Ok(Some("same:1".into())));
        assert_eq!(same.addrs, ["same:1"]);
    }

    // A corrupt record names no address: the lease address is still asked.
    #[test]
    fn a_corrupt_boot_address_is_counted_and_names_no_address() {
        let before = CORRUPT_BOOT_ADDRS.load(Ordering::Relaxed);
        assert_eq!(decode_boot_addr("m", b"{"), None);
        assert!(CORRUPT_BOOT_ADDRS.load(Ordering::Relaxed) > before);
        let candidates = candidate_addrs("m", Some("lease:1"), Ok(decode_boot_addr("m", b"\xff")));
        assert!(!candidates.read_failed);
        assert_eq!(candidates.addrs, ["lease:1"]);
    }

    // A member that is not listening yet is not gone inside the hold.
    #[test]
    fn a_silent_long_dead_member_is_gone_only_past_the_boot_hold() {
        // answered, live, long dead, in hold
        assert!(unreached_is_undecided(false, false, true, true));
        assert!(!unreached_is_undecided(false, false, true, false));
        // A lease that is only just lapsed is undecided whatever the hold.
        assert!(unreached_is_undecided(false, false, false, false));
        assert!(unreached_is_undecided(false, true, true, false));
        assert!(unreached_is_undecided(true, false, true, false));
    }

    // The hold covers the ladder up to its final attempt.
    #[test]
    fn the_boot_hold_covers_the_ladder_up_to_its_final_attempt() {
        let ttl_ms = 10_000_u64;
        let hold = boot_hold_ms(ttl_ms, None);
        // Where each attempt starts: the waits are one, two, three terms.
        let mut ladder = RecoveryLadder::new(std::time::Duration::from_millis(ttl_ms));
        let failure = anyhow!("no complete true witness among {{}} and 1 member(s) undecided");
        let mut starts = vec![0_u64];
        while let Some(wait) = ladder.next(&failure) {
            starts.push(starts.last().unwrap() + wait.as_millis() as u64);
        }
        assert_eq!(starts, [0, 10_000, 30_000, 60_000]);
        let last = *starts.last().unwrap();
        for start in &starts[..starts.len() - 1] {
            assert!(
                in_boot_hold(*start, 0, hold),
                "an attempt at {start} ms must not declare a loss"
            );
        }
        // Only the last attempt may, with a margin before it.
        assert!(!in_boot_hold(last, 0, hold));
        assert!(hold < last);
        assert_eq!(hold, 50_000);
        // It scales with the lease term, and the setting wins, 0 included.
        assert_eq!(boot_hold_ms(1_000, None), 5_000);
        assert_eq!(boot_hold_ms(ttl_ms, Some(7)), 7);
        assert_eq!(boot_hold_ms(ttl_ms, Some(0)), 0);
        assert!(!in_boot_hold(1, 0, 0));
        // `started_ms` is on the monotonic clock: a process that has been up
        // for exactly the hold is out of it.
        assert!(in_boot_hold(149_999, 100_000, hold));
        assert!(!in_boot_hold(150_000, 100_000, hold));
    }

    #[test]
    fn a_published_address_carries_the_identity_of_its_boot() {
        let bytes = encode_boot_addr("m", "m/g7", 1234, "10.0.0.5:9");
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["node"], "m");
        assert_eq!(value["session"], "m/g7");
        assert_eq!(value["boot_at_ms"], 1234);
        assert_eq!(decode_boot_addr("m", &bytes).as_deref(), Some("10.0.0.5:9"));
        // Another node's record, or a session of another node, is not this
        // node's address.
        assert_eq!(decode_boot_addr("other", &bytes), None);
        let misfiled = encode_boot_addr("m", "x/g7", 1, "a:1");
        assert_eq!(decode_boot_addr("m", &misfiled), None);
    }

    // Only a reply that is not celld's is not the member.
    #[test]
    fn a_reply_of_the_peer_protocol_keeps_the_member_undecided() {
        for (status, peer, answered) in [
            // Not celld at all: whatever holds the address now.
            (404, false, false),
            (401, false, false),
            (400, false, false),
            // Anything celld says stays undecided: skew, replay protection,
            // another version, a wrong-target refusal nobody authenticated.
            (401, true, true),
            (403, true, true),
            (404, true, true),
            (405, true, true),
            (409, true, true),
            (400, true, true),
            (503, true, true),
        ] {
            let transport = Script::new()
                .on("a:1", SEAL, refused(status, peer))
                .transport();
            let probe = run(probe_member(&transport, DEAD, EPOCH, "m", "a:1"));
            assert!(
                matches!(probe, Probe::Unreached { answered: got } if got == answered),
                "{status} peer={peer}"
            );
        }
    }

    #[test]
    fn a_stranger_on_a_reused_address_does_not_block_a_loss_decision() {
        let transport = Script::new()
            .on("new:2", SEAL, refused(404, false))
            .transport();
        let fate = probe_all(&transport, &candidates(&["new:2", "old:1"], false));
        assert!(!fate.undecided(false, true, false));
        // A celld process there, even one that refuses with a 409, keeps the
        // member undecided: no refusal proves which node refused.
        let transport = Script::new()
            .on("new:2", SEAL, refused(409, true))
            .transport();
        let fate = probe_all(&transport, &candidates(&["new:2", "old:1"], false));
        assert!(fate.undecided(false, true, false));
    }

    // At the transport: a real reply of another protocol version is a celld
    // answer, and a reply with no version header is not.
    #[test]
    fn a_member_on_another_protocol_version_is_still_an_answer() {
        async fn reply_with(headers: &'static str) -> anyhow::Error {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let server = async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = [0_u8; 4096];
                let _ = stream.read(&mut buffer).await;
                let reply = format!(
                    "HTTP/1.1 401 Unauthorized\r\n{headers}content-length: 0\r\nconnection: close\r\n\r\n"
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            };

            let auth = Arc::new(PeerAuth::new([7_u8; 32], "a").unwrap());
            let transport = SignedPeerTransport::new(auth);
            let request = transport.post("m", &addr, "/peer/log/seal", b"{}".to_vec(), None);
            let (_, outcome) = futures_util::future::join(server, request).await;
            outcome.expect_err("the member refuses")
        }
        run(async {
            for version in [
                "x-cells-peer-version: 99\r\n",
                "x-cells-peer-version: 1\r\n",
            ] {
                let error = reply_with(version).await;
                assert!(member_answered(&error), "{version}: {error:#}");
            }
            let error = reply_with("").await;
            assert!(!member_answered(&error), "{error:#}");
        });
    }

    // Seal and tail are judged together per address.
    #[test]
    fn an_address_that_seals_but_cannot_supply_the_fragment_does_not_end_the_search() {
        let transport = Script::new()
            // The first address seals, and its tail is incomplete.
            .on("first:1", SEAL, seal(0, 2, EPOCH))
            .on("first:1", TAIL, tail(0, 2, false, EPOCH, vec![entry(1)]))
            // The second holds the intact fragment.
            .on("second:2", SEAL, seal(0, 2, EPOCH))
            .on(
                "second:2",
                TAIL,
                tail(0, 2, true, EPOCH, vec![entry(1), entry(2)]),
            )
            .transport();
        let fate = probe_all(&transport, &candidates(&["first:1", "second:2"], false));
        assert!(fate.witness);
        assert!(fate.entries.iter().any(|entry| entry.seq == 2));
        assert!(!fate.undecided(false, true, false));
    }

    #[test]
    fn a_tail_that_cannot_be_read_at_one_address_keeps_the_member_undecided() {
        let transport = Script::new()
            .on("first:1", SEAL, seal(0, 2, EPOCH))
            .on("first:1", TAIL, refused(400, true))
            .transport();
        let fate = probe_all(&transport, &candidates(&["first:1", "second:2"], false));
        assert!(!fate.witness);
        assert!(fate.undecided(false, true, false));
    }

    /// A member whose tail holds [good, bad, good] is still a complete witness,
    /// and recovery gathers the two good rows and sets the bad one aside.
    #[test]
    fn a_member_tail_with_one_bad_row_is_a_witness_and_its_other_rows_are_gathered() {
        let bad = |seq: u64| Entry {
            cell: "../x".into(),
            ..entry(seq)
        };
        let transport = Script::new()
            .on("m:1", SEAL, seal(0, 3, EPOCH))
            .on(
                "m:1",
                TAIL,
                tail(0, 3, true, EPOCH, vec![entry(1), bad(2), entry(3)]),
            )
            .transport();
        let fate = probe_all(&transport, &candidates(&["m:1"], false));
        assert!(fate.witness, "the member's tail still covers its range");
        assert!(!fate.undecided(false, true, false));
        let mut gathered = BTreeMap::new();
        let mut marks = BTreeSet::new();
        let mut left_out = Vec::new();
        gather_member_rows("m", fate.entries, &mut gathered, &mut marks, &mut left_out);
        let keys: Vec<_> = gathered.keys().cloned().collect();
        assert_eq!(
            keys,
            [("c".to_string(), 1, 1), ("c".to_string(), 1, 3)],
            "the two good rows land, and nothing is keyed by the bad name"
        );
        assert_eq!(left_out.len(), 1);
        assert_eq!(left_out[0].0, "m");
        assert_eq!(left_out[0].1.seq, Some(2));
    }

    /// The record lands beside the log record, and neither a scan for a
    /// surviving session nor a garbage collection reads it.
    #[test]
    fn the_set_aside_record_is_no_session_data_and_is_not_collected() {
        run_store(async {
            let (_dir, bucket) = store();
            let (_, aside) = split_set_aside(vec![Entry {
                cell: "../x".into(),
                ..entry(2)
            }]);
            write_set_aside_record(
                &bucket,
                "dead/gen1",
                7,
                "node-b",
                &[("m".to_string(), aside[0].clone())],
            )
            .await
            .unwrap();
            let (bytes, _) = bucket
                .get("log/dead/gen1.e7.set-aside.json")
                .await
                .unwrap()
                .expect("the record is written");
            let record: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(record["rows"][0]["seq"], 2);
            assert!(surviving_objects(&bucket, "dead").await.unwrap().is_empty());
            seal_absent_log(&bucket, "dead").await.unwrap();
            assert!(
                bucket
                    .get("log/dead/gen1.loss.json")
                    .await
                    .unwrap()
                    .is_none(),
                "no session data survives, so no loss is declared"
            );
            assert!(
                bucket
                    .get("log/dead/gen1.e7.set-aside.json")
                    .await
                    .unwrap()
                    .is_some(),
                "sealing leaves the record"
            );
        });
    }

    #[test]
    fn an_incomplete_fragment_at_every_address_is_conclusive() {
        let transport = Script::new()
            .on("first:1", SEAL, seal(0, 2, EPOCH))
            .on("first:1", TAIL, tail(0, 2, false, EPOCH, vec![entry(1)]))
            .transport();
        let fate = probe_all(&transport, &candidates(&["first:1"], false));
        assert!(!fate.witness);
        assert!(!fate.undecided(false, true, false));
    }

    // Retirement tombstones only the record of the retired lease's own boot.
    #[test]
    fn retirement_keeps_a_successors_address_and_takes_the_retired_ones() {
        run_store(async {
            let (_dir, bucket) = store();
            let key = boot_addr_key("m");
            // A successor published inside the old lease term.
            bucket
                .put(&key, encode_boot_addr("m", "m/g2", 100, "new:2"))
                .await
                .unwrap();
            assert!(!retire_boot_addr(&bucket, "m", "m/g1").await.unwrap());
            assert_eq!(stored_addr(&bucket).await.as_deref(), Some("new:2"));
            // The retired lease's own boot.
            assert!(retire_boot_addr(&bucket, "m", "m/g2").await.unwrap());
            assert_eq!(stored_addr(&bucket).await, None);
            // Retiring a tombstone is a no-op.
            assert!(!retire_boot_addr(&bucket, "m", "m/g2").await.unwrap());
            // A damaged record goes too.
            bucket.put(&key, b"{".to_vec()).await.unwrap();
            assert!(retire_boot_addr(&bucket, "m", "m/g1").await.unwrap());
        });
    }

    #[test]
    fn retirement_loses_to_a_publish_that_lands_between_its_read_and_its_write() {
        run_store(async {
            let (_dir, bucket) = store();
            let key = boot_addr_key("m");
            bucket
                .put(&key, encode_boot_addr("m", "m/g1", 100, "old:1"))
                .await
                .unwrap();
            // The very record the retirement is for, republished under the
            // same session between its read and its write.
            let landed = retire_boot_addr_racing(&bucket, "m", "m/g1", async {
                bucket
                    .put(&key, encode_boot_addr("m", "m/g1", 900, "again:3"))
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
            assert!(!landed, "the stale tombstone must not land");
            assert_eq!(stored_addr(&bucket).await.as_deref(), Some("again:3"));
        });
    }

    // A restarted node's address replaces the record of any other session,
    // whatever its host clock said: wall clocks do not order boots.
    #[test]
    fn a_restarted_nodes_address_replaces_a_record_from_a_later_clock() {
        run_store(async {
            let (_dir, bucket) = store();
            // The previous boot's host clock was ahead.
            publish_boot_addr_to(&bucket, "m", "m/g1", "old:1", 9_000_000)
                .await
                .unwrap();
            publish_boot_addr_to(&bucket, "m", "m/g2", "new:2", 1_000)
                .await
                .unwrap();
            assert_eq!(stored_addr(&bucket).await.as_deref(), Some("new:2"));
            // A tombstone and a damaged record are replaced too, and the
            // same boot publishing again is a plain overwrite.
            bucket
                .put(&boot_addr_key("m"), retired_boot_addr("m"))
                .await
                .unwrap();
            publish_boot_addr_to(&bucket, "m", "m/g3", "three:3", 1)
                .await
                .unwrap();
            assert_eq!(stored_addr(&bucket).await.as_deref(), Some("three:3"));
            bucket
                .put(&boot_addr_key("m"), b"{".to_vec())
                .await
                .unwrap();
            publish_boot_addr_to(&bucket, "m", "m/g4", "four:4", 1)
                .await
                .unwrap();
            assert_eq!(stored_addr(&bucket).await.as_deref(), Some("four:4"));
        });
    }

    // A late write from a dead process lands on a stale etag and loses.
    #[test]
    fn a_late_write_from_a_dead_boot_loses_to_the_etag() {
        run_store(async {
            let (_dir, bucket) = store();
            publish_boot_addr_to(&bucket, "m", "m/g1", "old:1", 100)
                .await
                .unwrap();
            // The dead boot read the record, and its write is still in flight
            // when the next boot publishes.
            let landed = publish_boot_addr_attempt(&bucket, "m", "m/g1", "old:1", 100, async {
                publish_boot_addr_to(&bucket, "m", "m/g2", "new:2", 50)
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
            assert!(!landed, "the late write must not land");
            assert_eq!(stored_addr(&bucket).await.as_deref(), Some("new:2"));
        });
    }

    // Rows of another fragment are not merged with the recovered one's.
    #[test]
    fn rows_of_a_stale_fragment_are_not_taken() {
        let transport = Script::new()
            // The stale published address answers first with an old
            // fragment (epoch 2) and its rows.
            .on("stale:1", SEAL, seal(0, 2, 2))
            .on(
                "stale:1",
                TAIL,
                tail(0, 2, true, 2, vec![stale_entry(1), stale_entry(2)]),
            )
            // The lease address holds the fragment of the epoch recovered.
            .on("lease:2", SEAL, seal(0, 2, EPOCH))
            .on(
                "lease:2",
                TAIL,
                tail(0, 2, true, EPOCH, vec![entry(1), entry(2)]),
            )
            .transport();
        let fate = probe_all(&transport, &candidates(&["stale:1", "lease:2"], false));
        assert!(fate.witness);
        let seqs: Vec<u64> = fate.entries.iter().map(|entry| entry.seq).collect();
        assert_eq!(seqs, [1, 2], "only the fragment being recovered");
        assert!(
            fate.entries.iter().all(|entry| entry.bytes != STALE_BYTES),
            "no row of the stale fragment"
        );
        assert_eq!(fate.discarded_rows, 2);
        // Alone, a stale address contributes no rows either.
        let alone = probe_all(
            &Script::new()
                .on("stale:1", SEAL, seal(0, 2, 2))
                .on(
                    "stale:1",
                    TAIL,
                    tail(0, 2, true, 2, vec![stale_entry(1), stale_entry(2)]),
                )
                .transport(),
            &candidates(&["stale:1"], false),
        );
        assert!(!alone.witness);
        assert!(alone.entries.is_empty());
        assert_eq!(alone.discarded_rows, 2);
    }

    // A silent member is judged gone only on the boot ladder's final attempt.
    #[test]
    fn a_long_claim_wait_cannot_declare_a_loss_before_the_final_attempt() {
        // The ladder tells each attempt whether it is the last.
        let mut ladder = RecoveryLadder::new(std::time::Duration::from_millis(1));
        let failure = anyhow!("undecided");
        let mut finals = Vec::new();
        loop {
            finals.push(ladder.is_final_attempt());
            if ladder.next(&failure).is_none() {
                break;
            }
        }
        assert_eq!(finals, [false, false, false, true]);
        // Attempt 1 waited behind another node's claim past the hold: the
        // hold has run out (`hold_running` false), and it still blocks.
        assert!(boot_hold_blocks(RecoverMode::Predecessor, false, false));
        // The final attempt decides once the hold has elapsed...
        assert!(!boot_hold_blocks(RecoverMode::Predecessor, true, false));
        // ...and not before.
        assert!(boot_hold_blocks(RecoverMode::Predecessor, true, true));
        // A sweep and a later recovery keep the time rule alone.
        for mode in [RecoverMode::Sweep, RecoverMode::Boot] {
            assert!(!boot_hold_blocks(mode, false, false));
            assert!(boot_hold_blocks(mode, false, true));
        }
    }

    // The refusal says why each member is undecided.
    #[test]
    fn an_undecided_member_is_named_with_its_reason() {
        let none = MemberFate::new(false);
        assert_eq!(undecided_reason(false, false, &none), "no answer");
        assert!(undecided_reason(true, false, &none).contains("lease"));
        assert!(undecided_reason(false, true, &none).contains("address"));
        let transport = Script::new()
            .on("a:1", SEAL, refused(401, true))
            .transport();
        let answered = probe_all(&transport, &candidates(&["a:1"], false));
        assert!(undecided_reason(false, false, &answered).contains("without a complete witness"));
    }

    // A follower that does not say which fragment it holds is undecided
    // unless it gave a complete witness, and its readable rows are kept.
    #[test]
    fn an_older_follower_without_a_held_epoch_keeps_its_rows_and_is_not_conclusive() {
        // The seal omits `held_fragment_epoch`, and `fragment_epoch` is 0, as
        // for an incomplete retained range; the tail is a real fragment of the
        // epoch being recovered, and incomplete.
        let omitted = SealResp {
            end: 2,
            base: Some(0),
            fragment_epoch: 0,
            held_fragment_epoch: None,
        };
        let transport = Script::new()
            .on(
                "old:1",
                SEAL,
                Answer::Ok(serde_json::to_vec(&omitted).unwrap().into()),
            )
            .on("old:1", TAIL, tail(0, 2, false, EPOCH, vec![entry(1)]))
            .transport();
        let fate = probe_all(&transport, &candidates(&["old:1"], false));
        assert!(!fate.witness);
        assert_eq!(fate.entries.len(), 1, "the readable rows are kept");
        assert_eq!(fate.discarded_rows, 0);
        // Not conclusive: no loss on this basis alone.
        assert!(fate.undecided(false, true, false));
        assert!(!fate.held_unread, "nothing proved what it holds");
        // A tail naming another fragment is another fragment's rows.
        let transport = Script::new()
            .on(
                "old:1",
                SEAL,
                Answer::Ok(serde_json::to_vec(&omitted).unwrap().into()),
            )
            .on("old:1", TAIL, tail(0, 2, false, 2, vec![stale_entry(1)]))
            .transport();
        let fate = probe_all(&transport, &candidates(&["old:1"], false));
        assert!(fate.entries.is_empty());
        assert!(fate.undecided(false, true, false));
    }

    // A member's rows come from one address only.
    #[test]
    fn a_members_rows_come_from_one_address_never_merged() {
        let row = |seq: u64, txid: u64| Entry {
            seq,
            cell: "c".into(),
            cell_epoch: 1,
            txid,
            bytes: vec![txid as u8],
        };
        // An incomplete copy and a complete copy diverge on the txid of the
        // same sequence.
        let transport = Script::new()
            .on("first:1", SEAL, seal(0, 2, EPOCH))
            .on("first:1", TAIL, tail(0, 2, false, EPOCH, vec![row(1, 11)]))
            .on("second:2", SEAL, seal(0, 2, EPOCH))
            .on(
                "second:2",
                TAIL,
                tail(0, 2, true, EPOCH, vec![row(1, 21), row(2, 22)]),
            )
            .transport();
        let fate = probe_all(&transport, &candidates(&["first:1", "second:2"], false));
        assert!(fate.witness);
        let rows: Vec<(u64, u64)> = fate.entries.iter().map(|e| (e.seq, e.txid)).collect();
        assert_eq!(rows, [(1, 21), (2, 22)], "only the complete address's rows");
        assert_eq!(fate.discarded_rows, 1);
        // Two incomplete copies: the one with the most rows, not both.
        let transport = Script::new()
            .on("first:1", SEAL, seal(0, 3, EPOCH))
            .on("first:1", TAIL, tail(0, 3, false, EPOCH, vec![row(1, 11)]))
            .on("second:2", SEAL, seal(0, 3, EPOCH))
            .on(
                "second:2",
                TAIL,
                tail(0, 3, false, EPOCH, vec![row(1, 21), row(2, 22)]),
            )
            .transport();
        let fate = probe_all(&transport, &candidates(&["first:1", "second:2"], false));
        assert!(!fate.witness);
        let rows: Vec<(u64, u64)> = fate.entries.iter().map(|e| (e.seq, e.txid)).collect();
        assert_eq!(rows, [(1, 21), (2, 22)]);
    }

    // The hold must stay below the start of the last attempt.
    #[test]
    fn a_boot_hold_that_could_never_decide_is_refused_and_clamped() {
        // Six lease terms is where the last attempt starts.
        assert!(validate_boot_hold(10_000, None).is_ok());
        assert!(validate_boot_hold(10_000, Some(0)).is_ok());
        assert!(validate_boot_hold(10_000, Some(59_999)).is_ok());
        let error = validate_boot_hold(10_000, Some(60_000)).unwrap_err();
        assert!(error.to_string().contains("CELLD_RECOVERY_LOSS_HOLD_MS"));
        assert!(validate_boot_hold(1_000, Some(30_000)).is_err());
        // A TTL lowered under a fixed value: the node's TTL decides.
        assert!(validate_boot_hold(5_000, Some(40_000)).is_err());
        // The hold in use is clamped too, whatever got through.
        assert_eq!(boot_hold_ms(10_000, Some(1_000_000)), 59_999);
        assert_eq!(boot_hold_ms(10_000, Some(30_000)), 30_000);
    }

    // A stale address that answers with another fragment must not make the
    // member conclusive while its real address refuses as a live peer.
    #[test]
    fn a_peer_refusal_behind_a_stale_address_keeps_the_member_undecided() {
        // The stale address names another fragment (epoch 2).
        let stale_other = Script::new()
            .on("stale:1", SEAL, seal(0, 2, 2))
            .on(
                "stale:1",
                TAIL,
                tail(0, 2, true, 2, vec![stale_entry(1), stale_entry(2)]),
            )
            .on("real:2", SEAL, refused(401, true));
        let fate = probe_all(
            &stale_other.transport(),
            &candidates(&["stale:1", "real:2"], false),
        );
        assert!(!fate.witness);
        assert!(fate.reached_any && fate.answered);
        assert!(fate.undecided(false, true, false));
        // The same with a stale address holding an incomplete fragment of
        // the right epoch.
        let stale_incomplete = Script::new()
            .on("stale:1", SEAL, seal(0, 2, EPOCH))
            .on("stale:1", TAIL, tail(0, 2, false, EPOCH, vec![entry(1)]))
            .on("real:2", SEAL, refused(403, true));
        let fate = probe_all(
            &stale_incomplete.transport(),
            &candidates(&["stale:1", "real:2"], false),
        );
        assert!(fate.undecided(false, true, false));
        // Without the refusal, the incomplete fragment is conclusive.
        let alone = Script::new().on("stale:1", SEAL, seal(0, 2, EPOCH)).on(
            "stale:1",
            TAIL,
            tail(0, 2, false, EPOCH, vec![entry(1)]),
        );
        let fate = probe_all(&alone.transport(), &candidates(&["stale:1"], false));
        assert!(!fate.undecided(false, true, false));
    }

    // A boot that could not publish runs only at an unchanged address.
    #[test]
    fn a_boot_that_could_not_publish_continues_only_at_an_unchanged_address() {
        assert!(unpublished_boot_may_continue(Some("a:1"), true, "a:1"));
        assert!(!unpublished_boot_may_continue(Some("a:1"), true, "b:2"));
        // No lease record: no predecessor to recover.
        assert!(unpublished_boot_may_continue(None, true, "b:2"));
        // The lease could not be read, so nothing is known.
        assert!(!unpublished_boot_may_continue(None, false, "b:2"));
    }

    // A declaration applies only to a member probed first, with no complete
    // witness and no live lease.
    #[test]
    fn a_declaration_applies_only_to_a_member_that_gave_no_complete_witness() {
        // Alive and holding a complete fragment: used as usual.
        assert_eq!(
            apply_declaration(true, true, false, false, false),
            Declaration::Ignored
        );
        assert_eq!(
            apply_declaration(true, true, true, false, false),
            Declaration::Ignored
        );
        // Unreachable, or answered without a complete fragment.
        assert_eq!(
            apply_declaration(true, false, false, false, false),
            Declaration::Applied
        );
        // A live lease refuses it.
        assert_eq!(
            apply_declaration(true, false, true, false, false),
            Declaration::Refused
        );
        assert_eq!(
            apply_declaration(false, false, false, false, false),
            Declaration::None
        );
        // A lease or a published address that could not be read proves
        // nothing: not applied.
        assert_eq!(
            apply_declaration(true, false, false, true, false),
            Declaration::Unproven
        );
        // A complete fragment still wins over an unread lease.
        assert_eq!(
            apply_declaration(true, true, false, true, false),
            Declaration::Ignored
        );
    }

    // A member that proved it holds the fragment is never declared gone, even
    // when its tail could not be read.
    #[test]
    fn a_member_that_proved_it_holds_the_fragment_is_never_declared_gone() {
        // The seal names the fragment of the epoch, and the tail read fails.
        let transport = Script::new()
            .on("m:1", SEAL, seal(0, 2, EPOCH))
            .on("m:1", TAIL, refused(400, true))
            .transport();
        let fate = probe_all(&transport, &candidates(&["m:1"], false));
        assert!(!fate.witness && fate.held_unread);
        assert_eq!(
            apply_declaration(true, fate.witness, false, false, fate.held_unread),
            Declaration::Held
        );
        assert!(fate.undecided(false, true, false));
        // A member whose seal names another fragment proved nothing of the
        // kind, and an incomplete tail it did read is conclusive.
        let other = Script::new()
            .on("m:1", SEAL, seal(0, 2, 2))
            .on("m:1", TAIL, refused(400, true))
            .transport();
        let fate = probe_all(&other, &candidates(&["m:1"], false));
        assert!(!fate.held_unread);
        assert_eq!(
            apply_declaration(true, fate.witness, false, false, fate.held_unread),
            Declaration::Applied
        );
        let incomplete = Script::new()
            .on("m:1", SEAL, seal(0, 2, EPOCH))
            .on("m:1", TAIL, tail(0, 2, false, EPOCH, vec![entry(1)]))
            .transport();
        let fate = probe_all(&incomplete, &candidates(&["m:1"], false));
        assert!(!fate.held_unread);
    }

    #[test]
    fn a_declared_member_that_answers_with_a_complete_fragment_is_a_witness() {
        let transport = Script::new()
            .on("m:1", SEAL, seal(0, 2, EPOCH))
            .on(
                "m:1",
                TAIL,
                tail(0, 2, true, EPOCH, vec![entry(1), entry(2)]),
            )
            .transport();
        let fate = probe_all(&transport, &candidates(&["m:1"], false));
        assert!(fate.witness);
        assert_eq!(
            apply_declaration(true, fate.witness, false, false, fate.held_unread),
            Declaration::Ignored
        );
    }

    // Only the boot's own predecessor recovery uses the declaration.
    #[test]
    fn a_sweep_and_a_later_recovery_ignore_the_declaration() {
        let declared: BTreeSet<String> = ["m".to_string()].into();
        assert_eq!(
            declared_for_mode(&declared, RecoverMode::Predecessor),
            declared
        );
        assert!(declared_for_mode(&declared, RecoverMode::Sweep).is_empty());
        assert!(declared_for_mode(&declared, RecoverMode::Boot).is_empty());
    }

    // The loss record says that an operator's declaration produced it.
    #[test]
    fn a_loss_record_names_the_members_the_operator_declared() {
        let ensemble: BTreeSet<String> = ["a".to_string(), "b".to_string()].into();
        let plain = loss_record("n/g", 3, 7, "n", &ensemble, &[]);
        assert_eq!(plain["operator_declared_gone"], serde_json::json!([]));
        assert!(!plain["note"].as_str().unwrap().contains("operator"));
        let declared = loss_record("n/g", 3, 7, "n", &ensemble, &["a".to_string()]);
        assert_eq!(declared["operator_declared_gone"], serde_json::json!(["a"]));
        let note = declared["note"].as_str().unwrap();
        assert!(note.contains("operator") && note.contains("a is permanently gone"));
    }

    // The hold check and the clamp use one term.
    #[test]
    fn the_hold_check_and_the_clamp_use_the_same_term() {
        // A term under a second is raised to a second by both.
        assert!(validate_boot_hold(100, Some(5_999)).is_ok());
        assert!(validate_boot_hold(100, Some(6_000)).is_err());
        assert_eq!(boot_hold_ms(100, Some(1_000_000)), 5_999);
        assert_eq!(boot_hold_ms(100, None), 5_000);
        // The grace the GC shares with recovery.
        assert_eq!(member_loss_grace_ms(10_000), 30_000);
        assert_eq!(member_loss_grace_ms(1_000), 20_000);
    }

    // A lost swap ends with this boot's own address, whoever wrote meanwhile.
    #[test]
    fn a_lost_publish_race_ends_with_this_boots_own_address() {
        run_store(async {
            let (_dir, bucket) = store();
            publish_boot_addr_to(&bucket, "m", "m/g0", "zero:0", 1)
                .await
                .unwrap();
            // A dead earlier boot's late write lands inside the window.
            publish_boot_addr_racing(&bucket, "m", "m/g1", "one:1", 2, async {
                publish_boot_addr_to(&bucket, "m", "m/g0", "late:0", 3)
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
            assert_eq!(stored_addr(&bucket).await.as_deref(), Some("one:1"));
            // A tombstone that lands in the window is written over too.
            publish_boot_addr_racing(&bucket, "m", "m/g3", "three:3", 4, async {
                bucket
                    .put(&boot_addr_key("m"), retired_boot_addr("m"))
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
            assert_eq!(stored_addr(&bucket).await.as_deref(), Some("three:3"));
        });
    }

    // The hold counts from the start of the recovery, after the publish.
    #[test]
    fn the_hold_counts_from_the_start_of_the_recovery() {
        let slot = std::sync::atomic::AtomicU64::new(0);
        // Before the recovery begins, the manager's start is the origin.
        assert_eq!(boot_hold_origin(100, slot.load(Ordering::SeqCst)), 100);
        // The publish retried for 55 s against a 10 s-term ladder; the recovery
        // then begins and fixes the origin once.
        note_recovery_started(&slot, 55_100);
        note_recovery_started(&slot, 70_000);
        let origin = boot_hold_origin(100, slot.load(Ordering::SeqCst));
        assert_eq!(origin, 55_100);
        let hold = boot_hold_ms(10_000, None);
        // The ladder's attempts start at 0, 10, 30 and 60 s from the origin:
        // the first three are inside the hold, the last is past it, as if no
        // time had gone to the publish.
        for offset in [0_u64, 10_000, 30_000] {
            assert!(in_boot_hold(origin + offset, origin, hold));
        }
        assert!(!in_boot_hold(origin + 60_000, origin, hold));
        // Counted from the manager's start, the first attempt would already
        // be past the hold.
        assert!(!in_boot_hold(55_100, 100, hold));
    }

    #[test]
    fn declared_gone_members_are_node_names() {
        let members = parse_declared_gone("nodelog-1, nodelog-2,,").unwrap();
        assert_eq!(
            members.into_iter().collect::<Vec<_>>(),
            ["nodelog-1", "nodelog-2"]
        );
        assert!(parse_declared_gone("").unwrap().is_empty());
        assert!(parse_declared_gone("not a node/name").is_err());
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // Test tempdirs live outside the injected filesystem.
mod fragment_gc_tests {
    use super::*;

    fn test_bucket(dir: &std::path::Path) -> Arc<Bucket> {
        Arc::new(Bucket::open_dev(&dir.join("objects.sqlite3")).expect("dev bucket"))
    }

    async fn write_lease(bucket: &Bucket, node: &str, generation: &str, log: bool) {
        let record = log_tier::LogRecord {
            epoch: 4,
            ensemble: ["f1".to_string(), node.to_string()].into_iter().collect(),
            tiered: 0,
            state: LogState::Sealed,
            claimant: None,
            claimed_ms: None,
        };
        let mut wire: crate::ownership_store::NodeLeaseWire =
            serde_json::from_value(serde_json::json!({
                "node": node,
                "expires_ms": crate::ownership_store::now_ms() + 3_600_000,
                "ownership_index_generation": generation,
            }))
            .expect("lease wire");
        if log {
            wire.log = Some(log_to_wire(&record, false));
        }
        bucket
            .put(
                &lease_key(node),
                serde_json::to_vec(&wire).expect("encodes"),
            )
            .await
            .expect("lease puts");
    }

    fn write_fragment(dir: &std::path::Path, epoch: u64, end: u64, sealed_to: u64) {
        std::fs::create_dir_all(dir).expect("fragment dir");
        let state = FollowerState {
            fragment_epoch: epoch,
            base: 0,
            end,
            sealed_to,
        };
        std::fs::write(dir.join("state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
        for seq in 1..=end {
            std::fs::write(dir.join(format!("{seq}.entry")), b"x").unwrap();
        }
    }

    /// Three acknowledged rows on a follower's disk, the middle one under a
    /// name that is no cell, written as a release without the check could have.
    fn three_rows_with_one_bad() -> Vec<Entry> {
        let row = |seq: u64, cell: &str| Entry {
            seq,
            cell: cell.to_string(),
            cell_epoch: 1,
            txid: seq,
            bytes: vec![seq as u8],
        };
        vec![row(1, "C:one"), row(2, "../x"), row(3, "C:three")]
    }

    fn follower_state(end: u64) -> FollowerState {
        FollowerState {
            fragment_epoch: 6,
            base: 0,
            end,
            sealed_to: end,
        }
    }

    fn assert_tail_keeps_every_row(tail: &TailResp) {
        assert!(
            tail.range.complete,
            "one bad row must not make the tail incomplete"
        );
        assert_eq!(
            tail.entries.iter().map(|row| row.seq).collect::<Vec<_>>(),
            [1, 2, 3]
        );
    }

    #[test]
    fn a_follower_tail_reads_a_batch_file_with_one_bad_row_whole() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let store = FollowerStore::new(dir.path(), None, "f1");
            let fragment = dir.path().join("peerlog/dead/gen2");
            std::fs::create_dir_all(&fragment).unwrap();
            let state = follower_state(3);
            std::fs::write(
                fragment.join("state.json"),
                serde_json::to_vec(&state).unwrap(),
            )
            .unwrap();
            std::fs::write(
                fragment.join("1-3.batch"),
                encode_committed_batch(state, &three_rows_with_one_bad()),
            )
            .unwrap();
            let tail = store
                .tail(&TailReq {
                    leader: "dead/gen2".to_string(),
                })
                .await
                .unwrap();
            assert_tail_keeps_every_row(&tail);
        });
    }

    #[test]
    fn a_follower_tail_reads_entry_files_with_one_bad_row_whole() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let store = FollowerStore::new(dir.path(), None, "f1");
            let fragment = dir.path().join("peerlog/dead/gen2");
            std::fs::create_dir_all(&fragment).unwrap();
            std::fs::write(
                fragment.join("state.json"),
                serde_json::to_vec(&follower_state(3)).unwrap(),
            )
            .unwrap();
            for row in three_rows_with_one_bad() {
                let mut bytes = Vec::new();
                encode_entry(&row, &mut bytes);
                std::fs::write(fragment.join(format!("{}.entry", row.seq)), bytes).unwrap();
            }
            let tail = store
                .tail(&TailReq {
                    leader: "dead/gen2".to_string(),
                })
                .await
                .unwrap();
            assert_tail_keeps_every_row(&tail);
        });
    }

    fn entries(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|item| item.ok())
            .filter(|item| {
                item.file_name()
                    .to_str()
                    .is_some_and(|n| n.ends_with(".entry"))
            })
            .count()
    }

    fn sealed_to(dir: &std::path::Path) -> u64 {
        let state: FollowerState =
            serde_json::from_slice(&std::fs::read(dir.join("state.json")).unwrap()).unwrap();
        state.sealed_to
    }

    /// A restarted leader moves its lease to the new generation and a dead
    /// session never opens another epoch: the old generation's record reads
    /// back absent, and the sweep skipped it forever.
    #[test]
    fn a_superseded_generations_fragments_are_collected() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            write_lease(&bucket, "dead", "gen9", true).await;
            bucket
                .put("log/dead/gen2.recovered.json", b"{}".to_vec())
                .await
                .unwrap();
            let fragment = dir.path().join("peerlog/dead/gen2");
            write_fragment(&fragment, 6, 3, 6);
            store.gc_fragments().await;
            assert_eq!(entries(&fragment), 0, "orphaned entries are removed");
            assert!(sealed_to(&fragment) >= 6, "a straggling append is refused");
        });
    }

    /// The path that loses the last copies: generation 1 never opens a log
    /// and its lease is tombstoned and deleted slowly; generation 2 installs
    /// over the tombstone, opens its log and acks rows held only by
    /// followers; the late delete lands and generation 2 fences; generation 3
    /// installs against an absent lease and so never recovers generation 2.
    /// The lease now names generation 3, yet no recovery sealed generation
    /// 2's fragments on this follower, so they stay.
    #[test]
    fn a_superseded_session_nobody_recovered_keeps_its_fragments() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            write_lease(&bucket, "dead", "gen3", true).await;
            let fragment = dir.path().join("peerlog/dead/gen2");
            write_fragment(&fragment, 6, 3, 0);
            store.gc_fragments().await;
            assert_eq!(entries(&fragment), 3, "unsealed fragments are kept");
            assert_eq!(sealed_to(&fragment), 0, "no seal mark is extended");
        });
    }

    /// The recovered marker is written before the lease is marked sealed, so
    /// it is the proof that survives the successor's lease. Recovery that
    /// sealed this follower and then stopped before its upload left none: a
    /// seal mark alone keeps the fragments, and so does a loss record for one
    /// bundle of the session.
    #[test]
    fn a_seal_mark_without_a_finished_recovery_keeps_the_fragments() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            write_lease(&bucket, "dead", "gen3", true).await;
            let fragment = dir.path().join("peerlog/dead/gen2");
            write_fragment(&fragment, 6, 3, 6);
            store.gc_fragments().await;
            assert_eq!(entries(&fragment), 3, "sealed but never uploaded: kept");

            bucket
                .put("log/dead/gen2.bundle-x.loss.json", b"{}".to_vec())
                .await
                .unwrap();
            store.gc_fragments().await;
            assert_eq!(entries(&fragment), 3, "one lost bundle proves nothing");

            bucket
                .put("log/dead/gen2.recovered.json", b"{}".to_vec())
                .await
                .unwrap();
            store.gc_fragments().await;
            assert_eq!(entries(&fragment), 0, "a finished recovery settles it");
        });
    }

    /// Files a crash or a failed append cleanup left behind a base that
    /// already equals the end are removed with the rest of a superseded
    /// session's directory.
    #[test]
    fn a_superseded_sessions_stale_batch_files_are_removed() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            write_lease(&bucket, "dead", "gen9", true).await;
            bucket
                .put("log/dead/gen2.recovered.json", b"{}".to_vec())
                .await
                .unwrap();
            let fragment = dir.path().join("peerlog/dead/gen2");
            write_fragment(&fragment, 6, 0, 6);
            std::fs::write(fragment.join("1-3.entries"), b"stale").unwrap();
            store.gc_fragments().await;
            assert!(
                !fragment.join("1-3.entries").exists(),
                "the leftover batch file is gone"
            );
        });
    }

    /// A lease that names the session but carries no log yet, and a lease
    /// that is gone, are not proof the session is dead: their fragments stay.
    #[test]
    fn a_logless_or_missing_lease_keeps_its_fragments() {
        crate::asyncrt::install_test_host_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let bucket = test_bucket(dir.path());
            let store = FollowerStore::new(dir.path(), Some(bucket.clone()), "f1");
            let fragment = dir.path().join("peerlog/dead/gen2");
            write_fragment(&fragment, 6, 3, 0);
            store.gc_fragments().await;
            assert_eq!(entries(&fragment), 3, "no lease: kept");
            write_lease(&bucket, "dead", "gen2", false).await;
            store.gc_fragments().await;
            assert_eq!(entries(&fragment), 3, "live logless lease: kept");
            assert_eq!(sealed_to(&fragment), 0);
        });
    }
}

#[cfg(test)]
mod log_wire_cell_tests {
    use super::*;

    fn decode_with(cell: &str, txid: u64) -> anyhow::Result<Entry> {
        let mut out = Vec::new();
        encode_entry(
            &Entry {
                seq: 1,
                cell: cell.to_string(),
                cell_epoch: 1,
                txid,
                bytes: vec![1],
            },
            &mut out,
        );
        decode_entry(&mut &out[..])
    }

    fn decode_row(cell: &str) -> anyhow::Result<Entry> {
        decode_with(cell, 1)
    }

    /// Every name a cell of this runtime has: the scope of an object, of the
    /// shared reserved classes, of a workflow, a cron and a facet at any depth.
    fn names_celld_writes() -> Vec<String> {
        let id = "0123456789abcdef".repeat(4);
        let scopes = vec![
            format!("Counter:{id}"),
            format!("{}:{id}", crate::deploy::D1_CLASS),
            format!("{}:{id}", crate::deploy::KV_CLASS),
            format!("{}:{id}", crate::deploy::QUEUE_CLASS),
            format!("{}:{id}", crate::deploy::RATELIMIT_CLASS),
            format!("{}:{id}", crate::deploy::workflow_class("my-script_1.v2")),
            crate::engine_api::d1_cell_scope("a database id"),
            crate::engine_api::kv_cell_scope("namespace-id", 0),
            crate::engine_api::queue_cell_scope("jobs"),
            crate::engine_api::ratelimit_cell_scope("limiter"),
            "Class$:with.dots-and_more".to_string(),
            "bare-instance".to_string(),
            "a".repeat(celld_logic::cell::MAX_CELL_SCOPE),
        ];
        let mut names = scopes.clone();
        for scope in &scopes {
            for depth in 1..=3 {
                let path: Vec<String> = (0..depth).map(|level| format!("facet-{level}")).collect();
                names.push(crate::engine_api::facet_cell(scope, &path));
            }
        }
        names
    }

    #[test]
    fn every_name_celld_writes_decodes() {
        for cell in names_celld_writes() {
            assert!(
                decode_row(&cell).is_ok(),
                "{cell:?} is written and must decode"
            );
        }
    }

    #[test]
    fn a_mark_of_every_kind_decodes() {
        use celld_logic::session_leave::{leave_mark_cell, LeaveMark};
        for scope in names_celld_writes() {
            for name in [
                scope.clone(),
                leave_mark_cell(
                    &scope,
                    &LeaveMark::Leaving {
                        epoch: 3,
                        nonce: "n-1".to_string(),
                    },
                ),
                leave_mark_cell(
                    &scope,
                    &LeaveMark::Left {
                        nonce: "n-1".to_string(),
                    },
                ),
            ] {
                assert!(
                    decode_with(&name, MARK_TXID).is_ok(),
                    "the mark {name:?} is written and must decode"
                );
            }
        }
    }

    fn row(seq: u64, cell: &str) -> Entry {
        Entry {
            seq,
            cell: cell.to_string(),
            cell_epoch: 1,
            txid: seq,
            bytes: vec![seq as u8],
        }
    }

    /// Three acknowledged rows, the middle one under a name that is no cell.
    fn three_rows() -> Vec<Entry> {
        vec![row(11, "C:one"), row(12, "../x"), row(13, "C:three")]
    }

    fn seqs(rows: &[Entry]) -> Vec<u64> {
        rows.iter().map(|row| row.seq).collect()
    }

    /// An incoming append is where a name is judged strictly: the frame is
    /// refused whole.
    #[test]
    fn an_incoming_append_with_one_bad_row_is_refused_whole() {
        let body = encode_append(&AppendReq {
            leader: "node-a".to_string(),
            epoch: 1,
            truncate_to: 0,
            entries: three_rows(),
        });
        assert!(decode_append(&body).is_err());
    }

    /// A stored batch holds acknowledged writes: one bad name must not hide the
    /// rows around it, nor make the batch read as empty and incomplete.
    #[test]
    fn a_stored_batch_with_one_bad_row_still_reads_as_a_whole_batch() {
        let state = FollowerState {
            fragment_epoch: 1,
            base: 10,
            end: 13,
            sealed_to: 0,
        };
        let before = set_aside_rows_total();
        let bytes = encode_committed_batch(state, &three_rows());
        let batch = decode_committed_batch(&bytes).expect("the batch decodes");
        assert_eq!(seqs(&batch.entries), [11, 12, 13]);
        assert!(set_aside_rows_total() > before, "the bad row is counted");
        let (usable, aside) = split_set_aside(batch.entries);
        assert_eq!(seqs(&usable), [11, 13]);
        assert_eq!(aside.len(), 1);
        assert_eq!(aside[0].seq, Some(12));
        assert!(aside[0].name_preview.contains("../x"), "{aside:?}");
    }

    /// A tail reply that carries one bad row is not refused: it still covers
    /// its range, so the member's valid rows count as a complete witness.
    #[test]
    fn a_tail_reply_with_one_bad_row_is_kept_and_still_covers_its_range() {
        let reply = encode_tail_resp(&TailResp {
            range: TailRange {
                fragment_epoch: 1,
                base: 10,
                end: 13,
                complete: true,
            },
            entries: three_rows(),
        });
        let Ok(TailReply::Ranged(tail)) = decode_tail_resp(&reply) else {
            panic!("the tail is refused");
        };
        assert!(tail.range.complete);
        assert!(tail_covers_sealed_range(10, 13, &tail.entries));
        let (usable, aside) = split_set_aside(tail.entries);
        assert_eq!(seqs(&usable), [11, 13]);
        assert_eq!(
            aside.iter().map(|row| row.seq).collect::<Vec<_>>(),
            [Some(12)]
        );
    }

    /// The set-aside record names each row and the member that returned it,
    /// and carries none of its bytes.
    #[test]
    fn the_set_aside_record_lists_the_rows_and_not_their_bytes() {
        let (_, aside) = split_set_aside(three_rows());
        let record = set_aside_record(
            "dead",
            4,
            1_000,
            "node-b",
            &[("node-c".to_string(), aside[0].clone())],
        );
        assert_eq!(record["rows"][0]["member"], "node-c");
        assert_eq!(record["rows"][0]["seq"], 12);
        assert_eq!(record["rows"][0]["len"], 1);
        assert!(!record.to_string().contains("\"bytes\""), "{record}");
    }

    /// The rows of a bundle are bucket data: the one under a name that is no
    /// cell is set aside, and the rows around it are kept.
    #[test]
    fn a_bundle_row_that_names_no_cell_is_set_aside_alone() {
        let row = |cell: &str, txid: u64| celld_ltx::bundle::BundleRow {
            cell: cell.to_string(),
            cell_epoch: 1,
            txid,
            offset: 0,
            len: 4,
        };
        let before = set_aside_rows_total();
        let (usable, aside) = split_bundle_rows(
            vec![row("C:one", 1), row("../x", 2), row("C:three", 3)],
            "log/dead/gen1/bundle/e1-00000001.ltxb",
        );
        assert_eq!(
            usable.iter().map(|row| row.txid).collect::<Vec<_>>(),
            [1, 3]
        );
        assert_eq!(aside.len(), 1);
        assert_eq!((aside[0].seq, aside[0].txid), (None, 2));
        assert!(set_aside_rows_total() > before);
        let record = set_aside_record(
            "dead/gen1",
            1,
            0,
            "node-b",
            &[("bundle log/x".to_string(), aside[0].clone())],
        );
        assert!(record["rows"][0]["seq"].is_null(), "{record}");
    }

    /// A retained bundle is scanned again on every collection tick: its bad row
    /// is counted and logged once.
    #[test]
    fn a_row_scanned_again_is_counted_once() {
        let rows = || {
            vec![celld_ltx::bundle::BundleRow {
                cell: "a/b/c".to_string(),
                cell_epoch: 9,
                txid: 4242,
                offset: 0,
                len: 1,
            }]
        };
        let before = set_aside_rows_total();
        for _ in 0..3 {
            split_bundle_rows(rows(), "log/dead/gen7/bundle/scanned-again.ltxb");
        }
        assert_eq!(set_aside_rows_total(), before + 1);
    }

    /// A mark is never a set-aside row: its name is a hold, not a path.
    #[test]
    fn a_mark_is_never_set_aside() {
        let mark = Entry {
            seq: 5,
            cell: "not a cell at all".to_string(),
            cell_epoch: 1,
            txid: MARK_TXID,
            bytes: Vec::new(),
        };
        let (usable, aside) = split_set_aside(vec![mark]);
        assert_eq!(usable.len(), 1);
        assert!(aside.is_empty());
    }

    /// A row's cell becomes `cells/<cell>/` during recovery, and a peer's reply
    /// is an unauthenticated body: a name that is not a cell is refused before
    /// its bytes can land under another path.
    #[test]
    fn a_row_that_names_no_cell_is_refused() {
        let hex = "0123456789abcdef0123456789abcdef";
        for cell in [
            "".to_string(),
            ".".to_string(),
            "..".to_string(),
            "../x".to_string(),
            "a/b".to_string(),
            "a\\b".to_string(),
            "Class:\0".to_string(),
            "Class:caf\u{e9}".to_string(),
            "Class:instance/".to_string(),
            format!("/facets/{hex}"),
            "Class:instance/facets/short".to_string(),
            format!("Class:instance/facets/{}g", &hex[..31]),
            format!("Class:instance/facets/{hex}/extra"),
            format!("Class:instance/facets/{hex}/facets/"),
            "Class:instance/facets/".to_string(),
            format!("../x/facets/{hex}"),
            "a".repeat(celld_logic::cell::MAX_CELL_SCOPE + 1),
        ] {
            assert!(decode_row(&cell).is_err(), "{cell:?} names no cell");
        }
    }
}
