// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! In-process replication backend built on `celld-ltx`.
//!
//! One shared `object_store` client for the whole node, and a managed
//! `celld_ltx::Db` per resident cell that captures the cell's committed WAL
//! and uploads it on demand. No external process, no directory-watch lag — a
//! just-written cell is registered the instant it activates, so the output
//! gate can prove a fresh cell durable with no cold-start window.
//!
//! The object layout is `cells/<cell>/ltx/e<epoch>/` in the bucket, mirroring
//! the local `<watch>/<cell>/ltx/e<epoch>/db.sqlite` tree. This backend builds
//! its own object-store clients rather than going through `bucket::Bucket`, so
//! it carries the fleet's key prefix itself: without that, two fleets sharing
//! one bucket would replicate over each other.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::time::Duration;

use anyhow::anyhow;
use celld_ltx::client::epochs::EpochChain;
use celld_ltx::object_store::ObjectStore;
use celld_ltx::object_store::ObjectStoreExt;
use celld_ltx::replica;
use celld_ltx::replica_compactor::{CompactionResult, ReplicaCompactor};
use celld_ltx::Db;
use celld_ltx::HostTaskError;
use celld_ltx::LtxHost;
use celld_ltx::ObjectStoreClient;
use celld_ltx::ObjectStoreConfig;
use celld_ltx::Pos;
use celld_ltx::Replica;
use celld_ltx::ReplicaClient;
use celld_ltx::TimestampMetadataKey;
use celld_ltx::TXID;
use tokio::sync::mpsc;
use tokio::sync::Notify;
use tokio::sync::Semaphore;
use tracing::info;
use tracing::warn;

use crate::asyncrt;
use crate::replication::sqlite_snapshot;
use crate::replication::ActivationOptions;
use crate::replication::ActivationResult;
use crate::replication::RestoredSnapshot;
use crate::replication::StorageCredentials;
use crate::replication::SyncWait;
use crate::replication::{EvictionAbandon, EvictionRestoreArtifact};
use crate::storage_counters::EvictionOutcome;
use celld_logic::durability::{proof_deadline, ProofProgress, ProofWait};

/// Max cells uploading concurrently across the node. Caps blocking-pool threads
/// and in-flight object-store requests under high write fan-out.
const SYNC_CONCURRENCY: usize = 64;

/// Max LTX object downloads across every restore on this node. A hot cell can
/// contain thousands of L0 files, so serial reads turn a takeover into minutes
/// of terminal failures. This shared ceiling hides round-trip latency without
/// multiplying the bound by the activation count.
const RESTORE_DOWNLOAD_CONCURRENCY: usize = 64;

/// A cheap clone of one cell-epoch client. Without the wrapper, the replica,
/// uploader, and compactor each retain a full copy of the immutable string
/// configuration. Keep this wrapper private instead of adding a blanket
/// `ReplicaClient for Arc<_>` implementation to the public LTX crate.
///
/// The implementation below must forward every method of `ReplicaClient`,
/// including the three that the trait provides a default for. A method that
/// this wrapper does not forward still compiles, and it then silently replaces
/// the object store behavior with the default: `write_ltx_file_from_file`
/// refuses every oversized compaction, `read_range` downloads a whole object
/// for each paged fault, and `ltx_files_bounded` lists a whole prefix.
/// `shared_object_store_client_forwards_the_provided_methods` guards this.
#[derive(Clone)]
struct SharedObjectStoreClient(Arc<ObjectStoreClient>);

#[async_trait::async_trait]
impl ReplicaClient for SharedObjectStoreClient {
    async fn ltx_files(
        &self,
        level: i32,
        seek: TXID,
    ) -> celld_ltx::Result<Vec<celld_ltx::FileInfo>> {
        self.0.ltx_files(level, seek).await
    }

    async fn ltx_files_bounded(
        &self,
        level: i32,
        seek: TXID,
        limit: usize,
    ) -> celld_ltx::Result<Vec<celld_ltx::FileInfo>> {
        self.0.ltx_files_bounded(level, seek, limit).await
    }

    async fn open_ltx_file(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
    ) -> celld_ltx::Result<Vec<u8>> {
        self.0.open_ltx_file(level, min_txid, max_txid).await
    }

    async fn read_range(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        offset: u64,
        len: u64,
    ) -> celld_ltx::Result<Vec<u8>> {
        self.0
            .read_range(level, min_txid, max_txid, offset, len)
            .await
    }

    async fn write_ltx_file(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        data: &[u8],
    ) -> celld_ltx::Result<celld_ltx::FileInfo> {
        self.0.write_ltx_file(level, min_txid, max_txid, data).await
    }

    async fn write_ltx_file_from_file(
        &self,
        level: i32,
        min_txid: TXID,
        max_txid: TXID,
        file: celld_ltx::host::HostFile,
        host: LtxHost,
    ) -> celld_ltx::Result<celld_ltx::FileInfo> {
        self.0
            .write_ltx_file_from_file(level, min_txid, max_txid, file, host)
            .await
    }

    async fn delete_ltx_files(&self, files: &[celld_ltx::FileInfo]) -> celld_ltx::Result<()> {
        self.0.delete_ltx_files(files).await
    }

    async fn delete_all(&self) -> celld_ltx::Result<()> {
        self.0.delete_all().await
    }
}

impl SharedObjectStoreClient {
    /// One bulk delete of a batch of keys for the eviction trim (see
    /// `ObjectStoreClient::delete_ltx_keys`).
    async fn delete_ltx_keys(
        &self,
        files: &[celld_ltx::FileInfo],
    ) -> celld_ltx::client::object_store::DeleteReport {
        self.0.delete_ltx_keys(files).await
    }
}

/// One attempt consumes at most this many source objects. This bound keeps a
/// first compaction of an old, write-hot cell from reading its complete L0
/// history into memory.
const COMPACTION_MAX_FILES: usize = 256;

/// Bound buffered source data. An indivisible object above this budget uses
/// scratch files and bounded range reads instead of stalling the level.
const COMPACTION_MAX_INPUT_BYTES: u64 = 64 * 1024 * 1024;

/// One captured-but-not-yet-uploaded L0 segment, the log tier's
/// replication unit (`crate::node_log`).
pub struct ShipEntry {
    pub cell: String,
    pub epoch: u64,
    pub txid: u64,
    pub bytes: Vec<u8>,
}

/// The result of one submitted ship round. The private reservation stays
/// live until the ship loop applies or discards the result, so dropping either
/// a pending future or a completed result releases the reconfigure barrier.
pub struct ShipCompletion {
    last_seq: Option<u64>,
    _reservation: Option<Box<dyn Send>>,
}

impl ShipCompletion {
    pub fn unreserved(last_seq: Option<u64>) -> Self {
        Self {
            last_seq,
            _reservation: None,
        }
    }

    pub fn reserved(last_seq: Option<u64>, reservation: impl Send + 'static) -> Self {
        Self {
            last_seq,
            _reservation: Some(Box::new(reservation)),
        }
    }

    pub fn last_seq(&self) -> Option<u64> {
        self.last_seq
    }
}

/// The fleet shipper the log tier installs: pipelined, all-member fsync
/// confirmation. A completion without a sequence means the batch is not
/// fleet-durable and the gate must ride the bucket upload instead.
pub trait Shipper: Send + Sync + 'static {
    /// Ship one batch; `covered_seq` is the highest sequence whose frames
    /// are all bucket-covered, which followers may truncate behind.
    /// `completion.last_seq() == Some(last_seq)` means every member confirmed
    /// the whole batch. The completion owns the round's barrier reservation.
    /// Owned arguments and a 'static future: the shipper runs its
    /// synchronous prefix (sequence allocation, per-member lane enqueue)
    /// before returning, so SUBMISSION order — not poll order — fixes the
    /// per-member append order when several rounds are in flight.
    fn ship(
        &self,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ShipCompletion> + Send + 'static>>;

    /// Ship a batch captured under `expected_epoch`. A stable manager whose
    /// delegate can change must override this method and select plus reserve
    /// the matching delegate atomically.
    fn ship_at_epoch(
        &self,
        expected_epoch: u64,
        batch: Vec<ShipEntry>,
        covered_seq: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ShipCompletion> + Send + 'static>> {
        if self.epoch() != expected_epoch {
            return Box::pin(std::future::ready(ShipCompletion::unreserved(None)));
        }
        self.ship(batch, covered_seq)
    }

    /// Rounds this shipper wants in flight at once. The loop applies
    /// credits strictly in submission order regardless of the depth.
    fn pipeline(&self) -> usize {
        1
    }

    /// True while the shipper can take one more batch. The stream window
    /// closes this on the slowest member's lane — appends or bytes — and
    /// the loop then waits on a completion exactly as it does at depth.
    fn admit(&self) -> bool {
        true
    }

    /// The nodes this shipper's rounds go to, each with the process generation
    /// whose lease named it, for the check that every one of them can read the
    /// marks a round would carry.
    fn members(&self) -> Vec<(String, String)> {
        Vec::new()
    }

    /// A degraded shipper refuses instantly; the ship loop skips capture.
    fn active(&self) -> bool;
    /// The log epoch this shipper writes. Sequences restart at zero each
    /// epoch, so the ship loop's truncation ledger must reset with it — a
    /// stale covered watermark from the previous epoch would tell fresh
    /// followers to delete entries they just fsync'd.
    fn epoch(&self) -> u64;
}

/// The compactor-facing fetcher: one cell-epoch's view over whatever sink
/// is currently installed. Reading the slot per call makes activation
/// order irrelevant — a cell activated before the sink existed still sees
/// bundles once it does.
struct SinkFetcher {
    registration: Arc<Mutex<RegistrationState>>,
    cell: String,
    epoch: u64,
    // One snapshot per compaction round. Opening every L0 row must not
    // repeat a persisted-index fallback for the same slow cell.
    rows: tokio::sync::Mutex<Option<Vec<celld_ltx::LocatedRow>>>,
}

impl celld_ltx::BundleFetcher for SinkFetcher {
    fn rows<'a>(
        &'a self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = celld_ltx::Result<Vec<celld_ltx::LocatedRow>>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let mut rows = self.rows.lock().await;
            if let Some(rows) = rows.as_ref() {
                return Ok(rows.clone());
            }
            let sink =
                registered_durability(&self.registration).map(|targets| targets.manager.clone());
            let fetched = match sink {
                Some(sink) => sink
                    .rows_for(&self.cell, self.epoch)
                    .await
                    .map_err(|error| celld_ltx::Error::Other(error.to_string().into()))?,
                None => Vec::new(),
            };
            *rows = Some(fetched.clone());
            Ok(fetched)
        })
    }

    fn fetch<'a>(
        &'a self,
        located: &'a celld_ltx::LocatedRow,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = celld_ltx::Result<Vec<u8>>> + Send + 'a>>
    {
        Box::pin(async move {
            let sink =
                registered_durability(&self.registration).map(|targets| targets.manager.clone());
            let Some(sink) = sink else {
                return Err(celld_ltx::Error::Other("no bundle sink".into()));
            };
            let bytes = sink
                .fetch_bundle(&located.source)
                .await
                .map_err(|e| celld_ltx::Error::Other(e.to_string().into()))?;
            Ok(celld_ltx::bundle::slice(&bytes, &located.row)?.to_vec())
        })
    }

    fn fetch_range<'a>(
        &'a self,
        located: &'a celld_ltx::LocatedRow,
        offset: u64,
        len: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = celld_ltx::Result<Vec<u8>>> + Send + 'a>>
    {
        Box::pin(async move {
            let sink = registered_durability(&self.registration)
                .map(|targets| targets.manager.clone())
                .ok_or_else(|| celld_ltx::Error::Other("no bundle sink".into()))?;
            sink.fetch_bundle_range(located, offset, len)
                .await
                .map_err(|error| celld_ltx::Error::Other(error.to_string().into()))
        })
    }
}

struct RegisteredDurability {
    generation: u64,
    targets: Weak<RegisteredTargets>,
}

struct RegisteredTargets {
    shipper: Arc<dyn Shipper>,
    manager: Arc<crate::node_log::NodeLogManager>,
}

#[derive(Default)]
struct RegistrationState {
    next_generation: u64,
    current: Option<RegisteredDurability>,
}

fn registered_durability(
    registration: &Arc<Mutex<RegistrationState>>,
) -> Option<Arc<RegisteredTargets>> {
    let state = registration.lock().unwrap();
    state
        .current
        .as_ref()
        .and_then(|current| current.targets.upgrade())
}

/// Removes one coupled shipper and bundle-sink registration on drop.
///
/// A newer installation supersedes an older guard. The generation check keeps
/// the old guard from clearing the replacement when construction retries.
#[must_use = "keep the registration alive for the durability owner's lifetime"]
pub(crate) struct DurabilityRegistration {
    registration: Weak<Mutex<RegistrationState>>,
    generation: u64,
    _targets: Arc<RegisteredTargets>,
}

#[derive(Clone)]
#[doc(hidden)]
pub struct StopToken {
    state: Arc<StopState>,
}

struct StopState {
    stopped: AtomicBool,
    notify: Notify,
}

impl StopToken {
    #[allow(clippy::new_without_default)]
    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            state: Arc::new(StopState {
                stopped: AtomicBool::new(false),
                notify: Notify::new(),
            }),
        }
    }

    pub(crate) fn request_stop(&self) {
        self.state.stopped.store(true, Ordering::SeqCst);
        self.state.notify.notify_waiters();
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.state.stopped.load(Ordering::SeqCst)
    }

    pub(crate) async fn stopped(&self) {
        loop {
            let notified = self.state.notify.notified();
            if self.is_stopped() {
                return;
            }
            notified.await;
        }
    }
}

struct OwnedTask {
    id: u64,
    role: &'static str,
    handle: asyncrt::TaskHandle<()>,
}

struct TaskGroupInner {
    next_id: AtomicU64,
    tasks: Mutex<Vec<OwnedTask>>,
}

struct TaskCompletion {
    group: Weak<TaskGroupInner>,
    id: u64,
}

struct JoiningTask {
    group: Arc<TaskGroupInner>,
    task: Option<OwnedTask>,
}

impl Drop for JoiningTask {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            self.group.tasks.lock().unwrap().push(task);
        }
    }
}

impl Drop for TaskCompletion {
    fn drop(&mut self) {
        // A panic drops this guard before the runtime resolves the matching
        // task handle to an error. Keep that handle for `join`, so shutdown
        // reports the failed durability role instead of silently reaping it.
        if std::thread::panicking() {
            return;
        }
        let Some(group) = self.group.upgrade() else {
            return;
        };
        group
            .tasks
            .lock()
            .unwrap()
            .retain(|task| task.id != self.id);
    }
}

#[derive(Clone)]
pub(crate) struct TaskGroup {
    stop: StopToken,
    inner: Arc<TaskGroupInner>,
}

impl TaskGroup {
    pub(crate) fn new(stop: StopToken) -> Self {
        Self {
            stop,
            inner: Arc::new(TaskGroupInner {
                next_id: AtomicU64::new(0),
                tasks: Mutex::new(Vec::new()),
            }),
        }
    }

    pub(crate) fn spawn_owned(
        &self,
        role: &'static str,
        future: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> bool {
        // Keep the lock until the handle is installed. A task can complete on
        // another executor thread immediately after spawn, so its completion
        // guard must not run before the matching handle becomes visible.
        let mut tasks = self.inner.tasks.lock().unwrap();
        if self.stop.is_stopped() {
            return false;
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::SeqCst);
        let completion = TaskCompletion {
            group: Arc::downgrade(&self.inner),
            id,
        };
        tasks.push(OwnedTask {
            id,
            role,
            handle: asyncrt::spawn(async move {
                let _completion = completion;
                future.await;
            }),
        });
        true
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.inner.tasks.lock().unwrap().is_empty()
    }

    pub(crate) fn stop_token(&self) -> StopToken {
        self.stop.clone()
    }

    pub(crate) async fn join(&self) {
        loop {
            let Some(task) = self.inner.tasks.lock().unwrap().pop() else {
                return;
            };
            let role = task.role;
            // The lease puts its handle back when this join future is
            // cancelled. A later shutdown join can therefore still prove
            // completion for every admitted task.
            let mut joining = JoiningTask {
                group: self.inner.clone(),
                task: Some(task),
            };
            let result = (&mut joining.task.as_mut().unwrap().handle).await;
            let _completed = joining.task.take().unwrap();
            if let Err(error) = result {
                warn!(role, %error, "durability task stopped with an error");
            }
        }
    }
}

pub(crate) struct LtxTaskOwner {
    tasks: TaskGroup,
    replica_close_tasks: TaskGroup,
}

impl LtxTaskOwner {
    pub(crate) fn request_stop(&self) {
        self.tasks.stop.request_stop();
    }

    pub(crate) async fn join(&self) {
        // Roots and their descendants share admission and completion tracking.
        // Once stopped, no successor can enter; joining this group therefore
        // needs no ordering between sync, compaction, and delayed requeues.
        self.tasks.join().await;
        // Release closes remain admissible after background work stops, until
        // shutdown seals their separate admission gate.
        self.replica_close_tasks.join().await;
    }
}

impl Drop for DurabilityRegistration {
    fn drop(&mut self) {
        let Some(registration) = self.registration.upgrade() else {
            return;
        };
        let mut state = registration.lock().unwrap();
        if state
            .current
            .as_ref()
            .is_some_and(|current| current.generation == self.generation)
        {
            state.current = None;
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CompactionConfig {
    pub min_txids: u64,
    /// L0 bytes since the last fold that queue one independently of the txid
    /// distance, so large rows do not accumulate a long uncompacted tail.
    pub min_bytes: u64,
    pub concurrency: usize,
}

/// The node settings that [`LtxRepl`] fixes at construction from the
/// environment, after parsing. [`LtxConfig::from_env`] is their only reader.
///
/// The settings travel as one value because a test process has one
/// environment. Every node of a simulated fleet runs in that process, so a
/// constructor that read the environment itself gave every node the same
/// values. A test that needed one node with its own value for a setting
/// such as the grace then needed a builder that overwrote a field after
/// construction, one per setting, and that test entered through a path
/// production never takes. Here production and a test both pass a config
/// to the same constructor body; only the source of the values differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LtxConfig {
    /// How old the newest object of a superseded epoch must be before epoch
    /// GC deletes the epoch, or `None` when epoch GC is off
    /// (`CELLD_LTX_RETENTION_SECS`, unset or `0`). `Some(0)` is on with no
    /// grace, a value the environment cannot express.
    pub(crate) epoch_gc_grace_ms: Option<u64>,
    /// Whether an eviction's snapshot lets the owner delete the per-cell
    /// objects it supersedes (`CELLD_LTX_TRIM_SUPERSEDED`, off by default).
    /// It takes effect only with epoch GC on: the grace is the one of epoch GC,
    /// and epoch GC alone does not turn it on.
    pub(crate) trim_superseded: bool,
    /// Bytes per second a paged cell hydrates in the background, 0 for none
    /// (`CELLD_LTX_HYDRATE_MBPS`).
    pub(crate) hydrate_bytes_per_s: u64,
    /// The operator's switch for paged restore (`CELLD_LTX_PAGED`).
    pub(crate) paged_restore: bool,
    /// The chain size, in bytes, from which a restore pages instead of
    /// cloning (`CELLD_LTX_PAGED_MIN_MB`).
    pub(crate) paged_min_bytes: u64,
    /// The TRUNCATE checkpoint threshold of a non-Queue cell, 0 to disable
    /// truncation (`CELLD_LTX_TRUNCATE_PAGES`).
    pub(crate) truncate_pages: u32,
}

impl LtxConfig {
    /// Read the settings from the process environment.
    pub(crate) fn from_env() -> Self {
        Self::from_lookup(crate::env_vars::value)
    }

    /// Read the settings through `lookup`, which answers like
    /// [`crate::env_vars::value`]. A test supplies values here without
    /// mutating the process environment, which every parallel test shares.
    ///
    /// An unreadable or unparsable value falls back to the default instead
    /// of failing construction. `env_vars::validate` rejects some of these
    /// values at startup, but not all of them: it does not check
    /// `CELLD_LTX_HYDRATE_MBPS` or `CELLD_LTX_PAGED_MIN_MB`, and it checks
    /// `CELLD_LTX_TRUNCATE_PAGES` as a `u64`. A production node can
    /// therefore reach a fallback.
    fn from_lookup(lookup: impl Fn(&str) -> anyhow::Result<Option<String>>) -> Self {
        let optional_u64 = |name: &str| {
            lookup(name).and_then(|value| crate::env_vars::parse_optional::<u64>(name, value))
        };
        Self {
            epoch_gc_grace_ms: optional_u64("CELLD_LTX_RETENTION_SECS")
                .unwrap_or(None)
                .filter(|secs| *secs > 0)
                .map(|secs| secs.saturating_mul(1000)),
            trim_superseded: lookup("CELLD_LTX_TRIM_SUPERSEDED")
                .and_then(|value| {
                    crate::env_vars::parse_flag(
                        "CELLD_LTX_TRIM_SUPERSEDED",
                        value.as_deref(),
                        false,
                    )
                })
                .unwrap_or(false),
            hydrate_bytes_per_s: optional_u64("CELLD_LTX_HYDRATE_MBPS")
                .unwrap_or(None)
                .unwrap_or(DEFAULT_HYDRATE_MBPS)
                .saturating_mul(1 << 20),
            paged_restore: lookup("CELLD_LTX_PAGED")
                .and_then(|value| {
                    crate::env_vars::parse_flag("CELLD_LTX_PAGED", value.as_deref(), true)
                })
                .unwrap_or(true),
            paged_min_bytes: optional_u64("CELLD_LTX_PAGED_MIN_MB")
                .unwrap_or(None)
                .unwrap_or(DEFAULT_PAGED_MIN_MB)
                .saturating_mul(1 << 20),
            truncate_pages: lookup("CELLD_LTX_TRUNCATE_PAGES")
                .and_then(|value| {
                    crate::env_vars::parse_optional::<u32>("CELLD_LTX_TRUNCATE_PAGES", value)
                })
                .ok()
                .flatten()
                .unwrap_or(DEFAULT_TRUNCATE_PAGES),
        }
    }
}

struct CellCompaction {
    cell: String,
    epoch: u64,
    client: celld_ltx::BundleOverlayClient<SharedObjectStoreClient>,
    fetcher: Arc<SinkFetcher>,
    local_path: PathBuf,
    host: LtxHost,
    queue: mpsc::UnboundedSender<CompactionWork>,
    /// The epoch's first txid: 1, or the cut a paged epoch continues from.
    base_txid: u64,
    min_txids: u64,
    min_bytes: u64,
    /// L0 bytes uploaded since the last fold, the size trigger's measure.
    pending_bytes: AtomicU64,
    compacted_txid: AtomicU64,
    /// Ship rounds also queue work, so the failure delay must gate admission
    /// rather than only delaying the worker's own requeue task.
    retry_after_ms: AtomicU64,
    failures: AtomicU64,
    queued: AtomicBool,
    /// Set for good when the replica closes or a handoff completes. Nothing
    /// clears it.
    cancelled: AtomicBool,
    /// Set while a handoff snapshot holds compaction off, and cleared when
    /// that handoff attempt ends. See `HandoffCompactionPause`.
    handoff_paused: AtomicBool,
    cancel: Notify,
    /// Serializes threshold compaction with the final handoff snapshot. The
    /// handoff path pauses background work, then waits here before it reads
    /// the quiesced database image.
    run: tokio::sync::Mutex<()>,
}

impl CellCompaction {
    /// Whether a round must not start or continue: the replica closed, or a
    /// handoff snapshot holds compaction off.
    fn halted(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst) || self.handoff_paused.load(Ordering::SeqCst)
    }
}

/// Compaction held off for one handoff attempt, from the snapshot's start
/// until `evict` returns.
///
/// The pause is scoped to the attempt because the attempt can end without a
/// handoff. An abandoned eviction, or one whose release retries run past the
/// eviction deadline, restarts the cell in place on the same handle
/// (`StartRuntime` with no `Restore`). Any other failed attempt is retried,
/// and each retry takes a new pause. The pause used to be the permanent
/// `cancelled` flag, which nothing cleared, so the cell refused every
/// threshold fold and every epoch GC opener fold for the rest of its
/// activation. A reset at each failing return was rejected because a
/// new return path can forget it. The pause has its own flag so that its drop
/// cannot undo a `close_replica` cancel that raced the eviction.
///
/// A round that waited on the run lock behind the pause can still see a
/// stale cancel wake after an abandoned attempt and end `Cancelled` without
/// a requeue. Its fold then waits for the next threshold crossing or the
/// next epoch GC pass, instead of the rest of the activation.
struct HandoffCompactionPause(CellHandle);

impl HandoffCompactionPause {
    fn new(handle: &CellHandle) -> Option<Self> {
        let compaction = handle.compaction.as_ref()?;
        compaction.handoff_paused.store(true, Ordering::SeqCst);
        compaction.cancel.notify_waiters();
        Some(Self(handle.clone()))
    }

    /// End the pause with the handoff. Compaction stays cancelled for good,
    /// because a fold after the handoff would upload into an epoch that a
    /// successor has already superseded.
    fn handed_off(self) {
        cancel_compaction(&self.0);
    }
}

impl Drop for HandoffCompactionPause {
    fn drop(&mut self) {
        if let Some(compaction) = &self.0.compaction {
            compaction.handoff_paused.store(false, Ordering::SeqCst);
        }
    }
}

struct CompactionWork {
    cell: Weak<Cell>,
    queued_at_mono_ms: u64,
    /// The `trigger` label of the round's log event. It travels with the
    /// work, so an operator can tell a forced epoch opener from a threshold
    /// round.
    trigger: &'static str,
}

struct RemoteRestoreTiming {
    started_mono_ms: u64,
    from: u64,
    source_lookup_us: u64,
    plan_us: u64,
    /// The page map's build, on a paged activation; zero on a download.
    map_us: u64,
    download_us: u64,
    apply_us: u64,
    objects: usize,
    bytes: u64,
    levels: String,
    paged: bool,
}

/// A paged VFS registration that unregisters itself unless the activation
/// reaches its handle: every failure after the registration (the managed
/// db's open, the seed, the marker's upload, admission) otherwise leaked a
/// registration and the page map it holds, once per retry.
struct PagedRegistration(Option<String>);

impl PagedRegistration {
    fn keep(mut self) {
        self.0 = None;
    }
}

impl Drop for PagedRegistration {
    fn drop(&mut self) {
        if let Some(name) = self.0.take() {
            let _ = celld_ltx::paged_vfs::unregister_paged_vfs(&name);
        }
    }
}

/// `L0:n L1:m ...` for a plan, as the restore_plan event prints it.
fn by_level(plan: &[celld_ltx::FileInfo]) -> String {
    let mut counts = std::collections::BTreeMap::new();
    for info in plan {
        *counts.entry(info.level).or_insert(0usize) += 1;
    }
    counts
        .iter()
        .map(|(level, count)| format!("L{level}:{count}"))
        .collect::<Vec<_>>()
        .join(" ")
}

struct HandoffSnapshot {
    max_txid: TXID,
    data: Vec<u8>,
}

/// One resident cell's replication state: the `celld_ltx::Db` shadowing its WAL
/// (behind a `std::sync::Mutex` because the `rusqlite` handle is `!Sync` and
/// must never cross an `.await`, so every capture+upload runs inside a
/// `spawn_blocking` closure) plus the durability tickets the output gate waits
/// on. `req_seq` counts durability requests; `synced_seq` is the highest ticket
/// a completed background sync captured. A write waits for `synced_seq >= its
/// ticket`, so concurrent writes to one cell ride a single batched upload —
/// and, because a sync credits only tickets whose writes committed before it
/// started (which the sync's `db.sync` captures), never one it did not upload.
struct Cell {
    /// A handoff snapshot of this cell did not publish inside the durability
    /// deadline, or its size showed that it cannot. Every later eviction of
    /// this epoch proves durability through the L0 chain instead of building
    /// and timing out on the same snapshot again.
    snapshot_declined: AtomicBool,
    /// The reason for `snapshot_declined` that is the image's size, as opposed
    /// to a snapshot that failed to publish. Only the eviction counters read it.
    snapshot_over_budget: AtomicBool,
    /// The paged VFS registered for this activation (paged restore only). The
    /// local db is then a sparse cache of the cut: every reader of the file
    /// must go through this VFS, the file is not a reusable eviction baseline,
    /// and a handoff snapshot built from it would publish hole-zeros as data.
    paged_vfs: Option<String>,
    hydration: Option<Arc<CellHydration>>,
    replica: Mutex<Option<Replica<SharedObjectStoreClient>>>,
    /// The same epoch-prefix client the replica holds, for uploads that run
    /// off the replica mutex.
    client: SharedObjectStoreClient,
    req_seq: AtomicU64,
    synced_seq: AtomicU64,
    /// Highest ticket whose write is fsync'd on every ensemble member —
    /// the log tier's proof. The gate accepts either proof, so this stays 0
    /// forever when no shipper is installed.
    shipped_seq: AtomicU64,
    /// Highest ticket included in a submitted fleet round. It can run ahead
    /// of `shipped_seq` while the pipeline is in flight, so the next capture
    /// does not submit the same write again.
    submitted_seq: AtomicU64,
    /// Highest TXID credited by the fleet (or already covered by the bucket).
    /// A captured round can credit after removal, so stopped-tail checks
    /// retain this live watermark rather than a snapshot of the last credit.
    shipped_txid: Arc<AtomicU64>,
    /// Highest TXID included in a submitted fleet round. A pipeline reset
    /// rolls it back to `shipped_txid`, so the failed tail is retried once.
    submitted_txid: AtomicU64,
    /// A staged upload can finish after the active handle is removed. Retain
    /// only this monotone proof with its dirty tail, not the closed runtime.
    durable_txid: Arc<AtomicU64>,
    /// Highest TXID the PER-CELL prefix provably covers through this
    /// handle: the restored position at open, advanced only by the
    /// per-cell sync upload. `durable_txid` cannot serve this role —
    /// the bundle flush credits it, and the graceful seal already
    /// learned that every ack counter counts bundle credits. Together
    /// with `compacted_txid` (the drain's per-cell L1 fold) it bounds
    /// what a successor restore will actually see, which is what
    /// `note_undrained_tail` compares against (#473).
    percell_txid: AtomicU64,
    /// The level-0 file the newest per-cell upload wrote, as `(min, max)`. An
    /// eviction's confirm asks the bucket for exactly this file with one HEAD
    /// when the position it closed is this file's end.
    last_percell_file: Mutex<Option<(u64, u64)>>,
    /// What the eviction gate's own confirm found, for the confirm that
    /// `evict` would otherwise repeat. Cleared when a gate starts and taken
    /// by `evict`, so one answer serves one eviction at most.
    gate_confirm: Mutex<Option<GateConfirm>>,
    /// Every per-cell object key this residency itself uploaded under this
    /// cell epoch's prefix (level, min txid, max txid), in upload order,
    /// capped at `EPOCH_UPLOAD_JOURNAL_MAX`. The eviction trim deletes the
    /// entries its handoff snapshot supersedes from these keys alone, with
    /// no LIST: the keys name only this epoch (sync L0s, compaction L1s,
    /// same-epoch recovery uploads), so an older epoch's objects and this
    /// epoch's snapshot are never candidates. A hot cell over a long epoch
    /// uploads far more rounds than the cap; once full, later uploads stay
    /// unjournaled and remain as restore-invisible garbage for epoch GC.
    epoch_uploads: Mutex<Vec<(i32, u64, u64)>>,
    /// How many per-cell objects this residency uploaded under this epoch's
    /// prefix, counted whether or not the keys are journaled. The lazy
    /// handoff bounds the successor restore by it, and the journal is kept
    /// only for a trim.
    epoch_upload_count: AtomicU64,
    /// Whether this epoch's restorable chain starts at TXID 1 in this epoch's
    /// per-cell prefix with every object this residency uploaded, so
    /// an eviction may skip its handoff snapshot. Set once at activation:
    /// true for a fresh activation and for a reused `.evicted` image (an
    /// eviction strips the LTX metadata, so the reopened image starts a new
    /// writer generation at TXID 1 whose first L0 carries the full image,
    /// exactly like a fresh cell), false for a remote restore or paged
    /// continuation (txids continue an older epoch), a same-epoch resume
    /// (the earlier residency's uploads are unjournaled), and uncertified
    /// local rows clamped from a leftover database.
    chain_from_txid1_journaled: bool,
    /// Whether this residency keeps the upload journal: the trim is on and the
    /// stream is not a facet. Without a trim nothing reads the journal, so it
    /// is not kept.
    journal_uploads: bool,
    /// Where an upload that completes after the eviction drained the journal
    /// puts its key, for the trim that eviction parked.
    trim_late: Mutex<Option<LateKeys>>,
    /// The newest handoff ticket (0: none). While `synced_seq` has not reached
    /// it, per-cell captures skip the time-based checkpoint
    /// (`Db::sync_before_close`): its sealing write would commit a
    /// content-free txid that this cell would upload as its own L0 just
    /// before the snapshot that supersedes it. A ticket and not a flag keeps
    /// the exemption until a capture covers the handoff, even when a capture
    /// that started before `handoff_wait` runs in between.
    handoff_ticket: AtomicU64,
    /// Set while a sync for this cell is in flight, so the loop never runs two
    /// at once for one cell (they would serialize on the mutex and waste work).
    syncing: AtomicBool,
    /// Wall-clock ms of the last completed sync, the pacing anchor: with a
    /// healthy shipper the bucket runs at most one upload per flush interval
    /// behind, which is the tier's stated lag budget.
    last_sync_ms: AtomicU64,
    /// A capture that may only extend the captured position found that the log
    /// no longer continues it. Retrying cannot change that, so the stop that
    /// asked gives up (`ProofRefused`).
    continuity_broken: AtomicBool,
    /// The cell and epoch this handle serves, for what a refused capture says.
    identity: (String, u64),
    /// The stop of a failed start has taken this cell: every capture of it,
    /// the background worker's too, may only extend the captured position.
    /// Otherwise a log damaged in place would be snapshotted through a capture
    /// that runs between the failed start and the removal of the handle.
    continuing_only: AtomicBool,
    /// The highest `req_seq` a capture of this cell has begun for, and the
    /// monotonic ms when that capture began. A waiter reads them to learn
    /// whether the upload covering its ticket is in flight (the fixed proof
    /// budget then runs from the capture) or still queued behind other cells'
    /// uploads (the wait extends while the node proves anything). See
    /// `celld_logic::durability`. A retry of the same tickets keeps the
    /// original start, so a persistently failing upload still gives up one
    /// budget after it first began.
    capture_seq: AtomicU64,
    capture_started_ms: AtomicU64,
    /// Node-wide: monotonic ms of the last proof any cell landed, shared by
    /// every handle. The queued-wait rule anchors on it.
    node_proof_ms: Arc<AtomicU64>,
    /// Notified when `synced_seq` advances (or a sync fails), waking waiters.
    ready: Notify,
    compaction: Option<CellCompaction>,
}
type CellHandle = Arc<Cell>;

/// How long `evict` may rely on the bucket's answer to the gate's confirm. The
/// close and the eviction that follow the gate take milliseconds, so this only
/// bounds how stale a "the bucket holds it" answer can get: an eviction that is
/// delayed (a retry, a slow close) asks the bucket again instead of trusting an
/// object that something else may have deleted since.
const GATE_CONFIRM_TTL_MS: u64 = 5_000;

/// A position the bucket held when the eviction gate asked.
struct GateConfirm {
    epoch: u64,
    position: u64,
    confirmed_ms: u64,
}

/// The successor still needs a per-cell fold, but epoch replacement needs
/// only bucket coverage. Keep the ending bound and both live proofs together:
/// a late upload can release the epoch barrier, but a late fleet credit must
/// extend that barrier before any old fragments become abandonable.
struct RetainedTail {
    acked_txid: u64,
    shipped_txid: Arc<AtomicU64>,
    durable_txid: Arc<AtomicU64>,
}

/// Both direct L0 drains and L1 folds publish per-cell coverage. Reading only
/// the direct watermark makes recovery re-upload rows that L1 already holds.
fn percell_coverage(handle: &Cell) -> u64 {
    handle.percell_txid.load(Ordering::SeqCst).max(
        handle.compaction.as_ref().map_or(0, |compaction| {
            compaction.compacted_txid.load(Ordering::SeqCst)
        }),
    )
}

/// Credit an upload that the per-cell prefix holds through `txid`. A per-cell
/// object is also bucket coverage, so both watermarks move together. Per-cell
/// coverage is published first: a concurrent stop reads the bucket credit
/// before coverage, and the reverse order can invent an undrained tail in a
/// bucket-only session with no log record, which makes its next restore fail.
fn credit_percell_upload(handle: &Cell, txid: u64) {
    handle.percell_txid.fetch_max(txid, Ordering::SeqCst);
    handle.durable_txid.fetch_max(txid, Ordering::SeqCst);
}

/// What a shipped batch holds that must reach the bucket before the followers
/// may truncate it: the top position of each cell, and the `Grant` marks, which
/// reach the bucket as a bit in the session's chunk.
#[derive(Default)]
struct ShipBatch {
    cells: Vec<(CellHandle, u64)>,
    marks: Vec<crate::session::Hold>,
}

/// Cap the per-cell upload journal: entries are one upload round each, and a
/// long-lived hot cell uploads far more rounds in one epoch than the trim can
/// usefully delete in one pass (8192 entries are about 200 KiB). Every
/// upload's max is at or below the closing snapshot's, so every journaled
/// entry is trimmable; once full, later uploads stay unjournaled and remain as
/// restore-invisible garbage for epoch GC.
const EPOCH_UPLOAD_JOURNAL_MAX: usize = 8192;

/// One per-cell object key as the upload journal keeps it: level, min txid and
/// max txid.
type JournaledKey = (i32, u64, u64);

/// Where the keys of uploads that complete after an eviction drained the
/// journal are collected for its trim.
type LateKeys = Arc<Mutex<Vec<JournaledKey>>>;

/// The superseded objects of one evicted epoch, held until the grace has
/// passed and the owner has been confirmed.
struct PendingTrim {
    /// The keys to delete as (level, min txid, max txid): all a trim needs.
    files: Vec<(i32, u64, u64)>,
    client: SharedObjectStoreClient,
    /// When the newest eviction that superseded them published its snapshot,
    /// on the monotonic clock: a jump of the wall clock must not end the grace.
    evicted_ms: u64,
    /// Bumped whenever an eviction adds files or restarts the grace, so a pass
    /// that read the ownership record can tell that the entry changed under it.
    generation: u64,
    /// The end of the newest snapshot an eviction published while the trim was
    /// on. The snapshot that supersedes the older ones is pruned from this
    /// entry, with the trim's grace and ownership check: with the objects
    /// below an older snapshot trimmed, pruning it on the strength of a newer
    /// snapshot a node that lost the cell published late could leave its
    /// successor's chain without a base.
    prune_end: Option<u64>,
    /// Where uploads that completed after the newest eviction drained its
    /// journal put their keys, with the end of the snapshot that eviction
    /// published. Only the keys that snapshot covers are deleted. An entry
    /// holds one sink: an earlier eviction's sink is folded into `files` when
    /// the next eviction of the epoch parks, because that residency is over.
    late: Option<(LateKeys, u64)>,
    /// The earliest monotonic time a pass examines the entry again after its
    /// ownership read failed, so entries that keep failing do not keep the
    /// later ones from being examined.
    retry_at_ms: u64,
}

/// Every parked trim, with a running count of the keys they hold.
#[derive(Default)]
struct PendingTrims {
    by_stream: BTreeMap<(String, u64), PendingTrim>,
    /// The sum of every entry's keys, kept as entries come and go.
    held: usize,
}

/// How long an entry waits to be examined again after its ownership read
/// failed.
const TRIM_RETRY_MS: u64 = 30_000;

/// The ownership reads one pass has in flight at once.
const TRIM_OWNER_READS_IN_FLIGHT: usize = 8;

/// How long one pass of the trim may take in all. A pass that reaches it stops
/// where it is: the entries it did not settle are examined by the next.
const TRIM_PASS_BUDGET: Duration = Duration::from_secs(20);

/// How long one ownership read may take before the pass gives up on it and
/// backs the entry off, so a slow store cannot hold the maintenance tick.
const TRIM_OWNER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// The most bulk delete requests the node has in flight for trims, across every
/// evicted cell.
const TRIM_REQUESTS_IN_FLIGHT: usize = 4;

/// The most trims one maintenance pass starts. A pass that finds more leaves
/// the rest for the next.
const PENDING_TRIMS_PER_PASS: usize = 64;

/// What a parked entry costs against the cap besides its keys, so that entries
/// with no keys, which only wait to prune a snapshot, are counted too.
const PENDING_ENTRY_CHARGE: usize = 1;

/// The most keys one late-upload sink takes. Uploads in flight when an
/// eviction drains the journal are a few rounds, so this is generous.
const LATE_KEYS_MAX: usize = 64;

/// The most keys held for later across every evicted cell, a sink counted as
/// `LATE_KEYS_MAX` whether or not it is full. A key is a level and
/// two txids, 24 bytes, so the cap is about 24 MB of keys, plus the map's own
/// bookkeeping per evicted cell. An eviction past it leaves its objects for
/// epoch GC.
const PENDING_TRIM_ENTRIES_MAX: usize = 1_000_000;

/// Remember one per-cell object key this residency uploaded, so the eviction
/// trim can delete it from the journal alone, with no LIST. Call only after
/// the PUT's success response: a journaled key names an object the successor
/// restore provably finds, and the trim filter keeps only keys the handoff
/// snapshot supersedes.
fn note_epoch_upload(handle: &Cell, level: i32, min_txid: u64, max_txid: u64) {
    // The lazy handoff bounds the successor restore by the number of objects,
    // which it needs whether or not the keys are journaled for a trim.
    handle.epoch_upload_count.fetch_add(1, Ordering::SeqCst);
    if !handle.journal_uploads {
        return;
    }
    let mut journal = handle
        .epoch_uploads
        .lock()
        .expect("epoch upload journal poisoned");
    // An eviction drains the journal and installs the sink under this lock, so
    // a key lands in one or the other and none is lost between them.
    if let Some(late) = handle
        .trim_late
        .lock()
        .expect("trim sink poisoned")
        .as_ref()
    {
        let mut late = late.lock().expect("trim sink poisoned");
        if late.len() < LATE_KEYS_MAX {
            late.push((level, min_txid, max_txid));
        }
        return;
    }
    if journal.len() < EPOCH_UPLOAD_JOURNAL_MAX {
        journal.push((level, min_txid, max_txid));
    }
}

/// Whether the bucket covers every cell row in one shipped batch, so that
/// followers can truncate it. The ledger holds each handle after the cell
/// stops, so every path that leaves rows only in the bucket, and every path
/// that deletes them, must credit `durable_txid`, or this batch and every
/// later batch stay on follower disks until the next epoch.
fn ship_batch_covered(cells: &[(CellHandle, u64)]) -> bool {
    cells
        .iter()
        .all(|(handle, txid)| handle.durable_txid.load(Ordering::SeqCst) >= *txid)
}

/// A capture covering tickets up to `captured` has begun for this cell. Only
/// a capture that reaches new tickets moves the start: a retry of the same
/// tickets keeps the budget it has already spent.
fn note_capture(handle: &Cell, captured: u64) {
    if handle.capture_seq.load(Ordering::SeqCst) < captured {
        handle
            .capture_started_ms
            .store(asyncrt::mono_ms(), Ordering::SeqCst);
        handle.capture_seq.fetch_max(captured, Ordering::SeqCst);
    }
}

/// A proof landed for this cell: the node is making progress.
fn note_proof(handle: &Cell) {
    handle
        .node_proof_ms
        .fetch_max(asyncrt::mono_ms(), Ordering::SeqCst);
}

/// A writer that refuses to grow past its budget, so an oversized snapshot
/// stops at the budget instead of materializing the whole database.
struct BoundedWriter<'a> {
    data: &'a mut Vec<u8>,
    budget: usize,
}

impl std::io::Write for BoundedWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.data.len().saturating_add(buf.len()) > self.budget {
            self.data.resize(self.budget, 0);
            return Err(std::io::Error::other("handoff snapshot exceeds its budget"));
        }
        self.data.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Bytes per millisecond of deadline that a handoff snapshot may occupy:
/// 8 MiB/s, below the fleet-to-bucket rate seen on every lab run, so a
/// snapshot inside the budget uploads inside the deadline with margin. The
/// default deadline therefore carries 80 MiB; a larger database hands off
/// through its L0 chain. Without this bound a 120 MB cell built its image,
/// timed out, and retried forever, unreachable, on the 2026-09-03 fleet.
const SNAPSHOT_BYTES_PER_MS: u64 = 8 * 1024;

/// The default deadline for one durability proof, in seconds. A sustained
/// write burst (a large upload landing in one cell) can legitimately need
/// more than one capture+upload cycle to prove; on a slow or busy store a
/// fixed 10s fences the cell out from under an active request, so operators
/// can raise it via `CELLD_LTX_DURABILITY_TIMEOUT_SECS`.
const DEFAULT_DURABILITY_TIMEOUT_SECS: u64 = 10;

/// The TRUNCATE checkpoint threshold, in pages. Chosen from a measured
/// threshold curve (2026-08-26): the read per sync is flat from 64 to 128
/// pages (~68 KB against ~2.4 MB untruncated) and 128 pays half the
/// boundary snapshots of 64, while 256 and above let the stale-tail reads
/// back in. A 512 KB WAL cap keeps every capture's read small for the price
/// of one boundary snapshot of the database per checkpoint cycle — which is
/// only a small-cell price: the Db also requires the WAL to outgrow the
/// database before it truncates, so a whale pays that image once per
/// database's worth of writes, not once per 512 KB (its chain grew as the
/// square of its size on the 2026-09-02 fleet before that bound).
const DEFAULT_TRUNCATE_PAGES: u32 = 128;

/// The chain size from which a restore pages, in MiB. A clone of this much
/// takes a few seconds at fleet bandwidth and fits a node's memory with
/// room to spare; the 5 GB whale's clone did not (OOM at 7.75 GB RSS on an
/// 8 GB node), and its paged takeover moved 90 MiB.
const DEFAULT_PAGED_MIN_MB: u64 = 256;

/// The default background hydration rate of a paged cell, in MiB/s. A 2 GB
/// whale fills in about two minutes; a fault of the foreground never waits
/// on a hydration step, which fetches outside the hydration lock.
const DEFAULT_HYDRATE_MBPS: u64 = 16;

/// Pages one hydration step faults before it yields to the pacer: one run.
const HYDRATE_STEP_PAGES: u32 = 256;

/// The background fill of a paged cell: cancelled when the cell closes.
struct CellHydration {
    cancelled: AtomicBool,
    complete: AtomicBool,
}

/// How long a read of a stream's retired mark answers coverage questions
/// before the next question reads it again.
const RETIRED_MARK_TTL_MS: u64 = 5 * 60 * 1000;

/// How long a read that found no retired mark answers before the next
/// question reads it again. A mark is read only for a stream this node does
/// not hold and only for a row its per-cell prefix does not cover, which is
/// rare outside recovery, so a short wait costs little; it bounds how long a
/// node keeps the rows of an epoch another owner retired.
const RETIRED_MARK_ABSENT_TTL_MS: u64 = 30 * 1000;

/// Restores of an unowned snapshot before a missing object is an error. Each
/// retry lists the epochs again, so it fails only when the bucket keeps losing
/// an object that every fresh chain still needs.
const RESTORE_SNAPSHOT_ATTEMPTS: usize = 3;

/// The body of `cells/<stream>/ltx/retired.json`.
#[derive(serde::Serialize, serde::Deserialize)]
struct RetiredMark {
    retired_below: u64,
}

/// What one epoch-GC pass did for one stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochGcOutcome {
    /// The chain's base; the stream's rows below it are covered.
    pub retired_below: u64,
    /// The epoch prefixes this pass deleted.
    pub deleted: Vec<u64>,
    /// No further pass for this activation can delete more.
    pub settled: bool,
}

/// One superseded epoch below a stream's chain base.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochBelowBase {
    pub listed: celld_logic::epoch_gc::ListedEpoch,
    /// Bytes under the epoch's prefix.
    pub bytes: u64,
}

fn retired_mark_key(prefix: &str, cell: &str) -> celld_ltx::object_store::path::Path {
    celld_ltx::object_store::path::Path::from(format!("{prefix}cells/{cell}/ltx/retired.json"))
}

/// Read one stream's retired mark from the bucket; `None` when it has none.
pub(crate) async fn read_retired_mark(
    store: &dyn ObjectStore,
    prefix: &str,
    cell: &str,
) -> anyhow::Result<Option<u64>> {
    match store.get(&retired_mark_key(prefix, cell)).await {
        Ok(result) => {
            let bytes = result.bytes().await?;
            Ok(Some(
                serde_json::from_slice::<RetiredMark>(&bytes)?.retired_below,
            ))
        }
        Err(celld_ltx::object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The most superseded epochs one owner pass summarizes and deletes. A cell
/// with thousands of them spends one listing per epoch, so a pass takes the
/// oldest few and the next pass continues.
const EPOCH_GC_EPOCHS_PER_PASS: usize = 64;

/// A read-only view of one stream's epochs for epoch GC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochScan {
    /// The newest listed epoch.
    pub newest: u64,
    /// The restore chain over every listed epoch, oldest first.
    pub chain: Vec<u64>,
    /// The oldest listed epochs below the chain's base, ascending, at most
    /// the scan's bound.
    pub below: Vec<EpochBelowBase>,
    /// More epochs below the base exist than the scan summarized.
    pub more_below: bool,
}

/// Scan one stream's epochs the way a restore sees them: build the restore
/// chain over every listed epoch with the restore code, require its restore
/// plan to resolve, and summarize each epoch below its base. `None` when the
/// stream has no epoch or no complete chain. The owner's pass and
/// `celld cell gc --dry-run` share this, so the dry run reports what the
/// owner would decide.
pub async fn scan_epochs(
    store: &dyn ObjectStore,
    prefix: &str,
    cell: &str,
    max_below: usize,
    client_for: impl Fn(u64) -> ObjectStoreClient,
) -> anyhow::Result<Option<EpochScan>> {
    use celld_ltx::object_store::path::Path as ObjPath;
    use futures_util::StreamExt as _;
    let base_path = ObjPath::from(format!("{prefix}cells/{cell}/ltx"));
    let mut listed: Vec<u64> = store
        .list_with_delimiter(Some(&base_path))
        .await?
        .common_prefixes
        .iter()
        .filter_map(|p| p.filename()?.strip_prefix('e')?.parse().ok())
        .collect();
    listed.sort_unstable();
    let Some(&newest) = listed.last() else {
        return Ok(None);
    };
    let clients = listed.iter().map(|e| (*e, client_for(*e))).collect();
    let chain = match EpochChain::build(clients).await {
        Ok(chain) => chain,
        Err(celld_ltx::Error::TxNotAvailable) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if replica::calc_restore_plan(&chain, TXID(0)).await.is_err() {
        return Ok(None);
    }
    let chain: Vec<u64> = chain.spans().into_iter().map(|(e, _)| e).collect();
    let base = chain.first().copied().unwrap_or(newest);
    let mut below = Vec::new();
    let superseded: Vec<u64> = listed.into_iter().filter(|e| *e < base).collect();
    let more_below = superseded.len() > max_below;
    for epoch in superseded.into_iter().take(max_below) {
        let path = ObjPath::from(format!("{prefix}cells/{cell}/ltx/e{epoch}"));
        let mut objects = store.list(Some(&path));
        let (mut newest_ms, mut bytes) = (0_u64, 0_u64);
        while let Some(object) = objects.next().await {
            let object = object?;
            newest_ms = newest_ms.max(object.last_modified.timestamp_millis().max(0) as u64);
            bytes = bytes.saturating_add(object.size);
        }
        below.push(EpochBelowBase {
            listed: celld_logic::epoch_gc::ListedEpoch { epoch, newest_ms },
            bytes,
        });
    }
    Ok(Some(EpochScan {
        newest,
        chain,
        below,
        more_below,
    }))
}

pub struct LtxRepl {
    /// Local root: cell dbs live at `watch/<cell>/ltx/e<epoch>/db.sqlite`.
    watch: PathBuf,
    /// The object-metadata name for an LTX header timestamp. Azure refuses
    /// a hyphen in a metadata name, so the fleet bucket's dialect picks it.
    timestamp_metadata_key: TimestampMetadataKey,
    bucket: String,
    /// The bucket spec's key prefix: empty, or slash-terminated.
    prefix: String,
    endpoint: Option<String>,
    region: String,
    credentials: Option<StorageCredentials>,
    /// One connection pool for the whole node, shared by every cell client.
    store: Arc<dyn ObjectStore>,
    ltx_host: LtxHost,
    cells: Arc<Mutex<BTreeMap<(String, u64), CellHandle>>>,
    stopped_cells: Arc<Mutex<BTreeMap<(String, u64), CellHandle>>>,
    /// How each stream that left `cells` ended, until the stop that ended it is
    /// over (`forget_endings`), so that a retry of the stop can tell a stream
    /// that was stopped from one that shutdown took.
    endings: Mutex<BTreeMap<(String, u64), Ending>>,
    /// Serializes a release admission with the final shutdown snapshot. A
    /// release that crosses shutdown must belong to either the retained close
    /// group or the stopped-cell snapshot, never neither and never both.
    replica_close_gate: Mutex<()>,
    /// Epochs whose activation has begun and has not installed its handle. Its
    /// directory exists before the handle does, so a prune must treat these as
    /// held. Read and written under `replica_close_gate`.
    activating: Arc<Mutex<BTreeMap<(String, u64), usize>>>,
    /// Epochs a prune is deleting right now. Exclusive, unlike `activating`:
    /// an activation of one of these refuses instead of creating or installing
    /// into a directory that is half removed. Read and written under
    /// `replica_close_gate`.
    pruning: Arc<Mutex<BTreeSet<(String, u64)>>>,
    /// Whether the boot sweep of superseded epochs has been started.
    boot_swept: AtomicBool,
    /// Epochs a prune found not covered by the bucket, for the life of the
    /// process, so a later wake does not repeat the bucket checks.
    prune_uncovered: Mutex<BTreeSet<(String, u64)>>,
    /// Keys whose owned blocking close failed before it proved that it took
    /// the replica. A later release can admit one retry for the same handle.
    failed_release_closes: Arc<Mutex<BTreeSet<(String, u64)>>>,
    replica_close_stop: StopToken,
    replica_close_tasks: TaskGroup,
    /// The node's root task group, for the per-cell background hydration.
    tasks: TaskGroup,
    /// Woken when a cell's `committed` advances, so the background loop syncs
    /// without polling; a slow tick backstops any missed notification.
    dirty: Arc<Notify>,
    /// Shared by every activation, so the restore bound is per node, not per
    /// cell. The generic LTX restore keeps its sequential compatibility path.
    restore_slots: Arc<Semaphore>,
    compaction_queue: Option<mpsc::UnboundedSender<CompactionWork>>,
    compaction_min_txids: u64,
    compaction_min_bytes: u64,
    /// Restore a taken-over cell by paging its pages in on demand (a fault-in
    /// SQLite VFS) instead of downloading the whole chain, and continue its
    /// chain from the cut. On unless `CELLD_LTX_PAGED=0`.
    paged_restore: AtomicBool,
    /// Whether every live lease in the fleet reads a paged epoch
    /// (`celld_logic::format`). Off until the fleet sampler has seen every
    /// lease at `BUCKET_FORMAT`, so a node in a rolling update clones a whale
    /// the way the old release does instead of writing an epoch the old
    /// release cannot restore. `CELLD_LTX_PAGED` is the operator's switch;
    /// this one is the fleet's.
    paged_fleet: AtomicBool,
    /// The chain size, in bytes, from which a restore pages instead of
    /// cloning (`CELLD_LTX_PAGED_MIN_MB`). Below it the clone is cheaper:
    /// one download the node can afford, no fault path, no hydration.
    paged_min_bytes: AtomicU64,
    /// Bytes per second a paged cell hydrates in the background, 0 for none
    /// (`CELLD_LTX_HYDRATE_MBPS`). A hydrated cell reads only its file.
    hydrate_bytes_per_s: u64,
    /// One paged cell hydrates at a time: a node with several whales pages
    /// them all and fills them in turn.
    hydrations: Arc<Semaphore>,
    /// Preserved eviction snapshots, tracked in memory so the local-cache
    /// prune answers without walking the data directory. See
    /// [`crate::replication::PreservedCache`].
    preserved: Mutex<crate::replication::PreservedCache>,
    /// Woken when a gate ticket arrives, so the ship loop group-commits
    /// without polling.
    dirty_ship: Arc<Notify>,
    /// Cells whose last epoch ended quietly with acked rows outside the
    /// per-cell layout (`note_undrained_tail`'s predicate). The ending
    /// itself cannot write — release serves fenced nodes — so the
    /// SUCCESSOR folds: the next activation gathers the cell's stranded
    /// tail per-cell before it restores (#473). In-memory only; a
    /// process death hands the same duty to boot recovery, which drains
    /// whole predecessor sessions.
    dirty_tails: Mutex<BTreeMap<String, BTreeMap<u64, RetainedTail>>>,
    registration: Arc<Mutex<RegistrationState>>,
    stop: StopToken,
    /// Taken for write once a clean reload prepares
    /// (`prepare_for_reload`). Every activation holds the read side
    /// for its whole run, so the write waits out the ones in flight and later
    /// ones are refused. The process exits after preparing, so it never
    /// reopens.
    reload_gate: tokio::sync::RwLock<bool>,
    task_owner: Mutex<Option<LtxTaskOwner>>,
    /// Background epoch trims in flight (evict hands off deletes and
    /// returns). The pair lets tests await a trim deterministically;
    /// production code never waits on it.
    trim_inflight: Arc<AtomicU64>,
    trim_changed: Arc<Notify>,
    /// Bounds the bulk delete requests every trim of the node has in flight.
    trim_requests: Arc<Semaphore>,
    /// Superseded per-cell objects whose delete waits for the epoch-GC grace
    /// and an ownership check, by the stream and epoch that evicted them. See
    /// [`LtxRepl::trim_superseded`].
    pending_trims: Mutex<PendingTrims>,
    /// The budget for one durability proof, in milliseconds. Fixed at
    /// construction, so the hot write path pays no environment lookup.
    durability_timeout_ms: u64,
    /// Monotonic ms of the last proof any cell on this node landed. Every
    /// cell handle shares it; see `Cell::node_proof_ms`.
    node_proof_ms: Arc<AtomicU64>,
    /// The largest handoff snapshot the durability deadline can carry. A
    /// larger database hands off through its L0 chain without an attempt.
    snapshot_budget_bytes: AtomicU64,
    /// The highest txid this process has put in the bucket per cell epoch,
    /// through a per-cell ship, a handoff snapshot, a recovered segment, or
    /// an epoch marker, plus any bucket listing it had to do. Bundle GC and
    /// the recovery gather ask for this watermark once per cell per pass;
    /// answering from the bucket cost ten LISTs per cell, so a pass of a
    /// 2 s budget judged about one bundle against roughly one new bundle a
    /// second, and the retained backlog grew for the life of the process.
    /// On 2026-09-03 a dead session's recovery read 209 of them.
    covered_by_cell: Mutex<BTreeMap<(String, u64), u64>>,
    /// Each stream's retired mark (`cells/<stream>/ltx/retired.json`) as
    /// last read or written, with the monotonic time of that read. A
    /// coverage question for a stream this node does not hold reads the mark
    /// when the per-cell answer does not reach the row, so a read is reused
    /// for [`RETIRED_MARK_TTL_MS`], or [`RETIRED_MARK_ABSENT_TTL_MS`] when it
    /// found none; a mark only rises, so a stale one only under-reports and
    /// keeps a row.
    retired_marks: Mutex<BTreeMap<String, (Option<u64>, u64)>>,
    /// How old the newest object of a superseded epoch must be before epoch
    /// GC deletes the epoch, or `None` when epoch GC is off
    /// (`CELLD_LTX_RETENTION_SECS`, unset or `0`). Deletion is off by default:
    /// turning it on is the operator's decision, not a side effect of an
    /// upgrade.
    epoch_gc_grace_ms: Option<u64>,
    /// See [`LtxConfig::trim_superseded`].
    trim_superseded: bool,
    /// The cell's TRUNCATE checkpoint threshold. Passive checkpoints never
    /// shrink the WAL FILE, so after every periodic restart the capture's
    /// tail read spans the stale high-water region — ~350 KB per sync on
    /// the fleet ledger at the upstream threshold. `DEFAULT_TRUNCATE_PAGES`
    /// unless `CELLD_LTX_TRUNCATE_PAGES` overrides it; 0 disables
    /// truncation (the upstream behavior). Queue cells always disable it
    /// because each truncate boundary emits a full image of their unbounded
    /// backlog.
    truncate_pages: Option<u32>,
    /// Every cell with per-cell LTX, as far as this node has read. The store
    /// registers a cell here before its first artifact is written.
    cell_directory: Option<Arc<crate::cell_directory::CellDirectory>>,
    /// The birth registry, in `CELLD_BIRTH_REGISTRY=shadow` with fleet durability.
    registry: Option<Arc<crate::registry::Registry>>,
}

impl LtxRepl {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        watch: &Path,
        backend: crate::bucket::StorageBackend,
        bucket: String,
        prefix: String,
        endpoint: Option<String>,
        region: String,
        credentials: Option<StorageCredentials>,
        node: &str,
        lease: crate::bucket::Bucket,
    ) -> anyhow::Result<Self> {
        let compaction = compaction_config_from_env()?;
        // Everything downstream of the store is backend-agnostic already,
        // so the dialect decides construction and the metadata name, and
        // nothing else.
        let store = match backend {
            crate::bucket::StorageBackend::Gcs => crate::bucket::gcs_replica_store(&bucket)?,
            crate::bucket::StorageBackend::Azure => crate::bucket::azure_replica_store(&bucket)?,
            crate::bucket::StorageBackend::S3 => {
                node_config(&bucket, endpoint.as_deref(), &region, credentials.as_ref())
                    .build_store()
                    .map_err(|error| anyhow!("build shared object store: {error}"))?
            }
            crate::bucket::StorageBackend::Local => {
                Arc::new(crate::local_store::LocalStore::open(&bucket)?)
            }
        };
        // Saturating: an absurd seconds value must clamp, not wrap through
        // `as_millis() as u64` into a short deadline.
        let durability_timeout_ms = crate::env_vars::positive_or(
            "CELLD_LTX_DURABILITY_TIMEOUT_SECS",
            DEFAULT_DURABILITY_TIMEOUT_SECS,
        )?
        .saturating_mul(1_000);
        // Every per-cell LTX write goes through this store, so wrapping it
        // here puts a durable directory entry in front of the first artifact
        // of each cell. The reader needs no registration, so it holds the
        // wrapper too, which forwards reads. Opt-in while the directory only
        // shadows the claim listing: until it replaces that LIST, its
        // segment writes are pure added cost.
        let (store, directory) = if crate::env_vars::flag("CELLD_CELL_DIRECTORY_SHADOW", false)? {
            let directory = Arc::new(crate::cell_directory::CellDirectory::new(
                store.clone(),
                prefix.clone(),
            ));
            let batch_ms = crate::env_vars::with_default("CELLD_CELL_DIRECTORY_BATCH_MS", 0)?;
            crate::cell_directory::check_batch_window(batch_ms, durability_timeout_ms)?;
            let batch_window = Duration::from_millis(batch_ms);
            let registering = crate::cell_directory_registrar::RegisteringStore::new(
                store,
                directory.clone(),
                prefix.clone(),
                node.to_owned(),
                crate::machine::random_process_generation(),
                batch_window,
            );
            let registrar = registering.registrar();
            let store: Arc<dyn ObjectStore> = Arc::new(registering);
            (store, Some((directory, registrar)))
        } else {
            (store, None)
        };
        // A process that runs as a session holds the first per-cell object of a
        // cell it granted until the grant is in a chunk.
        let store: Arc<dyn ObjectStore> =
            if crate::session::Mode::from_env()? != crate::session::Mode::Off {
                Arc::new(crate::grant_wait_store::GrantWaitStore::new(
                    store,
                    prefix.clone(),
                ))
            } else {
                store
            };
        // Azure blob metadata names must be C# identifiers, so the standard
        // Litestream key cannot carry its hyphen there. External Litestream
        // tooling reads that key, therefore an az:// replica gives up
        // Litestream-tool timestamp restore. celld never reads it back.
        let timestamp_metadata_key = match backend {
            crate::bucket::StorageBackend::Azure => TimestampMetadataKey::Underscore,
            crate::bucket::StorageBackend::S3
            | crate::bucket::StorageBackend::Gcs
            | crate::bucket::StorageBackend::Local => TimestampMetadataKey::Litestream,
        };
        let (store, registry) = match birth_registry_mode()? {
            Some(()) => {
                // Beside the cell directory a first write can wait for both; the
                // registry's bound shrinks by the directory's wait.
                let directory_wait = if directory.is_some() {
                    tracing::warn!(
                        "CELLD_BIRTH_REGISTRY=shadow with CELLD_CELL_DIRECTORY_SHADOW=1: \
                         a first write can wait for both"
                    );
                    crate::cell_directory::first_write_wait(Duration::from_millis(
                        crate::env_vars::with_default::<u64>("CELLD_CELL_DIRECTORY_BATCH_MS", 0)?,
                    ))
                } else {
                    Duration::ZERO
                };
                let config =
                    crate::registry::Config::from_env(durability_timeout_ms, directory_wait)?;
                crate::registry_writer::check_bound(config.bound, durability_timeout_ms)?;
                let registry = crate::registry::Registry::new(
                    store.clone(),
                    prefix.clone(),
                    node.to_owned(),
                    crate::machine::random_process_generation(),
                    config,
                );
                registry.install();
                crate::registry_seed::mark_follows_rule();
                registry.set_lister(lease.clone());
                let wrapped: Arc<dyn ObjectStore> = Arc::new(
                    crate::registry_writer::RegistryStore::new(store, registry.clone()),
                );
                (wrapped, Some(registry))
            }
            // Outside the writer rule (the flag is off, or the node has bucket
            // durability): per-cell LTX writes wait until this node has closed the
            // registry's gate or found that the bucket has no registry root.
            None if crate::registry_seed::needs_gate_close() => (
                Arc::new(crate::registry_seed::GatedStore::new(
                    store,
                    prefix.clone(),
                    crate::registry_seed::hold(),
                )) as Arc<dyn ObjectStore>,
                None,
            ),
            None => (store, None),
        };
        // The tiering flush interval: with a healthy shipper, at most one
        // upload per cell per interval; it is simultaneously the bucket lag
        // budget. 0 disables pacing.
        let flush_ms = crate::env_vars::with_default("CELLD_LOG_FLUSH_MS", 2000)? as u64;
        let (directory, registrar) = match directory {
            Some((directory, registrar)) => (Some(directory), Some(registrar)),
            None => (None, None),
        };
        let compactor = match directory {
            Some(_) => Some((
                store.clone(),
                prefix.clone(),
                node.to_owned(),
                crate::env_vars::positive::<u64>("CELLD_WAKER_TICK_MS")?.unwrap_or(60_000),
            )),
            None => None,
        };
        let replicator = Self::assemble(
            watch,
            store,
            timestamp_metadata_key,
            bucket,
            prefix,
            endpoint,
            region,
            credentials,
            compaction,
            flush_ms,
            production_ltx_host(),
            durability_timeout_ms,
            LtxConfig::from_env(),
            directory,
            registry.clone(),
        );
        if let Some(registry) = registry {
            let (flusher, compactor, stop) = (registry.clone(), registry, replicator.stop.clone());
            let flush_stop = stop.clone();
            replicator.tasks.spawn_owned("registry_flush", async move {
                flusher.run_flusher(flush_stop).await
            });
            replicator
                .tasks
                .spawn_owned("registry_compactor", async move {
                    compactor.run_compactor(stop).await
                });
        }
        if let Some(registrar) = registrar {
            let stop = replicator.stop.clone();
            replicator
                .tasks
                .spawn_owned("cell_directory_flush", async move {
                    registrar.run_flusher(stop).await
                });
        }
        if let Some((store, prefix, node, tick_ms)) = compactor {
            let stop = replicator.stop.clone();
            let generation = crate::machine::random_process_generation();
            replicator.tasks.spawn_owned(
                "cell_directory_compactor",
                crate::cell_directory_compactor::run_compactor(
                    store,
                    prefix,
                    lease,
                    node,
                    generation,
                    crate::cell_directory_compactor::Schedule::new(tick_ms),
                    stop,
                ),
            );
        }
        Ok(replicator)
    }

    /// The one constructor body for every field and every background loop.
    #[allow(clippy::too_many_arguments)]
    fn assemble(
        watch: &Path,
        store: Arc<dyn ObjectStore>,
        timestamp_metadata_key: TimestampMetadataKey,
        bucket: String,
        prefix: String,
        endpoint: Option<String>,
        region: String,
        credentials: Option<StorageCredentials>,
        compaction: Option<CompactionConfig>,
        flush_ms: u64,
        ltx_host: LtxHost,
        durability_timeout_ms: u64,
        config: LtxConfig,
        cell_directory: Option<Arc<crate::cell_directory::CellDirectory>>,
        registry: Option<Arc<crate::registry::Registry>>,
    ) -> Self {
        let cells: Arc<Mutex<BTreeMap<(String, u64), CellHandle>>> = Arc::default();
        let dirty = Arc::new(Notify::new());
        let dirty_ship = Arc::new(Notify::new());
        // A `Grant` mark that waits for its proof wakes the ship loop, which would
        // otherwise find it on the next tick of its fallback timer.
        crate::session::set_ship_wake(dirty_ship.clone());
        let registration: Arc<Mutex<RegistrationState>> = Arc::default();
        let stop = StopToken::new();
        let tasks = TaskGroup::new(stop.clone());
        let replica_close_stop = StopToken::new();
        let replica_close_tasks = TaskGroup::new(replica_close_stop.clone());
        let preserved = Mutex::new(crate::replication::PreservedCache::new(
            ltx_host.filesystem(),
        ));
        // Retain every root until the unique durability owner claims them.
        // Dropping a task handle detaches the task, so a cloneable replicator
        // cannot be the final lifecycle capability.
        tasks.spawn_owned(
            "ltx_sync",
            sync_loop(
                cells.clone(),
                dirty.clone(),
                Arc::new(Semaphore::new(SYNC_CONCURRENCY)),
                registration.clone(),
                stop.clone(),
                tasks.clone(),
                flush_ms,
            ),
        );
        tasks.spawn_owned(
            "ltx_ship",
            ship_loop(
                cells.clone(),
                dirty_ship.clone(),
                registration.clone(),
                stop.clone(),
                crate::queue_batching::timing().log_ms,
            ),
        );
        tasks.spawn_owned(
            "ltx_bundle",
            bundle_loop(cells.clone(), registration.clone(), stop.clone(), flush_ms),
        );
        let compaction_queue =
            compaction.map(|config| start_compaction_loop(config, tasks.clone()));
        Self {
            watch: watch.to_path_buf(),
            timestamp_metadata_key,
            bucket,
            prefix,
            endpoint,
            region,
            credentials,
            store,
            ltx_host,
            cells,
            stopped_cells: Arc::new(Mutex::new(BTreeMap::new())),
            endings: Mutex::new(BTreeMap::new()),
            replica_close_gate: Mutex::new(()),
            activating: Arc::new(Mutex::new(BTreeMap::new())),
            pruning: Arc::new(Mutex::new(BTreeSet::new())),
            boot_swept: AtomicBool::new(false),
            prune_uncovered: Mutex::new(BTreeSet::new()),
            failed_release_closes: Arc::new(Mutex::new(BTreeSet::new())),
            replica_close_stop,
            replica_close_tasks: replica_close_tasks.clone(),
            tasks: tasks.clone(),
            dirty,
            restore_slots: Arc::new(Semaphore::new(RESTORE_DOWNLOAD_CONCURRENCY)),
            compaction_queue,
            compaction_min_txids: compaction.map_or(0, |config| config.min_txids),
            compaction_min_bytes: compaction.map_or(u64::MAX, |config| config.min_bytes),
            paged_restore: AtomicBool::new(config.paged_restore),
            paged_fleet: AtomicBool::new(false),
            paged_min_bytes: AtomicU64::new(config.paged_min_bytes),
            hydrate_bytes_per_s: config.hydrate_bytes_per_s,
            hydrations: Arc::new(Semaphore::new(1)),
            preserved,
            dirty_ship,
            dirty_tails: Mutex::new(BTreeMap::new()),
            registration,
            stop: stop.clone(),
            reload_gate: tokio::sync::RwLock::new(false),
            task_owner: Mutex::new(Some(LtxTaskOwner {
                tasks,
                replica_close_tasks,
            })),
            trim_inflight: Arc::new(AtomicU64::new(0)),
            trim_changed: Arc::new(Notify::new()),
            trim_requests: Arc::new(Semaphore::new(TRIM_REQUESTS_IN_FLIGHT)),
            pending_trims: Mutex::new(PendingTrims::default()),
            durability_timeout_ms,
            node_proof_ms: Arc::new(AtomicU64::new(0)),
            snapshot_budget_bytes: AtomicU64::new(
                durability_timeout_ms.saturating_mul(SNAPSHOT_BYTES_PER_MS),
            ),
            covered_by_cell: Mutex::new(BTreeMap::new()),
            retired_marks: Mutex::new(BTreeMap::new()),
            epoch_gc_grace_ms: config.epoch_gc_grace_ms,
            trim_superseded: config.trim_superseded,
            truncate_pages: Some(config.truncate_pages),
            cell_directory,
            registry,
        }
    }

    /// The birth registry of this node, when it runs one.
    pub fn registry(&self) -> Option<Arc<crate::registry::Registry>> {
        self.registry.clone()
    }

    /// The node's view of the fleet directory of cells with LTX.
    pub fn cell_directory(&self) -> Option<Arc<crate::cell_directory::CellDirectory>> {
        self.cell_directory.clone()
    }

    pub(crate) fn take_task_owner(&self) -> LtxTaskOwner {
        self.task_owner
            .lock()
            .unwrap()
            .take()
            .expect("the LTX task owner was already claimed")
    }

    pub(crate) fn shutdown_local_fallback(&self) {
        self.stop.request_stop();
        self.registration.lock().unwrap().current = None;
        let _close_gate = self.replica_close_gate.lock().unwrap();
        self.replica_close_stop.request_stop();
        // A capture holds the replica mutex across filesystem work. Closing a
        // replica here would turn the process-deadline fallback into another
        // unbounded wait. Detach every handle without touching its replica, so
        // awaited shutdown can close it after all admitted workers have joined.
        // The close gate makes this snapshot atomic with release admission.
        let cells = std::mem::take(&mut *self.cells.lock().unwrap());
        self.stopped_cells.lock().unwrap().extend(cells);
    }

    pub(crate) fn start_close_local_replicas(&self) -> Option<asyncrt::TaskHandle<()>> {
        let _close_gate = self.replica_close_gate.lock().unwrap();
        let mut cells = std::mem::take(&mut *self.cells.lock().unwrap());
        cells.append(&mut *self.stopped_cells.lock().unwrap());
        let mut failed_release_closes = self.failed_release_closes.lock().unwrap();
        for key in cells.keys() {
            failed_release_closes.remove(key);
        }
        drop(failed_release_closes);
        if cells.is_empty() {
            return None;
        }
        Some(asyncrt::blocking(move || {
            for ((cell, epoch), handle) in cells {
                close_replica_or_warn(&handle, &cell, epoch);
            }
        }))
    }

    /// Install the manager's shipping and bundle operations as one unit.
    ///
    /// The shipper gates fleet proofs on its open bucket log record.
    /// Registration can precede that opening. The registration stores
    /// weak references because the manager already owns this replicator.
    pub(crate) fn register_durability(
        &self,
        manager: Arc<crate::node_log::NodeLogManager>,
    ) -> Option<DurabilityRegistration> {
        self.register_targets(RegisteredTargets {
            shipper: manager.clone(),
            manager,
        })
    }

    fn register_targets(&self, targets: RegisteredTargets) -> Option<DurabilityRegistration> {
        let targets = Arc::new(targets);
        let mut state = self.registration.lock().unwrap();
        // Shutdown publishes stop before it clears this slot under the same
        // mutex. A registration that linearizes first is cleared by shutdown;
        // one that linearizes later observes stop and cannot resurrect it.
        if self.stop.is_stopped() {
            return None;
        }
        state.next_generation = state
            .next_generation
            .checked_add(1)
            .expect("durability registration generation exhausted");
        let generation = state.next_generation;
        state.current = Some(RegisteredDurability {
            generation,
            targets: Arc::downgrade(&targets),
        });
        drop(state);
        self.dirty_ship.notify_one();
        self.dirty.notify_one();
        Some(DurabilityRegistration {
            registration: Arc::downgrade(&self.registration),
            generation,
            _targets: targets,
        })
    }

    /// Wait for the active replicas' shipped frames to reach the bucket.
    /// This excludes stopped cells, so abandoning a fragment also requires
    /// `all_fragment_rows_tiered` to check their retained coverage proofs.
    pub fn all_shipped_tiered(&self) -> bool {
        Self::all_cells_shipped_tiered(&self.cells.lock().unwrap())
    }

    fn all_cells_shipped_tiered(cells: &BTreeMap<(String, u64), CellHandle>) -> bool {
        cells.values().all(|cell| {
            cell.durable_txid.load(Ordering::SeqCst) >= cell.shipped_txid.load(Ordering::SeqCst)
        })
    }

    /// The epoch-change barrier includes stopped cells. Their staged uploads
    /// can complete after removal, so consult their retained live watermarks.
    /// Requiring their fold markers to disappear would strand fleet repair
    /// until each stopped cell receives another activation or the node exits.
    pub(crate) fn all_fragment_rows_tiered(&self) -> bool {
        let cells = self.cells.lock().unwrap();
        Self::all_cells_shipped_tiered(&cells)
            && self.dirty_tails.lock().unwrap().values().all(|epochs| {
                epochs.values().all(|tail| {
                    tail.durable_txid.load(Ordering::SeqCst)
                        >= tail
                            .acked_txid
                            .max(tail.shipped_txid.load(Ordering::SeqCst))
                })
            })
    }

    /// The watermarks of a resident cell: per-cell coverage, durable and shipped.
    pub(crate) fn watermarks(&self, cell: &str, epoch: u64) -> Option<(u64, u64, u64)> {
        let cells = self.cells.lock().unwrap();
        let handle = cells.get(&(cell.to_string(), epoch))?;
        Some((
            percell_coverage(handle),
            handle.durable_txid.load(Ordering::SeqCst),
            handle.shipped_txid.load(Ordering::SeqCst),
        ))
    }

    /// The final process-seal barrier. A cell that leaves the active map can
    /// still have fleet-acked rows outside the per-cell layout. Ending a cell
    /// installs that fact in `dirty_tails` before it removes the active handle,
    /// and this method reads the same two stores in that order. Therefore, the
    /// final check observes either the undrained active handle or its marker.
    pub(crate) fn all_tails_tiered(&self) -> bool {
        let cells = self.cells.lock().unwrap();
        Self::all_cells_shipped_tiered(&cells) && self.dirty_tails.lock().unwrap().is_empty()
    }

    /// The highest TXID the cell's per-cell prefix already covers, over
    /// every level, or `u64::MAX` for a retired epoch. The caller passes the
    /// highest row it needs covered. Recovery uses the answer to skip
    /// re-uploading rows the drain points (compaction, eviction sync) have
    /// already folded in, bundle GC and the graceful seal's scan to decide
    /// which bundle rows are safe to drop, and the compaction overlay to
    /// skip rows the prefix holds.
    ///
    /// An epoch below the stream's retired mark is covered through every
    /// txid: the chain's base holds all of its acknowledged rows, and epoch
    /// GC may have deleted its prefix, so a listing would answer zero and
    /// keep its bundles and re-upload its rows forever. The mark is read only
    /// when the per-cell answer does not reach `needed`, so a covered row
    /// costs no mark read on any fleet, and a mark read never stands between
    /// a question and a per-cell answer that already settles it. Every node
    /// reads the mark, whether or not it runs epoch GC itself: while a fleet
    /// rolls the setting out, a node without it must still seal over, drop,
    /// and not re-upload the rows of an epoch another node deleted. An
    /// absent mark is cached for [`RETIRED_MARK_ABSENT_TTL_MS`], which bounds
    /// how long such a node lags a new mark.
    ///
    /// A stream this node holds a handle for answers from its per-cell
    /// watermark alone and reads no mark. A busy cell's bundle rows sit above
    /// that watermark until the next drain point, so reading the mark there
    /// would cost a GET on every bundle-GC tick for every active cell, on
    /// every fleet. Holding the handle means the epoch is this node's current
    /// one, or a fenced node's whose successor may have retired it, because
    /// teardown is asynchronous; that answer is lower than the truth, which
    /// keeps rows and is safe. Once the handle goes, its coverage moves to
    /// the remembered watermark and the mark decides rows above it. The
    /// compaction overlay therefore reads no mark while its cell is
    /// resident, and a fenced compactor can write merged rows back under a
    /// retired prefix; no restore reads a prefix below the base, and a later
    /// owner pass deletes it again once the grace passes, measured from the
    /// rewritten objects. The current owner keeps it when it is the epoch
    /// just before its own, because a plan never deletes that epoch.
    ///
    /// This is safe only because the base holds every acknowledged row of
    /// every epoch below it. A successor claims a cell only after the prior
    /// owner's node-log session is recovered and sealed, and recovery puts
    /// every acknowledged row in the per-cell prefix first, so the
    /// successor's restore, and with it the base, contains those rows; a
    /// local wake restores from the file its own rows were shipped from. A
    /// recovery upload that lands after the seal can only repeat rows the
    /// base already holds.
    pub async fn covered_txid(&self, cell: &str, epoch: u64, needed: u64) -> u64 {
        let key = (cell.to_string(), epoch);
        // Held is decided by the handle, not its value: a fresh cell that has
        // not reached a drain point holds a zero watermark and must not fall
        // through to the mark on every tick either.
        let (held, resident) = {
            let cells = self.cells.lock().unwrap();
            let handle = cells.get(&key);
            (
                handle.is_some(),
                handle
                    .map(|handle| percell_coverage(handle))
                    .filter(|covered| *covered > 0),
            )
        };
        // A handoff snapshot raises the remembered watermark while the
        // evicting handle is still resident, so the higher of the two holds.
        let known = self.covered_by_cell.lock().unwrap().get(&key).copied();
        if held {
            return resident.max(known).unwrap_or(0);
        }
        let covered = match resident.max(known) {
            Some(covered) => covered,
            // Nothing this process put there: a cell it never served, or one
            // it has not shipped yet. Ask the bucket once, with one listing
            // of the epoch's whole prefix rather than one per level, and
            // remember the answer; the watermark only rises, so a remembered
            // value never over-reports. A restarting node recovers thousands
            // of cells it never served, so this listing, and a mark read for
            // a row it does not cover, is its recovery cost.
            None => match self.client_for(cell, epoch).max_txid_all_levels().await {
                Ok(txid) => {
                    // Zero is a useful answer too: undrained cells otherwise
                    // force the same empty-prefix LIST on every GC tick. A
                    // read error is not zero coverage and must remain
                    // retryable.
                    self.note_covered(cell, epoch, txid.0);
                    txid.0
                }
                Err(_) => 0,
            },
        };
        if covered >= needed {
            return covered;
        }
        if celld_logic::epoch_gc::retired(epoch, self.retired_mark(cell).await) {
            return u64::MAX;
        }
        covered
    }

    /// Remember that the bucket holds this cell epoch through `txid`.
    fn note_covered(&self, cell: &str, epoch: u64, txid: u64) {
        let mut covered = self.covered_by_cell.lock().unwrap();
        let entry = covered.entry((cell.to_string(), epoch)).or_insert(0);
        *entry = (*entry).max(txid);
    }

    fn retired_mark_key(&self, cell: &str) -> celld_ltx::object_store::path::Path {
        retired_mark_key(&self.prefix, cell)
    }

    /// The stream's retired mark, by its exact stream name. A read error
    /// answers the cached mark, or none: a missing mark keeps rows, which
    /// costs space, never data.
    pub async fn retired_mark(&self, cell: &str) -> Option<u64> {
        let now = asyncrt::mono_ms();
        if let Some((mark, read_at)) = self.retired_marks.lock().unwrap().get(cell) {
            let ttl = if mark.is_some() {
                RETIRED_MARK_TTL_MS
            } else {
                RETIRED_MARK_ABSENT_TTL_MS
            };
            if now.saturating_sub(*read_at) < ttl {
                return *mark;
            }
        }
        let Ok(mark) = read_retired_mark(self.store.as_ref(), &self.prefix, cell).await else {
            // A failed read answers the cached mark and restarts its wait:
            // 30 s with nothing cached, and 5 min for an expired cached mark,
            // which a failed reread keeps. A store outage therefore does not
            // cost a GET on every question, and a stale answer is only low.
            return self.remember_retired(cell, None, now);
        };
        self.remember_retired(cell, mark, now)
    }

    /// Record that the stream's epochs below `below` are retired. The owner
    /// writes this before it deletes any of them, so a prefix is never gone
    /// while its bundle rows still look uncovered. The write is not
    /// conditional: an owner that stalled after its checks can write an
    /// older, lower base over a successor's mark. Every written base was a
    /// real base once, so a lower mark only makes some rows look uncovered
    /// again, which costs a re-upload and a later pass, not data.
    async fn record_retired(&self, cell: &str, below: u64) -> anyhow::Result<()> {
        let body = serde_json::to_vec(&RetiredMark {
            retired_below: below,
        })?;
        self.store
            .put(&self.retired_mark_key(cell), body.into())
            .await
            .map_err(|error| anyhow!("record retired epochs of {cell} below e{below}: {error}"))?;
        self.remember_retired(cell, Some(below), asyncrt::mono_ms());
        Ok(())
    }

    /// Cache a mark read or written at `at`. The cached value never falls,
    /// because an older read racing a newer write must not lower it.
    /// Returns the mark the cache now holds.
    fn remember_retired(&self, cell: &str, mark: Option<u64>, at: u64) -> Option<u64> {
        let mut marks = self.retired_marks.lock().unwrap();
        let entry = marks.entry(cell.to_string()).or_insert((None, at));
        entry.0 = entry.0.max(mark);
        entry.1 = at;
        entry.0
    }

    /// The epoch-GC grace in milliseconds, or `None` when epoch GC is off.
    pub(crate) fn epoch_gc_grace_ms(&self) -> Option<u64> {
        self.epoch_gc_grace_ms
    }

    /// Whether superseded objects are trimmed: the setting is on and epoch GC
    /// is on, whose grace the trim waits out.
    fn trim_on(&self) -> bool {
        self.trim_superseded && self.epoch_gc_grace_ms.is_some()
    }

    /// The streams this node holds, with the epoch it holds each at.
    pub(crate) fn resident_epochs(&self) -> Vec<(String, u64)> {
        self.cells.lock().unwrap().keys().cloned().collect()
    }

    /// Delete one stream's superseded epoch prefixes, as the owner of
    /// `epoch` (denoland/celld#240).
    ///
    /// The steps run in a fixed order, and the order is the fence:
    ///
    /// 1. Build the restore chain over every listed epoch, the owner's
    ///    included, with the restore code. Stop unless its newest span is
    ///    `epoch` and the chain's full restore plan resolves. The first
    ///    proves the owner's own opener is listed, so a successor that claims
    ///    the cell after step 2 lists it too and restores from a base at or
    ///    above this one. A successor that claimed before step 2 fails it.
    /// 2. `confirm_owner`: read the ownership record and require this node
    ///    at `epoch`. Reading before step 1 would let a fenced owner delete
    ///    the base of a successor that restored while its epoch was still
    ///    empty.
    /// 3. Record the stream's retired mark, so coverage treats the rows of
    ///    every epoch below the base as covered before any prefix is gone.
    /// 4. Delete the planned prefixes. A crash here leaves the mark, and the
    ///    next owner deletes the rest.
    ///
    /// A conditional write on the ownership record would add nothing: the
    /// cell can move between any check and the delete. What makes the late
    /// delete safe is that an epoch below the base never re-enters a chain.
    /// The argument assumes a list-after-write consistent store.
    pub async fn gc_superseded_epochs<F, Fut>(
        &self,
        cell: &str,
        epoch: u64,
        grace_ms: u64,
        confirm_owner: F,
    ) -> anyhow::Result<Option<EpochGcOutcome>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<bool>>,
    {
        // The cheap facts first, so a cell that cannot decide anything costs
        // no listing. A cell that is not resident here has no owner here to
        // run this pass. A paged cell reads pages from its activation chain's
        // objects until its fill completes, and a paged cell whose fill is
        // off never completes one, so only a positive completion unpins it.
        let pinned_reads = match self.cells.lock().unwrap().get(&(cell.to_string(), epoch)) {
            None => return Ok(None),
            Some(handle) => {
                handle.paged_vfs.is_some()
                    && handle
                        .hydration
                        .as_ref()
                        .is_none_or(|fill| !fill.complete.load(Ordering::SeqCst))
            }
        };
        // The plan below refuses pinned reads too; returning here skips the
        // listings it would not use.
        if pinned_reads {
            return Ok(None);
        }
        let Some(scan) = scan_epochs(
            self.store.as_ref(),
            &self.prefix,
            cell,
            EPOCH_GC_EPOCHS_PER_PASS,
            |e| self.client_for(cell, e),
        )
        .await?
        else {
            return Ok(None);
        };
        if scan.newest != epoch {
            if scan.newest < epoch {
                self.queue_epoch_opener(cell, epoch);
            }
            return Ok(None);
        }
        let below: Vec<_> = scan.below.iter().map(|b| b.listed).collect();
        // The grace compares the store's upload times with this node's
        // clock, so skew shortens or lengthens it. It is a margin for a slow
        // unowned reader, not part of the safety argument.
        let now_ms = asyncrt::wall_ms().max(0) as u64;
        let Some(plan) = celld_logic::epoch_gc::plan(
            epoch,
            &scan.chain,
            &below,
            self.retired_mark(cell).await,
            pinned_reads,
            now_ms,
            grace_ms,
        ) else {
            return Ok(None);
        };
        if !confirm_owner().await? {
            return Ok(None);
        }
        if plan.record {
            self.record_retired(cell, plan.retired_below).await?;
        }
        for victim in &plan.delete {
            self.client_for(cell, *victim)
                .delete_all()
                .await
                .map_err(|error| anyhow!("delete {cell} e{victim}: {error}"))?;
            self.note_covered(cell, *victim, u64::MAX);
        }
        // Only the previous epoch may stay below the base once the grace has
        // passed; the next activation's pass deletes it.
        let settled = !scan.more_below
            && below
                .iter()
                .all(|l| plan.delete.contains(&l.epoch) || l.epoch + 1 == epoch);
        Ok(Some(EpochGcOutcome {
            retired_below: plan.retired_below,
            deleted: plan.delete,
            settled,
        }))
    }

    /// Folds a cloned activation's durable rows into its first L1 object, the
    /// opener that epoch GC waits for. Under bundled tiering a write reaches
    /// only the node's bundles, and the first per-cell object is otherwise
    /// the threshold fold (`CELLD_LTX_COMPACTION_MIN_TXIDS`) or a handoff
    /// snapshot. A cell with fewer writes per activation then never lists
    /// its opener and never deletes a superseded epoch; the 2026-09-30 GCE
    /// run measured that. The fold opens at TXID 1, so it makes the owner's
    /// epoch the chain's base, and the next pass decides. A paged epoch
    /// already lists its marker, and a cell without a durable row has
    /// nothing to fold. A handoff snapshot would upload the whole database
    /// where the fold uploads only the rows the activation wrote, and it
    /// would pause compaction and wait out a running round while it reads
    /// the image.
    ///
    /// A failed forced fold retries only on the next epoch GC pass that runs
    /// after the failure backoff; a pass inside the backoff enqueues nothing.
    /// The failure requeue in `compact_cell` goes through the threshold
    /// check, which a cell below the threshold does not pass, and that is
    /// intended; a threshold round after the backoff can also produce the
    /// opener. An unconditional requeue would turn one GC pass into a
    /// standing retry loop on the failure backoff, whether or not a pass
    /// still wants the opener, so a store fault would put every such cell
    /// into that loop.
    fn queue_epoch_opener(&self, cell: &str, epoch: u64) {
        let Some(handle) = self
            .cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned()
        else {
            return;
        };
        let Some(compaction) = &handle.compaction else {
            return;
        };
        if compaction.base_txid == 1
            && compaction.compacted_txid.load(Ordering::SeqCst) == 0
            && handle.durable_txid.load(Ordering::SeqCst) > 0
        {
            enqueue_compaction(&handle, "epoch_opener");
        }
    }

    /// Highest contiguous TXID prefix proved by the live per-cell L0/L1 objects.
    ///
    /// Unlike `covered_txid`, this is an activation safety proof. A maximum
    /// past a hole cannot seed a replica because doing so would preserve the
    /// hole forever. Store errors also fail the proof instead of becoming zero.
    /// A zero would claim that the local directory can replay the complete
    /// epoch even though the store did not provide the required durable bound.
    async fn contiguous_covered_txid(&self, cell: &str, epoch: u64) -> anyhow::Result<u64> {
        let client = self.client_for(cell, epoch);
        let mut files = Vec::new();
        for level in 0..=1 {
            files.extend(
                client
                    .ltx_files(level, TXID(0))
                    .await
                    .map_err(|error| anyhow!("list {cell} e{epoch} L{level}: {error}"))?,
            );
        }
        files.sort_unstable_by_key(|file| (file.min_txid.0, file.max_txid.0));

        let mut covered = 0_u64;
        for file in files {
            if file.min_txid.0 > covered.saturating_add(1) {
                break;
            }
            covered = covered.max(file.max_txid.0);
        }
        Ok(covered)
    }

    /// Recovery's primitive: PUT one gathered L0 segment to the exact key
    /// the dead leader's own upload would have used. Idempotent by key. It
    /// passes the registry gate only when the caller runs inside
    /// `registry_seed::repairing_predecessor` (a boot's own predecessor); a
    /// sweep or cold-route recovery waits for the gate like any per-cell write.
    pub async fn upload_raw_l0(
        &self,
        cell: &str,
        epoch: u64,
        min_txid: u64,
        max_txid: u64,
        bytes: &[u8],
    ) -> anyhow::Result<()> {
        self.client_for(cell, epoch)
            .write_ltx_file(0, TXID(min_txid), TXID(max_txid), bytes)
            .await
            .map_err(|error| {
                anyhow!("upload recovered l0 {cell} e{epoch} t{min_txid}-{max_txid}: {error}")
            })?;
        self.note_covered(cell, epoch, max_txid);
        // A same-epoch upload (a fold into a still-resident epoch) joins the
        // trim journal; uploads into dead epochs have no resident handle and
        // stay out of it, so the trim never names another epoch's objects.
        if let Some(handle) = self
            .cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned()
        {
            note_epoch_upload(&handle, 0, min_txid, max_txid);
        }
        Ok(())
    }

    /// Merge contiguous single-transaction LTX segments into one segment
    /// covering the whole range. Recovery uses it to upload each cell's
    /// gathered tail as ONE object instead of one per row: the lab's chaos
    /// soak measured per-kill outages growing 133 s -> 353 s because every
    /// crash added hundreds of single-row L0 objects for the object
    /// store's same-key throttling to fight and the next restore plan to
    /// read. Returns None when the rows are not a contiguous ascending
    /// chain — the caller falls back to per-row uploads, never guessing.
    pub fn merge_l0_rows(rows: &[(u64, Vec<u8>)]) -> Option<Vec<u8>> {
        if rows.len() < 2 {
            return None;
        }
        if rows.windows(2).any(|pair| pair[1].0 != pair[0].0 + 1) {
            return None;
        }
        let readers: Vec<std::io::Cursor<&[u8]>> = rows
            .iter()
            .map(|(_, bytes)| std::io::Cursor::new(bytes.as_slice()))
            .collect();
        let mut compactor = celld_ltx::compactor::Compactor::new(Vec::new(), readers);
        // The gathered frames are no-checksum WAL-segment files, so the
        // merged header must be too — a checksummed output header fails
        // encode validation against checksum-less inputs (the same flag
        // ReplicaCompactor sets for the L0->L1 fold).
        compactor.header_flags = celld_ltx::ltx::HEADER_FLAG_NO_CHECKSUM;
        match compactor.compact() {
            Ok(()) => Some(compactor.into_writer()),
            Err(error) => {
                // The fallback is safe (per-row uploads) but must never be
                // silent again: a swallowed error here hid a dead merge
                // through a full fleet round.
                warn!(%error, rows = rows.len(), "recovery tail merge failed; per-row fallback");
                None
            }
        }
    }

    fn db_path(&self, cell: &str, epoch: u64) -> PathBuf {
        self.watch
            .join(cell)
            .join("ltx")
            .join(format!("e{epoch}"))
            .join("db.sqlite")
    }

    fn truncate_pages_for_cell(&self, cell: &str) -> Option<u32> {
        let queue = cell
            .split_once(':')
            .is_some_and(|(class, _)| class == crate::deploy::QUEUE_CLASS);
        if queue {
            // A Queue database grows with its backlog. A fixed WAL threshold
            // therefore turns every TRUNCATE boundary into an allocation and
            // LTX object proportional to every undelivered message (#472).
            // PASSIVE checkpoints still backfill the database, and the sparse
            // capture path reads the live tail without retaining the stale WAL
            // region, so Queue cells do not need that small-cell tradeoff.
            Some(0)
        } else {
            self.truncate_pages
        }
    }

    /// A per-cell client over the shared store, keyed to the cell's epoch
    /// prefix. `cells/<cell>/ltx/e<epoch>` matches [`Self::db_path`]'s remote
    /// twin so the same coordinates address local and replica state.
    fn client_for(&self, cell: &str, epoch: u64) -> ObjectStoreClient {
        let mut config = node_config(
            &self.bucket,
            self.endpoint.as_deref(),
            &self.region,
            self.credentials.as_ref(),
        );
        config.path = format!("{}cells/{cell}/ltx/e{epoch}", self.prefix);
        config.timestamp_metadata_key = self.timestamp_metadata_key;
        ObjectStoreClient::with_store(config, self.store.clone())
    }

    /// Highest epoch under `cells/<cell>/ltx/` that holds any LTX — the newest
    /// durable copy to restore on takeover.
    /// Every epoch under `cells/<cell>/ltx/` that holds any LTX, ascending. A
    /// restore composes them into one chain: a paged epoch continues the
    /// chain it paged in instead of opening with a snapshot, so the objects a
    /// restore needs can span epochs.
    async fn nonempty_epochs(&self, cell: &str) -> anyhow::Result<Vec<u64>> {
        use celld_ltx::object_store::path::Path as ObjPath;
        let base = ObjPath::from(format!("{}cells/{cell}/ltx", self.prefix));
        let listing = self.store.list_with_delimiter(Some(&base)).await?;
        let mut epochs: Vec<u64> = listing
            .common_prefixes
            .iter()
            .filter_map(|prefix| {
                prefix
                    .filename()
                    .and_then(|name| name.strip_prefix('e'))
                    .and_then(|value| value.parse::<u64>().ok())
            })
            .collect();
        epochs.sort_unstable();
        Ok(epochs)
    }

    /// The restore view over a cell's epochs below `epoch`: the chain from the
    /// newest non-empty epoch down to the one that opens with a snapshot.
    async fn epoch_chain(
        &self,
        cell: &str,
        epoch: u64,
    ) -> anyhow::Result<Option<EpochChain<ObjectStoreClient>>> {
        let epochs = self.nonempty_epochs(cell).await?;
        let Some(&newest) = epochs.last() else {
            return Ok(None);
        };
        anyhow::ensure!(
            newest < epoch,
            "refusing to restore {cell} from used epoch {newest} into writer epoch {epoch}"
        );
        let clients = epochs
            .into_iter()
            .map(|e| (e, self.client_for(cell, e)))
            .collect();
        Ok(Some(EpochChain::build(clients).await?))
    }

    /// Does the bucket hold this cell's transaction `txid` at this epoch? The
    /// fail-closed eviction gate: never delete the last local copy of state the
    /// bucket cannot restore.
    ///
    /// The question names a transaction because an epoch can hold several
    /// closed images. A cell resumed at its own epoch is evicted again at a
    /// later position, and the first eviction's snapshot is still in the
    /// bucket: asking whether any object exists would let the second eviction
    /// pass on it while its own snapshot is missing.
    ///
    /// `newest` is the level-0 file the caller last wrote, which answers with
    /// one HEAD when `txid` is its end.
    async fn epoch_covers(
        &self,
        cell: &str,
        epoch: u64,
        txid: u64,
        newest: Option<(u64, u64)>,
    ) -> bool {
        matches!(
            self.epoch_coverage(cell, epoch, txid, newest).await,
            Ok(true)
        )
    }

    /// [`Self::epoch_covers`] with the bucket's error kept apart from a definite
    /// "not covered": a caller that remembers an answer remembers only
    /// `Ok(false)`, and a caller that gates a deletion treats `Err` as not covered.
    async fn epoch_coverage(
        &self,
        cell: &str,
        epoch: u64,
        txid: u64,
        newest: Option<(u64, u64)>,
    ) -> celld_ltx::Result<bool> {
        let client = self.client_for(cell, epoch);
        let newest = newest.map(|(min, max)| (TXID(min), TXID(max)));
        client.covers_txid(TXID(txid), newest).await
    }

    /// Whether the bucket holds the position this closed cell's per-cell
    /// watermark stands at, asking for the newest file the node wrote first.
    /// Fails with the refusal an eviction returns.
    /// Returns the position the bucket confirmed.
    async fn confirm_closed(&self, cell: &str, epoch: u64, handle: &Cell) -> anyhow::Result<u64> {
        let position = percell_coverage(handle);
        let newest =
            (*handle.last_percell_file.lock().unwrap()).filter(|(_, max)| *max == position);
        if self.epoch_covers(cell, epoch, position, newest).await {
            return Ok(position);
        }
        Err(anyhow!(
            "no replica objects through txid {position} for {cell} epoch {epoch}; \
             refusing to evict state the bucket cannot restore"
        ))
    }

    pub async fn activate(
        &self,
        options: ActivationOptions<'_>,
    ) -> anyhow::Result<ActivationResult> {
        self.activate_with(options, true).await
    }

    /// `activate`, where `allow_paged` false always clones: a facet's
    /// database is opened by a plain connection that has no fault-in VFS.
    ///
    /// A restore plans against one listing of the epoch's objects. An owner
    /// that evicts the cell meanwhile publishes a newer snapshot and deletes
    /// the older one once its grace has passed, so a restore that outlives the
    /// grace finds its planned object gone. It plans again once from a fresh
    /// listing, which holds the newer snapshot. A paged cell that faults a
    /// page from a deleted object after it serves cannot, and the grace is
    /// the bound on that.
    pub(crate) async fn activate_with(
        &self,
        options: ActivationOptions<'_>,
        allow_paged: bool,
    ) -> anyhow::Result<ActivationResult> {
        match self.activate_once(options.clone(), allow_paged).await {
            Err(error) if planned_object_vanished(&error) => {
                info!(
                    cell = options.cell,
                    epoch = options.epoch,
                    error = %format!("{error:#}"),
                    "a planned restore object was replaced; planning again"
                );
                self.activate_once(options, allow_paged).await
            }
            result => result,
        }
    }

    async fn activate_once(
        &self,
        options: ActivationOptions<'_>,
        allow_paged: bool,
    ) -> anyhow::Result<ActivationResult> {
        anyhow::ensure!(
            !self.stop.is_stopped(),
            "LTX replication stopped before activation started"
        );
        // Held for the whole run: a clean reload's prune takes the write side
        // and must not list the live databases until this activation has
        // written its last page, or the file it opens lands after the prune
        // and outlives the clean-reload marker.
        let reload_gate = self.reload_gate.read().await;
        anyhow::ensure!(
            !*reload_gate,
            "a clean reload is preparing; no activation starts"
        );
        let ActivationOptions {
            cell,
            epoch,
            fresh,
            took_over,
            resume_local,
            // Consumed by the interlock before the fold; the field stays
            // on the options because the core's claim still names it.
            prior: _,
        } = options;
        {
            let _close_gate = self.replica_close_gate.lock().unwrap();
            anyhow::ensure!(
                !self
                    .stopped_cells
                    .lock()
                    .unwrap()
                    .contains_key(&(cell.to_string(), epoch)),
                "managed replica close is incomplete for {cell} epoch {epoch}"
            );
            anyhow::ensure!(
                !self
                    .pruning
                    .lock()
                    .unwrap()
                    .contains(&(cell.to_string(), epoch)),
                "epoch {epoch} of {cell} is being pruned; retry the activation"
            );
            // Listed before the gate opens, so a prune cannot claim it next.
            *self
                .activating
                .lock()
                .unwrap()
                .entry((cell.to_string(), epoch))
                .or_default() += 1;
        }
        // Held until the handle is installed, so a prune never sees the
        // directory created next as abandoned.
        let _activating = ActivatingGuard {
            gate: &self.replica_close_gate,
            keys: &self.activating,
            key: (cell.to_string(), epoch),
        };
        // An activation that no claim preceded (a preserved restart) queues its
        // cell too; one a claim just queued is already there.
        if let Some(registry) = &self.registry {
            registry.register_at_claim(cell, epoch);
        }
        let dst = self.db_path(cell, epoch);
        self.ltx_host.create_dir_all(dst.parent().unwrap())?;

        // The takeover interlock moved OUT of this path (lease-fold): the
        // decision core gates foreign takeovers on the folded lease state
        // it already reads (Effect::RecoverNodeLog), and the boot order
        // recovers this node's own predecessor before the lease installs,
        // so by the time any activation reaches here the bucket is
        // provably complete for both the takeover and the named-me path.

        // Reuse a preserved local eviction snapshot only as the previous
        // epoch's baseline. Eviction removes the LTX metadata, so reopening
        // that SQLite image starts a new writer generation at TXID 1. Pairing
        // it with the same remote epoch would mix that new lineage with the
        // old tail (#158). `resume_local` is the separate path that continues
        // the existing epoch: a clean process reload retains the live database
        // and its LTX metadata, and an eviction that kept the cell dormant
        // here retains a `.evicted` copy with the same metadata.
        // `.evicted` is the current name; `.hibernated` is what releases
        // before 2026-08-05 wrote. Accept both, so an upgrade reuses the
        // snapshots already on disk instead of restoring every cell from the
        // bucket. Writes always use the new name, so the old one dies out.
        let legacy = |path: &PathBuf| path.with_extension("hibernated");
        let previous = celld_logic::restore::previous_epoch_reusable(epoch, took_over)
            .then(|| evicted_path(&self.db_path(cell, epoch - 1)));
        let is_file = |path: &PathBuf| {
            self.ltx_host
                .metadata(path)
                .is_ok_and(|metadata| metadata.is_file)
        };
        let first_present = |path: PathBuf| {
            if is_file(&path) {
                Some(path)
            } else {
                Some(legacy(&path)).filter(is_file)
            }
        };
        // The next epoch takes the base alone and clears the files beside it,
        // so a base whose write-ahead log still holds pages is not one: those
        // pages are in the bucket's snapshot, and the bucket restore has them.
        let local_snapshot = (!fresh && !resume_local)
            .then(|| previous.and_then(first_present))
            .flatten()
            .filter(|_| {
                let pending = self.wal_holds_pages(&self.db_path(cell, epoch.saturating_sub(1)));
                if pending {
                    warn!(
                        cell,
                        epoch,
                        "the previous epoch's write-ahead log holds pages; restoring instead"
                    );
                }
                !pending
            })
            // A lineage that cannot be cleared stays with the base, which the
            // cache still tracks; the bucket restore needs neither.
            .filter(|_| match self.forget_lineage(cell, epoch - 1) {
                Ok(()) => true,
                Err(error) => {
                    warn!(
                        cell,
                        epoch,
                        error = %format!("{error:#}"),
                        "clearing the previous epoch's lineage failed; restoring instead"
                    );
                    false
                }
            });

        // Sample before a restore can replace the path. A non-certified live
        // database can contain rows which a crash or self-fence staged but did
        // not upload, so its local position needs a remote bound.
        let dst_existed = is_file(&dst);
        let mut restored = resume_local;
        let mut remote_restore = None;
        let mut paged_vfs_name: Option<String> = None;
        let mut registration = PagedRegistration(None);
        // A paged activation continues its chain from the cut: (last txid of
        // the chain, page count at the cut).
        let mut continuation: Option<(TXID, u32)> = None;
        let mut resume = None;
        if resume_local {
            resume = Some(self.prepare_resume(cell, epoch, &dst)?);
            info!(cell, epoch, "resumed clean local replica");
        } else if let Some(snapshot) = local_snapshot {
            self.ltx_host.rename(&snapshot, &dst)?;
            self.preserved
                .lock()
                .expect("preserved cache poisoned")
                .forget(&snapshot);
            info!(cell, epoch, "reused local eviction snapshot");
            restored = true;
        } else if !fresh {
            // Restore the newest durable epoch's full contiguous chain. The
            // epoch seal that once capped this read is deleted: the
            // cut it fixed defended only never-acked resurrection — not a
            // promise anyone holds — and under the log tier late arrival of
            // ACKED rows into a per-cell prefix is normal (recovery gathers,
            // the drain folds, the healing pass repairs), so a permanent cap
            // turned ordering slips into permanent loss. Without it the
            // healed rows are simply picked up here.
            //
            // A predecessor epoch that ended quietly left fleet-acked rows
            // in node bundles, and this restore reads per-cell prefixes
            // only. Fold that tail first — this activation holds the new
            // epoch's authority, so the write the fenced ending could not
            // make is lawful here, and the fold must precede the source
            // lookup because the tail can name an epoch the per-cell
            // listing has never seen. Failing the activation on a failed
            // fold is deliberate: restoring past it would serve a
            // truncated database as read-write (#473).
            if self.dirty_tails.lock().unwrap().contains_key(cell) {
                let sink = registered_durability(&self.registration)
                    .map(|targets| targets.manager.clone())
                    .ok_or_else(|| {
                        anyhow!("{cell} has an un-drained bundle tail and no bundle sink")
                    })?;
                sink.fold_cell(cell)
                    .await
                    .map_err(|error| anyhow!("fold bundle tail for {cell}: {error}"))?;
                self.dirty_tails.lock().unwrap().remove(cell);
            }
            let remote_started_mono_ms = asyncrt::mono_ms();
            let source_lookup_started_mono_ms = asyncrt::mono_ms();
            let chain = self.epoch_chain(cell, epoch).await?;
            let source_lookup_us = asyncrt::mono_ms()
                .saturating_sub(source_lookup_started_mono_ms)
                .saturating_mul(1_000);
            if let Some(chain) = chain {
                let spans = chain.spans();
                let from = spans.last().map_or(0, |(e, _)| *e);
                let _ = self.ltx_host.remove_file(&dst);
                // Page the cell in on demand instead of downloading its
                // chain when the chain is large enough to be worth it: build
                // the page map from the plan, then open the db through a
                // fault-in VFS over an empty local file. The first request
                // reads only the pages it touches. The epoch then continues
                // the chain it paged in (`seed_continuation`) rather than
                // opening with a whole-database snapshot. A smaller chain is
                // cloned: the plan is over the chain's cached listings, so
                // deciding costs no request.
                let mut paged_plan = None;
                if allow_paged
                    && self.paged_restore.load(Ordering::Relaxed)
                    && self.paged_fleet.load(Ordering::Relaxed)
                {
                    let plan_started = asyncrt::mono_ms();
                    let plan =
                        replica::calc_restore_plan(&chain, TXID(0))
                            .await
                            .map_err(|error| {
                                anyhow::Error::new(error)
                                    .context(format!("paged plan {cell} e{from}"))
                            })?;
                    let plan_us = asyncrt::mono_ms()
                        .saturating_sub(plan_started)
                        .saturating_mul(1_000);
                    let bytes: u64 = plan.iter().map(|info| info.size.max(0) as u64).sum();
                    let min = self.paged_min_bytes.load(Ordering::Relaxed);
                    if bytes >= min {
                        paged_plan = Some((plan, plan_us));
                    } else {
                        info!(
                            cell,
                            from,
                            to = epoch,
                            bytes,
                            min,
                            "cloned below the paged threshold"
                        );
                    }
                }
                if let Some((plan, plan_us)) = paged_plan {
                    let map_started = asyncrt::mono_ms();
                    let map = celld_ltx::paged::build_page_map(&chain, &plan)
                        .await
                        .map_err(|error| {
                            anyhow::Error::new(error).context(format!("paged map {cell} e{from}"))
                        })?;
                    let map_us = asyncrt::mono_ms()
                        .saturating_sub(map_started)
                        .saturating_mul(1_000);
                    let mut readers: Vec<(TXID, Box<dyn celld_ltx::paged::RangeReader>)> =
                        Vec::with_capacity(spans.len());
                    for (span_epoch, lo) in &spans {
                        let reader = self
                            .client_for(cell, *span_epoch)
                            .blocking_range_reader()
                            .await
                            .map_err(|error| {
                                anyhow!("paged reader {cell} e{span_epoch}: {error}")
                            })?;
                        readers.push((*lo, reader));
                    }
                    // The epoch continues at the txid after the cut. Its
                    // marker, a zero-page object at that txid, is uploaded
                    // before the cell serves: an empty epoch could not pass
                    // the eviction barrier, and a fenced owner's late
                    // snapshot in a lower epoch would outrank its chain
                    // (CelldPersistencePaged.tla, `BreakNoMarker`).
                    continuation = Some((TXID(chain.max_txid().0 + 1), map.commit));
                    let reader = celld_ltx::paged::EpochChainReader::new(readers);
                    let source = celld_ltx::paged::PageSource::new(map, Box::new(reader));
                    let name = celld_ltx::paged_vfs::next_registration_name();
                    celld_ltx::paged_vfs::register_paged_vfs(
                        &name,
                        None,
                        &dst,
                        std::sync::Arc::new(source),
                    )
                    .map_err(|error| anyhow!("register paged vfs {cell}: {error}"))?;
                    registration = PagedRegistration(Some(name.clone()));
                    remote_restore = Some(RemoteRestoreTiming {
                        started_mono_ms: remote_started_mono_ms,
                        from,
                        source_lookup_us,
                        plan_us,
                        map_us,
                        download_us: 0,
                        apply_us: 0,
                        objects: plan.len(),
                        bytes: plan.iter().map(|info| info.size.max(0) as u64).sum(),
                        levels: by_level(&plan),
                        paged: true,
                    });
                    info!(
                        cell,
                        from,
                        to = epoch,
                        chain = ?spans.iter().map(|(e, _)| *e).collect::<Vec<_>>(),
                        cut = chain.max_txid().0,
                        vfs = %name,
                        "paged remote replica"
                    );
                    paged_vfs_name = Some(name);
                    restored = true;
                } else {
                    let stats = replica::restore_timed_with_host_and_download_slots(
                        &chain,
                        &dst,
                        TXID(0),
                        self.ltx_host.clone(),
                        self.restore_slots.clone(),
                    )
                    .await
                    .map_err(|error| {
                        anyhow::Error::new(error).context(format!("restore {cell} e{from}"))
                    })?;
                    let levels = stats
                        .plan
                        .by_level
                        .iter()
                        .map(|(level, count)| format!("L{level}:{count}"))
                        .collect::<Vec<_>>()
                        .join(" ");
                    remote_restore = Some(RemoteRestoreTiming {
                        started_mono_ms: remote_started_mono_ms,
                        from,
                        source_lookup_us,
                        plan_us: stats.plan_us,
                        map_us: 0,
                        download_us: stats.download_us,
                        apply_us: stats.apply_us,
                        objects: stats.plan.objects,
                        bytes: stats.plan.bytes,
                        paged: false,
                        levels,
                    });
                    info!(cell, from, to = epoch, "restored remote replica");
                    restored = true;
                }
            }
        }

        let remote_seed = if !restored && dst_existed {
            Some(self.contiguous_covered_txid(cell, epoch).await?)
        } else {
            None
        };

        // Open the managed Db (creates a fresh WAL db when nothing was restored)
        // and pair it with this epoch's client. Registration is immediate: the
        // cell can be proved durable on its very first write. The just-opened
        // db's position is the replica's candidate seed -- 0 for a fresh cell
        // and the restored max for a proved image. An uncertified reused image
        // is clamped to its remote contiguous prefix above. The first sync can
        // therefore skip the `calc_pos` listing that otherwise storms a
        // rate-limiting store without skipping a staged local row. On the rare
        // decode error, proved images fall back to that listing and uncertified
        // images fail closed because their local bound is unknown.
        let db_open_started_mono_ms = asyncrt::mono_ms();
        let dst_ = dst.clone();
        let ltx_host = self.ltx_host.clone();
        let vfs_name = paged_vfs_name.clone();
        let truncate_pages = self.truncate_pages_for_cell(cell);
        // Capture must finish opening before the application's SQLite connection
        // or schema setup runs. An earlier write can hide a torn WAL header and
        // let capture resume from a stale LTX cursor after a crash.
        let (db, mut seed, marker) = asyncrt::blocking(move || {
            let open_db = |ltx_host: LtxHost| match vfs_name.as_deref() {
                Some(vfs_name) => Db::open_with_host_and_vfs(&dst_, ltx_host, vfs_name),
                None => Db::open_with_host(&dst_, ltx_host),
            };
            let mut db = open_db(ltx_host)?;
            // The close that kept this database was proven clean: the log was
            // checkpointed away, so the first capture may find it shorter
            // than the captured position and restart from a snapshot.
            if resume_local {
                db.allow_snapshot_after_clean_close();
            }
            if let Some(pages) = truncate_pages {
                db.truncate_page_n = pages;
            }
            let marker = match continuation {
                Some((txid, commit)) => Some((txid, db.seed_continuation(txid, commit)?)),
                None => None,
            };
            let seed = db.pos().ok();
            anyhow::Ok((db, seed, marker))
        })
        .await?
        .map_err(|error| anyhow!("open managed db {}: {error}", dst.display()))?;
        let client = SharedObjectStoreClient(Arc::new(self.client_for(cell, epoch)));
        if let Some((txid, bytes)) = marker {
            client
                .write_ltx_file(0, txid, txid, &bytes)
                .await
                .map_err(|error| anyhow!("upload the epoch marker for {cell} e{epoch}: {error}"))?;
            self.note_covered(cell, epoch, txid.0);
        }
        if let Some(covered) = remote_seed {
            let local = seed.ok_or_else(|| {
                anyhow!("cannot prove local replica position for {cell} epoch {epoch}")
            })?;
            if local.txid.0 > covered {
                seed = Some(Pos::new(TXID(covered), 0));
            }
        }
        let db_open_us = asyncrt::mono_ms()
            .saturating_sub(db_open_started_mono_ms)
            .saturating_mul(1_000);
        if let Some(timing) = &remote_restore {
            info!(
                event = "restore_plan",
                cell,
                epoch = timing.from,
                to = epoch,
                objects = timing.objects,
                bytes = timing.bytes,
                levels = %timing.levels,
                total_us = asyncrt::mono_ms()
                    .saturating_sub(timing.started_mono_ms)
                    .saturating_mul(1_000),
                source_lookup_us = timing.source_lookup_us,
                plan_us = timing.plan_us,
                map_us = timing.map_us,
                download_us = timing.download_us,
                apply_us = timing.apply_us,
                paged = timing.paged,
                db_open_us,
                "computed restore plan"
            );
        }
        let mut replica = Replica::new(db, client.clone());
        if let Some(pos) = seed {
            replica.seed_pos(pos);
        }
        let hydration = paged_vfs_name
            .as_ref()
            .filter(|_| self.hydrate_bytes_per_s > 0)
            .map(|_| {
                Arc::new(CellHydration {
                    cancelled: AtomicBool::new(false),
                    complete: AtomicBool::new(false),
                })
            });
        // A reopened epoch holds a snapshot at some position, and under a
        // fleet proof the rows at or below it are in no per-cell L0 file, so
        // its compaction continues from the next transaction. The eviction
        // recorded the position beside the database. One that cannot be read,
        // or that lies above the database, is not guessed: the handle does
        // not compact.
        let position = seed.map_or(0, |pos| pos.txid.0);
        let resume_cut = match resume.as_ref().map(|plan| plan.cut) {
            None => Some(0),
            Some(ResumeCut::At(cut)) if cut <= position => Some(cut),
            Some(_) => {
                warn!(
                    cell,
                    epoch, "the snapshot position of a reopened epoch is unknown; no compaction"
                );
                None
            }
        };
        let compaction_queue = self.compaction_queue.as_ref().zip(resume_cut);
        let handle = Arc::new(Cell {
            snapshot_declined: AtomicBool::new(false),
            snapshot_over_budget: AtomicBool::new(false),
            paged_vfs: paged_vfs_name.clone(),
            hydration: hydration.clone(),
            replica: Mutex::new(Some(replica)),
            client: client.clone(),
            req_seq: AtomicU64::new(0),
            synced_seq: AtomicU64::new(0),
            shipped_seq: AtomicU64::new(0),
            submitted_seq: AtomicU64::new(0),
            // Frames at or below the seed came from the bucket (or a proven
            // snapshot); the followers only ever need what follows.
            shipped_txid: Arc::new(AtomicU64::new(seed.map_or(0, |pos| pos.txid.0))),
            submitted_txid: AtomicU64::new(seed.map_or(0, |pos| pos.txid.0)),
            last_sync_ms: AtomicU64::new(asyncrt::wall_ms().max(0) as u64),
            continuity_broken: AtomicBool::new(false),
            identity: (cell.to_string(), epoch),
            continuing_only: AtomicBool::new(false),
            capture_seq: AtomicU64::new(0),
            capture_started_ms: AtomicU64::new(0),
            node_proof_ms: self.node_proof_ms.clone(),
            durable_txid: Arc::new(AtomicU64::new(seed.map_or(0, |pos| pos.txid.0))),
            // The restore read the per-cell prefix, so the seed IS the
            // per-cell coverage at open.
            percell_txid: AtomicU64::new(seed.map_or(0, |pos| pos.txid.0)),
            last_percell_file: Mutex::new(None),
            gate_confirm: Mutex::new(None),
            epoch_uploads: Mutex::new(Vec::new()),
            epoch_upload_count: AtomicU64::new(0),
            // This epoch's chain is restorable from this handle's journal
            // alone iff no older history feeds it: no remote restore or paged
            // continuation (the seed would carry an older epoch's chain), no
            // same-epoch resume, and no uncertified leftover rows. A reused
            // eviction image qualifies: its generation starts at TXID 1.
            chain_from_txid1_journaled: remote_restore.is_none()
                && !resume_local
                && remote_seed.is_none(),
            journal_uploads: self.trim_on() && !crate::engine_api::is_facet_cell(cell),
            trim_late: Mutex::new(None),
            handoff_ticket: AtomicU64::new(0),
            syncing: AtomicBool::new(false),
            ready: Notify::new(),
            compaction: compaction_queue.map(|(queue, resume_cut)| {
                let fetcher = Arc::new(SinkFetcher {
                    registration: self.registration.clone(),
                    cell: cell.to_string(),
                    epoch,
                    rows: tokio::sync::Mutex::new(None),
                });
                CellCompaction {
                    cell: cell.to_string(),
                    epoch,
                    // The overlay lets compaction read bundle-resident frames
                    // beside the per-cell objects; its output stays pure
                    // per-cell L1s, which is the continuous drain.
                    client: celld_ltx::BundleOverlayClient::new(
                        client.clone(),
                        Some(fetcher.clone()),
                    ),
                    fetcher,
                    local_path: Db::meta_path_for_path(&dst),
                    host: self.ltx_host.clone(),
                    queue: queue.clone(),
                    base_txid: continuation.map_or(resume_cut + 1, |(txid, _)| txid.0),
                    min_txids: self.compaction_min_txids,
                    min_bytes: self.compaction_min_bytes,
                    pending_bytes: AtomicU64::new(0),
                    compacted_txid: AtomicU64::new(resume_cut),
                    retry_after_ms: AtomicU64::new(0),
                    failures: AtomicU64::new(0),
                    queued: AtomicBool::new(false),
                    cancelled: AtomicBool::new(false),
                    handoff_paused: AtomicBool::new(false),
                    cancel: Notify::new(),
                    run: tokio::sync::Mutex::new(()),
                }
            }),
        });
        // Shutdown publishes stop before it takes the close gate and this map.
        // An activation that linearizes first is in shutdown's snapshot; one
        // that linearizes later closes its just-opened database and cannot
        // recreate a post-owner persistence resource. A failed release also
        // keeps its key in the stopped map, so the same gate prevents a second
        // managed handle from installing on the path before owner cleanup.
        // Keep the on-disk image: a `resume_local` activation owns the clean-reload
        // baseline, and a restored activation can own LTX metadata that this
        // losing path cannot safely classify for deletion.
        let (admitted, close_incomplete) = {
            let _close_gate = self.replica_close_gate.lock().unwrap();
            let mut cells = self.cells.lock().unwrap();
            let close_incomplete = self
                .stopped_cells
                .lock()
                .unwrap()
                .contains_key(&(cell.to_string(), epoch));
            if self.stop.is_stopped() || close_incomplete {
                (false, close_incomplete)
            } else {
                // A stream that comes back at an epoch (a facet whose open lost
                // to a stop that was then abandoned) leaves its old ending
                // behind, which would answer for the handle that is here now.
                self.endings
                    .lock()
                    .unwrap()
                    .remove(&(cell.to_string(), epoch));
                cells.insert((cell.to_string(), epoch), handle.clone());
                registration.keep();
                if let Some(resume) = &mut resume {
                    resume.keep();
                }
                (true, false)
            }
        };
        if !admitted {
            close_replica(&handle).map_err(|error| {
                anyhow!("close stopped activation for {cell} epoch {epoch}: {error}")
            })?;
            if close_incomplete {
                anyhow::bail!("managed replica close is incomplete for {cell} epoch {epoch}");
            }
            anyhow::bail!("LTX replication stopped before activation installed");
        }
        if let Some(pos) = seed {
            maybe_queue_compaction(&handle, pos.txid.0);
        }
        if let (Some(name), Some(hydration)) = (&paged_vfs_name, hydration) {
            self.spawn_hydration(cell, epoch, name.clone(), dst.clone(), hydration);
        }

        Ok(ActivationResult {
            path: dst,
            restored,
            vfs: paged_vfs_name,
        })
    }

    /// The paged VFS name of a resident activation, when its restore paged.
    /// The runtime opens the actor's connection through it; a plain open of a
    /// paged cell's sparse database file reads holes as data.
    /// Fills a paged cell's file in the background, a run per step at
    /// `CELLD_LTX_HYDRATE_MBPS`, one cell at a time per node, until the cut
    /// is complete or the cell closes. Steps fault through the VFS's own
    /// read path, so hydration is foreground faulting at a pace.
    fn spawn_hydration(
        &self,
        cell: &str,
        epoch: u64,
        name: String,
        path: PathBuf,
        hydration: Arc<CellHydration>,
    ) {
        let cell = cell.to_string();
        let permits = self.hydrations.clone();
        let step_ms =
            (u64::from(HYDRATE_STEP_PAGES) * 4096 * 1_000 / self.hydrate_bytes_per_s).max(1);
        self.tasks.spawn_owned("ltx-hydration", async move {
            let Ok(_permit) = permits.acquire().await else {
                return;
            };
            let started_mono_ms = asyncrt::mono_ms();
            let mut hydrator = match asyncrt::blocking({
                let name = name.clone();
                move || celld_ltx::paged_vfs::Hydrator::open(&name, &path)
            })
            .await
            {
                Ok(Ok(hydrator)) => hydrator,
                Ok(Err(error)) => {
                    warn!(cell, epoch, %error, "paged hydration could not open the cell");
                    return;
                }
                Err(_) => return,
            };
            let mut steps = 0u64;
            loop {
                if hydration.cancelled.load(Ordering::SeqCst) {
                    return;
                }
                let step = asyncrt::blocking(move || {
                    let progress = hydrator.step(HYDRATE_STEP_PAGES);
                    (hydrator, progress)
                })
                .await;
                let progress = match step {
                    Ok((hydrator_, Ok(progress))) => {
                        hydrator = hydrator_;
                        progress
                    }
                    Ok((_, Err(error))) => {
                        warn!(cell, epoch, %error, "paged hydration stopped");
                        return;
                    }
                    Err(_) => return,
                };
                steps += 1;
                if progress.complete() {
                    hydration.complete.store(true, Ordering::SeqCst);
                    info!(
                        event = "paged_hydrated",
                        cell,
                        epoch,
                        pages = progress.total,
                        faults = progress.faults,
                        steps,
                        elapsed_ms = asyncrt::mono_ms().saturating_sub(started_mono_ms),
                        "paged cell holds its whole cut"
                    );
                    return;
                }
                asyncrt::sleep(Duration::from_millis(step_ms)).await;
            }
        });
    }

    /// The fleet's answer to "can every live node read a paged epoch". The
    /// fleet sampler sets it from the leases; returns the prior value so the
    /// caller logs a transition once.
    pub fn set_paged_fleet(&self, ready: bool) -> bool {
        self.paged_fleet.swap(ready, Ordering::Relaxed)
    }

    /// Whether this node would page a large takeover now.
    pub fn paged_fleet(&self) -> bool {
        self.paged_fleet.load(Ordering::Relaxed)
    }

    /// The VFS the actor's connection must open through, for a resident
    /// activation: `Some` when it paged, `None` when its file is whole. An
    /// activation that is no longer resident is an error, not `None`: a
    /// plain open of an absent or sparse file would create or read the
    /// wrong database.
    pub fn activation_vfs(&self, cell: &str, epoch: u64) -> anyhow::Result<Option<String>> {
        let cells = self.cells.lock().unwrap();
        let handle = cells
            .get(&(cell.to_string(), epoch))
            .ok_or_else(|| anyhow!("{cell} epoch {epoch} is not resident"))?;
        Ok(handle.paged_vfs.clone())
    }

    pub fn paged_vfs_name(&self, cell: &str, epoch: u64) -> Option<String> {
        self.cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .and_then(|handle| handle.paged_vfs.clone())
    }

    // Reopening a frozen image must use the same execution-domain host as
    // activation. A direct test host would bypass clock and filesystem adapters.

    /// The output gate's primitive: take a durability ticket and return once a
    /// background sync that captured this write has completed, coalescing
    /// concurrent writes to one cell into a single upload. The write committed
    /// before this call, so any sync starting after our ticket captures it —
    /// we wait for `synced_seq >= my ticket`, not for a position, sidestepping
    /// the total_changes↔LTX-txid mismatch that a position compare would hit.
    /// Returns `position` (which the completed sync provably covered) for the
    /// core's coverage check.
    pub async fn await_durable(
        &self,
        cell: &str,
        epoch: u64,
        position: u64,
    ) -> anyhow::Result<(u64, celld_logic::ProofSource)> {
        let Some(handle) = self
            .cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned()
        else {
            anyhow::bail!("ltx cell not resident: {cell} epoch {epoch}");
        };
        let ticket = handle.req_seq.fetch_add(1, Ordering::SeqCst) + 1;
        self.dirty.notify_one();
        self.dirty_ship.notify_one();
        let source = self
            .wait_for_durability_ticket(&handle, cell, epoch, ticket)
            .await?;
        Ok((position, source))
    }

    /// Prove that every write before handoff nomination reached either the
    /// bucket or the live durability ensemble. The fleet proof is sufficient
    /// to close the runtime because ownership still names this donor. The
    /// eviction barrier publishes the closed database before ownership can
    /// move, so a process loss between these phases still enters ordinary
    /// dead-node recovery.
    pub async fn handoff_wait(
        &self,
        cell: &str,
        epoch: u64,
    ) -> anyhow::Result<celld_logic::ProofSource> {
        let Some(handle) = self
            .cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned()
        else {
            anyhow::bail!("ltx cell not resident: {cell} epoch {epoch}");
        };
        // Publish a lower bound before taking the ticket, so a capture that
        // reads the new `req_seq` also sees a pending handoff, then raise it
        // to the ticket itself.
        handle
            .handoff_ticket
            .fetch_max(handle.req_seq.load(Ordering::SeqCst) + 1, Ordering::SeqCst);
        let ticket = handle.req_seq.fetch_add(1, Ordering::SeqCst) + 1;
        handle.handoff_ticket.fetch_max(ticket, Ordering::SeqCst);
        self.dirty.notify_one();
        self.dirty_ship.notify_one();
        self.wait_for_durability_ticket(&handle, cell, epoch, ticket)
            .await
    }

    /// The eviction gate: prove the cell is safe to give up, while the node
    /// can still change its mind.
    ///
    /// This runs in `Phase::EnsuringDurability`. The cell still serves there,
    /// and a request that arrives cancels the eviction and puts the cell back
    /// into service at its own epoch. `stop_cell` then takes close exclusion,
    /// drops the runtime, and only afterwards calls `evict`, which publishes
    /// the handoff snapshot and asks the bucket to confirm it. A request that
    /// arrives during that second half finds `Phase::Cleaning` and waits for a
    /// whole reactivation at a new epoch, so every second the eviction spends
    /// after the close is a second in which an idle sweep can still evict a
    /// cell that traffic made live again. A revocable eviction therefore does
    /// the remote work it can do here, where the answer can still be acted on.
    ///
    /// `handoff_wait` reports which mechanism proved the cell durable, and
    /// that names the successor's restore source. A bucket proof means the
    /// per-cell tiering is the acknowledgement path, so the objects under
    /// `cells/<cell>/ltx/e<epoch>` are already there. Ask the bucket whether
    /// they survived: an upload this process completed does not prove that
    /// they did. A fleet proof means the paced shipper is active, and
    /// `bundle_loop` then leaves the per-cell prefix untouched by design, so
    /// that prefix is legitimately empty and an unconditional question here
    /// would refuse every fleet-posture eviction.
    ///
    /// The fleet proof therefore keeps the window this closes for the bucket
    /// proof. Moving the handoff snapshot forward would not close it: the
    /// snapshot is a full image at one txid, `evict` publishes it as the
    /// successor's restore artifact, and a cell that keeps serving can commit
    /// past it, with those rows in node bundles and not under the per-cell
    /// prefix. A restore reads the highest snapshot of an epoch and the
    /// per-cell files above it, so it would stop short of them until a
    /// recovery gathers the bundles, which every takeover and restart does
    /// first. That is a second mechanism, so the snapshot is published only
    /// when the stop is past revoking. The cost of the remaining window is
    /// revocability and not durability, because `evict` still refuses to give
    /// up state the bucket cannot restore, and its confirm names the position
    /// it closed, not merely an object of the epoch.
    /// Closing it needs the core to accept a request during `Phase::Cleaning`,
    /// which is an open decision (#818). Do not read the scoping as a claim
    /// that the fleet path needs no gate.
    ///
    /// A drain passes `revocable: false`. It has nowhere to put a cell back,
    /// so the answer could change nothing, and a drain that spent one bucket
    /// LIST per resident cell would pay for it out of its shutdown budget.
    ///
    /// The gate keeps the position the bucket confirmed, so that a snapshot-free
    /// `evict` of the same root cell does not ask for the same object again. A
    /// facet stream keeps nothing: its eviction confirms for itself.
    pub async fn handoff_gate(
        &self,
        cell: &str,
        epoch: u64,
        revocable: bool,
    ) -> anyhow::Result<()> {
        // An answer an earlier gate left says nothing about this one, and a
        // gate that is cancelled or fails must leave none behind.
        if let Some(handle) = self.resident_handle(cell, epoch) {
            handle.gate_confirm.lock().unwrap().take();
        }
        let proof = self.handoff_wait(cell, epoch).await?;
        if revocable && matches!(proof, celld_logic::ProofSource::Bucket) {
            // The per-cell watermark, not `durable_txid`: a bundle flush
            // credits that one without writing anything under this prefix.
            let handle = self
                .resident_handle(cell, epoch)
                .ok_or_else(|| anyhow!("ltx cell not resident: {cell} epoch {epoch}"))?;
            let position = self.confirm_closed(cell, epoch, &handle).await?;
            if !crate::engine_api::is_facet_cell(cell) {
                *handle.gate_confirm.lock().unwrap() = Some(GateConfirm {
                    epoch,
                    position,
                    confirmed_ms: asyncrt::mono_ms(),
                });
            }
        }
        Ok(())
    }

    fn resident_handle(&self, cell: &str, epoch: u64) -> Option<CellHandle> {
        self.cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned()
    }

    /// Whether the gate's answer still stands for the confirm `evict` is about
    /// to send: the same epoch, the same position, inside its lifetime, and a
    /// closed database that holds nothing past that position. Anything else
    /// asks the bucket.
    async fn gate_answer_stands(
        handle: &CellHandle,
        epoch: u64,
        answer: Option<GateConfirm>,
    ) -> bool {
        let Some(answer) = answer else {
            return false;
        };
        answer.epoch == epoch
            && asyncrt::mono_ms().saturating_sub(answer.confirmed_ms) < GATE_CONFIRM_TTL_MS
            && answer.position == percell_coverage(handle)
            && Self::local_chain_complete(handle).await
    }

    async fn wait_for_durability_ticket(
        &self,
        handle: &CellHandle,
        cell: &str,
        epoch: u64,
        ticket: u64,
    ) -> anyhow::Result<celld_logic::ProofSource> {
        let wait = ProofWait {
            started_ms: asyncrt::mono_ms(),
            ticket,
            budget_ms: self.durability_timeout_ms,
        };
        let started = wait.started_ms;
        loop {
            // Register the waiter before checking, so a sync that completes
            // between the check and the await is not missed. Either proof
            // releases the gate: the bucket upload, or every ensemble
            // member's fsync — whichever lands first.
            let ready = handle.ready.notified();
            // A capture refused because the log no longer continues the
            // captured position fails every proof at once: no later capture
            // will find otherwise.
            if handle.continuity_broken.load(Ordering::SeqCst) {
                anyhow::bail!(
                    "the log of {cell} epoch {epoch} does not continue the captured position"
                );
            }
            // Prefer the fleet proof when both hold: it is the arbitrated
            // one, and it spares the caller an ownership read.
            let shipped = handle.shipped_seq.load(Ordering::SeqCst) >= ticket;
            if handle.synced_seq.load(Ordering::SeqCst) >= ticket || shipped {
                let source = if shipped {
                    celld_logic::ProofSource::Fleet
                } else {
                    celld_logic::ProofSource::Bucket
                };
                tracing::debug!(
                    target: "timing",
                    event = "durable_wait",
                    cell,
                    wait_us = asyncrt::mono_ms().saturating_sub(started).saturating_mul(1_000),
                    proof = if shipped { "fleet" } else { "bucket" },
                    "durability proof reached"
                );
                return Ok(source);
            }
            // The deadline moves: a proof landing anywhere on the node while
            // this write is queued, or this cell's capture beginning, each
            // push it out (`celld_logic::durability`). So a timer firing is
            // a cue to recompute, and only a deadline that is still in the
            // past fails the proof.
            let deadline = proof_deadline(
                &wait,
                &ProofProgress {
                    node_proof_ms: handle.node_proof_ms.load(Ordering::SeqCst),
                    capture_seq: handle.capture_seq.load(Ordering::SeqCst),
                    capture_started_ms: handle.capture_started_ms.load(Ordering::SeqCst),
                },
            );
            if asyncrt::mono_ms() >= deadline {
                anyhow::bail!("ltx durability timed out for {cell} epoch {epoch}");
            }
            let _ = asyncrt::timeout_at(deadline, ready).await;
        }
    }

    /// A direct, synchronous durability pass for the rare eviction
    /// gates (not the hot write path). Also advances the cell's durable position
    /// so any output-gate waiters ride it.
    pub async fn sync_wait(&self, cell: &str, epoch: u64, timeout: Duration) -> SyncWait {
        self.sync_wait_mode(cell, epoch, timeout, Capture::Ordinary)
            .await
    }

    async fn sync_wait_mode(
        &self,
        cell: &str,
        epoch: u64,
        timeout: Duration,
        capture: Capture,
    ) -> SyncWait {
        let Some(handle) = self
            .cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned()
        else {
            return SyncWait::Unsupported;
        };
        match asyncrt::timeout(timeout, sync_cell(handle.clone(), capture)).await {
            Ok(Some(true)) => SyncWait::Durable,
            Ok(Some(false)) | Err(_) => SyncWait::Failed,
            Ok(None) => SyncWait::Unsupported,
        }
    }

    /// Close this cell after a final durability pass and install its database
    /// as the previous-epoch cache entry which the next activation consumes.
    ///
    /// A remote restore creates a live database at the successor epoch. Closing
    /// that database in place makes the next epoch ignore it because only a
    /// `.evicted` file is a certified reactivation base. The activation then
    /// downloads the same older snapshot again (#479). Use [`Self::close_in_place`]
    /// only when the caller cannot authorize a final durability pass.
    pub async fn release(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        self.final_durability_barrier(cell, epoch).await?;

        // Cleanup does not transfer ownership, so it does not need the L9
        // handoff snapshot that eviction publishes. The durable L0 chain and
        // this certified local base cover both a later node and this node's
        // successor activation.
        self.remove_local(cell, epoch, Retained::Base, Ending::Proven);
        Ok(())
    }

    /// From now on every capture of this cell, the workers' of the node loops
    /// too, may only extend the captured position. The stop of a failed start
    /// says so for the cell and its facets before the first proof begins, so
    /// that no capture between the failed start and the removal of a handle
    /// restarts from a snapshot of a damaged log.
    pub(crate) fn capture_continuing_only(&self, cell: &str, epoch: u64) {
        if let Some(handle) = self.cells.lock().unwrap().get(&(cell.to_string(), epoch)) {
            handle.continuing_only.store(true, Ordering::SeqCst);
        }
    }

    /// Close this cell after a runtime start failed, and keep nothing of it.
    ///
    /// After a restore or a resume (`prove` false) the application never ran at
    /// this epoch. The file is a copy of what the bucket holds, an eviction or a
    /// clean reload having proved it, and it may be the reason the start
    /// failed. Nothing is captured from it, so it can never be uploaded, and it
    /// is removed so that no later activation takes it for a base.
    ///
    /// After a generation swap (`prove` true) the application ran at this
    /// epoch and its last writes may be unproven, so the final position is
    /// proven first, and the failure of that proof is returned for the caller
    /// to retry within its deadline. The files are removed in both cases: a file
    /// that just failed to open must not become the next epoch's base, and a
    /// kept copy outside the resident set makes a clean reload give up.
    pub(crate) async fn stop_after_failed_start(
        &self,
        cell: &str,
        epoch: u64,
        prove: bool,
    ) -> anyhow::Result<()> {
        self.capture_continuing_only(cell, epoch);
        if prove {
            // A log that no longer matches the last captured file would make
            // the capture restart from a snapshot of what SQLite reads of it,
            // and that snapshot would replace acknowledged rows. The proof
            // fails instead, and the caller keeps what it holds.
            if let Err(error) = self
                .final_durability_barrier_mode(cell, epoch, Capture::ContinuingOnly)
                .await
            {
                let broken = self
                    .cells
                    .lock()
                    .unwrap()
                    .get(&(cell.to_string(), epoch))
                    .is_some_and(|handle| handle.continuity_broken.load(Ordering::SeqCst));
                return Err(if broken {
                    anyhow::Error::new(crate::replication::ProofRefused {
                        cell: cell.to_string(),
                        epoch,
                    })
                } else {
                    error
                });
            }
        }
        self.remove_local(
            cell,
            epoch,
            Retained::Nothing,
            if prove {
                Ending::Proven
            } else {
                Ending::Discarded
            },
        );
        Ok(())
    }

    /// Close this cell's managed database, leaving every file in place.
    ///
    /// Background work can retain the handle after registry removal. The method
    /// installs the close in the durability owner's task group before it waits
    /// for completion. Therefore, a cancelled caller cannot detach the close,
    /// and local shutdown joins the same operation instead of closing twice.
    /// If the blocking task fails before it takes the replica, the method
    /// returns an error and retains the handle. A later call retries the close,
    /// and the final owner shutdown also closes a retained handle.
    ///
    /// No durability pass here, deliberately. This runs on the stops that are
    /// not an orderly handoff, and a fenced node has lost the authority that
    /// would make writing more of this cell's history safe. `evict` below
    /// still syncs, and still refuses to drop a handle whose final pass
    /// failed, because that is the path where the node keeps the cell and is
    /// giving it up on purpose. The caller must require a successful result
    /// before it reuses the local path for another activation. Use
    /// [`Self::release`] when the caller can authorize a final durability pass.
    pub async fn close_in_place(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        let key = (cell.to_string(), epoch);
        let (completed, admitted) = {
            // Keep the gate through active-to-stopped transfer and task
            // admission. Shutdown closes admission and snapshots both maps
            // under this same gate, so it cannot miss an in-flight release.
            let _close_gate = self.replica_close_gate.lock().unwrap();
            let handle = match self.remove_active_and_record_tail(cell, epoch) {
                Some(handle) => handle,
                None => {
                    let stopped = self.stopped_cells.lock().unwrap().get(&key).cloned();
                    let Some(handle) = stopped else {
                        return Ok(());
                    };
                    if !self.failed_release_closes.lock().unwrap().remove(&key) {
                        return Err(anyhow!(
                            "managed replica close is incomplete for {cell} epoch {epoch}; wait for it or finish local shutdown"
                        ));
                    }
                    handle
                }
            };
            self.note_undrained_tail(cell, epoch, &handle);
            self.stopped_cells
                .lock()
                .unwrap()
                .insert(key.clone(), handle.clone());
            if self.replica_close_stop.is_stopped() {
                self.failed_release_closes.lock().unwrap().insert(key);
                return Err(anyhow!(
                    "managed replica close was deferred to local shutdown for {cell} epoch {epoch}"
                ));
            }
            let stopped_cells = self.stopped_cells.clone();
            let failed_release_closes = self.failed_release_closes.clone();
            let close_key = key.clone();
            let close_cell = cell.to_string();
            let close_handle = handle.clone();
            let (completed_tx, completed_rx) = tokio::sync::oneshot::channel();
            let admitted = self.replica_close_tasks.spawn_owned(
                "ltx_replica_close",
                async move {
                    let task_handle = close_handle.clone();
                    let close_result = asyncrt::blocking(move || {
                        close_replica(&task_handle)
                    })
                    .await;
                    let (close_result, retry_during_shutdown) = match close_result {
                        Ok(result) => (result, false),
                        Err(error) => (
                            Err(anyhow!("managed replica close task failed: {error}")),
                            true,
                        ),
                    };
                    if retry_during_shutdown {
                        failed_release_closes
                            .lock()
                            .unwrap()
                            .insert(close_key.clone());
                    } else {
                        let mut stopped = stopped_cells.lock().unwrap();
                        if stopped
                            .get(&close_key)
                            .is_some_and(|current| Arc::ptr_eq(current, &close_handle))
                        {
                            stopped.remove(&close_key);
                        }
                    }
                    if let Err(error) = close_result {
                        if retry_during_shutdown {
                            // The blocking lane failed before it proved that
                            // it took the replica. Keep the stopped entry so a
                            // later release or final shutdown retries it.
                            warn!(cell = close_cell, epoch, %error, "managed replica close task failed during removal");
                            let _ = completed_tx.send(Err(error.to_string()));
                        } else {
                            // close_replica took and dropped the database even
                            // when read-lock release failed, so this path needs
                            // no second close attempt.
                            warn!(cell = close_cell, epoch, %error, "close managed replica failed during removal");
                            let _ = completed_tx.send(Ok(()));
                        }
                    } else {
                        let _ = completed_tx.send(Ok(()));
                    }
                },
            );
            (completed_rx, admitted)
        };
        if admitted {
            completed
                .await
                .map_err(|_| anyhow!("managed replica close task ended without completion"))?
                .map_err(anyhow::Error::msg)
        } else {
            // Shutdown already owns the stopped entry and closes it from its
            // final snapshot. No new runtime can activate after this point.
            self.failed_release_closes.lock().unwrap().insert(key);
            Err(anyhow!(
                "managed replica close was deferred to local shutdown for {cell} epoch {epoch}"
            ))
        }
    }

    /// Take the cell, or give it back.
    ///
    /// `abandon` carries the core's answer to "a request arrived for this
    /// cell". Reading it is the whole revocable half of an eviction stop, and
    /// where it can be read is fixed by what is already visible to a
    /// successor:
    ///
    /// - Before `prepare_handoff_snapshot`, nothing remote has happened and
    ///   the isolate turn this pass waited for can be the slow part on a
    ///   loaded node. Abandoning here costs nothing.
    /// - Before `publish_handoff_snapshot`, the snapshot exists only in this
    ///   process. Abandoning here throws away one local capture.
    /// - After that PUT there is no way back, and nothing about the snapshot
    ///   needs one. The snapshot is a full image at one txid, and
    ///   `restore_plan` takes the highest snapshot at or below its target and
    ///   extends it only with the per-cell files above it. A cell that goes on
    ///   past that txid, resumed at its own epoch, commits rows that a fleet
    ///   proof sends to node bundles and not to the per-cell prefix, so the
    ///   image alone stops short of an acknowledged write. Three rules keep
    ///   that image from being read as complete:
    ///   - The confirm names a transaction. `epoch_covers` asks for an object
    ///     that holds the position this pass closed, so a later eviction of
    ///     the same epoch passes only on its own snapshot and never on the
    ///     previous one.
    ///   - A restore reads the highest snapshot an epoch holds and the files
    ///     above it, so the newer image wins.
    ///   - A restore that follows a crash gathers the node-log bundles before
    ///     it lists anything, as every takeover, restart and release
    ///     already does.
    ///
    ///   The PUT and the visibility LIST stay unrevocable regardless: the
    ///   runtime and its database are already closed by then, and undoing
    ///   that costs more than the wake that raced the eviction.
    ///
    /// A pass that skips the snapshot confirms its L0 chain with one HEAD, or
    /// with none when the gate's answer still stands (`gate_answer_stands`).
    ///
    /// A request that arrives during those two round trips therefore waits
    /// for the cell to start again, at its own epoch when the stop kept the
    /// database and at a new epoch otherwise.
    ///
    /// `retained` says what stays on this node: [`Retained::Resumable`] keeps
    /// the database and its LTX metadata for a wake at this same epoch, which
    /// `activate` reopens.
    pub async fn evict(
        &self,
        cell: &str,
        epoch: u64,
        retained: Retained,
        abandon: Option<&crate::replication::EvictionAbandon>,
    ) -> anyhow::Result<EvictionRestoreArtifact> {
        // The runtime is closed before this pass, so the snapshot is the
        // definitive durability barrier. The paced shipper normally stores a
        // hot tail in node bundles. Re-reading every local L0 row to duplicate
        // that tail under the cell prefix made shutdown cost grow with the
        // cell's lifetime. One full snapshot has constant object count and
        // gives the successor the same closed database.
        let barrier_started_mono_ms = asyncrt::mono_ms();
        let handle = self
            .cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned()
            .ok_or_else(|| anyhow!("ltx cell not resident: {cell} epoch {epoch}"))?;
        // Taken here, so an eviction that fails and is retried asks again.
        let gate_answer = handle.gate_confirm.lock().unwrap().take();
        let abandoned = || {
            anyhow::Error::new(crate::replication::EvictionAbandoned {
                cell: cell.to_string(),
                epoch,
            })
        };
        if abandon.is_some_and(EvictionAbandon::requested) {
            return Err(abandoned());
        }
        // Lazy handoff (decided inside, once compaction is paused, so no
        // round in flight can add an object after the count is read): a cell
        // whose restorable chain was born in this epoch, is fully per-cell
        // covered, and is short needs no handoff snapshot. The L0 chain below
        // is already the complete restore source, and the snapshot PUT would
        // rewrite the whole database at every eviction. The skip declines
        // exactly like the over-budget path (compaction pause held, no trim,
        // L0-chain fallback with its own proof), so refusal behaviour is
        // unchanged.
        let (snapshot, compaction_pause, skip_snapshot) = self
            .prepare_handoff_snapshot(&handle)
            .await
            .map_err(|error| refusal_or(&handle, error))?;
        if skip_snapshot {
            info!(
                event = "eviction_snapshot_skipped",
                cell,
                epoch,
                objects = handle.epoch_upload_count.load(Ordering::SeqCst),
                "this epoch's L0 chain is the complete handoff; skipping the snapshot PUT"
            );
        }
        if abandon.is_some_and(EvictionAbandon::requested) {
            return Err(abandoned());
        }
        let deadline = barrier_started_mono_ms.saturating_add(self.durability_timeout_ms);
        let mut artifact = None;
        let mut snapshot_end = None;
        if let Some(snapshot) = snapshot {
            let published = asyncrt::timeout_at(
                deadline,
                self.publish_handoff_snapshot(cell, epoch, &snapshot),
            )
            .await;
            // The snapshot itself must be visible: a handoff that took it has
            // told the successor to restore that image, and the transaction
            // alone would pass on an L0 object that holds it. One HEAD of the
            // key just written decides; only a HEAD that cannot decide falls
            // back to listing the level.
            let visible = if matches!(published, Ok(Ok(()))) {
                let client = self.client_for(cell, epoch);
                match client.has_full_snapshot(snapshot.max_txid).await {
                    Ok(visible) => visible,
                    Err(_) => client.full_snapshots().await.is_ok_and(|files| {
                        files.iter().any(|file| file.max_txid >= snapshot.max_txid)
                    }),
                }
            } else {
                false
            };
            if visible {
                // The snapshot is a per-cell object through its txid, so it
                // covers every fleet-acked row of this closed database. No
                // later sync or bundle flush credits a removed handle, so
                // without this credit the ship ledger's batch for these rows
                // never counts as covered and followers keep it, and every
                // later batch, until the next epoch. Removal below also
                // records a false undrained tail without the per-cell credit.
                // A failed snapshot does not credit: the L0 fallback reads
                // `durable_txid` to choose which rows to upload.
                credit_percell_upload(&handle, snapshot.max_txid.0);
                artifact = Some(EvictionRestoreArtifact::Snapshot);
                snapshot_end = Some(snapshot.max_txid.0);
            } else {
                handle.snapshot_declined.store(true, Ordering::Relaxed);
                warn!(
                    event = "eviction_snapshot_fallback",
                    cell,
                    epoch,
                    "the authoritative snapshot failed, so the handoff requires its L0 chain"
                );
            }
        }
        let artifact = match artifact {
            Some(artifact) => artifact,
            None => {
                // This pass captures nothing for a database that holds nothing
                // the prefix lacks, and the file it keeps is the base of the
                // next epoch: the log it folds in must still read as what was
                // captured from it.
                self.check_log(cell, epoch).await?;
                // A skip declined the snapshot only for a database that holds
                // nothing the per-cell prefix lacks (`local_chain_complete`),
                // so its final pass proves the L0 chain with no capture: the
                // ordinary sync would mint a content-free txid (the due
                // time-based checkpoint's sealing write, or
                // `ensure_wal_exists` after the close) and upload it as its
                // own L0 just to prove commits the prefix already covers.
                // Every other fallback still syncs first.
                if !skip_snapshot {
                    let remaining_ms = deadline.saturating_sub(asyncrt::mono_ms());
                    if remaining_ms == 0
                        || !matches!(
                            self.sync_wait(cell, epoch, Duration::from_millis(remaining_ms))
                                .await,
                            SyncWait::Durable
                        )
                    {
                        return Err(refusal_or(
                            &handle,
                            anyhow!("final durability failed for {cell} epoch {epoch}"),
                        ));
                    }
                }
                // The gate asked the bucket for this same position while the
                // cell still served, so a skip over a database that has not
                // moved since needs no second HEAD of the same object. The
                // fallback after a failed snapshot asks again: the bucket just
                // failed us.
                if !(skip_snapshot && Self::gate_answer_stands(&handle, epoch, gate_answer).await) {
                    self.confirm_closed(cell, epoch, &handle).await?;
                }
                EvictionRestoreArtifact::L0Chain
            }
        };
        info!(
            event = "eviction_durability_barrier",
            cell,
            epoch,
            artifact = ?artifact,
            elapsed_ms = asyncrt::mono_ms().saturating_sub(barrier_started_mono_ms),
            "final durability barrier passed"
        );
        crate::storage_counters::evicted(match artifact {
            EvictionRestoreArtifact::Snapshot => EvictionOutcome::Snapshot,
            EvictionRestoreArtifact::L0Chain if handle.paged_vfs.is_some() => {
                EvictionOutcome::Paged
            }
            EvictionRestoreArtifact::L0Chain
                if handle.snapshot_over_budget.load(Ordering::Relaxed) =>
            {
                EvictionOutcome::OverBudget
            }
            EvictionRestoreArtifact::L0Chain
                if handle.snapshot_declined.load(Ordering::Relaxed) =>
            {
                EvictionOutcome::PublishFailed
            }
            EvictionRestoreArtifact::L0Chain if skip_snapshot => EvictionOutcome::Chain,
            EvictionRestoreArtifact::L0Chain => EvictionOutcome::Empty,
        });

        // A reopened handle compacts from the snapshot, so the record of its
        // end goes beside the database. A record that cannot be written leaves
        // only a base: a cut is never guessed.
        let retained = match snapshot_end {
            Some(end) if retained == Retained::Resumable => {
                match self.record_cut(cell, epoch, end) {
                    Ok(()) => retained,
                    Err(error) => {
                        warn!(cell, epoch, %error, "record the snapshot position failed; keeping a base only");
                        Retained::Base
                    }
                }
            }
            _ => retained,
        };
        if let Some(end) = snapshot_end {
            // With the trim on, the objects below an older snapshot go, so
            // pruning that snapshot is as unsafe as the trim for a node that
            // lost the cell: it waits for the grace and the ownership check
            // too. Without it, every older object is still there and the prune
            // runs at once.
            if !handle.journal_uploads {
                self.prune_superseded_snapshots(cell, epoch, end);
            }
            // The snapshot covers the whole closed database, so the journaled
            // per-cell objects at or below its end are garbage once nothing
            // restores the epoch below the snapshot. That holds only while
            // this node still owns the cell: a node that lost it can publish
            // a late snapshot above the position a successor's chain cuts the
            // epoch at, and the objects below it are that chain. So the delete
            // waits for the epoch-GC grace and an ownership check, and
            // `trim_superseded` runs it. Best effort: leftovers stay as
            // restore-invisible garbage for epoch GC and never fail the
            // eviction.
            self.defer_epoch_trim(cell, epoch, &handle, end);
        }

        // Keep the local Db until one authoritative restore artifact is
        // remotely visible. A failed snapshot and failed L0 fallback retain
        // the handle, so the actor cannot release ownership. Every such
        // return drops the compaction pause, so a cell that the actor
        // restarts in place folds again, and a retried attempt takes a new
        // pause. Only this handoff keeps compaction off for good.
        if let Some(pause) = compaction_pause {
            pause.handed_off();
        }
        self.remove_local(cell, epoch, retained, Ending::Proven);
        Ok(artifact)
    }

    /// Drain this handle's upload journal to the trim candidates: only keys
    /// with `max_txid <= snapshot_max` that are not a snapshot. The restore
    /// planner anchors on the latest snapshot and only extends past it, so
    /// while this node owns the cell a deleted object is in no restore plan
    /// (see [`Self::trim_superseded`] for when it is). A wake at the same epoch
    /// compacts from the snapshot's end and uploads only strictly newer keys.
    /// Another epoch's objects are never journaled.
    fn trim_candidates(handle: &CellHandle, snapshot_max: u64) -> (Vec<JournaledKey>, LateKeys) {
        let late = Arc::new(Mutex::new(Vec::new()));
        // Drain the journal and install the sink under the journal's lock, so
        // an upload that completes after this point is routed to the sink.
        let uploads = {
            let mut journal = handle
                .epoch_uploads
                .lock()
                .expect("epoch upload journal poisoned");
            *handle.trim_late.lock().expect("trim sink poisoned") = Some(late.clone());
            std::mem::take(&mut *journal)
        };
        let files = uploads
            .into_iter()
            .filter(|(level, _, max_txid)| {
                *level != replica::SNAPSHOT_LEVEL && *max_txid <= snapshot_max
            })
            .collect();
        (files, late)
    }

    /// Park the trim keys of an eviction until [`Self::trim_superseded`] has
    /// the grace behind it and the ownership record in front of it. Without
    /// epoch GC (`CELLD_LTX_RETENTION_SECS`) there is no grace to wait for and
    /// nothing is trimmed. A facet stream has no ownership record to confirm,
    /// so its objects stay for epoch GC too.
    fn defer_epoch_trim(&self, cell: &str, epoch: u64, handle: &CellHandle, snapshot_max: u64) {
        if !handle.journal_uploads {
            return;
        }
        let (files, late) = Self::trim_candidates(handle, snapshot_max);
        self.park_trim(
            cell,
            epoch,
            handle.client.clone(),
            files,
            Some((late, snapshot_max)),
        );
        self.park_prune(cell, epoch, handle.client.clone(), snapshot_max);
    }

    /// Park the prune of the snapshots `end` supersedes with the trim of the
    /// same epoch, to run when the trim does.
    fn park_prune(&self, cell: &str, epoch: u64, client: SharedObjectStoreClient, end: u64) {
        let mut pending = self.pending_trims.lock().unwrap();
        let key = (cell.to_string(), epoch);
        // An entry that holds no keys is still charged. At the cap the snapshot
        // is simply not pruned, which is always safe: it stays until epoch GC.
        if !pending.by_stream.contains_key(&key) {
            if pending.held + PENDING_ENTRY_CHARGE > PENDING_TRIM_ENTRIES_MAX {
                warn!(
                    event = "eviction_epoch_trim",
                    cell,
                    epoch,
                    "too many superseded objects are waiting; the superseded snapshots stay for epoch GC"
                );
                return;
            }
            pending.held += PENDING_ENTRY_CHARGE;
        }
        let evicted_ms = asyncrt::mono_ms();
        let trim = pending.by_stream.entry(key).or_insert_with(|| PendingTrim {
            files: Vec::new(),
            client,
            evicted_ms,
            generation: 0,
            late: None,
            prune_end: None,
            retry_at_ms: 0,
        });
        trim.prune_end = Some(trim.prune_end.map_or(end, |held| held.max(end)));
        trim.generation += 1;
    }

    fn park_trim(
        &self,
        cell: &str,
        epoch: u64,
        client: SharedObjectStoreClient,
        files: Vec<(i32, u64, u64)>,
        late: Option<(LateKeys, u64)>,
    ) {
        let mut pending = self.pending_trims.lock().unwrap();
        // A sink counts as LATE_KEYS_MAX held keys, so the keys that land in it
        // later stay inside the cap without being counted one by one.
        let reserve = if late.is_some() { LATE_KEYS_MAX } else { 0 };
        let new_entry = !pending.by_stream.contains_key(&(cell.to_string(), epoch));
        let entry_charge = if new_entry { PENDING_ENTRY_CHARGE } else { 0 };
        if pending.held + reserve + files.len() + entry_charge > PENDING_TRIM_ENTRIES_MAX {
            warn!(
                event = "eviction_epoch_trim",
                cell, epoch, "too many superseded objects are waiting; these stay for epoch GC"
            );
            return;
        }
        let evicted_ms = asyncrt::mono_ms();
        let mut held = pending.held;
        let trim = pending
            .by_stream
            .entry((cell.to_string(), epoch))
            .or_insert_with(|| PendingTrim {
                files: Vec::new(),
                client,
                evicted_ms,
                generation: 0,
                late: None,
                prune_end: None,
                retry_at_ms: 0,
            });
        // Another eviction of the same epoch (a cell that woke at its own
        // epoch) ends the residency whose sink the entry holds, so that sink's
        // keys join the entry's files and the sink is dropped: an entry never
        // holds more than one.
        if let Some((old, snapshot_max)) = trim.late.take() {
            held -= LATE_KEYS_MAX;
            let folded: Vec<_> = old
                .lock()
                .expect("trim sink poisoned")
                .drain(..)
                .filter(|(level, _, max_txid)| {
                    *level != replica::SNAPSHOT_LEVEL && *max_txid <= snapshot_max
                })
                .collect();
            held += folded.len();
            trim.files.extend(folded);
        }
        held += files.len() + reserve + entry_charge;
        // The grace restarts for everything the entry holds, and the new
        // generation tells a pass that already chose the entry.
        trim.files.extend(files);
        trim.late = late;
        trim.evicted_ms = evicted_ms;
        trim.generation += 1;
        trim.retry_at_ms = 0;
        pending.held = held;
    }

    /// Delete the per-cell objects that evictions' snapshots superseded, for
    /// the streams whose grace has passed and whose ownership record still
    /// names this node at the epoch that evicted them.
    ///
    /// The ownership check is what makes the delete safe. A restore anchors
    /// on an epoch's newest snapshot, so the objects below it are no part of
    /// any plan while this node owns the cell: a successor claims a higher
    /// epoch only after the record leaves this node, and it plans after the
    /// snapshot was published. A node that lost the cell before its eviction
    /// publishes a snapshot above the position the successor's chain cuts the
    /// epoch at, and a restore bounded to that cut reads exactly the objects
    /// below the snapshot, so it must not delete them. The record is read
    /// after the grace, and a record that names another node or epoch drops
    /// the trim. The cell can still move between the read and the delete, and
    /// that is safe for the reason above: the snapshot was published at least
    /// a grace ago, so a successor's plan includes it. The grace is also the
    /// margin for a restore that planned against the objects before the
    /// snapshot existed.
    ///
    /// A failed or slow ownership read keeps the trim and backs the entry off,
    /// and an entry that another eviction changed while the record was read
    /// waits for the next pass: the pass deletes only what it selected, and the
    /// new files wait out their own grace. The reads run eight at a time and
    /// each is bounded, so a slow store cannot hold the maintenance tick. The
    /// grace runs on the monotonic clock.
    pub(crate) async fn trim_superseded<F, Fut>(&self, grace_ms: u64, owns: F)
    where
        F: Fn(String, u64) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<bool>>,
    {
        self.trim_superseded_at(asyncrt::mono_ms(), grace_ms, owns)
            .await;
    }

    async fn trim_superseded_at<F, Fut>(&self, now_mono_ms: u64, grace_ms: u64, owns: F)
    where
        F: Fn(String, u64) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<bool>>,
    {
        self.trim_superseded_with(
            now_mono_ms,
            grace_ms,
            TRIM_OWNER_READ_TIMEOUT,
            TRIM_PASS_BUDGET,
            owns,
        )
        .await;
    }

    async fn trim_superseded_with<F, Fut>(
        &self,
        now_mono_ms: u64,
        grace_ms: u64,
        read_timeout: Duration,
        budget: Duration,
        owns: F,
    ) where
        F: Fn(String, u64) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<bool>>,
    {
        if asyncrt::timeout(
            budget,
            self.trim_pass(now_mono_ms, grace_ms, read_timeout, owns),
        )
        .await
        .is_err()
        {
            warn!(
                event = "eviction_epoch_trim",
                budget_ms = budget.as_millis() as u64,
                "the trim pass ran out of time; the entries it did not settle wait for the next"
            );
        }
    }

    async fn trim_pass<F, Fut>(
        &self,
        now_mono_ms: u64,
        grace_ms: u64,
        read_timeout: Duration,
        owns: F,
    ) where
        F: Fn(String, u64) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<bool>>,
    {
        use futures_util::StreamExt as _;
        let due: Vec<(String, u64, u64)> = self
            .pending_trims
            .lock()
            .unwrap()
            .by_stream
            .iter()
            .filter(|(_, trim)| {
                now_mono_ms.saturating_sub(trim.evicted_ms) >= grace_ms
                    && now_mono_ms >= trim.retry_at_ms
            })
            .map(|((cell, epoch), trim)| (cell.clone(), *epoch, trim.generation))
            .take(PENDING_TRIMS_PER_PASS)
            .collect();
        // Back an entry off, so a run of failing or slow entries does not keep
        // the entries behind them from being examined.
        let back_off = |cell: &str, epoch: u64| {
            if let Some(trim) = self
                .pending_trims
                .lock()
                .unwrap()
                .by_stream
                .get_mut(&(cell.to_string(), epoch))
            {
                trim.retry_at_ms = now_mono_ms.saturating_add(TRIM_RETRY_MS);
            }
        };
        // The reads run a few at a time, each bounded, and each entry settles as
        // its read answers.
        let mut reads =
            futures_util::stream::iter(due.into_iter().map(|(cell, epoch, generation)| {
                let read = owns(cell.clone(), epoch);
                async move {
                    let read = asyncrt::timeout(read_timeout, read).await;
                    (cell, epoch, generation, read)
                }
            }))
            .buffer_unordered(TRIM_OWNER_READS_IN_FLIGHT);
        while let Some((cell, epoch, generation, read)) = reads.next().await {
            let confirmed = match read {
                Ok(Ok(confirmed)) => confirmed,
                Ok(Err(error)) => {
                    warn!(
                        event = "eviction_epoch_trim",
                        cell,
                        epoch,
                        error = %format!("{error:#}"),
                        "the ownership read failed; the trim waits and is tried again"
                    );
                    back_off(&cell, epoch);
                    continue;
                }
                Err(_) => {
                    warn!(
                        event = "eviction_epoch_trim",
                        cell,
                        epoch,
                        timeout_ms = read_timeout.as_millis() as u64,
                        "the ownership read timed out; the trim waits and is tried again"
                    );
                    back_off(&cell, epoch);
                    continue;
                }
            };
            let trim = {
                let mut pending = self.pending_trims.lock().unwrap();
                match pending.by_stream.get(&(cell.clone(), epoch)) {
                    Some(trim) if trim.generation == generation => {
                        let trim = pending.by_stream.remove(&(cell.clone(), epoch));
                        pending.held -= trim.as_ref().map_or(0, |trim| {
                            PENDING_ENTRY_CHARGE
                                + trim.files.len()
                                + if trim.late.is_some() {
                                    LATE_KEYS_MAX
                                } else {
                                    0
                                }
                        });
                        trim
                    }
                    // An eviction added files while the record was read. They
                    // have not waited out a grace, so the next pass decides.
                    _ => None,
                }
            };
            let Some(trim) = trim else {
                continue;
            };
            if !confirmed {
                info!(
                    event = "eviction_epoch_trim",
                    cell,
                    epoch,
                    files = trim.files.len(),
                    "this node no longer owns the cell; its superseded objects stay for epoch GC"
                );
                continue;
            }
            // The uploads that completed after the journal was drained, which
            // the snapshot also covers, go with the rest.
            let mut files = trim.files;
            if let Some((late, snapshot_max)) = trim.late {
                files.extend(late.lock().expect("trim sink poisoned").drain(..).filter(
                    |(level, _, max_txid)| {
                        *level != replica::SNAPSHOT_LEVEL && *max_txid <= snapshot_max
                    },
                ));
            }
            if !files.is_empty() {
                self.spawn_epoch_trim(&cell, epoch, trim.client, files);
            }
            if let Some(end) = trim.prune_end {
                self.prune_superseded_snapshots(&cell, epoch, end);
            }
        }
    }

    /// Hand the trim keys to a background task and return at once, so a long
    /// journal never stalls the pass. The task abandons the remaining keys on
    /// stop; whatever stays is restore-invisible garbage for epoch GC.
    fn spawn_epoch_trim(
        &self,
        cell: &str,
        epoch: u64,
        client: SharedObjectStoreClient,
        files: Vec<(i32, u64, u64)>,
    ) {
        let stop = self.tasks.stop_token();
        let requests = self.trim_requests.clone();
        // Count the trim before it can finish, so a waiter that sees zero
        // never misses one handed off before it looked.
        self.trim_inflight.fetch_add(1, Ordering::SeqCst);
        let inflight = self.trim_inflight.clone();
        let changed = self.trim_changed.clone();
        let cell = cell.to_string();
        let stopped_cell = cell.clone();
        if !self.tasks.spawn_owned("ltx_epoch_trim", {
            let inflight = inflight.clone();
            let changed = changed.clone();
            async move {
                Self::run_epoch_trim(client, requests, cell, epoch, files, stop).await;
                if inflight.fetch_sub(1, Ordering::SeqCst) == 1 {
                    changed.notify_waiters();
                }
            }
        }) {
            if inflight.fetch_sub(1, Ordering::SeqCst) == 1 {
                changed.notify_waiters();
            }
            warn!(
                event = "eviction_epoch_trim",
                cell = stopped_cell,
                epoch,
                "node is stopping; superseded objects stay for epoch GC"
            );
        }
    }

    /// Delete trim keys in the background, one bulk request per batch of up to
    /// 1000 keys, abandoning the rest on stop. The node's `trim_requests`
    /// bound how many of these requests run at once across every cell. Missing
    /// keys are ignored; other failures are reported with their cause and never
    /// retried here.
    async fn run_epoch_trim(
        client: SharedObjectStoreClient,
        requests: Arc<Semaphore>,
        cell: String,
        epoch: u64,
        files: Vec<(i32, u64, u64)>,
        stop: StopToken,
    ) {
        let mut report = celld_ltx::client::object_store::DeleteReport::default();
        let mut done = 0_usize;
        for batch in files.chunks(celld_ltx::client::object_store::DELETE_BATCH_KEYS) {
            let batch_report = asyncrt::select_biased! {
                "a stop signal abandons the remaining trim keys as GC garbage";
                _ = stop.stopped() => {
                    warn!(
                        event = "eviction_epoch_trim",
                        cell,
                        epoch,
                        done,
                        files = files.len(),
                        "node is stopping; abandoning the remaining trim keys"
                    );
                    return;
                }
                batch_report = async {
                    let batch: Vec<celld_ltx::FileInfo> = batch
                        .iter()
                        .map(|&(level, min_txid, max_txid)| celld_ltx::FileInfo {
                            level,
                            min_txid: TXID(min_txid),
                            max_txid: TXID(max_txid),
                            ..Default::default()
                        })
                        .collect();
                    let _slot = requests.acquire().await;
                    client.delete_ltx_keys(&batch).await
                } => batch_report,
            };
            done += batch.len();
            report.merge(batch_report);
        }
        if report.failed == 0 {
            info!(
                event = "eviction_epoch_trim",
                cell,
                epoch,
                files = files.len(),
                "deleted per-cell objects the handoff snapshot supersedes"
            );
        } else {
            warn!(
                event = "eviction_epoch_trim",
                cell,
                epoch,
                files = files.len(),
                failed = report.failed,
                first_error = report.first_error.as_deref().unwrap_or(""),
                kinds = ?report.by_kind,
                "eviction trim left garbage for epoch GC"
            );
        }
    }

    /// Whether the local database holds nothing the per-cell prefix lacks:
    /// the WAL has no commit past the last capture (`Db::has_uncaptured_changes`
    /// reads the checksum chain, and answers "changed" on any doubt), and the
    /// captured position is within the prefix's coverage. The runtime is closed
    /// before an eviction, so nothing can commit between this check and the
    /// handoff it licenses.
    async fn local_chain_complete(handle: &CellHandle) -> bool {
        let handle_ = handle.clone();
        let percell = percell_coverage(handle);
        asyncrt::blocking(move || {
            let mut replica = handle_.replica.lock().unwrap();
            let db = replica.as_mut()?.db_mut()?;
            let clean = !db.has_uncaptured_changes().unwrap_or(true);
            let covered = db.pos().ok().is_some_and(|pos| pos.txid.0 <= percell);
            Some(clean && covered)
        })
        .await
        .unwrap_or(None)
        .is_some_and(|complete| complete)
    }

    /// The log of the cell's database must still read, through its checksum
    /// chain, as what was captured from it (`Db::check_log_chain`). A cell that
    /// is not resident has no log to check.
    async fn check_log(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        let Some(handle) = self.resident_handle(cell, epoch) else {
            return Ok(());
        };
        asyncrt::blocking(move || -> anyhow::Result<()> {
            let mut slot = handle.replica.lock().unwrap();
            let Some(db) = slot.as_mut().and_then(|replica| replica.db_mut()) else {
                return Ok(());
            };
            db.check_log_chain().map_err(|error| {
                capture_failed(&handle, &error);
                refusal_or(
                    &handle,
                    anyhow!("check the log of {}: {error}", handle.identity.0),
                )
            })
        })
        .await
        .map_err(|error| anyhow!("join log check task: {error}"))?
    }

    async fn final_durability_barrier(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        self.final_durability_barrier_mode(cell, epoch, Capture::Final)
            .await
    }

    async fn final_durability_barrier_mode(
        &self,
        cell: &str,
        epoch: u64,
        capture: Capture,
    ) -> anyhow::Result<()> {
        let barrier_started_mono_ms = asyncrt::mono_ms();
        // The capture below finds nothing to read when everything is captured,
        // and the close that follows folds the log into the database file.
        self.check_log(cell, epoch).await?;
        match self
            .sync_wait_mode(cell, epoch, Duration::from_secs(10), capture)
            .await
        {
            SyncWait::Durable => {}
            SyncWait::Unsupported => {
                return Err(anyhow!(
                    "final durability is unsupported for {cell} epoch {epoch}"
                ));
            }
            SyncWait::Failed => {
                let error = anyhow!("final durability failed for {cell} epoch {epoch}");
                return Err(match self.resident_handle(cell, epoch) {
                    Some(handle) => refusal_or(&handle, error),
                    None => error,
                });
            }
        }
        info!(
            event = "final_durability_barrier",
            cell,
            epoch,
            elapsed_ms = asyncrt::mono_ms().saturating_sub(barrier_started_mono_ms),
            "final durability barrier passed"
        );
        Ok(())
    }

    /// Remove a stream and every stream nested below it, in the bucket and
    /// locally: `ctx.facets.delete()` of a facet and its descendants. The
    /// caller has removed their resident handles with [`Self::delete_local`].
    pub(crate) async fn delete_streams(&self, cell: &str) -> anyhow::Result<()> {
        use celld_ltx::object_store::path::Path as ObjPath;
        use futures_util::StreamExt as _;
        use futures_util::TryStreamExt as _;
        self.forget_deleted_tails(cell);
        let below = format!("{cell}/");
        self.prune_uncovered
            .lock()
            .unwrap()
            .retain(|(stream, _)| stream != cell && !stream.starts_with(&below));
        let base = ObjPath::from(format!("{}cells/{cell}", self.prefix));
        let locations: Vec<_> = self
            .store
            .list(Some(&base))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await?;
        let mut deleted = self
            .store
            .delete_stream(futures_util::stream::iter(locations.into_iter().map(Ok)).boxed());
        while let Some(result) = deleted.next().await {
            result?;
        }
        let local = self.watch.join(cell);
        if self.ltx_host.filesystem().metadata(&local).is_ok() {
            self.ltx_host.remove_dir_all(&local)?;
        }
        Ok(())
    }

    /// Drop the undrained tails of a deleted stream and every stream below it.
    /// A tail names rows that the next activation folds into the bucket, so a
    /// kept tail restores deleted rows into a recreated facet of the same
    /// name. Its live bucket watermark also stays in each shipped batch that
    /// carried those rows, and no fold will credit it now, so the deletion
    /// credits the ending's acknowledged bound.
    fn forget_deleted_tails(&self, cell: &str) {
        let below = format!("{cell}/");
        self.dirty_tails.lock().unwrap().retain(|stream, epochs| {
            let deleted = stream == cell || stream.starts_with(&below);
            if deleted {
                for tail in epochs.values() {
                    let acked = tail
                        .acked_txid
                        .max(tail.shipped_txid.load(Ordering::SeqCst));
                    tail.durable_txid.fetch_max(acked, Ordering::SeqCst);
                }
            }
            !deleted
        });
    }

    /// Whether a stream is resident: a stop that is retried after the stream
    /// stopped must not stop it again.
    pub(crate) fn is_resident(&self, cell: &str, epoch: u64) -> bool {
        self.cells
            .lock()
            .unwrap()
            .contains_key(&(cell.to_string(), epoch))
    }

    /// What the absence of this stream's handle means. A stop that is retried
    /// asks it: only a stream that a stop ended is stopped; one that shutdown
    /// took is not, and releasing its record would hand the next owner a cell
    /// whose acknowledged tail it cannot find.
    pub(crate) fn standing(&self, cell: &str, epoch: u64) -> Standing {
        let key = (cell.to_string(), epoch);
        if self.cells.lock().unwrap().contains_key(&key) {
            return Standing::Resident;
        }
        if let Some(ending) = self.endings.lock().unwrap().get(&key) {
            return Standing::Ended(*ending);
        }
        if self.stopped_cells.lock().unwrap().contains_key(&key) || self.stop.is_stopped() {
            return Standing::TakenByShutdown;
        }
        Standing::NeverHere
    }

    /// The stop of `cell` at `epoch` is over, for good: nothing retries it, so
    /// what ended it is no longer needed. A facet's stream is nested under its
    /// root's name.
    pub(crate) fn forget_endings(&self, cell: &str, epoch: u64) {
        let nested = format!("{cell}/facets/");
        self.endings
            .lock()
            .unwrap()
            .retain(|(name, at), _| !(*at == epoch && (name == cell || name.starts_with(&nested))));
    }

    /// Discard a reset runtime without another durability attempt.
    ///
    /// The proof that triggered Reset already failed. Retrying it here can keep
    /// the unproved database resident and contradicts Reset's keep-nothing
    /// contract, so this path removes the handle and every live local file.
    /// Its fleet-acked rows are still acknowledged writes, so it keeps them
    /// uncredited behind an undrained tail until a successor fold uploads them.
    pub(crate) fn discard(&self, cell: &str, epoch: u64) {
        self.remove_local(cell, epoch, Retained::Nothing, Ending::Discarded);
    }

    /// Remove the handle of a stream that `ctx.facets.delete()` destroys.
    ///
    /// No upload or successor fold covers a deleted stream's rows, but each
    /// shipped batch that carries them still names this handle. Without a
    /// credit, the ship ledger never releases that batch, and followers keep it
    /// and every later batch until the next epoch (denoland/celld#246). The
    /// position staged at the close bounds every row a capture can ship from
    /// this handle, so crediting it releases every such batch. No undrained
    /// tail is recorded, because a fold would restore the deleted rows into a
    /// recreated facet. [`Self::discard`] must not credit the same way: a reset
    /// cell's acknowledged rows still need that fold.
    pub(crate) fn delete_local(&self, cell: &str, epoch: u64) {
        let _held = self.hold_epoch(cell, epoch);
        let removed = self
            .cells
            .lock()
            .unwrap()
            .remove(&(cell.to_string(), epoch));
        let Some(handle) = removed.clone() else {
            return;
        };
        match self.close_removed(cell, epoch, removed, Retained::Nothing) {
            Some(staged) => {
                handle.durable_txid.fetch_max(staged, Ordering::SeqCst);
            }
            // Crediting a guess could release a batch above it. Keeping the
            // batch costs follower disk until the next epoch, never a row.
            None => warn!(
                cell,
                epoch, "deleted stream has no staged position; its shipped batches stay retained"
            ),
        }
    }

    fn remove_local(&self, cell: &str, epoch: u64, retained: Retained, ending: Ending) {
        // Held until the files have their final names: a prune must not delete
        // the directory this is closing and renaming to `.evicted`.
        let _held = self.hold_epoch(cell, epoch);
        let removed = self.remove_active_and_record_tail(cell, epoch);
        // Recorded with the removal, so that no retry sees the stream gone
        // before it can see how it went.
        if removed.is_some() {
            self.endings
                .lock()
                .unwrap()
                .insert((cell.to_string(), epoch), ending);
        }
        self.close_removed(cell, epoch, removed, retained);
    }

    /// Close a handle that has left the active map, and return the position
    /// staged at the close.
    fn close_removed(
        &self,
        cell: &str,
        epoch: u64,
        removed: Option<CellHandle>,
        retained: Retained,
    ) -> Option<u64> {
        if let Some(handle) = &removed {
            self.note_covered(cell, epoch, percell_coverage(handle));
        }
        // A paged activation's file is a sparse cache of the cut, never a
        // certified reactivation baseline, and its VFS registration ends with
        // the activation. The io methods hold their own Arcs, so open files
        // outliving the unregistration stay safe.
        let paged_vfs = removed.as_ref().and_then(|handle| handle.paged_vfs.clone());
        let retained = if paged_vfs.is_none() {
            retained
        } else {
            Retained::Nothing
        };
        if let Some(hydration) = removed
            .as_ref()
            .and_then(|handle| handle.hydration.as_ref())
        {
            hydration.cancelled.store(true, Ordering::SeqCst);
        }
        let (staged, close_result) =
            removed.map_or((None, Ok(())), |handle| close_replica_staged(&handle));
        if let Some(name) = paged_vfs {
            let _ = celld_ltx::paged_vfs::unregister_paged_vfs(&name);
        }
        self.finish_remove_local(cell, epoch, retained, close_result);
        staged
    }

    /// Move an active handle out only after its undrained-tail marker is
    /// visible. The graceful-seal check takes these locks in the same order,
    /// so it cannot observe the handle as absent before it can observe the
    /// marker that replaces it.
    fn remove_active_and_record_tail(&self, cell: &str, epoch: u64) -> Option<CellHandle> {
        let key = (cell.to_string(), epoch);
        let mut cells = self.cells.lock().unwrap();
        let handle = cells.get(&key)?;
        self.note_undrained_tail(cell, epoch, handle);
        cells.remove(&key)
    }

    /// Record an ending that leaves acked rows outside the per-cell
    /// layout. Retain each epoch's bound and live fleet and bucket watermarks
    /// without keeping the replica or database alive. Acked is the max of
    /// the fleet credit and the tiering credit — the bundle flush advances
    /// `durable_txid`, so neither alone is per-cell coverage. The live fleet
    /// watermark also retains a captured round's later credit. Covered is
    /// what a successor restore
    /// will actually see: the per-cell watermark plus the drain's L1
    /// fold. Acked rows above it can remain only in node bundles or follower
    /// fragments, so restore must gather them first. Conservative on
    /// purpose: a stale `compacted_txid` costs another recovery check,
    /// never a lost row.
    fn note_undrained_tail(&self, cell: &str, epoch: u64, handle: &Cell) {
        let acked = handle
            .shipped_txid
            .load(Ordering::SeqCst)
            .max(handle.durable_txid.load(Ordering::SeqCst));
        let covered = percell_coverage(handle);
        if acked > covered {
            let mut tails = self.dirty_tails.lock().unwrap();
            let epochs = tails.entry(cell.to_string()).or_default();
            let acked_txid = epochs
                .get(&epoch)
                .map_or(acked, |tail| tail.acked_txid.max(acked));
            epochs.insert(
                epoch,
                RetainedTail {
                    acked_txid,
                    shipped_txid: handle.shipped_txid.clone(),
                    durable_txid: handle.durable_txid.clone(),
                },
            );
        }
    }

    /// Delete the snapshots of an epoch that a newer one has replaced, when
    /// epoch GC is on, by its grace. An epoch that is reopened after each
    /// eviction otherwise gains a full image per eviction that nothing removes
    /// while the epoch lives.
    ///
    /// The cleanup runs on its own task, detached: it is best effort, so it
    /// must not delay the stop that is closing the cell, and a bucket that
    /// stalls its delete costs only the bytes until the next eviction.
    fn prune_superseded_snapshots(&self, cell: &str, epoch: u64, confirmed: u64) {
        let Some(grace_ms) = self.epoch_gc_grace_ms else {
            return;
        };
        if self.stop.is_stopped() {
            return;
        }
        let client = self.client_for(cell, epoch);
        asyncrt::spawn(prune_snapshots(
            client,
            cell.to_string(),
            epoch,
            confirmed,
            grace_ms,
        ))
        .detach();
    }

    /// Capture one full snapshot after the runtime closes.
    ///
    /// A retry reuses these bytes. Recreating the image for each failed PUT
    /// would spend local I/O without changing the closed database.
    ///
    /// The returned pause holds compaction off until the caller drops it or
    /// hands the cell off. It comes back with the snapshot because a
    /// snapshot read without the pause can race a fold of the same rows.
    async fn prepare_handoff_snapshot(
        &self,
        handle: &CellHandle,
    ) -> anyhow::Result<(
        Option<HandoffSnapshot>,
        Option<HandoffCompactionPause>,
        bool,
    )> {
        // A paged activation's local file is sparse. The snapshot page
        // collector reads non-WAL pages from the file directly, so a handoff
        // snapshot built here would publish hole-zeros as authoritative data.
        // Skip it; the eviction then proves durability through the L0 chain,
        // which is complete by construction (every write synced through WAL).
        if handle.paged_vfs.is_some() {
            return Ok((None, None, false));
        }
        let pause = HandoffCompactionPause::new(handle);
        let _compaction_run = match &handle.compaction {
            Some(compaction) => Some(compaction.run.lock().await),
            None => None,
        };
        // A declined snapshot still pauses compaction and waits out a running
        // round, so the retry of a failed attempt, or a later eviction after
        // an abandoned one, holds compaction off exactly as the first attempt
        // did. The first attempt's permanent cancel used to cover these
        // attempts. Returning before the run lock would let a round that was
        // already folding keep running into the L0-chain proof.
        if handle.snapshot_declined.load(Ordering::Relaxed) {
            return Ok((None, pause, false));
        }
        // The lazy-handoff policy, judged with compaction paused and no round
        // running, so the object count it reads is the one a successor's
        // restore will read. Declining here keeps the declined path's
        // semantics (compaction pause held, run lock taken) and flows into the
        // existing L0-chain fallback. The skip hands off with no capture of
        // its own, so it also needs the local database to hold nothing the
        // per-cell prefix lacks: a commit still in the WAL would be uploaded as
        // one more object after the bound was judged, so a cell with one keeps
        // its snapshot, which captures it. Any doubt answers "not clean".
        let policy_skips =
            !celld_logic::handoff::handoff_snapshot_needed(&celld_logic::handoff::HandoffChain {
                chain_from_txid1_journaled: handle.chain_from_txid1_journaled,
                percell_txid: percell_coverage(handle),
                durable_txid: handle.durable_txid.load(Ordering::SeqCst),
                objects: handle.epoch_upload_count.load(Ordering::SeqCst) as usize,
            });
        if policy_skips && Self::local_chain_complete(handle).await {
            return Ok((None, pause, true));
        }

        let snapshot_handle = handle.clone();
        // The deadline covers the snapshot's upload. A database the deadline
        // cannot carry at a conservative store rate is not attempted, so a
        // whale does not allocate and time out on its whole image at every
        // retry; the L0 chain is its restore artifact, as for a paged cell.
        let budget = usize::try_from(self.snapshot_budget_bytes.load(Ordering::Relaxed))
            .unwrap_or(usize::MAX);
        let snapshot = asyncrt::blocking(move || -> anyhow::Result<Option<HandoffSnapshot>> {
            let mut replica_slot = snapshot_handle.replica.lock().unwrap();
            let replica = replica_slot
                .as_mut()
                .ok_or_else(|| anyhow!("handoff snapshot replica is closed"))?;
            let db = replica
                .db_mut()
                .ok_or_else(|| anyhow!("handoff snapshot database is unavailable"))?;
            db.sync_final().map_err(|error| {
                capture_failed(&snapshot_handle, &error);
                anyhow!("capture handoff database: {error}")
            })?;
            let durable_txid = db.pos()?.txid;
            if durable_txid == TXID(0) {
                return Ok(None);
            }
            let mut data = Vec::new();
            let position = match db.snapshot_to_writer(&mut BoundedWriter {
                data: &mut data,
                budget,
            }) {
                Ok(position) => position,
                Err(_) if data.len() >= budget => {
                    snapshot_handle
                        .snapshot_declined
                        .store(true, Ordering::Relaxed);
                    snapshot_handle
                        .snapshot_over_budget
                        .store(true, Ordering::Relaxed);
                    return Ok(None);
                }
                Err(error) => {
                    capture_failed(&snapshot_handle, &error);
                    return Err(anyhow!("create handoff snapshot: {error}"));
                }
            };
            anyhow::ensure!(
                position.txid == durable_txid,
                "handoff snapshot position {} does not match durable position {}",
                position.txid.0,
                durable_txid.0,
            );
            Ok(Some(HandoffSnapshot {
                max_txid: position.txid,
                data,
            }))
        })
        .await
        .map_err(|error| anyhow!("join handoff snapshot task: {error}"))??;
        Ok((snapshot, pause, false))
    }

    /// Publish one full L9 snapshot of a closed cell. A successful visibility
    /// check makes this snapshot the authoritative handoff proof.
    async fn publish_handoff_snapshot(
        &self,
        cell: &str,
        epoch: u64,
        snapshot: &HandoffSnapshot,
    ) -> anyhow::Result<()> {
        let started_mono_ms = asyncrt::mono_ms();
        let info = self
            .client_for(cell, epoch)
            .write_ltx_file(
                replica::SNAPSHOT_LEVEL,
                TXID(1),
                snapshot.max_txid,
                &snapshot.data,
            )
            .await
            .map_err(|error| anyhow!("publish handoff snapshot: {error}"))?;
        anyhow::ensure!(
            info.level == replica::SNAPSHOT_LEVEL
                && info.min_txid == TXID(1)
                && info.max_txid == snapshot.max_txid,
            "handoff snapshot metadata does not match the closed database",
        );
        info!(
            event = "ltx_handoff_snapshot",
            cell,
            epoch,
            max_txid = snapshot.max_txid.0,
            bytes = info.size,
            elapsed_ms = asyncrt::mono_ms().saturating_sub(started_mono_ms),
            "published authoritative handoff snapshot"
        );
        self.note_covered(cell, epoch, snapshot.max_txid.0);
        Ok(())
    }

    /// Copy the live epoch into a private read-only snapshot for inspection.
    pub fn snapshot_active(
        &self,
        cell: &str,
        epoch: u64,
    ) -> anyhow::Result<Option<RestoredSnapshot>> {
        let source = self.db_path(cell, epoch);
        if !self
            .ltx_host
            .metadata(&source)
            .is_ok_and(|metadata| metadata.is_file)
        {
            return Ok(None);
        }
        let directory = self.watch.join(format!(".inspect-{cell}-e{epoch}"));
        let _ = self.ltx_host.remove_dir_all(&directory);
        self.ltx_host.create_dir_all(&directory)?;
        let path = directory.join("db.sqlite");
        // A paged activation's file is a sparse cache behind its VFS. A copy
        // of it in place would open the destination through the same
        // registration, and every page the backup writes there would mark
        // the cell's own hydration set without the cell's file holding it
        // (CelldPagedVfs.tla, `BreakSecondFileShares`): the live cell then
        // reads holes. Inspect a paged cell through the bucket instead.
        anyhow::ensure!(
            self.paged_vfs_name(cell, epoch).is_none(),
            "{cell} epoch {epoch} is paged in; inspect it from the bucket"
        );
        sqlite_snapshot(&source, &path)?;
        Ok(Some(RestoredSnapshot::new(
            epoch,
            path,
            directory,
            self.ltx_host.filesystem(),
        )))
    }

    /// Restore the newest durable replica into a private snapshot without
    /// claiming or activating the cell.
    ///
    /// This reader holds no ownership, so the owner's epoch GC can delete an
    /// epoch this restore planned against. A missing planned object therefore
    /// rebuilds the chain from a fresh epoch listing and restores again; the
    /// new chain starts at a base at or above the deleted epochs. Replanning
    /// over the old chain would pick the same deleted objects, because the
    /// chain caches its listings.
    pub async fn restore_snapshot(&self, cell: &str) -> anyhow::Result<Option<RestoredSnapshot>> {
        let mut attempts_left = RESTORE_SNAPSHOT_ATTEMPTS;
        loop {
            // GC can delete a listed epoch while the chain lists its levels,
            // which leaves a continuation without its base; list again.
            let chain = match self.epoch_chain(cell, u64::MAX).await {
                Ok(Some(chain)) => chain,
                Ok(None) => return Ok(None),
                Err(_) if attempts_left > 1 => {
                    attempts_left -= 1;
                    continue;
                }
                Err(error) => return Err(error),
            };
            // A base deleted between the epoch listing and its level listing
            // does not fail the build: the walk skips the empty epoch and
            // returns a continuation whose oldest span starts past TXID 1.
            if chain.spans().first().is_none_or(|(_, lo)| *lo != TXID(1)) && attempts_left > 1 {
                attempts_left -= 1;
                continue;
            }
            let epoch = chain.spans().last().map_or(0, |(e, _)| *e);
            let directory = self.watch.join(format!(".restore-{cell}"));
            let _ = self.ltx_host.remove_dir_all(&directory);
            self.ltx_host.create_dir_all(&directory)?;
            let path = directory.join("db.sqlite");
            match replica::restore_with_host_and_download_slots(
                &chain,
                &path,
                TXID(0),
                self.ltx_host.clone(),
                self.restore_slots.clone(),
            )
            .await
            {
                Ok(_) => {
                    return Ok(Some(RestoredSnapshot::new(
                        epoch,
                        path,
                        directory,
                        self.ltx_host.filesystem(),
                    )))
                }
                Err(celld_ltx::Error::LTXMissing | celld_ltx::Error::TxNotAvailable)
                    if attempts_left > 1 =>
                {
                    attempts_left -= 1
                }
                Err(error) => return Err(anyhow!("restore snapshot {cell} e{epoch}: {error}")),
            }
        }
    }

    pub fn prune_local_cache(&self, max_bytes: u64) -> std::io::Result<(usize, usize, u64)> {
        self.preserved
            .lock()
            .expect("preserved cache poisoned")
            .prune(&self.watch, max_bytes)
    }

    /// Prove the stopped database position durable, then close the replicator
    /// while retaining the live database and WAL at their encoded path.
    pub async fn close_for_reload(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        // Admission is already stopped, so this capture covers the exact
        // position that a clean reload preserves. Closing first can let the
        // next activation trust a local position that the bucket cannot
        // restore, and an aggregate shipper watermark cannot detect that gap.
        self.final_durability_barrier(cell, epoch).await?;
        let _held = self.hold_epoch(cell, epoch);
        // A paged cell's file is a sparse cache behind a VFS this process
        // registered; the next process has neither, so it cannot resume the
        // file in place (CelldPersistencePaged.tla, `BreakReloadKeepsPaged`).
        // Discard it after the proof, so the successor pages the complete
        // position in again from the bucket.
        if self.paged_vfs_name(cell, epoch).is_some() {
            self.remove_local(cell, epoch, Retained::Nothing, Ending::Proven);
            return Ok(());
        }
        let removed = self
            .cells
            .lock()
            .unwrap()
            .remove(&(cell.to_string(), epoch));
        if let Some(handle) = removed {
            close_replica_for_reload(&handle, cell, epoch)?;
        }
        let path = self.db_path(cell, epoch);
        anyhow::ensure!(
            self.ltx_host
                .metadata(&path)
                .is_ok_and(|metadata| metadata.is_file),
            "resident database is missing: {}",
            path.display()
        );
        Ok(())
    }

    /// Enumerate live-named databases. Cached `.evicted` files are separate
    /// and remain under the ordinary cache byte limit.
    pub fn local_cells(&self) -> Vec<celld_logic::LocalCell> {
        let mut cells = Vec::new();
        let filesystem = self.ltx_host.filesystem();
        let Ok(cell_dirs) = filesystem.read_dir(&self.watch) else {
            return cells;
        };
        for cell_dir in cell_dirs {
            if !cell_dir.is_dir {
                continue;
            }
            let Some(cell) = cell_dir.file_name.to_str() else {
                continue;
            };
            cells.extend(self.local_epochs(cell));
        }
        cells.sort();
        cells.dedup();
        cells
    }

    /// The epochs of one cell that hold a database on disk, live or preserved.
    fn local_epochs(&self, cell: &str) -> Vec<celld_logic::LocalCell> {
        let filesystem = self.ltx_host.filesystem();
        let Ok(epochs) = filesystem.read_dir(&self.watch.join(cell).join("ltx")) else {
            return Vec::new();
        };
        let mut found = Vec::new();
        for epoch_dir in epochs {
            let Some(epoch) = epoch_dir
                .file_name
                .to_str()
                .and_then(|name| name.strip_prefix('e'))
                .and_then(|epoch| epoch.parse::<u64>().ok())
            else {
                continue;
            };
            let is_file = |name: &str| {
                filesystem
                    .metadata(&epoch_dir.path.join(name))
                    .is_ok_and(|metadata| metadata.is_file)
            };
            // `.evicted` is what an eviction preserves; `.hibernated`
            // is the pre-2026-08-05 name of the same copy.
            let live = is_file("db.sqlite");
            if live || is_file("db.evicted") || is_file("db.hibernated") {
                found.push(celld_logic::LocalCell {
                    id: cell.to_owned(),
                    epoch,
                    live,
                });
            }
        }
        found
    }

    /// List an epoch as held until the guard drops, so a prune leaves its
    /// directory alone. Taken before a handle leaves `cells` or a directory is
    /// created, under the gate an install takes, so no check sees a gap.
    fn hold_epoch(&self, cell: &str, epoch: u64) -> ActivatingGuard<'_> {
        let key = (cell.to_string(), epoch);
        {
            let _close_gate = self.replica_close_gate.lock().unwrap();
            *self
                .activating
                .lock()
                .unwrap()
                .entry(key.clone())
                .or_default() += 1;
        }
        ActivatingGuard {
            gate: &self.replica_close_gate,
            keys: &self.activating,
            key,
        }
    }

    /// Delete the live-named epoch directories of `cell` below `keep_epoch`.
    ///
    /// A newer epoch supersedes them: ownership has moved on, so a later
    /// activation restores from the bucket and never reads an older live image.
    /// An epoch goes only when the bucket already holds the lowest and the
    /// newest transaction its local L0 files name, the same fail-closed
    /// question an eviction asks, so a directory with rows the bucket lacks
    /// stays for recovery.
    /// Never touched: an epoch whose activation has begun, one this process
    /// holds a handle for, one whose replica is still closing, and any
    /// directory that holds only a preserved `.evicted` copy (the next epoch's
    /// local base). Best-effort: a failure is logged and skipped, since a
    /// leftover directory costs disk, never correctness. Returns how many
    /// directories were removed.
    pub async fn prune_superseded_epochs(&self, cell: &str, keep_epoch: u64) -> usize {
        let mut pruned = 0;
        for local in self.local_epochs(cell) {
            // Shutdown waits for this task group, so stop before the next
            // bucket round trip.
            if self.stop.is_stopped() {
                break;
            }
            if !local.live || local.epoch >= keep_epoch {
                continue;
            }
            let key = (cell.to_owned(), local.epoch);
            if self.prune_uncovered.lock().unwrap().contains(&key) {
                continue;
            }
            let Some((low, high)) = self.local_l0_span(cell, local.epoch) else {
                continue;
            };
            // Both ends, as a heuristic: the lowest and highest local
            // transactions being in the bucket is weaker evidence than a
            // contiguous chain, and a missing object between them is not
            // detected. The newer epoch having taken over is what makes the
            // older live image unneeded.
            // Only a definite "not covered" is remembered. A bucket error says
            // nothing about the epoch: it is skipped now and asked about again
            // at the next prune, and is never taken as covered.
            let mut covered = true;
            let mut uncovered = false;
            for txid in [low, high] {
                match self.epoch_coverage(cell, local.epoch, txid, None).await {
                    Ok(true) => {}
                    Ok(false) => {
                        uncovered = true;
                        break;
                    }
                    Err(_) => covered = false,
                }
            }
            if uncovered {
                self.prune_uncovered.lock().unwrap().insert(key);
                continue;
            }
            if !covered {
                continue;
            }
            if self.remove_if_unheld(cell, local.epoch).await {
                pruned += 1;
            }
        }
        if pruned > 0 {
            info!(
                event = "ltx_epoch_prune",
                cell, keep_epoch, pruned, "removed superseded live-named epoch directories"
            );
        }
        pruned
    }

    /// The lowest and highest transactions the local L0 files of an epoch
    /// name, or `None` when there are none or they cannot be read.
    fn local_l0_span(&self, cell: &str, epoch: u64) -> Option<(u64, u64)> {
        let meta = Db::meta_path_for_path(self.db_path(cell, epoch));
        let dir = celld_ltx::ltx_level_dir(&meta.to_string_lossy(), 0);
        let entries = self.ltx_host.read_dir(Path::new(&dir)).ok()?;
        entries
            .iter()
            .filter(|entry| !entry.is_dir)
            .filter_map(|entry| {
                celld_ltx::ltx::parse_filename(&entry.file_name.to_string_lossy())
                    .ok()
                    .map(|(min, max)| (min.0, max.0))
            })
            .fold(None, |span, (min, max)| match span {
                None => Some((min, max)),
                Some((low, high)) => Some((low.min(min), high.max(max))),
            })
    }

    /// Remove one epoch directory unless an activation, a removal or a handle
    /// holds it. The check and the claim share the gate an install takes, so
    /// nothing can begin or install in between; the delete itself runs on the
    /// blocking pool with the gate released, under the claim.
    async fn remove_if_unheld(&self, cell: &str, epoch: u64) -> bool {
        let key = (cell.to_owned(), epoch);
        let db = self.db_path(cell, epoch);
        let Some(parent) = db.parent().map(Path::to_path_buf) else {
            return false;
        };
        let _claim = {
            let _close_gate = self.replica_close_gate.lock().unwrap();
            if self.activating.lock().unwrap().contains_key(&key)
                || self.pruning.lock().unwrap().contains(&key)
                || self.cells.lock().unwrap().contains_key(&key)
                || self.stopped_cells.lock().unwrap().contains_key(&key)
            {
                return false;
            }
            self.pruning.lock().unwrap().insert(key.clone());
            PruningGuard {
                gate: &self.replica_close_gate,
                keys: &self.pruning,
                key,
            }
        };
        // The listing that chose this epoch is older than the claim: a
        // directory that lost its live image or gained a preserved copy since
        // is no longer a plain superseded image.
        let filesystem = self.ltx_host.filesystem();
        let is_file = |path: &Path| filesystem.metadata(path).is_ok_and(|m| m.is_file);
        if !is_file(&db) || is_file(&evicted_path(&db)) {
            return false;
        }
        let host = self.ltx_host.clone();
        let removed = asyncrt::blocking(move || host.remove_dir_all(&parent)).await;
        match removed {
            Ok(Ok(())) => {
                let mut preserved = self.preserved.lock().expect("preserved cache poisoned");
                preserved.forget(&evicted_path(&db));
                preserved.forget(&db.with_extension("hibernated"));
                true
            }
            Ok(Err(error)) => {
                warn!(cell, epoch, %error, "superseded epoch prune failed");
                false
            }
            Err(error) => {
                warn!(cell, epoch, %error, "superseded epoch prune task failed");
                false
            }
        }
    }

    /// Sweep every cell with several live-named epochs, keeping the newest.
    /// It runs once, after the node's lease is installed (so boot recovery of
    /// the predecessor's log is over and the reload inventory has been read),
    /// never from the constructor. A clean reload already pruned to its exact
    /// resident set, so the sweep finds nothing there.
    pub async fn prune_superseded_epochs_all(&self) -> usize {
        let mut newest: BTreeMap<String, u64> = BTreeMap::new();
        for local in self.local_cells().into_iter().filter(|local| local.live) {
            let epoch = newest.entry(local.id).or_insert(local.epoch);
            *epoch = (*epoch).max(local.epoch);
        }
        let mut pruned = 0;
        for (cell, epoch) in &newest {
            if self.stop.is_stopped() {
                break;
            }
            pruned += self.prune_superseded_epochs(cell, *epoch).await;
        }
        pruned
    }

    /// Prune the cell's older epochs in the background, after an activation
    /// has returned, so a wake never waits on the bucket for them.
    pub fn spawn_prune_superseded(self: &Arc<Self>, cell: &str, epoch: u64) {
        let repl = self.clone();
        let cell = cell.to_owned();
        self.tasks.spawn_owned("ltx_epoch_prune", async move {
            repl.prune_superseded_epochs(&cell, epoch).await;
        });
    }

    /// Start the boot sweep in the background, once per process.
    pub fn spawn_boot_epoch_sweep(self: &Arc<Self>) {
        if self.boot_swept.swap(true, Ordering::SeqCst) {
            return;
        }
        let repl = self.clone();
        self.tasks.spawn_owned("ltx_epoch_boot_sweep", async move {
            repl.prune_superseded_epochs_all().await;
        });
    }

    /// The activations that have not finished: each holds the read side of the
    /// reload gate until it does.
    fn activations_in_flight(&self) -> Vec<(String, u64)> {
        self.activating.lock().unwrap().keys().cloned().collect()
    }

    /// Shut the activation gate, as a clean reload prepares before it closes
    /// the resident set. It waits for every activation in flight to write its
    /// last page, and a later activation is refused (see `reload_gate`).
    async fn close_activations_for_reload(&self) {
        let waiting = self.activations_in_flight();
        if !waiting.is_empty() {
            info!(
                event = "clean_reload_waits_for_activations",
                activations = ?waiting,
                "a clean reload waits for the activations in flight to finish"
            );
        }
        *self.reload_gate.write().await = true;
    }

    /// Prepare a clean reload: shut the activation gate first, so that no
    /// activation is in flight or starts while `stop` closes the resident set,
    /// then prune. The prune lists every database an activation opened.
    pub async fn prepare_for_reload<F, Fut>(
        &self,
        keep: &std::collections::BTreeSet<(String, u64)>,
        stop: F,
    ) -> anyhow::Result<usize>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<()>>,
    {
        self.close_activations_for_reload().await;
        stop().await?;
        self.prune_stale_live(keep)
    }

    /// Delete stale live-named epochs after the runtime has identified and
    /// closed its exact resident set. Remote replicas remain authoritative.
    ///
    /// A clean reload goes through `prepare_for_reload`, which closes the
    /// activation gate first.
    pub fn prune_stale_live(
        &self,
        keep: &std::collections::BTreeSet<(String, u64)>,
    ) -> anyhow::Result<usize> {
        let stale: Vec<_> = self
            .local_cells()
            .into_iter()
            .filter(|cell| cell.live && !keep.contains(&(cell.id.clone(), cell.epoch)))
            .collect();
        for cell in &stale {
            let db = self.db_path(&cell.id, cell.epoch);
            if let Some(parent) = db.parent() {
                // A background prune may have removed it already.
                match self.ltx_host.remove_dir_all(parent) {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    other => other?,
                }
                let mut preserved = self.preserved.lock().expect("preserved cache poisoned");
                preserved.forget(&evicted_path(&db));
                preserved.forget(&db.with_extension("hibernated"));
            }
        }
        let remaining: std::collections::BTreeSet<_> = self
            .local_cells()
            .into_iter()
            .map(|cell| (cell.id, cell.epoch))
            .collect();
        anyhow::ensure!(
            &remaining == keep,
            "clean reload inventory mismatch after pruning: expected {}, found {}",
            keep.len(),
            remaining.len()
        );
        Ok(stale.len())
    }

    /// There is no external process, so the in-process replicator is healthy while celld runs.
    pub fn process_status(&self) -> std::io::Result<Option<std::process::ExitStatus>> {
        Ok(None)
    }
}

/// A capture of `handle` failed. One that found the log no longer continuing
/// the captured position (`ContinuityBreak`) wrote nothing, will find the same
/// next time, and means the open database holds less than what was captured:
/// the cell is marked, the waiters fail at once, no loop captures it again, the
/// failure is counted and logged, and the core is told to stop the cell and
/// restore it from the bucket.
fn capture_failed(handle: &Cell, error: &celld_ltx::Error) {
    if !matches!(error, celld_ltx::Error::ContinuityBreak(_)) {
        return;
    }
    // The flag first: a waiter that wakes reads it.
    let first = !handle.continuity_broken.swap(true, Ordering::SeqCst);
    handle.ready.notify_waiters();
    if !first {
        return;
    }
    let (cell, epoch) = &handle.identity;
    crate::storage_counters::capture_refused();
    tracing::error!(
        event = "capture_refused",
        %cell,
        epoch,
        %error,
        "a capture would have replaced the captured position by a state that holds less; \
         nothing was uploaded and the cell will restart from the bucket"
    );
    // A facet is no cell of the core, which knows its root: the root stops
    // with it, at the epoch they share.
    crate::host_channels::report_capture_refused(root_of_stream(cell).to_string(), *epoch);
}

/// The cell of the core that a replication stream belongs to: a facet's
/// stream is nested under its root's (`<root>/facets/<hash>`) and lives and
/// dies at its epoch.
fn root_of_stream(stream: &str) -> &str {
    stream.split("/facets/").next().unwrap_or(stream)
}

/// A stop that failed because a capture was refused cannot succeed by being
/// retried: it ends the retries (`ProofRefused`) and the core resets the cell.
fn refusal_or(handle: &Cell, error: anyhow::Error) -> anyhow::Error {
    if handle.continuity_broken.load(Ordering::SeqCst) {
        anyhow::Error::new(crate::replication::ProofRefused {
            cell: handle.identity.0.clone(),
            epoch: handle.identity.1,
        })
    } else {
        error
    }
}

/// How a stream that has left the replicator ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ending {
    /// Its stop proved the position it held, and closed it.
    Proven,
    /// Its stop discarded it on purpose: the proof had failed, or the stream
    /// never ran, and the acknowledged rows it held are recorded as an
    /// undrained tail for the next activation.
    Discarded,
}

/// What the absence of a stream's handle says about the stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Standing {
    /// The handle is there.
    Resident,
    /// A stop of the stream ended it, and says how.
    Ended(Ending),
    /// Shutdown took the handle without proving it, and without recording the
    /// tail it held. Nothing says the stream is stopped: its acknowledged tail
    /// may be in the node log alone.
    TakenByShutdown,
    /// The replicator never held the stream, or held it only to give it up
    /// before it ran.
    NeverHere,
}

/// How a capture treats a log that no longer matches the last captured file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Capture {
    /// The capture of a write that waits for its proof.
    Ordinary,
    /// The last capture before a database is proven and closed: the log is
    /// also read through its checksum chain (`Db::sync_final`).
    Final,
    /// Only extend the position already captured; a continuity break fails the
    /// capture and writes nothing (`Db::sync_continuing`).
    ContinuingOnly,
}

/// One capture+upload for a cell: advance its durable position on success and
/// wake its waiters. Everything committed before the capture is durable once
/// uploaded, so the target is read before `db.sync`.
///
/// The capture runs under the replica mutex on a blocking thread; the upload
/// runs OFF the mutex. A slow bucket PUT held the lock for its whole round
/// trip, and the log tier's ship capture queued behind it — the lab measured
/// 4-6 s ack spikes at every flush collision. Uploads are idempotent
/// overwrites keyed by TXID, and `syncing` already guarantees one pass per
/// cell, so staging then uploading lock-free is the same protocol
/// `Replica::sync` runs, minus the contention.
///
/// `Some(true)` means success, `Some(false)` means failure, and `None` means
/// that the replica lost its database.
async fn sync_cell(handle: CellHandle, capture: Capture) -> Option<bool> {
    // Tickets taken before the capture: their writes committed before
    // `db.sync` runs, so it captures them. Read before the capture so a
    // ticket taken during the sync is credited by the next one, not this.
    type Staged = (u64, Vec<(u64, Vec<u8>)>);
    let handle_ = handle.clone();
    let staged: Option<Result<Staged, ()>> = asyncrt::blocking(move || {
        let captured = handle_.req_seq.load(Ordering::SeqCst);
        note_capture(&handle_, captured);
        let mut replica = handle_.replica.lock().unwrap();
        let from = replica.as_mut()?.pos().txid.0 + 1;
        let db = replica.as_mut()?.db_mut()?;
        let handoff_pending = handle_.handoff_ticket.load(Ordering::SeqCst)
            > handle_.synced_seq.load(Ordering::SeqCst);
        let capture = if handle_.continuing_only.load(Ordering::SeqCst) {
            Capture::ContinuingOnly
        } else {
            capture
        };
        let synced = match (capture, handoff_pending) {
            (Capture::ContinuingOnly, _) => db.sync_continuing(),
            (Capture::Final, _) | (Capture::Ordinary, true) => db.sync_final(),
            (Capture::Ordinary, false) => db.sync(),
        };
        if let Err(error) = synced {
            warn!(%error, "ltx wal capture failed");
            capture_failed(&handle_, &error);
            return Some(Err(()));
        }
        let dpos = match db.pos() {
            Ok(pos) => pos,
            Err(error) => {
                warn!(%error, "ltx position read failed");
                return Some(Err(()));
            }
        };
        let mut files = Vec::new();
        for txid in from..=dpos.txid.0 {
            match db.read_ltx_file(0, TXID(txid), TXID(txid)) {
                Ok(bytes) => files.push((txid, bytes)),
                Err(error) => {
                    warn!(%error, txid, "read staged l0 failed");
                    return Some(Err(()));
                }
            }
        }
        Some(Ok((captured, files)))
    })
    .await
    .unwrap_or(Some(Err(())));
    let (captured, files) = match staged {
        None => return None,
        Some(Err(())) => {
            handle.ready.notify_waiters();
            return Some(false);
        }
        Some(Ok(staged)) => staged,
    };
    let last = files.last().map(|(txid, _)| *txid);
    // A paced fleet normally keeps this tail in node bundles instead of the
    // per-cell prefix. A handoff must materialize that prefix before it can
    // delete the local copy, but one PUT per transaction makes the drain cost
    // grow with the hot cell's lifetime. Fold the contiguous tail exactly as
    // dead-node recovery does, so the durability cut has one remote write.
    // A malformed or discontinuous tail keeps the conservative per-row path.
    let merged = LtxRepl::merge_l0_rows(&files);
    let uploads: Vec<(u64, u64, &[u8])> = match (files.first(), files.last(), merged.as_ref()) {
        (Some((min_txid, _)), Some((max_txid, _)), Some(bytes)) => {
            vec![(*min_txid, *max_txid, bytes.as_slice())]
        }
        _ => files
            .iter()
            .map(|(txid, bytes)| (*txid, *txid, bytes.as_slice()))
            .collect(),
    };
    for (min_txid, max_txid, bytes) in &uploads {
        if let Some(compaction) = &handle.compaction {
            compaction
                .pending_bytes
                .fetch_add(bytes.len() as u64, Ordering::SeqCst);
        }
        if let Err(error) = handle
            .client
            .write_ltx_file(0, TXID(*min_txid), TXID(*max_txid), bytes)
            .await
        {
            warn!(%error, min_txid, max_txid, "ltx upload failed");
            handle
                .last_sync_ms
                .store(asyncrt::wall_ms().max(0) as u64, Ordering::SeqCst);
            handle.ready.notify_waiters();
            return Some(false);
        }
        // The PUT acked: journal the key so the eviction trim can delete this
        // L0 from the journal alone, with no LIST.
        note_epoch_upload(&handle, 0, *min_txid, *max_txid);
    }
    if let Some((min_txid, max_txid, _)) = uploads.last() {
        *handle.last_percell_file.lock().unwrap() = Some((*min_txid, *max_txid));
    }
    if let Some(last) = last {
        // Advance the replica's uploaded watermark; `syncing` serializes
        // passes, so nothing else moved it meanwhile.
        // A close can win after staging, so credit only a still-open replica.
        // The durable watermark remains valid when the replica is closed.
        if let Some(replica) = handle.replica.lock().unwrap().as_mut() {
            replica.seed_pos(Pos::new(TXID(last), 0));
        }
        credit_percell_upload(&handle, last);
    }
    handle.synced_seq.fetch_max(captured, Ordering::SeqCst);
    maybe_queue_compaction(&handle, handle.durable_txid.load(Ordering::SeqCst));
    handle
        .last_sync_ms
        .store(asyncrt::wall_ms().max(0) as u64, Ordering::SeqCst);
    note_proof(&handle);
    handle.ready.notify_waiters();
    Some(true)
}

/// Delete the local L0 files an L1 fold through `folded` has covered, so a
/// resident cell's L0 directory stops growing with every sync.
///
/// Three local readers resume from a watermark and read `<txid>-<txid>` L0
/// files above it: the per-cell capture from the replica's position, the
/// bundle loop from the durable watermark, and the ship loop from the submitted
/// watermark. The fold can cover rows that only a bundle holds, so `folded`
/// alone is not a safe bound. Deleting through the lowest of the fold, the
/// replica's position and the durable watermark keeps every row a local reader
/// can still ask for, and the newest file always stays. A closed replica, a
/// halted compaction (a handoff snapshot is reading the quiesced image) and
/// any failure leave the files alone: a leftover file costs inodes, never
/// correctness.
async fn retain_local_l0(handle: &CellHandle, folded: u64) {
    let Some(compaction) = &handle.compaction else {
        return;
    };
    let (host, meta) = (compaction.host.clone(), compaction.local_path.clone());
    let owned = handle.clone();
    let result = asyncrt::blocking(move || {
        let compaction = owned.compaction.as_ref()?;
        if compaction.halted() {
            return None;
        }
        // Held across the delete, so a capture cannot interleave with it.
        let replica = owned.replica.lock().unwrap();
        let through = folded
            .min(replica.as_ref()?.pos().txid.0)
            .min(owned.durable_txid.load(Ordering::SeqCst));
        let deleted = celld_ltx::Db::retain_l0_through(&host, &meta, TXID(through));
        Some((through, deleted))
    })
    .await;
    let Ok(Some((through, deleted))) = result else {
        return;
    };
    let Some(compaction) = &handle.compaction else {
        return;
    };
    match deleted {
        Ok((0, _)) => {}
        Ok((deleted, _)) => info!(
            event = "ltx_l0_retention",
            cell = %compaction.cell,
            epoch = compaction.epoch,
            deleted,
            through,
            "deleted compacted local L0 files"
        ),
        Err(error) => warn!(
            cell = %compaction.cell,
            epoch = compaction.epoch,
            %error,
            "local L0 retention failed"
        ),
    }
}

fn maybe_queue_compaction(handle: &CellHandle, durable_txid: u64) {
    let Some(compaction) = &handle.compaction else {
        return;
    };
    let due_by_txids = durable_txid
        .saturating_sub(compaction.compacted_txid.load(Ordering::SeqCst))
        >= compaction.min_txids;
    let due_by_bytes = compaction.pending_bytes.load(Ordering::SeqCst) >= compaction.min_bytes;
    if due_by_txids || due_by_bytes {
        enqueue_compaction(handle, "threshold");
    }
}

/// Queues one round regardless of the thresholds, behind the same
/// cancellation, backoff and single-flight guards as a threshold round.
fn enqueue_compaction(handle: &CellHandle, trigger: &'static str) {
    let Some(compaction) = &handle.compaction else {
        return;
    };
    if compaction.halted()
        || asyncrt::mono_ms() < compaction.retry_after_ms.load(Ordering::SeqCst)
        || compaction
            .queued
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
    {
        return;
    }
    if compaction
        .queue
        .send(CompactionWork {
            cell: Arc::downgrade(handle),
            queued_at_mono_ms: asyncrt::mono_ms(),
            trigger,
        })
        .is_err()
    {
        compaction.queued.store(false, Ordering::SeqCst);
    }
}

fn cancel_compaction(handle: &CellHandle) {
    let Some(compaction) = &handle.compaction else {
        return;
    };
    compaction.cancelled.store(true, Ordering::SeqCst);
    compaction.cancel.notify_waiters();
}

fn start_compaction_loop(
    config: CompactionConfig,
    tasks: TaskGroup,
) -> mpsc::UnboundedSender<CompactionWork> {
    let (queue, mut work) = mpsc::unbounded_channel::<CompactionWork>();
    let slots = Arc::new(Semaphore::new(config.concurrency));
    let stop = tasks.stop_token();
    tasks
        .clone()
        .spawn_owned("ltx_compaction_dispatcher", async move {
            loop {
                let next = asyncrt::select_biased! {
                    "a stop signal that ties queued compaction work starts no new worker";
                    _ = stop.stopped() => break,
                    next = work.recv() => next,
                };
                let Some(work) = next else { break };
                let permit = asyncrt::select_biased! {
                    "a stop signal that ties slot acquisition starts no new compaction";
                    _ = stop.stopped() => break,
                    permit = slots.clone().acquire_owned() => permit,
                };
                let Ok(permit) = permit else {
                    break;
                };
                let Some(cell) = work.cell.upgrade() else {
                    continue;
                };
                let requeues = tasks.clone();
                tasks.spawn_owned("ltx_compaction_worker", async move {
                    let _permit = permit;
                    compact_cell(
                        cell,
                        work.queued_at_mono_ms,
                        work.trigger,
                        true,
                        Some(requeues),
                    )
                    .await;
                });
            }
        });
    queue
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompactionOutcome {
    Advanced,
    Current,
    Failed,
    Cancelled,
}

async fn compact_cell(
    handle: CellHandle,
    queued_at_mono_ms: u64,
    trigger: &'static str,
    cancellable: bool,
    requeues: Option<TaskGroup>,
) -> CompactionOutcome {
    let Some(compaction) = &handle.compaction else {
        return CompactionOutcome::Current;
    };
    let cancelled = compaction.cancel.notified();
    tokio::pin!(cancelled);
    if cancellable && compaction.halted() {
        compaction.queued.store(false, Ordering::SeqCst);
        return CompactionOutcome::Cancelled;
    }
    let _run = compaction.run.lock().await;
    if cancellable && compaction.halted() {
        compaction.queued.store(false, Ordering::SeqCst);
        return CompactionOutcome::Cancelled;
    }

    let source_position = || {
        (
            handle.durable_txid.load(Ordering::SeqCst),
            handle.percell_txid.load(Ordering::SeqCst),
        )
    };
    let source_at_start = source_position();
    let queue_ms = asyncrt::mono_ms().saturating_sub(queued_at_mono_ms);
    let started = asyncrt::mono_ms();
    // The run lock keeps the snapshot stable through listing and every row
    // open. The next round must see bundles published since this one began.
    *compaction.fetcher.rows.lock().await = None;
    let compactor = ReplicaCompactor::new(&compaction.client)
        .with_host(compaction.host.clone())
        .with_verification(true)
        .with_local_path(&compaction.local_path)
        .with_limits(COMPACTION_MAX_FILES, COMPACTION_MAX_INPUT_BYTES)
        .with_base(TXID(compaction.base_txid));
    let result = {
        let worker = compactor.compact_with_progress(1);
        tokio::pin!(worker);
        if cancellable {
            asyncrt::select_biased! {
                "a cancellation that ties compaction completion discards the cancelled round";
                _ = &mut cancelled => None,
                result = &mut worker => Some(result),
            }
        } else {
            Some(worker.as_mut().await)
        }
    };

    *compaction.fetcher.rows.lock().await = None;
    let outcome = match result {
        Some(Ok(CompactionResult {
            output: Some(output),
            ..
        })) => {
            let info = output.info;
            compaction
                .compacted_txid
                .store(info.max_txid.0, Ordering::SeqCst);
            // The fold consumed the tail it saw; bytes that landed during it
            // count toward the next one only approximately, which delays it
            // by at most one window.
            compaction.pending_bytes.store(0, Ordering::SeqCst);
            // The L1 PUT acked inside the round: journal the key so the
            // eviction trim can delete it from the journal alone. The trim
            // filter keeps only keys the handoff snapshot supersedes.
            note_epoch_upload(&handle, info.level, info.min_txid.0, info.max_txid.0);
            retain_local_l0(&handle, info.max_txid.0).await;
            info!(
                event = "ltx_compaction",
                trigger,
                cell = %compaction.cell,
                epoch = compaction.epoch,
                source_level = 0,
                destination_level = info.level,
                min_txid = info.min_txid.0,
                max_txid = info.max_txid.0,
                input_objects = output.input_files,
                input_bytes = output.input_bytes,
                local_input_objects = output.local_input_files,
                remote_input_objects = output.input_files - output.local_input_files,
                output_bytes = info.size,
                queue_ms,
                elapsed_ms = asyncrt::mono_ms().saturating_sub(started),
                result = "ok",
                "compacted an additive LTX level"
            );
            CompactionOutcome::Advanced
        }
        Some(Ok(CompactionResult {
            covered_txid,
            output: None,
        })) => {
            compaction
                .compacted_txid
                .store(covered_txid.0, Ordering::SeqCst);
            info!(
                event = "ltx_compaction",
                trigger,
                cell = %compaction.cell,
                epoch = compaction.epoch,
                source_level = 0,
                destination_level = 1,
                queue_ms,
                elapsed_ms = asyncrt::mono_ms().saturating_sub(started),
                result = "no_work",
                max_txid = covered_txid.0,
                "the additive LTX level has no visible source tail"
            );
            CompactionOutcome::Current
        }
        Some(Err(error)) => {
            warn!(
                event = "ltx_compaction",
                trigger,
                cell = %compaction.cell,
                epoch = compaction.epoch,
                source_level = 0,
                destination_level = 1,
                queue_ms,
                elapsed_ms = asyncrt::mono_ms().saturating_sub(started),
                result = "error",
                %error,
                "additive LTX compaction failed"
            );
            CompactionOutcome::Failed
        }
        None => {
            info!(
                event = "ltx_compaction",
                trigger,
                cell = %compaction.cell,
                epoch = compaction.epoch,
                source_level = 0,
                destination_level = 1,
                queue_ms,
                elapsed_ms = asyncrt::mono_ms().saturating_sub(started),
                result = "cancelled",
                "cancelled an additive LTX compaction"
            );
            CompactionOutcome::Cancelled
        }
    };
    let failure_pause = if outcome == CompactionOutcome::Failed {
        let failures = compaction.failures.fetch_add(1, Ordering::SeqCst);
        let pause = Duration::from_secs((30u64 << failures.min(4)).min(300));
        compaction.retry_after_ms.store(
            asyncrt::mono_ms().saturating_add(pause.as_millis() as u64),
            Ordering::SeqCst,
        );
        Some(pause)
    } else {
        compaction.failures.store(0, Ordering::SeqCst);
        compaction.retry_after_ms.store(0, Ordering::SeqCst);
        None
    };
    // Publish the delay before admitting another ship-triggered attempt.
    compaction.queued.store(false, Ordering::SeqCst);

    // A no-work result proves coverage only through the sources that the
    // overlay can see, which can end below durable_txid. Self-requeueing
    // would spin on the same empty listing. Preserve a publication that raced
    // this attempt: its queue request can lose the queued CAS. Read its two
    // watermarks after clearing queued, so a later publisher queues itself.
    // A failed round schedules its own retry after the backoff, so a cell
    // with no later ship round still retries.
    let requeue = match outcome {
        CompactionOutcome::Advanced | CompactionOutcome::Failed => true,
        CompactionOutcome::Current => source_position() != source_at_start,
        CompactionOutcome::Cancelled => false,
    };
    // Only the permanent cancel drops the requeue. A handoff pause can lift
    // before the requeue fires, and `enqueue_compaction` re-checks `halted`
    // then, so gating on the pause here would lose a round that completed
    // during an abandoned eviction.
    if requeue && !compaction.cancelled.load(Ordering::SeqCst) {
        // Pace consecutive rounds for one cell: a restart with a large tail
        // otherwise drains back-to-back for minutes. The pause matches the
        // round it follows (capped), so a cell compacts at half duty cycle
        // while the worker slot frees for other cells immediately. The owner
        // retains this delayed task, but the task does not retain the permit.
        let pause = failure_pause.unwrap_or_else(|| {
            Duration::from_millis(asyncrt::mono_ms().saturating_sub(started))
                .min(Duration::from_secs(2))
        });
        let handle_ = Arc::downgrade(&handle);
        let Some(requeues) = requeues else {
            return outcome;
        };
        let stop = requeues.stop_token();
        requeues.spawn_owned("ltx_compaction_requeue", async move {
            asyncrt::select_biased! {
                "a stop signal that ties the requeue pause prevents another compaction round";
                _ = stop.stopped() => return,
                _ = asyncrt::sleep(pause) => {},
            }
            let Some(handle_) = handle_.upgrade() else {
                return;
            };
            let durable_txid = handle_.durable_txid.load(Ordering::SeqCst);
            maybe_queue_compaction(&handle_, durable_txid);
        });
    }
    outcome
}

fn compaction_config_from_env() -> anyhow::Result<Option<CompactionConfig>> {
    // On by default. A mixed fleet must set `0` until every node can read
    // v0.5.2 block objects. An old reader cannot take over a cell after its
    // first L1 publication.
    let enabled = crate::env_vars::flag("CELLD_LTX_COMPACTION", true)?;
    if !enabled {
        return Ok(None);
    }

    let min_txids = crate::env_vars::with_default("CELLD_LTX_COMPACTION_MIN_TXIDS", 256)?;
    let min_mb: u64 = crate::env_vars::with_default("CELLD_LTX_COMPACTION_MIN_MB", 32)?;
    let concurrency = crate::env_vars::with_default("CELLD_LTX_COMPACTIONS", 2)?;
    anyhow::ensure!(
        min_mb > 0 && min_mb << 20 <= COMPACTION_MAX_INPUT_BYTES,
        "CELLD_LTX_COMPACTION_MIN_MB must be between 1 and {}",
        COMPACTION_MAX_INPUT_BYTES >> 20
    );
    anyhow::ensure!(
        min_txids >= 2,
        "CELLD_LTX_COMPACTION_MIN_TXIDS must be at least 2"
    );
    anyhow::ensure!(concurrency > 0, "CELLD_LTX_COMPACTIONS must be positive");
    Ok(Some(CompactionConfig {
        min_txids: min_txids as u64,
        min_bytes: min_mb << 20,
        concurrency,
    }))
}

/// The node's background sync loop: wake on a dirty cell (or a slow tick) and
/// launch a sync for every cell whose committed position runs ahead of its
/// durable one. Each cell's sync is an independent, self-rescheduling task —
/// the loop does *not* wait for the batch to finish — so one slow cell's upload
/// never stalls the others (a cell keeps its own cadence up to the concurrency
/// bound). A cell's writes reported between its syncs still clear on one upload:
/// the batching win, without the cross-cell head-of-line blocking.
async fn sync_loop(
    cells: Arc<Mutex<BTreeMap<(String, u64), CellHandle>>>,
    dirty: Arc<Notify>,
    slots: Arc<Semaphore>,
    registration: Arc<Mutex<RegistrationState>>,
    stop: StopToken,
    sync_tasks: TaskGroup,
    flush_ms: u64,
) {
    loop {
        asyncrt::select_biased! {
            "a stop signal that ties a sync-loop wake prevents another cell scan";
            _ = stop.stopped() => break,
            _ = async {
                asyncrt::select_biased! {
                    "a dirty notification wins a tie with the fallback tick to retain wake order";
                    _ = dirty.notified() => {},
                    _ = asyncrt::sleep(Duration::from_millis(25)) => {},
                }
            } => {},
        }
        if stop.is_stopped() {
            break;
        }
        // The upload-cadence dial. With a healthy shipper installed, acks
        // ride the followers, so uploads become tiering and are PACED: an
        // immediate upload would hold the replica mutex for a bucket round
        // trip and the ship capture would queue behind it, putting the
        // bucket back on the ack path — the lab measured exactly that.
        // Without a shipper (or degraded), uploads run immediately: they
        // are the ack path again.
        let registered = registered_durability(&registration);
        let paced = flush_ms > 0
            && registered
                .as_ref()
                .is_some_and(|targets| targets.shipper.active());
        // With an active bundle sink, the bundle loop owns paced tiering
        // entirely — one PUT per node-flush instead of one per cell. This
        // loop then serves only the unpaced (degraded) mode and the direct
        // sync_wait callers, which are the drain points.
        let bundling = paced
            && registered
                .as_ref()
                .is_some_and(|targets| targets.manager.bundle_active());
        let now = asyncrt::wall_ms().max(0) as u64;
        let work: Vec<CellHandle> = {
            let map = cells.lock().unwrap();
            map.values()
                .filter(|c| {
                    c.req_seq.load(Ordering::SeqCst) > c.synced_seq.load(Ordering::SeqCst)
                        && !c.continuity_broken.load(Ordering::SeqCst)
                        && !bundling
                        && (!paced
                            || now.saturating_sub(c.last_sync_ms.load(Ordering::SeqCst))
                                >= flush_ms)
                })
                .cloned()
                .collect()
        };
        for cell in work {
            // Claim the cell; skip if a sync is already in flight for it.
            if cell
                .syncing
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                continue;
            }
            let slots = slots.clone();
            let dirty = dirty.clone();
            let worker_stop = stop.clone();
            sync_tasks.spawn_owned("ltx_cell_sync", async move {
                // Keep syncing this cell while it stays dirty, rather than
                // notifying the main loop to re-scan every completion — that made
                // the loop wake O(cells) times and starved throughput as cells
                // accumulated. This is not a busy loop: each iteration awaits an
                // object-store upload (~one round-trip). A *failed* sync would
                // not, so it backs off, keeping the only tight iterations the
                // ones that actually uploaded.
                loop {
                    if worker_stop.is_stopped() {
                        break;
                    }
                    let ok = {
                        let _permit = slots.acquire().await;
                        sync_cell(cell.clone(), Capture::Ordinary).await
                    };
                    // Registry removal closes the replica while this owned
                    // task can still own the Cell. A closed slot cannot become
                    // dirty again, so stop instead of retrying it forever.
                    if ok.is_none() || cell.continuity_broken.load(Ordering::SeqCst) {
                        break;
                    }
                    if cell.req_seq.load(Ordering::SeqCst) <= cell.synced_seq.load(Ordering::SeqCst)
                    {
                        break;
                    }
                    // Under pacing, one upload per wake: the next round waits
                    // for the flush interval instead of re-syncing here.
                    if paced {
                        break;
                    }
                    if ok != Some(true) {
                        asyncrt::select_biased! {
                            "a stop signal that ties retry backoff prevents another sync attempt";
                            _ = worker_stop.stopped() => break,
                            _ = asyncrt::sleep(Duration::from_millis(50)) => {},
                        }
                    }
                }
                cell.syncing.store(false, Ordering::SeqCst);
                // A write landing in the clear window is picked up next tick;
                // nudge the loop so it does not wait the full interval.
                if !worker_stop.is_stopped()
                    && cell.req_seq.load(Ordering::SeqCst) > cell.synced_seq.load(Ordering::SeqCst)
                {
                    dirty.notify_one();
                }
            });
        }
    }
}

/// The bundle loop: paced like the per-cell tiering it replaces, but the
/// unit is the node, not the cell. Every dirty cell's captured L0 segments
/// go up as ONE object per flush interval — the Class A collapse — and the
/// per-cell prefixes stay untouched until a drain point needs them. The
/// crediting mirrors sync_cell: `durable_txid` means bucket-covered,
/// whether by a per-cell object or a bundle row; the replica's own
/// position deliberately does NOT advance, so the direct sync_wait drain
/// still knows exactly which frames lack per-cell objects.
async fn bundle_loop(
    cells: Arc<Mutex<BTreeMap<(String, u64), CellHandle>>>,
    registration: Arc<Mutex<RegistrationState>>,
    stop: StopToken,
    flush_ms: u64,
) {
    if flush_ms == 0 {
        return;
    }
    let mut tick = asyncrt::interval(Duration::from_millis(flush_ms));
    tick.set_missed_tick_behavior(asyncrt::MissedTickBehavior::Delay);
    loop {
        asyncrt::select_biased! {
            "a stop signal that ties the bundle tick prevents another bucket flush";
            _ = stop.stopped() => break,
            _ = tick.tick() => {},
        }
        let installed = registered_durability(&registration).map(|targets| targets.manager.clone());
        let Some(active) = installed.filter(|sink| sink.bundle_active()) else {
            continue;
        };
        let work: Vec<((String, u64), CellHandle)> = {
            let map = cells.lock().unwrap();
            map.iter()
                .filter(|(_, cell)| {
                    cell.req_seq.load(Ordering::SeqCst) > cell.synced_seq.load(Ordering::SeqCst)
                        && !cell.continuity_broken.load(Ordering::SeqCst)
                })
                .map(|(key, cell)| (key.clone(), cell.clone()))
                .collect()
        };
        if work.is_empty() {
            continue;
        }
        type Credits = Vec<(CellHandle, u64, u64)>;
        let (entries, credits): (Vec<celld_ltx::bundle::BundleEntry>, Credits) =
            asyncrt::blocking(move || {
                let mut entries = Vec::new();
                let mut credits = Vec::new();
                for ((cell, epoch), handle) in work {
                    let tickets = handle.req_seq.load(Ordering::SeqCst);
                    note_capture(&handle, tickets);
                    let mut replica = handle.replica.lock().unwrap();
                    let Some(db) = managed_db_mut(&mut replica) else {
                        continue;
                    };
                    let synced = if handle.continuing_only.load(Ordering::SeqCst) {
                        db.sync_continuing()
                    } else {
                        db.sync()
                    };
                    if let Err(error) = synced {
                        capture_failed(&handle, &error);
                        continue;
                    }
                    let Ok(pos) = db.pos() else { continue };
                    let from = handle.durable_txid.load(Ordering::SeqCst) + 1;
                    let mut complete = true;
                    for txid in from..=pos.txid.0 {
                        match db.read_ltx_file(0, TXID(txid), TXID(txid)) {
                            Ok(bytes) => entries.push(celld_ltx::bundle::BundleEntry {
                                cell: cell.clone(),
                                cell_epoch: epoch,
                                txid,
                                bytes,
                            }),
                            Err(error) => {
                                warn!(%error, txid, "read staged l0 for bundle failed");
                                complete = false;
                                break;
                            }
                        }
                    }
                    drop(replica);
                    if complete {
                        credits.push((handle, tickets, pos.txid.0));
                    }
                }
                (entries, credits)
            })
            .await
            .unwrap_or_default();
        if credits.is_empty() {
            continue;
        }
        let count = entries.len();
        if entries.is_empty() || active.put_bundle(entries).await {
            if count > 0 {
                info!(
                    event = "log_bundle_flush",
                    entries = count,
                    cells = credits.len(),
                    "flushed a bundle"
                );
            }
            for (handle, tickets, position) in credits {
                handle.durable_txid.fetch_max(position, Ordering::SeqCst);
                handle.synced_seq.fetch_max(tickets, Ordering::SeqCst);
                handle
                    .last_sync_ms
                    .store(asyncrt::wall_ms().max(0) as u64, Ordering::SeqCst);
                // Bundle credits also queue the overlay compactor.
                maybe_queue_compaction(&handle, position);
                note_proof(&handle);
                handle.ready.notify_waiters();
            }
        }
    }
}

/// The log tier's group-commit loop, `sync_loop`'s fleet twin: wake on a
/// gate ticket, capture every dirty cell's new L0 segments in one blocking
/// pass, ship them as one batch, and credit the tickets the capture covered.
/// Ordered member lanes keep each follower's pipelined fragment contiguous,
/// and nothing on this path waits for the bucket.
/// Advance a lap clock and return the elapsed microseconds — the ship
/// loop's closed-book accounting primitive: every await and every stretch
/// of work between two laps lands in exactly one bucket, so the buckets
/// plus the residual sum to the loop's wall time.
fn lap_us(lap: &mut u64) -> u64 {
    let now = asyncrt::mono_us();
    let delta = now.saturating_sub(*lap);
    *lap = now;
    delta
}

async fn ship_loop(
    cells: Arc<Mutex<BTreeMap<(String, u64), CellHandle>>>,
    dirty_ship: Arc<Notify>,
    registration: Arc<Mutex<RegistrationState>>,
    stop: StopToken,
    group_commit_ms: u64,
) {
    // The truncation ledger is a core decision
    // (celld_logic::log_tier::ShipLedger): outstanding batches carry the
    // cells and top TXIDs, a batch is covered once every cell's durable
    // position passes its top TXID — bundle credits do this within a
    // flush interval — and the covered watermark rides the next append as
    // the followers' truncate_to. This is what bounds follower disks, and
    // the ledger's epoch reset is what keeps a stale watermark from
    // truncating a fresh fragment.
    let mut ledger: celld_logic::log_tier::ShipLedger<ShipBatch> =
        celld_logic::log_tier::ShipLedger::default();
    // Rounds in flight, completed strictly in submission order. A later
    // round's ack waits here until every earlier round has credited or
    // failed, so a gate never releases past an unresolved earlier round.
    let mut inflight: futures_util::stream::FuturesOrdered<
        std::pin::Pin<Box<dyn std::future::Future<Output = ShipRound> + Send>>,
    > = futures_util::stream::FuturesOrdered::new();
    let mut current: Option<Arc<dyn Shipper>> = None;
    let mut current_epoch = None;
    let mut last_submit = asyncrt::mono_ms();
    const CAPTURE_WORKERS: usize = 8;
    // The loop's own time ledger: idle (nothing to do), stall (admission
    // or depth closed, waiting on a round), apply, scan, capture wall,
    // submit. Emitted cumulatively about once a second; wall minus the
    // sum is the loop's untracked residual and must stay small.
    let mut lap = asyncrt::mono_us();
    let (mut idle_us, mut stall_us, mut apply_us, mut scan_us) = (0_u64, 0_u64, 0_u64, 0_u64);
    let (mut group_us, mut capture_us, mut submit_us) = (0_u64, 0_u64, 0_u64);
    let mut loop_rounds = 0_u64;
    let mut ledger_emit = asyncrt::mono_us();
    'shipping: loop {
        if asyncrt::mono_us().saturating_sub(ledger_emit) >= 1_000_000 {
            info!(
                event = "log_ship_loop",
                wall_us = asyncrt::mono_us().saturating_sub(ledger_emit),
                idle_us,
                stall_us,
                apply_us,
                scan_us,
                group_us,
                capture_us,
                submit_us,
                rounds = loop_rounds,
                "ship loop time ledger"
            );
            ledger_emit = asyncrt::mono_us();
            idle_us = 0;
            stall_us = 0;
            apply_us = 0;
            scan_us = 0;
            group_us = 0;
            capture_us = 0;
            submit_us = 0;
            loop_rounds = 0;
        }
        if inflight.is_empty() {
            let _ = lap_us(&mut lap);
            asyncrt::select_biased! {
                "a stop signal that ties an idle ship-loop wake prevents another scan";
                _ = stop.stopped() => break 'shipping,
                _ = async {
                    asyncrt::select_biased! {
                        "a dirty notification wins a tie with the fallback tick to retain wake order";
                        _ = dirty_ship.notified() => {},
                        _ = asyncrt::sleep(Duration::from_millis(25)) => {},
                    }
                } => {},
            }
            idle_us += lap_us(&mut lap);
        } else {
            let depth = current
                .as_ref()
                .map_or(1, |shipper| shipper.pipeline().max(1));
            let admitted = current.as_ref().is_none_or(|shipper| shipper.admit());
            if inflight.len() >= depth || !admitted {
                let _ = lap_us(&mut lap);
                let round = asyncrt::select_biased! {
                    "a stop signal that ties a completed ship round prevents another ledger update";
                    _ = stop.stopped() => break 'shipping,
                    round = futures_util::StreamExt::next(&mut inflight) => round,
                };
                stall_us += lap_us(&mut lap);
                if let Some(round) = round {
                    if !apply_round(&mut ledger, round) {
                        inflight = futures_util::stream::FuturesOrdered::new();
                        reset_submitted(&cells);
                    }
                }
                apply_us += lap_us(&mut lap);
                continue;
            }
            let _ = lap_us(&mut lap);
            let event = asyncrt::select_biased! {
                "a stop signal that ties active shipping work ends the ship loop first";
                _ = stop.stopped() => break 'shipping,
                event = async {
                    asyncrt::select_biased! {
                        "a completed ship round wins a tie so its ordered ledger update runs first";
                        round = futures_util::StreamExt::next(&mut inflight) => {
                            futures_util::future::Either::Left(round)
                        },
                        _ = async {
                            asyncrt::select_biased! {
                                "a dirty notification wins a tie with the fallback tick to retain wake order";
                                _ = dirty_ship.notified() => {},
                                _ = asyncrt::sleep(Duration::from_millis(25)) => {},
                            }
                        } => futures_util::future::Either::Right(()),
                    }
                } => event,
            };
            idle_us += lap_us(&mut lap);
            if let futures_util::future::Either::Left(round) = event {
                if let Some(round) = round {
                    if !apply_round(&mut ledger, round) {
                        inflight = futures_util::stream::FuturesOrdered::new();
                        reset_submitted(&cells);
                    }
                }
                apply_us += lap_us(&mut lap);
                continue;
            }
        }
        // Producer grouping shares a transaction within one Queue. This wait
        // also gathers writes from different Queues into one fleet capture.
        // Only pending Queue writes trigger it; other cell classes alone do
        // not add the wait. This preliminary scan is only a delay decision;
        // the authoritative work and shipper epoch are read after the wait.
        let queue_pending = if group_commit_ms == 0 {
            false
        } else {
            let map = cells.lock().unwrap();
            map.iter().any(|((cell, _), handle)| {
                cell.split_once(':')
                    .is_some_and(|(class, _)| class == crate::deploy::QUEUE_CLASS)
                    && {
                        let req = handle.req_seq.load(Ordering::SeqCst);
                        req > handle.submitted_seq.load(Ordering::SeqCst)
                            && req > handle.synced_seq.load(Ordering::SeqCst)
                    }
            })
        };
        if queue_pending {
            let _ = lap_us(&mut lap);
            asyncrt::select_biased! {
                "a stop signal that ties the group-commit window prevents another capture";
                _ = stop.stopped() => break 'shipping,
                _ = asyncrt::sleep(Duration::from_millis(group_commit_ms)) => {},
            }
            group_us += lap_us(&mut lap);
        }
        let installed = registered_durability(&registration).map(|targets| targets.shipper.clone());
        let Some(active) = installed.filter(|shipper| shipper.active()) else {
            // The shipper is gone or degraded: outstanding rounds can never
            // credit under it, so they die uncredited — conservative, the
            // gates ride the bucket proof.
            if !inflight.is_empty() {
                inflight = futures_util::stream::FuturesOrdered::new();
                reset_submitted(&cells);
            }
            current = None;
            current_epoch = None;
            continue;
        };
        let capture_epoch = active.epoch();
        if current_epoch != Some(capture_epoch) {
            // An ensemble swap orphans the old shipper's rounds: their
            // credits belong to the retired epoch and must not apply.
            if !inflight.is_empty() {
                inflight = futures_util::stream::FuturesOrdered::new();
                reset_submitted(&cells);
            }
            current = Some(active.clone());
            current_epoch = Some(capture_epoch);
        }
        ledger.observe_epoch(capture_epoch);
        let work: Vec<((String, u64), CellHandle)> = {
            let map = cells.lock().unwrap();
            map.iter()
                .filter(|(_, cell)| {
                    let req = cell.req_seq.load(Ordering::SeqCst);
                    req > cell.submitted_seq.load(Ordering::SeqCst)
                        && req > cell.synced_seq.load(Ordering::SeqCst)
                        && !cell.continuity_broken.load(Ordering::SeqCst)
                })
                .map(|(key, cell)| (key.clone(), cell.clone()))
                .collect()
        };
        scan_us += lap_us(&mut lap);
        if work.is_empty() && !crate::session::marks_pending() {
            continue;
        }
        let round = asyncrt::mono_ms();
        // Capture fans out across cells: each chunk syncs and reads its
        // cells exactly as the serial walk did — per-cell contiguity and
        // the completeness check are per cell, so cross-cell order is
        // free — and the fan-out is what keeps a network disk's per-cell
        // sync latency out of the round's serial cost (#140, stage 2).
        let workers = work.len().clamp(1, CAPTURE_WORKERS);
        let mut chunks: Vec<Vec<((String, u64), CellHandle)>> =
            (0..workers).map(|_| Vec::new()).collect();
        for (index, item) in work.into_iter().enumerate() {
            chunks[index % workers].push(item);
        }
        type Credits = Vec<(CellHandle, u64, u64)>;
        let spawned = asyncrt::mono_us();
        let captures = futures_util::future::join_all(chunks.into_iter().map(|chunk| {
            asyncrt::blocking(move || {
                // The closed-book ledger: pool_wait is the blocking-pool
                // queue delay before this chunk ran at all; phases below
                // sum to the chunk's busy time.
                let pool_wait_us = asyncrt::mono_us().saturating_sub(spawned);
                let mut entries = Vec::new();
                let mut credits = Vec::new();
                let mut sync_us = 0_u64;
                let mut lock_us = 0_u64;
                let mut read_us = 0_u64;
                let mut timing = celld_ltx::db::SyncTiming::default();
                let mut snap_reasons = [0_u32; 9];
                let mut read_kinds = [0_u32; 4];
                let mut read_bytes = 0_u64;
                // The null-work probe: eight clock reads cost well under a
                // microsecond of intrinsic work, so this value is the
                // scheduler's preemption tax on this worker — the
                // discriminator between a phase that is slow and a phase
                // that was interrupted.
                let probe_started = asyncrt::mono_us();
                for _ in 0..8 {
                    std::hint::black_box(asyncrt::mono_us());
                }
                let probe_us = asyncrt::mono_us().saturating_sub(probe_started);
                for ((cell, epoch), handle) in chunk {
                    // Tickets taken before the capture are covered by it —
                    // the same discipline as sync_cell.
                    let tickets = handle.req_seq.load(Ordering::SeqCst);
                    note_capture(&handle, tickets);
                    let lock_started = asyncrt::mono_us();
                    let mut replica = handle.replica.lock().unwrap();
                    let sync_started = asyncrt::mono_us();
                    lock_us += sync_started.saturating_sub(lock_started);
                    let Some(db) = managed_db_mut(&mut replica) else {
                        continue;
                    };
                    let synced = if handle.continuing_only.load(Ordering::SeqCst) {
                        db.sync_continuing()
                    } else {
                        db.sync()
                    };
                    sync_us += asyncrt::mono_us().saturating_sub(sync_started);
                    let cell_timing = db.last_sync_timing();
                    timing.prepare_us += cell_timing.prepare_us;
                    timing.verify_us += cell_timing.verify_us;
                    timing.encode_write_us += cell_timing.encode_write_us;
                    timing.fsync_us += cell_timing.fsync_us;
                    timing.checkpoint_us += cell_timing.checkpoint_us;
                    timing.checkpoint_runs += cell_timing.checkpoint_runs;
                    timing.checkpoint_wal_frames += cell_timing.checkpoint_wal_frames;
                    timing.checkpoint_backfilled += cell_timing.checkpoint_backfilled;
                    timing.checkpoint_busy += cell_timing.checkpoint_busy;
                    timing.checkpoint_busy_errors += cell_timing.checkpoint_busy_errors;
                    timing.checkpoint_restarts += cell_timing.checkpoint_restarts;
                    timing.pos_us += cell_timing.pos_us;
                    timing.wal_read_us += cell_timing.wal_read_us;
                    timing.map_collect_us += cell_timing.map_collect_us;
                    timing.ltx_encode_us += cell_timing.ltx_encode_us;
                    timing.file_write_us += cell_timing.file_write_us;
                    timing.wal_len_bytes += cell_timing.wal_len_bytes;
                    if cell_timing.snapshot {
                        timing.snapshot = true;
                        snap_reasons[cell_timing.snapshot_reason.min(8) as usize] += 1;
                    }
                    read_kinds[cell_timing.wal_read_kind.min(3) as usize] += 1;
                    read_bytes += cell_timing.wal_read_bytes;
                    if let Err(error) = &synced {
                        capture_failed(&handle, error);
                        continue;
                    }
                    let Ok(pos) = db.pos() else { continue };
                    let from = handle.submitted_txid.load(Ordering::SeqCst) + 1;
                    let mut complete = true;
                    let read_started = asyncrt::mono_us();
                    for txid in from..=pos.txid.0 {
                        match db.read_ltx_file(0, TXID(txid), TXID(txid)) {
                            Ok(bytes) => entries.push(ShipEntry {
                                cell: cell.clone(),
                                epoch,
                                txid,
                                bytes,
                            }),
                            // A pruned L0 the bucket already holds is not a
                            // gap the followers need filled; anything else
                            // leaves the cell uncredited for this round.
                            Err(_) if txid <= handle.durable_txid.load(Ordering::SeqCst) => {}
                            Err(_) => {
                                complete = false;
                                break;
                            }
                        }
                    }
                    read_us += asyncrt::mono_us().saturating_sub(read_started);
                    drop(replica);
                    if complete {
                        credits.push((handle, tickets, pos.txid.0));
                    }
                }
                (
                    entries,
                    credits,
                    sync_us,
                    lock_us,
                    read_us,
                    pool_wait_us,
                    timing,
                    snap_reasons,
                    read_kinds,
                    read_bytes,
                    probe_us,
                )
            })
        }))
        .await;
        let mut entries: Vec<ShipEntry> = Vec::new();
        let mut credits: Credits = Vec::new();
        let mut sync_us_total = 0_u64;
        let mut lock_us_total = 0_u64;
        let mut read_us_total = 0_u64;
        let mut pool_wait_us_max = 0_u64;
        let mut timing_total = celld_ltx::db::SyncTiming::default();
        let mut snap_reason_totals = [0_u32; 9];
        let mut read_kind_totals = [0_u32; 4];
        let mut read_bytes_total = 0_u64;
        let mut probe_us_max = 0_u64;
        for capture in captures {
            let (
                chunk_entries,
                chunk_credits,
                chunk_sync_us,
                chunk_lock_us,
                chunk_read_us,
                chunk_pool_wait_us,
                chunk_timing,
                chunk_snap_reasons,
                chunk_read_kinds,
                chunk_read_bytes,
                chunk_probe_us,
            ) = capture.unwrap_or_default();
            entries.extend(chunk_entries);
            credits.extend(chunk_credits);
            sync_us_total += chunk_sync_us;
            lock_us_total += chunk_lock_us;
            read_us_total += chunk_read_us;
            pool_wait_us_max = pool_wait_us_max.max(chunk_pool_wait_us);
            timing_total.prepare_us += chunk_timing.prepare_us;
            timing_total.verify_us += chunk_timing.verify_us;
            timing_total.encode_write_us += chunk_timing.encode_write_us;
            timing_total.fsync_us += chunk_timing.fsync_us;
            timing_total.checkpoint_us += chunk_timing.checkpoint_us;
            timing_total.checkpoint_runs += chunk_timing.checkpoint_runs;
            timing_total.checkpoint_wal_frames += chunk_timing.checkpoint_wal_frames;
            timing_total.checkpoint_backfilled += chunk_timing.checkpoint_backfilled;
            timing_total.checkpoint_busy += chunk_timing.checkpoint_busy;
            timing_total.checkpoint_busy_errors += chunk_timing.checkpoint_busy_errors;
            timing_total.checkpoint_restarts += chunk_timing.checkpoint_restarts;
            timing_total.pos_us += chunk_timing.pos_us;
            timing_total.wal_read_us += chunk_timing.wal_read_us;
            timing_total.map_collect_us += chunk_timing.map_collect_us;
            timing_total.ltx_encode_us += chunk_timing.ltx_encode_us;
            timing_total.file_write_us += chunk_timing.file_write_us;
            timing_total.wal_len_bytes += chunk_timing.wal_len_bytes;
            if chunk_timing.snapshot {
                timing_total.snapshot = true;
            }
            for (slot, count) in snap_reason_totals.iter_mut().zip(chunk_snap_reasons) {
                *slot += count;
            }
            for (slot, count) in read_kind_totals.iter_mut().zip(chunk_read_kinds) {
                *slot += count;
            }
            read_bytes_total += chunk_read_bytes;
            probe_us_max = probe_us_max.max(chunk_probe_us);
        }
        // The `Grant` marks that wait for a fleet proof ride this round as
        // entries of their own, after the rows.
        // A member that cannot read marks (a node of an older build that joined the
        // ensemble after the grants were made) would reject the whole body, and the
        // rows of the round would lose their proof: the marks are not shipped to it.
        let marks = crate::session::marks_for_round(&active.members());
        if credits.is_empty() && marks.is_empty() {
            continue;
        }
        let mut mark_waiters: Vec<(crate::session::Hold, tokio::sync::oneshot::Sender<bool>)> =
            Vec::new();
        for mark in marks {
            entries.push(ShipEntry {
                cell: mark.wire_cell(),
                epoch: 1,
                txid: crate::node_log::MARK_TXID,
                bytes: vec![mark.wire_kind()],
            });
            mark_waiters.push((mark.hold(), mark.done));
        }
        ledger.advance(|batch| {
            ship_batch_covered(&batch.cells) && crate::session::marks_checkpointed(&batch.marks)
        });
        let covered_seq = ledger.covered_seq();
        let captured_ms = asyncrt::mono_ms().saturating_sub(round);
        capture_us += lap_us(&mut lap);
        let entry_count = entries.len();
        let byte_count = entries.iter().map(|entry| entry.bytes.len()).sum::<usize>();
        let since_last = asyncrt::mono_ms().saturating_sub(last_submit);
        // No entries can mean that an earlier in-flight round owns every
        // frame, not only that the bucket already covers them. Queue the
        // empty credit through the same ordered pipeline, so an earlier
        // failure discards it instead of releasing an unproved fleet ticket.
        let append = if entries.is_empty() {
            None
        } else {
            last_submit = asyncrt::mono_ms();
            // The shipper's synchronous prefix runs HERE, at submission: the
            // sequence range and every member lane enqueue happen before the
            // future is queued, so pipelined rounds stay ordered per member.
            Some(active.ship_at_epoch(capture_epoch, entries, covered_seq))
        };
        for (handle, tickets, position) in &credits {
            handle.submitted_txid.fetch_max(*position, Ordering::SeqCst);
            handle.submitted_seq.fetch_max(*tickets, Ordering::SeqCst);
        }
        let submitted = asyncrt::mono_ms();
        inflight.push_back(Box::pin(async move {
            ShipRound {
                marks: mark_waiters,
                completion: match append {
                    Some(append) => ShipRoundCompletion::Append(append.await),
                    None => ShipRoundCompletion::OrderedEmpty,
                },
                credits,
                covered_seq,
                entries: entry_count,
                bytes: byte_count,
                capture_ms: captured_ms,
                sync_ms: sync_us_total / 1000,
                lock_ms: lock_us_total / 1000,
                gap_ms: since_last,
                submitted,
                read_us: read_us_total,
                pool_wait_us: pool_wait_us_max,
                sync_timing: timing_total,
                snap_reasons: snap_reason_totals,
                read_kinds: read_kind_totals,
                read_bytes: read_bytes_total,
                probe_us: probe_us_max,
            }
        }));
        submit_us += lap_us(&mut lap);
        loop_rounds += 1;
    }
}

/// The proof carried by one ordered ship-loop round. `FuturesOrdered` holds an
/// `OrderedEmpty` no-op behind each earlier append, and a failed append
/// discards the complete later tail before the no-op can apply.
enum ShipRoundCompletion {
    Append(ShipCompletion),
    OrderedEmpty,
}

/// One pipelined round's completion, applied strictly in submission order.
struct ShipRound {
    /// The marks of this round and who waits for their fleet proof.
    marks: Vec<(crate::session::Hold, tokio::sync::oneshot::Sender<bool>)>,
    completion: ShipRoundCompletion,
    credits: Vec<(CellHandle, u64, u64)>,
    covered_seq: u64,
    entries: usize,
    bytes: usize,
    capture_ms: u64,
    /// Worker-summed per-cell db.sync time inside the capture.
    sync_ms: u64,
    /// Worker-summed replica-lock wait inside the capture.
    lock_ms: u64,
    /// Time since the previous round's submission — the cadence.
    gap_ms: u64,
    submitted: u64,
    /// The closed-book capture interior, worker-summed per round:
    /// frame reads, the worst chunk's blocking-pool queue delay, and the
    /// per-phase split of every db.sync (the log-lazy-local-sync
    /// attribution ledger).
    read_us: u64,
    pool_wait_us: u64,
    sync_timing: celld_ltx::db::SyncTiming,
    snap_reasons: [u32; 9],
    read_kinds: [u32; 4],
    read_bytes: u64,
    probe_us: u64,
}

/// Apply one completed round. `false` means the round failed: the caller
/// must discard every later in-flight round uncredited — their frames may
/// be durable on the followers, which is safe, but crediting them would
/// release gates past an unresolved earlier round.
fn apply_round(
    ledger: &mut celld_logic::log_tier::ShipLedger<ShipBatch>,
    mut round: ShipRound,
) -> bool {
    let marks = std::mem::take(&mut round.marks);
    let proof_last_seq = match &round.completion {
        ShipRoundCompletion::Append(completion) => {
            let Some(last_seq) = completion.last_seq() else {
                // No fleet proof: a waiter for a mark falls back to its header.
                for (_, waiter) in marks {
                    let _ = waiter.send(false);
                }
                return false;
            };
            if last_seq > round.covered_seq {
                ledger.shipped(
                    last_seq,
                    ShipBatch {
                        cells: round
                            .credits
                            .iter()
                            .map(|(handle, _, position)| (handle.clone(), *position))
                            .collect(),
                        marks: marks.iter().map(|(hold, _)| hold.clone()).collect(),
                    },
                );
            }
            for (_, waiter) in marks {
                let _ = waiter.send(true);
            }
            Some(last_seq)
        }
        // No append completed for this round. Its credits are safe because
        // the ordered queue first applied every earlier append, or because
        // the bucket already held the captured position. Do not invent a
        // fleet sequence for this credit.
        ShipRoundCompletion::OrderedEmpty => None,
    };
    info!(
        event = "log_ship_round",
        entries = round.entries,
        cells = round.credits.len(),
        bytes = round.bytes,
        capture_ms = round.capture_ms,
        sync_ms = round.sync_ms,
        lock_ms = round.lock_ms,
        gap_ms = round.gap_ms,
        ship_ms = asyncrt::mono_ms().saturating_sub(round.submitted),
        read_us = round.read_us,
        pool_wait_us = round.pool_wait_us,
        prep_us = round.sync_timing.prepare_us,
        verify_us = round.sync_timing.verify_us,
        encode_us = round.sync_timing.encode_write_us,
        fsync_us = round.sync_timing.fsync_us,
        ckpt_us = round.sync_timing.checkpoint_us,
        ckpt_n = round.sync_timing.checkpoint_runs,
        ckpt_frames = round.sync_timing.checkpoint_wal_frames,
        ckpt_done = round.sync_timing.checkpoint_backfilled,
        ckpt_busy = round.sync_timing.checkpoint_busy,
        ckpt_busy_err = round.sync_timing.checkpoint_busy_errors,
        ckpt_restart = round.sync_timing.checkpoint_restarts,
        pos_us = round.sync_timing.pos_us,
        wal_read_us = round.sync_timing.wal_read_us,
        map_collect_us = round.sync_timing.map_collect_us,
        ltx_encode_us = round.sync_timing.ltx_encode_us,
        file_write_us = round.sync_timing.file_write_us,
        wal_len_bytes = round.sync_timing.wal_len_bytes,
        snapshot = round.sync_timing.snapshot,
        snap_first = round.snap_reasons[1],
        snap_truncated = round.snap_reasons[2],
        snap_salt = round.snap_reasons[3],
        snap_lastpage = round.snap_reasons[4],
        snap_ckpt = round.snap_reasons[5],
        snap_boundary = round.snap_reasons[6],
        snap_other = round.snap_reasons[7],
        snap_prebarrier = round.snap_reasons[8],
        read_tail = round.read_kinds[0],
        read_snap = round.read_kinds[1],
        read_start = round.read_kinds[2],
        read_fallback = round.read_kinds[3],
        read_bytes = round.read_bytes,
        probe_us = round.probe_us,
        proof_last_seq = ?proof_last_seq,
        "shipped a log batch"
    );
    for (handle, tickets, position) in round.credits {
        handle.shipped_txid.fetch_max(position, Ordering::SeqCst);
        handle.shipped_seq.fetch_max(tickets, Ordering::SeqCst);
        note_proof(&handle);
        handle.ready.notify_waiters();
    }
    true
}

/// Discarding a pipeline makes every uncredited range eligible for capture
/// again. The credited watermarks are monotone, so concurrent bucket progress
/// remains intact while a failed fleet tail rolls back.
fn reset_submitted(cells: &Arc<Mutex<BTreeMap<(String, u64), CellHandle>>>) {
    for handle in cells.lock().unwrap().values() {
        handle
            .submitted_txid
            .store(handle.shipped_txid.load(Ordering::SeqCst), Ordering::SeqCst);
        handle
            .submitted_seq
            .store(handle.shipped_seq.load(Ordering::SeqCst), Ordering::SeqCst);
    }
}

/// Node-level object-store config (no per-cell prefix). `build_store` on this
/// yields the one shared client; per-cell clients set only `path`.
fn node_config(
    bucket: &str,
    endpoint: Option<&str>,
    region: &str,
    credentials: Option<&StorageCredentials>,
) -> ObjectStoreConfig {
    let endpoint = endpoint.unwrap_or_default().to_string();
    // Static credentials come from the managed control plane when present,
    // else the `AWS_*` env the node already carries. Without this,
    // `build_store` sees empty keys and object_store walks the refreshable
    // chain instead: web identity, ECS task credentials, EKS Pod Identity,
    // then the instance credential provider, which off-EC2 sends unsigned
    // requests (R2 answers "404 page not found"). A node that carries none of
    // those variables still reaches that unsigned case, and a node that
    // carries some of them silently replicates under an identity the control
    // plane did not issue.
    let env = |key: &str| std::env::var(key).ok().filter(|value| !value.is_empty());
    let access_key_id = credentials
        .map(|c| c.access_key_id.clone())
        .filter(|value| !value.is_empty())
        .or_else(|| env("AWS_ACCESS_KEY_ID"))
        .unwrap_or_default();
    let secret_access_key = credentials
        .map(|c| c.secret_access_key.clone())
        .filter(|value| !value.is_empty())
        .or_else(|| env("AWS_SECRET_ACCESS_KEY"))
        .unwrap_or_default();
    // Temporary R2/STS credentials require the session token, or signing fails.
    let session_token = credentials
        .and_then(|c| c.session_token.clone())
        .filter(|value| !value.is_empty())
        .or_else(|| env("AWS_SESSION_TOKEN"))
        .unwrap_or_default();
    ObjectStoreConfig {
        bucket: bucket.to_string(),
        path: String::new(),
        region: region.to_string(),
        // A custom endpoint (R2/MinIO) uses path-style addressing, matching
        // `ObjectStoreConfig::from_url`'s default for non-AWS hosts.
        force_path_style: !endpoint.is_empty(),
        endpoint,
        access_key_id,
        secret_access_key,
        session_token,
        skip_verify: false,
        part_size: 0,
        timestamp_metadata_key: TimestampMetadataKey::default(),
    }
}

/// Delete the snapshots of an epoch that a newer one has replaced, as far as
/// `superseded_snapshots` allows. A failure only costs the bytes until the next
/// eviction.
async fn prune_snapshots(
    client: ObjectStoreClient,
    cell: String,
    epoch: u64,
    confirmed: u64,
    grace_ms: u64,
) {
    let listed = match client.full_snapshots().await {
        Ok(listed) => listed,
        Err(error) => {
            warn!(%cell, epoch, %error, "list the superseded snapshots failed; they stay until the next eviction");
            return;
        }
    };
    let now_ms = asyncrt::wall_ms().max(0) as u64;
    let snapshots: Vec<_> = listed
        .iter()
        .map(|file| celld_logic::epoch_gc::ListedSnapshot {
            end: file.max_txid.0,
            // A file with no upload time is taken to be new.
            uploaded_ms: file
                .created_at
                .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(now_ms, |age| age.as_millis() as u64),
        })
        .collect();
    let ends = celld_logic::epoch_gc::superseded_snapshots(&snapshots, confirmed, now_ms, grace_ms);
    if ends.is_empty() {
        return;
    }
    let victims: Vec<celld_ltx::FileInfo> = listed
        .iter()
        .filter(|file| ends.contains(&file.max_txid.0))
        .cloned()
        .collect();
    match client.delete_ltx_files(&victims).await {
        Ok(()) => info!(
            event = "superseded_snapshots_deleted",
            %cell,
            epoch,
            deleted = victims.len(),
            "deleted the snapshots that a newer one replaced"
        ),
        Err(error) => warn!(
            %cell,
            epoch,
            %error,
            "delete the superseded snapshots failed; they stay until the next eviction"
        ),
    }
}

/// Whether an activation failed on an object of its plan that is no longer
/// in the bucket.
fn planned_object_vanished(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|cause| match cause.downcast_ref::<celld_ltx::Error>() {
            Some(celld_ltx::Error::LTXMissing | celld_ltx::Error::TxNotAvailable) => true,
            Some(celld_ltx::Error::Io(error)) => error.kind() == std::io::ErrorKind::NotFound,
            _ => false,
        })
}

fn production_ltx_host() -> LtxHost {
    execution_domain_ltx_host()
}

fn execution_domain_ltx_host() -> LtxHost {
    ltx_host_over(asyncrt::fs())
}

fn ltx_host_over(filesystem: Arc<dyn celld_ltx::FileSystem>) -> LtxHost {
    let age_filesystem = filesystem.clone();
    let read_filesystem = filesystem.clone();
    LtxHost::new(
        asyncrt::wall_ms,
        move |path| file_age(age_filesystem.as_ref(), path),
        move |path| {
            let filesystem = read_filesystem.clone();
            async move {
                asyncrt::blocking(move || filesystem.read(&path))
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?
            }
        },
        |job| async move {
            asyncrt::blocking(job)
                .await
                .map_err(|error| HostTaskError::new(error.to_string()))
        },
    )
    .with_filesystem(filesystem)
}

fn file_age(filesystem: &dyn celld_ltx::FileSystem, path: &Path) -> std::io::Result<Duration> {
    let modified = filesystem.metadata(path)?.modified_unix_millis;
    Ok(Duration::from_millis(
        asyncrt::wall_ms().saturating_sub(modified).max(0) as u64,
    ))
}

fn close_replica_or_warn(handle: &CellHandle, cell: &str, epoch: u64) {
    if let Err(error) = close_replica(handle) {
        warn!(cell, epoch, %error, "close managed replica failed during removal");
    }
}

fn managed_db_mut(
    replica: &mut Option<Replica<SharedObjectStoreClient>>,
) -> Option<&mut celld_ltx::Db> {
    replica.as_mut()?.db_mut()
}

fn close_replica_for_reload(handle: &CellHandle, cell: &str, epoch: u64) -> anyhow::Result<()> {
    close_replica(handle)
        .map_err(|error| anyhow!("close managed replica for {cell} epoch {epoch}: {error}"))
}

/// Stop new file users and close the managed database before its live path is
/// renamed or retained for another process. An upload or a compaction can keep
/// the `Cell` alive after registry removal, but none can keep the database once
/// this function takes it through the same mutex used by every capture.
fn close_replica(handle: &CellHandle) -> anyhow::Result<()> {
    close_replica_staged(handle).1
}

/// Close the managed database, and return the position staged at the close
/// with the close result. Every capture syncs and reads its position under the
/// replica mutex that the close takes the database from, so no capture can
/// ship a later position from this handle. A failed close still returns the
/// position, because no capture can reach the database after the take.
fn close_replica_staged(handle: &CellHandle) -> (Option<u64>, anyhow::Result<()>) {
    cancel_compaction(handle);
    let replica = handle.replica.lock().unwrap().take();
    let Some(mut db) = replica.and_then(Replica::into_db) else {
        return (None, Ok(()));
    };
    let staged = db.pos().ok().map(|pos| pos.txid.0);
    (staged, db.close().map_err(|error| anyhow!(error)))
}

impl Drop for LtxRepl {
    fn drop(&mut self) {
        self.shutdown_local_fallback();
    }
}

mod retained;
pub use retained::Retained;
use retained::{evicted_path, ResumeCut};
pub(crate) use retained::{live_path, remove_lineage};

#[cfg(test)]
mod tests;

/// Whether `CELLD_BIRTH_REGISTRY=shadow` applies to this node: it acts only with
/// fleet durability, and a node with bucket durability logs once that it
/// ignores the flag.
fn birth_registry_mode() -> anyhow::Result<Option<()>> {
    match crate::env_vars::value("CELLD_BIRTH_REGISTRY")?.as_deref() {
        None | Some("off") => Ok(None),
        Some("shadow") => {
            let durability = std::env::var("CELLD_DURABILITY").unwrap_or_else(|_| "fleet".into());
            if durability == "fleet" {
                Ok(Some(()))
            } else {
                tracing::warn!("CELLD_BIRTH_REGISTRY=shadow is ignored: this node does not use fleet durability");
                Ok(None)
            }
        }
        Some(other) => {
            anyhow::bail!("CELLD_BIRTH_REGISTRY must be `off` or `shadow`, not {other:?}")
        }
    }
}

/// Keeps an epoch listed as held until the activation, removal or prune that
/// took it is done.
struct ActivatingGuard<'a> {
    gate: &'a Mutex<()>,
    keys: &'a Mutex<BTreeMap<(String, u64), usize>>,
    key: (String, u64),
}

impl Drop for ActivatingGuard<'_> {
    fn drop(&mut self) {
        let _close_gate = self.gate.lock().unwrap();
        let mut keys = self.keys.lock().unwrap();
        if let Some(count) = keys.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                keys.remove(&self.key);
            }
        }
    }
}

/// The exclusive claim of a prune on an epoch, cleared once its delete has
/// returned, whether it worked or not.
struct PruningGuard<'a> {
    gate: &'a Mutex<()>,
    keys: &'a Mutex<BTreeSet<(String, u64)>>,
    key: (String, u64),
}

impl Drop for PruningGuard<'_> {
    fn drop(&mut self) {
        let _close_gate = self.gate.lock().unwrap();
        self.keys.lock().unwrap().remove(&self.key);
    }
}
