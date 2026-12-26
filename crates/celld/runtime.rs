// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

// RuntimeManager is the V8 cell-host arm, so its executor and observability
// clocks remain ambient.
#![allow(clippy::disallowed_methods)]

//! V8 runtime materialization behind core-authorized lifecycle effects.
//!
//! The manager owns handles and filesystem paths, never lifecycle policy.
//! StartRuntime, Publish, and StopRuntime decide when a cell handle moves from
//! starting to externally dispatchable to closed.

use crate::asyncrt;
pub(crate) use crate::engine_api::StopMode;
use crate::generation::{Generation, GenerationId};
use crate::js::{self, CellJob, CellStorage, HttpResponse, Worker, WorkerConfig};

pub use crate::clean_reload::take_clean_reload;
pub use crate::clean_reload::write_clean_reload_marker;
pub use crate::clean_reload::ReloadSession;
pub use crate::engine_api::admission_wait;
pub use crate::engine_api::AlarmObserver;
pub use crate::engine_api::RuntimeFetch;
pub use crate::engine_api::RuntimeOptions;
pub use crate::engine_api::ServiceFetch;
pub use crate::ltx_replication::Replication;
use anyhow::{anyhow, Context};
use futures_util::StreamExt as _;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::futures::Notified;

const REMOTE_ABORT_TTL: Duration = Duration::from_secs(600);
const REMOTE_COMPLETION_TTL: Duration = Duration::from_secs(60);
const MAX_REMOTE_PENDING_ABORTS: usize = 65_536;
#[doc(hidden)]
pub const MAX_REMOTE_COMPLETIONS: usize = 65_536;
const MAX_ALARM_COMPLETIONS: usize = 65_536;

/// How often the isolate pool gives back what it no longer needs.
const REAP_INTERVAL: Duration = Duration::from_secs(30);

/// The first wait before a superseded generation is checked for having freed
/// its last isolate, so a generation that frees quickly leaves the draining
/// list soon after, not up to a `REAP_INTERVAL` later.
const DRAIN_POLL: Duration = Duration::from_millis(250);

/// The longest wait between two checks of a generation that is still
/// draining. The wait doubles from `DRAIN_POLL`, so a long retirement costs a
/// few checks, not one every 250 ms.
const DRAIN_POLL_MAX: Duration = Duration::from_secs(5);

/// From this wait on, a check also reaps the generation's cell pools. Earlier
/// checks only ask `is_drained`, which takes read locks and no maintenance
/// lock, so overlapping deploys do not multiply pool maintenance.
const DRAIN_REAP_FROM: Duration = Duration::from_secs(1);

/// The wait after `wait` for a generation that is still draining.
fn next_drain_wait(wait: Duration) -> Duration {
    (wait * 2).min(DRAIN_POLL_MAX)
}

/// Drop a drained generation from the draining list.
fn remove_drained(
    generations: &std::sync::RwLock<crate::cell_runtime::Generations>,
    generation: &Arc<Generation>,
) {
    let mut generations = generations.write().expect("generation lock poisoned");
    if let Some(index) = generations
        .draining
        .iter()
        .position(|candidate| Arc::ptr_eq(candidate, generation))
    {
        generations.draining.remove(index);
        tracing::info!(
            event = "deployment_generation_freed",
            generation = generation.id,
            version = %generation.version,
            "application generation freed"
        );
    }
}

/// How long a reclaim waits before it retries when admission holds the pool.
const RECLAIM_RETRY: Duration = Duration::from_millis(10);
/// How many times a swap-out asks to free the condemned isolate it emptied.
const RECLAIM_ATTEMPTS: usize = 100;
/// How many times a cell start places the cell again after the isolate it chose
/// was reset under it.
const MAX_PLACEMENTS_AFTER_RESET: usize = 8;

/// How often a suspended request re-reads its cancellation flag. Matches the
/// blocking run loop's own cap, which exists for the same reason: a client
/// disconnect is raised on another thread and has nothing to wake this one.
const CANCELLATION_TICK: Duration = Duration::from_millis(10);

/// Cell fetches that one target can hold before celld refuses excess work.
///
/// The last nonsaturated Queue step in the AWS partition staircase held
/// approximately 40 requests by Little's Law. A limit of 64 keeps that step
/// below the gate and prevents one target from consuming hundreds of client
/// slots after its throughput stops increasing.
pub const DEFAULT_MAX_CELL_REQUESTS: usize = 64;

/// Serialize each publisher that owns this lifetime with the target request
/// driver's final cancellation cleanup. Without this shared lifetime, the
/// driver can clear and exit between a publisher observing a pending reply and
/// publishing its abort. This race leaves a tombstone with no remaining driver.
///
/// This hidden public type is the embedder boundary for a stateless request.
/// An embedder can give clones to abort publishers, but it must give the same
/// lifetime to the driver through [`Self::drive_stateless_fetch`].
#[doc(hidden)]
pub struct RequestCancellationLifetime {
    request_id: js::RequestId,
    finished: Mutex<bool>,
}

impl RequestCancellationLifetime {
    #[doc(hidden)]
    pub fn stateless() -> Arc<Self> {
        Self::from_request_id(js::next_request_id())
    }

    fn from_request_id(request_id: js::RequestId) -> Arc<Self> {
        Arc::new(Self {
            request_id,
            finished: Mutex::new(false),
        })
    }

    #[doc(hidden)]
    pub fn request_id(&self) -> js::RequestId {
        self.request_id
    }

    /// Publish an abort from an embedder that owns this lifetime.
    #[doc(hidden)]
    pub fn publish_abort(&self) {
        let finished = self
            .finished
            .lock()
            .expect("request cancellation lifetime poisoned");
        if !*finished {
            js::abort_request(self.request_id);
        }
    }

    pub(crate) fn finish(&self) {
        let mut finished = self
            .finished
            .lock()
            .expect("request cancellation lifetime poisoned");
        js::clear_request_cancellation(self.request_id);
        *finished = true;
    }

    /// Drive one cancellable stateless fetch with this same lifetime.
    ///
    /// This function constructs the driver future and its retirement guard
    /// before it returns. Thus, dropping the future before its first poll also
    /// retires the request. The request ID is derived here, so a publisher
    /// cannot name one request while the driver retires another request.
    #[doc(hidden)]
    pub fn drive_stateless_fetch(
        self: Arc<Self>,
        slot: Arc<crate::pool::Slot>,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<HttpResponse>>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let job = stateless_fetch_job_factory(None, url, method, body, headers, Some(self))(reply);
        drive_affiliated(slot.affiliate(), job, None)
    }

    /// Drive a fully built fetch job, such as a loaded Worker's, with this
    /// lifetime. The job's request id is overwritten from the lifetime, so the
    /// caller cannot pair an abort publisher with a different request.
    pub(crate) fn drive_fetch_job(
        self: Arc<Self>,
        slot: Arc<crate::pool::Slot>,
        mut job: crate::WorkerJob,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        if let crate::WorkerJob::Fetch { request_id, .. } = &mut job {
            *request_id = Some(self.request_id);
        }
        let job = StatelessWorkerJob {
            job,
            cancellation: RequestCancellationGuard::shared(self),
        };
        drive_affiliated(slot.affiliate(), job, None)
    }
}

/// A stateless job and the only cancellation lifetime that can name it.
/// Cancellable constructors derive the copied JavaScript request id from the
/// lifetime, so a caller cannot pair one id with another lifetime.
struct StatelessWorkerJob {
    job: crate::WorkerJob,
    cancellation: RequestCancellationGuard,
}

impl StatelessWorkerJob {
    fn fetch(
        entrypoint: Option<crate::WorkerFetchEntrypoint>,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        cancellation: RequestCancellationGuard,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<HttpResponse>>,
    ) -> Self {
        let request_id = cancellation
            .lifetime()
            .map(|lifetime| lifetime.request_id());
        Self {
            job: crate::WorkerJob::Fetch {
                queued_at: Instant::now(),
                entrypoint,
                invocation_limits: None,
                url,
                method,
                body,
                headers,
                request_id,
                tail_report: None,
                reply,
            },
            cancellation,
        }
    }

    fn driver_owned(job: crate::WorkerJob) -> Self {
        // This compatibility constructor is for a job with no publisher. A
        // publisher must give its lifetime to the fetch factory because a
        // copied request id cannot prove that the publisher and driver match.
        let lifetime = match &job {
            crate::WorkerJob::Fetch { request_id, .. } => {
                request_id.map(RequestCancellationLifetime::from_request_id)
            }
            crate::WorkerJob::Rpc { .. }
            | crate::WorkerJob::Queue { .. }
            | crate::WorkerJob::Tail { .. }
            | crate::WorkerJob::Email { .. } => None,
        };
        let cancellation = RequestCancellationGuard::new(lifetime);
        Self { job, cancellation }
    }
}

fn stateless_fetch_job_factory(
    entrypoint: Option<crate::WorkerFetchEntrypoint>,
    url: String,
    method: String,
    body: js::RequestBody,
    headers: Vec<(String, String)>,
    cancellation: Option<Arc<RequestCancellationLifetime>>,
) -> impl FnOnce(tokio::sync::oneshot::Sender<anyhow::Result<HttpResponse>>) -> StatelessWorkerJob {
    // The factory crosses the admission await, so it owns retirement until it
    // transfers the same guard into the spawned driver's job.
    let cancellation = RequestCancellationGuard::new(cancellation);
    move |reply| {
        StatelessWorkerJob::fetch(entrypoint, url, method, body, headers, cancellation, reply)
    }
}

/// Remove a request's cancellation state when its driver leaves. Each
/// publisher for this request must share this lifetime, so publication
/// serializes with cleanup.
struct RequestCancellationGuard(Option<Arc<RequestCancellationLifetime>>);

impl RequestCancellationGuard {
    fn new(lifetime: Option<Arc<RequestCancellationLifetime>>) -> Self {
        Self(lifetime)
    }

    fn shared(lifetime: Arc<RequestCancellationLifetime>) -> Self {
        Self::new(Some(lifetime))
    }

    fn lifetime(&self) -> Option<&Arc<RequestCancellationLifetime>> {
        self.0.as_ref()
    }
}

impl Drop for RequestCancellationGuard {
    fn drop(&mut self) {
        if let Some(lifetime) = &self.0 {
            lifetime.finish();
        }
    }
}

async fn drive_with_request_cancellation(
    driving: impl std::future::Future<Output = ()> + Send + 'static,
    cancellation: RequestCancellationGuard,
) {
    // The caller constructs the guard before it creates this future. The
    // future therefore owns retirement before its first poll, and this local
    // keeps that ownership until the complete driver future returns.
    let _request_cancellation = cancellation;
    driving.await;
}

#[derive(Clone)]
#[doc(hidden)]
pub enum RemoteRequestState {
    PendingAbort(Instant),
    Active(Arc<RequestCancellationLifetime>),
    Completed(Instant),
}

#[derive(Default)]
#[doc(hidden)]
pub struct RemoteRequestRegistry {
    pub states: HashMap<js::RequestId, RemoteRequestState>,
    pending: VecDeque<(Instant, js::RequestId)>,
    completed: VecDeque<(Instant, js::RequestId)>,
}

impl RemoteRequestRegistry {
    fn prune(&mut self) {
        while self.pending.len() > MAX_REMOTE_PENDING_ABORTS
            || self
                .pending
                .front()
                .is_some_and(|(created, _)| created.elapsed() >= REMOTE_ABORT_TTL)
        {
            let (created, request) = self.pending.pop_front().expect("checked pending abort");
            if matches!(
                self.states.get(&request),
                Some(RemoteRequestState::PendingAbort(current)) if *current == created
            ) {
                self.states.remove(&request);
            }
        }
        while self.completed.len() > MAX_REMOTE_COMPLETIONS
            || self
                .completed
                .front()
                .is_some_and(|(created, _)| created.elapsed() >= REMOTE_COMPLETION_TTL)
        {
            let (created, request) = self.completed.pop_front().expect("checked completion");
            if matches!(
                self.states.get(&request),
                Some(RemoteRequestState::Completed(current)) if *current == created
            ) {
                self.states.remove(&request);
            }
        }
    }

    fn pending_abort(&mut self, request: js::RequestId) {
        let created = Instant::now();
        self.states
            .insert(request, RemoteRequestState::PendingAbort(created));
        self.pending.push_back((created, request));
    }

    #[doc(hidden)]
    pub fn completed(&mut self, request: js::RequestId) {
        let created = Instant::now();
        self.states
            .insert(request, RemoteRequestState::Completed(created));
        self.completed.push_back((created, request));
        self.prune();
    }

    /// Record that `request` has been handed to a cell isolate.
    #[doc(hidden)]
    pub fn active(&mut self, request: js::RequestId) -> Arc<RequestCancellationLifetime> {
        let lifetime = RequestCancellationLifetime::from_request_id(request);
        self.states
            .insert(request, RemoteRequestState::Active(lifetime.clone()));
        lifetime
    }

    /// Record and publish a hang-up for `request`, and report whether it
    /// reached an active fetch.
    ///
    /// An `Active` fetch is tombstoned here instead of being left in place.
    /// `fetch_cell` is what normally retires an id, but a caller that
    /// disconnects mid-fetch has that future dropped underneath it, so the
    /// retiring `completed()` never runs. `prune` reclaims only the ids it can
    /// reach through `pending` or `completed`, so without this tombstone the
    /// entry stays in `states` for the life of the process, and one routine
    /// disconnect leaks one entry. A `fetch_cell` that does outlive the abort
    /// enqueues a fresher tombstone, and `prune`'s generation guard discards
    /// the stale enqueue without disturbing the live entry.
    #[doc(hidden)]
    pub fn abort(&mut self, request: js::RequestId) -> bool {
        match self.states.get(&request).cloned() {
            Some(RemoteRequestState::Active(lifetime)) => {
                self.completed(request);
                // Publish while the registry still owns the state transition,
                // so every direct abort reaches the same lifetime handshake.
                lifetime.publish_abort();
                true
            }
            Some(RemoteRequestState::Completed(_) | RemoteRequestState::PendingAbort(_)) => false,
            None => {
                self.pending_abort(request);
                false
            }
        }
    }
}

#[derive(Default)]
struct AlarmRequestRegistry {
    states: BTreeMap<(String, celld_logic::OpId), AlarmRequestState>,
    completed: VecDeque<(String, celld_logic::OpId)>,
}

#[derive(Clone, Copy)]
enum AlarmRequestState {
    PendingAbort,
    Active(js::RequestId),
    Completed,
}

impl AlarmRequestRegistry {
    fn begin(&mut self, cell: String, op: celld_logic::OpId, request: js::RequestId) -> bool {
        let key = (cell, op);
        let cancel = matches!(
            self.states.remove(&key),
            Some(AlarmRequestState::PendingAbort)
        );
        assert!(
            self.states
                .insert(key, AlarmRequestState::Active(request))
                .is_none(),
            "one shell alarm task per core operation"
        );
        cancel
    }

    fn finish(&mut self, cell: &str, op: celld_logic::OpId, request: js::RequestId) {
        let key = (cell.to_string(), op);
        if matches!(
            self.states.get(&key),
            Some(AlarmRequestState::Active(active)) if *active == request
        ) {
            self.states
                .insert(key.clone(), AlarmRequestState::Completed);
            self.completed.push_back(key);
        }
        while self.completed.len() > MAX_ALARM_COMPLETIONS {
            let completed = self.completed.pop_front().expect("checked completion");
            if matches!(
                self.states.get(&completed),
                Some(AlarmRequestState::Completed)
            ) {
                self.states.remove(&completed);
            }
        }
    }

    fn aborting(&mut self, cell: &str, op: celld_logic::OpId) -> Option<js::RequestId> {
        let key = (cell.to_string(), op);
        match self.states.get(&key).copied() {
            Some(AlarmRequestState::Active(request)) => Some(request),
            Some(AlarmRequestState::PendingAbort | AlarmRequestState::Completed) => None,
            None => {
                self.states.insert(key, AlarmRequestState::PendingAbort);
                None
            }
        }
    }
}

struct AlarmRequestGuard {
    registry: Arc<Mutex<AlarmRequestRegistry>>,
    cell: String,
    op: celld_logic::OpId,
    request: js::RequestId,
}

impl Drop for AlarmRequestGuard {
    fn drop(&mut self) {
        self.registry
            .lock()
            .expect("alarm registry poisoned")
            .finish(&self.cell, self.op, self.request);
    }
}

/// The isolate pool's limits, built from the environment here because the
/// decision core never reads it.
///
/// `max_requests` is the node's only bound on stateless memory, and it is
/// live: `Slot::affiliate` counts an affiliation for a request's whole life,
/// `observe` reports it, and `isolate::admit` refuses against it. Unset
/// means unbounded, not unwired — `engine/load-under-pressure.md` measures
/// `CELLD_MAX_REQUESTS=32` admitting 641 rps against a theoretical 640.
pub fn pool_limits() -> celld_logic::isolate::PoolLimits {
    const GROW_AT: usize = 2;
    const SHRINK_UNDER: usize = 1;
    const DEFAULT_MAX_CELLS_PER_ISOLATE: usize = 32;
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    celld_logic::isolate::PoolLimits {
        // These thresholds form one hysteresis policy, so they are constants
        // rather than two independently configurable values.
        grow_at: GROW_AT,
        shrink_under: SHRINK_UNDER,
        max_stateless: env_usize("CELLD_MAX_STATELESS_ISOLATES").unwrap_or(cores),
        max_requests: env_usize("CELLD_MAX_REQUESTS"),
        // This is an engine blast-radius policy: one isolate's heap and event
        // loop are shared by every cell it hosts. Heavy objects can lower it.
        max_cells: env_usize("CELLD_MAX_CELLS_PER_ISOLATE")
            .unwrap_or(DEFAULT_MAX_CELLS_PER_ISOLATE),
    }
}

fn env_usize(name: &str) -> Option<usize> {
    crate::env_vars::positive(name).expect("validated positive runtime limit")
}

#[derive(Clone)]
#[doc(hidden)]
pub struct StatelessRuntime {
    pub node: Arc<str>,
    pub region: Arc<str>,
    /// The isolates fetch runs on, entered one turn at a time from whichever
    /// tokio worker is driving the request.
    pub isolates: Arc<crate::pool::Pool>,
}

#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum StatelessVerb {
    Fetch,
    Rpc,
    Queue,
    Tail,
    Email,
}

impl StatelessVerb {
    /// How long the runtime lets one event of this verb run before it ends it.
    fn budget(self) -> Duration {
        match self {
            Self::Tail => crate::tail_consumers::delivery_budget(),
            _ => js::handler_budget(),
        }
    }

    fn task_died(self, error: tokio::task::JoinError) -> anyhow::Error {
        match self {
            Self::Fetch => anyhow!("stateless request task died: {error}"),
            Self::Rpc => anyhow!("stateless RPC task died: {error}"),
            Self::Queue => anyhow!("stateless queue task died: {error}"),
            Self::Tail => anyhow!("stateless tail task died: {error}"),
            Self::Email => anyhow!("stateless email task died: {error}"),
        }
    }

    fn dropped_result(self) -> anyhow::Error {
        match self {
            Self::Fetch => anyhow!("stateless Worker dropped response"),
            Self::Rpc => anyhow!("stateless Worker dropped RPC result"),
            Self::Queue => anyhow!("stateless Worker dropped queue result"),
            Self::Tail => anyhow!("stateless Worker dropped tail result"),
            Self::Email => anyhow!("stateless Worker dropped email result"),
        }
    }
}

struct CellHandle {
    epoch: u64,
    /// The application generation whose isolate holds this cell, reported
    /// when the cell leaves for a swap.
    generation: GenerationId,
    startup_us: u64,
    /// The cell's claim on the isolate holding its realm. An event knows
    /// where to run from it, and dropping it gives the placement back.
    residency: crate::pool::Residency,
    /// The source value and wake revision stay together in the registry.
    /// Reading a newer flusher revision beside an older cached value would
    /// authorize that old value to delete a later arm's entry.
    alarm: celld_logic::wake::AlarmSnapshot,
    requests: Arc<CellRequestAdmission>,
}

struct CellRequestAdmission {
    in_flight: AtomicUsize,
    saturated: AtomicBool,
    limit: usize,
}

impl CellRequestAdmission {
    // `fetch_update` is `try_update` from Rust 1.99; the pinned toolchain is older.
    #[allow(deprecated)]
    fn acquire(self: &Arc<Self>) -> Option<CellRequestPermit> {
        let admitted = self
            .in_flight
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                (held < self.limit).then_some(held + 1)
            })
            .is_ok();
        if admitted {
            // A successful admission proves that the target left its prior
            // saturated interval. Reset here as well as on release because a
            // refusal and a release can race between the failed count check
            // and the saturation transition.
            self.saturated.store(false, Ordering::Release);
        }
        admitted.then(|| CellRequestPermit(self.clone()))
    }
}

struct CellRequestPermit(Arc<CellRequestAdmission>);

impl Drop for CellRequestPermit {
    fn drop(&mut self) {
        let held = self.0.in_flight.fetch_sub(1, Ordering::AcqRel);
        if held == self.0.limit {
            self.0.saturated.store(false, Ordering::Release);
        }
    }
}

struct AdmittedCellRequest {
    affiliation: crate::pool::Affiliation,
    permit: CellRequestPermit,
}

/// How a turn's alarm move reaches the host. `drive_cell` calls it with
/// what `take_alarm_moves` drained; it caches the value on the cell's
/// handle and forwards a real change to the observer.
#[doc(hidden)]
pub type AlarmReporter = Arc<dyn Fn(String, celld_logic::wake::AlarmSnapshot) + Send + Sync>;

/// Each committed installation reaches the host, including same-time re-arms.
/// Duplicate observations of that installation are deduplicated. A
/// scope without a handle was stopped mid-flight; its ActivityFinished
/// report is gone with it, so a move for it says nothing and is dropped.
///
/// The observer is called under the registry lock, and `with_alarm` reads
/// and reports under the same lock, so what reaches the core is monotone
/// with the cache: a stale end-of-request read cannot land *after* a
/// fresher report and unarm an alarm the core just learned about — the
/// core overwrites on observation and deletes the wake entry on `None`,
/// so that ordering loses the alarm outright. The observer only sends on
/// an unbounded channel, so holding the lock across it cannot block.
fn alarm_reporter(
    cells: &Arc<Mutex<CellRegistry>>,
    core: &crate::cell_runtime::CellRuntime,
) -> AlarmReporter {
    let cells_ = cells.clone();
    let core_ = core.clone();
    Arc::new(
        move |scope: String, alarm: celld_logic::wake::AlarmSnapshot| {
            let mut registry = cells_.lock().expect("cell registry poisoned");
            let handle = if let Some(handle) = registry.published.get_mut(&scope) {
                Some(handle)
            } else {
                registry.starting.get_mut(&scope)
            };
            if let Some(handle) = handle {
                // A new installation is news even at the same time: it has no
                // wake entry yet, so its coverage differs from its
                // predecessor's. A position that moved without an installation
                // is not, because other SQLite writes advance it.
                let changed = !handle.alarm.same_installation(alarm);
                // Refresh the revision even when a same-time rearm needs no timer
                // change. An ActivityFinished must use that source's snapshot.
                handle.alarm = alarm;
                if changed {
                    let covered = core_.alarm_covered(&scope, alarm);
                    (core_.alarm_observer)(scope, alarm, covered);
                }
            }
        },
    )
}

#[derive(Default)]
struct CellRegistry {
    starting: HashMap<String, CellHandle>,
    published: HashMap<String, CellHandle>,
}

#[derive(Clone)]
pub struct RuntimeManager {
    /// What the node's cell runtime holds whichever engine runs the cells.
    core: crate::cell_runtime::CellRuntime,
    cells: Arc<Mutex<CellRegistry>>,
    alarm_reporter: AlarmReporter,
    /// A peer abort can arrive before the forwarded fetch. The tombstone and
    /// cell enqueue share this lock so neither ordering can lose cancellation.
    remote_requests: Arc<Mutex<RemoteRequestRegistry>>,
    /// Shell alarm tasks keyed by the core firing operation. A shutdown
    /// cancellation must target the firing it observed, not a later retry.
    alarm_requests: Arc<Mutex<AlarmRequestRegistry>>,
    max_cell_requests: usize,
}

/// The engine-neutral half, so a method of either reads as the manager's own.
impl std::ops::Deref for RuntimeManager {
    type Target = crate::cell_runtime::CellRuntime;
    fn deref(&self) -> &crate::cell_runtime::CellRuntime {
        &self.core
    }
}

/// The engine's part of `Generation::build`: V8 starts once per process.
pub(crate) fn init_engine() {
    init_v8();
}

/// The isolates a script's cells live in, built from the script's config.
pub(crate) fn cell_pool(config: Arc<WorkerConfig>) -> Arc<crate::pool::Pool> {
    Arc::new(crate::pool::Pool::new(
        pool_limits(),
        admission_wait(),
        Box::new(move || load_cell_isolate(config.clone())),
    ))
}

/// Wait for one cell fetch reply without retaining the internal receiver after
/// its external caller disconnects. Dropping that receiver is the direct wake
/// for a reply that already belongs to a detached wake-entry gate task.
async fn receive_cell_fetch_reply(
    mut receive: tokio::sync::oneshot::Receiver<anyhow::Result<HttpResponse>>,
    cancellation: Option<Arc<RequestCancellationLifetime>>,
    cancel: Option<tokio::sync::oneshot::Receiver<()>>,
) -> anyhow::Result<HttpResponse> {
    let received = match (cancellation, cancel) {
        (Some(cancellation), Some(mut cancel)) => asyncrt::select_biased! {
            "a completed cell reply wins a tie with an external disconnect";
            result = &mut receive => result,
            cancelled = &mut cancel => match cancelled {
                Ok(()) => {
                    // The driver reads this between turns. Dropping the
                    // receiver also wakes a reply that has already left V8
                    // and is waiting only on its event's durability gates.
                    cancellation.publish_abort();
                    drop(receive);
                    return Err(anyhow!("The client has disconnected"));
                }
                Err(_) => receive.await,
            }
        },
        _ => receive.await,
    };
    received.context("cell isolate dropped response")?
}

pub(crate) async fn receive_service_fetch_response(
    response: impl std::future::Future<Output = anyhow::Result<HttpResponse>>,
    cancellation: Arc<RequestCancellationLifetime>,
    cancel: Option<tokio::sync::oneshot::Receiver<()>>,
) -> anyhow::Result<HttpResponse> {
    // The waiter is dropped, rather than told, when its caller goes away
    // (an abort rejects the caller's promise and abandons the call), so the
    // target's request would run on with a live `request.signal`.
    let mut abort = AbortOnDrop::armed(cancellation.clone());
    let received = match cancel {
        Some(mut cancel) => crate::asyncrt::select_biased! {
            "a completed service response wins a tie with an external disconnect";
            response = response => response,
            _ = &mut cancel => {
                cancellation.publish_abort();
                Err(anyhow!("service-binding caller disconnected"))
            }
        },
        None => response.await,
    };
    abort.disarm();
    received
}

/// Aborts a request when its waiter is dropped before the request answers,
/// as when the caller disconnects.
pub(crate) struct AbortOnDrop(Option<Arc<RequestCancellationLifetime>>);

impl AbortOnDrop {
    pub(crate) fn armed(cancellation: Arc<RequestCancellationLifetime>) -> Self {
        Self(Some(cancellation))
    }

    pub(crate) fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(cancellation) = self.0.take() {
            cancellation.publish_abort();
        }
    }
}

impl RuntimeManager {
    /// A deployment with no Durable Object classes can never land a Worker fetch
    /// on a cell, so the core's round-robin routing always returns `None`. Lets
    /// the request path skip the core round-trip entirely for stateless workers.
    pub fn has_cell_classes(&self) -> bool {
        self.generation().has_cell_classes()
    }

    /// The reserved cell carrying the current deployment's cron schedule, or
    /// `None` when it declares no `triggers.crons`. Asked after every
    /// adoption so the schedule is armed without a request.
    pub fn cron_cell(&self) -> Option<String> {
        self.generation().cron_cell()
    }

    /// Start the node's cell runtime around its first generation.
    ///
    /// The generation is built before this is called, by `Generation::build`,
    /// which is also what a reload calls: a deployment reaches a running
    /// node through exactly one function whether the node is booting or
    /// adopting. What starts here is the node-level state that outlives any
    /// generation — the cell registry, replication, the wake flusher.
    pub fn start(generation: Generation, options: RuntimeOptions) -> anyhow::Result<Self> {
        let RuntimeOptions {
            data_dir,
            replication,
            wake,
            alarm_observer,
            node,
            region,
            bucket,
        } = options;
        let max_cell_requests =
            crate::env_vars::positive_or("CELLD_MAX_CELL_REQUESTS", DEFAULT_MAX_CELL_REQUESTS)?;
        let generation = Arc::new(generation);
        let core = crate::cell_runtime::CellRuntime::new(
            generation.clone(),
            data_dir,
            replication,
            wake,
            alarm_observer,
            node,
            region,
        )?;
        let cells = Arc::new(Mutex::new(CellRegistry::default()));
        let alarm_reporter = alarm_reporter(&cells, &core);
        let _ = TIMER_WAKE_ALARM_REPORTER.set(alarm_reporter.clone());
        let manager = Self {
            core,
            cells,
            alarm_reporter,
            remote_requests: Arc::new(Mutex::new(RemoteRequestRegistry::default())),
            alarm_requests: Arc::new(Mutex::new(AlarmRequestRegistry::default())),
            max_cell_requests,
        };
        manager.watch_generation(&generation);
        crate::container::configure(
            manager.node.to_string(),
            bucket,
            manager.data_dir.as_ref().clone(),
        );
        install_container_specs(&generation);
        Ok(manager)
    }

    /// Make `generation` current: the flip.
    ///
    /// From the moment this returns, new stateless requests, new cell
    /// activations, ingress asset lookups, service-binding resolution, and
    /// queue dispatch use the new generation. The previous one stops taking
    /// new work and drains; it is dropped once every isolate it built has
    /// been freed. Requests and cells already on it finish there.
    pub fn adopt(&self, generation: Generation) -> Arc<Generation> {
        let next = Arc::new(generation);
        self.watch_generation(&next);
        install_container_specs(&next);
        let previous = {
            let mut generations = self.generations.write().expect("generation lock poisoned");
            let previous = std::mem::replace(&mut generations.current, next.clone());
            // Installed in the same instant the new one becomes current. A
            // call from an isolate of the previous generation must never
            // find neither, because `generation_by_id` answers "neither"
            // with the current generation and the call would cross.
            generations.draining.push(previous.clone());
            previous
        };
        tracing::info!(
            event = "deployment_generation_adopted",
            generation = next.id,
            version = %next.version,
            prefix = %next.prefix,
            previous_generation = previous.id,
            previous_version = %previous.version,
            "application generation adopted"
        );
        // After the install, never before: retiring walks every pool of the
        // previous generation and this must not hold the generation lock,
        // which every request reads.
        previous.retire();
        self.watch_drain(&previous);
        next
    }

    /// Spawn the maintenance loop for one generation's cell pools.
    ///
    /// The loop holds a weak reference. A strong one would keep a superseded
    /// generation — its compiled scripts and every pool — alive for the life
    /// of the process, so the loop ends when the generation is dropped. The
    /// draining list is what keeps a superseded generation alive until then,
    /// and this loop is what removes it from that list once every isolate it
    /// built has been freed.
    fn watch_generation(&self, generation: &Arc<Generation>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let reaping = Arc::downgrade(generation);
        let generations = self.generations.clone();
        handle.spawn(async move {
            let mut tick = tokio::time::interval_at(
                tokio::time::Instant::now() + REAP_INTERVAL,
                REAP_INTERVAL,
            );
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                let Some(generation) = reaping.upgrade() else {
                    return;
                };
                generation.reap_cell_pools();
                if !generation.is_drained() {
                    continue;
                }
                remove_drained(&generations, &generation);
            }
        });
    }

    /// Spawn the loop that removes a superseded generation from the draining
    /// list as soon as its last isolate is freed. The maintenance loop of
    /// `watch_generation` ticks every `REAP_INTERVAL` and would leave a
    /// generation that freed just after a tick listed, and counted by
    /// `/state`, for another full interval.
    fn watch_drain(&self, generation: &Arc<Generation>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let draining = Arc::downgrade(generation);
        let generations = self.generations.clone();
        handle.spawn(async move {
            let mut wait = DRAIN_POLL;
            loop {
                tokio::time::sleep(wait).await;
                let Some(generation) = draining.upgrade() else {
                    return;
                };
                if wait >= DRAIN_REAP_FROM && !generation.is_drained() {
                    generation.reap_cell_pools();
                }
                if generation.is_drained() {
                    remove_drained(&generations, &generation);
                    return;
                }
                wait = next_drain_wait(wait);
            }
        });
    }

    pub async fn fetch_worker(
        &self,
        url: String,
        method: String,
        body: Vec<u8>,
        headers: Vec<(String, String)>,
    ) -> anyhow::Result<HttpResponse> {
        // The snapshot is held for the whole request, so the generation it
        // started on outlives it even after the node adopts another.
        let generation = self.generation();
        generation
            .stateless
            .fetch(url, method, body.into(), headers, None)
            .await
    }

    /// Hand one inbound message to the primary Worker's `email()` handler.
    pub async fn email_worker(
        &self,
        message: crate::email::inbound::Inbound,
        cancellation: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<Vec<u8>> {
        let generation = self.generation();
        generation.stateless.email(message, cancellation).await
    }

    /// Dispatch a cancellable top-level Worker request to the stateless pool.
    pub fn fetch_worker_pool(
        &self,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        cancellation: Arc<RequestCancellationLifetime>,
    ) -> impl std::future::Future<Output = anyhow::Result<HttpResponse>> + Send + 'static {
        let generation = self.generation();
        let fetching = generation
            .stateless
            .fetch(url, method, body, headers, Some(cancellation));
        async move {
            let _generation = generation;
            fetching.await
        }
    }

    /// Dispatch a top-level Worker request on the exact resident runtime the
    /// decision core reserved. The activity token pins that lifecycle choice
    /// until the queued event has completely left the isolate loop.
    pub async fn fetch_worker_on_cell(
        &self,
        cell: String,
        epoch: u64,
        request: RuntimeFetch,
        inline_activity: crate::CellActivityGuard,
    ) -> anyhow::Result<HttpResponse> {
        let RuntimeFetch {
            url,
            method,
            body,
            headers,
            request_id,
            // A resident Worker fetch is not a cell event; its inbound
            // traceparent is honored by the drive, from the headers.
            order: _,
            parent: _,
            operator_ingress: _,
        } = request;
        let request_id = request_id.context("resident Worker fetch requires a request id")?;
        let isolate = self
            .cells
            .lock()
            .expect("cell registry poisoned")
            .published
            .get(&cell)
            .filter(|handle| handle.epoch == epoch)
            // Affiliated under the registry lock for the driver's whole
            // lifetime, exactly like cell_isolate (denoland/celld#147).
            .map(|handle| handle.residency.slot().affiliate())
            .ok_or_else(|| anyhow!("cell runtime is not published at epoch {epoch}: {cell}"))?;
        // The Worker entry, run in the isolate that hosts the cell it will
        // route to. The call still goes out through the host -- every cell
        // dispatch does -- but it comes back to an isolate that is already
        // warm for this cell, with its storage open and its instance live.
        //
        // It needs no rescheduling any more. A Worker fetch could not be
        // nested inside an actor event, and delivery used to nest, so a job
        // that arrived mid-event had to be handed back to the stateless
        // pool. Events no longer nest: this is an entry like any other, and
        // it waits for its turn rather than for the isolate to go idle.
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = crate::WorkerJob::Fetch {
            queued_at: Instant::now(),
            entrypoint: None,
            invocation_limits: None,
            url,
            method,
            body,
            headers,
            request_id: Some(request_id),
            tail_report: None,
            reply,
        };
        tokio::spawn(async move {
            let _inline_activity = inline_activity;
            drive_worker_on_cell(isolate, job).await;
        });
        receive
            .await
            .context("cell isolate dropped Worker response")?
    }

    /// Call a service binding. `generation` is the caller's, so the target
    /// comes from the deployment graph the caller was built with.
    pub async fn fetch_service(&self, call: ServiceFetch) -> anyhow::Result<HttpResponse> {
        let ServiceFetch {
            generation,
            script,
            entrypoint,
            url,
            method,
            body,
            headers,
            cancel,
        } = call;
        let generation = self.generation_by_id(generation);
        let pool = generation
            .service(&script)
            .ok_or_else(|| anyhow!("no service Worker for script {script}"))?;
        let cancellation = RequestCancellationLifetime::stateless();
        let response = pool.fetch_target(
            entrypoint,
            url,
            method,
            body,
            headers,
            Some(cancellation.clone()),
        );
        receive_service_fetch_response(response, cancellation, cancel).await
    }

    pub async fn rpc_service(
        &self,
        generation: GenerationId,
        script: &str,
        entrypoint: String,
        props: Vec<u8>,
        operation: crate::WorkerRpcOperation,
    ) -> anyhow::Result<Vec<u8>> {
        let generation = self.generation_by_id(generation);
        generation
            .service(script)
            .ok_or_else(|| anyhow!("no service Worker for script {script}"))?
            .rpc(entrypoint, props, operation)
            .await
    }

    /// Dispatch one broker-leased batch to its attached consumer script.
    pub async fn queue_service(
        &self,
        generation: GenerationId,
        script: &str,
        batch: js::QueueBatch,
    ) -> anyhow::Result<js::QueueDispatchResult> {
        let generation = self.generation_by_id(generation);
        generation
            .service(script)
            .ok_or_else(|| anyhow!("no Queue consumer Worker for script {script}"))?
            .queue(batch)
            .await
    }

    /// Deliver a batch of trace items to a consumer script. `generation` is
    /// the producer's, and the consumer is the one of that generation: once it
    /// has finished draining, the batch is refused and not sent to the
    /// current version.
    pub async fn tail_service(
        &self,
        generation: GenerationId,
        script: &str,
        items: String,
    ) -> anyhow::Result<Vec<u8>> {
        let generation = self
            .generation_exact(generation)
            .ok_or_else(|| anyhow!("the generation of the producer has ended"))?;
        generation
            .service(script)
            .ok_or_else(|| anyhow!("no tail consumer Worker for script {script}"))?
            .tail(items)
            .await
    }

    pub async fn restore_cell(
        &self,
        cell: &str,
        spec: &celld_logic::RestoreSpec,
    ) -> anyhow::Result<celld_logic::RestoreOutcome> {
        let path = self.db_path(cell, spec.epoch);
        self.facets.register(cell, spec);
        if let Some(replication) = &self.replication {
            let (restored_path, restored, vfs) = replication.restore(cell, spec, true).await?;
            if restored_path != path {
                return Err(anyhow!(
                    "replication restored {} instead of {}",
                    restored_path.display(),
                    path.display()
                ));
            }
            return Ok(celld_logic::RestoreOutcome {
                restored,
                alarm: self.restored_alarm(cell, &path, vfs.as_deref()).await,
            });
        }
        let parent = path.parent().context("cell database has no parent")?;
        let parent = parent.to_path_buf();
        let parent_display = parent.display().to_string();
        let filesystem = asyncrt::fs();
        asyncrt::blocking(move || filesystem.create_dir_all(&parent))
            .await?
            .with_context(|| format!("create cell data directory {parent_display}"))?;
        Ok(celld_logic::RestoreOutcome {
            restored: false,
            alarm: self.restored_alarm(cell, &path, None).await,
        })
    }

    /// The alarm the restored database already had armed, read directly by
    /// path. Read-only, and the connection is dropped here -- the isolate
    /// opens the same file moments later through `spawn_cell`.
    async fn restored_alarm(
        &self,
        cell: &str,
        path: &std::path::Path,
        vfs: Option<&str>,
    ) -> Option<celld_logic::RestoredAlarm> {
        // A paged cell's alarm read faults pages in on the reading thread, so
        // it runs on a blocking thread rather than on this runtime worker.
        let path_ = path.to_string_lossy().into_owned();
        let cell_ = cell.to_string();
        let vfs_ = vfs.map(str::to_string);
        let persisted = asyncrt::blocking(move || {
            crate::storage::persisted_alarm(&path_, &cell_, vfs_.as_deref())
        })
        .await
        .ok()
        .flatten();
        restored_alarm_from_persisted(cell, persisted, |at_ms| {
            self.alarm_covered(
                cell,
                celld_logic::wake::AlarmSnapshot::without_wake(Some(at_ms)),
            )
        })
    }

    /// Detach every resident runtime, prove and retain its exact database path,
    /// and remove stale live-named epochs. The caller has already stopped
    /// admission and drained request effects.
    pub async fn prepare_clean_reload(
        &self,
        cells: &[celld_logic::PresenceCell],
    ) -> anyhow::Result<usize> {
        let replication = self
            .replication
            .as_ref()
            .context("clean reload requires replication")?;
        let keep: BTreeSet<_> = cells
            .iter()
            .map(|cell| (cell.id.clone(), cell.epoch))
            .collect();
        anyhow::ensure!(
            keep.len() == cells.len(),
            "clean reload resident inventory contains duplicates"
        );
        // A restore the preserve retired can still be running. The gate closes
        // before the closes: it waits for every activation in flight to write
        // its last page and refuses any later one, so none starts while the
        // resident set is stopped, and the prune lists every database an
        // activation opened instead of leaving it live behind the marker.
        let pruned = replication
            .prepare_for_reload(&keep, || async {
                let mut closes = futures_util::stream::iter(cells.iter().cloned())
                    .map(|cell| {
                        let runtime = self.clone();
                        let replication = replication.clone();
                        async move {
                            // A normal stop releases the replica before returning.
                            // Keep it registered until the final capture proves the
                            // stopped database position present in the bucket.
                            runtime.swap_out_cell(&cell.id, cell.epoch).await?;
                            // A clone in flight finishes before its facets close, and
                            // its streams are listed after it.
                            runtime.facets.stopping(&cell.id, cell.epoch);
                            runtime.facets.settled(&cell.id).await;
                            for facet in runtime.facets.stopping(&cell.id, cell.epoch) {
                                replication.close_for_reload(&facet, cell.epoch).await?;
                                runtime.facets.stopped(&cell.id, cell.epoch, &facet);
                            }
                            replication.close_for_reload(&cell.id, cell.epoch).await?;
                            runtime.facets.forget(&cell.id, cell.epoch);
                            anyhow::Ok(())
                        }
                    })
                    .buffer_unordered(128);
                while let Some(result) = closes.next().await {
                    result?;
                }
                Ok(())
            })
            .await?;
        Ok(pruned)
    }

    /// Take a cell out of its isolate for a generation swap.
    ///
    /// The first half of `stop_cell` and nothing more: close the application
    /// database in the isolate that holds it, and drop the residency so the
    /// isolate can be reclaimed once its last cell leaves. The replica keeps
    /// its handle and its file, the owner record keeps its epoch, and the
    /// core starts the cell again on the current generation as soon as it
    /// hears the stop. A cell already gone is not an error: the swap and an
    /// eviction can race, and the eviction's stop did this work.
    pub async fn swap_out_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        // The isolates to release, taken by reference rather than by handle.
        // A release that fails can leave this cell's database open in that
        // realm, and the handle owns both the residency that keeps the realm
        // from being reclaimed and the registry entry a retry finds it
        // through -- so only a release that succeeded gives them up.
        let slots: Vec<(Arc<crate::pool::Slot>, GenerationId)> = {
            let cells = self.cells.lock().expect("cell registry poisoned");
            [&cells.starting, &cells.published]
                .into_iter()
                .filter_map(|residents| residents.get(cell))
                .filter(|handle| handle.epoch == epoch)
                .map(|handle| (handle.residency.slot().clone(), handle.generation))
                .collect()
        };
        let mut leaving_condemned = false;
        for (slot, generation) in slots {
            leaving_condemned |= slot.is_retiring();
            // Taking the isolate for this turn is the barrier: an event of
            // this cell either finished its turn before it or has not
            // started one, so closing its SQLite cannot land mid-handler.
            slot.turn(|worker| {
                #[cfg(debug_assertions)]
                if let Some(error) = crate::engine_api::injected_swap_release_failure() {
                    return Err(error);
                }
                worker.own_cell(cell, None)
            })
            .await
            .with_context(|| format!("release {cell} from its isolate for a generation swap"))?;
            crate::js::release_root_facets(cell, epoch, crate::js::RootRelease::Swap).await;
            tracing::info!(
                event = "generation_swap_out",
                scope = %cell,
                epoch,
                generation,
                "cell left its isolate for a generation swap"
            );
        }
        // Released, so the placements can go back. Dropping each handle drops
        // its residency, which is what lets the isolate be reclaimed once its
        // last cell has left.
        {
            let mut cells = self.cells.lock().expect("cell registry poisoned");
            let CellRegistry {
                starting,
                published,
            } = &mut *cells;
            for residents in [starting, published] {
                if residents
                    .get(cell)
                    .is_some_and(|handle| handle.epoch == epoch)
                {
                    residents.remove(cell);
                }
            }
        }
        // A condemned isolate goes when its last cell has left it, not at the
        // next maintenance pass: a heap that was reset for its memory limit
        // is the heap this is for. A cell start holds the pool for a moment,
        // so ask again.
        if leaving_condemned {
            for _ in 0..RECLAIM_ATTEMPTS {
                if self.generation().free_drained_cell_pools() {
                    break;
                }
                crate::asyncrt::sleep(RECLAIM_RETRY).await;
            }
        }
        Ok(())
    }

    /// Materialize an isolate and retain it as non-routable until publication.
    /// Start a cell's runtime and report which isolate took its realm and the
    /// generation it belongs to. The core groups eviction on the isolate and
    /// the swap pump keys on the generation, so both come back from here.
    pub async fn start_cell(
        &self,
        cell: String,
        epoch: u64,
        fresh: bool,
    ) -> anyhow::Result<(celld_logic::isolate::HeapId, GenerationId)> {
        let db_path = self.db_path(&cell, epoch);
        let class = cell
            .split_once(':')
            .map(|(class, _)| class)
            .ok_or_else(|| anyhow!("cell scope has no class: {cell}"))?;
        let generation = self.generation();
        let config = generation
            .cell_config(class)
            .ok_or_else(|| anyhow!("no Worker exports Durable Object class {class}"))?;
        // Held until the cell is registered below: a start that fails first
        // leaves the container to the idle sweep.
        let mut attached = None;
        // The object's `running` is read synchronously, so the engine
        // answers it here, before the object exists. A container is found
        // only through the id its run recorded; one left under the cell's
        // name is not reconnected.
        if config.container_class(class) {
            let engine = crate::container::engine().await?;
            attached = Some(engine.attach(&cell, class).await?);
        }
        let startup_timing = CellIsolateStartupTiming {
            started: Instant::now(),
            scope: cell.clone(),
            node: self.node.clone(),
            region: self.region.clone(),
            epoch,
            fresh,
        };

        let isolates = generation
            .cell_isolates(&config.script_name)
            .ok_or_else(|| anyhow!("no cell isolates for script {}", config.script_name))?;
        // Building an isolate compiles the script, so it runs on a blocking
        // thread: the pool builds before taking its lock, but the caller is a
        // tokio worker either way.
        // The activation's own answer, not a guess from an absent handle: a
        // cell removed between restore and adoption must not be opened
        // plainly over a sparse or missing file.
        let paged_vfs = match self.replication.as_ref() {
            Some(replication) => match replication.ltx().activation_vfs(&cell, epoch) {
                Ok(vfs) => vfs,
                Err(error) => {
                    startup_timing.emit("error", "storage_open");
                    return Err(error);
                }
            },
            None => None,
        };
        // An isolate that was reset between the placement and the adoption
        // refuses the cell; placement skips it now, so the cell goes to
        // another one instead of failing its start.
        let mut replaced = 0;
        let (placed_in, residency, alarm) = loop {
            // Building an isolate compiles the script, so it runs on a
            // blocking thread: the pool builds before taking its lock, but the
            // caller is a tokio worker either way.
            let placed = {
                let isolates = isolates.clone();
                tokio::task::spawn_blocking(move || isolates.place_cell())
                    .await
                    .context("cell placement panicked")?
            };
            let residency = match placed {
                Ok(residency) => residency,
                Err(error) => {
                    startup_timing.emit("error", "worker_load");
                    return Err(error);
                }
            };
            let placed_in = residency.slot().heap_id();
            // Everything the cell needs that the isolate must do: open its
            // SQLite, which the isolate owns, not the caller, and restore its
            // persisted id name. A direct call rather than a job: adoption is
            // not an event, it runs no handler, and it needs one turn.
            let adopted = residency
                .adopt(
                    &cell,
                    CellStorage {
                        path: path_text(&db_path),
                        epoch,
                        replicated_wake: self.wake.is_some(),
                        vfs: paged_vfs.as_deref(),
                    },
                )
                .await;
            match adopted {
                Ok((residency, alarm)) => break (placed_in, residency, alarm),
                Err(error)
                    if error.downcast_ref::<crate::js::IsolateReset>().is_some()
                        && replaced < MAX_PLACEMENTS_AFTER_RESET =>
                {
                    replaced += 1;
                }
                Err(error) => {
                    startup_timing.emit("error", "storage_open");
                    return Err(error);
                }
            }
        };
        let startup_us = startup_timing.emit("ready", "");

        {
            let mut cells = self.cells.lock().expect("cell registry poisoned");
            if cells.starting.contains_key(&cell) || cells.published.contains_key(&cell) {
                return Err(anyhow!("cell runtime already exists: {cell}"));
            }
            cells.starting.insert(
                cell.clone(),
                CellHandle {
                    epoch,
                    generation: generation.id,
                    startup_us,
                    residency,
                    alarm,
                    requests: Arc::new(CellRequestAdmission {
                        in_flight: AtomicUsize::new(0),
                        saturated: AtomicBool::new(false),
                        limit: self.max_cell_requests,
                    }),
                },
            );
            // Observe once the cell is registered, under the lock the
            // reporter sends under, so the observation cannot reach the core
            // ahead of the registry entry that later reports and coverage
            // reads depend on.
            (self.alarm_observer)(cell.clone(), alarm, self.alarm_covered(&cell, alarm));
            if let Some(attached) = attached {
                attached.keep();
            }
            Ok((placed_in, generation.id))
        }
    }

    /// Make the exact started generation visible to request dispatch.
    pub fn publish_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        let mut cells = self.cells.lock().expect("cell registry poisoned");
        if cells
            .starting
            .get(cell)
            .is_none_or(|handle| handle.epoch != epoch)
        {
            return Err(anyhow!("no started cell runtime for {cell} epoch {epoch}"));
        }
        let handle = cells
            .starting
            .remove(cell)
            .expect("checked started runtime");
        let startup_us = handle.startup_us;
        if let Some(replaced) = cells.published.insert(cell.to_string(), handle) {
            // Nothing to shut down: the isolate serves other cells, and
            // dropping the handle drops the residency that held its place.
            drop(replaced);
            return Err(anyhow!("replaced published cell runtime for {cell}"));
        }
        drop(cells);
        tracing::info!(
            event = "cell_runtime_publication",
            outcome = "published",
            scope = %cell,
            node = %self.node,
            region = %self.region,
            runtime_version = env!("CARGO_PKG_VERSION"),
            epoch,
            isolate_startup_us = startup_us,
            "cell runtime published"
        );
        Ok(())
    }

    pub(crate) async fn stop_cell(
        &self,
        cell: &str,
        epoch: u64,
        mode: StopMode,
    ) -> anyhow::Result<()> {
        // No facet opens once the stop begins, except a clone's target that
        // is already in flight; `stop_root` waits for it.
        self.facets.stopping(cell, epoch);
        if let Some(engine) = crate::container::engine_if_ready() {
            let release = container_release(&mode);
            engine.release(cell, release).await;
        }
        let mut stopped = Vec::new();
        {
            let mut cells = self.cells.lock().expect("cell registry poisoned");
            if cells
                .starting
                .get(cell)
                .is_some_and(|handle| handle.epoch == epoch)
            {
                if let Some(handle) = cells.starting.remove(cell) {
                    stopped.push(handle);
                }
            }
            if cells
                .published
                .get(cell)
                .is_some_and(|handle| handle.epoch == epoch)
            {
                if let Some(handle) = cells.published.remove(cell) {
                    stopped.push(handle);
                }
            }
        }
        for handle in stopped {
            // Give the cell back rather than shutting the isolate down: it
            // serves other cells. Taking the isolate for this turn is the
            // barrier — an event of this cell either finished its turn
            // before it, or has not started one — so closing its SQLite
            // cannot land under a handler that is mid-turn.
            // The cell's own lane, not the shared stateless one: this stop
            // follows the turns already admitted for this cell, and it does
            // not wait behind every stateless turn queued on the isolate. On
            // a loaded node that queue held a handoff batch for minutes.
            let _ = handle
                .residency
                .slot()
                .turn_cell(cell, |worker| worker.own_cell(cell, None))
                .await;
            // Dropping the handle drops its residency, which is what gives
            // the isolate its place back — and what lets `retire` reclaim
            // the isolate once no cell is left in it.
            drop(handle);
        }
        // After the give-back, so the root cannot start another facet call,
        // and before the facet streams stop, so no write reaches a file that
        // the facet's eviction unlinked.
        crate::js::release_root_facets(cell, epoch, crate::js::RootRelease::Stop).await;
        let Some(replication) = &self.replication else {
            // Without replication no `stop_root` waits for a clone in flight,
            // so wait here: a clone still writing would otherwise leave its
            // target empty or write into a file the next start already uses.
            self.facets.settled(cell).await;
            self.facets.forget(cell, epoch);
            return Ok(());
        };
        // The root and its facets stop in the order `FacetStreams::stop_root`
        // owns, which a test drives through its failures.
        let stop_root = |facet_streams: Vec<String>| {
            let mode = &mode;
            async move {
                // Every stop releases the handle, and this does not consult
                // `stopped_runtime`. The replication entry is created by
                // `Effect::Restore` and the registry entry by
                // `Effect::StartRuntime`, so the entry outlives a start that fails
                // between the two and there is nothing else that would ever remove
                // it. Its lifetime is the activation's, not the registry's.
                //
                // The mode pairs the durability authority with the file outcome.
                // Passing these as independent booleans let cleanup close a proved
                // remote restore in place, where no later activation could use it.
                match &mode {
                    // A failed final sync leaves the handle and files in place.
                    // This call is therefore intentionally retryable after the
                    // runtime itself has already stopped. An abandoned one is not:
                    // it returns `EvictionAbandoned`, and the caller ends the stop
                    // instead of trying again.
                    StopMode::Evict { retained, abandon } => replication
                        .evict(
                            cell,
                            epoch,
                            // A facet keeps no database past its stop, and its
                            // epoch already holds the objects it published, so a
                            // facet that opened at the epoch the root resumes at
                            // could be restored into neither. The root's wake
                            // claims the next epoch instead.
                            match retained {
                                crate::ltx_repl::Retained::Resumable
                                    if !facet_streams.is_empty() =>
                                {
                                    crate::ltx_repl::Retained::Base
                                }
                                retained => *retained,
                            },
                            abandon.as_deref(),
                        )
                        .await
                        .map(|_| ()),
                    StopMode::Rebase => replication.release(cell, epoch).await,
                    StopMode::FailedStart { prove, .. } => {
                        replication
                            .stop_after_failed_start(cell, epoch, *prove)
                            .await
                    }
                    StopMode::CloseInPlace => replication.close_in_place(cell, epoch).await,
                    StopMode::Discard => {
                        replication.ltx().discard(cell, epoch);
                        Ok(())
                    }
                }
            }
        };
        let stop_facet = |facet: String| {
            let mode = &mode;
            async move {
                // A retry after the facet's stream was stopped has nothing left
                // to stop. One after shutdown took the handle cannot tell.
                if !replication.ltx().is_resident(&facet, epoch) {
                    return absent_stream(
                        replication.ltx().standing(&facet, epoch),
                        mode,
                        &facet,
                        epoch,
                    );
                }
                match mode {
                    // A facet keeps no local file past an eviction: its handler
                    // writes through a connection of its own, which can outlive
                    // the root's stop, and a preserved file would become the
                    // next activation's baseline. The root is gone by now, so
                    // the eviction is not abandoned.
                    StopMode::Evict { .. } => replication
                        .evict(&facet, epoch, crate::ltx_repl::Retained::Nothing, None)
                        .await
                        .map(|_| ()),
                    StopMode::Rebase => replication.release(&facet, epoch).await,
                    StopMode::FailedStart { prove, .. } => {
                        replication
                            .stop_after_failed_start(&facet, epoch, *prove)
                            .await
                    }
                    StopMode::CloseInPlace => replication.close_in_place(&facet, epoch).await,
                    StopMode::Discard => {
                        replication.ltx().discard(&facet, epoch);
                        Ok(())
                    }
                }
            }
        };
        if matches!(mode, StopMode::FailedStart { .. }) {
            // The root and its facets, before the first proof: a facet is
            // proven after its root, and nothing may capture it from a damaged
            // log in between.
            replication.ltx().capture_continuing_only(cell, epoch);
            for facet in self.facets.resident(cell, epoch) {
                replication.ltx().capture_continuing_only(&facet, epoch);
            }
        }
        let root_resident = replication.ltx().is_resident(cell, epoch);
        if !root_resident {
            absent_stream(replication.ltx().standing(cell, epoch), &mode, cell, epoch)?;
        }
        let stopped = self
            .facets
            .stop_root(
                cell,
                epoch,
                root_resident,
                match &mode {
                    StopMode::FailedStart {
                        deadline_mono_ms, ..
                    } => *deadline_mono_ms,
                    _ => None,
                },
                stop_root,
                stop_facet,
            )
            .await;
        // Nothing retries a stop that is over, so what ended its streams is
        // no longer needed.
        if stopped.is_ok() {
            replication.ltx().forget_endings(cell, epoch);
        }
        stopped
    }

    pub async fn fetch_cell(
        &self,
        cell: String,
        name: Option<String>,
        request: RuntimeFetch,
        cancel: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> anyhow::Result<HttpResponse> {
        let RuntimeFetch {
            url,
            method,
            body,
            headers,
            request_id,
            order,
            parent,
            operator_ingress,
        } = request;
        let admitted = match self.admit_cell_request(&cell)? {
            Some(admitted) => admitted,
            None => {
                return Ok(HttpResponse {
                    status: 503,
                    headers: vec![
                        ("retry-after".to_string(), "1".to_string()),
                        ("x-celld-overload".to_string(), "cell".to_string()),
                    ],
                    body: b"cell request limit reached".to_vec(),
                    websocket: None,
                    stream: None,
                    write_position: None,
                    observed_position: None,
                });
            }
        };
        let AdmittedCellRequest {
            affiliation,
            permit,
        } = admitted;
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = CellJob::Fetch {
            request_id,
            scope: cell,
            name,
            url,
            method,
            body,
            headers,
            reply,
            order,
            operator_ingress,
        };
        let cancellation = if let Some(request_id) = request_id {
            let mut requests = self
                .remote_requests
                .lock()
                .expect("request registry poisoned");
            requests.prune();
            if matches!(
                requests.states.remove(&request_id),
                Some(RemoteRequestState::PendingAbort(_))
            ) {
                requests.completed(request_id);
                return Err(anyhow!("the client disconnected before dispatch"));
            }
            Some(requests.active(request_id))
        } else {
            None
        };
        let alarm_reporter = self.alarm_reporter.clone();
        let drive_cancellation = cancellation.clone();
        tokio::spawn(async move {
            let _permit = permit;
            drive_cell_with_request_cancellation(
                affiliation,
                job,
                Some(alarm_reporter),
                parent,
                drive_cancellation,
            )
            .await;
        });
        let result = receive_cell_fetch_reply(receive, cancellation, cancel).await;
        if let Some(request_id) = request_id {
            let mut requests = self
                .remote_requests
                .lock()
                .expect("request registry poisoned");
            requests.completed(request_id);
        }
        result
    }

    /// Tell a cell to abandon a fetch, by name.
    ///
    /// `fetch_cell` drops its reply receiver and returns when its explicit
    /// cancellation signal arrives. A caller that learns about a hang-up only
    /// in a destructor has no future left to receive that signal, so it uses
    /// this direct path instead.
    pub fn abort_fetch(&self, cell: &str, request_id: js::RequestId) {
        let mut requests = self
            .remote_requests
            .lock()
            .expect("request registry poisoned");
        requests.prune();
        requests.abort(request_id);
        drop(requests);
        let _ = cell;
    }

    /// Whether `cell` is resident on this node.
    pub(crate) fn is_published(&self, cell: &str) -> bool {
        self.cells
            .lock()
            .expect("cell registry poisoned")
            .published
            .contains_key(cell)
    }

    pub fn published_epoch(&self, cell: &str) -> Option<u64> {
        self.cells
            .lock()
            .expect("cell registry poisoned")
            .published
            .get(cell)
            .map(|handle| handle.epoch)
    }

    pub fn alarm(&self, cell: &str) -> Option<i64> {
        self.with_alarm(cell, |at_ms| at_ms)
    }

    /// Read the cell's alarm cache and call `f` before the registry lock is
    /// released. The reporter sends under the same lock, so whatever `f`
    /// sends is ordered with the reporter's sends: a read taken here cannot
    /// reach the core after a fresher report (see `alarm_reporter`).
    pub fn with_alarm<T>(&self, cell: &str, f: impl FnOnce(Option<i64>) -> T) -> T {
        self.with_alarm_snapshot(cell, |alarm| f(alarm.at_ms()))
    }

    /// Tell the core that the flusher now covers this cell's current alarm.
    /// Read and sent under the registry lock like every report, so the
    /// confirmation describes the installation that is current when it is
    /// sent, never an older one a re-arm has replaced. Nothing is sent while
    /// the current installation is uncovered or the cell has no alarm.
    pub(crate) fn report_alarm_coverage(&self, cell: &str) {
        self.with_alarm_snapshot(cell, |alarm| {
            if alarm.at_ms().is_some() && self.alarm_covered(cell, alarm) {
                (self.alarm_observer)(cell.to_string(), alarm, true);
            }
        });
    }

    pub(crate) fn with_alarm_snapshot<T>(
        &self,
        cell: &str,
        f: impl FnOnce(celld_logic::wake::AlarmSnapshot) -> T,
    ) -> T {
        let cells = self.cells.lock().expect("cell registry poisoned");
        let alarm = cells
            .published
            .get(cell)
            .or_else(|| cells.starting.get(cell))
            .map(|handle| handle.alarm)
            .unwrap_or_else(|| celld_logic::wake::AlarmSnapshot::without_wake(None));
        f(alarm)
    }

    pub async fn fire_alarm(
        &self,
        op: celld_logic::OpId,
        cell: String,
        scheduled_ms: i64,
        started: tokio::sync::oneshot::Sender<()>,
    ) -> anyhow::Result<(celld_logic::wake::AlarmSnapshot, bool, Option<u64>)> {
        let request_id = js::next_request_id();
        let cancel = self
            .alarm_requests
            .lock()
            .expect("alarm registry poisoned")
            .begin(cell.clone(), op, request_id);
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = CellJob::Alarm {
            request_id: Some(request_id),
            scope: cell.clone(),
            scheduled_ms,
            claim: js::AlarmDispatch::Due,
            reply,
            started: Some(started),
        };
        let guard = AlarmRequestGuard {
            registry: self.alarm_requests.clone(),
            cell: cell.clone(),
            op,
            request: request_id,
        };
        let isolate = self.cell_isolate(&cell)?;
        let alarm_reporter = self.alarm_reporter.clone();
        let drive = crate::asyncrt::spawn(async move {
            let _guard = guard;
            drive_alarm(isolate, job, Some(alarm_reporter)).await
        });
        if cancel {
            js::abort_request_for_shutdown(request_id);
        }
        let result = receive.await.context("cell isolate dropped alarm result")?;
        match result {
            // A handler that returned settled its claim inside its completion
            // turn (`Answer::Alarm`), so the snapshot and the delta it replied
            // with are already final and nothing below reads the drive's
            // position. The drive itself runs on, because a completed cell
            // event keeps its pending I/O (`completed_cell_event`), exactly as
            // it does after a fetch answers. Waiting for it here held the
            // core in `AlarmState::Firing` until the leftover I/O ended or the
            // operation deadline expired the firing, so an `alarm()` that left
            // one pending `setTimeout` behind (an `AbortSignal.timeout` no
            // longer does: it cannot keep an event alive) delayed every
            // re-arm by up to `CELLD_OPERATION_DEADLINE_MS`, and the core
            // booked a handler that succeeded as a stuck one
            // (denoland/celld#228).
            Ok((alarm, wrote)) => {
                watch_detached_alarm_drive(drive, &cell, op);
                Ok((alarm, self.alarm_covered(&cell, alarm), wrote))
            }
            Err(error) => {
                // A cancelled or failed alarm settles its claim in the drive's
                // final isolate turn. The event reply is itself held behind
                // every wake-entry arm, so waiting for the drive makes that
                // final cache authoritative before the core sees completion.
                let final_write = match drive.await {
                    Ok(result) => result?,
                    // The runtime ended under the drive: the alarm is not
                    // settled, so it fails and is retried, not a core panic.
                    Err(error) if error.cancelled => {
                        return Err(anyhow::anyhow!("the cell alarm drive was cancelled"))
                    }
                    Err(error) => panic!("cell alarm drive task panicked: {error:?}"),
                };
                // The drive completed its final isolate turn before this
                // branch. Its alarm cache is therefore authoritative even
                // when the handler failed: `Some` is the automatic retry or
                // an explicit re-arm, and `None` is an explicit change which
                // wins over retry. Returning the old firing as an error would
                // resurrect an alarm which storage no longer contains and
                // leave a draining cell permanently uncovered.
                //
                // The position travels as it does for a success. What the
                // handler committed before it failed, and the retry record
                // the final turn wrote, are unproven writes the core must
                // prove before a reader can reveal them; without a position
                // the alarm settled at once and opened no barrier (#715).
                // A handler that rejected settled its claim before its error
                // left, so the error carries the whole delta; one that
                // failed before or between turns had its record written by
                // the final turn, whose sample is the later one.
                let alarm = self.with_alarm_snapshot(&cell, |alarm| alarm);
                Ok((
                    alarm,
                    self.alarm_covered(&cell, alarm),
                    final_write.max(js::failed_write_position(&error)),
                ))
            }
        }
    }

    pub fn abort_alarm(&self, cell: &str, op: celld_logic::OpId) {
        let request = self
            .alarm_requests
            .lock()
            .expect("alarm registry poisoned")
            .aborting(cell, op);
        if let Some(request) = request {
            js::abort_request_for_shutdown(request);
        }
    }

    /// Run `webSocketOpen`. The answer is the position the handler's writes
    /// reached, or the error carries it, so the caller can open their barrier.
    pub async fn ws_open(
        &self,
        cell: String,
        ws_id: u64,
        protocol: String,
    ) -> anyhow::Result<Option<u64>> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = CellJob::WsOpen {
            scope: cell.clone(),
            ws_id,
            facet_opening: None,
            protocol,
            reply,
        };
        self.cell_event(&cell, job, receive, "cell isolate dropped WebSocket open")
            .await
    }

    /// Run `webSocketOpen` in the facet `scope` that dialed `ws_id`. A write
    /// of the handler is proved by the facet's next output, as for
    /// `facet_ws_closed`.
    pub async fn facet_ws_open(
        &self,
        scope: String,
        facet: &js::FacetSocket,
        ws_id: u64,
        protocol: String,
    ) -> anyhow::Result<()> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = CellJob::WsOpen {
            scope: scope.clone(),
            ws_id,
            facet_opening: Some(facet.opening),
            protocol,
            reply,
        };
        self.facet_event(
            &scope,
            facet,
            job,
            receive,
            "facet isolate dropped WebSocket open",
        )
        .await
        .map(|_| ())
    }

    pub async fn rpc(
        &self,
        cell: String,
        name: Option<String>,
        method: String,
        args: js::RpcData,
        request_id: Option<js::RequestId>,
    ) -> anyhow::Result<js::RpcOutcome> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = CellJob::Rpc {
            request_id,
            scope: cell.clone(),
            name,
            method,
            args,
            reply,
        };
        self.cell_event(&cell, job, receive, "cell isolate dropped RPC result")
            .await
    }

    pub async fn ws_message(
        &self,
        cell: String,
        ws_id: u64,
        data: js::WsIn,
        started: tokio::sync::oneshot::Sender<()>,
    ) -> anyhow::Result<js::WsDispatch> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = CellJob::WsMessage {
            scope: cell.clone(),
            ws_id,
            facet_opening: None,
            data,
            started: Some(started),
            reply,
        };
        self.cell_event(
            &cell,
            job,
            receive,
            "cell isolate dropped WebSocket message",
        )
        .await
    }

    /// Run `webSocketClose`. The answer is the position the handler's writes
    /// reached, or the error carries it, so the caller can open their barrier.
    pub async fn ws_closed(
        &self,
        cell: String,
        ws_id: u64,
        code: u16,
        reason: String,
        was_clean: bool,
    ) -> anyhow::Result<Option<u64>> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = CellJob::WsClosed {
            scope: cell.clone(),
            ws_id,
            facet_opening: None,
            code,
            reason,
            was_clean,
            reply,
        };
        self.cell_event(&cell, job, receive, "cell isolate dropped WebSocket close")
            .await
    }

    /// Run `webSocketMessage` in the facet `scope` that accepted `ws_id`.
    ///
    /// The frames leave only after the facet's stream proves every write the
    /// facet committed, as a facet's reply waits in `op_facet_fetch`. The
    /// answer carries no position: a facet's write positions count in the
    /// facet's stream, and the root cell's gate would read them as its own.
    pub async fn facet_ws_message(
        &self,
        scope: String,
        facet: &js::FacetSocket,
        ws_id: u64,
        data: js::WsIn,
        started: tokio::sync::oneshot::Sender<()>,
    ) -> anyhow::Result<js::WsDispatch> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = CellJob::WsMessage {
            scope: scope.clone(),
            ws_id,
            facet_opening: Some(facet.opening),
            data,
            started: Some(started),
            reply,
        };
        let dispatch = self
            .facet_event(
                &scope,
                facet,
                job,
                receive,
                "facet isolate dropped WebSocket message",
            )
            .await?;
        js::prove_facet_stream(facet.stream.clone(), facet.epoch).await?;
        Ok(js::WsDispatch {
            frames: dispatch.frames,
            write_position: None,
            observed_position: None,
        })
    }

    /// Run `webSocketClose` in the facet `scope` that accepted `ws_id`. A
    /// write of the handler is proved by the facet's next output, which
    /// waits for the facet's whole stream.
    pub async fn facet_ws_closed(
        &self,
        scope: String,
        facet: &js::FacetSocket,
        ws_id: u64,
        code: u16,
        reason: String,
        was_clean: bool,
    ) -> anyhow::Result<()> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = CellJob::WsClosed {
            scope: scope.clone(),
            ws_id,
            facet_opening: Some(facet.opening),
            code,
            reason,
            was_clean,
            reply,
        };
        self.facet_event(
            &scope,
            facet,
            job,
            receive,
            "facet isolate dropped WebSocket close",
        )
        .await
        .map(|_| ())
    }

    /// Start one event of a facet's socket and wait for its answer.
    ///
    /// A loaded Worker's isolate stays alive while its root's record holds
    /// it. Any other facet runs in the root's own isolate, which the root's
    /// residency pins. A facet that closed in either place is refused by the
    /// event's own first turn (`facet_socket_refusal`).
    async fn facet_event<T>(
        &self,
        scope: &str,
        facet: &js::FacetSocket,
        job: CellJob,
        receive: tokio::sync::oneshot::Receiver<anyhow::Result<T>>,
        dropped: &'static str,
    ) -> anyhow::Result<T> {
        let isolate = match js::recorded_facet_slot(&facet.root, facet.epoch, scope) {
            Some(slot) => slot.affiliate(),
            None => self.cell_isolate(&facet.root)?,
        };
        // No alarm reporter: a facet cannot set an alarm.
        run_cell_event(isolate, job, None, receive, dropped).await
    }

    /// The isolate a published cell's events run in.
    fn cell_isolate(&self, cell: &str) -> anyhow::Result<crate::pool::Affiliation> {
        // The affiliation is taken UNDER the registry lock, while the
        // cell's Residency provably pins the slot, and it is held by the
        // driver for the event's entire async lifetime — including while
        // the event is suspended awaiting host I/O. Without it, a
        // suspended event holds only a bare Arc<Slot>: stop_cell() drops
        // the Residency, the pool reaps the "drained" isolate, and the
        // resumed event enters a freed worker and aborts the process
        // (denoland/celld#147).
        self.cells
            .lock()
            .expect("cell registry poisoned")
            .published
            .get(cell)
            .map(|handle| handle.residency.slot().affiliate())
            .ok_or_else(|| anyhow!("cell runtime is not published: {cell}"))
    }

    /// Reserve one fetch against a published cell and return its isolate
    /// affiliation with the reservation. Returning either value alone would
    /// let a caller run work that the target did not admit or release the
    /// admission before the event's asynchronous lifetime ended.
    fn admit_cell_request(&self, cell: &str) -> anyhow::Result<Option<AdmittedCellRequest>> {
        let cells = self.cells.lock().expect("cell registry poisoned");
        let handle = cells
            .published
            .get(cell)
            .ok_or_else(|| anyhow!("cell runtime is not published: {cell}"))?;
        let Some(permit) = handle.requests.acquire() else {
            let in_flight = handle.requests.in_flight.load(Ordering::Acquire);
            if !handle.requests.saturated.swap(true, Ordering::AcqRel) {
                tracing::warn!(
                    event = "cell_overload_refused",
                    scope = %cell,
                    node = %self.node,
                    region = %self.region,
                    in_flight,
                    limit = handle.requests.limit,
                    "refused work for a saturated cell"
                );
            }
            return Ok(None);
        };
        Ok(Some(AdmittedCellRequest {
            affiliation: handle.residency.slot().affiliate(),
            permit,
        }))
    }

    /// Start one cell event and wait for its answer.
    ///
    /// The event is driven by its own task, so this future holds nothing
    /// while it waits: the isolate is taken and given back one turn at a
    /// time by `drive_cell`.
    async fn cell_event<T>(
        &self,
        cell: &str,
        job: CellJob,
        receive: tokio::sync::oneshot::Receiver<anyhow::Result<T>>,
        dropped: &'static str,
    ) -> anyhow::Result<T> {
        let isolate = self.cell_isolate(cell)?;
        run_cell_event(
            isolate,
            job,
            Some(self.alarm_reporter.clone()),
            receive,
            dropped,
        )
        .await
    }
}

/// Drive one cell event in `isolate` on a task of its own, and wait for its
/// answer.
async fn run_cell_event<T>(
    isolate: crate::pool::Affiliation,
    job: CellJob,
    report: Option<AlarmReporter>,
    receive: tokio::sync::oneshot::Receiver<anyhow::Result<T>>,
    dropped: &'static str,
) -> anyhow::Result<T> {
    tokio::spawn(drive_cell(isolate, job, report, None));
    receive.await.context(dropped)?
}

fn restored_alarm_from_persisted(
    _cell: &str,
    persisted: Option<(i64, i64, u32, u32)>,
    covered: impl FnOnce(i64) -> bool,
) -> Option<celld_logic::RestoredAlarm> {
    let at_ms = match persisted {
        Some((at_ms, ..)) => at_ms,
        None => -1,
    };
    if at_ms < 0 {
        return None;
    }
    // The restore hint grants no publication or retirement authority. The
    // opened SQLite connection installs the new writer identity first.
    Some(celld_logic::RestoredAlarm {
        at_ms,
        covered: covered(at_ms),
    })
}

/// The caller's trace context, when the ingress request carried one.
/// Malformed headers are ignored; nothing here is trusted for anything
/// but correlation and (under parentbased samplers, deliberately) the
/// sampling decision.
fn inbound_parent(job: &crate::WorkerJob) -> Option<crate::telemetry::ParentContext> {
    if !crate::telemetry::active() {
        return None;
    }
    let crate::WorkerJob::Fetch { headers, .. } = job else {
        return None;
    };
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("traceparent"))
        .and_then(|(_, value)| crate::telemetry::parse_traceparent(value))
}

/// An op in flight, carrying the id of the promise it will resolve.
type PendingOp = std::pin::Pin<
    Box<dyn std::future::Future<Output = (u64, Result<asyncrt::OpOut, String>)> + Send>,
>;

/// The ops one request is waiting on. Per request, not per isolate: that is
/// what deleting the pump means, and it is why no attribution table exists.
type Ops = futures_util::stream::FuturesUnordered<PendingOp>;

fn adopt(ops: &mut Ops, started: Vec<js::Op>) {
    for (id, future) in started {
        ops.push(Box::pin(async move { (id, future.await) }));
    }
}

/// The ops that a resumed event started. An op that waits for another event's
/// transaction goes back among the ops in flight, so the budget and the
/// cancellation of its event still end the wait.
fn started_by(ops: &mut Ops, resumed: js::Resumed) -> Vec<js::Op> {
    match resumed {
        js::Resumed::Ran(started) => started,
        js::Resumed::Waits(op, woken, result) => {
            ops.push(Box::pin(async move {
                let _ = woken.await;
                (op, result)
            }));
            Vec::new()
        }
    }
}

/// Cancel native futures and remove their JavaScript resolvers together.
///
/// A failed handler can still own a gated reply, but none of its handler ops
/// can re-enter the isolate while that detached gate waiter finishes.
fn abort_ops(ops: &mut Ops, entry: &mut js::InFlight) {
    ops.clear();
    entry.abandon();
}

/// Drive one stateless request to completion, one turn at a time.
///
/// The loop the pump used to run, owned by the request instead. Between turns
/// it holds no isolate — only its affiliation, which is memory rather than
/// CPU — so a handler awaiting I/O stops nothing else in that isolate.
/// This compatibility entry owns any cancellation lifetime that it creates.
/// A caller with an abort publisher must use
/// `RequestCancellationLifetime::drive_stateless_fetch` instead.
#[doc(hidden)]
pub fn drive(
    slot: Arc<crate::pool::Slot>,
    job: crate::WorkerJob,
    telemetry: Option<(Arc<str>, Arc<str>)>,
) -> impl std::future::Future<Output = ()> + Send + 'static {
    drive_affiliated(
        slot.affiliate(),
        StatelessWorkerJob::driver_owned(job),
        telemetry,
    )
}

fn drive_affiliated(
    affiliation: crate::pool::Affiliation,
    job: StatelessWorkerJob,
    telemetry: Option<(Arc<str>, Arc<str>)>,
) -> impl std::future::Future<Output = ()> + Send + 'static {
    drive_affiliated_with_budget(affiliation, job, telemetry, js::handler_budget())
}

fn drive_affiliated_with_budget(
    affiliation: crate::pool::Affiliation,
    job: StatelessWorkerJob,
    telemetry: Option<(Arc<str>, Arc<str>)>,
    budget: Duration,
) -> impl std::future::Future<Output = ()> + Send + 'static {
    let StatelessWorkerJob { job, cancellation } = job;
    let driving = drive_affiliated_inner(affiliation, job, telemetry, budget);
    drive_with_request_cancellation(driving, cancellation)
}

async fn drive_affiliated_inner(
    affiliation: crate::pool::Affiliation,
    job: crate::WorkerJob,
    telemetry: Option<(Arc<str>, Arc<str>)>,
    budget: Duration,
) {
    let slot = affiliation.slot().clone();
    // One sampling decision per request, shared by the SERVER span and
    // the turn context the handler's console/fetch children inherit. A
    // caller's traceparent is honored per the spec: ids adopted either
    // way, its sampled flag deciding only under a parentbased sampler.
    let remote = telemetry.as_ref().and_then(|_| inbound_parent(&job));
    let trace = telemetry
        .as_ref()
        .and_then(|_| crate::telemetry::start_trace_with_parent(remote.as_ref()));
    let recording = trace.and_then(crate::telemetry::TraceContext::recording_ids);
    let mut timing = telemetry.map(|(node, region)| {
        StatelessTiming::start(&job, slot.id, node, region, recording, remote)
    });
    // Admission created `affiliation` before returning the isolate. It stays
    // here for the request's whole life, so maintenance cannot free the heap
    // between placement and this first turn or while a promise is suspended.
    let _affiliation = affiliation;
    drive_worker(
        &slot,
        job,
        trace,
        budget,
        |entry| {
            if let Some(timing) = &mut timing {
                timing.answered(entry);
            }
        },
        |_| {},
    )
    .await;
}

// Both worker placements use the same execution loop. Keep observation at
// each turn separate from completion: response timing excludes waitUntil,
// while the worker-on-cell span includes it. Neither observer owns cleanup.
async fn drive_worker(
    slot: &crate::pool::Slot,
    job: crate::WorkerJob,
    trace: Option<crate::telemetry::TraceContext>,
    budget: Duration,
    mut after_turn: impl FnMut(&js::InFlight),
    on_finish: impl FnOnce(&js::InFlight),
) {
    let mut ops = Ops::new();

    // Whether the retire deadline binds this event is what it was when the
    // event began: sampled in the turn, after any queueing for the isolate,
    // so a request that waited past the deadline is not ended for it, while
    // work already running when the timer fires, a turn included, is.
    let mut binds = false;
    let (begun, started) = slot
        .turn(|worker| {
            binds = !slot.deadline_forced();
            worker.turn_begin(job, trace)
        })
        .await;
    let mut retire = binds.then_some(slot);
    // Nothing is in flight; the reply already carries the error.
    let Some(mut entry) = begun else {
        drop(started);
        return;
    };
    if entry.keeps_native_ops() {
        adopt(&mut ops, started);
    } else {
        drop(started);
        abort_ops(&mut ops, &mut entry);
    }
    after_turn(&entry);

    loop {
        while !entry.finished() {
            let wake = wake_with_cross_entry_gate(&mut ops, &mut entry, budget, retire).await;
            let started = match wake {
                Wake::Op(op, result) => {
                    let resumed = slot
                        .turn(|worker| worker.turn_resume(&mut entry, op, result))
                        .await;
                    started_by(&mut ops, resumed)
                }
                Wake::GatedReply(completion) => {
                    entry.finish_gated_reply(completion);
                    Vec::new()
                }
                Wake::CancelGatedReply => {
                    entry.cancel_gated_reply(js::CancelCause::Client);
                    Vec::new()
                }
                Wake::CrossEntryGateChanged => {
                    entry.finish_cross_entry_gates();
                    Vec::new()
                }
                Wake::Cancelled { cause } => {
                    if matches!(
                        cause,
                        js::CancelCause::Superseded | js::CancelCause::MemoryReset
                    ) {
                        retire = None;
                    }
                    let started = slot
                        .turn(|worker| worker.turn_cancel_for(&mut entry, cause))
                        .await;
                    entry.cancel_gated_reply(cause);
                    started
                }
                Wake::BackgroundExpired => {
                    // Look in once before ending it: the work may have settled
                    // since the last turn, which only a turn observes.
                    let started = slot.turn(|worker| worker.turn_poll(&mut entry)).await;
                    if entry.has_background() || entry.has_keep_alive() {
                        log_background_forced(&entry, budget);
                        let cause = js::CancelCause::BackgroundBudget;
                        let cancelled = slot
                            .turn(|worker| worker.turn_cancel_for(&mut entry, cause))
                            .await;
                        entry.cancel_gated_reply(cause);
                        cancelled
                    } else {
                        started
                    }
                }
                Wake::Expired => {
                    let bounded = entry.lingering_left(budget).is_some();
                    entry.time_out(budget);
                    // An event the budget bounds ends with it: its sockets are
                    // closed, as when an event retires, and the work that lives
                    // as long as the event is dropped.
                    if bounded {
                        entry.finish_cross_entry_gates();
                        abort_ops(&mut ops, &mut entry);
                    }
                    Vec::new()
                }
                Wake::Idle => {
                    entry.stuck();
                    Vec::new()
                }
                Wake::PendingEventIdle => {
                    slot.turn(|worker| worker.turn_cancel_pending_events(&mut entry))
                        .await
                }
                Wake::Poll => slot.turn(|worker| worker.turn_poll(&mut entry)).await,
            };
            if entry.keeps_native_ops() {
                adopt(&mut ops, started);
            } else {
                drop(started);
                abort_ops(&mut ops, &mut entry);
            }
            after_turn(&entry);
        }
        // Another event's turn can hand this one an op after the driver's
        // last take and before it retires. Close the mailbox in the same step
        // that finds it empty, so no hand-off lands between the check and the
        // close. A finished event that keeps native work resumes the drive
        // with what it finds; one that does not will never poll it, so its
        // promise rejects instead of pending for ever.
        if entry.close_mailbox_if_idle() {
            break;
        }
        if entry.keeps_native_ops() {
            adopt(&mut ops, entry.take_handed_ops());
            after_turn(&entry);
            continue;
        }
        let (found, started) = slot
            .turn(|worker| worker.turn_reject_trailing_handed_ops(&mut entry))
            .await;
        // The rejections ran their continuations, which can start work.
        if entry.keeps_native_ops() {
            adopt(&mut ops, started);
        } else {
            drop(started);
            abort_ops(&mut ops, &mut entry);
        }
        after_turn(&entry);
        if !found {
            break;
        }
    }

    on_finish(&entry);
    // Dropping `ops` aborts whatever is still pending, which is what a region
    // does on every exit path; their resolvers have to go with them.
    entry.finish_tail_report();
    entry.abandon();
}

/// # The order at the end of a node
///
/// 1. The requests the node admitted finish, and the drain token is taken.
/// 2. The core stops each resident cell: the stream's stop proves its final
///    position (`LtxRepl::evict` or `release`, which end it `Ending::Proven`),
///    and only then is the record of the cell released. A stop that fails
///    keeps the record. A crash before the release leaves a record that names
///    this node, and its successor recovers the node log, as after a kill.
/// 3. At the drain deadline the cells that are left keep their records.
/// 4. The accepted connections flush.
/// 5. The node log is sealed, only when every shipped frame is covered by the
///    bucket and no stream left an undrained tail. A log that is not sealed
///    stays open, and the successor recovers it.
/// 6. A preserved restart closes its cells after their proofs
///    (`close_for_reload`) and writes the certificate that the next process
///    reads.
/// 7. The replicator shuts down (`shutdown_local_fallback`): the handles it
///    still holds are taken without a proof and without their tails recorded
///    (`Standing::TakenByShutdown`).
/// 8. The process exits.
///
/// No record is released after step 7 and none without step 2's proof, which is
/// what `absent_stream` keeps: a stop that finds its stream's handle gone asks
/// how it ended, and fails for a stream that step 7 took, so that the retry of
/// a stop that was cut by the deadline cannot release a record that the
/// proof never covered. A crash between any two steps leaves the records of
/// the cells it had not released, and the open node log, for the successor.
///
/// What a stop does with a stream whose handle is gone from the replicator.
///
/// The absence of a handle never says the stream was proven. A stop that
/// ended it says how (`Standing::Ended`), and a stream that was never here has
/// nothing to stop. A stream that shutdown took was neither proven nor
/// recorded: the stop fails, so that the cell's record is not released and the
/// next owner recovers the node log that may hold the acknowledged tail. A
/// stop that closes in place for want of authority releases nothing, and a
/// failed start that never ran has acknowledged nothing.
fn absent_stream(
    standing: crate::ltx_repl::Standing,
    mode: &StopMode,
    stream: &str,
    epoch: u64,
) -> anyhow::Result<()> {
    use crate::ltx_repl::Standing;
    match standing {
        Standing::Resident | Standing::Ended(_) | Standing::NeverHere => Ok(()),
        Standing::TakenByShutdown
            if matches!(
                mode,
                StopMode::CloseInPlace | StopMode::FailedStart { prove: false, .. }
            ) =>
        {
            Ok(())
        }
        Standing::TakenByShutdown => Err(anyhow!(
            "shutdown took {stream} epoch {epoch} before its stop proved it: its record stays \
             for the next owner, which recovers the node log first"
        )),
    }
}

/// What the driver of an event with `started` for ops wakes for first, for a
/// test.
#[cfg(test)]
pub(crate) async fn first_wake_for_test(
    started: Vec<js::Op>,
    entry: &mut js::InFlight,
    budget: Duration,
) -> &'static str {
    let mut ops = Ops::new();
    adopt(&mut ops, started);
    match wake(&mut ops, entry, budget, None).await {
        Wake::Op(..) => "op",
        Wake::Poll => "poll",
        Wake::Expired => "expired",
        _ => "other",
    }
}

/// What next moves a suspended request.
enum Wake {
    /// One of its own ops finished.
    Op(u64, Result<asyncrt::OpOut, String>),
    /// The detached output-gate waiter sent, or abandoned, the final reply.
    GatedReply(Result<js::GatedReplyCompletion, tokio::sync::oneshot::error::RecvError>),
    /// The handler has answered, so cancel its detached reply gate without
    /// entering JavaScript again.
    CancelGatedReply,
    /// A cross-entry claim changed, or subscribing closed a retirement gap.
    CrossEntryGateChanged,
    /// Its client hung up, shutdown forced the complete event to retire, or its
    /// deployment outlived the retire deadline.
    Cancelled { cause: js::CancelCause },
    /// It ran past the handler budget without answering.
    Expired,
    /// Its `waitUntil` work ran past the background budget after it answered.
    BackgroundExpired,
    /// Nothing outstanding could ever move it.
    Idle,
    /// A nested Worker entrypoint is pending without native work. Reject that
    /// call inside JavaScript so the enclosing event can catch the failure.
    PendingEventIdle,
    /// Nothing of its own is outstanding, but another event of the same cell
    /// still could settle it. Look in and see.
    Poll,
}

fn take_cancellation_wake(
    retire: Option<&crate::pool::Slot>,
    request_id: Option<js::RequestId>,
) -> Option<Wake> {
    js::take_request_cancellation(request_id)
        .then(|| Wake::Cancelled {
            cause: js::take_shutdown_cancellation(request_id).unwrap_or(js::CancelCause::Client),
        })
        .or_else(|| retire_wake(retire))
}

/// The retire deadline of this isolate's deployment has passed, so end the
/// event as a shutdown ends it. The timer that raises it runs once per
/// superseded generation; a driver pays one relaxed load where it already
/// samples its own cancellation. `retire` is `None` for an event that began
/// after the deadline, and once the event has been ended.
fn retire_wake(retire: Option<&crate::pool::Slot>) -> Option<Wake> {
    let slot = retire.filter(|slot| slot.deadline_forced())?;
    Some(Wake::Cancelled {
        cause: if slot.memory_reset() {
            js::CancelCause::MemoryReset
        } else {
            js::CancelCause::Superseded
        },
    })
}

/// Arm the retire bell for a wait that nothing else bounds, or hand back the
/// wake when the deadline has already passed. The bell is taken before the
/// flag is read, so a deadline that lands between the read and the wait is
/// still heard.
///
/// `always` is for the post-answer waits with no budget and no request id to
/// sample (`waitUntil` and leftover work). They run after the response, off
/// the latency-critical path, and may have parked long before the deploy that
/// superseded them, so they take the bell whatever the generation's state: a
/// wait that parked while it served has no other way to hear the deadline.
/// That costs the bell's waiter-list lock on its first poll and again on
/// drop, once per wake.
///
/// A wait already bounded by a budget or the cancellation tick passes
/// `always: false`. It arms the bell only for a superseded generation, so a
/// serving one pays one relaxed load per pass and nothing else. A wait that
/// began serving and is bounded ends at its next wake, which reads the
/// deadline flag.
fn arm_retire(
    retire: Option<&crate::pool::Slot>,
    always: bool,
) -> Result<Option<Notified<'_>>, Wake> {
    let Some(slot) = retire.filter(|slot| always || slot.superseded()) else {
        return Ok(None);
    };
    let bell = slot.retire_notified();
    match retire_wake(retire) {
        Some(wake) => Err(wake),
        None => Ok(Some(bell)),
    }
}

/// Resolves when the retire deadline of this event's deployment passes. Take
/// the bell, then check [`retire_wake`], then wait: a deadline between the
/// last two is still heard. Never resolves for an event that is not eligible.
async fn retire_bell(bell: Option<Notified<'_>>) {
    match bell {
        Some(bell) => bell.await,
        None => std::future::pending().await,
    }
}

/// Resolves when the time `waitUntil` work has left is spent. Never resolves
/// for an event with none.
async fn background_bell(left: Option<Duration>) {
    match left {
        Some(left) => tokio::time::sleep(left).await,
        None => std::future::pending().await,
    }
}

/// Resolves when the stream an event answered with is over, which starts the
/// budget of its `waitUntil` work; never when there is no such stream.
async fn answer_stream_ended(ended: Option<tokio::sync::watch::Receiver<bool>>) {
    match ended {
        Some(mut ended) => {
            let _ = ended.wait_for(|over| *over).await;
        }
        None => std::future::pending().await,
    }
}

/// Resolves when `on` and the event's `waitUntil` aggregate has settled, and
/// never otherwise.
async fn background_rung(context: &js::IoContext, on: bool) {
    if on {
        context.background_ready().await;
    } else {
        std::future::pending::<()>().await;
    }
}

/// Say that the background budget ended an event's `waitUntil` work.
fn log_background_forced(entry: &js::InFlight, handler_budget: Duration) {
    let limit = entry.background_limit(js::background_budget(), handler_budget);
    tracing::warn!(
        event = "background_budget_forced",
        budget_s = limit.map_or(0, |limit| limit.as_secs()),
        "waitUntil work or a call waiting for its place outlived its budget after the handler answered; ending the event"
    );
}

/// Wait for whichever comes first, holding no isolate.
///
/// This is the whole of what a request does between turns, and it is
/// deliberately the only place that waits: everything else in `drive` either
/// holds the isolate or is arithmetic.
async fn wake_with_cross_entry_gate(
    ops: &mut Ops,
    entry: &mut js::InFlight,
    budget: Duration,
    retire: Option<&crate::pool::Slot>,
) -> Wake {
    let wait = entry.prepare_cross_entry_gate_wait();
    match wait
        .wait(wake(ops, entry, budget, retire), |wake| {
            matches!(wake, Wake::Idle)
        })
        .await
    {
        js::input_gate_lifecycle::WaitOutcome::StateChanged => Wake::CrossEntryGateChanged,
        js::input_gate_lifecycle::WaitOutcome::Ordinary(wake) => {
            lifecycle_before_budget(wake, retire, entry.request_id())
        }
    }
}

/// An event whose budget ran out in the same moment a shutdown or a
/// supersession ended it is reported for the lifecycle reason, which carries
/// the retryable marker, and not for the budget. A client's own disconnect is
/// not a reason once the reply is out, so it does not take the budget's place.
fn lifecycle_before_budget(
    wake: Wake,
    retire: Option<&crate::pool::Slot>,
    request_id: Option<js::RequestId>,
) -> Wake {
    if !matches!(wake, Wake::BackgroundExpired) {
        return wake;
    }
    match take_cancellation_wake(retire, request_id) {
        Some(
            lifecycle @ Wake::Cancelled {
                cause:
                    js::CancelCause::Moved
                    | js::CancelCause::Restarted
                    | js::CancelCause::Shutdown
                    | js::CancelCause::Superseded
                    | js::CancelCause::MemoryReset,
            },
        ) => lifecycle,
        _ => Wake::BackgroundExpired,
    }
}

async fn wake(
    ops: &mut Ops,
    entry: &mut js::InFlight,
    budget: Duration,
    retire: Option<&crate::pool::Slot>,
) -> Wake {
    loop {
        // An op this event enqueued from inside another event's turn reaches
        // this driver here rather than through `adopt`, because the turn that
        // took it belongs to another entry. See `js::adopt`.
        adopt(ops, entry.take_handed_ops());
        // A WorkerEntrypoint call is its own PendingEvent. When no referenced
        // native operation can move it, reject that call inside JavaScript.
        // An unreferenced signal listener cannot make progress and must not
        // hide a hung call, but a pending timer will settle one. This check
        // precedes the answered branch because the enclosing handler can keep
        // the call alive through waitUntil after its response.
        if !entry.has_refed_ops() && !entry.has_timer() && entry.has_pending_events() {
            return Wake::PendingEventIdle;
        }
        let Some(left) = entry.remaining(budget) else {
            // The handler settled, so neither its reply gate nor waitUntil
            // work is charged to the handler budget. Poll both because the
            // background can progress while the gate owns the reply.
            //
            // `waitUntil` work of a fetch-style event has its own, shorter
            // budget, counted from the moment the client's reply is released.
            // While the output gate holds the reply there is none, so a slow
            // gate cannot spend it. The waits below that run once the reply is
            // out either listen for it or end within a cancellation tick, so
            // this is read on each pass.
            let background_left = entry.background_left(js::background_budget(), budget);
            if background_left.is_some_and(|left| left.is_zero()) {
                return Wake::BackgroundExpired;
            }
            let request_id = entry.request_id();
            let (gated_reply, context) = entry.gated_reply_and_io_context();
            if let Some(gated_reply) = gated_reply {
                let Some(request_id) = request_id else {
                    let retired = match arm_retire(retire, true) {
                        Ok(bell) => bell,
                        Err(wake) => return wake,
                    };
                    let next = if ops.is_empty() {
                        asyncrt::select_biased! {
                            "a completed gated reply wins a tie with an op another turn hands over";
                            completion = gated_reply => Some(Wake::GatedReply(completion)),
                            _ = context.handed_ready() => None,
                            _ = retire_bell(retired) => None,
                        }
                    } else {
                        asyncrt::select_biased! {
                            "a completed gated reply wins a tie with another operation wake";
                            completion = gated_reply => Some(Wake::GatedReply(completion)),
                            result = ops.next() => result.map(|(op, result)| Wake::Op(op, result)),
                            _ = context.handed_ready() => None,
                            _ = retire_bell(retired) => None,
                        }
                    };
                    match next {
                        Some(wake) => return wake,
                        // A hand-off, an exhausted stream after its final
                        // completion, or the retire deadline; take the
                        // mailbox before waiting again.
                        None => {
                            if let Some(wake) = retire_wake(retire) {
                                return wake;
                            }
                            continue;
                        }
                    }
                };
                // The domain select is declaration-order biased. A reply that
                // completed wins over an op, a mailbox hand-off wins over a
                // cancellation tick, and cancellation is sampled immediately
                // after a mailbox or timer wake so continuous hand-offs cannot
                // starve it.
                let next = if ops.is_empty() {
                    asyncrt::select_biased! {
                        "a completed gated reply wins a tie with another request wake";
                        completion = gated_reply => Some(Wake::GatedReply(completion)),
                        _ = context.handed_ready() => None,
                        _ = asyncrt::sleep(CANCELLATION_TICK) => None,
                    }
                } else {
                    asyncrt::select_biased! {
                        "a completed gated reply wins a tie with another request wake";
                        completion = gated_reply => Some(Wake::GatedReply(completion)),
                        next = async {
                            asyncrt::select_biased! {
                                "an operation result wins a tie with another request wake";
                                result = ops.next() => Some(match result {
                                    Some((op, result)) => Wake::Op(op, result),
                                    None => Wake::Idle,
                                }),
                                _ = context.handed_ready() => None,
                                _ = asyncrt::sleep(CANCELLATION_TICK) => None,
                            }
                        } => next,
                    }
                };
                if let Some(next) = next {
                    return next;
                }
                if let Some(cancelled) = take_cancellation_wake(retire, Some(request_id)) {
                    return if !matches!(
                        cancelled,
                        Wake::Cancelled {
                            cause: js::CancelCause::Client
                        }
                    ) {
                        cancelled
                    } else {
                        Wake::CancelGatedReply
                    };
                }
                continue;
            }
            // The reply arrived, so only waitUntil work remains. A client
            // disconnect no longer matters, but a lifecycle cancellation
            // must still retire the background work before the runtime stops.
            let Some(request_id) = request_id else {
                let lingering = entry.lingering_left(budget);
                let context = entry.io_context();
                let retired = match arm_retire(retire, true) {
                    Ok(bell) => bell,
                    Err(wake) => return wake,
                };
                let next = asyncrt::select_biased! {
                    "an operation result wins a tie with an op another turn hands over";
                    result = ops.next() => Some(result),
                    _ = context.handed_ready() => None,
                    _ = retire_bell(retired) => None,
                    // An event the budget bounds ends with it.
                    _ = async {
                        match lingering {
                            Some(left) => tokio::time::sleep(left).await,
                            None => std::future::pending().await,
                        }
                    } => return Wake::Expired,
                    _ = background_bell(background_left) => return Wake::BackgroundExpired,
                    // The stream the event answered with is over: the budget of
                    // its work starts now.
                    _ = answer_stream_ended(entry.answer_stream_end()) => None,
                    // `waitUntil` work can settle through another event while
                    // an op of this one is still pending, and only a turn
                    // observes that. The bell rings when it settles, so there
                    // is no timer to take a turn on.
                    _ = background_rung(context, entry.has_background()) => return Wake::Poll,
                };
                match next {
                    Some(Some((op, result))) => return Wake::Op(op, result),
                    // Answered, running `waitUntil` work, with no op of its
                    // own: that work can settle through another event, so
                    // wait for it to settle instead of concluding the event
                    // waits on nothing and abandoning the work. The bell
                    // rings on the settlement, so this takes no turn on a
                    // timer.
                    Some(None) if entry.has_background() => {
                        let retired = match arm_retire(retire, true) {
                            Ok(bell) => bell,
                            Err(wake) => return wake,
                        };
                        asyncrt::select_biased! {
                            "an op another turn hands over wins a tie with the bell";
                            _ = context.handed_ready() => {},
                            _ = retire_bell(retired) => {},
                            _ = context.background_ready() => return Wake::Poll,
                            _ = answer_stream_ended(entry.answer_stream_end()) => {},
                            _ = background_bell(background_left) => return Wake::BackgroundExpired,
                            _ = async {
                                match lingering {
                                    Some(left) => tokio::time::sleep(left).await,
                                    None => std::future::pending().await,
                                }
                            } => return Wake::Expired,
                        }
                        if let Some(wake) = retire_wake(retire) {
                            return wake;
                        }
                        continue;
                    }
                    Some(None) => return Wake::Idle,
                    // Handed over, the poll tick, or the retire deadline; the
                    // next pass takes the hand-off.
                    None => {
                        if let Some(wake) = retire_wake(retire) {
                            return wake;
                        }
                        continue;
                    }
                }
            };
            // The tick only samples lifecycle cancellation, which is host state
            // with nothing to wake this task. It enters the isolate for nothing
            // else: `waitUntil` work settling rings the bell.
            let context = entry.io_context();
            let has_background = entry.has_background();
            let next = if ops.is_empty() {
                asyncrt::select_biased! {
                    "a settled waitUntil aggregate wins a tie with lifecycle cancellation sampling";
                    _ = background_rung(context, has_background) => Some(Wake::Poll),
                    _ = background_bell(background_left) => Some(Wake::BackgroundExpired),
                    _ = asyncrt::sleep(CANCELLATION_TICK) => None,
                }
            } else {
                asyncrt::select_biased! {
                    "completed waitUntil work wins a tie with periodic lifecycle cancellation sampling";
                    result = ops.next() => Some(match result {
                        Some((op, result)) => Wake::Op(op, result),
                        None => Wake::Idle,
                    }),
                    _ = background_rung(context, has_background) => Some(Wake::Poll),
                    _ = background_bell(background_left) => Some(Wake::BackgroundExpired),
                    _ = asyncrt::sleep(CANCELLATION_TICK) => None,
                }
            };
            if let Some(next) = next {
                return next;
            }
            if let Some(cancelled) = take_cancellation_wake(retire, Some(request_id)) {
                if !matches!(
                    cancelled,
                    Wake::Cancelled {
                        cause: js::CancelCause::Client
                    }
                ) {
                    return cancelled;
                }
            }
            continue;
        };
        // A disconnect is raised on another thread with nothing to wake this
        // one, so the wait is capped and the flag re-read — as the blocking
        // run loop capped its own. The difference is that reading it costs no
        // isolate, so a request enters V8 only once the client has really gone.
        // An unrefed op can wake a handler that awaits it, but it cannot be
        // the reason this driver stops polling the isolate. A retained signal
        // listener otherwise hides the empty-op path that lets a loopback
        // entry make progress, and both events wait on each other forever.
        // The timers the event armed itself are the exception: it waits for
        // the soonest, as for a referenced one. A timer the host armed again
        // for it is not, since the event may be waiting for what another event
        // settles.
        let only_unrefed = !ops.is_empty() && !entry.has_refed_ops() && !entry.only_timers();
        let capped = if entry.cancellable() || only_unrefed {
            left.min(CANCELLATION_TICK)
        } else {
            left
        };
        // Nothing of this entry's own is outstanding, so there is no future
        // to wait on — only the chance that some *other* entry in this
        // isolate has settled it since the last look. That is an ordinary
        // thing rather than a stall: a cell awaits the alarm it armed, and a
        // Worker awaits a Durable Object it dispatched to. Both used to
        // resolve inside the caller's own run loop, so there was nothing to
        // wait for; both are separate entries now.
        //
        // So "waiting on nothing" is a verdict the budget reaches, not one
        // an empty op set proves.
        let context = entry.io_context();
        if ops.is_empty() {
            if left.is_zero() {
                return Wake::Idle;
            }
            // The handed wake belongs on this path too. This entry holds no op
            // of its own, so without it a handed op waits out the whole
            // cancellation tick before the next pass can take it — the delay
            // this branch has no reason to add.
            asyncrt::select_biased! {
                "an op another turn hands over wins a tie with the cancellation tick";
                _ = context.handed_ready() => {},
                _ = tokio::time::sleep(capped.min(CANCELLATION_TICK)) => {},
            }
            // Re-read the flag on this path too. A request with nothing
            // outstanding can still have its client hang up, and only the
            // branch below used to look.
            if let Some(cancelled) = take_cancellation_wake(retire, entry.request_id()) {
                return cancelled;
            }
            return Wake::Poll;
        }
        // A request a client can hang up on is sampled every tick. An internal
        // one waits for its whole budget, so the retire bell stands in.
        let retired = match arm_retire(retire.filter(|_| !entry.cancellable()), false) {
            Ok(bell) => bell,
            Err(wake) => return wake,
        };
        let next = tokio::time::timeout(capped, async {
            asyncrt::select_biased! {
                "an operation result wins a tie with an op another turn hands over";
                result = ops.next() => Some(result),
                _ = context.handed_ready() => None,
                _ = retire_bell(retired) => None,
            }
        })
        .await;
        match next {
            Ok(Some(Some((op, result)))) => return Wake::Op(op, result),
            Ok(Some(None)) => return Wake::Idle,
            // Another turn handed this event an op, or its retire deadline
            // passed. The next pass takes it.
            Ok(None) => match retire_wake(retire) {
                Some(wake) => return wake,
                None => continue,
            },
            Err(_) => {
                if let Some(cancelled) = take_cancellation_wake(retire, entry.request_id()) {
                    return cancelled;
                }
                if capped == left {
                    return Wake::Expired;
                }
                if only_unrefed {
                    return Wake::Poll;
                }
                continue;
            }
        }
    }
}

/// One stateless request's canonical timing event.
///
/// The phases still mean what they always did, but what they measure has
/// moved: `queue_wait_us` was the wait for a free worker thread and is now
/// the wait for admission and the isolate's async gate, and `execution_us`
/// spans every turn the request took rather than one uninterrupted run.
struct StatelessTiming {
    queued_at: Instant,
    request_id: Option<js::RequestId>,
    node: Arc<str>,
    region: Arc<str>,
    isolate: usize,
    admitted: Instant,
    emitted: bool,
    /// Sampled at creation: `None` is off or unsampled, and nothing more
    /// is ever built for this request.
    trace: Option<crate::telemetry::TraceIds>,
    /// The caller's span, when the request arrived with a traceparent.
    remote_parent: Option<crate::telemetry::ParentContext>,
    /// Why the handler failed, read from the entry when it was answered.
    failure: Option<String>,
    /// Set only for a sampled fetch.
    http_method: Option<&'static str>,
    http_status: Option<u16>,
    span_name: &'static str,
    span_kind: u8,
}

/// The span's `http.request.method` for a sampled Worker fetch; nothing for an
/// unsampled one or another kind of job, so those pay for no more than the
/// `sampled` test.
fn sampled_fetch_method(job: &crate::WorkerJob, sampled: bool) -> Option<&'static str> {
    match job {
        crate::WorkerJob::Fetch { method, .. } if sampled => {
            Some(crate::telemetry::http_method_label(method))
        }
        _ => None,
    }
}

impl StatelessTiming {
    fn start(
        job: &crate::WorkerJob,
        isolate: usize,
        node: Arc<str>,
        region: Arc<str>,
        trace: Option<crate::telemetry::TraceIds>,
        remote_parent: Option<crate::telemetry::ParentContext>,
    ) -> Self {
        let (queued_at, request_id, span_name, span_kind) = match job {
            crate::WorkerJob::Fetch {
                queued_at,
                request_id,
                ..
            } => (
                *queued_at,
                *request_id,
                "celld.fetch",
                crate::telemetry::KIND_SERVER,
            ),
            crate::WorkerJob::Queue { queued_at, .. } => (
                *queued_at,
                None,
                "celld.queue",
                crate::telemetry::KIND_CONSUMER,
            ),
            crate::WorkerJob::Rpc { .. } | crate::WorkerJob::Tail { .. } => (
                Instant::now(),
                None,
                "celld.fetch",
                crate::telemetry::KIND_SERVER,
            ),
            crate::WorkerJob::Email { queued_at, .. } => (
                *queued_at,
                None,
                "celld.email",
                crate::telemetry::KIND_CONSUMER,
            ),
        };
        StatelessTiming {
            queued_at,
            request_id,
            node,
            region,
            isolate,
            admitted: Instant::now(),
            emitted: false,
            trace,
            remote_parent,
            failure: None,
            http_method: sampled_fetch_method(job, trace.is_some()),
            http_status: None,
            span_name,
            span_kind,
        }
    }

    /// Emit once, the first time the client has been answered. `waitUntil`
    /// work continues afterwards and is not part of the response's timing.
    fn answered(&mut self, entry: &js::InFlight) {
        if self.emitted || !entry.answered() {
            return;
        }
        self.emitted = true;
        self.failure = entry.failure().map(str::to_string);
        self.http_status = entry.response_status();
        self.emit();
    }

    fn emit(&self) {
        if let Some(ids) = self.trace {
            let total_us = self.queued_at.elapsed().as_micros() as i64;
            let mut span = crate::telemetry::Span::new(ids, self.span_name, self.span_kind);
            span.start_unix_us = crate::telemetry::now_unix_us() - total_us;
            span.duration_us = total_us;
            span.ok = self.failure.is_none();
            span.error = self.failure.clone();
            span.request_id = self.request_id.map(js::request_id_string);
            span.isolate = Some(self.isolate as u64);
            span.http_method = self.http_method;
            span.http_status = self.http_status;
            span.parent_span_id = self.remote_parent.map(|parent| parent.span_id);
            span.parent_remote = self.remote_parent.map(|_| true);
            span.queue_wait_us =
                Some(self.admitted.duration_since(self.queued_at).as_micros() as i64);
            crate::telemetry::record(span);
        }
        // An info!-per-request costs real throughput on the hot path, so the
        // `enabled!` guard skips the elapsed math and the formatting when the
        // target is off. The lab turns it on with RUST_LOG=info,timing=debug.
        let Some(request_id) = self
            .request_id
            .filter(|_| tracing::enabled!(target: "timing", tracing::Level::DEBUG))
        else {
            return;
        };
        tracing::debug!(
            target: "timing",
            event = "worker_fetch_timing",
            outcome = "completed",
            request_id = %js::request_id_string(request_id),
            node = %self.node,
            region = %self.region,
            runtime_version = env!("CARGO_PKG_VERSION"),
            total_us = self.queued_at.elapsed().as_micros() as u64,
            queue_wait_us = self.admitted.duration_since(self.queued_at).as_micros() as u64,
            execution_us = self.admitted.elapsed().as_micros() as u64,
            isolate = self.isolate,
            "stateless Worker fetch completed"
        );
    }
}

/// Initialise V8, at most once.
///
/// **Must run before any thread that will enter an isolate is created.**
/// V8 protects its pointer tables with a memory protection key, and the
/// `PKRU` register granting access to that key is per-thread and inherited
/// at thread creation. A thread created before this runs never receives
/// access, so its first read of a dispatch table traps with `SEGV_PKUERR`
/// on any CPU that supports protection keys.
pub fn init_v8() {
    js::Engine::init();
}

impl StatelessRuntime {
    #[doc(hidden)]
    pub fn start(
        config: Arc<WorkerConfig>,
        node: Arc<str>,
        region: Arc<str>,
    ) -> anyhow::Result<Self> {
        let build = {
            let config = config.clone();
            move || Worker::load_config(config.clone())
        };
        let isolates = Arc::new(crate::pool::Pool::new(
            pool_limits(),
            admission_wait(),
            Box::new(build),
        ));
        // Eagerly, so a script that does not load fails here rather than on
        // every request, and so the first request does not pay for compiling
        // it. Growth past this one stays lazy.
        isolates.warm().context("stateless Worker failed to load")?;
        // Give isolates back when the burst that grew them is over. Without
        // this the pool only grows, and every heap a burst created is held
        // for the life of the process. Long relative to a request, because
        // retiring is not urgent and a short period would thrash a pool that
        // is about to be busy again.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // Weak, so this loop cannot keep a superseded generation's pool
            // alive: it ends when the pool is dropped.
            let reaping = Arc::downgrade(&isolates);
            let reclaim = isolates.reclaim_bell();
            handle.spawn(async move {
                // `interval` fires its first tick immediately, which
                // reaped the isolate `warm` had just built and handed the
                // first request the compile cost warming exists to avoid.
                let mut tick = tokio::time::interval_at(
                    tokio::time::Instant::now() + REAP_INTERVAL,
                    REAP_INTERVAL,
                );
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    let reap = crate::asyncrt::select_biased! {
                        "the paced reap also frees, so it wins a tie with the reclaim bell";
                        _ = tick.tick() => true,
                        _ = reclaim.notified() => false,
                    };
                    let Some(mut pool) = reaping.upgrade() else {
                        return;
                    };
                    if reap {
                        pool.reap();
                        continue;
                    }
                    // A condemned isolate is freed as soon as it drains, not
                    // at the next tick. Admission holds the guard only while
                    // it places one request, so a short retry gets it.
                    while !pool.free_drained() {
                        drop(pool);
                        crate::asyncrt::sleep(RECLAIM_RETRY).await;
                        let Some(again) = reaping.upgrade() else {
                            return;
                        };
                        pool = again;
                    }
                }
            });
        }
        Ok(Self {
            isolates,
            node,
            region,
        })
    }

    /// Admit and drive one stateless event. A verb supplies only its job and
    /// result type, so admission, shedding, pressure, and task failure cannot
    /// drift between fetch, RPC, and queue dispatch.
    async fn dispatch<T: Send + 'static>(
        &self,
        verb: StatelessVerb,
        make_job: impl FnOnce(tokio::sync::oneshot::Sender<anyhow::Result<T>>) -> crate::WorkerJob,
    ) -> anyhow::Result<T> {
        let shedding = crate::ownership_store::node_is_shedding();
        self.dispatch_stateless(verb, shedding, move |reply| {
            StatelessWorkerJob::driver_owned(make_job(reply))
        })
        .await
    }

    #[doc(hidden)]
    pub async fn dispatch_with_shedding<T: Send + 'static>(
        &self,
        verb: StatelessVerb,
        shedding: bool,
        make_job: impl FnOnce(tokio::sync::oneshot::Sender<anyhow::Result<T>>) -> crate::WorkerJob,
    ) -> anyhow::Result<T> {
        self.dispatch_stateless(verb, shedding, move |reply| {
            StatelessWorkerJob::driver_owned(make_job(reply))
        })
        .await
    }

    async fn dispatch_stateless<T: Send + 'static>(
        &self,
        verb: StatelessVerb,
        shedding: bool,
        make_job: impl FnOnce(tokio::sync::oneshot::Sender<anyhow::Result<T>>) -> StatelessWorkerJob,
    ) -> anyhow::Result<T> {
        let affiliation = self.isolates.admit_or_wait(shedding).await?;
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = make_job(reply);
        // Spawned rather than awaited inline, because the response and the
        // event are not the same lifetime: `waitUntil` work outlives the
        // answer, and the driver keeps turning until it settles.
        let driving = tokio::spawn(drive_affiliated_with_budget(
            affiliation,
            job,
            Some((self.node.clone(), self.region.clone())),
            verb.budget(),
        ));
        match receive.await {
            Ok(result) => {
                // A tail delivery ends with its event, `waitUntil` work
                // included, which the budget bounds: the next batch for the
                // consumer must not start while this one still runs.
                if matches!(verb, StatelessVerb::Tail) {
                    let _ = driving.await;
                }
                result
            }
            // The driver dropped the reply without sending. Joining it here —
            // and only here — turns a bare "channel closed" into the panic
            // that actually caused it, at no cost on the path that works.
            Err(_) => match driving.await {
                Err(error) => Err(verb.task_died(error)),
                Ok(()) => Err(verb.dropped_result()),
            },
        }
    }

    /// Serve one stateless request, entering an isolate once per turn.
    ///
    /// The request drives itself: it is admitted and placed, runs its first
    /// turn, then awaits its *own* ops with no isolate held, re-entering for
    /// each completion. Nothing multiplexes and nothing demultiplexes, which
    /// is what deleting the pump buys.
    #[doc(hidden)]
    pub fn fetch(
        &self,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        cancellation: Option<Arc<RequestCancellationLifetime>>,
    ) -> impl std::future::Future<Output = anyhow::Result<HttpResponse>> + Send + 'static {
        self.fetch_target(None, url, method, body, headers, cancellation)
    }

    /// Serve one default or named stateless Worker entrypoint.
    fn fetch_target(
        &self,
        entrypoint: Option<crate::WorkerFetchEntrypoint>,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        cancellation: Option<Arc<RequestCancellationLifetime>>,
    ) -> impl std::future::Future<Output = anyhow::Result<HttpResponse>> + Send + 'static {
        let runtime = self.clone();
        let make_job =
            stateless_fetch_job_factory(entrypoint, url, method, body, headers, cancellation);
        async move {
            let shedding = crate::ownership_store::node_is_shedding();
            runtime
                .dispatch_stateless(StatelessVerb::Fetch, shedding, make_job)
                .await
        }
    }

    /// An entrypoint RPC, on the isolate pool like fetch.
    ///
    /// It used to go to the worker threads, because the old RPC dispatcher
    /// blocked while the handler awaited — and a
    /// blocking call cannot hold a pool slot without parking a tokio worker
    /// on V8. Turning it into `begin`/`drive` removes the blocking, and with
    /// it the last reason `WorkerPool` existed.
    async fn rpc(
        &self,
        entrypoint: String,
        props: Vec<u8>,
        operation: crate::WorkerRpcOperation,
    ) -> anyhow::Result<Vec<u8>> {
        self.dispatch(StatelessVerb::Rpc, move |reply| crate::WorkerJob::Rpc {
            entrypoint,
            operation,
            props,
            invocation_limits: None,
            reply,
        })
        .await
    }

    /// Deliver a batch of trace items to the default entrypoint's `tail()`.
    async fn tail(&self, items: String) -> anyhow::Result<Vec<u8>> {
        self.dispatch(StatelessVerb::Tail, move |reply| crate::WorkerJob::Tail {
            items,
            reply,
        })
        .await
    }

    /// Dispatch one leased queue batch through the stateless isolate pool.
    #[doc(hidden)]
    pub async fn queue(&self, batch: js::QueueBatch) -> anyhow::Result<js::QueueDispatchResult> {
        let queued_at = Instant::now();
        self.dispatch(StatelessVerb::Queue, move |reply| crate::WorkerJob::Queue {
            queued_at,
            batch,
            reply,
        })
        .await
    }

    /// Dispatch one inbound message to the Worker's `email()` handler. An
    /// abort published on `cancellation` ends the event.
    pub async fn email(
        &self,
        message: crate::email::inbound::Inbound,
        cancellation: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<Vec<u8>> {
        let queued_at = Instant::now();
        let request_id = Some(cancellation.request_id());
        let shedding = crate::ownership_store::node_is_shedding();
        self.dispatch_stateless(StatelessVerb::Email, shedding, move |reply| {
            StatelessWorkerJob {
                job: crate::WorkerJob::Email {
                    queued_at,
                    request_id,
                    message,
                    reply,
                },
                cancellation: RequestCancellationGuard::shared(cancellation),
            }
        })
        .await
    }
}

struct CellIsolateStartupTiming {
    started: Instant,
    scope: String,
    node: Arc<str>,
    region: Arc<str>,
    epoch: u64,
    fresh: bool,
}

impl CellIsolateStartupTiming {
    fn emit(&self, outcome: &str, failure_phase: &str) -> u64 {
        let total_us = self.started.elapsed().as_micros() as u64;
        if let Some(ids) =
            crate::telemetry::start_trace().and_then(crate::telemetry::TraceContext::recording_ids)
        {
            let mut span = crate::telemetry::Span::new(
                ids,
                "celld.cell_startup",
                crate::telemetry::KIND_INTERNAL,
            );
            span.start_unix_us = crate::telemetry::now_unix_us() - total_us as i64;
            span.duration_us = total_us as i64;
            span.ok = outcome == "ready";
            span.error = (!span.ok).then(|| failure_phase.to_string());
            span.cell = Some(self.scope.clone());
            span.epoch = Some(self.epoch);
            crate::telemetry::record(span);
        }
        tracing::info!(
            event = "cell_isolate_startup_timing",
            outcome,
            failure_phase,
            scope = %self.scope,
            node = %self.node,
            region = %self.region,
            runtime_version = env!("CARGO_PKG_VERSION"),
            epoch = self.epoch,
            fresh = self.fresh,
            total_us,
            "cell isolate startup completed"
        );
        total_us
    }
}

/// Build one isolate for a Worker script's cells.
///
/// No cells yet: `Worker::own_cell` opens each cell's storage as it is
/// placed here, because this isolate outlives any of them.
fn load_cell_isolate(config: Arc<WorkerConfig>) -> anyhow::Result<Worker> {
    #[cfg(debug_assertions)]
    if let Ok(barrier) = std::env::var("CELLD_TEST_CELL_STARTUP_BARRIER") {
        while !Path::new(&barrier).exists() {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    #[cfg(debug_assertions)]
    if std::env::var("CELLD_TEST_CELL_STARTUP_FAILURE").as_deref() == Ok("1") {
        return Err(anyhow!("injected cell isolate startup failure"));
    }
    Worker::load_config(config).map_err(|error| error.context("cell isolate load failed"))
}

/// Drive the Worker entry in a cell's isolate.
///
/// The stateless `drive` loop, with the isolate named rather than admitted:
/// this request must run *here*, because the cell it will route to lives here
/// and arriving in a warm isolate is the point.
async fn drive_worker_on_cell(affiliation: crate::pool::Affiliation, job: crate::WorkerJob) {
    // Held to the end of this function: the request's claim on the isolate
    // outlives every suspension, so the pool cannot free the worker under
    // a parked event (denoland/celld#147).
    let slot = affiliation.slot().clone();
    let remote = inbound_parent(&job);
    let trace = crate::telemetry::start_trace_with_parent(remote.as_ref());
    let recording = trace.and_then(crate::telemetry::TraceContext::recording_ids);
    let span_started = recording.map(|_| (Instant::now(), crate::telemetry::now_unix_us()));
    let http_method = sampled_fetch_method(&job, recording.is_some());
    drive_worker(
        &slot,
        job,
        trace,
        js::handler_budget(),
        |_| {},
        |entry| {
            if let (Some(ids), Some((started, start_unix))) = (recording, span_started) {
                let mut span =
                    crate::telemetry::Span::new(ids, "celld.fetch", crate::telemetry::KIND_SERVER);
                span.start_unix_us = start_unix;
                span.duration_us = started.elapsed().as_micros() as i64;
                span.ok = entry.finished() && entry.failure().is_none();
                span.error = entry.failure().map(str::to_string);
                span.http_method = http_method;
                span.http_status = entry.response_status();
                span.parent_span_id = remote.map(|parent| parent.span_id);
                span.parent_remote = remote.map(|_| true);
                crate::telemetry::record(span);
            }
        },
    )
    .await;
}

/// Report a turn's alarm moves to the host.
///
/// The host otherwise hears about a cell's alarm only when the request
/// finishes, because `ActivityGuard` reports it on drop. That is too late
/// for a handler that arms an alarm and then *awaits* it: the timer would
/// not be scheduled until the request ended, and the request cannot end
/// until the alarm fires. The blocking run loop hid this by polling
/// `get_alarm` between turns and firing a due alarm inline; with events as
/// entries, the host has to be told as soon as the arming turn returns.
fn report_alarm_moves(
    report: &Option<AlarmReporter>,
    moves: Vec<(String, celld_logic::wake::AlarmSnapshot)>,
) {
    if let Some(report) = report {
        for (scope, at_ms) in moves {
            report(scope, at_ms);
        }
    }
}

/// Where an alarm that a timer's callback sets is reported. The node has one
/// runtime, which sets it when it starts.
static TIMER_WAKE_ALARM_REPORTER: std::sync::OnceLock<AlarmReporter> = std::sync::OnceLock::new();

/// The node's handle, for the route and the durability barrier of a wake. The
/// node sets it when it starts.
static TIMER_WAKE_APP: std::sync::OnceLock<crate::actor::AppHandle> = std::sync::OnceLock::new();

#[doc(hidden)]
pub fn set_timer_wake_app(app: crate::actor::AppHandle) {
    let _ = TIMER_WAKE_APP.set(app);
}

/// Run the timers of a cell that came due while no event of it was live, in an
/// event of their own. The caller holds no claim on the isolate while it waits
/// for the deadline, so the isolate may have been freed by then, and the cell
/// released from it: the claim is taken here, and the harness ignores a cell
/// that is no longer resident (`__timerWake`).
///
/// A cell that the node owns is routed like a WebSocket event of it, and what
/// the callbacks write opens the barrier a lifecycle handler's write does. A
/// facet has neither, as for its other events.
pub(crate) async fn run_timer_wake(
    slot: std::sync::Weak<crate::pool::Slot>,
    cell: String,
    facet: bool,
) {
    let app = TIMER_WAKE_APP.get().filter(|_| !facet);
    let mut routed = None;
    if let Some(app) = app {
        let Some(runtime) = app.runtime.as_ref() else {
            return;
        };
        // A cell that is being evicted refuses the wake. If the eviction does not
        // go through, the cell is still published, and its timers are still due.
        loop {
            if !runtime.is_published(&cell) {
                return;
            }
            match app.timer_wake_request(cell.clone()).await {
                Ok(crate::actor::Routed {
                    request,
                    route: celld_logic::Route::Local,
                }) => {
                    routed = Some((app, request));
                    break;
                }
                Err(celld_logic::RequestError::NodeUnavailable) => {
                    tokio::time::sleep(Duration::from_millis(250)).await
                }
                _ => return,
            }
        }
    }
    let activity = routed.map(|(app, request)| app.activity(request, cell.clone()));
    let Some(slot) = slot.upgrade() else {
        return;
    };
    // Claim the isolate first, then look for a cell in it: the pool frees an
    // isolate only when it has no cell and no claim, so with both seen this
    // one is not freed under the turn. With no cell in it, the cell is gone. A
    // loaded Worker's isolate houses no cell of the pool's, and is held by the
    // record of the Worker.
    let affiliation = slot.affiliate();
    if !slot.has_cells() && !slot.is_loaded_worker() {
        return;
    }
    let (reply, receive) = tokio::sync::oneshot::channel();
    // The reporter takes an alarm the callbacks set to the core, as a request's.
    let report = if facet {
        None
    } else {
        TIMER_WAKE_ALARM_REPORTER.get().cloned()
    };
    // The event runs on a task of its own, as a socket's does: what it writes
    // before it answers opens the barrier then, and what a callback that goes on
    // after that writes is gated as the barrier of a later request is.
    let drive = tokio::spawn(drive_cell(
        affiliation,
        CellJob::TimerWake {
            scope: cell.clone(),
            reply,
        },
        report,
        None,
    ));
    if let (Some((app, request)), Ok(answer)) = (routed, receive.await) {
        app.gate_lifecycle_write(request, &cell, &answer).await;
    }
    drop(activity);
    let _ = drive.await;
}

/// Drive one cell event to completion, one turn at a time.
///
/// The same loop as `drive`, and deliberately so: what makes a cell event
/// different is which realm its turns enter and that it waits for the input
/// gate first — not how it is pumped. Between turns it holds no isolate, so
/// a handler awaiting I/O stops neither its own cell's next event nor any
/// other cell sharing the isolate.
#[doc(hidden)]
pub async fn drive_cell(
    affiliation: crate::pool::Affiliation,
    job: CellJob,
    report: Option<AlarmReporter>,
    parent: Option<crate::telemetry::TraceContext>,
) {
    let cancellation = job
        .request_id()
        .map(RequestCancellationLifetime::from_request_id);
    let _ = drive_cell_inner(
        affiliation,
        job,
        report,
        parent,
        js::handler_budget(),
        cancellation,
    )
    .await;
}

/// Let an answered alarm's leftover I/O finish on its own, and report how it
/// ended.
///
/// `fire_alarm` stops waiting for the drive as soon as the handler returns, so
/// nothing joins the task after that. Without this watcher a panic in the
/// leftover work, which the former `drive.await` turned into a loud process
/// panic, would end the task in silence.
fn watch_detached_alarm_drive(
    drive: crate::asyncrt::TaskHandle<anyhow::Result<Option<u64>>>,
    cell: &str,
    op: celld_logic::OpId,
) {
    let cell = cell.to_string();
    crate::asyncrt::spawn(async move {
        let failure = match drive.await {
            Ok(Ok(_)) => return,
            Ok(Err(error)) => format!("{error:#}"),
            Err(panic) => panic.to_string(),
        };
        tracing::warn!(
            event = "alarm_leftover_work_failed",
            scope = %cell,
            op,
            failure = %failure,
            "work an alarm handler left pending ended in a failure"
        );
    })
    .detach();
}

/// Drive an alarm event and answer the position its final turn reached.
///
/// A handler that failed between turns, or threw before it suspended, has
/// its retry record written by the final alarm turn, after its error left.
/// That commit is as unproven as the handler's own, so `fire_alarm` gates on
/// the position from here. `None` when the event settled its claim itself;
/// its error then carries the position.
pub(crate) async fn drive_alarm(
    affiliation: crate::pool::Affiliation,
    job: CellJob,
    report: Option<AlarmReporter>,
) -> anyhow::Result<Option<u64>> {
    let cancellation = job
        .request_id()
        .map(RequestCancellationLifetime::from_request_id);
    drive_cell_inner(
        affiliation,
        job,
        report,
        None,
        js::handler_budget(),
        cancellation,
    )
    .await
}

async fn drive_cell_with_request_cancellation(
    affiliation: crate::pool::Affiliation,
    job: CellJob,
    report: Option<AlarmReporter>,
    parent: Option<crate::telemetry::TraceContext>,
    cancellation: Option<Arc<RequestCancellationLifetime>>,
) {
    assert_eq!(
        job.request_id(),
        cancellation.as_ref().map(|lifetime| lifetime.request_id),
        "a cell fetch and its cancellation lifetime must have the same request id"
    );
    let _ = drive_cell_inner(
        affiliation,
        job,
        report,
        parent,
        js::handler_budget(),
        cancellation,
    )
    .await;
}

async fn drive_cell_inner(
    affiliation: crate::pool::Affiliation,
    mut job: CellJob,
    report: Option<AlarmReporter>,
    parent: Option<crate::telemetry::TraceContext>,
    budget: Duration,
    request_cancellation: Option<Arc<RequestCancellationLifetime>>,
) -> anyhow::Result<Option<u64>> {
    let _request_cancellation = request_cancellation.map(RequestCancellationGuard::shared);
    // Held to the end of this function: the event's claim on the isolate
    // outlives every suspension, so the pool cannot free the worker under
    // a parked event (denoland/celld#147).
    let slot = affiliation.slot().clone();
    let scope = job.scope().to_string();
    let _queue_producer = if job.is_queue_producer() {
        match slot.queue_producer(&scope) {
            Some(permit) => Some(permit),
            None => {
                job.fail(anyhow!(js::CellOverloaded));
                return Ok(None);
            }
        }
    } else {
        None
    };
    // Two calls a caller made back-to-back reach the cell in that order.
    // This is the only place that can hold it: everything upstream is a
    // race, and everything downstream has already been delivered. Held
    // until the event *begins*, not until it finishes — a handler that
    // waits must not stop the next call arriving, or cell events would
    // stop interleaving and the DO contract with them.
    let mut order = job.take_order();
    if let Some(order) = order.as_mut() {
        order.wait().await;
    }
    // Join the dispatching Worker's trace when there is one — the root
    // already made the sampling decision — else decide a fresh root.
    // The seed is captured before the job moves, recorded once the entry
    // settles.
    let trace = match parent.as_ref() {
        Some(parent) => crate::telemetry::child_of(parent),
        None => crate::telemetry::start_trace(),
    };
    let recording = trace.and_then(crate::telemetry::TraceContext::recording_ids);
    let span_seed = recording.map(|_| {
        let name = match &job {
            CellJob::Fetch { .. } => "celld.cell_fetch",
            CellJob::Alarm { .. } => "celld.alarm",
            CellJob::Rpc { .. } => "celld.rpc",
            CellJob::WsOpen { .. } => "celld.ws_open",
            CellJob::WsMessage { .. } => "celld.ws_message",
            CellJob::WsClosed { .. } => "celld.ws_close",
            CellJob::TimerWake { .. } => "celld.timer_wake",
        };
        let method = match &job {
            CellJob::Fetch { method, .. } => Some(crate::telemetry::http_method_label(method)),
            _ => None,
        };
        (
            name,
            job.scope().to_string(),
            Instant::now(),
            crate::telemetry::now_unix_us(),
            method,
        )
    });
    let mut ops = Ops::new();
    // `blockConcurrencyWhile` shuts the cell's gate, and a shut gate means no
    // event reaches that cell until it opens. The blocking loop left a
    // refused job on the channel; there is no channel now, so the event waits
    // here.
    //
    // Asked *inside* the turn, which is the whole of it. A handler shuts the
    // gate while holding the isolate, so a check made before taking the
    // isolate can pass and then queue behind the very block it should have
    // waited for. On an idle machine the blocking event always won that race
    // and the bug was invisible; under load it is not.
    //
    // `cell_gate_wait` checks and enqueues under the gate's own lock, so the
    // ticket cannot be missed by a release landing between the two. Only the
    // waiting happens out here, because a turn may not await.
    let mut pending = Some(job);
    let started_event = match pending.as_mut() {
        Some(CellJob::WsMessage { started, .. } | CellJob::Alarm { started, .. }) => started.take(),
        _ => None,
    };
    let mut binds = false;
    let (begun, started, moves) = loop {
        let mut waiting = None;
        let taken = slot
            .turn_cell(&scope, |worker| {
                let job = pending.take().expect("one job per attempt");
                if let Some(open) = js::cell_gate_wait(job.scope()) {
                    waiting = Some(open);
                    pending = Some(job);
                    return None;
                }
                // Sampled as the event begins, not after its first turn.
                binds = !slot.deadline_forced();
                let (begun, started) = worker.turn_begin_cell(job, trace);
                Some((begun, started, worker.take_alarm_moves()))
            })
            .await;
        match taken {
            Some(taken) => break taken,
            None => match waiting {
                None => {}
                Some(open) => match open.await {
                    // The gate opened normally; try for the isolate again.
                    Ok(Ok(())) => {}
                    // The critical section this event queued behind failed,
                    // which reset the cell. Delivering now would run against
                    // state that no longer exists, so refuse instead and say
                    // why the caller is being refused.
                    Ok(Err(failure)) => {
                        if let Some(job) = pending.take() {
                            job.fail(anyhow!(failure));
                        }
                        return Ok(None);
                    }
                    // The cell stopped while this event waited.
                    Err(_) => return Ok(None),
                },
            },
        }
    };
    // Delivered. Whatever the caller sent next may go.
    // A socket waits for this turn, including the input gate, rather than
    // handler completion. Acknowledging a queued task instead can reorder
    // messages; awaiting completion prevents a later message cancelling it.
    // An alarm's deadline starts here for the same reason: the gate wait is
    // another event's time, not its handler's.
    if let Some(started) = started_event {
        let _ = started.send(());
    }
    if let Some(order) = order.as_mut() {
        order.delivered();
    }
    drop(order);
    report_alarm_moves(&report, moves);
    // Nothing is in flight; the reply already carries the error.
    let Some(mut entry) = begun else {
        drop(started);
        return Ok(None);
    };
    if entry.keeps_native_ops() {
        adopt(&mut ops, started);
    } else {
        drop(started);
        abort_ops(&mut ops, &mut entry);
    }

    let mut retire = binds.then_some(&*slot);
    loop {
        while !entry.finished() {
            let wake = wake_with_cross_entry_gate(&mut ops, &mut entry, budget, retire).await;
            let (started, moves) = match wake {
                Wake::Op(op, result) => {
                    let (resumed, moves) = slot
                        .turn(|worker| {
                            let resumed = worker.turn_resume(&mut entry, op, result);
                            (resumed, worker.take_alarm_moves())
                        })
                        .await;
                    (started_by(&mut ops, resumed), moves)
                }
                Wake::GatedReply(completion) => {
                    entry.finish_gated_reply(completion);
                    (Vec::new(), Vec::new())
                }
                Wake::CancelGatedReply => {
                    entry.cancel_gated_reply(js::CancelCause::Client);
                    (Vec::new(), Vec::new())
                }
                Wake::CrossEntryGateChanged => {
                    entry.finish_cross_entry_gates();
                    (Vec::new(), Vec::new())
                }
                Wake::Cancelled { cause } => {
                    if matches!(
                        cause,
                        js::CancelCause::Superseded | js::CancelCause::MemoryReset
                    ) {
                        retire = None;
                    }
                    let cancelled = slot
                        .turn(|worker| {
                            let started = worker.turn_cancel_for(&mut entry, cause);
                            (started, worker.take_alarm_moves())
                        })
                        .await;
                    entry.cancel_gated_reply(cause);
                    cancelled
                }
                Wake::BackgroundExpired => {
                    // Look in once before ending it; see `drive_worker`.
                    let polled = slot
                        .turn(|worker| {
                            let started = worker.turn_poll(&mut entry);
                            (started, worker.take_alarm_moves())
                        })
                        .await;
                    if entry.has_background() || entry.has_keep_alive() {
                        log_background_forced(&entry, budget);
                        let cause = js::CancelCause::BackgroundBudget;
                        let cancelled = slot
                            .turn(|worker| {
                                let started = worker.turn_cancel_for(&mut entry, cause);
                                (started, worker.take_alarm_moves())
                            })
                            .await;
                        entry.cancel_gated_reply(cause);
                        cancelled
                    } else {
                        polled
                    }
                }
                Wake::Expired => {
                    entry.time_out(budget);
                    slot.turn(|worker| worker.turn_retire_input_gates(&entry))
                        .await;
                    (Vec::new(), Vec::new())
                }
                Wake::Idle => {
                    entry.stuck();
                    slot.turn(|worker| worker.turn_retire_input_gates(&entry))
                        .await;
                    (Vec::new(), Vec::new())
                }
                Wake::PendingEventIdle => {
                    slot.turn(|worker| {
                        let started = worker.turn_cancel_pending_events(&mut entry);
                        (started, worker.take_alarm_moves())
                    })
                    .await
                }
                Wake::Poll => {
                    slot.turn(|worker| {
                        let started = worker.turn_poll(&mut entry);
                        (started, worker.take_alarm_moves())
                    })
                    .await
                }
            };
            if entry.keeps_native_ops() {
                adopt(&mut ops, started);
            } else {
                drop(started);
                abort_ops(&mut ops, &mut entry);
            }
            // A turn that ran JS may have armed an alarm this very request is
            // waiting on, so the host hears about it now rather than when the
            // request ends.
            report_alarm_moves(&report, moves);
        }
        // Another event's turn can hand this one an op after the driver's
        // last take and before it retires; see `drive_worker`.
        if entry.close_mailbox_if_idle() {
            break;
        }
        if entry.keeps_native_ops() {
            adopt(&mut ops, entry.take_handed_ops());
            continue;
        }
        let ((found, started), moves) = slot
            .turn(|worker| {
                let rejected = worker.turn_reject_trailing_handed_ops(&mut entry);
                (rejected, worker.take_alarm_moves())
            })
            .await;
        if entry.keeps_native_ops() {
            adopt(&mut ops, started);
        } else {
            drop(started);
            abort_ops(&mut ops, &mut entry);
        }
        report_alarm_moves(&report, moves);
        if !found {
            break;
        }
    }

    // An alarm that ended without running JS again still owes its outcome —
    // `fail` deliberately leaves the claim, because it runs between turns
    // where cell storage is unreachable (denoland/celld#170) — and
    // recording it is storage only the isolate can reach.
    let mut alarm_write = Ok(None);
    if entry.owes_alarm() {
        let (moves, write) = slot
            .turn(|worker| {
                let write = worker.turn_finish_alarm(&mut entry);
                (worker.take_alarm_moves(), write)
            })
            .await;
        report_alarm_moves(&report, moves);
        alarm_write = write;
    }
    if let (Some(ids), Some((name, cell, started, start_unix, http_method))) =
        (recording, span_seed)
    {
        let kind = if name == "celld.cell_fetch" {
            crate::telemetry::KIND_SERVER
        } else {
            crate::telemetry::KIND_INTERNAL
        };
        let mut span = crate::telemetry::Span::new(ids, name, kind);
        span.start_unix_us = start_unix;
        span.duration_us = started.elapsed().as_micros() as i64;
        span.ok = entry.finished() && entry.failure().is_none();
        span.error = entry.failure().map(str::to_string);
        span.cell = Some(cell);
        span.http_method = http_method;
        span.http_status = entry.response_status();
        span.parent_span_id = parent.map(|parent| parent.span_id);
        span.parent_remote = parent.map(|_| false);
        crate::telemetry::record(span);
    }
    slot.turn(|worker| worker.turn_abandon_input_gates(&entry))
        .await;
    entry.abandon();
    alarm_write
}

fn path_text(path: &Path) -> &str {
    path.to_str().expect("celld data path must be UTF-8")
}

/// Tell the container module which classes the current generation
/// attaches a container to, and warm their images off the request path.
/// A generation with no container class installs an empty list, so a
/// class dropped by a redeploy cannot start a container.
fn install_container_specs(generation: &Generation) {
    crate::container::install_specs(
        generation.containers.clone(),
        generation.fence_image.clone(),
    );
    if generation.containers.is_empty() {
        return;
    }
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(crate::container::prewarm());
    }
}

/// How a stop treats the cell's container.
///
/// Only an idle eviction keeps the cell on this node, so only it keeps the
/// container: the next activation here reconnects. A failed start keeps it too:
/// `start_cell` leaves the container to the idle sweep when a start fails, so
/// the stop that follows must not destroy it.
fn container_release(mode: &StopMode) -> crate::container::Release {
    match mode {
        StopMode::Evict { retained, .. } if *retained != crate::ltx_repl::Retained::Nothing => {
            crate::container::Release::Keep
        }
        StopMode::FailedStart { .. } => crate::container::Release::Keep,
        _ => crate::container::Release::Destroy,
    }
}

#[cfg(test)]
mod tests {
    use crate::container::Release;
    use crate::ltx_repl::{Ending, Standing};

    fn modes() -> Vec<(&'static str, StopMode)> {
        vec![
            (
                "evict",
                StopMode::Evict {
                    retained: crate::ltx_repl::Retained::Base,
                    abandon: None,
                },
            ),
            ("rebase", StopMode::Rebase),
            (
                "failed start after a swap",
                StopMode::FailedStart {
                    prove: true,
                    deadline_mono_ms: None,
                },
            ),
            ("discard", StopMode::Discard),
        ]
    }

    /// A stream that a stop ended, or that was never here, is stopped: its
    /// retry has nothing left to do, in every mode.
    #[test]
    fn a_stream_that_was_stopped_or_never_here_needs_no_stop() {
        for (name, mode) in modes()
            .into_iter()
            .chain([("close in place", StopMode::CloseInPlace)])
        {
            for standing in [
                Standing::Resident,
                Standing::Ended(Ending::Proven),
                Standing::Ended(Ending::Discarded),
                Standing::NeverHere,
            ] {
                assert!(
                    absent_stream(standing, &mode, "a", 1).is_ok(),
                    "{name} with {standing:?}"
                );
            }
        }
    }

    /// A stream that shutdown took is not stopped, whatever the mode that asks:
    /// the stop fails, the record of the cell stays, and the next owner
    /// recovers the log.
    #[test]
    fn a_stream_that_shutdown_took_fails_the_stop_that_would_release_its_record() {
        for (name, mode) in modes() {
            assert!(
                absent_stream(Standing::TakenByShutdown, &mode, "a", 1).is_err(),
                "{name}"
            );
        }
    }

    /// A close in place releases nothing, and a failed start that never ran
    /// has acknowledged nothing: neither has a tail to lose.
    #[test]
    fn a_stop_with_nothing_acknowledged_or_nothing_to_release_ends_with_the_stream_taken() {
        for mode in [
            StopMode::CloseInPlace,
            StopMode::FailedStart {
                prove: false,
                deadline_mono_ms: None,
            },
        ] {
            assert!(absent_stream(Standing::TakenByShutdown, &mode, "a", 1).is_ok());
        }
    }

    #[test]
    fn a_failed_start_keeps_the_container_that_the_idle_sweep_owns() {
        assert_eq!(
            container_release(&StopMode::FailedStart {
                prove: false,
                deadline_mono_ms: None
            }),
            Release::Keep
        );
        assert_eq!(
            container_release(&StopMode::FailedStart {
                prove: true,
                deadline_mono_ms: Some(1)
            }),
            Release::Keep
        );
        assert_eq!(container_release(&StopMode::Rebase), Release::Destroy);
        assert_eq!(container_release(&StopMode::Discard), Release::Destroy);
    }

    #[test]
    fn drain_wait_doubles_to_its_cap() {
        assert_eq!(next_drain_wait(DRAIN_POLL), Duration::from_millis(500));
        assert_eq!(next_drain_wait(Duration::from_secs(4)), DRAIN_POLL_MAX);
        assert_eq!(next_drain_wait(DRAIN_POLL_MAX), DRAIN_POLL_MAX);
        // Thirty seconds of retirement is a handful of checks, not 120.
        let mut elapsed = Duration::ZERO;
        let mut checks = 0;
        let mut wait = DRAIN_POLL;
        while elapsed < Duration::from_secs(30) {
            elapsed += wait;
            checks += 1;
            wait = next_drain_wait(wait);
        }
        assert!(checks <= 12, "{checks} checks");
    }

    use super::*;

    /// Runs `test` on a thread created after V8 initialised, with a runtime
    /// built there: an isolate is entered on the thread that drives the task,
    /// and the protection-key access it needs is inherited at thread creation.
    fn run_on_engine_thread<Fut>(test: impl FnOnce() -> Fut + Send + 'static)
    where
        Fut: std::future::Future<Output = ()>,
    {
        init_v8();
        crate::asyncrt::install_test_host_runtime();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("test runtime")
                .block_on(test());
        })
        .join()
        .expect("engine thread");
    }

    const WAIT_UNTIL_SCRIPT: &str = r#"
let release;
const released = new Promise((resolve) => { release = resolve; });
export default {
  async fetch(request, env, ctx) {
    const path = new URL(request.url).pathname;
    if (path === "/hold") {
      // Answers at once and leaves `waitUntil` work that waits on nothing
      // this event can drive: only another request resolves it.
      ctx.waitUntil(released);
      return new Response("held");
    }
    if (path === "/gone") {
      // Never answers; its `waitUntil` work settles when another request
      // releases it.
      ctx.waitUntil(released);
      await new Promise(() => {});
    }
    if (path === "/release") {
      release();
      return new Response("released");
    }
    return new Response("not found", { status: 404 });
  },
};
"#;

    fn fetch_job(
        url: &str,
        request_id: Option<u128>,
    ) -> (
        crate::WorkerJob,
        tokio::sync::oneshot::Receiver<anyhow::Result<HttpResponse>>,
    ) {
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = crate::WorkerJob::Fetch {
            queued_at: Instant::now(),
            entrypoint: None,
            invocation_limits: None,
            url: url.to_string(),
            method: "GET".to_string(),
            body: crate::js::RequestBody::Bytes(bytes::Bytes::new()),
            headers: Vec::new(),
            request_id,
            tail_report: None,
            reply,
        };
        (job, receive)
    }

    /// An event that answered and has only `waitUntil` work left, which
    /// another request will settle, keeps looking in on it. It used to wait on
    /// nothing observable: with a client to hang up on, the driver never
    /// entered the isolate again, so the event never retired after the work
    /// settled; without one, it concluded the event waited on nothing and
    /// abandoned the work at once.
    async fn answered_event_retires_after_its_wait_until_work_settles(request_id: Option<u128>) {
        let pool = crate::pool::tests::pool_running(WAIT_UNTIL_SCRIPT);
        let slot = crate::pool::tests::grown(&pool);

        let (job, reply) = fetch_job("http://test/hold", request_id);
        let holding = tokio::spawn(drive(slot.clone(), job, None));
        let answered = reply.await.expect("answered").expect("ok answer");
        assert_eq!(answered.body, b"held");
        // Still waiting: nothing has settled its `waitUntil` work.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!holding.is_finished(), "the event ended with work pending");

        let (job, reply) = fetch_job("http://test/release", Some(9_302));
        drive(slot.clone(), job, None).await;
        assert_eq!(
            reply.await.expect("answered").expect("ok").body,
            b"released"
        );

        tokio::time::timeout(Duration::from_secs(10), holding)
            .await
            .expect("the answered event retires once its waitUntil work settled")
            .expect("driver task");
    }

    #[test]
    fn an_answered_event_with_a_client_retires_once_its_wait_until_work_settles() {
        run_on_engine_thread(|| {
            answered_event_retires_after_its_wait_until_work_settles(Some(9_301))
        });
    }

    #[test]
    fn an_answered_internal_event_keeps_its_wait_until_work_until_it_settles() {
        run_on_engine_thread(|| answered_event_retires_after_its_wait_until_work_settles(None));
    }

    /// `waitUntil` work that nothing settles is ended at the background
    /// budget, counted from the answer, so the event does not hold its slot
    /// for ever.
    #[test]
    fn wait_until_work_that_never_settles_is_ended_at_the_background_budget() {
        run_on_engine_thread(|| async {
            js::TEST_BACKGROUND_BUDGET.with(|budget| budget.set(Some(Duration::from_millis(600))));
            let pool = crate::pool::tests::pool_running(WAIT_UNTIL_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);

            let (job, reply) = fetch_job("http://test/hold", Some(9_303));
            let started = Instant::now();
            let holding = tokio::spawn(drive(slot.clone(), job, None));
            assert_eq!(reply.await.expect("answered").expect("ok").body, b"held");
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!holding.is_finished(), "ended before the budget");

            tokio::time::timeout(Duration::from_secs(10), holding)
                .await
                .expect("the budget ends the work")
                .expect("driver task");
            assert!(
                started.elapsed() >= Duration::from_millis(600),
                "ended before the budget: {:?}",
                started.elapsed()
            );
        });
    }

    const BACKGROUND_SCOPE_SCRIPT: &str = r#"
globalThis.finished = false;
const work = () => new Promise((resolve) => setTimeout(() => {
  globalThis.finished = true;
  resolve();
}, 1500));
export default {
  async fetch(request, env, ctx) {
    const path = new URL(request.url).pathname;
    if (path === "/work") {
      ctx.waitUntil(work());
      return new Response("answered");
    }
    if (path === "/socket-without-upgrade") {
      ctx.waitUntil(new Promise(() => {}));
      const pair = new WebSocketPair();
      pair[1].accept();
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (path === "/finished") return new Response(String(globalThis.finished));
    if (path === "/never") {
      // Never answers and leaves `waitUntil` work that nothing settles.
      ctx.waitUntil(new Promise(() => {}));
      await new Promise(() => {});
    }
    return new Response("not found", { status: 404 });
  },
  async queue(batch, env, ctx) {
    ctx.waitUntil(batch.queue === "stuck" ? new Promise(() => {}) : work());
  },
};

import { WorkerEntrypoint } from "cloudflare:workers";
export class Probe extends WorkerEntrypoint {
  ping() {
    this.ctx.waitUntil(new Promise(() => {}));
    return 1;
  }
}
"#;

    fn queue_job() -> (
        crate::WorkerJob,
        tokio::sync::oneshot::Receiver<anyhow::Result<crate::engine_api::QueueDispatchResult>>,
    ) {
        let (reply, answered) = tokio::sync::oneshot::channel();
        let job = crate::WorkerJob::Queue {
            queued_at: Instant::now(),
            batch: crate::engine_api::QueueBatch {
                queue: "q".to_string(),
                messages: Vec::new(),
                metrics: crate::engine_api::QueueMetrics {
                    backlog_count: 0.0,
                    backlog_bytes: 0.0,
                    oldest_message_timestamp_ms: None,
                },
            },
            reply,
        };
        (job, answered)
    }

    /// The owner scoped the budget to fetch-style events. A queue batch keeps
    /// the limits it had: its `waitUntil` work, here 1.5 s against a 0.4 s
    /// background budget, runs to its end.
    #[test]
    fn a_queue_events_wait_until_work_outlives_the_background_budget() {
        run_on_engine_thread(|| async {
            js::TEST_BACKGROUND_BUDGET.with(|budget| budget.set(Some(Duration::from_millis(400))));
            let pool = crate::pool::tests::pool_running(BACKGROUND_SCOPE_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);

            let (job, answered) = queue_job();
            let started = Instant::now();
            let driving = tokio::spawn(drive(slot.clone(), job, None));
            answered.await.expect("answered").expect("queue answered");
            tokio::time::timeout(Duration::from_secs(10), driving)
                .await
                .expect("the queue event retires")
                .expect("driver task");
            assert!(
                started.elapsed() >= Duration::from_millis(1400),
                "the queue event was ended early: {:?}",
                started.elapsed()
            );

            let (job, reply) = fetch_job("http://test/finished", None);
            drive(slot.clone(), job, None).await;
            assert_eq!(reply.await.expect("answered").expect("ok").body, b"true");
        });
    }

    /// The same work after a fetch answer is cut at the budget.
    #[test]
    fn a_fetch_events_wait_until_work_is_cut_at_the_background_budget() {
        run_on_engine_thread(|| async {
            js::TEST_BACKGROUND_BUDGET.with(|budget| budget.set(Some(Duration::from_millis(400))));
            let pool = crate::pool::tests::pool_running(BACKGROUND_SCOPE_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);

            let (job, reply) = fetch_job("http://test/work", Some(9_311));
            let driving = tokio::spawn(drive(slot.clone(), job, None));
            assert_eq!(
                reply.await.expect("answered").expect("ok").body,
                b"answered"
            );
            tokio::time::timeout(Duration::from_secs(10), driving)
                .await
                .expect("the budget ends the event")
                .expect("driver task");

            let (job, reply) = fetch_job("http://test/finished", None);
            drive(slot.clone(), job, None).await;
            assert_eq!(reply.await.expect("answered").expect("ok").body, b"false");
        });
    }

    /// The other events keep a bound too: the handler budget, counted from
    /// the answer, which is what a queue batch's `waitUntil` work had.
    #[test]
    fn a_queue_events_work_that_never_settles_ends_at_the_handler_budget() {
        run_on_engine_thread(|| async {
            let pool = crate::pool::tests::pool_running(BACKGROUND_SCOPE_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);
            let (mut job, answered) = queue_job();
            if let crate::WorkerJob::Queue { batch, .. } = &mut job {
                batch.queue = "stuck".to_string();
            }
            let started = Instant::now();
            let driving = tokio::spawn(drive_affiliated_with_budget(
                slot.affiliate(),
                StatelessWorkerJob::driver_owned(job),
                None,
                Duration::from_millis(500),
            ));
            let _ = answered.await.expect("answered");
            tokio::time::timeout(Duration::from_secs(10), driving)
                .await
                .expect("the handler budget ends the event")
                .expect("driver task");
            assert!(started.elapsed() >= Duration::from_millis(450));
        });
    }

    /// A Worker entrypoint RPC reply is fetch-style: its `waitUntil` work is
    /// bounded by the background budget from the start, as a fetch's is.
    #[test]
    fn an_entrypoint_rpc_event_takes_the_background_budget() {
        run_on_engine_thread(|| async {
            let pool = crate::pool::tests::pool_running(BACKGROUND_SCOPE_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);
            let (reply, _answered) = tokio::sync::oneshot::channel();
            let job = crate::WorkerJob::Rpc {
                entrypoint: "Probe".to_string(),
                operation: crate::WorkerRpcOperation::Call {
                    path: vec!["ping".to_string()],
                    // `[]` in V8's structured-clone encoding.
                    args: vec![0xFF, 0x0F, 0x41, 0x00, 0x24, 0x00, 0x00],
                },
                props: Vec::new(),
                invocation_limits: None,
                reply,
            };
            let (begun, _started) = slot.turn(|worker| worker.turn_begin(job, None)).await;
            let mut entry = begun.expect("in flight");
            let (background, handler) = (Duration::from_secs(30), Duration::from_secs(300));
            assert_eq!(
                entry.background_limit(background, handler),
                Some(background)
            );
            entry.abandon();
        });
    }

    /// An event that carries a Dynamic Worker's tail delivery outlives the
    /// child, which runs to the background budget before its report exists. It
    /// gets the longer of the handler budget and the background budget plus a
    /// margin for the delivery, whichever kind of event it is, and nothing else
    /// changes: an event without a delivery keeps its own limit, and so does one
    /// whose handler budget is already long enough.
    #[test]
    fn an_event_that_carries_a_tail_delivery_outlives_the_child_it_waits_for() {
        run_on_engine_thread(|| async {
            let pool = crate::pool::tests::pool_running(BACKGROUND_SCOPE_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);
            let margin = js::TAIL_DELIVERY_MARGIN;
            let secs = Duration::from_secs;
            for fetch_style in [true, false] {
                let job = if fetch_style {
                    fetch_job("http://test/never", None).0
                } else {
                    queue_job().0
                };
                let (begun, _started) = slot.turn(|worker| worker.turn_begin(job, None)).await;
                let mut entry = begun.expect("in flight");
                // Without a delivery, the limit the kind of event always had.
                let own = |background, handler| if fetch_style { background } else { handler };
                assert_eq!(
                    entry.background_limit(secs(6), secs(3)),
                    Some(own(secs(6), secs(3)))
                );
                entry.gated_reply_and_io_context().1.note_tail_delivery();
                // A handler budget shorter than the background budget, and one
                // equal to it, would cut the event before the report arrives.
                assert_eq!(
                    entry.background_limit(secs(6), secs(3)),
                    Some(secs(6) + margin)
                );
                assert_eq!(
                    entry.background_limit(secs(3), secs(3)),
                    Some(secs(3) + margin)
                );
                // The defaults are not changed: the handler budget is longer.
                assert_eq!(entry.background_limit(secs(30), secs(300)), Some(secs(300)));
                entry.abandon();
            }
        });
    }

    /// A client that hangs up before the answer leaves the `waitUntil` work
    /// that the handler registered, and the budget ends it: the flag that
    /// scopes the budget is decided when the event starts, not when it answers.
    #[test]
    fn a_disconnect_before_the_answer_ends_the_events_wait_until_work() {
        run_on_engine_thread(|| async {
            js::TEST_BACKGROUND_BUDGET.with(|budget| budget.set(Some(Duration::from_millis(400))));
            let pool = crate::pool::tests::pool_running(BACKGROUND_SCOPE_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);
            let (job, _reply) = fetch_job("http://test/never", Some(9_331));
            let driving = tokio::spawn(drive(slot.clone(), job, None));
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!driving.is_finished());
            js::abort_request(9_331);
            tokio::time::timeout(Duration::from_secs(10), driving)
                .await
                .expect("the budget ends the event the client left")
                .expect("driver task");
        });
    }

    /// A socket on a request that did not ask for an upgrade is refused by the
    /// caller, so it earns no exemption from the budget. One the request asked
    /// for does.
    #[test]
    fn only_an_accepted_upgrade_is_exempt_from_the_background_budget() {
        run_on_engine_thread(|| async {
            js::TEST_BACKGROUND_BUDGET.with(|budget| budget.set(Some(Duration::from_millis(400))));
            let pool = crate::pool::tests::pool_running(BACKGROUND_SCOPE_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);

            let (job, reply) = fetch_job("http://test/socket-without-upgrade", Some(9_312));
            let refused = tokio::spawn(drive(slot.clone(), job, None));
            let _ = reply.await.expect("answered");
            tokio::time::timeout(Duration::from_secs(10), refused)
                .await
                .expect("a refused upgrade is bounded by the budget")
                .expect("driver task");

            let (mut job, reply) = fetch_job("http://test/socket-without-upgrade", Some(9_313));
            if let crate::WorkerJob::Fetch { headers, .. } = &mut job {
                headers.push(("Upgrade".to_string(), "websocket".to_string()));
            }
            let accepted = tokio::spawn(drive(slot.clone(), job, None));
            let _ = reply.await.expect("answered");
            tokio::time::sleep(Duration::from_millis(1200)).await;
            assert!(!accepted.is_finished(), "an accepted upgrade was cut");
            accepted.abort();
        });
    }

    /// The budget is counted from the moment the client's reply is released,
    /// not from when the handler produced it: an output gate can hold it for
    /// as long as storage takes.
    #[test]
    fn the_background_budget_starts_when_the_output_gate_releases_the_reply() {
        run_on_engine_thread(|| async {
            let pool = crate::pool::tests::pool_running(WAIT_UNTIL_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);
            let (job, _reply) = fetch_job("http://test/hold", None);
            let (begun, _started) = slot.turn(|worker| worker.turn_begin(job, None)).await;
            let mut entry = begun.expect("in flight");
            let budget = Duration::from_secs(1);

            let gate = entry.hold_reply_at_gate_for_test();
            assert_eq!(
                entry.background_left(budget, Duration::from_secs(300)),
                None,
                "gated"
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
            entry.finish_gated_reply(Ok(js::GatedReplyCompletion::Sent { failure: None }));
            drop(gate);

            let left = entry
                .background_left(budget, Duration::from_secs(300))
                .expect("released");
            assert!(
                left > Duration::from_millis(900),
                "the gate's time was charged to the work: {left:?}"
            );
            entry.abandon();
        });
    }

    const TRAILING_SCRIPT: &str = r#"
globalThis.caught = "no";
export default {
  async fetch(request, env, ctx) {
    const path = new URL(request.url).pathname;
    if (path === "/trail") {
      ctx.waitUntil((async () => {
        try {
          // An op whose promise a rejected op rejects.
          await fetch("http://93.184.216.34/");
        } catch (error) {
          globalThis.caught = "yes";
          // The continuation starts work of its own, which the turn that ran
          // it must hand back to the driver.
          fetch("http://93.184.216.34/again").catch(() => {});
        }
      })());
      return new Response("trailing");
    }
    return new Response(globalThis.caught);
  },
};
"#;

    /// An op another event's turn hands a finished event is rejected, and the
    /// rejection must run the `catch` that waits on it in the same turn.
    /// Rejected without a checkpoint, it waited for some later turn's.
    #[test]
    fn rejecting_a_trailing_handed_op_runs_the_continuations_waiting_on_it() {
        run_on_engine_thread(|| async {
            let pool = crate::pool::tests::pool_running(TRAILING_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);

            let (job, _reply) = fetch_job("http://test/trail", None);
            let (begun, started) = slot.turn(|worker| worker.turn_begin(job, None)).await;
            let mut trailing = begun.expect("in flight");
            assert!(!started.is_empty(), "the handler started a fetch");
            let (job, reply) = fetch_job("http://test/caught", None);
            drive(slot.clone(), job, None).await;
            assert_eq!(reply.await.expect("answered").expect("ok").body, b"no");
            trailing.hand_trailing_ops_for_test(started);
            assert!(trailing.io_context().has_handed_ops());

            let (found, continued) = slot
                .turn(|worker| worker.turn_reject_trailing_handed_ops(&mut trailing))
                .await;
            assert!(found);
            assert!(!continued.is_empty(), "the catch ran in the rejecting turn");

            let (job, reply) = fetch_job("http://test/caught", None);
            drive(slot.clone(), job, None).await;
            assert_eq!(reply.await.expect("answered").expect("ok").body, b"yes");
        });
    }

    /// An answered event with `waitUntil` work and no op of its own is woken
    /// by the work settling, not by a timer: it takes no isolate turn while it
    /// waits.
    #[test]
    fn an_idle_answered_event_takes_no_turn_while_it_waits() {
        for request_id in [None, Some(9_321)] {
            run_on_engine_thread(move || async move {
                js::POLL_TURNS.with(|turns| turns.set(0));
                let pool = crate::pool::tests::pool_running(WAIT_UNTIL_SCRIPT);
                let slot = crate::pool::tests::grown(&pool);
                let (job, reply) = fetch_job("http://test/hold", request_id);
                let holding = tokio::spawn(drive(slot.clone(), job, None));
                reply.await.expect("answered").expect("ok");
                tokio::time::sleep(Duration::from_millis(400)).await;
                let turns = js::POLL_TURNS.with(std::cell::Cell::get);
                assert!(turns <= 2, "{turns} look-in turns in 400 ms");
                holding.abort();
            });
        }
    }

    /// A client that hangs up before the answer leaves `waitUntil` work that
    /// another request can still settle. The bell is registered on that path
    /// too, so the event retires when the work settles, not at its limit.
    #[test]
    fn a_disconnected_event_retires_when_its_wait_until_work_settles() {
        run_on_engine_thread(|| async {
            let pool = crate::pool::tests::pool_running(WAIT_UNTIL_SCRIPT);
            let slot = crate::pool::tests::grown(&pool);
            let (job, _reply) = fetch_job("http://test/gone", Some(9_341));
            let gone = tokio::spawn(drive(slot.clone(), job, None));
            tokio::time::sleep(Duration::from_millis(200)).await;
            js::abort_request(9_341);
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!gone.is_finished(), "ended with its work pending");

            let (job, reply) = fetch_job("http://test/release", Some(9_342));
            drive(slot.clone(), job, None).await;
            reply.await.expect("answered").expect("ok");
            tokio::time::timeout(Duration::from_secs(5), gone)
                .await
                .expect("retires once the work settled, not at the 30 s limit")
                .expect("driver task");
        });
    }

    /// A tail consumer is told the outcome of the answer. Work cut at the
    /// limit after a delivered 200 does not turn it into an exception.
    #[test]
    fn a_cut_after_a_delivered_answer_does_not_make_the_tail_report_an_exception() {
        run_on_engine_thread(|| async {
            js::TEST_BACKGROUND_BUDGET.with(|budget| budget.set(Some(Duration::from_millis(400))));
            let pool = crate::pool::tests::pool_with_tails(WAIT_UNTIL_SCRIPT, true);
            let slot = crate::pool::tests::grown(&pool);
            let (mut job, reply) = fetch_job("http://test/hold", Some(9_351));
            let (tail, report) = tokio::sync::oneshot::channel();
            if let crate::WorkerJob::Fetch { tail_report, .. } = &mut job {
                *tail_report = Some(tail);
            }
            let driving = tokio::spawn(drive(slot.clone(), job, None));
            assert_eq!(reply.await.expect("answered").expect("ok").body, b"held");
            tokio::time::timeout(Duration::from_secs(10), driving)
                .await
                .expect("the budget ends the event")
                .expect("driver task");
            let items: serde_json::Value =
                serde_json::from_str(&report.await.expect("a report")).expect("json");
            assert_eq!(items[0]["outcome"], "ok", "{items}");
        });
    }

    #[test]
    fn a_shutdown_that_lands_with_the_budget_is_reported_for_the_shutdown() {
        let id: js::RequestId = 0x5eed_0001;
        js::abort_request_for(id, js::CancelCause::Shutdown);
        let wake = lifecycle_before_budget(Wake::BackgroundExpired, None, Some(id));
        assert!(matches!(
            wake,
            Wake::Cancelled {
                cause: js::CancelCause::Shutdown
            }
        ));
        js::clear_request_cancellation(id);

        let wake = lifecycle_before_budget(Wake::BackgroundExpired, None, Some(id));
        assert!(matches!(wake, Wake::BackgroundExpired));

        // A client that hung up is no reason once the reply is out.
        let other: js::RequestId = 0x5eed_0002;
        js::abort_request(other);
        let wake = lifecycle_before_budget(Wake::BackgroundExpired, None, Some(other));
        assert!(matches!(wake, Wake::BackgroundExpired));
        js::clear_request_cancellation(other);
    }

    /// A wait that parked while its generation served has no bell to be woken
    /// by unless it took one then. The unbounded post-answer waits take it
    /// always; a bounded wait takes it only once superseded.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unbounded_wait_armed_while_serving_hears_the_deadline() {
        let pool = crate::pool::tests::pool();
        let slot = crate::pool::tests::grown(&pool);
        assert!(!slot.superseded());
        assert!(matches!(arm_retire(Some(&slot), false), Ok(None)));
        let Ok(Some(bell)) = arm_retire(Some(&slot), true) else {
            panic!("an unbounded wait arms the bell while serving");
        };

        // The deploy supersedes the pool, later than the wait parked.
        pool.retire_all();
        pool.force_retired();

        tokio::time::timeout(Duration::from_secs(5), retire_bell(Some(bell)))
            .await
            .expect("a wait armed before the supersede hears the deadline");
        assert!(matches!(
            arm_retire(Some(&slot), true),
            Err(Wake::Cancelled {
                cause: js::CancelCause::Superseded
            })
        ));
    }
}
