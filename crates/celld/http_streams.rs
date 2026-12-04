// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! The HTTP stream registry: request and response bodies that cross the host
//! boundary by id rather than by value. Engine-neutral; `crate::js`
//! re-exports every item at its old path.
use crate::asyncrt;
use crate::engine_api::HttpChunkStream;
use crate::engine_api::HttpResponse;
use crate::engine_api::HttpResponseWebSocket;
use crate::engine_api::RequestBody;
use anyhow::Result;
use futures_util::StreamExt as _;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;

// Keep IDs process-global. A counter in each Domain could reuse an ID from a
// closed Domain, so a stale caller could read an unrelated new stream.
pub(crate) static NEXT_HTTP_STREAM_ID: AtomicU64 = AtomicU64::new(1);
/// What `__http_stream_read` resolves with at end of stream.
///
/// The reader identifies the end by type, not by value. A chunk always
/// resolves as a `Uint8Array`, therefore body bytes can never look like
/// this marker. The value stays distinctive, so a reader that does compare
/// the value cannot match a plausible body.
pub(crate) const HTTP_STREAM_DONE: &str = "__celld_http_stream_end__";
pub(crate) const HTTP_STREAM_IDLE_TIMEOUT_MS: u64 = 60_000;
pub(crate) const HTTP_STREAM_REGISTRATION_CLOSED: &str = "the HTTP stream service is closed";
const RESPONSE_STREAM_CONSUMER_CANCELED: &str = "response stream consumer canceled";
const RESPONSE_STREAM_CLOSE_IN_PROGRESS: &str = "response stream close is already in progress";
/// Bytes all of one request's tee branches may buffer ahead of their
/// siblings, in total. Past this the pump fails the lagging branch instead
/// of buffering without bound, so one request's tees can never amplify node
/// memory past the cap in total.
pub(crate) const HTTP_TEE_MAX_SKEW_BYTES: u64 = 32 << 20;
/// The least a queued tee item is charged, whatever its length.
const HTTP_TEE_ITEM_FLOOR_BYTES: u64 = 64;
/// Rejection for a tee branch that fell past [`HTTP_TEE_MAX_SKEW_BYTES`].
/// It names the fix (read both branches) because the failing read is the
/// branch nobody drained, not the request that teed it.
pub(crate) const HTTP_TEE_SKEW_MESSAGE: &str =
    "tee branch fell more than 32 MiB behind its sibling; read both branches concurrently";
/// The skew budget shared by every tee branch one request creates. All of a
/// request's tees draw on the same [`HTTP_TEE_MAX_SKEW_BYTES`]: the send that
/// would push the total past the cap fails the most-lagging branch instead.
/// `inner` makes each pump's check-add-send atomic against other pumps and
/// against revocations, so the total never exceeds the cap and no byte is
/// lost or double-counted. It is never held across an await or another lock.
pub(crate) struct TeeSkewBudget {
    inner: std::sync::Mutex<TeeBudgetInner>,
    /// Wakes a pump that waits for room: a receive gave bytes back, a branch
    /// was revoked, or a consumer started waiting on an empty branch.
    room: tokio::sync::Notify,
}

struct TeeBudgetInner {
    /// Total sent-but-unreceived bytes across all of the request's tee branches.
    used: u64,
    /// Live branches by stream id, for failing the most-lagging one.
    branches: HashMap<u64, Arc<TeeBranchCounters>>,
}

/// What a tee branch has outstanding, shared by the pump that adds to it and
/// the branch that receives from it. Every read and write of these happens
/// under the budget's lock, so a revoke is atomic with the adds and receives
/// around it.
#[derive(Default)]
struct TeeBranchCounters {
    /// Charged-but-unreceived bytes of this branch.
    buffered: AtomicU64,
    /// Whether the branch's consumer has taken at least one byte. A copy the
    /// budget fails first is one nobody has drained; a copy that is being
    /// drained must not be failed even between two pulls, and a pull-mode
    /// consumer's registry slot is idle between them.
    drained: std::sync::atomic::AtomicBool,
    /// Whether a consumer is blocked right now on this branch's empty queue:
    /// it wants bytes the pump cannot deliver while the request is over its
    /// budget.
    waiting: std::sync::atomic::AtomicBool,
    /// Set when the branch was failed or dropped and its bytes were returned
    /// to the budget: later sends are refused and later receives return
    /// nothing, so a byte is never released twice.
    revoked: std::sync::atomic::AtomicBool,
}

/// What one queued item costs the budget. An empty chunk and an error still
/// occupy a queue slot and an allocation, so no item is free; a stream of
/// empty chunks cannot queue without end.
///
/// No item costs more than half the budget: both branches hold a copy, so a
/// chunk larger than the budget would otherwise never fit, and the pump would
/// wait for room that cannot come. Such a chunk goes through once the queues
/// are otherwise empty, and what is held stays bounded by one chunk.
fn tee_item_cost(item: &Result<Vec<u8>, String>) -> u64 {
    let length = match item {
        Ok(bytes) => bytes.len(),
        Err(error) => error.len(),
    } as u64;
    length.clamp(HTTP_TEE_ITEM_FLOOR_BYTES, HTTP_TEE_MAX_SKEW_BYTES / 2)
}

impl TeeBudgetInner {
    /// Return a branch's outstanding bytes to the total and take it out of
    /// the budget, once: the counters read zero afterwards and a later drop,
    /// receive or send of that branch finds it revoked.
    fn revoke(&mut self, stream_id: u64) {
        if let Some(counters) = self.branches.remove(&stream_id) {
            counters.revoked.store(true, Ordering::Release);
            let outstanding = counters.buffered.swap(0, Ordering::AcqRel);
            self.used = self.used.saturating_sub(outstanding);
        }
    }
}

impl TeeSkewBudget {
    pub(crate) fn new() -> Self {
        Self {
            inner: std::sync::Mutex::new(TeeBudgetInner {
                used: 0,
                branches: HashMap::new(),
            }),
            room: tokio::sync::Notify::new(),
        }
    }

    /// One snapshot of every live branch (id, buffered bytes, drained,
    /// waiting) and of the bytes the request has to give back to fit a send of
    /// `bytes` under the cap again.
    fn snapshot(&self, bytes: u64) -> (Vec<(u64, u64, bool, bool)>, u64) {
        let inner = self.inner.lock().unwrap();
        let excess = inner
            .used
            .saturating_add(bytes)
            .saturating_sub(HTTP_TEE_MAX_SKEW_BYTES);
        let branches = inner
            .branches
            .iter()
            .map(|(stream_id, counters)| {
                (
                    *stream_id,
                    counters.buffered.load(Ordering::Acquire),
                    counters.drained.load(Ordering::Acquire),
                    counters.waiting.load(Ordering::Acquire),
                )
            })
            .collect();
        (branches, excess)
    }
}
/// Receive-side state for one tee branch. `buffered` counts this branch's
/// sent-but-unreceived bytes; `budget` is the request-shared skew budget
/// both are released back to. Dropping the state unregisters the branch and
/// revokes whatever is still outstanding, so every cancelled, expired or
/// killed branch returns its bytes to the owner total exactly once.
pub(crate) struct TeeBranchState {
    receiver: tokio::sync::mpsc::UnboundedReceiver<Result<Vec<u8>, String>>,
    stream_id: u64,
    counters: Arc<TeeBranchCounters>,
    budget: Arc<TeeSkewBudget>,
}

impl TeeBranchState {
    /// Subtract one received item from both counters, unless the branch was
    /// revoked: its bytes already went back to the budget. Every subtracted
    /// byte was added before its send, in branch order, so the counters cannot
    /// underflow: only the pump adds, and this receive follows its send.
    fn received(&self, item: &Result<Vec<u8>, String>) {
        let cost = tee_item_cost(item);
        // Taking any item, an empty chunk or an error included, is progress:
        // the consumer is reading this branch.
        self.counters.drained.store(true, Ordering::Release);
        let mut inner = self.budget.inner.lock().unwrap();
        if self.counters.revoked.load(Ordering::Acquire) {
            return;
        }
        self.counters.buffered.fetch_sub(cost, Ordering::AcqRel);
        inner.used = inner.used.saturating_sub(cost);
        drop(inner);
        self.budget.room.notify_waiters();
    }

    /// Poll for the next item, recording whether a consumer is blocked on an
    /// empty queue. A consumer that starts waiting wakes a pump that waits for
    /// room, which may then have to fail a branch nobody reads.
    fn poll_item(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Vec<u8>, String>>> {
        match self.receiver.poll_recv(context) {
            std::task::Poll::Ready(item) => {
                self.counters.waiting.store(false, Ordering::Release);
                if let Some(item) = &item {
                    self.received(item);
                }
                std::task::Poll::Ready(item)
            }
            std::task::Poll::Pending => {
                if !self.counters.waiting.swap(true, Ordering::AcqRel) {
                    self.budget.room.notify_waiters();
                }
                std::task::Poll::Pending
            }
        }
    }

    async fn recv(&mut self) -> Option<Result<Vec<u8>, String>> {
        // A read that is dropped while it waits is no consumer waiting.
        struct Waiting(Arc<TeeBranchCounters>);
        impl Drop for Waiting {
            fn drop(&mut self) {
                self.0.waiting.store(false, Ordering::Release);
            }
        }
        let _waiting = Waiting(Arc::clone(&self.counters));
        futures_util::future::poll_fn(|context| self.poll_item(context)).await
    }
}

/// Test hook: called as a tee branch's state starts to drop, so a test can
/// observe which locks the dropping thread holds.
#[cfg(test)]
static TEE_DROP_PROBE: std::sync::Mutex<Option<Box<dyn Fn() + Send>>> = std::sync::Mutex::new(None);

impl Drop for TeeBranchState {
    fn drop(&mut self) {
        #[cfg(test)]
        if let Some(probe) = TEE_DROP_PROBE.lock().unwrap().as_ref() {
            probe();
        }
        // Serialized against pump sends (which hold `inner` across
        // check-add-send), so no add can interleave the revoke below: the
        // total stays exact and never underflows. A branch a kill already
        // revoked has nothing left to return.
        self.budget.inner.lock().unwrap().revoke(self.stream_id);
        self.budget.room.notify_waiters();
    }
}

/// A tee branch as a directly-polled stream. Owns the branch state so
/// abandoning the stream revokes its outstanding bytes from the owner total.
struct TeeBranchStream {
    state: TeeBranchState,
}

impl futures_util::Stream for TeeBranchStream {
    type Item = Result<Vec<u8>, String>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.state.poll_item(context)
    }
}

pub(crate) enum HttpStreamSource {
    Response(reqwest::Response),
    Receiver(tokio::sync::mpsc::Receiver<Result<Vec<u8>, String>>),
    /// One branch of a host tee. Unbounded, unlike `Receiver`: a tee's
    /// branches are independent — a consumer may drain one fully before
    /// touching the other — so a bounded fan-out deadlocks once the lagging
    /// branch's buffer fills while the drained branch starves for the
    /// pump's next item. The state joins the request-shared skew budget on
    /// creation; dropping it returns its outstanding bytes to that budget.
    TeeBranch(TeeBranchState),
    Stream(HttpChunkStream),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum HttpStreamTerminationReason {
    Live = 0,
    Finished = 1,
    Cancelled = 2,
    Expired = 3,
    /// A tee branch the skew budget failed while a read of it was in flight:
    /// that read ends with the budget message, not with a clean end.
    Skewed = 4,
}

impl HttpStreamTerminationReason {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Live,
            1 => Self::Finished,
            2 => Self::Cancelled,
            3 => Self::Expired,
            4 => Self::Skewed,
            _ => unreachable!("invalid HTTP stream termination reason {value}"),
        }
    }
}

pub(crate) struct HttpStreamTermination {
    reason: AtomicU8,
    waiter: futures_util::task::AtomicWaker,
}

impl HttpStreamTermination {
    fn new() -> Self {
        Self {
            reason: AtomicU8::new(HttpStreamTerminationReason::Live as u8),
            waiter: futures_util::task::AtomicWaker::new(),
        }
    }

    pub(crate) fn reason(&self) -> HttpStreamTerminationReason {
        HttpStreamTerminationReason::from_u8(self.reason.load(Ordering::Acquire))
    }

    /// Commit the reason while the registry lock still linearizes removal.
    /// Waking is a separate operation because a waker can run arbitrary code.
    fn commit(&self, reason: HttpStreamTerminationReason) {
        let _ = self.reason.compare_exchange(
            HttpStreamTerminationReason::Live as u8,
            reason as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    pub(crate) fn poll_reason(
        &self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<HttpStreamTerminationReason> {
        let reason = self.reason();
        if reason != HttpStreamTerminationReason::Live {
            return std::task::Poll::Ready(reason);
        }
        self.waiter.register(context.waker());
        let reason = self.reason();
        if reason == HttpStreamTerminationReason::Live {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(reason)
        }
    }

    fn take_waiter(&self) -> Option<std::task::Waker> {
        self.waiter.take()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HttpSourceLeaseMode {
    Pull,
    Transfer,
}

enum HttpStreamSourceSlot {
    Available(HttpStreamSource),
    Leased {
        token: u64,
        mode: HttpSourceLeaseMode,
    },
}

pub(crate) struct HttpStreamEntry {
    generation: u64,
    deadline_ms: u64,
    source: HttpStreamSourceSlot,
    pub(crate) termination: Arc<HttpStreamTermination>,
    /// Request contexts that can still read this source. A dispatch guard can
    /// reclaim the entry only while this is zero.
    owners: usize,
    active_writes: usize,
    active_closes: usize,
    closing: bool,
    /// The skew budget of the request that owns this stream, bound when the
    /// stream was registered or handed to the request. A tee draws on it
    /// whatever context happens to be installed when the tee is made: a
    /// promise reaction of one request can run during another's turn, or after
    /// its turn's context is gone.
    tee_budget: Option<Arc<TeeSkewBudget>>,
}

pub(crate) struct ResponseStreamWriter {
    writer: tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    finished: tokio::sync::watch::Sender<bool>,
}

impl HttpStreamEntry {
    pub(crate) fn new(generation: u64, deadline_ms: u64, source: HttpStreamSource) -> Self {
        Self {
            generation,
            deadline_ms,
            source: HttpStreamSourceSlot::Available(source),
            termination: Arc::new(HttpStreamTermination::new()),
            owners: 0,
            active_writes: 0,
            active_closes: 0,
            closing: false,
            tee_budget: None,
        }
    }

    fn is_expiry_eligible(&self) -> bool {
        matches!(self.source, HttpStreamSourceSlot::Available(_))
            && self.owners == 0
            && self.active_writes == 0
            && self.active_closes == 0
    }

    fn is_due(&self, now_ms: u64) -> bool {
        self.is_expiry_eligible() && now_ms >= self.deadline_ms
    }
}

impl ResponseStreamWriter {
    pub(crate) fn new(
        writer: tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
        finished: tokio::sync::watch::Sender<bool>,
    ) -> Self {
        Self { writer, finished }
    }
}

type ResponseStreamCloseWatch = (
    tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    tokio::sync::watch::Receiver<bool>,
);

pub(crate) struct HttpStreamState {
    closed: bool,
    next_generation: u64,
    next_token: u64,
    sweeper_running: bool,
    pub(crate) sources: HashMap<u64, HttpStreamEntry>,
    pub(crate) response_writers: HashMap<u64, ResponseStreamWriter>,
}

pub(crate) struct HttpStreamService {
    pub(crate) state: std::sync::Mutex<HttpStreamState>,
    sweeper_notify: Arc<tokio::sync::Notify>,
    owner: OnceLock<asyncrt::DomainToken>,
}

struct HttpSweeperOwnerGuard {
    service: Weak<HttpStreamService>,
    armed: bool,
}

impl HttpSweeperOwnerGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for HttpSweeperOwnerGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Some(service) = self.service.upgrade() {
                service.owner_lost();
            }
        }
    }
}

#[derive(Default)]
struct HttpStreamDrain {
    sources: Vec<(u64, HttpStreamEntry)>,
    detached_sources: Vec<(u64, HttpStreamSource)>,
    response_writers: Vec<(u64, ResponseStreamWriter)>,
}

impl HttpStreamDrain {
    fn dispose(mut self, propagate_panic: bool) {
        // A source destructor can panic. HashMap drain order can change across
        // processes, so ID order makes wakes and the retained panic replayable.
        self.sources.sort_unstable_by_key(|(id, _)| *id);
        self.detached_sources.sort_unstable_by_key(|(id, _)| *id);
        self.response_writers.sort_unstable_by_key(|(id, _)| *id);
        let mut first_panic = None;
        for (_, source) in self.sources {
            if let Some(waiter) = source.termination.take_waiter() {
                let wake = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    waiter.wake_by_ref();
                }));
                if wake.is_err() {
                    // A waker destructor can also panic. Preserve the wake
                    // failure and leak this exceptional handle so cleanup can
                    // continue without a double panic.
                    std::mem::forget(waiter);
                } else {
                    let drop_waiter =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(waiter)));
                    retain_first_http_cleanup_panic(&mut first_panic, drop_waiter);
                }
                retain_first_http_cleanup_panic(&mut first_panic, wake);
            }
            let disposal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(source)));
            retain_first_http_cleanup_panic(&mut first_panic, disposal);
        }
        for (_, source) in self.detached_sources {
            let disposal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(source)));
            retain_first_http_cleanup_panic(&mut first_panic, disposal);
        }
        for (_, writer) in self.response_writers {
            let disposal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(writer)));
            retain_first_http_cleanup_panic(&mut first_panic, disposal);
        }
        if let Some(payload) = first_panic {
            if propagate_panic {
                std::panic::resume_unwind(payload);
            }
            std::mem::forget(payload);
        }
    }

    fn dispose_propagating(self) {
        self.dispose(true);
    }

    fn dispose_suppressing(self) {
        self.dispose(false);
    }
}

pub(crate) fn retain_first_http_cleanup_panic(
    first: &mut Option<Box<dyn std::any::Any + Send>>,
    result: std::thread::Result<()>,
) {
    if let Err(payload) = result {
        if first.is_none() {
            *first = Some(payload);
        } else {
            // The payload is opaque, and its destructor can panic while the
            // first cleanup failure is already retained.
            std::mem::forget(payload);
        }
    }
}

fn dispose_http_waiter_suppressing(waiter: Option<std::task::Waker>) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(waiter))) {
        std::mem::forget(payload);
    }
}

fn run_http_cleanup_from_drop(cleanup: impl FnOnce()) {
    let already_panicking = std::thread::panicking();
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(cleanup)) {
        if already_panicking {
            // A cleanup panic cannot replace the panic that already owns this
            // unwind. The opaque payload is leaked because its destructor can
            // also panic.
            std::mem::forget(payload);
        } else {
            std::panic::resume_unwind(payload);
        }
    }
}

fn dispose_http_completion(waiter: Option<std::task::Waker>, drain: HttpStreamDrain) {
    let already_panicking = std::thread::panicking();
    let mut first_panic = None;
    retain_first_http_cleanup_panic(
        &mut first_panic,
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(waiter))),
    );
    retain_first_http_cleanup_panic(
        &mut first_panic,
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drain.dispose_propagating())),
    );
    if let Some(payload) = first_panic {
        if already_panicking {
            std::mem::forget(payload);
        } else {
            std::panic::resume_unwind(payload);
        }
    }
}

impl Default for HttpStreamState {
    fn default() -> Self {
        Self {
            closed: false,
            next_generation: 1,
            next_token: 1,
            sweeper_running: false,
            sources: HashMap::new(),
            response_writers: HashMap::new(),
        }
    }
}

impl Default for HttpStreamService {
    fn default() -> Self {
        Self {
            state: std::sync::Mutex::new(HttpStreamState::default()),
            sweeper_notify: Arc::new(tokio::sync::Notify::new()),
            owner: OnceLock::new(),
        }
    }
}

enum HttpSweepWait {
    Deadline(u64),
    Notification,
    Exit,
}

impl HttpStreamService {
    pub(crate) fn bind_domain(&self, owner: asyncrt::DomainToken) {
        if let Err(candidate) = self.owner.set(owner) {
            assert!(
                self.owner
                    .get()
                    .is_some_and(|current| current.same_owner(&candidate)),
                "one HTTP stream service was bound to two execution Domains"
            );
        }
    }

    fn next_sequence(sequence: &mut u64) -> u64 {
        let value = *sequence;
        *sequence = sequence.wrapping_add(1).max(1);
        value
    }

    fn expired_error(stream_id: u64) -> String {
        format!(
            "HTTP stream {stream_id} expired after {} seconds of inactivity",
            HTTP_STREAM_IDLE_TIMEOUT_MS / 1_000
        )
    }

    fn unknown_error(stream_id: u64) -> String {
        format!("HTTP stream {stream_id} expired or is not registered")
    }

    fn termination_result(
        stream_id: u64,
        reason: HttpStreamTerminationReason,
    ) -> Result<Option<Vec<u8>>, String> {
        match reason {
            HttpStreamTerminationReason::Finished | HttpStreamTerminationReason::Cancelled => {
                Ok(None)
            }
            HttpStreamTerminationReason::Expired => Err(Self::expired_error(stream_id)),
            HttpStreamTerminationReason::Skewed => Err(HTTP_TEE_SKEW_MESSAGE.to_string()),
            HttpStreamTerminationReason::Live => Err(Self::unknown_error(stream_id)),
        }
    }

    fn remove_locked(
        state: &mut HttpStreamState,
        stream_id: u64,
        reason: HttpStreamTerminationReason,
        drain: &mut HttpStreamDrain,
    ) -> bool {
        let Some(source) = state.sources.remove(&stream_id) else {
            return false;
        };
        source.termination.commit(reason);
        if let Some(writer) = state.response_writers.remove(&stream_id) {
            drain.response_writers.push((stream_id, writer));
        }
        drain.sources.push((stream_id, source));
        true
    }

    fn close_locked(state: &mut HttpStreamState, drain: &mut HttpStreamDrain) {
        state.closed = true;
        state.sweeper_running = false;
        let mut ids = state.sources.keys().copied().collect::<Vec<_>>();
        ids.sort_unstable();
        for id in ids {
            Self::remove_locked(state, id, HttpStreamTerminationReason::Cancelled, drain);
        }
        debug_assert!(state.response_writers.is_empty());
    }

    fn registration_clock(
        &self,
        state: &mut HttpStreamState,
        drain: &mut HttpStreamDrain,
    ) -> Option<(asyncrt::DomainToken, u64)> {
        let owner = self.owner.get()?.clone();
        match owner.mono_ms() {
            Ok(now_ms) => Some((owner, now_ms)),
            Err(_) => {
                Self::close_locked(state, drain);
                None
            }
        }
    }

    fn spawn_sweeper(self: &Arc<Self>, owner: &asyncrt::DomainToken) -> bool {
        let service = Arc::downgrade(self);
        let owner_guard = HttpSweeperOwnerGuard {
            service: service.clone(),
            armed: true,
        };
        let notify = self.sweeper_notify.clone();
        let sweeper_owner = owner.clone();
        owner
            .spawn_detached("http-stream-idle-sweeper", async move {
                let mut owner_guard = owner_guard;
                http_stream_sweeper(service, notify, sweeper_owner, &mut owner_guard).await;
            })
            .is_ok()
    }

    fn owner_lost(self: &Arc<Self>) {
        let drain = {
            let mut state = self.state.lock().unwrap();
            let mut drain = HttpStreamDrain::default();
            // Simulation quarantine closes registration before it drops tasks.
            // Its explicit HTTP phase must remain the only place that drains
            // sources, so task and timer destructors always run first.
            if !state.closed {
                Self::close_locked(&mut state, &mut drain);
            }
            drain
        };
        self.sweeper_notify.notify_one();
        drain.dispose_suppressing();
    }

    #[must_use = "a rejected HTTP stream must not publish an ID"]
    pub(crate) fn register_source(self: &Arc<Self>, source: HttpStreamSource) -> Option<u64> {
        let stream_id = NEXT_HTTP_STREAM_ID.fetch_add(1, Ordering::Relaxed);
        self.register(stream_id, source, None).then_some(stream_id)
    }

    #[must_use = "a rejected response stream must not publish an ID"]
    pub(crate) fn register_response_pair(
        self: &Arc<Self>,
        receiver: tokio::sync::mpsc::Receiver<Result<Vec<u8>, String>>,
        writer: ResponseStreamWriter,
    ) -> Option<u64> {
        let stream_id = NEXT_HTTP_STREAM_ID.fetch_add(1, Ordering::Relaxed);
        self.register(
            stream_id,
            HttpStreamSource::Receiver(receiver),
            Some(writer),
        )
        .then_some(stream_id)
    }

    pub(crate) fn register(
        self: &Arc<Self>,
        stream_id: u64,
        source: HttpStreamSource,
        writer: Option<ResponseStreamWriter>,
    ) -> bool {
        let mut candidate_source = Some(source);
        let mut candidate_writer = writer;
        let mut drain = HttpStreamDrain::default();
        let mut owner = None;
        let mut start_sweeper = false;
        let accepted = {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                false
            } else if let Some((bound_owner, now_ms)) =
                self.registration_clock(&mut state, &mut drain)
            {
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cancelled,
                    &mut drain,
                );
                let generation = Self::next_sequence(&mut state.next_generation);
                let deadline_ms = now_ms.saturating_add(HTTP_STREAM_IDLE_TIMEOUT_MS);
                state.sources.insert(stream_id, {
                    let mut entry = HttpStreamEntry::new(
                        generation,
                        deadline_ms,
                        candidate_source.take().unwrap(),
                    );
                    // A stream a request opens belongs to that request's
                    // budget from the start; ingress registers with no
                    // request and is bound when a request takes it.
                    entry.tee_budget = crate::js::ambient_tee_budget();
                    entry
                });
                if let Some(writer) = candidate_writer.take() {
                    state.response_writers.insert(stream_id, writer);
                }
                if !state.sweeper_running {
                    state.sweeper_running = true;
                    start_sweeper = true;
                }
                owner = Some(bound_owner);
                true
            } else {
                false
            }
        };

        if !accepted {
            if let Some(source) = candidate_source.take() {
                let rejected = HttpStreamEntry::new(0, 0, source);
                rejected
                    .termination
                    .commit(HttpStreamTerminationReason::Cancelled);
                drain.sources.push((stream_id, rejected));
            }
            if let Some(writer) = candidate_writer.take() {
                drain.response_writers.push((stream_id, writer));
            }
        } else if start_sweeper {
            if !self.spawn_sweeper(owner.as_ref().unwrap()) {
                self.owner_lost();
                drain.dispose_suppressing();
                return false;
            }
        } else {
            self.sweeper_notify.notify_one();
        }
        drain.dispose_propagating();
        accepted
    }

    pub(crate) fn claim(self: &Arc<Self>, stream_id: u64) -> Option<HttpStreamClaim> {
        let mut drain = HttpStreamDrain::default();
        let mut generation = None;
        {
            let mut state = self.state.lock().unwrap();
            if !state.closed {
                let now_ms = self
                    .registration_clock(&mut state, &mut drain)
                    .map(|(_, now_ms)| now_ms);
                if let Some(now_ms) = now_ms {
                    if state
                        .sources
                        .get(&stream_id)
                        .is_some_and(|entry| entry.is_due(now_ms))
                    {
                        Self::remove_locked(
                            &mut state,
                            stream_id,
                            HttpStreamTerminationReason::Expired,
                            &mut drain,
                        );
                    } else if let Some(stream) = state.sources.get_mut(&stream_id) {
                        stream.owners = stream.owners.saturating_add(1);
                        generation = Some(stream.generation);
                    }
                }
            }
        }
        if !drain.sources.is_empty() || !drain.response_writers.is_empty() {
            self.sweeper_notify.notify_one();
        }
        drain.dispose_propagating();
        generation.map(|generation| HttpStreamClaim {
            service: self.clone(),
            stream_id,
            generation,
            armed: true,
        })
    }

    fn release_claim(&self, stream_id: u64, generation: u64) {
        let mut drain = HttpStreamDrain::default();
        let mut notify = false;
        {
            let mut state = self.state.lock().unwrap();
            let mut remove = false;
            if let Some(stream) = state
                .sources
                .get_mut(&stream_id)
                .filter(|stream| stream.generation == generation)
            {
                stream.owners = stream.owners.saturating_sub(1);
                // Checkout consumes one claim before the asynchronous pull
                // completes. Keep every leased source registered so the pull
                // can publish its result. An abandoned lease removes itself,
                // and an available source with no owners can be reclaimed now.
                remove = stream.owners == 0
                    && matches!(stream.source, HttpStreamSourceSlot::Available(_));
                notify = true;
            }
            if remove {
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cancelled,
                    &mut drain,
                );
            }
        }
        if notify {
            self.sweeper_notify.notify_one();
        }
        drain.dispose_propagating();
    }

    pub(crate) fn checkout_source(
        self: &Arc<Self>,
        stream_id: u64,
    ) -> Result<(HttpSourceLease, HttpStreamSource), String> {
        self.checkout(stream_id, HttpSourceLeaseMode::Pull, None)
    }

    pub(crate) fn checkout_transfer(
        self: &Arc<Self>,
        stream_id: u64,
        claim_generation: Option<u64>,
    ) -> Result<HttpTransferredStream, String> {
        let (lease, source) =
            self.checkout(stream_id, HttpSourceLeaseMode::Transfer, claim_generation)?;
        Ok(HttpTransferredStream {
            inner: http_chunk_stream(source),
            lease: HttpTransferLease::new(lease),
            finished: false,
        })
    }

    fn checkout(
        self: &Arc<Self>,
        stream_id: u64,
        mode: HttpSourceLeaseMode,
        claim_generation: Option<u64>,
    ) -> Result<(HttpSourceLease, HttpStreamSource), String> {
        let mut drain = HttpStreamDrain::default();
        let mut checkout = None;
        let mut error = None;
        {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                error = Some(Self::unknown_error(stream_id));
            } else {
                let now_ms = self
                    .registration_clock(&mut state, &mut drain)
                    .map(|(_, now_ms)| now_ms);
                if let Some(now_ms) = now_ms {
                    if state
                        .sources
                        .get(&stream_id)
                        .is_some_and(|entry| entry.is_due(now_ms))
                    {
                        Self::remove_locked(
                            &mut state,
                            stream_id,
                            HttpStreamTerminationReason::Expired,
                            &mut drain,
                        );
                        error = Some(Self::expired_error(stream_id));
                    } else if !state.sources.contains_key(&stream_id) {
                        error = Some(Self::unknown_error(stream_id));
                    } else {
                        let token = Self::next_sequence(&mut state.next_token);
                        let entry = state.sources.get_mut(&stream_id).unwrap();
                        if claim_generation.is_some_and(|generation| {
                            generation != entry.generation || entry.owners == 0
                        }) {
                            error = Some(Self::unknown_error(stream_id));
                        } else {
                            let leased = HttpStreamSourceSlot::Leased { token, mode };
                            match std::mem::replace(&mut entry.source, leased) {
                                HttpStreamSourceSlot::Available(source) => {
                                    if claim_generation.is_some() {
                                        entry.owners = entry.owners.saturating_sub(1);
                                    }
                                    checkout = Some((
                                        entry.generation,
                                        token,
                                        entry.termination.clone(),
                                        source,
                                    ));
                                }
                                occupied @ HttpStreamSourceSlot::Leased { .. } => {
                                    entry.source = occupied;
                                    error = Some(format!(
                                        "HTTP stream {stream_id} source is checked out"
                                    ));
                                }
                            }
                        }
                    }
                } else {
                    error = Some(Self::unknown_error(stream_id));
                }
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
        if let Some((generation, token, termination, source)) = checkout {
            Ok((
                HttpSourceLease {
                    service: self.clone(),
                    stream_id,
                    generation,
                    token,
                    mode,
                    termination,
                    settled: false,
                },
                source,
            ))
        } else {
            Err(error.unwrap_or_else(|| Self::unknown_error(stream_id)))
        }
    }

    pub(crate) fn complete_pull(
        &self,
        lease: &HttpSourceLease,
        source: HttpStreamSource,
        result: Result<Option<Vec<u8>>, String>,
    ) -> Result<Option<Vec<u8>>, String> {
        let mut source = Some(source);
        let mut drain = HttpStreamDrain::default();
        let (answer, waiter) = {
            let mut state = self.state.lock().unwrap();
            let reason = lease.termination.reason();
            let matches = state.sources.get(&lease.stream_id).is_some_and(|entry| {
                entry.generation == lease.generation
                    && matches!(
                        entry.source,
                        HttpStreamSourceSlot::Leased {
                            token,
                            mode: HttpSourceLeaseMode::Pull,
                        } if token == lease.token
                    )
            });
            let answer = if reason != HttpStreamTerminationReason::Live || !matches {
                Self::termination_result(lease.stream_id, reason)
            } else {
                match result {
                    Ok(Some(bytes)) => {
                        let now_ms = self.owner.get().and_then(|owner| owner.mono_ms().ok());
                        if let Some(now_ms) = now_ms {
                            let entry = state.sources.get_mut(&lease.stream_id).unwrap();
                            entry.source = HttpStreamSourceSlot::Available(source.take().unwrap());
                            entry.deadline_ms = now_ms.saturating_add(HTTP_STREAM_IDLE_TIMEOUT_MS);
                            Ok(Some(bytes))
                        } else {
                            Self::close_locked(&mut state, &mut drain);
                            Ok(None)
                        }
                    }
                    Ok(None) => {
                        Self::remove_locked(
                            &mut state,
                            lease.stream_id,
                            HttpStreamTerminationReason::Finished,
                            &mut drain,
                        );
                        Ok(None)
                    }
                    Err(error) => {
                        Self::remove_locked(
                            &mut state,
                            lease.stream_id,
                            HttpStreamTerminationReason::Finished,
                            &mut drain,
                        );
                        Err(error)
                    }
                }
            };
            // Restoring the source lets a successor lease register a waiter
            // as soon as this lock opens. Take only this lease's waiter while
            // the registry still prevents that successor checkout.
            let waiter = lease.termination.take_waiter();
            (answer, waiter)
        };
        if let Some(source) = source {
            drain.detached_sources.push((lease.stream_id, source));
        }
        self.sweeper_notify.notify_one();
        // The waiter must be disposed before an arbitrary source destructor.
        // Both can panic, so catch both cleanups and retain only the first.
        dispose_http_completion(waiter, drain);
        answer
    }

    fn transferred_activity(
        &self,
        stream_id: u64,
        generation: u64,
        token: u64,
        termination: &HttpStreamTermination,
    ) -> Result<(), HttpStreamTerminationReason> {
        let mut state = self.state.lock().unwrap();
        let reason = termination.reason();
        if reason != HttpStreamTerminationReason::Live {
            return Err(reason);
        }
        let Some(entry) = state.sources.get_mut(&stream_id).filter(|entry| {
            entry.generation == generation
                && matches!(
                    entry.source,
                    HttpStreamSourceSlot::Leased {
                        token: current,
                        mode: HttpSourceLeaseMode::Transfer,
                    } if current == token
                )
        }) else {
            return Err(termination.reason());
        };
        let Some(now_ms) = self.owner.get().and_then(|owner| owner.mono_ms().ok()) else {
            return Err(HttpStreamTerminationReason::Cancelled);
        };
        entry.deadline_ms = now_ms.saturating_add(HTTP_STREAM_IDLE_TIMEOUT_MS);
        Ok(())
    }

    fn finish_lease(
        &self,
        stream_id: u64,
        generation: u64,
        token: u64,
        mode: HttpSourceLeaseMode,
        termination: &HttpStreamTermination,
        requested_reason: HttpStreamTerminationReason,
    ) -> HttpStreamTerminationReason {
        let mut drain = HttpStreamDrain::default();
        let winning_reason = {
            let mut state = self.state.lock().unwrap();
            let matches = state.sources.get(&stream_id).is_some_and(|entry| {
                entry.generation == generation
                    && matches!(
                        entry.source,
                        HttpStreamSourceSlot::Leased {
                            token: current,
                            mode: current_mode,
                        } if current == token && current_mode == mode
                    )
            });
            if matches {
                let committed_reason = termination.reason();
                let removal_reason = if committed_reason == HttpStreamTerminationReason::Live {
                    requested_reason
                } else {
                    committed_reason
                };
                Self::remove_locked(&mut state, stream_id, removal_reason, &mut drain);
            }
            let reason = termination.reason();
            if reason == HttpStreamTerminationReason::Live {
                HttpStreamTerminationReason::Cancelled
            } else {
                reason
            }
        };
        self.sweeper_notify.notify_one();
        drain.dispose_suppressing();
        winning_reason
    }

    fn cancel_lease(&self, lease: &HttpSourceLease) {
        self.finish_lease(
            lease.stream_id,
            lease.generation,
            lease.token,
            lease.mode,
            &lease.termination,
            HttpStreamTerminationReason::Cancelled,
        );
    }

    pub(crate) fn cancel_source(&self, stream_id: u64) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            Self::remove_locked(
                &mut state,
                stream_id,
                HttpStreamTerminationReason::Cancelled,
                &mut drain,
            );
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
    }

    /// The skew budget bound to stream `stream_id`, if one was.
    pub(crate) fn tee_budget_of(&self, stream_id: u64) -> Option<Arc<TeeSkewBudget>> {
        let state = self.state.lock().unwrap();
        state.sources.get(&stream_id)?.tee_budget.clone()
    }

    /// Bind `budget` to stream `stream_id`: always when `overwrite`, and
    /// otherwise only while the stream has none.
    pub(crate) fn bind_tee_budget(
        &self,
        stream_id: u64,
        budget: Arc<TeeSkewBudget>,
        overwrite: bool,
    ) {
        let mut state = self.state.lock().unwrap();
        if let Some(entry) = state.sources.get_mut(&stream_id) {
            if overwrite || entry.tee_budget.is_none() {
                entry.tee_budget = Some(budget);
            }
        }
    }

    /// Record a freshly registered tee branch's stream id in its state, so
    /// the state's Drop can unregister it from the owner budget. Called by
    /// tee setup while the id is still unpublished; false when the entry is
    /// unexpectedly gone, in which case setup cancels the tee.
    fn assign_tee_branch_id(&self, stream_id: u64) -> bool {
        let mut state = self.state.lock().unwrap();
        if let Some(entry) = state.sources.get_mut(&stream_id) {
            if let HttpStreamSourceSlot::Available(HttpStreamSource::TeeBranch(branch)) =
                &mut entry.source
            {
                branch.stream_id = stream_id;
                return true;
            }
        }
        false
    }

    /// Fail a lagging tee branch: poison it so its next read fails with
    /// `message`, while the sibling keeps flowing. The replaced state drops
    /// here and returns its outstanding bytes to the owner budget; queued
    /// chunks drop with it. A checked-out branch (a pull is in flight) is
    /// removed instead: the in-flight pull ends terminally, its state drops
    /// on settle, and later checkouts fail closed. Either way the branch
    /// stops buffering, which is what bounds the tee's memory.
    pub(crate) fn fail_tee_branch(&self, stream_id: u64, message: String) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            let Some(entry) = state.sources.get_mut(&stream_id) else {
                return;
            };
            match &mut entry.source {
                HttpStreamSourceSlot::Available(HttpStreamSource::TeeBranch(_)) => {
                    // The branch's queue can hold the whole budget, and its
                    // drop takes the budget lock: free it after this lock is
                    // released, like the leased branch below, not while every
                    // other stream operation waits.
                    let poisoned = HttpStreamSourceSlot::Available(HttpStreamSource::Stream(
                        poisoned_tee_branch(message),
                    ));
                    if let HttpStreamSourceSlot::Available(old) =
                        std::mem::replace(&mut entry.source, poisoned)
                    {
                        drain.detached_sources.push((stream_id, old));
                    }
                }
                HttpStreamSourceSlot::Available(_) => return,
                HttpStreamSourceSlot::Leased { .. } => {
                    Self::remove_locked(
                        &mut state,
                        stream_id,
                        HttpStreamTerminationReason::Skewed,
                        &mut drain,
                    );
                }
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
    }

    /// The live tee branch a send past the request's skew cap fails: `bytes`
    /// is the item the send could not fit.
    ///
    /// The byte counters and drain flags live in the request's
    /// [`TeeSkewBudget`] and the pull state lives in this registry, so they
    /// are read one after the other into a snapshot: the budget's lock is
    /// never held across this registry's, which is only held for the
    /// classification.
    fn pick_tee_victim(&self, budget: &TeeSkewBudget, bytes: u64, stalled: bool) -> Option<u64> {
        let (branches, excess) = budget.snapshot(bytes);
        let state = self.state.lock().unwrap();
        let candidates = branches
            .into_iter()
            .map(|(stream_id, buffered, drained, starving)| {
                let leased = state.sources.get(&stream_id).is_some_and(|entry| {
                    matches!(entry.source, HttpStreamSourceSlot::Leased { .. })
                });
                TeeVictimCandidate {
                    stream_id,
                    buffered,
                    undrained: copy_is_undrained(drained, leased),
                    starving,
                }
            })
            .collect();
        choose_tee_victim(candidates, excess, stalled)
    }

    pub(crate) fn begin_activity(
        self: &Arc<Self>,
        stream_id: u64,
        kind: HttpStreamActivityKind,
    ) -> Result<HttpStreamActivity, HttpStreamActivityError> {
        let mut drain = HttpStreamDrain::default();
        let mut acquired = None;
        let mut error = None;
        {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                error = Some(HttpStreamActivityError::Closed);
            } else {
                let now_ms = self
                    .registration_clock(&mut state, &mut drain)
                    .map(|(_, now_ms)| now_ms);
                if let Some(now_ms) = now_ms {
                    if state
                        .sources
                        .get(&stream_id)
                        .is_some_and(|entry| entry.is_due(now_ms))
                    {
                        Self::remove_locked(
                            &mut state,
                            stream_id,
                            HttpStreamTerminationReason::Expired,
                            &mut drain,
                        );
                        error = Some(HttpStreamActivityError::Gone);
                    } else {
                        let endpoints = state
                            .response_writers
                            .get(&stream_id)
                            .map(|writer| (writer.writer.clone(), writer.finished.clone()));
                        if let (Some(entry), Some((writer, finished))) =
                            (state.sources.get_mut(&stream_id), endpoints)
                        {
                            if entry.closing {
                                error = Some(HttpStreamActivityError::Closing);
                            } else {
                                match kind {
                                    HttpStreamActivityKind::Write => {
                                        entry.active_writes = entry.active_writes.saturating_add(1)
                                    }
                                    HttpStreamActivityKind::Close => {
                                        entry.active_closes = entry.active_closes.saturating_add(1);
                                        entry.closing = true;
                                    }
                                }
                                acquired = Some((writer, finished, entry.generation));
                            }
                        }
                    }
                } else if state.closed {
                    error = Some(HttpStreamActivityError::Closed);
                }
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
        let Some((writer, finished, generation)) = acquired else {
            return Err(error.unwrap_or(HttpStreamActivityError::Gone));
        };
        Ok(HttpStreamActivity {
            writer,
            finished,
            lease: HttpStreamActivityLease {
                service: self.clone(),
                stream_id,
                generation,
                kind,
                active: true,
            },
        })
    }

    fn finish_activity(
        &self,
        stream_id: u64,
        generation: u64,
        kind: HttpStreamActivityKind,
        remove_writer: bool,
    ) {
        let mut removed_writer = None;
        {
            let mut state = self.state.lock().unwrap();
            let now_ms = self.owner.get().and_then(|owner| owner.mono_ms().ok());
            if let Some(entry) = state
                .sources
                .get_mut(&stream_id)
                .filter(|entry| entry.generation == generation)
            {
                match kind {
                    HttpStreamActivityKind::Write => {
                        entry.active_writes = entry.active_writes.saturating_sub(1)
                    }
                    HttpStreamActivityKind::Close => {
                        entry.active_closes = entry.active_closes.saturating_sub(1);
                        entry.closing = false;
                    }
                }
                if let Some(now_ms) = now_ms {
                    entry.deadline_ms = now_ms.saturating_add(HTTP_STREAM_IDLE_TIMEOUT_MS);
                }
                if remove_writer {
                    removed_writer = state.response_writers.remove(&stream_id);
                }
            }
        }
        self.sweeper_notify.notify_one();
        drop(removed_writer);
    }

    fn abandon_activity(&self, stream_id: u64, generation: u64, kind: HttpStreamActivityKind) {
        {
            let mut state = self.state.lock().unwrap();
            if let Some(entry) = state
                .sources
                .get_mut(&stream_id)
                .filter(|entry| entry.generation == generation)
            {
                match kind {
                    HttpStreamActivityKind::Write => {
                        entry.active_writes = entry.active_writes.saturating_sub(1)
                    }
                    HttpStreamActivityKind::Close => {
                        entry.active_closes = entry.active_closes.saturating_sub(1);
                        entry.closing = false;
                    }
                }
            }
        }
        // Drop does not read the clock or manufacture activity. It only makes
        // the previous successful-activity deadline eligible again.
        self.sweeper_notify.notify_one();
    }

    fn cancel_activity_pair(&self, stream_id: u64, generation: u64, kind: HttpStreamActivityKind) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            let matches = state
                .sources
                .get(&stream_id)
                .is_some_and(|entry| entry.generation == generation);
            if matches {
                if let Some(entry) = state.sources.get_mut(&stream_id) {
                    match kind {
                        HttpStreamActivityKind::Write => {
                            entry.active_writes = entry.active_writes.saturating_sub(1)
                        }
                        HttpStreamActivityKind::Close => {
                            entry.active_closes = entry.active_closes.saturating_sub(1)
                        }
                    }
                }
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Cancelled,
                    &mut drain,
                );
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
    }

    pub(crate) fn writer_close_watch(&self, stream_id: u64) -> Option<ResponseStreamCloseWatch> {
        let state = self.state.lock().unwrap();
        if state.closed {
            return None;
        }
        state
            .response_writers
            .get(&stream_id)
            .map(|stream| (stream.writer.clone(), stream.finished.subscribe()))
    }

    fn sweep_step(&self, owner: &asyncrt::DomainToken) -> (HttpSweepWait, HttpStreamDrain) {
        let mut drain = HttpStreamDrain::default();
        let wait = {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                state.sweeper_running = false;
                HttpSweepWait::Exit
            } else if let Ok(now_ms) = owner.mono_ms() {
                let mut due = state
                    .sources
                    .iter()
                    .filter_map(|(id, entry)| entry.is_due(now_ms).then_some(*id))
                    .collect::<Vec<_>>();
                due.sort_unstable();
                for id in due {
                    Self::remove_locked(
                        &mut state,
                        id,
                        HttpStreamTerminationReason::Expired,
                        &mut drain,
                    );
                }
                if state.sources.is_empty() {
                    state.sweeper_running = false;
                    HttpSweepWait::Exit
                } else if let Some(deadline_ms) = state
                    .sources
                    .values()
                    .filter(|entry| entry.is_expiry_eligible())
                    .map(|entry| entry.deadline_ms)
                    .min()
                {
                    HttpSweepWait::Deadline(deadline_ms)
                } else {
                    HttpSweepWait::Notification
                }
            } else {
                Self::close_locked(&mut state, &mut drain);
                HttpSweepWait::Exit
            }
        };
        (wait, drain)
    }
}

impl Drop for HttpStreamService {
    fn drop(&mut self) {
        // The final runtime anchor can disappear before an explicit Domain
        // close. Exclusive access still makes a poisoned registry safe to
        // drain, so commit every termination before arbitrary cleanup runs.
        let state = match self.state.get_mut() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut drain = HttpStreamDrain::default();
        Self::close_locked(state, &mut drain);
        drain.dispose_suppressing();
    }
}

async fn http_stream_sweeper(
    service: Weak<HttpStreamService>,
    notify: Arc<tokio::sync::Notify>,
    owner: asyncrt::DomainToken,
    owner_guard: &mut HttpSweeperOwnerGuard,
) {
    loop {
        // Create the notification future before the registry snapshot. A
        // registration between the snapshot and the await leaves a permit, so
        // the sole sweeper cannot sleep through an earlier deadline.
        let notified = notify.notified();
        let Some(service) = service.upgrade() else {
            return;
        };
        let (wait, drain) = service.sweep_step(&owner);
        drop(service);
        // An abandoned source can own a panicking destructor. The leak
        // backstop must still service later entries after that failure.
        drain.dispose_suppressing();
        match wait {
            HttpSweepWait::Exit => {
                owner_guard.disarm();
                return;
            }
            HttpSweepWait::Notification => notified.await,
            HttpSweepWait::Deadline(deadline_ms) => {
                let Ok(sleep) = owner.sleep_until(deadline_ms) else {
                    return;
                };
                crate::asyncrt::select_biased! {
                    "a registry notification wins a deadline tie so the next sweep uses the refreshed deadline";
                    _ = notified => {}
                    _ = sleep => {}
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum HttpStreamActivityKind {
    Write,
    Close,
}

#[derive(Clone, Copy)]
pub(crate) enum HttpStreamActivityError {
    Closed,
    Gone,
    Closing,
}

impl HttpStreamActivityError {
    pub(crate) fn write_message(self) -> &'static str {
        match self {
            Self::Closed => HTTP_STREAM_REGISTRATION_CLOSED,
            Self::Gone | Self::Closing => RESPONSE_STREAM_CONSUMER_CANCELED,
        }
    }
}

struct HttpStreamActivityLease {
    service: Arc<HttpStreamService>,
    stream_id: u64,
    generation: u64,
    kind: HttpStreamActivityKind,
    active: bool,
}

pub(crate) struct HttpStreamActivity {
    writer: tokio::sync::mpsc::Sender<Result<Vec<u8>, String>>,
    finished: tokio::sync::watch::Sender<bool>,
    lease: HttpStreamActivityLease,
}

impl HttpStreamActivityLease {
    fn succeed(mut self, remove_writer: bool) {
        self.active = false;
        self.service
            .finish_activity(self.stream_id, self.generation, self.kind, remove_writer);
    }

    fn cancel_pair(mut self) {
        self.active = false;
        self.service
            .cancel_activity_pair(self.stream_id, self.generation, self.kind);
    }
}

impl Drop for HttpStreamActivityLease {
    fn drop(&mut self) {
        if self.active {
            self.service
                .abandon_activity(self.stream_id, self.generation, self.kind);
        }
    }
}

pub(crate) struct HttpSourceLease {
    service: Arc<HttpStreamService>,
    stream_id: u64,
    generation: u64,
    token: u64,
    mode: HttpSourceLeaseMode,
    pub(crate) termination: Arc<HttpStreamTermination>,
    pub(crate) settled: bool,
}

struct HttpPull {
    // Struct fields drop in declaration order. Registry removal therefore
    // commits before an arbitrary checked-out source destructor can re-enter
    // the service or panic when a pending read future is abandoned.
    lease: HttpSourceLease,
    source: HttpStreamSource,
}

impl Drop for HttpSourceLease {
    fn drop(&mut self) {
        // A settled path already took its waiter while it still owned the
        // registry slot. Taking again here could clear a successor's waiter.
        if self.settled {
            return;
        }
        let waiter = self.termination.take_waiter();
        self.service.cancel_lease(self);
        dispose_http_waiter_suppressing(waiter);
    }
}

struct HttpTransferLease {
    inner: Option<HttpSourceLease>,
}

impl HttpTransferLease {
    fn new(lease: HttpSourceLease) -> Self {
        debug_assert_eq!(lease.mode, HttpSourceLeaseMode::Transfer);
        Self { inner: Some(lease) }
    }

    fn termination(&self) -> &HttpStreamTermination {
        &self.inner.as_ref().unwrap().termination
    }

    fn stream_id(&self) -> u64 {
        self.inner.as_ref().unwrap().stream_id
    }

    fn successful_activity(&self) -> Result<(), HttpStreamTerminationReason> {
        let lease = self.inner.as_ref().unwrap();
        let result = lease.service.transferred_activity(
            lease.stream_id,
            lease.generation,
            lease.token,
            &lease.termination,
        );
        dispose_http_waiter_suppressing(lease.termination.take_waiter());
        result
    }

    fn finish(
        &mut self,
        requested_reason: HttpStreamTerminationReason,
    ) -> HttpStreamTerminationReason {
        let mut lease = self.inner.take().unwrap();
        lease.settled = true;
        let waiter = lease.termination.take_waiter();
        let winning_reason = lease.service.finish_lease(
            lease.stream_id,
            lease.generation,
            lease.token,
            lease.mode,
            &lease.termination,
            requested_reason,
        );
        dispose_http_waiter_suppressing(waiter);
        winning_reason
    }
}

pub(crate) struct HttpTransferredStream {
    // The lease drops first, so registry cancellation commits before an
    // arbitrary source destructor can re-enter the service or panic.
    lease: HttpTransferLease,
    inner: HttpChunkStream,
    finished: bool,
}

enum HttpTransferredEvent {
    Chunk(Vec<u8>),
    Error(String),
    End,
    Terminated(HttpStreamTerminationReason),
}

fn transferred_termination_poll(
    stream_id: u64,
    reason: HttpStreamTerminationReason,
) -> std::task::Poll<Option<Result<Vec<u8>, String>>> {
    match HttpStreamService::termination_result(stream_id, reason) {
        Ok(None) => std::task::Poll::Ready(None),
        Ok(Some(bytes)) => std::task::Poll::Ready(Some(Ok(bytes))),
        Err(error) => std::task::Poll::Ready(Some(Err(error))),
    }
}

impl HttpTransferredStream {
    fn termination_handle(&self) -> Arc<HttpStreamTermination> {
        self.lease.inner.as_ref().unwrap().termination.clone()
    }

    fn stream_id(&self) -> u64 {
        self.lease.stream_id()
    }

    /// Poll the transferred source without committing a natural terminal
    /// event. A direct consumer commits immediately in `poll_next`. The tee
    /// pump keeps the lease live until it publishes an error to each live
    /// branch, so cancellation can interrupt a backpressured terminal send.
    fn poll_event(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<HttpTransferredEvent> {
        debug_assert!(!self.finished);
        if let std::task::Poll::Ready(reason) = self.lease.termination().poll_reason(context) {
            return std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason));
        }
        match self.inner.as_mut().poll_next(context) {
            std::task::Poll::Ready(Some(Ok(bytes))) => match self.lease.successful_activity() {
                Ok(()) => std::task::Poll::Ready(HttpTransferredEvent::Chunk(bytes)),
                Err(reason) => std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason)),
            },
            std::task::Poll::Ready(Some(Err(error))) => {
                std::task::Poll::Ready(HttpTransferredEvent::Error(error))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(HttpTransferredEvent::End),
            std::task::Poll::Pending => match self.lease.termination().poll_reason(context) {
                std::task::Poll::Ready(reason) => {
                    std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason))
                }
                std::task::Poll::Pending => std::task::Poll::Pending,
            },
        }
    }

    fn finish(
        &mut self,
        requested_reason: HttpStreamTerminationReason,
    ) -> HttpStreamTerminationReason {
        let winning_reason = self.lease.finish(requested_reason);
        self.finished = true;
        winning_reason
    }

    fn finish_poll(
        &mut self,
        requested_reason: HttpStreamTerminationReason,
    ) -> std::task::Poll<Option<Result<Vec<u8>, String>>> {
        let stream_id = self.lease.stream_id();
        let winning_reason = self.finish(requested_reason);
        transferred_termination_poll(stream_id, winning_reason)
    }
}

impl futures_util::Stream for HttpTransferredStream {
    type Item = Result<Vec<u8>, String>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.finished {
            return std::task::Poll::Ready(None);
        }
        let this = self.as_mut().get_mut();
        match this.poll_event(context) {
            std::task::Poll::Ready(HttpTransferredEvent::Chunk(bytes)) => {
                std::task::Poll::Ready(Some(Ok(bytes)))
            }
            std::task::Poll::Ready(HttpTransferredEvent::Error(error)) => {
                let stream_id = this.lease.stream_id();
                let winning_reason = this.finish(HttpStreamTerminationReason::Finished);
                if winning_reason == HttpStreamTerminationReason::Finished {
                    std::task::Poll::Ready(Some(Err(error)))
                } else {
                    transferred_termination_poll(stream_id, winning_reason)
                }
            }
            std::task::Poll::Ready(HttpTransferredEvent::End) => {
                this.finish_poll(HttpStreamTerminationReason::Finished)
            }
            std::task::Poll::Ready(HttpTransferredEvent::Terminated(reason)) => {
                this.finish_poll(reason)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

pub(crate) struct HttpStreamClaim {
    pub(crate) service: Arc<HttpStreamService>,
    stream_id: u64,
    generation: u64,
    armed: bool,
}

impl HttpStreamClaim {
    fn take_source(mut self) -> Result<HttpChunkStream, String> {
        let source = self
            .service
            .checkout_transfer(self.stream_id, Some(self.generation));
        if source.is_ok() {
            self.armed = false;
        }
        source.map(|source| Box::pin(source) as HttpChunkStream)
    }
}

impl Drop for HttpStreamClaim {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            let service = self.service.clone();
            let stream_id = self.stream_id;
            let generation = self.generation;
            run_http_cleanup_from_drop(move || {
                service.release_claim(stream_id, generation);
            });
        }
    }
}

pub(crate) fn http_stream_service() -> Arc<HttpStreamService> {
    asyncrt::runtime_services().http_streams()
}

fn register_http_stream(source: HttpStreamSource) -> Option<u64> {
    http_stream_service().register_source(source)
}

pub(crate) fn claim_http_stream(stream_id: u64) -> Option<HttpStreamClaim> {
    http_stream_service().claim(stream_id)
}

/// Encode a host response for the JS side. A text body crosses as a
/// JS string (cheap, lossless), binary as a byte array, and a streaming body
/// by id — serializing a Vec<u8> as a JSON number array is the dominant cost
/// for real DO responses. `ws_target` is carried by the paths that can answer
/// with a WebSocket upgrade: a Durable Object call and a service-binding call.
pub(crate) fn encode_http_response(
    mut response: HttpResponse,
    ws_target: bool,
    stream_service: &Arc<HttpStreamService>,
) -> Result<String, String> {
    let mut obj = serde_json::json!({
        "status": response.status,
        "headers": response.headers,
    });
    if ws_target {
        let target = match response.websocket.as_ref() {
            Some(HttpResponseWebSocket::Cell(target)) => Some(target),
            _ => None,
        };
        obj["wsTarget"] = serde_json::json!(target);
    }
    if let Some(stream) = response.stream.take() {
        let Some(stream_id) = stream_service.register_source(HttpStreamSource::Stream(stream))
        else {
            return Err(HTTP_STREAM_REGISTRATION_CLOSED.into());
        };
        obj["streamId"] = serde_json::json!(stream_id);
    } else {
        match std::str::from_utf8(&response.body) {
            Ok(text) => obj["body"] = serde_json::Value::String(text.into()),
            Err(_) => obj["bodyBytes"] = serde_json::json!(response.body),
        }
    }
    Ok(obj.to_string())
}

/// Reclaims a streamed request body if a host dispatch fails before the
/// target installs a request context. A successful dispatch disarms this
/// fallback because the target context then owns the unread tail.
pub struct RequestBodyGuard(pub(crate) Option<HttpStreamClaim>);

impl RequestBodyGuard {
    pub fn of(body: &RequestBody) -> Self {
        Self(body.stream_id().and_then(claim_http_stream))
    }

    pub(crate) fn transferred(claim: HttpStreamClaim) -> Self {
        Self(Some(claim))
    }

    pub fn disarm(&mut self) {
        drop(self.0.take());
    }

    pub(crate) fn take_stream(&mut self, stream_id: u64) -> Result<HttpChunkStream, String> {
        let Some(claim) = self.0.take() else {
            return Err(format!("body stream {stream_id} is not registered"));
        };
        if claim.stream_id != stream_id {
            let claimed = claim.stream_id;
            self.0 = Some(claim);
            return Err(format!(
                "body stream {stream_id} does not match ownership claim {claimed}"
            ));
        }
        claim.take_source()
    }
}

impl Drop for RequestBodyGuard {
    fn drop(&mut self) {
        let claim = self.0.take();
        run_http_cleanup_from_drop(|| drop(claim));
    }
}

/// Take exclusive ownership of a registered request source.
///
/// The returned stream removes the registry hop, so its eventual consumer
/// supplies the backpressure and dropping that consumer cancels the source.
pub fn take_body_stream(stream_id: u64) -> Result<HttpChunkStream, String> {
    http_stream_service()
        .checkout_transfer(stream_id, None)
        .map(|source| Box::pin(source) as HttpChunkStream)
}

pub(crate) async fn next_http_stream_chunk(
    source: &mut HttpStreamSource,
) -> Result<Option<Vec<u8>>, String> {
    match source {
        HttpStreamSource::Response(response) => response
            .chunk()
            .await
            .map(|chunk| chunk.map(|bytes| bytes.to_vec()))
            .map_err(|error| format!("response stream: {error}")),
        HttpStreamSource::Receiver(receiver) => match receiver.recv().await {
            Some(Ok(bytes)) => Ok(Some(bytes)),
            Some(Err(error)) => Err(error),
            None => Ok(None),
        },
        HttpStreamSource::TeeBranch(state) => match state.recv().await {
            Some(Ok(bytes)) => Ok(Some(bytes)),
            Some(Err(error)) => Err(error),
            None => Ok(None),
        },
        HttpStreamSource::Stream(stream) => stream.next().await.transpose(),
    }
}

pub(crate) fn settle_http_stream_read(
    mut lease: HttpSourceLease,
    source: HttpStreamSource,
    next: Option<Result<Option<Vec<u8>>, String>>,
) -> Result<Option<Vec<u8>>, String> {
    lease.settled = true;
    let service = lease.service.clone();
    let result = next.unwrap_or_else(|| {
        HttpStreamService::termination_result(lease.stream_id, lease.termination.reason())
    });
    service.complete_pull(&lease, source, result)
}

/// Build the future used by the JavaScript read op.
///
/// Checkout stays synchronous because the op reserves the source before it
/// enqueues asynchronous work.
pub(crate) fn http_stream_read(
    service: Arc<HttpStreamService>,
    stream_id: u64,
) -> impl std::future::Future<Output = Result<Option<Vec<u8>>, String>> + Send + 'static {
    let checkout = service.checkout_source(stream_id);
    async move {
        let (lease, source) = checkout?;
        let mut pull = HttpPull { lease, source };
        let termination = pull.lease.termination.clone();
        let next = crate::asyncrt::select! {
            result = next_http_stream_chunk(&mut pull.source) => Some(result),
            _ = futures_util::future::poll_fn(|context| termination.poll_reason(context)) => None,
        };
        let HttpPull { lease, source } = pull;
        settle_http_stream_read(lease, source, next)
    }
}

pub(crate) async fn response_stream_write(
    service: Arc<HttpStreamService>,
    stream_id: u64,
    bytes: Option<Vec<u8>>,
) -> Result<(), String> {
    let Some(bytes) = bytes else {
        return Err("response stream chunks must be ArrayBuffer views".into());
    };
    // Acquire on the first poll. Merely constructing and dropping this
    // future cannot read the Domain clock or create transient activity.
    let activity = service
        .begin_activity(stream_id, HttpStreamActivityKind::Write)
        .map_err(|error| error.write_message().to_string())?;
    if activity.writer.send(Ok(bytes)).await.is_err() {
        activity.lease.cancel_pair();
        return Err(RESPONSE_STREAM_CONSUMER_CANCELED.into());
    }
    activity.lease.succeed(false);
    Ok(())
}

pub(crate) async fn response_stream_close(
    service: Arc<HttpStreamService>,
    stream_id: u64,
    error: String,
) -> Result<(), String> {
    // Missing and expired writers preserve the producer harness's
    // idempotent close contract. A live close reservation is different: a
    // second terminal operation must not race the first one.
    let activity = match service.begin_activity(stream_id, HttpStreamActivityKind::Close) {
        Ok(activity) => activity,
        Err(HttpStreamActivityError::Closed) => return Err(HTTP_STREAM_REGISTRATION_CLOSED.into()),
        Err(HttpStreamActivityError::Gone) => return Ok(()),
        Err(HttpStreamActivityError::Closing) => {
            return Err(RESPONSE_STREAM_CLOSE_IN_PROGRESS.into())
        }
    };
    if error.is_empty() {
        let _ = activity.finished.send(true);
    } else {
        if activity.writer.send(Err(error)).await.is_err() {
            activity.lease.cancel_pair();
            return Ok(());
        }
        // A cancelled backpressured close must leave the producer watch
        // open. Publish completion only after the terminal item is queued.
        let _ = activity.finished.send(true);
    }
    activity.lease.succeed(true);
    Ok(())
}

/// Move a host response source into a directly-polled stream. No pump task is
/// needed: the eventual HTTP or JS consumer supplies the backpressure.
fn http_chunk_stream(source: HttpStreamSource) -> HttpChunkStream {
    match source {
        HttpStreamSource::Response(response) => Box::pin(response.bytes_stream().map(|chunk| {
            chunk
                .map(|bytes| bytes.to_vec())
                .map_err(|error| format!("response stream: {error}"))
        })),
        HttpStreamSource::Receiver(receiver) => {
            Box::pin(tokio_stream::wrappers::ReceiverStream::new(receiver))
        }
        HttpStreamSource::TeeBranch(state) => Box::pin(TeeBranchStream { state }),
        HttpStreamSource::Stream(stream) => stream,
    }
}

/// Host-native tee for a request body stream. Both branches are represented
/// by stream IDs, so one can cross a subrequest seam while JS reads the other.
///
/// The branches are unbounded: they are independent by contract — a consumer
/// may drain one fully before touching the other — so a bounded fan-out
/// deadlocks once the lagging branch's buffer fills while the drained branch
/// starves for the pump's next item. Skewed data still cannot grow without
/// bound: every branch created under one request draws on the same `budget`
/// (see [`TeeSkewBudget`]), and the send that would push the request's total
/// past [`HTTP_TEE_MAX_SKEW_BYTES`] fails its branch while the others keep
/// flowing to completion.
pub(crate) type HttpTeePump = Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HttpTeeSendOutcome {
    Sent,
    BranchClosed,
    SourceTerminated,
}

/// One pump-side handle to a tee branch: the sender, the registry id, the
/// branch's own outstanding counter, and the request-shared skew budget both
/// are charged against.
struct HttpTeeBranch {
    sender: tokio::sync::mpsc::UnboundedSender<Result<Vec<u8>, String>>,
    stream_id: u64,
    counters: Arc<TeeBranchCounters>,
    budget: Arc<TeeSkewBudget>,
}

/// Whether a copy counts as undrained, so the budget may fail it for a
/// sibling's skew. Nobody has taken a byte from it (`drained`), and no pull is
/// in flight on it (`leased`). The two are separate because a consumer's
/// registry slot says "pull in flight" only for the length of one pull: a
/// subrequest body takes a chunk per pull and is idle in between, while an
/// inner tee's source holds a transfer lease for its whole life -- even while
/// its pump has been descheduled and taken nothing.
fn copy_is_undrained(drained: bool, leased: bool) -> bool {
    !drained && !leased
}

/// One candidate for the request's next skew victim: what one branch holds
/// and whether anybody has drained it.
struct TeeVictimCandidate {
    stream_id: u64,
    /// Bytes this branch holds sent-but-unreceived.
    buffered: u64,
    /// Whether its consumer has taken no byte at all yet, so failing it fails
    /// a read nobody made rather than one that is making progress.
    undrained: bool,
    /// Whether a consumer is blocked on its empty queue right now.
    starving: bool,
}

/// The branch a send past the request's skew cap fails, if any, given the
/// bytes the request has to give back (`excess`) to fit under the cap again.
/// `None` means the pump waits for room instead.
///
/// Going past the cap is not itself a reason to fail anything: two branches
/// read at their own pace hold bytes for a while, and the pump waits until a
/// receive makes room. A branch is failed only when a consumer is starved,
/// blocked on an empty queue the pump cannot fill because the bytes it would
/// add have no room, so waiting longer would wait for a branch nobody reads.
///
/// A copy nobody has drained is failed first, at once: the one holding the
/// most among those that free enough on their own. Its next read rejects with
/// [`HTTP_TEE_SKEW_MESSAGE`] exactly as promised, and every copy a consumer is
/// draining keeps flowing. That is what a tee of a tee needs: the inner tee's
/// source and a copy it feeds hold overlapping bytes, so buffered bytes alone
/// would pick the source, and failing a copy a consumer is still taking bytes
/// from truncates the whole chain. A copy that has been drained, and may be
/// read again in a moment, fails only once the pump has waited `stalled` long
/// with no receive anywhere, because dropping its bytes is still better than
/// holding the starved reader off forever.
///
/// The stream id breaks a remaining tie, so the choice never depends on map
/// iteration order.
fn choose_tee_victim(
    candidates: Vec<TeeVictimCandidate>,
    excess: u64,
    stalled: bool,
) -> Option<u64> {
    if !candidates.iter().any(|candidate| candidate.starving) {
        return None;
    }
    let undrained = candidates
        .iter()
        .filter(|candidate| candidate.undrained && candidate.buffered >= excess)
        .max_by_key(|candidate| (candidate.buffered, u64::MAX - candidate.stream_id))
        .map(|candidate| candidate.stream_id);
    if undrained.is_some() || !stalled {
        return undrained;
    }
    candidates
        .into_iter()
        .filter(|candidate| !candidate.starving && candidate.buffered > 0)
        .max_by_key(|candidate| {
            (
                candidate.buffered,
                candidate.undrained,
                u64::MAX - candidate.stream_id,
            )
        })
        .map(|candidate| candidate.stream_id)
}

/// How long the pump waits for a receive anywhere before it fails a copy that
/// was drained once and has gone quiet while another consumer is starved.
const HTTP_TEE_STALL: std::time::Duration = std::time::Duration::from_secs(2);

async fn send_http_tee_item(
    service: &Arc<HttpStreamService>,
    branch: &HttpTeeBranch,
    item: Result<Vec<u8>, String>,
    termination: &HttpStreamTermination,
) -> HttpTeeSendOutcome {
    // An unbounded send never waits for the other branch, so a lagging
    // branch cannot stall the pump. Recheck the committed source reason
    // before the value becomes visible, as the bounded reserve did.
    if termination.reason() != HttpStreamTerminationReason::Live {
        return HttpTeeSendOutcome::SourceTerminated;
    }
    let bytes = tee_item_cost(&item);
    // The item moves into the send below, which always diverges, so the loop
    // can only retake it when a kill path left it untouched.
    let mut item = Some(item);
    // Reserve against the owner total: the check, the adds and the send are
    // one critical section, so two pumps sharing one owner cannot both slip
    // past the cap, and no revocation can interleave the add with a failing
    // send's take-back (revocations take the same lock). A concurrent receive
    // only lowers the total, which keeps the check conservative. The lock is
    // released before any kill and is never held across an await or another
    // lock.
    //
    // Past the cap the pump waits for room, and fails a branch of the owner
    // (which may be this one) only when a consumer is starved: see
    // `choose_tee_victim`. A kill returns the victim's bytes to the total under
    // the budget lock, so the re-check never waits for an in-flight pull of the
    // victim to settle, and a branch that is gone is no longer a candidate.
    // The cap is rechecked after the pick, since a receive may have made room
    // meanwhile. Each iteration sends, gives up on this branch, removes a
    // branch from the budget, or waits.
    let mut stalled = false;
    loop {
        enum Outcome {
            Sent,
            Closed,
            Over,
        }
        // One critical section per attempt: the check, the adds and the send
        // are atomic, so a revocation can never interleave the add with a
        // failing send's take-back. The registry's own kill happens after the
        // lock is released.
        let outcome = {
            let mut inner = branch.budget.inner.lock().unwrap();
            if branch.counters.revoked.load(Ordering::Acquire) {
                // Failed or dropped already: nothing may be charged to it.
                Outcome::Closed
            } else if inner.used.saturating_add(bytes) > HTTP_TEE_MAX_SKEW_BYTES {
                Outcome::Over
            } else {
                inner.used += bytes;
                branch.counters.buffered.fetch_add(bytes, Ordering::AcqRel);
                match branch
                    .sender
                    .send(item.take().expect("a tee item sends at most once"))
                {
                    Ok(()) => Outcome::Sent,
                    Err(_) => {
                        // Never queued, so no receive or revoke will account
                        // for it; take both adds back while still under the
                        // lock, where no Drop can interleave.
                        inner.used = inner.used.saturating_sub(bytes);
                        branch.counters.buffered.fetch_sub(bytes, Ordering::AcqRel);
                        Outcome::Closed
                    }
                }
            }
        };
        match outcome {
            Outcome::Sent => return HttpTeeSendOutcome::Sent,
            Outcome::Closed => return HttpTeeSendOutcome::BranchClosed,
            Outcome::Over => {
                // Registered before the check, so a receive between the check
                // and the wait is not missed.
                let room = branch.budget.room.notified();
                tokio::pin!(room);
                room.as_mut().enable();
                let victim = service.pick_tee_victim(&branch.budget, bytes, stalled);
                // The pick was made outside the critical section: only act
                // while the request is still over the cap.
                let act = {
                    let mut inner = branch.budget.inner.lock().unwrap();
                    if inner.used.saturating_add(bytes) <= HTTP_TEE_MAX_SKEW_BYTES {
                        continue;
                    }
                    if let Some(victim) = victim {
                        inner.revoke(victim);
                    }
                    victim
                };
                match act {
                    Some(victim) => {
                        service.fail_tee_branch(victim, HTTP_TEE_SKEW_MESSAGE.to_string());
                        if victim == branch.stream_id {
                            return HttpTeeSendOutcome::BranchClosed;
                        }
                        stalled = false;
                    }
                    None => {
                        // Wait for a receive, a revocation or a consumer
                        // starting to wait; with none for a while, look again
                        // with the stall that lets a quiet copy fail.
                        stalled = crate::asyncrt::select! {
                            _ = &mut room => false,
                            _ = crate::asyncrt::sleep(HTTP_TEE_STALL) => true,
                            _ = futures_util::future::poll_fn(|context| termination.poll_reason(context)) => false,
                        };
                        if termination.reason() != HttpStreamTerminationReason::Live {
                            return HttpTeeSendOutcome::SourceTerminated;
                        }
                    }
                }
            }
        }
    }
}

/// Send one item to both branches. `None` when the source ended while the pump
/// waited for room: its live branches then end with the termination's error,
/// not with a clean end after a short body.
async fn fan_out_http_tee_item(
    service: &Arc<HttpStreamService>,
    first: &HttpTeeBranch,
    second: &HttpTeeBranch,
    source_id: u64,
    item: Result<Vec<u8>, String>,
    termination: &HttpStreamTermination,
) -> Option<(bool, bool)> {
    let sent_first = send_http_tee_item(service, first, item.clone(), termination).await;
    if sent_first == HttpTeeSendOutcome::SourceTerminated {
        end_tee_branches(first, second, source_id, termination);
        return None;
    }
    let sent_second = send_http_tee_item(service, second, item, termination).await;
    if sent_second == HttpTeeSendOutcome::SourceTerminated {
        end_tee_branches(first, second, source_id, termination);
        return None;
    }
    let (first, second) = (sent_first, sent_second);
    Some((
        first == HttpTeeSendOutcome::Sent,
        second == HttpTeeSendOutcome::Sent,
    ))
}

async fn both_http_tee_receivers_closed(first: &HttpTeeBranch, second: &HttpTeeBranch) {
    first.sender.closed().await;
    second.sender.closed().await;
}

/// Queue `error` after what a live branch already holds, charged like any
/// item so the receive that takes it gives back what was added. It is one
/// terminal item per branch, so it may pass the cap; a revoked branch is
/// already failed and gets nothing.
fn send_tee_terminal_error(branch: &HttpTeeBranch, error: &str) {
    let item: Result<Vec<u8>, String> = Err(error.to_string());
    let cost = tee_item_cost(&item);
    let mut inner = branch.budget.inner.lock().unwrap();
    if branch.counters.revoked.load(Ordering::Acquire) {
        return;
    }
    inner.used += cost;
    branch.counters.buffered.fetch_add(cost, Ordering::AcqRel);
    if branch.sender.send(item).is_err() {
        inner.used = inner.used.saturating_sub(cost);
        branch.counters.buffered.fetch_sub(cost, Ordering::AcqRel);
    }
}

/// A source that ends without a natural end must not look finished to the
/// branches: each live one fails with the termination's error after the bytes
/// it already holds, so no consumer mistakes dropped bytes for the end of the
/// body. `Finished` and `Cancelled` are a clean end (the source was closed
/// deliberately), so they stay one.
fn end_tee_branches_for(
    first: &HttpTeeBranch,
    second: &HttpTeeBranch,
    source_id: u64,
    reason: HttpStreamTerminationReason,
) {
    if let Err(error) = HttpStreamService::termination_result(source_id, reason) {
        for branch in [first, second] {
            send_tee_terminal_error(branch, &error);
        }
    }
}

/// [`end_tee_branches_for`] with the reason the source's termination holds.
fn end_tee_branches(
    first: &HttpTeeBranch,
    second: &HttpTeeBranch,
    source_id: u64,
    termination: &HttpStreamTermination,
) {
    end_tee_branches_for(first, second, source_id, termination.reason());
}

/// A one-shot error stream that replaces a skew-killed tee branch, so the
/// lagging branch's next read fails instead of yielding dropped data.
fn poisoned_tee_branch(message: String) -> HttpChunkStream {
    Box::pin(futures_util::stream::once(async move { Err(message) }))
}

pub(crate) fn prepare_http_stream_tee(
    service: &Arc<HttpStreamService>,
    budget: Arc<TeeSkewBudget>,
    mut source: HttpTransferredStream,
) -> Result<((u64, u64), HttpTeePump), &'static str> {
    let (tx1, rx1) = tokio::sync::mpsc::unbounded_channel();
    let (tx2, rx2) = tokio::sync::mpsc::unbounded_channel();
    let counters1 = Arc::new(TeeBranchCounters::default());
    let counters2 = Arc::new(TeeBranchCounters::default());
    let Some(id1) = service.register_source(HttpStreamSource::TeeBranch(TeeBranchState {
        receiver: rx1,
        stream_id: u64::MAX,
        counters: Arc::clone(&counters1),
        budget: Arc::clone(&budget),
    })) else {
        return Err(HTTP_STREAM_REGISTRATION_CLOSED);
    };
    let Some(id2) = service.register_source(HttpStreamSource::TeeBranch(TeeBranchState {
        receiver: rx2,
        stream_id: u64::MAX,
        counters: Arc::clone(&counters2),
        budget: Arc::clone(&budget),
    })) else {
        service.cancel_source(id1);
        return Err(HTTP_STREAM_REGISTRATION_CLOSED);
    };
    // The registry owns the states now; record their ids (from registration)
    // so their Drops can unregister them, and publish both branches to the
    // owner budget. The ids are fresh and unpublished, so no concurrent actor
    // can have touched these entries; a failure here cancels the tee.
    {
        let mut inner = budget.inner.lock().unwrap();
        inner.branches.insert(id1, Arc::clone(&counters1));
        inner.branches.insert(id2, Arc::clone(&counters2));
    }
    // The branches belong to the budget they draw on, so a tee of a branch
    // draws on the same one.
    service.bind_tee_budget(id1, Arc::clone(&budget), true);
    service.bind_tee_budget(id2, Arc::clone(&budget), true);
    if !service.assign_tee_branch_id(id1) || !service.assign_tee_branch_id(id2) {
        service.cancel_source(id1);
        service.cancel_source(id2);
        let mut inner = budget.inner.lock().unwrap();
        inner.branches.remove(&id1);
        inner.branches.remove(&id2);
        return Err(HTTP_STREAM_REGISTRATION_CLOSED);
    }
    let first = HttpTeeBranch {
        sender: tx1,
        stream_id: id1,
        counters: counters1,
        budget: Arc::clone(&budget),
    };
    let second = HttpTeeBranch {
        sender: tx2,
        stream_id: id2,
        counters: counters2,
        budget,
    };
    let termination = source.termination_handle();
    let source_id = source.stream_id();
    let service = Arc::clone(service);
    let pump = Box::pin(async move {
        loop {
            // A permanently pending source does not wake when its consumers
            // disappear. Observe both receivers in the same poll, and prefer
            // their committed closure when the source is also ready.
            let event = asyncrt::select_biased! {
                "closed tee consumers win a tie so the pump cannot read another source item";
                _ = both_http_tee_receivers_closed(&first, &second) => None,
                event = futures_util::future::poll_fn(|context| source.poll_event(context)) => Some(event),
            };
            let Some(event) = event else {
                break;
            };
            match event {
                HttpTransferredEvent::Chunk(bytes) => {
                    let Some((first, second)) = fan_out_http_tee_item(
                        &service,
                        &first,
                        &second,
                        source_id,
                        Ok(bytes),
                        &termination,
                    )
                    .await
                    else {
                        break;
                    };
                    if !first && !second {
                        break;
                    }
                }
                HttpTransferredEvent::Error(error) => {
                    if fan_out_http_tee_item(
                        &service,
                        &first,
                        &second,
                        source_id,
                        Err(error),
                        &termination,
                    )
                    .await
                    .is_some()
                    {
                        source.finish(HttpStreamTerminationReason::Finished);
                    }
                    break;
                }
                HttpTransferredEvent::End => {
                    source.finish(HttpStreamTerminationReason::Finished);
                    break;
                }
                HttpTransferredEvent::Terminated(reason) => {
                    end_tee_branches_for(&first, &second, source_id, reason);
                    break;
                }
            }
        }
    });
    Ok(((id1, id2), pump))
}

/// Hand a request body to the isolate as a stream rather than as bytes.
/// The returned id names the stream for `__http_stream_read`, so the
/// Worker pulls each chunk off the socket as it asks for it and the host
/// never holds the whole body.
pub fn register_body_stream(stream: HttpChunkStream) -> Result<u64, String> {
    register_http_stream(HttpStreamSource::Stream(stream))
        .ok_or_else(|| HTTP_STREAM_REGISTRATION_CLOSED.to_string())
}

#[cfg(test)]
mod tee_budget_tests {
    use super::*;
    use futures_util::FutureExt as _;

    const MIB: usize = 1 << 20;

    /// A branch registered with `budget`, as `prepare_http_stream_tee` does,
    /// without a registry entry: the registry then reports it as not leased.
    fn branch(budget: &Arc<TeeSkewBudget>, id: u64) -> (HttpTeeBranch, TeeBranchState) {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let counters = Arc::new(TeeBranchCounters::default());
        budget
            .inner
            .lock()
            .unwrap()
            .branches
            .insert(id, Arc::clone(&counters));
        (
            HttpTeeBranch {
                sender,
                stream_id: id,
                counters: Arc::clone(&counters),
                budget: Arc::clone(budget),
            },
            TeeBranchState {
                receiver,
                stream_id: id,
                counters,
                budget: Arc::clone(budget),
            },
        )
    }

    fn send(
        branch: &HttpTeeBranch,
        item: Result<Vec<u8>, String>,
    ) -> impl std::future::Future<Output = HttpTeeSendOutcome> + '_ {
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        async move { send_http_tee_item(&service, branch, item, &termination).await }
    }

    fn used(budget: &TeeSkewBudget) -> u64 {
        budget.inner.lock().unwrap().used
    }

    fn candidate(stream_id: u64, buffered: u64, undrained: bool) -> TeeVictimCandidate {
        TeeVictimCandidate {
            stream_id,
            buffered,
            undrained,
            starving: false,
        }
    }

    fn starving(stream_id: u64) -> TeeVictimCandidate {
        TeeVictimCandidate {
            stream_id,
            buffered: 0,
            undrained: false,
            starving: true,
        }
    }

    /// An empty chunk is not free: a source that never stops sending them
    /// would fill a slow branch's queue, so each costs a floor and the pump
    /// stops at the cap, waiting for room, instead of queueing without end.
    #[tokio::test]
    async fn empty_chunks_are_charged_and_the_pump_waits_at_the_cap() {
        crate::asyncrt::install_test_host_runtime();
        let budget = Arc::new(TeeSkewBudget::new());
        let (slow, mut slow_state) = branch(&budget, 1);
        let limit = (HTTP_TEE_MAX_SKEW_BYTES / HTTP_TEE_ITEM_FLOOR_BYTES) as usize;
        for _ in 0..limit {
            assert_eq!(
                send(&slow, Ok(Vec::new())).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
        }
        let mut waiting = std::pin::pin!(send(&slow, Ok(Vec::new())));
        assert!(
            waiting.as_mut().now_or_never().is_none(),
            "an empty chunk past the cap was queued"
        );
        // Taking one item gives its room back and the send goes through.
        assert!(slow_state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
    }

    /// One chunk larger than the whole budget reaches both branches: it is
    /// charged half the budget per branch, so it fits once the queues are
    /// otherwise empty instead of making the pump wait for room that cannot come.
    #[tokio::test]
    async fn one_chunk_over_the_budget_reaches_both_branches() {
        crate::asyncrt::install_test_host_runtime();
        let budget = Arc::new(TeeSkewBudget::new());
        let (a, mut a_state) = branch(&budget, 1);
        let (b, mut b_state) = branch(&budget, 2);
        let item = || Ok(vec![0; 40 * MIB]);
        assert_eq!(
            tee_item_cost(&item()),
            HTTP_TEE_MAX_SKEW_BYTES / 2,
            "an oversize chunk is charged half the budget"
        );
        assert_eq!(
            send(&a, item()).now_or_never(),
            Some(HttpTeeSendOutcome::Sent)
        );
        assert_eq!(
            send(&b, item()).now_or_never(),
            Some(HttpTeeSendOutcome::Sent)
        );
        assert!(matches!(a_state.recv().await, Some(Ok(bytes)) if bytes.len() == 40 * MIB));
        assert!(matches!(b_state.recv().await, Some(Ok(bytes)) if bytes.len() == 40 * MIB));
        assert_eq!(used(&budget), 0);
    }

    #[test]
    fn an_item_costs_at_least_the_floor() {
        assert_eq!(tee_item_cost(&Ok(Vec::new())), HTTP_TEE_ITEM_FLOOR_BYTES);
        assert_eq!(
            tee_item_cost(&Err(String::new())),
            HTTP_TEE_ITEM_FLOOR_BYTES
        );
        assert_eq!(tee_item_cost(&Ok(vec![0; 4096])), 4096);
    }

    /// A read in flight when its branch is failed ends with the budget message,
    /// not with a clean end that would hand the reader a truncated body.
    #[test]
    fn a_read_cut_off_by_the_budget_fails_instead_of_ending_cleanly() {
        assert_eq!(
            HttpStreamService::termination_result(1, HttpStreamTerminationReason::Skewed),
            Err(HTTP_TEE_SKEW_MESSAGE.to_string())
        );
    }

    /// Two branches that are both read, one slower than the other, hold more
    /// than the cap for a while. Nobody is starved, so nothing fails: the pump
    /// waits, and goes on as soon as the slow reader takes a chunk.
    #[tokio::test]
    async fn a_slow_reader_makes_the_pump_wait_instead_of_failing() {
        crate::asyncrt::install_test_host_runtime();
        let budget = Arc::new(TeeSkewBudget::new());
        let (slow, mut slow_state) = branch(&budget, 1);
        let (fast, _fast_state) = branch(&budget, 2);
        slow.counters.drained.store(true, Ordering::Release);
        for _ in 0..32 {
            assert_eq!(
                send(&slow, Ok(vec![0; MIB])).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
        }
        let mut waiting = std::pin::pin!(send(&fast, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert!(!slow.counters.revoked.load(Ordering::Acquire));
        assert!(slow_state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
        assert!(!slow.counters.revoked.load(Ordering::Acquire));
    }

    /// When a consumer is starved and a copy nobody has drained holds the
    /// budget, that copy fails at once, its bytes go back in the same step, and
    /// the send completes in one poll: it neither waits nor spins on a victim
    /// whose pull the registry cannot drop yet.
    #[tokio::test]
    async fn a_starved_reader_fails_the_unread_copy_and_the_send_does_not_spin() {
        let budget = Arc::new(TeeSkewBudget::new());
        let (lagging, lagging_state) = branch(&budget, 1);
        let (reader, _reader_state) = branch(&budget, 2);
        reader.counters.waiting.store(true, Ordering::Release);
        for _ in 0..32 {
            assert_eq!(
                send(&lagging, Ok(vec![0; MIB])).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
        }
        for _ in 0..3 {
            let outcome = send(&reader, Ok(vec![0; MIB]))
                .now_or_never()
                .expect("the send waited on a victim that was already failed");
            assert_eq!(outcome, HttpTeeSendOutcome::Sent);
        }
        assert!(lagging.counters.revoked.load(Ordering::Acquire));
        assert_eq!(used(&budget), 3 * MIB as u64);
        // Nothing the failed branch does afterwards moves the total again: not
        // a receive an in-flight pull completes, not its drop, not another
        // send the pump aims at it.
        lagging_state.received(&Ok(vec![0; MIB]));
        assert_eq!(used(&budget), 3 * MIB as u64);
        assert_eq!(
            send(&lagging, Ok(vec![0; MIB])).now_or_never(),
            Some(HttpTeeSendOutcome::BranchClosed)
        );
        drop(lagging_state);
        assert_eq!(used(&budget), 3 * MIB as u64);
        assert!(!budget.inner.lock().unwrap().branches.contains_key(&1));
    }

    /// A branch alone over the cap waits for its own consumer: there is no
    /// starved sibling to hold off, so nothing is failed and nothing is queued.
    #[tokio::test]
    async fn a_lone_branch_over_the_cap_waits_for_its_consumer() {
        crate::asyncrt::install_test_host_runtime();
        let budget = Arc::new(TeeSkewBudget::new());
        let (only, mut state) = branch(&budget, 1);
        for _ in 0..32 {
            assert_eq!(
                send(&only, Ok(vec![0; MIB])).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
        }
        let mut waiting = std::pin::pin!(send(&only, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert!(state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
        assert!(!only.counters.revoked.load(Ordering::Acquire));
    }

    /// A consumer that starts waiting wakes a pump that is waiting for room,
    /// which then fails the unread copy.
    #[tokio::test]
    async fn a_consumer_that_starts_waiting_wakes_the_pump() {
        crate::asyncrt::install_test_host_runtime();
        let budget = Arc::new(TeeSkewBudget::new());
        let (unread, _unread_state) = branch(&budget, 1);
        let (reader, mut reader_state) = branch(&budget, 2);
        for _ in 0..32 {
            assert_eq!(
                send(&unread, Ok(vec![0; MIB])).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
        }
        let mut waiting = std::pin::pin!(send(&reader, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        // The reader asks for data and keeps asking; nothing is queued for it.
        let mut read = std::pin::pin!(reader_state.recv());
        assert!(read.as_mut().now_or_never().is_none());
        let outcome = crate::asyncrt::timeout(std::time::Duration::from_secs(1), waiting).await;
        assert!(matches!(outcome, Ok(HttpTeeSendOutcome::Sent)));
        assert!(unread.counters.revoked.load(Ordering::Acquire));
    }

    /// Two requests' tees draw on different budgets: one request's skew does
    /// not hold off another's pump.
    #[tokio::test]
    async fn separate_budgets_do_not_share_their_totals() {
        let first = Arc::new(TeeSkewBudget::new());
        let second = Arc::new(TeeSkewBudget::new());
        let (a, _a_state) = branch(&first, 1);
        let (b, _b_state) = branch(&second, 1);
        for _ in 0..30 {
            assert_eq!(
                send(&a, Ok(vec![0; MIB])).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
            assert_eq!(
                send(&b, Ok(vec![0; MIB])).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
        }
        assert_eq!(used(&first), 30 * MIB as u64);
        assert_eq!(used(&second), 30 * MIB as u64);
    }

    /// Nothing fails while no consumer is starved: the pump waits.
    #[test]
    fn nothing_fails_while_nobody_is_starved() {
        let candidates = vec![candidate(1, 30 << 20, true), candidate(2, 1 << 20, false)];
        assert_eq!(choose_tee_victim(candidates, 1 << 20, false), None);
        let candidates = vec![candidate(1, 30 << 20, true), candidate(2, 1 << 20, false)];
        assert_eq!(choose_tee_victim(candidates, 1 << 20, true), None);
    }

    /// The standings a tee of a tee reaches: the inner tee's source is mid-pull
    /// with 16 MiB, the subrequest's body has taken bytes already, the copy
    /// nobody has read holds 8 MiB, and a consumer is starved. The unread copy
    /// is the one to fail.
    #[test]
    fn the_copy_nobody_drained_is_failed_first() {
        let victim = choose_tee_victim(
            vec![
                candidate(2, 16 << 20, false),
                candidate(4, 8 << 20, false),
                candidate(5, 8 << 20, true),
                starving(6),
            ],
            40 << 10,
            false,
        );
        assert_eq!(victim, Some(5));
    }

    /// The inner tee's source and the unread copy hold the same bytes until
    /// the inner pump runs; whatever order the map lists them in, the unread
    /// copy is the one to fail.
    #[test]
    fn equal_holdings_fail_the_branch_nobody_reads() {
        for order in [[2, 3], [3, 2]] {
            let mut candidates: Vec<_> = order
                .into_iter()
                .map(|stream_id| candidate(stream_id, 16 << 20, stream_id == 3))
                .collect();
            candidates.push(starving(9));
            assert_eq!(
                choose_tee_victim(candidates, 1, false),
                Some(3),
                "order {order:?}"
            );
        }
    }

    #[test]
    fn equal_undrained_holdings_are_broken_by_stream_id() {
        for order in [[3, 5], [5, 3]] {
            let mut candidates: Vec<_> = order
                .into_iter()
                .map(|stream_id| candidate(stream_id, 4096, true))
                .collect();
            candidates.push(starving(9));
            assert_eq!(
                choose_tee_victim(candidates, 1, false),
                Some(3),
                "order {order:?}"
            );
        }
    }

    /// A copy that was drained once and may be read again in a moment is not
    /// failed at once; after the pump has waited a stall with no receive it is,
    /// as holding a starved reader off forever is worse.
    #[test]
    fn a_drained_copy_fails_only_after_a_stall() {
        let candidates = || vec![candidate(1, 30 << 20, false), starving(2)];
        assert_eq!(choose_tee_victim(candidates(), 1 << 20, false), None);
        assert_eq!(choose_tee_victim(candidates(), 1 << 20, true), Some(1));
        assert_eq!(choose_tee_victim(Vec::new(), 1, true), None);
    }

    /// A copy is undrained only while nobody took a byte and no pull is in
    /// flight: an inner tee's source is leased for its whole life.
    #[test]
    fn a_leased_or_drained_copy_is_not_undrained() {
        assert!(copy_is_undrained(false, false));
        assert!(!copy_is_undrained(true, false));
        assert!(!copy_is_undrained(false, true));
    }

    /// When a tee's own source is cut off, a live branch gets the error after
    /// the bytes it holds, and taking it gives back exactly what was charged.
    #[tokio::test]
    async fn a_terminal_error_is_charged_and_released_like_any_item() {
        let budget = Arc::new(TeeSkewBudget::new());
        let (live, mut live_state) = branch(&budget, 1);
        let (revoked, _revoked_state) = branch(&budget, 2);
        budget.inner.lock().unwrap().revoke(2);
        assert_eq!(
            send(&live, Ok(vec![0; 4096])).now_or_never(),
            Some(HttpTeeSendOutcome::Sent)
        );
        send_tee_terminal_error(&live, HTTP_TEE_SKEW_MESSAGE);
        send_tee_terminal_error(&revoked, HTTP_TEE_SKEW_MESSAGE);
        assert_eq!(
            used(&budget),
            4096 + tee_item_cost(&Err(HTTP_TEE_SKEW_MESSAGE.to_string()))
        );
        assert!(matches!(live_state.recv().await, Some(Ok(bytes)) if bytes.len() == 4096));
        assert_eq!(
            live_state.recv().await,
            Some(Err(HTTP_TEE_SKEW_MESSAGE.to_string()))
        );
        assert_eq!(used(&budget), 0);
        assert!(revoked.sender.send(Ok(Vec::new())).is_ok());
        assert_eq!(used(&budget), 0, "a revoked branch is charged nothing");
    }

    /// A source that ends while the pump waits for room ends its branches
    /// with the termination's error, not with a clean end after a short body:
    /// the tee-of-a-tee case, where the budget fails the inner tee's leased
    /// source while its pump waits.
    #[tokio::test]
    async fn a_source_cut_off_while_the_pump_waits_ends_its_branches_loudly() {
        crate::asyncrt::install_test_host_runtime();
        let budget = Arc::new(TeeSkewBudget::new());
        let (unread, _unread_state) = branch(&budget, 1);
        let (live, mut live_state) = branch(&budget, 2);
        for _ in 0..32 {
            assert_eq!(
                send(&unread, Ok(vec![0; MIB])).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
        }
        let service = Arc::new(HttpStreamService::default());
        let termination = Arc::new(HttpStreamTermination::new());
        let mut waiting = std::pin::pin!(fan_out_http_tee_item(
            &service,
            &live,
            &unread,
            7,
            Ok(vec![0; MIB]),
            &termination,
        ));
        assert!(waiting.as_mut().now_or_never().is_none());
        // The source is failed while the pump waits.
        termination.commit(HttpStreamTerminationReason::Skewed);
        if let Some(waker) = termination.take_waiter() {
            waker.wake();
        }
        assert_eq!(waiting.await, None);
        assert_eq!(
            live_state.recv().await,
            Some(Err(HTTP_TEE_SKEW_MESSAGE.to_string()))
        );
    }

    /// A clean end stays clean.
    #[tokio::test]
    async fn a_source_that_finished_ends_its_branches_cleanly() {
        let budget = Arc::new(TeeSkewBudget::new());
        let (a, mut a_state) = branch(&budget, 1);
        let (b, _b_state) = branch(&budget, 2);
        let termination = HttpStreamTermination::new();
        termination.commit(HttpStreamTerminationReason::Finished);
        end_tee_branches(&a, &b, 7, &termination);
        assert!(a_state.recv().now_or_never().is_none());
    }

    /// A consumer that has taken only empty chunks is reading its branch: it
    /// is not an unread copy.
    #[tokio::test]
    async fn taking_an_empty_chunk_counts_as_reading() {
        crate::asyncrt::install_test_host_runtime();
        let budget = Arc::new(TeeSkewBudget::new());
        let (a, mut a_state) = branch(&budget, 1);
        assert_eq!(
            send(&a, Ok(Vec::new())).now_or_never(),
            Some(HttpTeeSendOutcome::Sent)
        );
        assert!(!a.counters.drained.load(Ordering::Acquire));
        assert!(matches!(a_state.recv().await, Some(Ok(bytes)) if bytes.is_empty()));
        assert!(a.counters.drained.load(Ordering::Acquire));
    }

    /// Failing an available branch frees its queue after the registry lock is
    /// released: a queue of up to the whole budget is not dropped while every
    /// other stream operation waits on that lock.
    #[tokio::test]
    async fn failing_an_available_branch_frees_its_queue_outside_the_registry_lock() {
        crate::asyncrt::install_test_host_runtime();
        let service = Arc::new(HttpStreamService::default());
        let budget = Arc::new(TeeSkewBudget::new());
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let counters = Arc::new(TeeBranchCounters::default());
        let id = 9_999_001;
        {
            let mut state = service.state.lock().unwrap();
            state.sources.insert(
                id,
                HttpStreamEntry::new(
                    1,
                    u64::MAX,
                    HttpStreamSource::TeeBranch(TeeBranchState {
                        receiver,
                        stream_id: id,
                        counters: Arc::clone(&counters),
                        budget: Arc::clone(&budget),
                    }),
                ),
            );
        }
        budget.inner.lock().unwrap().branches.insert(id, counters);
        sender.send(Ok(vec![0; MIB])).unwrap();
        let held = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probe_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let (service, held, seen) = (service.clone(), held.clone(), probe_seen.clone());
            *TEE_DROP_PROBE.lock().unwrap() = Some(Box::new(move || {
                seen.store(true, Ordering::SeqCst);
                // The registry lock is free iff the drop runs outside it.
                held.store(service.state.try_lock().is_err(), Ordering::SeqCst);
            }));
        }
        service.fail_tee_branch(id, HTTP_TEE_SKEW_MESSAGE.to_string());
        *TEE_DROP_PROBE.lock().unwrap() = None;
        assert!(
            probe_seen.load(Ordering::SeqCst),
            "the branch was not dropped"
        );
        assert!(
            !held.load(Ordering::SeqCst),
            "the branch's queue was freed under the registry lock"
        );
    }
}
