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
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;

/// A stream id: random, below 2^53 (a JavaScript Number holds it exactly),
/// and never zero, which means "no stream". The ids are not a count, so one
/// that a caller holds says nothing about any other, and one that is no longer
/// in use is not handed out again soon: a stale caller reads nothing that
/// belongs to a new stream.
pub(crate) fn mint_stream_id() -> u64 {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    loop {
        let mut bytes = [0_u8; 8];
        getrandom::fill(&mut bytes).expect("secure random generation");
        let id = u64::from_le_bytes(bytes) & MAX_SAFE_INTEGER;
        if id != 0 {
            return id;
        }
    }
}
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
/// What one tee's two branches may hold between them, sent but not yet taken.
/// A tee over this waits for room, and fails one of its own copies only after a
/// long stall (see `CELLD_TEE_STALL_MS`).
pub(crate) const HTTP_TEE_MAX_SKEW_BYTES: u64 = 32 << 20;
/// What all the tees of one isolate may hold together: room for two tees to sit
/// at their own cap at once. Past this a pump waits for others to be read,
/// whichever request they belong to. Orphans (copies whose request ended and
/// that nobody reads) are failed at once to make room, and after a whole stall
/// window without a read anywhere the deadlock breaker fails the largest unread
/// copy; no other copy is failed for it.
pub(crate) const HTTP_TEE_ISOLATE_BYTES: u64 = 64 << 20;
/// The least a queued tee item is charged, whatever its length.
const HTTP_TEE_ITEM_FLOOR_BYTES: u64 = 64;
/// Rejection for an orphaned copy (see [`TeeSkewBudget::orphan`]) that was failed
/// to make room.
pub(crate) const HTTP_TEE_ORPHAN_MESSAGE: &str =
    "tee branch failed: the request that made it ended, and its copy went unread while the isolate's tee buffers (64 MiB) were needed by another tee";
/// Rejection for a tee branch the budget failed: the copy nobody took, while its
/// tee (or the isolate's tees together) was over budget and nothing was read for
/// the stall window. It does not claim a size, because a copy failed to make room
/// for the isolate may hold less than [`HTTP_TEE_MAX_SKEW_BYTES`]. It names the
/// fix (read both branches) because the failing read is the branch nobody
/// drained, not the request that teed it.
pub(crate) const HTTP_TEE_SKEW_MESSAGE: &str =
    "tee branch failed: its copy went unread for the stall window while tee buffers were over budget (32 MiB per tee, 64 MiB per isolate); read both branches concurrently";
/// The budget shared by every tee branch one isolate creates: all of its tees
/// draw on one total of [`HTTP_TEE_ISOLATE_BYTES`], and each tee on its own cap
/// of [`HTTP_TEE_MAX_SKEW_BYTES`] inside it. Past either, a pump waits.
/// `inner` makes each pump's check-add-send atomic against other pumps, receives
/// and revocations, so the totals never exceed their caps and no byte is lost or
/// double-counted. It is never held across an await. It is held while a branch's
/// queue lock is taken and while the reader of that queue is woken (a send), so
/// nothing that runs under it may take the budget lock again.
pub(crate) struct TeeSkewBudget {
    inner: std::sync::Mutex<TeeBudgetInner>,
    /// Wakes a pump that waits for room: a receive gave bytes back, a branch
    /// was revoked, or a consumer started waiting on an empty branch.
    room: tokio::sync::Notify,
    /// How many items any consumer of this budget has taken: the isolate made
    /// progress when it moves.
    consumed: AtomicU64,
    /// The stall window: how long this isolate's tee readers may take nothing
    /// before a copy is failed. Read from `CELLD_TEE_STALL_MS` once, when the
    /// budget is made.
    stall: std::time::Duration,
}

struct TeeBudgetInner {
    /// Total sent-but-unreceived bytes across all of the isolate's tee branches.
    used: u64,
    /// Live branches by stream id, for the budget's accounting.
    branches: HashMap<u64, Arc<TeeBranchCounters>>,
    /// When the isolate-wide deadlock breaker last failed a copy: it fails one
    /// per stall window.
    last_break_ms: Option<u64>,
}

/// What a tee branch has outstanding, shared by the pump that adds to it and
/// the branch that receives from it. Every read and write of these happens
/// under the budget's lock, so a revoke is atomic with the adds and receives
/// around it.
struct TeeBranchCounters {
    /// The branch's queue, shared with the pump so that failing the branch
    /// frees what it holds whoever has the receiver (a response body being
    /// polled by the HTTP server can be parked on a full socket indefinitely).
    queue: Arc<TeeQueue>,
    /// Charged-but-unreceived bytes of this branch.
    buffered: AtomicU64,
    /// How many items the branch's consumer has taken. The pump reads it to
    /// tell a tee whose readers have gone quiet from one that is merely slow:
    /// an empty chunk counts as much as a full one.
    consumed: AtomicU64,
    /// Whether a consumer is blocked right now on this branch's empty queue:
    /// it wants bytes the pump cannot deliver while the request is over its
    /// budget.
    waiting: std::sync::atomic::AtomicBool,
    /// Set when the request that teed the source ended (or there was none) and
    /// nothing has read this copy since: it is an orphan, readable until
    /// another tee needs its room (see [`TeeSkewBudget::orphan`]). Any read of
    /// the branch clears it.
    orphaned: std::sync::atomic::AtomicBool,
    /// How many live holders the branch has: a response body that took it
    /// (until the body ends or is dropped) and a read in flight. A held copy is
    /// not failed as an orphan while it is held; one with no holder is, once
    /// its request has ended, even if it was read before.
    holders: std::sync::atomic::AtomicUsize,
    /// Set when the branch was failed or dropped and its bytes were returned
    /// to the budget: later sends are refused and later receives return
    /// nothing, so a byte is never released twice.
    revoked: std::sync::atomic::AtomicBool,
}

/// What one queued item costs the budget: its real size. An empty chunk and
/// an error still occupy a queue slot and an allocation, so they cost the floor
/// and no item is free; a stream of empty chunks cannot queue without end.
/// A chunk with bytes costs exactly its bytes, however short: a body of exactly
/// the cap must fit whatever way the network cut it, and the queue folds short
/// neighbours together (see [`TeeQueue::send`]) so the number of items it holds
/// stays within a small multiple of its bytes divided by the floor. A chunk
/// larger than the cap is charged in full too: the fan-out holds a whole copy
/// for each branch, so what it costs is what it holds.
fn tee_item_cost(item: &TeeItem) -> u64 {
    match item {
        Ok(bytes) if !bytes.is_empty() => bytes.len() as u64,
        Ok(_) => HTTP_TEE_ITEM_FLOOR_BYTES,
        Err(error) => (error.len() as u64).max(HTTP_TEE_ITEM_FLOOR_BYTES),
    }
}

/// Whether a chunk is short enough to be folded into a short tail of a queue.
fn is_short_chunk(bytes: &bytes::Bytes) -> bool {
    !bytes.is_empty() && bytes.len() < HTTP_TEE_ITEM_FLOOR_BYTES as usize
}

/// Test hook: called as a branch is revoked, with the budget lock held, so a
/// test can look at the registry at that moment.
#[cfg(test)]
type TeeProbe = Box<dyn Fn(u64) + Send>;
#[cfg(test)]
static TEE_REVOKE_PROBE: std::sync::Mutex<Option<TeeProbe>> = std::sync::Mutex::new(None);

type TeeItem = Result<bytes::Bytes, String>;

/// What a branch's receiver takes next. A failure is not charged to the budget:
/// the failed copy's bytes went back to it when the queue was cleared.
enum TeeRecv {
    Item(TeeItem),
    Failure(String),
}

#[derive(Default)]
struct TeeQueueInner {
    items: VecDeque<TeeItem>,
    /// Set by [`TeeQueue::fail`]: the next receive returns it, once, after
    /// which the queue ends.
    failure: Option<String>,
    ended: bool,
    sender_gone: bool,
    receiver_gone: bool,
    receiver_waker: Option<std::task::Waker>,
    closed_waker: Option<std::task::Waker>,
}

/// One tee branch's queue: an unbounded FIFO that the pump fills and the
/// branch's reader drains, behind a lock the pump side can also take to clear
/// it. That is what lets a failed copy that was handed back as a Response, and
/// so is held by a body nobody is polling, give its memory back at once.
#[derive(Default)]
struct TeeQueue {
    inner: std::sync::Mutex<TeeQueueInner>,
}

impl TeeQueue {
    /// Queue `item`. A short chunk that follows a short chunk nobody has taken
    /// yet is joined to it (a copy of fewer than twice the floor), so no two
    /// neighbours in the queue are both short and a source that sends nothing
    /// but short chunks queues one item per floor's worth of bytes at most. The
    /// bytes and their order are the same, and what is joined has not been
    /// read, so no reader waits longer for it; the cost of the joined item is
    /// the sum of the two, which is why a short chunk can be charged its real
    /// length. A source that alternates short and long chunks still queues up
    /// to two items per floor's worth of bytes.
    fn send(&self, item: TeeItem) -> Result<(), TeeItem> {
        let mut inner = self.inner.lock().unwrap();
        if inner.receiver_gone || inner.failure.is_some() || inner.ended {
            return Err(item);
        }
        if let Ok(short) = &item {
            if is_short_chunk(short) {
                if let Some(Ok(tail)) = inner.items.back_mut() {
                    if is_short_chunk(tail) {
                        let mut joined = Vec::with_capacity(tail.len() + short.len());
                        joined.extend_from_slice(tail);
                        joined.extend_from_slice(short);
                        *tail = bytes::Bytes::from(joined);
                        return Ok(());
                    }
                }
            }
        }
        inner.items.push_back(item);
        let waker = inner.receiver_waker.take();
        drop(inner);
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    /// Drop everything queued and make the next receive return `message`. The
    /// queued items are freed after the queue's lock is released.
    fn fail(&self, message: String) {
        let (items, waker) = {
            let mut inner = self.inner.lock().unwrap();
            if inner.receiver_gone || inner.ended {
                return;
            }
            inner.failure = Some(message);
            (
                std::mem::take(&mut inner.items),
                inner.receiver_waker.take(),
            )
        };
        drop(items);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn poll_recv(&self, context: &mut std::task::Context<'_>) -> std::task::Poll<Option<TeeRecv>> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(item) = inner.items.pop_front() {
            return std::task::Poll::Ready(Some(TeeRecv::Item(item)));
        }
        if let Some(message) = inner.failure.take() {
            inner.ended = true;
            return std::task::Poll::Ready(Some(TeeRecv::Failure(message)));
        }
        if inner.ended || inner.sender_gone {
            return std::task::Poll::Ready(None);
        }
        inner.receiver_waker = Some(context.waker().clone());
        std::task::Poll::Pending
    }

    #[cfg(test)]
    fn queued(&self) -> usize {
        self.inner.lock().unwrap().items.len()
    }
}

struct TeeSender(Arc<TeeQueue>);

impl TeeSender {
    fn send(&self, item: TeeItem) -> Result<(), TeeItem> {
        self.0.send(item)
    }

    /// Resolves once the receiver is gone.
    async fn closed(&self) {
        futures_util::future::poll_fn(|context| {
            let mut inner = self.0.inner.lock().unwrap();
            if inner.receiver_gone {
                std::task::Poll::Ready(())
            } else {
                inner.closed_waker = Some(context.waker().clone());
                std::task::Poll::Pending
            }
        })
        .await
    }
}

impl Drop for TeeSender {
    fn drop(&mut self) {
        let mut inner = self.0.inner.lock().unwrap();
        inner.sender_gone = true;
        let waker = inner.receiver_waker.take();
        drop(inner);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

struct TeeReceiver(Arc<TeeQueue>);

impl Drop for TeeReceiver {
    fn drop(&mut self) {
        let (items, waker) = {
            let mut inner = self.0.inner.lock().unwrap();
            inner.receiver_gone = true;
            (std::mem::take(&mut inner.items), inner.closed_waker.take())
        };
        drop(items);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// A new branch queue with its two ends and the counters that share it.
fn tee_channel() -> (TeeSender, TeeReceiver, Arc<TeeBranchCounters>) {
    let queue = Arc::new(TeeQueue::default());
    let counters = Arc::new(TeeBranchCounters {
        queue: Arc::clone(&queue),
        buffered: AtomicU64::new(0),
        consumed: AtomicU64::new(0),
        waiting: std::sync::atomic::AtomicBool::new(false),
        orphaned: std::sync::atomic::AtomicBool::new(false),
        holders: std::sync::atomic::AtomicUsize::new(0),
        revoked: std::sync::atomic::AtomicBool::new(false),
    });
    (TeeSender(Arc::clone(&queue)), TeeReceiver(queue), counters)
}

impl TeeBudgetInner {
    /// Return a branch's outstanding bytes to the total and take it out of
    /// the budget, once: the counters read zero afterwards and a later drop,
    /// receive or send of that branch finds it revoked.
    fn revoke(&mut self, stream_id: u64) {
        #[cfg(test)]
        if let Some(probe) = TEE_REVOKE_PROBE.lock().unwrap().as_ref() {
            probe(stream_id);
        }
        if let Some(counters) = self.branches.remove(&stream_id) {
            counters.revoked.store(true, Ordering::Release);
            let outstanding = counters.buffered.swap(0, Ordering::AcqRel);
            self.used = self.used.saturating_sub(outstanding);
        }
    }
}

impl TeeSkewBudget {
    pub(crate) fn new() -> Self {
        Self::with_stall(tee_stall())
    }

    /// Mark the two copies of a tee as orphans: the request that teed an
    /// unowned source (a fetch response) has ended, or there was none. They
    /// stay readable, as they are on a source nobody owns, but when a pump
    /// needs room that the isolate's total denies it, orphans are failed first,
    /// at once and largest first, instead of making the pump wait for the
    /// stall window. A copy with a live holder (a response body that took it, a
    /// read in flight) is not failed as one while it is held (`pick_orphans`)
    /// and is again once its holder is gone; a read that polls after the
    /// request ended clears the mark.
    pub(crate) fn orphan(&self, ids: (u64, u64)) {
        {
            let inner = self.inner.lock().unwrap();
            for id in [ids.0, ids.1] {
                if let Some(counters) = inner.branches.get(&id) {
                    counters.orphaned.store(true, Ordering::Release);
                }
            }
        }
        self.room.notify_waiters();
    }

    /// A budget with its own stall window.
    pub(crate) fn with_stall(stall: std::time::Duration) -> Self {
        Self {
            inner: std::sync::Mutex::new(TeeBudgetInner {
                used: 0,
                branches: HashMap::new(),
                last_break_ms: None,
            }),
            room: tokio::sync::Notify::new(),
            consumed: AtomicU64::new(0),
            stall,
        }
    }
}
/// Receive-side state for one tee branch. `buffered` counts this branch's
/// sent-but-unreceived bytes; `budget` is the isolate's tee budget
/// both are released back to. Dropping the state unregisters the branch and
/// revokes whatever is still outstanding, so every cancelled, expired or
/// killed branch returns its bytes to the owner total exactly once.
pub(crate) struct TeeBranchState {
    receiver: TeeReceiver,
    stream_id: u64,
    counters: Arc<TeeBranchCounters>,
    budget: Arc<TeeSkewBudget>,
}

impl TeeBranchState {
    /// Subtract one received item from both counters, unless the branch was
    /// revoked: its bytes already went back to the budget. Every subtracted
    /// byte was added before its send, in branch order, so the counters cannot
    /// underflow: only the pump adds, and this receive follows its send.
    fn received(&self, item: &TeeItem) {
        let cost = tee_item_cost(item);
        // Taking any item, an empty chunk or an error included, is progress:
        // the consumer is reading this branch.
        self.counters.consumed.fetch_add(1, Ordering::AcqRel);
        self.budget.consumed.fetch_add(1, Ordering::AcqRel);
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
        // Any read, even one that finds nothing, is a reader: not an orphan.
        self.counters.orphaned.store(false, Ordering::Release);
        match self.receiver.0.poll_recv(context) {
            std::task::Poll::Ready(received) => {
                self.counters.waiting.store(false, Ordering::Release);
                let item = match received {
                    Some(TeeRecv::Item(item)) => {
                        self.received(&item);
                        // A copy, not `Vec::from`: a piece much smaller than the
                        // chunk it was cut from would take over that chunk's whole
                        // buffer, and be charged as the whole chunk wherever the
                        // bytes go next (an ArrayBuffer has a limit).
                        Some(item.map(|bytes| bytes.to_vec()))
                    }
                    // Taking the failure is progress, but it was never charged.
                    Some(TeeRecv::Failure(message)) => {
                        self.counters.consumed.fetch_add(1, Ordering::AcqRel);
                        self.budget.consumed.fetch_add(1, Ordering::AcqRel);
                        Some(Err(message))
                    }
                    None => None,
                };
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
        // Dropped in reverse: the waiting mark goes first, then the holder, whose
        // drop wakes the pumps that wait for room, so what they look at is final.
        let _holder = TeeHolder::new(&self.counters, &self.budget);
        let _waiting = Waiting(Arc::clone(&self.counters));
        futures_util::future::poll_fn(|context| self.poll_item(context)).await
    }
}

impl Drop for TeeBranchState {
    fn drop(&mut self) {
        // Serialized against pump sends (which hold `inner` across
        // check-add-send), so no add can interleave the revoke below: the
        // total stays exact and never underflows. A branch a kill already
        // revoked has nothing left to return.
        self.budget.inner.lock().unwrap().revoke(self.stream_id);
        self.budget.room.notify_waiters();
    }
}

/// One live holder of a branch (see `TeeBranchCounters::holders`). Counted under
/// the budget lock, so a concurrent `orphan` either sees it or has its mark
/// cleared here.
struct TeeHolder {
    counters: Arc<TeeBranchCounters>,
    budget: Arc<TeeSkewBudget>,
}

impl TeeHolder {
    fn new(counters: &Arc<TeeBranchCounters>, budget: &Arc<TeeSkewBudget>) -> Self {
        let _inner = budget.inner.lock().unwrap();
        counters.holders.fetch_add(1, Ordering::AcqRel);
        counters.orphaned.store(false, Ordering::Release);
        Self {
            counters: Arc::clone(counters),
            budget: Arc::clone(budget),
        }
    }
}

impl Drop for TeeHolder {
    fn drop(&mut self) {
        self.counters.holders.fetch_sub(1, Ordering::AcqRel);
        // A copy with no holder and no waiting reader can be failed as an
        // orphan: a pump that waits for room looks again now, not when its sleep
        // ends.
        self.budget.room.notify_waiters();
    }
}

/// A tee branch as a directly-polled stream. Owns the branch state so
/// abandoning the stream revokes its outstanding bytes from the owner total.
/// It is a live holder of the branch for as long as it exists.
struct TeeBranchStream {
    state: TeeBranchState,
    _holder: TeeHolder,
}

impl TeeBranchStream {
    fn new(state: TeeBranchState) -> Self {
        let _holder = TeeHolder::new(&state.counters, &state.budget);
        Self { state, _holder }
    }
}

impl Drop for TeeBranchStream {
    fn drop(&mut self) {
        self.state.counters.waiting.store(false, Ordering::Release);
    }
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
    /// pump's next item. The state joins the isolate's tee budget on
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
    /// A tee branch failed after a long stall while a read of it was in flight:
    /// that read ends with the budget message, not with a clean end.
    Skewed = 4,
    /// The isolate that fed the stream was reset before the stream ended: what
    /// its reader has is a part, and must not pass for the whole.
    Reset = 5,
    /// The fetch that the body belongs to was aborted: a read ends with an
    /// error, not with a clean end that would pass a cut-off body for a whole one.
    Aborted = 6,
}

impl HttpStreamTerminationReason {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Live,
            1 => Self::Finished,
            2 => Self::Cancelled,
            3 => Self::Expired,
            4 => Self::Skewed,
            5 => Self::Reset,
            6 => Self::Aborted,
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
    /// The length the message that carried this body stated, when it stated one
    /// and the transport checked it: a body that is passed on keeps it.
    stated_length: Option<u64>,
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
            stated_length: None,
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

/// Who may use a stream: the isolate it belongs to, and, when a request claimed
/// it (the body a request came with), that request alone.
#[derive(Clone, Copy)]
struct StreamOwner {
    isolate: u64,
    request: Option<u64>,
}

pub(crate) struct HttpStreamState {
    closed: bool,
    next_generation: u64,
    next_token: u64,
    sweeper_running: bool,
    pub(crate) sources: HashMap<u64, HttpStreamEntry>,
    pub(crate) response_writers: HashMap<u64, ResponseStreamWriter>,
    /// The isolate each stream belongs to, and the request too where one claimed
    /// it. A stream that has no entry here has not been handed to an isolate
    /// yet, and no isolate may use it.
    owners: HashMap<u64, StreamOwner>,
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
            owners: HashMap::new(),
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
            HttpStreamTerminationReason::Aborted => Err("the fetch was aborted".to_string()),
            HttpStreamTerminationReason::Reset => Err(format!(
                "HTTP stream {stream_id} was cut off: the isolate that produced it was reset"
            )),
            HttpStreamTerminationReason::Live => Err(Self::unknown_error(stream_id)),
        }
    }

    fn remove_locked(
        state: &mut HttpStreamState,
        stream_id: u64,
        reason: HttpStreamTerminationReason,
        drain: &mut HttpStreamDrain,
    ) -> bool {
        state.owners.remove(&stream_id);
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

    /// The id of a stream no registered stream already has.
    fn fresh_id(&self) -> u64 {
        loop {
            let id = mint_stream_id();
            if !self.state.lock().unwrap().sources.contains_key(&id) {
                return id;
            }
        }
    }

    #[must_use = "a rejected HTTP stream must not publish an ID"]
    pub(crate) fn register_source(self: &Arc<Self>, source: HttpStreamSource) -> Option<u64> {
        let stream_id = self.fresh_id();
        self.register(stream_id, source, None).then_some(stream_id)
    }

    /// [`Self::register_source`] for a stream that belongs to `owner` from the
    /// start: the isolate that asked for it.
    #[must_use = "a rejected HTTP stream must not publish an ID"]
    pub(crate) fn register_source_for(
        self: &Arc<Self>,
        owner: u64,
        source: HttpStreamSource,
    ) -> Option<u64> {
        let stream_id = self.register_source(source)?;
        self.bind_owner(stream_id, owner);
        Some(stream_id)
    }

    /// Give `stream_id` to the isolate `owner`. This is the one way a stream
    /// changes hands, and the host does it where it moves a stream: an
    /// incoming body when the request starts, a tee's branches, a body a call
    /// carries to its callee. A stream that is gone stays gone.
    pub(crate) fn bind_owner(&self, stream_id: u64, owner: u64) -> bool {
        let mut state = self.state.lock().unwrap();
        if !state.sources.contains_key(&stream_id) {
            return false;
        }
        state.owners.insert(
            stream_id,
            StreamOwner {
                isolate: owner,
                request: None,
            },
        );
        true
    }

    /// Hand a stream its isolate owner has to the request that claimed it: no
    /// other request of the isolate may use it.
    pub(crate) fn bind_request(&self, stream_id: u64, request: u64) {
        if let Some(owner) = self.state.lock().unwrap().owners.get_mut(&stream_id) {
            owner.request = Some(request);
        }
    }

    /// How many handles on the writer of a response stream are alive.
    #[cfg(test)]
    pub(crate) fn writer_handles(&self, stream_id: u64) -> Option<usize> {
        self.state
            .lock()
            .unwrap()
            .response_writers
            .get(&stream_id)
            .map(|writer| writer.writer.strong_count())
    }

    /// The request that claimed `stream_id`, if one did.
    pub(crate) fn request_of(&self, stream_id: u64) -> Option<u64> {
        self.state
            .lock()
            .unwrap()
            .owners
            .get(&stream_id)
            .and_then(|held| held.request)
    }

    /// Whether `stream_id` is a stream the isolate `owner` may use, from the
    /// request `request` (`None` when the running request is not known). Another isolate's stream, another request's body, one
    /// nobody owns yet and one that does not exist all answer the same, and
    /// none is disturbed by the question.
    pub(crate) fn owned_by(&self, stream_id: u64, owner: u64, request: Option<u64>) -> bool {
        self.state
            .lock()
            .unwrap()
            .owners
            .get(&stream_id)
            .is_some_and(|held| {
                held.isolate == owner
                    && request
                        .is_none_or(|request| held.request.is_none_or(|claimed| claimed == request))
            })
    }

    #[must_use = "a rejected response stream must not publish an ID"]
    pub(crate) fn register_response_pair(
        self: &Arc<Self>,
        receiver: tokio::sync::mpsc::Receiver<Result<Vec<u8>, String>>,
        writer: ResponseStreamWriter,
    ) -> Option<u64> {
        let stream_id = self.fresh_id();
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
                state.sources.insert(
                    stream_id,
                    HttpStreamEntry::new(generation, deadline_ms, candidate_source.take().unwrap()),
                );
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

    /// End an upload whose request is over while its body is still open: nothing
    /// feeds it any more, and a transferred source never expires. The body fails
    /// instead of ending, so the peer does not take the part it has for the whole.
    pub(crate) fn abandon_upload(&self, stream_id: u64) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            if state.response_writers.contains_key(&stream_id) {
                Self::remove_locked(
                    &mut state,
                    stream_id,
                    HttpStreamTerminationReason::Expired,
                    &mut drain,
                );
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_suppressing();
    }

    /// End the streams that need the isolate `isolate`, which was reset and runs
    /// no script again. Nothing will read what it holds unread: left to the idle
    /// timeout, such a body keeps the activity that made it, and with it the
    /// restart of the object that answered, for the whole minute. Nothing will
    /// feed what its script was writing either, and the reader of that body is
    /// told it is a part. A body the host moves from its source to a reader
    /// outside the isolate needs the isolate no more, and goes on.
    pub(crate) fn release_isolate(&self, isolate: u64) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            let mut owned = state
                .owners
                .iter()
                .filter(|(_, held)| held.isolate == isolate)
                .map(|(id, _)| *id)
                .collect::<Vec<_>>();
            owned.sort_unstable();
            for id in owned {
                let handed_on = !state.response_writers.contains_key(&id)
                    && state.sources.get(&id).is_some_and(|entry| {
                        matches!(
                            entry.source,
                            HttpStreamSourceSlot::Leased {
                                mode: HttpSourceLeaseMode::Transfer,
                                ..
                            }
                        )
                    });
                if handed_on {
                    state.owners.remove(&id);
                    continue;
                }
                Self::remove_locked(
                    &mut state,
                    id,
                    HttpStreamTerminationReason::Reset,
                    &mut drain,
                );
            }
        }
        self.sweeper_notify.notify_one();
        drain.dispose_suppressing();
    }

    pub(crate) fn cancel_source(&self, stream_id: u64) {
        self.end_source(stream_id, HttpStreamTerminationReason::Cancelled);
    }

    pub(crate) fn abort_source(&self, stream_id: u64) {
        self.end_source(stream_id, HttpStreamTerminationReason::Aborted);
    }

    fn end_source(&self, stream_id: u64, reason: HttpStreamTerminationReason) {
        let mut drain = HttpStreamDrain::default();
        {
            let mut state = self.state.lock().unwrap();
            Self::remove_locked(&mut state, stream_id, reason, &mut drain);
        }
        self.sweeper_notify.notify_one();
        drain.dispose_propagating();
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
    /// stops buffering, which is what bounds the tee's memory. The poisoned
    /// entry gets a whole idle timeout from now: a copy nobody read for a while
    /// may be failed late in its life, and its reader must get `message`, not
    /// the expiry error.
    pub(crate) fn fail_tee_branch(&self, stream_id: u64, message: String) {
        let mut drain = HttpStreamDrain::default();
        let now_ms = self.owner.get().and_then(|owner| owner.mono_ms().ok());
        {
            let mut state = self.state.lock().unwrap();
            let Some(entry) = state.sources.get_mut(&stream_id) else {
                return;
            };
            match &mut entry.source {
                HttpStreamSourceSlot::Available(HttpStreamSource::TeeBranch(_)) => {
                    if let Some(now_ms) = now_ms {
                        entry.deadline_ms = now_ms.saturating_add(HTTP_STREAM_IDLE_TIMEOUT_MS);
                    }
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

/// The stream service as one isolate sees it: every stream it registers
/// belongs to that isolate, and no other isolate can use it. A stream moves
/// to another isolate only where the host moves it ([`HttpStreamService::bind_owner`]).
#[derive(Clone)]
pub(crate) struct IsolateStreams {
    service: Arc<HttpStreamService>,
    owner: u64,
}

impl IsolateStreams {
    pub(crate) fn new(service: Arc<HttpStreamService>, owner: u64) -> Self {
        Self { service, owner }
    }

    #[must_use = "a rejected HTTP stream must not publish an ID"]
    pub(crate) fn register_source(&self, source: HttpStreamSource) -> Option<u64> {
        self.service.register_source_for(self.owner, source)
    }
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
    stream_service: &IsolateStreams,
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
        HttpStreamSource::TeeBranch(state) => Box::pin(TeeBranchStream::new(state)),
        HttpStreamSource::Stream(stream) => stream,
    }
}

/// A stream that fails when the peer sends nothing for `idle` while the reader
/// waits for it. The clock starts when a read finds nothing to return, and
/// stops with the next chunk: the time in which nobody reads is not the peer's
/// fault, and is not counted.
struct IdleBounded {
    inner: HttpChunkStream,
    idle: std::time::Duration,
    clock: Option<asyncrt::Sleep>,
}

impl futures_util::Stream for IdleBounded {
    type Item = Result<Vec<u8>, String>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = &mut *self;
        if let std::task::Poll::Ready(next) = this.inner.as_mut().poll_next(context) {
            this.clock = None;
            return std::task::Poll::Ready(next);
        }
        let idle = this.idle;
        let clock = this.clock.get_or_insert_with(|| asyncrt::sleep(idle));
        if std::future::Future::poll(clock.as_mut(), context).is_ready() {
            this.clock = None;
            return std::task::Poll::Ready(Some(Err(format!(
                "response stream: no data for {} seconds",
                idle.as_secs()
            ))));
        }
        std::task::Poll::Pending
    }
}

/// `source` as a stream that fails when it sends nothing for `idle` while its
/// reader waits. Every chunk starts the wait again, so a body that keeps
/// sending is never cut.
pub(crate) fn idle_bounded(
    source: HttpStreamSource,
    idle: std::time::Duration,
) -> HttpStreamSource {
    HttpStreamSource::Stream(Box::pin(IdleBounded {
        inner: http_chunk_stream(source),
        idle,
        clock: None,
    }))
}

/// Host-native tee for a request body stream. Both branches are represented
/// by stream IDs, so one can cross a subrequest seam while JS reads the other.
///
/// The branches are unbounded: they are independent by contract — a consumer
/// may drain one fully before touching the other — so a bounded fan-out
/// deadlocks once the lagging branch's buffer fills while the drained branch
/// starves for the pump's next item. Skewed data still cannot grow without
/// bound: every branch the isolate creates draws on the same `budget` (see
/// [`TeeSkewBudget`]), and the send that would push a total past its caps waits
/// for room. It fails a copy of its own tee only after a stall, and a copy of
/// another tee only as an orphan or as the deadlock breaker's pick, while the
/// others keep flowing to completion.
pub(crate) type HttpTeePump = Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HttpTeeSendOutcome {
    Sent,
    BranchClosed,
    SourceTerminated,
}

/// One pump-side handle to a tee branch: the sender, the registry id, the
/// branch's own outstanding counter, and the isolate's tee budget both
/// are charged against.
struct HttpTeeBranch {
    sender: TeeSender,
    stream_id: u64,
    counters: Arc<TeeBranchCounters>,
    budget: Arc<TeeSkewBudget>,
}

/// One of a tee's two branches, as the victim rule sees it.
struct TeeVictimCandidate {
    stream_id: u64,
    /// Bytes this branch holds sent-but-unreceived.
    buffered: u64,
    /// Whether a consumer is blocked on its empty queue right now.
    starving: bool,
}

/// How long a tee's readers may go without taking anything before the pump,
/// blocked by the isolate's budget, fails the copy that holds it: 30 s unless
/// `CELLD_TEE_STALL_MS` says otherwise. A reader that merely pauses (a client
/// on a slow link, a network stall) gets the whole window.
fn tee_stall() -> std::time::Duration {
    static STALL: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
    *STALL.get_or_init(|| {
        let millis = std::env::var("CELLD_TEE_STALL_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|millis| *millis > 0)
            .unwrap_or(30_000);
        let wanted = std::time::Duration::from_millis(millis);
        let window = clamp_tee_stall(wanted);
        if window != wanted {
            tracing::warn!(
                wanted_ms = millis,
                used_ms = window.as_millis() as u64,
                "CELLD_TEE_STALL_MS is above half the stream idle timeout and was lowered: an \
                 unread copy would expire from the registry before the window ended"
            );
        }
        window
    })
}

/// The longest stall window: half the registry's idle timeout. An unread copy
/// that the pump is waiting on is removed by the sweeper after the idle timeout,
/// so a window at or past it would end with the stream-expiry error instead of
/// the skew error; half leaves the copy time to be failed.
fn clamp_tee_stall(window: std::time::Duration) -> std::time::Duration {
    window.min(std::time::Duration::from_millis(
        HTTP_STREAM_IDLE_TIMEOUT_MS / 2,
    ))
}

/// The branch of one tee that the pump, blocked by the budget, fails, if any,
/// given the bytes it has to get back (`excess`) to fit again. `None` means the
/// pump goes on waiting.
///
/// Only this tee's two branches are looked at: a reader waiting on another
/// tee, or on its own slow upstream, never counts. Backpressure is the
/// rule: the pump waits, and so does the faster copy. A copy is failed only
/// when its sibling's reader is blocked on an empty queue the pump cannot fill,
/// nothing was taken from either branch for the whole stall window (`windows` counts how many have passed),
/// and the copy holds enough that removing it brings the pump under the cap.
/// The stream id breaks a tie, so the choice never depends on map order.
fn choose_tee_victim(candidates: &[TeeVictimCandidate], excess: u64, stalled: bool) -> Option<u64> {
    if !stalled || !candidates.iter().any(|candidate| candidate.starving) {
        return None;
    }
    candidates
        .iter()
        .filter(|candidate| {
            !candidate.starving && candidate.buffered > 0 && candidate.buffered >= excess
        })
        .max_by_key(|candidate| (candidate.buffered, u64::MAX - candidate.stream_id))
        .map(|candidate| candidate.stream_id)
}

/// Put one item on one branch of a tee, waiting for room.
///
/// The check, the adds and the send are one critical section on the isolate's
/// budget, so two pumps cannot both slip past a cap, and no revocation can
/// interleave the add with a failing send's take-back (revocations take the
/// same lock). A concurrent receive takes the same lock and only lowers the
/// totals, which keeps the check conservative. The lock is never held across an
/// await; it is held while the branch's queue lock is taken and its reader is
/// woken by the send.
///
/// Two caps apply: what this tee's two branches hold between them
/// ([`HTTP_TEE_MAX_SKEW_BYTES`]) and what all the isolate's tees hold
/// ([`HTTP_TEE_ISOLATE_BYTES`]). Past either the pump waits for room: that is
/// backpressure, and the faster copy waits with it. Only when this tee itself
/// is over its own cap, its other reader is starved on an empty queue, and
/// nothing was taken from either branch for the stall window does it fail one
/// of its own two branches (which may be this one): see `choose_tee_victim`.
/// When only the isolate's total stops it, orphans are failed first, at once
/// (see `pick_orphans`); a tee over its own cap fails none, for they would not
/// let it in. A tee that waits only because other tees fill the isolate never
/// fails a copy of its own. A kill returns the victim's bytes to the totals under the budget
/// lock, so the re-check never waits for an in-flight pull of the victim to
/// settle, and a branch that is gone is no longer a candidate.
async fn send_http_tee_item(
    service: &Arc<HttpStreamService>,
    branch: &HttpTeeBranch,
    sibling: &HttpTeeBranch,
    item: TeeItem,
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
    let consumed = || {
        branch.counters.consumed.load(Ordering::Acquire)
            + sibling.counters.consumed.load(Ordering::Acquire)
    };
    let mut seen = consumed();
    let mut idle_since = asyncrt::mono_ms();
    let mut budget_seen = branch.budget.consumed.load(Ordering::Acquire);
    let mut budget_idle_since = asyncrt::mono_ms();
    // Whether the piece went in to a reader waiting on an empty queue, which
    // admits it past the caps (see `tee_over`).
    let mut admitted_starved = false;
    loop {
        // Registered before the check, so a receive between the check and the
        // wait is not missed.
        let room = branch.budget.room.notified();
        tokio::pin!(room);
        room.as_mut().enable();
        enum Outcome {
            Sent,
            Closed,
            Over,
            Terminated,
        }
        let outcome = {
            let mut inner = branch.budget.inner.lock().unwrap();
            if termination.reason() != HttpStreamTerminationReason::Live {
                // The source ended while this pump waited: nothing it produced
                // may become visible now.
                Outcome::Terminated
            } else if branch.counters.revoked.load(Ordering::Acquire) {
                // Failed or dropped already: nothing may be charged to it.
                Outcome::Closed
            } else if tee_over(&inner, branch, sibling, bytes).is_some() {
                Outcome::Over
            } else {
                // Read before the add, under the lock that makes the add atomic.
                admitted_starved = branch.counters.waiting.load(Ordering::Acquire)
                    && branch.counters.buffered.load(Ordering::Acquire) == 0;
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
            Outcome::Sent => {
                // A piece admitted past the isolate's total (see `tee_over`)
                // gives orphans their end: they are failed until the total is
                // back, so abandoned small tees cannot pile up. Not for a piece
                // that a waiting reader is about to take: it is in already, the
                // total comes back as the reader takes it, and an orphan failed
                // for it would be lost for nothing.
                let orphans = if admitted_starved {
                    Vec::new()
                } else {
                    let inner = branch.budget.inner.lock().unwrap();
                    pick_orphans(&inner, inner.used.saturating_sub(HTTP_TEE_ISOLATE_BYTES))
                };
                for orphan in orphans {
                    fail_tee_victim(service, &branch.budget, orphan, HTTP_TEE_ORPHAN_MESSAGE);
                }
                return HttpTeeSendOutcome::Sent;
            }
            Outcome::Closed => return HttpTeeSendOutcome::BranchClosed,
            Outcome::Terminated => return HttpTeeSendOutcome::SourceTerminated,
            Outcome::Over => {
                // Only the isolate's total is in the way (`Some(0)`: the tee is
                // within its own cap): orphans give way first, at once, without
                // the stall window. A tee over its own cap is not let in by
                // room in the isolate, so no orphan is failed for it. Checked and
                // picked under one lock, so the pick is for what the check saw.
                let orphans = {
                    let inner = branch.budget.inner.lock().unwrap();
                    if tee_over(&inner, branch, sibling, bytes) == Some(0) {
                        let over = inner
                            .used
                            .saturating_add(bytes)
                            .saturating_sub(HTTP_TEE_ISOLATE_BYTES);
                        pick_orphans(&inner, over)
                    } else {
                        Vec::new()
                    }
                };
                if !orphans.is_empty() {
                    for orphan in orphans {
                        fail_tee_victim(service, &branch.budget, orphan, HTTP_TEE_ORPHAN_MESSAGE);
                    }
                    continue;
                }
                // A reader taking anything from either branch restarts the window.
                let now = consumed();
                if now != seen {
                    seen = now;
                    idle_since = asyncrt::mono_ms();
                }
                let budget_now = branch.budget.consumed.load(Ordering::Acquire);
                if budget_now != budget_seen {
                    budget_seen = budget_now;
                    budget_idle_since = asyncrt::mono_ms();
                }
                let budget_idle = std::time::Duration::from_millis(
                    asyncrt::mono_ms().saturating_sub(budget_idle_since),
                );
                let window = branch.budget.stall;
                let idle =
                    std::time::Duration::from_millis(asyncrt::mono_ms().saturating_sub(idle_since));
                let stalled = idle >= window;
                // The pick is made, and acted on, in one critical section: only
                // while this tee is still over its own cap.
                let act = {
                    let mut inner = branch.budget.inner.lock().unwrap();
                    // Only a tee over its own cap may fail a copy: when the
                    // isolate alone is full the pump just waits.
                    let isolate_full = inner.used.saturating_add(bytes) > HTTP_TEE_ISOLATE_BYTES;
                    let mut victim = tee_over(&inner, branch, sibling, bytes)
                        .filter(|excess| *excess > 0)
                        .and_then(|excess| {
                            let candidates: Vec<_> = [branch, sibling]
                                .into_iter()
                                .filter(|candidate| {
                                    !candidate.counters.revoked.load(Ordering::Acquire)
                                })
                                .map(|candidate| TeeVictimCandidate {
                                    stream_id: candidate.stream_id,
                                    buffered: candidate.counters.buffered.load(Ordering::Acquire),
                                    starving: candidate.counters.waiting.load(Ordering::Acquire),
                                })
                                .collect();
                            choose_tee_victim(&candidates, excess, stalled)
                        });
                    // Nothing of this tee to fail, yet the isolate is full and has been
                    // still for a whole window: break the deadlock.
                    if victim.is_none() && isolate_full {
                        victim = break_isolate_deadlock(&mut inner, budget_idle, window);
                    }
                    victim
                };
                match act {
                    Some(victim) => {
                        fail_tee_victim(service, &branch.budget, victim, HTTP_TEE_SKEW_MESSAGE);
                        if victim == branch.stream_id {
                            return HttpTeeSendOutcome::BranchClosed;
                        }
                        idle_since = asyncrt::mono_ms();
                        budget_idle_since = asyncrt::mono_ms();
                    }
                    None => {
                        // Wait for a receive, a revocation or a consumer
                        // starting to wait, and look again when the stall
                        // window could have run out.
                        // The tee's victim rule runs on its own idle time and the
                        // breaker on the isolate's: wake for whichever comes first.
                        let remaining =
                            tee_wait_for(window, idle).min(tee_wait_for(window, budget_idle));
                        crate::asyncrt::select! {
                            _ = &mut room => {},
                            _ = crate::asyncrt::sleep(remaining) => {},
                            _ = futures_util::future::poll_fn(|context| termination.poll_reason(context)) => {},
                        }
                        if termination.reason() != HttpStreamTerminationReason::Live {
                            return HttpTeeSendOutcome::SourceTerminated;
                        }
                    }
                }
            }
        }
    }
}

/// The orphans to fail so that `over` bytes come back to the isolate's total:
/// largest first, only as many as needed, none when nothing is over. An orphan
/// is a copy nobody has read since its request ended; a copy a reader waits on
/// is never one.
fn pick_orphans(inner: &TeeBudgetInner, over: u64) -> Vec<u64> {
    if over == 0 {
        return Vec::new();
    }
    let mut orphans: Vec<(u64, u64)> = inner
        .branches
        .iter()
        .filter(|(_, counters)| {
            counters.orphaned.load(Ordering::Acquire)
                && counters.holders.load(Ordering::Acquire) == 0
                && !counters.waiting.load(Ordering::Acquire)
        })
        .map(|(id, counters)| (counters.buffered.load(Ordering::Acquire), *id))
        .filter(|(buffered, _)| *buffered > 0)
        .collect();
    orphans.sort_unstable_by_key(|(buffered, id)| (std::cmp::Reverse(*buffered), *id));
    let mut freed = 0;
    let mut picked = Vec::new();
    for (buffered, id) in orphans {
        if freed >= over {
            break;
        }
        freed += buffered;
        picked.push(id);
    }
    picked
}

/// Two cases let one tee's state touch another tee's copy, and no others.
/// The first: orphans (see `pick_orphans`) are failed first, at once, whenever
/// the isolate's total is all that stops a pump (its own tee is within its cap),
/// because their request is gone and nobody is known to want them. The second is the deadlock breaker below.
///
/// The deadlock breaker, the second case. Every tee in the isolate can sit under its own cap while together
/// they fill the isolate (three tees each reading one copy first, each holding
/// 21 MiB unread), and then every pump waits for a reader that waits for a pump.
/// When the isolate is full and nothing was taken from any branch of it for the
/// whole stall window (`budget_idle`), the unread copy holding the most bytes in
/// the isolate is failed, whichever request it belongs to. Only a copy nobody is
/// waiting on may be picked, and only one is failed per window; the caller
/// looks again afterwards.
fn break_isolate_deadlock(
    inner: &mut TeeBudgetInner,
    budget_idle: std::time::Duration,
    window: std::time::Duration,
) -> Option<u64> {
    if budget_idle < window {
        return None;
    }
    let now = asyncrt::mono_ms();
    if inner
        .last_break_ms
        .is_some_and(|at| now.saturating_sub(at) < window.as_millis() as u64)
    {
        return None;
    }
    let victim = inner
        .branches
        .iter()
        .filter(|(_, counters)| {
            counters.buffered.load(Ordering::Acquire) > 0
                && !counters.waiting.load(Ordering::Acquire)
        })
        .max_by_key(|(id, counters)| (counters.buffered.load(Ordering::Acquire), u64::MAX - **id))
        .map(|(id, _)| *id)?;
    inner.last_break_ms = Some(now);
    Some(victim)
}

/// Fail the victim a pump picked. The registry entry is replaced first, under
/// the registry lock, so no new lease can see the branch as available and read
/// data it holds; only then are its counters revoked and its bytes returned to
/// the budget. Done the other way round, a concurrent checkout in between could
/// complete a read of buffered data that should have been the skew error.
fn fail_tee_victim(
    service: &HttpStreamService,
    budget: &TeeSkewBudget,
    victim: u64,
    message: &str,
) {
    service.fail_tee_branch(victim, message.to_string());
    // The queue is cleared and poisoned whoever holds its receiver: a copy
    // handed back as a Response sits in a body that nobody polls while the
    // client's socket is full, and would otherwise keep every byte it holds.
    let queue = budget
        .inner
        .lock()
        .unwrap()
        .branches
        .get(&victim)
        .map(|counters| Arc::clone(&counters.queue));
    if let Some(queue) = queue {
        queue.fail(message.to_string());
    }
    budget.inner.lock().unwrap().revoke(victim);
    // A leased victim is not dropped, so nothing else wakes the pumps that wait
    // for the room its bytes just gave back.
    budget.room.notify_waiters();
}

/// How long a blocked pump sleeps before it looks again. Until the stall window
/// ends, until it ends (not shorter than 50 ms); once it has passed with no
/// victim, a whole window, because only a receive, a revocation or the end of
/// the source can change anything and each of them wakes the pump.
fn tee_wait_for(window: std::time::Duration, idle: std::time::Duration) -> std::time::Duration {
    if idle >= window {
        window
    } else {
        (window - idle).max(std::time::Duration::from_millis(50))
    }
}

/// Whether sending `bytes` to `branch` would take its tee over a cap, and if
/// so by how much over the tee's own cap: `Some(0)` when only the isolate's
/// total is full (the pump just waits), `Some(n)` when the tee holds `n` bytes
/// more than it may. `None` when it fits. The budget lock is held by the caller.
fn tee_over(
    inner: &TeeBudgetInner,
    branch: &HttpTeeBranch,
    sibling: &HttpTeeBranch,
    bytes: u64,
) -> Option<u64> {
    let held = branch
        .counters
        .buffered
        .load(Ordering::Acquire)
        .saturating_add(sibling.counters.buffered.load(Ordering::Acquire));
    // A piece goes in whatever the caps say when its tee holds almost nothing
    // (at most one piece) or its reader waits on an empty queue: a slow
    // download cannot throttle other tees, and a ready reader never waits. This
    // is also what lets the starved reader's piece in when the lagging copy has
    // just filled the tee's own cap. Each such tee overshoots by at most one piece
    // per copy, but that is not bounded per isolate: any number of live tees
    // may each hold a piece. Orphans are failed to bring the total back (see
    // `pick_orphans`); tees of live requests are not, so a live request that
    // makes very many tees can push the total far past the cap.
    let piece = bytes <= HTTP_TEE_PIECE_BYTES as u64;
    let reader_starved = branch.counters.waiting.load(Ordering::Acquire)
        && branch.counters.buffered.load(Ordering::Acquire) == 0;
    if piece && (reader_starved || held <= HTTP_TEE_PIECE_BYTES as u64) {
        return None;
    }
    let tee_excess = held
        .saturating_add(bytes)
        .saturating_sub(HTTP_TEE_MAX_SKEW_BYTES);
    let isolate_full = inner.used.saturating_add(bytes) > HTTP_TEE_ISOLATE_BYTES;
    (tee_excess > 0 || isolate_full).then_some(tee_excess)
}

/// The most a tee queues as one item. A larger chunk from the source is cut
/// into pieces of this size, each sent through the ordinary path, so the same
/// caps, victim rule and deadlock breaker apply to a 100 MiB chunk as to
/// sixteen kilobytes at a time. The pieces are slices of the chunk, shared by
/// both branches: no byte is copied for the second one. A slice keeps its whole
/// chunk's allocation alive until every piece of it is dropped, so real memory
/// can exceed what is charged by at most one chunk per tee copy (two per tee):
/// the queue is first-in first-out, so only the oldest chunk a branch still
/// holds can be partly read, and every later one is charged in full. The bound
/// is per tee, not per isolate, and is not accounted: celld's sources send small
/// chunks (network reads, 64 KiB pieces from JS), so it stays small.
const HTTP_TEE_PIECE_BYTES: usize = 1 << 20;

/// Send one chunk or error to both branches, in pieces of at most
/// [`HTTP_TEE_PIECE_BYTES`]. `None` when the source ended while the pump waited
/// for room: its live branches then end with the termination's error, not with
/// a clean end after a short body. Otherwise whether each branch took all of it.
/// Chunk boundaries are not kept: a consumer of a byte stream sees the same
/// bytes in other pieces.
async fn fan_out_http_tee_item(
    service: &Arc<HttpStreamService>,
    first: &HttpTeeBranch,
    second: &HttpTeeBranch,
    source_id: u64,
    item: Result<Vec<u8>, String>,
    termination: &HttpStreamTermination,
) -> Option<(bool, bool)> {
    let mut rest = match item {
        Ok(bytes) => bytes::Bytes::from(bytes),
        Err(error) => {
            return fan_out_http_tee_piece(
                service,
                first,
                second,
                source_id,
                Err(error),
                termination,
            )
            .await
        }
    };
    let (mut first_alive, mut second_alive) = (true, true);
    loop {
        let piece = if rest.len() > HTTP_TEE_PIECE_BYTES {
            rest.split_to(HTTP_TEE_PIECE_BYTES)
        } else {
            std::mem::take(&mut rest)
        };
        let (sent_first, sent_second) =
            fan_out_http_tee_piece(service, first, second, source_id, Ok(piece), termination)
                .await?;
        first_alive &= sent_first;
        second_alive &= sent_second;
        if rest.is_empty() || (!first_alive && !second_alive) {
            return Some((first_alive, second_alive));
        }
    }
}

async fn fan_out_http_tee_piece(
    service: &Arc<HttpStreamService>,
    first: &HttpTeeBranch,
    second: &HttpTeeBranch,
    source_id: u64,
    item: TeeItem,
    termination: &HttpStreamTermination,
) -> Option<(bool, bool)> {
    let sent_first = send_http_tee_item(service, first, second, item.clone(), termination).await;
    if sent_first == HttpTeeSendOutcome::SourceTerminated {
        end_tee_branches(first, second, source_id, termination);
        return None;
    }
    let sent_second = send_http_tee_item(service, second, first, item, termination).await;
    if sent_second == HttpTeeSendOutcome::SourceTerminated {
        end_tee_branches(first, second, source_id, termination);
        return None;
    }
    Some((
        sent_first == HttpTeeSendOutcome::Sent,
        sent_second == HttpTeeSendOutcome::Sent,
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
    let item: TeeItem = Err(error.to_string());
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
    let (tx1, rx1, counters1) = tee_channel();
    let (tx2, rx2, counters2) = tee_channel();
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
                // An empty chunk carries nothing for either branch, and charged
                // as the floor it would make a tee that holds exactly its cap
                // wait out the stall window for it.
                HttpTransferredEvent::Chunk(bytes) if bytes.is_empty() => {
                    // A source that is always ready with empty chunks never
                    // returns to the runtime otherwise.
                    tokio::task::consume_budget().await;
                }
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

/// [`register_body_stream`] for a body whose message stated its length, which a
/// call that passes the body on sends it with.
pub fn register_body_stream_of_length(
    stream: HttpChunkStream,
    stated_length: Option<u64>,
) -> Result<u64, String> {
    let id = register_body_stream(stream)?;
    if let Some(entry) = http_stream_service()
        .state
        .lock()
        .unwrap()
        .sources
        .get_mut(&id)
    {
        entry.stated_length = stated_length;
    }
    Ok(id)
}

/// The length that the message of a registered body stated, if it did.
pub fn stated_length_of(stream_id: u64) -> Option<u64> {
    http_stream_service()
        .state
        .lock()
        .unwrap()
        .sources
        .get(&stream_id)
        .and_then(|entry| entry.stated_length)
}

#[cfg(test)]
mod tee_budget_tests {
    use super::*;
    use futures_util::FutureExt as _;

    const MIB: usize = 1 << 20;
    /// The stall window the tests run with.
    const WINDOW: std::time::Duration = std::time::Duration::from_millis(1000);

    /// The stall window of a test that must never reach it: the whole suite runs
    /// on a shared, loaded machine, so what such a test asserts is that the pump
    /// did not wait for the window, which a window this long makes plain
    /// whatever the scheduling does.
    const WIDE_WINDOW: std::time::Duration = std::time::Duration::from_secs(20);

    /// A budget with the test window; every test has its own, so the windows of
    /// tests running in parallel never touch each other.
    fn test_budget() -> Arc<TeeSkewBudget> {
        Arc::new(TeeSkewBudget::with_stall(WINDOW))
    }

    /// A budget whose window a pump is not expected to wait out.
    fn wide_budget() -> Arc<TeeSkewBudget> {
        Arc::new(TeeSkewBudget::with_stall(WIDE_WINDOW))
    }

    /// A branch registered with `budget`, as `prepare_http_stream_tee` does,
    /// without a registry entry.
    fn branch(budget: &Arc<TeeSkewBudget>, id: u64) -> (HttpTeeBranch, TeeBranchState) {
        let (sender, receiver, counters) = tee_channel();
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

    /// A send to `branch` of a tee whose other branch is `sibling`.
    fn send_to<'a>(
        branch: &'a HttpTeeBranch,
        sibling: &'a HttpTeeBranch,
        item: Result<Vec<u8>, String>,
    ) -> impl std::future::Future<Output = HttpTeeSendOutcome> + 'a {
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        async move {
            send_http_tee_item(
                &service,
                branch,
                sibling,
                item.map(bytes::Bytes::from),
                &termination,
            )
            .await
        }
    }

    /// A send to `branch` of a tee whose other branch is `sibling`, with the
    /// caller's service (so failing a victim finds its registry).
    fn send_http_tee_item_for_test<'a>(
        service: &'a Arc<HttpStreamService>,
        branch: &'a HttpTeeBranch,
        sibling: &'a HttpTeeBranch,
        item: Result<Vec<u8>, String>,
    ) -> impl std::future::Future<Output = HttpTeeSendOutcome> + 'a {
        let termination = HttpStreamTermination::new();
        async move {
            send_http_tee_item(
                service,
                branch,
                sibling,
                item.map(bytes::Bytes::from),
                &termination,
            )
            .await
        }
    }

    /// A send to a branch whose sibling is of no interest.
    fn send(
        branch: &HttpTeeBranch,
        item: Result<Vec<u8>, String>,
    ) -> impl std::future::Future<Output = HttpTeeSendOutcome> + '_ {
        let (sender, _receiver, counters) = tee_channel();
        let sibling = HttpTeeBranch {
            sender,
            stream_id: u64::MAX,
            counters,
            budget: Arc::clone(&branch.budget),
        };
        async move { send_to(branch, &sibling, item).await }
    }

    fn used(budget: &TeeSkewBudget) -> u64 {
        budget.inner.lock().unwrap().used
    }

    fn held(stream_id: u64, buffered: u64) -> TeeVictimCandidate {
        TeeVictimCandidate {
            stream_id,
            buffered,
            starving: false,
        }
    }

    fn starving(stream_id: u64) -> TeeVictimCandidate {
        TeeVictimCandidate {
            stream_id,
            buffered: 0,
            starving: true,
        }
    }

    /// Fill `branch` with `mebibytes` of one-MiB chunks.
    fn fill(branch: &HttpTeeBranch, mebibytes: usize) {
        for _ in 0..mebibytes {
            assert_eq!(
                send(branch, Ok(vec![0; MIB])).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
        }
    }

    /// An empty chunk is not free: a source that never stops sending them
    /// would fill a slow branch's queue, so each costs a floor and the pump
    /// stops at the cap, waiting for room, instead of queueing without end.
    #[tokio::test]
    async fn empty_chunks_are_charged_and_the_pump_waits_at_the_cap() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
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
        assert!(slow_state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
    }

    /// A chunk far over the cap is cut into pieces and reaches both readers
    /// whole when they read, however it is split.
    #[tokio::test]
    async fn a_100_mib_chunk_is_delivered_whole_to_both_readers() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, mut a_state) = branch(&budget, 1);
        let (b, mut b_state) = branch(&budget, 2);
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        let size = 100 * MIB;
        let (sent, got_a, got_b) = tokio::join!(
            fan_out_http_tee_item(&service, &a, &b, 7, Ok(vec![3; size]), &termination),
            read_bytes(&mut a_state, size),
            read_bytes(&mut b_state, size),
        );
        assert_eq!(sent, Some((true, true)));
        assert_eq!((got_a, got_b), (size, size));
        assert_eq!(used(&budget), 0);
    }

    /// Read `branch` until `total` bytes came, in whatever pieces.
    async fn read_bytes(state: &mut TeeBranchState, total: usize) -> usize {
        let mut got = 0;
        while got < total {
            match state.recv().await {
                Some(Ok(bytes)) => got += bytes.len(),
                other => panic!("the branch ended early after {got} bytes: {other:?}"),
            }
        }
        got
    }

    #[test]
    fn an_item_costs_its_length_and_an_empty_one_the_floor() {
        assert_eq!(
            tee_item_cost(&Ok(bytes::Bytes::new())),
            HTTP_TEE_ITEM_FLOOR_BYTES
        );
        assert_eq!(
            tee_item_cost(&Err(String::new())),
            HTTP_TEE_ITEM_FLOOR_BYTES
        );
        assert_eq!(tee_item_cost(&Ok(bytes::Bytes::from(vec![0; 14]))), 14);
        assert_eq!(tee_item_cost(&Ok(bytes::Bytes::from(vec![0; 4096]))), 4096);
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

    /// Backpressure is the rule: past the cap the pump waits, and goes on as
    /// soon as the slow reader takes a chunk. Nothing is failed.
    #[tokio::test]
    async fn a_slow_reader_makes_the_pump_wait_instead_of_failing() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (slow, mut slow_state) = branch(&budget, 1);
        let (fast, _fast_state) = branch(&budget, 2);
        fill(&slow, 32);
        let mut waiting = std::pin::pin!(send_to(&fast, &slow, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert!(slow_state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
        assert!(!slow.counters.revoked.load(Ordering::Acquire));
    }

    /// A reader that pauses for less than the stall window, with its sibling's
    /// reader starved the whole time, loses nothing: the pump waits, and the
    /// copy is intact when the reader comes back.
    #[tokio::test]
    async fn a_reader_that_pauses_inside_the_window_keeps_its_copy() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (paused, mut paused_state) = branch(&budget, 1);
        let (fast, _fast_state) = branch(&budget, 2);
        fast.counters.waiting.store(true, Ordering::Release);
        fill(&paused, 32);
        let mut waiting = std::pin::pin!(send_to(&paused, &fast, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        // A pause well inside the window.
        let pause = crate::asyncrt::timeout(WINDOW / 5, &mut waiting).await;
        assert!(pause.is_err(), "the pump went on during the pause");
        assert!(!paused.counters.revoked.load(Ordering::Acquire));
        assert!(paused_state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
        assert!(!paused.counters.revoked.load(Ordering::Acquire));
    }

    /// A copy nobody reads is failed once nothing was taken from the tee for the
    /// stall window while the other reader starves: the deadlock is broken, just
    /// later. Its bytes go back in the same step.
    #[tokio::test]
    async fn a_copy_nobody_reads_is_failed_after_the_window() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (unread, unread_state) = branch(&budget, 1);
        let (reader, _reader_state) = branch(&budget, 2);
        reader.counters.waiting.store(true, Ordering::Release);
        fill(&unread, 32);
        let started = crate::asyncrt::mono_ms();
        // The send to the lagging copy waits, then fails that copy: its
        // sibling's reader is starved and nothing was taken for the window.
        let outcome =
            crate::asyncrt::timeout(WINDOW * 5, send_to(&unread, &reader, Ok(vec![0; MIB])))
                .await
                .expect("the pump never broke the deadlock");
        assert_eq!(outcome, HttpTeeSendOutcome::BranchClosed);
        assert!(
            crate::asyncrt::mono_ms() - started >= WINDOW.as_millis() as u64,
            "failed before the window"
        );
        assert!(unread.counters.revoked.load(Ordering::Acquire));
        assert_eq!(used(&budget), 0);
        // Nothing the failed branch does afterwards moves the total again.
        unread_state.received(&Ok(bytes::Bytes::from(vec![0; MIB])));
        assert_eq!(used(&budget), 0);
        assert_eq!(
            send(&unread, Ok(vec![0; MIB])).now_or_never(),
            Some(HttpTeeSendOutcome::BranchClosed)
        );
        drop(unread_state);
        assert_eq!(used(&budget), 0);
    }

    /// A branch alone over the cap waits for its own consumer: there is no
    /// starved sibling to hold off, so nothing is failed and nothing is queued.
    #[tokio::test]
    async fn a_lone_branch_over_the_cap_waits_for_its_consumer() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (only, mut state) = branch(&budget, 1);
        fill(&only, 32);
        let mut waiting = std::pin::pin!(send(&only, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert!(state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
        assert!(!only.counters.revoked.load(Ordering::Acquire));
    }

    /// One tee cannot hold more than its own cap, whatever room the isolate has.
    #[tokio::test]
    async fn one_tee_cannot_hold_more_than_32_mib() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, mut a_state) = branch(&budget, 1);
        let (b, _b_state) = branch(&budget, 2);
        fill(&a, 20);
        fill(&b, 12);
        assert_eq!(used(&budget), 32 * MIB as u64);
        assert!(HTTP_TEE_ISOLATE_BYTES > used(&budget) + MIB as u64);
        let mut waiting = std::pin::pin!(send_to(&b, &a, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert!(a_state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
    }

    /// Two tees can sit at their cap together, and then a third waits: the
    /// isolate's total is the memory bound, shared by every request in it.
    #[tokio::test]
    async fn tees_of_one_isolate_share_one_total() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a1, _a1_state) = branch(&budget, 1);
        let (b1, mut b1_state) = branch(&budget, 3);
        let (c1, _c1_state) = branch(&budget, 5);
        let (c2, _c2_state) = branch(&budget, 6);
        // The third tee holds more than a piece, so it has no way in when the
        // isolate is full (a tee holding almost nothing does: see
        // `a_tee_holding_almost_nothing_is_admitted_to_a_full_isolate`).
        fill(&c1, 2);
        fill(&a1, 32);
        fill(&b1, 30);
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
        let mut waiting = std::pin::pin!(send_to(&c1, &c2, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert!(b1_state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
    }

    /// One request's tee with a stuck reader fills its own cap and no more: the
    /// other request's tees, with their readers starved on a full isolate, have
    /// no copy of theirs failed for it inside the stall window, and they finish
    /// when room frees. (Past the window only the deadlock breaker may act, on
    /// the isolate's biggest unread copy: see the breaker tests.)
    #[tokio::test]
    async fn a_stuck_tee_does_not_fail_another_tees_copies_inside_the_window() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (stuck_a, mut stuck_a_state) = branch(&budget, 1);
        let (stuck_b, _stuck_b_state) = branch(&budget, 2);
        let (full_a, _full_a_state) = branch(&budget, 3);
        let (reader, _reader_state) = branch(&budget, 4);
        let (sibling, _sibling_state) = branch(&budget, 5);
        // This tee holds a little, and two other tees sit at their cap, so the
        // isolate is full.
        fill(&sibling, 2);
        fill(&stuck_a, 32);
        fill(&full_a, 30);
        let mut waiting = std::pin::pin!(send_to(&reader, &sibling, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        // Inside the stall window nothing of the other tees is failed (only the
        // isolate-wide deadlock breaker may act, after a whole idle window).
        let outcome = crate::asyncrt::timeout(WINDOW / 2, &mut waiting).await;
        assert!(
            outcome.is_err(),
            "the pump went on at another tee's expense"
        );
        assert!(!stuck_a.counters.revoked.load(Ordering::Acquire));
        assert!(!full_a.counters.revoked.load(Ordering::Acquire));
        // Room frees when a reader of the isolate takes a chunk, and the pump
        // finishes.
        let _ = &stuck_b;
        assert!(stuck_a_state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::Sent);
    }

    /// A consumer that starts waiting wakes a pump that has already sat out the
    /// stall window with nobody starved: the copy is failed at once, not a
    /// whole window later when the pump's sleep would have ended.
    #[tokio::test]
    async fn a_consumer_that_starts_waiting_wakes_the_pump() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (unread, _unread_state) = branch(&budget, 1);
        let (reader, mut reader_state) = branch(&budget, 2);
        fill(&unread, 32);
        let mut waiting = std::pin::pin!(send_to(&unread, &reader, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        // Past the window, with nobody starved: the pump sleeps a whole window.
        let early = crate::asyncrt::timeout(WINDOW + WINDOW / 2, &mut waiting).await;
        assert!(early.is_err(), "the pump went on with nobody starved");
        assert!(!unread.counters.revoked.load(Ordering::Acquire));
        let mut read = std::pin::pin!(reader_state.recv());
        assert!(read.as_mut().now_or_never().is_none());
        assert!(reader.counters.waiting.load(Ordering::Acquire));
        // Without the wake-up this would take until the pump's sleep ends, half
        // a window from now.
        let outcome = crate::asyncrt::timeout(WINDOW / 5, waiting).await;
        assert!(matches!(outcome, Ok(HttpTeeSendOutcome::BranchClosed)));
        assert!(unread.counters.revoked.load(Ordering::Acquire));
    }

    /// Two budgets are two totals.
    #[tokio::test]
    async fn separate_budgets_do_not_share_their_totals() {
        let first = test_budget();
        let second = test_budget();
        let (a, _a_state) = branch(&first, 1);
        let (b, _b_state) = branch(&second, 1);
        fill(&a, 30);
        fill(&b, 30);
        assert_eq!(used(&first), 30 * MIB as u64);
        assert_eq!(used(&second), 30 * MIB as u64);
    }

    #[test]
    fn nothing_fails_while_nobody_is_starved() {
        let candidates = [held(1, 30 << 20), held(2, 1 << 20)];
        assert_eq!(choose_tee_victim(&candidates, 1 << 20, false), None);
        assert_eq!(choose_tee_victim(&candidates, 1 << 20, true), None);
    }

    /// Before the window nothing fails, whoever is starved.
    #[test]
    fn nothing_fails_before_the_window() {
        let candidates = [held(1, 30 << 20), starving(2)];
        assert_eq!(choose_tee_victim(&candidates, 1 << 20, false), None);
        assert_eq!(choose_tee_victim(&candidates, 1 << 20, true), Some(1));
    }

    /// A copy is failed only when removing it brings its tee under the cap.
    #[test]
    fn a_copy_that_cannot_free_enough_is_never_failed() {
        let candidates = [held(1, 1 << 20), starving(2)];
        assert_eq!(choose_tee_victim(&candidates, 8 << 20, true), None);
        assert_eq!(choose_tee_victim(&candidates, 1 << 20, true), Some(1));
        assert_eq!(choose_tee_victim(&[], 1, true), None);
    }

    /// Equal holdings are broken by the stream id, whatever order they come in.
    #[test]
    fn equal_holdings_are_broken_by_stream_id() {
        for order in [[3, 5], [5, 3]] {
            let mut candidates: Vec<_> = order.into_iter().map(|id| held(id, 4096)).collect();
            candidates.push(starving(9));
            assert_eq!(
                choose_tee_victim(&candidates, 1, true),
                Some(3),
                "{order:?}"
            );
        }
    }

    /// When a tee's own source is cut off, a live branch gets the error after
    /// the bytes it holds, and taking it gives back exactly what was charged.
    #[tokio::test]
    async fn a_terminal_error_is_charged_and_released_like_any_item() {
        let budget = test_budget();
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
        assert!(revoked.sender.send(Ok(bytes::Bytes::new())).is_ok());
        assert_eq!(used(&budget), 0, "a revoked branch is charged nothing");
    }

    /// A source that ends while the pump waits for room ends its branches with
    /// the termination's error, not with a clean end after a short body.
    #[tokio::test]
    async fn a_source_cut_off_while_the_pump_waits_ends_its_branches_loudly() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (unread, _unread_state) = branch(&budget, 1);
        let (live, mut live_state) = branch(&budget, 2);
        fill(&unread, 32);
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
        let budget = test_budget();
        let (a, mut a_state) = branch(&budget, 1);
        let (b, _b_state) = branch(&budget, 2);
        let termination = HttpStreamTermination::new();
        termination.commit(HttpStreamTerminationReason::Finished);
        end_tee_branches(&a, &b, 7, &termination);
        assert!(a_state.recv().now_or_never().is_none());
    }

    /// Taking an empty chunk is a read: the tee's readers have not gone quiet.
    #[tokio::test]
    async fn taking_an_empty_chunk_counts_as_reading() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, mut a_state) = branch(&budget, 1);
        assert_eq!(
            send(&a, Ok(Vec::new())).now_or_never(),
            Some(HttpTeeSendOutcome::Sent)
        );
        assert_eq!(a.counters.consumed.load(Ordering::Acquire), 0);
        assert!(matches!(a_state.recv().await, Some(Ok(bytes)) if bytes.is_empty()));
        assert_eq!(a.counters.consumed.load(Ordering::Acquire), 1);
    }

    /// A queued chunk that records, when it is freed, whether the registry lock
    /// was held by the thread freeing it.
    struct LockProbe {
        service: Arc<HttpStreamService>,
        freed: Arc<std::sync::atomic::AtomicBool>,
        held: Arc<std::sync::atomic::AtomicBool>,
    }

    impl AsRef<[u8]> for LockProbe {
        fn as_ref(&self) -> &[u8] {
            &[0; 16]
        }
    }

    impl Drop for LockProbe {
        fn drop(&mut self) {
            self.freed.store(true, Ordering::SeqCst);
            self.held
                .store(self.service.state.try_lock().is_err(), Ordering::SeqCst);
        }
    }

    /// Failing an available branch frees its queue after the registry lock is
    /// released: a queue of up to the whole budget is not dropped while every
    /// other stream operation waits on that lock.
    #[tokio::test]
    async fn failing_an_available_branch_frees_its_queue_outside_the_registry_lock() {
        crate::asyncrt::install_test_host_runtime();
        let service = Arc::new(HttpStreamService::default());
        let budget = test_budget();
        let (handle, state) = branch(&budget, 9_999_001);
        let id = 9_999_001;
        {
            let mut registry = service.state.lock().unwrap();
            registry.sources.insert(
                id,
                HttpStreamEntry::new(1, u64::MAX, HttpStreamSource::TeeBranch(state)),
            );
        }
        let freed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let held = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probe = LockProbe {
            service: service.clone(),
            freed: freed.clone(),
            held: held.clone(),
        };
        handle
            .sender
            .send(Ok(bytes::Bytes::from_owner(probe)))
            .unwrap();
        service.fail_tee_branch(id, HTTP_TEE_SKEW_MESSAGE.to_string());
        assert!(freed.load(Ordering::SeqCst), "the queue was not freed");
        assert!(
            !held.load(Ordering::SeqCst),
            "the branch's queue was freed under the registry lock"
        );
    }

    /// When other tees fill the isolate, a tee under its own cap with a reader
    /// that has gone quiet is not failed for it, however long it waits: past a
    /// whole window only the deadlock breaker acts, on the biggest unread copy
    /// of the isolate (one per window), never on this tee's own copies.
    #[tokio::test]
    async fn a_full_isolate_alone_never_fails_a_tees_own_copy() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, _a_state) = branch(&budget, 1);
        let (b, _b_state) = branch(&budget, 2);
        let (mine, _mine_state) = branch(&budget, 3);
        let (reader, _reader_state) = branch(&budget, 4);
        // This tee holds 2 MiB, far under its cap, and a reader of it goes quiet.
        fill(&mine, 2);
        fill(&a, 32);
        fill(&b, 30);
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
        let mut waiting = std::pin::pin!(send_to(&reader, &mine, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        // Past a full window (and the breaker's one copy) and into the next one.
        let outcome = crate::asyncrt::timeout(WINDOW + WINDOW / 2, &mut waiting).await;
        let revoked = |branch: &HttpTeeBranch| branch.counters.revoked.load(Ordering::Acquire);
        assert!(!revoked(&mine), "this tee's own copy was failed");
        assert!(!revoked(&reader), "this tee's reader copy was failed");
        assert_eq!(
            usize::from(revoked(&a)) + usize::from(revoked(&b)),
            1,
            "the breaker fails exactly one copy of the others per window"
        );
        // That copy's room let the pump go on.
        assert!(matches!(outcome, Ok(HttpTeeSendOutcome::Sent)));
    }

    /// Three tees, each reading one copy first, each holding about 21 MiB unread:
    /// every tee is under its own cap and together they fill the isolate. After
    /// the stall window with nothing taken anywhere, the unread copy holding the
    /// most is failed, and the pumps go on.
    #[tokio::test]
    async fn three_read_first_tees_that_fill_the_isolate_lose_one_copy_after_the_window() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let mut unread = Vec::new();
        let mut readers = Vec::new();
        for tee in 0..3_u64 {
            let (u, u_state) = branch(&budget, 10 + tee * 2);
            let (r, r_state) = branch(&budget, 11 + tee * 2);
            r.counters.waiting.store(true, Ordering::Release);
            fill(&u, 21);
            unread.push((u, u_state));
            readers.push((r, r_state));
        }
        assert_eq!(used(&budget), 63 * MIB as u64);
        let started = crate::asyncrt::mono_ms();
        // The first tee's pump needs 2 MiB more than the isolate has.
        let outcome = crate::asyncrt::timeout(
            WINDOW * 6,
            send_to(&readers[0].0, &unread[0].0, Ok(vec![0; 2 * MIB])),
        )
        .await
        .expect("the isolate deadlocked");
        assert_eq!(outcome, HttpTeeSendOutcome::Sent);
        assert!(crate::asyncrt::mono_ms() - started >= WINDOW.as_millis() as u64);
        let failed = unread
            .iter()
            .filter(|(copy, _)| copy.counters.revoked.load(Ordering::Acquire))
            .count();
        assert_eq!(failed, 1, "one copy fails per window");
        // The other tees' pumps now fit.
        assert_eq!(
            send_to(&readers[1].0, &unread[1].0, Ok(vec![0; 2 * MIB])).now_or_never(),
            Some(HttpTeeSendOutcome::Sent)
        );
    }

    /// The breaker runs on the isolate's idle time, not the tee's: a pump whose
    /// own tee has been quiet for a whole window, while another tee's reader took
    /// something halfway through it, wakes when the isolate's window ends (one
    /// and a half windows in), not a whole window after its own (two windows in).
    /// The window is long enough that scheduling delays on a loaded machine stay
    /// well inside the gap between those two moments.
    #[tokio::test]
    async fn the_breaker_sleeps_until_the_isolates_window_ends_not_the_tees() {
        crate::asyncrt::install_test_host_runtime();
        let window = std::time::Duration::from_secs(6);
        let budget = Arc::new(TeeSkewBudget::with_stall(window));
        let mut tees = Vec::new();
        for tee in 0..3_u64 {
            let (u, u_state) = branch(&budget, 10 + tee * 2);
            let (r, r_state) = branch(&budget, 11 + tee * 2);
            fill(&u, 21);
            tees.push((u, u_state, r, r_state));
        }
        let (bystander, mut bystander_state) = branch(&budget, 30);
        fill(&bystander, 1);
        assert_eq!(used(&budget), 64 * MIB as u64);
        let started = crate::asyncrt::mono_ms();
        let mut waiting = std::pin::pin!(send_to(&tees[0].2, &tees[0].0, Ok(vec![0; 2 * MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        // Halfway through the window another tee's reader takes something, which
        // restarts the isolate's window and not this tee's.
        let early = crate::asyncrt::timeout(window / 2, &mut waiting).await;
        assert!(early.is_err());
        assert!(bystander_state.recv().now_or_never().is_some());
        let outcome = crate::asyncrt::timeout(window * 2, &mut waiting)
            .await
            .expect("the isolate deadlocked");
        assert_eq!(outcome, HttpTeeSendOutcome::Sent);
        let elapsed = crate::asyncrt::mono_ms() - started;
        let window_ms = window.as_millis() as u64;
        assert!(
            elapsed < window_ms * 37 / 20,
            "the breaker fired a window late: {elapsed} ms"
        );
        assert!(elapsed >= window_ms * 14 / 10);
    }

    /// A receive wakes a pump that waits for room, whichever thread takes it, and
    /// one that lands between a pump's check and its wait is not lost either: the
    /// pump registers for the wake-up before it looks. The stall window is long,
    /// so a pump that is not woken by the receive sleeps past the test's bound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn room_freed_while_a_pump_checks_is_never_missed() {
        crate::asyncrt::install_test_host_runtime();
        let bound = std::time::Duration::from_secs(5);
        for round in 0..200 {
            let budget = Arc::new(TeeSkewBudget::with_stall(std::time::Duration::from_secs(
                30,
            )));
            let (a, mut a_state) = branch(&budget, 1);
            let (b, _b_state) = branch(&budget, 2);
            fill(&a, 32);
            let mut waiting = std::pin::pin!(send_to(&b, &a, Ok(vec![0; MIB])));
            let parked = round % 2 == 0;
            if parked {
                // The pump has looked and is asleep when the room is freed.
                assert!(waiting.as_mut().now_or_never().is_none());
            }
            // Taken without a read future, so no holder is dropped, and the branch
            // outlives the pump (its drop wakes pumps too): the only wake-up the
            // pump can get is the receive's own.
            let freer = crate::asyncrt::spawn(async move {
                tokio::task::yield_now().await;
                futures_util::future::poll_fn(|context| a_state.poll_item(context)).now_or_never();
                a_state
            });
            let outcome = crate::asyncrt::timeout(bound, &mut waiting)
                .await
                .expect("a pump slept through the room that freed");
            assert_eq!(outcome, HttpTeeSendOutcome::Sent);
            drop(freer.await);
        }
    }

    /// A source that ended while the pump waited publishes nothing, even when
    /// the room it waited for frees up at the same moment.
    #[tokio::test]
    async fn an_expired_source_publishes_nothing_when_room_frees() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, mut a_state) = branch(&budget, 1);
        let (b, _b_state) = branch(&budget, 2);
        fill(&a, 32);
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        let mut waiting = std::pin::pin!(send_http_tee_item(
            &service,
            &b,
            &a,
            Ok(vec![0; MIB].into()),
            &termination
        ));
        assert!(waiting.as_mut().now_or_never().is_none());
        // The source ends without waking the pump, and room frees.
        termination.commit(HttpStreamTerminationReason::Skewed);
        assert!(a_state.recv().now_or_never().is_some());
        assert_eq!(waiting.await, HttpTeeSendOutcome::SourceTerminated);
        assert_eq!(
            used(&budget),
            31 * MIB as u64,
            "a chunk of the ended source was queued"
        );
    }

    /// A branch stream that is dropped is not a reader waiting for bytes.
    #[test]
    fn a_dropped_branch_stream_is_not_a_waiting_reader() {
        use futures_util::StreamExt as _;
        let budget = test_budget();
        let (_a, state) = branch(&budget, 1);
        let counters = Arc::clone(&state.counters);
        let mut stream = TeeBranchStream::new(state);
        assert!(stream.next().now_or_never().is_none());
        assert!(counters.waiting.load(Ordering::Acquire));
        drop(stream);
        assert!(!counters.waiting.load(Ordering::Acquire));
    }

    /// Past the stall window a blocked pump sleeps a whole window, not 50 ms.
    #[test]
    fn a_pump_past_the_window_does_not_poll() {
        let window = std::time::Duration::from_secs(30);
        assert_eq!(
            tee_wait_for(window, std::time::Duration::from_secs(40)),
            window
        );
        assert_eq!(tee_wait_for(window, window), window);
        assert_eq!(
            tee_wait_for(window, std::time::Duration::from_millis(29_990)),
            std::time::Duration::from_millis(50)
        );
    }

    /// A 100 MiB chunk on a tee whose readers are paused holds at most the tee's
    /// cap, never holds up another tee, and fails nothing however long the
    /// readers pause (nobody is starved), past a whole window and more.
    #[tokio::test]
    async fn a_big_chunk_on_a_paused_tee_never_holds_up_another_tee() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, mut a_state) = branch(&budget, 1);
        let (b, mut b_state) = branch(&budget, 2);
        let (other, mut other_state) = branch(&budget, 3);
        let (other_sibling, _other_sibling_state) = branch(&budget, 4);
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        let mut big = std::pin::pin!(fan_out_http_tee_item(
            &service,
            &a,
            &b,
            7,
            Ok(vec![0; 100 * MIB]),
            &termination,
        ));
        let paused = crate::asyncrt::timeout(WINDOW * 2 + WINDOW / 2, &mut big).await;
        assert!(paused.is_err(), "the chunk was placed or given up");
        assert!(!a.counters.revoked.load(Ordering::Acquire));
        assert!(!b.counters.revoked.load(Ordering::Acquire));
        assert_eq!(
            used(&budget),
            HTTP_TEE_MAX_SKEW_BYTES,
            "held at the tee's cap"
        );
        // Another tee sends and is read without waiting.
        assert_eq!(
            send_to(&other, &other_sibling, Ok(vec![0; MIB])).now_or_never(),
            Some(HttpTeeSendOutcome::Sent)
        );
        assert!(matches!(other_state.recv().await, Some(Ok(bytes)) if bytes.len() == MIB));
        // The readers come back and the chunk arrives whole.
        let size = 100 * MIB;
        let (sent, got_a, got_b) = tokio::join!(
            &mut big,
            read_bytes(&mut a_state, size),
            read_bytes(&mut b_state, size),
        );
        assert_eq!(sent, Some((true, true)));
        assert_eq!((got_a, got_b), (size, size));
    }

    /// Read-one-branch-first with 20 MiB chunks behaves as with small ones: the
    /// first chunk goes through, the second waits behind the unread copy, and
    /// after the window only that stalled copy fails, never the branch that is
    /// being read, which still gets every byte.
    #[tokio::test]
    async fn read_one_branch_first_with_big_chunks_fails_only_the_unread_copy() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (read, mut read_state) = branch(&budget, 1);
        let (unread, _unread_state) = branch(&budget, 2);
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        let started = crate::asyncrt::mono_ms();
        let producer = async {
            let first = fan_out_http_tee_item(
                &service,
                &read,
                &unread,
                7,
                Ok(vec![0; 20 * MIB]),
                &termination,
            )
            .await;
            // The unread copy now holds 20 MiB; the reader waits for more.
            let second = fan_out_http_tee_item(
                &service,
                &read,
                &unread,
                7,
                Ok(vec![1; 20 * MIB]),
                &termination,
            )
            .await;
            (first, second)
        };
        let ((first, second), got) = tokio::join!(producer, read_bytes(&mut read_state, 40 * MIB));
        assert_eq!(first, Some((true, true)));
        assert_eq!(second, Some((true, false)), "only the unread copy fails");
        assert_eq!(got, 40 * MIB);
        assert!(crate::asyncrt::mono_ms() - started >= WINDOW.as_millis() as u64);
        assert!(unread.counters.revoked.load(Ordering::Acquire));
        assert!(!read.counters.revoked.load(Ordering::Acquire));
    }

    /// A copy that is being failed is already failed in the registry by the time
    /// its counters are revoked: a read that gets in between sees the skew error,
    /// never the data the branch still holds.
    #[tokio::test]
    async fn a_failed_copy_yields_the_skew_error_never_its_data() {
        crate::asyncrt::install_test_host_runtime();
        // The process's own service: it is bound to the test runtime's clock, so
        // a checkout works.
        let service = http_stream_service();
        let budget = test_budget();
        let (sender, receiver, counters) = tee_channel();
        let id = 9_999_002;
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
        sender.send(Ok(vec![7; MIB].into())).unwrap();
        let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
        {
            let (service, reads) = (service.clone(), reads.clone());
            *TEE_REVOKE_PROBE.lock().unwrap() = Some(Box::new(move |revoked| {
                // The moment the counters go: a reader that checks the branch
                // out now must not be handed its data.
                if revoked == id {
                    let read = http_stream_read(service.clone(), id).now_or_never();
                    reads.lock().unwrap().push(read);
                }
            }));
        }
        fail_tee_victim(&service, &budget, id, HTTP_TEE_SKEW_MESSAGE);
        *TEE_REVOKE_PROBE.lock().unwrap() = None;
        let reads = reads.lock().unwrap();
        assert!(!reads.is_empty(), "the counters were never revoked");
        // The first read to get in sees the skew error; the failed copy is
        // gone after that, so a later one finds nothing. None sees the data.
        assert_eq!(
            reads[0],
            Some(Err(HTTP_TEE_SKEW_MESSAGE.to_string())),
            "a failed copy did not yield the skew error"
        );
        for read in reads.iter() {
            assert!(
                !matches!(read, Some(Ok(Some(_)))),
                "a failed copy yielded its data: {read:?}"
            );
        }
    }

    /// While another tee holds 10 MiB unread, a 100 MiB chunk on another tee is
    /// delivered whole to both readers when they read, and the other tee's copy
    /// is left alone.
    #[tokio::test]
    async fn a_big_chunk_is_delivered_while_another_tee_holds_bytes() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (other, _other_state) = branch(&budget, 1);
        let (a, mut a_state) = branch(&budget, 2);
        let (b, mut b_state) = branch(&budget, 3);
        fill(&other, 10);
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        let size = 100 * MIB;
        let (sent, got_a, got_b) = tokio::join!(
            fan_out_http_tee_item(&service, &a, &b, 7, Ok(vec![0; size]), &termination),
            read_bytes(&mut a_state, size),
            read_bytes(&mut b_state, size),
        );
        assert_eq!(sent, Some((true, true)));
        assert_eq!((got_a, got_b), (size, size));
        assert!(!other.counters.revoked.load(Ordering::Acquire));
    }

    /// A copy handed back as a Response is a leased branch: failing it frees the
    /// queue it holds at once, even though the body that owns the receiver is not
    /// being polled, and its next read errors.
    #[tokio::test]
    async fn failing_a_transferred_copy_releases_its_queue() {
        use futures_util::StreamExt as _;
        crate::asyncrt::install_test_host_runtime();
        let service = http_stream_service();
        let budget = test_budget();
        let (branch_handle, state) = branch(&budget, 9_999_003);
        let id = 9_999_003;
        {
            let mut registry = service.state.lock().unwrap();
            registry.sources.insert(
                id,
                HttpStreamEntry::new(1, u64::MAX, HttpStreamSource::TeeBranch(state)),
            );
        }
        fill(&branch_handle, 8);
        assert_eq!(branch_handle.counters.queue.queued(), 8);
        // The host takes the body for a Response, and holds it unpolled.
        let mut body = service
            .checkout_transfer(id, None)
            .expect("the copy checks out");
        assert_eq!(used(&budget), 8 * MIB as u64);
        fail_tee_victim(&service, &budget, id, HTTP_TEE_SKEW_MESSAGE);
        assert_eq!(
            branch_handle.counters.queue.queued(),
            0,
            "the failed copy kept its bytes"
        );
        assert_eq!(used(&budget), 0);
        assert_eq!(
            body.next().await,
            Some(Err(HTTP_TEE_SKEW_MESSAGE.to_string())),
            "the failed copy's next read did not yield the skew error"
        );
    }

    /// Failing a queue wakes a reader parked on it, which sees the error, and
    /// frees what was queued without any poll of the reader.
    #[tokio::test]
    async fn failing_a_queue_wakes_its_parked_reader() {
        use futures_util::StreamExt as _;
        let budget = test_budget();
        let (handle, state) = branch(&budget, 1);
        fill(&handle, 3);
        let mut stream = TeeBranchStream::new(state);
        let mut reads = Vec::new();
        for _ in 0..3 {
            reads.push(stream.next().await);
        }
        assert!(reads.iter().all(|read| matches!(read, Some(Ok(_)))));
        let mut parked = std::pin::pin!(stream.next());
        assert!(parked.as_mut().now_or_never().is_none());
        handle.counters.queue.fail("failed".to_string());
        assert_eq!(parked.await, Some(Err("failed".to_string())));
        assert!(
            stream.next().await.is_none(),
            "the failure is delivered once"
        );
    }

    /// The stall window never reaches the registry's idle timeout.
    #[test]
    fn the_stall_window_is_clamped_below_the_idle_timeout() {
        let half = std::time::Duration::from_millis(HTTP_STREAM_IDLE_TIMEOUT_MS / 2);
        assert_eq!(clamp_tee_stall(std::time::Duration::from_secs(120)), half);
        assert_eq!(clamp_tee_stall(half), half);
        let short = std::time::Duration::from_millis(500);
        assert_eq!(clamp_tee_stall(short), short);
        assert!(half < std::time::Duration::from_millis(HTTP_STREAM_IDLE_TIMEOUT_MS));
    }

    /// Failing a copy wakes the pumps that wait for its room, even when the copy
    /// is leased and so never dropped: they do not sleep out a whole window.
    #[tokio::test]
    async fn failing_a_copy_wakes_the_pumps_waiting_for_its_room() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, _a_state) = branch(&budget, 1);
        let (b, _b_state) = branch(&budget, 2);
        let (c, _c_state) = branch(&budget, 3);
        let (d, _d_state) = branch(&budget, 4);
        fill(&c, 2);
        fill(&a, 32);
        fill(&b, 30);
        let mut waiting = std::pin::pin!(send_to(&c, &d, Ok(vec![0; MIB])));
        assert!(waiting.as_mut().now_or_never().is_none());
        // Fail a copy the registry does not drop (it has no entry here, as a
        // leased one has none to replace): only the notify can wake the pump.
        let service = Arc::new(HttpStreamService::default());
        fail_tee_victim(&service, &budget, 1, HTTP_TEE_SKEW_MESSAGE);
        let outcome = crate::asyncrt::timeout(WINDOW / 4, waiting)
            .await
            .expect("the pump slept through the room that was freed");
        assert_eq!(outcome, HttpTeeSendOutcome::Sent);
        drop(a);
    }

    /// An orphan (its request ended, nobody has read it since) is failed at once
    /// when the isolate's total is what stops a pump, largest first and only as
    /// many as needed; a copy that is not an orphan, or that a reader waits on,
    /// is not touched; and the failed orphan's reader gets the orphan message.
    #[tokio::test]
    async fn orphans_give_way_at_once_largest_first_and_only_as_many_as_needed() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let service = Arc::new(HttpStreamService::default());
        let (big, mut big_state) = branch(&budget, 1);
        let (small, _small_state) = branch(&budget, 2);
        let (in_use, _in_use_state) = branch(&budget, 3);
        let (read, _read_state) = branch(&budget, 4);
        let (sender, _sender_sibling) = branch(&budget, 5);
        let (sibling, _sibling_state) = branch(&budget, 6);
        fill(&big, 30);
        fill(&small, 10);
        fill(&in_use, 10);
        fill(&read, 12);
        fill(&sender, 2);
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
        budget.orphan((1, 2));
        // A reader waits on `read`, so it is no orphan even if marked.
        budget.orphan((4, 4));
        read.counters.waiting.store(true, Ordering::Release);
        // `in_use` was never marked: its request still runs.
        let started = crate::asyncrt::mono_ms();
        let outcome = crate::asyncrt::timeout(
            WINDOW / 4,
            send_http_tee_item_for_test(&service, &sender, &sibling, Ok(vec![0; 4 * MIB])),
        )
        .await
        .expect("the pump waited for the window instead of failing an orphan");
        assert_eq!(outcome, HttpTeeSendOutcome::Sent);
        assert!(crate::asyncrt::mono_ms() - started < WINDOW.as_millis() as u64 / 4);
        let revoked = |branch: &HttpTeeBranch| branch.counters.revoked.load(Ordering::Acquire);
        assert!(revoked(&big), "the largest orphan was kept");
        assert!(!revoked(&small), "more orphans than needed were failed");
        assert!(!revoked(&in_use), "a copy still in use was failed");
        assert!(!revoked(&read), "a copy a reader waits on was failed");
        assert_eq!(
            big_state.recv().await,
            Some(Err(HTTP_TEE_ORPHAN_MESSAGE.to_string()))
        );
    }

    /// Any read of a copy clears its orphan mark.
    #[tokio::test]
    async fn a_read_copy_is_no_orphan() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, mut a_state) = branch(&budget, 1);
        let (b, _b_state) = branch(&budget, 2);
        fill(&a, 2);
        budget.orphan((1, 2));
        assert!(a.counters.orphaned.load(Ordering::Acquire));
        assert!(a_state.recv().now_or_never().is_some());
        assert!(!a.counters.orphaned.load(Ordering::Acquire));
        assert!(b.counters.orphaned.load(Ordering::Acquire));
    }

    /// A tee that holds almost nothing (at most one piece) is let in when the
    /// isolate is full, so slow downloads filling the isolate cannot throttle it.
    #[tokio::test]
    async fn a_tee_holding_almost_nothing_is_admitted_to_a_full_isolate() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, _a_state) = branch(&budget, 1);
        let (b, _b_state) = branch(&budget, 2);
        let (c, _c_state) = branch(&budget, 3);
        let (d, _d_state) = branch(&budget, 4);
        fill(&a, 32);
        fill(&c, 32);
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
        assert_eq!(
            send_to(&b, &d, Ok(vec![0; MIB])).now_or_never(),
            Some(HttpTeeSendOutcome::Sent)
        );
        // A second piece is over what such a tee may take, and waits.
        assert!(send_to(&b, &d, Ok(vec![0; 2 * MIB]))
            .now_or_never()
            .is_none());
    }

    /// Two slow teed downloads fill the isolate; a third tee whose reader keeps
    /// up is never held up: each piece reaches its reader at once.
    #[tokio::test]
    async fn two_slow_downloads_do_not_stop_a_third_tee_that_keeps_up() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (slow_a, _slow_a_state) = branch(&budget, 1);
        let (slow_b, _slow_b_state) = branch(&budget, 2);
        let (fast_a, mut fast_a_state) = branch(&budget, 3);
        let (fast_b, mut fast_b_state) = branch(&budget, 4);
        fill(&slow_a, 32);
        fill(&slow_b, 32);
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        for _ in 0..20 {
            let sent = fan_out_http_tee_item(
                &service,
                &fast_a,
                &fast_b,
                7,
                Ok(vec![0; MIB]),
                &termination,
            )
            .now_or_never()
            .expect("a tee that keeps up was held up by a full isolate");
            assert_eq!(sent, Some((true, true)));
            assert!(fast_a_state.recv().now_or_never().is_some());
            assert!(fast_b_state.recv().now_or_never().is_some());
        }
    }

    /// Two requests that each read one copy of a 32 MiB body first both finish
    /// without waiting for the stall window. The copy read first is the first
    /// branch the pump sends to, so the starved-reader rule is not what lets
    /// them through (`a_body_of_the_cap_read_second_branch_first_does_not_wait_for_the_window`
    /// proves that rule): this is the budget arithmetic of two tees that fill
    /// the isolate to the byte.
    #[tokio::test]
    async fn two_read_first_tees_of_32_mib_both_finish_without_the_window() {
        crate::asyncrt::install_test_host_runtime();
        let budget = wide_budget();
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        let (a1, mut a1_state) = branch(&budget, 1);
        let (b1, _b1_state) = branch(&budget, 2);
        let (a2, mut a2_state) = branch(&budget, 3);
        let (b2, _b2_state) = branch(&budget, 4);
        let size = 32 * MIB;
        let one_tee = fan_out_http_tee_item(&service, &a1, &b1, 7, Ok(vec![0; size]), &termination);
        let two_tee = fan_out_http_tee_item(&service, &a2, &b2, 8, Ok(vec![0; size]), &termination);
        let started = crate::asyncrt::mono_ms();
        let (one, two, got_one, got_two) = tokio::join!(
            one_tee,
            two_tee,
            read_bytes(&mut a1_state, size),
            read_bytes(&mut a2_state, size),
        );
        assert!(
            crate::asyncrt::mono_ms() - started < WIDE_WINDOW.as_millis() as u64 / 2,
            "waited for the stall window"
        );
        assert_eq!((got_one, got_two), (size, size));
        // Either both finished whole, or only their own unread copy failed.
        for (result, read_copy) in [(one, &a1), (two, &a2)] {
            assert!(matches!(result, Some((true, _))));
            assert!(!read_copy.counters.revoked.load(Ordering::Acquire));
        }
    }

    /// The chunks of a `size` byte body as a loaded network delivers it: 16 KiB
    /// frames, with the first one cut into a 14 byte chunk and the rest of it.
    fn cut_body(size: usize) -> Vec<usize> {
        let frame = 16 << 10;
        let mut chunks = vec![14, frame - 14];
        chunks.extend(std::iter::repeat_n(frame, size / frame - 1));
        assert_eq!(chunks.iter().sum::<usize>(), size);
        chunks
    }

    /// Send `chunks` through one tee as the pump does, one chunk after the
    /// other, and end the tee: the branches are dropped, so a reader that waits
    /// for the end of the body sees it.
    async fn pump_chunks(
        service: Arc<HttpStreamService>,
        first: HttpTeeBranch,
        second: HttpTeeBranch,
        chunks: &[usize],
    ) -> Option<(bool, bool)> {
        let termination = HttpStreamTermination::new();
        let mut alive = (true, true);
        for &length in chunks {
            let sent = fan_out_http_tee_item(
                &service,
                &first,
                &second,
                7,
                Ok(vec![0; length]),
                &termination,
            )
            .await?;
            alive = (alive.0 && sent.0, alive.1 && sent.1);
        }
        Some(alive)
    }

    /// Read `state` until its body ends, as a Worker does for a copy it reads
    /// whole: after the last chunk it waits on an empty queue for the end.
    async fn read_to_end(state: &mut TeeBranchState) -> usize {
        let mut got = 0;
        while let Some(item) = state.recv().await {
            got += item.expect("a chunk").len();
        }
        got
    }

    /// A body of exactly the tee's cap fits whatever way the network cut it. A
    /// 14 byte chunk used to be charged as 64, which put the last chunk of the
    /// lagging copy 50 bytes over the cap: the pump waited for the reader of the
    /// other copy, which waited on an empty queue for the pump, until the stall
    /// window failed the lagging copy.
    #[tokio::test]
    async fn a_body_of_exactly_the_cap_fits_when_a_short_chunk_was_cut_off() {
        crate::asyncrt::install_test_host_runtime();
        let budget = wide_budget();
        let service = Arc::new(HttpStreamService::default());
        let (read_first, mut read_state) = branch(&budget, 1);
        let (lagging, _lagging_state) = branch(&budget, 2);
        let lagging_counters = Arc::clone(&lagging.counters);
        let size = 32 * MIB;
        let chunks = cut_body(size);
        let started = crate::asyncrt::mono_ms();
        let (sent, got) = crate::asyncrt::timeout(WIDE_WINDOW * 3, async {
            tokio::join!(
                pump_chunks(service, read_first, lagging, &chunks),
                read_to_end(&mut read_state),
            )
        })
        .await
        .expect("the body did not arrive");
        assert!(
            crate::asyncrt::mono_ms() - started < WIDE_WINDOW.as_millis() as u64 / 2,
            "waited for the stall window"
        );
        assert_eq!(sent, Some((true, true)));
        assert_eq!(got, size);
        assert!(!lagging_counters.revoked.load(Ordering::Acquire));
        assert_eq!(
            lagging_counters.buffered.load(Ordering::Acquire),
            size as u64
        );
    }

    /// The same for two tees of one isolate that fill its 64 MiB to the byte.
    #[tokio::test]
    async fn two_bodies_of_exactly_the_cap_fit_the_isolate_with_short_chunks_cut_off() {
        crate::asyncrt::install_test_host_runtime();
        let budget = wide_budget();
        let service = Arc::new(HttpStreamService::default());
        let (a1, mut a1_state) = branch(&budget, 1);
        let (b1, _b1_state) = branch(&budget, 2);
        let (a2, mut a2_state) = branch(&budget, 3);
        let (b2, _b2_state) = branch(&budget, 4);
        let size = 32 * MIB;
        let chunks = cut_body(size);
        let started = crate::asyncrt::mono_ms();
        let (one, two, got_one, got_two) = crate::asyncrt::timeout(WIDE_WINDOW * 3, async {
            tokio::join!(
                pump_chunks(Arc::clone(&service), a1, b1, &chunks),
                pump_chunks(Arc::clone(&service), a2, b2, &chunks),
                read_to_end(&mut a1_state),
                read_to_end(&mut a2_state),
            )
        })
        .await
        .expect("the bodies did not arrive");
        assert!(
            crate::asyncrt::mono_ms() - started < WIDE_WINDOW.as_millis() as u64 / 2,
            "waited for the stall window"
        );
        assert_eq!((one, two), (Some((true, true)), Some((true, true))));
        assert_eq!((got_one, got_two), (size, size));
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
    }

    /// Short chunks are charged their length and joined while they wait, in
    /// order, so a source of one byte chunks does not queue one item per byte;
    /// what the reader takes back gives exactly what was charged.
    #[tokio::test]
    async fn short_chunks_are_charged_their_length_and_joined_in_order() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (branch_a, mut state) = branch(&budget, 1);
        let count = 200_u8;
        for byte in 0..count {
            assert_eq!(
                send(&branch_a, Ok(vec![byte])).now_or_never(),
                Some(HttpTeeSendOutcome::Sent)
            );
        }
        assert_eq!(used(&budget), u64::from(count));
        assert!(
            branch_a.counters.queue.queued() <= usize::from(count) / 32,
            "short chunks were not joined"
        );
        let mut got = Vec::new();
        while got.len() < usize::from(count) {
            got.extend(state.recv().await.expect("an item").expect("bytes"));
        }
        assert_eq!(got, (0..count).collect::<Vec<_>>());
        assert_eq!(used(&budget), 0);
        // A short chunk after a long one is not joined to it: no long copy.
        for item in [vec![1; 100], vec![2], vec![3; 100]] {
            assert!(send(&branch_a, Ok(item)).now_or_never().is_some());
        }
        assert_eq!(branch_a.counters.queue.queued(), 3);
        assert_eq!(used(&budget), 201);
    }

    /// A source cut off while the pump waits in the middle of a split chunk ends
    /// both branches loudly, after the pieces they already hold, never with a
    /// clean end after a short body.
    #[tokio::test]
    async fn a_source_cut_off_inside_a_split_chunk_ends_its_branches_loudly() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let (a, mut a_state) = branch(&budget, 1);
        let (b, mut b_state) = branch(&budget, 2);
        fill(&a, 30);
        let service = Arc::new(HttpStreamService::default());
        let termination = Arc::new(HttpStreamTermination::new());
        let mut waiting = std::pin::pin!(fan_out_http_tee_item(
            &service,
            &a,
            &b,
            7,
            Ok(vec![0; 8 * MIB]),
            &termination,
        ));
        // The first piece goes to both branches; the second is over the tee's
        // cap and waits in the middle of the chunk.
        assert!(waiting.as_mut().now_or_never().is_none());
        termination.commit(HttpStreamTerminationReason::Skewed);
        if let Some(waker) = termination.take_waiter() {
            waker.wake();
        }
        assert_eq!(waiting.await, None);
        for _ in 0..30 {
            assert!(a_state.recv().now_or_never().is_some());
        }
        assert!(matches!(a_state.recv().await, Some(Ok(bytes)) if bytes.len() == MIB));
        assert_eq!(
            a_state.recv().await,
            Some(Err(HTTP_TEE_SKEW_MESSAGE.to_string()))
        );
        assert!(matches!(b_state.recv().await, Some(Ok(bytes)) if bytes.len() == MIB));
        assert_eq!(
            b_state.recv().await,
            Some(Err(HTTP_TEE_SKEW_MESSAGE.to_string()))
        );
    }

    /// A copy that was taken (checked out for a response body that is parked on
    /// a full socket) is not an orphan, whenever its request ends: filling the
    /// isolate from another tee does not cut it, and it still delivers every byte.
    #[tokio::test]
    async fn a_taken_copy_is_not_an_orphan_when_its_request_ends_later() {
        use futures_util::StreamExt as _;
        crate::asyncrt::install_test_host_runtime();
        let service = http_stream_service();
        let budget = test_budget();
        let id = 9_999_011;
        let (taken, state) = branch(&budget, id);
        let (_sibling, _sibling_state) = branch(&budget, id + 1);
        service.state.lock().unwrap().sources.insert(
            id,
            HttpStreamEntry::new(1, u64::MAX, HttpStreamSource::TeeBranch(state)),
        );
        fill(&taken, 8);
        let mut body = service.checkout_transfer(id, None).expect("checks out");
        // The request that teed it ends only now.
        budget.orphan((id, id + 1));
        let (x1, _x1_state) = branch(&budget, 1);
        let (x2, _x2_state) = branch(&budget, 2);
        let (y, _y_state) = branch(&budget, 3);
        let (z, _z_state) = branch(&budget, 4);
        fill(&x1, 32);
        fill(&x2, 22);
        fill(&y, 2);
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
        let waiting = send_http_tee_item_for_test(&service, &y, &z, Ok(vec![0; MIB]));
        let pending = crate::asyncrt::timeout(WINDOW / 4, waiting).await;
        assert!(
            pending.is_err(),
            "the pump went on at a taken copy's expense"
        );
        assert!(!taken.counters.revoked.load(Ordering::Acquire));
        let mut got = 0;
        while got < 8 * MIB {
            match body.next().await {
                Some(Ok(bytes)) => got += bytes.len(),
                other => panic!("the taken copy was cut after {got} bytes: {other:?}"),
            }
        }
    }

    /// Many small tees whose requests ended: each admitted piece that takes the
    /// isolate over its total frees orphans, so the total stays near the cap
    /// instead of growing with the number of abandoned tees.
    #[tokio::test]
    async fn small_abandoned_tees_do_not_grow_the_isolate_without_bound() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let service = Arc::new(HttpStreamService::default());
        let mut kept = Vec::new();
        for tee in 0..400_u64 {
            let (a, a_state) = branch(&budget, 100 + tee * 2);
            let (b, b_state) = branch(&budget, 101 + tee * 2);
            let sent = send_http_tee_item_for_test(&service, &a, &b, Ok(vec![0; MIB]))
                .now_or_never()
                .expect("a small piece waited");
            assert_eq!(sent, HttpTeeSendOutcome::Sent);
            let sent = send_http_tee_item_for_test(&service, &b, &a, Ok(vec![0; MIB]))
                .now_or_never()
                .expect("a small piece waited");
            assert_eq!(sent, HttpTeeSendOutcome::Sent);
            budget.orphan((100 + tee * 2, 101 + tee * 2));
            kept.push((a, a_state, b, b_state));
        }
        assert!(
            used(&budget) <= HTTP_TEE_ISOLATE_BYTES + 4 * MIB as u64,
            "abandoned tees hold {} MiB",
            used(&budget) / MIB as u64
        );
    }

    /// A branch has a holder while a read is in flight or a body holds it, and
    /// none after: the read ends, is dropped, or fails; the body ends, is
    /// dropped, or its copy is failed and revoked.
    #[tokio::test]
    async fn a_holder_is_released_on_every_path() {
        use futures_util::StreamExt as _;
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let service = Arc::new(HttpStreamService::default());
        let holders = |branch: &HttpTeeBranch| branch.counters.holders.load(Ordering::Acquire);

        // A read that finds nothing is a holder while it waits; dropped, none.
        let (a, mut a_state) = branch(&budget, 1);
        {
            let mut read = std::pin::pin!(a_state.recv());
            assert!(read.as_mut().now_or_never().is_none());
            assert_eq!(holders(&a), 1);
        }
        assert_eq!(holders(&a), 0);

        // A read that completes releases it.
        fill(&a, 1);
        assert!(a_state.recv().now_or_never().is_some());
        assert_eq!(holders(&a), 0);

        // A read in flight when its copy is failed ends with the failure and
        // releases it.
        let (b, mut b_state) = branch(&budget, 2);
        {
            let mut read = std::pin::pin!(b_state.recv());
            assert!(read.as_mut().now_or_never().is_none());
            assert_eq!(holders(&b), 1);
            fail_tee_victim(&service, &budget, 2, HTTP_TEE_ORPHAN_MESSAGE);
            let failure = read.await;
            assert_eq!(failure, Some(Err(HTTP_TEE_ORPHAN_MESSAGE.to_string())));
        }
        assert_eq!(holders(&b), 0);

        // A body holds its copy until it is dropped.
        let (c, c_state) = branch(&budget, 3);
        let mut body = TeeBranchStream::new(c_state);
        assert_eq!(holders(&c), 1);
        fill(&c, 1);
        assert!(body.next().await.is_some());
        assert_eq!(holders(&c), 1);
        drop(body);
        assert_eq!(holders(&c), 0);

        // A body whose copy was failed and revoked is still held until dropped,
        // and then not.
        let (d, d_state) = branch(&budget, 4);
        let mut body = TeeBranchStream::new(d_state);
        fail_tee_victim(&service, &budget, 4, HTTP_TEE_ORPHAN_MESSAGE);
        assert_eq!(holders(&d), 1);
        assert_eq!(
            body.next().await,
            Some(Err(HTTP_TEE_ORPHAN_MESSAGE.to_string()))
        );
        drop(body);
        assert_eq!(holders(&d), 0);

        // A body that ends cleanly and is then dropped.
        let (e, e_state) = branch(&budget, 5);
        let mut body = TeeBranchStream::new(e_state);
        drop(e.sender);
        assert!(body.next().await.is_none());
        drop(body);
        assert_eq!(e.counters.holders.load(Ordering::Acquire), 0);
        assert_eq!(used(&budget), 0);
    }

    /// A read in flight when the request ends protects its copy only while it
    /// lasts: once the read is dropped the copy is an orphan, and gives way at
    /// once when room is needed. The pump that was waiting while the read lived is
    /// woken by the drop itself: one send stays pending across it, and nothing
    /// else sends or reads afterwards.
    #[tokio::test]
    async fn a_copy_whose_read_is_dropped_after_its_request_ended_is_an_orphan() {
        crate::asyncrt::install_test_host_runtime();
        let budget = wide_budget();
        let service = Arc::new(HttpStreamService::default());
        let (dropped, mut dropped_state) = branch(&budget, 1);
        let (_sibling, _sibling_state) = branch(&budget, 2);
        let mut read = Box::pin(dropped_state.recv());
        assert!(read.as_mut().now_or_never().is_none());
        fill(&dropped, 10);
        budget.orphan((1, 2));
        let (x1, _x1_state) = branch(&budget, 3);
        let (x2, _x2_state) = branch(&budget, 4);
        let (y, _y_state) = branch(&budget, 5);
        let (z, _z_state) = branch(&budget, 6);
        fill(&x1, 32);
        fill(&x2, 20);
        fill(&y, 2);
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
        // While the read is in flight, the copy is not touched.
        let mut waiting = std::pin::pin!(send_http_tee_item_for_test(
            &service,
            &y,
            &z,
            Ok(vec![0; MIB])
        ));
        assert!(
            waiting.as_mut().now_or_never().is_none(),
            "the pump failed a copy that is being read"
        );
        assert!(!dropped.counters.revoked.load(Ordering::Acquire));
        drop(read);
        let outcome = crate::asyncrt::timeout(std::time::Duration::from_secs(5), &mut waiting)
            .await
            .expect("the pump slept on after the read that held the copy was dropped");
        assert_eq!(outcome, HttpTeeSendOutcome::Sent);
        assert!(dropped.counters.revoked.load(Ordering::Acquire));
    }

    /// A copy that was read once and then abandoned has no live holder: when its
    /// request ends it is an orphan and gives way at once when room is needed.
    #[tokio::test]
    async fn a_copy_read_once_and_abandoned_is_an_orphan_when_its_request_ends() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let service = Arc::new(HttpStreamService::default());
        let (abandoned, mut abandoned_state) = branch(&budget, 1);
        let (_sibling, _sibling_state) = branch(&budget, 2);
        fill(&abandoned, 10);
        assert!(abandoned_state.recv().now_or_never().is_some());
        budget.orphan((1, 2));
        let (x1, _x1_state) = branch(&budget, 3);
        let (x2, _x2_state) = branch(&budget, 4);
        let (y, _y_state) = branch(&budget, 5);
        let (z, _z_state) = branch(&budget, 6);
        fill(&x1, 32);
        fill(&x2, 21);
        fill(&y, 2);
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
        let outcome = crate::asyncrt::timeout(
            WINDOW / 4,
            send_http_tee_item_for_test(&service, &y, &z, Ok(vec![0; MIB])),
        )
        .await
        .expect("the pump waited for the window instead of failing the orphan");
        assert_eq!(outcome, HttpTeeSendOutcome::Sent);
        assert!(abandoned.counters.revoked.load(Ordering::Acquire));
    }

    /// A tee blocked by its own cap does not get room from an orphan: failing one
    /// frees nothing that lets the pump in, so the copy kept by an earlier
    /// request survives however full the isolate is.
    #[tokio::test]
    async fn a_tee_over_its_own_cap_fails_no_orphan() {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let service = Arc::new(HttpStreamService::default());
        let (kept, _kept_state) = branch(&budget, 1);
        let (_kept_sibling, _kept_sibling_state) = branch(&budget, 2);
        let (download, _download_state) = branch(&budget, 3);
        let (download_sibling, _download_sibling_state) = branch(&budget, 4);
        // A copy of 32 MiB kept in a global, its request long over.
        fill(&kept, 32);
        budget.orphan((1, 2));
        // A download whose tee holds its own 32 MiB: the isolate is full too.
        fill(&download, 32);
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
        let mut waiting = std::pin::pin!(send_http_tee_item_for_test(
            &service,
            &download,
            &download_sibling,
            Ok(vec![0; MIB]),
        ));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert!(
            !kept.counters.revoked.load(Ordering::Acquire),
            "an orphan was failed although that cannot let the pump in"
        );
        assert_eq!(used(&budget), HTTP_TEE_ISOLATE_BYTES);
    }

    /// The pump drops an empty chunk: a tee holding exactly its cap does not wait
    /// out the stall window for the floor an empty chunk would cost.
    #[tokio::test]
    async fn an_empty_chunk_at_exactly_the_cap_does_not_wait() {
        crate::asyncrt::install_test_host_runtime();
        let service = http_stream_service();
        let budget = wide_budget();
        // 16 MiB on each branch is 32 MiB held, exactly the cap; then an empty
        // chunk, then the end of the body.
        let mut chunks: Vec<Result<Vec<u8>, String>> = (0..16).map(|_| Ok(vec![0; MIB])).collect();
        chunks.push(Ok(Vec::new()));
        let id = register_http_stream(HttpStreamSource::Stream(Box::pin(
            futures_util::stream::iter(chunks),
        )))
        .expect("the service registers the source");
        let source = service.checkout_transfer(id, None).expect("checks out");
        let (ids, pump) = prepare_http_stream_tee(&service, Arc::clone(&budget), source)
            .expect("the tee is prepared");
        crate::asyncrt::timeout(std::time::Duration::from_secs(5), pump)
            .await
            .expect("the pump waited for the stall window on an empty chunk");
        assert_eq!(used(&budget), HTTP_TEE_MAX_SKEW_BYTES);
        service.cancel_source(ids.0);
        service.cancel_source(ids.1);
    }

    /// A body of exactly the cap, read second branch first: the lagging first
    /// copy fills the tee's cap, and the starved reader's last piece is let in
    /// at once. Without that rule the pump waits out the stall window and then
    /// fails the lagging copy.
    #[tokio::test]
    async fn a_body_of_the_cap_read_second_branch_first_does_not_wait_for_the_window() {
        crate::asyncrt::install_test_host_runtime();
        let budget = wide_budget();
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        let (lagging, _lagging_state) = branch(&budget, 1);
        let (read_first, mut read_state) = branch(&budget, 2);
        let size = 32 * MIB;
        let (sent, got) = crate::asyncrt::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(
                fan_out_http_tee_item(
                    &service,
                    &lagging,
                    &read_first,
                    7,
                    Ok(vec![0; size]),
                    &termination,
                ),
                read_bytes(&mut read_state, size),
            )
        })
        .await
        .expect("the pump waited for the stall window");
        assert_eq!(sent, Some((true, true)));
        assert_eq!(got, size);
        assert!(!lagging.counters.revoked.load(Ordering::Acquire));
    }

    /// A copy that was failed stays registered for a whole idle timeout, so its
    /// reader gets the budget's error and not "expired or is not registered":
    /// failing it counts as activity on its entry.
    #[tokio::test]
    async fn a_failed_copy_is_kept_for_a_whole_idle_timeout() {
        crate::asyncrt::install_test_host_runtime();
        let service = http_stream_service();
        let budget = test_budget();
        let id = 9_999_021;
        let (_handle, state) = branch(&budget, id);
        let near = crate::asyncrt::mono_ms() + 10_000;
        service.state.lock().unwrap().sources.insert(
            id,
            HttpStreamEntry::new(1, near, HttpStreamSource::TeeBranch(state)),
        );
        let before = crate::asyncrt::mono_ms();
        fail_tee_victim(&service, &budget, id, HTTP_TEE_SKEW_MESSAGE);
        let deadline = service
            .state
            .lock()
            .unwrap()
            .sources
            .get(&id)
            .map(|entry| entry.deadline_ms)
            .expect("the failed copy is still registered");
        assert!(
            deadline >= before + HTTP_STREAM_IDLE_TIMEOUT_MS,
            "the failed copy expires {} ms after it was failed",
            deadline.saturating_sub(before)
        );
        service.cancel_source(id);
    }

    /// A copy kept by an earlier request (an orphan of 32 MiB) next to a second
    /// tee that sends a `size` byte body in 64 KiB chunks, with the copy of
    /// `read_branch` really read while the other lags. The starved reader's piece
    /// is admitted by rule, which can put the isolate one chunk over its total
    /// until the reader takes it; that must not cost the kept copy its life,
    /// since the piece is already in.
    async fn a_kept_copy_survives_a_tee_whose_reader_is_admitted(size: usize, read_second: bool) {
        crate::asyncrt::install_test_host_runtime();
        let budget = test_budget();
        let service = Arc::new(HttpStreamService::default());
        let termination = HttpStreamTermination::new();
        let (first, mut first_state) = branch(&budget, 1);
        let (second, mut second_state) = branch(&budget, 2);
        let (kept, _kept_state) = branch(&budget, 3);
        let (_kept_sibling, _kept_sibling_state) = branch(&budget, 4);
        fill(&kept, 32);
        budget.orphan((3, 4));
        let chunk = 64 << 10;
        let pump = async {
            let mut sent = 0;
            while sent < size {
                let length = chunk.min(size - sent);
                let result = fan_out_http_tee_item(
                    &service,
                    &first,
                    &second,
                    7,
                    Ok(vec![0; length]),
                    &termination,
                )
                .await;
                assert!(result.is_some());
                sent += length;
            }
        };
        let reader_state = if read_second {
            &mut second_state
        } else {
            &mut first_state
        };
        crate::asyncrt::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(pump, read_bytes(reader_state, size))
        })
        .await
        .expect("the reader did not get the whole body");
        assert!(
            !kept.counters.revoked.load(Ordering::Acquire),
            "the kept copy was failed for a piece that was already in"
        );
    }

    #[tokio::test]
    async fn a_kept_copy_survives_a_32_mib_body_read_second_branch_first() {
        a_kept_copy_survives_a_tee_whose_reader_is_admitted(32 * MIB, true).await;
    }

    #[tokio::test]
    async fn a_kept_copy_survives_a_32_mib_body_read_first_branch_first() {
        a_kept_copy_survives_a_tee_whose_reader_is_admitted(32 * MIB, false).await;
    }

    #[tokio::test]
    async fn a_kept_copy_survives_a_33_mib_body_read_second_branch_first() {
        a_kept_copy_survives_a_tee_whose_reader_is_admitted(33 * MIB, true).await;
    }

    #[tokio::test]
    async fn a_kept_copy_survives_a_33_mib_body_read_first_branch_first() {
        a_kept_copy_survives_a_tee_whose_reader_is_admitted(33 * MIB, false).await;
    }

    /// A source that is always ready with empty chunks does not keep the pump on
    /// its thread for ever: the pump spends its share of the runtime's budget on
    /// each, so another task runs before it has read them all.
    #[tokio::test]
    async fn a_source_of_empty_chunks_does_not_starve_the_runtime() {
        crate::asyncrt::install_test_host_runtime();
        let service = http_stream_service();
        let budget = wide_budget();
        let other_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran_before_the_end = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut left = 100_000_u32;
        let (flag, record) = (Arc::clone(&other_ran), Arc::clone(&ran_before_the_end));
        let source: HttpChunkStream = Box::pin(futures_util::stream::poll_fn(move |_| {
            if left == 0 {
                record.store(flag.load(Ordering::SeqCst), Ordering::SeqCst);
                return std::task::Poll::Ready(None);
            }
            left -= 1;
            std::task::Poll::Ready(Some(Ok(Vec::new())))
        }));
        let id = register_http_stream(HttpStreamSource::Stream(source))
            .expect("the service registers the source");
        let source = service.checkout_transfer(id, None).expect("checks out");
        let (_ids, pump) =
            prepare_http_stream_tee(&service, budget, source).expect("the tee is prepared");
        // Polled by one task, so the only way the second future runs before the
        // first has read everything is the first returning to the runtime.
        let flag = Arc::clone(&other_ran);
        tokio::join!(pump, async move { flag.store(true, Ordering::SeqCst) });
        assert!(
            ran_before_the_end.load(Ordering::SeqCst),
            "the pump read every empty chunk before another task could run"
        );
    }
}
