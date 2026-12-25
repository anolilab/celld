// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! The WebSocket registry: the sockets an instance holds, the frames waiting
//! to leave, and the isolate-polled input queues. Engine-neutral; the V8 ops
//! stay in `crate::js::websocket`, which re-exports every item at its old
//! path.
use crate::asyncrt;
use crate::engine_api::WsTarget;
use anyhow::Result;
use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub struct OutboundWsReq {
    pub scope: String,
    pub id: u64,
    pub url: String,
    pub protocols: Vec<String>,
    /// Present for an isolate-polled (Worker) socket. Created and registered
    /// on the JS thread before the request is sent, so `__ws_next` can never
    /// run ahead of its own queue.
    pub pull: Option<WsPullSender>,
    /// Extra request headers, for the `fetch()` upgrade form.
    pub headers: Vec<(String, String)>,
    /// A `fetch()` upgrade wants the whole handshake outcome, including the
    /// ordinary response a server that declines to upgrade sent instead.
    pub want_response: bool,
    /// A socket already upgraded in this process, which this request joins
    /// instead of dialing `url`. It is the cell end of a Durable Object
    /// subrequest whose caller kept the client end, so there is no handshake
    /// to run and no connection to open: the host only has to carry frames
    /// between two isolates.
    pub target: Option<WsTarget>,
    /// The socket a stateless Worker answered an upgrade with, which this
    /// request joins in place of `target`. The host took it out of the parking
    /// registry, so the connector owns it and ends it with the pipe.
    pub worker: Option<WorkerWebSocket>,
    /// The facet that dialed, when `scope` names a Durable Object facet. The
    /// op derives it from the running event, so the socket routes through
    /// the facet's root and never names the facet as a cell.
    pub facet: Option<FacetSocket>,
    pub reply: tokio::sync::oneshot::Sender<Result<OutboundWsOpen>>,
}

/// The ordinary HTTP response a server sent instead of upgrading. `fetch()`
/// returns it verbatim rather than turning it into a connection error.
pub struct DeclinedUpgrade {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// Why `body` is not the server's body: reading the response fails with
    /// this instead of answering empty.
    pub body_error: Option<String>,
}

/// What an outbound handshake produced.
pub struct OutboundWsOpen {
    pub protocol: Option<String>,
    pub declined: Option<DeclinedUpgrade>,
}

/// Outbound WebSocket traffic from a DO's `ws.send`/`ws.close`. The host holds
/// the socket in a task decoupled from the isolate (so the cell can hibernate
/// while the socket lives); `ws.send` routes here by wsId.
#[derive(Debug)]
pub enum WsOut {
    Text(String),
    Binary(Vec<u8>),
    Close(u16, String),
}

/// Outbound frames together with any positions already reserved in their sockets.
/// Captured sends reserve positions inside the isolate, before a later RPC can
/// send. The reservation travels through the handler and Actor gate with the
/// batch; reconstructing a plain vector at either handoff loses send order.
pub struct WsBatch(WsBatchState);

enum WsBatchState {
    Frames(Vec<(u64, WsOut)>),
    Captured(CapturedWsBatch),
}

struct CapturedWsBatch {
    registry: Arc<std::sync::Mutex<WsRegistry>>,
    state: Arc<WsFlushState>,
    /// The one flush that owns every segment this batch reserved. `None`
    /// only until the first frame, since a guard must name a segment.
    flush: Option<WsFlushGuard>,
    /// The newest segment `flush` holds on each socket, by token. A map, so a
    /// broadcast to many sockets does not scan every earlier segment per frame.
    tails: HashMap<u64, u64>,
    frames: usize,
}

impl Default for WsBatch {
    fn default() -> Self {
        Self(WsBatchState::Frames(Vec::new()))
    }
}

impl WsBatch {
    pub fn len(&self) -> usize {
        match &self.0 {
            WsBatchState::Frames(frames) => frames.len(),
            WsBatchState::Captured(batch) => batch.frames,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn capture(&mut self, id: u64, out: WsOut) {
        if let WsBatchState::Frames(frames) = &self.0 {
            assert!(frames.is_empty(), "capture starts with an empty batch");
            self.0 = WsBatchState::Captured(CapturedWsBatch {
                registry: ws_registry(),
                state: ws_flush_state(),
                flush: None,
                tails: HashMap::new(),
                frames: 0,
            });
        }
        let WsBatchState::Captured(batch) = &mut self.0 else {
            unreachable!("capture installs its ordered batch");
        };
        batch
            .state
            .capture(&mut batch.flush, &mut batch.tails, id, out);
        batch.frames += 1;
    }

    pub(crate) fn release(self, verdict: Result<(), String>) {
        match self.0 {
            WsBatchState::Captured(mut batch) => {
                if let Some(flush) = batch.flush.take() {
                    flush.release(&batch.registry, verdict);
                }
            }
            WsBatchState::Frames(frames) if verdict.is_ok() && !frames.is_empty() => {
                let flushing = ws_flush_state().emit_or_defer(&ws_registry(), frames, false);
                debug_assert!(flushing.is_none(), "a released batch opens no flush");
            }
            WsBatchState::Frames(_) => {}
        }
    }

    /// A rejected handler never published these frames. Remove its reservations
    /// without cancelling independent events queued behind them.
    pub(crate) fn discard(self) {
        if let WsBatchState::Captured(mut batch) = self.0 {
            if let Some(flush) = batch.flush.take() {
                flush.discard(&batch.registry);
            }
        }
    }
}

impl From<Vec<(u64, WsOut)>> for WsBatch {
    fn from(frames: Vec<(u64, WsOut)>) -> Self {
        Self(WsBatchState::Frames(frames))
    }
}

impl Drop for CapturedWsBatch {
    fn drop(&mut self) {
        // A lost dispatch or cancelled flush has no successful gate verdict.
        // Refuse its reservations so successors cannot hang or cross the gap.
        if let Some(flush) = self.flush.take() {
            flush.release(&self.registry, Err("WebSocket batch abandoned".into()));
        }
    }
}

/// The result of delivering one `webSocketMessage`. `frames` are the outbound
/// frames of the turn the handler answered in, captured by the output gate; a
/// turn the handler suspended in released its own frames as it ended, so those
/// are already gone. `write_position` is the cell's committed-write count
/// after the handler when it advanced past where it stood before — i.e. the
/// handler wrote, and its frames must be held until that position is durable.
/// `None` means no write: flush the frames.
pub struct WsDispatch {
    pub frames: WsBatch,
    pub write_position: Option<u64>,
    /// As on `HttpResponse`: what a handler that wrote nothing observed above
    /// the cell's published baseline, for the gate to hold its frames behind
    /// the proof of another handler's commit.
    pub observed_position: Option<u64>,
}

/// One inbound event on a socket the ISOLATE polls, rather than one the host
/// pushes into a cell.
///
/// A Durable Object socket must survive between events and wake a hibernated
/// cell, so its frames arrive as `CellJob`s. A Worker socket cannot work that
/// way: the stateless pool has no addressable isolate to push into. That is
/// not a limitation to route around — it is exactly the lifetime Cloudflare
/// gives a Worker socket, which lives and dies with its `IoContext`, and
/// `IoContext::close_sockets` is what enforces it here. So the isolate pulls,
/// the same way it already pulls a streamed response body.
pub enum WsPull {
    Open(String),
    Text(String),
    Binary(Vec<u8>),
    Close(u16, String, bool),
}

/// Maximum charged bytes for non-terminal frames in one isolate-polled
/// WebSocket input queue.
pub const WS_PULL_QUEUE_MAX_BYTES: usize = 1024 * 1024;

/// Tags for the byte frame `__ws_next` resolves with. A tagged buffer keeps a
/// binary message on its fast path instead of base64 through a JSON envelope.
const WS_PULL_TAG_TEXT: u8 = 0;
const WS_PULL_TAG_BINARY: u8 = 1;
const WS_PULL_TAG_OPEN: u8 = 2;
const WS_PULL_TAG_CLOSE: u8 = 3;

impl WsPull {
    pub(crate) fn encode(self) -> Vec<u8> {
        let (tag, mut body) = match self {
            WsPull::Text(text) => (WS_PULL_TAG_TEXT, text.into_bytes()),
            WsPull::Binary(bytes) => (WS_PULL_TAG_BINARY, bytes),
            WsPull::Open(protocol) => (WS_PULL_TAG_OPEN, protocol.into_bytes()),
            WsPull::Close(code, reason, was_clean) => (
                WS_PULL_TAG_CLOSE,
                serde_json::json!({
                    "code": code,
                    "reason": reason,
                    "wasClean": was_clean,
                })
                .to_string()
                .into_bytes(),
            ),
        };
        let mut framed = Vec::with_capacity(body.len() + 1);
        framed.push(tag);
        framed.append(&mut body);
        framed
    }
}

/// Room in a pull queue for one data frame, from `WsPullSender::reserve`.
pub struct WsPullPermit(tokio::sync::OwnedSemaphorePermit);

struct WsPullCharge {
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

struct QueuedWsPull {
    frame: WsPull,
    // Capacity and each non-terminal frame move through the channel together.
    // Every path that consumes or drops that frame therefore returns its queue
    // budget. One terminal frame has no permit because it must release a full
    // queue, but the test observer still measures its retained bytes.
    _charge: WsPullCharge,
}

struct WsPullSendState {
    tx: tokio::sync::mpsc::UnboundedSender<QueuedWsPull>,
    terminal_sent: bool,
}

#[derive(Clone)]
pub struct WsPullSender {
    state: Arc<std::sync::Mutex<WsPullSendState>>,
    capacity: Arc<tokio::sync::Semaphore>,
}

pub struct WsPullReceiver {
    rx: tokio::sync::mpsc::UnboundedReceiver<QueuedWsPull>,
}

pub fn ws_pull_channel() -> (WsPullSender, WsPullReceiver) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let capacity = Arc::new(tokio::sync::Semaphore::new(WS_PULL_QUEUE_MAX_BYTES));
    (
        WsPullSender {
            state: Arc::new(std::sync::Mutex::new(WsPullSendState {
                tx,
                terminal_sent: false,
            })),
            capacity,
        },
        WsPullReceiver { rx },
    )
}

impl WsPull {
    pub fn queue_bytes(&self) -> usize {
        let payload = match self {
            Self::Open(protocol) | Self::Text(protocol) => protocol.len(),
            Self::Binary(bytes) => bytes.len(),
            Self::Close(_, reason, _) => reason.len(),
        };
        std::mem::size_of::<Self>().saturating_add(payload)
    }
}

impl WsPullSender {
    pub fn is_closed(&self) -> bool {
        let state = self.state.lock().unwrap();
        state.terminal_sent || state.tx.is_closed()
    }

    pub async fn send(&self, frame: WsPull) -> Result<(), WsPull> {
        let frame = match frame {
            WsPull::Close(code, reason, was_clean) => {
                return self.send_close(code, reason, was_clean);
            }
            frame => frame,
        };
        match self.reserve(frame.queue_bytes()).await {
            Some(permit) => self.send_reserved(frame, permit),
            None => Err(frame),
        }
    }

    /// Wait for room for a data frame of `bytes`, which `queue_bytes` gives.
    /// Holds nothing but the room, so a caller can race it against other work
    /// and keep the frame until the room is its own. `None` once the queue
    /// ended.
    pub async fn reserve(&self, bytes: usize) -> Option<WsPullPermit> {
        // One message can exceed this queue limit until the separate incoming
        // message limit rejects it. Reserving the complete budget admits that
        // message only into an empty queue and prevents a second message from
        // increasing its retained peak.
        let permit_bytes = bytes.min(WS_PULL_QUEUE_MAX_BYTES) as u32;
        self.capacity
            .clone()
            .acquire_many_owned(permit_bytes)
            .await
            .ok()
            .map(WsPullPermit)
    }

    /// Queue a data frame in the room `reserve` gave it.
    pub fn send_reserved(&self, frame: WsPull, permit: WsPullPermit) -> Result<(), WsPull> {
        // The terminal sender closes the semaphore before it queues the close.
        // A data sender can already own a permit at that point, so this lock
        // either orders that data before the close or rejects it after the
        // close. Without the shared order, a data frame could enter behind the
        // only terminal frame and keep the receiver open.
        let state = self.state.lock().unwrap();
        if state.terminal_sent {
            return Err(frame);
        }
        state
            .tx
            .send(QueuedWsPull {
                frame,
                _charge: WsPullCharge {
                    _permit: Some(permit.0),
                },
            })
            .map_err(|error| error.0.frame)
    }

    /// Queue the one terminal event without waiting for data capacity.
    ///
    /// The shared state orders the close against a data sender that already
    /// owns capacity. Closing the semaphore wakes every sender that still waits
    /// for capacity, so a stopped isolate cannot keep a host socket task alive.
    pub fn send_close(&self, code: u16, reason: String, was_clean: bool) -> Result<(), WsPull> {
        let frame = WsPull::Close(code, reason, was_clean);
        let mut state = self.state.lock().unwrap();
        if state.terminal_sent {
            return Err(frame);
        }
        state.terminal_sent = true;
        self.capacity.close();
        state
            .tx
            .send(QueuedWsPull {
                frame,
                _charge: WsPullCharge { _permit: None },
            })
            .map_err(|error| error.0.frame)
    }
}

impl WsPullReceiver {
    pub async fn recv(&mut self) -> Option<WsPull> {
        let queued = self.rx.recv().await?;
        let QueuedWsPull { frame, _charge } = queued;
        if matches!(&frame, WsPull::Close(..)) {
            // The sender state prevents a frame from entering behind this one.
            // Close the receiver as part of consuming the terminal event, so a
            // later pull observes the end instead of waiting for sender drops.
            self.rx.close();
        }
        drop(_charge);
        Some(frame)
    }
}

/// One socket's inbound queue. Shared so an op can await it without holding
/// the registry lock; one isolate polls a given socket serially.
type WsPullQueue = Arc<tokio::sync::Mutex<WsPullReceiver>>;
type WsPullRegistry = std::sync::Mutex<HashMap<u64, WsPullQueue>>;

/// Inbound queues for isolate-polled sockets, keyed by wsId.
pub(crate) fn ws_pull() -> Arc<WsPullRegistry> {
    asyncrt::services().websockets().pull.clone()
}

pub fn ws_pull_register(id: u64, rx: WsPullReceiver) {
    ws_pull()
        .lock()
        .unwrap()
        .insert(id, Arc::new(tokio::sync::Mutex::new(rx)));
}

/// Whether an isolate can still read the queue of socket `id`.
#[doc(hidden)]
pub fn ws_pull_registered(id: u64) -> bool {
    ws_pull().lock().unwrap().contains_key(&id)
}

/// Whether socket `id` has an output channel registered.
#[doc(hidden)]
pub fn ws_output_registered(id: u64) -> bool {
    ws_registry().lock().unwrap().outputs.contains_key(&id)
}

pub fn ws_pull_unregister(id: u64) {
    ws_pull().lock().unwrap().remove(&id);
    let shared = ws_registry();
    let mut registry = shared.lock().unwrap();
    registry.pull_retention.remove(&id);
    registry.pull_owners.remove(&id);
}

/// Where a handed-off Worker socket's pull queue stands once one of its two
/// owners is gone. The queue belongs to the isolate that opened the socket
/// (its reader) and to the [`WorkerWebSocket`] that carries the sender.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum PullRetention {
    /// The sender is gone and left a close for the reader to consume.
    ClosedUnread,
    /// The reader's request context retired; the sender is still alive.
    ReaderRetired,
}

/// The request context that opened the handed-off sockets `ids` retired, so
/// no isolate can read their queues any more. A queue whose sender already
/// left a close is removed now; one whose sender is alive is removed when the
/// sender drops.
pub(crate) fn ws_retire_handoff_readers(ids: Vec<u64>) {
    // The registry lock covers the pull queue's removal and the retention
    // state together (registry, then pull queues, never the reverse), so a
    // sender dropping at the same time sees one or the other, not a mix.
    let registry = ws_registry();
    let mut registry = registry.lock().unwrap();
    let pulls = ws_pull();
    for id in ids {
        let mut pull = pulls.lock().unwrap();
        match registry.pull_retention.remove(&id) {
            Some(PullRetention::ClosedUnread) => {
                pull.remove(&id);
                registry.pull_owners.remove(&id);
            }
            _ if pull.contains_key(&id) => {
                registry
                    .pull_retention
                    .insert(id, PullRetention::ReaderRetired);
            }
            _ => {}
        }
    }
}

/// The frame channel that a top-level Worker transfers with its 101 response.
///
/// The channel and the socket id move together. Dropping the response before
/// the HTTP upgrade, or ending the upgrade task, therefore removes every host
/// registration instead of leaving a socket that no isolate can reach.
pub struct WorkerWebSocket {
    pub(crate) id: u64,
    pub(crate) inbound: WsPullSender,
}

impl WorkerWebSocket {
    #[doc(hidden)]
    pub fn new(id: u64, inbound: WsPullSender) -> Self {
        Self { id, inbound }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn inbound(&self) -> WsPullSender {
        self.inbound.clone()
    }
}

impl Drop for WorkerWebSocket {
    fn drop(&mut self) {
        // A queue that already holds its close stays for the isolate to read
        // it, and that read removes the entry. If the isolate's request
        // already retired, nothing will read it, so it goes now; otherwise
        // the retirement removes it (`ws_retire_handoff_readers`).
        // The entry is only recorded while a queue is still registered: a
        // reader that already consumed the close and removed it leaves nothing
        // to retain.
        let retain = self.inbound.is_closed() && {
            let registry = ws_registry();
            let mut registry = registry.lock().unwrap();
            let queued = ws_pull().lock().unwrap().contains_key(&self.id);
            let retired =
                registry.pull_retention.get(&self.id) == Some(&PullRetention::ReaderRetired);
            let retain = queued && !retired;
            if retain {
                registry
                    .pull_retention
                    .insert(self.id, PullRetention::ClosedUnread);
            }
            retain
        };
        if !retain {
            ws_pull_unregister(self.id);
        }
        ws_unregister(self.id);
    }
}

/// A socket that a Worker's `fetch()` upgraded and then answered with. The
/// connection is host-owned already: its task reads the upstream into
/// `pull` and writes whatever is emitted to it. The client takes the
/// isolate's place on both, so a frame crosses in one queue hop each way.
pub struct UpstreamWebSocket {
    id: u64,
    pull: Option<WsPullReceiver>,
    link: Arc<UpstreamLink>,
}

/// The way to the connection of a returned socket. It holds the connector's
/// own sender, so a frame needs no registry lookup, and it is empty once the
/// connection has ended.
pub struct UpstreamLink {
    outbound: Option<tokio::sync::mpsc::UnboundedSender<WsOut>>,
    room: Option<Arc<WsRoom>>,
    /// The connector releases every frame it takes off the channel, so the
    /// frames put on it here are admitted and counted as the registry's own.
    backlog: Option<Arc<WsBacklog>>,
}

impl UpstreamLink {
    /// Send a frame to the upstream once there is room for it. A frame for a
    /// connection that has ended is discarded: its close is still queued for
    /// the client to read.
    pub async fn send(&self, out: WsOut) {
        let (Some(room), Some(outbound)) = (&self.room, &self.outbound) else {
            return;
        };
        let bytes = ws_out_bytes(&out);
        if room.reserve(bytes).await && !self.queue(outbound, out) {
            // Not queued: the connector will never release its room.
            room.release(bytes);
        }
    }

    /// Put a frame on the connector's channel through the same admission as the
    /// frames the Worker queues: past the cap the frame becomes the 1011 close,
    /// and what follows is dropped. False when nothing but a close was queued.
    fn queue(&self, outbound: &tokio::sync::mpsc::UnboundedSender<WsOut>, out: WsOut) -> bool {
        match self.backlog.as_ref().map(|backlog| backlog.admit(&out)) {
            None | Some(WsAdmit::Send) => {
                let _ = outbound.send(out);
                true
            }
            Some(WsAdmit::Overflow) => {
                let _ = outbound.send(WsOut::Close(1011, WS_BACKLOG_FULL.into()));
                tracing::warn!("closed a returned WebSocket whose send backlog filled");
                false
            }
            Some(WsAdmit::Drop) => false,
        }
    }

    /// Queue a close behind the frames already sent.
    pub fn close(&self, code: u16, reason: &str) {
        if let Some(outbound) = &self.outbound {
            self.queue(outbound, WsOut::Close(code, reason.to_string()));
        }
    }
}

/// How long a closed client's queue is read on, so the connector can finish
/// writing the close it was given even while the upstream keeps sending.
const UPSTREAM_CLOSE_DRAIN: std::time::Duration = std::time::Duration::from_secs(2);

/// Read and discard what the upstream still sends until its connection ends.
/// The connector stops writing as soon as it can no longer deliver a frame to
/// the queue, and skips a close it has not written yet.
pub async fn ws_pull_drain(pull: &mut WsPullReceiver) {
    let _ = asyncrt::timeout(UPSTREAM_CLOSE_DRAIN, async {
        while pull.recv().await.is_some() {}
    })
    .await;
}

impl UpstreamWebSocket {
    pub(crate) fn new(id: u64, handoff: UpstreamHandoff) -> Self {
        Self {
            id,
            pull: Some(handoff.pull),
            link: Arc::new(UpstreamLink {
                outbound: handoff.outbound,
                room: handoff.room,
                backlog: handoff.backlog,
            }),
        }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn link(&self) -> Arc<UpstreamLink> {
        self.link.clone()
    }

    /// The frames the upstream sent, for the client to read. Taken once.
    pub fn take_pull(&mut self) -> Option<WsPullReceiver> {
        self.pull.take()
    }
}

impl Drop for UpstreamWebSocket {
    fn drop(&mut self) {
        // A response that never reached a client (refused, or dropped before
        // the upgrade) must not leave the upstream connection open.
        self.link.close(1001, "request ended");
        if let Some(mut pull) = self.pull.take() {
            asyncrt::spawn(async move { ws_pull_drain(&mut pull).await }).detach();
        }
    }
}

/// What a request keeps of a returned outbound socket until its response
/// claims it.
pub(crate) struct UpstreamHandoff {
    pub(crate) pull: WsPullReceiver,
    pub(crate) outbound: Option<tokio::sync::mpsc::UnboundedSender<WsOut>>,
    pub(crate) room: Option<Arc<WsRoom>>,
    pub(crate) backlog: Option<Arc<WsBacklog>>,
}

pub enum WsIn {
    Text(String),
    Binary(Vec<u8>),
}

impl From<WsIn> for WsPull {
    fn from(frame: WsIn) -> Self {
        match frame {
            WsIn::Text(text) => Self::Text(text),
            WsIn::Binary(bytes) => Self::Binary(bytes),
        }
    }
}

#[doc(hidden)]
pub struct WsMeta {
    pub scope: String,
    pub hibernatable: bool,
    pub tags: Vec<String>,
    /// Structured-clone bytes, not JSON: `serializeAttachment` accepts
    /// anything cloneable, so Date, Map and Set must survive a round trip.
    pub attachment: Option<Vec<u8>>,
    pub pending: Vec<WsOut>,
    /// When the shell last answered this socket with the cell's auto-response,
    /// unix ms. Lives here rather than in the isolate because the reply is
    /// sent while the cell may not be resident at all.
    pub auto_response_at: Option<f64>,
    /// The root cell and facet stream behind a socket that a Durable Object
    /// facet accepted, dialed, or bound. `None` for a socket of an ordinary
    /// cell. `scope` then names the facet.
    pub facet: Option<FacetSocket>,
}

/// Where the events of a facet's socket go, and what proves their output.
///
/// A facet is not a cell: no Worker exports its class under the facet's
/// scope, so routing an event by that scope activated a cell that cannot
/// start (denoland/celld#252). The root cell owns the facet, its residency,
/// and its gate, so the socket routes and registers under `root`. The facet's
/// own writes are proved on `stream` at `epoch`.
///
/// Recorded by the host, never read from a `WsTarget`. A target crosses
/// application JavaScript, which could otherwise name another root.
#[derive(Clone, Debug)]
pub struct FacetSocket {
    pub root: String,
    pub stream: String,
    pub epoch: u64,
    /// The opening of the facet that holds the socket. An event reaches
    /// that opening only, never a later one at the same scope.
    pub opening: u64,
}
/// Who is using a socket, as the host knows it: the cell whose event is
/// running (empty for a Worker request) and the event's own identity.
pub(crate) struct WsCaller {
    pub(crate) cell: String,
    pub(crate) owner: u64,
}

#[derive(Default)]
#[doc(hidden)]
pub struct WsRegistry {
    pub(crate) outputs: HashMap<u64, tokio::sync::mpsc::UnboundedSender<WsOut>>,
    pub metadata: HashMap<u64, WsMeta>,
    pub(crate) worker_handoffs: HashMap<u64, WsPullSender>,
    /// The pull queue of an outbound socket a Worker is returning, taken from
    /// the isolate until the response claims it.
    pub(crate) upstream_handoffs: HashMap<u64, UpstreamHandoff>,
    /// Room towards the connection of each socket that has a connector.
    pub(crate) rooms: HashMap<u64, Arc<WsRoom>>,
    /// The frames a Worker has queued towards the connection of each socket
    /// whose connector counts them.
    pub(crate) backlogs: HashMap<u64, Arc<WsBacklog>>,
    /// The request that owns a Worker socket (one with no cell scope), keyed
    /// by socket id. Recorded by the host where the isolate opens the socket,
    /// never taken from an argument the script supplies.
    pub(crate) owners: HashMap<u64, u64>,
    /// The request a cell's socket was handed to as a response target, and
    /// the whole target it was handed, keyed by the cell end's id and tunnel.
    /// Only that request can bind to it or return it, and only as handed: the
    /// scope and the tunnel cross application JavaScript like the id does.
    grants: HashMap<(u64, Option<u64>), (u64, String)>,
    /// The socket a stateless Worker answered an upgrade with, held for the
    /// request it was handed to, keyed by the Worker end's id. That request
    /// either binds a client end to it or returns it, and takes it out here.
    parked_workers: HashMap<u64, ParkedWorker>,
    /// Pull queues a handed-off socket left registered for their reader.
    pull_retention: HashMap<u64, PullRetention>,
    /// The request that opened each socket, kept while its pull queue exists:
    /// the queue outlives the socket's registration, and whoever takes it over
    /// must be the request that opened the socket.
    pub(crate) pull_owners: HashMap<u64, u64>,
}

/// A parked Worker socket and the frames its Worker sent while nobody held
/// the other end.
struct ParkedWorker {
    socket: WorkerWebSocket,
    /// The size of the frames buffered for the socket, so a Worker that
    /// sends without end cannot grow the buffer past `PARKED_WS_BUFFER_MAX_BYTES`.
    buffered: usize,
    overflowed: bool,
}

/// How much a Worker may send to a parked socket before it is closed.
const PARKED_WS_BUFFER_MAX_BYTES: usize = WS_PULL_QUEUE_MAX_BYTES;
const PARKED_FULL: &str = "parked WebSocket buffer is full";
impl WsRegistry {
    #[doc(hidden)]
    pub fn register(&mut self, id: u64, tx: tokio::sync::mpsc::UnboundedSender<WsOut>) {
        let backlog = self.backlogs.get(&id);
        if let Some(meta) = self.metadata.get_mut(&id) {
            for pending in meta.pending.drain(..) {
                // What a Worker sent before the connector registered is
                // counted and capped like what it sends later: the connector
                // releases every frame it takes.
                match backlog.map(|backlog| backlog.admit(&pending)) {
                    None | Some(WsAdmit::Send) => {
                        let _ = tx.send(pending);
                    }
                    Some(WsAdmit::Overflow) => {
                        let _ = tx.send(WsOut::Close(1011, WS_BACKLOG_FULL.into()));
                        tracing::warn!(ws_id = id, "closed a WebSocket whose send backlog filled");
                    }
                    Some(WsAdmit::Drop) => {
                        if let WsOut::Close(code, _) = &pending {
                            tracing::warn!(
                                ws_id = id,
                                code,
                                "dropped a close for a WebSocket that already has one queued or whose send backlog filled"
                            );
                        }
                    }
                }
            }
        }
        self.outputs.insert(id, tx);
    }

    fn unregister(&mut self, id: u64) -> Option<WsMeta> {
        self.outputs.remove(&id);
        if let Some(room) = self.rooms.remove(&id) {
            room.close();
        }
        self.backlogs.remove(&id);
        self.owners.remove(&id);
        // The owner stays while a queue or a prepared handoff still needs it,
        // so a connection that ends between preparing and taking over a
        // handoff does not leave the handoff unclaimable.
        if !ws_pull().lock().unwrap().contains_key(&id) && !self.upstream_handoffs.contains_key(&id)
        {
            self.pull_owners.remove(&id);
        }
        self.grants.remove(&(id, None));
        self.metadata.remove(&id)
    }

    /// Whether the caller may act on socket `id`.
    ///
    /// A cell's socket answers that cell's events only. A Worker's socket
    /// answers the request that opened it. An id the registry does not know
    /// answers anyone, because nothing can come of it: no frame is delivered
    /// and no state changes.
    pub(crate) fn knows(&self, id: u64) -> bool {
        self.metadata.contains_key(&id)
            || self.owners.contains_key(&id)
            || self.outputs.contains_key(&id)
    }

    /// Whether the caller may take socket `id` for its own: a socket the
    /// registry knows must already answer the caller, and one it does not know
    /// yet is the caller's only if the caller's own event allocated it.
    pub(crate) fn may_claim(&self, caller: &WsCaller, id: u64, allocated: bool) -> bool {
        if self.knows(id) {
            self.may_use(caller, id)
        } else {
            allocated
        }
    }

    pub(crate) fn may_use(&self, caller: &WsCaller, id: u64) -> bool {
        match (self.metadata.get(&id), self.owners.get(&id)) {
            (Some(meta), _) if !meta.scope.is_empty() => meta.scope == caller.cell,
            (_, Some(owner)) => caller.cell.is_empty() && *owner == caller.owner,
            // A Worker-scoped entry that no request claimed has no owner to
            // answer to, so nobody does.
            (Some(_), None) => false,
            (None, None) => !self.outputs.contains_key(&id),
        }
    }

    /// Count a frame against a parked socket's buffer. `None` while it fits
    /// or when the socket is not parked, `Some(true)` for the frame that
    /// overflows it, and `Some(false)` for every frame after.
    fn park_overflow(&mut self, id: u64, out: &WsOut) -> Option<bool> {
        let parked = self.parked_workers.get_mut(&id)?;
        if parked.overflowed {
            return Some(false);
        }
        parked.buffered += ws_out_bytes(out);
        parked.overflowed = parked.buffered > PARKED_WS_BUFFER_MAX_BYTES;
        parked.overflowed.then_some(true)
    }

    #[doc(hidden)]
    pub fn emit(&mut self, id: u64, out: WsOut) {
        if let Some(tx) = self.outputs.get(&id) {
            tracing::debug!(ws_id = id, "queued outbound WebSocket frame");
            match self.backlogs.get(&id).map(|backlog| backlog.admit(&out)) {
                None | Some(WsAdmit::Send) => {
                    let _ = tx.send(out);
                }
                Some(WsAdmit::Overflow) => {
                    // The peer is not reading what the Worker sends. Keep what
                    // is queued, end the socket behind it, and drop the rest.
                    let _ = tx.send(WsOut::Close(1011, WS_BACKLOG_FULL.into()));
                    tracing::warn!(ws_id = id, "closed a WebSocket whose send backlog filled");
                }
                Some(WsAdmit::Drop) => {
                    // The socket is already closed for its backlog, so the
                    // frame has nowhere to go; a close is worth a line.
                    if let WsOut::Close(code, _) = &out {
                        tracing::warn!(
                            ws_id = id,
                            code,
                            "dropped a close for a WebSocket that already has one queued or whose send backlog filled"
                        );
                    }
                }
            }
        } else if let Some(first) = self.park_overflow(id, &out) {
            // Nobody holds the other end and the Worker sent more than a
            // parked socket may keep. The Worker learns it, and the request
            // that binds or returns the socket later still reads the close.
            // Frames after the first overflow are dropped.
            if first {
                if let Some(parked) = self.parked_workers.get(&id) {
                    let _ = parked
                        .socket
                        .inbound
                        .send_close(1009, PARKED_FULL.into(), true);
                }
                if let Some(meta) = self.metadata.get_mut(&id) {
                    meta.pending.clear();
                    meta.pending.push(WsOut::Close(1009, PARKED_FULL.into()));
                }
                tracing::warn!(ws_id = id, "closed a parked WebSocket whose buffer filled");
            }
        } else if let Some(meta) = self.metadata.get_mut(&id) {
            tracing::debug!(ws_id = id, "buffered pre-upgrade WebSocket frame");
            meta.pending.push(out);
        } else {
            // The socket is gone and the frame has nowhere to go. Silence here
            // is what made a held frame indistinguishable from a sent one.
            tracing::warn!(ws_id = id, "dropped a frame for a closed WebSocket");
        }
    }
}
/// Every piece of one instance's WebSocket state.
///
/// A socket's id is allocated by `next_id` here, so an id identifies a socket
/// only within one instance. Each map a socket reaches must therefore belong
/// to the same instance: a map that stayed process-wide would be shared by
/// the sockets that two instances both numbered, and a second instance is not
/// hypothetical: a test can run multiple instances, and a per-isolate or
/// per-generation instance in production would inherit the
/// collision.
pub(crate) struct WebSocketService {
    registry: Arc<std::sync::Mutex<WsRegistry>>,
    regular_counts: Arc<std::sync::Mutex<HashMap<String, usize>>>,
    next_id: AtomicU64,
    auto_responses: Arc<std::sync::Mutex<HashMap<String, (String, String)>>>,
    pull: Arc<WsPullRegistry>,
    flush: Arc<WsFlushState>,
}

impl Default for WebSocketService {
    fn default() -> Self {
        Self {
            registry: Arc::new(std::sync::Mutex::new(WsRegistry::default())),
            regular_counts: Arc::new(std::sync::Mutex::new(HashMap::new())),
            next_id: AtomicU64::new(1),
            auto_responses: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pull: Arc::new(std::sync::Mutex::new(HashMap::new())),
            flush: Arc::new(WsFlushState::default()),
        }
    }
}

pub(crate) fn ws_registry() -> Arc<std::sync::Mutex<WsRegistry>> {
    asyncrt::services().websockets().registry.clone()
}

fn regular_ws_counts() -> Arc<std::sync::Mutex<HashMap<String, usize>>> {
    asyncrt::services().websockets().regular_counts.clone()
}
pub(crate) fn increment_regular_ws(scope: &str) {
    *regular_ws_counts()
        .lock()
        .unwrap()
        .entry(scope.to_string())
        .or_default() += 1;
}
pub(crate) fn decrement_regular_ws(scope: &str) {
    let counts = regular_ws_counts();
    let mut counts = counts.lock().unwrap();
    let Some(count) = counts.get_mut(scope) else {
        return;
    };
    *count = count.saturating_sub(1);
    if *count == 0 {
        counts.remove(scope);
    }
}
pub fn has_regular_websocket(scope: &str) -> bool {
    regular_ws_counts()
        .lock()
        .unwrap()
        .get(scope)
        .is_some_and(|count| *count > 0)
}
/// The auto-response pair per cell scope, set by
/// `state.setWebSocketAutoResponse`. Shell state, like the socket registry:
/// the whole point of the feature is answering a matched message while the
/// cell is not resident, so the isolate cannot hold it.
pub(crate) fn ws_auto_responses() -> Arc<std::sync::Mutex<HashMap<String, (String, String)>>> {
    asyncrt::services().websockets().auto_responses.clone()
}

/// The shell's read path asks here before dispatching a text frame. A match
/// returns the response to send on the same socket and stamps the socket's
/// timestamp; the frame then never reaches the cell — no dispatch, no wake.
/// Only hibernatable sockets participate, as in workerd, where matching
/// lives in the hibernation manager's read loop.
pub fn ws_auto_response(scope: &str, id: u64, text: &str) -> Option<String> {
    let response = {
        let pairs = ws_auto_responses();
        let pairs = pairs.lock().unwrap();
        let (request, response) = pairs.get(scope)?;
        if request != text {
            return None;
        }
        response.clone()
    };
    let registry = ws_registry();
    let mut registry = registry.lock().unwrap();
    let meta = registry.metadata.get_mut(&id)?;
    if !meta.hibernatable {
        return None;
    }
    meta.auto_response_at = Some(unix_ms());
    Some(response)
}

fn unix_ms() -> f64 {
    asyncrt::wall_ms() as f64
}

/// Mark a socket as accepted by the facet `scope`, so its events reach the
/// facet through `facet.root`. A socket that `scope` did not accept keeps its
/// own route: a facet can return a socket that another cell accepted.
pub(crate) fn ws_attach_facet(id: u64, scope: &str, facet: FacetSocket) {
    if let Some(meta) = ws_registry().lock().unwrap().metadata.get_mut(&id) {
        if meta.scope == scope {
            meta.facet = Some(facet);
        }
    }
}

/// The facet route of a socket, when a facet accepted it.
pub fn ws_facet(id: u64) -> Option<FacetSocket> {
    ws_registry()
        .lock()
        .unwrap()
        .metadata
        .get(&id)
        .and_then(|meta| meta.facet.clone())
}

/// The cell the core holds `target` under, and whether that registration can
/// hibernate.
///
/// A facet's socket registers under its root, as a socket that cannot
/// hibernate. A root that hibernated would close its facets, and nothing can
/// restart a facet without the root's code: the class came from the root's
/// startup callback. The socket therefore keeps the root resident, as a
/// regular socket does.
pub fn ws_core_registration(target: &WsTarget) -> (String, bool) {
    let registry = ws_registry();
    let registry = registry.lock().unwrap();
    match registry.metadata.get(&target.id) {
        Some(WsMeta {
            facet: Some(facet), ..
        }) => (facet.root.clone(), false),
        meta => (
            target.scope.clone(),
            meta.is_some_and(|meta| meta.hibernatable),
        ),
    }
}

/// Remove the registration of a socket that the facet `scope` accepted for a
/// response that never left. No socket task exists for it, so nothing else
/// would remove it.
pub(crate) fn ws_release_unanswered(id: u64, scope: &str) {
    let accepted = ws_registry()
        .lock()
        .unwrap()
        .metadata
        .get(&id)
        .is_some_and(|meta| meta.scope == scope);
    if accepted {
        ws_unregister(id);
    }
}

pub fn ws_next_id() -> u64 {
    asyncrt::services()
        .websockets()
        .next_id
        .fetch_add(1, Ordering::Relaxed)
}
pub fn ws_register(id: u64, tx: tokio::sync::mpsc::UnboundedSender<WsOut>) {
    ws_registry().lock().unwrap().register(id, tx);
}

/// Register the output channel of socket `id` only while its entry is still
/// open. A request that retired already removed the entry, and nothing reads a
/// channel registered after that, so `tx` is dropped instead and the receiver
/// sees its end at once.
pub fn ws_register_if_open(id: u64, tx: tokio::sync::mpsc::UnboundedSender<WsOut>) -> bool {
    let registry = ws_registry();
    let mut registry = registry.lock().unwrap();
    let open = registry.metadata.contains_key(&id);
    if open {
        registry.register(id, tx);
    }
    open
}

/// Register an outbound socket of `scope`. A socket that a facet opened
/// takes its facet record in the same insertion, so no event, close, or
/// `ws_close_facet` can find the entry without it.
pub fn ws_register_outbound(id: u64, scope: &str, facet: Option<FacetSocket>) {
    let inserted = {
        let registry = ws_registry();
        let mut registry = registry.lock().unwrap();
        if let std::collections::hash_map::Entry::Vacant(entry) = registry.metadata.entry(id) {
            entry.insert(WsMeta {
                scope: scope.to_string(),
                hibernatable: false,
                tags: Vec::new(),
                attachment: None,
                pending: Vec::new(),
                auto_response_at: None,
                facet,
            });
            true
        } else {
            false
        }
    };
    if inserted {
        increment_regular_ws(scope);
    }
}
/// Record the request that owns the Worker socket `id`.
pub(crate) fn ws_set_owner(id: u64, owner: u64) {
    let shared = ws_registry();
    let mut registry = shared.lock().unwrap();
    registry.owners.insert(id, owner);
    registry.pull_owners.insert(id, owner);
}

/// Record that the response target `id` was handed to `owner`.
pub(crate) fn ws_grant_target(target: &WsTarget, owner: u64) {
    ws_registry()
        .lock()
        .unwrap()
        .grants
        .insert((target.id, target.tunnel), (owner, target.scope.clone()));
}

/// Forget what a request was handed when the request ends.
pub(crate) fn ws_revoke_grants(owner: u64) {
    let registry = ws_registry();
    let mut registry = registry.lock().unwrap();
    if registry.grants.is_empty() {
        return;
    }
    let mut revoked = Vec::new();
    registry.grants.retain(|(id, _), (granted, _)| {
        let keep = *granted != owner;
        if !keep {
            revoked.push(*id);
        }
        keep
    });
    // Dropping a Worker socket unregisters it, which takes this lock.
    let unclaimed: Vec<ParkedWorker> = revoked
        .iter()
        .filter_map(|id| registry.parked_workers.remove(id))
        .collect();
    drop(registry);
    // A discarded socket's close has no reader (its request is the one that
    // was refused it), so its queue goes with it, including the close that a
    // buffer overflow queued.
    let ids: Vec<u64> = unclaimed.iter().map(|parked| parked.socket.id).collect();
    drop(unclaimed);
    for id in ids {
        ws_pull_unregister(id);
    }
}

/// Hand `owner` the socket a stateless Worker answered an upgrade with. The
/// Worker end lives in another isolate, so the owner gets a target with an
/// empty scope (no cell has one) that it can bind a client end to, or return.
pub(crate) fn ws_park_worker(socket: WorkerWebSocket, owner: u64) -> WsTarget {
    let target = WsTarget {
        id: socket.id,
        scope: String::new(),
        tunnel: None,
    };
    let shared = ws_registry();
    let mut registry = shared.lock().unwrap();
    registry
        .grants
        .insert((target.id, None), (owner, String::new()));
    let replaced = registry.parked_workers.insert(
        target.id,
        ParkedWorker {
            socket,
            buffered: 0,
            overflowed: false,
        },
    );
    drop(registry);
    drop(replaced);
    target
}

/// Take the parked Worker socket that `owner` was handed as `target`. The
/// grant is checked and the socket removed under one lock, so a request that
/// was not handed the target takes nothing, and a socket is taken once.
pub(crate) fn ws_take_parked_worker(target: &WsTarget, owner: u64) -> Option<WorkerWebSocket> {
    let registry = ws_registry();
    let mut registry = registry.lock().unwrap();
    if !ws_granted(&registry, target, owner) {
        return None;
    }
    let parked = registry.parked_workers.remove(&target.id)?;
    registry.grants.remove(&(target.id, None));
    Some(parked.socket)
}

/// Whether `owner` was handed exactly the response target `target`.
pub(crate) fn ws_target_granted(target: &WsTarget, owner: u64) -> bool {
    ws_granted(&ws_registry().lock().unwrap(), target, owner)
}

fn ws_granted(registry: &WsRegistry, target: &WsTarget, owner: u64) -> bool {
    registry
        .grants
        .get(&(target.id, target.tunnel))
        .is_some_and(|(granted, scope)| *granted == owner && *scope == target.scope)
}

/// Whether the caller may answer with `target`: a cell returning a socket it
/// accepted itself, or a request returning one the host handed it.
pub(crate) fn ws_may_return_target(caller: &WsCaller, target: &WsTarget) -> bool {
    let registry = ws_registry();
    let registry = registry.lock().unwrap();
    let own = !caller.cell.is_empty()
        && target.tunnel.is_none()
        && target.scope == caller.cell
        && registry
            .metadata
            .get(&target.id)
            .is_some_and(|meta| meta.scope == caller.cell);
    own || ws_granted(&registry, target, caller.owner)
}

pub fn ws_unregister(id: u64) {
    let meta = ws_registry().lock().unwrap().unregister(id);
    if let Some(meta) = meta.filter(|meta| !meta.hibernatable) {
        decrement_regular_ws(&meta.scope);
    }
}

/// Which channel a frame on this socket leaves by.
///
/// A hibernatable transport is `WsHibernatable`: the host pushes its messages
/// into the cell and captures what the handler emits. A turn the handler
/// suspends in releases its own batch on a ticket of its own, and the turn the
/// handler answers in releases its batch from the cell's barrier queue.
///
/// A socket the isolate opened and polls itself is `WsSelf`, and the two are
/// separate channels in the model for a concrete reason. That handler runs
/// inside the isolate's event loop, and that loop is what a captured frame
/// would be waiting on: the reply to a frame the gate is withholding never
/// arrives, so the loop never finishes, so the frame is never released. It
/// takes a durability ticket on the host runtime instead, which is a different
/// way of being held rather than not being held at all.
pub(crate) fn ws_channel(id: u64) -> celld_logic::Channel {
    let registry = ws_registry();
    let registry = registry.lock().unwrap();
    if registry
        .metadata
        .get(&id)
        .is_some_and(|meta| meta.hibernatable)
    {
        celld_logic::Channel::WsHibernatable
    } else {
        celld_logic::Channel::WsSelf
    }
}

/// The frames of one flush inside a socket's ordered queue.
///
/// A segment rather than a flat list of frames, because every flush holds a
/// gate ticket of its own. A later flush's frames can trail a write that an
/// earlier flush's ticket does not cover, so releasing a socket's whole queue
/// on the earlier verdict would send them before their own proof arrived. The
/// queue therefore drains its settled prefix and stops.
struct WsSegment {
    /// Names this segment to the flush that owns it. The position in the
    /// queue cannot: an earlier segment can drain first and move it.
    token: u64,
    frames: Vec<WsOut>,
    /// What the gate answered for this segment, once its flush has an answer.
    /// A segment with no owning flush carries `Ok` from the start: the frames
    /// are already released and only wait for the order in front of them.
    settled: Option<Result<(), String>>,
}

/// The frames one instance holds behind its output gates, and the flushes
/// that own them.
///
/// The fields are one invariant, so they are one value: a socket has a queue
/// exactly while the flushes counted in `flushes` will drain it, and a count
/// that falls must notify `done`. Held together, no caller can take the queue
/// of one instance of the services and the count of another.
#[derive(Default)]
pub(crate) struct WsFlushState {
    /// Frames held back because the handler that produced them has written
    /// something not yet durable, one queue of segments per socket.
    ///
    /// Every later frame for a socket that already holds frames joins the
    /// queue rather than overtaking it: a socket's frames must arrive in the
    /// order the script sent them. Ordering is a property of one socket,
    /// which is what the key says.
    ///
    /// Owned by the services, not by a thread. It is filled inside the
    /// isolate and drained by an op, and an op runs on the host runtime — so
    /// a thread-local queue was filled on one thread and taken, empty, on
    /// another. The frames never left the process, and because the queue
    /// stayed non-empty every later frame joined them.
    deferred: std::sync::Mutex<HashMap<u64, std::collections::VecDeque<WsSegment>>>,
    /// How many flushes still hold frames for a socket. A count, not a flag:
    /// one flush can finish and drain its segment while a later frame starts
    /// another.
    flushes: std::sync::Mutex<HashMap<u64, usize>>,
    /// Names the next segment. Monotonic within one instance's services, so
    /// a token identifies a segment for as long as any flush can name it.
    next_token: AtomicU64,
    done: tokio::sync::Notify,
}

impl WsFlushState {
    /// Send `frames` on their sockets, or hold each behind its socket's gate.
    ///
    /// One call is one flush: every socket the batch touches takes at most
    /// one segment, so a broadcast that one gate ticket covers costs one
    /// ticket rather than one for each client.
    ///
    /// `gated` is the core's answer for this batch's event. A socket that
    /// already holds frames joins them whatever that answer is, so a later
    /// frame cannot overtake an earlier one. An ungated batch therefore joins
    /// as a segment that is settled from the start, and a gated one joins as
    /// a segment this flush must release.
    ///
    /// Returns the guard for the flush this batch started, and only then, so
    /// the caller cannot leave a held segment with no flush behind it and
    /// cannot await a gate that holds nothing. The counts are taken while the
    /// queue lock is held: a teardown that reads them must not observe a
    /// queued frame with no flush behind it.
    pub(crate) fn emit_or_defer(
        self: &Arc<Self>,
        registry: &std::sync::Mutex<WsRegistry>,
        frames: impl IntoIterator<Item = (u64, WsOut)>,
        gated: bool,
    ) -> Option<WsFlushGuard> {
        // Held until every frame is either queued or sent. A flush runs on
        // another thread, so releasing between the check and the send would
        // let it drain its queue in between, putting a later frame ahead of
        // an earlier one.
        let mut deferred = self.deferred.lock().unwrap();
        let mut direct = Vec::new();
        let mut mine = std::collections::HashSet::new();
        let mut segments = Vec::new();
        for (id, out) in frames {
            if mine.contains(&id) {
                deferred
                    .get_mut(&id)
                    .and_then(std::collections::VecDeque::back_mut)
                    .expect("a socket this batch queued still holds its segment")
                    .frames
                    .push(out);
                continue;
            }
            let token = self.next_token.fetch_add(1, Ordering::Relaxed);
            match deferred.entry(id) {
                std::collections::hash_map::Entry::Vacant(_) if !gated => direct.push((id, out)),
                entry => {
                    entry.or_default().push_back(WsSegment {
                        token,
                        frames: vec![out],
                        settled: (!gated).then_some(Ok(())),
                    });
                    mine.insert(id);
                    if gated {
                        segments.push((id, token));
                    }
                }
            }
        }
        let flushing = (!segments.is_empty()).then(|| {
            let mut flushes = self.flushes.lock().unwrap();
            for (id, _) in &segments {
                *flushes.entry(*id).or_default() += 1;
            }
            drop(flushes);
            WsFlushGuard {
                state: self.clone(),
                segments,
            }
        });
        // Still under the queue lock: a frame this batch sends directly has
        // no queue on its socket, and a flush that acquired the lock first
        // cannot install one between the check above and this send.
        emit_frames(registry, direct);
        flushing
    }

    /// Reserve one captured frame's place in its socket's queue, inside the
    /// batch's single flush.
    ///
    /// The frame joins the flush's own segment while that segment is still
    /// the socket's tail, so a handler that sends many frames, or broadcasts
    /// one frame to many sockets, holds one segment per socket, as a batch
    /// through `emit_or_defer` does. A segment for each frame would cost a
    /// queue lock, a count, and a waiter wake-up for each frame at release.
    /// A frame that another event queued in between ends that segment, and
    /// this frame opens a new one behind it, so send order still holds.
    fn capture(
        self: &Arc<Self>,
        flush: &mut Option<WsFlushGuard>,
        tails: &mut HashMap<u64, u64>,
        id: u64,
        out: WsOut,
    ) {
        // One queue lock covers the tail check and the count, as in
        // `emit_or_defer`: a teardown must not observe a queued frame with no
        // flush behind it.
        let mut deferred = self.deferred.lock().unwrap();
        let queue = deferred.entry(id).or_default();
        let own_tail = tails
            .get(&id)
            .and_then(|token| queue.back_mut().filter(|segment| segment.token == *token));
        if let Some(segment) = own_tail {
            segment.frames.push(out);
            return;
        }
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        queue.push_back(WsSegment {
            token,
            frames: vec![out],
            settled: None,
        });
        *self.flushes.lock().unwrap().entry(id).or_default() += 1;
        tails.insert(id, token);
        flush
            .get_or_insert_with(|| WsFlushGuard {
                state: self.clone(),
                segments: Vec::new(),
            })
            .segments
            .push((id, token));
    }

    /// Wait until no flush holds frames for `id` any more.
    async fn await_flushes(&self, id: u64) {
        loop {
            // Registered before the count is read. A flush that finishes in
            // between must find a waiter to wake, or this parks forever on a
            // notification that already happened.
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.flushes.lock().unwrap().contains_key(&id) {
                return;
            }
            notified.await;
        }
    }

    /// Wait until no flush of this instance still owns deferred frames.
    async fn await_all_flushes(&self) {
        loop {
            // Register before observing the map, exactly as the per-socket
            // wait does. The final guard can otherwise notify between the
            // empty check and waiter registration, leaving shutdown parked
            // forever.
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.flushes.lock().unwrap().is_empty() {
                return;
            }
            notified.await;
        }
    }
}

/// The flush state of the services the caller runs under.
///
/// A flush task outlives the dispatch that spawned it and runs on a runtime
/// with no services of its own, so every caller that hands work to one
/// resolves the state here first and moves it in. Resolving inside the task
/// would answer from whichever instance that runtime reaches, which is the
/// process-wide sharing this state exists to end.
pub(crate) fn ws_flush_state() -> Arc<WsFlushState> {
    asyncrt::services().websockets().flush.clone()
}

/// The segments one flush holds, and the counts that name it to a teardown.
///
/// The two travel together because either alone is wrong: a segment with no
/// count lets a socket tear down over frames that have not left, and a count
/// with no segment parks that teardown forever.
///
/// The guard counts itself out on every exit path, including the ones that
/// run no code: a flush spawned onto a runtime that is already shutting down
/// is dropped unpolled, and a panic unwinds through it. It cannot help a
/// flush that is merely parked -- nothing drops, so nothing runs -- which is
/// what the teardown wait is bounded for.
///
/// It carries the state rather than resolving it on drop, because the drop
/// can run on a runtime that answers with another instance, or with none.
pub(crate) struct WsFlushGuard {
    state: Arc<WsFlushState>,
    /// The segment this flush owns on each socket the batch reached, as
    /// (socket, token).
    segments: Vec<(u64, u64)>,
}

impl WsFlushGuard {
    fn discard(self, registry: &std::sync::Mutex<WsRegistry>) {
        {
            let mut deferred = self.state.deferred.lock().unwrap();
            for (id, token) in &self.segments {
                if let Some(segment) = deferred
                    .get_mut(id)
                    .and_then(|queue| queue.iter_mut().find(|segment| segment.token == *token))
                {
                    segment.frames.clear();
                }
            }
        }
        self.release(registry, Ok(()));
    }

    /// Give the gate's verdict to every segment this flush holds, then
    /// deliver what each socket can now release.
    ///
    /// `held` is what the gate answered. `Err` means the frames describe a
    /// write the fleet may never have, so they must not be delivered.
    /// Dropping them and leaving the socket open is not an option -- a
    /// WebSocket is an ordered stream, and a peer cannot see a hole in one.
    /// It would read the frames on either side of the gap as consecutive.
    ///
    /// Close instead. A truncated stream is something the peer can detect and
    /// resynchronise from; a silently incomplete one is not. The cell is
    /// reset underneath this as well, but that is a separate path and this
    /// must not depend on its timing.
    ///
    /// Takes the guard by value, so the count this flush holds falls once its
    /// frames have left and never before.
    pub(crate) fn release(self, registry: &std::sync::Mutex<WsRegistry>, held: Result<(), String>) {
        // Keep the lock from the verdict through the registry send. Once a
        // queue is drained away, another release would otherwise look direct
        // and overtake these frames.
        let mut deferred = self.state.deferred.lock().unwrap();
        let mut sending = Vec::new();
        for (id, token) in &self.segments {
            if let Some(segment) = deferred
                .get_mut(id)
                .and_then(|queue| queue.iter_mut().find(|segment| segment.token == *token))
            {
                segment.settled = Some(held.clone());
            }
            drain_settled(&mut deferred, *id, &mut sending);
        }
        emit_frames(registry, sending);
    }
}

/// Take the frames a socket's queue can release: every segment up to the
/// first one whose gate has not answered.
///
/// A segment the gate refused ends the socket instead. Everything queued
/// behind it trails the same unproven write, so it is dropped with the
/// segment rather than sent as though the gap were not there.
fn drain_settled(
    deferred: &mut HashMap<u64, std::collections::VecDeque<WsSegment>>,
    id: u64,
    sending: &mut Vec<(u64, WsOut)>,
) {
    let Some(queue) = deferred.get_mut(&id) else {
        return;
    };
    let mut refused = false;
    while let Some(segment) = queue.front() {
        match &segment.settled {
            None => break,
            Some(Err(_)) => {
                refused = true;
                break;
            }
            Some(Ok(())) => {
                let segment = queue.pop_front().expect("the front segment is present");
                sending.extend(segment.frames.into_iter().map(|frame| (id, frame)));
            }
        }
    }
    if refused {
        deferred.remove(&id);
        sending.push((
            id,
            WsOut::Close(
                1011,
                "celld could not prove the write behind this message durable".to_string(),
            ),
        ));
    } else if queue.is_empty() {
        deferred.remove(&id);
    }
}

impl Drop for WsFlushGuard {
    fn drop(&mut self) {
        {
            let mut flushes = self.state.flushes.lock().unwrap();
            for (id, _) in &self.segments {
                let Some(count) = flushes.get_mut(id) else {
                    continue;
                };
                *count -= 1;
                if *count == 0 {
                    flushes.remove(id);
                }
            }
        }
        self.state.done.notify_waiters();
    }
}

/// Wait until no flush holds frames for `id` any more.
///
/// The socket's own teardown calls this. Closing reads the handler's output
/// with a non-blocking drain and, finding none, answers the peer with the
/// protocol echo of the close the peer itself sent -- so a close frame still
/// behind the gate is not merely late, it is replaced. The wait is bounded by
/// the gate: a cell with no barrier answers at once, a barrier settles when
/// its proof does, and an unprovable one still resolves the flush through its
/// fail-closed arm.
pub async fn ws_await_flushes(id: u64) {
    ws_flush_state().await_flushes(id).await;
}

/// Wait until no WebSocket flush of these services still owns deferred
/// frames.
///
/// Shutdown calls this after the cell handoff has settled every output gate
/// and before connection tasks can unregister their sockets. Waiting per
/// socket cannot enforce that ordering because socket teardown deliberately
/// skips its gate wait once the node is draining.
#[doc(hidden)]
pub async fn ws_await_all_flushes() {
    ws_flush_state().await_all_flushes().await;
}

/// Hand frames that cross no queue to the registry, under one lock.
///
/// The registry is a parameter rather than a lookup: a flush runs on a
/// runtime with no services of its own, so it must send to the instance that
/// owns the socket instead of to whichever instance that runtime reaches.
fn emit_frames(
    registry: &std::sync::Mutex<WsRegistry>,
    frames: impl IntoIterator<Item = (u64, WsOut)>,
) {
    let mut frames = frames.into_iter().peekable();
    if frames.peek().is_none() {
        return;
    }
    let mut registry = registry.lock().unwrap();
    for (id, out) in frames {
        registry.emit(id, out);
    }
}

/// Release a batch into each socket's ordered stream. A socket whose
/// durability-ticket queue is still present joins that queue, so an Actor
/// barrier release cannot overtake an earlier frame on the same socket.
pub fn ws_emit_batch(frames: impl Into<WsBatch>) {
    frames.into().release(Ok(()));
}

/// How many bytes a client may have queued towards one upstream connection.
///
/// The connector writes what is emitted to its socket from an unbounded
/// channel, so a client that sends faster than the upstream reads would grow
/// that channel without end. The task that reads the client reserves room here
/// first and waits while the queue is full, which stops reading the client and
/// lets the client's own connection push back. The connector gives the room
/// back as it takes each frame off the channel.
///
/// A connector that nobody sends to pays one atomic load per frame: the room
/// counts nothing until the first reservation.
#[derive(Default)]
pub struct WsRoom {
    queued: std::sync::atomic::AtomicUsize,
    counting: std::sync::atomic::AtomicBool,
    closed: std::sync::atomic::AtomicBool,
    waiting: std::sync::atomic::AtomicUsize,
    freed: tokio::sync::Notify,
}

/// What a frame is charged against a socket's room, and a parked socket's
/// buffer.
pub fn ws_out_bytes(out: &WsOut) -> usize {
    size_of::<WsOut>()
        + match out {
            WsOut::Text(text) => text.len(),
            WsOut::Binary(bytes) => bytes.len(),
            WsOut::Close(_, reason) => reason.len(),
        }
}

/// Counts a task that waits for room, so a release only wakes when needed.
struct WsRoomWaiter<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for WsRoomWaiter<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl WsRoom {
    fn try_take(&self, bytes: usize) -> bool {
        self.queued
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |queued| {
                (queued == 0 || queued + bytes <= WS_PULL_QUEUE_MAX_BYTES).then(|| queued + bytes)
            })
            .is_ok()
    }

    /// Wait for room for `bytes`. One frame larger than the cap is admitted
    /// alone, into an empty queue. False once the connection is gone.
    pub async fn reserve(&self, bytes: usize) -> bool {
        self.counting.store(true, Ordering::SeqCst);
        if self.closed.load(Ordering::SeqCst) {
            return false;
        }
        if self.try_take(bytes) {
            return true;
        }
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let _waiter = WsRoomWaiter(&self.waiting);
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if self.closed.load(Ordering::SeqCst) {
                return false;
            }
            if self.try_take(bytes) {
                return true;
            }
            freed.await;
        }
    }

    /// Frames queued before the first reservation were never reserved, so
    /// this never goes below zero.
    pub fn release(&self, bytes: usize) {
        if !self.counting.load(Ordering::Relaxed) {
            return;
        }
        let _ = self
            .queued
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |queued| {
                Some(queued.saturating_sub(bytes))
            });
        if self.waiting.load(Ordering::SeqCst) > 0 {
            self.freed.notify_waiters();
        }
    }

    /// Whether a client has sent to this connection.
    pub fn is_counting(&self) -> bool {
        self.counting.load(Ordering::Relaxed)
    }

    pub fn queued(&self) -> usize {
        self.queued.load(Ordering::SeqCst)
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.freed.notify_waiters();
    }
}

/// How much a Worker may have queued towards one connection that is not
/// reading before the socket is closed with 1011. One frame larger than this
/// still goes, into an empty queue.
pub const WS_BACKLOG_MAX_BYTES: usize = 16 * 1024 * 1024;
/// The reason of the 1011 close a socket gets when its send backlog fills.
pub const WS_BACKLOG_FULL: &str = "WebSocket send backlog is full";

/// What `WsBacklog::admit` decided for one frame.
enum WsAdmit {
    Send,
    /// The frame that overflowed the backlog: it is not sent, and a close
    /// takes its place.
    Overflow,
    /// A frame after the overflow.
    Drop,
}

/// The bytes a Worker has queued on the output channel of a socket whose
/// connector writes them to a peer: the registry adds each frame it queues and
/// the connector gives it back as it takes the frame off the channel. Only a
/// socket whose connector asked for one (`ws_backlog`) is counted, so a channel
/// that nobody releases is never charged.
///
/// This bounds what a peer that stops reading makes the node hold. The queue
/// toward a Worker is the pull queue and the room above; this is the other
/// direction.
#[derive(Default)]
pub struct WsBacklog {
    queued: std::sync::atomic::AtomicUsize,
    overflowed: std::sync::atomic::AtomicBool,
    /// When the backlog filled, set before `overflowed` is, so whoever sees the
    /// flag finds the time. The overflow is final for the socket: nothing resets
    /// either, later frames are dropped and a close takes their place.
    overflowed_at: std::sync::OnceLock<tokio::time::Instant>,
    /// Whether a close was admitted: later ones are dropped.
    close_admitted: std::sync::atomic::AtomicBool,
    /// Wakes whoever waits for the backlog to fill, so a write already in
    /// progress can be bounded from that moment.
    filled: tokio::sync::Notify,
}

impl WsBacklog {
    fn admit(&self, out: &WsOut) -> WsAdmit {
        if self.overflowed.load(Ordering::SeqCst) {
            return WsAdmit::Drop;
        }
        let bytes = ws_out_bytes(out);
        // A close is tiny and terminal, and the host issues some itself (a
        // generation swap, an output gate that could not prove a write
        // durable, a stopped facet): it keeps its code and reason however full
        // the queue is, and is counted so the connector's release balances.
        // Only the first one: a socket has one close, and a Worker that calls
        // close() again and again must not grow the queue past the cap.
        if matches!(out, WsOut::Close(..)) {
            if self.close_admitted.swap(true, Ordering::SeqCst) {
                return WsAdmit::Drop;
            }
            self.add(bytes);
            return WsAdmit::Send;
        }
        // The check and the add are one atomic step, so a release between
        // them cannot turn an empty queue into an overflow: the frame is
        // refused only against the total it was compared with.
        let admitted = self
            .queued
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |queued| {
                (queued == 0 || queued + bytes <= WS_BACKLOG_MAX_BYTES).then(|| queued + bytes)
            })
            .is_ok();
        if admitted {
            return WsAdmit::Send;
        }
        self.overflowed_at.get_or_init(tokio::time::Instant::now);
        if self.overflowed.swap(true, Ordering::SeqCst) {
            return WsAdmit::Drop;
        }
        // The close that replaces the frame is released like any other.
        self.add(ws_out_bytes(&WsOut::Close(1011, WS_BACKLOG_FULL.into())));
        self.filled.notify_waiters();
        WsAdmit::Overflow
    }

    fn add(&self, bytes: usize) {
        self.queued.fetch_add(bytes, Ordering::SeqCst);
    }

    /// Give back a frame the connector took off the channel.
    pub fn release(&self, bytes: usize) {
        let _ = self
            .queued
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |queued| {
                Some(queued.saturating_sub(bytes))
            });
    }

    /// Whether the backlog filled: the peer reads nothing, so a write to it
    /// should not be waited on for long.
    pub fn is_overflowed(&self) -> bool {
        self.overflowed.load(Ordering::SeqCst)
    }

    /// When the backlog filled, `None` while it has not.
    pub fn overflowed_at(&self) -> Option<tokio::time::Instant> {
        self.overflowed_at.get().copied()
    }

    pub fn queued(&self) -> usize {
        self.queued.load(Ordering::SeqCst)
    }

    /// Resolves once the backlog has filled, however long a write that was
    /// already under way has been going.
    pub async fn wait_overflowed(&self) {
        loop {
            let filled = self.filled.notified();
            tokio::pin!(filled);
            filled.as_mut().enable();
            if self.is_overflowed() {
                return;
            }
            filled.await;
        }
    }
}

/// The backlog of socket `id`, counting from now on. The connector that owns
/// the socket asks for it before it registers its channel, and releases every
/// frame it takes off the channel.
pub fn ws_backlog(id: u64) -> Arc<WsBacklog> {
    ws_registry()
        .lock()
        .unwrap()
        .backlogs
        .entry(id)
        .or_default()
        .clone()
}

/// The room of socket `id`'s connection, created by the connector that owns it.
pub fn ws_room(id: u64) -> Arc<WsRoom> {
    ws_registry()
        .lock()
        .unwrap()
        .rooms
        .entry(id)
        .or_default()
        .clone()
}

/// Close one socket. A forced generation swap closes the regular and
/// outbound sockets that pin a cell to its old isolate and nothing else: the
/// cell stays on this node, so its hibernatable sockets and auto-response
/// pair survive, which `ws_close_scope` would take with it.
pub fn ws_close(id: u64, code: u16, reason: &str) {
    ws_registry()
        .lock()
        .unwrap()
        .emit(id, WsOut::Close(code, reason.to_string()));
}

/// Break a cell's sockets: the output gate could not prove a write durable, so
/// close every socket the cell owns rather than let a client keep a connection
/// whose acknowledged effects may not have persisted (a reset DO).
///
/// The sockets of the cell's facets close too. A facet's writes trail the
/// root cell's gate, and the facet does not outlive its root.
pub fn ws_close_scope(scope: &str, code: u16, reason: &str) {
    let mut scopes = vec![scope.to_string()];
    {
        let registry = ws_registry();
        let mut registry = registry.lock().unwrap();
        let ids: Vec<u64> = registry
            .metadata
            .iter()
            .filter(|(_, meta)| {
                let facet_of_scope = meta.facet.as_ref().is_some_and(|facet| facet.root == scope);
                if facet_of_scope && !scopes.contains(&meta.scope) {
                    scopes.push(meta.scope.clone());
                }
                meta.scope == scope || facet_of_scope
            })
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            registry.emit(id, WsOut::Close(code, reason.to_string()));
        }
    }
    // A reset cell is a new actor; workerd's hibernation manager dies with
    // the old one and takes the auto-response pair with it.
    let pairs = ws_auto_responses();
    let mut pairs = pairs.lock().unwrap();
    for scope in &scopes {
        pairs.remove(scope);
    }
}

/// Close the sockets of a facet that stopped: an abort, a delete, or its
/// root's give-back.
///
/// No later event can reach the facet, and a facet restarted under the same
/// name is a new actor that never accepted these sockets. Leaving them open
/// would accept frames that no handler can receive. 1001 is the code for an
/// endpoint that is going away.
pub(crate) fn ws_close_facet(scope: &str, reason: &str) {
    ws_auto_responses().lock().unwrap().remove(scope);
    let registry = ws_registry();
    let mut registry = registry.lock().unwrap();
    let ids: Vec<u64> = registry
        .metadata
        .iter()
        .filter(|(_, meta)| meta.scope == scope && meta.facet.is_some())
        .map(|(id, _)| *id)
        .collect();
    for id in ids {
        registry.emit(id, WsOut::Close(1001, reason.to_string()));
    }
}

#[cfg(test)]
mod parked_worker_tests {
    use super::*;

    /// A Worker socket as the loader hands it over: registered, with a frame
    /// channel, and parked for `owner`.
    fn park(id: u64, owner: u64) -> (WsTarget, WsPullReceiver) {
        let (inbound, receiver) = ws_pull_channel();
        ws_register_outbound(id, "", None);
        let target = ws_park_worker(WorkerWebSocket { id, inbound }, owner);
        (target, receiver)
    }

    #[test]
    fn only_the_request_that_was_handed_a_parked_socket_takes_it() {
        let (target, _receiver) = park(9_100_001, 7_001);
        assert!(
            ws_take_parked_worker(&target, 7_002).is_none(),
            "another request"
        );
        assert!(ws_take_parked_worker(&target, 7_001).is_some());
        assert!(
            ws_take_parked_worker(&target, 7_001).is_none(),
            "taken once"
        );
    }

    #[test]
    fn a_parked_socket_nobody_claimed_goes_with_its_request() {
        let (target, _receiver) = park(9_100_002, 7_003);
        ws_revoke_grants(7_003);
        let registry = ws_registry();
        let registry = registry.lock().unwrap();
        assert!(!registry.parked_workers.contains_key(&target.id));
        assert!(!registry.metadata.contains_key(&target.id));
    }

    #[tokio::test]
    async fn a_worker_cannot_fill_a_parked_socket_past_its_limit() {
        let id = 9_100_003;
        let (target, mut receiver) = park(id, 7_004);
        let frame = || WsOut::Binary(vec![0; 64 * 1024]);
        let registry = ws_registry();
        for _ in 0..PARKED_WS_BUFFER_MAX_BYTES / (64 * 1024) + 4 {
            registry.lock().unwrap().emit(id, frame());
        }
        // The Worker is told, and whoever binds the socket later reads the
        // close instead of a megabyte of frames.
        assert!(matches!(
            receiver.recv().await,
            Some(WsPull::Close(1009, _, true))
        ));
        let registry = registry.lock().unwrap();
        let pending = &registry.metadata[&id].pending;
        assert!(
            matches!(pending.as_slice(), [WsOut::Close(1009, _)]),
            "{}",
            pending.len()
        );
        drop(registry);
        ws_revoke_grants(7_004);
        assert!(!ws_target_granted(&target, 7_004));
        // The overflow close nobody will read is gone with the socket.
        assert!(!ws_pull().lock().unwrap().contains_key(&id));
    }

    #[test]
    fn a_revoked_parked_socket_leaves_no_pull_queue() {
        let id = 9_100_004;
        let (inbound, receiver) = ws_pull_channel();
        ws_pull_register(id, receiver);
        ws_register_outbound(id, "", None);
        let sender = inbound.clone();
        ws_park_worker(WorkerWebSocket { id, inbound }, 7_005);
        sender
            .send_close(1001, "gone".into(), true)
            .is_ok()
            .then_some(())
            .unwrap();
        ws_revoke_grants(7_005);
        assert!(!ws_pull().lock().unwrap().contains_key(&id));
        assert!(!ws_registry()
            .lock()
            .unwrap()
            .pull_retention
            .contains_key(&id));
    }

    /// A handed-off socket whose sender dropped with a close queued.
    fn handed_off(id: u64) -> WsPullSender {
        let (inbound, receiver) = ws_pull_channel();
        ws_pull_register(id, receiver);
        ws_register_outbound(id, "", None);
        inbound
    }

    #[test]
    fn an_output_channel_registers_only_while_its_socket_is_open() {
        let (open_tx, _open_rx) = tokio::sync::mpsc::unbounded_channel();
        let (gone_tx, mut gone_rx) = tokio::sync::mpsc::unbounded_channel();
        ws_register_outbound(9_100_020, "", None);
        assert!(ws_register_if_open(9_100_020, open_tx));
        assert!(ws_output_registered(9_100_020));
        ws_unregister(9_100_020);
        assert!(!ws_register_if_open(9_100_020, gone_tx));
        assert!(!ws_output_registered(9_100_020));
        assert!(gone_rx.try_recv().is_err(), "the sender was dropped");
    }

    #[test]
    fn retiring_the_reader_clears_a_closed_queue_the_sender_left() {
        let id = 9_100_005;
        let inbound = handed_off(id);
        inbound
            .send_close(1000, String::new(), true)
            .is_ok()
            .then_some(())
            .unwrap();
        drop(WorkerWebSocket { id, inbound });
        assert!(
            ws_pull().lock().unwrap().contains_key(&id),
            "kept for its reader"
        );
        ws_retire_handoff_readers(vec![id]);
        assert!(!ws_pull().lock().unwrap().contains_key(&id));
        assert!(!ws_registry()
            .lock()
            .unwrap()
            .pull_retention
            .contains_key(&id));
    }

    #[test]
    fn a_sender_that_drops_after_the_reader_retired_clears_its_queue() {
        let id = 9_100_006;
        let inbound = handed_off(id);
        let socket = WorkerWebSocket {
            id,
            inbound: inbound.clone(),
        };
        ws_retire_handoff_readers(vec![id]);
        inbound
            .send_close(1000, String::new(), true)
            .is_ok()
            .then_some(())
            .unwrap();
        drop(socket);
        assert!(!ws_pull().lock().unwrap().contains_key(&id));
        assert!(!ws_registry()
            .lock()
            .unwrap()
            .pull_retention
            .contains_key(&id));
    }

    #[test]
    fn a_sender_that_drops_after_its_reader_consumed_the_close_leaves_no_entry() {
        let id = 9_100_007;
        let inbound = handed_off(id);
        let socket = WorkerWebSocket {
            id,
            inbound: inbound.clone(),
        };
        inbound
            .send_close(1000, String::new(), true)
            .is_ok()
            .then_some(())
            .unwrap();
        // The reader consumed the close and its socket was removed.
        ws_pull_unregister(id);
        ws_retire_handoff_readers(vec![id]);
        drop(socket);
        assert!(!ws_pull().lock().unwrap().contains_key(&id));
        assert!(!ws_registry()
            .lock()
            .unwrap()
            .pull_retention
            .contains_key(&id));
    }

    /// Frames queued to a connection whose connector counts them go through
    /// until 16 MiB wait; the frame past that becomes a 1011 close, and what
    /// the Worker sends afterwards is dropped. A connector that takes a frame
    /// off the channel gives its bytes back.
    #[test]
    fn a_worker_cannot_queue_past_the_backlog_toward_a_peer_that_is_not_reading() {
        let id = 9_100_030;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = ws_backlog(id);
        ws_register(id, tx);
        let frame = || WsOut::Binary(vec![0; 1024 * 1024]);
        let registry = ws_registry();
        let mut sent = 0;
        while sent < 64 {
            registry.lock().unwrap().emit(id, frame());
            sent += 1;
            if backlog.is_overflowed() {
                break;
            }
        }
        // 16 frames of a MiB plus their headers do not fit in 16 MiB.
        assert_eq!(sent, 16);
        registry.lock().unwrap().emit(id, frame());
        let mut taken = Vec::new();
        while let Ok(out) = rx.try_recv() {
            backlog.release(ws_out_bytes(&out));
            taken.push(out);
        }
        assert_eq!(taken.len(), 16, "15 frames, the close, and nothing after");
        assert!(matches!(taken[15], WsOut::Close(1011, _)));
        assert_eq!(backlog.queued(), 0);
        ws_unregister(id);
    }

    /// One frame larger than the whole backlog is queued alone.
    #[test]
    fn a_frame_larger_than_the_backlog_goes_into_an_empty_queue() {
        let id = 9_100_031;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = ws_backlog(id);
        ws_register(id, tx);
        let registry = ws_registry();
        registry
            .lock()
            .unwrap()
            .emit(id, WsOut::Binary(vec![0; 32 * 1024 * 1024]));
        assert!(!backlog.is_overflowed());
        assert!(matches!(rx.try_recv(), Ok(WsOut::Binary(bytes)) if bytes.len() == 32 << 20));
        ws_unregister(id);
    }

    /// A socket whose connector never asked for a backlog is not counted, so a
    /// channel nobody releases cannot be charged into an overflow.
    #[test]
    fn a_socket_without_a_counting_connector_is_not_limited() {
        let id = 9_100_032;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        ws_register(id, tx);
        let registry = ws_registry();
        for _ in 0..24 {
            registry
                .lock()
                .unwrap()
                .emit(id, WsOut::Binary(vec![0; 1024 * 1024]));
        }
        let mut count = 0;
        while rx.try_recv().is_ok() {
            count += 1;
        }
        assert_eq!(count, 24);
        ws_unregister(id);
    }

    /// What a Worker sends before its connector registers is capped like what
    /// it sends later: 17 MiB queued early ends in a 1011, not in 17 MiB
    /// handed to the connector.
    #[test]
    fn frames_sent_before_the_connector_registers_are_capped_too() {
        let id = 9_100_033;
        ws_register_outbound(id, "", None);
        let registry = ws_registry();
        for _ in 0..17 {
            registry
                .lock()
                .unwrap()
                .emit(id, WsOut::Binary(vec![0; 1024 * 1024]));
        }
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = ws_backlog(id);
        ws_register(id, tx);
        let mut data = 0;
        let mut close = None;
        while let Ok(out) = rx.try_recv() {
            match out {
                WsOut::Close(code, _) => close = Some(code),
                _ => data += 1,
            }
        }
        assert_eq!(close, Some(1011), "{data} frames came through");
        assert!(data < 17, "{data} frames came through");
        assert!(backlog.is_overflowed());
        ws_unregister(id);
    }

    /// A release racing an admission is never read as an overflow: with the
    /// consumer taking each frame the producer queues, and never more than
    /// two outstanding, the backlog cannot fill however the two interleave.
    #[test]
    fn a_release_racing_an_admission_never_overflows_a_draining_backlog() {
        let backlog = Arc::new(WsBacklog::default());
        let frame = WsOut::Binary(vec![0; 4 * 1024 * 1024]);
        let bytes = ws_out_bytes(&frame);
        let outstanding = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let consumer = {
            let (backlog, outstanding) = (backlog.clone(), outstanding.clone());
            std::thread::spawn(move || {
                let mut released = 0;
                while released < 20_000 {
                    if outstanding
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                        .is_ok()
                    {
                        backlog.release(bytes);
                        released += 1;
                    }
                }
            })
        };
        for _ in 0..20_000 {
            while outstanding.load(Ordering::SeqCst) >= 2 {
                std::hint::spin_loop();
            }
            assert!(matches!(backlog.admit(&frame), WsAdmit::Send));
            outstanding.fetch_add(1, Ordering::SeqCst);
        }
        consumer.join().unwrap();
        assert!(!backlog.is_overflowed());
        assert_eq!(backlog.queued(), 0);
    }

    /// The close queued for early frames that overflow is logged as the one
    /// for later frames is; the frames past it are dropped.
    #[test]
    fn early_frames_past_the_cap_drop_what_follows_the_close() {
        let id = 9_100_034;
        ws_register_outbound(id, "", None);
        let registry = ws_registry();
        for _ in 0..20 {
            registry
                .lock()
                .unwrap()
                .emit(id, WsOut::Binary(vec![0; 1024 * 1024]));
        }
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let _backlog = ws_backlog(id);
        ws_register(id, tx);
        let mut frames = Vec::new();
        while let Ok(out) = rx.try_recv() {
            frames.push(out);
        }
        let closes = frames
            .iter()
            .filter(|out| matches!(out, WsOut::Close(1011, _)))
            .count();
        assert_eq!(closes, 1, "{} frames", frames.len());
        assert!(matches!(frames.last(), Some(WsOut::Close(1011, _))));
        ws_unregister(id);
    }

    /// The host's own closes keep their code near a full queue: a stopped
    /// facet's 1001 is not turned into the generic 1011 of the backlog, and a
    /// close issued after the backlog filled is dropped, not queued behind it.
    #[test]
    fn a_host_close_keeps_its_code_near_a_full_queue() {
        let id = 9_100_035;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = ws_backlog(id);
        ws_register(id, tx);
        let registry = ws_registry();
        for _ in 0..15 {
            registry
                .lock()
                .unwrap()
                .emit(id, WsOut::Binary(vec![0; 1024 * 1024]));
        }
        // One more frame takes the queue to one byte short of the cap, so no
        // close could be admitted by size.
        let room = WS_BACKLOG_MAX_BYTES - backlog.queued() - size_of::<WsOut>() - 1;
        registry
            .lock()
            .unwrap()
            .emit(id, WsOut::Binary(vec![0; room]));
        assert!(!backlog.is_overflowed());
        assert_eq!(backlog.queued(), WS_BACKLOG_MAX_BYTES - 1);
        registry
            .lock()
            .unwrap()
            .emit(id, WsOut::Close(1001, "facet stopped".into()));
        assert!(!backlog.is_overflowed(), "a close filled the backlog");
        let mut last = None;
        while let Ok(out) = rx.try_recv() {
            backlog.release(ws_out_bytes(&out));
            last = Some(out);
        }
        assert!(
            matches!(&last, Some(WsOut::Close(1001, reason)) if reason == "facet stopped"),
            "{last:?}"
        );
        assert_eq!(backlog.queued(), 0);
        ws_unregister(id);
    }

    #[test]
    fn a_host_close_after_the_backlog_filled_is_dropped() {
        let id = 9_100_036;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = ws_backlog(id);
        ws_register(id, tx);
        let registry = ws_registry();
        for _ in 0..20 {
            registry
                .lock()
                .unwrap()
                .emit(id, WsOut::Binary(vec![0; 1024 * 1024]));
        }
        assert!(backlog.is_overflowed());
        registry
            .lock()
            .unwrap()
            .emit(id, WsOut::Close(1001, "facet stopped".into()));
        let mut closes = Vec::new();
        while let Ok(out) = rx.try_recv() {
            if let WsOut::Close(code, _) = out {
                closes.push(code);
            }
        }
        assert_eq!(closes, vec![1011]);
        ws_unregister(id);
    }

    /// A Worker that calls close() again and again queues one close: the
    /// first keeps its code, the rest are dropped, and the queue does not grow.
    #[test]
    fn repeated_closes_do_not_grow_the_queue() {
        let id = 9_100_037;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = ws_backlog(id);
        ws_register(id, tx);
        let registry = ws_registry();
        for round in 0..1000 {
            registry
                .lock()
                .unwrap()
                .emit(id, WsOut::Close(4000 + (round % 10) as u16, "again".into()));
        }
        let mut codes = Vec::new();
        while let Ok(out) = rx.try_recv() {
            backlog.release(ws_out_bytes(&out));
            if let WsOut::Close(code, _) = out {
                codes.push(code);
            }
        }
        assert_eq!(codes, vec![4000]);
        assert_eq!(backlog.queued(), 0);
        ws_unregister(id);
    }

    /// Frames a client relays to an upstream and frames the Worker queues share
    /// one channel and one counter: the counter always equals the bytes really
    /// queued, so taking a relayed frame never releases the Worker's.
    #[tokio::test]
    async fn relayed_frames_and_worker_frames_are_counted_together() {
        let id = 9_100_038;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = ws_backlog(id);
        let room = ws_room(id);
        ws_register(id, tx.clone());
        let link = UpstreamLink {
            outbound: Some(tx),
            room: Some(room.clone()),
            backlog: Some(backlog.clone()),
        };
        let relayed = WsOut::Binary(vec![0; 64 * 1024]);
        let worker = WsOut::Binary(vec![0; 1024]);
        let (relayed_bytes, worker_bytes) = (ws_out_bytes(&relayed), ws_out_bytes(&worker));
        link.send(relayed).await;
        ws_registry().lock().unwrap().emit(id, worker);
        assert_eq!(backlog.queued(), relayed_bytes + worker_bytes);
        // The connector takes the relayed frame: only its bytes are given back.
        let first = rx.try_recv().unwrap();
        room.release(ws_out_bytes(&first));
        backlog.release(ws_out_bytes(&first));
        assert_eq!(backlog.queued(), worker_bytes);
        link.close(1000, "bye");
        let close_bytes = ws_out_bytes(&WsOut::Close(1000, "bye".into()));
        assert_eq!(backlog.queued(), worker_bytes + close_bytes);
        while let Ok(out) = rx.try_recv() {
            backlog.release(ws_out_bytes(&out));
        }
        assert_eq!(backlog.queued(), 0);
        ws_unregister(id);
    }

    /// Frames a client relays to a returned socket's upstream meet the same cap
    /// as the Worker's: with the Worker's frames nearly filling the channel, the
    /// relayed frame that does not fit becomes the 1011 close, and the room it
    /// reserved is given back.
    #[tokio::test]
    async fn a_relayed_frame_past_the_cap_closes_the_returned_socket_with_1011() {
        let id = 9_100_039;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = ws_backlog(id);
        let room = ws_room(id);
        ws_register(id, tx.clone());
        let link = UpstreamLink {
            outbound: Some(tx),
            room: Some(room.clone()),
            backlog: Some(backlog.clone()),
        };
        for _ in 0..15 {
            ws_registry()
                .lock()
                .unwrap()
                .emit(id, WsOut::Binary(vec![0; 1024 * 1024]));
        }
        assert!(!backlog.is_overflowed());
        link.send(WsOut::Binary(vec![0; 2 * 1024 * 1024])).await;
        assert!(backlog.is_overflowed());
        let mut last = None;
        while let Ok(out) = rx.try_recv() {
            backlog.release(ws_out_bytes(&out));
            last = Some(out);
        }
        assert!(matches!(last, Some(WsOut::Close(1011, _))), "{last:?}");
        assert_eq!(room.queued(), 0, "the relayed frame kept its room");
        assert_eq!(backlog.queued(), 0);
        ws_unregister(id);
    }
}
