// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! WebSockets on the ingress: accepting them, proxying them to the owner,
//! and the tasks that pump each one.
//!
//! A socket outlives the request that opened it, so each becomes its own
//! task. Three shapes exist — a local socket to a cell on this node, a
//! socket proxied to the owning peer, and a socket the worker opened
//! outbound — and they differ only in what sits on the far end.
use super::*;

/// Where the events of one socket go.
///
/// Resolved once, when the socket's task starts, and passed to every event of
/// the socket. The core's cancel path closes a socket and unregisters it
/// before the socket task dispatches the close, so a route read again at
/// that point would find no facet record and name the facet's scope as a
/// cell. Routing a request to that scope starts an activation for a cell
/// that no Worker exports.
#[derive(Clone)]
enum SocketRoute {
    /// A socket that a cell accepted.
    Cell(String),
    /// A socket that a Durable Object facet accepted. Routing, activity, and
    /// the output gate belong to the root cell. Only the handler runs in
    /// the facet.
    Facet {
        scope: String,
        facet: celld::js::FacetSocket,
    },
}

impl SocketRoute {
    /// Read the route of `target` while it is still registered.
    fn of(target: &celld::js::WsTarget) -> Self {
        match celld::js::ws_facet(target.id) {
            Some(facet) => Self::Facet {
                scope: target.scope.clone(),
                facet,
            },
            None => Self::Cell(target.scope.clone()),
        }
    }

    /// The scope that accepted the socket: the cell, or the facet.
    fn scope(&self) -> &str {
        match self {
            Self::Cell(cell) => cell,
            Self::Facet { scope, .. } => scope,
        }
    }

    /// The cell that owns the socket.
    fn cell(&self) -> &str {
        match self {
            Self::Cell(cell) => cell,
            Self::Facet { facet, .. } => &facet.root,
        }
    }
}

async fn dispatch_ws_message(
    app: &AppHandle,
    socket: &SocketRoute,
    ws_id: u64,
    data: celld::js::WsIn,
) -> anyhow::Result<()> {
    let scope = socket.scope();
    // The auto-response short circuit: a matched text frame is answered here
    // in the shell and never becomes a `webSocketMessage`. No routing, no
    // activity, no wake — a hibernated cell stays hibernated, which is the
    // feature.
    if let celld::js::WsIn::Text(text) = &data {
        if let Some(response) = celld::js::ws_auto_response(scope, ws_id, text) {
            celld::js::ws_emit_batch(vec![(ws_id, celld::js::WsOut::Text(response))]);
            return Ok(());
        }
    }
    let Routed { request, route } = app
        .websocket_request(socket.cell().to_string(), ws_id)
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    // The handler's output must reach the gate even when the caller stops
    // waiting. A socket task stops reading, and drops this future, once its own
    // socket closes, but the handler it started runs on regardless. A dropped
    // reply loses a captured batch that already reserved places on other
    // sockets, and a lost batch must close those sockets with 1011 because the
    // gate never answered for it. A task, which a dropped handle only
    // detaches, therefore owns everything from the handoff on. Routing stays
    // above it: a message the cell never received has no output to lose.
    let app = app.clone();
    let scope = scope.to_string();
    let socket = socket.clone();
    let (started, receive) = tokio::sync::oneshot::channel();
    let delivery = celld::asyncrt::spawn(async move {
        deliver_ws_message(&app, &socket, request, ws_id, data, started).await
    });
    // The reader waits only until the first turn. Keep observing completion:
    // ignoring the detached task would hide failures and leave a broken
    // connection open. The delivery still owns its activity and output gate
    // handoff even if this socket closes while the handler is suspended.
    celld::asyncrt::spawn(async move {
        let failure = match delivery.await {
            Ok(Ok(())) => return,
            Ok(Err(error)) => format!("{error:#}"),
            Err(panic) => format!("WebSocket message delivery panicked: {panic}"),
        };
        tracing::warn!(scope, ws_id, %failure, "WebSocket message delivery failed");
        celld::js::ws_close(ws_id, 1011, "WebSocket message delivery failed");
    })
    .detach();
    receive.await.context("WebSocket message did not start")
}

/// Run `webSocketMessage` and hand its output to the cell's barrier queue.
async fn deliver_ws_message(
    app: &AppHandle,
    socket: &SocketRoute,
    request: u64,
    ws_id: u64,
    data: celld::js::WsIn,
    started: tokio::sync::oneshot::Sender<()>,
) -> anyhow::Result<()> {
    let scope = socket.cell();
    let activity = app.activity(request, scope.to_string());
    let runtime = app.runtime.as_ref().context("no cell runtime")?;
    let dispatched = match socket {
        SocketRoute::Cell(cell) => runtime.ws_message(cell.clone(), ws_id, data, started).await,
        SocketRoute::Facet { scope, facet } => {
            runtime
                .facet_ws_message(scope.clone(), facet, ws_id, data, started)
                .await
        }
    };
    let dispatch = match dispatched {
        Ok(dispatch) => dispatch,
        // A handler that failed after it committed opens the barrier a
        // successful writer's batch opens, with no frames behind it: the
        // commit is as unproven either way, and a read-only batch or response
        // that followed would otherwise trail nothing and reveal it (#715).
        // The frames it captured before it failed are dropped, as before.
        //
        // A facet's failed handler opens no barrier. Its position counts in
        // the facet's stream, which the root cell's gate would read as its
        // own, and the facet's next output proves that whole stream anyway.
        Err(error) => {
            let position = match socket {
                SocketRoute::Cell(_) => celld::js::failed_write_position(&error),
                SocketRoute::Facet { .. } => None,
            };
            if let Some(position) = position {
                // The barrier is registered before the activity guard
                // drops: the core reads the still-pinned request when it
                // opens the barrier, and a guard dropped first would let
                // the cell be released under an unregistered write.
                if let Err(stopped) = app
                    .ws_output(request, scope.to_string(), Vec::new(), Some(position), None)
                    .await
                {
                    tracing::warn!(scope, position, %stopped, "no barrier for a failed webSocketMessage handler's write");
                }
            }
            drop(activity);
            return Err(error);
        }
    };
    // A read-only frame can reveal another event's unproven write, so all
    // captured frames pass through the cell's barrier queue before emission.
    if !dispatch.frames.is_empty() || dispatch.write_position.is_some() {
        if let Err(stopped) = app
            .ws_output(
                request,
                scope.to_string(),
                dispatch.frames,
                dispatch.write_position,
                dispatch.observed_position,
            )
            .await
        {
            tracing::warn!(scope, %stopped, "no barrier for a webSocketMessage handler's output");
        }
    }
    drop(activity);
    Ok(())
}

async fn dispatch_ws_closed(
    app: &AppHandle,
    socket: &SocketRoute,
    ws_id: u64,
    code: u16,
    reason: String,
    was_clean: bool,
) -> anyhow::Result<()> {
    let scope = socket.scope();
    let Routed { request, route } = app
        .websocket_request(socket.cell().to_string(), ws_id)
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket close {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    let _activity = app.activity(request, socket.cell().to_string());
    let runtime = app.runtime.as_ref().context("no cell runtime")?;
    match socket {
        SocketRoute::Cell(cell) => {
            let answer = runtime
                .ws_closed(cell.clone(), ws_id, code, reason, was_clean)
                .await;
            gate_lifecycle_write(app, request, cell, &answer).await;
            answer.map(|_| ())
        }
        // No lifecycle barrier, for the reason a failed facet message opens
        // none.
        SocketRoute::Facet { scope, facet } => {
            runtime
                .facet_ws_closed(scope.clone(), facet, ws_id, code, reason, was_clean)
                .await
        }
    }
}

/// Open the barrier a lifecycle handler's write needs.
///
/// `webSocketOpen` and `webSocketClose` answer nothing a client sees, so a
/// write they made opens a barrier with no frames behind it, whether the
/// handler returned or failed after it committed. A read-only batch or
/// response that follows then trails that barrier instead of revealing the
/// write while a crash can still lose it (#715).
async fn gate_lifecycle_write(
    app: &AppHandle,
    request: u64,
    scope: &str,
    answer: &anyhow::Result<Option<u64>>,
) {
    let position = match answer {
        Ok(position) => *position,
        Err(error) => celld::js::failed_write_position(error),
    };
    if let Some(position) = position {
        tracing::debug!(
            scope,
            position,
            failed = answer.is_err(),
            "gate lifecycle write"
        );
        if let Err(stopped) = app
            .ws_output(request, scope.to_string(), Vec::new(), Some(position), None)
            .await
        {
            tracing::warn!(scope, position, %stopped, "no barrier for a lifecycle handler's write");
        }
    }
}

async fn finish_websocket(
    app: &AppHandle,
    target: &celld::js::WsTarget,
    code: u16,
    reason: String,
    was_clean: bool,
) {
    let socket = SocketRoute::of(target);
    let _ = dispatch_ws_closed(app, &socket, target.id, code, reason, was_clean).await;
    app.websocket_closed(socket.cell().to_string(), target.id);
    celld::js::ws_unregister(target.id);
}

/// Release a WebSocket that the Worker accepted but that celld will not upgrade.
///
/// `accept()` registers the socket and charges it to the scope's regular-socket
/// count before the Worker's response reaches this code, and `WsTarget` is plain
/// data: dropping it releases nothing. A rejection that only returns an error
/// status therefore leaks the registration and the count for the life of the
/// process, and the Worker never sees a close. A remote target is registered on
/// the owner node instead, so the entry node has nothing to release — the same
/// split that the upgrade-failure path makes. 1006 is the code for a connection
/// that closed without a close frame, which is exactly what happened.
pub(super) async fn reject_accepted_websocket(
    app: &AppHandle,
    target: &celld::js::WsTarget,
    reason: &str,
) {
    if target.tunnel.is_none() {
        finish_websocket(app, target, 1006, reason.to_string(), false).await;
    }
}

/// Answer a Worker response on a connection that did not upgrade.
///
/// A response with a socket reaches a client only through `handle_websocket`
/// or a tunneled upgrade, so every other response path answers through this
/// function. workerd checks each response against the request it answers and
/// throws a `TypeError`, which an HTTP client receives as a 500. The object
/// that answers a Durable Object call applies the same check in
/// `dispatch_local_fetch` and `dispatch_forwarded_fetch`. This check therefore
/// covers the top-level Worker's own response, and a path such as `/do/` that
/// cannot upgrade at all.
pub(super) async fn reply_without_upgrade(
    app: &AppHandle,
    mut worker_response: HttpResponse,
    preserve_representation_length: bool,
) -> HttpReply {
    let Some(websocket) = worker_response.websocket.take() else {
        return runtime_response(worker_response, preserve_representation_length);
    };
    refuse_websocket_without_upgrade(app, websocket).await
}

/// Release a socket on a path that cannot upgrade, and answer with a 500.
///
/// Dropping a Worker socket or a tunnel claim releases it, and a local cell
/// socket needs the explicit close. workerd's 500 has an empty body; celld
/// names the `TypeError` in the body, as it does for any other Worker failure.
pub(super) async fn refuse_websocket_without_upgrade(
    app: &AppHandle,
    websocket: HttpResponseWebSocket,
) -> HttpReply {
    let error = format!("TypeError: {WEBSOCKET_WITHOUT_UPGRADE}");
    if let Ok(PendingWebSocket::Cell(target)) = PendingWebSocket::new(websocket) {
        reject_accepted_websocket(app, &target, &error).await;
    }
    response(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("Worker failed: {error}"),
    )
}

/// One accepted WebSocket response after it returns from JavaScript.
///
/// Keep the response shape in one value through every validation and executor
/// exit. A tunneled response attaches its parked connection lifetime here,
/// so dropping an unfinished response cannot leave host state behind.
enum PendingWebSocket {
    Worker(celld::js::websocket::WorkerWebSocket),
    Upstream(celld::js::websocket::UpstreamWebSocket),
    Cell(celld::js::WsTarget),
    Tunnel {
        target: celld::js::WsTarget,
        upgrade: super::peer_tunnel::TunnelUpgradeClaim,
    },
}

impl PendingWebSocket {
    fn new(websocket: HttpResponseWebSocket) -> anyhow::Result<Self> {
        Ok(match websocket {
            HttpResponseWebSocket::Worker(worker) => Self::Worker(worker),
            HttpResponseWebSocket::Upstream(upstream) => Self::Upstream(upstream),
            HttpResponseWebSocket::Cell(target) => match target.tunnel {
                Some(parked) => Self::Tunnel {
                    target,
                    upgrade: super::peer_tunnel::claim_upgrade(parked)?,
                },
                None => Self::Cell(target),
            },
        })
    }

    fn target(&self) -> Option<&celld::js::WsTarget> {
        match self {
            Self::Worker(_) | Self::Upstream(_) => None,
            Self::Cell(target) => Some(target),
            Self::Tunnel { target, .. } => Some(target),
        }
    }
}

enum OutboundWebSocketSink {
    /// A socket that a Durable Object dialed. A facet's socket routes,
    /// registers, and gates through the facet's root, as an accepted facet
    /// socket does.
    Cell {
        app: Box<AppHandle>,
        socket: SocketRoute,
    },
    Isolate(celld::js::WsPullSender),
}

impl OutboundWebSocketSink {
    async fn open(&self, websocket: u64, protocol: String) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => {
                let cell = socket.cell();
                let Routed { request, route } = app
                    .request(cell.to_string())
                    .await
                    .map_err(|error| anyhow::anyhow!("route outbound WebSocket: {error:?}"))?;
                anyhow::ensure!(
                    route == Route::Local,
                    "outbound WebSocket cell moved off node"
                );
                let _activity = app.activity(request, cell.to_string());
                app.websocket_opened(cell.to_string(), websocket, WebSocketKind::Outbound)
                    .await?;
                let runtime = app.runtime.as_ref().context("no cell runtime")?;
                let answer = match socket {
                    SocketRoute::Cell(cell) => {
                        let answer = runtime.ws_open(cell.clone(), websocket, protocol).await;
                        gate_lifecycle_write(app, request, cell, &answer).await;
                        answer.map(|_| ())
                    }
                    // No lifecycle barrier, for the reason a failed facet
                    // message opens none.
                    SocketRoute::Facet { scope, facet } => {
                        runtime
                            .facet_ws_open(scope.clone(), facet, websocket, protocol)
                            .await
                    }
                };
                if answer.is_err() {
                    app.websocket_closed(cell.to_string(), websocket);
                }
                answer
            }
            Self::Isolate(tx) => tx
                .send(celld::js::WsPull::Open(protocol))
                .await
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn message(&self, websocket: u64, data: celld::js::WsIn) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => dispatch_ws_message(app, socket, websocket, data).await,
            Self::Isolate(tx) => tx
                .send(data.into())
                .await
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn closed(
        &self,
        websocket: u64,
        code: u16,
        reason: String,
        was_clean: bool,
    ) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, socket } => {
                let result =
                    dispatch_ws_closed(app, socket, websocket, code, reason, was_clean).await;
                app.websocket_closed(socket.cell().to_string(), websocket);
                result
            }
            Self::Isolate(tx) => tx
                .send_close(code, reason, was_clean)
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    /// Register the socket before any event of it can be dispatched. A
    /// facet's socket takes its record in the same insertion, so the
    /// registry never holds it under the facet's scope without the route.
    fn register(&self, websocket: u64) {
        if let Self::Cell { socket, .. } = self {
            let facet = match socket {
                SocketRoute::Cell(_) => None,
                SocketRoute::Facet { facet, .. } => Some(facet.clone()),
            };
            celld::js::ws_register_outbound(websocket, socket.scope(), facet);
        }
    }
}

/// One direction of a pipe: the frames an end sent that the end it faces has
/// not yet made room for.
///
/// The pipe keeps reading what an end sends even while the other end's queue is
/// full, so the host registry's unbounded channel never holds more than the
/// pipe has taken out of it. What waits here is capped by a byte budget, and an
/// end that exceeds it is closed. A close the end sent waits here too, behind
/// the data it followed.
struct Lane {
    waiting: std::collections::VecDeque<celld::js::WsPull>,
    bytes: usize,
    end: Option<(u16, String)>,
}

impl Lane {
    fn new() -> Self {
        Self {
            waiting: std::collections::VecDeque::new(),
            bytes: 0,
            end: None,
        }
    }

    /// Hold one frame. False when it overflows the budget. One frame larger
    /// than the budget is held alone, as the queue it waits for admits it.
    fn hold(&mut self, frame: celld::js::WsOut) -> bool {
        let frame = match frame {
            celld::js::WsOut::Text(text) => celld::js::WsPull::Text(text),
            celld::js::WsOut::Binary(bytes) => celld::js::WsPull::Binary(bytes),
            celld::js::WsOut::Close(code, reason) => {
                self.end = Some((code, reason));
                return true;
            }
        };
        let size = frame.queue_bytes();
        if self.bytes > 0 && self.bytes + size > celld::js::WS_PULL_QUEUE_MAX_BYTES {
            return false;
        }
        self.bytes += size;
        self.waiting.push_back(frame);
        true
    }

    /// The size of the frame next in line, if any.
    fn front_bytes(&self) -> Option<usize> {
        self.waiting.front().map(celld::js::WsPull::queue_bytes)
    }

    /// Take the frame next in line out of the backlog.
    fn next(&mut self) -> Option<celld::js::WsPull> {
        let frame = self.waiting.pop_front()?;
        self.bytes -= frame.queue_bytes();
        Some(frame)
    }

    /// Pass the frame next in line to its queue, in the room already reserved.
    /// False when that end stopped reading.
    fn flush(&mut self, sink: &celld::js::WsPullSender, permit: celld::js::WsPullPermit) -> bool {
        match self.next() {
            Some(frame) => sink.send_reserved(frame, permit).is_ok(),
            None => true,
        }
    }

    /// The end has closed and everything it sent before has been passed on.
    fn finished(&self) -> bool {
        self.end.is_some() && self.waiting.is_empty()
    }
}

/// What both ends hear when a pipe's backlog overflows.
fn buffer_full() -> (u16, String) {
    (1009, "WebSocket buffer is full".into())
}

/// Carry frames between a stateless Worker's socket and a client end another
/// isolate in this process kept. The Worker end answered an upgrade as a
/// top-level Worker does, so its frames use the channels it prepared for an
/// external client: its output queue out, its inbound queue in.
///
/// The task ends when either side closes, and it unregisters the client end.
/// Dropping the Worker's socket unregisters its own. Both ends are told how it
/// ended: the close one end sent is echoed to the other once the data it sent
/// before has been passed on, and a pipe that fails closes both with 1011. An
/// end that sends more than a queue's budget while the other end does not read
/// is closed with 1009.
///
/// The close is queued and its entry is left for the isolate to read, which
/// removes it, so an isolate that was not already waiting still reads the code.
async fn worker_websocket_pipe(
    id: u64,
    worker: celld::js::WorkerWebSocket,
    pull: celld::js::WsPullSender,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<celld::js::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    let inbound = worker.inbound();
    let (caller_tx, mut from_caller) = mpsc::unbounded_channel();
    let (worker_tx, mut from_worker) = mpsc::unbounded_channel();
    // A caller that retired before this task ran has no entry left: its end
    // reads as gone from the first turn and the pipe closes the Worker's.
    celld::js::ws_register_if_open(id, caller_tx);
    celld::js::ws_register(worker.id(), worker_tx);
    let _ = reply.send(Ok(celld::js::OutboundWsOpen {
        protocol: None,
        declined: None,
    }));
    let mut to_worker = Lane::new();
    let mut to_caller = Lane::new();
    let mut closing = (1011, "WebSocket pipe failed".to_string());
    // Nobody reads the caller's queue once its request retired.
    let mut caller_gone = false;
    loop {
        if let Some(end) = to_worker.end.as_ref().filter(|_| to_worker.finished()) {
            closing = end.clone();
            break;
        }
        if let Some(end) = to_caller.end.as_ref().filter(|_| to_caller.finished()) {
            closing = end.clone();
            break;
        }
        let (to_worker_front, to_caller_front) = (to_worker.front_bytes(), to_caller.front_bytes());
        celld::asyncrt::select! {
            frame = from_caller.recv(), if to_worker.end.is_none() => match frame {
                Some(frame) => {
                    if !to_worker.hold(frame) {
                        closing = buffer_full();
                        break;
                    }
                }
                // The caller's request retired and took its socket with it.
                None => {
                    caller_gone = true;
                    to_worker.end = Some((1001, "request ended".into()));
                }
            },
            frame = from_worker.recv(), if to_caller.end.is_none() => match frame {
                Some(frame) => {
                    if !to_caller.hold(frame) {
                        closing = buffer_full();
                        break;
                    }
                }
                None => break,
            },
            permit = async { inbound.reserve(to_worker_front.unwrap_or(0)).await },
                if to_worker_front.is_some() => {
                    let kept = permit.is_some_and(|permit| to_worker.flush(&inbound, permit));
                    if !kept { break; }
                },
            permit = async { pull.reserve(to_caller_front.unwrap_or(0)).await },
                if to_caller_front.is_some() => {
                    let kept = permit.is_some_and(|permit| to_caller.flush(&pull, permit));
                    if !kept { break; }
                },
        }
    }
    // The first close on a queue is the only one, so an end that already
    // closed keeps its own.
    let (code, reason) = closing;
    let _ = inbound.send_close(code, reason.clone(), true);
    let _ = pull.send_close(code, reason, true);
    celld::js::ws_unregister(id);
    if caller_gone {
        celld::js::ws_pull_unregister(id);
    }
    Ok(())
}

/// Carry frames between a Durable Object's socket and a client end another
/// isolate in this process kept, after a `stub.fetch` upgrade.
///
/// A same-isolate pair links its two ends directly and never involves the
/// host. This pair cannot: the cell end lives in the cell's isolate and the
/// client end in the caller's, and neither can reach the other's heap. So
/// each direction takes the route an external client's frames take —
/// `dispatch_ws_message` into the cell, a pull queue out to the caller —
/// which is also why a hibernatable server end needs nothing special here.
///
/// A dispatch waits while the cell is busy or its input gate is closed. The
/// pipe keeps reading both ends meanwhile, into the same per-direction backlog
/// the Worker pipe keeps: a caller that sends more than a queue's budget while
/// the cell does not take frames is closed with 1009, and a close or a
/// vanished end ends the pipe at once. The dispatches go one at a time, in the
/// order the frames came. A close from the caller is answered at once, and the
/// frames it sent before are still given to the cell, then the close, unless
/// that takes longer than the handler budget: then the rest is dropped. What
/// the object says meanwhile is read and dropped.
///
/// The close the caller reads is queued and its entry is left for the isolate
/// to read, which removes it, so an isolate that was not already waiting still
/// reads the code; a caller whose request retired has no reader, so its entry
/// goes at once.
///
/// The task ends when either side closes, and it unregisters both.
async fn local_websocket_pipe(
    app: AppHandle,
    id: u64,
    target: celld::js::WsTarget,
    pull: Option<celld::js::WsPullSender>,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<celld::js::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    let Some(pull) = pull else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "a bound WebSocket target needs an isolate queue"
        )));
        return Ok(());
    };
    let cell = ObjectSocket {
        app,
        socket: SocketRoute::of(&target),
        id: target.id,
    };
    pipe_to_object(cell, id, pull, reply).await
}

/// What the pipe asks of the Durable Object's end of a socket. The pipe needs
/// no more of the object than these, which is also what lets a test stand in
/// for it.
trait ObjectEnd: Sync {
    /// Give the object a frame, once its cell takes it.
    fn deliver(
        &self,
        data: celld::js::WsIn,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
    /// Tell the object's own handler its socket closed.
    fn closed(&self, code: u16, reason: String) -> impl std::future::Future<Output = ()> + Send;
    /// The socket's id on the object's side.
    fn id(&self) -> u64;
    /// The pipe is over: the cell may forget the socket.
    fn release(&self);
}

struct ObjectSocket {
    app: AppHandle,
    socket: SocketRoute,
    id: u64,
}

impl ObjectEnd for ObjectSocket {
    async fn deliver(&self, data: celld::js::WsIn) -> anyhow::Result<()> {
        dispatch_ws_message(&self.app, &self.socket, self.id, data).await
    }

    async fn closed(&self, code: u16, reason: String) {
        let _ = dispatch_ws_closed(&self.app, &self.socket, self.id, code, reason, true).await;
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn release(&self) {
        self.app
            .websocket_closed(self.socket.cell().to_string(), self.id);
    }
}

/// Wait for `work` while reading and dropping what the object sends, so an
/// object that keeps sending during its close handler cannot fill its queue.
async fn discard_while<T>(
    work: impl std::future::Future<Output = T>,
    from_cell: &mut mpsc::UnboundedReceiver<celld::js::WsOut>,
) -> T {
    let mut work = std::pin::pin!(work);
    loop {
        celld::asyncrt::select! {
            result = &mut work => return result,
            frame = from_cell.recv() => if frame.is_none() {
                return work.await;
            },
        }
    }
}

async fn pipe_to_object(
    cell: impl ObjectEnd,
    id: u64,
    pull: celld::js::WsPullSender,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<celld::js::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    // Both registrations flush whatever each end queued before it had
    // anywhere to send: the cell's greeting frame is queued while its own
    // fetch handler still runs, and the caller can send the moment it
    // accepts.
    let (caller_tx, mut from_caller) = mpsc::unbounded_channel();
    let (cell_tx, mut from_cell) = mpsc::unbounded_channel();
    // A caller that retired before this task ran has no entry left: its end
    // reads as gone from the first turn, as for a Worker pipe.
    celld::js::ws_register_if_open(id, caller_tx);
    celld::js::ws_register(cell.id(), cell_tx);
    let _ = reply.send(Ok(celld::js::OutboundWsOpen {
        protocol: None,
        declined: None,
    }));
    let mut to_cell = Lane::new();
    let mut to_caller = Lane::new();
    // The dispatch of the frame the cell is being given, kept across loop
    // turns so that reading the ends does not cancel it.
    let mut dispatching: Option<
        std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<()>> + Send + '_>>,
    > = None;
    let mut dispatched = false;
    // The caller's request retired: nobody reads its queue any more.
    let mut caller_gone = false;
    // Set when the cell's own handler must hear of the end: a close the
    // caller sent, or an overflow that cut it off. A close from the cell needs
    // no entry here: the isolate that sent it has already told the cell's own
    // handler, and telling it again would be a second `webSocketClose`.
    let mut cell_close: Option<(u16, String)> = None;
    // What the caller reads.
    let mut closing = (1011, "WebSocket pipe failed".to_string());
    // Set once the caller closed: nothing more is read, and what it had sent
    // goes to the cell before the close, until the handler budget runs out.
    let mut draining = false;
    let mut drain_ends: Option<celld::asyncrt::Sleep> = None;
    loop {
        if std::mem::take(&mut dispatched) {
            dispatching = None;
        }
        // The cell already closed: what the caller sends now is read and
        // dropped, never given to it.
        let cell_closed = to_caller.end.is_some() && !draining;
        if cell_closed {
            to_cell = Lane::new();
            dispatching = None;
        }
        if dispatching.is_none() {
            let data = match to_cell.next() {
                Some(celld::js::WsPull::Text(text)) => Some(celld::js::WsIn::Text(text)),
                Some(celld::js::WsPull::Binary(bytes)) => Some(celld::js::WsIn::Binary(bytes)),
                _ => None,
            };
            if let Some(data) = data {
                dispatching = Some(Box::pin(cell.deliver(data)));
            }
        }
        if draining {
            if dispatching.is_none() {
                break;
            }
        } else if let Some(end) = to_caller.end.as_ref().filter(|_| to_caller.finished()) {
            closing = end.clone();
            break;
        }
        let to_caller_front = to_caller.front_bytes().filter(|_| !draining);
        celld::asyncrt::select! {
            frame = from_caller.recv(), if !draining => match frame {
                Some(_) if cell_closed => {}
                Some(celld::js::WsOut::Close(code, reason)) => {
                    // The caller is answered and released now; the cell hears
                    // the frames sent before the close, then the close.
                    closing = (code, reason);
                    cell_close = Some(closing.clone());
                    let _ = pull.send_close(closing.0, closing.1.clone(), true);
                    celld::js::ws_unregister(id);
                    draining = true;
                    drain_ends = Some(celld::asyncrt::sleep(celld::js::handler_budget()));
                }
                Some(frame) => {
                    if !to_cell.hold(frame) {
                        closing = buffer_full();
                        cell_close = Some(closing.clone());
                        break;
                    }
                }
                // The caller's request retired and took its socket with it.
                None => {
                    caller_gone = true;
                    break;
                }
            },
            // The caller was already answered once it closed, so what the
            // object says meanwhile is read and dropped: left in the
            // registry's unbounded channel it would grow without a cap.
            frame = from_cell.recv(), if to_caller.end.is_none() || draining => match frame {
                Some(_) if draining => {}
                Some(frame) => {
                    if !to_caller.hold(frame) {
                        closing = buffer_full();
                        cell_close = Some(closing.clone());
                        break;
                    }
                }
                None => break,
            },
            permit = async { pull.reserve(to_caller_front.unwrap_or(0)).await },
                if to_caller_front.is_some() => {
                    let kept = permit.is_some_and(|permit| to_caller.flush(&pull, permit));
                    if !kept { break; }
                },
            () = async { drain_ends.as_mut().expect("guarded").await }, if draining => break,
            result = async { dispatching.as_mut().expect("guarded").await },
                if dispatching.is_some() => {
                    dispatched = true;
                    if let Err(error) = result {
                        tracing::warn!(%error, ws_id = cell.id(), "kept WebSocket message failed");
                        break;
                    }
                },
        }
    }
    drop(dispatching);
    // The close the caller reads: its own, echoed to it; the cell's, once the
    // data before it was passed on; a 1009 when a backlog overflowed; or, for
    // a pipe that ended without a close from either end, 1011 rather than an
    // abnormal end.
    let (code, reason) = closing;
    let _ = pull.send_close(code, reason, true);
    celld::js::ws_unregister(id);
    // The queue stays for the isolate to read the close, which removes it; a
    // request that retired first removes it with its sockets, and one that
    // already retired has nobody to read it.
    if caller_gone {
        celld::js::ws_pull_unregister(id);
    }
    // The cell's handler may wait on a gate that never opens, so hearing of
    // the end is bounded by the handler budget too.
    if let Some((code, reason)) = cell_close {
        // The object keeps its registration, because its close handler may
        // still send, but nobody reads what it sends, so it is dropped as it
        // comes instead of piling up in the unbounded channel.
        let _ = discard_while(
            celld::asyncrt::timeout(celld::js::handler_budget(), cell.closed(code, reason)),
            &mut from_cell,
        )
        .await;
    }
    cell.release();
    celld::js::ws_unregister(cell.id());
    Ok(())
}

pub(crate) async fn outbound_websocket_task(
    app: AppHandle,
    request: celld::js::OutboundWsReq,
) -> anyhow::Result<()> {
    use hyper::header::{HeaderMap, HeaderName, HeaderValue, SEC_WEBSOCKET_PROTOCOL};

    let celld::js::OutboundWsReq {
        scope,
        id,
        url,
        protocols,
        pull,
        headers,
        want_response,
        target,
        worker,
        facet,
        reply,
    } = request;
    if let Some(worker) = worker {
        let Some(pull) = pull else {
            let _ = reply.send(Err(anyhow::anyhow!(
                "a bound WebSocket target needs an isolate queue"
            )));
            return Ok(());
        };
        return worker_websocket_pipe(id, worker, pull, reply).await;
    }
    if let Some(target) = target {
        return local_websocket_pipe(app, id, target, pull, reply).await;
    }
    let sink = match pull {
        Some(pull) => OutboundWebSocketSink::Isolate(pull),
        None => OutboundWebSocketSink::Cell {
            app: Box::new(app),
            socket: match facet {
                Some(facet) => SocketRoute::Facet { scope, facet },
                None => SocketRoute::Cell(scope),
            },
        },
    };
    let mut handshake = HeaderMap::new();
    for (name, value) in &headers {
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "upgrade"
                | "connection"
                | "sec-websocket-key"
                | "sec-websocket-version"
                | "sec-websocket-protocol"
                | "host"
        ) {
            continue;
        }
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) else {
            continue;
        };
        handshake.insert(name, value);
    }
    if !protocols.is_empty() {
        handshake.insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_str(&protocols.join(", "))
                .context("invalid WebSocket subprotocol")?,
        );
    }
    let timeout = std::time::Duration::from_secs(10);
    let connected = if want_response {
        tokio::time::timeout(
            timeout,
            celld::ws_client::connect_for_worker(&url, handshake),
        )
        .await
    } else {
        tokio::time::timeout(
            timeout,
            celld::ws_client::connect_for_worker_discarding_body(&url, handshake),
        )
        .await
    };
    let connection = match connected {
        Ok(Ok(connection)) => connection,
        Ok(Err(celld::ws_client::Error::Declined(declined))) if want_response => {
            let declined = celld::js::DeclinedUpgrade {
                status: declined.status.as_u16(),
                headers: declined
                    .headers
                    .iter()
                    .map(|(name, value)| {
                        (
                            name.as_str().to_string(),
                            value.to_str().unwrap_or_default().to_string(),
                        )
                    })
                    .collect(),
                body: declined.body,
                body_error: declined.body_error,
            };
            let _ = reply.send(Ok(celld::js::OutboundWsOpen {
                protocol: None,
                declined: Some(declined),
            }));
            return Ok(());
        }
        Ok(Err(error)) => {
            let _ = reply.send(Err(anyhow::anyhow!("{error}")));
            return Ok(());
        }
        Err(_) => {
            let _ = reply.send(Err(anyhow::anyhow!(
                "outbound WebSocket handshake timed out after {}ms",
                timeout.as_millis()
            )));
            return Ok(());
        }
    };
    let socket = connection.socket;
    let protocol = connection
        .headers
        .get(SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if protocol
        .as_ref()
        .is_some_and(|selected| !protocols.iter().any(|offered| offered == selected))
    {
        let _ = reply.send(Err(anyhow::anyhow!(
            "server selected an unrequested WebSocket subprotocol"
        )));
        return Ok(());
    }

    let (outbound, outputs) = mpsc::unbounded_channel();
    sink.register(id);
    // The backlog is asked for before the channel is registered, so every
    // frame the Worker queues is counted and released.
    let backlog = celld::js::ws_backlog(id);
    celld::js::ws_register(id, outbound);
    // The room a returned socket's client reserves before it sends. Frames
    // are released as they leave the channel.
    let mut outputs = Accounted {
        room: celld::js::ws_room(id),
        backlog,
        frames: outputs,
    };
    if let Err(error) = sink
        .open(id, protocol.as_deref().unwrap_or_default().to_string())
        .await
    {
        celld::js::ws_unregister(id);
        let _ = reply.send(Err(error));
        return Ok(());
    }
    if reply
        .send(Ok(celld::js::OutboundWsOpen {
            protocol,
            declined: None,
        }))
        .is_err()
    {
        let _ = sink
            .closed(id, 1006, "opening event was cancelled".into(), false)
            .await;
        celld::js::ws_unregister(id);
        return Ok(());
    }

    // Ping and Close are answered by the reader's auto-pong and auto-close, as
    // the previous client library also did unprompted. The pump writes those
    // replies on the same socket, so nothing about that changes here.
    let (close, _writer) = {
        let sink = &sink;
        pump_cell_socket(socket, &mut outputs, true, move |data| {
            sink.message(id, data)
        })
        .await
    };
    let _ = sink
        .closed(id, close.state.0, close.state.1, close.state.2)
        .await;
    celld::js::ws_unregister(id);
    Ok(())
}

/// A close frame the peer sent is a clean close, as workerd reports it, even
/// when its payload is malformed and the code becomes a protocol error; only
/// a transport end without a frame (1006) is unclean.
fn websocket_close_details(payload: &[u8]) -> (u16, String) {
    match payload {
        [] => (1005, String::new()),
        [_] => (1002, String::new()),
        [first, second, reason @ ..] => {
            let Ok(reason) = std::str::from_utf8(reason) else {
                return (1007, String::new());
            };
            let code = u16::from_be_bytes([*first, *second]);
            if !celld_logic::schedule::websocket_close_code_is_allowed(code) {
                return (1002, String::new());
            }
            (code, reason.to_string())
        }
    }
}

/// When the socket last took bytes from the writer.
struct Progress(std::sync::Mutex<tokio::time::Instant>);

impl Progress {
    fn new() -> Self {
        Self(std::sync::Mutex::new(tokio::time::Instant::now()))
    }

    fn touch(&self) {
        *self.0.lock().unwrap() = tokio::time::Instant::now();
    }

    fn last(&self) -> tokio::time::Instant {
        *self.0.lock().unwrap()
    }
}

/// A write half that notes every write the socket accepts, so a limit can tell a
/// peer that reads slowly from one that reads nothing, and that flushes after
/// each: a TLS stream takes plaintext before its bytes are on the socket, and
/// nothing else would push the rest of the last frame out.
struct Counting<W> {
    inner: W,
    progress: std::sync::Arc<Progress>,
    /// The bytes the inner stream took, while the flush that follows them is
    /// pending: the write is not over until the flush is.
    flushing: Option<usize>,
}

impl<W: tokio::io::AsyncWrite + Unpin> Counting<W> {
    fn flushed(
        &mut self,
        cx: &mut std::task::Context<'_>,
        taken: usize,
    ) -> std::task::Poll<std::io::Result<usize>> {
        let flushed = std::pin::Pin::new(&mut self.inner).poll_flush(cx);
        self.flushing = flushed.is_pending().then_some(taken);
        flushed.map_ok(|()| taken)
    }
}

impl<W: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Counting<W> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let taken = match this.flushing {
            Some(taken) => taken,
            None => {
                let taken =
                    std::task::ready!(std::pin::Pin::new(&mut this.inner).poll_write(cx, buf))?;
                if taken > 0 {
                    this.progress.touch();
                }
                taken
            }
        };
        this.flushed(cx, taken)
    }

    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let taken = match this.flushing {
            Some(taken) => taken,
            None => {
                let taken = std::task::ready!(
                    std::pin::Pin::new(&mut this.inner).poll_write_vectored(cx, bufs)
                )?;
                if taken > 0 {
                    this.progress.touch();
                }
                taken
            }
        };
        this.flushed(cx, taken)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// No write is in flight and none was cut short.
const WRITER_IDLE: u8 = 0;
/// A write holds the lock.
const WRITER_WRITING: u8 = 1;
/// A write failed: the socket is broken, and nothing is written on it again.
const WRITER_FAILED: u8 = 2;
/// A write was dropped before it finished, by a limit: the socket may hold half a
/// frame, so nothing is written on it again.
const WRITER_CUT: u8 = 3;

/// Cuts the writer when the write that holds it is dropped unfinished.
struct CutShort<'a>(&'a std::sync::atomic::AtomicU8);

impl Drop for CutShort<'_> {
    fn drop(&mut self) {
        self.0
            .store(WRITER_CUT, std::sync::atomic::Ordering::SeqCst);
    }
}

/// The write half of a cell socket, shared by the reader's replies and the
/// writer, and used after the pump for the close.
///
/// Every write goes through [`SocketWriter::write`], which marks the writer dead
/// while it still holds the lock whenever the write does not finish: a timeout, a
/// stall or a task that drops it. A write that comes later finds the mark and
/// writes nothing, so no frame can follow half of another one.
struct SocketWriter<S> {
    half: tokio::sync::Mutex<fastwebsockets::WebSocketWrite<Counting<tokio::io::WriteHalf<S>>>>,
    progress: std::sync::Arc<Progress>,
    state: std::sync::atomic::AtomicU8,
    /// When the close of the socket began.
    closing: std::sync::OnceLock<tokio::time::Instant>,
    /// When the backlog of the socket filled, if it did.
    overflowed: std::sync::OnceLock<tokio::time::Instant>,
}

type SocketReader<S> = fastwebsockets::WebSocketRead<tokio::io::ReadHalf<S>>;

impl<S> SocketWriter<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    fn split(socket: fastwebsockets::WebSocket<S>) -> (SocketReader<S>, Self) {
        let progress = std::sync::Arc::new(Progress::new());
        let (reader, half) = socket.split(|stream| {
            let (read, write) = tokio::io::split(stream);
            (
                read,
                Counting {
                    inner: write,
                    progress: progress.clone(),
                    flushing: None,
                },
            )
        });
        (
            reader,
            Self {
                half: tokio::sync::Mutex::new(half),
                progress,
                state: std::sync::atomic::AtomicU8::new(WRITER_IDLE),
                closing: std::sync::OnceLock::new(),
                overflowed: std::sync::OnceLock::new(),
            },
        )
    }
}

impl<S> SocketWriter<S>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    /// Whether a write was cut short or failed. Only meaningful once no write is
    /// in flight, or when the write in flight is about to be dropped.
    fn is_dead(&self) -> bool {
        self.state.load(std::sync::atomic::Ordering::SeqCst) >= WRITER_FAILED
    }

    /// Whether a write was dropped before it finished, by a limit.
    fn was_cut(&self) -> bool {
        self.state.load(std::sync::atomic::Ordering::SeqCst) == WRITER_CUT
    }

    /// The start of the one overall cap of a socket: the earlier of the close and
    /// the overflow of its backlog, so that an overflow followed by a close does
    /// not get a second cap. The first caller fixes the close.
    fn closing_at(&self) -> tokio::time::Instant {
        let closing = *self.closing.get_or_init(tokio::time::Instant::now);
        self.overflowed
            .get()
            .map_or(closing, |overflowed| closing.min(*overflowed))
    }

    fn note_overflow(&self, at: tokio::time::Instant) {
        let _ = self.overflowed.set(at);
    }

    /// Write one frame. `Failed` when the writer is dead or the socket refused
    /// the frame. Dropping this future before it finishes kills the writer.
    async fn write(&self, frame: fastwebsockets::Frame<'static>) -> Written {
        use std::sync::atomic::Ordering;
        let data = frame.opcode != fastwebsockets::OpCode::Close;
        let mut half = self.half.lock().await;
        if self.state.load(Ordering::SeqCst) != WRITER_IDLE {
            // A write that was dropped half done, or failed, held the lock
            // before: nothing may follow it.
            return Written::Failed;
        }
        self.state.store(WRITER_WRITING, Ordering::SeqCst);
        let cut = CutShort(&self.state);
        let written = half.write_frame(frame).await.is_ok();
        std::mem::forget(cut);
        self.state.store(
            if written { WRITER_IDLE } else { WRITER_FAILED },
            Ordering::SeqCst,
        );
        match (written, data) {
            (false, _) => Written::Failed,
            (true, true) => Written::Data,
            (true, false) => Written::Close,
        }
    }

    /// [`SocketWriter::write`], dropped when `give_up` resolves first. A frame
    /// the socket takes at once is written whatever the clock says, and tokio's
    /// cooperative budget does not count as the socket refusing it: a write that
    /// the budget made yield would otherwise lose to a clock that ran out long
    /// ago, and a tail that waited out a slow close handler would lose its
    /// frames after the first few dozen.
    async fn write_until(
        &self,
        frame: fastwebsockets::Frame<'static>,
        give_up: impl std::future::Future<Output = ()>,
    ) -> Written {
        celld::asyncrt::select_biased! {
            "a frame the socket takes at once is written, whatever the clock says";
            written = tokio::task::unconstrained(self.write(frame)) => written,
            _ = give_up => Written::Failed,
        }
    }
}

/// How long a peer that stopped taking bytes may hold a socket.
#[derive(Clone, Copy, Debug)]
struct StallLimits {
    /// How long the socket may take no byte at all while a write waits.
    idle: std::time::Duration,
    /// How long a peer that takes some bytes may go on, from the close or from
    /// the overflow of the backlog, so a trickle cannot hold a socket for good.
    cap: std::time::Duration,
}

const STALL_LIMITS: StallLimits = StallLimits {
    idle: std::time::Duration::from_secs(5),
    cap: std::time::Duration::from_secs(60),
};

/// Resolves when the socket took no byte for `idle`, counted from `since` at the
/// earliest because what it took before does not count, or at `cap_at`.
async fn without_progress(
    progress: &Progress,
    since: tokio::time::Instant,
    cap_at: tokio::time::Instant,
    idle: std::time::Duration,
) {
    loop {
        let quiet_from = progress.last().max(since);
        let due = (quiet_from + idle).min(cap_at);
        if due <= tokio::time::Instant::now() {
            return;
        }
        tokio::time::sleep_until(due).await;
    }
}

/// What the reader of a socket owes the peer: the answer to the last ping and
/// the echo of a close. The reader only stores it; the writer sends it between
/// frames, so the reader never waits for a frame that the peer is slow to take.
#[derive(Default)]
struct Owed {
    replies: std::sync::Mutex<OwedReplies>,
    wake: tokio::sync::Notify,
}

#[derive(Default)]
struct OwedReplies {
    pong: Option<Vec<u8>>,
    close: Option<Vec<u8>>,
}

impl Owed {
    /// Only the latest pong is kept: RFC 6455, section 5.5.3 lets an endpoint
    /// answer the most recent ping alone. A close is kept once.
    fn owe(&self, opcode: fastwebsockets::OpCode, payload: &[u8]) {
        {
            let mut replies = self.replies.lock().unwrap();
            match opcode {
                fastwebsockets::OpCode::Pong => replies.pong = Some(payload.to_vec()),
                fastwebsockets::OpCode::Close => {
                    replies.close.get_or_insert_with(|| payload.to_vec());
                }
                _ => return,
            }
        }
        self.wake.notify_one();
    }

    fn take_pong(&self) -> Option<fastwebsockets::Frame<'static>> {
        let payload = self.replies.lock().unwrap().pong.take()?;
        Some(fastwebsockets::Frame::pong(payload.into()))
    }

    fn take_close(&self) -> Option<fastwebsockets::Frame<'static>> {
        let payload = self.replies.lock().unwrap().close.take()?;
        Some(fastwebsockets::Frame::close_raw(payload.into()))
    }
}

/// Close details: the code, the reason, and whether the close was clean.
type CloseState = (u16, String, bool);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CloseInitiator {
    Peer,
    Application,
    Transport,
}

#[derive(Debug, Eq, PartialEq)]
struct PumpClose {
    state: CloseState,
    initiator: CloseInitiator,
    /// A write was given up before it finished, so the socket may hold half a
    /// frame: nothing may be written on it again, and the connection is dropped.
    writer_dead: bool,
}

impl PumpClose {
    /// The close for a message that passed the cap: celld sent it, so it is
    /// unclean, as the 1011 overload close is.
    fn message_too_big() -> Self {
        Self {
            state: (
                celld::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                celld::ws_message::WS_MESSAGE_TOO_BIG_REASON.to_string(),
                false,
            ),
            initiator: CloseInitiator::Application,
            writer_dead: false,
        }
    }

    fn is_message_too_big(&self) -> bool {
        let too_big = Self::message_too_big();
        self.state == too_big.state && self.initiator == too_big.initiator
    }
}

/// How long the pump waits for the write in flight, and then for the 1009 close
/// itself, with a peer that stopped reading.
const MESSAGE_TOO_BIG_CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// What writing one frame did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Written {
    /// The socket took no more of the frame.
    Failed,
    /// A close frame was written.
    Close,
    /// A text or binary frame was written, and more may follow.
    Data,
}

fn out_frame(out: celld::js::WsOut) -> fastwebsockets::Frame<'static> {
    use fastwebsockets::Frame;
    match out {
        celld::js::WsOut::Text(text) => Frame::text(text.into_bytes().into()),
        celld::js::WsOut::Binary(data) => Frame::binary(data.into()),
        celld::js::WsOut::Close(code, reason) => Frame::close(code, reason.as_bytes()),
    }
}

/// Write the close echo, from `since` on: the writer gives up when the socket
/// takes no byte for `limits.idle` or when the overall cap of the close passed.
/// False when it did, or when the writer was dead already: the connection must
/// be dropped, not written to.
async fn echo_websocket_close<S>(
    writer: &SocketWriter<S>,
    close: &CloseState,
    application_sent_close: bool,
    since: tokio::time::Instant,
    limits: StallLimits,
) -> bool
where
    S: tokio::io::AsyncWrite + Unpin,
{
    let Some(code) =
        celld_logic::schedule::websocket_echo_close(close.0, close.2, application_sent_close)
    else {
        return !writer.is_dead();
    };
    let give_up = without_progress(
        &writer.progress,
        since,
        writer.closing_at() + limits.cap,
        limits.idle,
    );
    writer
        .write_until(
            out_frame(celld::js::WsOut::Close(code, close.1.clone())),
            give_up,
        )
        .await;
    !writer.is_dead()
}

/// How long the connector of a returned socket waits for one write to its
/// upstream. A client that waits for room stops reading, so nothing else
/// notices that it left while the upstream reads nothing; the write ending is
/// what frees the connection then.
const UPSTREAM_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// How long the client of a returned socket is read on after the close the
/// upstream sent was written to it. A frame the client sends meanwhile still
/// goes to the inbound callback, which discards it because the room is closed;
/// a `link.send` that waits on `room.reserve` is bounded by this timeout too.
/// The client's own close, the end of its connection, or this timeout finishes
/// the wait.
const CLIENT_CLOSE_LINGER: std::time::Duration = std::time::Duration::from_secs(2);

/// Where the frames a pump writes come from. `recv` must be cancel-safe.
trait Outputs {
    fn recv(&mut self) -> impl std::future::Future<Output = Option<celld::js::WsOut>> + Send;

    /// How long one write may take before the socket is given up.
    fn write_timeout(&self) -> Option<std::time::Duration> {
        None
    }

    /// Resolves when a write in progress should be given up: the backlog of what
    /// the Worker sent filled, and since then the peer took no byte for the idle
    /// time, or the cap passed. Never, by default. `progress` says when the socket
    /// last took a byte.
    fn stalled(&self, _progress: &Progress) -> impl std::future::Future<Output = ()> + Send {
        std::future::pending()
    }

    /// How long the pump waits for a write that the peer does not take once the
    /// peer has closed: it gives the write up after the idle time without a byte,
    /// or at the cap, and drops the connection.
    fn limits(&self) -> StallLimits {
        STALL_LIMITS
    }

    /// When the backlog of the socket filled, if it did.
    fn overflowed_at(&self) -> Option<tokio::time::Instant> {
        None
    }

    /// How long the pump goes on reading the peer after it wrote the close the
    /// application sent. Closing a TCP socket that still has unread receive
    /// data makes the kernel send a reset, and the reset discards celld's own
    /// send queue: frames written but not yet delivered, the close included.
    fn close_linger(&self) -> Option<std::time::Duration> {
        None
    }
}

impl Outputs for mpsc::UnboundedReceiver<celld::js::WsOut> {
    fn recv(&mut self) -> impl std::future::Future<Output = Option<celld::js::WsOut>> + Send {
        mpsc::UnboundedReceiver::recv(self)
    }
}

/// A socket's output channel, giving back the backlog the registry charged
/// for each frame as the frame leaves the channel.
struct Backlogged {
    frames: mpsc::UnboundedReceiver<celld::js::WsOut>,
    backlog: std::sync::Arc<celld::js::WsBacklog>,
    /// What a peer that stopped reading is given once the backlog filled, and
    /// once the socket closed.
    limits: StallLimits,
}

impl Backlogged {
    /// The channel of socket `id`, to be registered after this call.
    fn new(id: u64, frames: mpsc::UnboundedReceiver<celld::js::WsOut>) -> Self {
        Self {
            frames,
            backlog: celld::js::ws_backlog(id),
            limits: STALL_LIMITS,
        }
    }

    /// A frame already queued, if any.
    fn try_recv(&mut self) -> Result<celld::js::WsOut, mpsc::error::TryRecvError> {
        let out = self.frames.try_recv()?;
        self.backlog.release(celld::js::ws_out_bytes(&out));
        Ok(out)
    }
}

impl Outputs for Backlogged {
    async fn recv(&mut self) -> Option<celld::js::WsOut> {
        let out = self.frames.recv().await?;
        self.backlog.release(celld::js::ws_out_bytes(&out));
        Some(out)
    }

    async fn stalled(&self, progress: &Progress) {
        stalled_after_overflow(&self.backlog, progress, self.limits).await;
    }

    fn limits(&self) -> StallLimits {
        self.limits
    }

    fn overflowed_at(&self) -> Option<tokio::time::Instant> {
        self.backlog.overflowed_at()
    }
}

/// Resolves once the backlog filled and the peer took no byte for `limits.idle`,
/// or `limits.cap` passed.
///
/// Both are counted from the overflow, not from the start of each write: the
/// pump races each frame it writes against a new call of this, so a peer that
/// takes a frame every few seconds would otherwise get a full allowance per
/// frame and never be given up. What the peer took before the overflow does not
/// count as progress, and what it takes after restarts the idle time only.
///
/// Nothing clears this when the backlog drains again. The overflow is final for
/// the socket: the registry never resets it, drops every frame after it, and
/// queues the 1011 close in the place of the frame that overflowed. The peer has
/// to take what is left, the close included, within the cap.
async fn stalled_after_overflow(
    backlog: &celld::js::WsBacklog,
    progress: &Progress,
    limits: StallLimits,
) {
    backlog.wait_overflowed().await;
    let overflowed = backlog
        .overflowed_at()
        .unwrap_or_else(tokio::time::Instant::now);
    without_progress(progress, overflowed, overflowed + limits.cap, limits.idle).await;
}

/// The connector's channel, giving back the room a client reserved for each
/// frame as the frame leaves the channel, and the backlog the registry charged
/// for it.
struct Accounted {
    frames: mpsc::UnboundedReceiver<celld::js::WsOut>,
    room: std::sync::Arc<celld::js::WsRoom>,
    backlog: std::sync::Arc<celld::js::WsBacklog>,
}

impl Outputs for Accounted {
    async fn recv(&mut self) -> Option<celld::js::WsOut> {
        let out = self.frames.recv().await?;
        let bytes = celld::js::ws_out_bytes(&out);
        self.room.release(bytes);
        self.backlog.release(bytes);
        Some(out)
    }

    fn write_timeout(&self) -> Option<std::time::Duration> {
        self.room.is_counting().then_some(UPSTREAM_WRITE_TIMEOUT)
    }

    async fn stalled(&self, progress: &Progress) {
        stalled_after_overflow(&self.backlog, progress, STALL_LIMITS).await;
    }

    fn overflowed_at(&self) -> Option<tokio::time::Instant> {
        self.backlog.overflowed_at()
    }
}

impl Drop for Accounted {
    fn drop(&mut self) {
        self.room.close();
    }
}

/// An upstream's own pull queue, read in place: the frames it sent wait in
/// the queue, which holds at most `WS_PULL_QUEUE_MAX_BYTES` and stops
/// reading the upstream beyond that.
impl Outputs for celld::js::WsPullReceiver {
    fn close_linger(&self) -> Option<std::time::Duration> {
        Some(CLIENT_CLOSE_LINGER)
    }

    async fn recv(&mut self) -> Option<celld::js::WsOut> {
        loop {
            return Some(match celld::js::WsPullReceiver::recv(self).await? {
                celld::js::WsPull::Text(text) => celld::js::WsOut::Text(text),
                celld::js::WsPull::Binary(bytes) => celld::js::WsOut::Binary(bytes),
                celld::js::WsPull::Open(_) => continue,
                // A code that cannot go on the wire (1005, 1006) is the
                // upstream ending without a close of its own: the client is
                // told as a failed pipe is.
                celld::js::WsPull::Close(code, reason, clean) => {
                    match celld_logic::schedule::websocket_echo_close(code, clean, false) {
                        Some(code) => celld::js::WsOut::Close(code, reason),
                        None => celld::js::WsOut::Close(1011, "upstream connection lost".into()),
                    }
                }
            });
        }
    }
}

/// Carry frames between a socket and the cell behind it until one side stops.
///
/// The read is never cancelled. `fastwebsockets::read_frame` consumes header
/// bytes from its buffer and then awaits for the payload, holding what it parsed
/// in local variables, so dropping that future keeps the buffer advanced and
/// loses the header. The next read then treats a payload byte as a frame header
/// and the stream never realigns. Earlier versions of both callers read the
/// socket in the same select as the cell's outbound queue, which drops the losing
/// future on every iteration. Cancelling a read mid-payload fails against that
/// shape.
///
/// One async block therefore owns each direction. The halves are split so that
/// the writer can write while the reader reads, and the writer stops on a signal
/// instead of being dropped, because dropping it can leave a partial frame on
/// the socket.
///
/// The caller sets `auto_close` and `auto_pong` on the socket before the pump
/// runs, and the pump keeps that choice: an automatic reply is written on the
/// same socket, exactly as the unsplit collector wrote it.
///
/// `outbound_close_is_clean` reports a close that the application sends as the
/// close state of the socket. The local path leaves that false, because it
/// answers an unclean end with its own protocol echo after the pump returns.
/// The initiator remains separate because only a peer close needs that echo.
///
/// The returned writer is still live, so the caller can write the close frames
/// that follow.
async fn pump_cell_socket<S, F, Fut>(
    socket: fastwebsockets::WebSocket<S>,
    outputs: &mut impl Outputs,
    outbound_close_is_clean: bool,
    mut inbound: F,
) -> (PumpClose, SocketWriter<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    F: FnMut(celld::js::WsIn) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    use fastwebsockets::{Frame as WsFrame, OpCode};

    let (reader, writer) = SocketWriter::split(socket);
    let mut reader = celld::ws_message::CappedFragmentReader::new(reader);

    let limits = outputs.limits();
    let linger = outputs.close_linger();
    let mut close = PumpClose {
        state: (1006, String::new(), false),
        initiator: CloseInitiator::Transport,
        writer_dead: false,
    };
    // What the reader owes the peer, which the writer sends between its frames.
    let owed = Owed::default();
    let (stop_writer, mut stopped) = tokio::sync::oneshot::channel::<()>();
    // Whether the close frame of the application reached the socket.
    let close_written = std::sync::atomic::AtomicBool::new(false);
    {
        // A ping or a close the reader answers by itself is stored, never
        // written here: a frame the peer is slow to take holds the writer, and the
        // reader waiting for it would hold back the frames that follow the ping,
        // the close among them.
        let owed = &owed;
        let mut obligated = move |frame: WsFrame<'_>| {
            owed.owe(frame.opcode, &frame.payload);
            std::future::ready(Ok::<(), fastwebsockets::WebSocketError>(()))
        };

        let read = async {
            loop {
                let frame = match reader.read_frame(&mut obligated).await {
                    Ok(frame) => frame,
                    // A message past the cap, as one frame or as fragments, ends
                    // the socket loudly instead of growing the assembly.
                    Err(fastwebsockets::WebSocketError::FrameTooLarge) => {
                        return Some(PumpClose::message_too_big());
                    }
                    Err(_) => return None,
                };
                let delivered = match frame.opcode {
                    OpCode::Text => {
                        inbound(celld::js::WsIn::Text(
                            String::from_utf8_lossy(&frame.payload).into_owned(),
                        ))
                        .await
                    }
                    OpCode::Binary => {
                        inbound(celld::js::WsIn::Binary(frame.payload.to_vec())).await
                    }
                    OpCode::Close => {
                        let (code, reason) = websocket_close_details(&frame.payload);
                        return Some(PumpClose {
                            state: (code, reason, true),
                            initiator: CloseInitiator::Peer,
                            writer_dead: false,
                        });
                    }
                    _ => Ok(()),
                };
                if delivered.is_err() {
                    return None;
                }
            }
        };

        // `recv`, the stop signal and the wake for a reply that is owed are all
        // cancel-safe, and the write runs in the branch body, so a write is
        // dropped only by a limit, which kills the writer.
        let write = async {
            loop {
                if let Some(pong) = owed.take_pong() {
                    if write_bounded(&writer, &*outputs, pong).await != Written::Data {
                        return None;
                    }
                    continue;
                }
                celld::asyncrt::select_biased! {
                    "a stop signal that ties an outbound frame prevents one more socket write";
                    _ = &mut stopped => {
                        // The echo of the close of the peer follows the frame
                        // that was in flight, if the writer is healthy.
                        if let Some(echo) = owed.take_close() {
                            let written = write_bounded(&writer, &*outputs, echo).await;
                            close_written.store(
                                written == Written::Close,
                                std::sync::atomic::Ordering::Relaxed,
                            );
                        }
                        return None;
                    },
                    () = owed.wake.notified() => {},
                    output = Outputs::recv(&mut *outputs) => {
                        let output = output?;
                        let closed = match &output {
                            celld::js::WsOut::Close(code, reason) => Some(PumpClose {
                                state: if *code == 1011 && reason == celld::js::WS_BACKLOG_FULL {
                                    // The host closed the socket because its
                                    // peer stopped reading: whoever hears of the
                                    // close sees that, and that it was not clean,
                                    // whatever the kind of socket.
                                    (*code, reason.clone(), false)
                                } else if outbound_close_is_clean {
                                    (*code, reason.clone(), true)
                                } else {
                                    (1006, String::new(), false)
                                },
                                initiator: CloseInitiator::Application,
                                writer_dead: false,
                            }),
                            _ => None,
                        };
                        let written = write_bounded(&writer, &*outputs, out_frame(output)).await;
                        if written != Written::Data {
                            close_written.store(written == Written::Close, std::sync::atomic::Ordering::Relaxed);
                            return closed;
                        }
                    }
                }
            }
        };

        let mut read = std::pin::pin!(read);
        let mut write = std::pin::pin!(write);
        celld::asyncrt::select! {
            result = &mut read => {
                if let Some(details) = result { close = details; }
                // Stop the writer between frames rather than dropping it, so a
                // frame it started reaches the socket whole.
                let _ = stop_writer.send(());
                let began = tokio::time::Instant::now();
                let cap_at = writer.closing_at() + limits.cap;
                if close.is_message_too_big() {
                    // The write in flight gets a bound: a peer that stopped
                    // reading must not hold the pump, and a write that does not
                    // settle may have left half a frame on the wire, so nothing
                    // follows it and the connection is dropped.
                    let settled = !writer.is_dead()
                        && tokio::time::timeout(MESSAGE_TOO_BIG_CLOSE_TIMEOUT, &mut write)
                            .await
                            .is_ok();
                    // A close the cell already sent is the last frame on the
                    // socket; the reader dropped its partial message and the
                    // stream is out of step, so the 1009 is the last one
                    // otherwise.
                    if settled && !close_written.load(std::sync::atomic::Ordering::Relaxed) {
                        let frame = WsFrame::close(
                            celld::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                            celld::ws_message::WS_MESSAGE_TOO_BIG_REASON.as_bytes(),
                        );
                        let _ = tokio::time::timeout(
                            MESSAGE_TOO_BIG_CLOSE_TIMEOUT,
                            writer.write(frame),
                        )
                        .await;
                    }
                } else if !writer.is_dead() {
                    // The peer closed while a frame may be half written. It has
                    // as long as it keeps taking bytes, within the cap; the frame
                    // that is dropped kills the writer, so nothing follows it.
                    celld::asyncrt::select_biased! {
                        "a write that finishes is never dropped for a clock that ran out";
                        _ = &mut write => {},
                        _ = without_progress(&writer.progress, began, cap_at, limits.idle) => {},
                    };
                }
            }
            result = &mut write => {
                if let Some(details) = result {
                    let by_application = details.initiator == CloseInitiator::Application;
                    close = details;
                    if let (true, true, Some(linger)) = (by_application, close_written.load(std::sync::atomic::Ordering::Relaxed), linger) {
                        // Keep reading, so nothing the peer sent is left
                        // unread when the socket closes.
                        let _ = tokio::time::timeout(linger, &mut read).await;
                    }
                }
                // The read is dropped here. That is safe only because the pump
                // is over and the socket is never read again.
            }
        }
    }
    if let Some(overflowed) = outputs.overflowed_at() {
        writer.note_overflow(overflowed);
    }
    close.writer_dead = writer.is_dead();
    (close, writer)
}

/// Write one frame of the pump, which `outputs` may give up on: the backlog of
/// the socket filled and the peer took nothing for the idle time since, or the
/// cap passed, or the connector's write limit ran out.
async fn write_bounded<S>(
    writer: &SocketWriter<S>,
    outputs: &impl Outputs,
    frame: fastwebsockets::Frame<'static>,
) -> Written
where
    S: tokio::io::AsyncWrite + Unpin,
{
    let give_up = async {
        celld::asyncrt::select! {
            _ = outputs.stalled(&writer.progress) => {},
            _ = async {
                match outputs.write_timeout() {
                    Some(limit) => tokio::time::sleep(limit).await,
                    None => std::future::pending().await,
                }
            } => {},
        }
    };
    writer.write_until(frame, give_up).await
}

/// Carry a client socket into the top-level Worker request that returned it.
///
/// A Durable Object has a stable scope, so its frames can return through a
/// later cell dispatch. A stateless Worker has no such address. Its pending
/// `__ws_next` operation therefore keeps this request and isolate resident,
/// and this task carries each client frame through that operation's queue.
async fn worker_websocket_task<S>(
    worker: celld::js::WorkerWebSocket,
    mut socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    socket.set_auto_close(false);
    let id = worker.id();
    let inbound = worker.inbound();
    let (outbound, outputs) = mpsc::unbounded_channel();
    let mut outputs = Backlogged::new(id, outputs);
    celld::js::ws_register(id, outbound);
    let (close, writer) = pump_cell_socket(socket, &mut outputs, true, move |data| {
        let inbound = inbound.clone();
        async move {
            inbound
                .send(data.into())
                .await
                .map_err(|_| anyhow::anyhow!("Worker stopped reading WebSocket"))
        }
    })
    .await;
    if close.initiator == CloseInitiator::Peer && !close.writer_dead {
        // A peer that stopped reading ends the echo at its limits, and the
        // writer goes with the task either way.
        echo_websocket_close(
            &writer,
            &close.state,
            false,
            tokio::time::Instant::now(),
            STALL_LIMITS,
        )
        .await;
    }
    let _ = worker
        .inbound()
        .send_close(close.state.0, close.state.1, close.state.2);
}

/// Carry a client socket to the upstream connection a Worker opened with
/// `fetch()` and returned. The Worker's isolate is out of the path: the
/// upstream's queue is read in place for what goes to the client, and the
/// client's frames go straight to the connection's writer, one hop each way.
/// A close either side sends reaches the other with its code and reason.
async fn upstream_websocket_task<S>(
    mut upstream: celld::js::websocket::UpstreamWebSocket,
    mut socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    socket.set_auto_close(false);
    let Some(mut frames) = upstream.take_pull() else {
        return;
    };
    let link = upstream.link();
    let (close, writer) = pump_cell_socket(socket, &mut frames, true, {
        let link = link.clone();
        move |data| {
            let frame = match data {
                celld::js::WsIn::Text(text) => celld::js::WsOut::Text(text),
                celld::js::WsIn::Binary(bytes) => celld::js::WsOut::Binary(bytes),
            };
            let link = link.clone();
            // Waiting for room stops the read of the client, whose own
            // connection then pushes back, while the upstream does not take
            // frames. Once the upstream is gone the frame is dropped and the
            // client is still read, so the frames and close it left in the
            // queue reach the client.
            async move {
                link.send(frame).await;
                Ok(())
            }
        }
    })
    .await;
    finish_upstream_close(
        &close,
        writer,
        &mut frames,
        STALL_LIMITS,
        |code, reason| link.close(code, reason),
        async |frames| celld::js::ws_pull_drain(frames).await,
    )
    .await;
}

/// What follows the pump of a returned socket: the echo of the close of the
/// client, the close of the upstream connection, and the drain of its queue.
///
/// A client whose writer was given up on, or whose echo did not finish, may have
/// half a frame on its connection: that connection is dropped at once, whatever
/// ended the pump, and never held for the drain below.
async fn finish_upstream_close<S>(
    close: &PumpClose,
    writer: SocketWriter<S>,
    frames: &mut celld::js::WsPullReceiver,
    limits: StallLimits,
    close_upstream: impl Fn(u16, &str),
    drain: impl AsyncFnOnce(&mut celld::js::WsPullReceiver),
) where
    S: tokio::io::AsyncWrite + Unpin,
{
    let mut writer = (!close.writer_dead).then_some(writer);
    match close.initiator {
        CloseInitiator::Peer => {
            let echoed = match &writer {
                Some(open) => {
                    echo_websocket_close(
                        open,
                        &close.state,
                        false,
                        tokio::time::Instant::now(),
                        limits,
                    )
                    .await
                }
                None => false,
            };
            if !echoed {
                writer = None;
            }
            let code =
                celld_logic::schedule::websocket_echo_close(close.state.0, close.state.2, false)
                    .unwrap_or(1011);
            close_upstream(code, &close.state.1);
        }
        CloseInitiator::Transport => close_upstream(1001, "client went away"),
        // The client's message passed the cap and the pump wrote the 1009: the
        // upstream hears the same close.
        CloseInitiator::Application if close.is_message_too_big() => {
            close_upstream(close.state.0, &close.state.1);
        }
        // The upstream closed first and its close was written to the client.
        CloseInitiator::Application => return,
    }
    // The connector writes the close once it is free of what the upstream
    // still sends, which only a reader of the queue allows. The client's
    // connection stays open meanwhile, unless it was dropped above.
    let _connection = writer;
    drain(frames).await;
}

pub(super) async fn websocket_task<S>(
    app: AppHandle,
    target: celld::js::WsTarget,
    mut socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    socket.set_auto_close(false);
    let route = SocketRoute::of(&target);
    let (outbound, outputs) = mpsc::unbounded_channel();
    let mut outputs = Backlogged::new(target.id, outputs);
    celld::js::ws_register(target.id, outbound);
    // A close the cell sends does not become the close state here: the echo
    // below decides what the peer observes, so the pump must not claim the
    // close was clean.
    let (close, writer) = {
        let app = &app;
        let route = &route;
        let id = target.id;
        pump_cell_socket(socket, &mut outputs, false, move |data| {
            dispatch_ws_message(app, route, id, data)
        })
        .await
    };
    if let Err(error) = dispatch_ws_closed(
        &app,
        &route,
        target.id,
        close.state.0,
        close.state.1.clone(),
        close.state.2,
    )
    .await
    {
        tracing::warn!(
            %error,
            scope = %target.scope,
            websocket = target.id,
            "WebSocket close dispatch failed"
        );
    }

    // The close handler is allowed to choose the response code and reason.
    // Its output is queued while dispatch_ws_closed drives V8, so flush it
    // before unregistering the socket or considering a protocol-level echo.
    //
    // Its output can also still be behind the output gate: the handler may
    // read, and what it reads can belong to a write another request has not
    // proved durable yet. The drain below does not block, so a frame still in
    // flight leaves `handler_sent_close` false and the peer is answered with
    // the echo of its own close -- a clean close carrying the wrong reason,
    // which is indistinguishable from the handler choosing it.
    //
    // Bounded, and skipped outright on a draining node. The drain loop polls
    // the gate calls it already dispatched but never receives a new one: it
    // has no `gate_rx` arm. A ticket taken after the main loop broke is sent
    // to a live but unread channel and parks for good, so waiting on it here
    // would hold the socket task open until the drain hits its deadline. The
    // bound covers the same park reached the other way: `is_draining` is read
    // once, and shutdown can begin between that read and the wait. Giving up
    // costs the reason the handler chose, never a frame the gate has not
    // cleared -- the drain below still finds nothing, the echo still answers
    // the peer, and a frame released later lands on a socket that is gone.
    if !app.is_draining() {
        let waited = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            celld::js::ws_await_flushes(target.id),
        )
        .await;
        if waited.is_err() {
            tracing::warn!(
                scope = %target.scope,
                websocket = target.id,
                "gave up waiting for the close handler's frames"
            );
        }
    }
    // The tail has the same limits as the close of the pump: a peer that
    // stopped reading here must not hold the connection, nor the registration
    // that is released below.
    if !write_close_tail(&writer, &mut outputs, &close, STALL_LIMITS).await {
        tracing::warn!(
            scope = %target.scope,
            websocket = target.id,
            "gave up writing the close of a socket whose peer stopped reading"
        );
    }
    // A writer that was given up on goes with the task: the connection closes
    // and what was still queued for it is dropped with the channel.
    drop(writer);
    drop(outputs);
    app.websocket_closed(route.cell().to_string(), target.id);
    celld::js::ws_unregister(target.id);
}

/// What the cell still has to say to a socket once the pump is over: the
/// frames queued meanwhile and the close echo.
///
/// Nothing is written when the pump already wrote its 1009 for an over-cap
/// message (no frame may follow a close on the wire), nor when it gave up on
/// a write that may have left half a frame: the writer is dead then, and the
/// connection is dropped rather than written to again.
///
/// The tail has the limits of the close of the pump and the same cap, counted
/// from the close: the socket must take a byte every `limits.idle`, and the
/// whole close ends within `limits.cap`. False when a write was given up: it was
/// dropped half done, so the caller drops the writer without writing again.
async fn write_close_tail<S>(
    writer: &SocketWriter<S>,
    outputs: &mut Backlogged,
    close: &PumpClose,
    limits: StallLimits,
) -> bool
where
    S: tokio::io::AsyncWrite + Unpin,
{
    if close.is_message_too_big() {
        return true;
    }
    if close.writer_dead || writer.is_dead() {
        return !writer.was_cut();
    }
    let since = tokio::time::Instant::now();
    let cap_at = writer.closing_at() + limits.cap;
    let mut handler_sent_close = false;
    while let Ok(output) = outputs.try_recv() {
        // Writes that the socket takes at once never wait, so this is where the
        // rest of the node gets its turn while a long tail goes out.
        tokio::task::consume_budget().await;
        handler_sent_close |= matches!(output, celld::js::WsOut::Close(_, _));
        let give_up = without_progress(&writer.progress, since, cap_at, limits.idle);
        if writer.write_until(out_frame(output), give_up).await != Written::Data {
            break;
        }
    }
    echo_websocket_close(writer, &close.state, handler_sent_close, since, limits).await;
    !writer.was_cut()
}

/// Headers that the WebSocket server must compute or remove for a 101.
///
/// `fastwebsockets` creates its response before the Worker runs, so blindly
/// appending the Worker's response afterwards can replace the accept hash or
/// restore framing fields that an upgrade cannot carry. This is the exclusion
/// set in kj's `acceptWebSocket`: it forces the three handshake fields, drops
/// the obsolete or request-only fields, and drops `Sec-WebSocket-Extensions`.
fn forwards_worker_websocket_header(name: &str) -> bool {
    !matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "upgrade"
            | "sec-websocket-accept"
            | "keep-alive"
            | "te"
            | "trailer"
            | "content-length"
            | "transfer-encoding"
            | "sec-websocket-key"
            | "sec-websocket-version"
            | "sec-websocket-extensions"
    )
}

pub(crate) async fn handle_websocket(mut request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let started = Instant::now();
    let cancellation = celld::runtime::RequestCancellationLifetime::stateless();
    let request_id = cancellation.request_id();
    let (mut upgrade_response, upgrade) = match fastwebsockets::upgrade::upgrade(&mut request) {
        Ok(upgrade) => upgrade,
        Err(error) => return response(StatusCode::BAD_REQUEST, format!("ws upgrade: {error}")),
    };
    let runtime = app.runtime.as_ref().expect("WebSocket runtime checked");
    let body_started = Instant::now();
    let (url, method, body, headers) = match request_payload(
        request,
        app.trust_forwarded_headers,
        app.max_request_body_bytes,
    )
    .await
    {
        Ok(payload) => payload,
        Err(response) => return *response,
    };
    let body_read_us = body_started.elapsed().as_micros() as u64;
    // The subprotocols the client offered: a 101 may name only one of them.
    let offered: Vec<String> = headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("sec-websocket-protocol"))
        .flat_map(|(_, value)| value.split(','))
        .map(|protocol| protocol.trim().to_string())
        .collect();
    let worker_started = Instant::now();
    let mut worker_response = match runtime
        .fetch_worker_pool(url, method, body.into(), headers, cancellation)
        .await
    {
        Ok(response) => response,
        Err(error) => {
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_started.elapsed().as_micros() as u64,
                WebSocketConnectionOutcome {
                    outcome: "worker_error",
                    route: "",
                    scope: "",
                    status: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                },
            );
            return response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Worker failed: {error:#}"),
            );
        }
    };
    let worker_dispatch_us = worker_started.elapsed().as_micros() as u64;
    let websocket = match worker_response.websocket.take() {
        Some(websocket) => match PendingWebSocket::new(websocket) {
            Ok(websocket) => websocket,
            Err(error) => {
                return response(
                    StatusCode::BAD_GATEWAY,
                    format!("tunneled WebSocket upgrade: {error}"),
                );
            }
        },
        None => {
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_dispatch_us,
                WebSocketConnectionOutcome {
                    outcome: "rejected",
                    route: "",
                    scope: "",
                    status: worker_response.status,
                },
            );
            return runtime_response(worker_response, false);
        }
    };
    let target = websocket.target();
    if worker_response.status != 101 {
        emit_websocket_connection_timing(
            runtime,
            request_id,
            started,
            body_read_us,
            worker_dispatch_us,
            WebSocketConnectionOutcome {
                outcome: "rejected",
                route: "",
                scope: target.map_or("", |target| target.scope.as_str()),
                status: worker_response.status,
            },
        );
        if let Some(target) = target {
            reject_accepted_websocket(&app, target, "unsupported WebSocket route").await;
        }
        return response(StatusCode::BAD_GATEWAY, "unsupported WebSocket route");
    }
    // Workerd shallow-copies the Worker's complete header list into
    // `acceptWebSocket`, which preserves duplicate application fields such as
    // `Set-Cookie`. Validate the complete batch before changing the response,
    // because returning a partially copied handshake is never useful.
    let mut worker_headers = Vec::new();
    for (name, value) in &worker_response.headers {
        if !forwards_worker_websocket_header(name) {
            continue;
        }
        // The subprotocol a returned fetch() socket names is the upstream's
        // choice; the client gets it only if it offered it.
        if matches!(websocket, PendingWebSocket::Upstream(_))
            && name.eq_ignore_ascii_case("sec-websocket-protocol")
            && !offered.contains(value)
        {
            continue;
        }
        let parsed = hyper::header::HeaderName::from_bytes(name.as_bytes())
            .ok()
            .zip(hyper::header::HeaderValue::from_str(value).ok());
        let Some(header) = parsed else {
            let reason = format!("invalid WebSocket response header: {name}");
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_dispatch_us,
                WebSocketConnectionOutcome {
                    outcome: "rejected",
                    route: "",
                    scope: target.map_or("", |target| target.scope.as_str()),
                    status: StatusCode::BAD_GATEWAY.as_u16(),
                },
            );
            if let Some(target) = target {
                reject_accepted_websocket(&app, target, &reason).await;
            }
            return response(StatusCode::BAD_GATEWAY, "invalid WebSocket response header");
        };
        worker_headers.push(header);
    }
    for (name, value) in worker_headers {
        upgrade_response.headers_mut().append(name, value);
    }
    emit_websocket_connection_timing(
        runtime,
        request_id,
        started,
        body_read_us,
        worker_dispatch_us,
        WebSocketConnectionOutcome {
            outcome: "accepted",
            route: match target {
                Some(target) if target.tunnel.is_some() => "remote",
                Some(_) => "local",
                None => "worker",
            },
            scope: target.map_or("", |target| target.scope.as_str()),
            status: 101,
        },
    );
    let task_app = app.clone();
    let task = Box::pin(run_websocket_upgrade(task_app, upgrade, websocket));
    if app.websockets.send(task).is_err() {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "WebSocket executor stopped",
        );
    }
    upgrade_response.map(|body| body.map_err(|never| match never {}).boxed_unsync())
}

/// Finish the client upgrade through the same owned response value that
/// survives validation. Keeping this work in one future makes a failed client
/// upgrade and a cancelled executor task drop the same owned response.
async fn run_websocket_upgrade(
    task_app: AppHandle,
    upgrade: fastwebsockets::upgrade::UpgradeFut,
    websocket: PendingWebSocket,
) {
    match (upgrade.await, websocket) {
        (Ok(socket), PendingWebSocket::Worker(worker)) => {
            worker_websocket_task(worker, socket).await;
        }
        (Ok(socket), PendingWebSocket::Upstream(upstream)) => {
            upstream_websocket_task(upstream, socket).await;
        }
        (Ok(socket), PendingWebSocket::Tunnel { upgrade, .. }) => {
            if let Err(error) = super::peer_tunnel::splice(socket.into_inner(), upgrade).await {
                eprintln!("celld tunneled WebSocket splice ended: {error:#}");
            }
        }
        (Ok(socket), PendingWebSocket::Cell(target)) => {
            websocket_task(task_app, target, socket).await;
        }
        (Err(error), PendingWebSocket::Worker(_) | PendingWebSocket::Upstream(_)) => {
            eprintln!("celld Worker WebSocket upgrade failed: {error}");
        }
        (Err(error), PendingWebSocket::Cell(target)) => {
            eprintln!("celld WebSocket upgrade failed: {error}");
            finish_websocket(&task_app, &target, 1006, String::new(), false).await;
        }
        (Err(error), PendingWebSocket::Tunnel { .. }) => {
            eprintln!("celld tunneled WebSocket upgrade failed: {error}");
        }
    }
}

struct WebSocketConnectionOutcome<'a> {
    outcome: &'a str,
    route: &'a str,
    scope: &'a str,
    status: u16,
}

fn emit_websocket_connection_timing(
    runtime: &RuntimeManager,
    request_id: celld::js::RequestId,
    started: Instant,
    body_read_us: u64,
    worker_dispatch_us: u64,
    event_outcome: WebSocketConnectionOutcome<'_>,
) {
    let WebSocketConnectionOutcome {
        outcome,
        route,
        scope,
        status,
    } = event_outcome;
    tracing::debug!(
        target: "timing",
        event = "websocket_connection_timing",
        outcome,
        route,
        scope,
        request_id = %celld::js::request_id_string(request_id),
        node = runtime.node(),
        region = runtime.region(),
        runtime_version = env!("CARGO_PKG_VERSION"),
        status,
        total_us = started.elapsed().as_micros() as u64,
        body_read_us,
        worker_dispatch_us,
        "WebSocket connection resolved"
    );
}

// Both cell socket loops had the same hazard as the tunnel: they read the socket
// in the same select! as the cell's outbound queue, so an outbound frame that
// won the race dropped a read in progress. A lost frame keeps the workload
// ledger exact while delivery is not, so frame-level observation is required.

#[cfg(test)]
mod pipe_tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// An object whose cell takes a frame only when the test lets it.
    struct Object {
        id: u64,
        gate: Arc<tokio::sync::Semaphore>,
        log: Arc<Mutex<Vec<String>>>,
        close_gate: Arc<tokio::sync::Semaphore>,
    }

    impl ObjectEnd for Object {
        async fn deliver(&self, data: celld::js::WsIn) -> anyhow::Result<()> {
            self.gate.acquire().await?.forget();
            if let celld::js::WsIn::Text(text) = data {
                self.log.lock().unwrap().push(text);
            }
            Ok(())
        }

        async fn closed(&self, code: u16, _reason: String) {
            self.close_gate.acquire().await.unwrap().forget();
            self.log.lock().unwrap().push(format!("close:{code}"));
        }

        fn id(&self) -> u64 {
            self.id
        }

        fn release(&self) {}
    }

    struct Pipe {
        caller: u64,
        object: u64,
        gate: Arc<tokio::sync::Semaphore>,
        log: Arc<Mutex<Vec<String>>>,
        close_gate: Arc<tokio::sync::Semaphore>,
        task: tokio::task::JoinHandle<anyhow::Result<()>>,
    }

    /// The drain's timer runs on the process runtime, bound once per process.
    /// A test binds it before it registers anything, so the registries it
    /// uses stay the same ones for its whole run.
    fn host() {
        crate::boot_listener_tests::host();
    }

    /// Starts a pipe between caller socket `caller` and object socket
    /// `caller + 1`, with the object's cell not taking frames yet.
    async fn start(caller: u64) -> Pipe {
        start_with(caller, false).await
    }

    /// Like `start`, but with the caller's request retired before the pipe
    /// task first runs when `retired` is set.
    async fn start_with(caller: u64, retired: bool) -> Pipe {
        host();
        let object = caller + 1;
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let log = Arc::new(Mutex::new(Vec::new()));
        let close_gate = Arc::new(tokio::sync::Semaphore::new(1000));
        let (pull, receiver) = celld::js::ws_pull_channel();
        celld::js::ws_pull_register(caller, receiver);
        celld::js::ws_register_outbound(caller, "", None);
        if retired {
            // What the request's end does to its socket.
            celld::js::ws_pull_unregister(caller);
            celld::js::ws_unregister(caller);
        }
        let (reply, opened) = tokio::sync::oneshot::channel();
        let cell = Object {
            id: object,
            gate: gate.clone(),
            log: log.clone(),
            close_gate: close_gate.clone(),
        };
        let task = tokio::spawn(pipe_to_object(cell, caller, pull, reply));
        opened.await.unwrap().unwrap();
        Pipe {
            caller,
            object,
            gate,
            log,
            close_gate,
            task,
        }
    }

    fn emit(id: u64, frame: celld::js::WsOut) {
        celld::js::ws_emit_batch(vec![(id, frame)]);
    }

    async fn ended(task: tokio::task::JoinHandle<anyhow::Result<()>>) -> bool {
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn an_object_that_keeps_sending_during_its_close_handler_is_read() {
        let (tx, mut from_cell) = mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Notify::new());
        let work = {
            let release = release.clone();
            async move { release.notified().await }
        };
        let task = tokio::spawn(async move {
            discard_while(work, &mut from_cell).await;
            from_cell
        });
        for _ in 0..64 {
            tx.send(celld::js::WsOut::Text("x".into())).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        // The handler is still running, and the frames are already gone.
        assert!(!task.is_finished());
        release.notify_one();
        let from_cell = task.await.unwrap();
        assert!(from_cell.is_empty(), "the object's frames piled up");
    }

    #[tokio::test]
    async fn a_draining_pipe_keeps_reading_what_the_object_says() {
        let pipe = start(9_200_000).await;
        emit(pipe.caller, celld::js::WsOut::Text("kept".into()));
        emit(pipe.caller, celld::js::WsOut::Close(3001, "done".into()));
        // The object's cell is shut, so the pipe is draining. Frames the
        // object sends now are read and dropped, and the pipe still waits.
        for _ in 0..8 {
            emit(pipe.object, celld::js::WsOut::Text("x".into()));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!pipe.task.is_finished(), "the pipe ended before the drain");
        // Reading shows when the object's end went away, which a pipe that
        // never reads it cannot see until the handler budget runs out.
        celld::js::ws_unregister(pipe.object);
        assert!(
            ended(pipe.task).await,
            "the object's end was not being read"
        );
        // The frame the cell never took is dropped; its handler hears the close.
        assert_eq!(*pipe.log.lock().unwrap(), ["close:3001"]);
        celld::js::ws_pull_unregister(pipe.caller);
    }

    #[tokio::test]
    async fn a_draining_pipe_still_gives_the_object_what_the_caller_sent() {
        let pipe = start(9_200_010).await;
        emit(pipe.caller, celld::js::WsOut::Text("one".into()));
        emit(pipe.caller, celld::js::WsOut::Text("two".into()));
        emit(pipe.caller, celld::js::WsOut::Close(3002, "done".into()));
        emit(pipe.object, celld::js::WsOut::Text("ignored".into()));
        pipe.gate.add_permits(2);
        assert!(ended(pipe.task).await);
        assert_eq!(*pipe.log.lock().unwrap(), ["one", "two", "close:3002"]);
        celld::js::ws_pull_unregister(pipe.caller);
    }

    #[tokio::test]
    async fn a_caller_that_is_not_reading_still_gets_the_close_it_was_sent() {
        for (caller, close_from_caller) in [(9_200_020, true), (9_200_030, false)] {
            let pipe = start(caller).await;
            let (sender, code) = if close_from_caller {
                (pipe.caller, 3003)
            } else {
                (pipe.object, 3004)
            };
            emit(sender, celld::js::WsOut::Close(code, "done".into()));
            if close_from_caller {
                pipe.gate.add_permits(1);
            }
            assert!(ended(pipe.task).await);
            // Nobody has read the caller's queue yet: it must still be there.
            assert!(
                celld::js::ws_pull_registered(caller),
                "the caller's queue went with the pipe (close {code})"
            );
            celld::js::ws_pull_unregister(caller);
        }
    }

    #[tokio::test]
    async fn a_caller_whose_request_retired_leaves_no_queue() {
        let pipe = start(9_200_040).await;
        // The request's socket goes with it, and the caller's sender drops.
        celld::js::ws_unregister(pipe.caller);
        assert!(ended(pipe.task).await);
        assert!(!celld::js::ws_pull_registered(pipe.caller));
    }

    #[tokio::test]
    async fn a_caller_retired_before_the_pipe_starts_registers_nothing() {
        let pipe = start_with(9_200_045, true).await;
        // The object's end is told the caller left, and the pipe ends.
        pipe.close_gate.add_permits(1);
        assert!(ended(pipe.task).await, "the pipe outlived its caller");
        assert!(!celld::js::ws_output_registered(pipe.caller));
        assert!(!celld::js::ws_output_registered(pipe.object));
        assert!(!celld::js::ws_pull_registered(pipe.caller));
    }

    #[tokio::test]
    async fn a_worker_pipe_whose_caller_retired_before_it_starts_closes_the_worker() {
        host();
        let (caller, worker_id) = (9_200_047, 9_200_048);
        let (inbound, _worker_queue) = celld::js::ws_pull_channel();
        let (pull, _caller_queue) = celld::js::ws_pull_channel();
        // The caller's request ended before the pipe task ran: its entry is gone.
        celld::js::ws_register_outbound(caller, "", None);
        celld::js::ws_unregister(caller);
        let (reply, _opened) = tokio::sync::oneshot::channel();
        let worker = celld::js::WorkerWebSocket::new(worker_id, inbound.clone());
        let task = tokio::spawn(worker_websocket_pipe(caller, worker, pull, reply));
        assert!(ended(task).await, "the pipe outlived its caller");
        assert!(inbound.is_closed(), "the Worker's end was left open");
        assert!(!celld::js::ws_output_registered(caller));
        assert!(!celld::js::ws_output_registered(worker_id));
    }

    #[tokio::test]
    async fn a_close_the_object_never_takes_does_not_hold_the_pipe() {
        let pipe = start(9_200_050).await;
        // The object's input gate stays shut: its close handler never runs.
        pipe.close_gate.forget_permits(1000);
        emit(pipe.caller, celld::js::WsOut::Close(3005, "done".into()));
        assert!(
            ended(pipe.task).await,
            "the pipe waited on a close the object never took"
        );
        assert!(pipe.log.lock().unwrap().is_empty());
        celld::js::ws_pull_unregister(pipe.caller);
    }

    #[tokio::test]
    async fn a_closed_object_is_not_given_what_the_caller_sends_after() {
        let pipe = start(9_200_060).await;
        // The first frame takes the caller's queue; the second waits behind it
        // in the pipe, so the object's close waits too.
        let big = "x".repeat(celld::js::WS_PULL_QUEUE_MAX_BYTES);
        emit(pipe.object, celld::js::WsOut::Text(big.clone()));
        tokio::time::sleep(Duration::from_millis(100)).await;
        emit(pipe.object, celld::js::WsOut::Text(big));
        emit(pipe.object, celld::js::WsOut::Close(3006, "done".into()));
        tokio::time::sleep(Duration::from_millis(200)).await;
        pipe.gate.add_permits(10);
        emit(pipe.caller, celld::js::WsOut::Text("late".into()));
        emit(pipe.caller, celld::js::WsOut::Close(3007, "late".into()));
        tokio::time::sleep(Duration::from_millis(300)).await;
        // The caller leaves without reading: the pipe ends.
        celld::js::ws_pull_unregister(pipe.caller);
        assert!(ended(pipe.task).await);
        // The object closed itself: it gets neither frame nor a second close.
        assert!(pipe.log.lock().unwrap().is_empty(), "{:?}", pipe.log);
    }

    /// What an upstream's queue gives a client to write: data as it came, a
    /// clean close with its code and reason, and a code that cannot go on the
    /// wire as a 1011.
    #[tokio::test]
    async fn an_upstream_queue_is_written_to_the_client_as_frames_and_a_wire_close() {
        for (close, expected) in [
            (
                (4002, "bye", true),
                celld::js::WsOut::Close(4002, "bye".into()),
            ),
            ((1005, "", true), celld::js::WsOut::Close(1000, "".into())),
            (
                (1006, "", false),
                celld::js::WsOut::Close(1011, "upstream connection lost".into()),
            ),
        ] {
            let (tx, mut rx) = celld::js::ws_pull_channel();
            assert!(tx
                .send(celld::js::WsPull::Open("proto".into()))
                .await
                .is_ok());
            assert!(tx.send(celld::js::WsPull::Text("a".into())).await.is_ok());
            assert!(tx.send(celld::js::WsPull::Binary(vec![1])).await.is_ok());
            assert!(tx.send_close(close.0, close.1.into(), close.2).is_ok());
            let mut out = Vec::new();
            while let Some(frame) = Outputs::recv(&mut rx).await {
                out.push(frame);
            }
            let got = format!("{out:?}");
            let want = format!(
                "{:?}",
                vec![
                    celld::js::WsOut::Text("a".into()),
                    celld::js::WsOut::Binary(vec![1]),
                    expected
                ]
            );
            assert_eq!(got, want);
        }
    }

    /// A client that sends faster than the upstream reads waits for room
    /// instead of growing the queue, and goes on as the connector drains it.
    #[tokio::test]
    async fn a_client_is_held_while_the_upstream_queue_is_full() {
        let room = std::sync::Arc::new(celld::js::WsRoom::default());
        let frame = celld::js::WsOut::Binary(vec![0; 64 * 1024]);
        let size = celld::js::ws_out_bytes(&frame);
        let mut held = 0;
        while tokio::time::timeout(Duration::from_millis(100), room.reserve(size))
            .await
            .is_ok()
        {
            held += 1;
            assert!(held < 1000, "the room never filled");
        }
        assert!(room.queued() <= celld::js::WS_PULL_QUEUE_MAX_BYTES);
        assert!(held * size + size > celld::js::WS_PULL_QUEUE_MAX_BYTES);
        let waiting = tokio::spawn({
            let room = room.clone();
            async move { room.reserve(size).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished());
        room.release(size);
        assert!(waiting.await.unwrap());
        assert!(room.queued() <= celld::js::WS_PULL_QUEUE_MAX_BYTES);
        let gone = tokio::spawn({
            let room = room.clone();
            async move { room.reserve(size).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        room.close();
        assert!(!gone.await.unwrap(), "a closed room refuses");
    }

    /// A room counts nothing until a client first sends, so a connector that
    /// nobody sends to pays no more than a load per frame.
    #[tokio::test]
    async fn a_room_counts_nothing_before_the_first_reservation() {
        let room = celld::js::WsRoom::default();
        room.release(1000);
        assert!(!room.is_counting());
        assert!(room.reserve(10).await);
        assert!(room.is_counting());
        assert_eq!(room.queued(), 10);
        room.release(1000);
        assert_eq!(room.queued(), 0, "a release never goes below zero");
    }

    /// Frames for a connection whose upstream takes nothing.
    struct Stalling(mpsc::UnboundedReceiver<celld::js::WsOut>);

    impl Outputs for Stalling {
        fn recv(&mut self) -> impl std::future::Future<Output = Option<celld::js::WsOut>> + Send {
            mpsc::UnboundedReceiver::recv(&mut self.0)
        }

        fn write_timeout(&self) -> Option<Duration> {
            Some(Duration::from_millis(200))
        }
    }

    /// A connector whose upstream never reads gives up the write that is stuck
    /// instead of holding the connection, and the client that waited for room
    /// behind it, for good.
    #[tokio::test]
    async fn a_pump_gives_up_a_write_the_peer_never_takes() {
        let (near, _far) = tokio::io::duplex(1024);
        let socket = fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Client);
        let (frames, receiver) = mpsc::unbounded_channel();
        frames
            .send(celld::js::WsOut::Binary(vec![0; 256 * 1024]))
            .unwrap();
        let mut outputs = Stalling(receiver);
        let ended = tokio::time::timeout(
            Duration::from_secs(10),
            pump_cell_socket(socket, &mut outputs, true, |_| async { Ok(()) }),
        )
        .await;
        let (close, _writer) = ended.expect("the pump held a write the peer never took");
        assert_eq!(close.state.0, 1006);
        drop(frames);
    }

    /// Frames that wait in a channel, for a pump that keeps reading its peer for
    /// a while after the close it wrote.
    struct Lingering(mpsc::UnboundedReceiver<celld::js::WsOut>);

    impl Outputs for Lingering {
        fn recv(&mut self) -> impl std::future::Future<Output = Option<celld::js::WsOut>> + Send {
            mpsc::UnboundedReceiver::recv(&mut self.0)
        }

        fn close_linger(&self) -> Option<Duration> {
            Some(Duration::from_secs(30))
        }
    }

    /// A socket that reads nothing and takes no write.
    struct Broken;

    impl tokio::io::AsyncWrite for Broken {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// A close that could not be written leaves nothing to read on for: the
    /// pump ends at once instead of holding the socket for the linger.
    #[tokio::test]
    async fn a_pump_does_not_linger_after_a_close_it_could_not_write() {
        // The read side stays open and silent, so only the write ends the pump.
        let (near, _far) = tokio::io::duplex(1024);
        let (read, _unused) = tokio::io::split(near);
        let socket = fastwebsockets::WebSocket::after_handshake(
            tokio::io::join(read, Broken),
            fastwebsockets::Role::Server,
        );
        let (frames, receiver) = mpsc::unbounded_channel();
        frames
            .send(celld::js::WsOut::Close(4002, "done".into()))
            .unwrap();
        let mut outputs = Lingering(receiver);
        let ended = tokio::time::timeout(
            Duration::from_secs(5),
            pump_cell_socket(socket, &mut outputs, true, |_| async { Ok(()) }),
        )
        .await;
        let (close, _writer) = ended.expect("the pump lingered after a close it could not write");
        assert_eq!(close.initiator, CloseInitiator::Application);
        drop(frames);
    }

    /// A pump that wrote the close the application sent does not end while the
    /// peer's connection is open: a socket closed with a frame of the peer
    /// still unread is reset, and the reset discards what the peer has not read.
    #[tokio::test]
    async fn a_pump_reads_its_peer_on_after_the_close_it_wrote() {
        let (near, far) = tokio::io::duplex(64 * 1024);
        let mut near =
            fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Server);
        near.set_auto_close(false);
        let mut far = fastwebsockets::WebSocket::after_handshake(far, fastwebsockets::Role::Client);
        far.set_auto_close(false);
        let (frames, receiver) = mpsc::unbounded_channel();
        frames.send(celld::js::WsOut::Text("a".into())).unwrap();
        frames
            .send(celld::js::WsOut::Close(4002, "done".into()))
            .unwrap();
        let received = Arc::new(Mutex::new(Vec::new()));
        let mut outputs = Lingering(receiver);
        let pump = tokio::spawn({
            let received = received.clone();
            async move {
                pump_cell_socket(near, &mut outputs, true, move |data| {
                    if let celld::js::WsIn::Text(text) = data {
                        received.lock().unwrap().push(text);
                    }
                    async { Ok(()) }
                })
                .await
                .0
            }
        });
        assert_eq!(
            far.read_frame().await.unwrap().opcode,
            fastwebsockets::OpCode::Text
        );
        assert_eq!(
            far.read_frame().await.unwrap().opcode,
            fastwebsockets::OpCode::Close
        );
        far.write_frame(fastwebsockets::Frame::text(b"too late".to_vec().into()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !pump.is_finished(),
            "the pump ended with the peer still connected"
        );
        assert_eq!(*received.lock().unwrap(), vec!["too late".to_string()]);
        drop(far);
        let close = tokio::time::timeout(Duration::from_secs(10), pump)
            .await
            .expect("the pump outlived its peer")
            .unwrap();
        assert_eq!(close.state, (4002, "done".to_string(), true));
    }

    /// A ping that arrives while the pump lingers is answered by a pong that
    /// can no longer be written. That failure must not end the linger before
    /// the close of the peer.
    #[tokio::test]
    async fn a_ping_during_the_linger_does_not_end_it() {
        let (near, far) = tokio::io::duplex(64 * 1024);
        let near = fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Server);
        let mut far = fastwebsockets::WebSocket::after_handshake(far, fastwebsockets::Role::Client);
        far.set_auto_close(false);
        let (frames, receiver) = mpsc::unbounded_channel();
        frames
            .send(celld::js::WsOut::Close(4002, "done".into()))
            .unwrap();
        let mut outputs = Lingering(receiver);
        let pump = tokio::spawn(async move {
            pump_cell_socket(near, &mut outputs, true, |_| async { Ok(()) })
                .await
                .0
        });
        assert_eq!(
            far.read_frame().await.unwrap().opcode,
            fastwebsockets::OpCode::Close
        );
        far.write_frame(fastwebsockets::Frame::new(
            true,
            fastwebsockets::OpCode::Ping,
            None,
            b"hi".to_vec().into(),
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!pump.is_finished(), "the ping ended the linger");
        far.write_frame(fastwebsockets::Frame::close(1000, b""))
            .await
            .unwrap();
        let close = tokio::time::timeout(Duration::from_secs(10), pump)
            .await
            .expect("the pump did not consume the close of the peer")
            .unwrap();
        assert_eq!(close.state, (4002, "done".to_string(), true));
    }

    /// The backlog of what a Worker sent can fill while a write to the peer is
    /// already stuck, because the peer stopped reading mid-frame. That write
    /// is given up once the stall time passes from the moment the backlog
    /// fills, so the connection and its queue are not held for good.
    #[tokio::test]
    async fn a_write_stuck_before_the_backlog_fills_is_given_up_after_it_fills() {
        let id = 9_310_001;
        let (near, _far) = tokio::io::duplex(1024);
        let socket = fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Client);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        // The cap is far away: the idle time ends it.
        outputs.limits = StallLimits {
            idle: Duration::from_millis(300),
            cap: Duration::from_secs(60),
        };
        celld::js::ws_register(id, tx);
        // The first frame is far larger than the pipe, so its write blocks.
        celld::js::ws_emit_batch(vec![(id, celld::js::WsOut::Binary(vec![0; 256 * 1024]))]);
        let filler = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            for _ in 0..18 {
                celld::js::ws_emit_batch(vec![(
                    id,
                    celld::js::WsOut::Binary(vec![0; 1024 * 1024]),
                )]);
            }
        });
        let ended = tokio::time::timeout(
            Duration::from_secs(10),
            pump_cell_socket(socket, &mut outputs, true, |_| async { Ok(()) }),
        )
        .await;
        let (close, _writer) = ended.expect("the pump held a write the peer never took");
        assert_eq!(close.state.0, 1006);
        assert!(
            close.writer_dead,
            "the abandoned write left the writer usable"
        );
        filler.await.unwrap();
        celld::js::ws_unregister(id);
    }

    /// Reads whatever the far end of a pipe has received so far.
    async fn received(far: &mut tokio::io::DuplexStream) -> usize {
        use tokio::io::AsyncReadExt;
        let mut total = 0;
        let mut buffer = vec![0_u8; 4096];
        while let Ok(Ok(n)) =
            tokio::time::timeout(Duration::from_millis(100), far.read(&mut buffer)).await
        {
            if n == 0 {
                break;
            }
            total += n;
        }
        total
    }

    /// Once the pump gave up on a write it may have cut a frame short, so the
    /// frames still queued and the close echo are not written, and the task
    /// that owns the socket finishes at once instead of blocking on a peer
    /// that reads nothing.
    #[tokio::test]
    async fn nothing_is_written_after_an_abandoned_write() {
        let id = 9_310_002;
        let (near, mut far) = tokio::io::duplex(1024);
        let socket = fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Client);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        outputs.limits = quiet(Duration::from_millis(300));
        celld::js::ws_register(id, tx);
        celld::js::ws_emit_batch(vec![(id, celld::js::WsOut::Binary(vec![0; 256 * 1024]))]);
        let filler = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            for _ in 0..18 {
                celld::js::ws_emit_batch(vec![(
                    id,
                    celld::js::WsOut::Binary(vec![0; 1024 * 1024]),
                )]);
            }
        });
        let (close, writer) = tokio::time::timeout(
            Duration::from_secs(10),
            pump_cell_socket(socket, &mut outputs, true, |_| async { Ok(()) }),
        )
        .await
        .expect("the pump held a write the peer never took");
        filler.await.unwrap();
        assert!(close.writer_dead);
        // What reached the peer so far is the start of the cut frame; the peer
        // now reads again, as a peer that was merely slow would.
        let before = received(&mut far).await;
        assert!(before > 0);
        let finished = tokio::time::timeout(
            Duration::from_secs(2),
            write_close_tail(&writer, &mut outputs, &close, STALL_LIMITS),
        )
        .await
        .expect("the tail blocked on a writer that was given up");
        assert!(!finished, "a given-up writer was reported as finished");
        assert_eq!(
            received(&mut far).await,
            0,
            "a frame followed the abandoned write"
        );
        celld::js::ws_unregister(id);
    }

    /// Limits that give up after `limit` without a byte, and after `limit` in all.
    fn quiet(limit: Duration) -> StallLimits {
        StallLimits {
            idle: limit,
            cap: limit,
        }
    }

    fn peer_close() -> PumpClose {
        PumpClose {
            state: (1000, String::new(), true),
            initiator: CloseInitiator::Peer,
            writer_dead: false,
        }
    }

    /// The write half of a socket over `near`, with its read half kept alive.
    fn tail_writer(
        near: tokio::io::DuplexStream,
    ) -> (
        SocketWriter<tokio::io::DuplexStream>,
        fastwebsockets::WebSocketRead<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    ) {
        let socket = fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Server);
        let (reader, writer) = SocketWriter::split(socket);
        (writer, reader)
    }

    /// Runs the tail of a close, which has `limit` to finish, and says how long
    /// it took and whether the deadline ended it.
    async fn timed_tail(
        writer: &SocketWriter<tokio::io::DuplexStream>,
        outputs: &mut Backlogged,
        limit: Duration,
    ) -> (Duration, bool) {
        let began = tokio::time::Instant::now();
        let finished = tokio::time::timeout(
            Duration::from_secs(5),
            write_close_tail(writer, outputs, &peer_close(), quiet(limit)),
        )
        .await
        .expect("the close tail held the socket past its deadline");
        (began.elapsed(), !finished)
    }

    /// A peer that reads nothing holds the frames queued before the close: the
    /// tail gives up at its deadline instead of waiting for the first frame.
    #[tokio::test]
    async fn the_close_tail_gives_up_on_a_peer_that_accepts_nothing() {
        let id = 9_310_011;
        let (near, _far) = tokio::io::duplex(16);
        let (writer, _reader) = tail_writer(near);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        tx.send(celld::js::WsOut::Binary(vec![0; 4096])).unwrap();
        let (took, timed_out) = timed_tail(&writer, &mut outputs, Duration::from_millis(300)).await;
        assert!(timed_out, "the first frame is never taken");
        assert!(took < Duration::from_millis(900), "{took:?}");
        celld::js::ws_unregister(id);
    }

    /// The same when nothing is queued and the peer stops at the close echo.
    #[tokio::test]
    async fn the_close_echo_gives_up_on_a_peer_that_accepts_nothing() {
        let id = 9_310_012;
        let (near, _far) = tokio::io::duplex(1);
        let (writer, _reader) = tail_writer(near);
        let (_tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        let (took, _) = timed_tail(&writer, &mut outputs, Duration::from_millis(300)).await;
        assert!(took < Duration::from_millis(900), "{took:?}");
        celld::js::ws_unregister(id);
    }

    /// A peer that takes one frame inside each idle time never trips the idle
    /// limit: the one cap of the whole tail ends it.
    #[tokio::test]
    async fn the_close_tail_has_one_cap_for_a_peer_that_takes_a_frame_at_a_time() {
        use tokio::io::AsyncReadExt;
        let id = 9_310_013;
        let (near, mut far) = tokio::io::duplex(1100);
        let (writer, _reader) = tail_writer(near);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        for _ in 0..30 {
            tx.send(celld::js::WsOut::Binary(vec![0; 1000])).unwrap();
        }
        // One frame leaves the pipe every 150 ms, which is inside any
        // per-frame limit and far outside the deadline of the whole tail.
        let peer = tokio::spawn(async move {
            let mut buffer = vec![0_u8; 1100];
            loop {
                tokio::time::sleep(Duration::from_millis(150)).await;
                if far.read(&mut buffer).await.unwrap_or(0) == 0 {
                    return;
                }
            }
        });
        let (took, timed_out) = timed_tail(&writer, &mut outputs, Duration::from_millis(400)).await;
        assert!(timed_out, "30 frames at 150 ms each outlast the cap");
        assert!(took < Duration::from_millis(900), "{took:?}");
        peer.abort();
        celld::js::ws_unregister(id);
    }

    /// A peer that keeps taking frames inside the idle time gets the whole tail,
    /// though it takes much longer than the idle time in all.
    #[tokio::test]
    async fn the_close_tail_waits_for_a_peer_that_keeps_taking_bytes() {
        use tokio::io::AsyncReadExt;
        let id = 9_310_016;
        let (near, mut far) = tokio::io::duplex(1100);
        let (writer, reader) = tail_writer(near);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        for _ in 0..10 {
            tx.send(celld::js::WsOut::Binary(vec![0; 1000])).unwrap();
        }
        let peer = tokio::spawn(async move {
            let mut taken = 0;
            let mut buffer = vec![0_u8; 1100];
            loop {
                tokio::time::sleep(Duration::from_millis(150)).await;
                match far.read(&mut buffer).await {
                    Ok(n) if n > 0 => taken += n,
                    _ => return taken,
                }
            }
        });
        let limits = StallLimits {
            idle: Duration::from_millis(400),
            cap: Duration::from_secs(10),
        };
        let began = tokio::time::Instant::now();
        let finished = write_close_tail(&writer, &mut outputs, &peer_close(), limits).await;
        assert!(finished, "a peer that kept taking frames was given up");
        assert!(began.elapsed() > Duration::from_millis(1000));
        drop((writer, reader));
        // Ten frames of 1000 bytes with their headers, and the echo.
        assert_eq!(peer.await.unwrap(), 10 * (1000 + 4) + 4);
        celld::js::ws_unregister(id);
    }

    /// A close handler that outlives the cap leaves a healthy client with the
    /// frames the socket takes at once: tokio's cooperative budget makes one
    /// write wait after a few dozen, which must not read as the socket refusing
    /// it when the clock ran out long ago.
    #[tokio::test]
    async fn a_tail_after_the_cap_ran_out_still_writes_what_the_socket_takes() {
        use tokio::io::AsyncReadExt;
        let id = 9_310_017;
        let (near, mut far) = tokio::io::duplex(1024 * 1024);
        let (writer, reader) = tail_writer(near);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        for _ in 0..300 {
            tx.send(celld::js::WsOut::Text("x".into())).unwrap();
        }
        let limits = quiet(Duration::from_millis(100));
        writer.closing_at();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let finished = write_close_tail(&writer, &mut outputs, &peer_close(), limits).await;
        assert!(
            finished,
            "the tail was cut though the socket took every frame"
        );
        drop((writer, reader));
        let mut written = Vec::new();
        far.read_to_end(&mut written).await.unwrap();
        // 300 frames of 3 bytes and the echo of 4.
        assert_eq!(written.len(), 300 * 3 + 4);
        celld::js::ws_unregister(id);
    }

    /// The close starts the cap at the overflow of the backlog when that came
    /// first, so an overflow followed by a close does not get a second cap.
    #[tokio::test]
    async fn the_cap_of_a_close_starts_at_the_overflow_of_the_backlog() {
        let id = 9_310_018;
        let (near, _far) = tokio::io::duplex(1024);
        let socket = fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Client);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        outputs.limits = quiet(Duration::from_millis(300));
        celld::js::ws_register(id, tx);
        celld::js::ws_emit_batch(vec![(id, celld::js::WsOut::Binary(vec![0; 256 * 1024]))]);
        let filler = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            for _ in 0..18 {
                celld::js::ws_emit_batch(vec![(
                    id,
                    celld::js::WsOut::Binary(vec![0; 1024 * 1024]),
                )]);
            }
        });
        let (_close, writer) = tokio::time::timeout(
            Duration::from_secs(10),
            pump_cell_socket(socket, &mut outputs, true, |_| async { Ok(()) }),
        )
        .await
        .expect("the pump held a write the peer never took");
        filler.await.unwrap();
        let overflowed = outputs.backlog.overflowed_at().expect("the backlog filled");
        assert!(
            writer.closing_at() <= overflowed,
            "the cap of the close started {:?} after the overflow",
            writer.closing_at().saturating_duration_since(overflowed)
        );
        celld::js::ws_unregister(id);
    }

    /// The wait for the frame in flight and the tail behind it spend one cap, from
    /// the close: a tail that finds the socket stuck after a slow frame has what
    /// is left of it, not a cap of its own.
    #[tokio::test]
    async fn the_wait_for_a_frame_and_the_tail_share_one_cap() {
        let limits = StallLimits {
            idle: Duration::from_secs(10),
            cap: Duration::from_millis(1500),
        };
        let mut rig = choked_rig_with(Queue::Cell, 9_310_019, 0, limits, false);
        rig.frames
            .send(celld::js::WsOut::Binary(vec![4_u8; 12 * 1024]))
            .await;
        let valve = rig.valve.clone();
        let drip = tokio::spawn(async move {
            // The frame takes 1.3 s, and then the peer takes nothing more.
            for _ in 0..13 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                valve.allow(1024);
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        let closed_at = tokio::time::Instant::now();
        rig.send(0x8, &[0x03, 0xe8]).await;
        let ((close, writer), _valve) = rig.end(Duration::from_secs(5)).await;
        drip.await.unwrap();
        assert!(
            !close.writer_dead,
            "the frame was not given the time it needed"
        );
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(9_310_020, frames);
        tx.send(celld::js::WsOut::Binary(vec![0; 4096])).unwrap();
        let finished = write_close_tail(&writer, &mut outputs, &close, limits).await;
        let took = closed_at.elapsed();
        assert!(!finished, "the tail was not stuck");
        assert!(
            took < Duration::from_millis(1900),
            "the close took {took:?} from the close frame, past its one cap of 1.5 s"
        );
        celld::js::ws_unregister(9_310_020);
    }

    /// A tail of many frames that the socket takes at once must not hold the
    /// thread: the rest of the node, HTTP requests included, runs on the same
    /// threads, and a write that is never refused never has to wait.
    #[tokio::test]
    async fn a_long_tail_lets_other_tasks_run() {
        let id = 9_310_023;
        let socket = fastwebsockets::WebSocket::after_handshake(
            tokio::io::join(tokio::io::empty(), tokio::io::sink()),
            fastwebsockets::Role::Server,
        );
        let (reader, writer) = SocketWriter::split(socket);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        for _ in 0..50_000 {
            tx.send(celld::js::WsOut::Text("x".into())).unwrap();
        }
        // A task that does nothing but ask for its next turn: how often it got one
        // while the tail went out says whether the tail ever let go of the thread.
        let turns = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let other = tokio::spawn({
            let turns = turns.clone();
            async move {
                loop {
                    turns.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tokio::task::yield_now().await;
                }
            }
        });
        // Let the other task start.
        tokio::task::yield_now().await;
        let before = turns.load(std::sync::atomic::Ordering::Relaxed);
        let finished = write_close_tail(&writer, &mut outputs, &peer_close(), STALL_LIMITS).await;
        let during = turns.load(std::sync::atomic::Ordering::Relaxed) - before;
        other.abort();
        assert!(finished);
        assert!(
            during > 100,
            "another task had {during} turns while the frames went out"
        );
        drop(reader);
        celld::js::ws_unregister(id);
    }

    /// A write half whose flush the test controls: it takes every byte at once,
    /// and says the bytes are not out until it is told so.
    struct SlowFlush {
        flushed: Arc<std::sync::atomic::AtomicBool>,
        waker: Arc<Mutex<Option<std::task::Waker>>>,
    }

    impl tokio::io::AsyncWrite for SlowFlush {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.flushed.load(std::sync::atomic::Ordering::SeqCst) {
                return std::task::Poll::Ready(Ok(()));
            }
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
            std::task::Poll::Pending
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    type SlowFlushSocket = fastwebsockets::WebSocket<tokio::io::Join<tokio::io::Empty, SlowFlush>>;
    type FlushControl = (
        Arc<std::sync::atomic::AtomicBool>,
        Arc<Mutex<Option<std::task::Waker>>>,
    );

    fn slow_flush_socket() -> (SlowFlushSocket, FlushControl) {
        let flushed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let waker = Arc::new(Mutex::new(None));
        let socket = fastwebsockets::WebSocket::after_handshake(
            tokio::io::join(
                tokio::io::empty(),
                SlowFlush {
                    flushed: flushed.clone(),
                    waker: waker.clone(),
                },
            ),
            fastwebsockets::Role::Server,
        );
        (socket, (flushed, waker))
    }

    /// A frame is written once its bytes are out, not once the stream accepted
    /// them: a TLS stream keeps the encrypted rest of a frame when the socket is
    /// full, and nobody would flush it.
    #[tokio::test]
    async fn a_frame_is_not_written_until_the_stream_flushed_it() {
        let (socket, (flushed, waker)) = slow_flush_socket();
        let (_reader, writer) = SocketWriter::split(socket);
        let write = writer.write(fastwebsockets::Frame::binary(vec![0_u8; 10].into()));
        let mut write = std::pin::pin!(write);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut write)
                .await
                .is_err(),
            "the frame counted as written with its bytes still in the stream"
        );
        flushed.store(true, std::sync::atomic::Ordering::SeqCst);
        waker.lock().unwrap().take().unwrap().wake();
        assert_eq!(write.await, Written::Data);
    }

    /// A write that gave up while only the flush was pending kills the writer,
    /// as one that gave up in the middle of the bytes does.
    #[tokio::test]
    async fn a_write_given_up_while_the_flush_is_pending_kills_the_writer() {
        let (socket, _control) = slow_flush_socket();
        let (_reader, writer) = SocketWriter::split(socket);
        let written = writer
            .write_until(
                fastwebsockets::Frame::binary(vec![0_u8; 10].into()),
                tokio::time::sleep(Duration::from_millis(100)),
            )
            .await;
        assert_eq!(written, Written::Failed);
        assert!(writer.is_dead() && writer.was_cut());
        assert_eq!(
            writer
                .write(fastwebsockets::Frame::binary(vec![0_u8; 10].into()))
                .await,
            Written::Failed,
            "a frame followed the one that was given up"
        );
    }

    /// Copies bytes from `from` to `to`, each chunk `delay` after it arrived, with
    /// at most 64 KiB on the way, as a path of that delay and that much window
    /// would carry.
    async fn forward_late(
        mut from: impl tokio::io::AsyncRead + Unpin + Send + 'static,
        mut to: impl tokio::io::AsyncWrite + Unpin + Send + 'static,
        delay: Duration,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (tx, mut chunks) = mpsc::channel::<(tokio::time::Instant, Vec<u8>)>(4);
        tokio::spawn(async move {
            let mut buffer = vec![0_u8; 16 * 1024];
            while let Ok(read) = from.read(&mut buffer).await {
                let chunk = (tokio::time::Instant::now(), buffer[..read].to_vec());
                if read == 0 || tx.send(chunk).await.is_err() {
                    break;
                }
            }
        });
        while let Some((arrived, chunk)) = chunks.recv().await {
            tokio::time::sleep_until(arrived + delay).await;
            if to.write_all(&chunk).await.is_err() {
                break;
            }
        }
    }

    /// The address of a proxy to `target` that holds each chunk back for `delay`
    /// in each direction.
    async fn late_proxy(target: std::net::SocketAddr, delay: Duration) -> std::net::SocketAddr {
        // A small receive buffer, which the accepted connections inherit, so that
        // the kernel on this side holds little of what the client sends.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(16 * 1024).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(16).unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(server) = tokio::net::TcpStream::connect(target).await else {
                    continue;
                };
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                tokio::spawn(forward_late(client_read, server_write, delay));
                tokio::spawn(forward_late(server_read, client_write, delay));
            }
        });
        address
    }

    /// What a Worker sent over `wss://` reaches a server that closed meanwhile,
    /// to the last byte of the last frame and of the echo. A TLS stream accepts
    /// plaintext and keeps the encrypted rest when the socket is full, and once
    /// the pump stopped reading, nobody pushed the rest: the connection was
    /// dropped with the end of the frame still in the stream. A socket with a
    /// short send queue is full much more often.
    #[tokio::test]
    async fn what_a_worker_sent_over_tls_reaches_a_server_that_closed() {
        use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
        use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "celld test authority");
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let leaf_key = KeyPair::generate().unwrap();
        let leaf = CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .signed_by(&leaf_key, &ca, &ca_key)
            .unwrap();
        let server_config = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![leaf.der().clone()],
                PrivateKeyDer::from(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
            )
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_address = listener.local_addr().unwrap();
        let received = Arc::new(AtomicUsize::new(0));
        let ended = Arc::new(AtomicBool::new(false));
        tokio::spawn({
            let (received, ended) = (received.clone(), ended.clone());
            async move {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let Ok(mut stream) = acceptor.accept(stream).await else {
                    return;
                };
                let mut buffer = vec![0_u8; 64 * 1024];
                let mut closed = false;
                while let Ok(read) = stream.read(&mut buffer).await {
                    if read == 0 {
                        break;
                    }
                    received.fetch_add(read, Ordering::SeqCst);
                    // The server closes as soon as it hears from the client.
                    if !closed {
                        closed = true;
                        let _ = stream.write_all(&[0x88, 0x02, 0x03, 0xe8]).await;
                        let _ = stream.flush().await;
                    }
                }
                ended.store(true, Ordering::SeqCst);
            }
        });

        // 100 ms of round trip between the two.
        let proxy = late_proxy(server_address, Duration::from_millis(50)).await;
        let tcp = tokio::net::TcpStream::connect(proxy).await.unwrap();
        // The connection of an outbound WebSocket has this limit from the start.
        #[cfg(target_os = "linux")]
        celld::tcp_unsent::limit_unsent_bytes(&tcp);
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let client_config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let tls = tokio_rustls::TlsConnector::from(Arc::new(client_config))
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        let mut socket =
            fastwebsockets::WebSocket::after_handshake(tls, fastwebsockets::Role::Client);
        socket.set_auto_close(false);
        let (frames, receiver) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(9_310_024, receiver);
        frames
            .send(celld::js::WsOut::Binary(vec![0; 1024 * 1024]))
            .unwrap();
        let (close, writer) = tokio::time::timeout(
            Duration::from_secs(20),
            pump_cell_socket(socket, &mut outputs, true, |_| async { Ok(()) }),
        )
        .await
        .expect("the pump held the connection");
        assert_eq!(close.initiator, CloseInitiator::Peer);
        assert!(!close.writer_dead);
        assert!(
            echo_websocket_close(
                &writer,
                &close.state,
                false,
                tokio::time::Instant::now(),
                STALL_LIMITS,
            )
            .await
        );
        // The connection goes with the task, as it does after the close.
        drop(writer);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while !ended.load(Ordering::SeqCst) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // A masked frame of a megabyte: two bytes of head, eight of length and four
        // of mask; and the masked echo of the close.
        let expected = 14 + 1024 * 1024 + 8;
        assert_eq!(
            received.load(Ordering::SeqCst),
            expected,
            "the server did not get all that was sent"
        );
    }

    /// A client that closes during a large frame and reads at 100 KiB/s for 7 s,
    /// longer than the 5 s that the connection may go without a byte, and then
    /// reads on at full speed, gets the whole frame and the echo, on a host whose
    /// kernel puts no limit on the unsent bytes: the listener is given that
    /// default here, and the connections it accepts inherit it, so that the test
    /// does not depend on the sysctl of the machine it runs on.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_slow_reader_over_tcp_gets_the_whole_frame_whatever_the_host_default() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener_socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket2::SockRef::from(&listener_socket)
            .set_tcp_notsent_lowat(u32::MAX)
            .unwrap();
        listener_socket
            .bind("127.0.0.1:0".parse().unwrap())
            .unwrap();
        let listener = listener_socket.listen(16).unwrap();
        let address = listener.local_addr().unwrap();
        let frame = 12 * 1024 * 1024;
        let (frames, receiver) = mpsc::unbounded_channel();
        frames
            .send(celld::js::WsOut::Binary(vec![0; frame]))
            .unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            celld::tcp_unsent::limit_unsent_bytes(&stream);
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(stream, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let mut outputs = Backlogged::new(9_310_025, receiver);
            let (close, writer) =
                pump_cell_socket(socket, &mut outputs, true, |_| async { Ok(()) }).await;
            // The close after the pump, as the tasks that own a socket do it.
            echo_websocket_close(
                &writer,
                &close.state,
                false,
                tokio::time::Instant::now(),
                STALL_LIMITS,
            )
            .await;
            close
        });

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        write_masked_fragment(&mut client, true, 0x8, &[0x03, 0xe8])
            .await
            .unwrap();
        // The head of a frame of 64-bit length, its payload, and the echo of 1000.
        let expected = 10 + frame + 4;
        let began = tokio::time::Instant::now();
        let mut received = 0;
        let mut buffer = vec![0_u8; 256 * 1024];
        while received < expected {
            let slow = began.elapsed() < Duration::from_secs(7);
            let wanted = if slow { 10 * 1024 } else { buffer.len() };
            match client.read(&mut buffer[..wanted]).await {
                Ok(0) | Err(_) => break,
                Ok(read) => received += read,
            }
            if slow {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        assert_eq!(received, expected, "the client was cut off");
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty());
        let close = server.await.unwrap();
        assert_eq!(close.initiator, CloseInitiator::Peer);
        assert!(!close.writer_dead);
        celld::js::ws_unregister(9_310_025);
        let _ = client.shutdown().await;
    }

    /// The stall time counts from the moment the backlog filled, not from each
    /// write: a write that starts later, because the peer took the one before it,
    /// does not get a full stall time of its own.
    #[tokio::test]
    async fn the_stall_deadline_is_counted_from_the_overflow_not_from_each_write() {
        let id = 9_310_014;
        let (_near, _far) = tokio::io::duplex(1024);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        outputs.limits = quiet(Duration::from_millis(400));
        celld::js::ws_register(id, tx);
        for _ in 0..18 {
            celld::js::ws_emit_batch(vec![(id, celld::js::WsOut::Binary(vec![0; 1024 * 1024]))]);
        }
        let overflowed = tokio::time::Instant::now();
        // Each write the peer takes starts a new `stalled` race, as the pump does.
        let mut writes = 0;
        let progress = Progress::new();
        while tokio::time::timeout(Duration::from_millis(150), outputs.stalled(&progress))
            .await
            .is_err()
        {
            writes += 1;
            assert!(writes < 20, "the stall never ended");
        }
        let took = overflowed.elapsed();
        assert!(took < Duration::from_millis(800), "{took:?}");
        celld::js::ws_unregister(id);
    }

    /// A peer that takes one 1 MiB frame every 400 ms, inside the idle time of
    /// 600 ms, still has the connection given up once the cap of 1.2 s has passed
    /// since the backlog filled.
    #[tokio::test]
    async fn a_peer_that_takes_a_frame_before_each_stall_is_still_given_up() {
        use tokio::io::AsyncReadExt;
        let id = 9_310_015;
        let (near, mut far) = tokio::io::duplex(2 * 1024 * 1024);
        let socket = fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Client);
        let (tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id, frames);
        outputs.limits = StallLimits {
            idle: Duration::from_millis(600),
            cap: Duration::from_millis(1200),
        };
        celld::js::ws_register(id, tx);
        for _ in 0..18 {
            celld::js::ws_emit_batch(vec![(id, celld::js::WsOut::Binary(vec![0; 1024 * 1024]))]);
        }
        let peer = tokio::spawn(async move {
            let mut buffer = vec![0_u8; 1024 * 1024 + 64];
            loop {
                tokio::time::sleep(Duration::from_millis(400)).await;
                if far.read(&mut buffer).await.unwrap_or(0) == 0 {
                    return;
                }
            }
        });
        let began = tokio::time::Instant::now();
        let (close, _writer) = tokio::time::timeout(
            Duration::from_secs(3),
            pump_cell_socket(socket, &mut outputs, true, |_| async { Ok(()) }),
        )
        .await
        .expect("a peer that took a frame at a time held the pump");
        assert!(close.writer_dead);
        assert!(
            began.elapsed() > Duration::from_millis(1000),
            "given up after {:?}, before the cap",
            began.elapsed()
        );
        assert!(began.elapsed() < Duration::from_millis(2500));
        peer.abort();
        celld::js::ws_unregister(id);
    }

    /// What a returned socket does once its pump is over: the close it sent the
    /// upstream connection.
    type UpstreamCloses = Arc<Mutex<Vec<(u16, String)>>>;

    fn upstream_closes() -> (UpstreamCloses, impl Fn(u16, &str)) {
        let closes: UpstreamCloses = Arc::default();
        let record = {
            let closes = closes.clone();
            move |code: u16, reason: &str| closes.lock().unwrap().push((code, reason.to_string()))
        };
        (closes, record)
    }

    /// The drain of `ws_pull_drain`, which needs the process runtime handle that
    /// this test binary does not install.
    async fn drain_for_test(frames: &mut celld::js::WsPullReceiver) {
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            while frames.recv().await.is_some() {}
        })
        .await;
    }

    fn client_close(initiator: CloseInitiator, writer_dead: bool) -> PumpClose {
        PumpClose {
            state: (1000, "bye".into(), true),
            initiator,
            writer_dead,
        }
    }

    /// The client closed and takes the echo: it gets it, the upstream hears the
    /// close, and the queue is drained.
    #[tokio::test]
    async fn an_upstream_client_that_closed_gets_the_echo_and_the_upstream_the_close() {
        let (near, mut far) = tokio::io::duplex(1024);
        let (writer, _) = tail_writer(near);
        let (pull, mut frames) = celld::js::ws_pull_channel();
        assert!(pull.send_close(1000, String::new(), true).is_ok());
        let (closes, record) = upstream_closes();
        finish_upstream_close(
            &client_close(CloseInitiator::Peer, false),
            writer,
            &mut frames,
            STALL_LIMITS,
            record,
            drain_for_test,
        )
        .await;
        assert_eq!(read_close(&mut far).await, (1000, "bye".to_string()));
        assert_eq!(*closes.lock().unwrap(), [(1000, "bye".to_string())]);
    }

    /// A writer the pump gave up on is dropped at once, whatever ended the pump,
    /// and the connection is not held for the drain of the upstream queue: the
    /// client sees its end while the drain still waits for the upstream.
    #[tokio::test]
    async fn an_upstream_client_whose_writer_was_given_up_is_dropped_before_the_drain() {
        use tokio::io::AsyncReadExt;
        for (close, heard) in [
            (client_close(CloseInitiator::Peer, true), (1000, "bye")),
            (
                client_close(CloseInitiator::Transport, true),
                (1001, "client went away"),
            ),
            (
                PumpClose {
                    writer_dead: true,
                    ..PumpClose::message_too_big()
                },
                (
                    celld::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                    celld::ws_message::WS_MESSAGE_TOO_BIG_REASON,
                ),
            ),
        ] {
            let (near, mut far) = tokio::io::duplex(1024);
            let (writer, _) = tail_writer(near);
            let (_pull, mut frames) = celld::js::ws_pull_channel();
            let (closes, record) = upstream_closes();
            let task = tokio::spawn(async move {
                finish_upstream_close(
                    &close,
                    writer,
                    &mut frames,
                    STALL_LIMITS,
                    record,
                    drain_for_test,
                )
                .await;
            });
            let mut rest = Vec::new();
            tokio::time::timeout(Duration::from_millis(500), far.read_to_end(&mut rest))
                .await
                .expect("the connection was held for the drain")
                .unwrap();
            assert!(
                rest.is_empty(),
                "a frame followed a writer that was given up"
            );
            assert!(!task.is_finished(), "the drain ended without the upstream");
            assert_eq!(*closes.lock().unwrap(), [(heard.0, heard.1.to_string())]);
            task.abort();
        }
    }

    /// An echo the client does not take ends at its limit, and the connection is
    /// dropped at once instead of being held through the drain.
    #[tokio::test]
    async fn an_upstream_echo_the_client_never_takes_is_bounded_and_the_connection_dropped() {
        use tokio::io::AsyncReadExt;
        let (near, mut far) = tokio::io::duplex(1);
        let (writer, _) = tail_writer(near);
        let (_pull, mut frames) = celld::js::ws_pull_channel();
        let (closes, record) = upstream_closes();
        let task = tokio::spawn(async move {
            finish_upstream_close(
                &client_close(CloseInitiator::Peer, false),
                writer,
                &mut frames,
                quiet(Duration::from_millis(300)),
                record,
                drain_for_test,
            )
            .await;
        });
        // The client reads nothing while the limit runs, then reads what is left.
        tokio::time::sleep(Duration::from_millis(700)).await;
        let mut rest = Vec::new();
        tokio::time::timeout(Duration::from_millis(500), far.read_to_end(&mut rest))
            .await
            .expect("an echo that is never taken held the connection")
            .unwrap();
        assert!(rest.len() <= 1, "more than the byte that fit: {rest:?}");
        assert!(!task.is_finished(), "the drain ended without the upstream");
        assert_eq!(*closes.lock().unwrap(), [(1000, "bye".to_string())]);
        task.abort();
    }

    /// The other ways the pump of a returned socket ends: what the upstream is
    /// told, and that a close the upstream sent first has nothing left to do.
    #[tokio::test]
    async fn an_upstream_hears_why_its_client_went() {
        let (pull, mut frames) = celld::js::ws_pull_channel();
        assert!(pull.send_close(1000, String::new(), true).is_ok());
        for (close, expected) in [
            (
                client_close(CloseInitiator::Transport, false),
                Some((1001, "client went away".to_string())),
            ),
            (
                PumpClose::message_too_big(),
                Some((
                    celld::ws_message::WS_MESSAGE_TOO_BIG_CODE,
                    celld::ws_message::WS_MESSAGE_TOO_BIG_REASON.to_string(),
                )),
            ),
            (client_close(CloseInitiator::Application, false), None),
        ] {
            let (near, _far) = tokio::io::duplex(1024);
            let (writer, _) = tail_writer(near);
            let (closes, record) = upstream_closes();
            finish_upstream_close(
                &close,
                writer,
                &mut frames,
                STALL_LIMITS,
                record,
                drain_for_test,
            )
            .await;
            assert_eq!(
                *closes.lock().unwrap(),
                expected.into_iter().collect::<Vec<_>>()
            );
        }
    }

    /// What a socket that takes bytes only as the test lets it has accepted.
    #[derive(Default)]
    struct ValveState {
        budget: usize,
        written: Vec<u8>,
        waker: Option<std::task::Waker>,
    }

    #[derive(Clone, Default)]
    struct Valve(Arc<Mutex<ValveState>>);

    impl Valve {
        /// Let the socket take `bytes` more.
        fn allow(&self, bytes: usize) {
            let mut state = self.0.lock().unwrap();
            state.budget = state.budget.saturating_add(bytes);
            if let Some(waker) = state.waker.take() {
                waker.wake();
            }
        }

        fn open(&self) {
            self.allow(usize::MAX / 2);
        }

        fn written(&self) -> Vec<u8> {
            self.0.lock().unwrap().written.clone()
        }
    }

    /// The write half of a peer: it takes what the valve allows and nothing
    /// else, so a frame stays half written for as long as the test wants.
    struct Choked(Valve);

    impl tokio::io::AsyncWrite for Choked {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            let mut state = (self.0).0.lock().unwrap();
            if state.budget == 0 {
                state.waker = Some(cx.waker().clone());
                return std::task::Poll::Pending;
            }
            let taken = buf.len().min(state.budget);
            state.budget -= taken;
            state.written.extend_from_slice(&buf[..taken]);
            std::task::Poll::Ready(Ok(taken))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    type ChokedSocket = tokio::io::Join<tokio::io::ReadHalf<tokio::io::DuplexStream>, Choked>;
    type PumpEnd = (PumpClose, SocketWriter<ChokedSocket>);

    /// The queue a pump reads its frames from: the one of a cell socket, or the
    /// queue the upstream of a returned socket fills.
    #[derive(Clone, Copy, Debug)]
    enum Queue {
        Cell,
        Upstream,
    }

    enum Feed {
        Cell(mpsc::UnboundedSender<celld::js::WsOut>),
        Upstream(celld::js::WsPullSender),
    }

    impl Feed {
        async fn send(&self, out: celld::js::WsOut) {
            match self {
                Self::Cell(frames) => frames.send(out).unwrap(),
                Self::Upstream(pull) => {
                    let frame = match out {
                        celld::js::WsOut::Text(text) => celld::js::WsPull::Text(text),
                        celld::js::WsOut::Binary(bytes) => celld::js::WsPull::Binary(bytes),
                        celld::js::WsOut::Close(code, reason) => {
                            celld::js::WsPull::Close(code, reason, true)
                        }
                    };
                    assert!(pull.send(frame).await.is_ok());
                }
            }
        }
    }

    /// Any queue, with the limits of the test.
    struct Short<O>(O, StallLimits);

    impl<O: Outputs + Send> Outputs for Short<O> {
        fn recv(&mut self) -> impl std::future::Future<Output = Option<celld::js::WsOut>> + Send {
            Outputs::recv(&mut self.0)
        }

        fn write_timeout(&self) -> Option<Duration> {
            self.0.write_timeout()
        }

        fn stalled(&self, progress: &Progress) -> impl std::future::Future<Output = ()> + Send {
            self.0.stalled(progress)
        }

        fn close_linger(&self) -> Option<Duration> {
            self.0.close_linger()
        }

        fn limits(&self) -> StallLimits {
            self.1
        }

        fn overflowed_at(&self) -> Option<tokio::time::Instant> {
            self.0.overflowed_at()
        }
    }

    /// A pump whose peer takes only what the valve allows, and sends frames on
    /// `peer`. The pump gives up on a write that makes no progress after `limit`.
    struct Rig {
        valve: Valve,
        peer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
        frames: Feed,
        inbound: mpsc::UnboundedReceiver<String>,
        pump: tokio::task::JoinHandle<PumpEnd>,
        /// The far end's read half, which must outlive the test.
        _unread: tokio::io::ReadHalf<tokio::io::DuplexStream>,
    }

    async fn run_pump<O: Outputs + Send + 'static>(
        socket: fastwebsockets::WebSocket<ChokedSocket>,
        mut outputs: O,
        inbound: mpsc::UnboundedSender<String>,
    ) -> PumpEnd {
        pump_cell_socket(socket, &mut outputs, false, move |data| {
            if let celld::js::WsIn::Text(text) = data {
                let _ = inbound.send(text);
            }
            async { Ok(()) }
        })
        .await
    }

    fn choked_rig(queue: Queue, id: u64, budget: usize, idle: Duration, auto_close: bool) -> Rig {
        let limits = StallLimits {
            idle,
            cap: Duration::from_secs(30),
        };
        choked_rig_with(queue, id, budget, limits, auto_close)
    }

    fn choked_rig_with(
        queue: Queue,
        id: u64,
        budget: usize,
        limits: StallLimits,
        auto_close: bool,
    ) -> Rig {
        let valve = Valve::default();
        valve.allow(budget);
        let (far, near) = tokio::io::duplex(64 * 1024);
        let (near_read, _near_write) = tokio::io::split(near);
        let (unread, peer) = tokio::io::split(far);
        let mut socket = fastwebsockets::WebSocket::after_handshake(
            tokio::io::join(near_read, Choked(valve.clone())),
            fastwebsockets::Role::Server,
        );
        socket.set_auto_close(auto_close);
        let (inbound_tx, inbound) = mpsc::unbounded_channel();
        let (frames, pump) = match queue {
            Queue::Cell => {
                let (tx, receiver) = mpsc::unbounded_channel();
                let outputs = Short(Backlogged::new(id, receiver), limits);
                (
                    Feed::Cell(tx),
                    tokio::spawn(run_pump(socket, outputs, inbound_tx)),
                )
            }
            Queue::Upstream => {
                let (pull, receiver) = celld::js::ws_pull_channel();
                let outputs = Short(receiver, limits);
                (
                    Feed::Upstream(pull),
                    tokio::spawn(run_pump(socket, outputs, inbound_tx)),
                )
            }
        };
        Rig {
            valve,
            peer,
            frames,
            inbound,
            pump,
            _unread: unread,
        }
    }

    impl Rig {
        async fn send(&mut self, opcode: u8, payload: &[u8]) {
            write_masked_fragment(&mut self.peer, true, opcode, payload)
                .await
                .unwrap();
        }

        async fn end(self, within: Duration) -> (PumpEnd, Valve) {
            let ended = tokio::time::timeout(within, self.pump)
                .await
                .expect("the pump did not end")
                .unwrap();
            (ended, self.valve)
        }
    }

    /// Runs a scenario once for the queue of a cell socket and once for the
    /// queue of a returned socket, which the pump reads in place.
    macro_rules! on_both_queues {
        ($name:ident, $scenario:expr) => {
            mod $name {
                use super::*;

                #[tokio::test]
                async fn on_a_cell_queue() {
                    ($scenario)(Queue::Cell).await
                }

                #[tokio::test]
                async fn on_an_upstream_queue() {
                    ($scenario)(Queue::Upstream).await
                }
            }
        };
    }

    /// An unmasked server frame, as the pump writes it.
    fn server_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![0x80 | opcode];
        if payload.len() < 126 {
            frame.push(payload.len() as u8);
        } else if payload.len() <= u16::MAX as usize {
            frame.push(126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            frame.push(127);
            frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        frame.extend_from_slice(payload);
        frame
    }

    /// An automatic pong that the peer took half of must be the last thing on
    /// the wire. A frame that waited for the writer used to be written behind
    /// the half pong once the pong's own timeout released the writer.
    async fn half_pong_then_frame(queue: Queue) {
        let mut rig = choked_rig(queue, 9_310_031, 64, Duration::from_millis(600), false);
        let payload = vec![7_u8; 125];
        rig.send(0x9, &payload).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        rig.frames
            .send(celld::js::WsOut::Text("after the pong".into()))
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        rig.send(0x8, &[0x03, 0xe8]).await;
        // The peer reads again after the limit passed, as a slow one would.
        tokio::time::sleep(Duration::from_millis(750)).await;
        rig.valve.open();
        let ((close, writer), valve) = rig.end(Duration::from_secs(5)).await;
        assert!(close.writer_dead, "the half pong was not given up");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let pong = server_frame(0xa, &payload);
        assert_eq!(valve.written(), pong[..64], "bytes followed the half pong");
        // Nor does the tail of the close write to the writer that was given up.
        let (_tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(9_310_031, frames);
        assert!(!write_close_tail(&writer, &mut outputs, &close, STALL_LIMITS).await);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(valve.written(), pong[..64], "the tail wrote after it");
        celld::js::ws_unregister(9_310_031);
    }

    on_both_queues!(nothing_follows_a_half_written_pong, half_pong_then_frame);

    /// A peer that closes during a large frame but keeps reading it gets the
    /// whole frame: the limit counts time without progress, not total time.
    async fn closing_while_reading(queue: Queue) {
        let mut rig = choked_rig(queue, 9_310_032, 0, Duration::from_secs(1), false);
        let frame = vec![1_u8; 12 * 1024];
        rig.frames
            .send(celld::js::WsOut::Binary(frame.clone()))
            .await;
        let valve = rig.valve.clone();
        let drip = tokio::spawn(async move {
            // 13 KiB cover the 12 KiB frame and its header.
            for _ in 0..13 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                valve.allow(1024);
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        rig.send(0x8, &[0x03, 0xe8]).await;
        let ((close, _writer), valve) = rig.end(Duration::from_secs(5)).await;
        drip.await.unwrap();
        assert!(!close.writer_dead, "a peer that kept reading was cut off");
        assert_eq!(valve.written(), server_frame(0x2, &frame));
        assert_eq!(close.state.0, 1000);
    }

    on_both_queues!(
        a_peer_that_closes_but_keeps_reading_gets_the_whole_frame,
        closing_while_reading
    );

    /// A ping behind a slow frame is answered after it, and the reader does not
    /// wait for the writer: the frames after the ping are still read. Only the
    /// latest of several pings is answered.
    async fn pong_behind_a_slow_frame(queue: Queue) {
        let mut rig = choked_rig(queue, 9_310_033, 0, Duration::from_millis(600), false);
        let frame = vec![2_u8; 8 * 1024];
        rig.frames
            .send(celld::js::WsOut::Binary(frame.clone()))
            .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        for payload in [b"p1", b"p2", b"p3"] {
            rig.send(0x9, payload).await;
        }
        let sent = tokio::time::Instant::now();
        rig.send(0x1, b"next").await;
        let read = tokio::time::timeout(Duration::from_secs(5), rig.inbound.recv())
            .await
            .expect("the reader waited for the writer")
            .unwrap();
        assert_eq!(read, "next");
        assert!(
            sent.elapsed() < Duration::from_millis(300),
            "the reader waited {:?} behind the slow frame",
            sent.elapsed()
        );
        rig.valve.open();
        let mut expected = server_frame(0x2, &frame);
        expected.extend(server_frame(0xa, b"p3"));
        for _ in 0..50 {
            if rig.valve.written().len() >= expected.len() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(rig.valve.written(), expected);
        rig.send(0x8, &[0x03, 0xe8]).await;
        let ((close, _writer), valve) = rig.end(Duration::from_secs(5)).await;
        assert!(!close.writer_dead);
        assert_eq!(valve.written(), expected, "more than the latest pong");
    }

    on_both_queues!(
        a_pong_goes_out_between_frames_and_never_holds_the_reader,
        pong_behind_a_slow_frame
    );

    /// The close echo of a peer is written after the frame in flight, however
    /// long a peer that keeps reading takes for it.
    async fn echo_behind_a_slow_frame(queue: Queue) {
        let mut rig = choked_rig(queue, 9_310_034, 0, Duration::from_millis(600), true);
        let frame = vec![3_u8; 12 * 1024];
        rig.frames
            .send(celld::js::WsOut::Binary(frame.clone()))
            .await;
        let valve = rig.valve.clone();
        let drip = tokio::spawn(async move {
            for _ in 0..14 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                valve.allow(1024);
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        rig.send(0x8, &[0x03, 0xe8]).await;
        let ((close, _writer), valve) = rig.end(Duration::from_secs(5)).await;
        drip.await.unwrap();
        assert!(!close.writer_dead);
        let mut expected = server_frame(0x2, &frame);
        expected.extend(server_frame(0x8, &[0x03, 0xe8]));
        assert_eq!(valve.written(), expected);
    }

    on_both_queues!(
        a_close_echo_goes_out_after_a_slow_frame,
        echo_behind_a_slow_frame
    );

    /// A frame stuck on a peer that reads nothing, and then `pings` pings and a
    /// close of the peer: the pump ends one idle limit after the close, whatever
    /// the number of pings, and only the prefix of the stuck frame crossed.
    async fn stuck_frame_then_pings_and_close(queue: Queue, id: u64, pings: usize) {
        let limit = Duration::from_millis(300);
        let mut rig = choked_rig(queue, id, 1024, limit, false);
        let frame = vec![0_u8; 256 * 1024];
        rig.frames
            .send(celld::js::WsOut::Binary(frame.clone()))
            .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        for _ in 0..pings {
            rig.send(0x9, b"ping").await;
        }
        rig.send(0x8, &[0x03, 0xe8]).await;
        let began = tokio::time::Instant::now();
        let ((close, writer), valve) = rig.end(Duration::from_secs(10)).await;
        let took = began.elapsed();
        assert_eq!(close.initiator, CloseInitiator::Peer);
        assert_eq!(close.state.0, 1000);
        assert!(close.writer_dead, "the stuck write was not given up");
        assert!(took < limit * 3, "{pings} pings held the pump for {took:?}");
        // The peer reads again: nothing that follows the cut frame reaches it,
        // not from the pump and not from the close that follows the pump.
        valve.open();
        let (_tx, frames) = mpsc::unbounded_channel();
        let mut outputs = Backlogged::new(id + 1000, frames);
        assert!(!write_close_tail(&writer, &mut outputs, &close, STALL_LIMITS).await);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(valve.written(), server_frame(0x2, &frame)[..1024]);
        celld::js::ws_unregister(id + 1000);
    }

    on_both_queues!(
        a_peer_close_while_a_write_is_stuck_does_not_hold_the_pump,
        |queue| { stuck_frame_then_pings_and_close(queue, 9_310_021, 0) }
    );

    on_both_queues!(
        a_ping_before_the_close_does_not_hide_it_behind_a_stuck_write,
        |queue| { stuck_frame_then_pings_and_close(queue, 9_310_022, 1) }
    );

    // Pings that arrive before the close do not multiply the time the pump
    // waits for a frame that is stuck.
    on_both_queues!(pings_before_a_close_do_not_multiply_the_limit, |queue| {
        stuck_frame_then_pings_and_close(queue, 9_310_035, 12)
    });

    /// The header of one masked client frame, with the payload length it
    /// announces; the mask is all zeros, so the payload goes out as it is.
    fn masked_header(fin: bool, opcode: u8, len: usize) -> Vec<u8> {
        let mut head = vec![(if fin { 0x80 } else { 0x00 }) | opcode];
        if len < 126 {
            head.push(0x80 | len as u8);
        } else if len <= u16::MAX as usize {
            head.push(0x80 | 126);
            head.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            head.push(0x80 | 127);
            head.extend_from_slice(&(len as u64).to_be_bytes());
        }
        head.extend_from_slice(&[0; 4]);
        head
    }

    async fn write_masked_fragment(
        writer: &mut (impl tokio::io::AsyncWrite + Unpin),
        fin: bool,
        opcode: u8,
        payload: &[u8],
    ) -> std::io::Result<()> {
        use tokio::io::AsyncWriteExt;
        writer
            .write_all(&masked_header(fin, opcode, payload.len()))
            .await?;
        writer.write_all(payload).await
    }

    /// The code and reason of the close frame the pump wrote to the peer.
    async fn read_close(reader: &mut (impl tokio::io::AsyncRead + Unpin)) -> (u16, String) {
        use tokio::io::AsyncReadExt;
        let mut head = [0u8; 2];
        reader.read_exact(&mut head).await.unwrap();
        assert_eq!(head[0], 0x88, "a close frame");
        let mut payload = vec![0u8; head[1] as usize];
        reader.read_exact(&mut payload).await.unwrap();
        (
            u16::from_be_bytes([payload[0], payload[1]]),
            String::from_utf8(payload[2..].to_vec()).unwrap(),
        )
    }

    /// A peer that streams continuation frames without end must not grow the
    /// node without bound: past 32 MiB the pump closes with 1009 while the
    /// peer still has megabytes to send.
    #[tokio::test]
    async fn a_fragment_flood_past_the_cap_ends_with_1009() {
        let (far, near) = tokio::io::duplex(64 * 1024);
        let mut near =
            fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Server);
        near.set_auto_close(false);
        let (_frames, mut outputs) = mpsc::unbounded_channel();
        let pump = tokio::spawn(async move {
            pump_cell_socket(near, &mut outputs, false, |_| async { Ok(()) })
                .await
                .0
        });
        let (mut reader, mut writer) = tokio::io::split(far);
        let sender = tokio::spawn(async move {
            let chunk = vec![0u8; 1024 * 1024];
            let mut sent = 0usize;
            for index in 0..48 {
                let opcode = if index == 0 { 0x2 } else { 0x0 };
                if write_masked_fragment(&mut writer, false, opcode, &chunk)
                    .await
                    .is_err()
                {
                    break;
                }
                sent += 1;
            }
            sent
        });
        let closed = tokio::time::timeout(Duration::from_secs(60), read_close(&mut reader)).await;
        let (code, reason) = closed.expect("the flood was buffered without a close");
        assert_eq!(code, celld::ws_message::WS_MESSAGE_TOO_BIG_CODE);
        assert_eq!(reason, celld::ws_message::WS_MESSAGE_TOO_BIG_REASON);
        let close = tokio::time::timeout(Duration::from_secs(30), pump)
            .await
            .expect("the flood must end the pump")
            .unwrap();
        assert_eq!(close, PumpClose::message_too_big());
        let sent = sender.await.unwrap();
        assert!(sent < 48, "the pump read the whole flood before it closed");
    }

    /// One frame that announces more than the cap is refused from its header.
    #[tokio::test]
    async fn a_frame_announcing_more_than_the_cap_ends_with_1009() {
        use tokio::io::AsyncWriteExt;
        let (far, near) = tokio::io::duplex(64 * 1024);
        let mut near =
            fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Server);
        near.set_auto_close(false);
        let (_frames, mut outputs) = mpsc::unbounded_channel();
        let pump = tokio::spawn(async move {
            pump_cell_socket(near, &mut outputs, false, |_| async { Ok(()) })
                .await
                .0
        });
        let (mut reader, mut writer) = tokio::io::split(far);
        let announced = celld::ws_message::WS_MAX_MESSAGE_BYTES + 1;
        writer
            .write_all(&masked_header(true, 0x2, announced))
            .await
            .unwrap();
        let (code, _) = tokio::time::timeout(Duration::from_secs(10), read_close(&mut reader))
            .await
            .expect("an oversize header must be refused before its payload");
        assert_eq!(code, celld::ws_message::WS_MESSAGE_TOO_BIG_CODE);
        let close = pump.await.unwrap();
        assert_eq!(close, PumpClose::message_too_big());
    }

    /// Fragments below the cap still arrive as the one message the peer sent.
    #[tokio::test]
    async fn fragments_below_the_cap_arrive_as_one_message() {
        let (far, near) = tokio::io::duplex(64 * 1024);
        let mut near =
            fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Server);
        near.set_auto_close(false);
        let (_frames, mut outputs) = mpsc::unbounded_channel();
        let received = Arc::new(Mutex::new(Vec::new()));
        let pump = tokio::spawn({
            let received = received.clone();
            async move {
                pump_cell_socket(near, &mut outputs, false, move |data| {
                    if let celld::js::WsIn::Binary(bytes) = data {
                        received.lock().unwrap().push(bytes);
                    }
                    async { Ok(()) }
                })
                .await
                .0
            }
        });
        let (_reader, mut writer) = tokio::io::split(far);
        write_masked_fragment(&mut writer, false, 0x2, b"first")
            .await
            .unwrap();
        write_masked_fragment(&mut writer, false, 0x0, b"second")
            .await
            .unwrap();
        write_masked_fragment(&mut writer, true, 0x0, b"third")
            .await
            .unwrap();
        write_masked_fragment(&mut writer, true, 0x8, &[0x03, 0xe8])
            .await
            .unwrap();
        let close = tokio::time::timeout(Duration::from_secs(10), pump)
            .await
            .expect("the peer close must end the pump")
            .unwrap();
        assert_eq!(close.state, (1000, String::new(), true));
        assert_eq!(
            *received.lock().unwrap(),
            vec![b"firstsecondthird".to_vec()]
        );
    }

    /// Over a real TCP connection, a peer that floods past the cap while the pump
    /// stops reading still receives the 1009: closing a socket that holds unread
    /// inbound bytes makes the kernel send a reset, which can discard the close
    /// frame the peer has not read yet.
    #[tokio::test]
    async fn a_flooding_peer_over_tcp_reads_the_1009_and_then_a_clean_end() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket =
                fastwebsockets::WebSocket::after_handshake(stream, fastwebsockets::Role::Server);
            socket.set_auto_close(false);
            let (_frames, mut outputs) = mpsc::unbounded_channel();
            let (close, writer) =
                pump_cell_socket(socket, &mut outputs, false, |_| async { Ok(()) }).await;
            // What `websocket_task` does after the pump: nothing more is written
            // for this close, and the transport is dropped.
            drop(writer);
            close
        });
        let client = tokio::net::TcpStream::connect(address).await.unwrap();
        let (mut reader, mut writer) = client.into_split();
        let sender = tokio::spawn(async move {
            let chunk = vec![0u8; 1024 * 1024];
            for index in 0..256 {
                let opcode = if index == 0 { 0x2 } else { 0x0 };
                if write_masked_fragment(&mut writer, false, opcode, &chunk)
                    .await
                    .is_err()
                {
                    return;
                }
            }
            let _ = writer.shutdown().await;
        });
        let mut head = [0u8; 2];
        let read = tokio::time::timeout(Duration::from_secs(30), reader.read_exact(&mut head))
            .await
            .expect("the peer waited for a close that never came");
        read.expect("the connection was reset before the peer read the 1009");
        assert_eq!(head[0], 0x88, "a close frame");
        let mut payload = vec![0u8; head[1] as usize];
        reader.read_exact(&mut payload).await.unwrap();
        assert_eq!(
            u16::from_be_bytes([payload[0], payload[1]]),
            celld::ws_message::WS_MESSAGE_TOO_BIG_CODE
        );
        sender.abort();
        let close = server.await.unwrap();
        assert_eq!(close, PumpClose::message_too_big());
    }

    /// A write the peer never takes must not hold the 1009 back for good: the
    /// pump waits a bounded time for the write in flight, then drops the
    /// connection without writing anything after a half-written frame.
    #[tokio::test]
    async fn a_stalled_write_does_not_hold_the_1009_forever() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // A one-kilobyte pipe the peer never reads: the first frame fills it.
        let (far, near) = tokio::io::duplex(1024);
        let mut near =
            fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Server);
        near.set_auto_close(false);
        let (frames, mut outputs) = mpsc::unbounded_channel();
        frames
            .send(celld::js::WsOut::Binary(vec![0; 256 * 1024]))
            .unwrap();
        let pump = tokio::spawn(async move {
            pump_cell_socket(near, &mut outputs, false, |_| async { Ok(()) })
                .await
                .0
        });
        let (mut reader, mut writer) = tokio::io::split(far);
        // Let the pump reach the write that no one reads.
        tokio::time::sleep(Duration::from_millis(50)).await;
        writer
            .write_all(&masked_header(
                true,
                0x2,
                celld::ws_message::WS_MAX_MESSAGE_BYTES + 1,
            ))
            .await
            .unwrap();
        let close = tokio::time::timeout(Duration::from_secs(30), pump)
            .await
            .expect("a stalled write held the pump for good")
            .unwrap();
        assert!(close.is_message_too_big());
        assert!(
            close.writer_dead,
            "the write that did not settle was not given up"
        );
        // Only the prefix of the stalled frame crossed: no 1009 followed it.
        drop(writer);
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).await.unwrap();
        assert!(rest.len() <= 1024, "{} bytes crossed", rest.len());
    }

    /// A close the cell already sent is the last frame on the socket: when the
    /// cap trips while that close is still being written, the pump finishes the
    /// close and writes no 1009 behind it.
    #[tokio::test]
    async fn no_1009_follows_a_close_the_cell_already_sent() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (far, near) = tokio::io::duplex(1024);
        let mut near =
            fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Server);
        near.set_auto_close(false);
        let (frames, mut outputs) = mpsc::unbounded_channel();
        // A 1020-byte frame leaves four bytes of the pipe, so the close behind
        // it is half written when the peer's oversize frame arrives.
        frames
            .send(celld::js::WsOut::Text("x".repeat(1016)))
            .unwrap();
        frames
            .send(celld::js::WsOut::Close(4002, "closing!".into()))
            .unwrap();
        let pump = tokio::spawn(async move {
            pump_cell_socket(near, &mut outputs, false, |_| async { Ok(()) })
                .await
                .0
        });
        let (mut reader, mut writer) = tokio::io::split(far);
        tokio::time::sleep(Duration::from_millis(50)).await;
        writer
            .write_all(&masked_header(
                true,
                0x2,
                celld::ws_message::WS_MAX_MESSAGE_BYTES + 1,
            ))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        // The peer reads at last: the pending close completes.
        let mut first = vec![0u8; 1020];
        reader.read_exact(&mut first).await.unwrap();
        let (code, reason) = read_close(&mut reader).await;
        assert_eq!((code, reason.as_str()), (4002, "closing!"));
        tokio::time::timeout(Duration::from_secs(30), pump)
            .await
            .expect("the pump ended")
            .unwrap();
        drop(writer);
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).await.unwrap();
        assert!(
            rest.is_empty(),
            "a frame followed the close the cell sent: {rest:?}"
        );
    }

    /// A Durable Object's close handler is told that the host closed its socket
    /// because the peer stopped reading (1011, with the reason), where any
    /// other close the object sends still reads as an abnormal end (1006).
    #[tokio::test]
    async fn an_object_close_handler_sees_the_backlog_close_and_nothing_else_changes() {
        for (code, reason, want) in [
            (
                1011,
                celld::js::WS_BACKLOG_FULL,
                (1011, celld::js::WS_BACKLOG_FULL.to_string(), false),
            ),
            (4001, "done", (1006, String::new(), false)),
        ] {
            let (near, _far) = tokio::io::duplex(64 * 1024);
            let socket =
                fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Client);
            let (frames, receiver) = mpsc::unbounded_channel();
            frames
                .send(celld::js::WsOut::Close(code, reason.to_string()))
                .unwrap();
            let mut outputs = receiver;
            let (close, _writer) = tokio::time::timeout(
                Duration::from_secs(10),
                pump_cell_socket(socket, &mut outputs, false, |_| async { Ok(()) }),
            )
            .await
            .expect("the pump did not end after the close");
            assert_eq!(close.state, want, "close {code}");
        }
    }

    /// The host's backlog close is never reported as clean: not on a Worker or
    /// an outbound socket, where an application close is, and not on an object.
    #[tokio::test]
    async fn the_backlog_close_is_unclean_for_every_kind_of_socket() {
        for clean_application_closes in [true, false] {
            let (near, _far) = tokio::io::duplex(64 * 1024);
            let socket =
                fastwebsockets::WebSocket::after_handshake(near, fastwebsockets::Role::Client);
            let (frames, receiver) = mpsc::unbounded_channel();
            frames
                .send(celld::js::WsOut::Close(
                    1011,
                    celld::js::WS_BACKLOG_FULL.to_string(),
                ))
                .unwrap();
            let mut outputs = receiver;
            let (close, _writer) = tokio::time::timeout(
                Duration::from_secs(10),
                pump_cell_socket(socket, &mut outputs, clean_application_closes, |_| async {
                    Ok(())
                }),
            )
            .await
            .expect("the pump did not end after the close");
            assert_eq!(
                close.state,
                (1011, celld::js::WS_BACKLOG_FULL.to_string(), false),
                "clean application closes: {clean_application_closes}"
            );
        }
    }
}
