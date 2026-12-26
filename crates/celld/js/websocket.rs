// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! WebSockets inside the isolate: the registry, the ops JS calls, and the
//! frames waiting to leave.
//!
//! A socket outlives the event that created it, so the registry is what
//! connects the two — JS holds an id, and this module knows what that id
//! is attached to. Frames emitted inside an output-gate region are held
//! until the gate opens, which is why emitting is not simply a send.
use super::v8_strings::return_string;
use super::*;
pub use crate::ws_registry::*;

/// Who is asking, from the running event and not from an argument the script
/// supplies: the cell whose event runs (empty for a Worker request) and the
/// event's own identity. A facet's event names the facet, which is also the
/// scope its sockets register under.
pub(super) fn ws_caller(scope: &mut v8::PinScope) -> WsCaller {
    let context = event_context(scope);
    let cell = current_cell_event(&context)
        .map(|frame| frame.storage)
        .unwrap_or_default();
    WsCaller {
        cell,
        owner: context.owner_id(),
    }
}

/// Refuse a socket id the caller does not own. Throws and returns `false`.
fn ws_authorize(scope: &mut v8::PinScope, id: u64) -> bool {
    let caller = ws_caller(scope);
    if ws_registry().lock().unwrap().may_use(&caller, id) {
        return true;
    }
    loader_throw(
        scope,
        "WebSocket belongs to another request or Durable Object",
    );
    false
}

/// Refuse an id the caller may not take for its own. A socket the registry
/// knows must answer the caller; one it does not know yet must have been
/// allocated by the caller's own event. Throws and returns `false`.
fn ws_claim(scope: &mut v8::PinScope, id: u64) -> bool {
    let context = event_context(scope);
    let caller = ws_caller(scope);
    let allocated = context.allocated_sockets.lock().unwrap().contains(&id);
    if ws_registry()
        .lock()
        .unwrap()
        .may_claim(&caller, id, allocated)
    {
        return true;
    }
    loader_throw(
        scope,
        "WebSocket belongs to another request or Durable Object",
    );
    false
}

/// Refuse a cell argument that is not the cell whose event is running. The
/// argument crosses application JavaScript, so it names a cell only when the
/// host agrees. Throws and returns `false`.
fn ws_own_cell(scope: &mut v8::PinScope, cell: &str) -> bool {
    if ws_caller(scope).cell == cell {
        return true;
    }
    loader_throw(
        scope,
        "WebSocket operation names a cell other than the running one",
    );
    false
}

#[derive(Default)]
pub(super) struct WsCapture {
    frames: WsBatch,
    /// The handler whose outcome authorizes an incremental flush. This is
    /// installed after the synchronous dispatch returns its promise; until
    /// then no turn-end flush can run.
    promise: Option<v8::Global<v8::Promise>>,
}

fn prepare_worker_websocket_handoff(id: u64, owner: u64) {
    ws_set_owner(id, owner);
    let (inbound, receiver) = ws_pull_channel();
    ws_pull_register(id, receiver);
    ws_register_outbound(id, "", None);
    ws_track_request_socket(id);
    let registry = ws_registry();
    let replaced = registry.lock().unwrap().worker_handoffs.insert(id, inbound);
    drop(replaced);
}

/// Whether the Worker request `caller` opened socket `id`.
fn opened_by(registry: &WsRegistry, caller: &WsCaller, id: u64) -> bool {
    caller.cell.is_empty() && registry.pull_owners.get(&id) == Some(&caller.owner)
}

/// Take an outbound socket's pull queue away from the isolate, for a response
/// that returns the socket. False when the caller does not own the socket or
/// the isolate already reads it. A connection that already ended still has its
/// frames and close queued, and the client gets them.
fn prepare_upstream_websocket_handoff(caller: &WsCaller, id: u64) -> bool {
    let shared = ws_registry();
    let mut registry = shared.lock().unwrap();
    // The queue outlives the socket's registration, so the record of who
    // opened it is the check; no record fails closed.
    if !opened_by(&registry, caller, id) {
        return false;
    }
    let Some(queue) = ws_pull().lock().unwrap().remove(&id) else {
        return false;
    };
    // The isolate's pump holds a second reference once the Worker accepted
    // the socket; then it keeps reading and the socket is not ours to move.
    match Arc::try_unwrap(queue) {
        Ok(queue) => {
            let handoff = UpstreamHandoff {
                pull: queue.into_inner(),
                outbound: registry.outputs.get(&id).cloned(),
                room: registry.rooms.get(&id).cloned(),
                backlog: registry.backlogs.get(&id).cloned(),
            };
            registry.upstream_handoffs.insert(id, handoff);
            true
        }
        Err(queue) => {
            ws_pull().lock().unwrap().insert(id, queue);
            false
        }
    }
}

pub(super) fn transfer_upstream_websocket_handoff(
    caller: &WsCaller,
    id: u64,
) -> Option<UpstreamWebSocket> {
    let shared = ws_registry();
    let mut registry = shared.lock().unwrap();
    if !opened_by(&registry, caller, id) {
        return None;
    }
    let handoff = registry.upstream_handoffs.remove(&id)?;
    registry.pull_owners.remove(&id);
    // The Worker no longer owns the socket: its own frames would mix with the
    // client's and skip the room, so every op on this id refuses it.
    registry.owners.remove(&id);
    drop(registry);
    // The response owns the socket from here, so the request's end must not
    // close it.
    current_context()
        .sockets
        .lock()
        .unwrap()
        .retain(|opened| *opened != id);
    Some(UpstreamWebSocket::new(id, handoff))
}

pub(super) fn transfer_worker_websocket_handoff(
    caller: &WsCaller,
    id: u64,
) -> Option<WorkerWebSocket> {
    let shared = ws_registry();
    let mut registry = shared.lock().unwrap();
    // The id comes back from application JavaScript, so a response can take
    // only a handoff its own request prepared.
    if !registry.may_use(caller, id) {
        return None;
    }
    let inbound = registry.worker_handoffs.remove(&id)?;
    drop(registry);
    // The response now owns cleanup. Transfer the frame channel and request
    // ownership together so request retirement cannot close a returned socket.
    let context = current_context();
    context
        .sockets
        .lock()
        .unwrap()
        .retain(|opened| *opened != id);
    context.handed_off_sockets.lock().unwrap().push(id);
    Some(WorkerWebSocket { id, inbound })
}

/// Close every isolate-polled socket a finished request opened.
///
/// The close frame is what actually ends the connection: the connector task
/// writes it to the wire and stops pumping, and only then does it drop the
/// `WsPull` sender that this socket's `__ws_next` is waiting on. Unregistering
/// first would strand the task instead — it detects a dead isolate by the
/// send failing, and nothing else tells it to go.
pub(super) fn ws_close_request_sockets(opened: Vec<u64>) {
    for id in opened {
        let registry = ws_registry();
        let (handoff, upstream) = {
            let mut registry = registry.lock().unwrap();
            let upstream = registry.upstream_handoffs.remove(&id);
            if upstream.is_some() {
                registry.pull_owners.remove(&id);
            }
            (registry.worker_handoffs.remove(&id), upstream)
        };
        drop(handoff);
        drop(upstream);
        // A socket whose remote already hung up has no output sender left,
        // and that is the ordinary case rather than an error. `ws_emit` logs
        // a dropped frame for an unknown id, so ask before sending.
        let open = ws_registry().lock().unwrap().outputs.contains_key(&id);
        if open {
            // The event's own end, run by its turn: the owner is the context.
            ws_emit(
                &current_context(),
                id,
                WsOut::Close(1001, "request ended".into()),
            );
        }
        ws_pull_unregister(id);
        ws_unregister(id);
    }
}

/// Account a Worker socket to the request that opened it.
fn ws_track_request_socket(id: u64) {
    current_context().sockets.lock().unwrap().push(id);
}

pub(super) fn ws_capture_begin() {
    current_context()
        .ws_capture
        .lock()
        .unwrap()
        .push(WsCapture::default());
}

pub(super) fn ws_capture_set_promise(context: &IoContext, promise: v8::Global<v8::Promise>) {
    context
        .ws_capture
        .lock()
        .unwrap()
        .last_mut()
        .expect("a WebSocket handler has an active capture")
        .promise = Some(promise);
}

pub(super) fn ws_capture_take() -> WsBatch {
    current_context()
        .ws_capture
        .lock()
        .unwrap()
        .pop()
        .unwrap_or_default()
        .frames
}

pub(super) fn ws_capture_discard(context: &IoContext) {
    if let Some(capture) = context.ws_capture.lock().unwrap().pop() {
        capture.frames.discard();
    }
}

/// Release what a running `webSocketMessage` handler has sent so far.
///
/// Called at the end of every turn, so a handler that suspends delivers the
/// frames it has already sent instead of holding them until it returns. An
/// AI chat agent streams its answer through this path: it sends a chunk, it
/// awaits the next one, and a client that receives the whole answer in one
/// burst at the end has lost the streaming the application was written for
/// (denoland/celld#229).
///
/// One ticket covers the turn rather than one for each frame, because a
/// broadcast sends the same chunk to every client in one turn and a ticket
/// for each of them would cost a core round trip for each of them.
///
/// The capture stays in place, so the frames of a later turn are held and
/// released the same way. A handler that never suspends captures its frames
/// in one turn and answers in it, so `ws_capture_take` finds them first and
/// this releases nothing: that handler still leaves through the cell's
/// barrier queue, exactly as before.
fn ws_capture_flush(tc: &mut v8::PinScope, context: &IoContext) {
    let frames = {
        let mut capture = context.ws_capture.lock().unwrap();
        let Some(pending) = capture.last() else {
            return;
        };
        let Some(promise) = pending.promise.as_ref() else {
            return;
        };
        match v8::Local::new(tc, promise).state() {
            v8::PromiseState::Pending => {}
            // The event's own settlement takes a fulfilled capture with its
            // dispatch. Flushing it here would split the established batch.
            v8::PromiseState::Fulfilled => return,
            // A foreign handler can reject wholly inside this turn's
            // checkpoint, before its own driver gets a turn in which to run
            // `settle`. Drop its frames now instead of publishing output
            // from a failed dispatch.
            v8::PromiseState::Rejected => {
                std::mem::take(&mut capture.last_mut().unwrap().frames).discard();
                return;
            }
        }
        let pending = capture.last_mut().unwrap();
        if pending.frames.is_empty() {
            return;
        }
        std::mem::take(&mut pending.frames)
    };
    // Every captured frame belongs to a hibernatable socket, because that is
    // what `ws_emit` captures, so one channel names the whole batch.
    let gate = egress_gate_request(context, celld_logic::Channel::WsHibernatable);
    // On the HOST runtime, for the reason `ws_emit` spawns there: this flush
    // must outlive the turn that produced the frames, and the ticket it waits
    // for resolves with no isolate involvement.
    asyncrt::op_handle().spawn(async move {
        let held = await_egress_gate(gate).await;
        frames.release(held);
    });
}

/// Flush every capture that received a frame during this isolate turn.
///
/// Weak references make this list bookkeeping rather than event ownership.
/// A context that retires before the turn ends therefore disappears instead
/// of being kept alive only to flush output that its dispatch cannot return.
pub(super) fn ws_capture_flush_touched(tc: &mut v8::PinScope, runtime_state: &ActorRuntimeState) {
    let touched = std::mem::take(&mut *runtime_state.ws_capture_touched.lock().unwrap());
    for context in touched.into_iter().filter_map(|context| context.upgrade()) {
        ws_capture_flush(tc, &context);
    }
}

/// Send or hold one frame. `context` is the event the sending JavaScript
/// belongs to: the continuation's own for a V8 entry point, so a reaction of
/// cell A that runs inside another event's checkpoint is captured by and
/// gated against A, not the checkpoint's owner.
fn ws_emit(context: &Arc<IoContext>, id: u64, out: WsOut) {
    let mut capture = context.ws_capture.lock().unwrap();
    if !capture.is_empty() && ws_channel(id) == celld_logic::Channel::WsHibernatable {
        capture.last_mut().unwrap().frames.capture(id, out);
        let runtime_state = context
            .continuation
            .as_ref()
            .and_then(|(_, runtime_state)| runtime_state.upgrade())
            .expect("a WebSocket capture belongs to a live tracked context");
        let mut touched = runtime_state.ws_capture_touched.lock().unwrap();
        if !touched.iter().any(|candidate| {
            candidate
                .upgrade()
                .is_some_and(|candidate| Arc::ptr_eq(&candidate, context))
        }) {
            touched.push(Arc::downgrade(context));
        }
        return;
    }
    drop(capture);
    // A socket the isolate opened itself, which the capture above deliberately
    // will not hold: releasing captured frames waits for the handler to
    // return, and this handler may be awaiting a reply to the very frame being
    // held. Waiting on the DURABILITY ticket instead has no such cycle -- it
    // is resolved by the replicator, which does not need this event loop -- so
    // the frame can be held without deadlocking the script that sent it.
    let gate = egress_gate_request(context, ws_channel(id));
    // Resolved here, on the thread the frame was sent from; the registry is
    // moved into the flush below. The flush runs on a runtime that has no
    // services of its own, so a lookup inside it would answer with whichever
    // instance that runtime reaches — the socket's frames and the socket's
    // registry could then come from two different instances.
    let flush = ws_flush_state();
    let registry = ws_registry();
    // Gated for a read-only frame as well, and deliberately: the frame reveals
    // what the cell holds, so it has to ask the core whether a barrier is open
    // rather than assume its own event opened one. A cell with nothing
    // outstanding answers at once and the queue flushes on the same tick.
    let Some(flushing) =
        flush.emit_or_defer(&registry, std::iter::once((id, out)), gate.is_gated())
    else {
        return;
    };
    // Detached onto the HOST runtime (`op_handle`) deliberately: this flush
    // exists precisely to outlive the dispatch that produced the frames — a
    // writing connect handler's ready frame, an alarm broadcast — and it
    // awaits a durability ticket that resolves with no isolate involvement.
    // Both region-owned homes silently kill it: `asyncrt::enqueue`'s future is
    // aborted when the dispatch region closes, and the isolate thread's local
    // request driver stops polling its operation future the moment the
    // dispatch returns. Either way the frames never left the process.
    asyncrt::op_handle().spawn(async move {
        let held = await_egress_gate(gate).await;
        flushing.release(&registry, held);
    });
}

pub(super) fn op_ws_send(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    if !ws_authorize(scope, id) {
        return;
    }
    let data = args.get(1).to_rust_string_lossy(scope);
    ws_emit(&event_context(scope), id, WsOut::Text(data));
}
pub(super) fn op_ws_send_binary(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    if !ws_authorize(scope, id) {
        return;
    }
    let data = view_bytes(args.get(1)).unwrap_or_default();
    ws_emit(&event_context(scope), id, WsOut::Binary(data));
}
pub(super) fn op_ws_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    if !ws_authorize(scope, id) {
        return;
    }
    let code = args.get(1).uint32_value(scope).unwrap_or(1000) as u16;
    let reason = args.get(2).to_rust_string_lossy(scope);
    ws_emit(&event_context(scope), id, WsOut::Close(code, reason));
}
pub(super) fn op_ws_alloc(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = ws_next_id();
    event_context(scope)
        .allocated_sockets
        .lock()
        .unwrap()
        .insert(id);
    rv.set(v8::Number::new(scope, id as f64).into());
}

pub(super) fn op_ws_prepare_upstream_handoff(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    let taken = prepare_upstream_websocket_handoff(&ws_caller(scope), id);
    rv.set(v8::Boolean::new(scope, taken).into());
}

pub(super) fn op_ws_prepare_worker_handoff(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    // A fresh id belongs to no one, and this call makes it the caller's. An id
    // that is already registered keeps its owner.
    if !ws_claim(scope, id) {
        return;
    }
    prepare_worker_websocket_handoff(id, ws_caller(scope).owner);
}
/// The facet record of an outbound socket that `cell` opens, when the running
/// event belongs to a Durable Object facet.
///
/// A facet is not a cell. A socket that names the facet's scope as its cell
/// starts an activation of a class that no Worker exports, so the upgrade
/// fails with `RuntimeFailed`. The socket must route, register, and gate
/// through the facet's root instead. The record comes from the frame that
/// the host installed when the event started, not from `cell`, because the
/// scope crosses application JavaScript.
fn dialing_facet(scope: &mut v8::PinScope, cell: &str) -> Result<Option<FacetSocket>, String> {
    if cell.is_empty() {
        return Ok(None);
    }
    let Some(EgressFrame {
        storage,
        root: Some(root),
        ..
    }) = current_cell_event(&event_context(scope))
    else {
        return Ok(None);
    };
    if storage != cell {
        return Err(format!(
            "websocket: the socket names {cell}, but the running Durable Object facet is {storage}"
        ));
    }
    let opening = storage::facet_opening(&storage).ok_or(
        "websocket: the Durable Object facet that opened this socket is no longer running",
    )?;
    Ok(Some(FacetSocket {
        root: root.cell,
        stream: root.stream,
        epoch: root.epoch,
        opening,
    }))
}

/// `fetch(url, { headers: { Upgrade: "websocket" } })`. Returns a JSON
/// envelope: either an upgraded socket, or the ordinary response a server sent
/// instead, which the caller returns unchanged.
pub(super) fn op_ws_upgrade(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Allow => {}
        EgressPolicy::Deny => {
            return loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
        }
        EgressPolicy::Broker(_) => {
            return loader_throw(
                scope,
                "A globalOutbound Fetcher cannot broker WebSockets in celld.",
            );
        }
    }
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    let cell = args.get(1).to_rust_string_lossy(scope);
    if !ws_own_cell(scope, &cell) || !ws_claim(scope, id) {
        return;
    }
    let owner = ws_caller(scope).owner;
    let facet = match dialing_facet(scope, &cell) {
        Ok(facet) => facet,
        Err(error) => return loader_throw(scope, &error),
    };
    let url = args.get(2).to_rust_string_lossy(scope);
    // The subprotocol list is read back out of these headers, so a silent
    // default opened the socket with no headers and no subprotocol at all.
    let headers: Vec<(String, String)> =
        match serde_json::from_str(&args.get(3).to_rust_string_lossy(scope)) {
            Ok(headers) => headers,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!("websocket: the upgrade headers are not a name/value list: {error}"),
                )
            }
        };
    let protocols: Vec<String> = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("sec-websocket-protocol"))
        .map(|(_, value)| value.split(',').map(|p| p.trim().to_string()).collect())
        .unwrap_or_default();
    let pull = cell.is_empty().then(|| {
        let (pull_tx, pull_rx) = ws_pull_channel();
        ws_pull_register(id, pull_rx);
        ws_track_request_socket(id);
        ws_set_owner(id, owner);
        pull_tx
    });
    let (tx, rx) = tokio::sync::oneshot::channel();
    let sent = outbound_ws_tx().is_some_and(|sender| {
        sender
            .send(OutboundWsReq {
                scope: cell,
                id,
                url,
                protocols,
                pull,
                headers,
                want_response: true,
                target: None,
                worker: None,
                facet,
                reply: tx,
            })
            .is_ok()
    });
    let async_id = asyncrt::enqueue(async move {
        if !sent {
            return Err("no outbound WebSocket channel".into());
        }
        let open = match rx.await {
            Ok(Ok(open)) => open,
            Ok(Err(error)) => return Err(format!("WebSocket upgrade failed: {error}")),
            Err(error) => return Err(format!("WebSocket connector dropped: {error}")),
        };
        Ok(match open.declined {
            Some(declined) => serde_json::json!({
                "upgraded": false,
                "status": declined.status,
                "headers": declined.headers,
                "body": declined.body,
                "bodyError": declined.body_error,
            })
            .to_string(),
            None => serde_json::json!({
                "upgraded": true,
                "protocol": open.protocol.unwrap_or_default(),
            })
            .to_string(),
        })
    });
    rv.set(promise_for(scope, async_id));
}

/// Await the next inbound event on an isolate-polled socket. Resolves with a
/// tagged buffer; a closed queue resolves as a 1006 close so the JS pump always
/// terminates rather than hanging on a dropped sender.
pub(super) fn op_ws_next(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    // A socket the caller does not own reads as one that is not registered.
    let queue = ws_registry()
        .lock()
        .unwrap()
        .may_use(&ws_caller(scope), id)
        .then(|| ws_pull().lock().unwrap().get(&id).cloned())
        .flatten();
    let async_id = asyncrt::enqueue_io_context(async move {
        let Some(queue) = queue else {
            return Ok(WsPull::Close(1006, "socket is not registered".into(), false).encode());
        };
        let frame = queue
            .lock()
            .await
            .recv()
            .await
            .unwrap_or_else(|| WsPull::Close(1006, String::new(), false));
        // The host leaves a queue holding its close in place, so a read that
        // starts later still gets that close; the read that consumes it
        // removes the entry.
        if matches!(frame, WsPull::Close(..)) {
            ws_pull_unregister(id);
        }
        Ok(frame.encode())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_ws_connect(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Allow => {}
        EgressPolicy::Deny => {
            return loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
        }
        EgressPolicy::Broker(_) => {
            return loader_throw(
                scope,
                "A globalOutbound Fetcher cannot broker WebSockets in celld.",
            );
        }
    }
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    let cell = args.get(1).to_rust_string_lossy(scope);
    if !ws_own_cell(scope, &cell) || !ws_claim(scope, id) {
        return;
    }
    let owner = ws_caller(scope).owner;
    let facet = match dialing_facet(scope, &cell) {
        Ok(facet) => facet,
        Err(error) => return loader_throw(scope, &error),
    };
    let url = args.get(2).to_rust_string_lossy(scope);
    let protocols: Vec<String> =
        match serde_json::from_str(&args.get(3).to_rust_string_lossy(scope)) {
            Ok(protocols) => protocols,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!("websocket: the subprotocol list is not a JSON array: {error}"),
                )
            }
        };
    // No cell means a Worker socket: the isolate polls it, so register the
    // queue here on the JS thread and track it against the running request.
    let pull = cell.is_empty().then(|| {
        let (pull_tx, pull_rx) = ws_pull_channel();
        ws_pull_register(id, pull_rx);
        ws_track_request_socket(id);
        ws_set_owner(id, owner);
        pull_tx
    });
    let (tx, rx) = tokio::sync::oneshot::channel();
    let sent = outbound_ws_tx().is_some_and(|sender| {
        sender
            .send(OutboundWsReq {
                scope: cell,
                id,
                url,
                protocols,
                pull,
                headers: Vec::new(),
                want_response: false,
                target: None,
                worker: None,
                facet,
                reply: tx,
            })
            .is_ok()
    });
    let async_id = asyncrt::enqueue(async move {
        if !sent {
            return Err("no outbound WebSocket channel".into());
        }
        match rx.await {
            Ok(Ok(open)) => Ok(open.protocol.unwrap_or_default()),
            Ok(Err(error)) => Err(format!("WebSocket connection failed: {error}")),
            Err(error) => Err(format!("WebSocket connector dropped: {error}")),
        }
    });
    rv.set(promise_for(scope, async_id));
}

/// Join this isolate's client socket to a Durable Object socket that a
/// subrequest already upgraded. The cell end lives in another isolate, so
/// the host carries each direction: it is the same route an external client
/// takes, with a pull queue in place of a TCP connection.
///
/// Called from `accept()`, never from the upgrade itself. A Worker that
/// passes the response straight back out never accepts the socket, and the
/// host binds that 101 to the real client instead — binding here as well
/// would give one cell socket two readers.
pub(super) fn op_ws_bind_target(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    let Ok(target) = serde_json::from_str::<WsTarget>(&args.get(1).to_rust_string_lossy(scope))
    else {
        return loader_throw(scope, "WebSocket target is not valid");
    };
    // The caller's scope, which is empty for a Worker — the socket is
    // accounted against the isolate holding it, exactly as `op_ws_connect`
    // accounts an outbound one.
    let cell = args.get(2).to_rust_string_lossy(scope);
    // The target is a cell's socket, which this request may bind only if the
    // host handed it this request as a response. The JSON crosses application
    // JavaScript, so it proves nothing by itself.
    let owner = ws_caller(scope).owner;
    if !ws_own_cell(scope, &cell) || !ws_claim(scope, id) {
        return;
    }
    // A stateless Worker's socket is taken here, under the grant check, so
    // the bind owns it from this call on. A cell's socket is only checked.
    let worker = ws_take_parked_worker(&target, owner);
    if worker.is_none() && !ws_target_granted(&target, owner) {
        return loader_throw(scope, "WebSocket target was not handed to this request");
    }
    // The caller end's frames reach this isolate through its pull queue, so
    // they never route by `cell`. The record still matters: a facet that
    // stops closes its sockets by it, and this end would otherwise keep the
    // other Durable Object's socket open after the facet is gone.
    let facet = match dialing_facet(scope, &cell) {
        Ok(facet) => facet,
        Err(error) => return loader_throw(scope, &error),
    };
    let (pull_tx, pull_rx) = ws_pull_channel();
    ws_pull_register(id, pull_rx);
    if cell.is_empty() {
        ws_track_request_socket(id);
        ws_set_owner(id, owner);
    }
    // Registered here, on the JS thread, so a frame sent between this op and
    // the pipe task buffers as a pending frame instead of being dropped for
    // a socket the registry has never heard of. `accept()` opens the socket
    // synchronously, so that window is reachable by an ordinary `send()`.
    ws_register_outbound(id, &cell, facet);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let sent = outbound_ws_tx().is_some_and(|sender| {
        sender
            .send(OutboundWsReq {
                scope: target.scope.clone(),
                id,
                url: String::new(),
                protocols: Vec::new(),
                pull: Some(pull_tx),
                headers: Vec::new(),
                want_response: false,
                target: worker.is_none().then_some(target),
                worker,
                // `scope` names the target, which keeps its own route.
                facet: None,
                reply: tx,
            })
            .is_ok()
    });
    // Nothing observes the outcome: the socket is already open, so there is
    // no handshake for JS to await. The task keeps the reply receiver alive
    // until the connector answers. A bind failure drops the pull sender, so
    // `op_ws_next` reports the caller socket as abnormally closed.
    asyncrt::enqueue(async move {
        if !sent {
            return Err::<String, String>("no outbound WebSocket channel".into());
        }
        match rx.await {
            Ok(Ok(_)) => Ok(String::new()),
            Ok(Err(error)) => Err(format!("WebSocket bind failed: {error}")),
            Err(error) => Err(format!("WebSocket connector dropped: {error}")),
        }
    });
}
pub(super) fn op_ws_accept(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    let cell = args.get(1).to_rust_string_lossy(scope);
    if !ws_own_cell(scope, &cell) {
        return;
    }
    // A socket another cell or request holds is not this cell's to accept.
    if !ws_claim(scope, id) {
        return;
    }
    // Tags are how `state.getWebSockets(tag)` finds this socket again after a
    // hibernation, so a silent default accepted the socket untagged and the
    // Worker could not address it by tag; only a bare `getWebSockets()` still
    // returned it.
    let tags: Vec<String> = match serde_json::from_str(&args.get(2).to_rust_string_lossy(scope)) {
        Ok(tags) => tags,
        Err(error) => {
            return loader_throw(
                scope,
                &format!("websocket: the tag list is not a JSON array: {error}"),
            )
        }
    };
    let replaced_regular_scope = {
        let registry = ws_registry();
        let mut registry = registry.lock().unwrap();
        let sockets = &mut registry.metadata;
        let replaced_regular_scope = sockets
            .get(&id)
            .filter(|meta| !meta.hibernatable)
            .map(|meta| meta.scope.clone());
        sockets
            .entry(id)
            .and_modify(|meta| {
                meta.scope = cell.clone();
                meta.hibernatable = true;
                meta.tags = tags.clone();
            })
            .or_insert(WsMeta {
                scope: cell.clone(),
                hibernatable: true,
                tags,
                attachment: None,
                pending: Vec::new(),
                auto_response_at: None,
                facet: None,
            });
        replaced_regular_scope
    };
    if let Some(scope) = replaced_regular_scope {
        decrement_regular_ws(&scope);
    }
    tracing::info!(ws_id = id, scope = %cell, "accepted hibernatable WebSocket");
}
pub(super) fn op_ws_accept_regular(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    let cell = args.get(1).to_rust_string_lossy(scope);
    if !ws_own_cell(scope, &cell) || !ws_claim(scope, id) {
        return;
    }
    let inserted = {
        let registry = ws_registry();
        let mut registry = registry.lock().unwrap();
        let sockets = &mut registry.metadata;
        if let std::collections::hash_map::Entry::Vacant(entry) = sockets.entry(id) {
            entry.insert(WsMeta {
                scope: cell.clone(),
                hibernatable: false,
                tags: Vec::new(),
                attachment: None,
                pending: Vec::new(),
                auto_response_at: None,
                facet: None,
            });
            true
        } else {
            false
        }
    };
    if inserted {
        increment_regular_ws(&cell);
    }
    tracing::info!(ws_id = id, scope = %cell, "accepted regular WebSocket");
}
pub(super) fn op_ws_list(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    if !ws_own_cell(scope, &cell) {
        return;
    }
    let tag = args.get(1);
    let tag = if tag.is_undefined() || tag.is_null() {
        None
    } else {
        Some(tag.to_rust_string_lossy(scope))
    };
    let rows = ws_registry()
        .lock()
        .unwrap()
        .metadata
        .iter()
        .filter(|(_, meta)| {
            meta.hibernatable
                && meta.scope == cell
                && tag.as_ref().is_none_or(|tag| meta.tags.contains(tag))
        })
        .map(|(id, meta)| {
            serde_json::json!({
                "id": id,
                "tags": meta.tags,
                "attachment": meta.attachment,
            })
        })
        .collect::<Vec<_>>();
    let json = serde_json::to_string(&rows).unwrap();
    return_string(scope, &mut rv, &json);
}
pub(super) fn op_ws_attachment_set(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    if !ws_authorize(scope, id) {
        return;
    }
    let Some(attachment) = view_bytes(args.get(1)) else {
        let message = v8::String::new(scope, "__ws_attachment_set expects bytes").unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    if let Some(meta) = ws_registry().lock().unwrap().metadata.get_mut(&id) {
        meta.attachment = Some(attachment.to_vec());
    }
}

pub(super) fn op_ws_auto_response_set(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    if !ws_own_cell(scope, &cell) {
        return;
    }
    let request = args.get(1);
    if request.is_null() || request.is_undefined() {
        ws_auto_responses().lock().unwrap().remove(&cell);
        return;
    }
    let request = request.to_rust_string_lossy(scope);
    let response = args.get(2).to_rust_string_lossy(scope);
    ws_auto_responses()
        .lock()
        .unwrap()
        .insert(cell, (request, response));
}
pub(super) fn op_ws_auto_response_get(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    if !ws_own_cell(scope, &cell) {
        return;
    }
    let pair = ws_auto_responses().lock().unwrap().get(&cell).cloned();
    let json = match pair {
        Some((request, response)) => serde_json::to_string(&[request, response]).unwrap(),
        None => "null".to_string(),
    };
    return_string(scope, &mut rv, &json);
}
pub(super) fn op_ws_auto_response_ts(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args
        .get(0)
        .to_integer(scope)
        .map(|n| n.value() as u64)
        .unwrap_or(0);
    if !ws_authorize(scope, id) {
        return;
    }
    let stamped = ws_registry()
        .lock()
        .unwrap()
        .metadata
        .get(&id)
        .and_then(|meta| meta.auto_response_at);
    match stamped {
        Some(ms) => rv.set(v8::Number::new(scope, ms).into()),
        None => rv.set(v8::null(scope).into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A queue that outlives its socket's registration is still its opening
    /// request's alone: another request cannot take it over by id.
    #[test]
    fn another_request_cannot_take_the_handoff_of_a_closed_socket() {
        let id = 9_200_001;
        let (_inbound, receiver) = ws_pull_channel();
        ws_pull_register(id, receiver);
        ws_set_owner(id, 41);
        ws_register_outbound(id, "", None);
        // The connection ended: nothing but the queue is left.
        ws_unregister(id);
        let other = WsCaller {
            cell: String::new(),
            owner: 42,
        };
        let opener = WsCaller {
            cell: String::new(),
            owner: 41,
        };
        assert!(!prepare_upstream_websocket_handoff(&other, id));
        assert!(ws_pull_registered(id), "the refused request took the queue");
        assert!(transfer_upstream_websocket_handoff(&other, id).is_none());
        assert!(prepare_upstream_websocket_handoff(&opener, id));
        assert!(transfer_upstream_websocket_handoff(&other, id).is_none());
        ws_pull_unregister(id);
        ws_registry().lock().unwrap().upstream_handoffs.remove(&id);
    }

    /// A connection that ends between preparing a handoff and taking it over
    /// keeps the handoff's owner, so the opening request can still claim it.
    #[test]
    fn a_prepared_handoff_keeps_its_owner_when_the_connection_ends() {
        let id = 9_200_002;
        let (_inbound, receiver) = ws_pull_channel();
        ws_pull_register(id, receiver);
        ws_set_owner(id, 51);
        ws_register_outbound(id, "", None);
        let opener = WsCaller {
            cell: String::new(),
            owner: 51,
        };
        assert!(prepare_upstream_websocket_handoff(&opener, id));
        ws_unregister(id);
        assert!(opened_by(&ws_registry().lock().unwrap(), &opener, id));
        let shared = ws_registry();
        let mut registry = shared.lock().unwrap();
        registry.upstream_handoffs.remove(&id);
        registry.pull_owners.remove(&id);
    }
}
