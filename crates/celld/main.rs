// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

// The binary contains connection, startup, shutdown, and V8 shell code. The
// library Actor owns the execution domain and its routed adapters.
#![allow(clippy::disallowed_methods)]

//! Runnable celld vertical slice.
//!
//! One actor serializes every event through `celld-logic`; the actor polls its
//! mailbox, timers, lease futures, and task completions together. Other effect
//! work runs on the host runtime so synchronous work cannot starve the core's
//! monotonic lease timers.

use anyhow::Context as _;
use celld::actor::*;
use celld::bucket::Bucket;
use celld::cell_dispatch::{
    dispatch_call_attempt, dispatch_gate, local_dispatch_request_id, local_request_error,
    local_response_stream, requests_websocket_upgrade, split_do_call, CallAttempt, CallPayload,
    OutputGateRequestError, RoutedRequestError, WEBSOCKET_WITHOUT_UPGRADE,
};
use celld::fleet;
use celld::generation::{
    DeploymentGraph, Generation, GenerationOptions, ReloadOutcome, ReloadRequest, FIRST_GENERATION,
};
use celld::js::{
    ArmGate, AssetCallReq, DoCallReq, HttpResponse, HttpResponseWebSocket, QueueBinding,
    QueueDispatchReq, RpcCallReq, SvcCallReq, SvcRpcReq, WorkerConfigOptions, WorkflowBinding,
};
use celld::ownership_store::{now_ms, BucketOwnership};
use celld::peer_auth::{self, PeerAuth};
use celld::protocol::DeployPointer;
use celld::runtime::{Replication, RuntimeFetch, RuntimeManager, RuntimeOptions, ServiceFetch};
use celld_logic::{RequestError, Route, WebSocketKind};
use futures_util::stream::{FuturesUnordered, StreamExt};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Empty, Full, Limited, StreamBody};
use hyper::body::{Body as _, Bytes, Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch};

// glibc's malloc serializes its arenas behind futexes, and under load the
// sixteen worker threads spent up to half a millisecond blocked per
// acquisition. On a 16-core host jemalloc measured 20% more hello-world
// throughput than glibc (mimalloc 11%), and returned the ~7% of the machine
// that arena-lock sleeps reported as idle.
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Let an admitted HTTP request finish, then close the transport even when a
/// response stream or a client keep-alive does not settle. The semantic drain
/// continues after this bound, so durability and resident activity still use
/// the complete shutdown grace.
const CONNECTION_DRAIN_GRACE: std::time::Duration = std::time::Duration::from_secs(2);

/// Retry a failed shutdown accept quickly enough to keep peer and health
/// traffic available, then reduce repeated error work while the listener is
/// unavailable. The complete shutdown deadline still bounds every retry.
const SHUTDOWN_ACCEPT_RETRY_INITIAL: std::time::Duration = std::time::Duration::from_millis(10);
const SHUTDOWN_ACCEPT_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(1);

/// The lossy stdout writer's flush handle. Every exit path uses
/// `std::process::exit`, which skips destructors — but the last lines before
/// an exit are the fence forensics, exactly the lines that must survive.
static LOG_GUARD: std::sync::Mutex<Option<tracing_appender::non_blocking::WorkerGuard>> =
    std::sync::Mutex::new(None);

static CONNECTION_ERRORS_TOTAL: AtomicU64 = AtomicU64::new(0);
static CONNECTION_ERRORS_REPORTED: AtomicU64 = AtomicU64::new(0);
static CONNECTION_ERROR_LAST_LOG_MS: AtomicU64 = AtomicU64::new(0);
static CONNECTION_ERRORS_INCOMPLETE: AtomicU64 = AtomicU64::new(0);
static CONNECTION_ERRORS_TIMEOUT: AtomicU64 = AtomicU64::new(0);
static CONNECTION_ERRORS_OTHER: AtomicU64 = AtomicU64::new(0);

fn record_connection_error(
    error: &hyper::Error,
    surface: HttpSurface,
    peer: Option<std::net::SocketAddr>,
) {
    static STARTED: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let total = CONNECTION_ERRORS_TOTAL.fetch_add(1, Ordering::Relaxed) + 1;
    let (cause, cause_total) = if error.is_incomplete_message() {
        (
            "incomplete_message",
            CONNECTION_ERRORS_INCOMPLETE.fetch_add(1, Ordering::Relaxed) + 1,
        )
    } else if error.is_timeout() {
        (
            "timeout",
            CONNECTION_ERRORS_TIMEOUT.fetch_add(1, Ordering::Relaxed) + 1,
        )
    } else {
        (
            "other",
            CONNECTION_ERRORS_OTHER.fetch_add(1, Ordering::Relaxed) + 1,
        )
    };
    let elapsed_ms = STARTED.get_or_init(Instant::now).elapsed().as_millis() as u64;
    let last = CONNECTION_ERROR_LAST_LOG_MS.load(Ordering::Relaxed);
    let observed = elapsed_ms.max(1);
    if (last != 0 && elapsed_ms.saturating_sub(last) < 1_000)
        || CONNECTION_ERROR_LAST_LOG_MS
            .compare_exchange(last, observed, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
    {
        return;
    }
    let reported = CONNECTION_ERRORS_REPORTED.swap(total, Ordering::Relaxed);
    tracing::warn!(
        event = "http_connection_failures",
        total,
        since_last = total.saturating_sub(reported),
        cause,
        cause_total,
        surface = surface.name(),
        ?peer,
        %error,
        "HTTP connections failed"
    );
}

fn exit_flushed(code: i32) -> ! {
    drop(LOG_GUARD.lock().unwrap().take());
    std::process::exit(code);
}

/// Await shutdown work only while the orchestrator-compatible process budget
/// remains. A zero budget does not poll the future, so best-effort store and
/// diagnostic work cannot begin after the absolute deadline.
async fn before_process_deadline<F>(deadline: tokio::time::Instant, future: F) -> Option<F::Output>
where
    F: std::future::Future,
{
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return None;
    }
    tokio::time::timeout(remaining, future).await.ok()
}

/// Finish process-wide WebSocket frame work before connection tasks can
/// unregister the sockets that receive those frames.
async fn flush_shutdown_connections<Frames, Connections>(
    process_deadline: tokio::time::Instant,
    flush_frames: Frames,
    flush_connections: Connections,
) where
    Frames: std::future::Future<Output = ()>,
    Connections: std::future::Future<Output = ()>,
{
    // The frames a flush still holds are behind a durability gate, and a
    // socket whose peer is gone can never deliver them: a `celld dev` stop
    // on OrbStack sat here for its whole process deadline once the
    // container behind an outbound socket had been destroyed. The grace is
    // for frames that can still land; the durability of the writes behind
    // them is the quiesce that follows, not this wait.
    match before_process_deadline(
        process_deadline,
        tokio::time::timeout(CONNECTION_DRAIN_GRACE, flush_frames),
    )
    .await
    {
        None => return,
        Some(Err(_)) => tracing::warn!(
            event = "shutdown_frame_flush_cut",
            grace_ms = CONNECTION_DRAIN_GRACE.as_millis() as u64,
            "WebSocket frames still held at the flush grace were dropped"
        ),
        Some(Ok(())) => {}
    }
    let _ = before_process_deadline(
        process_deadline,
        tokio::time::timeout(CONNECTION_DRAIN_GRACE, flush_connections),
    )
    .await;
}

// Keep the runtime owner and the follower fallback in one consumed selection.
// The process must finalize this value before it starts application services,
// so a caller cannot forget the follower-only owner on a non-runtime path.
struct DurabilityOwnerSelection {
    runtime_owner: Option<celld::node_log::DurabilityOwner>,
    follower: Option<Arc<celld::node_log::FollowerStore>>,
}

impl DurabilityOwnerSelection {
    fn new(follower: Option<Arc<celld::node_log::FollowerStore>>) -> Self {
        Self {
            runtime_owner: None,
            follower,
        }
    }

    fn install_runtime(&mut self, owner: celld::node_log::DurabilityOwner) {
        assert!(
            self.runtime_owner.is_none(),
            "the runtime durability owner was already installed"
        );
        self.runtime_owner = Some(owner);
    }

    fn select(self) -> Option<celld::node_log::DurabilityOwner> {
        self.runtime_owner.or_else(|| {
            self.follower
                .map(celld::node_log::DurabilityOwner::new_follower)
        })
    }
}

// Keep the phase-one durability result inside the complete preparation
// decision. A timeout runs fallback, so it must override a successful drain.
fn clean_reload_is_eligible(
    durability_quiesced: bool,
    drained: bool,
    shutdown_mode: ShutdownMode,
) -> bool {
    durability_quiesced && drained && shutdown_mode == ShutdownMode::Preserve
}

type HttpReply = Response<UnsyncBoxBody<Bytes, std::io::Error>>;

const STALE_ROUTE_HEADER: &str = "x-cells-route-error";
const STALE_ROUTE_VALUE: &str = "stale-owner";
/// Marks a forwarded fetch whose handler failed on the owner, so the caller's
/// `stub.fetch()` rejects as it does for a local owner. Without the marker a
/// remote handler failure looks like an application 500 response.
const HANDLER_FAILURE_HEADER: &str = "x-cells-handler-failure";
const HANDLER_FAILURE_PREFIX: &str = "cell Worker failed: ";

/// A handler failure that the owner reported for a forwarded fetch. The owner
/// ran the handler, so a retry would run it a second time.
#[derive(Debug)]
struct RemoteHandlerFailure(String);

impl std::fmt::Display for RemoteHandlerFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for RemoteHandlerFailure {}
const DURABLE_OBJECT_ROUTING_ERROR_MARKER: &str = "__CELLD_DO_ROUTING_ERROR__:";

fn owner_unreachable(scope: &str, owner: &str, source: anyhow::Error) -> anyhow::Error {
    // Record how the attempt failed, not just that it did. `connect` is the
    // one that decides whether a retry is safe -- a request that never left
    // this node may be re-sent, a truncated read may not, because the owner
    // already ran it. Without these an operator cannot tell an unreachable
    // peer from one that answered badly, and neither can a bug report.
    let transport = source.downcast_ref::<reqwest::Error>();
    // The full chain, because the root cause is the actionable part: a
    // "connect error" one level down still hides refused vs. out-of-fds.
    let cause = format!("{source:#}");
    tracing::warn!(
        %scope,
        %owner,
        error = %source,
        %cause,
        connect = transport.is_some_and(reqwest::Error::is_connect),
        timeout = transport.is_some_and(reqwest::Error::is_timeout),
        request = transport.is_some_and(reqwest::Error::is_request),
        body = transport.is_some_and(reqwest::Error::is_body),
        decode = transport.is_some_and(reqwest::Error::is_decode),
        "peer owner unreachable"
    );
    let detail = serde_json::json!({
        "scope": scope,
        "owner": owner,
    });
    source.context(format!("{DURABLE_OBJECT_ROUTING_ERROR_MARKER}{detail}"))
}

fn response(status: StatusCode, body: impl Into<Bytes>) -> HttpReply {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(
            Full::new(body.into())
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .expect("static HTTP response")
}

fn asset_response(response: axum::response::Response) -> HttpReply {
    response.map(|body| body.map_err(std::io::Error::other).boxed_unsync())
}

fn peer_response(mut response: HttpReply) -> HttpReply {
    response.headers_mut().insert(
        hyper::header::HeaderName::from_static(peer_auth::RESPONSE_VERSION_HEADER),
        hyper::header::HeaderValue::from_static(peer_auth::PROTOCOL_VERSION_TEXT),
    );
    response
}

/// Whether `name` is one the nodes use to talk to each other: the whole
/// `x-cells-` namespace (the stale-route and handler-failure signals among
/// it), and the overload and retryable-cancel signals. The calling node obeys
/// them on the owner's reply, so a Worker's own response, or an upstream's it
/// relays, must never set one. They are reserved in both directions: the
/// tunnel strips them from a request before the handler sees it.
fn is_reserved_peer_control_header(name: &str) -> bool {
    name.get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("x-cells-"))
        || name.eq_ignore_ascii_case("x-celld-overload")
        || name.eq_ignore_ascii_case(RETRYABLE_CANCEL_HEADER)
}

/// Decides whether a Worker-set response header reaches the caller. The
/// headers of the connection (`connection`, `transfer-encoding`, `keep-alive`,
/// `te`, `trailer`, `upgrade`) describe the Worker-side hop,
/// and the host frames every body it sends, so a Worker `content-length` is
/// stale framing it must not repeat — except on a HEAD response, where the
/// body the host measures is empty and the Worker's value is the only
/// representation length the client can get. RFC 9110 forbids the header on a
/// 1xx or 204 status, so those never carry one even on a HEAD path. Reserved
/// peer-control names never forward: see [`is_reserved_peer_control_header`].
fn forwards_worker_header(
    name: &str,
    preserve_representation_length: bool,
    status: StatusCode,
) -> bool {
    !is_reserved_peer_control_header(name)
        && !(celld::js::is_connection_header(name) && !name.eq_ignore_ascii_case("content-length"))
        && (!name.eq_ignore_ascii_case("content-length")
            || (preserve_representation_length
                && !status.is_informational()
                && status != StatusCode::NO_CONTENT))
}

fn runtime_response(
    worker_response: celld::js::HttpResponse,
    preserve_representation_length: bool,
) -> HttpReply {
    let Ok(status) = StatusCode::from_u16(worker_response.status) else {
        return response(StatusCode::INTERNAL_SERVER_ERROR, "invalid Worker status");
    };
    let mut builder = Response::builder().status(status);
    for (name, value) in worker_response.headers {
        if !forwards_worker_header(&name, preserve_representation_length, status) {
            continue;
        }
        builder = builder.header(name, value);
    }
    // A HEAD answer has no body, whatever the Worker put in the response: the
    // length it states is the one of the representation.
    let body = match worker_response.stream {
        _ if preserve_representation_length => {
            Empty::new().map_err(|never| match never {}).boxed_unsync()
        }
        Some(stream) => {
            let chunks = stream.map(|chunk| {
                chunk
                    .map(|bytes| Frame::data(Bytes::from(bytes)))
                    .map_err(std::io::Error::other)
            });
            StreamBody::new(chunks).boxed_unsync()
        }
        None => Full::new(Bytes::from(worker_response.body))
            .map_err(|never| match never {})
            .boxed_unsync(),
    };
    builder
        .body(body)
        .unwrap_or_else(|_| response(StatusCode::INTERNAL_SERVER_ERROR, "invalid Worker headers"))
}

#[derive(Debug)]
struct StalePeerRoute {
    scope: String,
}

impl std::fmt::Display for StalePeerRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "peer no longer owns {}", self.scope)
    }
}

impl std::error::Error for StalePeerRoute {}

/// Preserve the owner's durability verdict and handler failure in a peer reply.
fn peer_gate_failure(verdict: RequestError, handler: Option<&anyhow::Error>) -> HttpReply {
    let detail = match handler {
        Some(handler) => format!("; the handler failed: {handler:#}"),
        None => String::new(),
    };
    peer_response(response(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("durability unproven: {verdict:?}{detail}"),
    ))
}

fn classify_remote_attempt(error: &anyhow::Error) -> celld_logic::routing::Attempt {
    if error.downcast_ref::<StalePeerRoute>().is_some()
        || error
            .downcast_ref::<peer_tunnel::StaleTunnelRoute>()
            .is_some()
    {
        celld_logic::routing::Attempt::NotOwner
    } else if error
        .downcast_ref::<reqwest::Error>()
        .is_some_and(reqwest::Error::is_connect)
    {
        celld_logic::routing::Attempt::NeverConnected
    } else {
        celld_logic::routing::Attempt::Ambiguous
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RemoteRetryAction {
    Stop,
    Redispatch,
    WaitForOwner,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RemoteRetryOutcome {
    Ready,
    Stop,
    Cancelled,
}

/// Keep the one-retry transport policy, but do not spend that retry on an
/// ownership generation which a reachable peer already rejected.
///
/// A replacement can bind the prior address while the prior session's lease
/// is still live. The new process then gives a definitive `NotOwner` answer
/// for the old `(node, epoch)`. An immediate redispatch resolves that same
/// generation and fails a safe application retry before ownership can move.
struct RemoteRouteRetry {
    dispatcher: celld_logic::routing::Dispatcher,
    generation: Option<(String, u64)>,
    blocked: bool,
    deadline_ms: u64,
    next_wait_ms: u64,
}

impl RemoteRouteRetry {
    const INITIAL_WAIT_MS: u64 = 10;
    const MAX_WAIT_MS: u64 = 250;

    fn new(operation_deadline_ms: u64) -> Self {
        Self {
            dispatcher: celld_logic::routing::Dispatcher::default(),
            generation: None,
            blocked: false,
            deadline_ms: celld::asyncrt::mono_ms().saturating_add(operation_deadline_ms),
            next_wait_ms: Self::INITIAL_WAIT_MS,
        }
    }

    /// Return true when this route is known not to be usable yet.
    fn observe(&mut self, node: &str, epoch: u64) -> bool {
        let changed = self
            .generation
            .as_ref()
            .is_none_or(|(current_node, current_epoch)| {
                current_node != node || *current_epoch != epoch
            });
        if changed {
            self.generation = Some((node.to_string(), epoch));
            self.blocked = false;
            self.dispatcher = celld_logic::routing::Dispatcher::default();
            self.next_wait_ms = Self::INITIAL_WAIT_MS;
        }
        self.blocked
    }

    fn failed(&mut self, attempt: celld_logic::routing::Attempt) -> RemoteRetryAction {
        match attempt {
            celld_logic::routing::Attempt::Ambiguous => RemoteRetryAction::Stop,
            celld_logic::routing::Attempt::NotOwner => {
                if !self.dispatcher.redispatch(attempt) {
                    return RemoteRetryAction::Stop;
                }
                self.blocked = true;
                RemoteRetryAction::WaitForOwner
            }
            celld_logic::routing::Attempt::NeverConnected
                if self.dispatcher.redispatch(attempt) =>
            {
                RemoteRetryAction::Redispatch
            }
            celld_logic::routing::Attempt::NeverConnected => RemoteRetryAction::Stop,
        }
    }

    /// Apply one failed attempt's policy, then invalidate only when another
    /// dispatch is allowed. The observed generation ties the retry budget,
    /// diagnostic, and invalidation to the same owner.
    async fn retry(
        &mut self,
        app: &AppHandle,
        scope: &str,
        attempt: celld_logic::routing::Attempt,
        cancel: Option<&mut oneshot::Receiver<()>>,
        surface: Option<&'static str>,
    ) -> RemoteRetryOutcome {
        let action = self.failed(attempt);
        let (node, epoch) = self.generation.as_ref().expect("an observed remote route");
        tracing::warn!(
            event = "remote_route_retry",
            %scope,
            %node,
            epoch,
            ?attempt,
            ?action,
            surface,
            "a peer attempt changed the remote route retry state"
        );
        let outcome = match action {
            RemoteRetryAction::Stop => RemoteRetryOutcome::Stop,
            RemoteRetryAction::Redispatch => RemoteRetryOutcome::Ready,
            RemoteRetryAction::WaitForOwner => self.wait(cancel).await,
        };
        if outcome == RemoteRetryOutcome::Ready {
            self.invalidate(app, scope).await;
        }
        outcome
    }

    async fn invalidate(&self, app: &AppHandle, scope: &str) {
        let (node, epoch) = self.generation.as_ref().expect("an observed remote route");
        app.invalidate_remote(scope.to_string(), node.clone(), *epoch)
            .await;
    }

    async fn wait(&mut self, cancel: Option<&mut oneshot::Receiver<()>>) -> RemoteRetryOutcome {
        let remaining_ms = self.deadline_ms.saturating_sub(celld::asyncrt::mono_ms());
        if remaining_ms == 0 {
            return RemoteRetryOutcome::Stop;
        }
        let wait = std::time::Duration::from_millis(remaining_ms.min(self.next_wait_ms));
        self.next_wait_ms = self.next_wait_ms.saturating_mul(2).min(Self::MAX_WAIT_MS);
        match cancel {
            Some(cancel) => celld::asyncrt::select_biased! {
                "a lifecycle cancellation wins a tie with route retry backoff";
                _ = cancel => RemoteRetryOutcome::Cancelled,
                _ = celld::asyncrt::sleep(wait) => RemoteRetryOutcome::Ready,
            },
            None => {
                celld::asyncrt::sleep(wait).await;
                RemoteRetryOutcome::Ready
            }
        }
    }
}

struct WebSocketRouteTiming {
    started: Instant,
    route_resolution_us: u64,
    dispatch_us: u64,
    attempts: u8,
}

impl WebSocketRouteTiming {
    fn emit(
        &self,
        app: &AppHandle,
        scope: &str,
        request_id: Option<celld::js::RequestId>,
        outcome: &str,
        route: &str,
        peer_node: &str,
    ) {
        let request_id = request_id
            .map(celld::js::request_id_string)
            .unwrap_or_default();
        let (node, region) = app
            .runtime
            .as_ref()
            .map_or(("", ""), |runtime| (runtime.node(), runtime.region()));
        tracing::debug!(
            target: "timing",
            event = "websocket_route_timing",
            outcome,
            route,
            peer_node,
            scope,
            request_id,
            node,
            region,
            runtime_version = env!("CARGO_PKG_VERSION"),
            attempts = self.attempts,
            total_us = self.started.elapsed().as_micros() as u64,
            route_resolution_us = self.route_resolution_us,
            dispatch_us = self.dispatch_us,
            "WebSocket cell request resolved"
        );
    }
}

/// A facet stream request from the isolate that runs the facet.
async fn dispatch_facet(app: AppHandle, req: celld::js::FacetReq) {
    use celld::js::FacetReq;
    let Some(runtime) = app.runtime.as_ref() else {
        let error = || anyhow::anyhow!("no cell runtime");
        match req {
            FacetReq::Open { reply, .. } => drop(reply.send(Err(error()))),
            FacetReq::Delete { reply, .. } => drop(reply.send(Err(error()))),
            FacetReq::Clone { reply, .. } => drop(reply.send(Err(error()))),
            FacetReq::Prove { reply, .. } => drop(reply.send(Err(error()))),
        }
        return;
    };
    match req {
        FacetReq::Open {
            root,
            epoch,
            names,
            reply,
        } => drop(reply.send(runtime.open_facet(&root, epoch, &names).await)),
        FacetReq::Delete {
            root,
            epoch,
            names,
            reply,
        } => drop(reply.send(runtime.delete_facet(&root, epoch, &names).await)),
        FacetReq::Clone {
            root,
            epoch,
            source,
            target,
            reply,
        } => drop(reply.send(runtime.clone_facet(&root, epoch, &source, &target).await)),
        FacetReq::Prove {
            stream,
            epoch,
            reply,
        } => drop(reply.send(runtime.prove_facet(&stream, epoch).await)),
    }
}

/// Propagates a forwarding-side cancellation over the authenticated peer
/// protocol. Dropping a Reqwest future does not guarantee that its pooled
/// HTTP/1 transport closes, so the owner cannot use transport EOF alone.
struct RemoteFetchAbortGuard {
    http: reqwest::Client,
    auth: Arc<PeerAuth>,
    node: String,
    addr: String,
    scope: String,
    request: Option<celld::js::RequestId>,
    phase: &'static str,
}

impl RemoteFetchAbortGuard {
    fn new(
        app: &AppHandle,
        node: String,
        addr: String,
        scope: String,
        request: Option<celld::js::RequestId>,
    ) -> Self {
        Self {
            http: app.peer_http.clone(),
            auth: app.peer_auth.clone(),
            node,
            addr,
            scope,
            request,
            phase: "response_head",
        }
    }

    fn body_active(&mut self) {
        self.phase = "response_body";
    }

    fn disarm(&mut self) {
        self.request = None;
    }
}

impl Drop for RemoteFetchAbortGuard {
    fn drop(&mut self) {
        let Some(request) = self.request.take() else {
            return;
        };
        let http = self.http.clone();
        let auth = self.auth.clone();
        let node = self.node.clone();
        let addr = self.addr.clone();
        let scope = self.scope.clone();
        let phase = self.phase;
        celld::asyncrt::op_handle().spawn(async move {
            let abort = send_peer_abort(http, auth, node.clone(), addr, scope.clone(), request);
            match tokio::time::timeout(std::time::Duration::from_secs(2), abort).await {
                Ok(Ok(())) => tracing::debug!(
                    event = "peer_fetch_abort_sent",
                    %node,
                    %scope,
                    request_id = %celld::js::request_id_string(request),
                    phase,
                    "propagated a disconnected caller to the cell owner"
                ),
                Ok(Err(error)) => tracing::debug!(
                    event = "peer_fetch_abort_failed",
                    %node,
                    %scope,
                    %error,
                    "could not propagate a disconnected caller to the cell owner"
                ),
                Err(_) => tracing::debug!(
                    event = "peer_fetch_abort_timed_out",
                    %node,
                    %scope,
                    "timed out propagating a disconnected caller to the cell owner"
                ),
            }
        });
    }
}

async fn send_peer_abort(
    http: reqwest::Client,
    auth: Arc<PeerAuth>,
    node: String,
    addr: String,
    scope: String,
    request: celld::js::RequestId,
) -> anyhow::Result<()> {
    let encoded_scope =
        percent_encoding::utf8_percent_encode(&scope, percent_encoding::NON_ALPHANUMERIC);
    let path = format!(
        "/peer/abort/{encoded_scope}/{}",
        celld::js::request_id_string(request)
    );
    let request = auth.sign(
        http.post(format!("http://{addr}{path}")),
        "POST",
        &path,
        &[],
        &node,
    )?;
    let response = request.body(Vec::new()).send().await?;
    peer_auth::validate_response(response.headers())?;
    anyhow::ensure!(
        response.status().is_success(),
        "peer abort failed with {}",
        response.status()
    );
    Ok(())
}

/// Call the reserved cron cell, through the ordinary Durable Object routing
/// path so ownership resolution and remote forwarding are the ones every other
/// call gets. `route` selects the cell's own arm or disarm endpoint.
async fn call_cron_cell(app: AppHandle, cell: String, route: &str) -> anyhow::Result<()> {
    let (reply, receive) = tokio::sync::oneshot::channel();
    let body = celld::js::RequestBody::Bytes(Bytes::new());
    dispatch_do_call(
        app,
        DoCallReq {
            request_id: None,
            cancel: None,
            deliver_abort_to_handler: false,
            scope: cell,
            name: None,
            url: format!("https://cron.celld.internal{route}"),
            method: "POST".to_string(),
            body_guard: celld::js::RequestBodyGuard::of(&body),
            body,
            headers: Vec::new(),
            reply,
            order: None,
            parent: None,
            operator_ingress: false,
        },
    )
    .await;
    let response = receive.await.context("cron dispatch dropped")??;
    if !(200..300).contains(&response.status) {
        anyhow::bail!("cron {route} returned status {}", response.status);
    }
    Ok(())
}

/// Ask the reserved cell to compute the next occurrence and arm it.
async fn arm_cron_schedule(app: AppHandle, cell: String) -> anyhow::Result<()> {
    call_cron_cell(app, cell, "/arm").await
}

/// Ask the reserved cell to drop its alarm and any owed retry.
///
/// A deployment that removes `triggers.crons` leaves the previous schedule's
/// alarm behind: the class it belongs to is gone from the new generation, so
/// nothing can re-arm or fire it, and the resident cell keeps running the old
/// script until it moves. Disarm reaches that cell while it is still resident.
async fn disarm_cron_schedule(app: AppHandle, cell: String) -> anyhow::Result<()> {
    call_cron_cell(app, cell, "/disarm").await
}

/// Arm the current deployment's cron schedule, if it declares one, and disarm
/// the one a deployment removed.
///
/// A cron cell has no client to wake it, so somebody has to make the first
/// call; every node makes it, and ownership CAS decides which one keeps the
/// cell while the others route to that owner. No new election, no reserved
/// node -- the same arbiter that makes an alarm fire once per fleet makes a
/// cron trigger fire once too.
///
/// Arming is idempotent for one generation, but it routes a request to the
/// reserved cell and it can fail: the cell may not activate, or the node may
/// hold no authority yet. A failed arm leaves the schedule silent, so every
/// round of the pointer watcher asks again, including a round that finds the
/// deployment unchanged, which is the only round a steady node runs. Without
/// it a deploy whose arm lost one race with a busy cell would never run
/// `scheduled()` at all.
///
/// A deployment that drops `triggers.crons` removes the reserved class but not
/// the alarm the previous schedule armed, so the armer remembers the cell it
/// armed and asks it to disarm before the flip.
#[derive(Clone, Default)]
struct CronArmer {
    state: Arc<Mutex<CronArmState>>,
    /// The deployment bucket, for the sweep of cells that belong to no schedule
    /// any more. A node with none has none to sweep.
    bucket: Option<Bucket>,
}

#[derive(Default)]
struct CronArmState {
    /// The generation fully reconciled: armed, or cron-less and disarmed.
    armed: Option<u64>,
    /// When it was. Another node can disarm the shared cell, or retire its wake
    /// entries, without this node seeing a deployment, so an arm expires.
    armed_at: Option<Instant>,
    /// The reserved cell this process armed last, which keeps its alarm until
    /// a later generation without `triggers.crons` disarms it.
    armed_cell: Option<String>,
    /// An armer task is running, and it notices a newer generation itself.
    running: bool,
    /// Another arm was asked for while a round was running, or after that
    /// round had already recorded its generation.
    stale: bool,
    /// The sweep of the other scripts' cells has been started.
    swept: bool,
    /// A sweep that left a cell behind is asked for again from then on.
    sweep_retry_at: Option<Instant>,
}

impl CronArmState {
    /// A sweep that left a cell behind is due again.
    fn sweep_due(&self) -> bool {
        self.sweep_retry_at.is_some_and(|at| Instant::now() >= at)
    }
}

impl CronArmer {
    fn with_bucket(bucket: Option<Bucket>) -> Self {
        Self {
            bucket,
            ..Self::default()
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, CronArmState> {
        // A few options: a panic elsewhere must not stop the node from ever
        // arming again.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Ask for the current generation's schedule to be reconciled. One armer
    /// runs at a time, and a generation settles once.
    fn ensure(&self, app: AppHandle) {
        let Some(generation) = app
            .runtime
            .as_ref()
            .map(|runtime| runtime.generation().id())
        else {
            return;
        };
        {
            let mut state = self.state();
            if state.running {
                return;
            }
            let fresh = state.armed_cell.is_none()
                || state
                    .armed_at
                    .is_some_and(|at| at.elapsed() < cron_arm_refresh());
            let sweep_due = state.sweep_due();
            if state.armed == Some(generation)
                && fresh
                && !sweep_due
                && !std::mem::take(&mut state.stale)
            {
                return;
            }
            state.running = true;
        }
        let armer = self.clone();
        tokio::spawn(async move { armer.run(app).await });
    }

    /// How long the last arm is still trusted. An arm that is due and has not
    /// been acknowledged is asked for again after a tenth of the refresh.
    fn until_refresh(&self) -> Duration {
        let refresh = cron_arm_refresh();
        self.state()
            .armed_at
            .map_or(refresh, |at| refresh.saturating_sub(at.elapsed()))
            .max(refresh / 10)
    }

    /// Reconcile the current generation, then any generation adopted meanwhile.
    async fn run(&self, app: AppHandle) {
        let _running = Arming(self);
        loop {
            // One snapshot per round: the cell and the generation it belongs
            // to must be read together.
            let Some(generation) = app.runtime.as_ref().map(|runtime| runtime.generation()) else {
                return;
            };
            let id = generation.id();
            let cell = generation.cron_cell();
            if let Some(cell) = cell.clone() {
                if !self.arm(app.clone(), cell).await {
                    // The next watcher round asks again.
                    return;
                }
            }
            let own = cell.clone();
            {
                let mut state = self.state();
                state.armed = Some(id);
                state.armed_at = Some(Instant::now());
                state.armed_cell = cell;
            }
            // Once a process has armed its own schedule, it looks for the
            // schedules that are not its own.
            if let (Some(own), Some(bucket)) = (own, self.bucket.clone()) {
                let started = {
                    let mut state = self.state();
                    state.sweep_retry_at = None;
                    std::mem::replace(&mut state.swept, true)
                };
                if !started {
                    let armer = self.clone();
                    let app = app.clone();
                    tokio::spawn(async move { armer.sweep_others(app, bucket, own).await });
                }
            }
            // An adoption that landed during the arm must not wait a whole
            // poll interval for its own, and a forced arm is covered by
            // another round rather than dropped.
            let repeat = {
                let stale = std::mem::take(&mut self.state().stale);
                stale
                    || app
                        .runtime
                        .as_ref()
                        .map(|runtime| runtime.generation().id())
                        != Some(id)
            };
            if !repeat {
                return;
            }
        }
    }

    /// Arm the current generation again though it was already reconciled: a
    /// retirement walk can delete the wake entry a fresh arm published, and
    /// only the shell can ask for the arm.
    fn rearm(&self, app: AppHandle) {
        {
            let mut state = self.state();
            state.armed = None;
            state.stale = true;
        }
        self.ensure(app);
    }

    /// Dispose a schedule the next generation removes, before the flip. After
    /// the flip the class is gone and no request can reach the old cell, so
    /// this is the last moment it is still the current runtime.
    async fn disarm_removed(
        &self,
        app: AppHandle,
        bucket: &Bucket,
        next: &celld::generation::Generation,
    ) {
        let Some(armed) = self.state().armed_cell.clone() else {
            return;
        };
        if next.cron_cell().as_deref() == Some(armed.as_str()) {
            return;
        }
        // The cell is the fleet's, and the deployment this node adopts may be one
        // that the bucket no longer names: another node's rollback has put the
        // schedule back. Only the manifest the bucket names now removes it, and
        // one that cannot be read removes nothing.
        match celld::fleet::current_cron_cell(bucket).await {
            Ok(current) if current.as_deref() != Some(armed.as_str()) => {}
            Ok(_) => return,
            Err(error) => {
                tracing::warn!(cell = armed, %error, "cron removal not confirmed; the schedule stays armed");
                return;
            }
        }
        let disarmed = self
            .call(
                app,
                armed.clone(),
                disarm_cron_schedule,
                "disarm",
                Duration::from_secs(5),
                Some(CRON_DISARM_BUDGET),
            )
            .await;
        if !disarmed {
            return;
        }
        tracing::info!(cell = armed, "cron schedule disarmed");
        let mut state = self.state();
        if state.armed_cell.as_deref() == Some(armed.as_str()) {
            state.armed_cell = None;
        }
    }

    /// Disarm the reserved cells of other scripts that still have a wake entry,
    /// when the node starts.
    ///
    /// A cell keeps its alarm until a node disarms it, and the node that does
    /// is the one that armed it and then adopts a deployment without it. A
    /// primary script renamed while its node was down leaves such a cell: the
    /// new node never armed it, and it wakes under the new script's schedule,
    /// so every tick runs twice. A cell with no wake entry has no alarm to wake
    /// it and is not visited, so a start after a sweep visits the cells that
    /// the sweep missed and no others.
    ///
    /// The manifest that the bucket names decides which cell is the schedule's,
    /// as for a disarm. It is read again before every cell, because a disarm
    /// activates the cell and takes a while, and the pointer can go back to a
    /// script whose cell is still to come. A manifest that cannot be read, a
    /// listing that fails and a disarm that fails stop nothing for good: the
    /// sweep is asked again, after a delay for the last two.
    async fn sweep_others(&self, app: AppHandle, bucket: Bucket, own: String) {
        let swept_again = |retry_after: Option<Duration>| {
            let mut state = self.state();
            state.swept = false;
            state.sweep_retry_at = retry_after.map(|wait| Instant::now() + wait);
        };
        // A bundle that exports the class of the cron cells has objects of its
        // own under that name, and none of them is a schedule.
        if app
            .runtime
            .as_ref()
            .is_some_and(|runtime| runtime.generation().cron_class_is_users())
        {
            return;
        }
        let owns_the_pointer = || async {
            celld::fleet::current_cron_cell(&bucket)
                .await
                .map(|current| current.as_deref() == Some(own.as_str()))
        };
        match owns_the_pointer().await {
            Ok(true) => {}
            Ok(false) => return swept_again(None),
            Err(error) => {
                tracing::warn!(cell = own, %error, "cron cells of other scripts not swept");
                return swept_again(Some(CRON_SWEEP_RETRY));
            }
        }
        let cells = match celld::fleet::cron_cells_to_sweep(&bucket, &own).await {
            Ok((cells, lists)) => {
                tracing::info!(
                    cells = cells.len(),
                    lists,
                    "cron cells of other scripts to sweep"
                );
                cells
            }
            Err(error) => {
                tracing::warn!(cell = own, %error, "cron cells of other scripts not listed");
                return swept_again(Some(CRON_SWEEP_RETRY));
            }
        };
        let mut failed = false;
        for cell in cells {
            match owns_the_pointer().await {
                Ok(true) => {}
                Ok(false) => return swept_again(None),
                Err(_) => return swept_again(Some(CRON_SWEEP_RETRY)),
            }
            let disarmed = self
                .call(
                    app.clone(),
                    cell.clone(),
                    disarm_cron_schedule,
                    "disarm",
                    Duration::from_secs(5),
                    Some(CRON_DISARM_BUDGET),
                )
                .await;
            if disarmed {
                tracing::info!(cell, "cron schedule of another script disarmed");
            } else {
                failed = true;
            }
            // The pointer moved to this script during its own disarm: the nodes
            // that serve it have armed the cell already and trust that arm.
            if let Ok(Some(current)) = celld::fleet::current_cron_cell(&bucket).await {
                if current == cell {
                    self.arm(app.clone(), cell).await;
                    return swept_again(None);
                }
            }
        }
        if failed {
            swept_again(Some(CRON_SWEEP_RETRY));
        }
    }

    /// Arm one generation's reserved cell. `true` means it acknowledged.
    async fn arm(&self, app: AppHandle, cell: String) -> bool {
        // Boot waits as long as it always has for the first lease.
        self.call(
            app,
            cell,
            arm_cron_schedule,
            "arm",
            Duration::from_secs(30),
            None,
        )
        .await
    }

    /// One bounded call round: at most two attempts, one error line per round.
    /// A cell that cannot activate is the next round's problem, so it must not
    /// hold this one, and with it the watcher, for the whole deadline.
    async fn call<F, Fut>(
        &self,
        app: AppHandle,
        cell: String,
        call: F,
        action: &'static str,
        authority_wait: Duration,
        attempt_budget: Option<Duration>,
    ) -> bool
    where
        F: Fn(AppHandle, String) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<()>>,
    {
        // Routing needs node authority, exactly as the wake scan does.
        let deadline = Instant::now() + authority_wait;
        while !app.healthy().await {
            if Instant::now() >= deadline {
                tracing::warn!(
                    cell,
                    action,
                    "cron schedule not reconciled: no node authority"
                );
                return false;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let mut error = None;
        for attempt in 0..2 {
            let call = call(app.clone(), cell.clone());
            let result = match attempt_budget {
                Some(budget) => match celld::asyncrt::timeout(budget, call).await {
                    Ok(result) => result,
                    Err(_) => Err(anyhow::anyhow!(
                        "cron {action} did not answer within {} ms",
                        budget.as_millis()
                    )),
                },
                None => call.await,
            };
            match result {
                Ok(()) => return true,
                Err(failure) => {
                    tracing::debug!(cell, action, attempt, %failure, "cron cell call failed");
                    error = Some(failure);
                    if attempt == 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                }
            }
        }
        tracing::error!(
            cell,
            action,
            error = %error.map(|error| format!("{error:#}")).unwrap_or_default(),
            "cron schedule not reconciled"
        );
        false
    }
}

/// How long an acknowledged arm is trusted before it is repeated,
/// `CELLD_CRON_REFRESH_S`, default 300. Repeating costs one call to the cell of a
/// node that already holds it, so the interval is only the longest a schedule
/// that another node disarmed stays silent when nothing else notices.
fn cron_arm_refresh() -> Duration {
    let seconds = celld::env_vars::positive_or("CELLD_CRON_REFRESH_S", 300u64)
        .expect("validated CELLD_CRON_REFRESH_S");
    Duration::from_secs(seconds)
}

/// One disarm attempt's budget, so a removal adoption cannot stall for the
/// core's operation deadline twice over.
const CRON_DISARM_BUDGET: Duration = Duration::from_secs(5);

/// How long after a sweep left a cell behind it is asked for again.
const CRON_SWEEP_RETRY: Duration = Duration::from_secs(30);

/// Clears the armer's running flag however the task ends, so a panic cannot
/// leave the schedule permanently unreconciled.
struct Arming<'a>(&'a CronArmer);

impl Drop for Arming<'_> {
    fn drop(&mut self) {
        self.0.state().running = false;
    }
}

/// Adopt the deployment `pointer` names.
///
/// The same two calls boot makes -- `DeploymentGraph::load` and
/// `Generation::build` -- then the flip and the cron arm. A build that fails
/// leaves the current generation serving; nothing has changed until `adopt`.
async fn adopt_deployment(
    app: &AppHandle,
    bucket: &Bucket,
    node: &str,
    region: &str,
    cron: &CronArmer,
    pointer: DeployPointer,
    force: bool,
) -> ReloadOutcome {
    let Some(runtime) = app.runtime.as_ref() else {
        return ReloadOutcome::Failed {
            version: pointer.version,
            prefix: pointer.prefix,
            error: "this node has no Worker runtime".to_string(),
        };
    };
    let current = runtime.generation();
    if !force && current.is_selected_by(&pointer) {
        return ReloadOutcome::Unchanged {
            generation: current.id(),
            version: current.version().to_string(),
        };
    }
    let failed = |error: String| ReloadOutcome::Failed {
        version: pointer.version.clone(),
        prefix: pointer.prefix.clone(),
        error,
    };
    let graph = match DeploymentGraph::load_pointer(bucket, pointer.clone(), node.to_string()).await
    {
        Ok(graph) => graph,
        Err(error) => return failed(format!("{error:#}")),
    };
    let id = runtime.next_generation_id();
    let options = GenerationOptions {
        node: node.to_string(),
        region: region.to_string(),
    };
    // Building compiles every script, so it runs on a blocking thread.
    let built = tokio::task::spawn_blocking(move || Generation::build(id, graph, options)).await;
    let generation = match built {
        Ok(Ok(generation)) => generation,
        Ok(Err(error)) => return failed(format!("{error:#}")),
        Err(error) => return failed(format!("generation build panicked: {error}")),
    };
    // A deployment can remove `triggers.crons`, which removes the reserved
    // class but not the alarm the last schedule armed. Dispose it now: the old
    // cell is the current runtime only until the flip below.
    cron.disarm_removed(app.clone(), bucket, &generation).await;
    let adopted = runtime.adopt(generation);
    // Tell the core, so resident cells move to the new generation at their
    // safe points. The reserved cells move at once, ahead of the cron arm
    // below, which must reach a cron cell already running the new schedule.
    let _ = app.tx.send(Message::GenerationChanged {
        generation: adopted.id(),
        max_age_ms: celld::generation::max_age().as_millis() as u64,
        eager_classes: adopted.reserved_classes(),
    });
    cron.ensure(app.clone());
    ReloadOutcome::Adopted {
        generation: adopted.id(),
        version: adopted.version().to_string(),
        prefix: adopted.prefix().to_string(),
    }
}

/// The pointer watcher: the node's one reader of `deploy/current.json`
/// after boot.
///
/// It polls on a slow interval and adopts what the pointer names through
/// `adopt_deployment`; a `POST /reload` or a managed notification only makes
/// it look now. The pointer is the authority, so a missed nudge degrades to
/// "adopts one interval later". A version that failed to build is remembered
/// and not retried until the pointer names something else or a reload is
/// forced: a broken bundle must not recompile every interval on every node.
fn start_pointer_watcher(
    app: AppHandle,
    bucket: Bucket,
    node: String,
    region: String,
    mut requests: celld::generation::ReloadReceiver,
    cron: CronArmer,
) {
    tokio::spawn(async move {
        let period = celld::generation::poll_interval();
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut failed: Option<ReloadOutcome> = None;
        // The pointer `failed` is the outcome of. Its version and prefix are
        // not enough: a pointer that changes only a co-hosted script is a
        // different deployment and must be built, not answered from memory.
        let mut failed_pointer: Option<DeployPointer> = None;
        loop {
            let request = celld::asyncrt::select! {
                _ = tick.tick() => ReloadRequest { force: false, reply: None },
                request = requests.recv() => match request {
                    Some(request) => request,
                    None => return,
                },
            };
            let mut read_pointer = None;
            let outcome = match fleet::read_current_pointer(&bucket).await {
                Err(error) => {
                    tracing::warn!(event = "deployment_pointer_unreadable", %error);
                    ReloadOutcome::Failed {
                        version: String::new(),
                        prefix: String::new(),
                        error: format!("{error:#}"),
                    }
                }
                Ok(pointer) => {
                    read_pointer = Some(pointer.clone());
                    match &failed {
                        Some(remembered)
                            if !request.force
                                && failed_pointer
                                    .as_ref()
                                    .is_some_and(|failed| failed.same_build(&pointer)) =>
                        {
                            remembered.clone()
                        }
                        _ => {
                            adopt_deployment(
                                &app,
                                &bucket,
                                &node,
                                &region,
                                &cron,
                                pointer,
                                request.force,
                            )
                            .await
                        }
                    }
                }
            };
            match &outcome {
                ReloadOutcome::Adopted {
                    generation,
                    version,
                    prefix,
                } => {
                    failed = None;
                    failed_pointer = None;
                    tracing::info!(
                        event = "deployment_adopted",
                        generation,
                        version = %version,
                        prefix = %prefix,
                        "deployment adopted in place"
                    );
                }
                ReloadOutcome::Unchanged { .. } => {}
                ReloadOutcome::Failed {
                    version,
                    prefix,
                    error,
                } => {
                    if failed.as_ref() != Some(&outcome) {
                        tracing::error!(
                            event = "deployment_adoption_failed",
                            version = %version,
                            prefix = %prefix,
                            %error,
                            "deployment did not build; the current generation keeps serving"
                        );
                    }
                    if !version.is_empty() {
                        failed = Some(outcome.clone());
                        failed_pointer = read_pointer;
                    }
                }
            }
            // Every round is another chance to arm: a failed arm left the
            // schedule silent, and an unchanged pointer is the steady state, so
            // this round is the only retry it gets.
            cron.ensure(app.clone());
            if let Some(reply) = request.reply {
                let _ = reply.send(outcome);
            }
        }
    });
}

/// `POST /reload`: adopt the pointer's deployment now and report the outcome.
/// Forced, so an unchanged pointer still builds a new generation and a vars
/// file edit takes effect.
/// Pause or resume balancing. The node publishes the flag in its lease, and
/// one paused lease stops every donor in the fleet, so an operator pauses
/// the fleet from any node and resumes it from the same one.
fn internal_rebalance_switch(paused: bool) -> HttpReply {
    if !celld::ownership_store::set_rebalance_paused(paused) {
        return response(StatusCode::CONFLICT, "this node publishes no lease");
    }
    response(StatusCode::OK, format!("{{\"rebalance_paused\":{paused}}}"))
}

/// `POST /invoke`: run one request on a staged version. The listener gate
/// has already checked the operator token; the route checks the fleet
/// signature.
async fn internal_invoke(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let method = request.method().clone();
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or_else(|| request.uri().path().to_string(), ToString::to_string);
    let headers = request.headers().clone();
    // The body is the signed request plus its base64 payload.
    let limit = celld::invoke::MAX_BODY_BYTES * 2;
    let body = match collect_limited_body(request.into_body(), limit).await {
        Ok(body) => body,
        Err(error) => return peer_response(body_read_error("invoke", error)),
    };
    let (status, text) =
        celld::invoke::handle(&app, &method, &path_and_query, &headers, &body).await;
    peer_response(response(
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        text,
    ))
}

/// `POST /email/inbound`: one raw message for the Worker's `email()` handler.
/// The operator token, or the route's own token, has been checked in front of routing.
async fn internal_email_inbound(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let Some(runtime) = app.runtime.clone() else {
        return peer_response(response(
            StatusCode::SERVICE_UNAVAILABLE,
            "no Worker runtime",
        ));
    };
    // A draining node runs no more user code, and shutdown waits for the
    // messages it already took, as for public requests.
    let Some(_admission) = app.admit_public() else {
        let mut draining = response(StatusCode::SERVICE_UNAVAILABLE, "the node is draining");
        draining.headers_mut().insert(
            hyper::header::RETRY_AFTER,
            hyper::header::HeaderValue::from_static("1"),
        );
        return peer_response(draining);
    };
    // Each message is held twice while it is handled, so a relay that sends
    // faster than the Worker answers is asked to wait.
    let Some(permit) = celld::email::inbound::admit() else {
        let mut busy = response(
            StatusCode::SERVICE_UNAVAILABLE,
            "too many messages in flight",
        );
        busy.headers_mut().insert(
            hyper::header::RETRY_AFTER,
            hyper::header::HeaderValue::from_static("5"),
        );
        return peer_response(busy);
    };
    let query = request.uri().query().map(str::to_owned);
    // A stalled upload would hold one of the places until the relay gave up.
    let body = match celld::asyncrt::timeout(
        celld::email::inbound::deadline(),
        collect_limited_body(request.into_body(), celld::email::MAX_MESSAGE_BYTES),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(error)) => return peer_response(body_read_error("email", error)),
        Err(_) => {
            return peer_response(response(
                StatusCode::REQUEST_TIMEOUT,
                "the message was not received in time",
            ))
        }
    };
    let (status, text) =
        celld::email::inbound::handle(&runtime, query.as_deref(), body, permit).await;
    peer_response(response(
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        text,
    ))
}

async fn internal_reload(app: AppHandle) -> HttpReply {
    let (reply, receive) = tokio::sync::oneshot::channel();
    let sent = app
        .reload
        .send(ReloadRequest {
            force: true,
            reply: Some(reply),
        })
        .is_ok();
    let outcome = if sent { receive.await.ok() } else { None };
    let (status, body) = match outcome {
        Some(ReloadOutcome::Adopted {
            generation,
            version,
            prefix,
        }) => (
            StatusCode::OK,
            serde_json::json!({
                "ok": true,
                "outcome": "adopted",
                "generation": generation,
                "version": version,
                "prefix": prefix,
            }),
        ),
        Some(ReloadOutcome::Unchanged {
            generation,
            version,
        }) => (
            StatusCode::OK,
            serde_json::json!({
                "ok": true,
                "outcome": "unchanged",
                "generation": generation,
                "version": version,
            }),
        ),
        Some(ReloadOutcome::Failed {
            version,
            prefix,
            error,
        }) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            serde_json::json!({
                "ok": false,
                "outcome": "failed",
                "version": version,
                "prefix": prefix,
                "error": error,
            }),
        ),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({
                "ok": false,
                "outcome": "unavailable",
                "error": "this node has no deployment pointer to reload from",
            }),
        ),
    };
    response(status, body.to_string())
}

async fn dispatch_do_call(app: AppHandle, call: DoCallReq) {
    let (mut call, mut payload, reply) = split_do_call(call);
    let mut websocket_timing =
        requests_websocket_upgrade(&payload.headers).then(|| WebSocketRouteTiming {
            started: Instant::now(),
            route_resolution_us: 0,
            dispatch_us: 0,
            attempts: 0,
        });
    let operation = async {
        let mut dispatcher = RemoteRouteRetry::new(app.operation_deadline_ms);
        loop {
            if let Some(timing) = websocket_timing.as_mut() {
                timing.attempts = timing.attempts.saturating_add(1);
            }
            let route_started = Instant::now();
            // The routed hook stamps the boundary between route resolution and
            // local dispatch; the library owns that moment and cannot read the
            // clock. A remote route leaves the stamp unused, because remote
            // dispatch time starts after the stale-route pacing below.
            let mut dispatch_started = route_started;
            let attempt = dispatch_call_attempt(&app, &mut call, payload, || {
                if let Some(timing) = websocket_timing.as_mut() {
                    timing.route_resolution_us = timing
                        .route_resolution_us
                        .saturating_add(route_started.elapsed().as_micros() as u64);
                }
                dispatch_started = Instant::now();
            })
            .await;
            let (node, addr, epoch, peer_protocol) = match attempt {
                CallAttempt::Unstarted(error) => break Err(error),
                CallAttempt::RouteError(error) => {
                    if let Some(timing) = websocket_timing.as_mut() {
                        timing.route_resolution_us = timing
                            .route_resolution_us
                            .saturating_add(route_started.elapsed().as_micros() as u64);
                        timing.emit(&app, &call.scope, call.request_id, "route_error", "", "");
                    }
                    break Err(error);
                }
                CallAttempt::Local(result) => {
                    if let Some(timing) = websocket_timing.as_mut() {
                        timing.dispatch_us = timing
                            .dispatch_us
                            .saturating_add(dispatch_started.elapsed().as_micros() as u64);
                        timing.emit(
                            &app,
                            &call.scope,
                            call.request_id,
                            if result.is_ok() { "ok" } else { "error" },
                            "local",
                            app.runtime.as_ref().map_or("", |runtime| runtime.node()),
                        );
                    }
                    break result;
                }
                CallAttempt::RefusedWebSocket { error, websocket } => {
                    websocket::reject_accepted_websocket(&app, &websocket, &error.to_string())
                        .await;
                    if let Some(timing) = websocket_timing.as_mut() {
                        timing.dispatch_us = timing
                            .dispatch_us
                            .saturating_add(dispatch_started.elapsed().as_micros() as u64);
                        timing.emit(
                            &app,
                            &call.scope,
                            call.request_id,
                            "error",
                            "local",
                            app.runtime.as_ref().map_or("", |runtime| runtime.node()),
                        );
                    }
                    break Err(error);
                }
                CallAttempt::Remote {
                    node,
                    addr,
                    epoch,
                    peer_protocol,
                    payload: returned,
                } => {
                    // The attempt hands the payload back with the route, so a
                    // retry re-enters routing with the body it never lost.
                    payload = returned;
                    (node, addr, epoch, peer_protocol)
                }
            };
            let scope = &call.scope;
            let request_id = call.request_id;
            let deliver_abort_to_handler = call.deliver_abort_to_handler;
            let cancel = &mut call.cancel;
            let body_guard = &mut call.body_guard;
            let CallPayload {
                name,
                url,
                method,
                body,
                headers,
                operator_ingress,
            } = &payload;
            if dispatcher.observe(&node, epoch) {
                let cancel = if deliver_abort_to_handler {
                    None
                } else {
                    cancel.as_mut()
                };
                match dispatcher.wait(cancel).await {
                    RemoteRetryOutcome::Ready => {
                        dispatcher.invalidate(&app, scope).await;
                        continue;
                    }
                    RemoteRetryOutcome::Cancelled => {
                        break Err(anyhow::anyhow!("Durable Object call cancelled"));
                    }
                    RemoteRetryOutcome::Stop => {
                        break Err(anyhow::anyhow!(
                            "remote owner remained stale until the retry deadline"
                        ));
                    }
                }
            }
            let dispatch_started = Instant::now();
            let streamed_attempt = matches!(body, celld::js::RequestBody::Stream(_));
            let remote_call = async {
                anyhow::ensure!(
                    peer_protocol == peer_auth::PROTOCOL_VERSION,
                    "peer {node} speaks incompatible protocol {peer_protocol}"
                );
                {
                    let control = peer_tunnel::TunnelControl {
                        scope: scope.clone(),
                        name: name.clone(),
                        request_id,
                        capacity_handoff: epoch == 0,
                        operator_ingress: *operator_ingress,
                    };
                    let attempt_body = match body {
                        celld::js::RequestBody::Bytes(bytes) => {
                            celld::js::RequestBody::Bytes(bytes.clone())
                        }
                        celld::js::RequestBody::Stream(stream_id) => {
                            celld::js::RequestBody::Stream(*stream_id)
                        }
                    };
                    let mut abort = RemoteFetchAbortGuard::new(
                        &app,
                        node.clone(),
                        addr.clone(),
                        scope.clone(),
                        request_id,
                    );
                    let response = peer_tunnel::fetch(
                        &peer_tunnel::Peer {
                            http: &app.peer_http,
                            auth: &app.peer_auth,
                            addr: &addr,
                            node: &node,
                        },
                        &control,
                        url.clone(),
                        method.clone(),
                        headers.clone(),
                        attempt_body,
                    )
                    .await
                    .map_err(|error| owner_unreachable(scope, &addr, error))?;
                    // Only after the tunnel has taken the stream: `disarm`
                    // releases the guard's registry claim, and a claim that
                    // drops to zero deletes the entry, so disarming before
                    // the take deletes the body out from under the attempt.
                    // An error above keeps the guard armed so an untaken
                    // stream is still cleaned up.
                    body_guard.disarm();
                    if response
                        .headers()
                        .get(STALE_ROUTE_HEADER)
                        .is_some_and(|value| value == STALE_ROUTE_VALUE)
                    {
                        abort.disarm();
                        return Err(owner_unreachable(
                            scope,
                            &addr,
                            anyhow::Error::new(StalePeerRoute {
                                scope: scope.clone(),
                            }),
                        ));
                    }
                    let status = response.status().as_u16();
                    if status == 101 {
                        // A tunneled upgrade: the inner 101 is the cell's
                        // own handshake for this client's key. Park the
                        // inner upgrade; once this node's client socket
                        // upgrades, the two splice and the hop copies
                        // bytes. The handshake fields are dropped because
                        // the client-facing 101 regenerates them.
                        let response_headers = response
                            .headers()
                            .iter()
                            .filter(|(header, _)| {
                                let header = header.as_str();
                                !celld::js::is_connection_header(header)
                                    && header != "sec-websocket-accept"
                            })
                            .map(|(header, value)| {
                                (
                                    header.to_string(),
                                    celld::header_bytes::header_value_to_js(value.as_bytes()),
                                )
                            })
                            .collect();
                        abort.disarm();
                        let mut response = response;
                        let parked = peer_tunnel::park_upgrade(hyper::upgrade::on(&mut response));
                        return Ok(HttpResponse {
                            status,
                            headers: response_headers,
                            body: Vec::new(),
                            websocket: Some(HttpResponseWebSocket::Cell(celld::js::WsTarget {
                                id: 0,
                                scope: scope.clone(),
                                tunnel: Some(parked),
                            })),
                            stream: None,
                            write_position: None,
                            observed_position: None,
                        });
                    }
                    if response.headers().contains_key(HANDLER_FAILURE_HEADER) {
                        // The owner ran the handler, so the attempt is
                        // complete: the owner needs no abort, and the error
                        // must not reach the redispatch policy below.
                        abort.disarm();
                        let body = Limited::new(response.into_body(), MAX_PEER_CONTROL_BODY_BYTES)
                            .collect()
                            .await
                            .map(|body| body.to_bytes())
                            .unwrap_or_default();
                        let body = String::from_utf8_lossy(&body);
                        let message = body.strip_prefix(HANDLER_FAILURE_PREFIX).unwrap_or(&body);
                        return Err(anyhow::Error::new(RemoteHandlerFailure(
                            message.to_string(),
                        )));
                    }
                    let response_headers = response
                        .headers()
                        .iter()
                        .map(|(header, value)| {
                            (
                                header.to_string(),
                                celld::header_bytes::header_value_to_js(value.as_bytes()),
                            )
                        })
                        .collect();
                    let stream = forwarder_response_stream(
                        peer_tunnel::response_stream(response.into_body()),
                        abort,
                    );
                    Ok(HttpResponse {
                        status,
                        headers: response_headers,
                        body: Vec::new(),
                        websocket: None,
                        stream: Some(stream),
                        // A proxied remote response wrote on the owner, not
                        // here.
                        write_position: None,
                        observed_position: None,
                    })
                }
            };
            let remote = match cancel.as_mut() {
                Some(cancel) => celld::asyncrt::select_biased! {
                    "a cancellation that ties the remote response prevents returning abandoned work";
                    _ = cancel => break Err(anyhow::anyhow!("Durable Object call cancelled")),
                    remote = remote_call => remote,
                },
                None => remote_call.await,
            };
            if let Some(timing) = websocket_timing.as_mut() {
                timing.dispatch_us = timing
                    .dispatch_us
                    .saturating_add(dispatch_started.elapsed().as_micros() as u64);
            }
            match remote {
                Ok(response) => {
                    if let Some(timing) = websocket_timing.as_ref() {
                        timing.emit(&app, scope, request_id, "ok", "remote", &node);
                    }
                    break Ok(response);
                }
                Err(error) if error.downcast_ref::<RemoteHandlerFailure>().is_some() => {
                    if let Some(timing) = websocket_timing.as_ref() {
                        timing.emit(&app, scope, request_id, "error", "remote", &node);
                    }
                    break Err(error);
                }
                Err(error) => {
                    // A streamed upload is not replayable after the HTTP
                    // client starts pulling it. Retrying would send only the
                    // unread suffix as a new request, so fail this attempt
                    // instead of manufacturing a truncated body.
                    if streamed_attempt {
                        break Err(error);
                    }
                    // Epoch zero is a candidate, not an owner. A peer refusal
                    // proves this attempt did not execute and must not consume
                    // the ordinary one-owner stale-route budget;
                    // the core excludes that exact load sample before the
                    // next deterministic placement decision.
                    let capacity_refused = epoch == 0
                        && error
                            .chain()
                            .any(|cause| cause.downcast_ref::<StalePeerRoute>().is_some());
                    if capacity_refused {
                        app.invalidate_remote(scope.clone(), node, epoch).await;
                        // Pace this unbounded retry. Each attempt now costs a
                        // fresh tunnel connection, and a tight loop against a
                        // candidate that is still restoring floods the client
                        // ephemeral-port range into TIME_WAIT (os error 49),
                        // which then poisons every dial for the next 15s.
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        continue;
                    }
                    let cancel = if deliver_abort_to_handler {
                        None
                    } else {
                        cancel.as_mut()
                    };
                    match dispatcher
                        .retry(&app, scope, classify_remote_attempt(&error), cancel, None)
                        .await
                    {
                        RemoteRetryOutcome::Ready => continue,
                        RemoteRetryOutcome::Cancelled => {
                            break Err(anyhow::anyhow!("Durable Object call cancelled"));
                        }
                        RemoteRetryOutcome::Stop => {}
                    }
                    if let Some(timing) = websocket_timing.as_ref() {
                        timing.emit(&app, scope, request_id, "error", "remote", &node);
                    }
                    break Err(error);
                }
            }
        }
    };
    let result = operation.await;
    let _ = reply.send(result);
}

async fn dispatch_rpc_call(app: AppHandle, call: RpcCallReq) {
    let RpcCallReq {
        scope,
        name,
        method,
        args,
        reply,
    } = call;
    let result = async {
        anyhow::ensure!(
            celld_logic::cell::valid_cell_scope(&scope),
            "cell scope is malformed or exceeds the fleet storage limit"
        );
        let mut dispatcher = RemoteRouteRetry::new(app.operation_deadline_ms);
        loop {
            let Routed { request, route } = app
                .request(scope.clone())
                .await
                .map_err(|error| anyhow::anyhow!("route RPC {scope}: {error:?}"))?;
            let (node, addr, epoch, peer_protocol) = match route {
                Route::Local => {
                    let local_request_id = local_dispatch_request_id(None);
                    let completed = app
                        .local_request(request, scope.clone(), local_request_id, "local")
                        .run(async {
                            app.runtime
                                .as_ref()
                                .context("no cell runtime")?
                                .rpc(scope, name, method, args, local_request_id)
                                .await
                        })
                        .await;
                    return Ok(completed.result.map_err(local_request_error)?.data);
                }
                Route::Remote {
                    node,
                    addr,
                    epoch,
                    peer_protocol,
                } => (node, addr, epoch, peer_protocol),
            };
            if dispatcher.observe(&node, epoch) {
                match dispatcher.wait(None).await {
                    RemoteRetryOutcome::Ready => {
                        dispatcher.invalidate(&app, &scope).await;
                        continue;
                    }
                    RemoteRetryOutcome::Stop => {
                        anyhow::bail!("remote RPC owner remained stale until the retry deadline")
                    }
                    RemoteRetryOutcome::Cancelled => unreachable!("RPC route waits have no cancel"),
                }
            }
            anyhow::ensure!(
                peer_protocol == peer_auth::PROTOCOL_VERSION,
                "peer {node} speaks incompatible protocol {peer_protocol}"
            );
            let expects_structured_response = matches!(args, celld::js::RpcData::V8(_));
            {
                let response = peer_tunnel::rpc(
                    &peer_tunnel::Peer {
                        http: &app.peer_http,
                        auth: &app.peer_auth,
                        addr: &addr,
                        node: &node,
                    },
                    &scope,
                    name.as_deref(),
                    &method,
                    &args,
                )
                .await;
                // Classify failures before response decoding. An explicit stale
                // owner ran nothing; a failed or truncated reply after execution
                // remains ambiguous and cannot justify another RPC invocation.
                let attempt = match &response {
                    Err(error) => Some(classify_remote_attempt(error)),
                    Ok(response)
                        if response
                            .headers()
                            .get(STALE_ROUTE_HEADER)
                            .is_some_and(|value| value == STALE_ROUTE_VALUE) =>
                    {
                        Some(celld_logic::routing::Attempt::NotOwner)
                    }
                    Ok(_) => None,
                };
                if let Some(attempt) = attempt {
                    match dispatcher
                        .retry(&app, &scope, attempt, None, Some("rpc"))
                        .await
                    {
                        RemoteRetryOutcome::Ready => continue,
                        RemoteRetryOutcome::Cancelled => {
                            unreachable!("RPC route waits have no cancel")
                        }
                        RemoteRetryOutcome::Stop => match response {
                            Err(error) => anyhow::bail!("remote RPC transport failed: {error:#}"),
                            Ok(_) => anyhow::bail!("remote RPC owner was stale"),
                        },
                    }
                }
                let response = response?;
                if response.status() == StatusCode::SERVICE_UNAVAILABLE
                    && response
                        .headers()
                        .get("x-celld-overload")
                        .is_some_and(|value| value == "cell")
                {
                    return Err(anyhow::Error::new(celld::js::CellOverloaded));
                }
                if is_retryable_cancel_reply(response.status(), response.headers()) {
                    let body = Limited::new(response.into_body(), MAX_PEER_CONTROL_BODY_BYTES)
                        .collect()
                        .await
                        .map(|body| body.to_bytes())
                        .unwrap_or_default();
                    return Err(remote_retryable_cancel_error(&body));
                }
                anyhow::ensure!(
                    response.status().is_success(),
                    "remote RPC failed with {}",
                    response.status()
                );
                let body = response
                    .into_body()
                    .collect()
                    .await
                    .map_err(|error| anyhow::anyhow!("remote RPC body: {error}"))?
                    .to_bytes();
                return Ok(if expects_structured_response {
                    celld::js::RpcData::V8(body)
                } else {
                    celld::js::RpcData::Json(String::from_utf8_lossy(&body).into_owned())
                });
            }
        }
    }
    .await;
    let _ = reply.send(result);
}

async fn request_payload(
    request: Request<Incoming>,
    trust_forwarded_headers: bool,
    max_body_bytes: usize,
) -> Result<(String, String, Vec<u8>, Vec<(String, String)>), Box<HttpReply>> {
    let (parts, body) = request.into_parts();
    let body = collect_limited_body(body, max_body_bytes)
        .await
        .map_err(|error| Box::new(body_read_error("request", error)))?;
    let headers = parts
        .headers
        .iter()
        .map(|(name, value)| {
            (
                name.to_string(),
                celld::header_bytes::header_value_to_js(value.as_bytes()),
            )
        })
        .collect();
    Ok((
        request_url(&parts, trust_forwarded_headers),
        parts.method.to_string(),
        body.to_vec(),
        headers,
    ))
}

/// A body at or above this many bytes reaches the Worker as a stream.
///
/// A small body crosses as bytes. The host makes one copy, and the handler
/// reads that copy with no asynchronous operation. A large body crosses as
/// a stream, because one copy of a large body costs more than the
/// operations that read it in parts. The host also streams a body that
/// declares no length, because the host cannot know the size of that body.
const INGRESS_STREAM_THRESHOLD: u64 = 1 << 20;
/// Peer fetches and RPC calls can carry the same application data as public
/// ingress. The frame needs room for its bounded metadata in addition to the
/// application body.
const MAX_PEER_FORWARD_BODY_BYTES: usize = DEFAULT_MAX_REQUEST_BODY_BYTES + (1 << 20);
/// Operator requests carry JSON commands, migration SQL, or workflow event
/// arguments. The 64 MiB ceiling leaves headroom above the 32 MiB D1 result
/// contract without giving an operator route the 1 GiB forwarding allowance.
const MAX_PEER_PROTOCOL_BODY_BYTES: usize = 64 << 20;
/// Control messages contain identifiers and counters, not application data.
const MAX_PEER_CONTROL_BODY_BYTES: usize = 64 << 10;
const INTERNAL_LOG_APPEND_PATH: &str = "/peer/log/append";
/// A streamed body crosses the isolate boundary through a string-only error
/// channel. Keep one private marker in that string so the HTTP entry point can
/// restore status 413; a generic stream error would turn the refusal into 500.
const BODY_LIMIT_STREAM_ERROR: &str = "celld request body limit exceeded";

enum BodyReadError {
    TooLarge,
    Invalid(String),
}

async fn collect_limited_body(body: Incoming, limit: usize) -> Result<Bytes, BodyReadError> {
    if body.size_hint().lower() > limit as u64 {
        return Err(BodyReadError::TooLarge);
    }
    Limited::new(body, limit)
        .collect()
        .await
        .map(|body| body.to_bytes())
        .map_err(|error| {
            if error
                .downcast_ref::<http_body_util::LengthLimitError>()
                .is_some()
            {
                BodyReadError::TooLarge
            } else {
                BodyReadError::Invalid(error.to_string())
            }
        })
}

fn body_read_error(context: &str, error: BodyReadError) -> HttpReply {
    match error {
        BodyReadError::TooLarge => {
            response(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")
        }
        BodyReadError::Invalid(error) => response(
            StatusCode::BAD_REQUEST,
            format!("invalid {context} body: {error}"),
        ),
    }
}

fn request_body_limit_error(error: &anyhow::Error) -> bool {
    // The Worker runtime adds context around a host-stream failure, so inspect
    // the chain instead of requiring the marker to remain the top-level error.
    error
        .chain()
        .any(|cause| cause.to_string().contains(BODY_LIMIT_STREAM_ERROR))
}

/// A request that routing refused before the handler ran: see
/// [`celld::cell_dispatch::is_routed_refusal`].
fn routed_refusal_error(error: &anyhow::Error) -> bool {
    celld::cell_dispatch::is_routed_refusal(error)
}

fn cell_overload_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.downcast_ref::<celld::js::CellOverloaded>().is_some()
            // A Queue producer call crosses V8's promise boundary before the
            // public Worker response fails. The opaque text marker prevents an
            // application error from accidentally receiving the 503 contract.
            || cause
                .to_string()
                .contains(celld::js::CELL_OVERLOAD_ERROR_MARKER)
    })
}

/// A request ended by a Durable Object move or a node shutdown: the client is
/// still connected, and asking again reaches the object's new home.
fn retryable_cancel_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .to_string()
            .contains(celld::js::CANCEL_RETRYABLE_ERROR_MARKER)
    })
}

/// Header on a 503 that tells a forwarding node the owner ended the request
/// for a move, restart or shutdown, so it can answer its own client the same.
const RETRYABLE_CANCEL_HEADER: &str = "x-celld-retryable-cancel";

/// The public sentence for a retryable cancel. It is chosen from the cause,
/// never copied from the error text, which can carry a Worker's stack.
fn retryable_cancel_text(error: &anyhow::Error) -> &'static str {
    let marker = celld::js::CANCEL_RETRYABLE_ERROR_MARKER;
    let text = error
        .chain()
        .map(|cause| cause.to_string())
        .find(|text| text.contains(marker))
        .unwrap_or_default();
    [
        celld::js::CANCEL_MOVED_TEXT,
        celld::js::CANCEL_RESTARTED_TEXT,
        celld::js::CANCEL_SHUTDOWN_TEXT,
    ]
    .into_iter()
    .find(|sentence| text.contains(sentence))
    .unwrap_or("this request was ended; retry it")
}

fn retryable_cancel_response(error: &anyhow::Error) -> HttpReply {
    let mut refused = response(
        StatusCode::SERVICE_UNAVAILABLE,
        serde_json::json!({ "error": retryable_cancel_text(error) }).to_string(),
    );
    refused.headers_mut().insert(
        hyper::header::RETRY_AFTER,
        hyper::header::HeaderValue::from_static("1"),
    );
    refused
}

/// The same 503 for a peer that forwarded the request, marked so that peer
/// can tell it from an overload. Public clients never see the marker.
fn peer_retryable_cancel_response(error: &anyhow::Error) -> HttpReply {
    let mut refused = retryable_cancel_response(error);
    refused.headers_mut().insert(
        hyper::header::HeaderName::from_static(RETRYABLE_CANCEL_HEADER),
        hyper::header::HeaderValue::from_static("1"),
    );
    refused
}

/// Whether a forwarded RPC's reply is the owner's retryable cancel.
fn is_retryable_cancel_reply(status: StatusCode, headers: &hyper::HeaderMap) -> bool {
    status == StatusCode::SERVICE_UNAVAILABLE && headers.contains_key(RETRYABLE_CANCEL_HEADER)
}

/// The error a forwarding node raises for the owner's retryable cancel, with
/// the owner's cause text and the marker its own ingress recognises.
fn remote_retryable_cancel_error(body: &[u8]) -> anyhow::Error {
    let cause = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|value| value.get("error")?.as_str().map(str::to_string))
        .unwrap_or_else(|| "request ended on the owning node; retry it".to_string());
    anyhow::anyhow!("{cause} ({})", celld::js::CANCEL_RETRYABLE_ERROR_MARKER)
}

fn cell_overload_response() -> HttpReply {
    let mut refused = response(
        StatusCode::SERVICE_UNAVAILABLE,
        "{\"error\":\"cell admission refused\"}",
    );
    refused.headers_mut().insert(
        hyper::header::RETRY_AFTER,
        hyper::header::HeaderValue::from_static("1"),
    );
    refused.headers_mut().insert(
        hyper::header::HeaderName::from_static("x-celld-overload"),
        hyper::header::HeaderValue::from_static("cell"),
    );
    refused
}

// The peer parser returns before a streamed body can cross its limit, so this
// error arrives from the Worker and must retain the ingress 413 contract.
fn internal_do_worker_error(error: anyhow::Error) -> HttpReply {
    if request_body_limit_error(&error) {
        return response(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
    }
    if cell_overload_error(&error) {
        return cell_overload_response();
    }
    let mut failed = response(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("{HANDLER_FAILURE_PREFIX}{error:#}"),
    );
    failed.headers_mut().insert(
        hyper::header::HeaderName::from_static(HANDLER_FAILURE_HEADER),
        hyper::header::HeaderValue::from_static("1"),
    );
    failed
}

/// Divide an ingress request into its metadata and a body that the Worker
/// can read. The function streams the body if one copy of the body costs
/// more than the operations that read it in parts.
async fn ingress_payload(
    request: Request<Incoming>,
    trust_forwarded_headers: bool,
    max_body_bytes: usize,
) -> Result<
    (
        String,
        String,
        celld::js::RequestBody,
        Vec<(String, String)>,
    ),
    Box<HttpReply>,
> {
    let declared = request
        .headers()
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if declared.is_some_and(|length| length > max_body_bytes as u64) {
        return Err(Box::new(response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request body too large",
        )));
    }
    let (url, method, body, headers, held) =
        ingress_payload_parts(request, trust_forwarded_headers, max_body_bytes).map_err(
            |error| {
                Box::new(response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("request body stream: {error}"),
                ))
            },
        )?;
    // The host collects a small body here. A read failure at this point
    // can still return status 400. A streamed body has no such point,
    // because that body fails while the handler reads it. The failure
    // surfaces there instead.
    let body = match held {
        None => body,
        Some(held) => match collect_limited_body(held, max_body_bytes).await {
            Ok(collected) => celld::js::RequestBody::Bytes(collected),
            Err(error) => return Err(Box::new(body_read_error("request", error))),
        },
    };
    Ok((url, method, body, headers))
}

type IngressPayloadParts = (
    String,
    String,
    celld::js::RequestBody,
    Vec<(String, String)>,
    Option<Incoming>,
);

fn ingress_payload_parts(
    request: Request<Incoming>,
    trust_forwarded_headers: bool,
    max_body_bytes: usize,
) -> Result<IngressPayloadParts, String> {
    let (parts, body) = request.into_parts();
    let headers: Vec<(String, String)> = parts
        .headers
        .iter()
        .map(|(name, value)| {
            (
                name.to_string(),
                celld::header_bytes::header_value_to_js(value.as_bytes()),
            )
        })
        .collect();
    let url = request_url(&parts, trust_forwarded_headers);
    let method = parts.method.to_string();
    let declared = parts
        .headers
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    // A method that carries no body does not stream, nor does a request that
    // says nothing of a body and has none (no length, no encoding). There is
    // nothing to pull, and a stream costs the handler one operation to learn
    // this. It would also make a Worker that passes the request on send it
    // chunked, where one with no body sends a length of zero.
    let bodyless = matches!(parts.method, hyper::Method::GET | hyper::Method::HEAD)
        || declared == Some(0)
        || (declared.is_none() && hyper::body::Body::is_end_stream(&body));
    if bodyless || declared.is_some_and(|length| length < INGRESS_STREAM_THRESHOLD) {
        return Ok((
            url,
            method,
            celld::js::RequestBody::Bytes(Bytes::new()),
            headers,
            Some(body),
        ));
    }
    let chunks = Limited::new(body, max_body_bytes)
        .into_data_stream()
        .map(|chunk| {
            chunk.map(|bytes| bytes.to_vec()).map_err(|error| {
                if error
                    .downcast_ref::<http_body_util::LengthLimitError>()
                    .is_some()
                {
                    BODY_LIMIT_STREAM_ERROR.to_string()
                } else {
                    error.to_string()
                }
            })
        });
    let stream_id = celld::js::register_body_stream_of_length(Box::pin(chunks), declared)?;
    Ok((
        url,
        method,
        celld::js::RequestBody::Stream(stream_id),
        headers,
        None,
    ))
}

/// The refusal every path arm gives a cell scope that fails the charset gate.
///
/// A scope taken from a URL segment reaches `db_path`, which joins it under the
/// data directory, and the replication client, which builds a bucket key from
/// it, so a scope carrying its own path segments walks out of both. The gate
/// itself is reified in `celld_logic::cell`, next to the peer-identity gate it
/// mirrors.
fn malformed_scope() -> HttpReply {
    response(
        StatusCode::BAD_REQUEST,
        "{\"error\":\"malformed_cell_scope\"}",
    )
}

/// Can celld put this host in `request.url`?
///
/// `celld_logic::http::authority_decision` returns the complete sans-IO
/// decision. A Punycode label is the one part that decision cannot settle,
/// because deciding it is the whole of IDNA: `xn--a` passes every other rule
/// and still makes `new URL(request.url)` throw inside a Worker.
///
/// So celld runs a parser only when the decision requires one. The parser is
/// the same `url::Url::parse` that backs `URL` in the isolate, therefore this
/// check agrees with the Worker by construction rather than by a rule celld
/// keeps in step by hand.
fn well_formed_host(host: &str) -> Option<&str> {
    match celld_logic::http::authority_decision(host) {
        celld_logic::http::AuthorityDecision::Reject => None,
        celld_logic::http::AuthorityDecision::Use(host) => Some(host),
        celld_logic::http::AuthorityDecision::NeedsUrlParser(host) => {
            url::Url::parse(&format!("http://{host}/"))
                .is_ok()
                .then_some(host)
        }
    }
}

/// `request.url` controls application routing and absolute links, so celld
/// does not let an untrusted forwarding header or request-target authority set
/// its scheme or host. The path and query always come from the request target.
/// The host comes from `Host`, and the scheme is `http` because celld does not
/// terminate TLS.
///
/// An operator can set `--trust-forwarded-headers` when a trusted proxy
/// replaces both forwarded headers. The trusted read takes the last value
/// because a proxy can append its value after a client-supplied value.
///
/// The host and the scheme are validated whatever their source. `Host` is
/// client-controlled whenever no proxy sits in front, which is the default, so
/// trusting its source is not the same as trusting its shape: an unchecked
/// value moves the path into a fragment or a query. `well_formed_host` is the
/// gate. A value that fails it is dropped rather than repaired, and the next
/// source in the chain applies.
/// A malformed `X-Forwarded-Host` therefore falls through to `Host`, and only
/// an empty chain reaches the fallback host. `Host` can still carry a client
/// value in that case, because a proxy often forwards it rather than replacing
/// it, so the fall-through trades a known-safe host for a well-formed one. The
/// gate is what makes that trade safe: neither value can reshape the URL, and
/// no hostname in `request.url` is trustworthy anyway.
fn request_url(parts: &hyper::http::request::Parts, trust_forwarded_headers: bool) -> String {
    // A header can arrive as several lines as well as one comma-joined line,
    // and `HeaderMap::get` returns only the first line. Select the actual final
    // field before validating it. Skipping an unusable final field would expose
    // an earlier client value again, which is the defect this gate prevents.
    let last_value = |name: &str| {
        parts
            .headers
            .get_all(name)
            .into_iter()
            .next_back()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(',').next_back())
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    let first_value = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(',').next())
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    let forwarded = |name: &str| trust_forwarded_headers.then(|| last_value(name)).flatten();

    // The gate applies per source, not once at the end of the chain, so a
    // malformed forwarded value falls through to `Host` instead of discarding
    // the whole chain.
    let host = forwarded("x-forwarded-host")
        .and_then(well_formed_host)
        .or_else(|| first_value("host").and_then(well_formed_host))
        .unwrap_or("celld.local");
    let canonical = |scheme: &str| celld_logic::http::canonical_scheme(scheme);
    let scheme = forwarded("x-forwarded-proto")
        .and_then(canonical)
        .unwrap_or("http");
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or("/", hyper::http::uri::PathAndQuery::as_str);
    format!("{scheme}://{host}{path_and_query}")
}

/// Send a fetch to a cell through the dispatcher a Durable Object call from
/// inside a Worker goes through.
///
/// Public ingress used to resolve the route itself and, on finding another
/// owner, answer with a 307 and a JSON description of where the cell lived --
/// with no Location header, so nothing could follow it. A fleet behind a load
/// balancer serves a cell only from the node that happens to own it, which is
/// to say it does not serve a fleet at all.
///
/// Going through `dispatch_do_call` also inherits the redispatch policy and
/// the cancellation channel, so a client that hangs up reaches the owner
/// rather than only the node it connected to.
#[allow(clippy::too_many_arguments)]
async fn dispatch_cell_fetch(
    app: &AppHandle,
    cell: String,
    name: Option<String>,
    url: String,
    method: String,
    body: celld::js::RequestBody,
    headers: Vec<(String, String)>,
) -> HttpReply {
    let preserve_representation_length = method.eq_ignore_ascii_case("HEAD");
    let (reply, receive) = oneshot::channel();
    let (cancel_tx, cancel) = oneshot::channel();
    let accepted = celld::js::submit_do_call(celld::js::DoCallReq {
        // Named, and named here: the abort fires only for a call that carries
        // both an id and a cancel signal, so leaving this None silently costs
        // the cancellation rather than failing.
        request_id: Some(celld::js::next_request_id()),
        cancel: Some(cancel),
        deliver_abort_to_handler: false,
        scope: cell,
        name,
        url,
        method,
        body_guard: celld::js::RequestBodyGuard::of(&body),
        body,
        headers,
        reply,
        // An ingress call has no caller in this process to be ordered against.
        order: None,
        // Cross-node trace propagation is not available here, so a direct-DO
        // ingress starts without a remote parent.
        parent: None,
        // The only route here is the signed operator route.
        operator_ingress: true,
    });
    if !accepted {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "{\"error\":\"dispatcher unavailable\"}",
        );
    }
    let _hangup = HangUp(Some(cancel_tx));
    match receive.await {
        Ok(Ok(worker_response)) => {
            reply_without_upgrade(app, worker_response, preserve_representation_length).await
        }
        Ok(Err(error)) if request_body_limit_error(&error) => {
            response(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")
        }
        Ok(Err(error)) if cell_overload_error(&error) => cell_overload_response(),
        Ok(Err(error)) if retryable_cancel_error(&error) => retryable_cancel_response(&error),
        Ok(Err(error)) => match error
            .downcast_ref::<RoutedRequestError>()
            .map(|routed| routed.0)
            .or_else(|| {
                error
                    .downcast_ref::<OutputGateRequestError>()
                    .map(|gate| gate.0)
            }) {
            Some(verdict) => response(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("{{\"error\":\"{verdict:?}\"}}"),
            ),
            None => response(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("cell Worker failed: {error:#}"),
            ),
        },
        Err(_) => response(
            StatusCode::SERVICE_UNAVAILABLE,
            "{\"error\":\"dispatcher dropped the call\"}",
        ),
    }
}

/// One forwarded cell fetch, after transport decode.
pub(crate) struct ForwardedFetch {
    pub(crate) name: Option<String>,
    pub(crate) url: String,
    pub(crate) method: String,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) request_id: Option<celld::js::RequestId>,
    pub(crate) capacity_handoff: bool,
    pub(crate) operator_ingress: bool,
}

pub(crate) enum ForwardedFetchOutcome {
    /// A plain application response, headers truthful — no sidecars.
    Reply(HttpReply),
    /// The cell accepted a WebSocket, already registered with the core.
    /// The transport decides how the 101 reaches the caller.
    WebSocket {
        target: celld::js::WsTarget,
        headers: Vec<(String, String)>,
    },
}

pub(crate) async fn dispatch_forwarded_fetch(
    app: AppHandle,
    scope: String,
    fetch: ForwardedFetch,
    request_body: celld::js::RequestBody,
) -> ForwardedFetchOutcome {
    let ForwardedFetch {
        name,
        url,
        method,
        headers,
        request_id,
        capacity_handoff,
        operator_ingress,
    } = fetch;
    let _request_body_guard = celld::js::RequestBodyGuard::of(&request_body);
    let preserve_representation_length = method.eq_ignore_ascii_case("HEAD");
    let routed = if capacity_handoff {
        app.capacity_request(scope.clone()).await
    } else {
        app.request(scope.clone()).await
    };
    let result = match routed {
        Ok(Routed {
            request,
            route: Route::Local,
        }) => {
            let local = app.local_request(request, scope.clone(), request_id, "forwarded");
            let Some(runtime) = &app.runtime else {
                return ForwardedFetchOutcome::Reply(response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "no cell runtime",
                ));
            };
            let abort_scope = scope.clone();
            // The forwarding node hangs up when its own client does, so this
            // connection going away is the cancellation signal reaching the
            // owner -- and it arrives as a drop, which is why it is a guard
            // rather than the channel `fetch_cell` takes. Without it a handler
            // keeps running on the owner for a client that left the node it
            // dialled.
            let mut abort = AbortPeerFetchOnHangUp {
                runtime: runtime.clone(),
                scope: abort_scope,
                request_id,
                drain_pins: app.drain_pins.clone(),
                handler_active: true,
            };
            let upgrade = requests_websocket_upgrade(&headers);
            let mut accepted = None;
            let completed = local
                .run(async {
                    let result = runtime
                        .fetch_cell(
                            scope,
                            name,
                            RuntimeFetch {
                                url,
                                method,
                                body: request_body,
                                headers,
                                request_id,
                                // A peer's call has no caller in this process, and the
                                // peer protocol does not carry trace context.
                                order: None,
                                parent: None,
                                operator_ingress,
                            },
                            None,
                        )
                        .await;
                    // The handler has answered in both arms; a hang-up during the
                    // gate wait below cancels the request's remaining work, not a
                    // handler that is still running.
                    abort.handler_answered();
                    let response = result?;
                    // A loaded Worker's socket lives in this process's
                    // registry, so it cannot be spliced to a peer's client.
                    // Refuse it rather than answer 101 with no socket.
                    anyhow::ensure!(
                        !matches!(response.websocket, Some(HttpResponseWebSocket::Worker(_))),
                        "a Durable Object cannot return a Worker's WebSocket to a peer node"
                    );
                    if let Some(HttpResponseWebSocket::Cell(target)) = &response.websocket {
                        accepted = Some(target.clone());
                        // The same object-level check as a local call, so a
                        // caller sees one answer whichever node owns the cell.
                        anyhow::ensure!(upgrade, "TypeError: {WEBSOCKET_WITHOUT_UPGRADE}");
                    }
                    Ok(response)
                })
                .await;
            let activity = completed.activity;
            // A failure after the cell returned a socket discards the response,
            // which is the socket's only owner.
            if let (Err(failure), Some(target)) = (&completed.result, accepted.as_ref()) {
                let reason = match failure {
                    LocalRequestFailure::Handler(error) => error.to_string(),
                    LocalRequestFailure::OutputGate { verdict, .. } => {
                        OutputGateRequestError(*verdict).to_string()
                    }
                };
                websocket::reject_accepted_websocket(&app, target, &reason).await;
            }
            let result = match completed.result {
                Ok(answer) => Ok(answer),
                Err(LocalRequestFailure::Handler(error)) => Err(error),
                Err(LocalRequestFailure::OutputGate { verdict, handler }) => {
                    return ForwardedFetchOutcome::Reply(peer_gate_failure(
                        verdict,
                        handler.as_ref(),
                    ));
                }
            };
            match result {
                Ok(mut worker_response) => {
                    if let Some(HttpResponseWebSocket::Cell(target)) = &worker_response.websocket {
                        let (cell, hibernatable) = celld::js::ws_core_registration(target);
                        let kind = if hibernatable {
                            WebSocketKind::Hibernatable
                        } else {
                            WebSocketKind::Regular
                        };
                        if let Err(error) = app.websocket_opened(cell, target.id, kind).await {
                            let reason = format!("WebSocket core registration failed: {error:#}");
                            websocket::reject_accepted_websocket(&app, target, &reason).await;
                            return ForwardedFetchOutcome::Reply(peer_response(response(
                                StatusCode::SERVICE_UNAVAILABLE,
                                reason,
                            )));
                        }
                    }
                    if let Some(HttpResponseWebSocket::Cell(target)) =
                        worker_response.websocket.take()
                    {
                        abort.disarm();
                        drop(activity);
                        return ForwardedFetchOutcome::WebSocket {
                            target,
                            headers: worker_response.headers,
                        };
                    }
                    let body_active = worker_response.stream.is_some();
                    activity.set_phase("response_body", true, body_active);
                    if let Some(stream) = worker_response.stream.take() {
                        worker_response.stream =
                            Some(local_response_stream(stream, activity, move || {
                                abort.disarm()
                            }));
                    } else {
                        abort.disarm();
                        drop(activity);
                    }
                    reply_without_upgrade(&app, worker_response, preserve_representation_length)
                        .await
                }
                Err(error) => internal_do_worker_error(error),
            }
        }
        Ok(Routed {
            route: Route::Remote { .. },
            ..
        }) => {
            let mut stale = response(StatusCode::CONFLICT, "stale route");
            stale.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
            stale
        }
        Err(RequestError::CapacityExhausted) => {
            let mut stale = response(StatusCode::CONFLICT, "capacity exhausted");
            stale.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
            stale
        }
        Err(error) => response(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("route failed: {error:?}"),
        ),
    };
    ForwardedFetchOutcome::Reply(peer_response(result))
}

async fn internal_abort(request: Request<Incoming>, app: AppHandle, path: String) -> HttpReply {
    let (parts, body) = request.into_parts();
    let body = match collect_limited_body(body, MAX_PEER_CONTROL_BODY_BYTES).await {
        Ok(body) => body,
        Err(error) => return peer_response(body_read_error("abort", error)),
    };
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        &parts.method,
        &path_and_query,
        &parts.headers,
        &body,
        app.peer_auth.source(),
    ) {
        let mut denied = response(error.status(), error.message());
        if matches!(error, peer_auth::VerifyError::WrongTarget) {
            denied.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
        }
        return peer_response(denied);
    }
    if parts.method != hyper::Method::POST {
        return peer_response(response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        ));
    }
    let Some((encoded_scope, encoded_request)) = path
        .strip_prefix("/peer/abort/")
        .and_then(|rest| rest.rsplit_once('/'))
    else {
        return peer_response(response(StatusCode::BAD_REQUEST, "invalid abort target"));
    };
    let scope = match percent_encoding::percent_decode_str(encoded_scope).decode_utf8() {
        Ok(scope) => scope.into_owned(),
        Err(_) => return peer_response(response(StatusCode::BAD_REQUEST, "invalid abort scope")),
    };
    if !celld_logic::cell::valid_cell_scope(&scope) {
        return peer_response(malformed_scope());
    }
    let Some(request_id) = celld::js::parse_request_id(encoded_request) else {
        return peer_response(response(StatusCode::BAD_REQUEST, "invalid request id"));
    };
    let result = match &app.runtime {
        Some(runtime) => {
            // The signed target is the exact node session that received the
            // forwarded fetch. A cancellation must not route the cell again:
            // routing can activate work solely to cancel a request that never
            // arrived, and the request id is already process-wide.
            let phase = app
                .drain_pins
                .cancel_request(request_id, "peer_abort_received");
            if phase.is_none() || phase == Some("handler") {
                runtime.abort_fetch(&scope, request_id);
            }
            response(StatusCode::NO_CONTENT, Bytes::new())
        }
        None => response(StatusCode::SERVICE_UNAVAILABLE, "no cell runtime"),
    };
    peer_response(result)
}

pub(crate) async fn dispatch_forwarded_rpc(
    app: AppHandle,
    scope: String,
    name: Option<String>,
    rpc_method: String,
    args: celld::js::RpcData,
) -> HttpReply {
    let result = match app.request(scope.clone()).await {
        Ok(Routed {
            request,
            route: Route::Local,
        }) => {
            let local_request_id = local_dispatch_request_id(None);
            let local = app.local_request(request, scope.clone(), local_request_id, "local");
            let Some(runtime) = &app.runtime else {
                return peer_response(response(StatusCode::SERVICE_UNAVAILABLE, "no cell runtime"));
            };
            let completed = local
                .run(runtime.rpc(scope, name, rpc_method, args, local_request_id))
                .await;
            match completed.result {
                Ok(outcome) => Ok(outcome.data),
                Err(LocalRequestFailure::Handler(error)) => Err(error),
                Err(LocalRequestFailure::OutputGate { verdict, handler }) => {
                    return peer_gate_failure(verdict, handler.as_ref());
                }
            }
        }
        Ok(Routed {
            route: Route::Remote { .. },
            ..
        }) => {
            let mut stale = response(StatusCode::CONFLICT, "stale route");
            stale.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
            return peer_response(stale);
        }
        Err(error) => Err(anyhow::anyhow!("route failed: {error:?}")),
    };
    match result {
        Ok(celld::js::RpcData::Json(json)) => peer_response(
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(
                    Full::new(Bytes::from(json))
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .expect("RPC JSON response"),
        ),
        Ok(celld::js::RpcData::V8(bytes)) => peer_response(
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/octet-stream")
                .body(
                    Full::new(bytes)
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .expect("RPC clone response"),
        ),
        Err(error) if cell_overload_error(&error) => peer_response(cell_overload_response()),
        Err(error) if retryable_cancel_error(&error) => {
            peer_response(peer_retryable_cancel_response(&error))
        }
        Err(error) => peer_response(response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("RPC failed: {error:#}"),
        )),
    }
}

#[path = "main/peer_tunnel.rs"]
mod peer_tunnel;
#[path = "main/websocket.rs"]
mod websocket;
use websocket::{handle_websocket, outbound_websocket_task, reply_without_upgrade};

async fn handle_ingress(
    request: Request<Incoming>,
    app: AppHandle,
    connection: ConnectionWorkerRequests,
) -> HttpReply {
    if matches!(*request.method(), hyper::Method::GET | hyper::Method::HEAD) {
        // One snapshot for the asset decision and the Worker it may fall
        // into, so a deployment adopted mid-request cannot serve the new
        // generation's index with the old generation's Worker.
        let generation = app.runtime.as_ref().map(|runtime| runtime.generation());
        if let Some(resolver) = generation.as_deref().and_then(Generation::ingress_assets) {
            let path = request.uri().path();
            if !resolver.should_run_worker_first(path) {
                let head = request.method() == hyper::Method::HEAD;
                match resolver
                    .ingress_response(path, request.uri().query(), head, request.headers())
                    .await
                {
                    Ok(Some(response)) => return asset_response(response),
                    Ok(None) if resolver.asset_only() => {
                        return response(StatusCode::NOT_FOUND, "Not found");
                    }
                    Ok(None) => {}
                    Err(error) => {
                        eprintln!("celld asset response failed for {path}: {error:#}");
                        return response(
                            StatusCode::BAD_GATEWAY,
                            "Active deployment asset is unavailable",
                        );
                    }
                }
            }
        }
    }

    let (url, method, body, headers) = match ingress_payload(
        request,
        app.trust_forwarded_headers,
        app.max_request_body_bytes,
    )
    .await
    {
        Ok(payload) => payload,
        Err(response) => return *response,
    };
    let preserve_representation_length = method.eq_ignore_ascii_case("HEAD");
    match app
        .fetch_worker(url, method, body, headers, connection)
        .await
    {
        Ok(worker_response) => {
            reply_without_upgrade(&app, worker_response, preserve_representation_length).await
        }
        Err(error) if request_body_limit_error(&error) => {
            response(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")
        }
        Err(error) if cell_overload_error(&error) => cell_overload_response(),
        Err(error) if retryable_cancel_error(&error) => retryable_cancel_response(&error),
        // A Worker that called a cell whose request routing refused: the
        // refusal, not a failure of the Worker. The sentence is fixed; the
        // error text can carry the Worker's stack.
        Err(error) if routed_refusal_error(&error) => response(
            StatusCode::SERVICE_UNAVAILABLE,
            "{\"error\":\"the request was refused by routing\"}",
        ),
        Err(error) => match error.downcast_ref::<celld::pool::AdmitError>() {
            // Saturation is not a failure of the request. Answering it now
            // lets the caller retry or shed; holding the connection until its
            // own deadline is what a node with no capacity used to do.
            Some(refused @ celld::pool::AdmitError::Refused(_)) => response(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("Worker refused: {refused}"),
            ),
            // A build failure is a fault, not saturation.
            Some(celld::pool::AdmitError::Build(_)) | None => response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Worker failed: {error:#}"),
            ),
        },
    }
}

async fn dispatch_asset_call(app: AppHandle, call: AssetCallReq) {
    let generation = app
        .runtime
        .as_ref()
        .map(|runtime| runtime.generation_by_id(call.generation));
    let response = match generation.as_deref().and_then(|g| g.assets(&call.script)) {
        Some(resolver) => {
            resolver
                .binding_response(&call.url, &call.method, &call.headers)
                .await
        }
        None => Err(anyhow::anyhow!(
            "no asset resolver for script {}",
            call.script
        )),
    };
    let _ = call.reply.send(response);
}

async fn dispatch_service_call(app: AppHandle, call: SvcCallReq) {
    // The target request owns a streamed body once it starts. Keep a fallback
    // guard here as well, so a missing runtime or a cancellation before
    // admission cannot leave the source in the process registry.
    let mut body_guard = call.body_guard;
    let mut reply = call.reply;
    let response = match &app.runtime {
        Some(runtime) => {
            let fetch = runtime.fetch_service(ServiceFetch {
                generation: call.generation,
                script: call.script,
                entrypoint: call.entrypoint,
                url: call.url,
                method: call.method,
                body: call.body,
                headers: call.headers,
                cancel: call.cancel,
            });
            // The caller drops its reply when it goes away, with an abort or
            // when its request ends. Dropping the fetch then aborts the
            // target's request, so its `request.signal` fires.
            celld::asyncrt::select_biased! {
                "a finished call wins a tie with the caller going away";
                response = fetch => response,
                _ = reply.closed() => return,
            }
        }
        None => Err(anyhow::anyhow!("no Worker runtime")),
    };
    if response.is_ok() {
        // A successful response proves that the target installed its request
        // context. Keep an unread tail there until its waitUntil work ends.
        body_guard.disarm();
    }
    let _ = reply.send(response);
}

async fn dispatch_service_rpc(app: AppHandle, call: SvcRpcReq) {
    let response = match &app.runtime {
        Some(runtime) => {
            runtime
                .rpc_service(
                    call.generation,
                    &call.script,
                    call.entrypoint,
                    call.props,
                    call.operation,
                )
                .await
        }
        None => Err(anyhow::anyhow!("no Worker runtime")),
    };
    let _ = call.reply.send(response);
}

async fn dispatch_tail(app: AppHandle, call: celld::js::TailDispatchReq) {
    let response = match &app.runtime {
        Some(runtime) => {
            runtime
                .tail_service(call.generation, &call.script, call.items)
                .await
        }
        None => Err(anyhow::anyhow!("no Worker runtime")),
    };
    let _ = call.reply.send(response);
}

async fn dispatch_queue_batch(app: AppHandle, call: QueueDispatchReq) {
    let QueueDispatchReq {
        scope,
        generation,
        script,
        lease_id,
        leases,
        batch,
    } = call;
    let queue = batch.queue.clone();
    let result = match &app.runtime {
        Some(runtime) => runtime.queue_service(generation, &script, batch).await,
        None => Err(anyhow::anyhow!("no Worker runtime")),
    };
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            let Some(refusal) = celld::js::queue_refusal(&error) else {
                tracing::warn!(%scope, %queue, %script, %error, "Queue dispatch failed; its lease will expire");
                return;
            };
            let action =
                release_refused_batch(app, &scope, &queue, &lease_id, &leases, refusal).await;
            tracing::warn!(
                %scope,
                %queue,
                %script,
                %error,
                ?refusal,
                ?action,
                "Queue batch refused for want of capacity; the action says whether its lease was released or its attempt charged"
            );
            return;
        }
    };
    let outcome = match result.outcome {
        celld::js::QueueOutcome::Ok => "ok",
        celld::js::QueueOutcome::Exception => "exception",
    };
    let body = serde_json::json!({
        "leaseId": lease_id,
        "leases": leases,
        "outcome": outcome,
        "error": result.error,
        "ackAll": result.ack_all,
        "retryBatch": {
            "retry": result.retry_batch.retry,
            "delaySeconds": result.retry_batch.delay_seconds,
        },
        "explicitAcks": result.explicit_acks,
        "retryMessages": result.retry_messages.into_iter().map(|retry| serde_json::json!({
            "msgId": retry.msg_id,
            "delaySeconds": retry.delay_seconds,
        })).collect::<Vec<_>>(),
    });
    let body = celld::js::RequestBody::Bytes(body.to_string().into_bytes().into());
    let (reply, receive) = oneshot::channel();
    dispatch_do_call(
        app,
        DoCallReq {
            request_id: None,
            cancel: None,
            deliver_abort_to_handler: false,
            scope: scope.clone(),
            name: None,
            url: "https://queue.celld.internal/__qSettle".to_string(),
            method: "POST".to_string(),
            body_guard: celld::js::RequestBodyGuard::of(&body),
            body,
            headers: vec![("content-type".to_string(), "application/json".to_string())],
            reply,
            order: None,
            parent: None,
            // The host's own call, not a Worker's: the queue cell's `fetch`
            // answers only calls the host marks, and a Worker holding a stub
            // cannot settle a batch.
            operator_ingress: true,
        },
    )
    .await;
    match receive.await {
        Ok(Ok(response)) if (200..300).contains(&response.status) => {}
        Ok(Ok(response)) => tracing::warn!(
            %scope,
            %queue,
            status = response.status,
            "Queue settlement was refused; its lease will expire"
        ),
        Ok(Err(error)) => tracing::warn!(
            %scope,
            %queue,
            %error,
            "Queue settlement routing failed; its lease will expire"
        ),
        Err(error) => tracing::warn!(
            %scope,
            %queue,
            %error,
            "Queue settlement dispatcher dropped; its lease will expire"
        ),
    }
}

/// Report a refused batch to the queue cell, which decides whether the lease is
/// released without spending an attempt or the attempt is charged.
///
/// The request carries the settlement's own fence, the lease id and every
/// member's identity, sequence and generation, so a report that lost a race
/// with a newer lease clears nothing. A report that fails is logged and the
/// lease is left to expire, which costs the attempt this path exists to save;
/// the message is never dropped.
async fn release_refused_batch(
    app: AppHandle,
    scope: &str,
    queue: &str,
    lease_id: &str,
    leases: &[celld::host_channels::QueueLeaseRef],
    refusal: celld::js::QueueRefusal,
) -> Option<String> {
    let (kind, unfittable) = match refusal {
        celld::js::QueueRefusal::Budget { unfittable } => ("budget", unfittable),
        celld::js::QueueRefusal::Pressure => ("pressure", false),
    };
    let body = serde_json::json!({
        "leaseId": lease_id,
        "leases": leases,
        "kind": kind,
        "unfittable": unfittable,
    });
    let body = celld::js::RequestBody::Bytes(body.to_string().into_bytes().into());
    let (reply, receive) = oneshot::channel();
    dispatch_do_call(
        app,
        DoCallReq {
            request_id: None,
            cancel: None,
            deliver_abort_to_handler: false,
            scope: scope.to_string(),
            name: None,
            url: "https://queue.celld.internal/__qRefuse".to_string(),
            method: "POST".to_string(),
            body_guard: celld::js::RequestBodyGuard::of(&body),
            body,
            headers: vec![("content-type".to_string(), "application/json".to_string())],
            reply,
            order: None,
            parent: None,
            // The host's own call, like the settlement: the queue cell answers
            // only calls the host marks.
            operator_ingress: true,
        },
    )
    .await;
    match receive.await {
        Ok(Ok(response)) if (200..300).contains(&response.status) => Some(
            serde_json::from_slice::<serde_json::Value>(&response.body)
                .ok()
                .and_then(|body| body.get("action")?.as_str().map(str::to_string))
                .unwrap_or_else(|| "release".to_string()),
        ),
        Ok(Ok(response)) => {
            tracing::warn!(
                %scope,
                %queue,
                status = response.status,
                "Queue refusal report was refused; its lease will expire"
            );
            None
        }
        Ok(Err(error)) => {
            tracing::warn!(
                %scope,
                %queue,
                %error,
                "Queue refusal report routing failed; its lease will expire"
            );
            None
        }
        Err(error) => {
            tracing::warn!(
                %scope,
                %queue,
                %error,
                "Queue refusal report dispatcher dropped; its lease will expire"
            );
            None
        }
    }
}

/// The birth registry's holder is asked for a pass now. Fleet-HMAC verified
/// like every internal peer surface.
async fn internal_registry_pass(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let (parts, body) = request.into_parts();
    let body = match collect_limited_body(body, MAX_PEER_CONTROL_BODY_BYTES).await {
        Ok(body) => body,
        Err(error) => return peer_response(body_read_error("registry pass", error)),
    };
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        &parts.method,
        &path_and_query,
        &parts.headers,
        &body,
        app.peer_auth.source(),
    ) {
        return peer_response(response(error.status(), error.message()));
    }
    if parts.method != hyper::Method::POST {
        return peer_response(response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        ));
    }
    let Some(registry) = celld::registry::global() else {
        return peer_response(response(StatusCode::NOT_FOUND, "no registry"));
    };
    registry.request_pass_here();
    peer_response(response(StatusCode::OK, "{\"ok\":true}"))
}

/// The registry's holder says it wrote a root that names new deltas. A hint
/// that makes this node load them early; fleet-HMAC verified like every
/// internal peer surface.
async fn internal_registry_root(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let (parts, body) = request.into_parts();
    let body = match collect_limited_body(body, MAX_PEER_CONTROL_BODY_BYTES).await {
        Ok(body) => body,
        Err(error) => return peer_response(body_read_error("registry root", error)),
    };
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        &parts.method,
        &path_and_query,
        &parts.headers,
        &body,
        app.peer_auth.source(),
    ) {
        return peer_response(response(error.status(), error.message()));
    }
    if parts.method != hyper::Method::POST {
        return peer_response(response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        ));
    }
    let Some(registry) = celld::registry::global() else {
        return peer_response(response(StatusCode::NOT_FOUND, "no registry"));
    };
    if !registry.on_push(&body) {
        return peer_response(response(StatusCode::BAD_REQUEST, "not a root push"));
    }
    peer_response(response(StatusCode::OK, "{\"ok\":true}"))
}

/// The registry's debug routes, which exist only with
/// `CELLD_REGISTRY_DEBUG_API=1`.
async fn internal_registry_debug(request: Request<Incoming>, path: String) -> HttpReply {
    let Some(registry) = celld::registry::global() else {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "{\"error\":\"no registry\"}",
        );
    };
    let method = request.method().to_string();
    let query: std::collections::BTreeMap<String, String> = request
        .uri()
        .query()
        .map(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default();
    let body = match collect_limited_body(request.into_body(), MAX_PEER_PROTOCOL_BODY_BYTES).await {
        Ok(body) if body.is_empty() => serde_json::Value::Null,
        Ok(body) => match serde_json::from_slice(&body) {
            Ok(body) => body,
            Err(_) => {
                return response(
                    StatusCode::BAD_REQUEST,
                    "{\"error\":\"the body is not JSON\"}",
                )
            }
        },
        Err(error) => return body_read_error("registry", error),
    };
    match celld::registry_api::serve(&registry, &method, &path, &query, &body).await {
        Some((status, text)) => {
            response(StatusCode::from_u16(status).unwrap_or(StatusCode::OK), text)
        }
        None => response(StatusCode::NOT_FOUND, "{\"error\":\"not_found\"}"),
    }
}

/// A node outside the birth registry's writer rule (the flag is off, or it has bucket
/// durability) raises the registry's gate number, when the bucket has a registry root,
/// before it does any per-cell work, once its own lease, matched by generation, says
/// it is outside the rule: a seed that started before the lease cannot then open the
/// gate over this node's writes. Claims, own-record writes and per-cell object
/// writes wait for it (`registry_seed::hold`) from the start; every failure is
/// retried with a growing pause and nothing falls through. The root is read after the
/// lease is visible, since a registry node may have created one meanwhile; with none
/// nothing is written and the hold is released.
///
/// A lapsed lease fences the process (it halts), so the lease is never taken again
/// within one process and the gate needs closing only here.
async fn close_registry_gate(ownership: &Arc<celld::ownership_store::BucketOwnership>, node: &str) {
    let hold = celld::registry_seed::hold();
    if !hold.is_pending() {
        return;
    }
    let bucket = ownership.bucket_client();
    let Some(generation) = ownership.process_generation().map(str::to_owned) else {
        eprintln!("celld: the node lease has no generation; the registry gate stays closed");
        return;
    };
    let lease_key = format!("nodes/{node}.json");
    let gate = celld::registry_seed::close_until_done(
        hold,
        {
            let (bucket, key, generation) = (bucket.clone(), lease_key, generation);
            move || {
                let (bucket, key, generation) = (bucket.clone(), key.clone(), generation.clone());
                Box::pin(async move {
                    match bucket.get(&key).await {
                        Ok(Some((body, _))) => celld::registry_seed::lease_shows_gate_closed(
                            &body,
                            &generation,
                            celld::ownership_store::now_ms(),
                        ),
                        _ => false,
                    }
                })
            }
        },
        {
            let bucket = bucket.clone();
            move || {
                let bucket = bucket.clone();
                Box::pin(async move {
                    celld::registry_seed::close_gate(bucket.store.as_ref(), &bucket.prefix).await
                })
            }
        },
        std::time::Duration::from_millis(200),
    )
    .await;
    let gate = match gate {
        Ok(gate) => gate,
        // Not a failure to retry: the node is outside the rule and the registry
        // says no. Exit so the supervisor sees the misconfiguration.
        Err(refused) => {
            eprintln!("celld: {refused}");
            std::process::exit(1);
        }
    };
    if let Some(gate) = gate {
        tracing::info!(
            event = "registry_gate_closed",
            gate,
            "this node is outside the birth registry's writer rule: the gate is closed"
        );
    }
}

async fn internal_probe(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let (parts, body) = request.into_parts();
    // The probe skips the operator-token gate, so an unsigned caller reaches
    // this handler. It takes a GET with no body and reads nothing: a caller
    // that streams a body slowly must not hold a task open before the
    // signature is checked.
    if parts.method != hyper::Method::GET {
        return peer_response(response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        ));
    }
    if !hyper::body::Body::is_end_stream(&body) {
        return peer_response(response(
            StatusCode::BAD_REQUEST,
            "the probe takes no request body",
        ));
    }
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        &parts.method,
        &path_and_query,
        &parts.headers,
        &[],
        app.peer_auth.source(),
    ) {
        return peer_response(response(error.status(), error.message()));
    }
    let Some(challenge) = parts
        .headers
        .get("x-cells-probe-challenge")
        .and_then(|value| value.to_str().ok())
    else {
        return peer_response(response(StatusCode::BAD_REQUEST, "missing probe challenge"));
    };
    match celld::peer_probe::respond(app.peer_auth.source(), &app.advertise, challenge) {
        Ok(probe) => match serde_json::to_vec(&probe) {
            Ok(body) => peer_response(response(StatusCode::OK, body)),
            Err(_) => peer_response(response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "encode probe response",
            )),
        },
        Err(_) => peer_response(response(StatusCode::BAD_REQUEST, "invalid probe challenge")),
    }
}

/// Adopt one released cell for a terminating peer. A successful response
/// proves that this node acquired the next ownership epoch. The restored
/// runtime remains dormant until real traffic needs it. If another peer won
/// the race, the response identifies that current owner.
async fn internal_handoff(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    if app.is_draining() {
        return peer_response(response(
            StatusCode::SERVICE_UNAVAILABLE,
            "{\"ok\":false,\"draining\":true}",
        ));
    }
    let (parts, body) = request.into_parts();
    let body = match collect_limited_body(body, MAX_PEER_CONTROL_BODY_BYTES).await {
        Ok(body) => body,
        Err(error) => return peer_response(body_read_error("handoff", error)),
    };
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        &parts.method,
        &path_and_query,
        &parts.headers,
        &body,
        app.peer_auth.source(),
    ) {
        return peer_response(response(error.status(), error.message()));
    }
    if parts.method != hyper::Method::POST {
        return peer_response(response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        ));
    }
    let request: HandoffRequest = match serde_json::from_slice::<HandoffRequest>(&body) {
        Ok(request) if !request.cell.is_empty() && request.released_epoch > 0 => request,
        Ok(_) => {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                "invalid handoff cell or epoch",
            ));
        }
        Err(error) => {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                format!("invalid handoff JSON: {error}"),
            ));
        }
    };
    let mut attempt = app
        .accept_handoff(request.cell.clone(), request.released_epoch)
        .await;
    // Concurrent traffic commonly leaves this successor with a cached route
    // to the donor. The signed release says that exact generation is stale.
    // Retire it and resolve the owner record again; otherwise the successor
    // redirects the donor back to itself forever and no cell is adopted.
    if let Ok(HandoffAttempt::CurrentOwner(owner)) = &attempt {
        if owner.epoch <= request.released_epoch {
            app.invalidate_remote(request.cell.clone(), owner.node.clone(), owner.epoch)
                .await;
            attempt = app
                .accept_handoff(request.cell.clone(), request.released_epoch)
                .await;
        }
    }
    let (status, result) = match attempt {
        Ok(HandoffAttempt::Accepted(owner)) if owner.epoch > request.released_epoch => (
            StatusCode::OK,
            HandoffResponse {
                node: owner.node,
                addr: owner.addr,
                epoch: owner.epoch,
                peer_protocol: owner.peer_protocol,
                published: true,
            },
        ),
        Ok(HandoffAttempt::CurrentOwner(owner)) => (
            StatusCode::CONFLICT,
            HandoffResponse {
                node: owner.node,
                addr: owner.addr,
                epoch: owner.epoch,
                peer_protocol: owner.peer_protocol,
                published: false,
            },
        ),
        Ok(HandoffAttempt::Accepted(_)) | Ok(HandoffAttempt::Refused) | Err(_) => {
            return peer_response(response(
                StatusCode::SERVICE_UNAVAILABLE,
                "handoff capacity unavailable",
            ));
        }
    };
    match serde_json::to_vec(&result) {
        Ok(body) => peer_response(response(status, body)),
        Err(_) => peer_response(response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "encode handoff response",
        )),
    }
}

/// The log tier's follower endpoints (crate::node_log): append fsyncs
/// entries and answers the ack-all vote, seal persists the fence mark
/// before replying, tail hands recovery the held fragment. Fleet-HMAC
/// verified like every internal peer surface.
async fn internal_log(request: Request<Incoming>, app: AppHandle, path: String) -> HttpReply {
    let Some(follower) = app.follower.clone() else {
        return peer_response(response(StatusCode::NOT_FOUND, "no follower store"));
    };
    let entered = celld::asyncrt::mono_us();
    let (mut parts, body) = request.into_parts();
    let body_limit = if path == INTERNAL_LOG_APPEND_PATH {
        // An append includes the LTX bytes from an application transaction,
        // so it needs the same allowance as other application-data routes.
        MAX_PEER_FORWARD_BODY_BYTES
    } else {
        MAX_PEER_CONTROL_BODY_BYTES
    };
    let body = match collect_limited_body(body, body_limit).await {
        Ok(body) => body,
        Err(error) => return peer_response(body_read_error("log", error)),
    };
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        &parts.method,
        &path_and_query,
        &parts.headers,
        &body,
        app.peer_auth.source(),
    ) {
        return peer_response(response(error.status(), error.message()));
    }
    if parts.method != hyper::Method::POST {
        return peer_response(response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        ));
    }
    if path == "/peer/log/stream" {
        // The ordered append stream (the ordered-transport design):
        // the handshake is fleet-HMAC verified above like every log route,
        // the 101 carries the response auth the leader validates before it
        // upgrades, and the upgraded duplex is served by one reader so
        // apply order equals arrival order.
        let Some(upgrade) = parts.extensions.remove::<hyper::upgrade::OnUpgrade>() else {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                "stream requires an upgradable connection",
            ));
        };
        let store = follower.clone();
        celld::asyncrt::spawn(async move {
            match upgrade.await {
                Ok(upgraded) => {
                    let io = TokioIo::new(upgraded);
                    if let Err(error) = celld::node_log::serve_log_stream(io, store).await {
                        tracing::debug!(%error, "log stream ended");
                    }
                }
                Err(error) => tracing::debug!(%error, "log stream upgrade failed"),
            }
        })
        .detach();
        let mut reply = response(StatusCode::SWITCHING_PROTOCOLS, "");
        reply.headers_mut().insert(
            hyper::header::UPGRADE,
            hyper::header::HeaderValue::from_static("celld-log-stream"),
        );
        reply.headers_mut().insert(
            hyper::header::CONNECTION,
            hyper::header::HeaderValue::from_static("upgrade"),
        );
        return peer_response(reply);
    }
    let result: anyhow::Result<Vec<u8>> = match path.as_str() {
        // The append body and the tail response are binary — the entries
        // dominate both — while every control message stays JSON.
        INTERNAL_LOG_APPEND_PATH => match celld::node_log::decode_append(&body) {
            Ok(req) => {
                let collected = celld::asyncrt::mono_us();
                let resp = follower.append(req).await;
                tracing::info!(
                    event = "log_append_router",
                    collect_ms = collected.saturating_sub(entered) / 1000,
                    append_ms = (celld::asyncrt::mono_us() - collected) / 1000,
                    body_len = body.len(),
                    "append routed"
                );
                serde_json::to_vec(&resp).map_err(Into::into)
            }
            Err(error) => Err(error),
        },
        "/peer/log/seal" => match serde_json::from_slice::<celld::node_log::SealReq>(&body) {
            Ok(req) => match follower.seal(&req).await {
                Ok(resp) => serde_json::to_vec(&resp).map_err(Into::into),
                Err(error) => Err(error),
            },
            Err(error) => Err(error.into()),
        },
        "/peer/log/tail" => match serde_json::from_slice::<celld::node_log::TailWireReq>(&body) {
            Ok(req) => match follower.tail(&req.request).await {
                Ok(response) => req.encode_response(&response),
                Err(error) => Err(error),
            },
            Err(error) => Err(error.into()),
        },
        _ => Err(anyhow::anyhow!("unknown log endpoint")),
    };
    match result {
        Ok(body) => peer_response(response(StatusCode::OK, body)),
        Err(error) => peer_response(response(StatusCode::BAD_REQUEST, format!("{error:#}"))),
    }
}

async fn handle_public(
    request: Request<Incoming>,
    app: AppHandle,
    connection: ConnectionWorkerRequests,
) -> Result<HttpReply, Infallible> {
    let path = request.uri().path().to_string();
    let draining = app.is_draining();
    let _public_admission = if path == "/.well-known/celld/health" {
        None
    } else {
        let Some(admission) = app.admit_public() else {
            let mut refused = response(
                StatusCode::SERVICE_UNAVAILABLE,
                "{\"ok\":false,\"draining\":true}",
            );
            refused.headers_mut().insert(
                hyper::header::RETRY_AFTER,
                hyper::header::HeaderValue::from_static("1"),
            );
            refused.headers_mut().insert(
                hyper::header::CONNECTION,
                hyper::header::HeaderValue::from_static("close"),
            );
            return Ok(refused);
        };
        Some(admission)
    };
    if path != "/.well-known/celld/health"
        && app.runtime.is_some()
        && fastwebsockets::upgrade::is_upgrade_request(&request)
    {
        return Ok(handle_websocket(request, app).await);
    }
    let mut result = match path.as_str() {
        "/.well-known/celld/health"
            if !app.is_draining() && app.fleet_ready() && app.healthy().await =>
        {
            response(StatusCode::OK, "{\"ok\":true}")
        }
        "/.well-known/celld/health" => response(StatusCode::SERVICE_UNAVAILABLE, "{\"ok\":false}"),
        _ if app.runtime.is_some() => handle_ingress(request, app, connection).await,
        _ => response(StatusCode::NOT_FOUND, "{\"error\":\"not_found\"}"),
    };
    if draining {
        result.headers_mut().insert(
            hyper::header::CONNECTION,
            hyper::header::HeaderValue::from_static("close"),
        );
    }
    Ok(result)
}

/// The scrape answer. Without the actor's gauges the node cannot say what it
/// holds, so it answers 503 rather than a body of zeroes.
fn metrics_reply(counts: Option<celld::metrics::Counts>) -> HttpReply {
    let Some(counts) = counts else {
        let mut reply = response(StatusCode::SERVICE_UNAVAILABLE, "actor stopped\n");
        reply.headers_mut().insert(
            hyper::header::CONTENT_TYPE,
            hyper::header::HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        return reply;
    };
    let mut reply = response(StatusCode::OK, celld::metrics::render(counts));
    reply.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static(celld::metrics::CONTENT_TYPE),
    );
    reply
}

async fn handle_internal(
    request: Request<Incoming>,
    app: AppHandle,
    shutdown: mpsc::UnboundedSender<ShutdownMode>,
) -> Result<HttpReply, Infallible> {
    let path = request.uri().path().to_string();
    let draining = app.is_draining();
    let cell_scope = path.strip_prefix("/cell/");
    let evict_scope = path.strip_prefix("/evict/");
    let result = match path.as_str() {
        "/peer/probe" => internal_probe(request, app).await,
        "/peer/handoff" => internal_handoff(request, app).await,
        "/peer/registry/pass" if celld::registry::global().is_some() => {
            internal_registry_pass(request, app).await
        }
        "/peer/registry/root" if celld::registry::global().is_some() => {
            internal_registry_root(request, app).await
        }
        _ if path.starts_with("/__registry/") && celld::registry_api::enabled() => {
            internal_registry_debug(request, path.clone()).await
        }
        _ if path.starts_with("/peer/log/") => internal_log(request, app, path.clone()).await,
        "/state" => response(StatusCode::OK, app.snapshot().await),
        "/metrics" => metrics_reply(app.counts().await),
        "/state/step0" => response(
            StatusCode::OK,
            celld::claim_provenance::step0_json().to_string(),
        ),
        "/reload" if request.method() != hyper::Method::POST => {
            response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed")
        }
        "/reload" => internal_reload(app).await,
        "/invoke" if request.method() != hyper::Method::POST => {
            response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed")
        }
        "/invoke" => internal_invoke(request, app).await,
        "/email/inbound" if request.method() != hyper::Method::POST => {
            response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed")
        }
        "/email/inbound" => internal_email_inbound(request, app).await,
        "/rebalance/pause" | "/rebalance/resume" if request.method() != hyper::Method::POST => {
            response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed")
        }
        "/rebalance/pause" | "/rebalance/resume" => {
            internal_rebalance_switch(path == "/rebalance/pause")
        }
        "/shutdown" if request.method() != hyper::Method::POST => {
            response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed")
        }
        "/shutdown" => {
            let preserve_ownership = request
                .uri()
                .query()
                .is_some_and(|query| query.split('&').any(|part| part == "handoff=preserve"));
            let mode = if preserve_ownership {
                ShutdownMode::Preserve
            } else {
                ShutdownMode::Handoff
            };
            let _ = shutdown.send(mode);
            response(StatusCode::OK, "{\"ok\":true}")
        }
        _ if path.starts_with("/peer/abort/") && app.runtime.is_some() => {
            internal_abort(request, app, path).await
        }
        "/peer/tunnel" if app.runtime.is_some() => {
            if peer_tunnel::is_tunnel_request(&request) {
                peer_tunnel::accept(request, app)
            } else {
                peer_response(response(
                    StatusCode::BAD_REQUEST,
                    "tunnel establishment must upgrade",
                ))
            }
        }
        // The operator CLIs' way in (`celld d1`, queues, workflows), with the
        // fleet authentication on top of the operator token. A runtime class
        // holds application data and answers an operator protocol — arbitrary
        // SQL for D1 — so a request must be signed to reach it. It is one
        // route rather than one per class on purpose: a class added to
        // `RESERVED_CLASSES` inherits the entrance and its refusal.
        _ if path.starts_with("/runtime/") && app.runtime.is_some() => {
            let scope = path
                .strip_prefix("/runtime/")
                .expect("matched the prefix")
                .to_string();
            if !celld_logic::cell::valid_cell_scope(&scope) {
                return Ok(peer_response(malformed_scope()));
            }
            // This route serves the reserved classes and nothing else. Without
            // the check, a signed request could drive a user's Durable Object
            // through a route whose only contract is an operator protocol.
            if !celld::deploy::is_reserved_scope(&scope) {
                return Ok(peer_response(response(
                    StatusCode::FORBIDDEN,
                    "{\"error\":\"only a runtime class is served on /runtime/\"}",
                )));
            }
            let operator_query = request.uri().query().map(str::to_owned);
            let method = request.method().clone();
            let path_and_query = request
                .uri()
                .path_and_query()
                .map_or_else(|| request.uri().path().to_string(), ToString::to_string);
            let request_headers = request.headers().clone();
            let body = match collect_limited_body(request.into_body(), MAX_PEER_PROTOCOL_BODY_BYTES)
                .await
            {
                Ok(body) => body,
                Err(error) => return Ok(peer_response(body_read_error("operator cell", error))),
            };
            if let Err(error) = app.peer_auth.verify(
                &method,
                &path_and_query,
                &request_headers,
                &body,
                app.peer_auth.source(),
            ) {
                return Ok(peer_response(response(error.status(), error.message())));
            }
            let mut name = None;
            for (key, value) in url::form_urlencoded::parse(
                operator_query.as_deref().unwrap_or_default().as_bytes(),
            ) {
                if key != "name" || name.is_some() || value.is_empty() {
                    return Ok(peer_response(response(
                        StatusCode::BAD_REQUEST,
                        "{\"error\":\"invalid operator query\"}",
                    )));
                }
                name = Some(value.into_owned());
            }
            // A Queue needs its name before its constructor chooses a
            // consumer. The runtime also proves that this name hashes to the
            // requested scope before it exposes the identity to JavaScript.
            dispatch_cell_fetch(
                &app,
                scope,
                name,
                "http://cell/".to_string(),
                "POST".to_string(),
                celld::js::RequestBody::Bytes(body),
                vec![("content-type".to_string(), "application/json".to_string())],
            )
            .await
        }
        _ if cell_scope.is_some() => {
            let cell = cell_scope.expect("checked prefix");
            if !celld_logic::cell::valid_cell_scope(cell) {
                malformed_scope()
            } else {
                let cell = cell.to_string();
                match app.request(cell.clone()).await {
                Ok(Routed {
                    request,
                    route: Route::Local,
                }) => {
                    let _activity = app.activity(request, cell.clone());
                    response(
                        StatusCode::OK,
                        format!("{{\"route\":\"local\",\"cell\":{cell:?}}}"),
                    )
                }
                Ok(Routed {
                    route:
                        Route::Remote {
                            node,
                            addr,
                            epoch,
                            peer_protocol,
                        },
                    ..
                }) => response(
                    StatusCode::TEMPORARY_REDIRECT,
                    format!(
                        "{{\"route\":\"remote\",\"node\":{node:?},\"addr\":{addr:?},\"epoch\":{epoch},\"peer_protocol\":{peer_protocol}}}"
                    ),
                ),
                    Err(error) => response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("{{\"error\":\"{error:?}\"}}"),
                    ),
                }
            }
        }
        _ if evict_scope.is_some() => {
            let cell = evict_scope.expect("checked prefix");
            if !celld_logic::cell::valid_cell_scope(cell) {
                malformed_scope()
            } else {
                eviction_response(app.evict(cell.to_string()).await)
            }
        }
        _ => response(StatusCode::NOT_FOUND, "{\"error\":\"not_found\"}"),
    };
    // Close the connection behind any response sent while draining, so
    // keep-alive clients reconnect to a healthy node and the drain loop
    // can finish. A request that raced the drain flag converges on its
    // next request, which hits the gate above.
    let mut result = result;
    // A 101 is exempt: `Connection: close` on it breaks the upgrade, and a
    // tunnel establishment during a drain is exactly how a draining owner
    // keeps serving the calls its handoff has not yet moved. The upgraded
    // connection leaves keep-alive rotation on its own when the call ends.
    if draining && result.status() != StatusCode::SWITCHING_PROTOCOLS {
        result.headers_mut().insert(
            hyper::header::CONNECTION,
            hyper::header::HeaderValue::from_static("close"),
        );
    }
    Ok(result)
}

fn eviction_response(result: Result<EvictSuccess, EvictError>) -> HttpReply {
    let Err(error) = result else {
        return response(StatusCode::OK, r#"{"ok":true}"#);
    };
    let status = match error {
        EvictError::Refused(EvictRefusal::NodeUnavailable | EvictRefusal::ConcurrencyLimit)
        | EvictError::Failed(EvictFailure::ActorUnavailable) => StatusCode::SERVICE_UNAVAILABLE,
        EvictError::Refused(_) | EvictError::Cancelled(_) => StatusCode::CONFLICT,
        EvictError::Failed(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    response(
        status,
        serde_json::json!({
            "ok": false,
            "error": { "kind": error.kind(), "reason": error.reason() }
        })
        .to_string(),
    )
}

#[derive(Clone, Copy)]
enum HttpSurface {
    Public,
    Internal,
    Recovery,
}

impl HttpSurface {
    fn name(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Internal => "internal",
            Self::Recovery => "recovery",
        }
    }

    fn listener(self, path: &str) -> celld::metrics::Listener {
        match self {
            Self::Public => celld::metrics::Listener::Public,
            Self::Internal => celld::metrics::Listener::internal(path),
            Self::Recovery => celld::metrics::Listener::internal(path),
        }
    }
}

struct ShutdownConnection {
    stream: tokio::net::TcpStream,
    surface: HttpSurface,
    received: oneshot::Sender<()>,
}

fn spawn_shutdown_acceptor(
    listener: tokio::net::TcpListener,
    surface: HttpSurface,
    connections: mpsc::Sender<ShutdownConnection>,
) {
    // Shutdown selects finish whenever a timer, request, or actor message
    // wins. Keep each listener's accept and retry waits in one task so those
    // unrelated events cannot cancel a wait or reset its retry delay.
    tokio::spawn(async move {
        let mut retry_delay = SHUTDOWN_ACCEPT_RETRY_INITIAL;
        let mut recovering = false;
        loop {
            let accepted = listener.accept().await;
            match accepted {
                Ok((stream, _)) => {
                    if recovering {
                        tracing::info!(
                            event = "shutdown_accept_recovered",
                            surface = surface.name(),
                            "accepted {} connection after a shutdown accept error",
                            surface.name()
                        );
                    }
                    let (received, wait_until_received) = oneshot::channel();
                    let connection = ShutdownConnection {
                        stream,
                        surface,
                        received,
                    };
                    if connections.send(connection).await.is_err() {
                        return;
                    }
                    let _ = wait_until_received.await;
                    retry_delay = SHUTDOWN_ACCEPT_RETRY_INITIAL;
                    recovering = false;
                }
                Err(error) => {
                    tracing::warn!(
                        event = "shutdown_accept_failed",
                        surface = surface.name(),
                        retry_ms = retry_delay.as_millis(),
                        %error,
                        "could not accept {} connection during shutdown; retrying",
                        surface.name()
                    );
                    recovering = true;
                    tokio::time::sleep(retry_delay).await;
                    retry_delay = retry_delay.saturating_mul(2).min(SHUTDOWN_ACCEPT_RETRY_MAX);
                }
            }
        }
    });
}

/// Refuse a request to the internal listener that lacks the operator token.
///
/// It runs ahead of routing, body collection, upgrades and signature checks,
/// so an unknown path answers 401 as a known one does, and an unauthenticated
/// caller reaches no handler and spends no replay-cache entry. Both the
/// internal surface and the recovery-time surface are gated. The public
/// listener is never gated: it serves the Worker and the health endpoint.
fn operator_gate(
    surface: HttpSurface,
    probe: bool,
    token: &celld::operator_token::OperatorToken,
    headers: &mut hyper::HeaderMap,
) -> Option<HttpReply> {
    if matches!(surface, HttpSurface::Public) {
        return None;
    }
    // The signed probe is how a client that holds the token checks that an
    // address still belongs to the node before it sends the token there. The
    // handler demands the fleet signature and answers with nothing secret.
    if matches!(surface, HttpSurface::Internal) && probe {
        return None;
    }
    if token.authorizes(headers) {
        // The credential is for this gate only: the headers can be forwarded
        // to a cell, here or on a remote owner, so the token must not travel
        // with them.
        headers.remove(hyper::header::AUTHORIZATION);
        return None;
    }
    let mut refusal = response(
        StatusCode::UNAUTHORIZED,
        "{\"error\":\"operator token required\"}",
    );
    refusal.headers_mut().insert(
        hyper::header::WWW_AUTHENTICATE,
        hyper::header::HeaderValue::from_static("Bearer"),
    );
    // The request body is never read, so do not keep the connection for it.
    refusal.headers_mut().insert(
        hyper::header::CONNECTION,
        hyper::header::HeaderValue::from_static("close"),
    );
    Some(peer_response(refusal))
}

/// Whether the route-scoped inbound email token opens this request: only the
/// inbound route (`/email/inbound`) on the internal listener, and only with
/// that token. Any
/// other path falls through to the operator gate, so the token opens nothing
/// else. As with the operator token, the credential does not travel on.
fn email_inbound_gate(
    surface: HttpSurface,
    inbound_route: bool,
    token: Option<&celld::operator_token::OperatorToken>,
    headers: &mut hyper::HeaderMap,
) -> bool {
    let opens = matches!(surface, HttpSurface::Internal)
        && inbound_route
        && token.is_some_and(|token| token.authorizes(headers));
    if opens {
        headers.remove(hyper::header::AUTHORIZATION);
    }
    opens
}

fn serve_http_connection(
    stream: tokio::net::TcpStream,
    surface: HttpSurface,
    app: AppHandle,
    shutdown: mpsc::UnboundedSender<ShutdownMode>,
    mut connection_drain: watch::Receiver<bool>,
    connection_grace: std::time::Duration,
) -> ConnectionFuture {
    // Nagle + delayed-ACK stalls small request/response exchanges by tens
    // of milliseconds; the log tier's append acks measured it directly (a
    // ~70 ms floor on a sub-millisecond VPC path). Responses must leave
    // when written, on every surface.
    let _ = stream.set_nodelay(true);
    // The number of the descriptor, not a duplicate of it: every connection would
    // hold a second descriptor for an option that only an upgrade needs.
    #[cfg(target_os = "linux")]
    let socket_fd = std::os::fd::AsRawFd::as_raw_fd(&stream);
    Box::pin(async move {
        let peer = stream.peer_addr().ok();
        // Serve on the runtime, not on this task. `main` drives its loop with
        // `block_on`, so serving there put every connection on one core.
        // Awaiting the spawned task keeps shutdown tracking unchanged.
        let served = tokio::spawn(async move {
            let connection_requests = ConnectionWorkerRequests::default();
            let service_requests = connection_requests.clone();
            let service = service_fn(move |request| {
                // A connection that is about to carry a WebSocket, or a peer
                // tunnel, keeps a short send queue, so that a peer that reads
                // slowly can be told from one that reads nothing.
                #[cfg(target_os = "linux")]
                if request.headers().contains_key(hyper::header::UPGRADE) {
                    // SAFETY: the service runs inside the connection future,
                    // which owns the stream that `socket_fd` names, so the
                    // descriptor is open for the whole call.
                    celld::tcp_unsent::limit_unsent_bytes(&unsafe {
                        std::os::fd::BorrowedFd::borrow_raw(socket_fd)
                    });
                }
                let app = app.clone();
                let shutdown = shutdown.clone();
                let service_requests = service_requests.clone();
                let listener = surface.listener(request.uri().path());
                celld::metrics::observe(listener, async move {
                    let mut request = request;
                    let probe = request.uri().path() == "/peer/probe";
                    let inbound_route = request.uri().path() == "/email/inbound";
                    let scoped = email_inbound_gate(
                        surface,
                        inbound_route,
                        app.email_inbound_token.as_ref(),
                        request.headers_mut(),
                    );
                    if !scoped {
                        if let Some(refusal) = operator_gate(
                            surface,
                            probe,
                            &app.operator_token,
                            request.headers_mut(),
                        ) {
                            return Ok(refusal);
                        }
                    }
                    match surface {
                        HttpSurface::Public => handle_public(request, app, service_requests).await,
                        HttpSurface::Internal => handle_internal(request, app, shutdown).await,
                        HttpSurface::Recovery => {
                            let path = request.uri().path().to_string();
                            Ok(match path.as_str() {
                                "/peer/log/seal" | "/peer/log/tail" => {
                                    internal_log(request, app, path).await
                                }
                                _ => response(
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    "predecessor recovery in progress",
                                ),
                            })
                        }
                    }
                })
            });
            let connection = http1::Builder::new()
                // Reclaim a connection that never sends a complete request
                // head. The timeout also bounds an idle keep-alive waiting
                // for its next request.
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(std::time::Duration::from_secs(30))
                .serve_connection(TokioIo::new(stream), service)
                .with_upgrades();
            tokio::pin!(connection);
            let result = celld::asyncrt::select! {
                result = &mut connection => Some(result),
                _ = connection_drain.changed() => {
                    connection.as_mut().graceful_shutdown();
                    tokio::time::timeout(connection_grace, &mut connection)
                        .await
                        .ok()
                }
            };
            connection_requests.abort_all();
            match result {
                Some(Err(error)) => record_connection_error(&error, surface, peer),
                None => tracing::warn!(
                    event = "connection_drain_forced",
                    grace_ms = connection_grace.as_millis(),
                    "forced an HTTP connection closed after its graceful drain"
                ),
                Some(Ok(())) => {}
            }
        });
        let _ = served.await;
    })
}

/// The members the operator declared permanently gone for this boot's
/// recovery: `CELLD_RECOVERY_GONE_MEMBERS`.
fn declared_gone_members() -> anyhow::Result<std::collections::BTreeSet<String>> {
    match celld::env_vars::value("CELLD_RECOVERY_GONE_MEMBERS")? {
        Some(value) => celld::node_log::parse_declared_gone(&value),
        None => Ok(Default::default()),
    }
}

/// Serve the surviving follower disks before recovering this node's own
/// predecessor. After a correlated restart, every predecessor can need a
/// fragment on another restarting node. Waiting to accept until recovery
/// finishes makes those intact disks look lost and seals out acked writes.
/// Only authenticated seal and tail requests run here: the actor has no
/// lease yet, so neither application work nor new log appends can run.
async fn recover_with_follower_listener(
    listener: &tokio::net::TcpListener,
    app: AppHandle,
    recovery: impl std::future::Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let (drain_tx, drain_rx) = watch::channel(false);
    let (shutdown_tx, _shutdown_rx) = mpsc::unbounded_channel();
    let mut connections: FuturesUnordered<ConnectionFuture> = FuturesUnordered::new();
    tokio::pin!(recovery);
    let result = loop {
        celld::asyncrt::select! {
            result = &mut recovery => break result,
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _)) => connections.push(serve_http_connection(
                        stream,
                        HttpSurface::Recovery,
                        app.clone(),
                        shutdown_tx.clone(),
                        drain_rx.clone(),
                        CONNECTION_DRAIN_GRACE,
                    )),
                    Err(error) => break Err(error.into()),
                }
            }
            Some(()) = connections.next(), if !connections.is_empty() => {}
        }
    };
    // Retire the recovery-only keep-alives on either outcome, so no stale
    // service survives into normal operation or an unsuccessful boot.
    let _ = drain_tx.send(true);
    while connections.next().await.is_some() {}
    result
}

/// Publish this boot's address and recover its predecessor, serving the
/// follower disks the whole time: the publish can retry for as long as the
/// boot ladder, and a peer that is recovering needs this node's seal and tail
/// answers throughout, not only after the publish lands.
async fn publish_then_recover(
    listener: &tokio::net::TcpListener,
    app: AppHandle,
    publish: impl std::future::Future<Output = anyhow::Result<()>>,
    recover: impl std::future::Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    recover_with_follower_listener(listener, app, async {
        publish.await?;
        recover.await
    })
    .await
}
#[path = "main/cli.rs"]
mod cli;
use cli::{action_from_process, print_help, Action};

fn node_bucket(
    settings: &cli::Settings,
    managed: Option<&celld::control_plane::ManagedStorageConfig>,
    lease: bool,
) -> anyhow::Result<celld::bucket::Bucket> {
    if let Some(database) = &settings.dev_store {
        anyhow::ensure!(
            managed.is_none(),
            "a development node cannot use managed storage"
        );
        return celld::dev::open_local_bucket(database);
    }
    let bucket = settings
        .bucket
        .as_deref()
        .context("the node has no fleet bucket")?;
    if lease {
        fleet::lease_bucket_client_with_credentials(
            bucket,
            settings.endpoint.as_deref(),
            &settings.region,
            managed,
        )
    } else {
        fleet::bucket_client_with_credentials(
            bucket,
            settings.endpoint.as_deref(),
            &settings.region,
            managed,
        )
    }
}

/// The shutdown handoff parks the successor dormant, so the batch does not
/// start restore work there. The fleet drain token also admits one donor at a
/// time. Keep enough ownership operations in flight to overlap object-store
/// latency: a width of 8 evacuated only about 110 cells inside the default
/// 40-second process deadline.
const DEFAULT_MAX_CONCURRENT_RELEASES: usize = 128;
/// The actor refreshes the counts a node lease publishes once per sample.
const LOAD_SAMPLE_PERIOD: std::time::Duration = std::time::Duration::from_secs(1);
/// How often a node with balancing off samples the fleet leases for the
/// bucket-format gate: the balancing default, one shared fleet sample.
const FORMAT_GATE_SAMPLE_MS: u64 = 5_000;
/// One lease renewal plus one load sample bound how stale a peer's count is,
/// so a batch every five seconds sees its predecessor before it plans.
const DEFAULT_REBALANCE_INTERVAL_MS: u64 = 5_000;
const DEFAULT_REBALANCE_BATCH_CELLS: usize = 32;
/// Preserved SQLite snapshots make a same-node wake a rename instead of a
/// remote restore, but must not grow with the lifetime population of a node.
/// The walk is O(cached cells), so keep it off the hot maintenance cadence.
const LOCAL_CACHE_PRUNE_PERIOD: std::time::Duration = std::time::Duration::from_secs(60);

fn main() -> anyhow::Result<()> {
    // Before anything else is read or started: a process that serves holds
    // credentials in its environment, which a process of the same user could
    // otherwise open under /proc. An invocation that does not parse is reported
    // by `async_main`.
    if action_from_process().is_ok_and(|action| action.serves()) {
        celld::hardening::harden_serving_process();
    }
    celld::env_vars::validate()?;
    // Parse the telemetry group once, before any command or runtime work.
    // Its specialized values share the strict scalar parsers in env_vars.
    let telemetry_config = celld::telemetry::Config::from_env()?;
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();
    // Before the runtime exists, so every worker thread inherits a PKRU that
    // grants access to V8's pointer-table protection key.
    celld::runtime::init_v8();
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if let Some(workers) = celld::env_vars::positive::<usize>("CELLD_TOKIO_THREADS")? {
        builder.worker_threads(workers);
    }
    builder.build()?.block_on(async_main(telemetry_config))
}

/// Build the first generation on a blocking thread, as a reload builds one.
///
/// Built inside the large `async_main` future, the isolate would start with
/// most of V8's stack allowance already used.
async fn build_first_generation(
    graph: DeploymentGraph,
    options: GenerationOptions,
) -> anyhow::Result<Generation> {
    tokio::task::spawn_blocking(move || Generation::build(FIRST_GENERATION, graph, options)).await?
}

async fn async_main(telemetry_config: Option<celld::telemetry::Config>) -> anyhow::Result<()> {
    let action = action_from_process()?;
    let host_runtime = tokio::runtime::Handle::current();
    celld::asyncrt::set_host_handle(host_runtime.clone());
    // Docker and journald can stop consuming the process pipe during a log
    // burst. Logging must lose diagnostics under that backpressure rather
    // than block the Tokio workers that route requests and renew authority.
    // Parsed before the subscriber exists, because where the log goes depends
    // on which invocation this is: a node logs to stdout, and a CLI subcommand
    // must keep stdout for its answer.
    let log_filter = if matches!(
        &action,
        Action::Dev(arguments) if !arguments.iter().any(|argument| argument == "--logs")
    ) {
        // `celld dev` is an application-facing supervisor. Its default view
        // must stay concise even when the parent inherited a broad RUST_LOG;
        // --logs is the explicit opt-in to that diagnostic stream.
        tracing_subscriber::EnvFilter::new("error")
    } else {
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())
    };
    let (log_sink, log_is_terminal): (Box<dyn std::io::Write + Send>, bool) =
        if action.stdout_is_data() {
            (
                Box::new(std::io::stderr()),
                std::io::IsTerminal::is_terminal(&std::io::stderr()),
            )
        } else {
            (
                Box::new(std::io::stdout()),
                std::io::IsTerminal::is_terminal(&std::io::stdout()),
            )
        };
    let (log_writer, log_guard) = tracing_appender::non_blocking::NonBlockingBuilder::default()
        .buffered_lines_limit(8_192)
        .lossy(true)
        .finish(log_sink);
    *LOG_GUARD.lock().unwrap() = Some(log_guard);
    tracing_subscriber::fmt()
        .with_writer(log_writer)
        // The custom writer defeats fmt's own TTY detection, and journald
        // must not receive ANSI escapes.
        .with_ansi(log_is_terminal)
        .with_env_filter(log_filter)
        .init();
    // After the subscriber, because this reports whether the allocator agreed
    // to return freed pages on a timer. A node without that thread holds
    // retention until a thread allocates again, so the operator has to be
    // able to read whether that cleanup thread started.
    celld::memory::tune_allocator();
    let mut settings = match action {
        Action::Deploy(arguments) => return fleet::run_deploy(arguments).await,
        Action::Activate(arguments) => return celld::staged::run_activate(arguments).await,
        Action::Discard(arguments) => return celld::staged::run_discard(arguments).await,
        Action::Invoke(arguments) => return celld::invoke_cli::run(arguments).await,
        Action::Dev(arguments) => return celld::dev::run(arguments).await,
        Action::Cell(arguments) => return celld::cell_cli::run(arguments).await,
        Action::D1(arguments) => return celld::d1_cli::run(arguments).await,
        Action::Kv(arguments) => return celld::kv_cli::run(arguments).await,
        Action::Queue(arguments) => return celld::queue_cli::run(arguments).await,
        Action::Secret(arguments) => return celld::secret_cli::run(arguments).await,
        Action::R2(arguments) => return celld::r2_cli::run(arguments).await,
        Action::Connect(arguments) => {
            return celld::control_plane::handle_connect_command(arguments).await
        }
        Action::Credentials(arguments) => {
            return celld::control_plane::handle_credentials_command(arguments).await
        }
        Action::Token(arguments) => {
            return celld::control_plane::handle_token_command(arguments).await
        }
        Action::Disconnect(arguments) => {
            return celld::control_plane::handle_disconnect_command(arguments).await
        }
        Action::Help => {
            print_help()?;
            return Ok(());
        }
        Action::Version => {
            let profile = if cfg!(debug_assertions) {
                " (debug)"
            } else {
                ""
            };
            celld::cli_output::Output::new(celld::cli_output::Format::Text)
                .line(format_args!("celld {}{profile}", env!("CELLD_VERSION")))?;
            return Ok(());
        }
        Action::Diagnose {
            mut settings,
            peers,
            read_only,
            json,
        } => {
            let ingress = celld::startup::bind_ingress_listener(&settings.listen).await?;
            let internal =
                celld::startup::bind_internal_listener(&celld::startup::InternalListenerSettings {
                    listen: settings.internal_listen.clone(),
                    advertise: settings.advertise.clone(),
                    unsafe_public_advertise: settings.unsafe_public_advertise,
                })
                .await?;
            // The bind proves the address is free; diagnose never serves on it,
            // and an operator should not read this line as a running listener.
            // These reach the terminal through `fleet::diagnose`, so that one
            // `Output` renders every check and `--json` stays parseable.
            let preamble = vec![
                celld::fleet::Check::ok(
                    format!("listen {}", ingress.listen),
                    "bind check; diagnose does not serve",
                ),
                celld::fleet::Check::ok(
                    format!("internal listen {}", internal.listen),
                    "bind check; diagnose does not serve",
                ),
                celld::fleet::Check::ok(
                    format!("advertise {}", internal.advertise),
                    format!(
                        "{}; direct reachability is not inferred",
                        internal.advertise.scope()
                    ),
                ),
            ];
            let managed_storage = if settings.control_plane {
                match celld::control_plane::installation_storage().context(
                    "managed diagnostics require an existing enrollment; run `celld --control-plane` first",
                )? {
                    celld::control_plane::InstallationStorageConfig::Managed(storage) => {
                        settings.bucket = Some(storage.bucket.clone());
                        settings.endpoint = Some(storage.endpoint.clone());
                        settings.region = storage.region.clone();
                        Some(storage)
                    }
                    celld::control_plane::InstallationStorageConfig::Byo(storage) => {
                        settings.bucket = Some(storage.bucket);
                        settings.endpoint = storage.endpoint;
                        settings.region = storage.region;
                        None
                    }
                }
            } else {
                None
            };
            let bucket = settings
                .bucket
                .ok_or_else(|| anyhow::anyhow!("celld diagnose requires --bucket"))?;
            let client = fleet::bucket_client_with_credentials(
                &bucket,
                settings.endpoint.as_deref(),
                &settings.region,
                managed_storage.as_ref(),
            )?;
            return fleet::diagnose(
                &client,
                peers,
                settings.unsafe_public_advertise,
                read_only,
                json,
                preamble,
            )
            .await;
        }
        Action::Run(settings) => settings,
    };
    // Operators need the applied worker count to verify CELLD_TOKIO_THREADS;
    // a count of process threads also includes unrelated, lazily started
    // thread pools, so it cannot stand in for this value.
    tracing::info!(
        event = "host_runtime",
        worker_count = host_runtime.metrics().num_workers(),
        "host runtime initialized"
    );
    celld::startup::raise_file_limit();
    let max_resident = celld::env_vars::optional("CELLD_MAX_RESIDENT_CELLS")?
        // celld has no resident ceiling unless the operator configures one.
        // The clean-sheet prototype originally defaulted to eight, which
        // introduced eviction churn in otherwise unconstrained workloads and
        // made cancellation semantics depend on cold-reactivation latency.
        .unwrap_or(usize::MAX);
    let max_request_body_bytes = celld::env_vars::positive_or(
        "CELLD_MAX_REQUEST_BODY_BYTES",
        DEFAULT_MAX_REQUEST_BODY_BYTES,
    )?;
    anyhow::ensure!(
        max_request_body_bytes <= DEFAULT_MAX_REQUEST_BODY_BYTES,
        "CELLD_MAX_REQUEST_BODY_BYTES cannot exceed {DEFAULT_MAX_REQUEST_BODY_BYTES}"
    );
    let local_cache_max_bytes = local_cache_max_bytes_from_environment()?;
    let fail_publish_once = std::env::var_os("CELLD_TEST_FAIL_PUBLISH_ONCE").is_some();
    let ingress = celld::startup::bind_ingress_listener(&settings.listen).await?;
    let internal =
        celld::startup::bind_internal_listener(&celld::startup::InternalListenerSettings {
            listen: settings.internal_listen.clone(),
            advertise: settings.advertise.clone(),
            unsafe_public_advertise: settings.unsafe_public_advertise,
        })
        .await?;
    let advertise = internal.advertise.to_string();
    let listen = ingress.listen.to_string();
    let listener = ingress.listener;
    let internal_listener = internal.listener;
    // Before anything else starts: a node that cannot authenticate its
    // internal listener must not serve it.
    let operator_token = celld::operator_token::OperatorToken::for_node(
        internal_listener.local_addr()?.ip(),
        &internal.advertise,
    )?;
    let email_inbound_token = celld::operator_token::OperatorToken::email_inbound()?;
    celld::egress_filter::register_node_addresses(
        &[listener.local_addr()?, internal_listener.local_addr()?],
        &internal.advertise,
    )
    .await?;
    let mut adapter_credential_version = None;
    let managed_storage = if settings.control_plane {
        if let Some(spec) = settings.bucket.take() {
            let (backend, name, prefix) = celld::bucket::split_spec(&spec);
            // The control plane issues and validates S3-compatible storage
            // only. Parse through the same seam as Bucket::open so scheme
            // case cannot change this decision or the eventual backend.
            anyhow::ensure!(
                backend == celld::bucket::StorageBackend::S3,
                "--control-plane storage is S3-compatible; a {}:// bucket runs without it",
                match backend {
                    celld::bucket::StorageBackend::Gcs => "gs",
                    celld::bucket::StorageBackend::Azure => "az",
                    celld::bucket::StorageBackend::S3 => "s3",
                    celld::bucket::StorageBackend::Local => "dev",
                }
            );
            // The control plane issues one bucket per fleet and its enrollment
            // API rejects a prefix. Install the parsed S3 name because the API
            // accepts a name, while every engine bucket path accepts a spec.
            anyhow::ensure!(
                prefix.is_empty(),
                "--control-plane does not accept a --bucket prefix"
            );
            settings.bucket = Some(name.to_string());
        }
        let requested_byo =
            settings
                .bucket
                .as_ref()
                .map(|bucket| celld::control_plane::ByoStorageConfig {
                    bucket: bucket.clone(),
                    endpoint: settings.endpoint.clone(),
                    region: settings.region.clone(),
                });
        celld::control_plane::connect_on_startup_with_storage(requested_byo).await?;
        settings.load_deployment = true;
        let (storage, credential_version) =
            celld::control_plane::installation_storage_with_version()?;
        adapter_credential_version = Some(credential_version);
        match storage {
            celld::control_plane::InstallationStorageConfig::Managed(storage) => {
                settings.bucket = Some(storage.bucket.clone());
                settings.endpoint = Some(storage.endpoint.clone());
                settings.region = storage.region.clone();
                Some(storage)
            }
            celld::control_plane::InstallationStorageConfig::Byo(storage) => {
                settings.bucket = Some(storage.bucket);
                settings.endpoint = storage.endpoint;
                settings.region = storage.region;
                None
            }
        }
    } else {
        None
    };
    let storage_credentials =
        managed_storage
            .as_ref()
            .map(|storage| celld::replication::StorageCredentials {
                access_key_id: storage.access_key_id.clone(),
                secret_access_key: storage.secret_access_key.clone(),
                session_token: storage.session_token.clone(),
            });
    let (tx, rx) = mpsc::unbounded_channel();
    let sample_tx = tx.clone();
    let alarm_tx = tx.clone();
    let alarm_observer: celld::runtime::AlarmObserver = Arc::new(move |cell, alarm, covered| {
        let _ = alarm_tx.send(Message::AlarmObserved {
            cell,
            alarm,
            covered,
        });
    });
    let (fence_tx, mut fence_rx) = mpsc::unbounded_channel();
    let (rearm_tx, mut rearm_rx) = mpsc::unbounded_channel::<()>();
    let node = std::env::var("CELLD_NODE").unwrap_or_else(|_| random_node_session_id());
    let clean_reload_node = node.clone();
    celld::control_plane::install_reexec_node_session_id(&node)?;
    let probe_public_key = celld::peer_probe::install_signer()?;
    // Cold routes are object-store latency, not compute: the default is
    // derived from the thread count but far above it. See
    // `machine::default_max_activations` for the measurements.
    let max_activations =
        celld::env_vars::positive::<usize>("CELLD_ACTIVATIONS")?.unwrap_or_else(|| {
            celld::machine::default_max_activations(
                std::thread::available_parallelism()
                    .map(usize::from)
                    .unwrap_or(1),
            )
        });
    let placement_weight = celld::env_vars::positive::<u64>("CELLD_PLACEMENT_WEIGHT")?
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|cpus| cpus.get() as u64)
                .unwrap_or(1)
        });
    let rebalance_interval_ms = celld::env_vars::optional::<u64>("CELLD_REBALANCE_INTERVAL_MS")?
        .unwrap_or(DEFAULT_REBALANCE_INTERVAL_MS);
    // The shared fleet sample's interval: the balancing interval, or the
    // format gate's when balancing is off. Every reader of the sample, the
    // balancing tick, placement and recruitment, judges freshness by it.
    let fleet_sample_ms = if rebalance_interval_ms > 0 {
        rebalance_interval_ms
    } else {
        FORMAT_GATE_SAMPLE_MS
    };
    let max_releases = celld::env_vars::positive::<usize>("CELLD_RELEASES")?
        .unwrap_or(DEFAULT_MAX_CONCURRENT_RELEASES);
    let data_dir = std::env::var_os("CELLD_TEST_DATA_DIR")
        .or_else(|| std::env::var_os("CELLD_WATCH"))
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join(format!("celld-{}", std::process::id())));
    let mut deploy_agent = None;
    // The channel `POST /reload` and a managed notification nudge the pointer
    // watcher through. Without a deployment bucket the receiver is dropped
    // and a reload reports that there is no pointer to reload from.
    let (reload_tx, reload_rx) = celld::generation::reload_channel();
    let (runtime, ownership, peer_key, wake_scan, deploy_bucket) =
        if settings.bucket.is_some() && settings.load_deployment {
            let client = node_bucket(&settings, managed_storage.as_ref(), false)?;
            if settings.control_plane {
                fleet::validate_managed_bucket(&client).await?;
            } else {
                fleet::validate_bucket(&client).await?;
            }
            celld::wake_format::ensure_ready(&client).await?;
            celld::registry_seed::hold_until_gate_closed();
            // The list above proves the bucket answers; it does not prove the
            // store enforces the conditional writes or ranged reads that a
            // cell needs. Test both contracts here before the node serves.
            fleet::probe_storage_before_serving(&client, settings.control_plane).await?;
            let lease_client = node_bucket(&settings, managed_storage.as_ref(), true)?;
            if settings.control_plane {
                celld::control_plane::wait_for_initial_deployment(&client).await?;
                deploy_agent = Some(client.clone());
            } else {
                // A self-hosted node can start before its first `celld
                // deploy`; wait for the pointer instead of exiting, or
                // systemd restarts the node in a loop until a deployment
                // exists. Managed mode already waited above.
                fleet::wait_for_deployment_pointer(&client).await?;
            }
            let peer_key = peer_auth::load_or_create(&client).await?;
            let graph = DeploymentGraph::load(&client, node.clone()).await?;
            let wake = Arc::new(celld::wake::WakeFlusher::new());
            celld::js::set_arm_gate(ArmGate {
                bucket: client.clone(),
                flusher: wake.clone(),
            });
            // An `r2_buckets` binding lives in the fleet bucket, under the
            // reserved `r2/<bucket_name>/` prefix. celld runs on blob storage
            // rather than providing it, so a binding gets the store the node
            // already holds credentials for instead of a second one.
            celld::js::set_r2_store(client.clone());
            // celld treats replication as a node service, not as a property
            // of today's manifest. Start it even for a stateless deployment
            // so a later deployment can introduce cells without changing the
            // durability contract underneath the node.
            let replication = Replication::start(
                client.clone(),
                &data_dir,
                settings.endpoint.clone(),
                settings.region.clone(),
                storage_credentials.clone(),
                &node,
            )?;
            let cell_directory = replication.cell_directory();
            let registry = replication.registry();
            let replication = Some(replication);
            // The same two calls a reload makes: there is no boot-only way from
            // a deployment to a serving generation.
            let generation = build_first_generation(
                graph,
                GenerationOptions {
                    node: node.clone(),
                    region: settings.region.clone(),
                },
            )
            .await?;
            let runtime = RuntimeManager::start(
                generation,
                RuntimeOptions {
                    data_dir: data_dir.clone(),
                    replication,
                    wake: Some(wake.clone()),
                    alarm_observer: alarm_observer.clone(),
                    node: node.clone(),
                    region: settings.region.clone(),
                    bucket: Some(client.clone()),
                },
            )?;
            let deploy_bucket = Some(client.clone());
            let bucket_ownership = Arc::new(
                BucketOwnership::new(
                    client.clone(),
                    lease_client,
                    node.clone(),
                    probe_public_key.clone(),
                )
                .with_lease_ttl_ms(lease_ttl_ms_from_environment())
                .with_fleet_sample_ms(fleet_sample_ms)
                .with_cell_directory(cell_directory)
                .with_registry(registry),
            );
            let wake_scan = Some((client, bucket_ownership.clone()));
            let ownership = Ownership::Bucket(bucket_ownership);
            (
                Some(runtime),
                Some(ownership),
                peer_key,
                wake_scan,
                deploy_bucket,
            )
        } else if let Ok(script_path) = std::env::var("CELLD_TEST_SCRIPT_PATH") {
            let source = std::fs::read_to_string(&script_path)?;
            let do_classes = std::env::var("CELLD_TEST_DO_CLASSES")
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .collect();
            let bindings = std::env::var("CELLD_TEST_DO_BINDINGS")
                .unwrap_or_default()
                .split(',')
                .filter_map(|value| value.split_once('='))
                .map(|(name, class)| (name.trim().to_string(), class.trim().to_string()))
                .filter(|(name, class)| !name.is_empty() && !class.is_empty())
                .collect();
            // `BINDING=database` pairs, the local-script equivalent of
            // `d1_databases` in a deployed project.
            let d1_bindings: Vec<(String, String)> = std::env::var("CELLD_TEST_D1_BINDINGS")
                .unwrap_or_default()
                .split(',')
                .filter_map(|value| value.split_once('='))
                .map(|(name, database)| (name.trim().to_string(), database.trim().to_string()))
                .filter(|(name, database)| !name.is_empty() && !database.is_empty())
                .collect();
            // `BINDING=namespace-id`, the `CELLD_TEST_D1_BINDINGS` shape. Day one,
            // for the reason D1's and Workflows' equivalents landed on day one:
            // every runtime test needs it.
            let kv_bindings: Vec<(String, String)> = std::env::var("CELLD_LOCAL_KV_BINDINGS")
                .unwrap_or_default()
                .split(',')
                .filter_map(|value| value.split_once('='))
                .map(|(name, id)| (name.trim().to_string(), id.trim().to_string()))
                .filter(|(name, id)| !name.is_empty() && !id.is_empty())
                .collect();
            // `BINDING=queue`, the local-script equivalent of one Wrangler Queue
            // producer. A local binding has no configuration object for a default
            // delay, so it uses the Queue default of zero.
            let queue_bindings: Vec<QueueBinding> = std::env::var("CELLD_LOCAL_QUEUE_BINDINGS")
                .unwrap_or_default()
                .split(',')
                .filter_map(|value| value.split_once('='))
                .map(|(environment, queue)| QueueBinding {
                    environment: environment.trim().to_string(),
                    queue: queue.trim().to_string(),
                    delivery_delay: 0,
                })
                .filter(|binding| !binding.environment.is_empty() && !binding.queue.is_empty())
                .collect();
            for binding in &queue_bindings {
                anyhow::ensure!(
                    celld_logic::cell::valid_cell_scope(&binding.queue),
                    "local Queue binding {} has a queue name that cannot name a cell: {:?}",
                    binding.environment,
                    binding.queue,
                );
            }
            // `BINDING=bucket` pairs, the local-script equivalent of
            // `r2_buckets` in a deployed project.
            let r2_bindings: Vec<(String, String)> = std::env::var("CELLD_TEST_R2_BINDINGS")
                .unwrap_or_default()
                .split(',')
                .filter_map(|value| value.split_once('='))
                .map(|(name, bucket)| (name.trim().to_string(), bucket.trim().to_string()))
                .filter(|(name, bucket)| !name.is_empty() && !bucket.is_empty())
                .collect();
            let mut do_classes: Vec<String> = do_classes;
            if !d1_bindings.is_empty() {
                do_classes.push(celld::deploy::D1_CLASS.to_string());
            }
            if !kv_bindings.is_empty() {
                do_classes.push(celld::deploy::KV_CLASS.to_string());
            }
            if !queue_bindings.is_empty() {
                do_classes.push(celld::deploy::QUEUE_CLASS.to_string());
            }
            let workflow_bindings: Vec<WorkflowBinding> =
                std::env::var("CELLD_LOCAL_WORKFLOW_BINDINGS")
                    .unwrap_or_default()
                    .split(',')
                    .filter_map(|value| {
                        let (binding, rest) = value.split_once('=')?;
                        let (name, class) = rest.split_once('=')?;
                        Some(WorkflowBinding {
                            environment: binding.trim().to_string(),
                            workflow: name.trim().to_string(),
                            class: class.trim().to_string(),
                        })
                    })
                    .filter(|binding| {
                        !binding.environment.is_empty()
                            && !binding.workflow.is_empty()
                            && !binding.class.is_empty()
                    })
                    .collect();
            // Resolved before the config is built, because the reserved workflow
            // class is script-scoped and `do_classes` has to carry the scoped name.
            let script_name = std::env::var("CELLD_TEST_SCRIPT_NAME")
                .unwrap_or_else(|_| "celld-local".to_string());
            if !workflow_bindings.is_empty() {
                do_classes.push(celld::deploy::workflow_class(&script_name));
            }
            let crons: Vec<String> = std::env::var("CELLD_TEST_CRONS")
                .unwrap_or_default()
                .split(';')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .collect();
            let options = WorkerConfigOptions {
                src: source,
                script_name,
                do_classes,
                bindings,
                r2_bindings,
                d1_bindings,
                kv_bindings,
                queue_bindings,
                workflow_bindings,
                node: node.clone(),
                ..Default::default()
            };
            let (ownership, peer_key, wake, wake_scan) = if settings.bucket.is_some() {
                let client = node_bucket(&settings, managed_storage.as_ref(), false)?;
                celld::wake_format::ensure_ready(&client).await?;
                celld::registry_seed::hold_until_gate_closed();
                let lease_client = node_bucket(&settings, managed_storage.as_ref(), true)?;
                let peer_key = peer_auth::load_or_create(&client).await?;
                let wake = Arc::new(celld::wake::WakeFlusher::new());
                celld::js::set_arm_gate(ArmGate {
                    bucket: client.clone(),
                    flusher: wake.clone(),
                });
                celld::js::set_r2_store(client.clone());
                let bucket_ownership = Arc::new(
                    BucketOwnership::new(
                        client.clone(),
                        lease_client,
                        node.clone(),
                        probe_public_key.clone(),
                    )
                    .with_lease_ttl_ms(lease_ttl_ms_from_environment())
                    .with_fleet_sample_ms(fleet_sample_ms),
                );
                let wake_scan = Some((client, bucket_ownership.clone()));
                (
                    Some(Ownership::Bucket(bucket_ownership)),
                    peer_key,
                    Some(wake),
                    wake_scan,
                )
            } else {
                (None, random_peer_key(), None, None)
            };
            // A local script is a one-script deployment with no pointer behind
            // it, built through the same function as a bucket deployment.
            let script_name = options.script_name.clone();
            let generation = build_first_generation(
                DeploymentGraph::single(fleet::LoadedDeployment {
                    options,
                    script_name,
                    version: "local".to_string(),
                    prefix: script_path.clone(),
                    asset_binding: None,
                    // A bare script has no wrangler config, so this names the
                    // loaders the way `CELLD_TEST_DO_CLASSES` names a class:
                    // a comma-separated list, because a config can declare
                    // more than one loader. It is the local-script equivalent
                    // of `worker_loaders`, and not a production switch: a
                    // deployed project reaches a loader only through its own
                    // config.
                    loader_bindings: std::env::var("CELLD_TEST_WORKER_LOADER")
                        .unwrap_or_default()
                        .split(',')
                        .map(str::trim)
                        .filter(|name| !name.is_empty())
                        .map(str::to_string)
                        .collect(),
                    version_metadata: None,
                    secret_stores: Vec::new(),
                    secret_scopes: Vec::new(),
                    hyperdrive: Vec::new(),
                    ai_binding: None,
                    assets: None,
                    services: Vec::new(),
                    tail_consumers: Vec::new(),
                    crons,
                    containers: Vec::new(),
                    fence_image: None,
                }),
                GenerationOptions {
                    node: node.clone(),
                    region: settings.region.clone(),
                },
            )
            .await?;
            (
                Some(RuntimeManager::start(
                    generation,
                    RuntimeOptions {
                        data_dir: data_dir.clone(),
                        replication: None,
                        wake: wake.clone(),
                        alarm_observer: alarm_observer.clone(),
                        node: node.clone(),
                        region: settings.region.clone(),
                        bucket: None,
                    },
                )?),
                ownership,
                peer_key,
                wake_scan,
                None,
            )
        } else {
            let (ownership, peer_key) = if settings.bucket.is_some() {
                let client = node_bucket(&settings, managed_storage.as_ref(), false)?;
                celld::wake_format::ensure_ready(&client).await?;
                celld::registry_seed::hold_until_gate_closed();
                let lease_client = node_bucket(&settings, managed_storage.as_ref(), true)?;
                let peer_key = peer_auth::load_or_create(&client).await?;
                (
                    Some(Ownership::Bucket(Arc::new(
                        BucketOwnership::new(
                            client,
                            lease_client,
                            node.clone(),
                            probe_public_key.clone(),
                        )
                        .with_lease_ttl_ms(lease_ttl_ms_from_environment())
                        .with_fleet_sample_ms(fleet_sample_ms),
                    ))),
                    peer_key,
                )
            } else {
                (None, random_peer_key())
            };
            (None, ownership, peer_key, None, None)
        };
    if let Some(config) = &telemetry_config {
        let sink_bucket = match &config.sink {
            celld::telemetry::SinkChoice::Bucket => {
                if settings.bucket.is_none() {
                    anyhow::bail!(
                        "CELLD_OTEL=1 but this node has no bucket; the \
                         bucket sink needs one (CELLD_BUCKET), or choose \
                         CELLD_OTEL=http://collector:4318"
                    );
                }
                // Its own client even for the fleet bucket: each open is its
                // own transport (bucket.rs), so telemetry PUT bursts never
                // share a connection pool with ownership traffic.
                Some(if let Some(bucket) = config.bucket_override.as_deref() {
                    fleet::bucket_client_with_credentials(
                        bucket,
                        settings.endpoint.as_deref(),
                        &settings.region,
                        managed_storage.as_ref(),
                    )?
                } else {
                    node_bucket(&settings, managed_storage.as_ref(), false)?
                })
            }
            // The collector path needs no bucket at all.
            celld::telemetry::SinkChoice::Otlp { .. } => None,
        };
        celld::telemetry::init(config, sink_bucket, node.clone(), settings.region.clone())?;
    }
    let peer_auth = Arc::new(
        PeerAuth::new(peer_key, node.clone())?.with_operator_token(Some(operator_token.clone())),
    );
    if let Some(registry) = celld::registry::global() {
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(1))
            .build()?;
        registry.set_peer(peer_auth.clone(), client);
    }
    // Connect-only timeout: a peer request may legitimately run through a
    // restore, but a handshake that never completes provably ran nothing.
    let peer_http = reqwest::Client::builder()
        .connect_timeout(PEER_CONNECT_TIMEOUT)
        // Nagle against delayed ACKs costs tens of milliseconds on every
        // multi-segment peer body. Peer requests are latency-bound, so the
        // socket must write eagerly.
        .tcp_nodelay(true)
        .build()
        .unwrap();
    // An unsupported value fails before the certificate of a preserved
    // restart is consumed.
    let lazy_birth = celld::session::Mode::from_env()?;
    celld::session::refuse_test_knobs()?;
    let clean_reload = celld::runtime::take_clean_reload(&data_dir, &node);
    let resume_generation = clean_reload
        .as_ref()
        .map(|reload| reload.generation.clone());
    if lazy_birth != celld::session::Mode::Off {
        let reloaded = clean_reload
            .as_ref()
            .and_then(|reload| reload.session.clone())
            .unwrap_or_default();
        let session =
            celld::session::install(celld::session::Session::new(lazy_birth, &reloaded.tags)?);
        for (cell, tag) in &reloaded.cells {
            let epoch = reloaded.epochs.get(cell).copied().unwrap_or(0);
            session.note_resumed(cell, tag, epoch);
        }
    }
    let clean_reload_candidate = resume_generation.is_some();
    let drain_pins = DrainPinRegistry::default();
    let actor = Actor::from_environment_with_services(
        AdmissionLimits {
            resident: max_resident,
            activations: max_activations,
            releases: max_releases,
            placement_weight,
        },
        fail_publish_once,
        fence_tx,
        ActorServices {
            runtime: runtime.clone(),
            drain_pins: drain_pins.clone(),
            ownership,
            peer_http: peer_http.clone(),
            peer_auth: peer_auth.clone(),
            rearm: Some(rearm_tx),
        },
        ActorIdentity {
            node: node.clone(),
            advertise: advertise.clone(),
            region: settings.region.clone(),
        },
        resume_generation,
    )
    .await?;
    let process_generation = actor.lease_spec.generation.clone();
    let ownership_name = actor.ownership.name();
    // Keep the fleet reader beside the readiness task before the actor moves
    // to its isolated thread. Both handles share the same lease adapter, so
    // readiness evaluates exactly the records that placement publishes.
    let ready_ownership = match &actor.ownership {
        Ownership::Bucket(ownership) => Some(ownership.clone()),
        Ownership::Memory(_) => None,
    };
    let fleet_bucket = ready_ownership
        .as_ref()
        .map(|ownership| ownership.bucket_client());
    let explorer_replication = runtime.as_ref().and_then(|runtime| runtime.replication());
    let local_cache_replication = explorer_replication.clone();
    let (websocket_tx, mut websocket_rx) = mpsc::unbounded_channel();
    // The log tier's follower store (crate::node_log): fragments other
    // leaders replicate here live under the node's data dir beside the cell
    // databases.
    let follower = match &actor.ownership {
        Ownership::Bucket(bucket_ownership) if settings.bucket.is_some() => {
            Some(Arc::new(celld::node_log::FollowerStore::new(
                &data_dir,
                Some(Arc::new(bucket_ownership.bucket_client())),
                &node,
            )))
        }
        _ => None,
    };
    let app = AppHandle {
        tx,
        runtime,
        reload: reload_tx.clone(),
        peer_http,
        peer_auth,
        operator_token,
        email_inbound_token,
        advertise: advertise.clone(),
        websockets: websocket_tx,
        draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        fleet_ready: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        public_in_flight: Arc::new(AtomicUsize::new(0)),
        drain_pins,
        trust_forwarded_headers: settings.trust_forwarded_headers,
        max_outbound_websockets: celld::env_vars::positive_or(
            "CELLD_MAX_OUTBOUND_WEBSOCKETS",
            DEFAULT_MAX_OUTBOUND_WEBSOCKETS,
        )?,
        max_request_body_bytes,
        operation_deadline_ms: celld::actor::operation_deadline_ms()?,
        follower: follower.clone(),
    };
    celld::runtime::set_timer_wake_app(app.clone());

    // The in-fleet log tier, v0. The takeover interlock is installed in
    // every posture — a bucket-posture node can take over from a
    // fleet-posture one and must find a complete bucket — while shipping
    // requires the explicit fleet posture.
    // Fleet is the default: without a healthy follower, writes need bucket
    // proof. Maintenance recruits up to two followers; one healthy follower
    // is sufficient for fleet proof. CELLD_DURABILITY=bucket always requires
    // bucket proof, including when peers are available.
    let durability = std::env::var("CELLD_DURABILITY").unwrap_or_else(|_| "fleet".into());
    anyhow::ensure!(
        matches!(durability.as_str(), "bucket" | "fleet"),
        "CELLD_DURABILITY must be `bucket` or `fleet`"
    );
    let mut durability_owner = DurabilityOwnerSelection::new(follower.clone());
    if let Ownership::Bucket(bucket_ownership) = &actor.ownership {
        if let (Some(replication), Some(spec)) = (
            app.runtime
                .as_ref()
                .and_then(|runtime| runtime.replication()),
            settings.bucket.clone(),
        ) {
            let _ = spec;
            let log_bucket = Arc::new(bucket_ownership.bucket_client());
            let ltx = replication.ltx();
            // Bundle the paced tiering: one PUT per node-flush instead of
            // one per cell-transaction — the Class A collapse, measured at
            // 208x against per-transaction PUTs. The shipper and the bundle
            // sink are installed as one durability registration.
            let nudge_tx = app.tx.clone();
            let own_log = Arc::new(celld::node_log::OwnLog {
                ownership: bucket_ownership.clone(),
                nudge: Box::new(move || {
                    let _ = nudge_tx.send(Message::NudgeNodeLease);
                }),
                write_lock: tokio::sync::Mutex::new(()),
            });
            let boot_hold = celld::env_vars::optional::<u64>("CELLD_RECOVERY_LOSS_HOLD_MS")?;
            celld::node_log::validate_boot_hold(bucket_ownership.lease_ttl_ms(), boot_hold)?;
            let declared_gone = declared_gone_members()?;
            let manager = Arc::new(
                celld::node_log::NodeLogManager::new(
                    &format!("{node}/{process_generation}"),
                    log_bucket,
                    own_log,
                    ltx.clone(),
                    app.peer_auth.clone(),
                    celld::node_log::eviction_policy_from_env()?,
                )
                .with_boot_hold_ms(boot_hold)
                .with_declared_gone(declared_gone),
            );
            let probe = Arc::downgrade(&manager);
            bucket_ownership.set_ensemble_probe(move || {
                probe.upgrade().is_some_and(|manager| manager.proving())
            });
            let members = Arc::downgrade(&manager);
            bucket_ownership.set_ensemble_members(move || {
                members
                    .upgrade()
                    .map(|manager| manager.installed_members())
                    .unwrap_or_default()
            });
            let gate = bucket_ownership.clone();
            celld::session::set_mark_gate(Box::new(move |members, min_format| {
                gate.members_cached_at(members, min_format)
            }));
            *actor.node_log.lock().unwrap() = Some(manager.clone());
            // Recovery-before-install is fatal for every posture: the
            // predecessor's folded state lives in the lease record this
            // session is about to replace, and the install writes a fresh
            // log — so an unrecovered predecessor must stop the boot, or
            // the install erases the only evidence recovery was needed.
            // The ladder waits out the predecessor's own lease because the
            // fence recheck refuses a live lease, retries with backoff,
            // and exits on exhaustion. Serve the retained follower disks
            // throughout the ladder, including retry backoffs, so a fleet
            // restart can recover without waiting for another node's lease.
            publish_then_recover(
                &internal_listener,
                app.clone(),
                // On the heap: inline, the publish's state would grow the boot
                // function's frame, and the Worker loader that runs on this
                // stack runs out of it in a debug build.
                Box::pin(manager.publish_boot_addr(&app.advertise)),
                async {
                    let ttl_backoff =
                        std::time::Duration::from_millis(actor.lease_spec.ttl_ms.max(1_000));
                    let mut recovered: anyhow::Result<()>;
                    // A boot waits behind a peer's live recovery claim and takes
                    // it over only once its heartbeat is stale, so one attempt
                    // can legitimately last as long as the peer's gather. The
                    // bound is a backstop against a wedge, not a pace.
                    let mut ladder = celld::node_log::RecoveryLadder::new(ttl_backoff);
                    let mut attempt = 0_u32;
                    loop {
                        attempt += 1;
                        recovered = match tokio::time::timeout(
                            std::time::Duration::from_secs(15 * 60),
                            manager.recover_self(ladder.is_final_attempt()),
                        )
                        .await
                        {
                            Ok(result) => result,
                            Err(_) => Err(anyhow::anyhow!("predecessor recovery timed out")),
                        };
                        let Err(error) = recovered.as_ref() else {
                            break;
                        };
                        eprintln!("celld predecessor recovery attempt {attempt} failed: {error:#}");
                        // A live predecessor lease is waited out once to its
                        // expiry; every other failure, and a predecessor that
                        // keeps renewing, backs off a full TTL times the attempt.
                        let Some(wait) = ladder.next(error) else {
                            break;
                        };
                        tokio::time::sleep(wait).await;
                    }
                    recovered.map_err(|error| {
                        anyhow::anyhow!(
                            "refusing to install a lease over an unrecovered \
                         predecessor log: {error:#}"
                        )
                    })
                },
            )
            .await?;
            let mut owner = celld::node_log::DurabilityOwner::new(manager, durability == "fleet");
            owner.start_background(follower.clone());
            durability_owner.install_runtime(owner);
        }
    }
    // The session header is created after the predecessor is recovered and
    // before the lease that carries its tag is installed.
    if let Some(session) = celld::session::current() {
        if let Ownership::Bucket(bucket_ownership) = &actor.ownership {
            let bucket = bucket_ownership.bucket_client();
            let opened = async {
                celld::session::seal_predecessor(&bucket, &node, &process_generation).await?;
                session.open(&bucket, &node, &process_generation).await
            }
            .await;
            if let Err(error) = opened {
                // In `shadow` nothing rests on the session, so a process that
                // cannot open one runs without: it mints random ids and grants
                // nothing. `read` and `on` rest on it and do not start.
                session.give_up(error)?;
                tracing::warn!("the session could not be opened in shadow; running without one");
            }
            // The members' capability is read here, off the ship path, and the
            // ship loop uses only the answer. It starts with a session that opened
            // and stops when the session closes.
            if !session.is_closed() {
                let refresher = bucket_ownership.clone();
                tokio::spawn(async move {
                    while !session.is_closed() {
                        refresher.refresh_member_capability().await;
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                });
                // The answer a grant reads is kept warm while grants are asked.
                let warmer = bucket_ownership.clone();
                tokio::spawn(async move {
                    while !session.is_closed() {
                        warmer.refresh_grant_gate().await;
                        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    }
                });
            }
            let bucket = Arc::new(bucket);
            tokio::spawn(async move {
                let interval = celld::session::checkpoint_interval();
                let mut last = tokio::time::Instant::now();
                while !session.is_closed() {
                    let asked = celld::asyncrt::select! {
                        () = session.nudged() => true,
                        () = tokio::time::sleep(std::time::Duration::from_millis(500)) => false,
                    };
                    if let Err(error) = session.ensure_chunk_ahead(&bucket).await {
                        tracing::warn!(%error, "session chunk");
                    }
                    if asked || last.elapsed() >= interval {
                        last = tokio::time::Instant::now();
                        if let Err(error) = session.checkpoint(&bucket).await {
                            tracing::warn!(%error, "session checkpoint");
                        }
                    }
                }
            });
        } else {
            session.establish();
        }
    }
    let mut durability_owner = durability_owner.select();
    let (do_call_tx, mut do_call_rx) = mpsc::unbounded_channel();
    celld::js::set_do_call_tx(do_call_tx);
    let (gate_tx, mut gate_rx) = mpsc::unbounded_channel();
    celld::js::set_gate_tx(gate_tx);
    let (broken_tx, mut broken_rx) = mpsc::unbounded_channel();
    celld::js::set_broken_tx(broken_tx);
    {
        let tx = app.tx.clone();
        tokio::spawn(async move {
            while let Some((cell, instance, backoff)) = broken_rx.recv().await {
                let _ = tx.send(Message::RuntimeBroken {
                    cell,
                    instance,
                    backoff,
                });
            }
        });
    }
    let (refused_tx, mut refused_rx) = mpsc::unbounded_channel();
    celld::js::set_capture_refused_tx(refused_tx);
    {
        let tx = app.tx.clone();
        tokio::spawn(async move {
            while let Some((cell, epoch)) = refused_rx.recv().await {
                let _ = tx.send(Message::CaptureRefused { cell, epoch });
            }
        });
    }
    let (facet_tx, mut facet_rx) = mpsc::unbounded_channel();
    celld::js::set_facet_tx(facet_tx);
    {
        let app = app.clone();
        tokio::spawn(async move {
            while let Some(req) = facet_rx.recv().await {
                tokio::spawn(dispatch_facet(app.clone(), req));
            }
        });
    }
    let (rpc_call_tx, mut rpc_call_rx) = mpsc::unbounded_channel();
    celld::js::set_rpc_call_tx(rpc_call_tx);
    let (service_call_tx, mut service_call_rx) = mpsc::unbounded_channel();
    celld::js::set_svc_call_tx(service_call_tx);
    let (service_rpc_tx, mut service_rpc_rx) = mpsc::unbounded_channel();
    celld::js::set_svc_rpc_tx(service_rpc_tx);
    let (tail_dispatch_tx, mut tail_dispatch_rx) = mpsc::unbounded_channel();
    celld::js::set_tail_dispatch_tx(tail_dispatch_tx);
    let (queue_dispatch_tx, mut queue_dispatch_rx) = mpsc::unbounded_channel();
    celld::js::set_queue_dispatch_tx(queue_dispatch_tx);
    let (asset_call_tx, mut asset_call_rx) = mpsc::unbounded_channel();
    celld::js::set_asset_call_tx(asset_call_tx);
    let (outbound_ws_tx, mut outbound_ws_rx) = mpsc::unbounded_channel();
    celld::js::set_outbound_ws_tx(outbound_ws_tx);
    // KV large values live in the fleet bucket. The cloneable handle follows
    // the R2 binding's startup pattern, so independent cells issue bucket I/O
    // independently instead of queueing behind one task. Blob I/O takes no
    // part in the drain ordering: a blob is written before its row, so an
    // interrupted write leaves collectable bytes and never a dangling row.
    if let Ownership::Bucket(bucket_ownership) = &actor.ownership {
        celld::js::set_kv_blob_store(bucket_ownership.bucket_client());
    }
    // Seed `/state` and the first lease before the core starts or the ticker posts a sample.
    let services = celld::asyncrt::services();
    let initial_sample = tokio::task::spawn_blocking(move || services.sample_metrics()).await?;
    actor.store_load_sample(initial_sample);
    // The core is a serial ownership actor, not a Worker executor. It owns the
    // node lease timer, so ingress, proxy retries, and restore completions must
    // not consume every scheduler turn it needs. Its isolated single-thread
    // runtime also keeps state transitions ordered exactly as the deterministic
    // executor models them. Request work, restores, and blocking scans stay on
    // the shared runtime and report their results back as messages.
    let (actor_exit_tx, mut actor_exit_rx) = mpsc::unbounded_channel();
    std::thread::Builder::new()
        .name("celld-core".into())
        .spawn(move || {
            let result = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| error.to_string())
                .map(|runtime| runtime.block_on(actor.run(rx)));
            let _ = actor_exit_tx.send(result);
        })?;

    // The sampler is a plain ticker: it measures and posts, and decides
    // nothing. Everything downstream of the numbers -- the latch, the target,
    // which cell goes -- is in the core, so a sample sequence replays.
    {
        celld::asyncrt::spawn(async move {
            let mut tick = celld::asyncrt::interval(LOAD_SAMPLE_PERIOD);
            tick.set_missed_tick_behavior(celld::asyncrt::MissedTickBehavior::Delay);
            // The seed sample above takes the CPU baseline. Sampling again on
            // the immediate tick divides CPU clock ticks by too little time and
            // spikes the load.
            tick.tick().await;
            loop {
                tick.tick().await;
                // What SQLite freed when a cell stopped stays on the C
                // allocator's free lists, and the sample would count it as
                // the node's: 5,000 hibernated cells kept RSS at 1.6 GB with
                // 1.5 GB of it free (GCE, 2026-09-04). Trimmed here,
                // ahead of the sample, on a blocking thread because a trim
                // walks every free chunk.
                let _ = tokio::task::spawn_blocking(celld::memory::trim_c_heap_if_retained).await;
                let services = celld::asyncrt::services();
                let sample =
                    match tokio::task::spawn_blocking(move || services.sample_metrics()).await {
                        Ok(sample) => sample,
                        Err(error) => {
                            tracing::warn!(
                                event = "load_sample_failed",
                                %error,
                                "process load sample failed"
                            );
                            continue;
                        }
                    };
                if sample_tx.send(Message::SampleLoad(sample)).is_err() {
                    return;
                }
            }
        })
        .detach();
    }

    // The fleet-aware first-readiness gate: withhold the first health 200
    // until no donor is mid-handoff and every live peer publishes successor
    // capacity. CELLD_READY_FLEET_GATE_MS bounds the silent wait before celld
    // reports the blocking condition, but it cannot make an unsafe fleet
    // ready. Orchestrators key rollout advance on readiness, so a fail-open
    // deadline would erase the only signal that prevents another donor. The
    // gate is one-shot: once open, fleet state never demotes readiness, and a
    // gated node still serves its owned cells through peers.
    let ready_gate_ms: u64 = celld::env_vars::with_default("CELLD_READY_FLEET_GATE_MS", 120_000)?;
    match (&ready_ownership, ready_gate_ms) {
        (Some(ownership), gate_ms) if gate_ms > 0 => {
            let ownership = ownership.clone();
            let bucket = ownership.bucket_client();
            let gate_node = node.clone();
            let gate_flag = app.fleet_ready.clone();
            let max_restoring = max_activations as u64;
            tokio::spawn(async move {
                close_registry_gate(&ownership, &gate_node).await;
                let started = std::time::Instant::now();
                let mut deadline_reported = false;
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    let (current, peers) = tokio::join!(
                        celld::drain_token::read(&bucket),
                        ownership.read_capacity_peers()
                    );
                    // Judge lease and token expiry after the I/O. A slow list
                    // must not make a record live at the time before the read.
                    let now_ms = celld::ownership_store::now_ms();
                    let status = match (&current, &peers) {
                        (Ok(current), Ok(peers)) => celld_logic::drain::fleet_status(
                            current.as_ref().and_then(|current| current.token.as_ref()),
                            &gate_node,
                            now_ms,
                            peers,
                            max_restoring,
                        ),
                        // An unreadable store is not settled; the deadline
                        // bounds the wait.
                        _ => Err(celld_logic::drain::FleetUnsettled::Unreadable),
                    };
                    let waited_ms = started.elapsed().as_millis() as u64;
                    if status.is_ok() {
                        let readiness_reason = if peers.as_ref().ok().is_some_and(|peers| {
                            celld_logic::drain::joining_contributes_successor_capacity(
                                peers, &gate_node, now_ms,
                            )
                        }) {
                            "successor_capacity"
                        } else {
                            "fleet_settled"
                        };
                        gate_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                        tracing::info!(
                            event = "ready_gate_open",
                            readiness_reason,
                            waited_ms,
                            "the fleet is settled; serving readiness is open"
                        );
                        return;
                    }
                    if waited_ms >= gate_ms && !deadline_reported {
                        deadline_reported = true;
                        let holder = current
                            .as_ref()
                            .ok()
                            .and_then(|current| current.as_ref())
                            .and_then(|current| current.token.as_ref())
                            .map(|token| token.node.as_str())
                            .unwrap_or_default();
                        tracing::warn!(
                            event = "ready_gate_expired",
                            holder,
                            reason = ?status.err(),
                            waited_ms,
                            "the ready-gate observation deadline expired; readiness stays closed"
                        );
                    }
                }
            });
        }
        (Some(ownership), _) if celld::registry_seed::hold().is_pending() => {
            let (ownership, node, ready) =
                (ownership.clone(), node.clone(), app.fleet_ready.clone());
            tokio::spawn(async move {
                close_registry_gate(&ownership, &node).await;
                ready.store(true, std::sync::atomic::Ordering::SeqCst);
            });
        }
        _ => app
            .fleet_ready
            .store(true, std::sync::atomic::Ordering::SeqCst),
    }

    // Ownership balancing. Each node reads the shared fleet sample and, when it
    // is the densest node and a peer has room, hands a bounded batch of idle
    // cells through the drain's release-and-adopt pipeline. Cell moves need
    // no fleet-wide lock: the per-cell ownership CAS is the authority, and the
    // densest-node rule elects one donor per consistent sample. A donor
    // plans again only from leases sampled after its last batch had one
    // load-sample period to reach them, so no plan mixes counts from before
    // a batch with counts from after it.
    //
    // The same lease sample carries the bucket-format gate
    // (celld_logic::format): a node pages a large takeover only while every
    // live lease reads a paged epoch. The loop therefore runs even with
    // balancing off, at the balancing interval or FORMAT_GATE_SAMPLE_MS, and
    // the gate is judged before any balancing condition can skip the tick.
    // Off until the first sample, so a takeover in the first seconds of a
    // process clones, which is always safe.
    if let Some(ownership) = ready_ownership.clone() {
        let app = app.clone();
        let node = node.clone();
        let replication = explorer_replication.clone();
        let sample_ms = fleet_sample_ms;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(sample_ms));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut settled_after_ms = 0;
            loop {
                tick.tick().await;
                let now_ms = celld::ownership_store::now_ms();
                // The view is judged at the instant the sample was taken.
                // Its leases are copies that age while the real nodes renew,
                // and nodes started together renew in lock-step, so judged
                // at this node's clock a view a few seconds old shows every
                // lease dead at once: on the 2026-09-05 fleet that closed the
                // gate and skipped balancing on a third of the ticks.
                let (view_ms, peers) = match ownership.read_shared_capacity_peers(sample_ms).await {
                    Ok(view) => view,
                    Err(error) => {
                        // At info with the chain: a failed tick closes the
                        // format gate, and a fleet run has to say why.
                        tracing::info!(event = "fleet_sample_failed", error = format!("{error:#}"));
                        // A missing or in-flight refresh cannot keep granting
                        // format permission from an earlier fleet membership.
                        (now_ms, Vec::new())
                    }
                };
                // The claim marker: every live lease in the sample writes it, or the
                // sample could not be read and the claim path reads and lists.
                let markers_everywhere =
                    celld_logic::claim_marker::fleet_writes_markers(&peers, view_ms);
                if ownership.set_marker_fleet(view_ms, markers_everywhere) != markers_everywhere {
                    tracing::info!(
                        event = "claim_marker_fleet",
                        open = markers_everywhere,
                        live_leases = peers.iter().filter(|p| p.expires_ms > view_ms).count(),
                        view_age_ms = now_ms.saturating_sub(view_ms),
                        "every live lease writes the claim marker, or one does not"
                    );
                }
                if let Some(registry) = celld::registry::global() {
                    registry.set_fleet(
                        peers
                            .iter()
                            .filter(|peer| peer.expires_ms > view_ms && !peer.addr.is_empty())
                            .map(|peer| (peer.node.clone(), peer.addr.clone()))
                            .collect(),
                    );
                }
                if let Some(replication) = &replication {
                    let format = celld_logic::format::BUCKET_FORMAT;
                    let open = celld_logic::format::fleet_reads(&peers, view_ms, format);
                    if replication.set_paged_fleet(open) != open {
                        tracing::info!(
                            event = "paged_gate",
                            open,
                            format,
                            live_leases = peers.iter().filter(|p| p.expires_ms > view_ms).count(),
                            view_age_ms = now_ms.saturating_sub(view_ms),
                            "every live lease reads a paged epoch, or one does not"
                        );
                    }
                }
                if rebalance_interval_ms == 0 {
                    continue;
                }
                let paused = ownership
                    .live()
                    .rebalance_paused
                    .load(std::sync::atomic::Ordering::Relaxed);
                if !app.fleet_ready() || app.is_draining() || paused {
                    continue;
                }
                // One batch outstanding at a time, but one cell must not
                // hold the fleet: a cell whose proof cannot finish stays in
                // flight for a long time, and the densest node is the only
                // donor. Plan around it with the rest of the batch.
                let status = app.drain_status().await;
                let in_flight =
                    status.quiescing + status.evicting + status.releasing + status.adopting;
                if in_flight >= DEFAULT_REBALANCE_BATCH_CELLS {
                    continue;
                }
                let Some(cells) = celld_logic::rebalance::surplus(
                    &peers,
                    &node,
                    view_ms,
                    ownership.lease_ttl_ms(),
                    settled_after_ms,
                    DEFAULT_REBALANCE_BATCH_CELLS - in_flight,
                ) else {
                    continue;
                };
                tracing::info!(
                    event = "rebalance_batch",
                    cells,
                    "handing idle cells to peers below their ownership target"
                );
                if app.tx.send(Message::Rebalance { cells }).is_err() {
                    return;
                }
                settled_after_ms = now_ms + LOAD_SAMPLE_PERIOD.as_millis() as u64;
            }
        });
    }

    if let Some((client, ownership)) = wake_scan {
        let authority_wait_seconds = if clean_reload_candidate { 60 } else { 10 };
        let deadline = Instant::now() + std::time::Duration::from_secs(authority_wait_seconds);
        while !app.healthy().await {
            if Instant::now() >= deadline {
                anyhow::bail!("node authority was not established before wake scan");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // The boot scan acts for the fleet: it is what finds the alarms this
        // node's previous incarnation left behind, and any orphan that came
        // due while nothing was watching. It probes like the elected waker
        // does, so a rolling restart does not send every node the whole
        // fleet's due set once each.
        let boot_ms = now_ms();
        let live = celld::dead_node_gc::live_nodes(&client, boot_ms).await;
        let (due, _) = celld::wake::due_scan(&client, boot_ms as i64).await;
        for (cell, entry_ms) in celld::wake::elected_due(&ownership, &node, &live, due).await {
            let _ = app.tx.send(Message::WakeHint {
                cell,
                entry_ms,
                scope: celld_logic::WakeHintScope::Fleet,
            });
        }

        // And again, on a timer, for the rest of the process's life.
        //
        // The boot scan alone only covers alarms that came due while nothing
        // was watching *before this node started*. A node that dies while
        // this one is already running leaves its cells with armed alarms and
        // no owner, and nothing would look at them again until this process
        // restarted -- an alarm silently not firing, which is the one thing a
        // Durable Object is not allowed to do.
        //
        // Every node lists the due entries on its tick, because a node's own
        // dormant cells can carry alarms it has never loaded (a cell that
        // arrived by an ownership-only handoff), and only that node can wake
        // them. But only the node that holds the advisory waker role acts for
        // the fleet: it reads each due cell's owner outside the activation
        // queue and hints the orphans, while every other node hints with
        // `Owned` scope, which the core answers from memory. Before that
        // split, every node pushed the whole fleet's due set through its own
        // activation queue, one permit and one owner read per entry, and its
        // own alarm wakes queued behind them.
        //
        // Every decision about a hinted entry still stays in the core: a
        // hint for a cell this node already serves is ignored, and one for a
        // cell with a live owner elsewhere resolves to that owner rather
        // than stealing it.
        let tick_ms = celld::env_vars::positive::<u64>("CELLD_WAKER_TICK_MS")?.unwrap_or(60_000);
        celld::asyncrt::spawn(celld::wake::run_periodic(
            client,
            ownership,
            node.clone(),
            app.tx.clone(),
            tick_ms,
            max_resident > 0,
        ))
        .detach();
    }

    // Arm the schedule, then watch the pointer. Adoption arms it again, and
    // the watcher retries an arm that failed, so a cron change travels with
    // the deployment that carries it.
    let cron = CronArmer::with_bucket(deploy_bucket.clone());
    cron.ensure(app.clone());
    {
        let cron = cron.clone();
        let app = app.clone();
        tokio::spawn(async move {
            while rearm_rx.recv().await.is_some() {
                cron.rearm(app.clone());
            }
        });
    }
    {
        // An arm is trusted for a while, and then repeated, whatever the poll
        // interval of the pointer watcher is.
        let cron = cron.clone();
        let app = app.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(cron.until_refresh()).await;
                cron.ensure(app.clone());
            }
        });
    }
    if let Some(bucket) = deploy_bucket {
        celld::invoke::set_context(bucket.clone(), node.clone(), settings.region.clone());
        start_pointer_watcher(
            app.clone(),
            bucket,
            node.clone(),
            settings.region.clone(),
            reload_rx,
            cron,
        );
    }
    if let Some(client) = deploy_agent {
        celld::control_plane::start_deploy_agent(client.clone(), reload_tx.clone());
        let presence_app = app.clone();
        celld::control_plane::start_presence_agent(celld::control_plane::PresenceRuntime {
            s3: client,
            replication: explorer_replication,
            node_session_id: node,
            advertise,
            listen,
            credential_version: adapter_credential_version
                .expect("managed adapters have a credential version"),
            snapshot: Arc::new(move || {
                let app = presence_app.clone();
                Box::pin(async move { app.presence().await })
            }),
            reload: reload_tx.clone(),
        });
    }

    celld::cli_output::Output::new(celld::cli_output::Format::Text).line(format_args!(
        "celld listening on {} (ownership={ownership_name})",
        listener.local_addr()?
    ))?;
    celld::cli_output::Output::new(celld::cli_output::Format::Text).line(format_args!(
        "celld internal listening on {} (advertise={})",
        internal_listener.local_addr()?,
        app.advertise
    ))?;
    let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel();
    // A SIGTERM (systemd stop, `docker stop`, a Kubernetes pod delete) or a
    // SIGINT begins the same graceful shutdown as `POST /shutdown`, so the
    // orchestrator's ordinary stop drains and hands off instead of killing.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let (connection_drain_tx, connection_drain) = watch::channel(false);
    let shutdown_timing = celld::env_vars::shutdown_timing()?;
    let drain_ms = shutdown_timing.drain_no_progress_ms;
    let shutdown_total_ms = shutdown_timing.total_ms;
    let drain_token_wait_ms = shutdown_timing.drain_token_wait_ms;
    // A hung connection must not consume the whole preserve budget: the
    // semantic drain and the clean-reload certificate come out of the same
    // deadline.
    let connection_grace =
        CONNECTION_DRAIN_GRACE.min(std::time::Duration::from_millis(drain_ms / 4));
    let mut connections: FuturesUnordered<ConnectionFuture> = FuturesUnordered::new();
    let mut do_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut gate_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut service_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut queue_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut asset_calls: FuturesUnordered<AssetCallFuture> = FuturesUnordered::new();
    let mut websockets: FuturesUnordered<WebSocketFuture> = FuturesUnordered::new();
    let mut cache_prunes: FuturesUnordered<CachePruneFuture> = FuturesUnordered::new();
    let mut replication_health = tokio::time::interval(std::time::Duration::from_millis(250));
    let mut local_cache_prune = tokio::time::interval_at(
        tokio::time::Instant::now() + LOCAL_CACHE_PRUNE_PERIOD,
        LOCAL_CACHE_PRUNE_PERIOD,
    );
    local_cache_prune.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let shutdown_mode = loop {
        celld::asyncrt::select! {
            connection = listener.accept() => {
                let (stream, _) = connection?;
                connections.push(serve_http_connection(
                    stream,
                    HttpSurface::Public,
                    app.clone(),
                    shutdown_tx.clone(),
                    connection_drain.clone(),
                    connection_grace,
                ));
            }
            connection = internal_listener.accept() => {
                let (stream, _) = connection?;
                connections.push(serve_http_connection(
                    stream,
                    HttpSurface::Internal,
                    app.clone(),
                    shutdown_tx.clone(),
                    connection_drain.clone(),
                    connection_grace,
                ));
            }
            Some(()) = connections.next(), if !connections.is_empty() => {}
            call = do_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("Durable Object call channel closed");
                };
                do_calls.push(Box::pin(dispatch_do_call(app.clone(), call)));
            }
            Some(()) = do_calls.next(), if !do_calls.is_empty() => {}
            req = gate_rx.recv() => {
                let Some(req) = req else {
                    anyhow::bail!("output-gate channel closed");
                };
                gate_calls.push(Box::pin(dispatch_gate(app.clone(), req)));
            }
            Some(()) = gate_calls.next(), if !gate_calls.is_empty() => {}
            call = service_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("service call channel closed");
                };
                service_calls.push(Box::pin(dispatch_service_call(app.clone(), call)));
            }
            call = service_rpc_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("service RPC channel closed");
                };
                service_calls.push(Box::pin(dispatch_service_rpc(app.clone(), call)));
            }
            call = tail_dispatch_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("tail dispatch channel closed");
                };
                service_calls.push(Box::pin(dispatch_tail(app.clone(), call)));
            }
            Some(()) = service_calls.next(), if !service_calls.is_empty() => {}
            call = queue_dispatch_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("Queue dispatch channel closed");
                };
                queue_calls.push(Box::pin(dispatch_queue_batch(app.clone(), call)));
            }
            Some(()) = queue_calls.next(), if !queue_calls.is_empty() => {}
            call = rpc_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("Durable Object RPC channel closed");
                };
                do_calls.push(Box::pin(dispatch_rpc_call(app.clone(), call)));
            }
            call = asset_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("asset call channel closed");
                };
                asset_calls.push(Box::pin(dispatch_asset_call(app.clone(), call)));
            }
            Some(()) = asset_calls.next(), if !asset_calls.is_empty() => {}
            socket = websocket_rx.recv() => {
                let Some(socket) = socket else {
                    anyhow::bail!("WebSocket channel closed");
                };
                websockets.push(socket);
            }
            Some(()) = websockets.next(), if !websockets.is_empty() => {}
            _ = local_cache_prune.tick(), if local_cache_replication.is_some()
                && local_cache_max_bytes.is_some() && cache_prunes.is_empty() => {
                let replication = local_cache_replication.clone().unwrap();
                let max_bytes = local_cache_max_bytes.unwrap();
                cache_prunes.push(Box::pin(async move {
                    let result = celld::asyncrt::blocking(move || {
                        replication.prune_local_cache(max_bytes)
                    }).await;
                    (max_bytes, result)
                }));
            }
            Some((max_bytes, result)) = cache_prunes.next(), if !cache_prunes.is_empty() => {
                match result {
                    Ok(Ok((kept, evicted, bytes))) if evicted > 0 => {
                        tracing::info!(
                            event = "local_cache_pruned",
                            kept,
                            evicted,
                            bytes,
                            max_bytes,
                            "pruned least-recently-used eviction snapshots"
                        );
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "local cache inventory failed");
                    }
                    Err(error) => {
                        tracing::warn!(%error, "local cache pruning task failed");
                    }
                }
            }
            outbound = outbound_ws_rx.recv() => {
                let Some(outbound) = outbound else {
                    anyhow::bail!("outbound WebSocket channel closed");
                };
                let app = app.clone();
                websockets.push(Box::pin(async move {
                    if let Err(error) = outbound_websocket_task(app, outbound).await {
                        eprintln!("celld outbound WebSocket failed: {error:#}");
                    }
                }));
            }
            mode = shutdown_rx.recv() => break mode.unwrap_or(ShutdownMode::Handoff),
            _ = sigterm.recv() => break ShutdownMode::Handoff,
            _ = sigint.recv() => break ShutdownMode::Handoff,
            code = fence_rx.recv() => {
                exit_flushed(code.unwrap_or(3));
            }
            actor_exit = actor_exit_rx.recv() => {
                let error = match actor_exit {
                    Some(Err(error)) => error,
                    Some(Ok(())) => "the core actor stopped unexpectedly".to_string(),
                    None => "the core actor thread panicked".to_string(),
                };
                tracing::error!(
                    event = "core_actor_exit",
                    %error,
                    "SELF-FENCE: the core actor exited unexpectedly"
                );
                exit_flushed(3);
            }
            _ = replication_health.tick() => {
                if let Some(runtime) = &app.runtime {
                    match runtime.replication_status() {
                        Ok(None) => {}
                        Ok(Some(status)) => {
                            eprintln!("SELF-FENCE: replication process exited unexpectedly: {status}");
                            exit_flushed(3);
                        }
                        Err(error) => {
                            eprintln!("SELF-FENCE: replication process health check failed: {error}");
                            exit_flushed(3);
                        }
                    }
                }
            }
        }
    };
    // This deadline starts at the stop signal and covers token acquisition,
    // request drain, ownership handoff, transport flush, and local durability
    // shutdown. Progress can extend only the inner stall deadline. The
    // absolute bound leaves the orchestrator time to observe an orderly exit
    // instead of replacing a progressing donor with SIGKILL.
    let shutdown_started = tokio::time::Instant::now();
    let process_deadline = shutdown_started + std::time::Duration::from_millis(shutdown_total_ms);
    // A donor normally spends its complete budget making safe handoff
    // progress. Reserve at most one second, and never more than ten percent of
    // a short configured budget, for the token CAS. Otherwise a deadline-cut
    // donor leaves the replacement behind the 120-second token TTL and turns
    // serialization into artificial rollout recovery.
    let token_release_reserve_ms = if shutdown_mode == ShutdownMode::Handoff
        && fleet_bucket.is_some()
        && drain_token_wait_ms > 0
    {
        (shutdown_total_ms / 10).min(1_000)
    } else {
        0
    };
    let handoff_deadline =
        process_deadline - std::time::Duration::from_millis(token_release_reserve_ms);
    // Stop public admission immediately. Before a handoff changes any cell
    // lifecycle, finish the public requests which crossed the old admission
    // gate. A DO call reaches its output gate only after it writes, so
    // beginning the final durability cut first would let that call cross the
    // cut without a core activity pin. Peer connections stay open:
    // cells outside the current batch must remain reachable during handoff.
    app.draining
        .store(true, std::sync::atomic::Ordering::SeqCst);
    // Tell the fleet through the lease, renewed at once, before the node
    // exits: a node that recruits log members passes over a stopping peer.
    if let Some(ownership) = &ready_ownership {
        ownership
            .live()
            .stopping
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = app.tx.send(Message::NudgeNodeLease);
    }
    let stall_window = std::time::Duration::from_millis(drain_ms);
    // New drain-time connections need a fresh watch version. A receiver cloned
    // from `connection_drain` after its signal would close immediately, before
    // it could serve a health response or authenticated peer request.
    let (drain_connection_tx, drain_connection) = watch::channel(false);
    let mut drain_connections: FuturesUnordered<ConnectionFuture> = FuturesUnordered::new();
    // Each acceptor waits until this loop receives its previous connection.
    // One surface therefore cannot occupy both slots and block the other.
    let (shutdown_connection_tx, mut shutdown_connection_rx) = mpsc::channel(2);
    {
        spawn_shutdown_acceptor(
            listener,
            HttpSurface::Public,
            shutdown_connection_tx.clone(),
        );
        spawn_shutdown_acceptor(
            internal_listener,
            HttpSurface::Internal,
            shutdown_connection_tx,
        );
    }
    let mut drain_token_hold: Option<celld::drain_token::Hold> = None;
    let handoff_started = if shutdown_mode == ShutdownMode::Handoff {
        // Serialize donors: claim the fleet drain token beside the
        // admitted-request drain, so simultaneous stop signals hand off one
        // node at a time. A waiting donor keeps serving peers and refuses
        // new handoffs because it is already draining. The wait has its own
        // bound inside the task; the pre-drain deadline never covers it.
        let drain_token: Arc<std::sync::Mutex<Option<celld::drain_token::Outcome>>> =
            Arc::new(std::sync::Mutex::new(None));
        match &fleet_bucket {
            Some(bucket) if drain_token_wait_ms > 0 => {
                let bucket = bucket.clone();
                let slot = drain_token.clone();
                let token_node = clean_reload_node.clone();
                let baseline_ownership = ready_ownership.clone();
                let wait = std::time::Duration::from_millis(drain_token_wait_ms)
                    .min(handoff_deadline.saturating_duration_since(tokio::time::Instant::now()));
                tokio::spawn(async move {
                    let now_ms = celld::ownership_store::now_ms();
                    let restoration_baseline = match baseline_ownership {
                        Some(ownership) => match ownership.read_capacity_peers().await {
                            Ok(peers) => {
                                let mut baseline = peers
                                    .into_iter()
                                    .filter(|peer| peer.expires_ms > now_ms)
                                    .map(|peer| celld_logic::drain::RestorationBaseline {
                                        node: peer.node,
                                        restoring: peer.restoring,
                                    })
                                    .collect::<Vec<_>>();
                                baseline.sort_by(|left, right| left.node.cmp(&right.node));
                                baseline
                            }
                            Err(error) => {
                                tracing::warn!(
                                    event = "drain_restoration_baseline_unavailable",
                                    %error,
                                    "the donor could not snapshot the pre-drain restore baseline"
                                );
                                Vec::new()
                            }
                        },
                        None => Vec::new(),
                    };
                    tracing::info!(
                        event = "drain_restoration_baseline",
                        nodes = restoration_baseline.len(),
                        maximum = restoration_baseline
                            .iter()
                            .map(|baseline| baseline.restoring)
                            .max()
                            .unwrap_or(0),
                        "captured the pre-drain restore baseline"
                    );
                    let outcome = celld::drain_token::acquire(
                        &bucket,
                        &token_node,
                        wait,
                        restoration_baseline,
                    )
                    .await;
                    *slot.lock().expect("drain token slot") = Some(outcome);
                });
            }
            _ => {
                *drain_token.lock().expect("drain token slot") =
                    Some(celld::drain_token::Outcome::Disabled);
            }
        }
        let pre_drain_deadline = (tokio::time::Instant::now() + stall_window).min(handoff_deadline);
        let mut pre_drain_tick = tokio::time::interval(std::time::Duration::from_millis(5));
        let mut admitted = None;
        let admitted_drained = loop {
            if admitted.is_none() && app.public_in_flight() == 0 {
                admitted = Some(true);
            }
            if let Some(admitted_drained) = admitted {
                let token_ready = drain_token.lock().expect("drain token slot").is_some();
                if token_ready {
                    break admitted_drained;
                }
            }
            celld::asyncrt::select! {
                _ = tokio::time::sleep_until(pre_drain_deadline), if admitted.is_none() => {
                    admitted = Some(false);
                }
                _ = tokio::time::sleep_until(handoff_deadline) => break false,
                _ = pre_drain_tick.tick() => {}
                connection = shutdown_connection_rx.recv() => {
                    let Some(connection) = connection else {
                        anyhow::bail!("shutdown listener tasks stopped during pre-drain");
                    };
                    drain_connections.push(serve_http_connection(
                        connection.stream,
                        connection.surface,
                        app.clone(),
                        shutdown_tx.clone(),
                        drain_connection.clone(),
                        connection_grace,
                    ));
                    let _ = connection.received.send(());
                }
                Some(_) = drain_connections.next(), if !drain_connections.is_empty() => {}
                Some(_) = connections.next(), if !connections.is_empty() => {}
                call = do_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Durable Object call channel closed during shutdown pre-drain");
                    };
                    do_calls.push(Box::pin(dispatch_do_call(app.clone(), call)));
                }
                Some(_) = do_calls.next(), if !do_calls.is_empty() => {}
                req = gate_rx.recv() => {
                    let Some(req) = req else {
                        anyhow::bail!("output-gate channel closed during shutdown pre-drain");
                    };
                    gate_calls.push(Box::pin(dispatch_gate(app.clone(), req)));
                }
                Some(_) = gate_calls.next(), if !gate_calls.is_empty() => {}
                call = service_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("service call channel closed during shutdown pre-drain");
                    };
                    service_calls.push(Box::pin(dispatch_service_call(app.clone(), call)));
                }
                call = service_rpc_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("service RPC channel closed during shutdown pre-drain");
                    };
                    service_calls.push(Box::pin(dispatch_service_rpc(app.clone(), call)));
                }
                call = tail_dispatch_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("tail dispatch channel closed during shutdown pre-drain");
                    };
                    service_calls.push(Box::pin(dispatch_tail(app.clone(), call)));
                }
                Some(_) = service_calls.next(), if !service_calls.is_empty() => {}
                call = queue_dispatch_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Queue dispatch channel closed during shutdown pre-drain");
                    };
                    queue_calls.push(Box::pin(dispatch_queue_batch(app.clone(), call)));
                }
                Some(_) = queue_calls.next(), if !queue_calls.is_empty() => {}
                call = rpc_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Durable Object RPC channel closed during shutdown pre-drain");
                    };
                    do_calls.push(Box::pin(dispatch_rpc_call(app.clone(), call)));
                }
                call = asset_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("asset call channel closed during shutdown pre-drain");
                    };
                    asset_calls.push(Box::pin(dispatch_asset_call(app.clone(), call)));
                }
                Some(_) = asset_calls.next(), if !asset_calls.is_empty() => {}
                code = fence_rx.recv() => exit_flushed(code.unwrap_or(3)),
                actor_exit = actor_exit_rx.recv() => {
                    let error = match actor_exit {
                        Some(Err(error)) => error,
                        Some(Ok(())) => "the core actor stopped unexpectedly".to_string(),
                        None => "the core actor thread panicked".to_string(),
                    };
                    tracing::error!(event = "core_actor_exit", %error, "SELF-FENCE during shutdown pre-drain");
                    exit_flushed(3);
                }
            }
        };
        drain_token_hold = match drain_token.lock().expect("drain token slot").take() {
            Some(celld::drain_token::Outcome::Acquired(hold)) => Some(hold),
            _ => None,
        };
        if !admitted_drained {
            tracing::warn!(
                event = "shutdown_pre_drain_forced",
                public_in_flight = app.public_in_flight(),
                do_calls = do_calls.len(),
                gate_calls = gate_calls.len(),
                service_calls = service_calls.len(),
                queue_calls = queue_calls.len(),
                asset_calls = asset_calls.len(),
                grace_ms = stall_window.as_millis(),
                "shutdown reached its admitted-request deadline before cell handoff"
            );
        }
        if admitted_drained {
            let _ = app.tx.send(Message::ReleaseAll);
        }
        admitted_drained
    } else {
        let _ = connection_drain_tx.send(true);
        let _ = app.tx.send(Message::BeginPreserve);
        true
    };
    // Progress extends the stall deadline, but never the complete process
    // deadline. A deadline-cut cell keeps its durable owner record and follows
    // the same lease-expiry recovery path as an abrupt process loss.
    let mut stall_deadline = (tokio::time::Instant::now() + stall_window).min(handoff_deadline);
    let mut handed_off = 0;
    let mut process_deadline_fired = false;
    let mut handoff = tokio::time::interval(std::time::Duration::from_millis(50));
    let mut containers_reaped = false;
    let drained = if shutdown_mode == ShutdownMode::Handoff && !handoff_started {
        false
    } else {
        loop {
            let requests_drained = connections.is_empty()
                && do_calls.is_empty()
                && gate_calls.is_empty()
                && service_calls.is_empty()
                && queue_calls.is_empty()
                && asset_calls.is_empty();
            let shell_drained = requests_drained && websockets.is_empty();
            // The actor can be busy driving an immediate-effect failure loop, so
            // a status request is not itself allowed to bypass the drain deadline.
            let status = before_process_deadline(
                handoff_deadline,
                tokio::time::timeout(std::time::Duration::from_millis(50), app.drain_status()),
            )
            .await
            .and_then(Result::ok);
            if shutdown_mode == ShutdownMode::Handoff
                && status.is_some_and(|status| status.handed_off > handed_off)
            {
                handed_off = status.expect("checked drain status").handed_off;
                stall_deadline = (tokio::time::Instant::now() + stall_window).min(handoff_deadline);
            }
            // A drain that makes progress can outlive the token TTL, so the
            // holder renews and only a dead holder lets the token lapse.
            let renew_due = drain_token_hold.as_ref().is_some_and(|hold| {
                celld::drain_token::renew_due(hold, celld::ownership_store::now_ms())
            });
            if renew_due {
                let mut lost = false;
                if let (Some(bucket), Some(hold)) = (&fleet_bucket, drain_token_hold.as_mut()) {
                    let Some(renewed) = before_process_deadline(
                        handoff_deadline,
                        celld::drain_token::renew(bucket, &clean_reload_node, hold),
                    )
                    .await
                    else {
                        process_deadline_fired = true;
                        break false;
                    };
                    lost = !renewed;
                }
                if lost {
                    drain_token_hold = None;
                }
            }
            let core_drained = status.is_some_and(|status| match shutdown_mode {
                ShutdownMode::Handoff => {
                    status.occupied == 0
                        && status.activating == 0
                        && status.quiescing == 0
                        && status.evicting == 0
                        && status.releasing == 0
                        && status.adopting == 0
                }
                ShutdownMode::Preserve => status.activating == 0 && status.evicting == 0,
            });
            let completely_drained = match shutdown_mode {
                ShutdownMode::Handoff => core_drained,
                ShutdownMode::Preserve => shell_drained && core_drained,
            };
            if completely_drained {
                break true;
            }
            // A preserve drain keeps its objects resident, so a socket an
            // object holds into its container never ends on its own and
            // the drain would sit out its whole deadline on it (the Sandbox
            // SDK's RPC transport is one such socket). The containers are
            // destroyed at exit anyway; destroying them once every request
            // has answered ends those sockets now.
            if !containers_reaped
                && shutdown_mode == ShutdownMode::Preserve
                && requests_drained
                && core_drained
            {
                containers_reaped = true;
                before_process_deadline(handoff_deadline, celld::container::shutdown()).await;
                continue;
            }
            celld::asyncrt::select! {
                _ = tokio::time::sleep_until(stall_deadline) => {
                    process_deadline_fired = tokio::time::Instant::now() >= handoff_deadline;
                    break false;
                },
                _ = handoff.tick() => {}
                connection = shutdown_connection_rx.recv() => {
                    let Some(connection) = connection else {
                        anyhow::bail!("shutdown listener tasks stopped during drain");
                    };
                    drain_connections.push(serve_http_connection(
                        connection.stream,
                        connection.surface,
                        app.clone(),
                        shutdown_tx.clone(),
                        drain_connection.clone(),
                        connection_grace,
                    ));
                    let _ = connection.received.send(());
                }
                Some(_) = drain_connections.next(), if !drain_connections.is_empty() => {}
                Some(_) = connections.next(), if !connections.is_empty() => {}
                call = do_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Durable Object call channel closed during shutdown");
                    };
                    do_calls.push(Box::pin(dispatch_do_call(app.clone(), call)));
                }
                Some(_) = do_calls.next(), if !do_calls.is_empty() => {}
                req = gate_rx.recv() => {
                    let Some(req) = req else {
                        anyhow::bail!("output-gate channel closed during shutdown");
                    };
                    gate_calls.push(Box::pin(dispatch_gate(app.clone(), req)));
                }
                Some(_) = gate_calls.next(), if !gate_calls.is_empty() => {}
                call = service_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("service call channel closed during shutdown");
                    };
                    service_calls.push(Box::pin(dispatch_service_call(app.clone(), call)));
                }
                call = service_rpc_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("service RPC channel closed during shutdown");
                    };
                    service_calls.push(Box::pin(dispatch_service_rpc(app.clone(), call)));
                }
                call = tail_dispatch_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("tail dispatch channel closed during shutdown");
                    };
                    service_calls.push(Box::pin(dispatch_tail(app.clone(), call)));
                }
                Some(_) = service_calls.next(), if !service_calls.is_empty() => {}
                call = queue_dispatch_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Queue dispatch channel closed during shutdown");
                    };
                    queue_calls.push(Box::pin(dispatch_queue_batch(app.clone(), call)));
                }
                Some(_) = queue_calls.next(), if !queue_calls.is_empty() => {}
                call = rpc_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Durable Object RPC channel closed during shutdown");
                    };
                    do_calls.push(Box::pin(dispatch_rpc_call(app.clone(), call)));
                }
                call = asset_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("asset call channel closed during shutdown");
                    };
                    asset_calls.push(Box::pin(dispatch_asset_call(app.clone(), call)));
                }
                Some(_) = asset_calls.next(), if !asset_calls.is_empty() => {}
                socket = websocket_rx.recv() => {
                    let Some(socket) = socket else {
                        anyhow::bail!("WebSocket channel closed during shutdown");
                    };
                    websockets.push(socket);
                }
                outbound = outbound_ws_rx.recv() => {
                    let Some(outbound) = outbound else {
                        anyhow::bail!("outbound WebSocket channel closed during shutdown");
                    };
                    let app = app.clone();
                    websockets.push(Box::pin(async move {
                        if let Err(error) = outbound_websocket_task(app, outbound).await {
                            eprintln!("celld outbound WebSocket failed: {error:#}");
                        }
                    }));
                }
                Some(_) = websockets.next(), if !websockets.is_empty() => {}
                code = fence_rx.recv() => exit_flushed(code.unwrap_or(3)),
                actor_exit = actor_exit_rx.recv() => {
                    let error = match actor_exit {
                        Some(Err(error)) => error,
                        Some(Ok(())) => "the core actor stopped unexpectedly".to_string(),
                        None => "the core actor thread panicked".to_string(),
                    };
                    tracing::error!(event = "core_actor_exit", %error, "SELF-FENCE during shutdown");
                    exit_flushed(3);
                }
            }
        }
    };
    let _ = connection_drain_tx.send(true);
    let _ = drain_connection_tx.send(true);
    // Release the token whether or not the drain completed: the process is
    // about to exit either way, and the next donor must not wait out the TTL.
    // The connection flush below needs nothing from the token, so releasing
    // first keeps the next donor off the TTL during the flush grace.
    if let (Some(bucket), Some(hold)) = (&fleet_bucket, drain_token_hold.take()) {
        if before_process_deadline(
            process_deadline,
            celld::drain_token::release(bucket, &clean_reload_node, hold),
        )
        .await
        .is_none()
        {
            tracing::warn!(
                event = "drain_token_release_deadline",
                "the process deadline skipped or cancelled the drain token release; the TTL bounds the residue"
            );
        }
    }
    if !handoff_started {
        tracing::error!(
            event = "shutdown_handoff_not_started",
            drain_ms,
            admitted_public = app.public_in_flight(),
            "the shutdown pre-drain did not finish"
        );
    } else if !drained && shutdown_mode == ShutdownMode::Handoff {
        let drain_state = before_process_deadline(
            process_deadline,
            tokio::time::timeout(std::time::Duration::from_millis(50), app.snapshot()),
        )
        .await
        .and_then(Result::ok)
        .unwrap_or_else(|| "{\"error\":\"process_deadline\"}".to_string());
        match before_process_deadline(
            process_deadline,
            tokio::time::timeout(
                std::time::Duration::from_millis(50),
                app.drain_status(),
            ),
        )
        .await
        .and_then(Result::ok)
        {
            Some(status) => tracing::error!(
                event = "shutdown_handoff_stalled",
                drain_ms,
                shutdown_total_ms,
                process_deadline_fired,
                occupied = status.occupied,
                activating = status.activating,
                quiescing = status.quiescing,
                evicting = status.evicting,
                releasing = status.releasing,
                adopting = status.adopting,
                handed_off = status.handed_off,
                drain_state,
                "the shutdown handoff made no progress"
            ),
            None => tracing::error!(
                event = "shutdown_handoff_stalled",
                drain_ms,
                shutdown_total_ms,
                process_deadline_fired,
                drain_state,
                "the shutdown handoff made no observable progress because the core status was unavailable"
            ),
        }
    } else if !drained {
        eprintln!(
            "celld preserve drain reached its {drain_ms}ms deadline: connections={} do_calls={} gate_calls={} service_calls={} queue_calls={} asset_calls={} websockets={}",
            connections.len(),
            do_calls.len(),
            gate_calls.len(),
            service_calls.len(),
            queue_calls.len(),
            asset_calls.len(),
            websockets.len(),
        );
    }
    // Let every accepted connection FINISH its current response before the
    // process exits. The demand-driven drain can complete in milliseconds
    // on a quiet node, and exit_flushed is a hard process::exit — without
    // this wait, a diagnostic request accepted during the drain window is
    // reset mid-response, and a WebSocket close frame written during the
    // release races the exit (#262). The watches above already told each
    // connection to close after the response it is serving, so this drains
    // fast; the grace only bounds a stuck peer. The dispatch sets (do_calls,
    // gate_calls, service_calls, asset_calls) are NOT polled here: a
    // connection whose response depends on one stalls for the grace and is
    // then cut, so a drain-window internal route must never dispatch into a
    // cell. Today none does — /state, /health, and /peer/abort answer from the
    // shell.
    // The backstop for a handoff cut by its deadline: a cell left behind
    // must not leave its container running until the next start of this
    // node reaps it. Idempotent after the preserve drain's own call.
    before_process_deadline(process_deadline, celld::container::shutdown()).await;
    let flush_connections = async {
        while drain_connections.next().await.is_some() {}
        while connections.next().await.is_some() {}
        while websockets.next().await.is_some() {}
    };
    flush_shutdown_connections(
        process_deadline,
        celld::js::ws_await_all_flushes(),
        flush_connections,
    )
    .await;
    // A preserved restart under records that name a session: before the log is
    // sealed, replace the oldest carried tag in the records of the cells that
    // still have it, so the successor's set holds every tag in use. A failure
    // leaves no marker, and the next process starts by the normal path.
    let mut reload_session: Option<celld::runtime::ReloadSession> = None;
    let mut reload_session_ok = true;
    if shutdown_mode == ShutdownMode::Preserve && drained {
        if let (Some(session), Some(bucket_ownership)) =
            (celld::session::current(), ready_ownership.as_ref())
        {
            let prepared = match before_process_deadline(process_deadline, app.presence()).await {
                Some(Some(presence)) => {
                    let prepared = before_process_deadline(
                        process_deadline,
                        celld::session::prepare_reload(session, bucket_ownership, &presence.cells),
                    )
                    .await;
                    prepared.ok_or("timeout while naming the session in the cell records")
                }
                Some(None) => Err("no snapshot of the resident cells"),
                None => Err("timeout while reading the resident cells"),
            };
            match prepared {
                Ok(Ok(prepared)) => reload_session = Some(prepared),
                Ok(Err(error)) => {
                    reload_session_ok = false;
                    tracing::warn!(
                        event = "clean_reload_abandoned",
                        %error,
                        "could not name the session in the records of the resident cells"
                    );
                }
                Err(reason) => {
                    reload_session_ok = false;
                    tracing::warn!(
                        event = "clean_reload_abandoned",
                        reason,
                        "could not name the session in the records of the resident cells"
                    );
                }
            }
        }
    }
    // The graceful-shutdown drain point: seal our node-log record so the
    // next incarnation starts with no gather. Guarded inside — it seals
    // only when every shipped frame is bucket-covered.
    let durability_quiesced = if let Some(owner) = &mut durability_owner {
        let remaining = process_deadline.saturating_duration_since(tokio::time::Instant::now());
        let completed = if remaining.is_zero() {
            owner.stop_local_now();
            false
        } else {
            owner.quiesce_and_seal_within(remaining).await
        };
        if !completed {
            eprintln!("celld durability quiesce exceeded the process deadline");
        }
        completed
    } else {
        true
    };
    // Preparation captures and uploads each stopped cell's exact database
    // position. A failed proof abandons the marker and leaves normal startup
    // to reconcile the preserved files against bucket coverage.
    if reload_session_ok && clean_reload_is_eligible(durability_quiesced, drained, shutdown_mode) {
        let presence = before_process_deadline(process_deadline, app.presence()).await;
        let prepared = match (&app.runtime, presence) {
            (Some(runtime), Some(Some(presence))) => {
                before_process_deadline(
                    process_deadline,
                    runtime.prepare_clean_reload(&presence.cells),
                )
                .await
            }
            (_, Some(None)) | (None, Some(Some(_))) => Some(Err(anyhow::anyhow!(
                "clean reload requires a runtime and a resident snapshot"
            ))),
            (_, None) => None,
        };
        match prepared {
            Some(Ok(pruned)) => {
                match before_process_deadline(process_deadline, app.healthy()).await {
                    Some(true) => match celld::runtime::write_clean_reload_marker(
                        &data_dir,
                        &clean_reload_node,
                        &process_generation,
                        reload_session.as_ref(),
                    ) {
                        Ok(()) => tracing::info!(
                            event = "clean_reload_prepared",
                            stale_live_databases_pruned = pruned,
                            "prepared local cells for an exact-generation reload"
                        ),
                        Err(error) => tracing::warn!(
                            event = "clean_reload_abandoned",
                            %error,
                            "could not publish the clean local reload certificate"
                        ),
                    },
                    Some(false) => tracing::warn!(
                        event = "clean_reload_abandoned",
                        "node authority was lost while local cells were closing"
                    ),
                    None => tracing::warn!(
                        event = "clean_reload_abandoned",
                        "the process deadline skipped the final authority check"
                    ),
                }
            }
            Some(Err(error)) => tracing::warn!(
                event = "clean_reload_abandoned",
                %error,
                "local reload preparation failed; replacement will use normal recovery"
            ),
            None => tracing::warn!(
                event = "clean_reload_abandoned",
                "local reload preparation exceeded the shutdown deadline"
            ),
        }
    }
    if let Some(owner) = &mut durability_owner {
        let remaining = process_deadline.saturating_duration_since(tokio::time::Instant::now());
        let completed = if remaining.is_zero() {
            owner.stop_local_now();
            false
        } else {
            owner.shutdown_local_within(remaining).await
        };
        if !completed {
            eprintln!("celld local durability shutdown exceeded the process deadline");
        }
    }
    // A test holds the process here, after the replicator took its handles,
    // so that the stops the deadline cut retry against a replicator that has
    // none: the window that a real exit leaves open for a moment only.
    if let Some(hold) = std::env::var("CELLD_TEST_HOLD_AFTER_SHUTDOWN_MS")
        .ok()
        .and_then(|ms| ms.parse::<u64>().ok())
    {
        eprintln!("celld test: holding after the replicator shut down");
        tokio::time::sleep(std::time::Duration::from_millis(hold)).await;
    }
    // Exit without unwinding. Returning from here drops the tokio runtime
    // and the V8 platform underneath tasks and isolates that are still
    // alive -- on a deadline-cut drain that teardown segfaults (status 139
    // observed fleet-wide, 2026-08-10). Nothing below needs a destructor:
    // every release the drain completed proved durability first, and a
    // cell the deadline cut off keeps its owner record exactly as a kill
    // would have left it.
    exit_flushed(0);
}

use celld::machine::{
    lease_ttl_ms_from_environment, local_cache_max_bytes_from_environment, random_node_session_id,
    random_peer_key, DEFAULT_MAX_OUTBOUND_WEBSOCKETS, PEER_CONNECT_TIMEOUT,
};

/// Signals cancellation when the connection handling this request goes away.
struct HangUp(Option<oneshot::Sender<()>>);

impl Drop for HangUp {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

/// Abandons a forwarded fetch on the owner when the peer connection carrying
/// it goes away. After the handler answers, a drop cancels only its response
/// body pin because the isolate has no unanswered request left to abort.
struct AbortPeerFetchOnHangUp {
    runtime: RuntimeManager,
    scope: String,
    request_id: Option<celld::js::RequestId>,
    drain_pins: DrainPinRegistry,
    handler_active: bool,
}

impl AbortPeerFetchOnHangUp {
    fn disarm(&mut self) {
        self.request_id = None;
    }

    fn handler_answered(&mut self) {
        self.handler_active = false;
    }
}

impl Drop for AbortPeerFetchOnHangUp {
    fn drop(&mut self) {
        if let Some(request_id) = self.request_id {
            let _ = self
                .drain_pins
                .cancel_request(request_id, "peer_connection_closed");
            if self.handler_active {
                self.runtime.abort_fetch(&self.scope, request_id);
            }
        }
    }
}

fn forwarder_response_stream(
    stream: celld::js::HttpChunkStream,
    mut abort: RemoteFetchAbortGuard,
) -> celld::js::HttpChunkStream {
    abort.body_active();
    Box::pin(futures_util::stream::unfold(
        (stream, Some(abort)),
        |(mut stream, mut abort)| async move {
            match stream.next().await {
                Some(chunk) => {
                    // An upstream body error already ended the owner
                    // transport. A second connection carrying an abort adds
                    // no signal; only a downstream drop while the upstream is
                    // still live needs the explicit peer request.
                    if chunk.is_err() {
                        if let Some(mut abort) = abort.take() {
                            abort.disarm();
                        }
                    }
                    Some((chunk, (stream, abort)))
                }
                None => {
                    if let Some(mut abort) = abort.take() {
                        abort.disarm();
                    }
                    None
                }
            }
        },
    ))
}

#[cfg(test)]
#[path = "main/cron_sweep_tests.rs"]
mod cron_sweep_tests;

#[cfg(test)]
#[path = "main/retryable_cancel_tests.rs"]
mod retryable_cancel_tests;

#[cfg(test)]
#[path = "test_stub.rs"]
mod test_stub;

#[cfg(test)]
#[path = "main/operator_token_tests.rs"]
mod operator_token_tests;

#[cfg(test)]
#[path = "main/boot_listener_tests.rs"]
mod boot_listener_tests;

#[cfg(test)]
#[path = "main/worker_response_header_tests.rs"]
mod worker_response_header_tests;
