// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A minimal Docker Engine API client over the daemon's unix socket.
//!
//! One HTTP/1.1 connection per call: the daemon is local, the calls are
//! rare (a container starts once), and a pooled client would have to be
//! taught about hijacked exec streams and long-polled waits anyway. Podman
//! serves the same API on its own socket, so nothing here names Docker
//! beyond the default socket path.

use anyhow::{anyhow, Context};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, CONTENT_TYPE, HOST, UPGRADE};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::UnixStream;

/// Unversioned paths: the daemon answers with its newest API, and every
/// call here uses fields that have been stable since API 1.24. A pinned
/// version is refused by a daemon whose minimum moved past it, which Docker
/// 29 did for 1.41.
const API: &str = "";

/// How long a single-shot control call may take: an inspect, a kill, an
/// exec create, a resize. The daemon is local, so one that has not answered
/// is stuck, and a start that waited on it would never fail.
pub const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);

/// The same for a call that creates, starts, or removes a container, which
/// can wait on the disk and on the runtime.
pub const LIFECYCLE_TIMEOUT: Duration = Duration::from_secs(60);

/// How long an engine may take nothing of an image that is being loaded into it
/// before the load is given up. The engine is local, so one that reads nothing
/// for this long has stopped.
pub const LOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(120);

/// The kind of time a request is given; see [`budget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Budget {
    /// A single-shot control call.
    Control,
    /// A call that creates, starts, or removes a container.
    Lifecycle,
    /// A long-poll, which answers when the container exits.
    Wait,
}

/// The budget of a request.
///
/// The policy is by request and not by caller, so a call added later is
/// bounded unless it is a long-poll. `wait` can take days. An image load and
/// a hijacked exec do not come through `call`, and are not bounded either.
pub fn budget(method: &str, path: &str) -> Budget {
    let path = path.split('?').next().unwrap_or(path);
    if path.ends_with("/wait") {
        return Budget::Wait;
    }
    let lifecycle = match method {
        "DELETE" => path.starts_with("/containers/"),
        "POST" => {
            path == "/containers/create"
                || (path.starts_with("/containers/") && path.ends_with("/start"))
        }
        _ => false,
    };
    if lifecycle {
        Budget::Lifecycle
    } else {
        Budget::Control
    }
}

#[derive(Clone, Debug)]
pub struct Docker {
    socket: PathBuf,
    control: Duration,
    lifecycle: Duration,
    load_idle: Duration,
}

/// A raw bidirectional stream the daemon hijacked for an exec or attach.
pub trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

pub struct Reply {
    pub status: StatusCode,
    pub body: Bytes,
}

impl Reply {
    pub fn json(&self) -> anyhow::Result<serde_json::Value> {
        serde_json::from_slice(&self.body).context("decode Docker response")
    }

    /// The daemon's `message` field, or the raw body.
    pub fn message(&self) -> String {
        self.json()
            .ok()
            .and_then(|value| value.get("message")?.as_str().map(str::to_string))
            .unwrap_or_else(|| String::from_utf8_lossy(&self.body).into_owned())
    }
}

impl Docker {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
            control: CONTROL_TIMEOUT,
            lifecycle: LIFECYCLE_TIMEOUT,
            load_idle: LOAD_IDLE_TIMEOUT,
        }
    }

    /// The same daemon with other limits, for a test that cannot wait for
    /// the real ones: the seam that lets a test see a create the daemon never
    /// answers in time.
    #[cfg(test)]
    pub(crate) fn with_timeouts(mut self, control: Duration, lifecycle: Duration) -> Self {
        self.control = control;
        self.lifecycle = lifecycle;
        self
    }

    /// The same daemon that stops waiting for an image load that it does not
    /// read, after `idle`.
    #[cfg(test)]
    pub(crate) fn with_load_idle(mut self, idle: Duration) -> Self {
        self.load_idle = idle;
        self
    }

    /// The daemon socket: `DOCKER_HOST` when it names a unix socket, else
    /// the first of the well-known paths that exists. Docker Desktop and
    /// OrbStack put theirs under the home directory; Linux under `/var/run`.
    pub fn discover() -> Option<Self> {
        if let Ok(host) = std::env::var("DOCKER_HOST") {
            let path = host.strip_prefix("unix://")?;
            return Some(Self::new(path));
        }
        let home = std::env::var_os("HOME").map(PathBuf::from);
        let candidates = [
            Some(PathBuf::from("/var/run/docker.sock")),
            home.as_ref()
                .map(|home| home.join(".orbstack/run/docker.sock")),
            home.as_ref()
                .map(|home| home.join(".docker/run/docker.sock")),
            Some(PathBuf::from("/run/podman/podman.sock")),
        ];
        // A connect, not a stat: the socket is a daemon's, not node
        // storage, and a stale socket file without a daemon behind it must
        // not win over the next candidate.
        candidates
            .into_iter()
            .flatten()
            .find(|path| std::os::unix::net::UnixStream::connect(path).is_ok())
            .map(Self::new)
    }

    /// How long a call that creates, starts or removes a container may take.
    pub fn lifecycle_timeout(&self) -> Duration {
        self.lifecycle
    }

    pub fn socket(&self) -> &Path {
        &self.socket
    }

    async fn connect(&self) -> anyhow::Result<UnixStream> {
        UnixStream::connect(&self.socket).await.with_context(|| {
            format!(
                "connect to the container engine at {}",
                self.socket.display()
            )
        })
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        body: Bytes,
    ) -> anyhow::Result<Request<Full<Bytes>>> {
        Request::builder()
            .method(method)
            .uri(format!("{API}{path}"))
            .header(HOST, "docker")
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(body))
            .context("build Docker request")
    }

    async fn send(
        &self,
        request: Request<Full<Bytes>>,
    ) -> anyhow::Result<(
        Response<Incoming>,
        hyper::client::conn::http1::SendRequest<Full<Bytes>>,
    )> {
        let stream = self.connect().await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .context("HTTP handshake with the container engine")?;
        drive(connection);
        let response = sender
            .send_request(request)
            .await
            .context("send request to the container engine")?;
        Ok((response, sender))
    }

    /// One call, whole body, within the time `call_limit` allows it. A
    /// long-polled `wait` has none: the body arrives only when the container
    /// exits.
    pub async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> anyhow::Result<Reply> {
        let limit = match budget(method, path) {
            Budget::Wait => return self.call_unbounded(method, path, body).await,
            Budget::Control => self.control,
            Budget::Lifecycle => self.lifecycle,
        };
        crate::asyncrt::timeout(limit, self.call_unbounded(method, path, body))
            .await
            .map_err(|_| {
                anyhow!(
                    "the container engine did not answer {method} {} within {} s",
                    path.split('?').next().unwrap_or(path),
                    limit.as_secs_f64()
                )
            })?
    }

    async fn call_unbounded(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> anyhow::Result<Reply> {
        let body = match body {
            Some(value) => Bytes::from(serde_json::to_vec(&value)?),
            None => Bytes::new(),
        };
        let (response, _sender) = self.send(self.request(method, path, body)?).await?;
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .context("read Docker response")?
            .to_bytes();
        Ok(Reply { status, body })
    }

    /// `call`, failing on any non-success status with the daemon's message.
    pub async fn expect(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
        what: &str,
    ) -> anyhow::Result<Reply> {
        let reply = self.call(method, path, body).await?;
        if !reply.status.is_success() {
            return Err(anyhow!(
                "{what} failed with [{}] {}",
                reply.status.as_u16(),
                reply.message()
            ));
        }
        Ok(reply)
    }

    /// Upload a request body that is not JSON: `POST /images/load` takes a
    /// tar. The whole body is in memory; [`Self::post_octets_stream`] is for one
    /// that is too large for that.
    pub async fn post_octets(&self, path: &str, body: Bytes, what: &str) -> anyhow::Result<Reply> {
        let request = Request::builder()
            .method("POST")
            .uri(format!("{API}{path}"))
            .header(HOST, "docker")
            .header(CONTENT_TYPE, "application/x-tar")
            .body(Full::new(body))
            .context("build Docker request")?;
        let (response, _sender) = self.send(request).await?;
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .context("read Docker response")?
            .to_bytes();
        let reply = Reply { status, body };
        if !reply.status.is_success() {
            return Err(anyhow!(
                "{what} failed with [{}] {}",
                reply.status.as_u16(),
                reply.message()
            ));
        }
        Ok(reply)
    }

    /// [`Self::post_octets`] for a body that arrives in pieces: the engine
    /// reads each as it comes, so a tar is never held whole. `length` is the sum
    /// of the pieces, which the request announces.
    ///
    /// An engine that stops reading holds a write to it for good, and no timeout
    /// covers a request that is still being sent. It is given up on after
    /// `load_idle` in which a write waited and nothing was read. Neither the wait
    /// for the next piece nor the engine's work after the last one counts.
    pub async fn post_octets_stream(
        &self,
        path: &str,
        length: u64,
        pieces: impl futures_util::Stream<Item = anyhow::Result<Bytes>> + Send + 'static,
        what: &str,
    ) -> anyhow::Result<Reply> {
        use futures_util::TryStreamExt;
        let progress = Arc::new(EngineReads::default());
        let body = http_body_util::StreamBody::new(
            pieces
                .map_ok(hyper::body::Frame::data)
                .map_err(|error| std::io::Error::other(format!("{error:#}"))),
        );
        let request = Request::builder()
            .method("POST")
            .uri(format!("{API}{path}"))
            .header(HOST, "docker")
            .header(CONTENT_TYPE, "application/x-tar")
            .header(hyper::header::CONTENT_LENGTH, length)
            .body(body)
            .context("build Docker request")?;
        let stream = Watched {
            inner: self.connect().await?,
            progress: progress.clone(),
        };
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .context("HTTP handshake with the container engine")?;
        drive_streaming(connection);
        let idle = self.load_idle;
        let sending = async {
            let response = sender
                .send_request(request)
                .await
                .context("send request to the container engine")?;
            let status = response.status();
            let body = response
                .into_body()
                .collect()
                .await
                .context("read Docker response")?
                .to_bytes();
            anyhow::Ok(Reply { status, body })
        };
        let watching = async {
            let step = (idle / 4).max(Duration::from_millis(10));
            while !progress.stalled(idle) {
                crate::asyncrt::sleep(step).await;
            }
        };
        let reply = crate::asyncrt::select! {
            reply = sending => reply?,
            () = watching => {
                return Err(anyhow!(
                    "{what}: the container engine read nothing for {}s of the image it was \
                     sent, so the load was given up",
                    idle.as_secs_f64()
                ));
            }
        };
        if !reply.status.is_success() {
            return Err(anyhow!(
                "{what} failed with [{}] {}",
                reply.status.as_u16(),
                reply.message()
            ));
        }
        Ok(reply)
    }

    /// `POST /exec/{id}/start` with `Upgrade: tcp`: the daemon answers 101
    /// and the connection becomes the process's stdin and its multiplexed
    /// stdout/stderr. The returned stream is that connection.
    pub async fn hijack(
        &self,
        path: &str,
        body: serde_json::Value,
    ) -> anyhow::Result<Box<dyn Stream>> {
        let request = Request::builder()
            .method("POST")
            .uri(format!("{API}{path}"))
            .header(HOST, "docker")
            .header(CONTENT_TYPE, "application/json")
            .header(CONNECTION, "Upgrade")
            .header(UPGRADE, "tcp")
            .body(Full::new(Bytes::from(serde_json::to_vec(&body)?)))
            .context("build Docker request")?;
        let (mut response, _sender) = self.send(request).await?;
        if response.status() != StatusCode::SWITCHING_PROTOCOLS {
            let status = response.status();
            let body = response
                .into_body()
                .collect()
                .await
                .map(|body| body.to_bytes())
                .unwrap_or_default();
            let reply = Reply { status, body };
            return Err(anyhow!(
                "exec start failed with [{}] {}",
                status.as_u16(),
                reply.message()
            ));
        }
        let upgraded = hyper::upgrade::on(&mut response)
            .await
            .context("upgrade the exec connection")?;
        Ok(Box::new(TokioIo::new(upgraded)))
    }
}

/// Poll the connection to completion. The daemon socket is outside the
/// execution boundary: no engine decision depends on when the daemon
/// answers, which is why the ambient runtime drives it, as `ws_client`
/// drives its handshakes.
#[allow(clippy::disallowed_methods)]
fn drive(connection: hyper::client::conn::http1::Connection<TokioIo<UnixStream>, Full<Bytes>>) {
    tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });
}

/// [`drive`] for a request whose body streams.
#[allow(clippy::disallowed_methods)]
fn drive_streaming<B>(connection: hyper::client::conn::http1::Connection<TokioIo<Watched>, B>)
where
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    tokio::spawn(async move {
        let _ = connection.await;
    });
}

/// What the engine takes of the bytes that are written to it.
#[derive(Default)]
struct EngineReads {
    /// When the write that waits now began to wait, in the clock of the node
    /// plus one; 0 when no write waits.
    waiting_since_ms: std::sync::atomic::AtomicU64,
}

impl EngineReads {
    fn stalled(&self, idle: Duration) -> bool {
        let since = self
            .waiting_since_ms
            .load(std::sync::atomic::Ordering::SeqCst);
        since != 0
            && (crate::asyncrt::mono_ms() + 1).saturating_sub(since) >= idle.as_millis() as u64
    }

    fn note(&self, waits: bool) {
        use std::sync::atomic::Ordering::SeqCst;
        if !waits {
            self.waiting_since_ms.store(0, SeqCst);
        } else if self.waiting_since_ms.load(SeqCst) == 0 {
            self.waiting_since_ms
                .store(crate::asyncrt::mono_ms() + 1, SeqCst);
        }
    }
}

/// The connection to the engine, noting when a write waits for the engine to
/// read. An engine that has read everything and unpacks it leaves none waiting.
struct Watched {
    inner: UnixStream,
    progress: Arc<EngineReads>,
}

impl AsyncRead for Watched {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buffer)
    }
}

impl AsyncWrite for Watched {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let written = std::pin::Pin::new(&mut self.inner).poll_write(cx, bytes);
        self.progress.note(written.is_pending());
        written
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let written = std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bytes);
        self.progress.note(written.is_pending());
        written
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

/// Parse one frame header of Docker's multiplexed stream: one byte of
/// stream id (1 stdout, 2 stderr), three reserved, four of big-endian
/// length.
pub fn frame_header(header: &[u8; 8]) -> (u8, usize) {
    let length = u32::from_be_bytes([header[4], header[5], header[6], header[7]]) as usize;
    (header[0], length)
}

// The tests stand a daemon up beside the client, outside the execution
// boundary the policy protects.
#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    /// The process domain the timeout needs, bound once for the test binary.
    fn runtime() -> tokio::runtime::Handle {
        crate::asyncrt::install_test_host_runtime()
    }

    #[test]
    fn a_wait_has_no_limit_and_a_lifecycle_call_has_the_longer_one() {
        assert_eq!(budget("POST", "/containers/abc/wait"), Budget::Wait);
        for lifecycle in [
            ("POST", "/containers/create?name=x"),
            ("POST", "/containers/abc/start"),
            ("DELETE", "/containers/abc?force=true"),
        ] {
            assert_eq!(
                budget(lifecycle.0, lifecycle.1),
                Budget::Lifecycle,
                "{lifecycle:?}"
            );
        }
        for control in [
            ("GET", "/containers/abc/json"),
            ("POST", "/containers/abc/kill?signal=9"),
            ("POST", "/containers/abc/exec"),
            ("POST", "/exec/e1/start"),
            ("POST", "/exec/e1/resize?h=24&w=80"),
            ("GET", "/exec/e1/json"),
            ("GET", "/images/x/json"),
            ("DELETE", "/networks/celld"),
            ("POST", "/networks/create"),
        ] {
            assert_eq!(budget(control.0, control.1), Budget::Control, "{control:?}");
        }
    }

    /// A daemon that accepts a connection and never answers.
    fn stuck_daemon(runtime: &tokio::runtime::Handle, socket: &Path) {
        let _guard = runtime.enter();
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
    }

    #[test]
    fn an_engine_that_stops_reading_an_image_ends_its_load() {
        use futures_util::StreamExt as _;
        let runtime = runtime();
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("stuck.sock");
        stuck_daemon(&runtime, &socket);
        let docker = Docker::new(&socket).with_load_idle(Duration::from_millis(400));
        // More than the sockets between the two hold.
        let piece = Bytes::from(vec![0_u8; 1 << 20]);
        let pieces = futures_util::stream::iter((0..256).map(move |_| Ok(piece.clone())));
        let started = std::time::Instant::now();
        let error = runtime
            .block_on(docker.post_octets_stream(
                "/images/load",
                256 << 20,
                pieces.boxed(),
                "load image",
            ))
            .err()
            .expect("the load ended");
        assert!(error.to_string().contains("read nothing"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    /// An engine reads the whole tar first and unpacks it afterwards, which can
    /// take longer than the idle time and is not idling.
    #[test]
    fn an_engine_that_unpacks_after_it_read_the_image_is_waited_for() {
        use futures_util::StreamExt as _;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        const PIECES: usize = 12;
        let runtime = runtime();
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("busy.sock");
        let idle = Duration::from_millis(400);
        let _guard = runtime.enter();
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut left = PIECES << 20;
            let mut buffer = vec![0_u8; 1 << 16];
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(stream.read_u8().await.unwrap());
            }
            while left > 0 {
                left -= stream.read(&mut buffer).await.unwrap();
            }
            tokio::time::sleep(idle * 3).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}")
                .await
                .unwrap();
        });
        let docker = Docker::new(&socket).with_load_idle(idle);
        let piece = Bytes::from(vec![0_u8; 1 << 20]);
        let pieces = futures_util::stream::iter((0..PIECES).map(move |_| Ok(piece.clone())));
        let reply = runtime
            .block_on(docker.post_octets_stream(
                "/images/load",
                (PIECES << 20) as u64,
                pieces.boxed(),
                "load image",
            ))
            .unwrap();
        assert!(reply.status.is_success());
    }

    #[test]
    fn a_wait_for_the_next_piece_is_not_the_engine_idling() {
        let reads = EngineReads::default();
        assert!(!reads.stalled(Duration::ZERO), "no write waits");
        reads.note(true);
        assert!(reads.stalled(Duration::ZERO));
        reads.note(false);
        assert!(!reads.stalled(Duration::ZERO), "the engine read");
    }

    #[test]
    fn a_call_the_daemon_never_answers_fails_and_a_wait_keeps_waiting() {
        let runtime = runtime();
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("stuck.sock");
        stuck_daemon(&runtime, &socket);
        let docker = Docker::new(&socket)
            .with_timeouts(Duration::from_millis(100), Duration::from_millis(100));
        for (method, path) in [
            ("GET", "/containers/abc/json"),
            ("POST", "/containers/create?name=x"),
            ("DELETE", "/containers/abc?force=true"),
        ] {
            let started = std::time::Instant::now();
            let error = runtime
                .block_on(docker.call(method, path, None))
                .err()
                .unwrap_or_else(|| panic!("{method} {path} answered"));
            assert!(error.to_string().contains("did not answer"), "{error}");
            assert!(started.elapsed() < Duration::from_secs(5));
        }
        // A wait is not cut off by the limit that bounds the others.
        let waited = runtime.block_on(async {
            crate::asyncrt::timeout(
                Duration::from_millis(500),
                docker.call("POST", "/containers/abc/wait", None),
            )
            .await
        });
        assert!(
            waited.is_err(),
            "the wait ended early: {:?}",
            waited.map(|_| ())
        );
    }
}
