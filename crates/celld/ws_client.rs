// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// The real peer WebSocket transport is outside the Actor execution domain.
#![allow(clippy::disallowed_methods)]

//! Outbound WebSocket client.
//!
//! celld serves WebSockets with fastwebsockets, and connects with it too. That
//! matters most on the peer hop: a frame relayed from a client to the cell's
//! owner is framed, masked, and closed by one implementation on both sides
//! rather than translated between two.
//!
//! What this owns that a client library would have owned: the TLS setup, the
//! handshake headers, and the non-101 response. The last one is why
//! `fastwebsockets::handshake::client` is not called directly -- it discards
//! the response body, and `new WebSocket()` reports a declined upgrade with it.

use anyhow::anyhow;
use anyhow::Context;
use base64::Engine;
use fastwebsockets::Role;
use fastwebsockets::WebSocket;
use http_body_util::BodyExt;
use http_body_util::Empty;
use http_body_util::Limited;
use hyper::header::HeaderMap;
use hyper::header::HeaderValue;
use hyper::header::CONNECTION;
use hyper::header::HOST;
use hyper::header::SEC_WEBSOCKET_ACCEPT;
use hyper::header::SEC_WEBSOCKET_KEY;
use hyper::header::SEC_WEBSOCKET_VERSION;
use hyper::header::UPGRADE;
use hyper::upgrade::Upgraded;
use hyper::Request;
use hyper::StatusCode;
use hyper_util::rt::TokioIo;
use sha1::Digest;
use sha1::Sha1;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;

/// The most bytes of a declined upgrade's body that are kept: 1 MiB. The body
/// is bytes from a server the Worker chose to dial, and the caller's timeout
/// leaves room for a fast one to send a gigabyte into the node's memory. A body
/// past the cap, or one that fails to read, is not kept, and reading the
/// response fails with [`Declined::body_error`] instead of answering empty.
pub(crate) const MAX_DECLINED_BODY_BYTES: usize = 1 << 20;

/// A server response that was not a 101.
pub struct Declined {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
    /// Why `body` is not the server's body, when it is not: it was longer than
    /// [`MAX_DECLINED_BODY_BYTES`] or could not be read. The status and the
    /// headers are the server's own.
    pub body_error: Option<String>,
}

pub enum Error {
    /// The server answered and refused the upgrade. Callers read this: a 401
    /// revokes managed credentials, a stale-route header triggers a
    /// redispatch, and the isolate surfaces the whole thing to `onerror`.
    Declined(Box<Declined>),
    /// No answer to read -- DNS, TCP, TLS, or a malformed handshake.
    Failed(anyhow::Error),
}

impl From<anyhow::Error> for Error {
    fn from(error: anyhow::Error) -> Self {
        Error::Failed(error)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Declined(declined) => {
                write!(f, "server refused the upgrade: {}", declined.status)
            }
            Error::Failed(error) => write!(f, "{error}"),
        }
    }
}

pub struct Connection {
    pub socket: WebSocket<TokioIo<Upgraded>>,
    /// The 101's headers: the negotiated subprotocol, and on the peer hop the
    /// signature the caller verifies before trusting the tunnel.
    pub headers: HeaderMap,
}

/// RFC 6455's proof the server read the key rather than blindly answering 101.
fn accept_key(key: &str) -> String {
    let mut digest = Sha1::new();
    digest.update(key.as_bytes());
    digest.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    base64::engine::general_purpose::STANDARD.encode(digest.finalize())
}

/// Open a WebSocket to `url`, sending `extra` alongside the handshake headers.
/// For celld's own connections: a `wss://` server is verified against the
/// bundled roots only, never `CELLD_EXTRA_CA_CERTS`.
///
/// The caller owns the timeout: nothing here bounds how long a server may take
/// to answer.
pub async fn connect(url: &str, extra: HeaderMap) -> Result<Connection, Error> {
    connect_filtered(
        url,
        extra,
        None,
        crate::tls_roots::bundled_connector(),
        true,
    )
    .await
}

/// [`connect`] for a Worker's outbound WebSocket: with `CELLD_EGRESS=public`
/// it dials only addresses the egress policy permits, and a `wss://` server is
/// also verified against `CELLD_EXTRA_CA_CERTS`. celld's own connections use
/// [`connect`] and are neither filtered nor given the extra roots.
pub async fn connect_for_worker(url: &str, extra: HeaderMap) -> Result<Connection, Error> {
    let filter = crate::egress_filter::active();
    connect_filtered(
        url,
        extra,
        filter.as_deref(),
        crate::tls_roots::connector(),
        true,
    )
    .await
}

/// [`connect_for_worker`] for a caller that never surfaces a declined upgrade's
/// body: the bytes are dropped instead of buffered, so a server that sends a lot cannot
/// trade them for host memory at all.
pub async fn connect_for_worker_discarding_body(
    url: &str,
    extra: HeaderMap,
) -> Result<Connection, Error> {
    let filter = crate::egress_filter::active();
    connect_filtered(
        url,
        extra,
        filter.as_deref(),
        crate::tls_roots::connector(),
        false,
    )
    .await
}

async fn connect_filtered(
    url: &str,
    extra: HeaderMap,
    filter: Option<&crate::egress_filter::Filter>,
    connector: tokio_rustls::TlsConnector,
    want_body: bool,
) -> Result<Connection, Error> {
    let url = url::Url::parse(url).context("parse WebSocket URL")?;
    // `fetch("http://…", { headers: { Upgrade: "websocket" } })` is the
    // Workers idiom for an outbound socket, and the only form a container
    // port offers, so the HTTP schemes count as their WebSocket twins.
    let tls = match url.scheme() {
        "ws" | "http" => false,
        "wss" | "https" => true,
        scheme => return Err(anyhow!("not a WebSocket scheme: {scheme}").into()),
    };
    let host = url
        .host_str()
        .context("WebSocket URL has no host")?
        .to_string();
    let port = url.port_or_known_default().context("no port")?;
    let authority = match (tls, port) {
        (false, 80) | (true, 443) => host.clone(),
        _ => format!("{host}:{port}"),
    };
    let target = match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_string(),
    };

    let tcp = match filter {
        Some(filter) => {
            // The refusal carries its own text, so it is not wrapped.
            let addrs = filter
                .resolve(&host, port)
                .await
                .map_err(|refused| anyhow!("{refused}"))?;
            tokio::net::TcpStream::connect(&addrs[..]).await
        }
        None => tokio::net::TcpStream::connect((host.as_str(), port)).await,
    }
    .with_context(|| format!("connect {authority}"))?;
    // Under TLS the kernel still sees only this connection's bytes.
    #[cfg(target_os = "linux")]
    crate::tcp_unsent::limit_unsent_bytes(&tcp);
    let stream: Box<dyn Stream> = if tls {
        let name = rustls::pki_types::ServerName::try_from(host.clone())
            .map_err(|_| anyhow!("invalid TLS server name: {host}"))?;
        Box::new(
            connector
                .connect(name, tcp)
                .await
                .with_context(|| format!("TLS handshake with {authority}"))?,
        )
    } else {
        Box::new(tcp)
    };

    let key = fastwebsockets::handshake::generate_key();
    let mut request = Request::builder()
        .method("GET")
        .uri(&target)
        .header(HOST, &authority)
        .header(UPGRADE, "websocket")
        .header(CONNECTION, "Upgrade")
        .header(SEC_WEBSOCKET_KEY, &key)
        .header(SEC_WEBSOCKET_VERSION, "13")
        .body(Empty::<bytes::Bytes>::new())
        .context("build WebSocket handshake")?;
    request.headers_mut().extend(extra);

    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .with_context(|| format!("HTTP handshake with {authority}"))?;
    // The upgrade is completed by polling this, so it has to outlive the
    // response -- and keep running afterwards to drive the upgraded stream.
    tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });

    let mut response = sender
        .send_request(request)
        .await
        .with_context(|| format!("WebSocket handshake with {authority}"))?;
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        let status = response.status();
        let headers = response.headers().clone();
        let (body, body_error) = if want_body {
            match Limited::new(response.into_body(), MAX_DECLINED_BODY_BYTES)
                .collect()
                .await
            {
                Ok(body) => (body.to_bytes().to_vec(), None),
                Err(error) if error.is::<http_body_util::LengthLimitError>() => (
                    Vec::new(),
                    Some(format!(
                        "the body of the refused WebSocket upgrade is longer than {MAX_DECLINED_BODY_BYTES} bytes and was not kept"
                    )),
                ),
                Err(error) => (
                    Vec::new(),
                    Some(format!(
                        "the body of the refused WebSocket upgrade could not be read: {error}"
                    )),
                ),
            }
        } else {
            (Vec::new(), None)
        };
        return Err(Error::Declined(Box::new(Declined {
            status,
            headers,
            body,
            body_error,
        })));
    }
    if response
        .headers()
        .get(SEC_WEBSOCKET_ACCEPT)
        .map(HeaderValue::as_bytes)
        != Some(accept_key(&key).as_bytes())
    {
        return Err(anyhow!("server returned an invalid Sec-WebSocket-Accept").into());
    }

    let headers = response.headers().clone();
    let upgraded = hyper::upgrade::on(&mut response)
        .await
        .with_context(|| format!("upgrade the connection to {authority}"))?;
    Ok(Connection {
        socket: WebSocket::after_handshake(TokioIo::new(upgraded), Role::Client),
        headers,
    })
}

trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<S: AsyncRead + AsyncWrite + Send + Unpin> Stream for S {}

#[cfg(test)]
mod tests {
    use super::{accept_key, connect, Error, MAX_DECLINED_BODY_BYTES};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// The handshake example in RFC 6455, section 1.3.
    #[test]
    fn accept_key_matches_the_rfc_example() {
        assert_eq!(
            accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    /// A server that refuses every upgrade with a body of `len` bytes.
    async fn decline_with_body(len: usize) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut request = [0_u8; 4096];
                    let _ = stream.read(&mut request).await;
                    let head = format!("HTTP/1.1 403 Forbidden\r\nContent-Length: {len}\r\n\r\n");
                    let _ = stream.write_all(head.as_bytes()).await;
                    let chunk = vec![b'x'; 64 * 1024];
                    let mut sent = 0;
                    while sent < len {
                        let n = chunk.len().min(len - sent);
                        if stream.write_all(&chunk[..n]).await.is_err() {
                            return;
                        }
                        sent += n;
                    }
                });
            }
        });
        format!("ws://127.0.0.1:{port}/")
    }

    async fn declined_body(url: &str) -> (Vec<u8>, Option<String>) {
        let _ = rustls::crypto::ring::default_provider().install_default();
        match connect(url, Default::default()).await {
            Err(Error::Declined(declined)) => (declined.body, declined.body_error),
            Err(error) => panic!("not declined: {error}"),
            Ok(_) => panic!("upgraded"),
        }
    }

    #[tokio::test]
    async fn a_declined_body_past_the_cap_is_not_held_and_says_so() {
        let url = decline_with_body(3 << 20).await;
        let (body, error) = declined_body(&url).await;
        assert!(body.is_empty());
        let error = error.expect("a body that was not kept names the reason");
        assert!(error.contains("longer than 1048576 bytes"), "{error}");
    }

    #[tokio::test]
    async fn a_declined_body_within_the_cap_is_returned_whole() {
        let url = decline_with_body(MAX_DECLINED_BODY_BYTES).await;
        let (body, error) = declined_body(&url).await;
        assert_eq!(body.len(), MAX_DECLINED_BODY_BYTES);
        assert_eq!(error, None);
    }

    #[tokio::test]
    async fn a_caller_that_wants_no_body_gets_none() {
        let url = decline_with_body(1024).await;
        let _ = rustls::crypto::ring::default_provider().install_default();
        let connector = crate::tls_roots::bundled_connector();
        match super::connect_filtered(&url, Default::default(), None, connector, false).await {
            Err(Error::Declined(declined)) => {
                assert_eq!(declined.status, hyper::StatusCode::FORBIDDEN);
                assert!(declined.body.is_empty());
                assert_eq!(declined.body_error, None);
            }
            Err(error) => panic!("not declined: {error}"),
            Ok(_) => panic!("upgraded"),
        }
    }
}
