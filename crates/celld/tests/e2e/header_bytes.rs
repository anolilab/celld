// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Request header bytes that are not ASCII cross every boundary: the ingress,
//! a WebSocket upgrade the Worker declines, a reflected response, a
//! subrequest, and the peer tunnel. A value decodes as UTF-8 with replacement,
//! as workerd decodes it, so a valid non-ASCII `Cookie` stays visible and a
//! byte that is not UTF-8 becomes U+FFFD, and neither drops the header.

// The test speaks raw HTTP/1.1 and supervises real node processes, outside the
// execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::harness::Server;
use super::lazy_birth_fleet::Fleet;

/// `x=café` in UTF-8: the two bytes 0xC3 0xA9 are one code point, U+00E9.
const COOKIE: &[u8] = b"x=caf\xc3\xa9";
const COOKIE_CODES: &str = "78,3d,63,61,66,e9";

/// A raw answer: the status, the head bytes (which can carry bytes that are
/// not UTF-8) and the body.
struct Raw {
    status: u16,
    head: Vec<u8>,
    body: String,
}

impl Raw {
    /// The bytes of the value of the first header called `name`.
    fn header(&self, name: &str) -> Option<Vec<u8>> {
        let prefix = format!("{}:", name.to_ascii_lowercase());
        self.head.split(|byte| *byte == b'\n').find_map(|line| {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let at = line.iter().position(|byte| *byte == b':')?;
            let found = line[..=at].to_ascii_lowercase() == prefix.as_bytes();
            found.then(|| line[at + 1..].trim_ascii().to_vec())
        })
    }
}

fn address(server: &Server) -> String {
    server
        .url("/")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string()
}

async fn raw(addr: &str, wire: &[u8]) -> Raw {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(wire).await.expect("write the request");
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), stream.read_to_end(&mut bytes))
        .await
        .expect("the answer ends in time")
        .expect("read the answer");
    let split = bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("no head in {} bytes", bytes.len()));
    let head = bytes[..split].to_vec();
    let status = std::str::from_utf8(head.split(|byte| *byte == b'\n').next().unwrap())
        .expect("a status line is ASCII")
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("a status code");
    Raw {
        status,
        head,
        body: String::from_utf8_lossy(&bytes[split + 4..]).into_owned(),
    }
}

/// A request with the cookie of [`COOKIE`], an ASCII header, and a header with
/// one byte that is not UTF-8. `connection` is what ends the answer: the
/// server closes the connection after it.
fn request_with(path: &str, connection: &str, extra: &[u8]) -> Vec<u8> {
    let mut wire =
        format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: {connection}\r\n").into_bytes();
    wire.extend_from_slice(extra);
    wire.extend_from_slice(b"X-Probe: hello\r\nX-Broken: a\xe9b\r\nCookie: ");
    wire.extend_from_slice(COOKIE);
    wire.extend_from_slice(b"\r\nContent-Length: 0\r\n\r\n");
    wire
}

fn request(path: &str, extra: &[u8]) -> Vec<u8> {
    request_with(path, "close", extra)
}

#[tokio::test]
async fn a_non_ascii_header_reaches_the_worker_and_keeps_the_others() {
    let server = Server::start("header-bytes", &[]).await;
    let answer = raw(&address(&server), &request("/echo", b"")).await;
    assert_eq!(answer.status, 200, "{}", answer.body);
    assert!(
        answer
            .body
            .contains(&format!("\"cookie\":\"{COOKIE_CODES}\"")),
        "the non-ASCII cookie is visible: {}",
        answer.body
    );
    assert!(
        answer.body.contains("\"probe\":\"68,65,6c,6c,6f\""),
        "an ASCII header crosses as sent: {}",
        answer.body
    );
    assert!(
        answer.body.contains("\"broken\":\"61,fffd,62\""),
        "a byte that is not UTF-8 becomes U+FFFD: {}",
        answer.body
    );
}

#[tokio::test]
async fn a_declined_upgrade_sees_the_same_header_bytes() {
    let server = Server::start("header-bytes", &[]).await;
    let upgrade = b"Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
    let wire = request_with("/echo", "Upgrade, close", upgrade);
    let answer = raw(&address(&server), &wire).await;
    assert_eq!(answer.status, 200, "{}", answer.body);
    assert!(
        answer
            .body
            .contains(&format!("\"cookie\":\"{COOKIE_CODES}\""))
            && answer.body.contains("\"broken\":\"61,fffd,62\""),
        "the upgrade route keeps the bytes: {}",
        answer.body
    );
}

#[tokio::test]
async fn a_reflected_cookie_returns_the_exact_bytes() {
    let server = Server::start("header-bytes", &[]).await;
    let answer = raw(&address(&server), &request("/reflect", b"")).await;
    assert_eq!(answer.status, 200, "{}", answer.body);
    assert_eq!(
        answer.header("x-echo-cookie").as_deref(),
        Some(COOKIE),
        "the response carries the request's bytes"
    );
}

#[tokio::test]
async fn a_subrequest_delivers_the_exact_bytes_to_the_origin() {
    let server = Server::start("header-bytes", &[]).await;
    let origin = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = origin.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = origin.accept().await {
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut chunk = [0_u8; 1024];
                while !head.ends_with(b"\r\n\r\n") {
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(read) => head.extend_from_slice(&chunk[..read]),
                    }
                }
                let hex = head
                    .split(|byte| *byte == b'\n')
                    .find_map(|line| {
                        let line = line.strip_suffix(b"\r").unwrap_or(line);
                        let (name, value) = line.split_at_checked(7)?;
                        name.eq_ignore_ascii_case(b"cookie:").then(|| {
                            value
                                .trim_ascii()
                                .iter()
                                .map(|byte| format!("{byte:x}"))
                                .collect::<Vec<_>>()
                                .join(",")
                        })
                    })
                    .unwrap_or_else(|| "MISSING".into());
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{hex}",
                            hex.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            });
        }
    });
    let answer = raw(
        &address(&server),
        &request(&format!("/proxy?origin={port}"), b""),
    )
    .await;
    assert_eq!(answer.status, 200, "{}", answer.body);
    assert_eq!(
        answer.body, "78,3d,63,61,66,c3,a9",
        "the origin got the bytes"
    );
}

/// A Durable Object lives on one node. Asked through both nodes, one of them
/// reaches it through the peer tunnel. Each leg is its own route, so a value
/// that was dropped on one leg is not hidden by another: the request header a
/// Worker makes up going out, the header an object makes up coming back, and
/// a client's cookie both ways.
#[tokio::test]
async fn the_peer_tunnel_keeps_the_header_bytes_both_ways() {
    let Some(fleet) = Fleet::start("header-bytes", 2, &[]).await else {
        return;
    };
    let outcome = async {
        // Each leg through each node: the first node to be asked owns the
        // object, and the second reaches it through the tunnel. A failed leg
        // is recorded, so one run names every leg that lost its bytes.
        let mut lost = Vec::new();
        for node in &fleet.nodes {
            let addr = node.public.trim_start_matches("http://").to_string();
            let out = raw(&addr, &request("/object-out?name=one", b"")).await;
            if !out.body.contains(&format!("\"cookie\":\"{COOKIE_CODES}\"")) {
                lost.push(format!(
                    "{}: the object did not see the cookie the Worker made up: {}",
                    node.public, out.body
                ));
            }
            let back = raw(&addr, &request("/object-back?name=one", b"")).await;
            if back.body != COOKIE_CODES {
                lost.push(format!(
                    "{}: the Worker did not read the header the object set: {}",
                    node.public, back.body
                ));
            }
            let both = raw(&addr, &request("/object?name=one", b"")).await;
            if !both
                .body
                .contains(&format!("\"cookie\":\"{COOKIE_CODES}\""))
                || both.header("x-echo-cookie").as_deref() != Some(COOKIE)
            {
                lost.push(format!(
                    "{}: the client's cookie did not make the round trip: {}",
                    node.public, both.body
                ));
            }
        }
        assert!(lost.is_empty(), "{lost:#?}");
    };
    let outcome =
        futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    let mut fleet = fleet;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
