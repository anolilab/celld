//! The host sets the framing headers of an outbound request. A `Content-Length`
//! or `Transfer-Encoding` that a script sets is not sent, nor is its `Host` or
//! `Connection`, so a request that names a wrong length cannot leave bytes on
//! a connection that the next request then uses.

#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::harness::Server;

#[derive(Clone, Debug)]
struct Seen {
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

/// An origin that keeps a connection alive and reads each request by what it
/// says about its own body, as a strict server does.
struct Origin {
    port: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Origin {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = seen.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, record.clone()));
            }
        });
        Self { port, seen }
    }
}

async fn serve(mut stream: TcpStream, seen: Arc<Mutex<Vec<Seen>>>) {
    let mut buffer = Vec::new();
    loop {
        let head_end = loop {
            if let Some(at) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break at;
            }
            let mut chunk = [0_u8; 4096];
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(read) => buffer.extend_from_slice(&chunk[..read]),
            }
        };
        let head = String::from_utf8_lossy(&buffer[..head_end]).into_owned();
        let headers: BTreeMap<String, String> = head
            .lines()
            .skip(1)
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
            .collect();
        buffer.drain(..head_end + 4);
        let mut body = Vec::new();
        if headers.get("transfer-encoding").map(String::as_str) == Some("chunked") {
            loop {
                while !buffer.windows(2).any(|window| window == b"\r\n") {
                    if !fill(&mut stream, &mut buffer).await {
                        return;
                    }
                }
                let line_end = buffer
                    .windows(2)
                    .position(|window| window == b"\r\n")
                    .unwrap();
                let size =
                    usize::from_str_radix(String::from_utf8_lossy(&buffer[..line_end]).trim(), 16)
                        .unwrap_or(0);
                buffer.drain(..line_end + 2);
                while buffer.len() < size + 2 {
                    if !fill(&mut stream, &mut buffer).await {
                        return;
                    }
                }
                body.extend_from_slice(&buffer[..size]);
                buffer.drain(..size + 2);
                if size == 0 {
                    break;
                }
            }
        } else {
            let length: usize = headers
                .get("content-length")
                .and_then(|length| length.parse().ok())
                .unwrap_or(0);
            while buffer.len() < length {
                if !fill(&mut stream, &mut buffer).await {
                    return;
                }
            }
            body.extend_from_slice(&buffer[..length]);
            buffer.drain(..length);
        }
        let text = String::from_utf8_lossy(&body).into_owned();
        seen.lock().unwrap().push(Seen { headers, body });
        let reply = format!(
            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{text}",
            text.len()
        );
        if stream.write_all(reply.as_bytes()).await.is_err() {
            return;
        }
    }
}

async fn fill(stream: &mut TcpStream, buffer: &mut Vec<u8>) -> bool {
    let mut chunk = [0_u8; 4096];
    match stream.read(&mut chunk).await {
        Ok(0) | Err(_) => false,
        Ok(read) => {
            buffer.extend_from_slice(&chunk[..read]);
            true
        }
    }
}

#[tokio::test]
async fn a_script_cannot_frame_an_outbound_request_or_name_its_peer() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-framing", &[]).await;
    let target = format!("http://127.0.0.1:{}/", origin.port);
    let answers: Value = server
        .get_json(&format!(
            "/?origin={}",
            url::form_urlencoded::byte_serialize(target.as_bytes()).collect::<String>()
        ))
        .await;
    // Both bodies arrive whole, whether or not the second request reuses the
    // connection of the first (the client's pool decides that).
    assert_eq!(answers, serde_json::json!(["hello", "world"]));
    let seen = origin.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(seen[0].body, b"hello");
    assert_eq!(seen[1].body, b"world");
    let first = &seen[0].headers;
    assert_eq!(
        first.get("content-length").map(String::as_str),
        Some("5"),
        "{first:?}"
    );
    assert!(!first.contains_key("transfer-encoding"), "{first:?}");
    assert_eq!(
        first.get("host").map(String::as_str),
        Some(format!("127.0.0.1:{}", origin.port).as_str()),
        "{first:?}"
    );
    assert!(!first.contains_key("connection"), "{first:?}");
}

/// A large body that a Worker passes on is a stream of the host's and is sent
/// with the length its request stated, not chunked.
#[tokio::test]
async fn a_large_body_passed_on_keeps_the_length_its_request_stated() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-framing", &[]).await;
    let size = 3 * 1024 * 1024;
    let target = format!("http://127.0.0.1:{}/", origin.port);
    let answer = reqwest::Client::new()
        .put(server.url(&format!(
            "/proxy?origin={}",
            url::form_urlencoded::byte_serialize(target.as_bytes()).collect::<String>()
        )))
        .body(vec![b'q'; size])
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), 200);
    let seen = origin.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].body.len(), size);
    assert_eq!(
        seen[0].headers.get("content-length").map(String::as_str),
        Some("3145728"),
        "{:?}",
        seen[0].headers
    );
    assert!(!seen[0].headers.contains_key("transfer-encoding"));
}

/// Sends `raw` on a connection of its own and reads the answer to its end.
async fn raw_exchange(server: &Server, raw: &str) -> String {
    let address = server
        .url("/")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let mut stream = TcpStream::connect(&address).await.unwrap();
    stream
        .write_all(raw.replace("HOST", &address).as_bytes())
        .await
        .unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    String::from_utf8_lossy(&answer).into_owned()
}

/// A request that says nothing of a body and has none is passed on with a
/// length of zero, as workerd does, and not chunked; one with a chunked body is
/// passed on chunked.
#[tokio::test]
async fn a_client_request_without_a_body_is_passed_on_with_a_length_of_zero() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-framing", &[]).await;
    let target = format!("http://127.0.0.1:{}/", origin.port);
    let query = url::form_urlencoded::byte_serialize(target.as_bytes()).collect::<String>();
    for (method, framing) in [
        ("POST", ""),
        ("DELETE", ""),
        ("POST", "Content-Length: 0\r\n"),
    ] {
        raw_exchange(
            &server,
            &format!(
                "{method} /proxy?origin={query} HTTP/1.1\r\nHost: HOST\r\n{framing}Connection: close\r\n\r\n"
            ),
        )
        .await;
    }
    raw_exchange(
        &server,
        &format!(
            "POST /proxy?origin={query} HTTP/1.1\r\nHost: HOST\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n0\r\n\r\n"
        ),
    )
    .await;
    let seen = origin.seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 4, "{seen:?}");
    for request in &seen[..3] {
        assert_eq!(
            request.headers.get("content-length").map(String::as_str),
            Some("0"),
            "{request:?}"
        );
        assert!(
            !request.headers.contains_key("transfer-encoding"),
            "{request:?}"
        );
    }
    assert_eq!(
        seen[3].headers.get("transfer-encoding").map(String::as_str),
        Some("chunked"),
        "{:?}",
        seen[3]
    );
    assert_eq!(seen[3].body, b"abc");
}

/// A HEAD answer has no body, whatever the Worker put in its response, and its
/// connection goes on: the next request on it is answered.
#[tokio::test]
async fn a_head_answer_has_no_body_and_leaves_the_connection_whole() {
    let server = Server::start("fetch-framing", &[]).await;
    let answer = raw_exchange(
        &server,
        "HEAD /head HTTP/1.1\r\nHost: HOST\r\n\r\nGET /__ready HTTP/1.1\r\nHost: HOST\r\nConnection: close\r\n\r\n",
    )
    .await;
    let (first, second) = answer.split_once("\r\n\r\nHTTP/1.1").expect(&answer);
    assert!(first.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(
        first.to_ascii_lowercase().contains("content-length: 99"),
        "{answer}"
    );
    assert!(second.ends_with("ready"), "{answer}");
}
