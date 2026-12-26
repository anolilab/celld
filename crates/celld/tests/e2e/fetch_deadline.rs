//! The deadline of `fetch()` covers the connect, the request body and the wait
//! for the head of the response, and one chain of redirects shares it. A
//! response body that keeps arriving is not cut by it; one that stops ends at
//! its own idle deadline. A failed connection and a head that is not HTTP fail
//! as workerd's do.

#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::harness::{run_expecting_exit, Server};

/// An origin whose answers are slow, endless or not HTTP, by path.
struct Origin {
    port: u16,
}

impl Origin {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(answer(stream));
            }
        });
        Self { port }
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.port)
    }
}

async fn answer(mut stream: TcpStream) {
    let mut head = Vec::new();
    let mut chunk = [0_u8; 1024];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(read) => head.extend_from_slice(&chunk[..read]),
        }
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let target = head.split_whitespace().nth(1).unwrap_or("/").to_string();
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let number = |name: &str| {
        query
            .split('&')
            .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let hold = || tokio::time::sleep(Duration::from_secs(3600));
    match path {
        // The request is read and never answered.
        "/stall-head" => hold().await,
        // A body of `chunks` pieces, one every `gap` milliseconds.
        "/stream" => {
            let _ = stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
                )
                .await;
            for _ in 0..number("chunks") {
                tokio::time::sleep(Duration::from_millis(number("gap"))).await;
                if stream.write_all(b"4\r\nabcd\r\n").await.is_err() {
                    return;
                }
            }
            let _ = stream.write_all(b"0\r\n\r\n").await;
        }
        // One piece, and then nothing.
        "/stall-body" => {
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n4\r\nabcd\r\n")
                .await;
            hold().await;
        }
        // Each hop takes 1.5 s and sends the caller on, three times.
        "/slow-hop" => {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let hop = number("n");
            let reply = if hop < 3 {
                format!(
                    "HTTP/1.1 302 Found\r\nlocation: /slow-hop?n={}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                    hop + 1
                )
            } else {
                "HTTP/1.1 200 OK\r\ncontent-length: 4\r\nconnection: close\r\n\r\ndone".to_string()
            };
            let _ = stream.write_all(reply.as_bytes()).await;
        }
        // One piece at once, the second after `wait` milliseconds.
        "/two-pieces" => {
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n4\r\nabcd\r\n")
                .await;
            tokio::time::sleep(Duration::from_millis(number("wait"))).await;
            let _ = stream.write_all(b"4\r\nefgh\r\n0\r\n\r\n").await;
        }
        // A redirect to an answer that says it is encoded.
        "/to-encoded" => {
            let _ = stream
                .write_all(b"HTTP/1.1 302 Found\r\nlocation: /encoded\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await;
        }
        "/encoded" => {
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-encoding: gzip\r\ncontent-length: 5\r\nconnection: close\r\n\r\nbytes")
                .await;
        }
        // Says what it was asked.
        "/head" => {
            let reply = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{head}",
                head.len()
            );
            let _ = stream.write_all(reply.as_bytes()).await;
        }
        // A redirect whose address carries credentials.
        "/to-userinfo" => {
            let host = head
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("host: ")
                        .map(str::to_owned)
                })
                .unwrap_or_default();
            let reply = format!(
                "HTTP/1.1 302 Found\r\nlocation: http://user:secret@{host}/head\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            );
            let _ = stream.write_all(reply.as_bytes()).await;
        }
        // Not HTTP.
        "/garbage" => {
            let _ = stream.write_all(b"this is not http\r\n\r\n").await;
        }
        _ => {}
    }
}

fn through(origin: &Origin, route: &str, path: &str) -> String {
    format!(
        "/{route}?url={}",
        url::form_urlencoded::byte_serialize(origin.url(path).as_bytes()).collect::<String>()
    )
}

#[tokio::test]
async fn a_head_that_never_arrives_ends_at_the_deadline() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-deadline", &[("CELLD_FETCH_TIMEOUT_S", "2")]).await;
    let result: Value = server
        .get_json(&through(&origin, "text", "/stall-head"))
        .await;
    assert_eq!(result["ok"], false, "{result}");
    let ms = result["ms"].as_u64().unwrap();
    assert!((1_500..9_000).contains(&ms), "{result}");
}

#[tokio::test]
async fn a_body_that_keeps_arriving_outlives_the_deadline() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-deadline", &[("CELLD_FETCH_TIMEOUT_S", "2")]).await;
    // Four seconds of pieces, twice the deadline.
    let result: Value = server
        .get_json(&through(&origin, "chunks", "/stream?chunks=8&gap=500"))
        .await;
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["chunks"], 8, "{result}");
}

#[tokio::test]
async fn a_body_that_stops_ends_at_its_idle_deadline() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-deadline", &[("CELLD_FETCH_BODY_IDLE_S", "2")]).await;
    let result: Value = server
        .get_json(&through(&origin, "chunks", "/stall-body"))
        .await;
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["chunks"], 1, "{result}");
    assert!(
        result["message"]
            .as_str()
            .unwrap()
            .contains("no data for 2 seconds"),
        "{result}"
    );
    let ms = result["ms"].as_u64().unwrap();
    assert!((1_500..9_000).contains(&ms), "{result}");
}

/// The idle clock runs while the script waits for the peer, and not while the
/// script does not read: the second piece comes 4 s after the first, the idle
/// deadline is 2 s, and the script reads again only after 3 s, so it waits 1 s.
#[tokio::test]
async fn the_idle_clock_does_not_run_while_the_script_does_not_read() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-deadline", &[("CELLD_FETCH_BODY_IDLE_S", "2")]).await;
    let result: Value = server
        .get_json(&format!(
            "/paused?pause=3000&url={}",
            url::form_urlencoded::byte_serialize(origin.url("/two-pieces?wait=4000").as_bytes())
                .collect::<String>()
        ))
        .await;
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["chunks"], 2, "{result}");
}

#[tokio::test]
async fn one_chain_of_redirects_shares_one_deadline() {
    let origin = Origin::start().await;
    // Four hops of 1.5 s each, none of them longer than the deadline, and all of
    // them together twice as long.
    let short = Server::start("fetch-deadline", &[("CELLD_FETCH_TIMEOUT_S", "3")]).await;
    let result: Value = short
        .get_json(&through(&origin, "text", "/slow-hop?n=0"))
        .await;
    assert_eq!(result["ok"], false, "{result}");
    assert!(result["ms"].as_u64().unwrap() < 5_000, "{result}");

    let long = Server::start("fetch-deadline", &[("CELLD_FETCH_TIMEOUT_S", "20")]).await;
    let result: Value = long
        .get_json(&through(&origin, "text", "/slow-hop?n=0"))
        .await;
    assert_eq!(result["text"], "done", "{result}");
}

#[tokio::test]
async fn a_failed_connection_is_a_lost_one_and_a_head_that_is_not_http_says_so() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-deadline", &[]).await;
    let result: Value = server
        .get_json("/text?url=http%3A%2F%2F127.0.0.1%3A1%2F")
        .await;
    assert_eq!(result["type"], false, "{result}");
    assert_eq!(result["message"], "Network connection lost.", "{result}");

    let result: Value = server.get_json(&through(&origin, "text", "/garbage")).await;
    assert_eq!(result["type"], false, "{result}");
    assert!(
        result["message"]
            .as_str()
            .unwrap()
            .starts_with("Server returned invalid HTTP response"),
        "{result}"
    );

    // With the compatibility flag, a TypeError.
    let flagged = Server::start_with_files("fetch-deadline", &[], |project| {
        let path = project.join("wrangler.json");
        let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        config["compatibility_flags"] = serde_json::json!(["fetch_invalid_response_type_error"]);
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    })
    .await;
    let result: Value = flagged
        .get_json(&through(&origin, "text", "/garbage"))
        .await;
    assert_eq!(result["type"], true, "{result}");
}

#[test]
fn a_timeout_of_zero_or_over_a_day_is_refused() {
    for (name, value) in [
        ("CELLD_FETCH_BODY_IDLE_S", "0"),
        ("CELLD_FETCH_BODY_IDLE_S", "86401"),
        ("CELLD_FETCH_TIMEOUT_S", "86401"),
    ] {
        let exited = run_expecting_exit("fetch-deadline", &[(name, value)]);
        assert!(!exited.success, "{name}={value}: {}", exited.output);
        assert!(
            exited.output.contains(name),
            "{name}={value}: {}",
            exited.output
        );
    }
}

/// Every hop of a chain is asked for as the first one was.
#[tokio::test]
async fn a_followed_redirect_keeps_the_encoding_the_worker_asked_for() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-deadline", &[]).await;
    let result: Value = server
        .get_json(&through(&origin, "manual", "/to-encoded"))
        .await;
    assert_eq!(result["text"], "bytes", "{result}");
}

fn encoded(url: &str) -> String {
    format!(
        "/text?url={}",
        url::form_urlencoded::byte_serialize(url.as_bytes()).collect::<String>()
    )
}

async fn flagged() -> Server {
    Server::start_with_files("fetch-deadline", &[], |project| {
        let path = project.join("wrangler.json");
        let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        config["compatibility_flags"] = serde_json::json!(["fetch_invalid_response_type_error"]);
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    })
    .await
}

/// A name that does not resolve and a handshake that fails say why, and with
/// the compatibility flag they are `TypeError`s. A refused connection stays a
/// lost one.
#[tokio::test]
async fn a_failed_lookup_or_handshake_says_why() {
    // A peer that answers a TLS handshake with plain text.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut hello = [0_u8; 512];
                let _ = stream.read(&mut hello).await;
                let _ = stream
                    .write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n")
                    .await;
            });
        }
    });
    let plain = Server::start("fetch-deadline", &[]).await;
    let typed = flagged().await;
    for (server, type_error) in [(&plain, false), (&typed, true)] {
        let result: Value = server
            .get_json(&encoded("http://no-such-host.invalid/"))
            .await;
        assert_eq!(result["type"], type_error, "{result}");
        let message = result["message"].as_str().unwrap();
        assert!(
            message.starts_with("Network connection failed: ") && message.len() > 28,
            "{result}"
        );

        let result: Value = server
            .get_json(&encoded(&format!("https://127.0.0.1:{port}/")))
            .await;
        assert_eq!(result["type"], type_error, "{result}");
        let message = result["message"].as_str().unwrap();
        assert!(
            message.starts_with("Network connection failed: ") && message.len() > 28,
            "{result}"
        );

        // Refused: lost, and never a `TypeError`.
        let result: Value = server.get_json(&encoded("http://127.0.0.1:1/")).await;
        assert_eq!(result["type"], false, "{result}");
        assert_eq!(result["message"], "Network connection lost.", "{result}");
    }
}

/// The credentials in an address are not sent: no `Authorization`, and not in
/// the address either.
#[tokio::test]
async fn the_credentials_in_an_address_are_not_sent() {
    let origin = Origin::start().await;
    let server = Server::start("fetch-deadline", &[]).await;
    let with_credentials = origin
        .url("/head")
        .replace("http://", "http://user:secret@");
    for url in [with_credentials, origin.url("/to-userinfo")] {
        let result: Value = server.get_json(&encoded(&url)).await;
        let sent = result["text"].as_str().unwrap().to_ascii_lowercase();
        assert!(sent.starts_with("get /head "), "{url}: {result}");
        assert!(!sent.contains("authorization"), "{url}: {result}");
        assert!(!sent.contains("secret"), "{url}: {result}");
    }
}

/// What an origin saw: the method of each request and the connection it came on.
type Seen = std::sync::Arc<std::sync::Mutex<Vec<(usize, String)>>>;

/// An origin that answers the first request of its first connection and keeps
/// it open. Then it does what `then` says with that connection; every other
/// connection answers each request with what it was sent.
#[derive(Clone, Copy)]
enum Then {
    /// Read the next request whole, act on it, and close without an answer.
    ReadAndClose,
    /// Close the connection a moment later, with nothing read.
    CloseWhenIdle,
}

async fn closing_origin(then: Then) -> (u16, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen: Seen = Seen::default();
    let record = seen.clone();
    tokio::spawn(async move {
        let mut connections = 0;
        while let Ok((mut stream, _)) = listener.accept().await {
            let number = connections;
            connections += 1;
            let record = record.clone();
            tokio::spawn(async move {
                let mut requests = 0;
                let mut buffered = Vec::new();
                let mut chunk = [0_u8; 4096];
                loop {
                    // One whole request: the head and the body its length says.
                    let (method, body) = loop {
                        if let Some(end) = buffered.windows(4).position(|w| w == b"\r\n\r\n") {
                            let head =
                                String::from_utf8_lossy(&buffered[..end]).to_ascii_lowercase();
                            let length = head
                                .lines()
                                .find_map(|line| line.strip_prefix("content-length: "))
                                .and_then(|value| value.trim().parse::<usize>().ok())
                                .unwrap_or(0);
                            if buffered.len() >= end + 4 + length {
                                let body = buffered[end + 4..end + 4 + length].to_vec();
                                let method = head.split(' ').next().unwrap_or("").to_string();
                                buffered.drain(..end + 4 + length);
                                break (method, body);
                            }
                        }
                        match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => buffered.extend_from_slice(&chunk[..read]),
                        }
                    };
                    requests += 1;
                    record.lock().unwrap().push((number, method.clone()));
                    if number == 0 && requests == 2 {
                        return;
                    }
                    let text = if number == 0 {
                        "first".to_string()
                    } else {
                        format!("again:{method}:{}", String::from_utf8_lossy(&body))
                    };
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{text}",
                        text.len()
                    );
                    if stream.write_all(reply.as_bytes()).await.is_err() {
                        return;
                    }
                    if number == 0 && matches!(then, Then::CloseWhenIdle) {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        return;
                    }
                }
            });
        }
    });
    (port, seen)
}

/// Asks a fresh origin twice, until the second request went out on the
/// connection of the first: each thread has its own client and pool, so a
/// second fetch may land on a client that has no connection to reuse.
async fn twice_on_one_connection(
    server: &Server,
    then: Then,
    method: &str,
    pause: u64,
) -> (Value, Vec<(usize, String)>) {
    for _ in 0..20 {
        let (port, seen) = closing_origin(then).await;
        let target = format!("http://127.0.0.1:{port}/");
        let result: Value = server
            .get_json(&format!(
                "/twice?method={method}&pause={pause}&url={}",
                url::form_urlencoded::byte_serialize(target.as_bytes()).collect::<String>()
            ))
            .await;
        let seen = seen.lock().unwrap().clone();
        let reused = match then {
            Then::ReadAndClose => seen.get(1).is_some_and(|(connection, _)| *connection == 0),
            // The second request found the connection closed, or it would have
            // gone to it: either way it is on the second connection.
            Then::CloseWhenIdle => seen.len() == 2,
        };
        if reused {
            return (result, seen);
        }
    }
    panic!("no second request went out on the first connection");
}

/// A request that a peer may have read and acted on, on a connection it closed
/// without an answer, is sent again only when sending it twice is the same as
/// sending it once. A `POST` fails, and the Worker decides what to do.
#[tokio::test]
async fn a_request_the_peer_may_have_acted_on_is_sent_again_only_if_it_is_idempotent() {
    let server = Server::start("fetch-deadline", &[]).await;
    for method in ["GET", "PUT", "DELETE"] {
        let (result, seen) =
            twice_on_one_connection(&server, Then::ReadAndClose, method, 100).await;
        let body = if method == "GET" { "" } else { "payload" };
        assert_eq!(result["first"], "first", "{method}: {result}");
        assert_eq!(
            result["second"],
            format!("again:{}:{body}", method.to_ascii_lowercase()),
            "{method}: {result}"
        );
        // Read on the first connection, and again on a new one.
        assert_eq!(seen.len(), 3, "{method}: {seen:?}");
        assert_eq!(seen[2], (1, method.to_ascii_lowercase()), "{seen:?}");
    }
    for method in ["POST", "PATCH"] {
        let (result, seen) =
            twice_on_one_connection(&server, Then::ReadAndClose, method, 100).await;
        assert_eq!(result["ok"], false, "{method}: {result}");
        assert_eq!(
            result["message"], "Network connection lost.",
            "{method}: {result}"
        );
        // The origin saw it once, and nothing was sent after it.
        assert_eq!(seen.len(), 2, "{method}: {seen:?}");
    }
}

/// A connection the peer closed while it sat idle is not taken for a request:
/// a `POST` after it goes out on a new connection and succeeds.
#[tokio::test]
async fn a_request_after_the_peer_closed_an_idle_connection_goes_out_on_a_new_one() {
    let server = Server::start("fetch-deadline", &[]).await;
    for method in ["GET", "POST"] {
        let (result, seen) =
            twice_on_one_connection(&server, Then::CloseWhenIdle, method, 500).await;
        let body = if method == "GET" { "" } else { "payload" };
        assert_eq!(
            result["second"],
            format!("again:{}:{body}", method.to_ascii_lowercase()),
            "{method}: {result}"
        );
        assert_eq!(seen[1].0, 1, "{method}: {seen:?}");
    }
}
