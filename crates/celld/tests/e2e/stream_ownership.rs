//! A request body belongs to the request that came with it: no other request
//! of the Worker answers with it, whatever it writes on a stream it holds.

// Drives a server from the outside with streamed uploads.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use futures_util::StreamExt;

use super::harness::Server;

const PIECE: usize = 32 << 10;

/// A POST whose body is `PIECE` bytes of `byte`, then, after `pause`, `PIECE`
/// more. Answers the response text.
async fn post(server: &Server, path: &str, byte: u8, pause: Duration) -> String {
    let head =
        futures_util::stream::once(async move { Ok::<_, std::io::Error>(vec![byte; PIECE]) });
    let tail = futures_util::stream::once(async move {
        tokio::time::sleep(pause).await;
        Ok::<_, std::io::Error>(vec![byte; PIECE])
    });
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("client")
        .post(server.url(path))
        .body(reqwest::Body::wrap_stream(head.chain(tail)))
        .send()
        .await
        .unwrap_or_else(|error| panic!("POST {path}: {error}"))
        .text()
        .await
        .expect("read body")
}

#[tokio::test]
async fn a_request_cannot_answer_with_the_body_of_another() {
    let server = std::sync::Arc::new(Server::start("stream-ownership", &[]).await);
    let holder = {
        let server = server.clone();
        tokio::spawn(
            async move { post(&server, "/holder", b'H', Duration::from_millis(100)).await },
        )
    };
    // The holder's body is registered and unread by now.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut answers = Vec::new();
    for shift in (-8..=8).filter(|shift| *shift != 0) {
        let path = format!("/forward?shift={shift}");
        answers.push(post(&server, &path, b'a', Duration::from_millis(0)).await);
    }
    assert!(
        answers.iter().all(|answer| !answer.contains('H')),
        "a request answered with the body of another"
    );
    // The holder still reads its own body whole.
    assert_eq!(holder.await.unwrap(), format!("held {}", 2 * PIECE));
}

async fn get(server: &Server, path: &str) -> String {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("client")
        .get(server.url(path))
        .send()
        .await
        .unwrap_or_else(|error| panic!("GET {path}: {error}"))
        .text()
        .await
        .expect("read body")
}

/// A request that waits for another and then reads its own body resumes in the
/// other's turn: it is still the request that came with the body.
#[tokio::test]
async fn a_request_resumed_by_another_still_reads_its_own_body() {
    let server = std::sync::Arc::new(
        Server::start("stream-ownership", &[("CELLD_MAX_STATELESS_ISOLATES", "1")]).await,
    );
    let waiting = {
        let server = server.clone();
        tokio::spawn(
            async move { post(&server, "/gate-wait", b'w', Duration::from_millis(100)).await },
        )
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(get(&server, "/gate-open").await, "opened");
    assert_eq!(waiting.await.unwrap(), format!("gated {}", 2 * PIECE));
}

/// An object that reads the bodies of the events waiting for it in one batch.
#[tokio::test]
async fn an_object_reads_the_bodies_of_its_queued_events_in_one_batch() {
    let server = std::sync::Arc::new(Server::start("stream-ownership", &[]).await);
    let joiners: Vec<_> = (0..2)
        .map(|_| {
            let server = server.clone();
            tokio::spawn(
                async move { post(&server, "/do/join", b'j', Duration::from_millis(50)).await },
            )
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(
        get(&server, "/do/run").await,
        format!("[{0},{0}]", 2 * PIECE)
    );
    for joiner in joiners {
        assert_eq!(joiner.await.unwrap(), format!("joined {}", 2 * PIECE));
    }
}

/// A client that goes while the answer streams ends the stream the Worker
/// produces: every one of them cancels the source, and none of them is logged
/// as a failure.
#[tokio::test]
async fn every_client_that_leaves_cancels_the_stream_it_was_sent() {
    use std::io::{Read, Write};
    let server = Server::start("stream-ownership", &[]).await;
    let port = server
        .url("/")
        .rsplit(':')
        .next()
        .unwrap()
        .trim_end_matches('/')
        .parse::<u16>()
        .unwrap();
    const CLIENTS: usize = 10;
    for _ in 0..CLIENTS {
        let mut socket = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect");
        socket
            .write_all(b"GET /slow-out HTTP/1.1\r\nhost: x\r\n\r\n")
            .unwrap();
        let mut buffer = [0_u8; 65536];
        let _ = socket.read(&mut buffer);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(get(&server, "/cancelled").await, CLIENTS.to_string());
    let log = server.log_text();
    assert!(
        !log.contains("waitUntil rejected"),
        "a client that left was logged as a failure"
    );
}
