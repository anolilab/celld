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
