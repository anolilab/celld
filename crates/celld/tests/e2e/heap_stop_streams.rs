//! An object whose response body another object of its isolate holds unread is
//! restarted at once when the isolate is reset, as the objects that hold no body.

#![allow(clippy::disallowed_methods)]

use std::time::{Duration, Instant};

use super::harness::Server;
use super::script_limits::ask;

async fn start() -> Server {
    Server::start("heap-stop-streams", &[("CELLD_V8_HEAP_LIMIT_MB", "32")]).await
}

/// Ask until the object answers, and say how long it took.
async fn answered_within(server: &Server, path: &str, limit: Duration) -> Option<Duration> {
    let started = Instant::now();
    while started.elapsed() < limit {
        let attempt = tokio::time::timeout(
            Duration::from_secs(5).min(limit - started.elapsed()),
            ask(server, path),
        )
        .await;
        if matches!(attempt, Ok((200, _))) {
            return Some(started.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    None
}

#[tokio::test]
async fn an_object_whose_body_another_holds_unread_serves_again_after_a_heap_stop() {
    let server = start().await;
    assert_eq!(ask(&server, "/far/far").await, (200, "far".to_string()));
    assert_eq!(ask(&server, "/hold/1").await, (200, "held".to_string()));
    assert_eq!(ask(&server, "/hold/2").await, (200, "held".to_string()));
    let (status, body) = ask(&server, "/grow/1").await;
    assert!(status >= 500, "the overrun answered {status}: {body}");
    for path in ["/far/far", "/hold/1", "/hold/2"] {
        let took = answered_within(&server, path, Duration::from_secs(10)).await;
        assert!(
            took.is_some(),
            "{path} was silent for 10 s after the heap stop"
        );
    }
}

/// How a body ended: the chunks read, and the error if the connection was cut
/// instead of the body completing.
async fn read_body(server: &Server, path: &str) -> (usize, Result<(), String>) {
    let mut response = super::harness::client()
        .get(server.url(path))
        .send()
        .await
        .expect("the answer's head");
    let mut chunks = 0;
    loop {
        match response.chunk().await {
            Ok(Some(_)) => chunks += 1,
            Ok(None) => return (chunks, Ok(())),
            Err(error) => return (chunks, Err(error.to_string())),
        }
    }
}

/// A body that a reset cuts off ends with an error, so that its reader does not
/// take the part it has for the whole.
async fn assert_a_cut_body_is_an_error(stream: &str, grow: &str, whole: usize) {
    let server = std::sync::Arc::new(start().await);
    assert_eq!(ask(&server, "/far/far").await, (200, "far".to_string()));
    let reader = {
        let server = server.clone();
        let stream = stream.to_string();
        tokio::spawn(async move { read_body(&server, &stream).await })
    };
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let (status, body) = ask(&server, grow).await;
    assert!(status >= 500, "the overrun answered {status}: {body}");
    let (chunks, ended) = tokio::time::timeout(Duration::from_secs(15), reader)
        .await
        .expect("the body was neither finished nor cut off")
        .unwrap();
    assert!(
        ended.is_err() && chunks < whole,
        "the body ended after {chunks} of {whole} chunks as {ended:?}: a part passed for the whole"
    );
}

#[tokio::test]
async fn a_body_of_an_object_that_a_reset_cuts_off_ends_with_an_error() {
    assert_a_cut_body_is_an_error("/far/far/stream", "/grow/1", 100).await;
}

#[tokio::test]
async fn a_script_body_of_a_stateless_handler_that_a_reset_cuts_off_ends_with_an_error() {
    assert_a_cut_body_is_an_error("/stateless/stream", "/stateless/grow", 40).await;
}
