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
