//! The queue's own cell checks every entry it is handed, whoever sent it. A
//! Worker holding the binding can reach the cell's stub and call `__queueSend`
//! with entries it built by hand, so the cell does not take an entry's size,
//! content type or delay on trust: the size is the length of the body, the
//! content type is one the queue knows, and the bounds hold.

use serde_json::{json, Value};

use super::harness::Server;

async fn send(server: &Server, case: &str) -> Value {
    server.get_json(&format!("/send?case={case}")).await
}

async fn backlog(server: &Server) -> Value {
    server.get_json("/metrics").await
}

#[tokio::test]
async fn the_cell_refuses_an_entry_that_does_not_describe_itself() {
    let server = Server::start("queue-entries", &[]).await;
    for case in [
        "unknown-content-type",
        "missing-content-type",
        "size-smaller-than-body",
        "size-larger-than-body",
        "size-not-a-number",
        "body-is-text",
        "body-over-the-limit",
        "body-over-the-limit-with-small-size",
        "no-entries",
        "too-many-entries",
        "batch-over-the-limit",
        "negative-delay",
        "delay-over-the-limit",
        "entry-is-null",
        "entries-is-not-a-list",
    ] {
        let out = send(&server, case).await;
        assert_eq!(out["ok"], false, "{case} must be refused: {out}");
        assert!(
            out["message"]
                .as_str()
                .unwrap_or("")
                .contains("QUEUE_ERROR"),
            "{case} must be a queue error: {out}"
        );
    }
    // Nothing a refused call carried reached the backlog.
    assert_eq!(
        backlog(&server).await,
        json!({ "backlogCount": 0, "backlogBytes": 0 })
    );
}

#[tokio::test]
async fn the_cell_keeps_an_entry_that_describes_itself() {
    let server = Server::start("queue-entries", &[]).await;
    let out = send(&server, "valid").await;
    assert_eq!(out["ok"], true, "{out}");
    assert_eq!(
        backlog(&server).await,
        json!({ "backlogCount": 1, "backlogBytes": 4 })
    );
}

#[tokio::test]
async fn the_binding_keeps_sending_every_content_type() {
    let server = Server::start("queue-entries", &[]).await;
    assert_eq!(server.get_text("/binding").await, "sent");
    let out = backlog(&server).await;
    assert_eq!(out["backlogCount"], 6, "{out}");
}

#[tokio::test]
async fn the_cell_checks_a_dead_letter_transfer_the_same_way() {
    let server = Server::start("queue-entries", &[]).await;
    for case in [
        "unknown-content-type",
        "size-smaller-than-body",
        "body-is-text",
        "body-over-the-limit",
        "no-id",
        "entry-is-null",
        // One bad transfer keeps the whole batch out.
        "one-bad-in-two",
    ] {
        let out: Value = server.get_json(&format!("/transfer?case={case}")).await;
        assert_eq!(out["ok"], false, "{case} must be refused: {out}");
        assert!(
            out["message"]
                .as_str()
                .unwrap_or("")
                .contains("QUEUE_ERROR"),
            "{case} must be a queue error: {out}"
        );
    }
    assert_eq!(
        backlog(&server).await,
        json!({ "backlogCount": 0, "backlogBytes": 0 })
    );
    let out: Value = server.get_json("/transfer?case=valid").await;
    assert_eq!(out["ok"], true, "{out}");
    assert_eq!(
        backlog(&server).await,
        json!({ "backlogCount": 1, "backlogBytes": 4 })
    );
}
