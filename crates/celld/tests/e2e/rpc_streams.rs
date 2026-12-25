#![allow(clippy::disallowed_methods)]

use super::harness::{wait_until, Server};
use std::time::Duration;

/// A cell keeps a stream that another cell sent it over RPC, and reads it in a
/// later call. The sender feeds the stream after the sending call has
/// returned, so the stream must outlive that call.
#[tokio::test]
async fn a_stream_received_over_rpc_outlives_the_call_that_carried_it() {
    let server = Server::start("rpc-streams", &[]).await;
    assert_eq!(server.get_text("/").await, "sent after the call");
}

/// An object returns a stream that its own `waitUntil` work feeds for 6 s,
/// longer than both the background budget (1 s) and the handler budget (3 s).
/// The reply carries a live stream, so the limit does not end the event and
/// the reader gets every chunk.
#[tokio::test]
async fn a_stream_fed_by_wait_until_work_outlives_both_budgets() {
    let server = Server::start(
        "rpc-streams",
        &[
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
            ("CELLD_HANDLER_BUDGET_S", "3"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/exported-stream-start").await, "started");
    let read = wait_until("the reader to finish", Duration::from_secs(30), || async {
        let read = server.get_text("/exported-stream-result").await;
        (read != "pending").then_some(read)
    })
    .await;
    assert_eq!(read, "012345");
    assert!(
        !server.log_text().contains("background_budget_forced"),
        "{}",
        server.log_text()
    );
}

/// A reply that carries only a stub is exempt too, and nothing ends the
/// event afterwards, whether or not the caller drops the stub.
#[tokio::test]
async fn an_event_whose_reply_carries_a_stub_is_not_ended_by_its_limit() {
    let server = Server::start(
        "rpc-streams",
        &[
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
            ("CELLD_HANDLER_BUDGET_S", "3"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/exported-stub").await, "pong");
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    assert!(
        !server.log_text().contains("background_budget_forced"),
        "{}",
        server.log_text()
    );
}
