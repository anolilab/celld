//! What a timer does when the event that made it ends first, in a Durable
//! Object: it waits for a live event of the object, and runs there, in the
//! async context it was made in; a timer started by what is left of a dead
//! event never runs; and none outlives the residency that made it.

use std::time::Duration;

use super::harness::{wait_until, Server};

/// The handler budget ends an event that never answers, with its timers pending.
const BUDGET: (&str, &str) = ("CELLD_HANDLER_BUDGET_S", "1");

/// A request that is not expected to answer: it is ended by the budget.
async fn leave(server: &Server, path: &str) {
    let response = reqwest::get(server.url(path)).await.expect("request");
    assert!(!response.status().is_success(), "{path} answered");
}

#[tokio::test]
async fn the_timers_of_an_evicted_object_do_not_run_in_its_next_incarnation() {
    let server = Server::start(
        "timer-lifecycle",
        &[
            BUDGET,
            ("CELLD_RESUME_DORMANT_LOCAL", "1"),
            ("CELLD_IDLE_EVICT_S", "1"),
        ],
    )
    .await;
    leave(&server, "/evict-arm").await;
    wait_until("the object's eviction", Duration::from_secs(60), || async {
        server
            .log_text()
            .contains("eviction_durability_barrier")
            .then_some(())
    })
    .await;
    // The timer's deadline has passed. A live event of the woken object must not
    // run it: it belongs to an instance that is gone.
    assert_eq!(server.get_text("/evict-wake").await, "woke");
    assert_eq!(server.get_text("/evict-read").await, "never ran");
}

#[tokio::test]
async fn a_timer_started_by_the_continuation_of_a_dead_event_never_fires() {
    let server = Server::start("timer-lifecycle", &[BUDGET]).await;
    leave(&server, "/loop-start").await;
    assert_eq!(server.get_text("/loop-release").await, "released");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let ticks: u32 = server.get_text("/ticks").await.parse().expect("ticks");
    assert_eq!(ticks, 1, "the dead event's loop kept sleeping and waking");
}

#[tokio::test]
async fn an_armed_again_timer_and_interval_keep_their_async_context() {
    let server = Server::start("timer-lifecycle", &[BUDGET]).await;
    leave(&server, "/als-arm").await;
    // A live event for the object runs what the ended one left.
    assert_eq!(server.get_text("/als-wait").await, "waited");
    let stored = wait_until("the timers to run", Duration::from_secs(20), || async {
        let stored: Vec<String> = server.get_json("/als-get").await;
        (stored.len() >= 2).then_some(stored)
    })
    .await;
    assert_eq!(stored, ["timeout:stored", "interval:stored"], "{stored:?}");
}
