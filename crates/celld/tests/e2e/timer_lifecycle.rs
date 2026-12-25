//! What a timer does when the event that made it ends first, in a Durable
//! Object: the object keeps it, and it runs at its deadline in the async
//! context it was made in; a timer started by what is left of a dead event
//! never runs; and none outlives the residency that made it.

// The tests drive a child process from the outside, so they are not part of
// the execution boundary that the policy protects.
#![allow(clippy::disallowed_methods)]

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
    let armed = tokio::time::Instant::now();
    leave(&server, "/evict-arm").await;
    wait_until("the object's eviction", Duration::from_secs(60), || async {
        server
            .log_text()
            .contains("eviction_durability_barrier")
            .then_some(())
    })
    .await;
    // The timer's deadline has passed, and the woken object must not run it:
    // it belongs to an instance that is gone.
    assert!(
        armed.elapsed() < Duration::from_secs(5),
        "the object was evicted after the timer's deadline"
    );
    tokio::time::sleep_until(armed + Duration::from_millis(5500)).await;
    assert_eq!(server.get_text("/evict-wake").await, "woke");
    assert_eq!(server.get_text("/evict-read").await, "never ran");
}

/// Starts a loop in a continuation of the object's event, ends the event as
/// `end` says, lets the continuation run, and counts how often it turned.
async fn ticks_of_a_loop_after(server: &Server, end: impl AsyncFnOnce(&Server)) -> u32 {
    end(server).await;
    assert_eq!(server.get_text("/loop-release").await, "released");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    server.get_text("/ticks").await.parse().expect("ticks")
}

#[tokio::test]
async fn a_timer_started_by_the_continuation_of_a_dead_event_never_fires() {
    // The handler budget ended the event.
    let server = Server::start("timer-lifecycle", &[BUDGET]).await;
    let ticks = ticks_of_a_loop_after(&server, async |server| {
        leave(server, "/loop-start").await;
    })
    .await;
    assert_eq!(ticks, 1, "the dead event's loop kept sleeping and waking");
}

#[tokio::test]
async fn a_timer_started_by_the_continuation_of_an_event_whose_client_left_never_fires() {
    let server = Server::start("timer-lifecycle", &[("CELLD_HANDLER_BUDGET_S", "60")]).await;
    let ticks = ticks_of_a_loop_after(&server, async |server| {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(400))
            .build()
            .expect("client");
        let result = client.get(server.url("/loop-start")).send().await;
        assert!(result.is_err(), "the object answered");
        // The hang-up reaches the object's event.
        tokio::time::sleep(Duration::from_millis(500)).await;
    })
    .await;
    assert_eq!(ticks, 1, "the loop of an event whose client left went on");
}

#[tokio::test]
async fn a_timer_started_by_the_continuation_of_an_aborted_event_never_fires() {
    let server = Server::start("timer-lifecycle", &[("CELLD_HANDLER_BUDGET_S", "60")]).await;
    let ticks = ticks_of_a_loop_after(&server, async |server| {
        assert_eq!(server.get_text("/loop-start-aborted").await, "aborted");
        tokio::time::sleep(Duration::from_millis(300)).await;
    })
    .await;
    assert_eq!(ticks, 1, "the loop of an aborted event went on");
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
