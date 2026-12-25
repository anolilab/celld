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
            ("CELLD_HANDLER_BUDGET_S", "5"),
            // The answered event gives up its leftover timer at once, so the
            // object is idle and can be evicted before the deadline.
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
            ("CELLD_RESUME_DORMANT_LOCAL", "1"),
            ("CELLD_IDLE_EVICT_S", "1"),
        ],
    )
    .await;
    let armed = tokio::time::Instant::now();
    assert_eq!(server.get_text("/evict-arm").await, "armed");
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
        armed.elapsed() < Duration::from_secs(8),
        "the object was evicted after the timer's deadline"
    );
    tokio::time::sleep_until(armed + Duration::from_millis(9500)).await;
    assert_eq!(server.get_text("/evict-wake").await, "woke");
    assert_eq!(server.get_text("/evict-read").await, "never ran");
}

/// An interval the client of its call left behind is the object's, and runs
/// while the object is loaded. It does not keep the object loaded: the object is
/// evicted after its idle time, as when it has no timers, and the timers of that
/// instance go with it. The next instance finds none writing.
#[tokio::test]
async fn an_interval_left_behind_does_not_keep_an_idle_object_loaded() {
    let server = Server::start(
        "timer-lifecycle",
        &[
            ("CELLD_HANDLER_BUDGET_S", "60"),
            ("CELLD_RESUME_DORMANT_LOCAL", "1"),
            ("CELLD_IDLE_EVICT_S", "1"),
        ],
    )
    .await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(300))
        .build()
        .expect("client");
    assert!(client
        .get(server.url("/interval-hang"))
        .send()
        .await
        .is_err());
    wait_until("the object's eviction", Duration::from_secs(40), || async {
        server
            .log_text()
            .contains("eviction_durability_barrier")
            .then_some(())
    })
    .await;
    // The object wakes for this call, as a new instance, which holds no timers.
    let before = server.get_text("/tick").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        server.get_text("/tick").await,
        before,
        "the interval of the evicted instance kept running"
    );
}

/// The interval an object left behind writes while the object lives, and stops
/// with the instance: after `ctx.abort()`, a failed critical section or a
/// constructor that throws, the new instance finds no old callback writing.
async fn ticks_stop_after(server: &Server, end: &str) {
    // The first call that is answered reaches the new instance, and builds it:
    // one that comes while the old critical section is cut short waits for it.
    wait_until("the new instance", Duration::from_secs(20), || async {
        let response = reqwest::get(server.url(end)).await.ok()?;
        response.status().is_success().then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = server.get_text("/tick").await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(
        server.get_text("/tick").await,
        before,
        "an old instance's interval kept writing"
    );
}

#[tokio::test]
async fn the_timers_of_an_aborted_object_do_not_write_for_the_next_instance() {
    let server = Server::start(
        "timer-lifecycle",
        &[
            ("CELLD_HANDLER_BUDGET_S", "5"),
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/interval-arm").await, "armed");
    // The first event gives up its interval, and the object runs it.
    tokio::time::sleep(Duration::from_millis(1800)).await;
    assert_ne!(
        server.get_text("/tick").await,
        "0",
        "the interval never ran"
    );
    let _ = reqwest::get(server.url("/abort")).await;
    ticks_stop_after(&server, "/ticks").await;
}

#[tokio::test]
async fn the_timers_of_an_object_reset_by_a_failed_block_do_not_write_for_the_next_instance() {
    let server = Server::start(
        "timer-lifecycle",
        &[
            ("CELLD_HANDLER_BUDGET_S", "5"),
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/bcw-fail").await, "reset");
    ticks_stop_after(&server, "/ticks").await;
}

/// The client of a call that is building an object leaves while the object's
/// constructor holds a critical section with an interval in it.
#[tokio::test]
async fn a_constructor_block_whose_client_left_keeps_the_timers_it_armed() {
    let server = Server::start(
        "timer-lifecycle",
        &[
            ("CELLD_HANDLER_BUDGET_S", "30"),
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
        ],
    )
    .await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(400))
        .build()
        .expect("client");
    assert!(client.get(server.url("/blocky")).send().await.is_err());
    // The block ends by itself, and the object is built.
    let ticks: u32 = wait_until("the object", Duration::from_secs(20), || async {
        let response = reqwest::get(server.url("/blocky")).await.ok()?;
        response.text().await.ok()?.parse().ok()
    })
    .await;
    // The client leaving did not end what builds the object, and what it
    // armed ran while it did.
    assert!(ticks >= 5, "the block's interval ran {ticks} times");
}

async fn a_constructor_that_threw(build_after: Duration) {
    let server = Server::start(
        "timer-lifecycle",
        &[
            ("CELLD_HANDLER_BUDGET_S", "5"),
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
        ],
    )
    .await;
    let first = reqwest::get(server.url("/flaky")).await.expect("request");
    assert!(
        !first.status().is_success(),
        "the first construction passed"
    );
    tokio::time::sleep(build_after).await;
    assert_eq!(server.get_text("/flaky").await, "built");
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(server.get_text("/flaky-late").await, "none");
    assert_eq!(server.get_text("/flaky-tick").await, "0");
}

/// The new instance is built while the old one's timers are pending.
#[tokio::test]
async fn the_timers_a_constructor_armed_before_it_threw_never_run_for_the_next_instance() {
    a_constructor_that_threw(Duration::from_millis(20)).await;
}

/// Their deadlines pass with no instance to run them. This holds without the
/// timers being dropped: the harness ignores a wake for an object it does not
/// hold.
#[tokio::test]
async fn the_timers_a_constructor_armed_before_it_threw_do_not_run_late() {
    a_constructor_that_threw(Duration::from_millis(700)).await;
}

/// Starts a loop in a continuation of the object's event, ends the event as
/// `end` says, lets the continuation run, and counts how often it turned.
async fn ticks_of_a_loop_after(server: &Server, end: impl AsyncFnOnce(&Server)) -> u32 {
    end(server).await;
    // The event has ended when it is released: one released while it still ends
    // runs the one wait it is owed, and counts twice.
    tokio::time::sleep(Duration::from_millis(500)).await;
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

/// Work a constructor starts has the instance that was being built for its
/// owner: what it arms after the object was reset and rebuilt is the old
/// instance's, and does not run beside the next one.
#[tokio::test]
async fn work_a_constructor_started_arms_for_its_own_instance() {
    let server = Server::start("timer-lifecycle", &[]).await;
    assert_eq!(server.get_text("/late").await, "built");
    let _ = reqwest::get(server.url("/late-abort")).await;
    assert_eq!(server.get_text("/late").await, "built");
    // The old constructor's work arms a signal half a second after it started,
    // which holds no event open and is due two seconds after that.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        server.get_text("/late-ticks").await,
        "0",
        "a timer of the reset instance runs beside the next one"
    );
}

/// A script that gets hold of the record an event carries for its object cannot
/// change it, so a reset of its own object acts on that object alone: another
/// object's open transaction commits.
#[tokio::test]
async fn a_script_cannot_point_a_reset_at_another_objects_transaction() {
    let server = Server::start("timer-lifecycle", &[("CELLD_HANDLER_BUDGET_S", "30")]).await;
    let scope = server.get_text("/obj/b/scope").await;
    let url = server.url("/obj/b/tx-hold");
    let hold = tokio::spawn(async move { reqwest::get(url).await.expect("hold").text().await });
    tokio::time::sleep(Duration::from_millis(400)).await;
    let _ = reqwest::get(server.url(&format!("/obj/a/leak-reset?target={scope}"))).await;
    assert_eq!(hold.await.expect("task").expect("body"), "done");
    assert_eq!(server.get_text("/obj/b/tx-read").await, "committed");
    let leak = server.get_text("/obj/a/leak-state").await;
    assert!(
        leak.contains("\"frozen\":true") && !leak.contains(&scope),
        "the record was changed: {leak}"
    );
}
