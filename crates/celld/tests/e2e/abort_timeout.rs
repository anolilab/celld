//! `AbortSignal.timeout` in a Durable Object. The signal's timer cannot hold
//! the event that made it, or its slot, or the object; but the object is
//! alive, and the timer still fires at its deadline for whatever waits on the
//! signal, whether that event ended long before or not.

// The tests drive a child process from the outside, so they are not part of
// the execution boundary that the policy protects.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use super::harness::{wait_until, Server};

/// Ends an event that never settles quickly, so a signal that does not fire
/// shows as a failed request and not as a hang.
const BUDGET: (&str, &str) = ("CELLD_HANDLER_BUDGET_S", "6");

async fn server() -> Server {
    Server::start("abort-timeout", &[BUDGET]).await
}

#[tokio::test]
async fn a_signal_made_in_the_constructor_fires_for_a_later_call() {
    let server = server().await;
    // The first call builds the object, and answers at once.
    assert_eq!(server.get_text("/touch/a").await, "touched");
    assert_eq!(server.get_text("/constructor-signal/a").await, "aborted");
}

#[tokio::test]
async fn a_signal_stored_by_one_call_fires_for_the_next() {
    let server = server().await;
    assert_eq!(server.get_text("/store/a").await, "stored");
    assert_eq!(server.get_text("/await-stored/a").await, "aborted");
}

#[tokio::test]
async fn a_stored_signal_aborts_a_fetch_the_next_call_makes() {
    let server = server().await;
    assert_eq!(server.get_text("/store/a").await, "stored");
    assert_eq!(server.get_text("/fetch-stored/a").await, "TimeoutError");
}

#[tokio::test]
async fn a_timeout_listener_closes_an_accepted_socket() {
    let server = server().await;
    assert_eq!(server.get_text("/socket/a?listener=0").await, "closed");
}

#[tokio::test]
async fn a_timeout_listener_closes_an_accepted_socket_that_listens_for_messages() {
    let server = server().await;
    assert_eq!(server.get_text("/socket/b?listener=1").await, "closed");
}

#[tokio::test]
async fn a_listener_left_behind_after_the_reply_updates_the_object() {
    let server = server().await;
    assert_eq!(server.get_text("/leave-listener/a").await, "armed");
    wait_until("the listener to run", Duration::from_secs(20), || async {
        (server.get_text("/fired/a").await == "true").then_some(())
    })
    .await;
}

#[tokio::test]
async fn a_signal_sent_to_another_object_fires_while_the_sender_does_not_wait() {
    let server = server().await;
    assert_eq!(server.get_text("/send-signal/a").await, "sent");
    wait_until(
        "the receiver to see the abort",
        Duration::from_secs(20),
        || async { (server.get_text("/received/receiver").await == "aborted").then_some(()) },
    )
    .await;
}

#[tokio::test]
async fn a_bare_hour_signal_does_not_keep_an_object_from_being_evicted() {
    let server = Server::start(
        "abort-timeout",
        &[
            BUDGET,
            ("CELLD_RESUME_DORMANT_LOCAL", "1"),
            ("CELLD_IDLE_EVICT_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/bare/a").await, "armed");
    wait_until("the object's eviction", Duration::from_secs(60), || async {
        server
            .log_text()
            .contains("eviction_durability_barrier")
            .then_some(())
    })
    .await;
}

/// A timeout signal handed to an entrypoint call of the Worker's own isolate
/// that waits for it and nothing else: the call is not hung, the signal fires.
#[tokio::test]
async fn an_entrypoint_call_waiting_for_a_timeout_signal_it_was_handed_is_not_hung() {
    let server = server().await;
    assert_eq!(server.get_text("/entry-signal").await, "aborted");
}

#[tokio::test]
async fn a_timeout_listener_left_behind_can_set_an_alarm() {
    let server = server().await;
    assert_eq!(server.get_text("/leave-alarm/a").await, "armed");
    wait_until("the alarm to run", Duration::from_secs(20), || async {
        (server.get_text("/alarm-ran/a").await == "true").then_some(())
    })
    .await;
}

/// `waitUntil` work that waits for a timeout signal is bounded by the budget
/// like any other, whether the signal is the event's own or one that moved to
/// the object from an event that ended: the timer does not extend it.
#[tokio::test]
async fn wait_until_work_on_a_timeout_signal_still_ends_at_its_limit() {
    let server = Server::start(
        "abort-timeout",
        &[BUDGET, ("CELLD_BACKGROUND_BUDGET_S", "1")],
    )
    .await;
    assert_eq!(server.get_text("/wait-until-hour/a").await, "waiting");
    wait_until("the budget to end it", Duration::from_secs(20), || async {
        server
            .log_text()
            .contains("background_budget_forced")
            .then_some(())
    })
    .await;
}

#[tokio::test]
async fn wait_until_work_on_a_signal_an_ended_event_made_still_ends_at_its_limit() {
    let server = Server::start(
        "abort-timeout",
        &[BUDGET, ("CELLD_BACKGROUND_BUDGET_S", "1")],
    )
    .await;
    assert_eq!(server.get_text("/store-hour/b").await, "stored");
    assert_eq!(server.get_text("/wait-until-stored/b").await, "waiting");
    wait_until("the budget to end it", Duration::from_secs(20), || async {
        server
            .log_text()
            .contains("background_budget_forced")
            .then_some(())
    })
    .await;
    // The object still serves.
    assert_eq!(server.get_text("/touch/b").await, "touched");
}

/// Timers that are due together run in the order they were made, whichever
/// order the host dropped them in.
#[tokio::test]
async fn timers_due_together_run_in_the_order_they_were_made() {
    let server = server().await;
    assert_eq!(server.get_text("/order-arm/a").await, "armed");
    wait_until("the listeners to run", Duration::from_secs(20), || async {
        let order = server.get_text("/order/a").await;
        (!order.is_empty()).then_some(order)
    })
    .await;
    assert_eq!(server.get_text("/order/a").await, "0,1,2,3,4,5,6,7");
}

/// A call that holds the object in a transaction does not take a due timer: its
/// callback's write would be rolled back with the transaction. The object runs
/// it when the call is over.
#[tokio::test]
async fn a_call_in_a_transaction_does_not_take_a_due_timer() {
    let server = server().await;
    assert_eq!(server.get_text("/gate-arm/a").await, "armed");
    assert_eq!(server.get_text("/gate-tx/a").await, "rolled back");
    wait_until("the callback's write", Duration::from_secs(10), || async {
        (server.get_text("/gate-cb/a").await == "ran").then_some(())
    })
    .await;
}

/// An interval whose callbacks outlast its period does not run one more on
/// every round for as long as the object lives: past a limit the object skips
/// the round, and says so.
#[tokio::test]
async fn an_interval_that_outlasts_its_period_does_not_pile_up_callbacks() {
    let server = Server::start("abort-timeout", &[("CELLD_HANDLER_BUDGET_S", "60")]).await;
    // The object is up before the client leaves: a client that leaves before it
    // starts leaves no interval behind.
    assert_eq!(server.get_text("/touch/a").await, "touched");
    // The client leaves before the first round, so the event ends with the
    // interval pending.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(150))
        .build()
        .expect("client");
    assert!(client
        .get(server.url("/slow-interval/a"))
        .send()
        .await
        .is_err());
    tokio::time::sleep(Duration::from_secs(6)).await;
    let most: u32 = server.get_text("/most/a").await.parse().expect("count");
    assert!(most <= 9, "{most} callbacks ran at once");
    assert!(
        server.log_text().contains("an interval round was skipped"),
        "the skipped rounds were not logged"
    );
}

/// A due timer whose callback opens a transaction while another call holds one
/// takes its place in the line: it waits for that call, and commits.
#[tokio::test]
async fn a_timer_that_opens_a_transaction_waits_for_the_one_that_is_open() {
    let server = server().await;
    assert_eq!(server.get_text("/tx-arm/a").await, "armed");
    assert_eq!(server.get_text("/tx-hold/a").await, "committed");
    wait_until(
        "the callback's transaction",
        Duration::from_secs(10),
        || async { (server.get_text("/tx-read/a").await == "yes,yes").then_some(()) },
    )
    .await;
}

/// An abort inside a transaction rolls it back, and the timers the object left
/// pending never run for the next one: no callback writes, and none fails on the
/// closed storage.
#[tokio::test]
async fn an_abort_inside_a_transaction_takes_the_pending_timers_with_it() {
    let server = server().await;
    let _ = reqwest::get(server.url("/abort-in-tx/a")).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(server.get_text("/after-abort/a").await, "none,none");
    let log = server.log_text();
    assert!(!log.contains("storage is closed"), "{log}");
}

/// A call that waits on a timer or a signal while the object is aborted, or reset
/// by a failed critical section, goes on: its timer is its own, and the object
/// that was dropped does not take it.
async fn a_live_call_survives(ender: &str, request: &str, expected: &str) {
    let server = Server::start("abort-timeout", &[("CELLD_HANDLER_BUDGET_S", "20")]).await;
    let began = std::time::Instant::now();
    let url = server.url(request);
    let live = tokio::spawn(async move {
        reqwest::get(url)
            .await
            .expect("request")
            .text()
            .await
            .expect("body")
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    let _ = reqwest::get(server.url(ender)).await;
    assert_eq!(live.await.expect("task"), expected);
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "the call waited out its budget: {:?}",
        began.elapsed()
    );
}

#[tokio::test]
async fn a_sleeping_call_survives_an_abort_of_the_object() {
    a_live_call_survives("/abort-now/a", "/sleep-2s/a", "slept").await;
}

#[tokio::test]
async fn a_call_with_a_timeout_signal_survives_an_abort_of_the_object() {
    a_live_call_survives("/abort-now/a", "/fetch-signal/a", "TimeoutError").await;
}

#[tokio::test]
async fn a_sleeping_call_survives_a_failed_critical_section() {
    a_live_call_survives("/fail-block/a", "/sleep-2s/a", "slept").await;
}

#[tokio::test]
async fn a_call_with_a_timeout_signal_survives_a_failed_critical_section() {
    a_live_call_survives("/fail-block/a", "/fetch-signal/a", "TimeoutError").await;
}

/// Callbacks that never settle stop nothing but themselves: the object's other
/// timers run, and callbacks that wait on signals of their own finish.
#[tokio::test]
async fn callbacks_that_never_settle_do_not_stop_the_objects_timers() {
    let server = server().await;
    for _ in 0..8 {
        assert_eq!(server.get_text("/stuck-callback/a").await, "ok");
    }
    assert_eq!(server.get_text("/listener-arm/a?ms=1000").await, "armed");
    wait_until("the listener to run", Duration::from_secs(15), || async {
        (server.get_text("/listener-hit/a").await == "true").then_some(())
    })
    .await;
}

#[tokio::test]
async fn callbacks_that_wait_on_their_own_signals_all_finish() {
    let server = server().await;
    for _ in 0..8 {
        assert_eq!(server.get_text("/self-wait/a").await, "ok");
    }
    wait_until(
        "the callbacks to finish",
        Duration::from_secs(15),
        || async { (server.get_text("/waited/a").await == "8").then_some(()) },
    )
    .await;
}

/// An event that was given an instance arms timers for it, though the object is
/// aborted and rebuilt before it does: they stop with the event, and do not run
/// for the next instance for as long as it lives.
async fn an_old_event_arms_for_the_old_instance(start: &str, env: &[(&str, &str)]) {
    let server = Server::start("abort-timeout", env).await;
    let url = server.url(start);
    let call = tokio::spawn(async move { reqwest::get(url).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = reqwest::get(server.url("/abort-now/a")).await;
    // The next instance is built before the old event arms its interval.
    assert_eq!(server.get_text("/touch/a").await, "touched");
    let _ = call.await;
    // The event has ended by its budget; what it armed is over with it.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let before = server.get_text("/late-rounds/a").await;
    assert_ne!(before, "0", "the interval never ran, so nothing was tested");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        server.get_text("/late-rounds/a").await,
        before,
        "the old event's interval runs for the next instance"
    );
}

#[tokio::test]
async fn a_call_that_arms_an_interval_after_an_abort_arms_it_for_its_own_instance() {
    an_old_event_arms_for_the_old_instance("/late-interval/a", &[("CELLD_HANDLER_BUDGET_S", "4")])
        .await;
}

#[tokio::test]
async fn wait_until_work_that_arms_an_interval_after_an_abort_arms_it_for_its_own_instance() {
    an_old_event_arms_for_the_old_instance(
        "/late-wait-until/a",
        &[("CELLD_HANDLER_BUDGET_S", "4")],
    )
    .await;
}

/// The instance an event was given is not remembered in a list that newer events
/// push it out of: a call that arms an interval after thousands of other events
/// have run arms it for its own instance still, and it stops with the call.
#[tokio::test]
async fn an_old_call_arms_for_its_instance_after_thousands_of_newer_events() {
    let server = Server::start("abort-timeout", &[("CELLD_HANDLER_BUDGET_S", "30")]).await;
    let url = server.url("/late-interval/a?sleep=14000");
    let call = tokio::spawn(async move { reqwest::get(url).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = reqwest::get(server.url("/abort-now/a")).await;
    assert_eq!(server.get_text("/touch/a").await, "touched");
    // Far more events than any list of the last ones would hold.
    let client = reqwest::Client::new();
    let mut touches = tokio::task::JoinSet::new();
    let mut next = 0u32;
    while next < 6000 {
        while touches.len() < 64 && next < 6000 {
            let (client, url) = (client.clone(), server.url("/touch/other"));
            touches.spawn(async move {
                let _ = client.get(url).send().await;
            });
            next += 1;
        }
        let _ = touches.join_next().await;
    }
    while touches.join_next().await.is_some() {}
    let _ = call.await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let rounds = server.get_text("/late-rounds/a").await;
    assert_ne!(rounds, "0", "the interval never ran, so nothing was tested");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        server.get_text("/late-rounds/a").await,
        rounds,
        "the old call's interval runs for the next instance"
    );
}
