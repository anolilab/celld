//! An event that resumes while another event's `storage.transaction()` is open
//! waits for its end. The events of an object share one connection, and a
//! transaction holds the work of one event.

// A black-box test bounding a wait from the outside is not inside the
// execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::time::{Duration, Instant};

use serde_json::{json, Value};

use super::harness::{wait_until, Server};

type Answer = tokio::task::JoinHandle<(u16, String)>;

/// The time in milliseconds, for events that finish at times the test chose
/// however long it took to start them.
fn clock() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis()
}

async fn sleep_until(at: u128) {
    tokio::time::sleep(Duration::from_millis(at.saturating_sub(clock()) as u64)).await;
}

async fn start() -> Server {
    Server::start("transaction-resume", &[]).await
}

/// Send a request and go on without its answer.
fn send(server: &Server, path: &str) -> Answer {
    let (client, url) = (reqwest::Client::new(), server.url(path));
    tokio::spawn(async move {
        let response = client.get(url).send().await.expect("request");
        let status = response.status().as_u16();
        (status, response.text().await.expect("body"))
    })
}

async fn answer(what: &str, answer: Answer) -> (u16, String) {
    tokio::time::timeout(Duration::from_secs(15), answer)
        .await
        .unwrap_or_else(|_| panic!("{what} stalled"))
        .expect("join")
}

/// Wait until `count` events wait inside the object.
async fn parked(server: &Server, count: u64) {
    wait_until("the events to wait", Duration::from_secs(10), || async {
        (server.get_json::<u64>("/parked").await == count).then_some(())
    })
    .await;
}

/// What a late writer answered beside `holder`, how that ended, and the rows.
/// The writer's operation finishes 1.5 s before the holder ends.
async fn beside(late: &str, holder: &str) -> ((u16, Value), String, Value) {
    let server = start().await;
    let from = clock() + 2500;
    let late = send(&server, &format!("{late}&at={from}"));
    parked(&server, 1).await;
    let ended = server
        .get_text(&format!("{holder}&at={}", from + 1500))
        .await;
    let (status, said) = answer("the late writer", late).await;
    let said = serde_json::from_str(&said).unwrap_or(Value::String(said));
    ((status, said), ended, server.get_json("/rows").await)
}

fn waited() -> (u16, Value) {
    (200, json!({"inside": false, "waited": true}))
}

#[tokio::test]
async fn a_write_after_a_timer_survives_the_rollback_of_another_event() {
    let result = beside("/late?via=timer", "/hold?end=rollback").await;
    assert_eq!(result, (waited(), "rolled back".into(), json!(["late"])));
}

#[tokio::test]
async fn a_write_after_a_call_survives_the_rollback_of_another_event() {
    let result = beside("/late?via=call", "/hold?end=rollback").await;
    assert_eq!(result, (waited(), "rolled back".into(), json!(["late"])));
}

#[tokio::test]
async fn a_put_survives_the_rollback_of_another_event() {
    let result = beside("/late?write=kv", "/hold?end=rollback").await;
    assert_eq!(result, (waited(), "rolled back".into(), json!(["kv"])));
}

/// The object has one connection, on which only one transaction can be open.
#[tokio::test]
async fn a_synchronous_transaction_starts_after_the_transaction_of_another_event() {
    let result = beside("/late?write=sync", "/hold?end=commit").await;
    assert_eq!(
        result,
        (waited(), "committed".into(), json!(["held", "late"]))
    );
}

/// Another object's event runs the method of a stub this object made, so that
/// event is the one that resumes here.
#[tokio::test]
async fn a_stub_that_another_object_calls_waits_too() {
    let result = beside("/late?via=stub", "/hold?end=rollback").await;
    assert_eq!(result, (waited(), "rolled back".into(), json!(["late"])));
}

#[tokio::test]
async fn an_alarm_handler_that_resumes_waits() {
    let server = start().await;
    assert_eq!(server.get_text("/alarm").await, "set");
    parked(&server, 1).await;
    assert_eq!(server.get_text("/hold").await, "rolled back");
    wait_until("the alarm", Duration::from_secs(10), || async {
        let log: Value = server.get_json("/log").await;
        (log == json!(["alarm outside"])).then_some(())
    })
    .await;
    assert_eq!(server.get_json::<Value>("/rows").await, json!(["alarm"]));
}

/// The operations finish in the order opposite to the order of the requests,
/// all while the transaction is open.
#[tokio::test]
async fn events_resume_once_and_in_the_order_their_operations_finished() {
    let server = start().await;
    let from = clock() + 3000;
    let mut late = Vec::new();
    for (index, label) in ["f", "e", "d", "c", "b", "a"].into_iter().enumerate() {
        let at = from + 300 * (5 - index as u128);
        late.push(send(&server, &format!("/late?label={label}&at={at}")));
        parked(&server, index as u64 + 1).await;
    }
    assert_eq!(
        server.get_text(&format!("/hold?at={}", from + 2600)).await,
        "rolled back"
    );
    for event in late {
        assert_eq!(
            answer("an event", event).await,
            (200, waited().1.to_string())
        );
    }
    let order = json!(["a", "b", "c", "d", "e", "f"]);
    assert_eq!(server.get_json::<Value>("/log").await, order);
    assert_eq!(server.get_json::<Value>("/rows").await, order);
}

/// An event whose client has gone is ended while it waits, not after, and gives
/// its place to the event behind it.
#[tokio::test]
async fn a_client_that_leaves_ends_a_waiting_event_at_once() {
    let server = start().await;
    let from = clock() + 2500;
    let gone = send(&server, &format!("/late?via=call&label=gone&at={from}"));
    parked(&server, 1).await;
    let stays = send(&server, &format!("/late?label=stays&at={}", from + 300));
    parked(&server, 2).await;
    let holder = send(&server, &format!("/hold?at={}", from + 3000));
    // Both operations have finished by then, and both events wait.
    sleep_until(from + 1200).await;
    gone.abort();
    assert_eq!(answer("the holder", holder).await.1, "rolled back");
    assert_eq!(
        answer("the event that stays", stays).await,
        (200, waited().1.to_string())
    );
    assert_eq!(
        server.get_json::<Value>("/log").await,
        json!(["gone ended inside", "stays"])
    );
    assert_eq!(server.get_json::<Value>("/rows").await, json!(["stays"]));
}

/// The callback of the timer that an ended event left ran once, after the
/// transaction, and what it wrote is there.
async fn the_timer_ran_outside(server: &Server) {
    wait_until("the timer", Duration::from_secs(15), || async {
        let log: Value = server.get_json("/log").await;
        (log != json!([])).then_some(())
    })
    .await;
    assert_eq!(
        server.get_json::<Value>("/log").await,
        json!(["timer outside"])
    );
    assert_eq!(server.get_json::<Value>("/rows").await, json!(["timer"]));
}

/// An event that leaves a timer for the time `at`, and whose client has gone.
async fn leave_a_timer(server: &Server, at: u128) {
    let gone = send(server, &format!("/timer?at={at}"));
    parked(server, 1).await;
    gone.abort();
    // The event is ended within a tick of the driver.
    tokio::time::sleep(Duration::from_millis(400)).await;
}

/// The object runs a timer that no live event took in an event of its own.
#[tokio::test]
async fn a_timer_the_object_runs_itself_waits() {
    let server = start().await;
    let from = clock() + 3500;
    leave_a_timer(&server, from).await;
    // It begins more than a second before the timer is due, and leaves it.
    assert_eq!(
        server.get_text(&format!("/hold?at={}", from + 1500)).await,
        "rolled back"
    );
    the_timer_ran_outside(&server).await;
}

/// A live event takes over a timer that is due soon, and then opens a
/// transaction. The callback belongs to the object, not to that transaction.
#[tokio::test]
async fn a_timer_the_host_armed_for_the_event_of_a_transaction_waits() {
    let server = start().await;
    let from = clock() + 3500;
    leave_a_timer(&server, from).await;
    sleep_until(from - 700).await;
    assert_eq!(
        server
            .get_text(&format!("/hold-later?at={}", from + 1500))
            .await,
        "rolled back"
    );
    the_timer_ran_outside(&server).await;
}

/// The timer of an event is due while the event waits, and the event is ended
/// before the transaction is, by its client or by its budget. The object still
/// runs the callback.
#[tokio::test]
async fn a_timer_that_waited_outlives_its_event() {
    let server = start().await;
    let from = clock() + 2500;
    let gone = send(&server, &format!("/timer?at={from}"));
    parked(&server, 1).await;
    let holder = send(&server, &format!("/hold?at={}", from + 2500));
    sleep_until(from + 800).await;
    gone.abort();
    assert_eq!(answer("the holder", holder).await.1, "rolled back");
    the_timer_ran_outside(&server).await;

    let server = Server::start("transaction-resume", &[("CELLD_HANDLER_BUDGET_S", "4")]).await;
    let from = clock();
    let ended = send(&server, &format!("/timer?at={}", from + 2500));
    parked(&server, 1).await;
    sleep_until(from + 1500).await;
    assert_eq!(
        server
            .get_text(&format!("/hold-on?at={}", from + 5000))
            .await,
        "holds"
    );
    let (_, text) = answer("the event past its budget", ended).await;
    assert!(text.contains("budget"), "{text}");
    the_timer_ran_outside(&server).await;
}

/// Its operations, those it started before, nested transactions, a stub another
/// object calls back, `waitUntil` work and a facet: a transaction waits for all
/// of them, so none may wait for it.
#[tokio::test]
async fn what_belongs_to_a_transaction_does_not_wait_for_it() {
    let server = start().await;
    assert_eq!(
        answer("the transaction", send(&server, "/own")).await,
        (
            200,
            json!([
                "operation",
                "timer",
                "nested",
                "callback",
                "waitUntil",
                "facet"
            ])
            .to_string()
        )
    );
    assert_eq!(
        server.get_json::<Value>("/rows").await,
        json!(["timer", "nested", "reentrant", "callback", "waitUntil"])
    );
}

/// An operation of the event that opens the next transaction has finished during
/// this one, behind the operation of a third event. The next transaction waits
/// for it, so it goes ahead of the third event.
#[tokio::test]
async fn a_transaction_gets_the_operation_that_finished_during_the_one_before() {
    let server = start().await;
    let third = send(&server, "/late?label=third&ms=1000");
    parked(&server, 1).await;
    let behind = send(&server, "/behind");
    let first = send(&server, "/first");
    let holder = send(&server, "/hold?ms=1500");
    for (what, event, text) in [
        ("the first block", first, "first"),
        ("the transaction before", holder, "rolled back"),
        ("the transaction behind", behind, "went on"),
    ] {
        assert_eq!(answer(what, event).await, (200, text.into()));
    }
    assert_eq!(answer("the third event", third).await.0, 200);
}

/// The wait is for the transaction, not for the block around it.
#[tokio::test]
async fn an_event_resumes_when_the_transaction_ends_and_not_the_block_around_it() {
    let server = start().await;
    let late = send(&server, "/late?ms=300");
    parked(&server, 1).await;
    assert_eq!(server.get_text("/block").await, "block ended");
    assert_eq!(answer("the late writer", late).await.0, 200);
    assert_eq!(
        server.get_json::<Value>("/log").await,
        json!(["late", "block ends"])
    );
    assert_eq!(server.get_json::<Value>("/rows").await, json!(["late"]));
}

/// A facet has a connection of its own, so its transaction holds back nothing of
/// its root.
#[tokio::test]
async fn a_transaction_of_a_facet_does_not_hold_back_its_root() {
    let result = beside("/late?via=timer", "/part?").await;
    assert_eq!(
        result,
        (
            (200, json!({"inside": false, "waited": false})),
            "part".into(),
            json!(["late"])
        )
    );
}

/// A transaction that waits for an event it holds back ends at the limit of 30 s
/// and says that it held one back. The object then serves again.
#[tokio::test]
async fn a_transaction_that_waits_for_a_waiting_event_ends_at_its_limit() {
    let server = start().await;
    let provider = send(&server, &format!("/provider?at={}", clock() + 2500));
    parked(&server, 1).await;
    let started = Instant::now();
    let holder = send(&server, "/awaits-provider");
    let (_, text) = tokio::time::timeout(Duration::from_secs(60), holder)
        .await
        .expect("the transaction hangs")
        .expect("join");
    assert!(started.elapsed() >= Duration::from_secs(29), "{text}");
    assert!(
        text.contains("waited for too long") && text.contains("held back 1 finished operation"),
        "{text}"
    );
    assert_eq!(
        answer("the provider", provider).await,
        (200, "provided".into())
    );
    let log = server.log_text();
    assert!(
        log.lines()
            .any(|line| line.contains("transaction_limit") && line.contains("waiting=1")),
        "{log}"
    );
    assert_eq!(server.get_json::<Value>("/rows").await, json!([]));
    assert_eq!(server.get_text("/hold?ms=10&end=commit").await, "committed");
}
