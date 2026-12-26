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
        match client.get(url).send().await {
            Ok(response) => {
                let status = response.status().as_u16();
                (status, response.text().await.unwrap_or_default())
            }
            Err(error) => (0, error.to_string()),
        }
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

/// The call ends in the turn of an operation that resumed the other object, and
/// this object's event goes on from there.
#[tokio::test]
async fn an_event_that_called_a_stub_of_another_object_waits() {
    let result = beside("/late?via=desk", "/hold?end=rollback").await;
    assert_eq!(result, (waited(), "rolled back".into(), json!(["late"])));
}

/// What an event that a transaction resumed answers after `write`, and the rows.
async fn resumed_inside(write: &str) -> ((u16, String), Value) {
    let server = start().await;
    let late = send(&server, &format!("/late?via=shared&write={write}"));
    parked(&server, 1).await;
    assert_eq!(server.get_text("/hold-shared?ms=300").await, "rolled back");
    let said = answer("the late writer", late).await;
    (said, server.get_json("/rows").await)
}

/// No operation resumes an event whose promise the transaction's own event
/// settles. It runs in that event's turn, where it can read and not write.
#[tokio::test]
async fn an_event_that_a_transaction_resumed_can_read_and_not_write() {
    let ((status, text), _) = resumed_inside("none").await;
    assert_eq!(status, 200, "{text}");
    for write in ["sql", "kv", "sync"] {
        let ((status, text), rows) = resumed_inside(write).await;
        assert_eq!(status, 500, "{write}: {text}");
        assert!(text.contains("has a transaction open"), "{write}: {text}");
        assert_eq!(rows, json!([]), "{write}");
    }
}

/// A script cannot name the block of a transaction: a transaction that claims to
/// be part of it takes its own place in the line.
#[tokio::test]
async fn a_script_cannot_make_an_event_part_of_a_transaction() {
    let ((status, text), rows) = resumed_inside("forged").await;
    assert_eq!((status, rows), (200, json!(["late"])), "{text}");
}

/// Nor can it name another object, whose transaction would then hold it back, or
/// get hold of the token that says whose code is running.
#[tokio::test]
async fn a_script_cannot_make_an_object_wait_for_the_transaction_of_another() {
    let server = start().await;
    let alone: Value = server.get_json("/named?cell=two&other=none").await;
    assert_eq!(alone["handed"], 0, "{alone}");
    let from = clock() + 1000;
    let holder = send(&server, &format!("/hold?at={}", from + 3000));
    sleep_until(from).await;
    let named: Value = server.get_json("/named?cell=two&other=one").await;
    assert!(
        !holder.is_finished(),
        "the transaction ended before the block"
    );
    assert!(
        named["over"].as_u64().is_some_and(|over| over < 1000),
        "the block waited for another object: {named}"
    );
    answer("the holder", holder).await;
}

/// Nothing can settle the entrypoint call that the event awaits, so the host
/// ends the call. The event goes on after the transaction.
#[tokio::test]
async fn an_event_whose_hung_call_is_ended_waits() {
    let server = start().await;
    let from = clock() + 2500;
    let late = send(&server, &format!("/hung?at={from}"));
    parked(&server, 1).await;
    assert_eq!(
        server
            .get_text(&format!("/hold-next?at={}", from + 100))
            .await,
        "rolled back"
    );
    assert_eq!(answer("the late writer", late).await, (200, "ok".into()));
    assert_eq!(server.get_json::<Value>("/rows").await, json!(["late"]));
}

/// The end of a third event settles the promise that the late writer awaits.
#[tokio::test]
async fn an_event_that_the_end_of_another_resumed_does_not_write() {
    let server = start().await;
    let from = clock() + 2500;
    let lender = send(&server, "/lender?ms=20000");
    parked(&server, 1).await;
    let late = send(&server, "/late?via=lent");
    parked(&server, 2).await;
    let holder = send(&server, &format!("/hold?at={}", from + 1500));
    sleep_until(from).await;
    lender.abort();
    assert_eq!(answer("the holder", holder).await.1, "rolled back");
    let (status, text) = answer("the late writer", late).await;
    assert_eq!(status, 500, "{text}");
    assert_eq!(server.get_json::<Value>("/rows").await, json!([]));
}

/// The second transaction has taken the gate and waits behind two events. The
/// second of them resets the object, and the gate opens again.
#[tokio::test]
async fn an_object_reset_while_a_transaction_waits_to_start_serves_again() {
    let server = start().await;
    let from = clock() + 2500;
    let late = send(&server, &format!("/late?at={from}"));
    parked(&server, 1).await;
    let reset = send(&server, &format!("/reset?at={}", from + 100));
    parked(&server, 2).await;
    let two = send(&server, &format!("/two?at={}", from + 900));
    assert_eq!(answer("two transactions", two).await.0, 200);
    assert_eq!(answer("the late writer", late).await.0, 200);
    assert_eq!(answer("the event that resets", reset).await.0, 500);
    let next = answer("the next event", send(&server, "/rows")).await;
    assert_eq!(next, (200, json!(["late"]).to_string()));
}

#[tokio::test]
async fn a_write_after_a_call_to_a_loaded_worker_waits() {
    let result = beside("/late?via=loaded", "/hold?end=rollback").await;
    assert_eq!(result, (waited(), "rolled back".into(), json!(["late"])));
}

/// The events that a queue consumer and an email handler start in the object.
#[tokio::test]
async fn the_events_of_a_queue_and_of_an_email_wait() {
    let server = start().await;
    let from = clock() + 5000;
    assert_eq!(server.get_text(&format!("/send?at={from}")).await, "sent");
    let email = {
        let url = server
            .internal_url("/email/inbound?from=ann%40example.org&to=bob%40example.com")
            .await;
        let request = reqwest::Client::new()
            .post(url)
            .header(
                reqwest::header::AUTHORIZATION,
                server.operator_token().await.bearer(),
            )
            .body(format!(
                "From: ann@example.org\r\nTo: bob@example.com\r\nSubject: {from}\r\n\r\nhi\r\n"
            ));
        tokio::spawn(async move { request.send().await.expect("email").status().as_u16() })
    };
    parked(&server, 2).await;
    assert_eq!(
        server.get_text(&format!("/hold?at={}", from + 1500)).await,
        "rolled back"
    );
    assert_eq!(email.await.expect("join"), 200);
    let mut rows = wait_until("both rows", Duration::from_secs(10), || async {
        let rows: Vec<String> = server.get_json("/rows").await;
        (rows.len() == 2).then_some(rows)
    })
    .await;
    rows.sort();
    assert_eq!(rows, ["email", "queue"]);
}

/// The answer of an event that is done leaves while another event's transaction
/// is open: nothing of the event has to resume for it.
#[tokio::test]
async fn an_answer_that_waits_for_its_proof_does_not_wait_for_a_transaction() {
    let server = start().await;
    let from = clock() + 2500;
    let write = send(&server, &format!("/write?at={from}"));
    parked(&server, 1).await;
    let holder = send(&server, &format!("/hold-next?at={}&for=6000", from + 40));
    let (status, text) = answer("the writer", write).await;
    assert_eq!((status, text.as_str()), (200, "written"));
    assert!(!holder.is_finished(), "the answer waited");
    assert_eq!(answer("the holder", holder).await.1, "rolled back");
    assert_eq!(server.get_json::<Value>("/rows").await, json!(["written"]));
}

/// A constructor that throws with a transaction open leaves nothing that the
/// next instance waits for.
#[tokio::test]
async fn an_object_whose_constructor_threw_in_a_transaction_serves_again() {
    let server = start().await;
    let first = answer("the first event", send(&server, "/broken")).await;
    assert_eq!(first.0, 500, "{}", first.1);
    let next = answer("the next event", send(&server, "/broken")).await;
    assert_eq!(next.0, 200, "{}", next.1);
}

/// The object moves to a new deployment while an event waits: the event is ended
/// or answers with its write, and the object serves.
#[tokio::test]
async fn an_object_moves_while_an_event_waits() {
    let server = Server::start_projects_watching(
        &["transaction-resume"],
        &[("CELLD_DEPLOY_MAX_AGE_S", "1")],
        true,
        |_| {},
    )
    .await;
    let from = clock() + 2500;
    let late = send(&server, &format!("/late?at={from}"));
    parked(&server, 1).await;
    let holder = send(&server, &format!("/hold?at={}", from + 6000));
    sleep_until(from + 300).await;
    let main = server.project().join("index.js");
    let script = std::fs::read_to_string(&main).expect("the script");
    std::fs::write(&main, format!("{script}\n// Deployed again.\n")).expect("deploy");
    let _ = answer("the holder", holder).await;
    let (status, text) = answer("the late writer", late).await;
    let rows: Vec<String> = wait_until("the object", Duration::from_secs(20), || async {
        let response = reqwest::get(server.url("/rows")).await.ok()?;
        response
            .status()
            .is_success()
            .then_some(response)?
            .json()
            .await
            .ok()
    })
    .await;
    assert_eq!(
        rows.contains(&"late".to_owned()),
        status == 200,
        "{status} {text}: {rows:?}"
    );
    assert!(!rows.contains(&"held".to_owned()), "{rows:?}");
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
    // A request that waits for the transaction past the budget is refused.
    wait_until("the timer", Duration::from_secs(15), || async {
        let log: Value = reqwest::get(server.url("/log"))
            .await
            .ok()?
            .json()
            .await
            .ok()?;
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

/// Its operations, nested transactions, a stub another object calls back, `waitUntil` work and a facet: a transaction waits for all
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
                "facet",
                "loaded"
            ])
            .to_string()
        )
    );
    assert_eq!(
        server.get_json::<Value>("/rows").await,
        json!(["timer", "nested", "reentrant", "callback", "waitUntil"])
    );
}

/// What each case at `path` gave, beside the answer of workerd, which the
/// conformance harness compares with the same program: what the transaction gave,
/// and what is stored afterwards.
async fn answers_as_workerd(path: &str, cases: usize) {
    let server = Server::start("conformance/do-transaction-own-work", &[]).await;
    let (status, table) = tokio::time::timeout(Duration::from_secs(60), send(&server, path))
        .await
        .expect("a case hangs")
        .expect("join");
    assert_eq!(status, 200, "{table}");
    let table: serde_json::Map<String, Value> = serde_json::from_str(&table).expect("a table");
    let recorded: Value = serde_json::from_str(include_str!(
        "../fixtures/conformance/do-transaction-own-work/workerd.json"
    ))
    .expect("the recorded table");
    assert_eq!(table.len(), cases);
    let differ: Vec<_> = table
        .iter()
        .filter(|(name, said)| recorded[name.as_str()] != **said)
        .map(|(name, said)| format!("{name}: {said}, not {}", recorded[name.as_str()]))
        .collect();
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// What an event does beside its own transaction waits for the end of it and
/// keeps what it writes, and a transaction that awaits work from before it ends
/// at its limit.
#[tokio::test]
async fn the_other_work_of_an_event_waits_for_its_own_transaction() {
    answers_as_workerd("/table", 34).await;
}

/// The same for the calls of stubs. One that the transaction made is part of it,
/// whoever calls it and when.
#[tokio::test]
async fn the_stub_calls_of_an_event_wait_for_its_own_transaction() {
    answers_as_workerd("/stubs", 10).await;
}

/// The callback settles a promise that other work of its event awaits. No
/// operation resumes that work, so it runs inside the transaction, where a write
/// is refused and not lost with the rollback.
#[tokio::test]
async fn other_work_that_the_transaction_resumed_does_not_write_into_it() {
    let server = start().await;
    let said: Value = server.get_json("/settles-own").await;
    assert_eq!(said[0], "rolled back", "{said}");
    assert!(
        said[1]
            .as_str()
            .is_some_and(|error| error.contains("has a transaction open")),
        "{said}"
    );
    assert_eq!(server.get_json::<Value>("/rows").await, json!([]));
}

/// A transaction with no operation of its own in flight, and with other work of
/// its event held back, is not stuck: another object of the isolate settles the
/// promise that it awaits. So the host cannot end such a transaction early.
#[tokio::test]
async fn a_transaction_that_another_object_settles_is_not_stuck() {
    let server = start().await;
    assert_eq!(
        answer("the transaction", send(&server, "/settled-elsewhere")).await,
        (200, "settled".into())
    );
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
        text.contains("waited for too long")
            && text.contains("held back 1 finished operation")
            && text.contains("start the work inside the transaction, or await it before"),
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
