//! A superseded generation has a hard lifetime.
//!
//! A deploy retires the previous generation's isolates, which free once their
//! last request leaves. A request that never answers, or `waitUntil` work that
//! never ends, would otherwise hold that heap for as long as the process runs.
//! `CELLD_RETIRE_DEADLINE_S` ends such work and frees the isolate.

// The test writes a variant into the dev store from the outside.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use celld::deploy::{Options, VarOverrides};
use serde_json::Value;

use super::harness::{host_runtime, wait_until, Server, ONE_ISOLATE};

const TOKEN: &str = "e2e-retire-token";
const DEADLINE_S: &str = "4";
// The deadline must exceed the maximum age, whose default is 60 seconds.
const MAX_AGE_S: &str = "1";
// How long after the deadline the list may still show the generation.
const FREED_MARGIN_S: u64 = 20;

async fn state(server: &Server) -> Value {
    reqwest::Client::new()
        .get(server.internal_url("/state").await)
        .bearer_auth(TOKEN)
        .send()
        .await
        .expect("state")
        .json()
        .await
        .expect("state json")
}

/// GET `url`, again when the node reports that the handler outlived its
/// budget, or answers 503 because the object's move to the new deployment
/// ended it. The tests
/// here set a one-second budget, which a Durable Object start queued behind a
/// burst of others can use up on a loaded machine, and an object that has
/// outlived the maximum age is moved with its running events ended; the
/// request is idempotent, so asking again is safe.
async fn get_within_budget(client: &reqwest::Client, url: &str) -> (reqwest::StatusCode, String) {
    let mut attempts = 0;
    loop {
        let response = client.get(url).send().await.expect("get");
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        attempts += 1;
        if attempts == 10
            || !(body.contains("handler exceeded")
                || status == reqwest::StatusCode::SERVICE_UNAVAILABLE)
        {
            return (status, body);
        }
        // Give the queue that made it time out a moment to drain.
        tokio::time::sleep(Duration::from_millis(200 * attempts.min(5))).await;
    }
}

/// Deploy a variant that answers `v2` and make it the serving generation.
async fn redeploy(server: &Server) {
    host_runtime();
    let directory = tempfile::tempdir().expect("temp dir");
    for file in ["wrangler.json", "index.js"] {
        let text = std::fs::read_to_string(server.project_dir().join(file)).expect("fixture file");
        std::fs::write(
            directory.path().join(file),
            text.replace("\"v1\"", "\"v2\""),
        )
        .expect("write variant");
    }
    let built = celld::deploy::build(&Options {
        config: Some(directory.path().to_path_buf()),
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        strict: false,
        json: false,
        no_activate: false,
        primary: false,
        vars: VarOverrides::None,
        local_images: true,
        sourcemap: None,
        tag: None,
        strict_compat_flags: false,
    })
    .expect("build the variant");
    let bucket =
        celld::dev::open_local_bucket(&server.project_dir().join(".celld/dev/objects.sqlite3"))
            .expect("open the dev store");
    celld::deploy::write(&bucket, &built, celld::deploy::Selection::Primary)
        .await
        .expect("activate the variant");
    let reloaded = reqwest::Client::new()
        .post(server.internal_url("/reload").await)
        .bearer_auth(TOKEN)
        .send()
        .await
        .expect("reload");
    assert!(
        reloaded.status().is_success(),
        "{:?}",
        reloaded.text().await
    );
}

#[tokio::test]
async fn a_superseded_generation_is_freed_at_its_deadline_though_its_work_never_ends() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_RETIRE_DEADLINE_S", DEADLINE_S),
            ("CELLD_DEPLOY_MAX_AGE_S", MAX_AGE_S),
            // Under the deadline, which must exceed it. The work held here
            // has answered, so only the retire deadline can end it.
            ("CELLD_HANDLER_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/version").await, "v1");
    // `waitUntil` work that outlives its response holds the first
    // generation's isolate.
    assert_eq!(server.get_text("/pin").await, "pinned");

    redeploy(&server).await;

    // The new generation serves at once, whatever the old one still holds.
    assert_eq!(server.get_text("/version").await, "v2");
    let during = state(&server).await;
    assert_eq!(
        during["deployment"]["retiring"]["generations"], 1,
        "the superseded generation is still pinned: {during}"
    );
    assert!(
        during["deployment"]["draining"][0]["retiredForMs"].is_u64(),
        "{during}"
    );

    // The isolate is freed, the generation leaves the list, and the new one
    // is unaffected. The deadline ends the work, and the list follows within
    // moments, not a maintenance interval later; the margin is for a loaded
    // machine.
    wait_until(
        "the superseded generation to be freed",
        Duration::from_secs(DEADLINE_S.parse::<u64>().expect("deadline") + FREED_MARGIN_S),
        || async {
            let state = state(&server).await;
            state["deployment"]["draining"]
                .as_array()
                .is_some_and(Vec::is_empty)
                .then_some(())
        },
    )
    .await;
    let after = state(&server).await;
    assert_eq!(after["deployment"]["retiring"]["generations"], 0, "{after}");
    assert_eq!(after["deployment"]["retiring"]["oldestAgeMs"], 0, "{after}");
    assert_eq!(server.get_text("/version").await, "v2");
    assert!(
        server.log_text().contains("retire_deadline_forced"),
        "the forced retirement left no log line"
    );
}

/// The deadline passes while the event's first turn is still running. It was
/// running at the deadline, so it is ended, not left to run for ever.
#[tokio::test]
async fn an_event_whose_first_turn_spans_the_deadline_is_ended() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_RETIRE_DEADLINE_S", DEADLINE_S),
            ("CELLD_DEPLOY_MAX_AGE_S", MAX_AGE_S),
            ("CELLD_HANDLER_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/version").await, "v1");
    let spinning = tokio::spawn({
        let url = server.url("/spin");
        async move {
            reqwest::Client::new()
                .get(url)
                .send()
                .await
                .expect("spin")
                .text()
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;

    redeploy(&server).await;

    // The event answers after the deadline has passed, and its `waitUntil`
    // work, which never ends, is ended all the same.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(60), spinning)
            .await
            .expect("the event answered")
            .expect("spin task")
            .expect("spin body"),
        "spun"
    );
    wait_until(
        "the superseded generation to be freed",
        Duration::from_secs(60),
        || async {
            let state = state(&server).await;
            state["deployment"]["draining"]
                .as_array()
                .is_some_and(Vec::is_empty)
                .then_some(())
        },
    )
    .await;
}

#[tokio::test]
async fn wait_until_work_that_never_ends_is_ended_at_the_deadline() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_RETIRE_DEADLINE_S", DEADLINE_S),
            ("CELLD_DEPLOY_MAX_AGE_S", MAX_AGE_S),
            ("CELLD_HANDLER_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/pin").await, "pinned");

    redeploy(&server).await;

    wait_until(
        "the generation held only by waitUntil work to be freed",
        Duration::from_secs(60),
        || async {
            let state = state(&server).await;
            state["deployment"]["draining"]
                .as_array()
                .is_some_and(Vec::is_empty)
                .then_some(())
        },
    )
    .await;
    assert_eq!(server.get_text("/version").await, "v2");
}

#[tokio::test]
async fn an_answered_durable_object_event_with_a_leftover_timer_does_not_pin_a_superseded_generation(
) {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_RETIRE_DEADLINE_S", DEADLINE_S),
            ("CELLD_DEPLOY_MAX_AGE_S", MAX_AGE_S),
            ("CELLD_HANDLER_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/do-pin").await, "pinned");

    redeploy(&server).await;

    wait_until(
        "the generation held by the object's interval to be freed",
        Duration::from_secs(60),
        || async {
            let state = state(&server).await;
            state["deployment"]["draining"]
                .as_array()
                .is_some_and(Vec::is_empty)
                .then_some(())
        },
    )
    .await;
    // No JavaScript of the retired isolate runs after it is freed: the count
    // its interval kept stops moving.
    let before = server.get_text("/do-ticks").await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(server.get_text("/do-ticks").await, before);
    assert_eq!(server.get_text("/version").await, "v2");
}

/// A call another event's turn starts for an event that has retired cannot be
/// handed back to it. It is rejected, so whoever awaits it is told, and does
/// not vanish with its resolver.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_started_for_a_retired_event_rejects_instead_of_vanishing() {
    let server = Server::start("retire", &[("CELLD_OPERATOR_TOKEN", TOKEN)]).await;
    assert_eq!(server.get_text("/do-arm-stale").await, "armed");
    assert_eq!(server.get_text("/do-release-stale").await, "released");
    wait_until(
        "the stale call to settle",
        Duration::from_secs(10),
        || async {
            let outcome = server.get_text("/do-handoff-outcome").await;
            (outcome != "unset").then_some(outcome)
        },
    )
    .await
    .split_once("rejected: ")
    .map(|(_, reason)| assert!(reason.contains("has ended"), "{reason}"))
    .expect("the call was rejected, not answered");
}

/// `waitUntil` work that never settles ends at the background budget, which
/// the node logs, and the node keeps serving.
#[tokio::test]
async fn wait_until_work_that_never_ends_is_ended_at_the_background_budget() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
            ("CELLD_HANDLER_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/pin").await, "pinned");
    assert_eq!(server.get_text("/do-hang?n=budget").await, "hung");
    wait_until(
        "the budget to end the work",
        Duration::from_secs(20),
        || async {
            let log = server.log_text();
            (log.matches("background_budget_forced").count() >= 2).then_some(())
        },
    )
    .await;
    assert_eq!(server.get_text("/version").await, "v1");
    // The object the budget ended still serves.
    let (status, body) =
        get_within_budget(&reqwest::Client::new(), &server.url("/do-nap?n=budget")).await;
    assert!(status.is_success(), "{status} {body}");
    assert_eq!(body, "napped");
}

/// An object's `waitUntil` work is not cut at the background budget, which
/// is the plain Workers limit: it runs to the handler budget.
#[tokio::test]
async fn an_objects_wait_until_work_outlives_the_background_budget_and_ends_at_the_handler_budget()
{
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
            ("CELLD_HANDLER_BUDGET_S", "6"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/do-hang?n=handler").await, "hung");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        !server.log_text().contains("background_budget_forced"),
        "the object's work was cut at the background budget: {}",
        server.log_text()
    );
    wait_until(
        "the handler budget to end the work",
        Duration::from_secs(20),
        || async {
            server
                .log_text()
                .contains("background_budget_forced")
                .then_some(())
        },
    )
    .await;
}

/// `waitUntil` work an object event holds open a transaction for is ended
/// with the event: the transaction rolls back, and the object keeps serving.
#[tokio::test]
async fn a_wait_until_transaction_open_at_the_budget_rolls_back() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
            ("CELLD_HANDLER_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/do-wu-tx").await, "tx");
    wait_until(
        "the budget to end the transaction",
        Duration::from_secs(20),
        || async {
            server
                .log_text()
                .contains("background_budget_forced")
                .then_some(())
        },
    )
    .await;
    let (status, body) =
        get_within_budget(&reqwest::Client::new(), &server.url("/do-wu-value")).await;
    assert!(status.is_success(), "{status} {body}");
    assert_eq!(body, "none");
}

/// An answered object event whose `waitUntil` work another event settles
/// retires when that work settles, though a timer of its own is still
/// pending. It is not ended by the budget as one whose work never settled.
#[tokio::test]
async fn an_object_event_with_a_pending_timer_retires_when_its_wait_until_work_settles() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_BACKGROUND_BUDGET_S", "2"),
            ("CELLD_HANDLER_BUDGET_S", "2"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/do-wu-hold").await, "held");
    assert_eq!(server.get_text("/do-wu-release").await, "released");
    // Past the budget, which it would have ended the event at.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(
        !server.log_text().contains("background_budget_forced"),
        "the budget ended work that had settled: {}",
        server.log_text()
    );
}

/// A streamed response can be fed by `waitUntil` work for as long as the
/// client reads, so the budget does not end it.
#[tokio::test]
async fn a_streamed_response_fed_by_wait_until_work_is_not_ended_by_the_budget() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_BACKGROUND_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/stream-wait-until").await, "abc");
    assert!(
        !server.log_text().contains("background_budget_forced"),
        "{}",
        server.log_text()
    );
}

/// `AbortSignal.timeout` is not work an answered event waits for. An object
/// that answers and leaves one armed for an hour must not pin a superseded
/// generation until the retire deadline ends it.
#[tokio::test]
async fn an_answered_durable_object_event_with_a_leftover_abort_timeout_does_not_pin_a_superseded_generation(
) {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            // Far past the time the generation is given to free, so only the
            // event retiring can free it.
            ("CELLD_RETIRE_DEADLINE_S", "300"),
            ("CELLD_DEPLOY_MAX_AGE_S", MAX_AGE_S),
            ("CELLD_HANDLER_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/do-abort-timeout").await, "armed");

    redeploy(&server).await;

    wait_until(
        "the generation held by the object's abort timeout to be freed",
        Duration::from_secs(30),
        || async {
            let state = state(&server).await;
            state["deployment"]["draining"]
                .as_array()
                .is_some_and(Vec::is_empty)
                .then_some(())
        },
    )
    .await;
    assert!(
        !server.log_text().contains("retire_deadline_forced"),
        "the deadline, not the event leaving, freed the generation"
    );
}

/// `AbortSignal.timeout` converts its delay as `setTimeout` does, so one that
/// does not fit a signed 32-bit integer fires at once and not in weeks.
#[tokio::test]
async fn an_abort_timeout_whose_delay_overflows_fires_at_once() {
    let server = Server::start("retire", &[("CELLD_OPERATOR_TOKEN", TOKEN)]).await;
    let (status, body) = tokio::time::timeout(
        Duration::from_secs(20),
        get_within_budget(
            &reqwest::Client::new(),
            &server.url("/do-abort-timeout-big"),
        ),
    )
    .await
    .expect("the timeouts did not fire");
    assert!(status.is_success(), "{status} {body}");
    assert_eq!(body, "aborted,aborted");
}

/// The timeout still fires for a handler that waits on it alone.
#[tokio::test]
async fn an_abort_timeout_a_handler_waits_on_alone_still_fires() {
    let server = Server::start("retire", &[("CELLD_OPERATOR_TOKEN", TOKEN)]).await;
    assert_eq!(server.get_text("/do-abort-timeout-fires").await, "aborted");
}

/// A listener of an `AbortSignal.timeout` that throws does not stop the signal
/// from aborting, and its error is reported.
#[tokio::test]
async fn an_abort_timeout_listener_that_throws_is_reported_and_the_signal_still_aborts() {
    let server = Server::start("retire", &[("CELLD_OPERATOR_TOKEN", TOKEN)]).await;
    assert_eq!(server.get_text("/do-abort-timeout-throws").await, "true");
    wait_until(
        "the listener's error to be reported",
        Duration::from_secs(10),
        || async {
            server
                .log_text()
                .contains("abort listener failed")
                .then_some(())
        },
    )
    .await;
}

/// A Worker that calls an entrypoint of its own isolate which waits only for an
/// `AbortSignal.timeout` is not hung: the signal fires, and the call returns.
#[tokio::test]
async fn an_entrypoint_call_waiting_for_an_abort_timeout_is_not_cancelled_as_hung() {
    let server = Server::start("retire", &[("CELLD_OPERATOR_TOKEN", TOKEN)]).await;
    for path in ["/entry-abort-timeout", "/entry-abort-timeout-wait-until"] {
        let (status, body) = tokio::time::timeout(
            Duration::from_secs(20),
            get_within_budget(&reqwest::Client::new(), &server.url(path)),
        )
        .await
        .expect("the call did not return");
        assert!(status.is_success(), "{path}: {status} {body}");
        assert_eq!(body, "aborted", "{path}");
    }
}

/// A request running when its object is moved to the new deployment by force
/// is ended, though its client is still connected: the node answers 503 with
/// `Retry-After` and says why, and asking again is served.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_ended_by_a_forced_move_answers_503_and_can_be_retried() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_RETIRE_DEADLINE_S", "30"),
            ("CELLD_DEPLOY_MAX_AGE_S", MAX_AGE_S),
            // The object's request runs for 5 seconds.
            ("CELLD_HANDLER_BUDGET_S", "20"),
        ],
    )
    .await;
    let client = reqwest::Client::new();
    let running = {
        let (client, url) = (client.clone(), server.url("/do-stay"));
        tokio::spawn(async move { client.get(url).send().await.expect("get") })
    };
    // Let the request reach the object before the deploy supersedes it.
    tokio::time::sleep(Duration::from_millis(700)).await;
    redeploy(&server).await;

    let ended = running.await.expect("request task");
    let status = ended.status();
    let retry_after = ended
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .map(|value| value.to_str().expect("retry-after").to_string());
    let body = ended.text().await.expect("body");
    assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(retry_after.as_deref(), Some("1"), "{body}");
    assert!(body.contains("Durable Object was moved"), "{body}");
    assert!(!body.contains("client has disconnected"), "{body}");

    // The retry runs on the new deployment.
    let again = client
        .get(server.url("/do-stay"))
        .send()
        .await
        .expect("get");
    assert_eq!(again.status(), reqwest::StatusCode::OK);
    assert_eq!(again.text().await.expect("body"), "stayed");
}

/// Durable Object events still running when the deadline passes are ended by
/// the timer, inside each object's own storage scope, and the node goes on
/// serving.
///
/// A resident cell is normally moved to the new deployment at the maximum
/// age, which ends its events first. The handoffs run one at a time, so with
/// enough objects some are still on the old isolate when the deadline passes.
#[tokio::test(flavor = "multi_thread")]
async fn durable_object_events_running_at_the_deadline_are_ended_and_the_node_keeps_serving() {
    const OBJECTS: usize = 300;
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_RETIRE_DEADLINE_S", "2"),
            ("CELLD_DEPLOY_MAX_AGE_S", MAX_AGE_S),
            ("CELLD_RELEASES", "1"),
            ("CELLD_HANDLER_BUDGET_S", "1"),
        ],
    )
    .await;
    let client = reqwest::Client::new();
    // In batches: the node accepts them faster than it builds the objects.
    for batch in (0..OBJECTS).collect::<Vec<_>>().chunks(30) {
        let hung: Vec<_> = batch
            .iter()
            .map(|n| {
                let (client, url) = (client.clone(), server.url(&format!("/do-hang?n={n}")));
                tokio::spawn(async move { get_within_budget(&client, &url).await })
            })
            .collect();
        for task in hung {
            let (status, body) = task.await.expect("hang task");
            assert!(status.is_success(), "{status} {body}");
        }
    }
    tokio::time::sleep(Duration::from_secs(8)).await;

    redeploy(&server).await;
    let redeployed = std::time::Instant::now();

    // Let the deadline pass while the handoffs are still going. The node's own
    // clock says when: a fixed sleep is shorter than the deadline when the
    // machine is slow.
    wait_until(
        "the retire deadline to pass",
        Duration::from_secs(30),
        || async {
            let state = state(&server).await;
            // A generation freed early (every object already moved) says
            // nothing about the clock, so it counts only once 2.5 s passed.
            let freed = state["deployment"]["retiring"]["generations"] == 0
                && redeployed.elapsed() >= Duration::from_millis(2500);
            let draining = state["deployment"]["draining"].as_array()?;
            (freed
                || (!draining.is_empty()
                    && draining
                        .iter()
                        .all(|generation| generation["retiredForMs"].as_u64() >= Some(2500))))
            .then_some(())
        },
    )
    .await;

    // Only what was running at the deadline is ended. An event that starts
    // afterwards on an object that has not moved yet is left to the swap.
    for batch in (0..OBJECTS).collect::<Vec<_>>().chunks(30) {
        let naps: Vec<_> = batch
            .iter()
            .map(|n| {
                let (client, url) = (client.clone(), server.url(&format!("/do-nap?n={n}")));
                tokio::spawn(async move { get_within_budget(&client, &url).await })
            })
            .collect();
        for task in naps {
            let (status, body) = task.await.expect("nap task");
            assert!(status.is_success(), "{status} {body}");
            assert_eq!(body, "napped");
        }
    }

    // Every object's `waitUntil` work never ends. Held on the old isolate
    // past the deadline, it is ended, and the generation is freed.
    wait_until(
        "the generation held by the objects' work to be freed",
        Duration::from_secs(60),
        || async {
            let state = state(&server).await;
            state["deployment"]["draining"]
                .as_array()
                .is_some_and(Vec::is_empty)
                .then_some(())
        },
    )
    .await;
    assert!(
        !server.log_text().contains("panicked"),
        "{}",
        server.log_text()
    );

    assert_eq!(server.get_text("/version").await, "v2");
}

/// Start a request that waits on its own, and give the caller the task to
/// drop when the client should hang up.
fn start_waiting(server: &Server, path: &str) -> tokio::task::JoinHandle<()> {
    let (client, url) = (reqwest::Client::new(), server.url(path));
    tokio::spawn(async move {
        let _ = client.get(url).send().await;
    })
}

/// Wait until a route reports `want`, so a test acts on what the handler did
/// and not on how long it took.
async fn wait_for_text(server: &Server, what: &str, path: &str, want: &str) {
    wait_until(what, Duration::from_secs(10), || async {
        (get_within_budget(&reqwest::Client::new(), &server.url(path))
            .await
            .1
            == want)
            .then_some(())
    })
    .await;
}

/// Hang up on a request whose handler has started.
async fn hang_up(waiting: tokio::task::JoinHandle<()>) {
    waiting.abort();
    let _ = waiting.await;
}

/// Work one event started stays reachable through a promise another event
/// holds. When the first event ends, that promise must settle, not wait for
/// ever on an operation nothing drives any more.
#[tokio::test(flavor = "multi_thread")]
async fn a_promise_for_work_of_an_ended_event_rejects_instead_of_staying_pending() {
    // One isolate, so the second request sees the promise the first left.
    let mut vars = vec![
        ("CELLD_OPERATOR_TOKEN", TOKEN),
        ("CELLD_HANDLER_BUDGET_S", "3"),
    ];
    vars.extend_from_slice(ONE_ISOLATE);
    let server = Server::start("retire", &vars).await;
    // The client gives up while the event waits, which ends the event.
    let waiting = start_waiting(&server, "/stash");
    wait_for_text(
        &server,
        "the handler to stash its promise",
        "/stash-state",
        "waiting",
    )
    .await;
    hang_up(waiting).await;
    wait_for_text(
        &server,
        "the hang-up to end the event",
        "/stash-state",
        "aborted",
    )
    .await;

    let (status, body) =
        get_within_budget(&reqwest::Client::new(), &server.url("/await-stash")).await;
    assert!(status.is_success(), "{status} {body}");
    assert_eq!(body, "rejected: The client has disconnected");
}

/// An object starts a readiness timer in its first request and every request
/// waits on it. When that request's client hangs up, the event ends and its
/// timer is rejected. The timer still fires at its deadline, not before and
/// not never, so the next request neither answers early nor waits for its
/// whole budget.
#[tokio::test(flavor = "multi_thread")]
async fn a_lazily_started_timer_settles_when_the_request_that_started_it_is_ended() {
    let mut vars = vec![
        ("CELLD_OPERATOR_TOKEN", TOKEN),
        ("CELLD_HANDLER_BUDGET_S", "3"),
    ];
    vars.extend_from_slice(ONE_ISOLATE);
    let server = Server::start("retire", &vars).await;
    let started = std::time::Instant::now();
    let waiting = start_waiting(&server, "/do-lazy-init");
    wait_for_text(
        &server,
        "the first request to start the timer",
        "/do-lazy-state",
        "waiting",
    )
    .await;
    hang_up(waiting).await;
    wait_for_text(
        &server,
        "the hang-up to end the first request",
        "/do-lazy-state",
        "aborted",
    )
    .await;

    let (status, body) =
        get_within_budget(&reqwest::Client::new(), &server.url("/do-lazy-init")).await;
    assert!(status.is_success(), "{status} {body}");
    assert_eq!(body, "ready");
    assert!(
        started.elapsed() >= Duration::from_millis(1400),
        "the readiness timer fired early, after {:?}",
        started.elapsed()
    );
}

/// The handlers a rejected wait runs, when the client hangs up, run inside
/// the turn that ends the event. They must not write storage or start work.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_ended_by_a_hang_up_writes_and_starts_nothing_while_it_unwinds() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_HANDLER_BUDGET_S", "3"),
        ],
    )
    .await;
    let waiting = start_waiting(&server, "/do-guarded");
    wait_for_text(
        &server,
        "the handler to start",
        "/do-guarded-entered",
        "entered",
    )
    .await;
    hang_up(waiting).await;
    // The outcome is written by the handler's catch block, after the hang-up.
    wait_until(
        "the catch block to run",
        Duration::from_secs(10),
        || async {
            let (_, body) =
                get_within_budget(&reqwest::Client::new(), &server.url("/do-guarded-outcome"))
                    .await;
            body.contains("\"ended\"").then_some(())
        },
    )
    .await;

    let (status, body) =
        get_within_budget(&reqwest::Client::new(), &server.url("/do-guarded-outcome")).await;
    assert!(status.is_success(), "{status} {body}");
    let outcome: Value = serde_json::from_str(&body).expect("outcome json");
    let reason = "The client has disconnected";
    assert_eq!(outcome["ended"], reason, "{body}");
    assert_eq!(outcome["write"], reason, "{body}");
    assert_eq!(outcome["fetch"], reason, "{body}");
    assert_eq!(outcome["rows"], 0, "{body}");
}

/// A continuation of an ended event keeps its context id after the context
/// itself is dropped, and must still be refused when it runs later.
#[tokio::test(flavor = "multi_thread")]
async fn a_continuation_that_outlives_its_ended_events_context_cannot_write() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_HANDLER_BUDGET_S", "3"),
        ],
    )
    .await;
    let waiting = start_waiting(&server, "/do-late-write");
    wait_for_text(&server, "the handler to start", "/do-lw-entered", "entered").await;
    hang_up(waiting).await;
    wait_for_text(
        &server,
        "the hang-up to reach the handler",
        "/do-late-aborted",
        "aborted",
    )
    .await;
    // Long enough for the ended event's context to be dropped.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let (status, body) =
        get_within_budget(&reqwest::Client::new(), &server.url("/do-late-release")).await;
    assert!(status.is_success(), "{status} {body}");
    let outcome: Value = serde_json::from_str(&body).expect("outcome json");
    assert_eq!(
        outcome["write"], "The client has disconnected",
        "the late write was not refused: {body}"
    );
    assert_eq!(outcome["rows"], 0, "{body}");
}

/// A continuation of an event that completed normally keeps its context id
/// after the context is dropped. It is not an ended event, so it still writes.
#[tokio::test(flavor = "multi_thread")]
async fn a_continuation_of_a_completed_event_can_still_write_after_its_context_is_dropped() {
    let server = Server::start("retire", &[("CELLD_OPERATOR_TOKEN", TOKEN)]).await;
    assert_eq!(server.get_text("/do-orphan").await, "started");
    // Long enough for the completed event's context to be dropped.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (status, body) =
        get_within_budget(&reqwest::Client::new(), &server.url("/do-orphan-release")).await;
    assert!(status.is_success(), "{status} {body}");
    let outcome: Value = serde_json::from_str(&body).expect("outcome json");
    assert_eq!(outcome["write"], "written", "{body}");
    assert_eq!(outcome["rows"], 1, "{body}");
}

/// Storage work a leftover timer starts after the handler returned either
/// completes or leaves nothing behind when its object is moved to the new
/// deployment mid-way: a transaction is never half written.
#[tokio::test(flavor = "multi_thread")]
async fn background_storage_work_after_the_handler_returns_completes_or_leaves_nothing() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_RETIRE_DEADLINE_S", DEADLINE_S),
            ("CELLD_DEPLOY_MAX_AGE_S", MAX_AGE_S),
            ("CELLD_HANDLER_BUDGET_S", "1"),
        ],
    )
    .await;
    assert_eq!(server.get_text("/do-late").await, "started");
    // Only a transaction that began can be cut off half way.
    wait_until(
        "the leftover timer to enter its transaction",
        Duration::from_secs(10),
        || async { (server.get_text("/do-late-entered").await == "entered").then_some(()) },
    )
    .await;
    redeploy(&server).await;
    wait_until(
        "the superseded generation to be freed",
        Duration::from_secs(60),
        || async {
            let state = state(&server).await;
            state["deployment"]["draining"]
                .as_array()
                .is_some_and(Vec::is_empty)
                .then_some(())
        },
    )
    .await;
    let (status, keys) =
        get_within_budget(&reqwest::Client::new(), &server.url("/do-late-keys")).await;
    assert!(status.is_success(), "{status} {keys}");
    // Entering the transaction is what the wait above proves; what remains
    // is that the move never leaves half of it.
    assert!(
        keys.is_empty() || keys == "late,late2",
        "half a transaction: {keys}"
    );
}

/// An event ended inside an open transaction is unwound by a rejection, and
/// the rollback that follows must not be refused as new storage work: the
/// object would be taken for broken and aborted.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_ended_inside_a_transaction_rolls_it_back_without_aborting_the_object() {
    let server = Server::start(
        "retire",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_RETIRE_DEADLINE_S", "30"),
            ("CELLD_DEPLOY_MAX_AGE_S", MAX_AGE_S),
            ("CELLD_HANDLER_BUDGET_S", "20"),
        ],
    )
    .await;
    let client = reqwest::Client::new();
    let running = {
        let (client, url) = (client.clone(), server.url("/do-tx-hold"));
        tokio::spawn(async move { client.get(url).send().await.expect("get") })
    };
    wait_until(
        "the request to open its transaction",
        Duration::from_secs(10),
        || async { (server.get_text("/do-tx-entered").await == "entered").then_some(()) },
    )
    .await;
    redeploy(&server).await;

    let ended = running.await.expect("request task");
    let body = ended.text().await.expect("body");
    assert!(body.contains("Durable Object was moved"), "{body}");
    assert!(
        !server.log_text().contains("transaction rollback failed"),
        "the rollback was refused and the object aborted"
    );
    let (status, value) = get_within_budget(&client, &server.url("/do-tx-value")).await;
    assert!(status.is_success(), "{status} {value}");
    assert_eq!(value, "none", "the open transaction was committed");
}

/// A stateless Worker has no continuation id to look up. When its client
/// hangs up, the catch block its rejected wait runs must not write through D1.
/// D1 is a cell behind a stub call, so it is `adopt` that refuses the call
/// of the ended event; the token-less storage guard is never reached.
#[tokio::test(flavor = "multi_thread")]
async fn a_stateless_worker_ended_by_a_hang_up_cannot_write_to_d1_while_it_unwinds() {
    let mut vars = vec![
        ("CELLD_OPERATOR_TOKEN", TOKEN),
        ("CELLD_HANDLER_BUDGET_S", "3"),
    ];
    vars.extend_from_slice(ONE_ISOLATE);
    let server = Server::start("retire", &vars).await;
    let waiting = start_waiting(&server, "/d1-guarded");
    wait_for_text(&server, "the handler to start", "/d1-state", "waiting").await;
    hang_up(waiting).await;
    wait_until(
        "the catch block to run",
        Duration::from_secs(10),
        || async {
            let (_, body) =
                get_within_budget(&reqwest::Client::new(), &server.url("/d1-outcome")).await;
            body.contains("\"ended\"").then_some(())
        },
    )
    .await;
    let (status, body) =
        get_within_budget(&reqwest::Client::new(), &server.url("/d1-outcome")).await;
    assert!(status.is_success(), "{status} {body}");
    let outcome: Value = serde_json::from_str(&body).expect("outcome json");
    assert!(
        outcome["write"]
            .as_str()
            .is_some_and(|reason| reason.ends_with("The client has disconnected")),
        "{body}"
    );
    assert_eq!(outcome["rows"], 0, "{body}");
}
