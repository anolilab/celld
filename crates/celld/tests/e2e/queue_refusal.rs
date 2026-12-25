//! A Queue batch that a full consumer isolate refuses is not a delivery: the
//! handler never ran, so the broker releases the lease without spending an
//! attempt. A handler that throws still spends one, and a refusal that lasts is
//! charged as a failed delivery after a bound, so a message reaches its
//! dead-letter queue instead of cycling until retention deletes it.
//!
//! The fixture keeps buffers in module scope on the one warm isolate the pool
//! reuses, so the next dispatch does not fit the isolate's `ArrayBuffer`
//! budget. The queue is read through the operator's `peek`.

#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use serde_json::{json, Value};

use super::harness::{wait_until, Server};

/// The isolate budget. `/fill` keeps 60 MiB of it, which leaves 4 MiB for
/// everything else: one 120,000-byte message fits and a batch of 40 does not.
const ENV: &[(&str, &str)] = &[
    ("CELLD_MAX_STATELESS_ISOLATES", "1"),
    ("CELLD_V8_HEAP_LIMIT_MB", "64"),
    ("CELLD_V8_EXTERNAL_LIMIT_MB", "64"),
];
const FILL_MIB: usize = 60;
const BATCH: usize = 40;
const MESSAGE_BYTES: u64 = 120_000;

async fn fill(server: &Server) {
    for _ in 0..FILL_MIB {
        let _: Value = server.get_json("/fill?mib=1").await;
    }
}

/// The pool retires an idle isolate on its own schedule, and the next one has
/// room. Fill again when the isolate holds less than it was given.
async fn refill(server: &Server) {
    let held: Value = server.get_json("/held").await;
    if held["bytes"].as_u64().unwrap() < (FILL_MIB as u64) << 20 {
        fill(server).await;
    }
}

async fn send_batch(server: &Server) {
    let _: Value = server
        .get_json(&format!(
            "/send?queue=refuse-src&n={BATCH}&size={MESSAGE_BYTES}"
        ))
        .await;
}

/// The rows of a queue, as the operator sees them.
async fn rows(server: &Server, queue: &str) -> Vec<Value> {
    let (status, reply) = server
        .operator_call(
            &celld::js::queue_cell_scope(queue),
            &json!({ "op": "peek", "limit": 100 }),
        )
        .await;
    assert_eq!(status, 200, "peek {queue}: {reply}");
    reply["result"]["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

async fn deliveries(server: &Server, queue: &str) -> Vec<Value> {
    let all: Vec<Value> = server.get_json("/deliveries").await;
    all.into_iter().filter(|d| d["queue"] == queue).collect()
}

#[tokio::test]
async fn a_refused_batch_is_released_without_an_attempt_and_delivered_once_there_is_room() {
    let server = Server::start("queue-refusal", ENV).await;
    fill(&server).await;
    send_batch(&server).await;

    // The refused rows wait for a later visibility with no attempt spent. On
    // the old path the lease stays installed until it expires, which is
    // minutes away, and the expiry charges the attempt.
    wait_until(
        "the refused batch to be released",
        Duration::from_secs(90),
        || async {
            refill(&server).await;
            let rows = rows(&server, "refuse-src").await;
            let released = rows.len() == BATCH
                && rows
                    .iter()
                    .all(|row| row["state"] == "delayed" && row["attempts"] == 0);
            released.then_some(())
        },
    )
    .await;
    assert!(
        deliveries(&server, "refuse-src").await.is_empty(),
        "the handler ran for a refused batch"
    );

    // Room again: the batch is delivered once, on its first real attempt.
    assert_eq!(server.get_status("/free").await, 204);
    wait_until(
        "the batch to be delivered",
        Duration::from_secs(120),
        || async {
            let delivered = deliveries(&server, "refuse-src").await;
            (delivered.len() >= BATCH).then_some(delivered)
        },
    )
    .await;
    let delivered = deliveries(&server, "refuse-src").await;
    assert_eq!(delivered.len(), BATCH, "{delivered:?}");
    for delivery in &delivered {
        assert_eq!(delivery["attempts"], 1, "{delivery}");
        assert_eq!(delivery["size"], MESSAGE_BYTES, "{delivery}");
    }
    let metrics: Value = server.get_json("/metrics").await;
    assert_eq!(metrics["deadLetter"], 0, "a refusal was dead-lettered");
}

#[tokio::test]
async fn a_consumer_that_throws_still_spends_an_attempt() {
    let server = Server::start("queue-refusal", ENV).await;
    let _: Value = server.get_json("/send?queue=retry-src&n=1&size=32").await;
    wait_until("two deliveries", Duration::from_secs(120), || async {
        let delivered = deliveries(&server, "retry-src").await;
        (delivered.len() >= 2).then_some(())
    })
    .await;
    let mut attempts: Vec<u64> = deliveries(&server, "retry-src")
        .await
        .iter()
        .map(|d| d["attempts"].as_u64().unwrap())
        .collect();
    attempts.sort_unstable();
    assert_eq!(attempts, vec![1, 2]);
    wait_until("the dead-letter move", Duration::from_secs(120), || async {
        let metrics: Value = server.get_json("/metrics").await;
        (metrics["retryDeadLetter"] == 1).then_some(())
    })
    .await;
}

#[tokio::test]
async fn a_refusal_that_lasts_is_charged_and_the_batch_reaches_its_dead_letter_queue() {
    // Every isolate starts full, because the pool retires an idle one on its
    // own schedule and the next must be as full.
    let server = Server::start_with_files("queue-refusal", ENV, |project| {
        let worker = project.join("worker.js");
        let source = std::fs::read_to_string(&worker).expect("read the Worker");
        let source = source.replace(
            "const FILL_AT_LOAD_MIB = 0;",
            &format!("const FILL_AT_LOAD_MIB = {FILL_MIB};"),
        );
        std::fs::write(&worker, source).expect("write the Worker");
    })
    .await;
    send_batch(&server).await;

    // After a minute of refusals the broker stops releasing for free: the
    // attempt is spent, and with `max_retries: 0` the messages move to the
    // dead-letter queue, though the handler never ran.
    wait_until(
        "the batch to be dead-lettered",
        Duration::from_secs(240),
        || async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let metrics: Value = server.get_json("/metrics").await;
            (metrics["deadLetter"] == BATCH).then_some(())
        },
    )
    .await;
    assert!(
        deliveries(&server, "refuse-src").await.is_empty(),
        "the handler ran for a batch that never fit"
    );
}
