// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A task loop an object starts in its constructor, without keeping that event
//! alive, can be resumed by a later event: the continuation then makes a
//! subrequest and an input-gated storage write as the object's own work. This
//! pins that shape, so a regression in how woken work is attributed or retired
//! fails here instead of leaving the object waiting.

use std::time::Duration;

use serde_json::{json, Value};

use super::harness::{wait_until, Server};

#[tokio::test]
async fn a_constructor_task_loop_resumed_by_a_later_event_runs_to_its_end() {
    let server = Server::start("continuation-resume", &[]).await;
    let resolved: Value = server.get_json("/resolve").await;
    assert_eq!(resolved, json!({ "resolved": true }));

    let log = wait_until(
        "the task loop to finish",
        Duration::from_secs(20),
        || async {
            let log: Value = server.get_json("/log").await;
            // A failed step records one `error:` entry and stops, so it ends
            // the wait too, and the assertion below shows its message.
            log.as_array()
                .is_some_and(|steps| {
                    steps.len() >= 3
                        || steps.iter().any(|step| {
                            step.as_str().is_some_and(|step| step.starts_with("error:"))
                        })
                })
                .then_some(log)
        },
    )
    .await;
    assert_eq!(log, json!(["awaited", "called", "stored"]));
}
