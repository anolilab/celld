//! The timers of a facet, as those of any object, outlive the event that made
//! them and run at their deadline.

use std::time::Duration;

use super::harness::{wait_until, Server};

async fn fires(kind: &str) {
    let server = Server::start("facet-timers", &[]).await;
    assert_eq!(server.get_text(&format!("/{kind}/arm")).await, "armed");
    wait_until("the listener to run", Duration::from_secs(20), || async {
        (server.get_text(&format!("/{kind}/fired")).await == "yes").then_some(())
    })
    .await;
}

#[tokio::test]
async fn a_timeout_listener_left_by_a_facet_of_the_scripts_own_class_runs() {
    fires("own").await;
}

#[tokio::test]
async fn a_timeout_listener_left_by_a_facet_a_worker_loader_loaded_runs() {
    fires("loaded").await;
}
