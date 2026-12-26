//! A cron schedule survives nodes that disagree about it.
//!
//! The reserved cron cell is one cell for the whole fleet, and each node
//! decides alone whether it has armed it. A node that has not seen a deployment
//! yet, or that saw one that the bucket no longer names, must not take a live
//! schedule away from the nodes that serve it.
//!
//! Needs a real S3-compatible bucket, like the other fleet tests: without
//! `CELLD_STORE_CONTRACT_BUCKET` each test passes after saying it was skipped.

// The tests supervise real node processes, outside the execution boundary the
// disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use futures_util::FutureExt as _;

use super::harness::{fixture_dir, wait_until};
use super::lazy_birth_fleet::{Fleet, Node, TOKEN};

const FIXTURE: &str = "cron-fleet";
const EVERY_MINUTE: &str = "* * * * *";

/// Every node polls the pointer once an hour, so a node adopts a deployment
/// when the test asks it to; the waker scans every few seconds; and an arm is
/// repeated every few seconds.
const ENV: &[(&str, &str)] = &[
    ("CELLD_WAKER_TICK_MS", "3000"),
    ("CELLD_DEPLOY_POLL_S", "3600"),
    ("CELLD_CRON_REFRESH_S", "10"),
];

/// Deploy the fixture to the fleet's bucket with `crons`, and `tag` in its code
/// so that a different tag is a different version.
fn deploy(fleet: &Fleet, crons: &[&str], tag: &str) {
    let directory = tempfile::tempdir().expect("temp dir");
    copy(&fixture_dir(FIXTURE), directory.path());
    let code = std::fs::read_to_string(directory.path().join("index.js")).expect("read index.js");
    std::fs::write(
        directory.path().join("index.js"),
        code.replace("\"v1\"", &format!("\"{tag}\"")),
    )
    .expect("write index.js");
    if !crons.is_empty() {
        let path = directory.path().join("wrangler.json");
        let mut wrangler: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read wrangler.json"))
                .expect("parse wrangler.json");
        wrangler["triggers"] = serde_json::json!({ "crons": crons });
        std::fs::write(&path, wrangler.to_string()).expect("write wrangler.json");
    }
    let store = std::env::var("AWS_ENDPOINT_URL").expect("AWS_ENDPOINT_URL names the store");
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into());
    let output = Command::new(env!("CARGO_BIN_EXE_celld"))
        .arg("deploy")
        .arg(directory.path())
        .args(["--bucket", &fleet.spec, "--endpoint", &store])
        .args(["--region", &region])
        .env("CELLD_CONFIG_DIR", fleet.home.path().join("deploy"))
        .current_dir(fleet.home.path())
        .output()
        .expect("run celld deploy");
    assert!(
        output.status.success(),
        "celld deploy failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn copy(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).expect("read the fixture") {
        let entry = entry.expect("a fixture entry");
        std::fs::copy(entry.path(), to.join(entry.file_name())).expect("copy a fixture file");
    }
}

/// Ask a node to adopt what the pointer names now.
async fn reload(fleet: &Fleet, node: usize) {
    let answer = fleet
        .client
        .post(format!("{}/reload", fleet.nodes[node].internal))
        .bearer_auth(TOKEN)
        .send()
        .await
        .expect("reload");
    assert!(answer.status().is_success(), "{:?}", answer.text().await);
}

fn ticks(fleet: &Fleet, node: usize) -> usize {
    fleet.nodes[node].log().matches("TICK ").count()
}

/// The node that ran the schedule most, among `nodes`.
fn owner_of(fleet: &Fleet, nodes: &[usize]) -> usize {
    *nodes
        .iter()
        .max_by_key(|node| ticks(fleet, **node))
        .expect("a node")
}

/// Stop the nodes and delete the run's objects, then give back what `outcome`
/// held: an assertion that failed in the scenario still fails the test.
async fn finish(mut fleet: Fleet, outcome: std::thread::Result<()>) {
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// A deployment that only adds a schedule keeps its version, so a node that
/// does not reload keeps the manifest without it. When the owner dies, that node
/// is the one that finds the cell dormant and cannot start it. It must leave
/// the cell's wake entries alone, because they are the only way back to the
/// schedule for the nodes that serve it, and it leaves for good afterwards.
#[tokio::test]
async fn a_node_behind_on_the_manifest_does_not_retire_a_live_schedule() {
    // The node that starts first is the one the fleet elects to wake cells.
    let Some(mut fleet) = Fleet::start(FIXTURE, 1, ENV).await else {
        return;
    };
    tokio::time::sleep(Duration::from_secs(4)).await;
    for index in 1..3 {
        let node = Node::spawn(fleet.home.path(), index, &fleet.spec, &fleet.endpoint, ENV);
        node.wait_ready(&fleet.client).await;
        fleet.nodes.push(node);
    }
    let outcome = std::panic::AssertUnwindSafe(behind_on_the_manifest(&mut fleet))
        .catch_unwind()
        .await;
    finish(fleet, outcome).await;
}

async fn behind_on_the_manifest(fleet: &mut Fleet) {
    {
        deploy(fleet, &[EVERY_MINUTE], "v1");
        reload(fleet, 1).await;
        reload(fleet, 2).await;
        wait_until("the first tick", Duration::from_secs(150), || async {
            (ticks(fleet, 1) + ticks(fleet, 2) > 0).then_some(())
        })
        .await;
        let owner = owner_of(fleet, &[1, 2]);
        let survivor = if owner == 1 { 2 } else { 1 };
        fleet.nodes[owner].kill();

        // Node 0 serves the manifest without the schedule: it tries the cell and
        // cannot start it.
        wait_until(
            "the node that is behind to try the cell",
            Duration::from_secs(180),
            || async {
                fleet.nodes[0]
                    .log()
                    .contains("no Worker exports")
                    .then_some(())
            },
        )
        .await;
        fleet.nodes[0].stop();
        let before = ticks(fleet, survivor);

        wait_until(
            "the survivor to run the schedule after the node that was behind left",
            Duration::from_secs(240),
            || async { (ticks(fleet, survivor) > before).then_some(()) },
        )
        .await;
    }
}

/// A node that serves a deployment without the schedule disarms the cell of the
/// whole fleet. If the deployment is rolled back to one that has it before the
/// other nodes poll, none of them sees a change, and the node that disarmed
/// leaves: the schedule must still run again.
#[tokio::test]
async fn a_schedule_disarmed_by_a_rolled_back_deployment_is_armed_again() {
    let Some(fleet) = Fleet::start(FIXTURE, 2, ENV).await else {
        return;
    };
    let mut fleet = fleet;
    let outcome = std::panic::AssertUnwindSafe(rolled_back(&mut fleet))
        .catch_unwind()
        .await;
    finish(fleet, outcome).await;
}

async fn rolled_back(fleet: &mut Fleet) {
    {
        deploy(fleet, &[EVERY_MINUTE], "v1");
        reload(fleet, 0).await;
        reload(fleet, 1).await;
        wait_until("the first tick", Duration::from_secs(150), || async {
            (ticks(fleet, 0) + ticks(fleet, 1) > 0).then_some(())
        })
        .await;

        // Node 0 adopts a version without the schedule and disarms it, and the
        // pointer goes back to the version with it before node 1 looks.
        deploy(fleet, &[], "v2");
        reload(fleet, 0).await;
        deploy(fleet, &[EVERY_MINUTE], "v1");
        fleet.nodes[0].stop();
        let before = ticks(fleet, 1);
        let started = Instant::now();

        wait_until(
            "the schedule to run again on the node that never saw the removal",
            Duration::from_secs(240),
            || async { (ticks(fleet, 1) > before).then_some(()) },
        )
        .await;
        assert!(started.elapsed() < Duration::from_secs(240));
    }
}
