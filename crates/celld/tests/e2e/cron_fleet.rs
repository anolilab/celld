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

/// The nodes that serve the schedule in the scenario of a node that is behind do
/// not repeat their arm. One that does arms the cell of a dead owner within
/// seconds and starts it, and is then the first to find it, so the node that is
/// behind never tries; and that arm would also publish again the entries that
/// the scenario is about to see deleted.
const SERVING: &[(&str, &str)] = &[
    ("CELLD_WAKER_TICK_MS", "3000"),
    ("CELLD_DEPLOY_POLL_S", "3600"),
    ("CELLD_CRON_REFRESH_S", "3600"),
];

/// Deploy the fixture to the fleet's bucket with `crons`, and `tag` in its code
/// so that a different tag is a different version.
fn deploy(fleet: &Fleet, crons: &[&str], tag: &str) {
    deploy_as(fleet, "cron-fleet", crons, tag, false);
}

/// [`deploy`] under another script name, which becomes the primary when
/// `primary` is set.
fn deploy_as(fleet: &Fleet, name: &str, crons: &[&str], tag: &str, primary: bool) {
    let directory = tempfile::tempdir().expect("temp dir");
    copy(&fixture_dir(FIXTURE), directory.path());
    let code = std::fs::read_to_string(directory.path().join("index.js")).expect("read index.js");
    std::fs::write(
        directory.path().join("index.js"),
        code.replace("\"v1\"", &format!("\"{tag}\"")),
    )
    .expect("write index.js");
    let path = directory.path().join("wrangler.json");
    let mut wrangler: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("read wrangler.json"))
            .expect("parse wrangler.json");
    wrangler["name"] = serde_json::json!(name);
    if !crons.is_empty() {
        wrangler["triggers"] = serde_json::json!({ "crons": crons });
    }
    std::fs::write(&path, wrangler.to_string()).expect("write wrangler.json");
    let store = std::env::var("AWS_ENDPOINT_URL").expect("AWS_ENDPOINT_URL names the store");
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into());
    let output = Command::new(env!("CARGO_BIN_EXE_celld"))
        .arg("deploy")
        .arg(directory.path())
        .args(["--bucket", &fleet.spec, "--endpoint", &store])
        .args(["--region", &region])
        .args(primary.then_some("--primary"))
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
/// schedule for the nodes that serve it, and it leaves for good afterwards. The
/// nodes that serve the schedule do not arm it again meanwhile, so the node that
/// is behind is the only one that finds the cell, and the entries are all that
/// brings the schedule back.
#[tokio::test]
async fn a_node_behind_on_the_manifest_does_not_retire_a_live_schedule() {
    // The node that starts first is the one the fleet elects to wake cells.
    let Some(mut fleet) = Fleet::start(FIXTURE, 1, ENV).await else {
        return;
    };
    tokio::time::sleep(Duration::from_secs(4)).await;
    for index in 1..3 {
        let node = Node::spawn(
            fleet.home.path(),
            index,
            &fleet.spec,
            &fleet.endpoint,
            SERVING,
        );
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

/// The occurrences the nodes ran, one entry for each run.
fn occurrences(fleet: &Fleet) -> Vec<u64> {
    let mut found = Vec::new();
    for node in &fleet.nodes {
        for line in node.log().lines() {
            if let Some((_, rest)) = line.split_once("TICK ") {
                if let Some(time) = rest.split_whitespace().last() {
                    found.extend(time.parse::<u64>());
                }
            }
        }
    }
    found.sort_unstable();
    found
}

/// A primary script that is renamed while its node is down leaves the reserved
/// cell of the old name armed. The node that starts again arms the new cell and
/// never saw the old one, and the old cell wakes under the new script's
/// schedule: each tick would run twice.
#[tokio::test]
async fn a_primary_renamed_while_its_node_was_down_runs_each_tick_once() {
    let Some(mut fleet) = Fleet::start(FIXTURE, 1, ENV).await else {
        return;
    };
    let outcome = std::panic::AssertUnwindSafe(renamed_while_down(&mut fleet))
        .catch_unwind()
        .await;
    finish(fleet, outcome).await;
}

async fn renamed_while_down(fleet: &mut Fleet) {
    deploy(fleet, &[EVERY_MINUTE], "v1");
    reload(fleet, 0).await;
    wait_until("the first tick", Duration::from_secs(150), || async {
        (ticks(fleet, 0) > 0).then_some(())
    })
    .await;

    // The node goes down, and the script is deployed again under another name
    // as the primary. The old cell keeps its alarm.
    fleet.nodes[0].stop();
    deploy_as(fleet, "cron-renamed", &[EVERY_MINUTE], "v1", true);
    let node = Node::spawn(fleet.home.path(), 0, &fleet.spec, &fleet.endpoint, ENV);
    node.wait_ready(&fleet.client).await;
    fleet.nodes[0] = node;
    let restarted = occurrences(fleet).len();

    // Three occurrences after the start, the first of which may fall before the
    // old cell is disarmed: none of the later ones may run twice.
    let deadline = Instant::now() + Duration::from_secs(240);
    loop {
        let mut times = occurrences(fleet);
        times.dedup();
        if times.len() >= restarted + 3 {
            break;
        }
        if Instant::now() > deadline {
            let log = fleet.nodes[0].log();
            let tail: Vec<&str> = log
                .lines()
                .filter(|line| {
                    line.contains("cron") || line.contains("TICK") || line.contains("ERROR")
                })
                .collect();
            panic!(
                "{} occurrences after the restart, {restarted} before: {:#?}",
                times.len() - restarted,
                &tail[tail.len().saturating_sub(40)..]
            );
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let times = occurrences(fleet);
    let later: Vec<u64> = times.iter().skip(restarted + 1).copied().collect();
    let mut once = later.clone();
    once.dedup();
    assert_eq!(later, once, "an occurrence ran twice: {times:?}");
}

/// A sweep takes a while, because each disarm can activate a cell. The pointer can
/// go back to a script whose cell the sweep has not reached yet: that schedule is
/// live again, and the nodes that armed it trust the arm for minutes.
#[tokio::test]
async fn a_rollback_during_the_sweep_keeps_the_schedule_it_puts_back() {
    let env = &ENV[..2];
    let Some(mut fleet) = Fleet::start(FIXTURE, 1, env).await else {
        return;
    };
    let outcome = std::panic::AssertUnwindSafe(async {
        deploy(&fleet, &[EVERY_MINUTE], "v1");
        reload(&fleet, 0).await;
        // Cells of scripts that are long gone, which sort before `cron-fleet`.
        for n in 0..40 {
            put_alarm(&fleet, &format!(".cron:a{n:04}")).await;
        }
        deploy_as(&fleet, "cron-renamed", &[EVERY_MINUTE], "v1", true);
        reload(&fleet, 0).await;
        let node = Node::spawn(fleet.home.path(), 1, &fleet.spec, &fleet.endpoint, env);
        node.wait_ready(&fleet.client).await;
        fleet.nodes.push(node);
        wait_until("the sweep to start", Duration::from_secs(60), || async {
            fleet.nodes[1]
                .log()
                .contains("cron schedule of another script disarmed")
                .then_some(())
        })
        .await;
        deploy_as(&fleet, "cron-fleet", &[EVERY_MINUTE], "v1", true);
        reload(&fleet, 0).await;
        reload(&fleet, 1).await;
        let before = occurrences(&fleet).len();
        wait_until("two ticks", Duration::from_secs(150), || async {
            (occurrences(&fleet).len() >= before + 2).then_some(())
        })
        .await;
    })
    .catch_unwind()
    .await;
    finish(fleet, outcome).await;
}

/// A cell of a script that is gone, and a wake entry that names it, far in the
/// future: the cell has an alarm.
async fn put_alarm(fleet: &Fleet, cell: &str) {
    fleet
        .bucket
        .put(&format!("cells/{cell}/old"), b"x".to_vec())
        .await
        .expect("put a cell");
    fleet
        .bucket
        .put(
            &format!("wake/entries/2099-01-01T00:00/{cell}/0000000000000001-0000000000000001"),
            b"x".to_vec(),
        )
        .await
        .expect("put a wake entry");
}

/// Every start would visit every cell of a script that is gone, and activate it.
/// Only a cell with a wake entry has an alarm that a disarm removes.
#[tokio::test]
async fn a_sweep_visits_the_cells_that_have_an_alarm_and_no_others() {
    let env = &ENV[..2];
    let Some(mut fleet) = Fleet::start(FIXTURE, 1, env).await else {
        return;
    };
    let outcome = std::panic::AssertUnwindSafe(async {
        deploy(&fleet, &[EVERY_MINUTE], "v1");
        reload(&fleet, 0).await;
        fleet
            .bucket
            .put("cells/.cron:quiet/old", b"x".to_vec())
            .await
            .expect("put a cell with no alarm");
        put_alarm(&fleet, ".cron:loud").await;
        let node = Node::spawn(fleet.home.path(), 1, &fleet.spec, &fleet.endpoint, env);
        node.wait_ready(&fleet.client).await;
        fleet.nodes.push(node);
        wait_until(
            "the sweep to visit the cell",
            Duration::from_secs(60),
            || async {
                fleet.nodes[1]
                    .log()
                    .contains("cron schedule of another script disarmed cell=\".cron:loud\"")
                    .then_some(())
            },
        )
        .await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let log = fleet.nodes[1].log();
        // One call lists the cells, one page of wake entries names the one that
        // has an alarm.
        assert!(
            log.contains("cron cells of other scripts to sweep cells=1 lists=2"),
            "{}",
            log.lines()
                .filter(|line| line.contains("cron cells of other scripts"))
                .collect::<Vec<_>>()
                .join("\n")
        );
        assert!(
            !log.contains(".cron:quiet"),
            "a cell with no alarm was visited: {}",
            log.lines()
                .filter(|line| line.contains(".cron:quiet"))
                .collect::<Vec<_>>()
                .join("\n")
        );
    })
    .catch_unwind()
    .await;
    finish(fleet, outcome).await;
}

/// Nearly every fleet has one script with a schedule, and a node that starts in it
/// has nothing to sweep: it lists the cron cells in one call and reads no wake
/// entry, however many alarms the fleet holds.
#[tokio::test]
async fn a_node_with_no_other_cron_cell_reads_no_wake_entry() {
    let Some(fleet) = Fleet::start(FIXTURE, 1, ENV).await else {
        return;
    };
    let outcome = std::panic::AssertUnwindSafe(async {
        deploy(&fleet, &[EVERY_MINUTE], "v1");
        reload(&fleet, 0).await;
        wait_until("the sweep to plan", Duration::from_secs(60), || async {
            fleet.nodes[0]
                .log()
                .contains("cron cells of other scripts to sweep")
                .then_some(())
        })
        .await;
        let log = fleet.nodes[0].log();
        assert!(
            log.contains("cron cells of other scripts to sweep cells=0 lists=1"),
            "{}",
            log.lines()
                .filter(|line| line.contains("cron cells of other scripts"))
                .collect::<Vec<_>>()
                .join("\n")
        );
    })
    .catch_unwind()
    .await;
    finish(fleet, outcome).await;
}
