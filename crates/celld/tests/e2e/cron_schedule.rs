//! A cron schedule is armed again when its arm failed, and disarmed when a
//! deployment removes it.
//!
//! A cron cell has no client to wake it, so the node arms it after boot and
//! after every adoption. A deployment that lands while the node cannot
//! activate the cell still runs `scheduled()` once the node can, with no
//! further deployment, and a deployment that drops `triggers.crons` takes the
//! old schedule's alarm with it.

#![allow(clippy::disallowed_methods)]

use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use celld::deploy::{Options, VarOverrides};

use super::harness::{host_runtime, wait_until, Server};

const TOKEN: &str = "cron-schedule-token";

/// Deploy a variant of the project into the node's store as the serving
/// version, and ask the node to adopt it, as a deployment would. The variant is
/// built from a copy, because the dev server restarts itself when its own
/// project changes.
async fn redeploy(server: &Server, edit: impl FnOnce(&mut Value)) {
    host_runtime();
    let directory = tempfile::tempdir().expect("temp dir");
    for file in ["wrangler.json", "index.js"] {
        std::fs::copy(server.project_dir().join(file), directory.path().join(file))
            .expect("copy a project file");
    }
    let path = directory.path().join("wrangler.json");
    let mut wrangler: Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("read wrangler.json"))
            .expect("parse wrangler.json");
    edit(&mut wrangler);
    std::fs::write(&path, wrangler.to_string()).expect("write wrangler.json");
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
    .expect("build the deployment");
    let bucket =
        celld::dev::open_local_bucket(&server.project_dir().join(".celld/dev/objects.sqlite3"))
            .expect("open the dev store");
    celld::deploy::write(&bucket, &built, celld::deploy::Selection::Primary)
        .await
        .expect("deploy");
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

fn count(server: &Server, needle: &str) -> usize {
    server.log_text().matches(needle).count()
}

/// A request the Worker never answers, and the connection that carries it.
async fn hold(server: &Server) -> TcpStream {
    let addr = server
        .url("/")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let mut stream = TcpStream::connect(&addr).await.expect("connect");
    stream
        .write_all(b"GET /hold HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .expect("write the request");
    stream
}

#[tokio::test]
async fn a_failed_cron_arm_is_retried_once_the_cell_can_activate() {
    let server = Server::start(
        "cron-rearm",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            // One resident cell: the held request owns it.
            ("CELLD_MAX_RESIDENT_CELLS", "1"),
            // Each failed arm attempt waits out one operation deadline.
            ("CELLD_OPERATION_DEADLINE_MS", "2000"),
            ("CELLD_DEPLOY_POLL_S", "1"),
        ],
    )
    .await;

    // Occupy the only resident slot. Dropping the connection frees it.
    let held = hold(&server).await;
    wait_until("the held cell to run", Duration::from_secs(60), || async {
        (count(&server, "cron-rearm: holding the resident slot") > 0).then_some(())
    })
    .await;

    redeploy(&server, |wrangler| {
        wrangler["triggers"] = json!({ "crons": ["* * * * *"] });
    })
    .await;
    wait_until(
        "the cron arm to give up",
        Duration::from_secs(120),
        || async { (count(&server, "cron schedule not ") > 0).then_some(()) },
    )
    .await;
    // Nothing is redeployed from here on: a retry can only come from the
    // pointer watcher asking again on a round that found no change.
    let adoptions = count(&server, "deployment_adopted");
    drop(held);

    // The slot is free and the pointer is unchanged. A `* * * * *` schedule
    // owes a run within the next minute once it is armed.
    let started = Instant::now();
    while count(&server, "cron-rearm: scheduled ran for * * * * *") == 0 {
        assert_eq!(
            count(&server, "deployment_adopted"),
            adoptions,
            "the schedule must be armed again without another deployment"
        );
        assert!(
            started.elapsed() < Duration::from_secs(180),
            "scheduled() never ran after the failed arm: the schedule stayed silent"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn dropping_triggers_crons_disarms_the_schedule() {
    let server = Server::start(
        "cron-disarm",
        &[
            ("CELLD_OPERATOR_TOKEN", TOKEN),
            ("CELLD_WAKER_TICK_MS", "2000"),
        ],
    )
    .await;
    let ran = "cron-disarm: scheduled ran for * * * * *";
    // The schedule is armed on boot, and a `* * * * *` occurrence is at most a
    // minute away, so one run proves the alarm is live.
    wait_until("the schedule to fire", Duration::from_secs(120), || async {
        (count(&server, ran) > 0).then_some(())
    })
    .await;

    redeploy(&server, |wrangler| {
        wrangler
            .as_object_mut()
            .expect("a wrangler object")
            .remove("triggers");
    })
    .await;
    // The adoption waits for the disarm, so the removed schedule is gone
    // before the new generation serves.
    wait_until(
        "the removed schedule to be disarmed",
        Duration::from_secs(60),
        || async { (count(&server, "cron schedule disarmed") > 0).then_some(()) },
    )
    .await;

    // The class is gone, so the cell cannot start anywhere. One failure is
    // expected, when the flip moves the cell or the first overdue scan finds
    // it. What must not happen is the waker hinting, again and again, a cell
    // that no node can run, or the old schedule firing.
    let failed = "no Worker exports Durable Object class .cron";
    wait_until(
        "the retired class to fail to start",
        Duration::from_secs(75),
        || async { (count(&server, failed) > 0).then_some(()) },
    )
    .await;
    let failures = count(&server, failed);
    let runs = count(&server, ran);
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(10) {
        assert_eq!(
            count(&server, ran),
            runs,
            "scheduled() must stop once `triggers.crons` is removed"
        );
        assert_eq!(
            count(&server, failed),
            failures,
            "a retired `.cron` cell must not be started again by its wake entry"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
