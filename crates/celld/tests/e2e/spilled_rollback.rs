// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A transaction that spilled into the write-ahead log and rolled back leaves
//! frames that no commit follows. The handoff snapshot of the cell must still
//! be taken, so that an idle eviction and a graceful stop hand the cell over
//! instead of failing and trying again.

// The test reads the state of a running server from the outside, so it is not
// part of the execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use super::harness::Server;

fn files(directory: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            files(&path, found);
        } else {
            found.push(path);
        }
    }
}

/// The length of the log of every running cell, in the order of their paths.
fn log_lengths(project: &Path) -> Vec<u64> {
    let mut found = Vec::new();
    files(&project.join(".celld/dev/runtime"), &mut found);
    found.retain(|path| path.to_string_lossy().ends_with("db.sqlite-wal"));
    found.sort();
    found
        .iter()
        .map(|path| std::fs::metadata(path).expect("the log").len())
        .collect()
}

fn forget_local_state(project: &Path) {
    let runtime = project.join(".celld/dev/runtime");
    let _ = std::fs::remove_file(runtime.join(".clean-reload.json"));
    for entry in std::fs::read_dir(&runtime).unwrap().flatten() {
        if entry.path().is_dir() {
            std::fs::remove_dir_all(entry.path()).unwrap();
        }
    }
}

fn count(text: &str, needle: &str) -> usize {
    text.lines().filter(|line| line.contains(needle)).count()
}

/// Twenty small rows, each proven by itself: more objects than a chain may
/// hold for the handoff to go without a snapshot.
async fn fill(server: &Server, object: u32) -> Vec<String> {
    let mut rows = Vec::new();
    for id in 1..=20 {
        assert_eq!(
            server.get_text(&format!("/put?o={object}&id={id}")).await,
            "ok"
        );
        rows.push(id.to_string());
    }
    rows
}

async fn spill(server: &Server, object: u32) {
    let before: u64 = log_lengths(server.project()).iter().sum();
    assert_eq!(
        server.get_text(&format!("/spill?o={object}&kb=9000")).await,
        "ok"
    );
    let after: u64 = log_lengths(server.project()).iter().sum();
    assert!(
        after > before + 100 * 4096,
        "the transaction did not spill into the log: {before} -> {after}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cell_with_a_rolled_back_spill_is_handed_over_by_its_eviction_and_by_a_stop() {
    let mut server = Server::start("capture-workload", &[("CELLD_IDLE_EVICT_S", "3")]).await;
    let rows = fill(&server, 0).await;

    // The first cell is idle after it, and is evicted: long enough for several
    // attempts.
    spill(&server, 0).await;
    tokio::time::sleep(Duration::from_secs(25)).await;
    let text = server.log_text();
    let (snapshots, failures) = (
        count(&text, "ltx_handoff_snapshot"),
        count(&text, "create handoff snapshot"),
    );
    eprintln!("idle: {snapshots} handoff snapshots, {failures} failed attempts");

    // The second is resident when the node is asked to stop, and the stop
    // hands it over without waiting for a deadline. It is a cell of its own, so
    // that its log is the one that ends in the spill.
    let rows_too = fill(&server, 1).await;
    spill(&server, 1).await;
    let stopping = Instant::now();
    server.stop();
    let stopped = stopping.elapsed();
    let text = server.log_text();
    let (snapshots_after, failures_after) = (
        count(&text, "ltx_handoff_snapshot"),
        count(&text, "create handoff snapshot"),
    );
    eprintln!(
        "stop: {stopped:?}, {snapshots_after} handoff snapshots, {failures_after} failed attempts"
    );

    // Nothing acknowledged is lost, whichever way the stop went: the rows are
    // read back from the bucket alone.
    server.restart_after(forget_local_state).await;
    assert_eq!(server.get_text("/?o=0").await, rows.join(","));
    assert_eq!(server.get_text("/?o=1").await, rows_too.join(","));

    assert_eq!(failures_after, 0, "{failures_after} failed attempts");
    assert!(snapshots >= 1, "the idle eviction took no snapshot");
    assert!(
        stopped < Duration::from_secs(5),
        "the stop took {stopped:?}"
    );
}
