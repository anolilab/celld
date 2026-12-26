// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! The write-ahead log of a cell that is running is damaged in place. Nothing
//! may then acknowledge a row on top of it, and no capture of the cell may
//! replace what the bucket holds by what SQLite still reads of the damaged log.

// The test edits the state of a running server from the outside, so it is not
// part of the execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::harness::Server;

const FRAME: u64 = 24 + 4096;
const HEADER: u64 = 32;
const ACKNOWLEDGED: [&str; 4] = ["a", "b", "c", "d"];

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

/// Zero the log of the running cell from `from_end` frames before its end on,
/// or cut it to half its length (`from_end` 0).
fn damage_log(project: &Path, from_end: u64) {
    let mut found = Vec::new();
    files(&project.join(".celld/dev/runtime"), &mut found);
    found.retain(|path| path.to_string_lossy().ends_with("db.sqlite-wal"));
    assert_eq!(found.len(), 1, "the running cell's log: {found:?}");
    let log = &found[0];
    let length = std::fs::metadata(log).expect("the log").len();
    let frames = (length - HEADER) / FRAME;
    assert!(frames > from_end + 2, "the log holds {frames} frames");
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(log)
        .expect("open the log");
    if from_end == 0 {
        file.set_len(HEADER + (frames / 2) * FRAME).expect("cut");
    } else {
        let at = HEADER + (frames - from_end) * FRAME;
        file.write_all_at(&vec![0; (length - at) as usize], at)
            .expect("damage");
    }
}

fn forget_local_state(project: &Path) {
    let runtime = project.join(".celld/dev/runtime");
    let _ = std::fs::remove_file(runtime.join(".clean-reload.json"));
    for entry in std::fs::read_dir(&runtime)
        .expect("runtime directory")
        .flatten()
    {
        if entry.path().is_dir() {
            std::fs::remove_dir_all(entry.path()).expect("remove local cell state");
        }
    }
}

async fn four_rows_acknowledged() -> Server {
    let server = Server::start("dormant-rows", &[]).await;
    for label in ACKNOWLEDGED {
        assert_eq!(server.get_text(&format!("/add?label={label}")).await, "ok");
    }
    server
}

fn holds_every_acknowledged_row(rows: &str) -> bool {
    ACKNOWLEDGED
        .iter()
        .all(|label| rows.split(',').any(|row| row == *label))
}

/// The object keeps writing. A write that is acknowledged must be in the
/// bucket, and so must every row acknowledged before the damage.
async fn a_running_object_on_a_damaged_log(from_end: u64) {
    let mut server = four_rows_acknowledged().await;
    damage_log(server.project(), from_end);

    let response = reqwest::Client::new()
        .get(server.url("/add?label=e"))
        .timeout(Duration::from_secs(30))
        .send()
        .await;
    let acknowledged = match response {
        Ok(response) if response.status().is_success() => {
            response.text().await.expect("the body") == "ok"
        }
        _ => false,
    };

    server.restart_after(forget_local_state).await;
    let rows = server.get_text("/list").await;
    assert!(
        holds_every_acknowledged_row(&rows),
        "the bucket reads {rows:?} after the log was damaged (from {from_end} frames before its end)"
    );
    if acknowledged {
        assert!(
            rows.split(',').any(|row| row == "e"),
            "a write was acknowledged and the bucket reads {rows:?}"
        );
    }
}

#[tokio::test]
async fn a_running_object_whose_log_is_zeroed_from_its_last_frame_loses_no_acknowledged_row() {
    a_running_object_on_a_damaged_log(1).await;
}

#[tokio::test]
async fn a_running_object_whose_log_is_zeroed_from_a_frame_in_its_tail_loses_no_acknowledged_row() {
    a_running_object_on_a_damaged_log(3).await;
}

#[tokio::test]
async fn a_running_object_whose_log_is_cut_in_half_loses_no_acknowledged_row() {
    a_running_object_on_a_damaged_log(0).await;
}

/// The node stops with the damaged cell resident: the final capture of the
/// stop must refuse it too.
#[tokio::test]
async fn a_node_stop_with_a_damaged_log_leaves_every_acknowledged_row_in_the_bucket() {
    for from_end in [1, 3, 0] {
        let mut server = four_rows_acknowledged().await;
        damage_log(server.project(), from_end);

        server.restart_after(forget_local_state).await;

        let rows = server.get_text("/list").await;
        assert!(
            holds_every_acknowledged_row(&rows),
            "the bucket reads {rows:?} after a stop with the log damaged ({from_end})"
        );
    }
}
