// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A write is acknowledged only once its own commit was read. The log of a cell
//! is damaged every 2 ms, wherever its end is, so the frames of a write are
//! often damaged before the capture that is to prove the write reads them: the
//! write must then fail, and every write that was acknowledged must be in the
//! bucket after a restart that forgets the local state.

// The test damages the files of a running server from the outside, so it is not
// part of the execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeSet;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::harness::Server;

const FRAME: u64 = 24 + 4096;
const HEADER: u64 = 32;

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

/// Zero the page of the last frame of every log of the cell `needle` names.
/// Answers how many it damaged.
fn damage_logs(project: &Path, needle: &str) -> u64 {
    let mut found = Vec::new();
    files(&project.join(".celld/dev/runtime"), &mut found);
    let mut damaged = 0;
    for log in found {
        let name = log.to_string_lossy();
        if !name.ends_with("db.sqlite-wal") || !name.contains(needle) {
            continue;
        }
        let Ok(length) = std::fs::metadata(&log).map(|m| m.len()) else {
            continue;
        };
        if length < HEADER + 2 * FRAME {
            continue;
        }
        let last = HEADER + ((length - HEADER) / FRAME - 1) * FRAME;
        if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&log) {
            if file.write_all_at(&[0; 4096], last + 24).is_ok() {
                damaged += 1;
            }
        }
    }
    damaged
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

async fn get(client: &reqwest::Client, url: String) -> Result<String, String> {
    let response = client
        .get(url)
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status();
    let body = response.text().await.map_err(|error| error.to_string())?;
    if status.is_success() {
        Ok(body)
    } else {
        Err(format!("{status} {body}"))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_is_acknowledged_only_once_its_own_commit_was_read() {
    let mut server = Server::start("capture-workload", &[]).await;
    let client = reqwest::Client::new();
    let mut acknowledged = BTreeSet::new();
    for id in 1..=3 {
        get(&client, server.url(&format!("/put?o=0&id={id}")))
            .await
            .unwrap();
        acknowledged.insert(id);
    }
    // The only cell there is, so far: the one whose log is damaged below.
    let cells: Vec<String> = std::fs::read_dir(server.project().join(".celld/dev/runtime"))
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().is_dir())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(cells.len(), 1, "{cells:?}");

    let stop = Arc::new(AtomicBool::new(false));
    let hits = Arc::new(AtomicU64::new(0));
    let damager = {
        let (stop, hits, project, cell) = (
            stop.clone(),
            hits.clone(),
            server.project().to_path_buf(),
            cells[0].clone(),
        );
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                hits.fetch_add(damage_logs(&project, &cell), Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(2));
            }
        })
    };

    let (mut acknowledged_while_damaged, mut failed) = (0, 0);
    let until = Instant::now() + Duration::from_secs(12);
    let mut id = 10;
    while Instant::now() < until {
        id += 1;
        match get(&client, server.url(&format!("/put?o=0&id={id}"))).await {
            Ok(_) => {
                acknowledged.insert(id);
                acknowledged_while_damaged += 1;
            }
            Err(_) => failed += 1,
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.store(true, Ordering::SeqCst);
    damager.join().unwrap();
    let hits = hits.load(Ordering::SeqCst);
    eprintln!("damaged {hits} times, acknowledged {acknowledged_while_damaged}, failed {failed}");

    server.restart_after(forget_local_state).await;
    let rows = get(&client, server.url("/?o=0")).await.unwrap();
    let rows: BTreeSet<u64> = rows.split(',').filter_map(|row| row.parse().ok()).collect();
    let missing: Vec<_> = acknowledged.difference(&rows).take(5).collect();

    assert!(hits >= 100, "the log was damaged {hits} times");
    assert!(missing.is_empty(), "acknowledged and missing: {missing:?}");
}

/// The same for a write of a facet, whose log is the facet's own. Each answer
/// of `/` names the count the facet held before the write; an answer that was
/// acknowledged means the count after it is in the bucket.
#[tokio::test(flavor = "multi_thread")]
async fn a_facet_write_is_acknowledged_only_once_its_own_commit_was_read() {
    let mut server = Server::start("facets", &[]).await;
    let client = reqwest::Client::new();
    let mut acknowledged_count = 0u64;
    let count = |answer: &str| -> u64 { answer.split(':').next().unwrap().parse().unwrap() };
    for _ in 0..3 {
        let answer = get(&client, server.url("/")).await.unwrap();
        acknowledged_count = count(&answer) + 1;
    }
    let cells: Vec<String> = std::fs::read_dir(server.project().join(".celld/dev/runtime"))
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().is_dir())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(cells.len(), 1, "{cells:?}");

    let stop = Arc::new(AtomicBool::new(false));
    let hits = Arc::new(AtomicU64::new(0));
    let damager = {
        let (stop, hits, project, cell) = (
            stop.clone(),
            hits.clone(),
            server.project().to_path_buf(),
            cells[0].clone(),
        );
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                hits.fetch_add(damage_logs(&project, &cell), Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(2));
            }
        })
    };

    let (mut acknowledged, mut failed) = (0, 0);
    let until = Instant::now() + Duration::from_secs(12);
    while Instant::now() < until {
        match get(&client, server.url("/")).await {
            Ok(answer) => {
                acknowledged += 1;
                acknowledged_count = acknowledged_count.max(count(&answer) + 1);
            }
            Err(_) => failed += 1,
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.store(true, Ordering::SeqCst);
    damager.join().unwrap();
    let hits = hits.load(Ordering::SeqCst);
    eprintln!("damaged {hits} times, acknowledged {acknowledged}, failed {failed}");

    server.restart_after(forget_local_state).await;
    let restored = count(&get(&client, server.url("/")).await.unwrap());

    assert!(hits >= 100, "the log was damaged {hits} times");
    assert!(
        restored >= acknowledged_count,
        "the facet holds {restored} after a restart; {acknowledged_count} were acknowledged"
    );
}
