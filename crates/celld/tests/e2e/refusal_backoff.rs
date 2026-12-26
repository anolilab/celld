// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A disk that damages the log of a cell every time it has one must not
//! restart the cell at the rate of the requests it is given. The requests fail
//! at once while it waits, a cell of the same node is not slowed, and nothing
//! that was acknowledged is lost. One damage event, on the other hand, costs a
//! request no wait: a queue message that meets it is delivered.

// The test damages the files of a running server from the outside, so it is not
// part of the execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeSet;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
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
fn damage_logs(project: &Path, needle: &str) {
    let mut found = Vec::new();
    files(&project.join(".celld/dev/runtime"), &mut found);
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
            let _ = file.write_all_at(&[0; 4096], last + 24);
        }
    }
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

/// The time of a log line (`2026-01-31T13:05:07.123456Z ...`) in seconds of its day.
fn seconds_of_day(line: &str) -> Option<f64> {
    let time = line.split_once('T')?.1.split_once('Z')?.0;
    let mut parts = time.split(':').map(|part| part.parse::<f64>().ok());
    Some(parts.next()?? * 3600.0 + parts.next()?? * 60.0 + parts.next()??)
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
async fn a_cell_whose_log_is_damaged_again_and_again_is_not_restored_at_the_rate_of_its_requests() {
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
    let cell = cells[0].clone();
    get(&client, server.url("/put?o=1&id=1")).await.unwrap();

    // Writes to the first cell, ten a second, for twelve seconds, and a write
    // to the second cell beside each of them. Before each write the last frame
    // of the log of the first cell is damaged, as a disk that damages every log
    // would: the capture of the write finds the frame it ended on gone.
    let (mut failed_at_once, mut other_failures) = (0, 0);
    let mut slowest_neighbour = Duration::ZERO;
    let mut neighbour_failures = 0;
    let until = Instant::now() + Duration::from_secs(12);
    let mut id = 10;
    while Instant::now() < until {
        id += 1;
        damage_logs(server.project(), &cell);
        match get(&client, server.url(&format!("/put?o=0&id={id}"))).await {
            Ok(_) => {
                acknowledged.insert(id);
            }
            Err(error) if error.starts_with("503") => failed_at_once += 1,
            Err(error) => {
                if other_failures < 3 {
                    eprintln!("failure: {error:.300}");
                }
                other_failures += 1;
            }
        }
        // The second cell is not damaged, and is written at the same pace.
        let started = Instant::now();
        if get(&client, server.url(&format!("/put?o=1&id={id}")))
            .await
            .is_err()
        {
            neighbour_failures += 1;
        }
        slowest_neighbour = slowest_neighbour.max(started.elapsed());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let refusals = server
        .log_text()
        .lines()
        .filter(|line| line.contains("event=\"capture_refused\""))
        .count();
    let refused_at: Vec<f64> = server
        .log_text()
        .lines()
        .filter(|line| line.contains("event=\"capture_refused\""))
        .filter_map(seconds_of_day)
        .take(refusals)
        .collect();
    assert_eq!(refused_at.len(), refusals, "a refusal without a time");
    eprintln!(
        "refusals {refusals}, failed at once {failed_at_once}, other failures {other_failures}, \
         neighbour: slowest {slowest_neighbour:?}, failures {neighbour_failures}"
    );

    // What was acknowledged is in the bucket, read back with no local state.
    server.restart_after(forget_local_state).await;
    let rows = get(&client, server.url("/?o=0")).await.unwrap();
    let rows: BTreeSet<u64> = rows.split(',').filter_map(|row| row.parse().ok()).collect();
    let lost: Vec<_> = acknowledged.difference(&rows).collect();
    eprintln!(
        "acknowledged {}, in the bucket {}",
        acknowledged.len(),
        rows.len()
    );
    assert!(lost.is_empty(), "acknowledged and lost: {lost:?}");

    // A cell that is restored, written once and refused again waits a second
    // each time; without the wait it was refused every second request.
    assert!(refusals <= 14, "{refusals} refusals in twelve seconds");
    // How many requests the twelve seconds hold depends on the machine, so the
    // count is taken against the refusals: with no wait each refusal is
    // followed by a restore and a second refusal, and no request fails at once.
    assert!(
        failed_at_once > 2 * refusals,
        "{failed_at_once} requests failed at once, {refusals} refusals"
    );
    // The waits themselves, whatever the speed of the machine: load only makes
    // the next refusal later. The first refusal waits nothing, the second a
    // second, and each one after it twice as long.
    assert!(refusals >= 3, "{refusals} refusals show no wait");
    for (nth, pair) in refused_at.windows(2).enumerate().skip(1) {
        let waited = (pair[1] - pair[0]).rem_euclid(86_400.0);
        let wait = f64::from(1u32 << (nth - 1).min(4)).min(30.0);
        assert!(
            waited >= wait - 0.05,
            "refusal {} came {waited:.2} s after the one before it, not {wait} s: {refused_at:?}",
            nth + 2
        );
    }
    assert_eq!(neighbour_failures, 0);
    assert!(
        slowest_neighbour < Duration::from_secs(2),
        "the neighbour took {slowest_neighbour:?}"
    );
}

/// One damage event is one refusal, and the retry that follows it is restored
/// at once. A queue consumer spends its attempts within a second, so a wait
/// after the first refusal would send the message to its dead-letter queue.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_message_that_meets_one_damaged_log_is_delivered_and_not_dead_lettered() {
    const CELLS: u64 = 20;
    let server = Server::start("queue-damage", &[]).await;
    let client = reqwest::Client::new();
    for cell in 0..CELLS {
        for id in 1..=3 {
            get(&client, server.url(&format!("/put?o={cell}&id={id}")))
                .await
                .unwrap();
        }
    }
    // Every cell has a log of its own; the queue's cells are not touched.
    let mut damaged = 0;
    let mut found = Vec::new();
    files(&server.project().join(".celld/dev/runtime"), &mut found);
    for log in found {
        let name = log.to_string_lossy().into_owned();
        if name.ends_with("db.sqlite-wal") && name.contains("Cell") {
            let before = std::fs::metadata(&log).map(|m| m.len()).unwrap_or(0);
            damage_logs(server.project(), &name);
            damaged += usize::from(before >= HEADER + 2 * FRAME);
        }
    }
    assert_eq!(damaged as u64, CELLS, "every cell's log was damaged once");
    for cell in 0..CELLS {
        get(
            &client,
            server.url(&format!("/send?o={cell}&id={}", 500 + cell)),
        )
        .await
        .unwrap();
    }

    let mut missing = Vec::new();
    for _ in 0..90 {
        missing.clear();
        for cell in 0..CELLS {
            let rows = get(&client, server.url(&format!("/?o={cell}")))
                .await
                .unwrap_or_default();
            if !rows.split(',').any(|row| row == (500 + cell).to_string()) {
                missing.push(cell);
            }
        }
        if missing.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let dead = get(&client, server.url("/dead-letters")).await.unwrap();
    let refusals = server
        .log_text()
        .lines()
        .filter(|line| line.contains("event=\"capture_refused\""))
        .count();
    eprintln!("refusals {refusals}, not delivered {missing:?}, dead letters {dead}");
    assert!(
        refusals >= 1,
        "the damage was never found, so the test proved nothing"
    );
    assert!(missing.is_empty(), "not delivered: {missing:?}");
    assert_eq!(dead, "0", "messages reached the dead-letter queue");
}
