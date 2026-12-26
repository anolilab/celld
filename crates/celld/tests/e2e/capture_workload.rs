// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A healthy cell is never refused a capture, and no acknowledged row is lost,
//! under workloads that restart the log in ways the replicator must not take
//! for damage. The soak tests are ignored; their size is set by the
//! environment (`SECS`, `OBJECTS`, `ROUNDS`, `STALL_MS`, `KB`, `CLIENTS`).
#![allow(clippy::disallowed_methods)]
use super::harness::Server;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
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

fn refusals(server: &Server) -> Vec<String> {
    server
        .log_text()
        .lines()
        .filter(|line| line.contains("capture_refused"))
        .map(|line| line.chars().take(700).collect())
        .collect()
}

/// The checkpoints that the replicator ran on the databases under `project`:
/// each one commits a row to the sequence table that seals the restarted log,
/// and a database restored from the bucket carries the count with it.
fn checkpoints(project: &Path) -> u64 {
    let mut stack = vec![project.join(".celld/dev/runtime")];
    let mut total = 0;
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.file_name().is_some_and(|name| name == "db.sqlite") {
                let Ok(db) = rusqlite::Connection::open_with_flags(
                    &path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                ) else {
                    continue;
                };
                total += db
                    .query_row("SELECT seq FROM _litestream_seq WHERE id = 1", [], |row| {
                        row.get::<_, u64>(0)
                    })
                    .unwrap_or(0);
            }
        }
    }
    total
}

async fn ask(client: &reqwest::Client, url: String) -> Result<String, String> {
    let r = client
        .get(url)
        .timeout(Duration::from_secs(120))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = r.status();
    let body = r.text().await.map_err(|e| e.to_string())?;
    if status.is_success() {
        Ok(body)
    } else {
        Err(format!("{status} {body}"))
    }
}

/// One object imports data in transactions larger than the autocheckpoint of
/// its connection, from a few concurrent requests, on a healthy disk and store.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn bulk_import() {
    let server = Server::start(
        "capture-workload",
        &[("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "120")],
    )
    .await;
    let client = reqwest::Client::new();
    let (kb, n, path) = (
        env("KB", 5400),
        env("N", 10),
        std::env::var("ROUTE").unwrap_or("bulk".into()),
    );
    let id = Arc::new(AtomicU64::new(1));
    let until = Instant::now() + Duration::from_secs(env("SECS", 120));
    let mut tasks = Vec::new();
    for _ in 0..env("CLIENTS", 4) {
        let (client, id, base, path) = (client.clone(), id.clone(), server.url("/"), path.clone());
        tasks.push(tokio::spawn(async move {
            let (mut ok, mut failed) = (0, Vec::new());
            while Instant::now() < until {
                let id = id.fetch_add(1, Ordering::SeqCst);
                match ask(
                    &client,
                    format!(
                        "{base}{path}?o={}&id={id}&kb={kb}&n={n}",
                        id % env("OBJ", 1)
                    ),
                )
                .await
                {
                    Ok(_) => ok += 1,
                    Err(e) => failed.push(e),
                }
            }
            (ok, failed)
        }));
    }
    let (mut ok, mut failed) = (0, Vec::new());
    for task in tasks {
        let (o, f) = task.await.unwrap();
        ok += o;
        failed.extend(f);
    }
    let refused = refusals(&server);
    eprintln!(
        "ok {ok} failed {} refused {} checkpoints {}",
        failed.len(),
        refused.len(),
        checkpoints(server.project())
    );
    failed.iter().take(3).for_each(|f| eprintln!("  {f:.300}"));
    refused.iter().take(3).for_each(|f| eprintln!("  {f}"));
    if let Ok(path) = std::env::var("KEEP_LOG") {
        std::fs::write(path, server.log_text()).unwrap();
    }
    assert!(refused.is_empty());
}

/// Many objects, a random mix, evictions, restarts, and a store that stalls.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn random_workload() {
    // A small truncate threshold makes the replicator checkpoint far more often.
    let truncate = std::env::var("TRUNCATE_PAGES").ok();
    let mut vars = vec![
        ("CELLD_IDLE_EVICT_S", "1"),
        ("CELLD_RESUME_DORMANT_LOCAL", "1"),
    ];
    if let Some(pages) = &truncate {
        vars.push(("CELLD_LTX_TRUNCATE_PAGES", pages.as_str()));
    }
    let mut server = Server::start("capture-workload", &vars).await;
    let (objects, rounds, secs, stall) = (
        env("OBJECTS", 16),
        env("ROUNDS", 4),
        env("SECS", 60),
        env("STALL_MS", 0),
    );
    let mut acked = vec![BTreeSet::<u64>::new(); objects as usize];
    let (mut ok, mut failed, mut next) = (0u64, Vec::new(), 1u64);
    for round in 0..rounds {
        let stop = Arc::new(AtomicBool::new(false));
        let store = server.project().join(".celld/dev/objects.sqlite3");
        let staller = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                while stall > 0 && !stop.load(Ordering::SeqCst) {
                    let c = rusqlite::Connection::open(&store).unwrap();
                    c.busy_timeout(Duration::from_secs(20)).unwrap();
                    if c.execute_batch("BEGIN IMMEDIATE").is_ok() {
                        std::thread::sleep(Duration::from_millis(stall));
                        let _ = c.execute_batch("ROLLBACK");
                    }
                    std::thread::sleep(Duration::from_millis(stall / 3));
                }
            })
        };
        let until = Instant::now() + Duration::from_secs(secs);
        let mut tasks = Vec::new();
        for object in 0..objects {
            let (client, base) = (reqwest::Client::new(), server.url("/"));
            let mut held = std::mem::take(&mut acked[object as usize]);
            let first = next;
            next += 1_000_000;
            tasks.push(tokio::spawn(async move {
                let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ (first + object);
                let mut rand = move |n: u64| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    seed % n
                };
                let (mut ok, mut failed, mut id) = (0u64, Vec::new(), first);
                while Instant::now() < until {
                    let burst = 1 + rand(6);
                    let mut calls = Vec::new();
                    let wipe = rand(60) == 0;
                    let alone = !wipe && rand(15) == 0;
                    for _ in 0..if wipe || alone { 1 } else { burst } {
                        id += 1;
                        let op = if wipe {
                            "deleteall?n=1".to_string()
                        } else if alone {
                            "transaction?n=1".to_string()
                        } else {
                            match rand(100) {
                                0..60 => "put?n=1".into(),
                                60..70 => {
                                    format!("bulk?n={}&kb={}", 1 + rand(4), 1800 * (1 + rand(3)))
                                }
                                70..80 => format!(
                                    "bulkasync?n={}&kb={}",
                                    1 + rand(6),
                                    900 * (1 + rand(6))
                                ),
                                80..88 => format!("rollback?kb={}", 1800 * (1 + rand(4))),
                                _ => "ddl?n=1".into(),
                            }
                        };
                        let (client, url) =
                            (client.clone(), format!("{base}{op}&o={object}&id={id}"));
                        calls.push((id, tokio::spawn(async move { ask(&client, url).await })));
                    }
                    if wipe {
                        held.clear();
                    }
                    for (id, call) in calls {
                        match call.await.unwrap() {
                            Ok(_) => {
                                ok += 1;
                                held.insert(id);
                            }
                            Err(e) => failed.push(e),
                        }
                    }
                    let pause = [0, 0, 5, 50, 300, 2500][rand(6) as usize];
                    tokio::time::sleep(Duration::from_millis(pause)).await;
                }
                (held, ok, failed)
            }));
        }
        for (object, task) in tasks.into_iter().enumerate() {
            let (held, o, f) = task.await.unwrap();
            acked[object] = held;
            ok += o;
            failed.extend(f);
        }
        stop.store(true, Ordering::SeqCst);
        staller.join().unwrap();
        let refused = refusals(&server);
        eprintln!(
            "round {round}: ok {ok} failed {} refused {} checkpoints {}",
            failed.len(),
            refused.len(),
            checkpoints(server.project())
        );
        refused.iter().take(3).for_each(|f| eprintln!("  {f}"));
        failed
            .iter()
            .take(3)
            .for_each(|f| eprintln!("  failed {f:.300}"));
        if round % 2 == 0 {
            server.restart().await;
        } else {
            server.restart_after(forget_local_state).await;
        }
        let client = reqwest::Client::new();
        for (object, held) in acked.iter().enumerate() {
            let rows = ask(&client, server.url(&format!("/list?o={object}")))
                .await
                .unwrap();
            let rows: BTreeSet<u64> = rows.split(',').filter_map(|r| r.parse().ok()).collect();
            let lost: Vec<_> = held.difference(&rows).take(5).collect();
            assert!(lost.is_empty(), "object {object} lost {lost:?}");
        }
    }
    let refused = refusals(&server);
    refused.iter().take(5).for_each(|f| eprintln!("  {f}"));
    assert!(refused.is_empty(), "{} refusals", refused.len());
}

/// Each object writes 600 KB (past the 512 KB truncate threshold) and, while
/// that write is captured, opens an asynchronous transaction that lasts 1.2 s.
/// The rows each write acknowledged are read back from the bucket at the end.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_write_and_then_a_transaction_that_awaits() {
    let mut server = Server::start("capture-workload", &[]).await;
    let until = Instant::now() + Duration::from_secs(env("SECS", 120));
    let mut tasks = Vec::new();
    for object in 0..env("OBJECTS", 24) {
        let base = server.url("/");
        tasks.push(tokio::spawn(async move {
            let client = reqwest::Client::new();
            let (mut id, mut ok, mut failed, mut held) = (0u64, 0u64, Vec::new(), Vec::new());
            while Instant::now() < until {
                id += 2;
                let write = {
                    let (client, url) = (
                        client.clone(),
                        format!("{base}bulk?o={object}&id={}&kb=600", id + 1),
                    );
                    tokio::spawn(async move { ask(&client, url).await })
                };
                tokio::time::sleep(Duration::from_micros(id * 7919 % env("DELAY_US", 60_000)))
                    .await;
                let transaction =
                    ask(&client, format!("{base}transaction?o={object}&id={id}")).await;
                match write.await.unwrap() {
                    Ok(_) => {
                        ok += 1;
                        held.push(id + 1);
                    }
                    Err(e) => failed.push(e),
                }
                match transaction {
                    Ok(_) => ok += 1,
                    Err(e) => failed.push(e),
                }
            }
            (ok, failed, held)
        }));
    }
    let (mut ok, mut failed, mut acked) = (0, Vec::new(), Vec::new());
    for task in tasks {
        let (o, f, held) = task.await.unwrap();
        ok += o;
        failed.extend(f);
        acked.push(held);
    }
    let refused = refusals(&server);
    eprintln!(
        "ok {ok} failed {} refused {} checkpoints {}",
        failed.len(),
        refused.len(),
        checkpoints(server.project())
    );
    failed.iter().take(3).for_each(|f| eprintln!("  {f:.300}"));
    refused.iter().take(3).for_each(|f| eprintln!("  {f}"));
    if let Ok(path) = std::env::var("KEEP_LOG") {
        std::fs::write(path, server.log_text()).unwrap();
    }
    assert!(refused.is_empty());
    server.restart_after(forget_local_state).await;
    let client = reqwest::Client::new();
    for (object, held) in acked.iter().enumerate() {
        let rows = ask(&client, server.url(&format!("/list?o={object}")))
            .await
            .unwrap();
        let rows: BTreeSet<u64> = rows.split(',').filter_map(|r| r.parse().ok()).collect();
        let lost: Vec<_> = held
            .iter()
            .filter(|id| !rows.contains(id))
            .take(5)
            .collect();
        assert!(lost.is_empty(), "object {object} lost {lost:?}");
    }
}

/// A checkpoint leaves one captured frame in the log; that frame is zeroed
/// while the object is idle. A write answered `ok` after it must be durable.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_after_a_checkpoint_on_a_zeroed_log() {
    use std::os::unix::fs::FileExt as _;
    let mut server = Server::start("capture-workload", &[]).await;
    let client = reqwest::Client::new();
    for id in 1..=3 {
        ask(&client, server.url(&format!("/bulk?id={id}&kb=600")))
            .await
            .unwrap();
    }
    let mut stack = vec![server.project().join(".celld/dev/runtime")];
    let mut logs = Vec::new();
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            if entry.path().is_dir() {
                stack.push(entry.path());
            } else if entry.path().to_string_lossy().ends_with("db.sqlite-wal") {
                logs.push(entry.path());
            }
        }
    }
    assert_eq!(logs.len(), 1);
    let length = std::fs::metadata(&logs[0]).unwrap().len();
    let log = std::fs::OpenOptions::new()
        .write(true)
        .open(&logs[0])
        .unwrap();
    log.write_all_at(&vec![0; (length - 32) as usize], 32)
        .unwrap();
    let answer = ask(&client, server.url("/put?id=77")).await;
    let refused = refusals(&server).len();
    server.restart_after(forget_local_state).await;
    let rows = ask(&client, server.url("/list")).await.unwrap();
    eprintln!(
        "log of {} frames, put {answer:?}, refusals {refused}, bucket rows {rows}",
        (length - 32) / 4120
    );
    assert!(answer.is_err() || rows.split(',').any(|r| r == "77"));
}

/// The log of a facet is damaged while its object is idle, and the object is
/// then evicted. The object must answer again.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_eviction_of_a_root_whose_facet_log_is_damaged() {
    use std::os::unix::fs::FileExt as _;
    let server = Server::start("facets", &[("CELLD_IDLE_EVICT_S", "3")]).await;
    let client = reqwest::Client::new();
    for _ in 0..5 {
        ask(&client, server.url("/")).await.unwrap();
    }
    let mut stack = vec![server.project().join(".celld/dev/runtime")];
    let mut logs = Vec::new();
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.to_string_lossy().contains("/facets/")
                && path.to_string_lossy().ends_with("db.sqlite-wal")
            {
                logs.push(path);
            }
        }
    }
    assert_eq!(logs.len(), 1, "{logs:?}");
    let length = std::fs::metadata(&logs[0]).unwrap().len();
    let log = std::fs::OpenOptions::new()
        .write(true)
        .open(&logs[0])
        .unwrap();
    log.write_all_at(&vec![0; 4120 * 2], length - 4120 * 2)
        .unwrap();
    tokio::time::sleep(Duration::from_secs(12)).await;
    let started = Instant::now();
    let answer = ask(&client, server.url("/")).await;
    let (mut ok, mut failed) = (0, 0);
    for _ in 0..30 {
        match ask(&client, server.url("/")).await {
            Ok(_) => ok += 1,
            Err(_) => failed += 1,
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    // Idle for longer than the eviction needs, then once more.
    tokio::time::sleep(Duration::from_secs(20)).await;
    let last = ask(&client, server.url("/")).await;
    eprintln!(
        "after the eviction, 60 s: ok {ok} failed {failed}; after 20 s idle: {:.120?}",
        last
    );
    let text = server.log_text();
    eprintln!(
        "after the eviction: {answer:?} in {:?}; refusals {}, facet stop retries {}",
        started.elapsed(),
        refusals(&server).len(),
        text.matches("a facet stop failed after its root stopped")
            .count()
    );
    assert!(answer.is_ok());
}
