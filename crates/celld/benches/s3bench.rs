// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// The workload definitions, key-family and billing-class rules and the accounting tests follow
// its s3bench tool; the code is rewritten in Rust.
//! Bucket requests of a Worker with Durable Objects, for the build under test
//! against main and against two other runtimes for reference.
//!
//! Two workloads run against a local S3 store (RustFS) through the counting
//! proxy, with a delay added to every request the store serves:
//!
//! - `churn`: 24 objects take 4 staggered writes each (100 ms per request),
//!   the runtime then idles 13 s with idle eviction at 10 s, and every object
//!   takes one more write. It prices a runtime that keeps many short-lived
//!   cells.
//! - `hot`: 8 concurrent writers send 12 writes each to one primed object
//!   (40 ms per request). It prices a cell that is never idle.
//!
//! Each request is billed by the rules of `s3bench/accounting.rs` (class A, class
//! B, free), counted per key family, and the bucket's stored bytes are listed.
//! Write latency is the time the Worker took to answer a write.
//!
//! ```text
//! docker run -d -p 19830:9000 rustfs/rustfs:1.0.5
//! AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin \
//! S3BENCH_S3_ENDPOINT=http://127.0.0.1:19830 S3BENCH_CELLD_MAIN_BIN=/path/to/celld-main \
//!   cargo bench -p celld --bench s3bench --profile lab
//! ```
//!
//! The bucket `s3b-*` of each trial is created by the bench. Settings:
//! `S3BENCH_S3_ENDPOINT` (required, `http://host:port`), `AWS_ACCESS_KEY_ID`,
//! `AWS_SECRET_ACCESS_KEY` and `AWS_REGION` (us-east-1), `S3BENCH_CELLD_MAIN_BIN`,
//! `S3BENCH_CELLO_BIN`, `S3BENCH_WORKERD_BIN` (a row without its binary is not
//! evaluated), `S3BENCH_ROUNDS` (3; rounds alternate the order of the runtimes
//! and the report takes the median), `S3BENCH_HOT_ROUNDS` (9; the rounds of
//! celld on `hot`, whose class A and B move with how many ownership reads of
//! the concurrent writers share one), `S3BENCH_WORKLOADS` (`churn,hot`),
//! `S3BENCH_MODE` (`compare`, or `noise` to measure main against itself),
//! `S3BENCH_CELLD_ENV` (`NAME=value,...` added to every celld node, for
//! example `CELLD_LAZY_BIRTH=read`), `S3BENCH_MAIN_SHA`, `S3BENCH_PR_SHA`
//! and `S3BENCH_OUT` (the directory of `results.json` and `report.md`).
//!
//! The build under test is the `celld` built beside this bench, or
//! `CELLD_BENCH_BIN`. The job fails when it cannot be measured or when its
//! class A or class B exceeds main's by more than 5 % and by more than 2
//! requests (5 for `hot`); no other row can fail
//! it, and latency is only reported.

// The load generator drives other processes from the outside, so it is not
// part of the execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

#[path = "s3bench/accounting.rs"]
mod accounting;
#[path = "s3bench/runtimes.rs"]
mod runtimes;
mod support;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use accounting::{
    aggregate, failed_workloads, gate, gate_table, latency, measured_json, noise_table, schedule,
    score_hold, summarize, sustained_table, table, verdict, Measured, Record, Row, Summary,
    Sustained, Tri, HOT_MARGIN_REQUESTS, MARGIN_PCT, MARGIN_REQUESTS,
};
use runtimes::{create_bucket, launch, list_objects, Creds, Kind, Spec};
use serde_json::{json, Value};
use support::{
    celld_bin, env_text, git, out, positive, target_dir, Classifier, Proxy, ProxyOptions,
};

const AGENTS: usize = 24;
const TURNS: usize = 4;
const CLIENTS: usize = 8;
const PER_CLIENT: usize = 12;
/// Between the writes of one churn object, and over which the objects start.
const TURN_GAP: Duration = Duration::from_millis(800);
const SPREAD: Duration = Duration::from_millis(600);
const IDLE: Duration = Duration::from_secs(13);
const SETTLE: Duration = Duration::from_secs(2);
const MARKER: &str = "<!-- celld-s3bench -->";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Workload {
    Churn,
    Hot,
    /// This many actors awake at all times.
    Sustained(usize),
}

impl Workload {
    fn name(self) -> String {
        match self {
            Workload::Churn => "churn".to_owned(),
            Workload::Hot => "hot".to_owned(),
            Workload::Sustained(actors) => format!("sustained-{actors}"),
        }
    }

    /// Added to every request the store serves.
    fn delay(self) -> Duration {
        Duration::from_millis(match self {
            Workload::Churn => 100,
            Workload::Hot => 40,
            Workload::Sustained(_) => 30,
        })
    }

    /// Idle eviction: short for churn, so the objects leave memory in the
    /// idle window; long for hot, so the one object stays.
    fn idle_evict_s(self) -> u64 {
        match self {
            Workload::Churn => 10,
            Workload::Hot => 60,
            // Longer than the gap between an actor's writes, so a live actor
            // stays resident, and an abandoned one leaves within a minute.
            Workload::Sustained(_) => 30,
        }
    }
}

struct Ctx {
    endpoint: String,
    creds: Creds,
    run: String,
    fixture: PathBuf,
    work: PathBuf,
    client: reqwest::Client,
    trials: AtomicUsize,
}

/// One write: when to send it after the start, where, and the counter the
/// Worker must answer with.
struct Step {
    at: Duration,
    path: String,
    want: Option<u64>,
}

/// Runs each lane's steps in order on its own connection, every step at its
/// offset from a common start. Returns the counter and the milliseconds each
/// write took, per lane, or the first failure.
async fn drive(bases: &[String], lanes: Vec<Vec<Step>>) -> Result<Vec<Vec<(u64, f64)>>, String> {
    let start = tokio::time::Instant::now() + Duration::from_millis(200);
    let mut tasks = tokio::task::JoinSet::new();
    for (index, lane) in lanes.into_iter().enumerate() {
        let base = bases[index % bases.len()].clone();
        tasks.spawn(async move {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .pool_max_idle_per_host(1)
                .build()
                .map_err(|e| e.to_string())?;
            let mut done = Vec::with_capacity(lane.len());
            for step in lane {
                tokio::time::sleep_until(start + step.at).await;
                let begun = Instant::now();
                let response = client
                    .post(format!("{base}{}", step.path))
                    .send()
                    .await
                    .map_err(|e| format!("{}: {e}", step.path))?;
                let status = response.status();
                let body = response.text().await.map_err(|e| e.to_string())?;
                let ms = begun.elapsed().as_secs_f64() * 1000.0;
                if !status.is_success() {
                    return Err(format!("{}: {status} {body}", step.path));
                }
                let n = serde_json::from_str::<Value>(&body)
                    .ok()
                    .and_then(|v| v["n"].as_u64())
                    .ok_or_else(|| format!("{}: no counter in {body:?}", step.path))?;
                if step.want.is_some_and(|want| want != n) {
                    return Err(format!("{}: counter {n}, want {:?}", step.path, step.want));
                }
                done.push((n, ms));
            }
            Ok::<_, String>((index, done))
        });
    }
    let mut lanes = Vec::new();
    while let Some(joined) = tasks.join_next().await {
        lanes.push(joined.map_err(|e| e.to_string())??);
    }
    lanes.sort_by_key(|(index, _)| *index);
    Ok(lanes.into_iter().map(|(_, done)| done).collect())
}

fn records(proxy: &Proxy) -> Vec<Record> {
    proxy
        .records()
        .into_iter()
        .map(|r| Record {
            method: r.method,
            path: r.path,
            query: r.query,
            status: r.status,
        })
        .collect()
}

fn phase_json(summary: &Summary) -> Value {
    json!({
        "requests": summary.total,
        "workload_class_a": summary.workload.a,
        "workload_class_b": summary.workload.b,
        "all_class_a": summary.all.a,
        "all_class_b": summary.all.b,
    })
}

struct Trial {
    measured: Measured,
    phases: Value,
    /// Wall time of the whole trial: bucket, start, workload, listing, stop.
    seconds: f64,
}

async fn run_trial(ctx: &Ctx, spec: &Spec, workload: Workload) -> Result<Trial, String> {
    let bucket = format!(
        "s3b-{}-{}",
        ctx.run,
        ctx.trials.fetch_add(1, Ordering::Relaxed)
    );
    // The store may answer HTTP a moment before it takes requests.
    let mut attempt = 0;
    while let Err(reason) = create_bucket(&ctx.endpoint, &ctx.creds, &bucket).await {
        attempt += 1;
        if attempt >= 15 {
            return Err(reason);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let proxy = Proxy::start_with(
        "127.0.0.1:0",
        ctx.endpoint.trim_start_matches("http://").to_owned(),
        bucket.clone(),
        Classifier::default_layout(),
        ProxyOptions {
            delay: workload.delay(),
            record: true,
        },
    )
    .await;
    let dir = ctx.work.join(&bucket);
    let running = launch(
        spec,
        &dir,
        &ctx.fixture,
        &bucket,
        &proxy.url,
        &ctx.creds,
        workload.idle_evict_s(),
        &ctx.client,
    )
    .await?;
    let bases = running.publics.clone();
    if let Workload::Sustained(actors) = workload {
        return run_sustained(ctx, &running, &proxy, &bucket, actors).await;
    }

    let (written, marks, phase_names) = match workload {
        Workload::Churn => {
            let begin = proxy.record_count();
            let lanes = (0..AGENTS)
                .map(|i| {
                    (0..TURNS)
                        .map(|t| Step {
                            at: TURN_GAP * t as u32 + SPREAD * i as u32 / AGENTS as u32,
                            path: format!("/agent/{i}/write"),
                            want: Some(t as u64 + 1),
                        })
                        .collect()
                })
                .collect();
            let written = drive(&bases, lanes).await?;
            let wrote = proxy.record_count();
            tokio::time::sleep(IDLE).await;
            let idled = proxy.record_count();
            // Every object must have left memory, or the return writes would
            // not be the wake of an evicted object the workload prices.
            if let Some(dormant) = running.dormant(&ctx.client).await? {
                if dormant != AGENTS as u64 {
                    return Err(format!(
                        "{dormant} of {AGENTS} objects were dormant after the idle window"
                    ));
                }
            }
            let lanes = (0..AGENTS)
                .map(|i| {
                    vec![Step {
                        at: SPREAD * i as u32 / AGENTS as u32,
                        path: format!("/agent/{i}/write"),
                        want: Some(TURNS as u64 + 1),
                    }]
                })
                .collect();
            drive(&bases, lanes).await?;
            let end = proxy.record_count();
            (
                written,
                vec![begin, wrote, idled, end],
                vec!["write", "idle", "return"],
            )
        }
        Workload::Hot => {
            let prime = vec![vec![Step {
                at: Duration::ZERO,
                path: "/hot/write".into(),
                want: Some(1),
            }]];
            drive(&bases, prime).await?;
            tokio::time::sleep(SETTLE).await;
            let begin = proxy.record_count();
            let lanes = (0..CLIENTS)
                .map(|_| {
                    (0..PER_CLIENT)
                        .map(|_| Step {
                            at: Duration::ZERO,
                            path: "/hot/write".into(),
                            want: None,
                        })
                        .collect()
                })
                .collect();
            let written = drive(&bases, lanes).await?;
            let mut counters: Vec<u64> = written.iter().flatten().map(|(n, _)| *n).collect();
            counters.sort_unstable();
            let want: Vec<u64> = (2..2 + (CLIENTS * PER_CLIENT) as u64).collect();
            if counters != want {
                return Err("the hot object's counters were lost or repeated".to_owned());
            }
            let wrote = proxy.record_count();
            tokio::time::sleep(SETTLE).await;
            let end = proxy.record_count();
            (written, vec![begin, wrote, end], vec!["write", "settle"])
        }
        Workload::Sustained(_) => unreachable!("sustained churn returns above"),
    };

    let all = records(&proxy);
    let window = &all[marks[0]..*marks.last().expect("marks")];
    let mut summary = summarize(window);
    let phases: serde_json::Map<String, Value> = phase_names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            (
                (*name).to_owned(),
                phase_json(&summarize(&all[marks[i]..marks[i + 1]])),
            )
        })
        .collect();
    let stored = list_objects(&ctx.endpoint, &ctx.creds, &bucket).await?;
    let held = accounting::inventory(&stored);
    let samples: Vec<f64> = written.iter().flatten().map(|(_, ms)| *ms).collect();
    let latency = latency(&samples).ok_or("no write latency was measured")?;
    let families = std::mem::take(&mut summary.families);
    Ok(Trial {
        measured: Measured {
            workload: summary.workload,
            all: summary.all,
            families,
            stored: held,
            latency: Some(latency),
            sustained: None,
            rounds: 1,
        },
        phases: Value::Object(phases),
        seconds: 0.0,
    })
}

/// How long a sustained-churn level ramps (births spread over it), settles and
/// holds, in seconds. Everything in the report comes from the hold.
fn sustained_times(actors: usize) -> (u64, u64, u64) {
    let ramp = (actors as u64 / 20).max(30);
    (
        ramp,
        positive("S3BENCH_SUSTAINED_SETTLE_S", 30),
        positive("S3BENCH_SUSTAINED_HOLD_S", 120),
    )
}

/// Sustained churn over HTTP: `actors` slots, each always holding one actor
/// that lives a minute, upserts 64 bytes about every 10 s (+-20 %, seeded) and
/// is then replaced by a new one. The Worker fixture serves HTTP only, so the
/// writes are POSTs, not WebSocket messages.
async fn run_sustained(
    ctx: &Ctx,
    running: &runtimes::Running,
    proxy: &Proxy,
    bucket: &str,
    actors: usize,
) -> Result<Trial, String> {
    let (ramp, settle, hold) = sustained_times(actors);
    let (hold_from, total) = (ramp + settle, ramp + settle + hold);
    let events = schedule(actors, ramp as f64, total as f64, 0x5EED_0001);
    let bases = running.publics.clone();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| e.to_string())?;
    let start = tokio::time::Instant::now() + Duration::from_millis(500);
    let end = start + Duration::from_secs(total);
    let mut tasks = tokio::task::JoinSet::new();
    for (slot, lane) in events.into_iter().enumerate() {
        let (client, base) = (client.clone(), bases[slot % bases.len()].clone());
        tasks.spawn(async move {
            let mut done: Vec<(f64, Option<f64>)> = Vec::with_capacity(lane.len());
            for event in lane {
                tokio::time::sleep_until(start + Duration::from_secs_f64(event.at_s)).await;
                // A write the slot could not send before the run ended was
                // still scheduled, and counts as missed.
                if tokio::time::Instant::now() >= end {
                    done.push((event.at_s, None));
                    continue;
                }
                let begun = Instant::now();
                let acked = match client
                    .post(format!("{base}/sustained/{}", event.actor))
                    .send()
                    .await
                {
                    Ok(response) if response.status().is_success() => {
                        response.text().await.is_ok_and(|body| {
                            serde_json::from_str::<Value>(&body)
                                .is_ok_and(|v| v["n"].as_u64().is_some())
                        })
                    }
                    _ => false,
                };
                let ms = begun.elapsed().as_secs_f64() * 1000.0;
                done.push((event.at_s, acked.then_some(ms)));
            }
            done
        });
    }
    // The hold is the window of requests the cost comes from.
    let marker = {
        let hold_start = start + Duration::from_secs(hold_from);
        let counts = proxy.record_counter();
        tokio::spawn(async move {
            tokio::time::sleep_until(hold_start).await;
            let begin = counts();
            tokio::time::sleep_until(end).await;
            (begin, counts())
        })
    };
    let mut outcomes: Vec<(f64, Option<f64>)> = Vec::new();
    while let Some(joined) = tasks.join_next().await {
        outcomes.extend(joined.map_err(|e| e.to_string())?);
    }
    let (begin, finish) = marker.await.map_err(|e| e.to_string())?;
    let (scheduled, bad, samples) = score_hold(&outcomes, hold_from as f64, total as f64);
    if scheduled == 0 {
        return Err("no write was scheduled in the hold".to_owned());
    }
    let all = records(proxy);
    let summary = summarize(&all[begin..finish]);
    let stored = list_objects(&ctx.endpoint, &ctx.creds, bucket).await?;
    let latency = latency(&samples);
    let phases = json!({
        "ramp_s": ramp,
        "settle_s": settle,
        "hold_s": hold,
        "hold": phase_json(&summary),
    });
    let Summary {
        workload,
        all,
        families,
        ..
    } = summary;
    Ok(Trial {
        measured: Measured {
            workload,
            all,
            families,
            stored: accounting::inventory(&stored),
            latency,
            sustained: Some(Sustained {
                actors: actors as u64,
                hold_s: hold,
                scheduled,
                bad,
            }),
            rounds: 1,
        },
        phases,
        seconds: 0.0,
    })
}

struct Settings {
    noise: bool,
    /// The head-to-head of several runtimes, with a restore check; no gate.
    h2h: bool,
    rounds: usize,
    /// Rounds of `hot`. Its counts depend on how many concurrent writes share
    /// one ownership read, which moves by a few requests from run to run, so a
    /// median of three still flips the gate.
    hot_rounds: usize,
    workloads: Vec<Workload>,
    specs: Vec<Spec>,
}

impl Settings {
    fn rounds_of(&self, workload: Workload) -> usize {
        match workload {
            Workload::Hot => self.hot_rounds,
            _ => self.rounds,
        }
    }
}

fn settings() -> Settings {
    let (noise, h2h) = match env_text("S3BENCH_MODE").as_deref() {
        None | Some("compare") => (false, false),
        Some("noise") => (true, false),
        Some("h2h") => (false, true),
        Some(other) => panic!("S3BENCH_MODE={other:?} must be compare, noise or h2h"),
    };
    let extra: Vec<(String, String)> = env_text("S3BENCH_CELLD_ENV")
        .map(|list| {
            list.split(',')
                .filter(|pair| !pair.is_empty())
                .map(|pair| {
                    let (name, value) = pair.split_once('=').unwrap_or_else(|| {
                        panic!("S3BENCH_CELLD_ENV entry {pair:?} is not NAME=value")
                    });
                    (name.to_owned(), value.to_owned())
                })
                .collect()
        })
        .unwrap_or_default();
    let rounds = positive("S3BENCH_ROUNDS", 3);
    let hot_rounds = positive("S3BENCH_HOT_ROUNDS", 9);
    let nodes = positive("S3BENCH_NODES", 1);
    let celld = |label: &str, bin: Option<String>| Spec {
        label: label.to_owned(),
        kind: Kind::Celld,
        bin,
        env: extra.clone(),
        nodes,
        // Every round of every workload.
        max_rounds: usize::MAX,
    };
    let other = |label: &str, kind, var: &str| Spec {
        label: label.to_owned(),
        kind,
        bin: env_text(var),
        env: Vec::new(),
        nodes: 1,
        max_rounds: 1,
    };
    let main = env_text("S3BENCH_CELLD_MAIN_BIN");
    let specs = if noise {
        vec![celld("main-a", main.clone()), celld("main-b", main)]
    } else if h2h {
        let once = |mut spec: Spec| {
            spec.max_rounds = 1;
            spec
        };
        let rivet = |label: &str, cache0: bool| Spec {
            label: label.to_owned(),
            kind: Kind::OpenOrange,
            bin: env_text("S3BENCH_RIVET_ENGINE_BIN"),
            env: [("OPENORANGE_BIN", env_text("S3BENCH_OPENORANGE_BIN"))]
                .into_iter()
                .filter_map(|(k, v)| v.map(|v| (k.to_owned(), v)))
                .chain(cache0.then(|| {
                    (
                        "RIVET__STORAGE__COLD_STORE__DISK_CACHE_BYTES".to_owned(),
                        "0".to_owned(),
                    )
                }))
                .collect(),
            nodes: 1,
            max_rounds: 1,
        };
        let mut fleet = celld("celld-fleet-3", main.clone());
        fleet.nodes = 3;
        fleet
            .env
            .push(("CELLD_DURABILITY".to_owned(), "fleet".to_owned()));
        let mut bucket = celld("celld-bucket", main);
        bucket.nodes = 1;
        vec![
            once(bucket),
            once(fleet),
            other("cello", Kind::Cello, "S3BENCH_CELLO_BIN"),
            other("workerd", Kind::Workerd, "S3BENCH_WORKERD_BIN"),
            rivet("openorange", false),
            rivet("openorange-cache0", true),
        ]
    } else {
        vec![
            celld("celld-pr", Some(celld_bin())),
            celld("celld-main", main),
            other("cello", Kind::Cello, "S3BENCH_CELLO_BIN"),
            other("workerd", Kind::Workerd, "S3BENCH_WORKERD_BIN"),
        ]
    };
    // `sustained` runs once per level of S3BENCH_SUSTAINED_LEVELS.
    let levels: Vec<usize> =
        env_text("S3BENCH_SUSTAINED_LEVELS")
            .unwrap_or_else(|| "256".into())
            .split(',')
            .map(|n| {
                n.trim().parse().ok().filter(|n| *n > 0).unwrap_or_else(|| {
                    panic!("S3BENCH_SUSTAINED_LEVELS entry {n:?} is not a count")
                })
            })
            .collect();
    let workloads = env_text("S3BENCH_WORKLOADS")
        .unwrap_or_else(|| "churn,hot,sustained".into())
        .split(',')
        .flat_map(|name| match name.trim() {
            "churn" => vec![Workload::Churn],
            "hot" => vec![Workload::Hot],
            "sustained" => levels.iter().map(|n| Workload::Sustained(*n)).collect(),
            other => panic!("S3BENCH_WORKLOADS names {other:?}; use churn, hot or sustained"),
        })
        .collect();
    Settings {
        noise,
        h2h,
        rounds,
        hot_rounds,
        workloads,
        specs,
    }
}

type Raw = Vec<(usize, Workload, String, Result<Trial, String>)>;

/// Every trial, rounds in turn. Within a round the runtimes alternate their
/// order, so a slow minute of the machine does not always land on one of them.
async fn run_all(ctx: &Ctx, settings: &Settings) -> Raw {
    let mut raw = Raw::new();
    let most = settings
        .workloads
        .iter()
        .map(|w| settings.rounds_of(*w))
        .max()
        .unwrap_or(0);
    for round in 0..most {
        let mut order: Vec<&Spec> = settings.specs.iter().collect();
        if round % 2 == 1 {
            order.reverse();
        }
        for workload in settings
            .workloads
            .iter()
            .filter(|w| round < settings.rounds_of(**w))
        {
            let rounds = settings.rounds_of(*workload);
            for spec in order
                .iter()
                .filter(|spec| round < spec.max_rounds.min(rounds))
            {
                eprintln!(
                    "s3bench: round {} {} {}",
                    round + 1,
                    workload.name(),
                    spec.label
                );
                let begun = Instant::now();
                let mut result = run_trial(ctx, spec, *workload).await;
                if let Ok(trial) = &mut result {
                    trial.seconds = begun.elapsed().as_secs_f64();
                }
                if let Err(reason) = &result {
                    eprintln!("s3bench:   not measured: {reason}");
                }
                raw.push((round, *workload, spec.label.clone(), result));
            }
        }
    }
    raw
}

/// The rows of the comparison: a runtime on a workload is evaluated when every
/// round measured it, and then is the median of the rounds.
fn rows(raw: &Raw, settings: &Settings) -> Vec<Row> {
    let mut rows = Vec::new();
    for workload in &settings.workloads {
        for spec in &settings.specs {
            let trials: Vec<&Result<Trial, String>> = raw
                .iter()
                .filter(|(_, w, label, _)| w == workload && *label == spec.label)
                .map(|(_, _, _, result)| result)
                .collect();
            let result = match trials.iter().find_map(|t| t.as_ref().err()) {
                Some(reason) => Err(reason.clone()),
                None => {
                    let measured: Vec<Measured> = trials
                        .iter()
                        .filter_map(|t| t.as_ref().ok().map(|t| t.measured.clone()))
                        .collect();
                    aggregate(&measured).ok_or_else(|| "no round was measured".to_owned())
                }
            };
            rows.push(Row {
                workload: workload.name().to_owned(),
                runtime: spec.label.clone(),
                result,
            });
        }
    }
    rows
}

/// How many rounds each value is the median of, as the report states it.
fn rounds_text(settings: &Settings) -> String {
    if settings.h2h {
        return "One round of each runtime".to_owned();
    }
    let hot = settings.workloads.contains(&Workload::Hot);
    if hot && settings.hot_rounds != settings.rounds {
        format!(
            "Median of {} round(s), {} for `hot`",
            settings.rounds, settings.hot_rounds
        )
    } else {
        format!("Median of {} round(s)", settings.rounds)
    }
}

fn settings_note(settings: &Settings) -> String {
    let rounds = rounds_text(settings);
    format!(
        "{rounds}; the order of the runtimes alternates each round. \
         `churn`: {AGENTS} objects x {TURNS} staggered writes, {}s idle with eviction at {}s, then \
         one return write each, {} ms added per bucket request. `hot`: {CLIENTS} writers x \
         {PER_CLIENT} writes to one primed object, {} ms added per request. celld runs with \
         `CELLD_DURABILITY=bucket` in the `lab` profile. Class A and B count requests under the \
         workload's key prefixes (cells, log, wake, v1/do, v1/alarms), billed as R2 does: \
         PUT/POST/LIST/COPY are A, GET/HEAD are B, a bulk delete is A and a single delete is free. \
         Stored bytes are listed after the writes.",
        IDLE.as_secs(),
        Workload::Churn.idle_evict_s(),
        Workload::Churn.delay().as_millis(),
        Workload::Hot.delay().as_millis(),
    )
}

fn tri_text(verdict: Tri) -> &'static str {
    match verdict {
        Some(true) => "pass",
        Some(false) => "FAIL",
        None => "not evaluated",
    }
}

/// How long a trial of each workload took on this machine, on average, and
/// how long the whole run took.
fn durations_note(raw: &Raw, total: Duration) -> String {
    let mut names: Vec<String> = Vec::new();
    for (_, workload, _, _) in raw {
        if !names.contains(&workload.name()) {
            names.push(workload.name());
        }
    }
    let per: Vec<String> = names
        .iter()
        .filter_map(|name| {
            let seconds: Vec<f64> = raw
                .iter()
                .filter(|(_, w, _, _)| w.name() == *name)
                .filter_map(|(_, _, _, r)| r.as_ref().ok().map(|t| t.seconds))
                .collect();
            (!seconds.is_empty()).then(|| {
                format!(
                    "{name} {:.0} s",
                    seconds.iter().sum::<f64>() / seconds.len() as f64
                )
            })
        })
        .collect();
    format!(
        "Time per trial on this runner, with the runtime's start and stop: {}. Whole run: {:.1} min.",
        per.join(", "),
        total.as_secs_f64() / 60.0
    )
}

fn compare_report(rows: &[Row], settings: &Settings, timing: &str) -> (String, bool) {
    let lines = gate(rows, "celld-pr", "celld-main");
    let outcome = verdict(&lines);
    let down = failed_workloads(rows, "celld-pr");
    let sha = |var: &str| env_text(var).map(|s| s.chars().take(9).collect::<String>());
    let mut text = format!(
        "{MARKER}\n## Bucket requests: this PR against main\n\nPR build `{}` against main `{}`. \
         The gate is class A and class B of `celld-pr` against `celld-main` (at most +{MARGIN_PCT}% or +{MARGIN_REQUESTS} requests, +{HOT_MARGIN_REQUESTS} for `hot`, whichever is more); \
         Cello and Workerd are for reference only and never fail the job; latency is not gated.\n\n",
        sha("S3BENCH_PR_SHA").unwrap_or_else(|| "?".into()),
        sha("S3BENCH_MAIN_SHA").unwrap_or_else(|| "?".into()),
    );
    text.push_str(&table(rows, "celld-pr", "celld-main"));
    let sustained = sustained_table(rows);
    if sustained.lines().count() > 2 {
        text.push_str(
            "\n### Sustained churn\n\nPer actor lifetime, over the hold. Monthly cost projects \
             10,000 actors awake all month, each living 60 s (about 438 million actors), \
             at S3 rates (GET $0.0004 and PUT/LIST $0.005 per 1,000) and R2 rates (class A $4.50, \
             class B $0.36 per million).\n\n",
        );
        text.push_str(&sustained);
    }
    text.push_str("\n### Gate\n\n");
    text.push_str(&gate_table(&lines));
    if !down.is_empty() {
        text.push_str(&format!(
            "\nThe PR build could not be measured on: {}. That fails the job.\n",
            down.join(", ")
        ));
    }
    text.push_str(&format!("\n{}\n\n{timing}\n\n", settings_note(settings)));
    text.push_str("<details><summary>Requests by key family</summary>\n\n");
    text.push_str(&accounting::families_table(rows));
    text.push_str("\n</details>\n");
    let fail = outcome == Some(false) || !down.is_empty();
    (text, fail)
}

fn noise_report(raw: &Raw, rows: &[Row], settings: &Settings, timing: &str) -> (String, bool) {
    let mut sets: Vec<(String, &'static str, Vec<u64>)> = Vec::new();
    for workload in &settings.workloads {
        let measured: Vec<&Measured> = raw
            .iter()
            .filter(|(_, w, _, _)| w == workload)
            .filter_map(|(_, _, _, r)| r.as_ref().ok().map(|t| &t.measured))
            .collect();
        for (class, pick) in [
            ("A", (|m: &Measured| m.workload.a) as fn(&Measured) -> u64),
            ("B", |m| m.workload.b),
            ("all A", |m| m.all.a),
            ("all B", |m| m.all.b),
        ] {
            sets.push((
                workload.name().to_owned(),
                class,
                measured.iter().map(|m| pick(m)).collect(),
            ));
        }
    }
    let mut text = format!(
        "## main against main: {}, both copies interleaved\n\nEach value is one trial \
         of the same main build. Spread is (max - min) / median over every trial of the workload. \
         The gate allows +{MARGIN_PCT}%.\n\n",
        if settings.workloads.contains(&Workload::Hot) && settings.hot_rounds != settings.rounds {
            format!(
                "{} round(s), {} for `hot`",
                settings.rounds, settings.hot_rounds
            )
        } else {
            format!("{} round(s)", settings.rounds)
        }
    );
    text.push_str(&noise_table(&sets));
    text.push_str("\n### Median of each copy\n\n");
    text.push_str(&table(rows, "main-b", "main-a"));
    text.push('\n');
    text.push_str(&sustained_table(rows));
    text.push_str(&format!("\n{}\n\n{timing}\n", settings_note(settings)));
    let unmeasured = raw.iter().any(|(_, _, _, r)| r.is_err());
    (text, unmeasured)
}

/// What a runtime does before it acknowledges a write, for the head-to-head.
fn durability(label: &str) -> &'static str {
    match label {
        "celld-bucket" | "cello" => "bucket: each write is proven by an upload",
        "celld-fleet-3" => "a peer's fsync, or the bucket when there is no peer",
        "workerd" => "bucket (cluster mode)",
        _ => "replicated local disk; flushed to the bucket later (about a minute)",
    }
}

/// Writes to an actor, stops the runtime, deletes its local state, starts it
/// again from the bucket alone, and expects the next write to continue the
/// count. The wait before the stop lets a write-behind runtime flush.
async fn restore_check(ctx: &Ctx, spec: &Spec) -> Result<String, String> {
    let bucket = format!(
        "s3b-{}-r{}",
        ctx.run,
        ctx.trials.fetch_add(1, Ordering::Relaxed)
    );
    create_bucket(&ctx.endpoint, &ctx.creds, &bucket).await?;
    let proxy = Proxy::start(
        "127.0.0.1:0",
        ctx.endpoint.trim_start_matches("http://").to_owned(),
        bucket.clone(),
        Classifier::default_layout(),
    )
    .await;
    let dir = ctx.work.join(format!("{bucket}-restore"));
    let start = |dir: PathBuf| {
        let (proxy_url, bucket) = (proxy.url.clone(), bucket.clone());
        async move {
            launch(
                spec,
                &dir,
                &ctx.fixture,
                &bucket,
                &proxy_url,
                &ctx.creds,
                60,
                &ctx.client,
            )
            .await
        }
    };
    let running = start(dir.clone()).await?;
    let steps = (0..3)
        .map(|i| Step {
            at: Duration::from_millis(200 * i),
            path: "/agent/restore/write".into(),
            want: Some(i + 1),
        })
        .collect();
    drive(&running.publics, vec![steps]).await?;
    let wait = Duration::from_secs(positive("S3BENCH_RESTORE_WAIT_S", 90));
    tokio::time::sleep(wait).await;
    drop(running);
    tokio::time::sleep(Duration::from_secs(2)).await;
    std::fs::remove_dir_all(&dir).map_err(|e| format!("could not wipe the local state: {e}"))?;
    let begun = Instant::now();
    let running = start(dir).await?;
    let mut last = String::new();
    while begun.elapsed() < Duration::from_secs(120) {
        let one = vec![vec![Step {
            at: Duration::ZERO,
            path: "/agent/restore/write".into(),
            want: Some(4),
        }]];
        match drive(&running.publics, one).await {
            Ok(_) => {
                return Ok(format!(
                "the write after the restart continued the count (n=4), {:.0} s after the restart",
                begun.elapsed().as_secs_f64()
            ))
            }
            Err(reason) => last = reason,
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    Err(format!(
        "the last acknowledged write was not readable after 120 s: {last}"
    ))
}

fn h2h_report(
    rows: &[Row],
    restores: &[(String, Result<String, String>)],
    settings: &Settings,
    timing: &str,
) -> String {
    let mut text = String::from("## Head to head\n\n");
    text.push_str(&table(rows, "-", "-"));
    text.push_str("\n### Sustained churn\n\n");
    text.push_str(&sustained_table(rows));
    text.push_str("\n### Durability and restore from the bucket alone\n\n");
    text.push_str("| Runtime | A write is acknowledged by | Restore check |\n|---|---|---|\n");
    for spec in &settings.specs {
        let verdict = match restores.iter().find(|(label, _)| *label == spec.label) {
            Some((_, Ok(note))) => format!("pass: {note}"),
            Some((_, Err(reason))) => {
                format!("FAIL or not checked: {}", reason.replace(['|', '\n'], " "))
            }
            None => "not checked".to_owned(),
        };
        text.push_str(&format!(
            "| {} | {} | {verdict} |\n",
            spec.label,
            durability(&spec.label)
        ));
    }
    text.push_str(&format!("\n{}\n\n{timing}\n", settings_note(settings)));
    text
}

fn main() {
    let settings = settings();
    let creds = Creds {
        key: std::env::var("AWS_ACCESS_KEY_ID")
            .expect("AWS_ACCESS_KEY_ID must name the store's key"),
        secret: std::env::var("AWS_SECRET_ACCESS_KEY")
            .expect("AWS_SECRET_ACCESS_KEY must name the store's secret"),
        region: env_text("AWS_REGION").unwrap_or_else(|| "us-east-1".into()),
    };
    let endpoint = env_text("S3BENCH_S3_ENDPOINT")
        .expect("S3BENCH_S3_ENDPOINT must be the store's http://host:port")
        .trim_end_matches('/')
        .to_owned();
    assert!(
        !endpoint.trim_start_matches("http://").contains('/') && endpoint.starts_with("http://"),
        "S3BENCH_S3_ENDPOINT must be http://host:port"
    );
    let out_dir = env_text("S3BENCH_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| target_dir().join("s3bench"));
    std::fs::create_dir_all(&out_dir).expect("create the output directory");
    let work = tempfile::TempDir::new().expect("create temp dir");
    let ctx = Ctx {
        endpoint,
        creds,
        run: format!(
            "{:x}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs())
        ),
        fixture: Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/s3bench"),
        work: work.path().to_owned(),
        client: reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("build http client"),
        trials: AtomicUsize::new(0),
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build the runtime");
    let started = Instant::now();
    let raw = runtime.block_on(run_all(&ctx, &settings));
    let rows = rows(&raw, &settings);
    let timing = durations_note(&raw, started.elapsed());
    let mut restores: Vec<(String, Result<String, String>)> = Vec::new();
    if settings.h2h && env_text("S3BENCH_RESTORE").as_deref() != Some("0") {
        for spec in &settings.specs {
            eprintln!("s3bench: restore check {}", spec.label);
            let result = runtime.block_on(restore_check(&ctx, spec));
            restores.push((spec.label.clone(), result));
        }
    }
    let (report, fail) = if settings.h2h {
        (h2h_report(&rows, &restores, &settings, &timing), false)
    } else if settings.noise {
        noise_report(&raw, &rows, &settings, &timing)
    } else {
        compare_report(&rows, &settings, &timing)
    };

    let document = json!({
        "git_sha": git(&["rev-parse", "HEAD"]),
        "mode": if settings.noise { "noise" } else if settings.h2h { "h2h" } else { "compare" },
        "restore": restores.iter().map(|(label, result)| json!({
            "runtime": label,
            "durability": durability(label),
            "ok": result.is_ok(),
            "note": match result { Ok(n) => n, Err(e) => e },
        })).collect::<Vec<_>>(),
        "rounds": settings.rounds,
        "hot_rounds": settings.hot_rounds,
        "margin_pct": MARGIN_PCT,
        "margin_requests": MARGIN_REQUESTS,
        "hot_margin_requests": HOT_MARGIN_REQUESTS,
        "rows": rows.iter().map(|r| json!({
            "workload": r.workload,
            "runtime": r.runtime,
            "measured": r.result.as_ref().ok().map(measured_json),
            "not_evaluated": r.result.as_ref().err(),
        })).collect::<Vec<_>>(),
        "trials": raw.iter().map(|(round, workload, label, result)| json!({
            "round": round + 1,
            "workload": workload.name(),
            "runtime": label,
            "measured": result.as_ref().ok().map(|t| measured_json(&t.measured)),
            "phases": result.as_ref().ok().map(|t| t.phases.clone()),
            "seconds": result.as_ref().ok().map(|t| t.seconds),
            "not_evaluated": result.as_ref().err(),
        })).collect::<Vec<_>>(),
        "gate": if settings.noise || settings.h2h { Value::Null } else {
            json!(tri_text(verdict(&gate(&rows, "celld-pr", "celld-main"))))
        },
    });
    std::fs::write(
        out_dir.join("results.json"),
        serde_json::to_string_pretty(&document).expect("serialize results") + "\n",
    )
    .expect("write results");
    std::fs::write(out_dir.join("report.md"), &report).expect("write the report");
    out(&report);
    out(&format!("results written to {}\n", out_dir.display()));
    if fail {
        eprintln!("s3bench: failed (see the report)");
        std::process::exit(1);
    }
}
