// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// The workload definitions, key-family and billing-class rules and the accounting tests follow
// its s3bench tool; the code is rewritten in Rust.
//! The accounting of the `s3bench` target as pure functions: how a recorded
//! bucket request is billed and which key family it belongs to, what a bucket
//! holds, write-latency percentiles, how rounds are aggregated, the 5 % gate on
//! request counts, and the markdown that reports them.
//!
//! The bench targets have no test harness, so the library includes this file
//! under `cfg(test)` (see `lib.rs`) and its tests run with `cargo test -p celld
//! --lib`. It depends only on `serde_json` and `std` for that reason.
//!
//! Billing follows the R2 request classes: class A is PUT, POST, LIST and COPY;
//! class B is GET and HEAD; a single-key DELETE is free, but a bulk
//! `POST ?delete` is a POST and so class A. A request the store refused as
//! unauthenticated (401 or 403) is not billed. Every other failure, such as a
//! 412 from a conditional write, is.
//!
//! A verdict is three-valued like the gates of `birth_registry`: `Some(true)`
//! passes, `Some(false)` fails, `None` is not evaluated. A missing, zero or
//! failed input never reads as a pass.
#![allow(dead_code)]

use std::collections::BTreeMap;

use serde_json::{json, Value};

/// Pass, fail, or not evaluated.
pub type Tri = Option<bool>;

/// The most that the PR build's class A or class B may exceed main's by, in
/// percent, before the gate fails.
pub const MARGIN_PCT: u64 = 5;
/// A rise of at most this many requests never fails the gate, whatever its
/// percentage: a workload with a small count (about 30 class A requests) varies
/// by up to 2 requests between identical builds, which is several percent.
pub const MARGIN_REQUESTS: u64 = 2;
/// The request floor for `hot`. Its class A and class B trade against each
/// other with how many concurrent writes share one ownership read, so its class
/// B moves by about 4 requests between identical builds even as a median of 9.
pub const HOT_MARGIN_REQUESTS: u64 = 5;

/// The request floor of a workload's gate.
pub fn margin_requests(workload: &str) -> u64 {
    if workload == "hot" {
        HOT_MARGIN_REQUESTS
    } else {
        MARGIN_REQUESTS
    }
}

/// A bucket request as the counting proxy saw it: the path and query are as
/// sent, so still percent-encoded, and the path starts with the bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub method: String,
    pub path: String,
    pub query: String,
    pub status: u16,
}

/// How a request is billed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Billing {
    A,
    B,
    Free,
    /// 401 or 403: the store did not serve it, so nothing is billed.
    AuthFailed,
    /// A method no class covers.
    Unbilled,
}

/// A request after classification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Classified {
    /// The billed method: a `GET` with `list-type=2` is a `LIST`.
    pub method: String,
    /// The key, or for a LIST the listed prefix, percent-decoded and without
    /// the bucket.
    pub key: String,
    pub family: String,
    pub billing: Billing,
}

/// Percent-decodes `text`. In a path a `+` is a plus; in a query it is a space.
fn unescape(text: &str, plus_is_space: bool) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let hex = |i: usize| bytes.get(i).and_then(|b| (*b as char).to_digit(16));
        match bytes[at] {
            b'%' => match (hex(at + 1), hex(at + 2)) {
                (Some(high), Some(low)) => {
                    out.push((high * 16 + low) as u8);
                    at += 3;
                    continue;
                }
                _ => out.push(b'%'),
            },
            b'+' if plus_is_space => out.push(b' '),
            other => out.push(other),
        }
        at += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The query's parameters, decoded once; a repeated name keeps its last value.
fn params(query: &str) -> BTreeMap<String, String> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            (unescape(name, true), unescape(value, true))
        })
        .collect()
}

/// The key family of a key: its prefix with ids and cell names masked as `*`,
/// so requests for different cells group. The bucket is not part of the key.
pub fn family(key: &str) -> String {
    let key = key.trim_matches('/');
    if key.is_empty() {
        return "bucket/".to_owned();
    }
    let parts: Vec<&str> = key.split('/').collect();
    let (top, rest) = (parts[0], &parts[1..]);
    if rest.is_empty() {
        return format!("{top}/");
    }
    match top {
        "cells" => match rest.get(1) {
            // cells/<cell>/<what>/...: the cell id is skipped. The claim marker sits
            // under `ltx/` and is no LTX, so its requests are a family of their own.
            Some(&"ltx") if rest.get(2) == Some(&"claim.json") => "cells/*/claim".to_owned(),
            Some(&"ltx") => "cells/*/ltx".to_owned(),
            Some(what) => format!("cells/*/{what}"),
            None => "cells/".to_owned(),
        },
        "log" if rest.get(1) == Some(&"bundle") => "log/*/bundle".to_owned(),
        "nodes" => "nodes/".to_owned(),
        "fleet" => format!("fleet/{}", rest[0]),
        // Workerd's cluster layout: v1/do/<namespace>/<actor>/<what>, plus
        // v1/alarms and v1/wake.
        "v1" => match (rest[0], rest.get(3)) {
            ("do", Some(what)) => format!("v1/do/*/{what}"),
            ("do", None) => "v1/do/".to_owned(),
            (other, _) => format!("v1/{other}"),
        },
        other => format!("{other}/"),
    }
}

/// Key prefixes whose traffic is the workload's own cost. Leases (`nodes/`),
/// fleet records, deploy objects and bucket-level requests are shared overhead
/// and fall outside.
pub const WORKLOAD_PREFIXES: [&str; 6] = [
    "cells/",
    "log/",
    "wake/",
    "v1/do/",
    "v1/alarms/",
    "v1/wake/",
];

/// Whether a classified key (or LIST prefix) is the workload's own traffic.
pub fn is_workload(key: &str) -> bool {
    WORKLOAD_PREFIXES
        .iter()
        .any(|prefix| key.starts_with(prefix))
}

/// Billing of a billed method and the status the store answered it with.
pub fn billing(method: &str, status: u16) -> Billing {
    if matches!(status, 401 | 403) {
        return Billing::AuthFailed;
    }
    match method {
        "PUT" | "POST" | "LIST" | "COPY" => Billing::A,
        "GET" | "HEAD" => Billing::B,
        "DELETE" => Billing::Free,
        _ => Billing::Unbilled,
    }
}

/// Classifies one recorded request.
pub fn classify(record: &Record) -> Classified {
    let path = record.path.trim_start_matches('/');
    let key = path.split_once('/').map_or("", |(_, key)| key);
    let mut key = unescape(key, false);
    let mut method = record.method.to_ascii_uppercase();
    if method == "GET" {
        let params = params(&record.query);
        // Only the exact parameter makes a listing: `list-type=20`, or a
        // value that merely contains the text, stays a GET. A listing names a
        // prefix, not a key.
        if params.get("list-type").map(String::as_str) == Some("2") {
            method = "LIST".to_owned();
            key = params.get("prefix").cloned().unwrap_or_default();
        }
    }
    let billing = billing(&method, record.status);
    Classified {
        family: family(&key),
        method,
        key,
        billing,
    }
}

/// Request counts by billing class.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Classes {
    pub a: u64,
    pub b: u64,
    pub free: u64,
    pub auth_failed: u64,
}

impl Classes {
    fn add(&mut self, billing: Billing) {
        match billing {
            Billing::A => self.a += 1,
            Billing::B => self.b += 1,
            Billing::Free => self.free += 1,
            Billing::AuthFailed => self.auth_failed += 1,
            Billing::Unbilled => {}
        }
    }

    fn json(&self) -> Value {
        json!({"class_a": self.a, "class_b": self.b, "free": self.free,
               "auth_failed": self.auth_failed})
    }
}

/// What a window of requests cost.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub total: u64,
    /// Every request.
    pub all: Classes,
    /// Requests whose key is under [`WORKLOAD_PREFIXES`].
    pub workload: Classes,
    /// `METHOD family` to count, for every request.
    pub families: BTreeMap<String, u64>,
}

pub fn summarize(records: &[Record]) -> Summary {
    let mut summary = Summary::default();
    for record in records {
        let request = classify(record);
        summary.total += 1;
        summary.all.add(request.billing);
        if is_workload(&request.key) {
            summary.workload.add(request.billing);
        }
        *summary
            .families
            .entry(format!("{} {}", request.method, request.family))
            .or_default() += 1;
    }
    summary
}

/// What a bucket holds under the workload's prefixes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Inventory {
    pub objects: u64,
    pub bytes: u64,
    /// Family to (objects, bytes).
    pub families: BTreeMap<String, (u64, u64)>,
}

/// Totals objects and bytes of the `(key, size)` pairs under the workload's
/// prefixes, by key family. Keys outside them (leases, deploy objects) are not
/// the workload's.
pub fn inventory(entries: &[(String, u64)]) -> Inventory {
    let mut held = Inventory::default();
    for (key, size) in entries.iter().filter(|(key, _)| is_workload(key)) {
        held.objects += 1;
        held.bytes += size;
        let family = held.families.entry(family(key)).or_default();
        family.0 += 1;
        family.1 += size;
    }
    held
}

/// Write latency in milliseconds.
#[derive(Clone, Debug, PartialEq)]
pub struct Latency {
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
    pub samples: usize,
}

/// Nearest-rank percentiles; `None` for no samples, or a sample that is not a
/// finite number.
pub fn latency(samples_ms: &[f64]) -> Option<Latency> {
    if samples_ms.is_empty() || samples_ms.iter().any(|s| !s.is_finite()) {
        return None;
    }
    let mut ordered = samples_ms.to_vec();
    ordered.sort_by(f64::total_cmp);
    let at = |p: usize| ordered[(ordered.len() * p).div_ceil(100).max(1) - 1];
    Some(Latency {
        p50: at(50),
        p95: at(95),
        p99: at(99),
        samples: ordered.len(),
    })
}

/// What one runtime measured on one workload, over one or more rounds.
#[derive(Clone, Debug, PartialEq)]
pub struct Measured {
    pub workload: Classes,
    pub all: Classes,
    pub families: BTreeMap<String, u64>,
    pub stored: Inventory,
    pub latency: Option<Latency>,
    /// What the sustained-churn workload adds; `None` for the others.
    pub sustained: Option<Sustained>,
    /// Rounds this is the aggregate of.
    pub rounds: usize,
}

/// The lower median: with an even count, the lower of the two middle values,
/// so the result is always one that was measured.
pub fn median<T: Copy + PartialOrd>(values: &[T]) -> Option<T> {
    let mut ordered = values.to_vec();
    ordered.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    (!ordered.is_empty()).then(|| ordered[(ordered.len() - 1) / 2])
}

/// The median of each figure across rounds. Families come from the round whose
/// workload class A is the median, so they stay one real round's breakdown.
pub fn aggregate(rounds: &[Measured]) -> Option<Measured> {
    let m = |f: fn(&Measured) -> u64| median(&rounds.iter().map(f).collect::<Vec<_>>());
    let classes = |f: fn(&Measured) -> &Classes| -> Option<Classes> {
        let n =
            |g: fn(&Classes) -> u64| median(&rounds.iter().map(|r| g(f(r))).collect::<Vec<_>>());
        Some(Classes {
            a: n(|c| c.a)?,
            b: n(|c| c.b)?,
            free: n(|c| c.free)?,
            auth_failed: n(|c| c.auth_failed)?,
        })
    };
    let representative = {
        let mut by_a: Vec<&Measured> = rounds.iter().collect();
        by_a.sort_by_key(|r| r.workload.a);
        *by_a.get(rounds.len().checked_sub(1)? / 2)?
    };
    let latencies: Vec<&Latency> = rounds.iter().filter_map(|r| r.latency.as_ref()).collect();
    let pick = |f: fn(&Latency) -> f64| median(&latencies.iter().map(|l| f(l)).collect::<Vec<_>>());
    Some(Measured {
        workload: classes(|r| &r.workload)?,
        all: classes(|r| &r.all)?,
        families: representative.families.clone(),
        stored: Inventory {
            objects: m(|r| r.stored.objects)?,
            bytes: m(|r| r.stored.bytes)?,
            families: representative.stored.families.clone(),
        },
        latency: match (pick(|l| l.p50), pick(|l| l.p95), pick(|l| l.p99)) {
            (Some(p50), Some(p95), Some(p99)) => Some(Latency {
                p50,
                p95,
                p99,
                samples: latencies.iter().map(|l| l.samples).sum(),
            }),
            _ => None,
        },
        sustained: representative.sustained.clone(),
        rounds: rounds.len(),
    })
}

/// The sustained-churn workload: a fixed number of actors awake at all times,
/// each living [`ACTOR_LIFETIME_S`] seconds and writing about every
/// [`WRITE_EVERY_S`], replaced by a fresh one when it ends.
pub const ACTOR_LIFETIME_S: u64 = 60;
pub const WRITE_EVERY_S: f64 = 10.0;
/// Each interval between an actor's writes varies by up to this share.
pub const JITTER: f64 = 0.2;
/// A write acknowledged later than this counts as slow.
pub const SLOW_MS: f64 = 1000.0;
/// The cost model's population: this many agents awake at once, all month.
pub const PROJECTED_CONCURRENT: f64 = 10_000.0;
pub const MONTH_SECONDS: f64 = 730.0 * 3600.0;

/// Prices in dollars per request: S3 Standard (GET, PUT and LIST; a DELETE is
/// free) and R2 (class A and class B).
pub struct Rates {
    pub name: &'static str,
    pub class_a: f64,
    pub class_b: f64,
}

pub const S3_RATES: Rates = Rates {
    name: "S3",
    class_a: 0.005 / 1000.0,
    class_b: 0.0004 / 1000.0,
};
pub const R2_RATES: Rates = Rates {
    name: "R2",
    class_a: 4.50 / 1_000_000.0,
    class_b: 0.36 / 1_000_000.0,
};

/// A seeded generator for the write schedule: splitmix64, so a run and its
/// comparison run draw the same jitter.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `[0, 1)`.
    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// One scheduled write: seconds after the run starts, and the actor it is for
/// (numbered across the run, so a replacement is a new actor).
#[derive(Clone, Debug, PartialEq)]
pub struct Event {
    pub at_s: f64,
    pub actor: u64,
}

/// The writes of every slot until `total_s`. A slot is one place in the awake
/// population: its first actor is born at an offset spread evenly over
/// `ramp_s`, writes at birth and then every [`WRITE_EVERY_S`] (+-[`JITTER`],
/// seeded), and after [`ACTOR_LIFETIME_S`] is replaced by a new actor, so every
/// slot is occupied from the end of the ramp on.
pub fn schedule(slots: usize, ramp_s: f64, total_s: f64, seed: u64) -> Vec<Vec<Event>> {
    let mut rng = Rng::new(seed);
    let mut next_actor = 0u64;
    (0..slots)
        .map(|slot| {
            let mut events = Vec::new();
            let mut born = ramp_s * slot as f64 / slots.max(1) as f64;
            while born < total_s {
                let actor = next_actor;
                next_actor += 1;
                let mut at = born;
                while at < born + ACTOR_LIFETIME_S as f64 && at < total_s {
                    events.push(Event { at_s: at, actor });
                    at += WRITE_EVERY_S * (1.0 + JITTER * (2.0 * rng.unit() - 1.0));
                }
                born += ACTOR_LIFETIME_S as f64;
            }
            events
        })
        .collect()
}

/// What the hold of a sustained-churn run measured, besides the requests.
#[derive(Clone, Debug, PartialEq)]
pub struct Sustained {
    /// Actors awake during the hold.
    pub actors: u64,
    pub hold_s: u64,
    /// Writes the population should have made in the hold.
    pub scheduled: u64,
    /// Of those, the ones that failed, were acknowledged after [`SLOW_MS`], or
    /// were never sent or never acknowledged.
    pub bad: u64,
}

impl Sustained {
    /// Actor lifetimes the hold covers: the awake actors for the hold's length,
    /// in units of one lifetime.
    pub fn lifetimes(&self) -> f64 {
        self.actors as f64 * self.hold_s as f64 / ACTOR_LIFETIME_S as f64
    }

    /// Failed or slow writes as a share of the scheduled ones, in tenths of a
    /// percent; `None` when none were scheduled.
    pub fn bad_permille(&self) -> Option<i128> {
        (self.scheduled != 0).then(|| i128::from(self.bad) * 1000 / i128::from(self.scheduled))
    }
}

/// Scores each scheduled write of the hold: `events` is, per write, its time
/// and the milliseconds its acknowledgement took, or `None` for a write that
/// failed or was never sent or acknowledged. Returns `(scheduled, bad,
/// latencies of the acknowledged ones)` for writes whose time lies in
/// `[from_s, to_s)`.
pub fn score_hold(events: &[(f64, Option<f64>)], from_s: f64, to_s: f64) -> (u64, u64, Vec<f64>) {
    let (mut scheduled, mut bad, mut latencies) = (0, 0, Vec::new());
    for (_, outcome) in events.iter().filter(|(at, _)| *at >= from_s && *at < to_s) {
        scheduled += 1;
        match outcome {
            Some(ms) if *ms <= SLOW_MS => latencies.push(*ms),
            Some(ms) => {
                bad += 1;
                latencies.push(*ms);
            }
            None => bad += 1,
        }
    }
    (scheduled, bad, latencies)
}

/// Requests of one class per actor lifetime.
pub fn per_lifetime(count: u64, sustained: &Sustained) -> f64 {
    let lifetimes = sustained.lifetimes();
    if lifetimes > 0.0 {
        count as f64 / lifetimes
    } else {
        0.0
    }
}

/// The projected monthly request cost, in dollars, of [`PROJECTED_CONCURRENT`]
/// agents awake all month, each living [`ACTOR_LIFETIME_S`] seconds: about 438
/// million actors, each costing what one lifetime of the hold cost.
pub fn projected_monthly(a_per_lifetime: f64, b_per_lifetime: f64, rates: &Rates) -> f64 {
    let lifetimes = PROJECTED_CONCURRENT * MONTH_SECONDS / ACTOR_LIFETIME_S as f64;
    lifetimes * (a_per_lifetime * rates.class_a + b_per_lifetime * rates.class_b)
}

fn dollars(amount: f64) -> String {
    format!("${}", thousands(amount.round() as u64))
}

/// The sustained-churn rows as a markdown table.
pub fn sustained_table(rows: &[Row]) -> String {
    let mut text = String::from(
        "| Workload | Runtime | Class A per actor | Class B per actor | Failed or slow writes | p99 write \
         | Monthly cost at S3 rates | Monthly cost at R2 rates |\n|---|---|--:|--:|--:|--:|--:|--:|\n",
    );
    for row in rows {
        let Ok(m) = &row.result else { continue };
        let Some(s) = &m.sustained else { continue };
        let (a, b) = (per_lifetime(m.workload.a, s), per_lifetime(m.workload.b, s));
        let share = s.bad_permille().map_or_else(
            || "n/a".to_owned(),
            |p| format_permille(p).trim_start_matches('+').to_owned(),
        );
        text.push_str(&format!(
            "| {} | {} | {a:.2} | {b:.2} | {} of {} ({share}) | {} | {} | {} |\n",
            row.workload,
            row.runtime,
            s.bad,
            s.scheduled,
            m.latency
                .as_ref()
                .map_or_else(|| "n/a".to_owned(), |l| ms(l.p99)),
            dollars(projected_monthly(a, b, &S3_RATES)),
            dollars(projected_monthly(a, b, &R2_RATES)),
        ));
    }
    text
}

/// One cell of the comparison: a runtime on a workload, either measured or not
/// evaluated with the reason.
#[derive(Clone, Debug)]
pub struct Row {
    pub workload: String,
    pub runtime: String,
    pub result: Result<Measured, String>,
}

/// The class A and class B counts the gate reads and the table shows.
pub fn gated(measured: &Measured) -> (u64, u64) {
    (measured.workload.a, measured.workload.b)
}

/// Whether `pr` is within the margin of `main`: a rise fails only when it is
/// more than [`MARGIN_PCT`] **and** more than `requests` requests (the
/// workload's floor, [`margin_requests`]). A
/// zero `main` gives no ratio, so it is not evaluated rather than passed or
/// failed. Integer maths: a count never rounds into the margin.
pub fn within_margin(pr: u64, main: u64, requests: u64) -> Tri {
    if main == 0 {
        return None;
    }
    Some(pr <= margin_limit(main, requests))
}

/// The largest count of `pr` that still passes against `main` with the
/// request floor `requests` (see [`margin_requests`]).
pub fn margin_limit(main: u64, requests: u64) -> u64 {
    let by_percent = u128::from(main) * u128::from(100 + MARGIN_PCT) / 100;
    let by_requests = u128::from(main) + u128::from(requests);
    u64::try_from(by_percent.max(by_requests)).unwrap_or(u64::MAX)
}

/// One compared figure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GateLine {
    pub workload: String,
    pub class: &'static str,
    pub pr: Option<u64>,
    pub main: Option<u64>,
    pub verdict: Tri,
}

fn find<'a>(rows: &'a [Row], workload: &str, runtime: &str) -> Option<&'a Measured> {
    rows.iter()
        .find(|r| r.workload == workload && r.runtime == runtime)
        .and_then(|r| r.result.as_ref().ok())
}

fn workloads(rows: &[Row]) -> Vec<&str> {
    let mut seen: Vec<&str> = Vec::new();
    for row in rows {
        if !seen.contains(&row.workload.as_str()) {
            seen.push(&row.workload);
        }
    }
    seen
}

/// The gate: for each workload, class A and class B of `subject` against
/// `base`.
pub fn gate(rows: &[Row], subject: &str, base: &str) -> Vec<GateLine> {
    let mut lines = Vec::new();
    for workload in workloads(rows) {
        let pr = find(rows, workload, subject).map(gated);
        let main = find(rows, workload, base).map(gated);
        for (class, pick) in [("A", 0), ("B", 1)] {
            let pick = |figures: (u64, u64)| if pick == 0 { figures.0 } else { figures.1 };
            let (pr, main) = (pr.map(pick), main.map(pick));
            lines.push(GateLine {
                workload: workload.to_owned(),
                class,
                pr,
                main,
                verdict: match (pr, main) {
                    (Some(pr), Some(main)) => within_margin(pr, main, margin_requests(workload)),
                    _ => None,
                },
            });
        }
    }
    lines
}

/// All lines passed; one failed fails; otherwise not evaluated. Nothing to
/// compare is not evaluated.
pub fn verdict(lines: &[GateLine]) -> Tri {
    if lines.iter().any(|l| l.verdict == Some(false)) {
        Some(false)
    } else if lines.is_empty() || lines.iter().any(|l| l.verdict.is_none()) {
        None
    } else {
        Some(true)
    }
}

/// Whether any workload row of `runtime` could not be measured. The job treats
/// that as a failure for the build under test, not as a skipped row.
pub fn failed_workloads(rows: &[Row], runtime: &str) -> Vec<String> {
    rows.iter()
        .filter(|r| r.runtime == runtime && r.result.is_err())
        .map(|r| r.workload.clone())
        .collect()
}

/// `pr` against `main` in tenths of a percent, rounded toward zero; `None`
/// when `main` is zero.
pub fn delta_permille(pr: u64, main: u64) -> Option<i128> {
    (main != 0).then(|| (i128::from(pr) - i128::from(main)) * 1000 / i128::from(main))
}

pub fn format_permille(permille: i128) -> String {
    let sign = if permille < 0 { "-" } else { "+" };
    let magnitude = permille.unsigned_abs();
    format!("{sign}{}.{}%", magnitude / 10, magnitude % 10)
}

fn delta(pr: u64, main: u64) -> String {
    delta_permille(pr, main).map_or_else(|| "n/a".to_owned(), format_permille)
}

fn ms(value: f64) -> String {
    format!("{value:.0} ms")
}

fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// The comparison as a markdown table. `subject` rows carry the change against
/// `base` for the same workload.
pub fn table(rows: &[Row], subject: &str, base: &str) -> String {
    let mut text = String::from(
        "| Workload | Runtime | Class A | Class B | All A | All B | Stored bytes | p50 | p95 | p99 | \
         A vs main | B vs main |\n|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|\n",
    );
    for row in rows {
        match &row.result {
            Err(reason) => text.push_str(&format!(
                "| {} | {} | not evaluated: {} | | | | | | | | | |\n",
                row.workload,
                row.runtime,
                reason.replace(['|', '\n'], " ")
            )),
            Ok(m) => {
                let (a, b) = gated(m);
                let (da, db) = match find(rows, &row.workload, base) {
                    Some(main) if row.runtime == subject => {
                        (delta(a, main.workload.a), delta(b, main.workload.b))
                    }
                    _ => ("".to_owned(), "".to_owned()),
                };
                let (p50, p95, p99) = m.latency.as_ref().map_or_else(
                    || ("n/a".to_owned(), "n/a".to_owned(), "n/a".to_owned()),
                    |l| (ms(l.p50), ms(l.p95), ms(l.p99)),
                );
                text.push_str(&format!(
                    "| {} | {} | {} | {} | {} | {} | {} | {p50} | {p95} | {p99} | {da} | {db} |\n",
                    row.workload,
                    row.runtime,
                    thousands(a),
                    thousands(b),
                    thousands(m.all.a),
                    thousands(m.all.b),
                    thousands(m.stored.bytes),
                ));
            }
        }
    }
    text
}

fn tri(verdict: Tri) -> &'static str {
    match verdict {
        Some(true) => "pass",
        Some(false) => "FAIL",
        None => "not evaluated",
    }
}

/// The gate as a markdown table, then its overall verdict.
pub fn gate_table(lines: &[GateLine]) -> String {
    let mut text = format!(
        "| Workload | Class | PR | main | Change | Limit (+{MARGIN_PCT}% or +{MARGIN_REQUESTS}, +{HOT_MARGIN_REQUESTS} for hot) | Verdict |\n\
         |---|---|--:|--:|--:|--:|---|\n"
    );
    let show = |n: Option<u64>| n.map_or_else(|| "n/a".to_owned(), thousands);
    for line in lines {
        let change = match (line.pr, line.main) {
            (Some(pr), Some(main)) => delta(pr, main),
            _ => "n/a".to_owned(),
        };
        let limit = line.main.map_or_else(
            || "n/a".to_owned(),
            |m| thousands(margin_limit(m, margin_requests(&line.workload))),
        );
        text.push_str(&format!(
            "| {} | {} | {} | {} | {change} | {limit} | {} |\n",
            line.workload,
            line.class,
            show(line.pr),
            show(line.main),
            tri(line.verdict)
        ));
    }
    text.push_str(&format!("\nGate: **{}**\n", tri(verdict(lines))));
    text
}

/// The per-family counts of a measured cell, for the details of a report.
pub fn families_table(rows: &[Row]) -> String {
    let mut text =
        String::from("| Workload | Runtime | Request family | Count |\n|---|---|---|--:|\n");
    for row in rows {
        if let Ok(m) = &row.result {
            for (family, count) in &m.families {
                text.push_str(&format!(
                    "| {} | {} | `{family}` | {} |\n",
                    row.workload,
                    row.runtime,
                    thousands(*count)
                ));
            }
        }
    }
    text
}

/// The spread of one figure across rounds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Spread {
    pub min: u64,
    pub max: u64,
    pub median: u64,
    /// `(max - min) / median` in tenths of a percent; `None` when the median
    /// is zero.
    pub permille: Option<i128>,
}

pub fn spread(values: &[u64]) -> Option<Spread> {
    let (min, max, median) = (
        *values.iter().min()?,
        *values.iter().max()?,
        median(values)?,
    );
    Some(Spread {
        min,
        max,
        median,
        permille: (median != 0).then(|| i128::from(max - min) * 1000 / i128::from(median)),
    })
}

/// Whether a spread is inside the gate's margin. A count so small that one
/// request exceeds the margin cannot be gated, and says so by failing here.
pub fn spread_within_margin(spread: &Spread) -> Tri {
    spread
        .permille
        .map(|permille| permille <= i128::from(MARGIN_PCT) * 10)
}

/// The main-against-main table: per workload and class, every round's value
/// of both copies of main, their spread, and the verdict on it.
pub fn noise_table(rows: &[(String, &'static str, Vec<u64>)]) -> String {
    let mut text = format!(
        "| Workload | Class | Values (all rounds, both copies) | Median | Spread | Within {MARGIN_PCT}% | \
         Under 20 |\n|---|---|---|--:|--:|---|---|\n"
    );
    for (workload, class, values) in rows {
        let Some(s) = spread(values) else { continue };
        let listed: Vec<String> = values.iter().map(u64::to_string).collect();
        text.push_str(&format!(
            "| {workload} | {class} | {} | {} | {} | {} | {} |\n",
            listed.join(", "),
            thousands(s.median),
            s.permille.map_or_else(
                || "n/a".to_owned(),
                |p| format_permille(p).trim_start_matches('+').to_owned()
            ),
            tri(spread_within_margin(&s)),
            if s.median < 20 {
                "yes: one request exceeds the margin"
            } else {
                "no"
            },
        ));
    }
    text
}

/// A measured cell as JSON, for the results file.
pub fn measured_json(m: &Measured) -> Value {
    json!({
        "rounds": m.rounds,
        "workload": m.workload.json(),
        "all": m.all.json(),
        "families": m.families,
        "stored": {
            "objects": m.stored.objects,
            "bytes": m.stored.bytes,
            "families": m.stored.families.iter()
                .map(|(f, (o, b))| (f.clone(), json!({"objects": o, "bytes": b})))
                .collect::<BTreeMap<_, _>>(),
        },
        "sustained": m.sustained.as_ref().map(|s| json!({
            "actors": s.actors,
            "hold_s": s.hold_s,
            "scheduled": s.scheduled,
            "failed_or_slow": s.bad,
            "class_a_per_actor": per_lifetime(m.workload.a, s),
            "class_b_per_actor": per_lifetime(m.workload.b, s),
            "monthly_usd_s3": projected_monthly(per_lifetime(m.workload.a, s), per_lifetime(m.workload.b, s), &S3_RATES),
            "monthly_usd_r2": projected_monthly(per_lifetime(m.workload.a, s), per_lifetime(m.workload.b, s), &R2_RATES),
        })),
        "latency_ms": m.latency.as_ref().map(|l| json!({
            "p50": l.p50, "p95": l.p95, "p99": l.p99, "samples": l.samples,
        })),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(method: &str, key: &str, query: &str, status: u16) -> Record {
        Record {
            method: method.to_owned(),
            path: if key.is_empty() {
                "/bkt/".to_owned()
            } else {
                format!("/bkt/{key}")
            },
            query: query.to_owned(),
            status,
        }
    }

    fn fixture() -> Vec<Record> {
        vec![
            rec("PUT", "cells/a/ltx/1", "", 200),    // A, workload
            rec("GET", "cells/a/ltx/1", "", 200),    // B, workload
            rec("DELETE", "cells/a/ltx/1", "", 204), // free, workload
            rec("GET", "", "list-type=2&prefix=cells%2Fa%2Fltx%2F", 200), // LIST: A
            rec("GET", "", "list-type=20&prefix=cells/a/ltx/", 200), // not a listing: B
            rec("PUT", "nodes/n0.json", "", 403),    // refused: not billed
            rec("PUT", "v1/do/agents/a1/log/1", "", 200), // A, workload
            rec("GET", "v1/alarms", "", 200),        // B, not workload
        ]
    }

    #[test]
    fn requests_are_billed_by_class_and_by_scope() {
        let summary = summarize(&fixture());
        assert_eq!(summary.total, 8);
        assert_eq!(
            summary.all,
            Classes {
                a: 3,
                b: 3,
                free: 1,
                auth_failed: 1
            }
        );
        // The refused PUT bills nothing; the loose `v1/alarms` GET is B but
        // not the workload's.
        assert_eq!(
            summary.workload,
            Classes {
                a: 3,
                b: 1,
                free: 1,
                auth_failed: 0
            }
        );
        let want: BTreeMap<String, u64> = [
            "DELETE cells/*/ltx",
            "GET bucket/",
            "GET cells/*/ltx",
            "GET v1/alarms",
            "LIST cells/*/ltx",
            "PUT cells/*/ltx",
            "PUT nodes/",
            "PUT v1/do/*/log",
        ]
        .into_iter()
        .map(|family| (family.to_owned(), 1))
        .collect();
        assert_eq!(summary.families, want);
    }

    #[test]
    fn a_bulk_delete_is_class_a_and_a_single_delete_is_free() {
        let bulk = classify(&rec("POST", "", "delete", 200));
        assert_eq!((bulk.method.as_str(), bulk.billing), ("POST", Billing::A));
        let bulk_with_value = classify(&rec("POST", "", "delete=", 200));
        assert_eq!(bulk_with_value.billing, Billing::A);
        let single = classify(&rec("DELETE", "cells/a/ltx/1", "", 204));
        assert_eq!(single.billing, Billing::Free);
        // A failed single delete is still free; a failed bulk one is billed.
        assert_eq!(
            classify(&rec("DELETE", "cells/a/own.json", "", 404)).billing,
            Billing::Free
        );
        assert_eq!(
            classify(&rec("POST", "", "delete", 500)).billing,
            Billing::A
        );
    }

    #[test]
    fn only_a_refusal_as_unauthenticated_is_not_billed() {
        for (status, want) in [
            (401, Billing::AuthFailed),
            (403, Billing::AuthFailed),
            // A failed conditional write is billed.
            (412, Billing::A),
            (404, Billing::A),
            (500, Billing::A),
        ] {
            assert_eq!(
                classify(&rec("PUT", "cells/a/own.json", "", status)).billing,
                want,
                "{status}"
            );
        }
        assert_eq!(
            classify(&rec("GET", "cells/a/own.json", "", 404)).billing,
            Billing::B
        );
        assert_eq!(
            classify(&rec("HEAD", "cells/a/own.json", "", 200)).billing,
            Billing::B
        );
        assert_eq!(
            classify(&rec("PUT", "cells/a/own.json", "", 200)).billing,
            Billing::A
        );
        assert_eq!(
            classify(&rec("OPTIONS", "cells/a/own.json", "", 200)).billing,
            Billing::Unbilled
        );
    }

    #[test]
    fn a_listing_needs_the_exact_parameter_and_is_keyed_by_its_prefix() {
        let prefix = "prefix=cells%2Fa%2Fltx%2F";
        for (query, method, key) in [
            (format!("list-type=2&{prefix}"), "LIST", "cells/a/ltx/"),
            (format!("{prefix}&list-type=2"), "LIST", "cells/a/ltx/"),
            ("list-type=2".to_owned(), "LIST", ""),
            (format!("list-type=20&{prefix}"), "GET", ""),
            (format!("xlist-type=2&{prefix}"), "GET", ""),
            ("foo=list-type=2".to_owned(), "GET", ""),
            ("prefix=list-type%3D2".to_owned(), "GET", ""),
            (
                "list-type=2&prefix=cells%2Fa%2Bb%2Fltx%2F".to_owned(),
                "LIST",
                "cells/a+b/ltx/",
            ),
            (
                "list-type=2&prefix=cells%2Fmy+agent%2Fltx%2F".to_owned(),
                "LIST",
                "cells/my agent/ltx/",
            ),
        ] {
            let got = classify(&rec("GET", "", &query, 200));
            assert_eq!(
                (got.method.as_str(), got.key.as_str()),
                (method, key),
                "{query}"
            );
        }
        // In a path a plus is a plus, and the query of a keyed GET is not a prefix.
        assert_eq!(
            classify(&rec("GET", "cells/a+b/ltx/1", "", 200)).key,
            "cells/a+b/ltx/1"
        );
        let keyed = classify(&rec("GET", "cells/a/ltx/1", "prefix=nodes/", 200));
        assert_eq!(
            (keyed.method.as_str(), keyed.key.as_str()),
            ("GET", "cells/a/ltx/1")
        );
        // A listing is billed class A, by its prefix's scope.
        let listing = classify(&rec("GET", "", "list-type=2&prefix=cells%2Fa%2F", 200));
        assert_eq!(listing.billing, Billing::A);
        assert!(is_workload(&listing.key));
    }

    #[test]
    fn a_malformed_escape_is_kept_not_dropped() {
        assert_eq!(unescape("a%zzb%4", false), "a%zzb%4");
        assert_eq!(unescape("a%2Fb", false), "a/b");
        assert_eq!(unescape("a+b", true), "a b");
    }

    #[test]
    fn scope_covers_the_workload_prefixes_and_not_shared_keys() {
        for (key, want) in [
            ("cells/a/ltx/1", true),
            ("cells/a/own.json", true),
            ("log/n0/bundle/e1.ltxb", true),
            ("wake/waker.json", true),
            ("v1/do/agents/a1/log/1", true),
            ("v1/do/agents/a1/snapshot/2", true),
            ("v1/do/agents/a1/leader.json", true),
            ("v1/alarms/next", true),
            ("nodes/n0.json", false),
            ("fleet/capacity-v1.json", false),
            ("deploy/current.json", false),
            ("bundles/round-9", false),
            ("v1/alarms", false),
            ("", false),
        ] {
            assert_eq!(is_workload(key), want, "{key}");
        }
    }

    #[test]
    fn families_mask_the_cell_and_actor_ids() {
        for (key, want) in [
            ("", "bucket/"),
            ("cells/a/ltx/1", "cells/*/ltx"),
            ("cells/a/ltx/claim.json", "cells/*/claim"),
            ("cells/b/own.json", "cells/*/own.json"),
            ("cells/c", "cells/"),
            ("log/n0/bundle/e1.ltxb", "log/*/bundle"),
            ("nodes/n0.json", "nodes/"),
            ("fleet/capacity-v1.json", "fleet/capacity-v1.json"),
            ("v1/do/agents/a1/log/1", "v1/do/*/log"),
            ("v1/do/agents/a1/leader.json", "v1/do/*/leader.json"),
            ("v1/do/agents", "v1/do/"),
            ("v1/alarms/next", "v1/alarms"),
            ("deploy/x", "deploy/"),
        ] {
            assert_eq!(family(key), want, "{key}");
        }
    }

    #[test]
    fn the_inventory_counts_only_the_workloads_objects_by_family() {
        let held = inventory(&[
            ("cells/a/ltx/1".to_owned(), 100),
            ("cells/a/own.json".to_owned(), 10),
            ("cells/b/ltx/2".to_owned(), 200),
            ("nodes/n0.json".to_owned(), 5000),
        ]);
        assert_eq!((held.objects, held.bytes), (3, 310));
        assert_eq!(held.families["cells/*/ltx"], (2, 300));
        assert_eq!(held.families["cells/*/own.json"], (1, 10));
        assert_eq!(inventory(&[]), Inventory::default());
    }

    #[test]
    fn percentiles_are_nearest_rank_and_need_samples() {
        let hundred: Vec<f64> = (1..=100).map(f64::from).collect();
        let l = latency(&hundred).unwrap();
        assert_eq!((l.p50, l.p95, l.p99, l.samples), (50.0, 95.0, 99.0, 100));
        let one = latency(&[7.0]).unwrap();
        assert_eq!((one.p50, one.p95, one.p99), (7.0, 7.0, 7.0));
        assert_eq!(latency(&[]), None);
        assert_eq!(latency(&[1.0, f64::NAN]), None);
        // Order does not matter.
        assert_eq!(latency(&[3.0, 1.0, 2.0]).unwrap().p50, 2.0);
    }

    fn measured(a: u64, b: u64) -> Measured {
        Measured {
            workload: Classes {
                a,
                b,
                free: 0,
                auth_failed: 0,
            },
            all: Classes {
                a: a + 1,
                b: b + 1,
                free: 0,
                auth_failed: 0,
            },
            families: BTreeMap::from([(format!("PUT x{a}"), a)]),
            stored: Inventory {
                objects: 1,
                bytes: a * 10,
                families: BTreeMap::new(),
            },
            latency: latency(&[a as f64]),
            sustained: None,
            rounds: 1,
        }
    }

    fn row(workload: &str, runtime: &str, result: Result<Measured, &str>) -> Row {
        Row {
            workload: workload.to_owned(),
            runtime: runtime.to_owned(),
            result: result.map_err(str::to_owned),
        }
    }

    #[test]
    fn rounds_aggregate_to_a_measured_median() {
        let got = aggregate(&[measured(10, 5), measured(30, 9), measured(20, 1)]).unwrap();
        assert_eq!(gated(&got), (20, 5));
        assert_eq!(got.stored.bytes, 200);
        assert_eq!(got.rounds, 3);
        // The families are those of the round with the median class A.
        assert_eq!(got.families.keys().next().unwrap(), "PUT x20");
        // An even count takes the lower middle value.
        assert_eq!(
            gated(&aggregate(&[measured(10, 1), measured(20, 2)]).unwrap()),
            (10, 1)
        );
        assert!(aggregate(&[]).is_none());
    }

    #[test]
    fn a_rise_fails_only_above_five_percent_and_above_two_requests() {
        assert_eq!(within_margin(105, 100, MARGIN_REQUESTS), Some(true));
        assert_eq!(within_margin(106, 100, MARGIN_REQUESTS), Some(false));
        assert_eq!(within_margin(0, 100, MARGIN_REQUESTS), Some(true));
        assert_eq!(within_margin(19, 19, MARGIN_REQUESTS), Some(true));
        // A small count: up to 2 more requests always pass, a third fails.
        assert_eq!(within_margin(21, 19, MARGIN_REQUESTS), Some(true));
        assert_eq!(within_margin(22, 19, MARGIN_REQUESTS), Some(false));
        assert_eq!(within_margin(32, 30, MARGIN_REQUESTS), Some(true));
        assert_eq!(within_margin(33, 30, MARGIN_REQUESTS), Some(false));
        // A large count: the percentage decides.
        assert_eq!(within_margin(5_250, 5_000, MARGIN_REQUESTS), Some(true));
        assert_eq!(within_margin(5_251, 5_000, MARGIN_REQUESTS), Some(false));
        assert_eq!(within_margin(1_000_000, 0, MARGIN_REQUESTS), None);
        // `hot` has a floor of 5 requests: 49 passes up to 54, not 51.
        assert_eq!(within_margin(53, 49, margin_requests("hot")), Some(true));
        assert_eq!(within_margin(54, 49, margin_requests("hot")), Some(true));
        assert_eq!(within_margin(55, 49, margin_requests("hot")), Some(false));
        assert_eq!(within_margin(53, 49, margin_requests("churn")), Some(false));
        assert_eq!(within_margin(0, 0, MARGIN_REQUESTS), None);
        assert_eq!(
            within_margin(u64::MAX, u64::MAX, MARGIN_REQUESTS),
            Some(true)
        );
    }

    #[test]
    fn the_gate_never_passes_on_a_missing_or_zero_input() {
        let ok = |a, b| Ok(measured(a, b));
        let rows = [
            row("churn", "celld-pr", ok(100, 200)),
            row("churn", "celld-main", ok(100, 200)),
            row("hot", "celld-pr", ok(50, 80)),
            row("hot", "celld-main", ok(50, 80)),
        ];
        let lines = gate(&rows, "celld-pr", "celld-main");
        assert_eq!(lines.len(), 4);
        assert_eq!(verdict(&lines), Some(true));

        // A class that grew past the margin fails the whole gate.
        let worse = [
            row("churn", "celld-pr", ok(100, 211)),
            row("churn", "celld-main", ok(100, 200)),
        ];
        let lines = gate(&worse, "celld-pr", "celld-main");
        assert_eq!(lines[1].verdict, Some(false));
        assert_eq!(verdict(&lines), Some(false));

        // Main failed to run, or measured nothing: not evaluated, not passed.
        let no_main = [
            row("churn", "celld-pr", ok(100, 200)),
            row("churn", "celld-main", Err("did not start")),
        ];
        assert_eq!(verdict(&gate(&no_main, "celld-pr", "celld-main")), None);
        let zero_main = [
            row("churn", "celld-pr", ok(100, 200)),
            row("churn", "celld-main", ok(0, 0)),
        ];
        assert_eq!(verdict(&gate(&zero_main, "celld-pr", "celld-main")), None);
        // One class not evaluated keeps the gate from passing even when the
        // other passes, but a failure still fails it.
        let mixed = [
            row("churn", "celld-pr", ok(100, 500)),
            row("churn", "celld-main", ok(100, 0)),
        ];
        assert_eq!(verdict(&gate(&mixed, "celld-pr", "celld-main")), None);
        let mixed_fail = [
            row("churn", "celld-pr", ok(200, 500)),
            row("churn", "celld-main", ok(100, 0)),
        ];
        assert_eq!(
            verdict(&gate(&mixed_fail, "celld-pr", "celld-main")),
            Some(false)
        );
        // No rows, no verdict.
        assert_eq!(verdict(&gate(&[], "celld-pr", "celld-main")), None);
        // The PR build not running is a failed row of its own, which the job
        // fails on, and the gate cannot pass.
        let pr_down = [
            row("churn", "celld-pr", Err("exited")),
            row("churn", "celld-main", ok(100, 200)),
        ];
        assert_eq!(verdict(&gate(&pr_down, "celld-pr", "celld-main")), None);
        assert_eq!(failed_workloads(&pr_down, "celld-pr"), ["churn"]);
        assert!(failed_workloads(&pr_down, "celld-main").is_empty());
    }

    #[test]
    fn changes_are_reported_in_tenths_of_a_percent() {
        assert_eq!(format_permille(delta_permille(105, 100).unwrap()), "+5.0%");
        assert_eq!(format_permille(delta_permille(95, 100).unwrap()), "-5.0%");
        assert_eq!(format_permille(delta_permille(100, 100).unwrap()), "+0.0%");
        assert_eq!(format_permille(delta_permille(1, 3).unwrap()), "-66.6%");
        assert_eq!(delta_permille(5, 0), None);
    }

    #[test]
    fn the_table_shows_the_change_only_on_the_build_under_test() {
        let rows = [
            row("churn", "celld-pr", Ok(measured(110, 200))),
            row("churn", "celld-main", Ok(measured(100, 200))),
            row("churn", "cello", Err("no binary")),
        ];
        let text = table(&rows, "celld-pr", "celld-main");
        assert!(text.contains("| churn | celld-pr | 110 | 200 | 111 | 201 | 1,100 | 110 ms | 110 ms | 110 ms | +10.0% | +0.0% |"), "{text}");
        assert!(
            text.contains("| churn | celld-main | 100 | 200 | 101 | 201 |"),
            "{text}"
        );
        assert!(
            text.contains("| churn | cello | not evaluated: no binary |"),
            "{text}"
        );
        let gate = gate_table(&gate(&rows, "celld-pr", "celld-main"));
        assert!(
            gate.contains("| churn | A | 110 | 100 | +10.0% | 105 | FAIL |"),
            "{gate}"
        );
        assert!(gate.contains("Gate: **FAIL**"), "{gate}");
    }

    #[test]
    fn the_schedule_keeps_every_slot_occupied_and_is_seeded() {
        use std::collections::BTreeSet;
        let events = schedule(10, 30.0, 150.0, 7);
        assert_eq!(events, schedule(10, 30.0, 150.0, 7));
        assert_ne!(events, schedule(10, 30.0, 150.0, 8));
        let mut seen = BTreeSet::new();
        for (slot, lane) in events.iter().enumerate() {
            // The first actor is born at its offset in the ramp.
            assert!((lane[0].at_s - 3.0 * slot as f64).abs() < 1e-9);
            assert!(lane.windows(2).all(|w| w[0].at_s < w[1].at_s));
            let mut births = Vec::new();
            let mut previous: Option<&Event> = None;
            for event in lane {
                assert!(event.at_s < 150.0);
                match previous {
                    Some(p) if p.actor == event.actor => {
                        // About every 10 s, within the jitter.
                        let gap = event.at_s - p.at_s;
                        assert!((8.0..=12.0).contains(&gap), "{gap}");
                    }
                    _ => {
                        // Numbered across the run, never reused.
                        assert!(seen.insert(event.actor));
                        births.push(event.at_s);
                    }
                }
                previous = Some(event);
            }
            // An actor writes only inside its minute, and its replacement is
            // born when the minute ends.
            for pair in births.windows(2) {
                assert!((pair[1] - pair[0] - 60.0).abs() < 1e-9);
            }
            for event in lane {
                let born = births.iter().rev().find(|b| **b <= event.at_s).unwrap();
                assert!(event.at_s < born + 60.0);
            }
        }
        // After the ramp every slot holds an actor: the births of a slot are
        // a minute apart, so the next one starts the instant one ends.
        let writing_at = |t: f64| {
            events
                .iter()
                .filter(|lane| lane.iter().any(|e| e.at_s <= t))
                .count()
        };
        assert_eq!(writing_at(40.0), 10);
    }

    #[test]
    fn a_write_that_never_arrived_counts_against_the_hold() {
        let events = [
            (10.0, Some(20.0)),   // before the hold: not counted
            (50.0, Some(20.0)),   // good
            (60.0, Some(1000.0)), // exactly one second is not slow
            (70.0, Some(1000.5)), // slow
            (80.0, None),         // failed, or never sent
            (150.0, None),        // after the hold: not counted
        ];
        let (scheduled, bad, latencies) = score_hold(&events, 30.0, 150.0);
        assert_eq!((scheduled, bad), (4, 2));
        assert_eq!(latencies, [20.0, 1000.0, 1000.5]);
        assert_eq!(score_hold(&[], 0.0, 1.0), (0, 0, vec![]));
        let none = Sustained {
            actors: 4,
            hold_s: 120,
            scheduled: 0,
            bad: 0,
        };
        assert_eq!(none.bad_permille(), None);
        let some = Sustained {
            actors: 4,
            hold_s: 120,
            scheduled: 200,
            bad: 3,
        };
        assert_eq!(some.bad_permille(), Some(15));
    }

    #[test]
    fn the_projection_is_the_cost_models_438_million_actors() {
        let s = Sustained {
            actors: 256,
            hold_s: 120,
            scheduled: 0,
            bad: 0,
        };
        assert_eq!(s.lifetimes(), 512.0);
        assert_eq!(per_lifetime(1024, &s), 2.0);
        let nobody = Sustained {
            actors: 0,
            hold_s: 120,
            scheduled: 0,
            bad: 0,
        };
        assert_eq!(per_lifetime(5, &nobody), 0.0);
        // 10,000 awake x 730 h / 60 s lifetimes.
        assert_eq!(PROJECTED_CONCURRENT * MONTH_SECONDS / 60.0, 438_000_000.0);
        // One class A and one class B per actor.
        let s3 = projected_monthly(1.0, 1.0, &S3_RATES);
        assert!(
            (s3 - 438_000_000.0 * (0.000005 + 0.0000004)).abs() < 1.0,
            "{s3}"
        );
        let r2 = projected_monthly(1.0, 1.0, &R2_RATES);
        assert!(
            (r2 - 438_000_000.0 * (0.0000045 + 0.00000036)).abs() < 1.0,
            "{r2}"
        );
        assert_eq!(projected_monthly(0.0, 0.0, &S3_RATES), 0.0);
    }

    #[test]
    fn spread_is_the_range_over_the_median() {
        let s = spread(&[100, 102, 98, 101, 99]).unwrap();
        assert_eq!(
            (s.min, s.max, s.median, s.permille),
            (98, 102, 100, Some(40))
        );
        assert_eq!(spread_within_margin(&s), Some(true));
        let wide = spread(&[100, 110, 100]).unwrap();
        assert_eq!(spread_within_margin(&wide), Some(false));
        // No median to divide by is not evaluated; nothing is no spread.
        assert_eq!(spread_within_margin(&spread(&[0, 0]).unwrap()), None);
        assert_eq!(spread(&[]), None);
        let text = noise_table(&[("churn".to_owned(), "A", vec![10, 10, 11])]);
        assert!(
            text.contains("yes: one request exceeds the margin"),
            "{text}"
        );
    }
}
