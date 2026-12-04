//! Unit tests for the logic that the bench targets share. The targets have no
//! test harness of their own, so this file includes their support module.

// The module is the bench load generator's, so it is not part of the
// execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

#[path = "../benches/support/mod.rs"]
mod support;

use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use http_body_util::BodyExt;
use hyper::Method;
use regex::Regex;
use serde_json::{json, Value};
use support::{
    batch_shape, control_response, diff, idle_wait, memory_pids, memory_slope, parse_base_urls,
    parse_phases, reject_classifier_variables, require_idle_past_eviction, require_resident,
    require_warmup, rss_of_tree, run_id, window_position, Classifier, EndRule, MemoryPids, Part,
    Proxy, Report, Scope, Tally, TallySource, WindowPosition, MAX_BATCH_BODY,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const SECOND: Duration = Duration::from_secs(1);

// pid, parent pid, rss in KiB.
const TREE: [(u32, u32, u64); 5] = [
    (10, 1, 100),
    (11, 10, 20),
    (12, 11, 3),
    (20, 1, 500),
    (99, 1, 7000),
];

#[test]
fn rss_sums_each_root_with_its_descendants() {
    assert_eq!(rss_of_tree(&TREE, &[10]), Ok(123));
    assert_eq!(rss_of_tree(&TREE, &[10, 20]), Ok(623));
}

#[test]
fn rss_counts_a_process_once_when_roots_overlap() {
    // 11 is a child of 10, and 12 a child of 11: all three are listed.
    assert_eq!(rss_of_tree(&TREE, &[10, 11, 12]), Ok(123));
    assert_eq!(rss_of_tree(&TREE, &[10, 10]), Ok(123));
}

#[test]
fn rss_rejects_a_root_that_is_not_running() {
    let error = rss_of_tree(&TREE, &[10, 4242]).unwrap_err();
    assert!(error.contains("4242"), "{error}");
}

#[test]
fn memory_slope_divides_the_growth_by_the_agents_created() {
    let slope = memory_slope(1_000, 3_000, 100, SECOND, 5 * SECOND);
    assert_eq!(slope, Ok(20.0));
}

#[test]
fn memory_slope_refuses_a_run_with_no_agents() {
    assert!(memory_slope(1_000, 1_000, 0, SECOND, 5 * SECOND).is_err());
}

#[test]
fn memory_slope_refuses_a_sample_that_outlasts_the_eviction_time() {
    let error = memory_slope(1_000, 3_000, 100, 6 * SECOND, 5 * SECOND).unwrap_err();
    assert!(error.contains("BENCH_MEM_AGENTS"), "{error}");
    // Exactly at the limit, the first agent may already be gone.
    assert!(memory_slope(1_000, 3_000, 100, 5 * SECOND, 5 * SECOND).is_err());
}

#[test]
fn a_request_counts_only_when_it_finishes_inside_the_window() {
    let (warmup, window) = (2 * SECOND, 10 * SECOND);
    let at = |ms| window_position(Duration::from_millis(ms), warmup, window);
    assert_eq!(at(0), WindowPosition::Warmup);
    assert_eq!(at(1_999), WindowPosition::Warmup);
    assert_eq!(at(2_000), WindowPosition::Measured);
    assert_eq!(at(11_999), WindowPosition::Measured);
    assert_eq!(at(12_000), WindowPosition::Over);
}

#[test]
fn phases_are_checked_against_the_known_names() {
    assert_eq!(
        parse_phases("cold, warm"),
        Ok(vec!["cold".to_owned(), "warm".to_owned()])
    );
    assert_eq!(parse_phases(""), Ok(Vec::new()));
    let error = parse_phases("cold,coldd").unwrap_err();
    assert!(error.contains("coldd"), "{error}");
}

#[test]
fn run_ids_differ_between_calls_and_keep_their_prefix() {
    let (first, second) = (run_id("lat"), run_id("lat"));
    assert!(first.starts_with("lat-"), "{first}");
    assert_ne!(first, second);
}

fn tally_with_a_request() -> Mutex<Tally> {
    let mut tally = Tally::new();
    tally.insert(("PUT".to_owned(), "cells/x".to_owned(), Part::Agent), 3);
    Mutex::new(tally)
}

#[test]
fn control_routes_answer_loopback_callers() {
    let tally = tally_with_a_request();
    for peer in ["127.0.0.1", "::1", "::ffff:127.0.0.1"] {
        let peer: IpAddr = peer.parse().unwrap();
        let read = control_response(&tally, &Value::Null, &Method::GET, "/.proxy/tally", peer);
        assert_eq!(read.status(), 200, "{peer}");
    }
    let reset = control_response(
        &tally,
        &Value::Null,
        &Method::POST,
        "/.proxy/reset",
        "127.0.0.1".parse().unwrap(),
    );
    assert_eq!(reset.status(), 200);
    assert!(tally.lock().unwrap().is_empty());
}

#[test]
fn control_routes_refuse_other_callers_and_leave_the_tally_alone() {
    let tally = tally_with_a_request();
    for peer in ["10.0.0.5", "192.168.1.9", "203.0.113.7", "2001:db8::1"] {
        let peer: IpAddr = peer.parse().unwrap();
        let reset = control_response(&tally, &Value::Null, &Method::POST, "/.proxy/reset", peer);
        assert_eq!(reset.status(), 403, "{peer}");
        let read = control_response(&tally, &Value::Null, &Method::GET, "/.proxy/tally", peer);
        assert_eq!(read.status(), 403, "{peer}");
    }
    assert_eq!(tally.lock().unwrap().len(), 1);
}

#[test]
fn an_unknown_control_route_is_not_found() {
    let tally = tally_with_a_request();
    let answer = control_response(
        &tally,
        &Value::Null,
        &Method::GET,
        "/.proxy/other",
        "127.0.0.1".parse().unwrap(),
    );
    assert_eq!(answer.status(), 404);
}

fn tally(rows: &[(&str, &str, u64)]) -> Tally {
    rows.iter()
        .map(|(kind, key, n)| ((kind.to_string(), key.to_string(), Part::Agent), *n))
        .collect()
}

#[test]
fn diff_is_the_requests_made_between_two_tallies() {
    let before = tally(&[("PUT", "a", 2), ("GET", "b", 5)]);
    let after = tally(&[("PUT", "a", 7), ("GET", "b", 5), ("PUT", "c", 1)]);
    let made = diff(&after, &before).unwrap();
    // A key with no new request is left out.
    assert_eq!(made, tally(&[("PUT", "a", 5), ("PUT", "c", 1)]));
}

#[test]
fn diff_rejects_a_count_that_went_down() {
    let before = tally(&[("PUT", "a", 9)]);
    let after = tally(&[("PUT", "a", 2)]);
    let error = diff(&after, &before).unwrap_err();
    assert!(error.contains("tally was reset during the run"), "{error}");
}

#[test]
fn diff_rejects_a_key_that_disappeared() {
    let before = tally(&[("PUT", "a", 9), ("GET", "b", 1)]);
    let after = tally(&[("GET", "b", 1)]);
    let error = diff(&after, &before).unwrap_err();
    assert!(error.contains("tally was reset during the run"), "{error}");
    assert!(error.contains("PUT a"), "{error}");
}

#[test]
fn a_run_needs_a_successful_warmup_request() {
    assert_eq!(require_warmup(1, 20), Ok(()));
    assert_eq!(require_warmup(20, 20), Ok(()));
    let error = require_warmup(0, 20).unwrap_err();
    assert!(error.contains("20 warm-up requests"), "{error}");
}

/// A server on a free loopback port that answers every request with
/// `response`, or accepts connections and never answers when it is `None`.
async fn serve(response: Option<&'static str>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Some(response) = response else {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    return;
                };
                let _ = stream.read(&mut [0u8; 1024]).await;
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    url
}

const FORBIDDEN: &str =
    "HTTP/1.1 403 Forbidden\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}";
const EMPTY_TALLY: &str = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 17\r\nconnection: close\r\n\r\n{\"requests\":[]}   ";

#[tokio::test]
async fn a_tally_read_names_the_loopback_rule_on_403() {
    let url = serve(Some(FORBIDDEN)).await;
    let error = TallySource::remote(&url).take().await.unwrap_err();
    assert!(error.contains("403"), "{error}");
    assert!(error.contains("loopback"), "{error}");
    assert!(error.contains(&url), "{error}");
}

#[tokio::test]
async fn a_tally_read_parses_a_good_answer() {
    let url = serve(Some(EMPTY_TALLY)).await;
    assert_eq!(TallySource::remote(&url).take().await, Ok(Tally::new()));
}

#[tokio::test]
async fn a_stalled_tally_read_ends_at_the_client_timeout() {
    let url = serve(None).await;
    let source = TallySource::remote_with_timeout(&url, Duration::from_millis(300));
    let started = Instant::now();
    let error = source.take().await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(error.contains(&url), "{error}");
}

fn rule(quiet_ms: u64, timeout_ms: u64) -> EndRule {
    EndRule {
        min_wait: Duration::ZERO,
        quiet: Duration::from_millis(quiet_ms),
        scope: Scope::All,
        timeout: Duration::from_millis(timeout_ms),
        poll: Duration::from_millis(20),
    }
}

#[tokio::test]
async fn the_end_rule_is_met_once_the_traffic_is_still() {
    let source = TallySource::Local(Arc::new(Mutex::new(tally(&[("PUT", "a", 1)]))));
    rule(200, 5_000)
        .wait(&source, Instant::now())
        .await
        .unwrap();
}

#[tokio::test]
async fn the_end_rule_fails_when_traffic_never_stops() {
    let shared = Arc::new(Mutex::new(Tally::new()));
    let writer = shared.clone();
    tokio::spawn(async move {
        let mut n = 0;
        loop {
            n += 1;
            writer
                .lock()
                .unwrap()
                .insert(("PUT".into(), "a".into(), Part::Agent), n);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    let error = rule(300, 600)
        .wait(&TallySource::Local(shared), Instant::now())
        .await
        .unwrap_err();
    assert!(error.contains("still arriving"), "{error}");
}

#[tokio::test]
async fn the_end_rule_cuts_off_a_read_that_outlasts_its_deadline() {
    let url = serve(None).await;
    // The client would wait 30 s; the rule's deadline is 500 ms.
    let source = TallySource::remote_with_timeout(&url, Duration::from_secs(30));
    let started = Instant::now();
    let error = rule(200, 500)
        .wait(&source, Instant::now())
        .await
        .unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(5), "{error}");
    assert!(error.contains("still waiting"), "{error}");
}

#[test]
fn an_idle_period_must_clear_the_eviction_time_by_the_slack() {
    let (evict, slack) = (Some(10 * SECOND), 5 * SECOND);
    assert_eq!(
        require_idle_past_eviction(15 * SECOND, evict, slack),
        Ok(())
    );
    assert_eq!(
        require_idle_past_eviction(20 * SECOND, evict, slack),
        Ok(())
    );
    let error = require_idle_past_eviction(14 * SECOND, evict, slack).unwrap_err();
    assert!(error.contains("BENCH_EVICT_S"), "{error}");
    assert!(error.contains("BENCH_EVICT_SLACK_S"), "{error}");
}

#[test]
fn an_unknown_eviction_time_cannot_be_checked() {
    assert_eq!(require_idle_past_eviction(SECOND, None, 5 * SECOND), Ok(()));
}

#[test]
fn agents_must_be_created_and_warmed_before_the_eviction_time() {
    let warmup = 2 * SECOND;
    assert_eq!(require_resident(2 * SECOND, warmup, 10 * SECOND), Ok(()));
    // Right at the limit, the first agent may already be gone.
    let error = require_resident(8 * SECOND, warmup, 10 * SECOND).unwrap_err();
    assert!(error.contains("evicted"), "{error}");
    assert!(require_resident(7 * SECOND, warmup, 10 * SECOND).is_ok());
}

#[test]
fn the_memory_wait_outlasts_the_idle_time_and_the_eviction_time() {
    let slack = 5 * SECOND;
    assert_eq!(
        idle_wait(12 * SECOND, Some(10 * SECOND), slack),
        17 * SECOND
    );
    assert_eq!(idle_wait(8 * SECOND, Some(10 * SECOND), slack), 15 * SECOND);
    assert_eq!(idle_wait(8 * SECOND, None, slack), 13 * SECOND);
}

fn phases(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

#[test]
fn memory_runs_when_process_ids_are_given() {
    assert_eq!(memory_pids(&[], &[42]), MemoryPids::Run);
    assert_eq!(memory_pids(&phases(&["memory"]), &[42]), MemoryPids::Run);
}

#[test]
fn memory_is_skipped_without_process_ids_in_the_default_phases() {
    assert_eq!(memory_pids(&[], &[]), MemoryPids::Skip);
    assert_eq!(
        memory_pids(&phases(&["cold", "warm"]), &[]),
        MemoryPids::Skip
    );
}

#[test]
fn memory_asked_for_by_name_is_invalid_without_process_ids() {
    let MemoryPids::Invalid(reason) = memory_pids(&phases(&["cold", "memory"]), &[]) else {
        panic!("expected an invalid memory phase");
    };
    assert!(reason.contains("BENCH_PIDS"), "{reason}");
}

#[test]
fn the_default_classifier_describes_itself_as_the_default_layout() {
    let described = Classifier::default_layout().describe();
    assert_eq!(described["per_agent_layout"], "default");
    assert_eq!(described["per_agent"], json!(["^cells/"]));
    assert_eq!(described["background"], json!([]));
}

#[test]
fn a_custom_classifier_lists_its_patterns() {
    let classifier = Classifier::new(
        vec![Regex::new("^v1/do/").unwrap()],
        vec![Regex::new("^v1/nodes/").unwrap()],
    );
    let described = classifier.describe();
    assert_eq!(described["per_agent_layout"], "custom");
    assert_eq!(described["per_agent"], json!(["^v1/do/"]));
    assert_eq!(described["background"], json!(["^v1/nodes/"]));
}

#[test]
fn the_end_rule_describes_every_setting_that_changes_a_count() {
    let described = rule(10_000, 300_000).describe();
    assert_eq!(
        described,
        json!({ "min_wait_s": 0, "quiet_s": 10, "scope": "All", "timeout_s": 300 })
    );
}

#[tokio::test]
async fn the_tally_route_reports_the_classifier() {
    let tally = tally_with_a_request();
    let info = Classifier::default_layout().describe();
    let answer = control_response(
        &tally,
        &info,
        &Method::GET,
        "/.proxy/tally",
        "127.0.0.1".parse().unwrap(),
    );
    let body = answer.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["classifier"], info);
    assert_eq!(body["requests"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_remote_read_returns_the_proxys_classifier() {
    const WITH_CLASSIFIER: &str = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 54\r\nconnection: close\r\n\r\n{\"requests\":[],\"classifier\":{\"per_agent\":[\"^v1/do/\"]}}";
    let url = serve(Some(WITH_CLASSIFIER)).await;
    let (tally, classifier) = TallySource::remote(&url).fetch().await.unwrap();
    assert!(tally.is_empty());
    assert_eq!(classifier, json!({ "per_agent": ["^v1/do/"] }));
}

#[test]
fn base_urls_are_trimmed_and_listed() {
    assert_eq!(
        parse_base_urls(" http://a:1/ , http://b:2 "),
        Ok(vec!["http://a:1".to_owned(), "http://b:2".to_owned()])
    );
}

#[test]
fn a_list_with_no_server_in_it_is_an_error() {
    for list in [",,", " , ", ",", " "] {
        let error = parse_base_urls(list).unwrap_err();
        assert!(error.contains("names no server"), "{list:?}: {error}");
    }
}

#[test]
fn classifier_variables_are_refused_where_the_proxy_classifies() {
    let set = |name: &str| (name == "BENCH_BACKGROUND_REGEX").then(|| "^x".to_owned());
    let error = reject_classifier_variables(set).unwrap_err();
    assert!(error.contains("BENCH_BACKGROUND_REGEX"), "{error}");
    assert!(error.contains("bucket_proxy"), "{error}");
    assert!(!error.contains("BENCH_PER_AGENT_REGEX"), "{error}");
}

#[test]
fn every_classifier_variable_is_refused() {
    for name in [
        "BENCH_PER_AGENT_REGEX",
        "BENCH_PER_AGENT_PREFIXES",
        "BENCH_BACKGROUND_REGEX",
    ] {
        let only = |asked: &str| (asked == name).then(|| "x".to_owned());
        assert!(reject_classifier_variables(only).is_err(), "{name}");
    }
}

#[test]
fn no_classifier_variable_is_fine() {
    assert_eq!(reject_classifier_variables(|_| None), Ok(()));
}

#[test]
fn a_batch_delete_is_named_for_the_first_key_it_removes() {
    let body = b"<Delete><Object><Key>run-1/scn/fleet/born/node-0/0123456789abcdef0/00000003</Key>\
        </Object><Object><Key>run-1/scn/cells/c/own.json</Key></Object></Delete>";
    assert_eq!(
        batch_shape(body, "bench/run-1/scn"),
        "(batch) fleet/born/node-#/*/#"
    );
}

#[test]
fn a_batch_delete_without_a_readable_key_keeps_its_plain_name() {
    assert_eq!(batch_shape(b"", "bench/run-1/scn"), "(batch)");
    assert_eq!(
        batch_shape(b"<Delete></Delete>", "bench/run-1/scn"),
        "(batch)"
    );
}

#[test]
fn a_batch_delete_key_is_read_with_its_xml_escapes_undone() {
    let body = b"<Delete><Object><Key>run-1/scn/a&amp;b/00000001</Key></Object></Delete>";
    assert_eq!(batch_shape(body, "bench/run-1/scn"), "(batch) a&b/#");
}

/// An upstream that answers one request with an empty 200 and returns the
/// bytes it received.
async fn upstream_that_records() -> (String, tokio::task::JoinHandle<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let received = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 65536];
        loop {
            let read = stream.read(&mut chunk).await.unwrap();
            bytes.extend_from_slice(&chunk[..read]);
            let text = String::from_utf8_lossy(&bytes).to_lowercase();
            let Some((head, body)) = text.split_once("\r\n\r\n") else {
                continue;
            };
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .map_or(0, |n| n.trim().parse::<usize>().unwrap());
            if body.len() >= length {
                break;
            }
        }
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
            .await
            .unwrap();
        bytes
    });
    (address, received)
}

#[tokio::test]
async fn the_proxy_tallies_a_batch_delete_by_its_keys_and_relays_the_body_whole() {
    let (upstream, received) = upstream_that_records().await;
    let proxy = Proxy::start(
        "127.0.0.1:0",
        upstream,
        "bench/run-1/scn".to_owned(),
        Classifier::default_layout(),
    )
    .await;
    let body = "<Delete><Object><Key>run-1/scn/fleet/born/node-0/0123456789abcdef0/00000003\
                </Key></Object></Delete>";
    let response = reqwest::Client::new()
        .post(format!("{}/bench?delete", proxy.url))
        .body(body)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let relayed = String::from_utf8(received.await.unwrap()).unwrap();
    assert!(
        relayed.ends_with(body),
        "the store did not get the body: {relayed}"
    );
    let tally = proxy.take();
    let counted: Vec<_> = tally.iter().collect();
    assert_eq!(
        counted,
        [(
            &(
                "BATCH_DELETE".to_owned(),
                "(batch) fleet/born/node-#/*/#".to_owned(),
                Part::Shared
            ),
            &1
        )]
    );
}

#[test]
fn a_window_with_no_agents_reports_zero_per_agent_not_a_number() {
    let mut load = Tally::new();
    load.insert(
        ("PUT".to_owned(), "nodes/node-#".to_owned(), Part::Shared),
        40,
    );
    let report = Report {
        nodes: 2,
        agents: 0,
        load,
        elapsed: Duration::from_secs(60),
        idle: None,
    };
    assert_eq!(report.per_agent(support::Class::A), 0.0);
    assert!(report.monthly(Duration::from_secs(60)).is_finite());
    assert!(!report.table(0).contains("NaN"));
    let json = report.json(Duration::from_secs(60));
    assert_eq!(json["class_a_per_1000"], 0.0);
    assert!(json["monthly_usd"].is_number());
}

/// A batch-delete body of exactly `length` bytes.
fn batch_body(length: usize) -> String {
    let head = "<Delete><Object><Key>run-1/scn/fleet/born/node-0/0123456789abcdef0/00000003</Key></Object>";
    let tail = "</Delete>";
    format!(
        "{head}{}{tail}",
        " ".repeat(length - head.len() - tail.len())
    )
}

async fn batch_delete(proxy: &Proxy, body: String) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{}/bench?delete", proxy.url))
        .body(body)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn the_proxy_relays_a_batch_delete_body_of_the_largest_size() {
    let (upstream, received) = upstream_that_records().await;
    let proxy = Proxy::start(
        "127.0.0.1:0",
        upstream,
        "bench/run-1/scn".to_owned(),
        Classifier::default_layout(),
    )
    .await;
    let response = batch_delete(&proxy, batch_body(MAX_BATCH_BODY)).await;
    assert!(response.status().is_success());
    let relayed = received.await.unwrap();
    assert!(relayed.len() > MAX_BATCH_BODY);
    assert_eq!(proxy.take().values().sum::<u64>(), 1);
}

#[tokio::test]
async fn the_proxy_refuses_a_batch_delete_body_over_the_limit_and_counts_nothing() {
    // No upstream listens here: a refused request must not reach one.
    let proxy = Proxy::start(
        "127.0.0.1:0",
        "127.0.0.1:1".to_owned(),
        "bench/run-1/scn".to_owned(),
        Classifier::default_layout(),
    )
    .await;
    let response = batch_delete(&proxy, batch_body(MAX_BATCH_BODY + 1)).await;
    assert_eq!(response.status(), 413);
    assert!(proxy.take().is_empty());
}

#[tokio::test]
async fn the_proxy_relays_the_host_header_as_the_client_sent_it() {
    // A SigV4 signature covers `host`: a store that is reached through the
    // proxy only verifies it when the header still names the proxy.
    let (upstream, received) = upstream_that_records().await;
    let proxy = Proxy::start(
        "127.0.0.1:0",
        upstream.clone(),
        "bench".to_owned(),
        Classifier::default_layout(),
    )
    .await;
    let address = proxy.url.trim_start_matches("http://").to_owned();
    assert_ne!(address, upstream);
    let response = reqwest::Client::new()
        .get(format!("{}/bench/key", proxy.url))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let relayed = String::from_utf8(received.await.unwrap())
        .unwrap()
        .to_lowercase();
    assert!(
        relayed.contains(&format!("host: {address}\r\n")),
        "the store saw another host than {address}: {relayed}"
    );
}

#[tokio::test]
async fn the_proxy_records_each_request_and_delays_only_relayed_ones() {
    let (upstream, received) = upstream_that_records().await;
    // Far longer than a loaded machine takes to answer a request itself.
    let delay = Duration::from_secs(2);
    let proxy = Proxy::start_with(
        "127.0.0.1:0",
        upstream,
        "bench".to_owned(),
        Classifier::default_layout(),
        support::ProxyOptions {
            delay,
            record: true,
        },
    )
    .await;
    let client = reqwest::Client::new();
    let control = Instant::now();
    client
        .get(format!("{}/.proxy/tally", proxy.url))
        .send()
        .await
        .unwrap();
    assert!(
        control.elapsed() < Duration::from_secs(1),
        "a control route was delayed"
    );
    assert!(proxy.records().is_empty());
    let relayed = Instant::now();
    client
        .get(format!("{}/bench/cells/a%2Fb/own.json?x=1", proxy.url))
        .send()
        .await
        .unwrap();
    assert!(
        relayed.elapsed() >= delay,
        "a relayed request was not delayed"
    );
    received.await.unwrap();
    assert_eq!(proxy.record_count(), 1);
    assert_eq!(
        proxy.records(),
        [support::RequestRecord {
            method: "GET".to_owned(),
            path: "/bench/cells/a%2Fb/own.json".to_owned(),
            query: "x=1".to_owned(),
            status: 200,
        }]
    );
}

#[tokio::test]
async fn a_proxy_without_the_record_option_keeps_no_records() {
    let (upstream, received) = upstream_that_records().await;
    let proxy = Proxy::start(
        "127.0.0.1:0",
        upstream,
        "bench".to_owned(),
        Classifier::default_layout(),
    )
    .await;
    reqwest::Client::new()
        .get(format!("{}/bench/key", proxy.url))
        .send()
        .await
        .unwrap();
    received.await.unwrap();
    assert_eq!(proxy.record_count(), 0);
    assert!(proxy.records().is_empty());
}
