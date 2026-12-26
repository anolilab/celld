//! The rules of `Request` and `Response` that workerd has and a Worker meets: a
//! body is read once, a copy of a request takes its body, a status and a status
//! text are checked, a string body gives its content type, a stream that was
//! used is not a body, a fetch that cannot be sent says why, and an abort ends
//! the body of an answer.
//!
//! The cases are the routes of the conformance fixture `request-response`. Each
//! is compared with the answer the pinned workerd gave, recorded in
//! `fixtures/request-response-golden` (workerd 1.20261211.1): `base.json` for a
//! Worker dated 2026-01-01, and one file for each compatibility flag whose date
//! changes an answer, with the answers on both sides of the date and with the
//! flag turned off. The conformance run checks the base answers against a live
//! workerd.

#![allow(clippy::disallowed_methods)]

use std::io::Write;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::harness::{client, fixture_dir, Server};

const FIXTURE: &str = "conformance/request-response";

fn golden(file: &str) -> Value {
    let text = std::fs::read_to_string(fixture_dir("request-response-golden").join(file))
        .unwrap_or_else(|error| panic!("read {file}: {error}"));
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("parse {file}: {error}"))
}

/// The request paths of the fixture, by request name.
fn paths() -> Vec<(String, String)> {
    let script = std::fs::read_to_string(fixture_dir(FIXTURE).join("script.json"))
        .expect("read the request script");
    let script: Value = serde_json::from_str(&script).expect("parse the request script");
    script["requests"]
        .as_array()
        .expect("the script lists requests")
        .iter()
        .map(|request| {
            (
                request["name"].as_str().unwrap().to_string(),
                request["path"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

/// The port of an address that a case names is the Worker's own, and differs
/// between runs.
fn without_ports(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("127.0.0.1:").or_else(|| rest.find("localhost:")) {
        let (head, tail) = rest.split_at(at);
        let colon = tail.find(':').unwrap() + 1;
        out.push_str(head);
        out.push_str(&tail[..colon]);
        out.push_str("PORT");
        rest = tail[colon..].trim_start_matches(|c: char| c.is_ascii_digit());
    }
    out + rest
}

/// What a route answered: its status and its body, as JSON where it is.
async fn answered(server: &Server, path: &str) -> Value {
    let response = client()
        .get(server.url(path))
        .send()
        .await
        .unwrap_or_else(|error| panic!("GET {path}: {error}"));
    let status = response.status().as_u16();
    let text = without_ports(&response.text().await.expect("read the body"));
    json!([
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text))
    ])
}

/// The requests of `names` whose answer is not the recorded one, with both.
async fn differences(server: &Server, answers: &Value, names: &[String]) -> Vec<String> {
    let paths = paths();
    let mut wrong = Vec::new();
    for name in names {
        let path = &paths
            .iter()
            .find(|(candidate, _)| candidate == name)
            .unwrap_or_else(|| panic!("the script has no request {name}"))
            .1;
        let expected = &answers[name.as_str()];
        assert!(!expected.is_null(), "no recorded answer for {name}");
        let actual = answered(server, path).await;
        if &actual != expected {
            wrong.push(format!("{name}\n  workerd {expected}\n  celld   {actual}"));
        }
    }
    wrong
}

fn recorded_names(answers: &Value) -> Vec<String> {
    answers
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>()
}

/// A Worker of the fixture with the date and the flags of a recorded side.
async fn worker_of(side: &Value) -> Server {
    let date = side["date"].as_str().unwrap().to_string();
    let flags = side["flags"].clone();
    Server::start_with_files(FIXTURE, &[], move |project| {
        let path = project.join("wrangler.json");
        let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        config["compatibility_date"] = json!(date);
        config["compatibility_flags"] = flags.clone();
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    })
    .await
}

async fn agrees(side: &Value, skip: &[&str]) {
    let server = worker_of(side).await;
    let names: Vec<String> = recorded_names(&side["answers"])
        .into_iter()
        .filter(|name| !skip.contains(&name.as_str()))
        .collect();
    let wrong = differences(&server, &side["answers"], &names).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The groups of the base answers, by the first prefix a name starts with.
const GROUPS: &[(&str, &[&str])] = &[
    (
        "urls",
        &[
            "request-relative",
            "request-bad-url",
            "request-url",
            "fetch-relative",
            "fetch-bad",
        ],
    ),
    (
        "content types",
        &[
            "content-type-",
            "request-content-type-",
            "get-with-body",
            "head-with-body",
        ],
    ),
    (
        "bodies",
        &[
            "text-twice",
            "json-twice",
            "array-buffer",
            "bytes",
            "request-bytes",
            "clone-of",
            "response-",
            "json-static",
        ],
    ),
    (
        "copies",
        &[
            "request-as-init",
            "request-init-with",
            "request-copy",
            "request-clone",
            "request-signal",
            "fetch-used",
            "fetch-twice",
            "fetch-request-keeps",
        ],
    ),
    (
        "statuses",
        &["status-", "ok", "redirect-", "error-response"],
    ),
    (
        "fetch",
        &["fetch-refused", "fetch-unresolvable", "fetched-"],
    ),
    ("stream states", &["body-stream-"]),
    ("aborts", &["abort-"]),
];

fn group(name: &str) -> Option<&'static str> {
    GROUPS
        .iter()
        .find(|(_, prefixes)| prefixes.iter().any(|prefix| name.starts_with(prefix)))
        .map(|(group, _)| *group)
}

async fn base_agrees(group_name: &str) {
    let base = golden("base.json");
    let names: Vec<String> = recorded_names(&base["answers"])
        .into_iter()
        .filter(|name| group(name) == Some(group_name))
        .collect();
    assert!(!names.is_empty(), "{group_name} has no request");
    let server = Server::start(FIXTURE, &[]).await;
    let wrong = differences(&server, &base["answers"], &names).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn every_request_of_the_fixture_is_in_a_group_and_has_a_recorded_answer() {
    let base = golden("base.json");
    for (name, _) in paths() {
        assert!(group(&name).is_some(), "{name} is in no group");
        assert!(
            !base["answers"][name.as_str()].is_null(),
            "{name} has no answer"
        );
    }
}

#[tokio::test]
async fn a_copy_of_a_request_takes_its_body_and_a_used_one_cannot_be_copied() {
    base_agrees("copies").await;
}

#[tokio::test]
async fn a_body_is_read_once_and_can_be_read_as_bytes() {
    base_agrees("bodies").await;
}

#[tokio::test]
async fn the_status_and_the_status_text_of_a_response_are_checked() {
    base_agrees("statuses").await;
}

#[tokio::test]
async fn a_string_body_gives_its_content_type_and_a_get_has_no_body() {
    base_agrees("content types").await;
}

#[tokio::test]
async fn a_fetch_that_cannot_be_sent_says_why_and_an_answer_without_a_body_has_none() {
    base_agrees("fetch").await;
}

#[tokio::test]
async fn a_stream_that_was_read_cancelled_or_is_held_is_not_a_body() {
    base_agrees("stream states").await;
}

#[tokio::test]
async fn an_abort_fails_the_reads_of_the_body_of_an_answer() {
    base_agrees("aborts").await;
}

#[tokio::test]
async fn the_url_of_a_request_is_standard_from_2024_06_03() {
    base_agrees("urls").await;
    let url = golden("fetch-standard-url.json");
    agrees(&url["after"], &[]).await;
    // Before the date, and with the flag off, a `Request` keeps the text it
    // was given and a relative URL cannot be loaded. workerd answers an
    // address that does not parse with an internal error that carries a
    // reference of its own; celld says what is wrong with it, in both.
    agrees(&url["before"], &["fetch-bad-url"]).await;
    agrees(&url["opted_out"], &["fetch-bad-url"]).await;
}

#[tokio::test]
async fn an_error_that_fails_a_body_keeps_its_name_and_cause_from_2026_04_21() {
    let errors = golden("enhanced-error-serialization.json");
    agrees(&errors["before"], &[]).await;
    agrees(&errors["after"], &[]).await;
}

/// An origin that sends one piece of an answer, holds the rest back, and says
/// when the client has closed the connection.
async fn origin_that_stalls(
    first: Vec<u8>,
    encoding: Option<&'static str>,
) -> (u16, tokio::sync::oneshot::Receiver<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (closed, learned) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let mut head = Vec::new();
        let mut chunk = [0_u8; 1024];
        while !head.windows(4).any(|window| window == b"\r\n\r\n") {
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(read) => head.extend_from_slice(&chunk[..read]),
            }
        }
        let encoding = encoding
            .map(|encoding| format!("content-encoding: {encoding}\r\n"))
            .unwrap_or_default();
        let mut reply = format!(
            "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n{encoding}\r\n{:x}\r\n",
            first.len()
        )
        .into_bytes();
        reply.extend_from_slice(&first);
        reply.extend_from_slice(b"\r\n");
        let _ = stream.write_all(&reply).await;
        // Nothing more comes; the client's close is the only thing to hear.
        loop {
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
        let _ = closed.send(());
    });
    (port, learned)
}

fn gzip_so_far() -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(b"first piece").unwrap();
    encoder.flush().unwrap();
    encoder.get_ref().clone()
}

/// The host stream is cancelled with the read, so the peer sees the connection
/// close instead of holding it until its own deadline.
#[tokio::test]
async fn an_abort_during_the_body_closes_the_connection_to_the_peer() {
    let server = Server::start("fetch-deadline", &[]).await;
    for (first, encoding) in [
        (b"first piece".to_vec(), None),
        (gzip_so_far(), Some("gzip")),
    ] {
        let (port, closed) = origin_that_stalls(first, encoding).await;
        let target = format!("http://127.0.0.1:{port}/");
        let result: Value = server
            .get_json(&format!(
                "/abort-body?url={}",
                url::form_urlencoded::byte_serialize(target.as_bytes()).collect::<String>()
            ))
            .await;
        assert_eq!(result["ok"], false, "{encoding:?}: {result}");
        assert_eq!(result["message"], "stop", "{encoding:?}: {result}");
        assert!(
            result["ms"].as_u64().unwrap() < 3_000,
            "{encoding:?}: {result}"
        );
        tokio::time::timeout(Duration::from_secs(10), closed)
            .await
            .unwrap_or_else(|_| panic!("{encoding:?}: the origin never saw the connection close"))
            .expect("the origin said so");
    }
}
