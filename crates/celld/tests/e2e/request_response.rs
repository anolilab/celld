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
        let mut actual = answered(server, path).await;
        // The resolver of macOS has words of its own for a name that is unknown.
        if let Some(Value::String(message)) = actual.pointer_mut("/1/message") {
            *message = message.replace(
                "nodename nor servname provided, or not known",
                "Name or service not known",
            );
        }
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

const TARGETS: &str = "response-targets";

async fn status_and_seen(server: &Server, path: &str) -> (u16, Option<String>) {
    let response = client()
        .get(server.url(path))
        .send()
        .await
        .unwrap_or_else(|error| panic!("GET {path}: {error}"));
    let seen = response
        .headers()
        .get("x-seen")
        .map(|value| value.to_str().unwrap().to_string());
    (response.status().as_u16(), seen)
}

/// An answer of 204, 205 or 304 has no body, whoever gives it: an object, a
/// service, a loaded Worker or the assets, so a Worker that rebuilds it or
/// passes it to `HTMLRewriter` gets an answer and not a failure.
#[tokio::test]
async fn an_answer_without_a_body_has_none_whoever_gives_it() {
    let server = Server::start(TARGETS, &[]).await;
    let mut wrong = Vec::new();
    for kind in ["obj", "self", "named", "loader"] {
        for status in [204_u16, 205, 304] {
            let rebuilt =
                status_and_seen(&server, &format!("/rebuild/{kind}?status={status}")).await;
            if rebuilt != (status, Some(format!("{status} null"))) {
                wrong.push(format!("rebuild {kind} {status}: {rebuilt:?}"));
            }
            let rewritten =
                status_and_seen(&server, &format!("/rewrite/{kind}?status={status}")).await;
            if rewritten.0 != status {
                wrong.push(format!("rewrite {kind} {status}: {rewritten:?}"));
            }
        }
    }
    // The `304` that an unchanged asset gives.
    let rebuilt = status_and_seen(&server, "/rebuild/assets?status=304").await;
    if rebuilt != (304, Some("304 null".to_string())) {
        wrong.push(format!("rebuild assets: {rebuilt:?}"));
    }
    let rewritten = status_and_seen(&server, "/rewrite/assets?status=304").await;
    if rewritten.0 != 304 {
        wrong.push(format!("rewrite assets: {rewritten:?}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An answer of bytes that an object returns over RPC has the headers it was
/// given, not the content type of a string.
#[tokio::test]
async fn an_answer_of_bytes_over_rpc_has_no_content_type_of_its_own() {
    let server = Server::start(TARGETS, &[]).await;
    let bytes: Value = server.get_json("/rpc/bytes").await;
    assert_eq!(bytes, json!({ "status": 200, "type": null, "length": 2 }));
    let string: Value = server.get_json("/rpc/string").await;
    assert_eq!(
        string,
        json!({ "status": 200, "type": "text/plain;charset=UTF-8", "length": 1 })
    );
    let nothing: Value = server.get_json("/rpc/null").await;
    assert_eq!(nothing["status"], 204, "{nothing}");
}

/// A body that is passed on to the client while the signal of its fetch aborts
/// reaches the client as a body that was cut off, never as a whole one.
#[tokio::test]
async fn an_abort_while_the_body_is_passed_on_cuts_the_client_off() {
    let server = Server::start(TARGETS, &[]).await;
    let (port, closed) = origin_that_stalls(b"first piece".to_vec(), None).await;
    let origin = format!("http://127.0.0.1:{port}");
    let response = client()
        .get(server.url(&format!(
            "/abortpass?origin={}",
            url::form_urlencoded::byte_serialize(origin.as_bytes()).collect::<String>()
        )))
        .send()
        .await
        .expect("the head arrives");
    assert_eq!(response.status(), 200);
    let body = response.bytes().await;
    assert!(
        body.is_err(),
        "the client was given a whole body of {:?}",
        body.map(|bytes| bytes.len())
    );
    tokio::time::timeout(Duration::from_secs(10), closed)
        .await
        .expect("the origin saw the connection close")
        .expect("the origin said so");
}

/// What a script that watches the init of a message, or replaces `Response`, is
/// shown: nothing that marks an init as one that is not checked.
#[tokio::test]
async fn a_script_sees_no_mark_on_the_inits_the_host_builds() {
    let server = Server::start(TARGETS, &[]).await;
    let result: Value = server.get_json("/init/x").await;
    assert_eq!(result["seen"], json!([]), "{result}");
    let forged = result["forged"].as_array().unwrap();
    assert!(!forged.is_empty(), "{result}");
    assert!(
        forged.iter().all(|status| status == "RangeError"),
        "a status that is not one was made: {result}"
    );
}

/// An origin that answers a `GET` with four bytes and a `HEAD` with none, on a
/// connection it keeps.
async fn tiny_origin() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buffered = Vec::new();
                let mut chunk = [0_u8; 1024];
                loop {
                    while let Some(end) = buffered.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buffered[..end]).into_owned();
                        buffered.drain(..end + 4);
                        let reply: &[u8] = if head.starts_with("HEAD") {
                            b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\n"
                        } else {
                            b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\ntiny"
                        };
                        if stream.write_all(reply).await.is_err() {
                            return;
                        }
                    }
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => buffered.extend_from_slice(&chunk[..read]),
                    }
                }
            });
        }
    });
    port
}

/// A fetch puts a listener on its signal for as long as its body can still
/// fail with it. When the body has been read, cancelled, tee'd, cloned, or there
/// was none (a `HEAD`), the signal holds none: a thousand fetches with one
/// signal leave nothing behind.
#[tokio::test]
async fn a_thousand_fetches_with_one_signal_leave_no_listener_behind() {
    let server = Server::start(TARGETS, &[]).await;
    let port = tiny_origin().await;
    let origin = format!("http://127.0.0.1:{port}");
    let encoded = url::form_urlencoded::byte_serialize(origin.as_bytes()).collect::<String>();
    for how in ["read", "tee", "clone", "head", "cancel"] {
        let result: Value = server
            .get_json(&format!("/leak/{how}?origin={encoded}&n=1000"))
            .await;
        assert_eq!(result["left"], 0, "{how}: {result}");
    }
}

/// A body that nobody reads or cancels is collected with the listener it put on
/// the signal.
#[tokio::test]
async fn the_listeners_of_bodies_nobody_read_go_when_the_bodies_are_collected() {
    let server = Server::start(TARGETS, &[]).await;
    let port = tiny_origin().await;
    let origin = format!("http://127.0.0.1:{port}");
    let encoded = url::form_urlencoded::byte_serialize(origin.as_bytes()).collect::<String>();
    let result: Value = server
        .get_json(&format!("/leak/unread?origin={encoded}&n=1000"))
        .await;
    // One answer may still be held by the engine's own last reference to it;
    // the thousand that nobody held are gone.
    assert!(result["afterwards"].as_u64().unwrap() <= 3, "{result}");
}

/// The signal of another request, or of an object that lives on between its
/// calls, aborts a fetch that this one is reading: the pending read fails with
/// the reason at once, and the peer sees the connection close.
#[tokio::test]
async fn a_signal_that_another_request_aborts_fails_the_read_of_this_one() {
    let server = std::sync::Arc::new(Server::start(TARGETS, &[]).await);
    for (scope, start, state, abort) in [
        (
            "a Worker",
            "/shared/start",
            "/shared/state",
            "/shared/abort",
        ),
        (
            "an object",
            "/object/start",
            "/object/state",
            "/object/abort",
        ),
    ] {
        let (port, closed) = origin_that_stalls(b"first piece".to_vec(), None).await;
        let origin = format!("http://127.0.0.1:{port}");
        let encoded = url::form_urlencoded::byte_serialize(origin.as_bytes()).collect::<String>();
        let reading = tokio::spawn({
            let server = server.clone();
            let path = format!("{start}?origin={encoded}");
            async move { server.get_json::<Value>(&path).await }
        });
        super::harness::wait_until(
            "the first request waits for the next piece",
            Duration::from_secs(10),
            || {
                let server = server.clone();
                async move {
                    let state: Value = server.get_json(state).await;
                    (state["reading"] == true).then_some(())
                }
            },
        )
        .await;
        assert_eq!(server.get_text(abort).await, "aborted", "{scope}");
        let result = tokio::time::timeout(Duration::from_secs(10), reading)
            .await
            .unwrap_or_else(|_| panic!("{scope}: the read never failed"))
            .unwrap();
        assert_eq!(
            result,
            json!({ "ok": false, "name": "Error", "message": if scope == "a Worker" { "another request" } else { "another call" } }),
            "{scope}"
        );
        tokio::time::timeout(Duration::from_secs(10), closed)
            .await
            .unwrap_or_else(|_| panic!("{scope}: the origin never saw the connection close"))
            .expect("the origin said so");
    }
}

/// A script that puts its own `Response` or `Headers` in place still passes on
/// what a fetch or an object gave it.
#[tokio::test]
async fn an_answer_is_passed_on_when_the_script_has_replaced_the_classes() {
    let origin = tiny_origin().await;
    for (kind, body) in [
        ("fetch", "tiny"),
        ("rewrite", "tiny"),
        ("object", r#"{"method":"GET"}"#),
        ("headers", "own headers"),
    ] {
        let server = Server::start(TARGETS, &[]).await;
        let path = format!("/replaced/{kind}?origin=http://127.0.0.1:{origin}");
        assert_eq!(server.get_text(&path).await, body, "{kind}");
    }
}
