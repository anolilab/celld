//! Calls on a container are addressed to the run they were made for, by the
//! engine's id of its container, against a fake container engine that models
//! ids and name reuse.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use serde_json::{json, Value};

use super::fake_engine::FakeEngine;
use super::harness::Server;

async fn server(engine: &FakeEngine) -> Server {
    let env = engine.env();
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    Server::start("container-exec", &env).await
}

#[tokio::test]
async fn a_late_destroy_of_one_run_never_removes_the_next_runs_container() {
    let engine = FakeEngine::start().await;
    let server = server(&engine).await;
    // The engine holds the removal the destroy of the first run sends, while
    // the object starts a second run under the same name.
    engine.delay_next_delete(Duration::from_millis(1200));
    let out: Value = server.get_json("/late-destroy").await;
    assert_eq!(
        out,
        json!({ "ok": { "destroyed": {}, "running": true } }),
        "{out}"
    );
    let live = engine.live_ids();
    assert_eq!(
        live.len(),
        1,
        "the second run's container was removed: live {live:?}, removed {:?}",
        engine.removed_ids()
    );
    let created = engine.created();
    assert_eq!(created.len(), 2, "{created:?}");
    assert_eq!(
        live[0],
        created[1]["_id"].as_str().unwrap(),
        "the container that is left is not the second run's"
    );
}

#[tokio::test]
async fn an_exec_for_a_run_that_ended_never_reaches_the_next_run() {
    let engine = FakeEngine::start().await;
    let server = server(&engine).await;
    let out: Value = server.get_json("/up").await;
    assert_eq!(out, json!({ "ok": { "running": true } }), "{out}");
    // The exec of the first run reaches the engine after the object has
    // destroyed that run and started a second one under the same name.
    engine.delay_next_exec_create(Duration::from_millis(1500));
    let out: Value = server.get_json("/exec-through-restart").await;
    assert_eq!(out["ok"]["fresh"], json!({ "ok": 0 }), "{out}");
    let stale = out["ok"]["stale"].as_str().unwrap_or_default();
    assert!(
        stale.contains("ended"),
        "the exec of the first run did not fail cleanly: {out}"
    );
    let created = engine.created();
    let second = created[1]["_id"].as_str().unwrap();
    let targets = engine.exec_targets();
    assert_eq!(
        targets
            .iter()
            .filter(|target| target.as_deref() == Some(second))
            .count(),
        1,
        "an exec of another run reached the second run's container: {targets:?}"
    );
}

#[tokio::test]
async fn a_destroy_the_engine_answers_with_a_removal_in_progress_is_done() {
    let engine = FakeEngine::start().await;
    let server = server(&engine).await;
    let out: Value = server.get_json("/up").await;
    assert_eq!(out, json!({ "ok": { "running": true } }), "{out}");
    engine.conflict_next_delete();
    let out: Value = server.get_json("/destroy-plain").await;
    assert_eq!(
        out,
        json!({ "ok": { "destroyed": {}, "running": false } }),
        "{out}"
    );
}

#[tokio::test]
async fn an_exec_issued_during_a_start_is_bound_to_that_run() {
    let engine = FakeEngine::start().await;
    engine.delay_create(Duration::from_millis(400));
    let server = server(&engine).await;
    let out: Value = server.get_json("/start-exec-restart").await;
    assert_eq!(out["ok"]["fresh"], json!({ "ok": 0 }), "{out}");
    let pending = out["ok"]["pending"].as_str().unwrap_or_default();
    assert!(
        pending.contains("destroyed") || pending.contains("ended"),
        "the exec of the destroyed start did not fail: {out}"
    );
    // Only the second run's own exec reached its container.
    let created = engine.created();
    let second = created.last().unwrap()["_id"].as_str().unwrap();
    let targets = engine.exec_targets();
    assert_eq!(
        targets
            .iter()
            .filter(|target| target.as_deref() == Some(second))
            .count(),
        1,
        "{targets:?}"
    );
}

/// A request to a port of the container reaches the address of the container
/// with the authority the Worker gave it as its `Host`, the one header of a
/// request that a Worker's own never sets.
#[tokio::test]
async fn a_request_to_a_container_port_carries_the_authority_the_worker_gave() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = origin.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = origin.accept().await {
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut chunk = [0_u8; 1024];
                while !head.windows(4).any(|window| window == b"\r\n\r\n") {
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => head.extend_from_slice(&chunk[..read]),
                    }
                }
                let text = String::from_utf8_lossy(&head).into_owned();
                let host = text
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("host")
                            .then(|| value.trim().to_string())
                    })
                    .unwrap_or_default();
                let body = format!("host={host}");
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            });
        }
    });
    let engine = FakeEngine::start().await;
    engine.set_container_ip("127.0.0.1");
    engine.expose_ports(&[&format!("{port}/tcp")]);
    let server = server(&engine).await;
    for route in ["port-fetch", "port-fetch-wrapped"] {
        let out: Value = server.get_json(&format!("/{route}?port={port}")).await;
        assert_eq!(
            out,
            json!({ "ok": "host=virtual-host.test" }),
            "{route}: {out}"
        );
    }
}

/// An address that is not the container's never sees the container's host.
#[tokio::test]
async fn the_container_host_goes_to_no_other_address() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    async fn origin(name: &'static str) -> u16 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut chunk = [0_u8; 1024];
                    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
                        match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => head.extend_from_slice(&chunk[..read]),
                        }
                    }
                    let text = String::from_utf8_lossy(&head).into_owned();
                    let host = text
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("host: ")
                                .map(str::to_owned)
                        })
                        .unwrap_or_default();
                    let path = text.split(' ').nth(1).unwrap_or_default();
                    let reply = match path.split_once("to=") {
                        Some((_, to)) => format!(
                            "HTTP/1.1 302 Found\r\nlocation: {}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                            to.replace("%3A", ":").replace("%2F", "/")
                        ),
                        None => {
                            let body = format!("{name} host={host}");
                            format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len())
                        }
                    };
                    let _ = stream.write_all(reply.as_bytes()).await;
                });
            }
        });
        port
    }
    let (container, other) = (origin("container").await, origin("other").await);
    let engine = FakeEngine::start().await;
    engine.set_container_ip("127.0.0.1");
    engine.expose_ports(&[&format!("{container}/tcp")]);
    let server = server(&engine).await;
    let mut wrong = Vec::new();
    for how in ["copy", "url", "url-copy", "redirect"] {
        let out: Value = server
            .get_json(&format!(
                "/port-fetch-moved?port={container}&how={how}&other=http%3A%2F%2F127.0.0.1%3A{other}%2F"
            ))
            .await;
        if out != json!({ "ok": format!("other host=127.0.0.1:{other}") }) {
            wrong.push(how);
        }
    }
    // A redirect that stays in the container keeps the host the Worker gave.
    let out: Value = server
        .get_json(&format!(
            "/port-fetch-moved?port={container}&how=redirect&other=%2Fnext"
        ))
        .await;
    assert_eq!(
        out,
        json!({ "ok": "container host=virtual-host.test" }),
        "{out}"
    );
    assert!(
        wrong.is_empty(),
        "the container's host reached another address: {wrong:?}"
    );
}
