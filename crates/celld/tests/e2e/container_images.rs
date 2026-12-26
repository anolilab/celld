//! Per-container image selection: `ctx.container.images` and
//! `start({ image })`, against a fake container engine.

// The throttled-link tests supervise real processes and wait on wall-clock time,
// outside the execution boundary the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use serde_json::{json, Value};

use super::fake_engine::FakeEngine;
use super::harness::{delete_all, fixture_dir, run_id, wait_until, Server};
use super::lazy_birth_fleet::Fleet;
use super::throttled_link::ThrottledLink;

async fn server(engine: &FakeEngine) -> Server {
    let env = engine.env();
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    Server::start("container-images", &env).await
}

async fn wait_created(engine: &FakeEngine, count: usize) -> Vec<Value> {
    wait_until(
        "the container to be created",
        Duration::from_secs(30),
        || async {
            let created = engine.created();
            (created.len() >= count).then_some(created)
        },
    )
    .await
}

#[tokio::test]
async fn the_object_lists_the_images_its_class_declares() {
    let engine = FakeEngine::start().await;
    let server = server(&engine).await;
    let images: Value = server.get_json("/images").await;
    assert_eq!(images, json!({ "default": "default", "alt": "alt" }));
}

#[tokio::test]
async fn start_without_an_image_runs_the_default() {
    let engine = FakeEngine::start().await;
    let server = server(&engine).await;
    let out: Value = server.get_json("/start").await;
    assert_eq!(out, json!({ "started": true, "running": true }));
    let created = wait_created(&engine, 1).await;
    assert_eq!(created[0]["Image"], engine.image_of("Dockerfile"));
}

#[tokio::test]
async fn start_runs_the_named_image() {
    let engine = FakeEngine::start().await;
    let server = server(&engine).await;
    let out: Value = server.get_json("/start?image=alt").await;
    assert_eq!(out, json!({ "started": true, "running": true }));
    let created = wait_created(&engine, 1).await;
    assert_eq!(created[0]["Image"], engine.image_of("Dockerfile.alt"));
    // The named image and the default are two images.
    assert_ne!(
        engine.image_of("Dockerfile"),
        engine.image_of("Dockerfile.alt")
    );
    // `default` names the class's own image.
    let out: Value = server.get_json("/start?image=default&name=two").await;
    assert_eq!(out["started"], true, "{out}");
    let created = wait_created(&engine, 2).await;
    assert_eq!(created[1]["Image"], engine.image_of("Dockerfile"));
}

#[tokio::test]
async fn an_undeclared_image_is_refused_and_never_reaches_the_engine() {
    let engine = FakeEngine::start().await;
    let server = server(&engine).await;
    for image in ["nope", "celld-image:abc", "alpine:3.20"] {
        let out: Value = server.get_json(&format!("/start?image={image}")).await;
        assert_eq!(out["started"], false, "{out}");
        assert!(
            out["error"].as_str().unwrap().contains("not declared"),
            "{out}"
        );
    }
    assert!(engine.created().is_empty(), "{:?}", engine.created());
}

/// A deploy uploads the tar of an image in parts, so one slow request does
/// not carry gigabytes under the client's timeout. A multipart object's ETag
/// ends in its part count. Needs a real S3-compatible bucket, like the other
/// tests that deploy; without `CELLD_STORE_CONTRACT_BUCKET` it passes after
/// saying it was skipped.
#[tokio::test]
async fn an_image_tar_over_one_part_is_uploaded_in_parts() {
    const IMAGE_BYTES: usize = 20 * 1024 * 1024;
    let Ok(bucket) = std::env::var("CELLD_STORE_CONTRACT_BUCKET") else {
        eprintln!("skipped: CELLD_STORE_CONTRACT_BUCKET is not set");
        return;
    };
    let endpoint = std::env::var("AWS_ENDPOINT_URL").expect("AWS_ENDPOINT_URL names the store");
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into());
    let spec = format!("{}/{}", bucket.trim_end_matches('/'), run_id("image-parts"));
    let engine = FakeEngine::start().await;
    engine.save_bytes(IMAGE_BYTES);
    let home = tempfile::TempDir::new().expect("create a temp dir");
    let deployed = std::process::Command::new(env!("CARGO_BIN_EXE_celld"))
        .arg("deploy")
        .arg(fixture_dir("container-images"))
        .args([
            "--bucket",
            &spec,
            "--endpoint",
            &endpoint,
            "--region",
            &region,
        ])
        .envs(engine.env())
        .env("CELLD_CONFIG_DIR", home.path().join("config"))
        .current_dir(home.path())
        .output()
        .expect("run celld deploy");
    let store = celld::bucket::Bucket::open(&spec, Some(&endpoint), &region, None, Some("images"))
        .expect("open the bucket");
    let outcome = async {
        assert!(
            deployed.status.success(),
            "celld deploy failed: {}",
            String::from_utf8_lossy(&deployed.stderr)
        );
        let key = celld::container::image_key(&engine.image_of("Dockerfile"));
        let (size, etag) = store
            .head(&key)
            .await
            .expect("head the image")
            .expect("the image was uploaded");
        assert_eq!(size, IMAGE_BYTES as u64);
        assert!(
            etag.trim_matches('"').ends_with("-4"),
            "the tar goes up as four parts, but its ETag is {etag}"
        );
    };
    let outcome =
        futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    delete_all(&store).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

const MIB: usize = 1024 * 1024;

fn store() -> Option<(String, String, String)> {
    let Ok(bucket) = std::env::var("CELLD_STORE_CONTRACT_BUCKET") else {
        eprintln!("skipped: CELLD_STORE_CONTRACT_BUCKET is not set");
        return None;
    };
    let endpoint = std::env::var("AWS_ENDPOINT_URL").expect("AWS_ENDPOINT_URL names the store");
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into());
    let spec = format!("{}/{}", bucket.trim_end_matches('/'), run_id("image-link"));
    Some((spec, endpoint, region))
}

/// `celld deploy` of the image fixture, reaching the bucket at `endpoint`.
fn deploy_command(
    engine: &FakeEngine,
    home: &std::path::Path,
    spec: &str,
    endpoint: &str,
    region: &str,
) -> std::process::Command {
    use std::os::unix::process::CommandExt as _;
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_celld"));
    command
        .arg("deploy")
        .arg(fixture_dir("container-images"))
        .args(["--bucket", spec, "--endpoint", endpoint, "--region", region])
        .envs(engine.env())
        .env("CELLD_CONFIG_DIR", home.join("config"))
        .current_dir(home)
        .process_group(0);
    command
}

fn address_of(endpoint: &str) -> String {
    endpoint.trim_start_matches("http://").to_string()
}

/// One request carries a part, and a request that takes over 15 seconds is
/// cut. On an uplink of 4 Mbit/s, four parts of 8 MiB at once take 64 seconds
/// and every one is cut; a part of 5 MiB at a time takes ten.
#[tokio::test]
async fn a_deploy_over_a_slow_uplink_still_uploads_the_image() {
    let Some((spec, endpoint, region)) = store() else {
        return;
    };
    let link = ThrottledLink::start(&address_of(&endpoint), 500_000, 100_000_000).await;
    let engine = FakeEngine::start().await;
    engine.save_bytes(20 * MIB);
    let home = tempfile::TempDir::new().expect("create a temp dir");
    // On a thread of its own: the link runs on this test's runtime.
    let mut deploy = deploy_command(&engine, home.path(), &spec, &link.url(), &region);
    let deployed = tokio::task::spawn_blocking(move || deploy.output())
        .await
        .expect("join the deploy")
        .expect("run celld deploy");
    let store = celld::bucket::Bucket::open(&spec, Some(&endpoint), &region, None, Some("images"))
        .expect("open the bucket");
    let outcome = async {
        assert!(
            deployed.status.success(),
            "celld deploy failed: {}",
            String::from_utf8_lossy(&deployed.stderr)
        );
        let key = celld::container::image_key(&engine.image_of("Dockerfile"));
        let (size, _) = store.head(&key).await.unwrap().expect("the image is there");
        assert_eq!(size, (20 * MIB) as u64);
    };
    let outcome =
        futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    delete_all(&store).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// A part of 5 MiB is the least a store takes. On an uplink of 1 Mbit/s it takes
/// 42 seconds, which a deploy, that holds no lease, waits for: the 15 seconds
/// that bound a node's request are not its bound.
#[tokio::test]
async fn a_deploy_over_an_uplink_that_a_part_cannot_cross_in_fifteen_seconds_still_uploads_the_image(
) {
    let Some((spec, endpoint, region)) = store() else {
        return;
    };
    let link = ThrottledLink::start(&address_of(&endpoint), 125_000, 100_000_000).await;
    let engine = FakeEngine::start().await;
    engine.save_bytes(6 * MIB);
    let home = tempfile::TempDir::new().expect("create a temp dir");
    // On a thread of its own: the link runs on this test's runtime.
    let mut deploy = deploy_command(&engine, home.path(), &spec, &link.url(), &region);
    let deployed = tokio::task::spawn_blocking(move || deploy.output())
        .await
        .expect("join the deploy")
        .expect("run celld deploy");
    let store = celld::bucket::Bucket::open(&spec, Some(&endpoint), &region, None, Some("images"))
        .expect("open the bucket");
    let outcome = async {
        assert!(
            deployed.status.success(),
            "celld deploy failed: {}",
            String::from_utf8_lossy(&deployed.stderr)
        );
        let key = celld::container::image_key(&engine.image_of("Dockerfile"));
        let (size, _) = store.head(&key).await.unwrap().expect("the image is there");
        assert_eq!(size, (6 * MIB) as u64);
    };
    let outcome =
        futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    delete_all(&store).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// A deploy that is terminated mid-upload aborts it, so its parts do not stay
/// in the bucket.
#[tokio::test]
async fn a_deploy_that_is_terminated_aborts_its_upload() {
    let Some((spec, endpoint, region)) = store() else {
        return;
    };
    let link = ThrottledLink::start(&address_of(&endpoint), 1_000_000, 100_000_000).await;
    let engine = FakeEngine::start().await;
    engine.save_bytes(40 * MIB);
    let home = tempfile::TempDir::new().expect("create a temp dir");
    let mut deploy = deploy_command(&engine, home.path(), &spec, &link.url(), &region)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn celld deploy");
    let store = celld::bucket::Bucket::open(&spec, Some(&endpoint), &region, None, Some("images"))
        .expect("open the bucket");
    let outcome = async {
        wait_until(
            "a part to be on its way",
            Duration::from_secs(120),
            || async {
                link.requests()
                    .iter()
                    .any(|line| line.contains("partNumber=1"))
                    .then_some(())
            },
        )
        .await;
        super::harness::signal_group(deploy.id(), "TERM");
        let started = std::time::Instant::now();
        while deploy.try_wait().expect("poll the deploy").is_none() {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "the deploy did not end after TERM"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let requests = link.requests();
        assert!(
            requests
                .iter()
                .any(|line| line.starts_with("DELETE ") && line.contains("uploadId=")),
            "no abort was sent: {requests:#?}"
        );
    };
    let outcome =
        futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    let _ = deploy.kill();
    delete_all(&store).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// A signal that comes while the store completes the upload is not swallowed:
/// the deploy ends with an error and selects nothing.
#[tokio::test]
async fn a_deploy_terminated_while_its_upload_completes_publishes_nothing() {
    let Some((spec, endpoint, region)) = store() else {
        return;
    };
    let link = ThrottledLink::start(&address_of(&endpoint), 100_000_000, 100_000_000).await;
    link.hold_completion(Duration::from_secs(8));
    let engine = FakeEngine::start().await;
    engine.save_bytes(6 * MIB);
    let home = tempfile::TempDir::new().expect("create a temp dir");
    let mut deploy = deploy_command(&engine, home.path(), &spec, &link.url(), &region)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn celld deploy");
    let store = celld::bucket::Bucket::open(&spec, Some(&endpoint), &region, None, Some("images"))
        .expect("open the bucket");
    let outcome = async {
        wait_until(
            "the request that completes the upload",
            Duration::from_secs(120),
            || async {
                link.requests()
                    .iter()
                    .any(|line| line.starts_with("POST ") && line.contains("uploadId="))
                    .then_some(())
            },
        )
        .await;
        super::harness::signal_group(deploy.id(), "TERM");
        let started = std::time::Instant::now();
        let status = loop {
            if let Some(status) = deploy.try_wait().expect("poll the deploy") {
                break status;
            }
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "the deploy did not end after TERM"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let mut stderr = String::new();
        std::io::Read::read_to_string(&mut deploy.stderr.take().unwrap(), &mut stderr).ok();
        assert!(
            !status.success(),
            "the deploy exited 0 after TERM: {stderr}"
        );
        assert!(stderr.contains("interrupted"), "{stderr}");
        assert!(
            store
                .head(celld::fleet::CURRENT_POINTER_KEY)
                .await
                .unwrap()
                .is_none(),
            "a version was selected after TERM"
        );
    };
    let outcome =
        futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    let _ = deploy.kill();
    delete_all(&store).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// `celld dev` writes its deployment through the code that `celld deploy` uses.
/// It keeps its own shutdown: a TERM ends it cleanly.
#[tokio::test]
async fn a_celld_dev_that_is_terminated_exits_cleanly() {
    let mut server = Server::start("bench-hello", &[]).await;
    let status = server.stop_status().expect("the supervisor ended");
    assert!(status.success(), "celld dev ended with {status:?}");
}

/// A node reads the tar of an image in ranges. All of it in one request must end
/// in 15 seconds, and 30 MiB over a link of 1 MB/s takes 31; a range of 5 MiB
/// takes five.
#[tokio::test]
async fn a_node_loads_an_image_that_a_slow_link_cannot_carry_in_one_request() {
    let Some((_, endpoint, _)) = store() else {
        return;
    };
    let engine = FakeEngine::start().await;
    engine.save_bytes(30 * MIB);
    engine.require_image_load();
    let link = ThrottledLink::start(&address_of(&endpoint), 100_000_000, 1_000_000).await;
    let env = engine.env();
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let Some(fleet) = Fleet::start_each_at("container-images", &[&env], Some(link.url())).await
    else {
        return;
    };
    let mut fleet = fleet;
    let outcome = async {
        let started: serde_json::Value = fleet
            .client
            .get(format!("{}/start", fleet.nodes[0].public))
            .send()
            .await
            .expect("start the container")
            .json()
            .await
            .expect("the answer is JSON");
        assert_eq!(started["started"], true, "{started}");
        wait_until(
            "the container to be created from the loaded image",
            Duration::from_secs(120),
            || async { (!engine.created().is_empty()).then_some(()) },
        )
        .await;
        let loads = engine.image_loads();
        assert!(!loads.is_empty(), "the image was never loaded");
        assert!(
            loads.iter().all(|bytes| *bytes == 30 * MIB),
            "the engine was handed {loads:?}"
        );
    };
    let outcome =
        futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
