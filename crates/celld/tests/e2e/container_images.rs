//! Per-container image selection: `ctx.container.images` and
//! `start({ image })`, against a fake container engine.

use std::time::Duration;

use serde_json::{json, Value};

use super::fake_engine::FakeEngine;
use super::harness::{delete_all, fixture_dir, run_id, wait_until, Server};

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
            etag.trim_matches('"').ends_with("-3"),
            "the tar went up as three parts, but its ETag is {etag}"
        );
    };
    let outcome =
        futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    delete_all(&store).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
