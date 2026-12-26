//! Two nodes on one bucket, and the call of one that reaches an object the other
//! owns, over the pooled tunnel between them. A call whose headers state a
//! length or an encoding its message does not have must not change what the
//! next call on the same tunnel is: the host frames every request it writes to a
//! peer.
//!
//! Needs a real S3-compatible bucket, as the object-store contract suite does:
//! without `CELLD_STORE_CONTRACT_BUCKET` the test passes after saying it was
//! skipped. The credentials and `AWS_ENDPOINT_URL` come from the environment.
//! `crates/celld/tests/stores/run.sh rustfs` brings up a store to point at.

// The test supervises real node processes, outside the execution boundary the
// disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use celld::bucket::Bucket;
use futures_util::FutureExt as _;
use serde_json::Value;

use super::harness::{
    client, fixture_dir, fleet_permit, free_port, run_id, signal_group, wait_fleet_node_ready,
};

const CELLD: &str = env!("CARGO_BIN_EXE_celld");
const TOKEN: &str = "fetch-framing-fleet-token";

/// The one region the deploy, both nodes and the cleanup use.
fn region() -> String {
    std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into())
}

struct Node {
    child: Child,
    public: String,
    home: PathBuf,
}

impl Node {
    fn spawn(home: &Path, index: usize, bucket: &str, endpoint: &str) -> Node {
        let (public, internal) = (free_port(), free_port());
        let home = home.join(format!("node-{index}"));
        std::fs::create_dir_all(&home).expect("create the node directory");
        let log = std::fs::File::create(home.join("celld.log")).expect("create the node log");
        let child = Command::new(CELLD)
            .args(["--bucket", bucket, "--endpoint", endpoint])
            .args(["--region", &region()])
            .args(["--listen", &format!("127.0.0.1:{public}")])
            .args(["--internal-listen", &format!("127.0.0.1:{internal}")])
            .args(["--advertise", &format!("127.0.0.1:{internal}")])
            .env("CELLD_NODE", format!("framing-{index}"))
            .env("CELLD_WATCH", home.join("state"))
            .env("CELLD_OPERATOR_TOKEN", TOKEN)
            .env("CELLD_CONFIG_DIR", home.join("config"))
            .current_dir(&home)
            .stdin(Stdio::null())
            .stdout(log.try_clone().expect("clone the log handle"))
            .stderr(log)
            .process_group(0)
            .spawn()
            .expect("spawn celld");
        Node {
            child,
            public: format!("http://127.0.0.1:{public}"),
            home,
        }
    }

    async fn wait_ready(&self, client: &reqwest::Client) {
        wait_fleet_node_ready(client, &self.public, &self.home, Duration::from_secs(120)).await;
    }

    async fn call(&self, client: &reqwest::Client, name: &str, call: &str) -> Value {
        let url = format!("{}/?name={name}&call={call}", self.public);
        client
            .get(&url)
            .send()
            .await
            .unwrap_or_else(|error| panic!("{url}: {error}"))
            .json()
            .await
            .unwrap_or_else(|error| panic!("{url}: the answer is not JSON: {error}"))
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        signal_group(self.child.id(), "TERM");
        let deadline = Instant::now() + Duration::from_secs(45);
        while Instant::now() < deadline {
            if matches!(self.child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        signal_group(self.child.id(), "KILL");
        let _ = self.child.wait();
    }
}

#[tokio::test]
async fn a_false_length_on_a_call_to_a_peer_does_not_change_the_next_call() {
    let Ok(bucket) = std::env::var("CELLD_STORE_CONTRACT_BUCKET") else {
        eprintln!("skipped: CELLD_STORE_CONTRACT_BUCKET is not set");
        return;
    };
    let _fleet = fleet_permit().await;
    let endpoint = std::env::var("AWS_ENDPOINT_URL").expect("AWS_ENDPOINT_URL names the store");
    // A prefix of its own, so a run starts with no cells from an earlier one.
    let run = run_id("framing");
    let prefix = run.clone();
    let spec = format!("{}/{run}", bucket.trim_end_matches('/'));
    let bucket = spec.clone();
    let home = tempfile::TempDir::new().expect("create a temp dir");
    let deployed = Command::new(CELLD)
        .arg("deploy")
        .arg(fixture_dir("fetch-framing-fleet"))
        .args(["--bucket", &bucket, "--endpoint", &endpoint])
        .args(["--region", &region()])
        .env("CELLD_CONFIG_DIR", home.path().join("deploy"))
        .current_dir(home.path())
        .output()
        .expect("run celld deploy");
    assert!(
        deployed.status.success(),
        "celld deploy failed: {}",
        String::from_utf8_lossy(&deployed.stderr)
    );

    // The nodes live inside the block, so they are stopped (and write nothing
    // more) before the run's objects are deleted, also when an assertion fails.
    let outcome = std::panic::AssertUnwindSafe(async {
        let nodes = [
            Node::spawn(home.path(), 0, &bucket, &endpoint),
            Node::spawn(home.path(), 1, &bucket, &endpoint),
        ];
        let client = client();
        for node in &nodes {
            node.wait_ready(&client).await;
        }
        // Whichever node owns the object, one of the two reaches it over the
        // tunnel. Each call that states a framing its message lacks is followed
        // by a plain call from the same node, which goes over the same tunnel.
        let calls = [
            "get-with-length",
            "post-with-body",
            "post-without-body",
            "length-twice",
            "odd-case",
            "chunked",
            "delete-without-body",
        ];
        for name in ["cell-a", "cell-b"] {
            for node in &nodes {
                for call in calls {
                    let answer = node.call(&client, name, call).await;
                    assert!(
                        answer["method"].is_string(),
                        "{name} {call} through {}: {answer}",
                        node.public
                    );
                    let plain = node.call(&client, name, "plain").await;
                    assert_eq!(
                        plain["body"], "whole",
                        "{name}: the call after {call} through {}: {plain}",
                        node.public
                    );
                    assert_eq!(plain["method"], "POST", "{plain}");
                }
                // A body passed on to the object keeps its own length whatever
                // the script says of it, whether the object is here or on the
                // other node.
                for (size, chunked) in [(10, true), (5 << 20, false)] {
                    for query in ["", "&header=3", "&header=9000000"] {
                        let body = vec![b'q'; size];
                        let request =
                            client.post(format!("{}/stream?name={name}{query}", node.public));
                        let request = if chunked {
                            request.body(reqwest::Body::wrap_stream(futures_util::stream::iter([
                                Ok::<_, std::io::Error>(body),
                            ])))
                        } else {
                            request.body(body)
                        };
                        let answer: Value = request.send().await.unwrap().json().await.unwrap();
                        assert_eq!(
                            answer["body"].as_str().map(str::len),
                            Some(size),
                            "{name} through {} {size} bytes{query}: {answer}",
                            node.public
                        );
                        let plain = node.call(&client, name, "plain").await;
                        assert_eq!(plain["body"], "whole", "after {query}: {plain}");
                    }
                }
            }
        }
    })
    .catch_unwind()
    .await;
    clean(&spec, &prefix).await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// Deletes every object the run wrote under its prefix.
async fn clean(spec: &str, prefix: &str) {
    let region = region();
    let bucket = Bucket::open(spec, None, &region, None, Some("fetch-framing-fleet"))
        .unwrap_or_else(|error| panic!("open {spec}: {error:#}"));
    let keys: Vec<String> = bucket
        .list("")
        .await
        .unwrap_or_else(|error| panic!("list {prefix}: {error:#}"))
        .into_iter()
        .map(|meta| meta.location.to_string())
        .collect();
    let deleted = bucket.delete_many(&keys).await;
    assert_eq!(
        deleted.len(),
        keys.len(),
        "cleanup left objects under {prefix}"
    );
}
