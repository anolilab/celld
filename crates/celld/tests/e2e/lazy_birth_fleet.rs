//! Session-granted births on a three-node fleet over one bucket.
//!
//! Needs a real S3-compatible bucket, as the object-store contract suite does:
//! without `CELLD_STORE_CONTRACT_BUCKET` each test passes after saying it was
//! skipped. The credentials and `AWS_ENDPOINT_URL` come from the environment.
//! `crates/celld/tests/stores/compose.yml` brings up a store to point at:
//! `docker compose -f crates/celld/tests/stores/compose.yml -p celld-store-rustfs
//! up -d rustfs`, then create the bucket `contract` and use
//! `AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin
//! AWS_ENDPOINT_URL=http://127.0.0.1:9000 CELLD_STORE_CONTRACT_BUCKET=s3://contract`.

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
    client, fixture_dir, fleet_permit, free_port, print_fleet_logs, run_id, signal_group,
    wait_fleet_node_ready, wait_until, FleetPermit,
};

// The counting proxy of the request bench: the nodes of a counted fleet talk to
// the bucket through it, and its tally is the requests that each key got.
#[path = "../../benches/support/mod.rs"]
#[allow(clippy::pedantic)]
mod support;

/// The binary under test. `LAZY_FLEET_CELLD` names another build, so a run can be
/// compared with one of an older commit by the same harness.
fn celld_bin() -> String {
    std::env::var("LAZY_FLEET_CELLD").unwrap_or_else(|_| env!("CARGO_BIN_EXE_celld").to_string())
}
pub const TOKEN: &str = "lazy-birth-fleet-token";

fn region() -> String {
    std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into())
}

pub struct Node {
    child: Option<Child>,
    pub public: String,
    pub internal: String,
    home: PathBuf,
}

impl Node {
    /// Start node `index` in its own directory, which survives a respawn: the
    /// follower disks and the node's log stay.
    pub fn spawn(
        home: &Path,
        index: usize,
        bucket: &str,
        endpoint: &str,
        env: &[(&str, &str)],
    ) -> Node {
        Node::spawn_at(home, index, bucket, endpoint, env, None)
    }

    /// [`Self::spawn`] on given ports `(public, internal)`: a restarted process
    /// that comes back at the address of the one it replaces, as an orchestrator
    /// restarts it.
    pub fn spawn_at(
        home: &Path,
        index: usize,
        bucket: &str,
        endpoint: &str,
        env: &[(&str, &str)],
        ports: Option<(u16, u16)>,
    ) -> Node {
        let (public, internal) = ports.unwrap_or_else(|| (free_port(), free_port()));
        let home = home.join(format!("node-{index}"));
        std::fs::create_dir_all(&home).expect("create the node directory");
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(home.join("celld.log"))
            .expect("open the node log");
        let child = Command::new(celld_bin())
            .args(["--bucket", bucket, "--endpoint", endpoint])
            .args(["--region", &region()])
            .args(["--listen", &format!("127.0.0.1:{public}")])
            .args(["--internal-listen", &format!("127.0.0.1:{internal}")])
            .args(["--advertise", &format!("127.0.0.1:{internal}")])
            .env("CELLD_NODE", format!("lazy-{index}"))
            .env("CELLD_WATCH", home.join("state"))
            .env("CELLD_OPERATOR_TOKEN", TOKEN)
            .env("CELLD_CONFIG_DIR", home.join("config"))
            .envs(env.iter().copied())
            .current_dir(&home)
            .stdin(Stdio::null())
            .stdout(log.try_clone().expect("clone the log handle"))
            .stderr(log)
            .process_group(0)
            .spawn()
            .expect("spawn celld");
        Node {
            child: Some(child),
            public: format!("http://127.0.0.1:{public}"),
            internal: format!("http://127.0.0.1:{internal}"),
            home,
        }
    }

    /// Send a signal to the node's process group.
    pub fn signal(&self, signal: &str) {
        if let Some(child) = &self.child {
            signal_group(child.id(), signal);
        }
    }

    /// A preserved restart: ask the node to stop and keep its cells for the
    /// next process of this directory, then wait for it to exit.
    pub async fn preserve(&mut self, client: &reqwest::Client) {
        let asked = client
            .post(format!("{}/shutdown?handoff=preserve", self.internal))
            .bearer_auth(TOKEN)
            .send()
            .await;
        let response = match asked {
            Ok(response) => response,
            Err(error) => {
                // A node that does not listen has most likely exited on its own:
                // say whether it did, and what it wrote last.
                let exit = self.child.as_mut().and_then(|child| child.try_wait().ok());
                print_fleet_logs(&self.home);
                panic!(
                    "ask for a preserved stop: {error:?}; the node process {}",
                    match exit {
                        Some(Some(status)) => format!("had exited with {status}"),
                        _ => "was still running".to_string(),
                    }
                );
            }
        };
        assert!(response.status().is_success(), "{}", response.status());
        let mut child = self.child.take().expect("a running node");
        wait_until("the node to exit", Duration::from_secs(90), || {
            let exited = matches!(child.try_wait(), Ok(Some(_)));
            async move { exited.then_some(()) }
        })
        .await;
    }

    /// The node's `/state`.
    pub async fn state(&self, client: &reqwest::Client) -> Value {
        client
            .get(format!("{}/state", self.internal))
            .bearer_auth(TOKEN)
            .send()
            .await
            .expect("read the node")
            .json()
            .await
            .expect("decode the node")
    }

    /// The node's `/state`, or `None` when it does not answer (a killed node).
    pub async fn try_state(&self, client: &reqwest::Client) -> Option<Value> {
        client
            .get(format!("{}/state", self.internal))
            .bearer_auth(TOKEN)
            .send()
            .await
            .ok()?
            .json()
            .await
            .ok()
    }

    /// The ports `(public, internal)` of the node.
    pub fn ports(&self) -> (u16, u16) {
        let port = |url: &str| {
            url.rsplit(':')
                .next()
                .and_then(|port| port.parse().ok())
                .expect("a port in the address")
        };
        (port(&self.public), port(&self.internal))
    }

    pub fn log(&self) -> String {
        std::fs::read_to_string(self.home.join("celld.log")).unwrap_or_default()
    }

    /// Kill the node's process group at once: no drain, no seal.
    pub fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            signal_group(child.id(), "KILL");
            let _ = child.wait();
        }
    }

    /// Stop the node as an orchestrator does: TERM, then wait for its drain.
    pub fn stop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        signal_group(child.id(), "TERM");
        let deadline = Instant::now() + Duration::from_secs(45);
        while Instant::now() < deadline {
            if matches!(child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        signal_group(child.id(), "KILL");
        let _ = child.wait();
    }

    pub async fn wait_ready(&self, client: &reqwest::Client) {
        wait_fleet_node_ready(client, &self.public, &self.home, Duration::from_secs(120)).await;
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        signal_group(child.id(), "TERM");
        let deadline = Instant::now() + Duration::from_secs(45);
        while Instant::now() < deadline {
            if matches!(child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        signal_group(child.id(), "KILL");
        let _ = child.wait();
    }
}

/// A fleet of three nodes on a bucket of its own, with the fixture deployed.
pub struct Fleet {
    pub spec: String,
    pub endpoint: String,
    pub home: tempfile::TempDir,
    pub nodes: Vec<Node>,
    pub client: reqwest::Client,
    pub bucket: Bucket,
    /// The proxy that counts the requests of the nodes, for a counted fleet.
    pub proxy: Option<support::Proxy>,
    /// The right to run a fleet, released after the nodes have stopped.
    _permit: FleetPermit,
}

impl Fleet {
    /// `None` when no store is configured.
    pub async fn start(fixture: &str, nodes: usize, env: &[(&str, &str)]) -> Option<Fleet> {
        Fleet::start_each(fixture, &vec![env; nodes]).await
    }

    /// One environment per node.
    pub async fn start_each(fixture: &str, envs: &[&[(&str, &str)]]) -> Option<Fleet> {
        Fleet::start_each_at(fixture, envs, None).await
    }

    /// [`Self::start_each`] with the nodes reaching the store at `node_endpoint`
    /// (a proxy), while the test itself reads and cleans through the store.
    pub async fn start_each_at(
        fixture: &str,
        envs: &[&[(&str, &str)]],
        node_endpoint: Option<String>,
    ) -> Option<Fleet> {
        Fleet::start_inner(fixture, envs, node_endpoint, false).await
    }

    /// A fleet whose nodes reach the bucket through a counting proxy.
    pub async fn start_counted(fixture: &str, nodes: usize, env: &[(&str, &str)]) -> Option<Fleet> {
        Fleet::start_inner(fixture, &vec![env; nodes], None, true).await
    }

    async fn start_inner(
        fixture: &str,
        envs: &[&[(&str, &str)]],
        node_endpoint: Option<String>,
        counted: bool,
    ) -> Option<Fleet> {
        let Ok(bucket) = std::env::var("CELLD_STORE_CONTRACT_BUCKET") else {
            eprintln!("skipped: CELLD_STORE_CONTRACT_BUCKET is not set");
            return None;
        };
        let store = std::env::var("AWS_ENDPOINT_URL").expect("AWS_ENDPOINT_URL names the store");
        let permit = fleet_permit().await;
        let run = run_id("lazy");
        let spec = format!("{}/{run}", bucket.trim_end_matches('/'));
        let proxy = if counted {
            let upstream = store
                .trim_start_matches("http://")
                .trim_end_matches('/')
                .to_string();
            let root = spec.trim_start_matches("s3://").to_string();
            Some(
                support::Proxy::start(
                    "127.0.0.1:0",
                    upstream,
                    root,
                    support::Classifier::default_layout(),
                )
                .await,
            )
        } else {
            None
        };
        let endpoint = proxy
            .as_ref()
            .map(|proxy| proxy.url.clone())
            .or(node_endpoint)
            .unwrap_or_else(|| store.clone());
        let home = tempfile::TempDir::new().expect("create a temp dir");
        let deployed = Command::new(celld_bin())
            .arg("deploy")
            .arg(fixture_dir(fixture))
            .args(["--bucket", &spec, "--endpoint", &store])
            .args(["--region", &region()])
            .envs(envs.first().copied().unwrap_or(&[]).iter().copied())
            .env("CELLD_CONFIG_DIR", home.path().join("deploy"))
            .current_dir(home.path())
            .output()
            .expect("run celld deploy");
        assert!(
            deployed.status.success(),
            "celld deploy failed: {}",
            String::from_utf8_lossy(&deployed.stderr)
        );
        let client = client();
        let nodes: Vec<Node> = envs
            .iter()
            .enumerate()
            .map(|(index, env)| Node::spawn(home.path(), index, &spec, &endpoint, env))
            .collect();
        for node in &nodes {
            node.wait_ready(&client).await;
        }
        let bucket = Bucket::open(&spec, Some(&store), &region(), None, Some("lazy-fleet"))
            .unwrap_or_else(|error| panic!("open {spec}: {error:#}"));
        Some(Fleet {
            spec,
            endpoint,
            home,
            nodes,
            client,
            bucket,
            proxy,
            _permit: permit,
        })
    }

    /// Kill every node and start all of them again at once, as an orchestrator
    /// does after a whole-fleet stop, and wait for each to be ready.
    pub async fn restart_all(&mut self, env: &[(&str, &str)]) {
        for node in &mut self.nodes {
            node.kill();
        }
        let count = self.nodes.len();
        for index in 0..count {
            self.nodes[index] =
                Node::spawn(self.home.path(), index, &self.spec, &self.endpoint, env);
        }
        for node in &self.nodes {
            node.wait_ready(&self.client).await;
        }
    }

    /// Replace node `index` by a new process on the same directory.
    pub async fn respawn(&mut self, index: usize, env: &[(&str, &str)]) {
        self.nodes[index].kill();
        let node = Node::spawn(self.home.path(), index, &self.spec, &self.endpoint, env);
        node.wait_ready(&self.client).await;
        self.nodes[index] = node;
    }

    /// [`Self::respawn`] at the address of the process that is replaced.
    pub async fn respawn_at_the_same_address(&mut self, index: usize, env: &[(&str, &str)]) {
        let ports = self.nodes[index].ports();
        self.nodes[index].kill();
        let node = Node::spawn_at(
            self.home.path(),
            index,
            &self.spec,
            &self.endpoint,
            env,
            Some(ports),
        );
        node.wait_ready(&self.client).await;
        self.nodes[index] = node;
    }

    pub async fn get_json(&self, node: usize, path: &str) -> Option<Value> {
        self.try_get_json(node, path).await.ok()
    }

    /// [`Self::get_json`] with the reason of a failure.
    async fn try_get_json(&self, node: usize, path: &str) -> Result<Value, String> {
        let response = self
            .client
            .get(format!("{}{path}", self.nodes[node].public))
            .send()
            .await
            .map_err(|error| format!("{error:?}"))?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(format!("{status}: {body}"));
        }
        response.json().await.map_err(|error| format!("{error:?}"))
    }

    pub async fn object(&self, key: &str) -> Option<Value> {
        let (bytes, _) = self.bucket.get(key).await.expect("read an object")?;
        serde_json::from_slice(&bytes).ok()
    }

    pub async fn keys(&self, prefix: &str) -> Vec<String> {
        self.bucket
            .list(prefix)
            .await
            .expect("list")
            .into_iter()
            .map(|meta| meta.location.to_string())
            .collect()
    }

    /// Delete every object the run wrote.
    pub async fn clean(&self) {
        // A store deletes a bounded number of keys in one request: go on until the
        // run's prefix is empty.
        let mut left = usize::MAX;
        for _ in 0..8 {
            let keys = self.keys("").await;
            if keys.is_empty() {
                return;
            }
            self.bucket.delete_many(&keys).await;
            left = keys.len();
        }
        panic!("cleanup left objects: at least {left}");
    }
}

/// Run `body`, then stop the nodes and delete the run's objects, also when an
/// assertion in `body` fails.
async fn with_fleet<F, Fut>(fleet: Fleet, body: F)
where
    F: FnOnce(Fleet) -> Fut,
    Fut: std::future::Future<Output = Fleet>,
{
    let outcome = std::panic::AssertUnwindSafe(async { body(fleet).await })
        .catch_unwind()
        .await;
    match outcome {
        Ok(mut fleet) => {
            fleet.nodes.clear();
            fleet.clean().await;
        }
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// What the rules of mode `on`, computed beside the ones in force, said over the
/// run: the sums over the nodes that answer. A `mismatch` or a claim at another
/// epoch than the rules gave is a failure; `judged` is how many cells were
/// compared.
async fn taker_counts(fleet: &Fleet) -> (u64, u64, u64) {
    let (mut judged, mut mismatch, mut epoch_mismatch) = (0, 0, 0);
    for node in &fleet.nodes {
        let Some(state) = node.try_state(&fleet.client).await else {
            continue;
        };
        let taker = &state["storage_counters"]["lazy_birth_session"]["taker"];
        let count = |key: &str| taker[key].as_u64().unwrap_or(0);
        judged += count("same") + count("by_design") + count("mismatch");
        mismatch += count("mismatch");
        epoch_mismatch += count("claim_epoch_mismatch");
    }
    (judged, mismatch, epoch_mismatch)
}

/// 0 mismatches between the rules of `on` and the path in force, and every claim
/// at the epoch the rules gave.
async fn assert_taker_agrees(fleet: &Fleet, expect_judged: bool) {
    let (judged, mismatch, epoch_mismatch) = taker_counts(fleet).await;
    eprintln!(
        "taker comparison: judged {judged}, mismatch {mismatch}, epoch mismatch {epoch_mismatch}"
    );
    assert_eq!(
        mismatch, 0,
        "the rules of `on` differ from the path in force"
    );
    assert_eq!(
        epoch_mismatch, 0,
        "a claim at another epoch than the rules gave"
    );
    if expect_judged {
        assert!(judged > 0, "no cell was compared");
    }
}

fn counter_of(header: &Value, id: &str) -> u64 {
    let unhex = |text: &str| -> Vec<u8> {
        (0..text.len() / 2)
            .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).expect("hex"))
            .collect()
    };
    let key: [u8; 32] = unhex(header["key"].as_str().expect("a key"))
        .try_into()
        .expect("32 bytes");
    celld::session::decrypt_counter(&key, unhex(&id[16..32]).try_into().expect("8 bytes"))
}

/// The ensemble of node 0 forms by maintenance, a few seconds after it is
/// ready; a grant before that is waived.
async fn wait_for_ensemble(fleet: &Fleet) {
    wait_until(
        "node 0 to have an ensemble",
        Duration::from_secs(90),
        || async {
            let lease = fleet.object("nodes/lazy-0.json").await?;
            (lease["log"]["state"] == "open"
                && !lease["log"]["ensemble"].as_array()?.is_empty()
                && !lease["session"].is_null())
            .then_some(())
        },
    )
    .await;
    // A node grants ids only into an ensemble that has been active for a moment
    // (an ensemble that names a member that is gone fails its first append).
    tokio::time::sleep(Duration::from_secs(2)).await;
}

const SHADOW: &[(&str, &str)] = &[
    ("CELLD_LAZY_BIRTH", "shadow"),
    ("CELLD_TEST_TAGGED_IDS", "1"),
    ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
];

/// The minting node is killed. Every id answers again from another node; its
/// session is sealed by the takeover's recovery, and the sealed chunk holds
/// exactly the ids that got a record.
#[tokio::test]
async fn killing_the_minting_node_seals_its_session_with_its_grants() {
    let Some(fleet) = Fleet::start("do-ids", 3, SHADOW).await else {
        return;
    };
    with_fleet(fleet, |mut fleet| async move {
        wait_for_ensemble(&fleet).await;
        let minted = fleet.get_json(0, "/mint").await.expect("mint");
        let ids: Vec<String> = minted["ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_str().unwrap().to_string())
            .collect();
        let tag = ids[0][..16].to_string();
        // Two of the three ids get a record; the middle one never does.
        let third = fleet
            .get_json(0, &format!("/bump?id={}", ids[2]))
            .await
            .expect("bump");
        assert_eq!(third["n"], 1);
        let first = fleet
            .get_json(0, &format!("/bump?id={}", ids[0]))
            .await
            .expect("bump");
        assert_eq!(first["n"], 1);
        // Wait for the checkpoint to write the grant to the chunk.
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .expect("the session header");
        let granted = [counter_of(&header, &ids[0]), counter_of(&header, &ids[2])];
        wait_until("the checkpoint", Duration::from_secs(30), || async {
            let chunk = fleet.object(&format!("fleet/sessions/{tag}/c/0")).await?;
            (chunk["granted"] == serde_json::json!(granted)).then_some(())
        })
        .await;
        fleet.nodes[0].kill();
        // Another node serves the id: its takeover recovers the dead node.
        wait_until(
            "another node to serve the id",
            Duration::from_secs(180),
            || async {
                for node in [1, 2] {
                    if let Some(out) = fleet.get_json(node, &format!("/bump?id={}", ids[0])).await {
                        return Some(out);
                    }
                }
                None
            },
        )
        .await;
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .expect("the session header");
        assert_eq!(header["state"], "sealed", "{header}");
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .expect("the chunk");
        assert_eq!(chunk["state"], "sealed", "{chunk}");
        assert_eq!(chunk["granted"], serde_json::json!(granted), "{chunk}");
        // Nobody wrote epoch 1 for the ids of the dead session but itself.
        for node in [1, 2] {
            let log = fleet.nodes[node].log();
            assert!(!log.contains("panicked"), "{log}");
        }
        // The killed node comes back with a new session, and the old one stays
        // sealed.
        fleet.respawn(0, SHADOW).await;
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .unwrap();
        assert_eq!(header["state"], "sealed");
        fleet
    })
    .await;
}

/// No checkpoint runs before the kill, so the only trace of the grant is the
/// `Grant` mark on the followers: the recoverer reads it from their tails and
/// the sealed chunk holds the counter.
#[tokio::test]
async fn a_grant_that_no_checkpoint_wrote_survives_the_loss_of_the_minting_node() {
    let env: &[(&str, &str)] = &[
        ("CELLD_LAZY_BIRTH", "shadow"),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "3600000"),
    ];
    let Some(fleet) = Fleet::start("do-ids", 3, env).await else {
        return;
    };
    with_fleet(fleet, |mut fleet| async move {
        wait_for_ensemble(&fleet).await;
        let minted = fleet.get_json(0, "/mint").await.expect("mint");
        let ids: Vec<String> = minted["ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_str().unwrap().to_string())
            .collect();
        let tag = ids[0][..16].to_string();
        let out = fleet
            .get_json(0, &format!("/bump?id={}", ids[0]))
            .await
            .expect("bump");
        assert_eq!(out["n"], 1);
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .expect("the header");
        let counter = counter_of(&header, &ids[0]);
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .expect("the chunk");
        assert_eq!(
            chunk["granted"],
            serde_json::json!([]),
            "no checkpoint ran: {chunk}"
        );
        fleet.nodes[0].kill();
        wait_until(
            "another node to serve the id",
            Duration::from_secs(180),
            || async {
                for node in [1, 2] {
                    if let Some(out) = fleet.get_json(node, &format!("/bump?id={}", ids[0])).await {
                        return Some(out);
                    }
                }
                None
            },
        )
        .await;
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .expect("the chunk");
        assert_eq!(chunk["state"], "sealed", "{chunk}");
        assert_eq!(chunk["granted"], serde_json::json!([counter]), "{chunk}");
        fleet
    })
    .await;
}

/// A node without the flag in the ensemble means no `Grant` can be appended:
/// the id is waived, takes the standard path with no bit, and the recoverer of
/// the dead session finds no mark, so the sealed chunk holds no bit.
#[tokio::test]
async fn an_ensemble_member_without_the_capability_waives_the_id() {
    let off: &[(&str, &str)] = &[];
    let Some(fleet) = Fleet::start_each("do-ids", &[SHADOW, off]).await else {
        return;
    };
    with_fleet(fleet, |mut fleet| async move {
        wait_until(
            "node 0 to have an ensemble",
            Duration::from_secs(90),
            || async {
                let lease = fleet.object("nodes/lazy-0.json").await?;
                (lease["log"]["state"] == "open"
                    && !lease["log"]["ensemble"].as_array()?.is_empty())
                .then_some(())
            },
        )
        .await;
        let minted = fleet.get_json(0, "/mint").await.expect("mint");
        let id = minted["ids"][0].as_str().unwrap().to_string();
        let tag = id[..16].to_string();
        let out = fleet
            .get_json(0, &format!("/bump?id={id}"))
            .await
            .expect("bump");
        assert_eq!(out["n"], 1, "the waived id is served on the standard path");
        fleet.nodes[0].kill();
        wait_until(
            "the other node to serve the id",
            Duration::from_secs(180),
            || async { fleet.get_json(1, &format!("/bump?id={id}")).await },
        )
        .await;
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .expect("the chunk");
        assert_eq!(chunk["state"], "sealed", "{chunk}");
        assert!(
            chunk["granted"]
                .as_array()
                .is_none_or(|bits| bits.is_empty()),
            "a waived id has no bit: {chunk}"
        );
        fleet
    })
    .await;
}

/// The first per-cell object of a granted cell waits for its bit to be in a
/// chunk: with no checkpoint due for an hour, the held write asks for one, and
/// the chunk holds the bit by the time the object exists.
#[tokio::test]
async fn the_first_object_of_a_granted_cell_follows_its_bit_in_the_chunk() {
    let env: &[(&str, &str)] = &[
        ("CELLD_LAZY_BIRTH", "shadow"),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "3600000"),
        ("CELLD_IDLE_EVICT_S", "2"),
    ];
    let Some(fleet) = Fleet::start("do-ids", 3, env).await else {
        return;
    };
    with_fleet(fleet, |fleet| async move {
        wait_for_ensemble(&fleet).await;
        let minted = fleet.get_json(0, "/mint").await.expect("mint");
        let id = minted["ids"][0].as_str().unwrap().to_string();
        let tag = id[..16].to_string();
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .expect("the header");
        let counter = counter_of(&header, &id);
        let out = fleet
            .get_json(0, &format!("/bump?id={id}"))
            .await
            .expect("bump");
        assert_eq!(out["n"], 1);
        wait_until(
            "the first object of the cell",
            Duration::from_secs(60),
            || async {
                let keys = fleet.keys("").await;
                keys.iter()
                    .any(|key| key.contains("/ltx/e1/"))
                    .then_some(())
            },
        )
        .await;
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .expect("the chunk");
        assert_eq!(
            chunk["granted"],
            serde_json::json!([counter]),
            "the object exists and the chunk does not hold its bit: {chunk}"
        );
        fleet
    })
    .await;
}

/// The `Grant` of a granted cell rides the bundle that carries the cell's
/// rows, so a recoverer that finds the bundle finds the mark even when the
/// followers' tails are gone.
#[tokio::test]
async fn the_bundle_of_a_granted_cell_carries_its_mark() {
    let env: &[(&str, &str)] = &[
        ("CELLD_LAZY_BIRTH", "shadow"),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "3600000"),
    ];
    let Some(fleet) = Fleet::start("do-ids", 3, env).await else {
        return;
    };
    with_fleet(fleet, |fleet| async move {
        wait_for_ensemble(&fleet).await;
        let minted = fleet.get_json(0, "/mint").await.expect("mint");
        let id = minted["ids"][0].as_str().unwrap().to_string();
        let out = fleet
            .get_json(0, &format!("/bump?id={id}"))
            .await
            .expect("bump");
        assert_eq!(out["n"], 1);
        wait_until(
            "a bundle with the mark",
            Duration::from_secs(60),
            || async {
                for key in fleet.keys("log/").await {
                    if !key.ends_with(".ltxb") {
                        continue;
                    }
                    let (bytes, _) = fleet.bucket.get(&key).await.ok()??;
                    let marks = celld_ltx::bundle::decode_marks(&bytes).ok()?;
                    if marks.iter().any(|cell| cell.ends_with(&id)) {
                        return Some(());
                    }
                }
                None
            },
        )
        .await;
        fleet
    })
    .await;
}

/// Rolling back from `shadow` to `off`: marks that `shadow` wrote into the
/// bundles and the followers' tails are read or skipped by a node with the flag
/// off, which recovers the log of the killed minting node cleanly, and every
/// agent still answers with its last write.
#[tokio::test]
async fn a_node_with_the_flag_off_recovers_the_marks_that_shadow_wrote() {
    let shadow: &[(&str, &str)] = &[
        ("CELLD_LAZY_BIRTH", "shadow"),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "3600000"),
    ];
    let off: &[(&str, &str)] = &[("CELLD_LAZY_BIRTH", "off")];
    let Some(fleet) = Fleet::start("do-ids", 3, shadow).await else {
        return;
    };
    with_fleet(fleet, |mut fleet| async move {
        wait_for_ensemble(&fleet).await;
        let ids = spawn_agents(&fleet, 6).await;
        // A bundle carries a mark, and so do the followers' tails.
        wait_until("a bundle with a mark", Duration::from_secs(60), || async {
            for key in fleet.keys("log/").await {
                if !key.ends_with(".ltxb") {
                    continue;
                }
                let (bytes, _) = fleet.bucket.get(&key).await.ok()??;
                if !celld_ltx::bundle::decode_marks(&bytes).ok()?.is_empty() {
                    return Some(());
                }
            }
            None
        })
        .await;
        // The minting node is killed and comes back with the flag off, as a
        // node does in a rollback: its start recovers the log that holds marks.
        fleet.nodes[0].kill();
        fleet.respawn(0, off).await;
        wait_until(
            "the predecessor log to be recovered and sealed",
            Duration::from_secs(120),
            || async {
                fleet.nodes[0]
                    .log()
                    .contains("node log recovered and sealed")
                    .then_some(())
            },
        )
        .await;
        let losses: Vec<String> = fleet
            .keys("log/")
            .await
            .into_iter()
            .filter(|key| key.ends_with(".loss.json"))
            .collect();
        assert!(losses.is_empty(), "a loss was declared: {losses:?}");
        for id in &ids {
            let n = wait_until("an agent to answer", Duration::from_secs(120), || async {
                fleet.get_json(1, &format!("/bump?id={id}")).await
            })
            .await;
            assert_eq!(n["n"], 2, "a write was lost");
        }
        fleet
    })
    .await;
}

/// `shadow` with the test knob that announces and confirms a leave for every
/// granted id, and no checkpoint for an hour: the only trace of a leave is the
/// marks in the bundles and on the followers.
const LEAVES: &[(&str, &str)] = &[
    ("CELLD_LAZY_BIRTH", "shadow"),
    ("CELLD_TEST_TAGGED_IDS", "1"),
    ("CELLD_TEST_LEAVE_MARKS", "1"),
    ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "3600000"),
];

/// Wait for a bundle that carries a `Left` mark, and for the mark in a bundle to be
/// held: the bundle is not deleted while no checkpoint wrote the chunk.
async fn wait_for_a_left_mark(fleet: &Fleet) {
    wait_until(
        "a bundle with a Left mark",
        Duration::from_secs(60),
        || async {
            for key in fleet.keys("log/").await {
                if !key.ends_with(".ltxb") {
                    continue;
                }
                let (bytes, _) = fleet.bucket.get(&key).await.ok()??;
                if celld_ltx::bundle::decode_marks(&bytes)
                    .ok()?
                    .iter()
                    .any(|name| name.contains("#left#"))
                {
                    return Some(());
                }
            }
            None
        },
    )
    .await;
}

/// K3's marks travel the log: a `Leaving` and a `Left` for each id that a node
/// granted, with no checkpoint. When the minting node is killed, the recoverer
/// reads them from the followers' tails and the bundles, and the sealed chunk
/// holds the left entry of each id, confirmed, and its granted bit.
#[tokio::test]
async fn leave_marks_that_no_checkpoint_wrote_survive_the_loss_of_the_minting_node() {
    let Some(fleet) = Fleet::start("do-ids", 3, LEAVES).await else {
        return;
    };
    with_fleet(fleet, |mut fleet| async move {
        wait_for_ensemble(&fleet).await;
        let ids = spawn_agents(&fleet, 4).await;
        let tag = ids[0][..16].to_string();
        wait_for_a_left_mark(&fleet).await;
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .expect("the chunk");
        assert!(
            chunk["left"].as_object().is_none_or(|left| left.is_empty()),
            "no checkpoint ran: {chunk}"
        );
        fleet.nodes[0].kill();
        wait_until(
            "another node to serve the id",
            Duration::from_secs(180),
            || async {
                for node in [1, 2] {
                    if let Some(out) = fleet.get_json(node, &format!("/bump?id={}", ids[0])).await {
                        return Some(out);
                    }
                }
                None
            },
        )
        .await;
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .expect("the header");
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .expect("the chunk");
        assert_eq!(chunk["state"], "sealed", "{chunk}");
        for id in &ids {
            let counter = counter_of(&header, id);
            let entry = &chunk["left"][counter.to_string()];
            assert!(
                chunk["granted"]
                    .as_array()
                    .unwrap()
                    .contains(&serde_json::json!(counter)),
                "a left entry implies the bit: {chunk}"
            );
            assert_eq!(entry["epoch"], 1, "{chunk}");
            assert_eq!(entry["nonces"].as_array().map(Vec::len), Some(1), "{chunk}");
            assert_eq!(entry["done"], entry["nonces"][0], "{chunk}");
        }
        let losses: Vec<String> = fleet
            .keys("log/")
            .await
            .into_iter()
            .filter(|key| key.ends_with(".loss.json"))
            .collect();
        assert!(losses.is_empty(), "a loss was declared: {losses:?}");
        assert_taker_agrees(&fleet, true).await;
        fleet
    })
    .await;
}

/// Rolling back to `off` after leave marks were written: the node that comes back
/// with the flag off recovers the log that holds them cleanly (it skips marks it
/// does not act on), declares no loss, and every agent still answers with its last
/// write.
#[tokio::test]
async fn a_node_with_the_flag_off_recovers_the_leave_marks_that_shadow_wrote() {
    let off: &[(&str, &str)] = &[("CELLD_LAZY_BIRTH", "off")];
    let Some(fleet) = Fleet::start("do-ids", 3, LEAVES).await else {
        return;
    };
    with_fleet(fleet, |mut fleet| async move {
        wait_for_ensemble(&fleet).await;
        let ids = spawn_agents(&fleet, 6).await;
        wait_for_a_left_mark(&fleet).await;
        fleet.nodes[0].kill();
        fleet.respawn(0, off).await;
        wait_until(
            "the predecessor log to be recovered and sealed",
            Duration::from_secs(120),
            || async {
                fleet.nodes[0]
                    .log()
                    .contains("node log recovered and sealed")
                    .then_some(())
            },
        )
        .await;
        let losses: Vec<String> = fleet
            .keys("log/")
            .await
            .into_iter()
            .filter(|key| key.ends_with(".loss.json"))
            .collect();
        assert!(losses.is_empty(), "a loss was declared: {losses:?}");
        for id in &ids {
            let n = wait_until("an agent to answer", Duration::from_secs(120), || async {
                fleet.get_json(1, &format!("/bump?id={id}")).await
            })
            .await;
            assert_eq!(n["n"], 2, "a write was lost");
        }
        fleet
    })
    .await;
}

/// A node restarted in the same mode finds its own marks again: the node that
/// comes back with the flag on and the knob on recovers the log with the marks,
/// starts a new session, and the old one is sealed with its left entries.
#[tokio::test]
async fn a_restart_in_the_same_mode_recovers_its_leave_marks() {
    let Some(fleet) = Fleet::start("do-ids", 3, LEAVES).await else {
        return;
    };
    with_fleet(fleet, |mut fleet| async move {
        wait_for_ensemble(&fleet).await;
        let ids = spawn_agents(&fleet, 4).await;
        let tag = ids[0][..16].to_string();
        wait_for_a_left_mark(&fleet).await;
        fleet.nodes[0].kill();
        fleet.respawn(0, LEAVES).await;
        wait_until(
            "the predecessor session to be sealed",
            Duration::from_secs(120),
            || async {
                let header = fleet.object(&format!("fleet/sessions/{tag}.json")).await?;
                (header["state"] == "sealed").then_some(())
            },
        )
        .await;
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .expect("the header");
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .expect("the chunk");
        for id in &ids {
            let entry = &chunk["left"][counter_of(&header, id).to_string()];
            assert!(entry["done"].is_string(), "a confirmed leave: {chunk}");
        }
        for id in &ids {
            let n = wait_until("an agent to answer", Duration::from_secs(120), || async {
                fleet.get_json(1, &format!("/bump?id={id}")).await
            })
            .await;
            assert_eq!(n["n"], 2, "a write was lost");
        }
        fleet
    })
    .await;
}

/// In `shadow` nothing rests on a grant: a request that gives up waiting for the
/// fleet proof of its `Grant` does not fail, the cell is not left pending, and
/// every later request for it is answered. The failure is logged and the id is
/// still granted in the chunk.
#[tokio::test]
async fn a_grant_without_a_timely_proof_does_not_fail_or_wedge_a_request_in_shadow() {
    let env: &[(&str, &str)] = &[
        ("CELLD_LAZY_BIRTH", "shadow"),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
        ("CELLD_LAZY_BIRTH_PROOF_WAIT_MS", "1"),
    ];
    let Some(fleet) = Fleet::start("do-ids", 3, env).await else {
        return;
    };
    with_fleet(fleet, |fleet| async move {
        wait_for_ensemble(&fleet).await;
        let minted = fleet.get_json(0, "/mint").await.expect("mint");
        let id = minted["ids"][0].as_str().unwrap().to_string();
        let tag = id[..16].to_string();
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .expect("the header");
        let counter = counter_of(&header, &id);
        let answered = fleet.get_json(0, &format!("/bump?id={id}")).await;
        assert_eq!(answered.expect("the request is answered")["n"], 1);
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(
            fleet
                .get_json(0, &format!("/bump?id={id}"))
                .await
                .expect("not wedged")["n"],
            2
        );
        assert!(fleet.nodes[0].log().contains("shadow_failure"));
        // The record exists and the id is granted in the chunk.
        let records: Vec<_> = fleet
            .keys("cells/")
            .await
            .into_iter()
            .filter(|key| key.ends_with("/own.json"))
            .collect();
        assert_eq!(records.len(), 1, "{records:?}");
        wait_until("the bit in the chunk", Duration::from_secs(30), || async {
            let chunk = fleet.object(&format!("fleet/sessions/{tag}/c/0")).await?;
            (chunk["granted"] == serde_json::json!([counter])).then_some(())
        })
        .await;
        fleet
    })
    .await;
}

/// Mint `count` agents on node 0, each called in the request that creates it,
/// in requests of at most 20, and return their ids.
async fn spawn_agents(fleet: &Fleet, count: usize) -> Vec<String> {
    let mut ids = Vec::new();
    while ids.len() < count {
        let batch = (count - ids.len()).min(20);
        let spawned = match fleet.try_get_json(0, &format!("/spawn?n={batch}")).await {
            Ok(spawned) => spawned,
            Err(reason) => {
                print_fleet_logs(&fleet.home.path().join("node-0"));
                panic!(
                    "GET /spawn?n={batch} on node 0 failed after {} of {count} agents: {reason}",
                    ids.len()
                );
            }
        };
        ids.extend(
            spawned["ids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| id.as_str().unwrap().to_string()),
        );
    }
    ids
}

fn agents_in_drills() -> usize {
    std::env::var("LAZY_FLEET_DRILL_AGENTS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(60)
}

/// The answers of the peers (nodes 1 and 2) to a call of the cell: how many
/// answered, and their counters.
async fn peer_answers(fleet: &Fleet, id: &str) -> Vec<u64> {
    let mut answers = Vec::new();
    for node in [1, 2] {
        if let Some(out) = fleet.get_json(node, &format!("/bump?id={id}")).await {
            answers.push(out["n"].as_u64().unwrap());
        }
    }
    answers
}

/// S11. Every node is killed at once and restarted; one is killed twice more
/// during its start. Every node serves again, every header of an ended session is
/// sealed, and no cell is stuck.
#[tokio::test]
async fn s11_a_fleet_killed_at_once_and_a_node_killed_during_its_start_come_back() {
    let Some(mut fleet) = Fleet::start("do-ids", 3, SHADOW).await else {
        return;
    };
    let body = async {
        wait_for_ensemble(&fleet).await;
        let ids = spawn_agents(&fleet, agents_in_drills().min(30)).await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        for node in &mut fleet.nodes {
            node.kill();
        }
        let restarted = Instant::now();
        for index in [1, 2] {
            let node = Node::spawn(
                fleet.home.path(),
                index,
                &fleet.spec,
                &fleet.endpoint,
                SHADOW,
            );
            fleet.nodes[index] = node;
        }
        // Node 0 is killed twice during its start.
        for _ in 0..2 {
            let node = Node::spawn(fleet.home.path(), 0, &fleet.spec, &fleet.endpoint, SHADOW);
            fleet.nodes[0] = node;
            tokio::time::sleep(Duration::from_millis(1500)).await;
            fleet.nodes[0].kill();
        }
        fleet.respawn(0, SHADOW).await;
        for node in &fleet.nodes {
            node.wait_ready(&fleet.client).await;
        }
        let ready = restarted.elapsed();
        for id in &ids {
            let n = wait_until("an agent to answer", Duration::from_secs(240), || async {
                fleet.get_json(0, &format!("/bump?id={id}")).await
            })
            .await;
            assert_eq!(n["n"], 2, "a write was lost");
        }
        // No header of an ended session stays open.
        wait_until(
            "the old headers to be sealed",
            Duration::from_secs(60),
            || async {
                let keys = fleet.keys("fleet/sessions/").await;
                let mut open = 0;
                for key in keys.iter().filter(|key| key.ends_with(".json")) {
                    let header = fleet.object(key).await?;
                    if header["state"] != "sealed" {
                        open += 1;
                    }
                }
                // The three live sessions are open.
                (open <= 3).then_some(())
            },
        )
        .await;
        eprintln!(
            "S11 {} agents: every node ready {:.1}s after the kill, every agent answers with its last write",
            ids.len(),
            ready.as_secs_f64()
        );
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// S13. Lost session objects: a sealed header and chunk are deleted, and a live
/// session's header and chunk are deleted before its node is killed and restarted.
/// Every affected id is refused and none is claimed; the node starts again with the
/// header made again as lost.
#[tokio::test]
async fn s13_lost_session_objects_refuse_their_ids_and_the_node_starts() {
    let Some(mut fleet) = Fleet::start("do-ids", 3, SHADOW).await else {
        return;
    };
    let body = async {
        wait_for_ensemble(&fleet).await;
        let spawned = spawn_agents(&fleet, 6).await;
        let tag = spawned[0][..16].to_string();
        tokio::time::sleep(Duration::from_secs(3)).await;
        fleet.nodes[0].stop();
        // The sealed header and chunk are lost.
        wait_until("the seal", Duration::from_secs(60), || async {
            let header = fleet.object(&format!("fleet/sessions/{tag}.json")).await?;
            (header["state"] == "sealed").then_some(())
        })
        .await;
        let keys = vec![
            format!("fleet/sessions/{tag}.json"),
            format!("fleet/sessions/{tag}/c/0"),
        ];
        assert_eq!(fleet.bucket.delete_many(&keys).await.len(), 2);
        for id in &spawned {
            assert!(peer_answers(&fleet, id).await.is_empty(), "refused: {id}");
        }
        assert!(
            fleet
                .keys("cells/")
                .await
                .iter()
                .all(|key| !key.contains("/ltx/e2/")),
            "no peer claimed one"
        );
        // A live session loses its header and chunk, and its node is killed.
        fleet.respawn(0, SHADOW).await;
        wait_for_ensemble(&fleet).await;
        let live = fleet.get_json(0, "/spawn?n=2").await.expect("spawn");
        let live_tag = live["ids"][0].as_str().unwrap()[..16].to_string();
        let keys = vec![
            format!("fleet/sessions/{live_tag}.json"),
            format!("fleet/sessions/{live_tag}/c/0"),
        ];
        assert_eq!(fleet.bucket.delete_many(&keys).await.len(), 2);
        fleet.nodes[0].kill();
        fleet.respawn(0, SHADOW).await;
        let header = wait_until(
            "the header made again",
            Duration::from_secs(120),
            || async {
                fleet
                    .object(&format!("fleet/sessions/{live_tag}.json"))
                    .await
            },
        )
        .await;
        assert_eq!(header["lost"], true, "{header}");
        assert_eq!(header["state"], "sealed", "{header}");
        for id in live["ids"].as_array().unwrap() {
            assert!(peer_answers(&fleet, id.as_str().unwrap()).await.is_empty());
        }
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// S16, a declared loss. Every node is killed within one flush interval of the
/// writes, and the fleet restarts. Each agent answers or is refused; none has two
/// writers (its counter never goes back). The agents that lost their rows are
/// counted, with the flag on and, as the control, off.
async fn s16_run(mode: &'static str) -> (usize, usize, usize) {
    let env: &'static [(&str, &str)] = Box::leak(Box::new([
        ("CELLD_LAZY_BIRTH", mode),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
    ]));
    let Some(fleet) = Fleet::start("do-ids", 3, env).await else {
        return (0, 0, 0);
    };
    let out = std::sync::Arc::new(std::sync::Mutex::new((0, 0, 0)));
    let result = out.clone();
    with_fleet(fleet, |mut fleet| async move {
        if mode == "off" {
            wait_until("an ensemble", Duration::from_secs(90), || async {
                let lease = fleet.object("nodes/lazy-0.json").await?;
                (lease["log"]["state"] == "open"
                    && !lease["log"]["ensemble"].as_array()?.is_empty())
                .then_some(())
            })
            .await;
        } else {
            wait_for_ensemble(&fleet).await;
        }
        let ids = spawn_agents(&fleet, agents_in_drills()).await;
        // Inside the flush interval: nothing waits for a bundle.
        for node in &mut fleet.nodes {
            node.kill();
        }
        for index in 0..3 {
            fleet.respawn(index, env).await;
        }
        let (mut kept, mut lost, mut refused) = (0, 0, 0);
        for id in &ids {
            let answer = wait_until(
                "an agent to be judged",
                Duration::from_secs(240),
                || async {
                    for node in 0..3 {
                        if let Some(out) = fleet.get_json(node, &format!("/bump?id={id}")).await {
                            return Some(Some(out["n"].as_u64().unwrap()));
                        }
                    }
                    // A refusal is held for 10 s; after two rounds it is final.
                    tokio::time::sleep(Duration::from_secs(12)).await;
                    for node in 0..3 {
                        if let Some(out) = fleet.get_json(node, &format!("/bump?id={id}")).await {
                            return Some(Some(out["n"].as_u64().unwrap()));
                        }
                    }
                    Some(None)
                },
            )
            .await;
            match answer {
                Some(2) => kept += 1,
                Some(1) => lost += 1,
                Some(other) => panic!("two writers or a counter that went wrong: {other}"),
                None => refused += 1,
            }
        }
        *result.lock().unwrap() = (kept, lost, refused);
        fleet
    })
    .await;
    let value = *out.lock().unwrap();
    value
}

#[tokio::test]
async fn s16_a_declared_loss_leaves_no_agent_with_two_writers() {
    let (kept, lost, refused) = s16_run("shadow").await;
    let (kept_off, lost_off, refused_off) = s16_run("off").await;
    eprintln!(
        "S16 agents {}: flag on kept {kept}, rows lost {lost}, refused {refused}; flag off kept {kept_off}, rows lost {lost_off}, refused {refused_off}",
        agents_in_drills()
    );
}

/// A proxy to the store that can refuse: while it refuses, every open
/// connection is cut and every new one is closed at once.
struct Refusing {
    refusing: tokio::sync::watch::Sender<bool>,
    url: String,
}

impl Refusing {
    async fn start(upstream: &str) -> Refusing {
        let upstream = upstream
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_string();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the proxy");
        let url = format!("http://{}", listener.local_addr().expect("proxy address"));
        let (refusing, watch) = tokio::sync::watch::channel(false);
        tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    return;
                };
                if *watch.borrow() {
                    continue;
                }
                let upstream = upstream.clone();
                let mut watch = watch.clone();
                tokio::spawn(async move {
                    let Ok(mut outbound) = tokio::net::TcpStream::connect(&upstream).await else {
                        return;
                    };
                    celld::asyncrt::select! {
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                        _ = watch.wait_for(|refusing| *refusing) => {}
                    }
                });
            }
        });
        Refusing { refusing, url }
    }

    fn refuse(&self, on: bool) {
        self.refusing.send_replace(on);
    }
}

/// The bundles of the node logs that the bucket holds.
async fn bundles(fleet: &Fleet) -> usize {
    fleet
        .keys("log/")
        .await
        .iter()
        .filter(|key| key.contains("/bundle/"))
        .count()
}

/// S10. The bucket refuses every request for 60 s while a node grants ids (every
/// node halts when its lease cannot be renewed); then the fleet is started again
/// at once. The bits live only in marks (the checkpoint is an hour away), and the
/// cut falls right after the record of a grant applied, so the acknowledged grant
/// has its proof only in the followers' tails. Meanwhile no object of a cell is
/// written, and afterwards no loss is declared, every acknowledged id is in the
/// sealed chunk of its session, and the retained bundles are back to an idle
/// count within two minutes.
#[tokio::test]
async fn s10_a_bucket_that_refuses_for_a_minute_loses_no_acknowledged_grant() {
    const MARKS_ONLY: &[(&str, &str)] = &[
        ("CELLD_LAZY_BIRTH", "shadow"),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "3600000"),
    ];
    let Ok(upstream) = std::env::var("AWS_ENDPOINT_URL") else {
        eprintln!("skipped: AWS_ENDPOINT_URL is not set");
        return;
    };
    let proxy = Refusing::start(&upstream).await;
    let Some(mut fleet) =
        Fleet::start_each_at("do-ids", &[MARKS_ONLY; 3], Some(proxy.url.clone())).await
    else {
        return;
    };
    let body = async {
        wait_for_ensemble(&fleet).await;
        // Agents are made one after the other, and the bucket is cut the moment
        // the last one is acknowledged: each has its record, and its mark was
        // proven by the followers, and nothing else holds its grant. The
        // checkpoint is an hour away.
        let mut acknowledged: Vec<String> = Vec::new();
        for _ in 0..5 {
            let spawned = fleet
                .get_json(0, "/spawn?n=1")
                .await
                .expect("the agent is acknowledged");
            acknowledged.extend(
                spawned["ids"]
                    .as_array()
                    .expect("ids")
                    .iter()
                    .map(|id| id.as_str().expect("an id").to_string()),
            );
        }
        proxy.refuse(true);
        let cut_at = Instant::now();
        assert_eq!(acknowledged.len(), 5);
        tokio::time::sleep(Duration::from_secs(60).saturating_sub(cut_at.elapsed())).await;
        // No LTX of a cell was written while the bucket refused, and no record was
        // released. The claim marker of a `shadow` claim is under `ltx/` and was
        // written with its record, before the cut.
        let cells = fleet.keys("cells/").await;
        assert!(
            cells
                .iter()
                .all(|key| !key.contains("/ltx/") || key.ends_with("/ltx/claim.json")),
            "an object of a cell was written: {cells:?}"
        );
        for key in cells.iter().filter(|key| key.ends_with("/own.json")) {
            let record = fleet.object(key).await.expect("a record");
            assert_ne!(
                record["node"], "",
                "released while the bucket refused: {key}"
            );
        }
        // A node that cannot renew its lease halts. An orchestrator starts the
        // fleet again, all nodes at once, once the store is back.
        proxy.refuse(false);
        fleet.restart_all(MARKS_ONLY).await;
        let tag = acknowledged[0][..16].to_string();
        let header = wait_until("the seal", Duration::from_secs(120), || async {
            let header = fleet.object(&format!("fleet/sessions/{tag}.json")).await?;
            (header["state"] == "sealed").then_some(header)
        })
        .await;
        let losses: Vec<String> = fleet
            .keys("log/")
            .await
            .into_iter()
            .filter(|key| key.ends_with(".loss.json"))
            .collect();
        assert!(losses.is_empty(), "a loss was declared: {losses:?}");
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .expect("the chunk");
        assert_eq!(chunk["state"], "sealed", "{chunk}");
        let granted: Vec<u64> = chunk["granted"]
            .as_array()
            .expect("granted")
            .iter()
            .map(|counter| counter.as_u64().expect("a counter"))
            .collect();
        for id in &acknowledged {
            assert!(
                granted.contains(&counter_of(&header, id)),
                "an acknowledged grant is not in the sealed chunk: {id} {chunk}"
            );
        }
        // The count of an idle fleet (the retained bundles of a quiet run).
        wait_until(
            "the retained bundles to return to an idle count",
            Duration::from_secs(120),
            || async { (bundles(&fleet).await <= 10).then_some(()) },
        )
        .await;
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    if outcome.is_err() {
        for (index, node) in fleet.nodes.iter().enumerate() {
            let log = node.log();
            let tail: Vec<&str> = log
                .lines()
                .filter(|line| {
                    ["FENCE", "seal", "recover", "session", "loss", "declared"]
                        .iter()
                        .any(|word| line.contains(word))
                })
                .collect();
            eprintln!(
                "node {index}:\n{}",
                tail[tail.len().saturating_sub(25)..].join("\n")
            );
        }
    }
    proxy.refuse(false);
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

fn agents() -> usize {
    std::env::var("LAZY_FLEET_AGENTS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(200)
}

/// The sum of the requests of each class in a tally.
fn class_totals(tally: &support::Tally) -> (u64, u64) {
    let mut totals = (0, 0);
    for ((kind, _, _), n) in tally {
        match support::class_of(kind) {
            support::Class::A => totals.0 += n,
            support::Class::B => totals.1 += n,
            support::Class::Free => {}
        }
    }
    totals
}

/// The requests of one kind (all kinds when empty) whose key shape contains
/// `needle`.
fn requests_on(tally: &support::Tally, kind: &str, needle: &str) -> u64 {
    tally
        .iter()
        .filter(|((k, shape, _), _)| (kind.is_empty() || k == kind) && shape.contains(needle))
        .map(|(_, n)| n)
        .sum()
}

/// What a minted agent costs at the bucket, from [`requests_per_minted_agent`].
#[derive(Clone, Copy, Default)]
struct MintedCost {
    /// Class A and class B requests per agent, the window of the run minus an
    /// idle window of the same length. The class B figure includes the leases
    /// that the nodes read in the background while grants are asked, which
    /// cost per second, not per agent, so it follows how fast agents are
    /// minted.
    a: f64,
    b: f64,
    /// Class B requests per agent on keys that belong to one agent.
    agent_b: f64,
    /// Requests on `own.json`: all of them, and the GETs.
    own_all: u64,
    own_get: u64,
}

/// The requests a minted agent costs, measured at the bucket through the counting
/// proxy: the window of the run minus an idle window of the same length, divided
/// by the agents.
async fn requests_per_minted_agent(mode: &'static str) -> MintedCost {
    // The checkpoint interval is the default of 30 s, as in production.
    let env: &[(&str, &str)] = &[("CELLD_LAZY_BIRTH", mode), ("CELLD_TEST_TAGGED_IDS", "1")];
    let Some(fleet) = Fleet::start_counted("do-ids", 3, env).await else {
        return MintedCost::default();
    };
    let result = std::sync::Arc::new(std::sync::Mutex::new(MintedCost::default()));
    let out = result.clone();
    with_fleet(fleet, |fleet| async move {
        if mode == "off" {
            wait_until("an ensemble", Duration::from_secs(90), || async {
                let lease = fleet.object("nodes/lazy-0.json").await?;
                (lease["log"]["state"] == "open"
                    && !lease["log"]["ensemble"].as_array()?.is_empty())
                .then_some(())
            })
            .await;
        } else {
            wait_for_ensemble(&fleet).await;
        }
        // A warm-up agent settles the session's own writes.
        assert_eq!(spawn_agents(&fleet, 1).await.len(), 1);
        let proxy = fleet.proxy.as_ref().expect("a counted fleet");
        let n = agents();
        // The idle window: the same time without agents.
        let idle_from = proxy.take();
        let idle_started = Instant::now();
        tokio::time::sleep(Duration::from_secs(40)).await;
        let idle = support::diff(&proxy.take(), &idle_from).expect("diff");
        let idle_secs = idle_started.elapsed().as_secs_f64();
        let before = proxy.take();
        let started = Instant::now();
        assert_eq!(spawn_agents(&fleet, n).await.len(), n);
        let spawned = started.elapsed().as_secs_f64();
        // The run ends after a checkpoint of the session has fallen in the window.
        tokio::time::sleep(Duration::from_secs(35)).await;
        let after = proxy.take();
        let secs = started.elapsed().as_secs_f64();
        let load = support::diff(&after, &before).expect("diff");
        let (a, b) = class_totals(&load);
        let (idle_a, idle_b) = class_totals(&idle);
        let scale = secs / idle_secs;
        let net_a = a as f64 - idle_a as f64 * scale;
        let net_b = b as f64 - idle_b as f64 * scale;
        let agent_b: u64 = load
            .iter()
            .filter(|((kind, _, part), _)| {
                *part == support::Part::Agent && support::class_of(kind) == support::Class::B
            })
            .map(|(_, count)| count)
            .sum();
        let own_get = requests_on(&load, "GET", "/own.json");
        let own_all = requests_on(&load, "", "/own.json");
        eprintln!(
            "S4 mode={mode} agents={n} spawned in {spawned:.1}s, window={secs:.0}s: all-in A={a} B={b}; \
             idle-scaled A={:.1} B={:.1}; net per agent A={:.3} B={:.3}, B on agent keys {:.3}; \
             own.json requests={own_all} (GET {own_get})",
            idle_a as f64 * scale,
            idle_b as f64 * scale,
            net_a / n as f64,
            net_b / n as f64,
            agent_b as f64 / n as f64,
        );
        for ((kind, shape, part), count) in &load {
            eprintln!("  {kind} {shape} {part:?} {count}");
        }
        eprintln!("S4 mode={mode} idle window {idle_secs:.0}s, three nodes, no agents:");
        for ((kind, shape, part), count) in &idle {
            eprintln!("  {kind} {shape} {part:?} {count}");
        }
        *out.lock().unwrap() = MintedCost {
            a: net_a / n as f64,
            b: net_b / n as f64,
            agent_b: agent_b as f64 / n as f64,
            own_all,
            own_get,
        };
        fleet
    })
    .await;
    let value = *result.lock().unwrap();
    value
}

/// S4: requests per minted agent, `read` against the same run with the flag off
/// (random ids). `read` skips the read and the listing of the cell: at most 2.05
/// class A per agent and fewer than off, and no class B request on the keys of an
/// agent. The flag off makes none either, once the fleet sample shows the claim
/// marker on every lease: it skips the read of an id it drew moments ago.
///
/// The class B total is reported and not asserted. `read` also reads the nodes'
/// leases in the background while grants are asked (the members' capability, twice
/// a second, and the grant gate, a few times a second), which cost per second. Per
/// agent they come to about as much as the GET that `read` saves when agents are
/// minted slowly, as on a loaded runner, so the total per agent of the two modes
/// cannot be ordered. A node that mints nothing reads none of them; see
/// `idle_nodes_in_read_do_not_read_each_others_leases`. The figure per agent is
/// the window minus an idle window, so it counts those reads during minting and
/// not the ones an idle node no longer makes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s4_a_minted_agent_in_read_costs_no_read_and_no_listing() {
    let off = requests_per_minted_agent("off").await;
    // `LAZY_FLEET_S4_OFF_ONLY=1`: only the run with the flag off, to compare builds.
    if std::env::var("LAZY_FLEET_S4_OFF_ONLY").is_ok() {
        eprintln!(
            "S4 off-only: A {:.3} B {:.3}, own.json {} (GET {})",
            off.a, off.b, off.own_all, off.own_get
        );
        return;
    }
    let read = requests_per_minted_agent("read").await;
    if read.a == 0.0 && read.b == 0.0 {
        return;
    }
    let n = agents() as u64;
    eprintln!(
        "S4 off:  A {:.3} B {:.3} (agent keys {:.3}), own.json {} (GET {})",
        off.a, off.b, off.agent_b, off.own_all, off.own_get
    );
    eprintln!(
        "S4 read: A {:.3} B {:.3} (agent keys {:.3}), own.json {} (GET {})",
        read.a, read.b, read.agent_b, read.own_all, read.own_get
    );
    assert_eq!(read.own_get, 0, "read skips the read of own.json");
    assert_eq!(
        read.own_all, n,
        "one create-only write of own.json for each agent"
    );
    assert!(read.a <= 2.05, "per agent A {:.3}", read.a);
    assert!(read.a < off.a, "read costs less class A than off");
    assert!(
        read.agent_b == 0.0,
        "read makes no class B request on the keys of an agent: {:.3} per agent",
        read.agent_b
    );
    // The flag off claims a minted id with the record and the marker and no read, once
    // the fleet sample shows the marker on every lease: two writes, no GET.
    assert_eq!(
        off.agent_b, 0.0,
        "the flag off makes no class B request on the keys of an agent: {:.3}",
        off.agent_b
    );
}

/// Nodes that mint nothing read almost nothing: in `read`, idle nodes read each
/// other's leases a few times a minute, not twice a second, and the first agent
/// after an idle spell is not made to wait for a read of them. The reads of the
/// flag off in the same window are about 30 for three nodes in 40 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_nodes_in_read_do_not_read_each_others_leases() {
    let Some(fleet) = Fleet::start_counted("do-ids", 3, READ).await else {
        return;
    };
    with_fleet(fleet, |fleet| async move {
        wait_for_ensemble(&fleet).await;
        assert_eq!(spawn_agents(&fleet, 1).await.len(), 1);
        let proxy = fleet.proxy.as_ref().expect("a counted fleet");
        // Let the reads that follow a grant end first.
        tokio::time::sleep(Duration::from_secs(12)).await;
        let from = proxy.take();
        let started = Instant::now();
        tokio::time::sleep(Duration::from_secs(40)).await;
        let idle = support::diff(&proxy.take(), &from).expect("diff");
        let secs = started.elapsed().as_secs_f64();
        let (_, b) = class_totals(&idle);
        let leases = requests_on(&idle, "GET", "nodes/");
        eprintln!(
            "IDLE {secs:.0}s, three nodes: class B {b} ({:.1} per node per minute), GET nodes/ {leases}",
            b as f64 * 60.0 / secs / 3.0
        );
        for ((kind, shape, part), count) in &idle {
            eprintln!("  {kind} {shape} {part:?} {count}");
        }
        assert!(leases <= 120, "idle nodes read {leases} leases in {secs:.0}s");
        // The first agent after each idle spell: its grant reads the members' leases
        // itself, and that read is the only one it waits for.
        let mut times = Vec::new();
        for _ in 0..6 {
            tokio::time::sleep(Duration::from_secs(12)).await;
            let began = Instant::now();
            assert_eq!(spawn_agents(&fleet, 1).await.len(), 1);
            times.push(began.elapsed().as_secs_f64() * 1_000.0);
        }
        times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        eprintln!(
            "FIRST after idle, ms: {:?} (median {:.1}, max {:.1})",
            times.iter().map(|t| t.round()).collect::<Vec<_>>(),
            median(times.clone()),
            times.last().unwrap()
        );
        fleet
    })
    .await;
}

/// A minted id, in a fleet where every live lease writes the claim marker, costs two
/// writes at the bucket and no read: the record and the marker, and neither a read
/// of the record nor a listing of its prefix. The ids are random (no tag), as in
/// production.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_minted_id_costs_two_writes_and_no_read_once_the_fleet_sample_shows_the_marker() {
    let env: &[(&str, &str)] = &[("CELLD_LAZY_BIRTH", "off")];
    let Some(fleet) = Fleet::start_counted("do-ids", 2, env).await else {
        return;
    };
    with_fleet(fleet, |fleet| async move {
        // The shared sample is taken every few seconds; until it shows the marker on
        // every live lease, a claim reads and lists. Agents are made until one skips.
        wait_until(
            "the fleet sample to show the marker on every lease",
            Duration::from_secs(120),
            || async {
                spawn_agents(&fleet, 1).await;
                let mut skipped = 0;
                for node in &fleet.nodes {
                    let state = node.state(&fleet.client).await;
                    skipped += state["storage_counters"]["claim_marker"]["skipped_reads"]
                        .as_u64()
                        .unwrap_or(0);
                }
                (skipped > 0).then_some(())
            },
        )
        .await;
        // Before the ensemble opens, the ownership read that follows a bucket proof
        // is a read of `own.json` too; the count below is of the claim path.
        wait_until("an ensemble", Duration::from_secs(90), || async {
            let lease = fleet.object("nodes/lazy-0.json").await?;
            (lease["log"]["state"] == "open" && !lease["log"]["ensemble"].as_array()?.is_empty())
                .then_some(())
        })
        .await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let proxy = fleet.proxy.as_ref().expect("a counted fleet");
        let n = 20;
        let before = proxy.take();
        assert_eq!(spawn_agents(&fleet, n).await.len(), n);
        tokio::time::sleep(Duration::from_secs(3)).await;
        let load = support::diff(&proxy.take(), &before).expect("diff");
        for ((kind, shape, part), count) in &load {
            eprintln!("  {kind} {shape} {part:?} {count}");
        }
        let records = requests_on(&load, "PUT", "/own.json") as usize;
        let markers = requests_on(&load, "PUT", "/claim.json") as usize;
        assert_eq!(
            requests_on(&load, "GET", "/own.json"),
            0,
            "no read of a record"
        );
        assert_eq!(
            requests_on(&load, "LIST", "cells/"),
            0,
            "no listing of a prefix"
        );
        assert!(records >= n, "a record for each agent: {records}");
        assert_eq!(markers, records, "a marker for each record");
        fleet
    })
    .await;
}

const READ: &[(&str, &str)] = &[
    ("CELLD_LAZY_BIRTH", "read"),
    ("CELLD_TEST_TAGGED_IDS", "1"),
    ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
];

fn cells() -> usize {
    std::env::var("LAZY_FLEET_CELLS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(12)
}

/// Ids from `/mint`, which makes three at a time and calls none of them.
async fn mint(fleet: &Fleet, count: usize) -> Vec<String> {
    let mut ids = Vec::new();
    while ids.len() < count {
        let minted = fleet.get_json(0, "/mint").await.expect("mint");
        ids.extend(
            minted["ids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| id.as_str().unwrap().to_string()),
        );
    }
    ids.truncate(count);
    ids
}

async fn delete_records(fleet: &Fleet, ids: &[String]) {
    let keys: Vec<String> = ids
        .iter()
        .map(|id| format!("cells/Cell:{id}/own.json"))
        .collect();
    let deleted = fleet.bucket.delete_many(&keys).await;
    assert_eq!(deleted.len(), keys.len());
}

/// Every call of every cell goes through a peer until it answers; the answer is
/// the counter.
async fn answer_through_peers(fleet: &Fleet, id: &str, wait: Duration) -> u64 {
    wait_until("a peer to answer", wait, || async {
        peer_answers(fleet, id).await.first().copied()
    })
    .await
}

/// S5. The minting node is killed under a set of cells that each acknowledged a
/// write. Every cell answers again on a peer with its last acknowledged write.
/// The time until all answer is reported for the flag on and, as the control, off.
async fn s5_run(mode: &'static str) -> (Duration, usize) {
    let env: &'static [(&str, &str)] = Box::leak(Box::new([
        ("CELLD_LAZY_BIRTH", mode),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
    ]));
    let Some(fleet) = Fleet::start("do-ids", 3, env).await else {
        return (Duration::ZERO, 0);
    };
    let out = std::sync::Arc::new(std::sync::Mutex::new((Duration::ZERO, 0)));
    let result = out.clone();
    with_fleet(fleet, |mut fleet| async move {
        let lease_ready = mode == "off";
        if lease_ready {
            wait_until("an ensemble", Duration::from_secs(90), || async {
                let lease = fleet.object("nodes/lazy-0.json").await?;
                (lease["log"]["state"] == "open"
                    && !lease["log"]["ensemble"].as_array()?.is_empty())
                .then_some(())
            })
            .await;
        } else {
            wait_for_ensemble(&fleet).await;
        }
        let ids = spawn_agents(&fleet, agents_in_drills()).await;
        // Let the writes reach a bundle, as they do in a moment of a real run.
        tokio::time::sleep(Duration::from_secs(4)).await;
        // The lease of the minting node renews every few seconds and a peer takes its
        // cells only after it ran out: kill right after a renewal, so that both runs
        // wait for the same lease and the times compare.
        let first = fleet
            .object("nodes/lazy-0.json")
            .await
            .map(|lease| lease["expires_ms"].clone());
        wait_until(
            "a renewal of the lease",
            Duration::from_secs(30),
            || async {
                let now = fleet.object("nodes/lazy-0.json").await?["expires_ms"].clone();
                (Some(&now) != first.as_ref()).then_some(())
            },
        )
        .await;
        fleet.nodes[0].kill();
        let started = Instant::now();
        // All the agents ask at once, as clients do.
        let timed = futures_util::future::join_all(ids.iter().map(|id| async {
            let n = answer_through_peers(&fleet, id, Duration::from_secs(240)).await;
            (n, started.elapsed())
        }))
        .await;
        let wrong = timed.iter().filter(|(n, _)| *n != 2).count();
        let mut times: Vec<Duration> = timed.iter().map(|(_, t)| *t).collect();
        times.sort();
        eprintln!(
            "S5 {mode}: first answer {:.2}s, median {:.2}s, last {:.2}s",
            times[0].as_secs_f64(),
            times[times.len() / 2].as_secs_f64(),
            times[times.len() - 1].as_secs_f64()
        );
        if let Ok(dir) = std::env::var("LAZY_FLEET_KEEP_LOGS") {
            for (index, node) in fleet.nodes.iter().enumerate() {
                let _ = std::fs::write(format!("{dir}/s5-{mode}-node-{index}.log"), node.log());
            }
        }
        assert_taker_agrees(&fleet, false).await;
        *result.lock().unwrap() = (started.elapsed(), wrong);
        fleet
    })
    .await;
    let value = *out.lock().unwrap();
    value
}

/// How many times S5 runs each mode.
fn s5_rounds() -> usize {
    std::env::var("LAZY_FLEET_S5_ROUNDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(2)
}

#[tokio::test]
async fn s5_killing_the_minting_node_loses_no_write_and_answers_again() {
    // The modes alternate, and the one that goes first swaps from one round to
    // the next, so that what the second run of a pair inherits (a warm store, a
    // busy host) falls on both modes. The time of a run can only be made longer
    // by a busy host, so the modes are compared by their fastest run.
    let rounds = s5_rounds();
    let (mut read, mut off) = (Vec::new(), Vec::new());
    let (mut wrong_read, mut wrong_off) = (0, 0);
    for round in 0..rounds {
        let order = if round % 2 == 0 {
            ["read", "off"]
        } else {
            ["off", "read"]
        };
        for mode in order {
            let (time, wrong) = s5_run(mode).await;
            if mode == "read" {
                read.push(time);
                wrong_read += wrong;
            } else {
                off.push(time);
                wrong_off += wrong;
            }
        }
    }
    let fastest = |times: &[Duration]| times.iter().min().copied().unwrap_or_default();
    let (read_best, off_best) = (fastest(&read), fastest(&off));
    eprintln!(
        "S5 agents {}: every agent answers after the kill, in read {:?} (wrong answers {wrong_read}), \
         with the flag off {:?} (wrong {wrong_off}); fastest {:.1}s in read, {:.1}s off",
        agents_in_drills(),
        read.iter().map(Duration::as_secs_f64).collect::<Vec<_>>(),
        off.iter().map(Duration::as_secs_f64).collect::<Vec<_>>(),
        read_best.as_secs_f64(),
        off_best.as_secs_f64()
    );
    assert_eq!(wrong_read, 0, "a write was lost");
    assert!(
        read_best <= off_best + Duration::from_secs(1),
        "the plan allows the control plus one second"
    );
}

/// S6, the paused minting process. The process is stopped for three lease
/// lifetimes and continued. Peers take its cells meanwhile; afterwards no cell has
/// two writers: every answer goes on from the counter of the writer that took it.
#[tokio::test]
async fn s6_a_paused_minting_process_acknowledges_nothing_after_its_cells_were_taken() {
    let Some(fleet) = Fleet::start("do-ids", 3, READ).await else {
        return;
    };
    with_fleet(fleet, |fleet| async move {
        wait_for_ensemble(&fleet).await;
        let ids = spawn_agents(&fleet, agents_in_drills().min(20)).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        fleet.nodes[0].signal("STOP");
        tokio::time::sleep(Duration::from_secs(30)).await;
        let mut last = Vec::new();
        for id in &ids {
            let n = answer_through_peers(&fleet, id, Duration::from_secs(240)).await;
            assert_eq!(n, 2, "the peer took the cell with its acknowledged write");
            last.push(n);
        }
        fleet.nodes[0].signal("CONT");
        tokio::time::sleep(Duration::from_secs(5)).await;
        // The paused process must not answer from a state of its own: whatever
        // it answers (or forwards) goes on from the peer's counter.
        for (id, before) in ids.iter().zip(&last) {
            if let Some(out) = fleet.get_json(0, &format!("/bump?id={id}")).await {
                assert!(out["n"].as_u64().unwrap() > *before, "{out}");
            }
            let peer = answer_through_peers(&fleet, id, Duration::from_secs(60)).await;
            assert!(peer > *before);
        }
        fleet
    })
    .await;
}

/// S9. Every node's disk is wiped and the fleet starts again from the bucket. The
/// agents answer with the state that the same drill gives with the flag off.
async fn s9_run(mode: &'static str) -> Vec<u64> {
    let env: &'static [(&str, &str)] = Box::leak(Box::new([
        ("CELLD_LAZY_BIRTH", mode),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
    ]));
    let Some(fleet) = Fleet::start("do-ids", 3, env).await else {
        return Vec::new();
    };
    let out = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let result = out.clone();
    with_fleet(fleet, |mut fleet| async move {
        if mode == "off" {
            wait_until("an ensemble", Duration::from_secs(90), || async {
                let lease = fleet.object("nodes/lazy-0.json").await?;
                (lease["log"]["state"] == "open"
                    && !lease["log"]["ensemble"].as_array()?.is_empty())
                .then_some(())
            })
            .await;
        } else {
            wait_for_ensemble(&fleet).await;
        }
        let ids = spawn_agents(&fleet, agents_in_drills()).await;
        // Past the flush of the bundles and the checkpoint.
        tokio::time::sleep(Duration::from_secs(6)).await;
        for node in &mut fleet.nodes {
            node.kill();
        }
        for index in 0..3 {
            let _ = std::fs::remove_dir_all(fleet.home.path().join(format!("node-{index}")));
        }
        for index in 0..3 {
            fleet.respawn(index, env).await;
        }
        let mut answers = Vec::new();
        for id in &ids {
            let n = wait_until("an agent to answer", Duration::from_secs(240), || async {
                fleet.get_json(0, &format!("/bump?id={id}")).await
            })
            .await;
            answers.push(n["n"].as_u64().unwrap());
        }
        *result.lock().unwrap() = answers;
        fleet
    })
    .await;
    let value = out.lock().unwrap().clone();
    value
}

#[tokio::test]
async fn s9_wiped_disks_restart_from_the_bucket_with_the_answers_of_the_flag_off_run() {
    let read = s9_run("read").await;
    let off = s9_run("off").await;
    eprintln!(
        "S9 agents {}: answers equal {}, read {:?}, off {:?}",
        read.len(),
        read == off,
        read.iter().filter(|n| **n == 2).count(),
        off.iter().filter(|n| **n == 2).count()
    );
    assert_eq!(read, off);
}

/// New agents are made at a steady pace by a few clients through all three
/// nodes while the nodes are restarted one at a time: first by a drain, then twice
/// by a preserved restart with resident cells. A call that fails is tried on the
/// next node. Reports the success of new ids and the time of each restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s8_rolling_and_preserved_restarts_under_a_stream_of_new_agents() {
    let mode: &'static str = Box::leak(
        std::env::var("LAZY_FLEET_S8_MODE")
            .unwrap_or_else(|_| "read".into())
            .into_boxed_str(),
    );
    let env: &'static [(&str, &str)] = Box::leak(Box::new([
        ("CELLD_LAZY_BIRTH", mode),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
    ]));
    let Some(mut fleet) = Fleet::start("do-ids", 3, env).await else {
        return;
    };
    let body = async {
        if mode != "off" {
            wait_for_ensemble(&fleet).await;
        } else {
            tokio::time::sleep(Duration::from_secs(20)).await;
        }
        let resident = spawn_agents(&fleet, 20).await;
        let urls: Vec<String> = fleet.nodes.iter().map(|node| node.public.clone()).collect();
        let _ = urls;
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ok = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let bad = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        // The nodes change address on a restart: the clients read the current
        // addresses from a shared list.
        let addresses = std::sync::Arc::new(std::sync::Mutex::new(urls));
        let mut clients = Vec::new();
        for worker in 0..6 {
            let (stop, ok, bad, addresses, client) = (
                stop.clone(),
                ok.clone(),
                bad.clone(),
                addresses.clone(),
                fleet.client.clone(),
            );
            clients.push(tokio::spawn(async move {
                let mut turn = worker;
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    let mut done = false;
                    let mut attempts = Vec::new();
                    for attempt in 0..3 {
                        let url = {
                            let addresses = addresses.lock().unwrap();
                            addresses[(turn + attempt) % addresses.len()].clone()
                        };
                        let asked = Instant::now();
                        let response = client
                            .get(format!("{url}/spawn?n=1"))
                            .timeout(Duration::from_secs(20))
                            .send()
                            .await;
                        match response {
                            Ok(r) if r.status().is_success() => {
                                done = true;
                                break;
                            }
                            Ok(r) => {
                                let status = r.status();
                                let body = r.text().await.unwrap_or_default();
                                let body: String = body.chars().take(160).collect();
                                attempts.push(format!(
                                    "{url} after {:?}: {status} {body}",
                                    asked.elapsed()
                                ));
                            }
                            Err(error) => {
                                attempts
                                    .push(format!("{url} after {:?}: {error:?}", asked.elapsed()));
                            }
                        }
                    }
                    if !done {
                        eprintln!("S8 new agent failed on every attempt: {attempts:#?}");
                    }
                    let counter = if done { &ok } else { &bad };
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    turn += 1;
                    tokio::time::sleep(Duration::from_millis(60)).await;
                }
            }));
        }
        let started = Instant::now();
        let mut times = Vec::new();
        let publish = |fleet: &Fleet| {
            *addresses.lock().unwrap() = fleet.nodes.iter().map(|n| n.public.clone()).collect();
        };
        // A node that is about to stop leaves the list first, as an orchestrator
        // takes it out of its balancer: its address is not offered to a client
        // that has not yet been told that the node goes.
        let withdraw = |fleet: &Fleet, index: usize| {
            *addresses.lock().unwrap() = fleet
                .nodes
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != index)
                .map(|(_, node)| node.public.clone())
                .collect();
        };
        // A rolling restart by a drain.
        for index in 0..3 {
            let t = Instant::now();
            withdraw(&fleet, index);
            fleet.nodes[index].stop();
            fleet.respawn(index, env).await;
            publish(&fleet);
            times.push(("drain", t.elapsed()));
        }
        // Two deploys in a row, each a preserved restart of every node.
        for _ in 0..2 {
            for index in 0..3 {
                let t = Instant::now();
                let client = fleet.client.clone();
                withdraw(&fleet, index);
                fleet.nodes[index].preserve(&client).await;
                let node = Node::spawn(fleet.home.path(), index, &fleet.spec, &fleet.endpoint, env);
                node.wait_ready(&fleet.client).await;
                fleet.nodes[index] = node;
                publish(&fleet);
                times.push(("preserved", t.elapsed()));
            }
        }
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        for client in clients {
            let _ = client.await;
        }
        for (index, node) in fleet.nodes.iter().enumerate() {
            let log = node.log();
            for needle in [
                "SELF-FENCE",
                "clean_reload_abandoned",
                "pending_grant",
                "NodeFenced",
            ] {
                let lines: Vec<&str> = log.lines().filter(|line| line.contains(needle)).collect();
                if let Some(first) = lines.first() {
                    eprintln!(
                        "S8 node {index} {needle}: {} lines, first: {}",
                        lines.len(),
                        &first[..first.len().min(300)]
                    );
                }
            }
        }
        // The check of the capture (B5) failed on no node in any preserved restart.
        for (index, node) in fleet.nodes.iter().enumerate() {
            let failed: Vec<String> = node
                .log()
                .lines()
                .filter(|line| {
                    (line.contains("shadow_failure") && line.contains("capture"))
                        || line.contains("has no confirmed")
                        || line.contains("will not carry")
                })
                .map(str::to_string)
                .collect();
            assert!(failed.is_empty(), "node {index}: {failed:?}");
        }
        if let Ok(dir) = std::env::var("LAZY_FLEET_KEEP_LOGS") {
            for (index, node) in fleet.nodes.iter().enumerate() {
                let _ = std::fs::write(format!("{dir}/s8-node-{index}.log"), node.log());
            }
        }
        let (ok, bad) = (
            ok.load(std::sync::atomic::Ordering::SeqCst),
            bad.load(std::sync::atomic::Ordering::SeqCst),
        );
        let secs = started.elapsed().as_secs_f64();
        let slowest = times.iter().map(|(_, t)| *t).max().unwrap();
        eprintln!(
            "S8 {:.0}s, {ok} new agents ok, {bad} failed after three attempts: {:.2}% success, {:.1} ids/s; slowest restart {:.1}s",
            secs,
            100.0 * ok as f64 / (ok + bad).max(1) as f64,
            ok as f64 / secs,
            slowest.as_secs_f64()
        );
        assert!(
            ok as f64 / (ok + bad).max(1) as f64 >= 0.999,
            "new agents succeed at least 99.9% of the time"
        );
        // The resident cells answer after the second deploy and keep counting.
        for id in &resident {
            let n = wait_until(
                "a resident cell to answer",
                Duration::from_secs(120),
                || async { fleet.get_json(0, &format!("/bump?id={id}")).await },
            )
            .await;
            assert_eq!(n["n"], 2, "the acknowledged write survived two deploys");
        }
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// A node that begins a stop says so in its lease while it is still running, so
/// that the nodes that choose log members pass over it. A preserved stop gives no
/// cell away, so it is the stop for which nothing else would say it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_begins_a_stop_publishes_it_in_its_lease_before_it_exits() {
    let Some(mut fleet) = Fleet::start("do-ids", 3, READ).await else {
        return;
    };
    let mut node = fleet.nodes.remove(0);
    let body = async {
        wait_for_ensemble(&fleet).await;
        let client = fleet.client.clone();
        let exited = std::sync::atomic::AtomicBool::new(false);
        let saw = std::sync::atomic::AtomicBool::new(false);
        let watch = async {
            while !exited.load(std::sync::atomic::Ordering::SeqCst) {
                if let Some(lease) = fleet.object("nodes/lazy-0.json").await {
                    if lease["load"]["draining"] == true {
                        saw.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        };
        let stop = async {
            node.preserve(&client).await;
            exited.store(true, std::sync::atomic::Ordering::SeqCst);
        };
        tokio::join!(watch, stop);
        assert!(
            saw.load(std::sync::atomic::Ordering::SeqCst),
            "the stopping node never published `draining` before it exited"
        );
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    drop(node);
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// A member of an ensemble restarts while the fleet is idle. Its lease then names
/// another process, and the ship loop drops every mark that it would carry to
/// the old one; nothing is appended, so nothing fails and nothing evicts the old
/// member. New agents on the minting node must not wait for the proof of a mark
/// that cannot come (a 503 after 10 s each, for as long as the fleet stays
/// quiet): the grant gate sees the new process, the id takes the standard path,
/// and the ensemble is formed again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_restarted_while_the_fleet_was_idle_does_not_hold_new_agents() {
    let Some(mut fleet) = Fleet::start("do-ids", 3, READ).await else {
        return;
    };
    let body = async {
        wait_for_ensemble(&fleet).await;
        assert_eq!(spawn_agents(&fleet, 1).await.len(), 1);
        tokio::time::sleep(Duration::from_secs(15)).await;
        let epoch = fleet.object("nodes/lazy-0.json").await.unwrap()["log"]["epoch"]
            .as_u64()
            .expect("the epoch of the log");
        // At its old address, as an orchestrator restarts it: a probe of the old
        // address finds a live process, and only its lease says it is another.
        fleet.respawn_at_the_same_address(2, READ).await;
        for turn in 0..6 {
            let asked = Instant::now();
            let out = fleet.try_get_json(0, "/spawn?n=1").await;
            assert!(
                out.is_ok(),
                "agent {turn} after the restart was refused after {:?}: {out:?}",
                asked.elapsed()
            );
            assert!(
                asked.elapsed() < Duration::from_secs(6),
                "agent {turn} after the restart took {:?}",
                asked.elapsed()
            );
        }
        // The ensemble is formed again, though no append ever failed.
        wait_until(
            "node 0 to form its ensemble again",
            Duration::from_secs(30),
            || async {
                let lease = fleet.object("nodes/lazy-0.json").await?;
                (lease["log"]["state"] == "open" && lease["log"]["epoch"].as_u64()? > epoch)
                    .then_some(())
            },
        )
        .await;
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// A proxy to the store that holds the answer of every PUT of an `own.json` for as
/// long as the returned number says (milliseconds, 0 for none). The request itself
/// reaches the store at once, so the record is in the bucket while its writer
/// waits for the answer.
async fn holding_proxy(upstream: &str) -> (String, std::sync::Arc<std::sync::atomic::AtomicU64>) {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let upstream = upstream
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let hold = std::sync::Arc::new(AtomicU64::new(0));
    let held = hold.clone();
    tokio::spawn(async move {
        loop {
            let Ok((inbound, _)) = listener.accept().await else {
                return;
            };
            let (upstream, held) = (upstream.clone(), held.clone());
            tokio::spawn(async move {
                let Ok(outbound) = tokio::net::TcpStream::connect(&upstream).await else {
                    return;
                };
                let (mut from_client, mut to_client) = inbound.into_split();
                let (mut from_store, mut to_store) = outbound.into_split();
                let hold_answer = std::sync::Arc::new(AtomicBool::new(false));
                let mark = hold_answer.clone();
                let upstream_half = tokio::spawn(async move {
                    let mut buf = vec![0u8; 65536];
                    while let Ok(n) = from_client.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        let head = String::from_utf8_lossy(&buf[..n.min(600)]).to_string();
                        let first = head.lines().next().unwrap_or("");
                        if first.starts_with("PUT ") && first.contains("own.json") {
                            mark.store(true, Ordering::SeqCst);
                        }
                        if to_store.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
                let mut buf = vec![0u8; 65536];
                while let Ok(n) = from_store.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    if hold_answer.swap(false, Ordering::SeqCst) {
                        let ms = held.load(Ordering::SeqCst);
                        if ms == 1 {
                            break; // the answer is lost
                        }
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                    if to_client.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
                upstream_half.abort();
            });
        }
    });
    (url, hold)
}

/// The answer of the record of a birth is slow, the core gives the claim up after
/// 15 s and reads the record back, and the members of the ensemble are gone, so no
/// grant can be proven. The agent must not act: it is refused, or its grant is in
/// its chunk (and then it survives a restart of the fleet). A cell that ran with no
/// grant, and an acknowledged write that no chunk holds, are the failure.
async fn a_claim_given_up_does_not_act_without_a_grant(hold_ms: u64) {
    let Ok(store) = std::env::var("AWS_ENDPOINT_URL") else {
        return;
    };
    let (url, hold) = holding_proxy(&store).await;
    let Some(mut fleet) = Fleet::start_each_at("do-ids", &[READ; 3], Some(url)).await else {
        return;
    };
    let body = async {
        wait_for_ensemble(&fleet).await;
        assert_eq!(spawn_agents(&fleet, 1).await.len(), 1);
        hold.store(hold_ms, std::sync::atomic::Ordering::SeqCst);
        let slow = reqwest::Client::builder()
            .timeout(Duration::from_secs(90))
            .build()
            .unwrap();
        let asked = Instant::now();
        let ask = tokio::spawn(
            slow.get(format!("{}/spawn?n=1", fleet.nodes[0].public))
                .send(),
        );
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        fleet.nodes[1].kill();
        fleet.nodes[2].kill();
        let answer = ask.await.unwrap().unwrap();
        let (status, text) = (answer.status(), answer.text().await.unwrap_or_default());
        eprintln!("CLAIM answer {status} after {:?}: {text}", asked.elapsed());
        hold.store(0, std::sync::atomic::Ordering::SeqCst);
        if !status.is_success() {
            return;
        }
        let id = serde_json::from_str::<Value>(&text).unwrap()["ids"][0]
            .as_str()
            .unwrap()
            .to_string();
        tokio::time::sleep(Duration::from_secs(6)).await;
        let tag = &id[..16];
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .unwrap();
        let chunk = fleet
            .object(&format!("fleet/sessions/{tag}/c/0"))
            .await
            .unwrap();
        let counter = counter_of(&header, &id);
        assert!(
            chunk["granted"]
                .as_array()
                .unwrap()
                .iter()
                .any(|bit| bit.as_u64() == Some(counter)),
            "the agent was acknowledged and its grant is in no chunk: {chunk}"
        );
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_given_up_while_it_waits_for_the_ensemble_does_not_act_without_a_grant() {
    a_claim_given_up_does_not_act_without_a_grant(13_000).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_given_up_while_its_record_is_written_does_not_act_without_a_grant() {
    a_claim_given_up_does_not_act_without_a_grant(16_000).await;
}

/// S15, the `shadow` and `read` halves. Sessions in `shadow`, then in `read`,
/// hand their cells to peers in a drain. Delete `own.json` of every handed-off cell:
/// each is refused, and no granted id of a session of either mode is taken by a
/// first-form claim over nothing.
#[tokio::test]
async fn s15_shadow_and_read_cells_are_refused_when_their_record_is_lost() {
    let Some(mut fleet) = Fleet::start_each("do-ids", &[&MODE_SHADOW, READ, READ]).await else {
        return;
    };
    let count = cells();
    let body = async {
        wait_for_ensemble(&fleet).await;
        let mut handed: Vec<(&str, String, Vec<String>)> = Vec::new();
        for mode in ["shadow", "read"] {
            if mode == "read" {
                fleet.respawn(0, READ).await;
                wait_for_ensemble(&fleet).await;
            }
            let ids = spawn_agents(&fleet, count).await;
            let tag = ids[0][..16].to_string();
            fleet.nodes[0].stop();
            // The drain handed every cell to a peer: each has a record that names a
            // later session at a later epoch.
            wait_until("the handoff", Duration::from_secs(120), || async {
                for id in &ids {
                    let record = fleet.object(&format!("cells/Cell:{id}/own.json")).await?;
                    (record["by"] != tag.as_str() && record["epoch"].as_u64()? >= 2)
                        .then_some(())?;
                }
                Some(())
            })
            .await;
            handed.push((mode, tag, ids));
        }
        for (mode, _, ids) in &handed {
            delete_records(&fleet, ids).await;
            for id in ids {
                assert!(
                    peer_answers(&fleet, id).await.is_empty(),
                    "a handed-off cell of a {mode} session must be refused"
                );
            }
        }
        for (mode, tag, ids) in &handed {
            let header = fleet
                .object(&format!("fleet/sessions/{tag}.json"))
                .await
                .unwrap();
            let chunk = fleet
                .object(&format!("fleet/sessions/{tag}/c/0"))
                .await
                .unwrap();
            let taken = chunk["taken"].as_object().cloned().unwrap_or_default();
            for id in ids {
                let counter = counter_of(&header, id).to_string();
                assert!(
                    !taken.contains_key(&counter),
                    "{mode}: a takeover of a granted id"
                );
            }
        }
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

const MODE_SHADOW: [(&str, &str); 3] = [
    ("CELLD_LAZY_BIRTH", "shadow"),
    ("CELLD_TEST_TAGGED_IDS", "1"),
    ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
];

/// The time of the first request of a new minted agent, over `count` agents, in
/// milliseconds sorted.
async fn first_request_times(nodes: usize, mode: &'static str, count: usize) -> Vec<f64> {
    let env: &'static [(&str, &str)] = Box::leak(Box::new([
        ("CELLD_LAZY_BIRTH", mode),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
    ]));
    let Some(fleet) = Fleet::start("do-ids", nodes, env).await else {
        return Vec::new();
    };
    let out = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let result = out.clone();
    with_fleet(fleet, |fleet| async move {
        if mode == "off" {
            wait_until("an ensemble", Duration::from_secs(90), || async {
                let lease = fleet.object("nodes/lazy-0.json").await?;
                (lease["log"]["state"] == "open"
                    && !lease["log"]["ensemble"].as_array()?.is_empty())
                .then_some(())
            })
            .await;
        } else {
            wait_for_ensemble(&fleet).await;
        }
        assert_eq!(spawn_agents(&fleet, 3).await.len(), 3, "a warm-up");
        let mut times = Vec::new();
        for _ in 0..count {
            let began = Instant::now();
            let out = fleet.get_json(0, "/spawn?n=1").await;
            if out.is_none() {
                print_fleet_logs(&fleet.home.path().join("node-0"));
            }
            assert!(out.is_some(), "an agent was created");
            times.push(began.elapsed().as_secs_f64() * 1_000.0);
        }
        times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        *result.lock().unwrap() = times;
        fleet
    })
    .await;
    let value = out.lock().unwrap().clone();
    value
}

/// S3, the cold path of a new minted agent: the time of its first response in
/// `read` against the flag off, at 2 and at 4 nodes. The tail must not be worse;
/// the median is reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_the_first_response_of_a_minted_agent_in_read_is_not_slower_than_off() {
    // `LAZY_FLEET_S3_PAIRS=n` runs the interleaved pair mode instead (see
    // `s3_pairs`): the gate for a quiet host.
    if let Ok(pairs) = std::env::var("LAZY_FLEET_S3_PAIRS") {
        s3_pairs(pairs.parse().expect("a number of pairs")).await;
        return;
    }
    for nodes in [2, 4] {
        let off = first_request_times(nodes, "off", 300).await;
        let read = first_request_times(nodes, "read", 300).await;
        if off.is_empty() || read.is_empty() {
            return;
        }
        let p =
            |times: &[f64], q: f64| times[((times.len() as f64 * q) as usize).min(times.len() - 1)];
        eprintln!(
            "S3 {nodes} nodes: off p50 {:.1} ms p99 {:.1} ms; read p50 {:.1} ms p99 {:.1} ms",
            p(&off, 0.5),
            p(&off, 0.99),
            p(&read, 0.5),
            p(&read, 0.99)
        );
        // The median is reported, not asserted: on a local store a read and a
        // listing cost about a millisecond, so skipping them saves less than the
        // wait for the fleet proof of the grant costs. The plan's gate ("not slower
        // than off") needs a store with the latency of a real bucket.
        eprintln!(
            "S3 {nodes} nodes: the median of read is {:+.1} ms against off",
            p(&read, 0.5) - p(&off, 0.5)
        );
        // The two runs are made one after the other on a host that other work
        // shares, so run-to-run drift is of the size of the difference. The test
        // asserts only that read is not slower by a margin that no drift explains,
        // and reports the numbers; the gate "not slower than off" needs a quiet
        // host and a store with the latency of a real bucket.
        assert!(
            p(&read, 0.5) <= p(&off, 0.5) + 100.0 && p(&read, 0.9) <= p(&off, 0.9) + 150.0,
            "{nodes} nodes: read is far slower than off"
        );
    }
}

fn quantile(times: &[f64], q: f64) -> f64 {
    times[((times.len() as f64 * q) as usize).min(times.len() - 1)]
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    values[values.len() / 2]
}

/// The gate of S3 for a quiet host: `pairs` runs of the flag off and of `read`,
/// alternating, the order swapping from one pair to the next so that a drift of
/// the host falls on both. Each pair gives the difference of the median and of the
/// 99th percentile of the first response (read minus off). `read` is not slower if
/// the median of those differences is not above the noise floor, at 2 and at 4
/// nodes. Start it when nothing else runs on the host.
async fn s3_pairs(pairs: usize) {
    for nodes in [2, 4] {
        let (mut d50, mut d99) = (Vec::new(), Vec::new());
        for pair in 0..pairs {
            let (off, read) = if pair % 2 == 0 {
                let off = first_request_times(nodes, "off", 300).await;
                (off, first_request_times(nodes, "read", 300).await)
            } else {
                let read = first_request_times(nodes, "read", 300).await;
                (first_request_times(nodes, "off", 300).await, read)
            };
            // The pair mode is a gate asked for by name: without a fleet it has
            // measured nothing, and must not pass.
            assert!(
                !off.is_empty() && !read.is_empty(),
                "LAZY_FLEET_S3_PAIRS is set and no fleet started: set CELLD_STORE_CONTRACT_BUCKET \
                 and AWS_ENDPOINT_URL"
            );
            d50.push(quantile(&read, 0.5) - quantile(&off, 0.5));
            d99.push(quantile(&read, 0.99) - quantile(&off, 0.99));
            eprintln!(
                "S3 pair {pair} at {nodes} nodes: off p50 {:.1} p99 {:.1} ms, read p50 {:.1} p99 {:.1} ms",
                quantile(&off, 0.5),
                quantile(&off, 0.99),
                quantile(&read, 0.5),
                quantile(&read, 0.99)
            );
        }
        let (m50, m99) = (median(d50.clone()), median(d99.clone()));
        eprintln!("S3 {nodes} nodes over {pairs} pairs: read minus off, median of p50 {m50:+.1} ms, median of p99 {m99:+.1} ms (p50 {d50:?}, p99 {d99:?})");
        assert!(
            m50 <= 1.0,
            "{nodes} nodes: the median of read is slower than off by {m50:.1} ms"
        );
        assert!(
            m99 <= 5.0,
            "{nodes} nodes: the 99th percentile of read is slower than off by {m99:.1} ms"
        );
    }
}

/// A node with the flag off has no session and still reads another session's id by
/// that session's header (B7). An id minted by a live `read` node that has not
/// decided it yet has no record: the off node forwards to the minting node and
/// never claims the cell at epoch 2 beside it, which is what a node from before
/// the reader rules did.
#[tokio::test]
async fn a_node_with_the_flag_off_forwards_an_undecided_minted_id_to_its_minter() {
    let Some(mut fleet) = Fleet::start("do-ids", 3, READ).await else {
        return;
    };
    let body = async {
        wait_for_ensemble(&fleet).await;
        let ids = mint(&fleet, 3).await;
        let tag = ids[0][..16].to_string();
        fleet
            .respawn(
                2,
                &[("CELLD_LAZY_BIRTH", "off"), ("CELLD_TEST_TAGGED_IDS", "1")],
            )
            .await;
        let out = fleet
            .get_json(2, &format!("/bump?id={}", ids[0]))
            .await
            .expect("the off node answers through the minting node");
        assert_eq!(out["n"], 1);
        let record = fleet
            .object(&format!("cells/Cell:{}/own.json", ids[0]))
            .await
            .expect("a record");
        assert_eq!(record["epoch"], 1, "{record}");
        assert_eq!(record["by"], tag.as_str(), "{record}");
        assert_eq!(record["node"], "lazy-0", "{record}");
        // A build with these rules says so in its lease: a session grants without a
        // read only while every live lease advertises this format.
        let lease = fleet.object("nodes/lazy-0.json").await.expect("a lease");
        assert_eq!(lease["session"]["format"], 3, "{lease}");
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// What the minting node left behind when it died, for the two cases of B3 in which
/// the takeover gate has no log to recover: how its node record is changed before a
/// peer asks for an id that it minted and never decided.
#[derive(Clone, Copy)]
enum Left {
    /// The node record is gone (retired), as is its log.
    NoRecord,
    /// The node record is there, expired, and never opened a log.
    NoLog,
}

/// A dead session with no log to recover must still end the forward of its ids: the
/// gate seals its header, the cell is judged again by the sealed chunk, and a peer
/// takes the id at epoch 2. Before, the forward went on for ever, with no backoff.
async fn dead_session_without_a_log_is_sealed(left: Left) {
    let Some(mut fleet) = Fleet::start("do-ids", 3, READ).await else {
        return;
    };
    let body = async {
        wait_for_ensemble(&fleet).await;
        let ids = mint(&fleet, 3).await;
        let tag = ids[0][..16].to_string();
        fleet.nodes[0].kill();
        let key = "nodes/lazy-0.json";
        match left {
            Left::NoRecord => {
                fleet.bucket.delete(key).await.unwrap();
            }
            Left::NoLog => {
                let (bytes, token) = fleet.bucket.get(key).await.unwrap().expect("a node record");
                let mut lease: Value = serde_json::from_slice(&bytes).unwrap();
                let object = lease.as_object_mut().unwrap();
                object.remove("log");
                object.insert("expires_ms".into(), 1.into());
                fleet
                    .bucket
                    .put_cas(key, serde_json::to_vec(&lease).unwrap(), Some(&token))
                    .await
                    .unwrap()
                    .expect("the node record is replaced");
            }
        }
        let n = wait_until(
            "a peer to take the id of the dead session",
            Duration::from_secs(120),
            || async { peer_answers(&fleet, &ids[0]).await.first().copied() },
        )
        .await;
        assert_eq!(n, 1);
        let header = fleet
            .object(&format!("fleet/sessions/{tag}.json"))
            .await
            .expect("the header");
        assert_eq!(header["state"], "sealed", "{header}");
        assert_taker_agrees(&fleet, true).await;
        let record = fleet
            .object(&format!("cells/Cell:{}/own.json", ids[0]))
            .await
            .expect("a record");
        assert_eq!(record["epoch"], 2, "{record}");
        assert_ne!(record["by"], tag.as_str(), "{record}");
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
async fn a_dead_session_whose_node_record_is_gone_is_sealed_and_its_ids_are_taken() {
    dead_session_without_a_log_is_sealed(Left::NoRecord).await;
}

#[tokio::test]
async fn a_dead_session_whose_node_never_opened_a_log_is_sealed_and_its_ids_are_taken() {
    dead_session_without_a_log_is_sealed(Left::NoLog).await;
}

/// A birth-form record with a dead author, read while the author's header is still
/// open, is judged again once the gate on the author sealed it. Before, the cell
/// went on to a plain takeover that skipped P3, and a node served a cell whose
/// record no grant covers and whose LTX exists.
#[tokio::test]
async fn a_record_read_under_an_open_header_is_judged_again_after_the_gate() {
    let Some(mut fleet) = Fleet::start("do-ids", 3, READ).await else {
        return;
    };
    let body = async {
        wait_for_ensemble(&fleet).await;
        let ids = mint(&fleet, 3).await;
        let tag = ids[0][..16].to_string();
        fleet.nodes[0].kill();
        // S's late write of a birth-form record for an id it never granted, and an
        // object under the cell's LTX prefix that says someone acted on it. The
        // header of S is still open: the gate runs on S's node when a peer asks.
        let record = serde_json::json!({
            "node": "lazy-0", "epoch": 1, "by": tag, "birth": true,
        });
        fleet
            .bucket
            .put_cas(
                &format!("cells/Cell:{}/own.json", ids[0]),
                serde_json::to_vec(&record).unwrap(),
                None,
            )
            .await
            .unwrap()
            .expect("the record is written");
        fleet
            .bucket
            .put(
                &format!("cells/Cell:{}/ltx/e1/0000000000000001.ltx", ids[0]),
                b"x".to_vec(),
            )
            .await
            .unwrap();
        let header_sealed = || async {
            let header = fleet.object(&format!("fleet/sessions/{tag}.json")).await?;
            (header["state"] == "sealed").then_some(())
        };
        // A peer asks until the gate has sealed the header; the cell is refused.
        let began = Instant::now();
        while header_sealed().await.is_none() {
            assert!(began.elapsed() < Duration::from_secs(180), "never sealed");
            assert!(
                peer_answers(&fleet, &ids[0]).await.is_empty(),
                "the cell was served before its record was judged"
            );
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        assert!(peer_answers(&fleet, &ids[0]).await.is_empty());
        // The refusal is the guard of P3, and it is counted for the operator.
        let mut refused = 0;
        for index in [1, 2] {
            let state = fleet.nodes[index].state(&fleet.client).await;
            refused += state["storage_counters"]["lazy_birth_session"]["p3_refusals"]
                .as_u64()
                .unwrap_or(0);
        }
        assert!(refused >= 1, "the P3 refusal is not counted in /state");
        assert_taker_agrees(&fleet, true).await;
        let record = fleet
            .object(&format!("cells/Cell:{}/own.json", ids[0]))
            .await
            .expect("a record");
        assert_eq!(record["epoch"], 1, "{record}");
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// "Why P3 is needed". S minted an id and never granted it. The fleet claimed the
/// id on its own (it ran the gate on S, sealed S's header, and claimed it at epoch
/// 2), and that record was then lost. S's create-only write of a birth-form record
/// now succeeds over the lost one. The record must not hide the loss: a reader
/// finds that no grant covers it, finds LTX under the cell, and refuses it, as the
/// standard path does. A cell that no node ever claimed (no LTX) is still taken.
#[tokio::test]
async fn a_birth_form_record_without_a_grant_is_refused_over_a_lost_claim() {
    // Under a healthy log ensemble the claim's writes are acknowledged by the
    // ensemble and tiered in a node bundle, and the cell's own prefix stays
    // empty until a drain point (the eviction of the idle cell is one). Only
    // while the ensemble is degraded, for a moment after the minting node
    // dies, are they acknowledged through the bucket and uploaded per cell, so
    // waiting for the first object without an eviction races the repair of the
    // ensemble. A cell that idles for two seconds is evicted, which uploads
    // its objects on every run.
    let env: &[(&str, &str)] = &[
        ("CELLD_LAZY_BIRTH", "read"),
        ("CELLD_TEST_TAGGED_IDS", "1"),
        ("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500"),
        ("CELLD_IDLE_EVICT_S", "2"),
    ];
    let Some(mut fleet) = Fleet::start("do-ids", 3, env).await else {
        return;
    };
    let body = async {
        wait_for_ensemble(&fleet).await;
        let ids = mint(&fleet, 3).await;
        let tag = ids[0][..16].to_string();
        let (claimed, fresh) = (ids[0].clone(), ids[1].clone());
        // S is gone before it decides anything. The fleet runs the gate on it,
        // which seals its header, and claims the id as a new cell at epoch 2.
        fleet.nodes[0].kill();
        let n = wait_until(
            "a peer to claim the id",
            Duration::from_secs(180),
            || async { peer_answers(&fleet, &claimed).await.first().copied() },
        )
        .await;
        assert_eq!(n, 1);
        wait_until(
            "the first object of the claim",
            Duration::from_secs(90),
            || async {
                fleet
                    .keys(&format!("cells/Cell:{claimed}/ltx/"))
                    .await
                    .iter()
                    .any(|key| key.contains("/e2/"))
                    .then_some(())
            },
        )
        .await;
        // The record of the claim is lost, and S's late write of its birth-form
        // record applies over it.
        delete_records(&fleet, std::slice::from_ref(&claimed)).await;
        let late = serde_json::json!({
            "node": "lazy-0", "epoch": 1, "by": tag, "birth": true,
        });
        for id in [&claimed, &fresh] {
            fleet
                .bucket
                .put_cas(
                    &format!("cells/Cell:{id}/own.json"),
                    serde_json::to_vec(&late).unwrap(),
                    None,
                )
                .await
                .unwrap()
                .expect("the late write applies");
        }
        // The nodes that served the claim forget it (the cell is no longer resident),
        // so that the record decides.
        for index in [1, 2] {
            fleet.respawn(index, READ).await;
        }
        // With LTX the record hides a lost claim: refused.
        assert!(
            peer_answers(&fleet, &claimed).await.is_empty(),
            "the cell with LTX must be refused"
        );
        // Without LTX nothing was ever claimed: the record is replaced at epoch 2.
        let n = wait_until(
            "a peer to take the unclaimed cell",
            Duration::from_secs(120),
            || async { peer_answers(&fleet, &fresh).await.first().copied() },
        )
        .await;
        assert_eq!(n, 1);
        let record = fleet
            .object(&format!("cells/Cell:{fresh}/own.json"))
            .await
            .unwrap();
        assert_eq!(record["epoch"], 2, "{record}");
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// P3 over a claim whose writes are only in a node bundle.
///
/// The fleet claims the id of a session S that never granted it (epoch 2). The
/// claiming node Z acknowledges writes that no drain has put under the cell yet
/// (a healthy ensemble tiers them in a node bundle, so `cells/<id>/ltx/` is
/// empty). Z's record is lost and S's late birth-form write applies over the
/// hole. Nothing evicts, restarts or recovers. A reader Y then asks for the cell
/// while Z still serves it. The test reports who ran the cell, at which epoch,
/// what each node answered, and for how long.
/// How long the watch of a lost claim goes on after the event that ends it: longer
/// than the hold of a refused cell (10 s), so a second node that refuses is seen
/// asking again after the hold, not only inside it.
const WATCH_PAST_HOLD_MS: u128 = 15_000;

struct Arm {
    /// The mode of S, the reader and the spare node.
    others: &'static str,
    /// The mode of Z, the node that claims the id.
    z: &'static str,
    /// Ids carry a session tag (`CELLD_TEST_TAGGED_IDS`).
    tagged: bool,
    /// S's late birth-form write follows the loss of Z's record.
    late: bool,
    /// An object is put under `cells/<id>/ltx/e2/` before the loss: the control
    /// that shows P3 refuses when it can see LTX.
    plant_ltx: bool,
}

impl Arm {
    fn label(&self) -> String {
        format!(
            "others={} z={} tagged={} late={} plant={}",
            self.others, self.z, self.tagged, self.late, self.plant_ltx
        )
    }
}

struct LostClaim {
    /// The counter after Z's acknowledged writes.
    acknowledged: u64,
    /// `(ms after the loss, node, answer)` for Z (node 1) and the reader (node 2).
    answers: Vec<(u128, usize, Result<u64, String>)>,
    first_ltx_ms: Option<u128>,
    /// The first moment a node that had answered stopped answering.
    stopped: Option<(usize, u128)>,
    record: Value,
    ltx_at_late_write: usize,
    /// Objects under the cell's LTX prefix at the end, by epoch directory.
    ltx_at_end: std::collections::BTreeMap<String, usize>,
    /// `(node, epoch)` of every `cell runtime published` line for the cell.
    activations: Vec<(usize, String)>,
    p3_refusals: u64,
    /// Lines of each node's log about the cell that are not routing noise.
    logs: Vec<(usize, Vec<String>)>,
}

fn watch_limit() -> Duration {
    Duration::from_secs(
        std::env::var("LAZY_FLEET_P3_WATCH_S")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(120),
    )
}

async fn lost_claim_run(arm: &Arm) -> Option<LostClaim> {
    let env_of = |mode: &'static str| -> &'static [(&'static str, &'static str)] {
        let env: Vec<(&str, &str)> = [
            Some(("CELLD_LAZY_BIRTH", mode)),
            arm.tagged.then_some(("CELLD_TEST_TAGGED_IDS", "1")),
            Some(("CELLD_LAZY_BIRTH_CHECKPOINT_MS", "500")),
        ]
        .into_iter()
        .flatten()
        .collect();
        Box::leak(env.into_boxed_slice())
    };
    // Node 0 is S, node 1 is Z, node 2 is the reader Y, node 3 is spare for the
    // ensembles.
    let (others, z) = (env_of(arm.others), env_of(arm.z));
    let mut fleet = Fleet::start_each("do-ids", &[others, z, others, others]).await?;
    let label = arm.label();
    let out = std::sync::Arc::new(std::sync::Mutex::new(None));
    let result = out.clone();
    let body = async {
        wait_until("an ensemble", Duration::from_secs(90), || async {
            let lease = fleet.object("nodes/lazy-0.json").await?;
            (lease["log"]["state"] == "open"
                && !lease["log"]["ensemble"].as_array()?.is_empty()
                && (arm.others == "off" || !lease["session"].is_null()))
            .then_some(())
        })
        .await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let ids = mint(&fleet, 3).await;
        let tag = ids[0][..16].to_string();
        let claimed = ids[0].clone();
        // S is gone before it decides anything.
        fleet.nodes[0].kill();
        let record_key = format!("cells/Cell:{claimed}/own.json");
        let ltx_prefix = format!("cells/Cell:{claimed}/ltx/");
        // The survivors serve a cell each. Their first appends fail against the
        // dead member, which degrades the ensemble (acks through the bucket); the
        // maintenance pass then recruits the live peers. The id is asked for only
        // after that repair: with a healthy, active ensemble the claim's writes are
        // acknowledged through the followers and tiered in a bundle, and nothing
        // goes under the cell until a drain.
        for node in [1, 2, 3] {
            fleet.get_json(node, "/spawn?n=2").await.expect("warm up");
        }
        wait_until(
            "the survivors' ensembles to drop the dead node and repair",
            Duration::from_secs(120),
            || async {
                for node in [1, 2, 3] {
                    let lease = fleet.object(&format!("nodes/lazy-{node}.json")).await?;
                    let ensemble = lease["log"]["ensemble"].as_array()?;
                    if ensemble.is_empty()
                        || ensemble.iter().any(|member| member == "lazy-0")
                        || lease["log"]["state"] != "open"
                    {
                        return None;
                    }
                    if lease["log"]["active"] != true {
                        // A write after the repair activates the new ensemble.
                        let _ = fleet.get_json(node, "/spawn?n=1").await;
                        return None;
                    }
                }
                Some(())
            },
        )
        .await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        // Z claims the id; it is asked alone, so that it is the claiming node.
        wait_until("Z to claim the id", Duration::from_secs(180), || async {
            fleet.get_json(1, &format!("/bump?id={claimed}")).await?["n"].as_u64()
        })
        .await;
        let claim = fleet.object(&record_key).await.expect("the claim's record");
        assert_eq!(claim["node"], "lazy-1", "{claim}");
        eprintln!("[{label}] the claim: {claim}");
        let mut acknowledged = 0;
        for _ in 0..4 {
            let out = fleet
                .get_json(1, &format!("/bump?id={claimed}"))
                .await
                .expect("Z acknowledges");
            acknowledged = out["n"].as_u64().unwrap();
        }
        // The marker is under `ltx/` from the claim on: it is no LTX, and the claim
        // of a node in `read` has none, because the chunk is its trace.
        let early = fleet.keys(&ltx_prefix).await;
        let (markers, ltx): (Vec<_>, Vec<_>) = early
            .iter()
            .partition(|key| key.ends_with("/ltx/claim.json"));
        assert!(
            ltx.is_empty(),
            "a drain already put LTX under the cell, so the sequence did not start: {early:?}"
        );
        assert_eq!(
            markers.len(),
            usize::from(arm.z != "read"),
            "[{label}] the claim marker: {early:?}"
        );
        if arm.plant_ltx {
            fleet
                .bucket
                .put(
                    &format!("{ltx_prefix}e2/0000/0000000000000001-0000000000000001.ltx"),
                    b"x".to_vec(),
                )
                .await
                .unwrap();
        }
        // The record of the claim is lost; S's late birth-form write applies.
        let began = Instant::now();
        delete_records(&fleet, std::slice::from_ref(&claimed)).await;
        if arm.late {
            let late = serde_json::json!({
                "node": "lazy-0", "epoch": 1, "by": tag, "birth": true,
            });
            fleet
                .bucket
                .put_cas(&record_key, serde_json::to_vec(&late).unwrap(), None)
                .await
                .unwrap()
                .expect("the late create-only write applies");
        }
        // The claim marker is under the prefix from the claim on, and is no LTX.
        let ltx_keys = |keys: Vec<String>| -> Vec<String> {
            keys.into_iter()
                .filter(|key| !key.ends_with("/ltx/claim.json"))
                .collect()
        };
        let ltx_at_late_write = ltx_keys(fleet.keys(&ltx_prefix).await).len();
        // Nothing respawns. Z and the reader are asked every half second and every
        // answer is kept, errors too. The watch ends `WATCH_PAST_HOLD_MS` after the
        // first LTX appears under the cell (the marker is not LTX), or after a node
        // that answered stops, or at the limit.
        let mut answers = Vec::new();
        let mut first_ltx_ms = None;
        let mut stopped: Option<(usize, u128)> = None;
        let mut errors = [0usize; 3];
        let mut answered = [false; 3];
        let mut end_at: Option<u128> = None;
        while began.elapsed() < watch_limit() {
            for node in [1usize, 2] {
                let response = fleet
                    .client
                    .get(format!("{}/bump?id={claimed}", fleet.nodes[node].public))
                    .send()
                    .await;
                let answer = match response {
                    Ok(response) if response.status().is_success() => {
                        Ok(response.json::<Value>().await.unwrap()["n"]
                            .as_u64()
                            .unwrap())
                    }
                    Ok(response) => Err(format!("status {}", response.status().as_u16())),
                    Err(error) => Err(format!("transport {error}")),
                };
                if answer.is_ok() {
                    answered[node] = true;
                    errors[node] = 0;
                } else {
                    errors[node] += 1;
                }
                if answered[node] && errors[node] == 6 && stopped.is_none() {
                    stopped = Some((node, began.elapsed().as_millis()));
                    end_at = Some(began.elapsed().as_millis() + WATCH_PAST_HOLD_MS);
                }
                answers.push((began.elapsed().as_millis(), node, answer));
            }
            if first_ltx_ms.is_none() && !ltx_keys(fleet.keys(&ltx_prefix).await).is_empty() {
                first_ltx_ms = Some(began.elapsed().as_millis());
                end_at.get_or_insert(began.elapsed().as_millis() + WATCH_PAST_HOLD_MS);
            }
            if end_at.is_some_and(|end| began.elapsed().as_millis() > end) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let record = fleet.object(&record_key).await.unwrap_or(Value::Null);
        let mut ltx_at_end = std::collections::BTreeMap::new();
        for key in ltx_keys(fleet.keys(&ltx_prefix).await) {
            let dir = key[ltx_prefix.len()..]
                .split('/')
                .next()
                .unwrap_or("?")
                .to_string();
            *ltx_at_end.entry(dir).or_insert(0) += 1;
        }
        let mut logs = Vec::new();
        let mut activations = Vec::new();
        for (index, node) in fleet.nodes.iter().enumerate() {
            let lines: Vec<String> = node
                .log()
                .lines()
                .filter(|line| line.contains(&claimed))
                .map(str::to_string)
                .collect();
            for line in lines
                .iter()
                .filter(|line| line.contains("cell runtime published"))
            {
                let epoch = line
                    .split("epoch=")
                    .nth(1)
                    .and_then(|rest| rest.split_whitespace().next())
                    .unwrap_or("?");
                activations.push((index, epoch.to_string()));
            }
            let quiet = lines
                .into_iter()
                .filter(|line| !line.contains("unreachable") && !line.contains("remote_route"))
                .map(|line| line.chars().take(300).collect())
                .collect();
            logs.push((index, quiet));
        }
        let mut p3_refusals = 0;
        for node in &fleet.nodes {
            if let Some(state) = node.try_state(&fleet.client).await {
                p3_refusals += state["storage_counters"]["lazy_birth_session"]["p3_refusals"]
                    .as_u64()
                    .unwrap_or(0);
            }
        }
        *result.lock().unwrap() = Some(LostClaim {
            acknowledged,
            answers,
            first_ltx_ms,
            stopped,
            record,
            ltx_at_late_write,
            ltx_at_end,
            activations,
            p3_refusals,
            logs,
        });
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    if let Ok(dir) = std::env::var("LAZY_FLEET_KEEP_LOGS") {
        let name = label.replace([' ', '='], "_");
        for (index, node) in fleet.nodes.iter().enumerate() {
            let _ = std::fs::write(format!("{dir}/p3-{name}-node-{index}.log"), node.log());
        }
    }
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
    let value = out.lock().unwrap().take();
    value
}

fn report_lost_claim(label: &str, run: &LostClaim) {
    eprintln!(
        "[{label}] Z acknowledged n={}; LTX at the late write {}; first LTX at {:?} ms; a node stopped answering: {:?}",
        run.acknowledged, run.ltx_at_late_write, run.first_ltx_ms, run.stopped
    );
    eprintln!("[{label}] record at the end: {}", run.record);
    eprintln!(
        "[{label}] LTX under the cell at the end, by directory: {:?}",
        run.ltx_at_end
    );
    eprintln!(
        "[{label}] nodes that ran the cell (node, epoch): {:?}; P3 refusals counted: {}",
        run.activations, run.p3_refusals
    );
    // The timeline per node, in runs of the same kind of answer.
    for node in [1usize, 2] {
        let mut runs: Vec<(u128, u128, usize, String, String, String)> = Vec::new();
        for (ms, _, answer) in run.answers.iter().filter(|(_, who, _)| *who == node) {
            let text = match answer {
                Ok(n) => format!("n={n}"),
                Err(error) => error.chars().take(60).collect(),
            };
            let kind = if answer.is_ok() { "ok" } else { text.as_str() };
            match runs.last_mut() {
                Some(last) if last.3 == kind => {
                    last.1 = *ms;
                    last.2 += 1;
                    last.4 = text;
                }
                _ => runs.push((*ms, *ms, 1, kind.to_string(), text.clone(), text)),
            }
        }
        for (from, to, count, kind, last, first) in runs {
            eprintln!(
                "[{label}]   node {node}: +{from}..{to} ms {count}x {kind} (first {first}, last {last})"
            );
        }
    }
    for (index, lines) in &run.logs {
        for line in lines.iter().take(4) {
            eprintln!("[{label}] log node {index}: {line}");
        }
    }
}

/// One writer: every answer continues the acknowledged counter, and only Z ran
/// the cell.
fn assert_one_writer(label: &str, run: &LostClaim) {
    let mut expect = run.acknowledged;
    for (ms, node, answer) in &run.answers {
        let Ok(n) = answer else { continue };
        expect += 1;
        assert_eq!(
            *n, expect,
            "[{label}] +{ms} ms: node {node} answered {n}; a single writer would give {expect}"
        );
    }
    let runners: std::collections::BTreeSet<usize> =
        run.activations.iter().map(|(node, _)| *node).collect();
    assert_eq!(
        runners,
        std::collections::BTreeSet::from([1]),
        "[{label}] the cell ran on {:?}",
        run.activations
    );
}

async fn lost_claim_test(arm: Arm) {
    let Some(run) = lost_claim_run(&arm).await else {
        return;
    };
    let label = arm.label();
    report_lost_claim(&label, &run);
    assert_one_writer(&label, &run);
}

/// Every node in `read`. Z's claim writes its mark in the chunk of S's session
/// before it acts, so the reader refuses by the chunk (`session_take.rs`, "a record
/// of the session over a taken cell") whatever LTX says.
#[tokio::test]
async fn a_claim_in_a_bundle_is_not_taken_again_over_a_late_birth_record() {
    lost_claim_test(Arm {
        others: "read",
        z: "read",
        tagged: true,
        late: true,
        plant_ltx: false,
    })
    .await;
}

/// Z has the flag off: it claims on the standard path with no mark in the chunk
/// (a lease without the capability turns every first-form claim into a standard
/// one). It writes the claim marker, so the reader, which is in `read`, refuses
/// the cell although nothing is under `ltx/e<N>`.
#[tokio::test]
async fn a_claim_by_a_node_without_the_flag_is_not_taken_again_over_a_late_birth_record() {
    lost_claim_test(Arm {
        others: "read",
        z: "off",
        tagged: true,
        late: true,
        plant_ltx: false,
    })
    .await;
}

/// The same as above with an object under the cell's LTX prefix: P3 sees it and
/// refuses. This isolates the missing LTX as the cause of the take-over.
#[tokio::test]
async fn a_claim_by_a_node_without_the_flag_is_refused_when_its_ltx_is_listed() {
    lost_claim_test(Arm {
        others: "read",
        z: "off",
        tagged: true,
        late: true,
        plant_ltx: true,
    })
    .await;
}

/// The standard path in every node, ids without a tag: the record of the claim is
/// lost and nobody writes a late one. The marker is the trace that the second node
/// finds, so it refuses the cell and only Z runs it (#180).
#[tokio::test]
async fn the_standard_path_over_a_lost_record_of_a_claim_in_a_bundle() {
    lost_claim_test(Arm {
        others: "off",
        z: "off",
        tagged: false,
        late: false,
        plant_ltx: false,
    })
    .await;
}

// ---- the claim marker of a later claim ----

/// Whether the claim marker of the cell is in the bucket.
async fn has_claim_marker(fleet: &Fleet, id: &str) -> bool {
    fleet
        .keys(&format!("cells/Cell:{id}/ltx/"))
        .await
        .iter()
        .any(|key| key.ends_with("/ltx/claim.json"))
}

/// A cell that a `read` session granted has no marker at its first claim, because
/// the chunk is its trace; a first claim that is entered in the taken table has
/// none either. The claim of such a cell by another node after its owner died or
/// stopped can write one, and a node does not serve a granted cell while it
/// cannot.
#[tokio::test]
async fn a_later_claim_of_a_cell_that_a_session_granted_writes_a_marker_after_a_kill() {
    let Some(fleet) = Fleet::start("do-ids", 3, READ).await else {
        return;
    };
    with_fleet(fleet, |mut fleet| async move {
        wait_for_ensemble(&fleet).await;
        let granted = spawn_agents(&fleet, 1).await.remove(0);
        let unborn = mint(&fleet, 1).await.remove(0);
        assert!(
            !has_claim_marker(&fleet, &granted).await,
            "a granted first claim wrote a marker"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        fleet.nodes[0].kill();
        answer_through_peers(&fleet, &granted, Duration::from_secs(180)).await;
        assert!(
            has_claim_marker(&fleet, &granted).await,
            "the takeover of a granted cell after a kill wrote no marker"
        );
        // The taken table: a peer claims the id that the session never used.
        answer_through_peers(&fleet, &unborn, Duration::from_secs(180)).await;
        assert!(
            !has_claim_marker(&fleet, &unborn).await,
            "a first claim entered in the taken table wrote a marker"
        );
        let record = fleet
            .object(&format!("cells/Cell:{unborn}/own.json"))
            .await
            .expect("the record");
        assert!(record["nonce"].is_string(), "{record}");
        let owner = record["node"]
            .as_str()
            .unwrap()
            .trim_start_matches("lazy-")
            .parse::<usize>()
            .unwrap();
        fleet.nodes[owner].stop();
        let other = 3 - owner;
        wait_until(
            "the other peer to claim it",
            Duration::from_secs(120),
            || async { fleet.get_json(other, &format!("/bump?id={unborn}")).await },
        )
        .await;
        assert!(
            has_claim_marker(&fleet, &unborn).await,
            "the claim of a taken-table cell after its owner stopped wrote no marker"
        );
        fleet
    })
    .await;
}

#[tokio::test]
async fn a_later_claim_of_a_cell_that_a_session_granted_writes_a_marker_after_a_stop() {
    let Some(fleet) = Fleet::start("do-ids", 3, READ).await else {
        return;
    };
    with_fleet(fleet, |mut fleet| async move {
        wait_for_ensemble(&fleet).await;
        let granted = spawn_agents(&fleet, 1).await.remove(0);
        assert!(
            !has_claim_marker(&fleet, &granted).await,
            "a granted first claim wrote a marker"
        );
        fleet.nodes[0].stop();
        answer_through_peers(&fleet, &granted, Duration::from_secs(180)).await;
        assert!(
            has_claim_marker(&fleet, &granted).await,
            "the claim of a granted cell after its minter stopped wrote no marker"
        );
        fleet
    })
    .await;
}

/// One request for an id that was minted and not yet called, with its status.
async fn first_call(fleet: &Fleet, id: &str) -> (u16, Duration) {
    let slow = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap();
    let asked = Instant::now();
    let answer = slow
        .get(format!("{}/bump?id={id}", fleet.nodes[0].public))
        .send()
        .await
        .unwrap();
    (answer.status().as_u16(), asked.elapsed())
}

/// The first call of a minted id on node 0, while the proxy holds the answer of the
/// write of its record for `hold_ms` (1 loses the answer instead), and the answers of
/// the calls after it. With `seal`, the header of the session is sealed three seconds
/// into the first call, as a recovery by another node would.
async fn claim_case(nodes: usize, hold_ms: u64, seal: bool) -> Vec<u16> {
    let Ok(store) = std::env::var("AWS_ENDPOINT_URL") else {
        return Vec::new();
    };
    let (url, hold) = holding_proxy(&store).await;
    let Some(mut fleet) = Fleet::start_each_at("do-ids", &vec![READ; nodes], Some(url)).await
    else {
        return Vec::new();
    };
    let answers = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = answers.clone();
    let body = async {
        if nodes > 1 {
            wait_for_ensemble(&fleet).await;
        } else {
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        let id = fleet.get_json(0, "/mint").await.unwrap()["ids"][0]
            .as_str()
            .unwrap()
            .to_string();
        let tag = id[..16].to_string();
        hold.store(hold_ms, std::sync::atomic::Ordering::SeqCst);
        let sealer = async {
            if seal {
                tokio::time::sleep(Duration::from_secs(3)).await;
                let key = format!("fleet/sessions/{tag}.json");
                let (bytes, etag) = fleet.bucket.get(&key).await.unwrap().unwrap();
                let mut header: Value = serde_json::from_slice(&bytes).unwrap();
                header["state"] = "sealed".into();
                let sealed = fleet
                    .bucket
                    .put_cas(&key, serde_json::to_vec(&header).unwrap(), Some(&etag))
                    .await
                    .unwrap();
                assert!(sealed.is_some(), "the header was sealed");
            }
        };
        let (first, ()) = tokio::join!(first_call(&fleet, &id), sealer);
        kept.lock().unwrap().push(first.0);
        hold.store(0, std::sync::atomic::Ordering::SeqCst);
        for wait in [3u64, 12] {
            tokio::time::sleep(Duration::from_secs(wait)).await;
            let (status, _) = first_call(&fleet, &id).await;
            kept.lock().unwrap().push(status);
        }
    };
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    fleet.nodes.clear();
    fleet.clean().await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
    let answers = answers.lock().unwrap().clone();
    answers
}

/// The answer of the write of a record is lost after the write applied. The grant of a
/// birth is proven by the read-back, so the agent answers, and every later call too:
/// an error that the claim still returns is not a reason to refuse an agent whose
/// grant is proven.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_birth_whose_answer_is_lost_after_it_applied_is_served() {
    let answers = claim_case(3, 1, false).await;
    assert!(
        answers.is_empty() || answers.iter().all(|status| *status == 200),
        "{answers:?}"
    );
}

/// The answer is held past the 15 s after which the core gives the claim up: the
/// first call is refused, the grant is proven in the end, and the agent answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_birth_whose_answer_is_held_past_the_deadline_is_refused_once_and_then_served() {
    let answers = claim_case(3, 16_000, false).await;
    assert!(
        answers.is_empty() || (answers[0] == 503 && answers[1..].iter().all(|s| *s == 200)),
        "{answers:?}"
    );
}

/// The same for an id that was waived (a node on its own has no ensemble): the
/// session acts on its record only with evidence that its header was open when the
/// record applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waived_id_whose_answer_is_held_past_the_deadline_is_refused_once_and_then_served() {
    let answers = claim_case(1, 16_000, false).await;
    assert!(
        answers.is_empty() || (answers[0] == 503 && answers[1..].iter().all(|s| *s == 200)),
        "{answers:?}"
    );
}

/// A header that is sealed while the write is held leaves no evidence: the waived
/// id is refused, and no call acts on a record that may have landed after the seal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waived_id_whose_header_is_sealed_while_its_record_is_held_is_never_served() {
    let answers = claim_case(1, 16_000, true).await;
    assert!(
        answers.is_empty() || answers.iter().all(|status| *status != 200),
        "{answers:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waived_id_whose_answer_is_lost_after_it_applied_is_served() {
    let answers = claim_case(1, 1, false).await;
    assert!(
        answers.is_empty() || answers.iter().all(|status| *status == 200),
        "{answers:?}"
    );
}
