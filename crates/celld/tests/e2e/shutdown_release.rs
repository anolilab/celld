// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A node whose drain reaches its deadline does not release the record of a cell
//! whose stop it did not prove.
//!
//! The store stalls, so a node that is asked to stop cannot prove its cells
//! and its drain runs to the deadline, where the replicator takes its handles.
//! The stops that the deadline cut retry once the store answers again. They must
//! not take the missing handles for stopped streams and release the records:
//! the acknowledged rows that the stalled store never received are in the node
//! log alone, and the next owner recovers them from it only while the record
//! still names the node.
//!
//! Needs a real S3-compatible bucket, as the other fleet tests do: without
//! `CELLD_STORE_CONTRACT_BUCKET` the test passes after saying it was skipped.

// The test supervises real node processes, outside the execution boundary the
// disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeSet;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use celld::bucket::Bucket;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};

use super::harness::{
    client, delete_all, fixture_dir, fleet_permit, free_port, run_id, signal_group,
    wait_fleet_node_ready, wait_until_in_fleet,
};

const CELLD: &str = env!("CARGO_BIN_EXE_celld");
const TOKEN: &str = "shutdown-release-token";
const TTL_MS: u64 = 30_000;
/// The drain deadline of the node that is stopped, and how long the process is
/// held after the replicator took its handles.
const SHUTDOWN_TOTAL_MS: u64 = 12_000;
const HOLD_MS: u64 = 8_000;

fn region() -> String {
    std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into())
}

/// A TCP proxy to the store that can be made to stall the objects of the
/// cells: while it stalls, a request for an object under `ltx/e<epoch>/` (an L0
/// file or a snapshot) is held, and so is every byte after it on its
/// connection, until it stops stalling. The leases, the drain token and the
/// ownership records go through, so the node stays a member of the fleet and
/// its drain begins, and what it cannot do is prove a cell. A request that was
/// held is dropped, with its connection, when the stall ends.
struct StoreProxy {
    address: String,
    stalled: Arc<AtomicBool>,
}

impl StoreProxy {
    async fn start(upstream: &str) -> StoreProxy {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        let stalled = Arc::new(AtomicBool::new(false));
        let (upstream, flag) = (upstream.to_string(), stalled.clone());
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (upstream, flag) = (upstream.clone(), flag.clone());
                tokio::spawn(async move {
                    let Ok(server) = TcpStream::connect(&upstream).await else {
                        return;
                    };
                    let (client_read, client_write) = client.into_split();
                    let (server_read, server_write) = server.into_split();
                    let _ = tokio::join!(
                        pipe(client_read, server_write, flag, true),
                        pipe(server_read, client_write, Arc::default(), false)
                    );
                });
            }
        });
        StoreProxy { address, stalled }
    }

    fn stall(&self, on: bool) {
        self.stalled.store(on, Ordering::SeqCst);
    }
}

async fn pipe(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    stalled: Arc<AtomicBool>,
    requests: bool,
) {
    let mut buffer = vec![0u8; 16 * 1024];
    let mut held = false;
    loop {
        let read = match from.read(&mut buffer).await {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        if requests {
            // The head of a request is in the chunk that starts it.
            let head = String::from_utf8_lossy(&buffer[..read.min(512)]);
            let line = head.lines().next().unwrap_or("");
            let starts = ["GET ", "PUT ", "HEAD ", "POST ", "DELETE "]
                .iter()
                .any(|method| line.starts_with(method));
            if starts {
                held = line.contains("/ltx/e");
            }
        }
        if held {
            while stalled.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            // A request that was held while the store stalled is lost with the
            // connection: its caller gave up long ago.
            return;
        }
        if to.write_all(&buffer[..read]).await.is_err() {
            return;
        }
    }
}

struct Node {
    child: Option<Child>,
    public: String,
    home: PathBuf,
}

impl Node {
    fn spawn(
        home: &Path,
        index: usize,
        bucket: &str,
        endpoint: &str,
        extra: &[(&str, &str)],
    ) -> Node {
        let public = free_port();
        let internal = std::iter::repeat_with(free_port)
            .find(|port| *port != public)
            .expect("an endless iterator");
        let home = home.join(format!("node-{index}"));
        std::fs::create_dir_all(&home).expect("create the node directory");
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(home.join("celld.log"))
            .expect("open the node log");
        let child = Command::new(CELLD)
            .args(["--bucket", bucket, "--endpoint", endpoint])
            .args(["--region", &region()])
            .args(["--listen", &format!("127.0.0.1:{public}")])
            .args(["--internal-listen", &format!("127.0.0.1:{internal}")])
            .args(["--advertise", &format!("127.0.0.1:{internal}")])
            .env("CELLD_NODE", format!("shutdown-release-{index}"))
            .env("CELLD_WATCH", home.join("state"))
            .env("CELLD_DURABILITY", "fleet")
            .env("CELLD_TTL_MS", TTL_MS.to_string())
            .env("CELLD_OPERATOR_TOKEN", TOKEN)
            .env("CELLD_CONFIG_DIR", home.join("config"))
            .envs(extra.iter().copied())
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
            home,
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.home.join("celld.log")).unwrap_or_default()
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_cut_by_the_drain_deadline_does_not_release_the_record_of_a_cell_it_did_not_prove() {
    let Ok(bucket) = std::env::var("CELLD_STORE_CONTRACT_BUCKET") else {
        eprintln!("skipped: CELLD_STORE_CONTRACT_BUCKET is not set");
        return;
    };
    let _fleet = fleet_permit().await;
    let endpoint = std::env::var("AWS_ENDPOINT_URL").expect("AWS_ENDPOINT_URL names the store");
    let run = run_id("shutdown-release");
    let spec = format!("{}/{run}", bucket.trim_end_matches('/'));
    let home = tempfile::TempDir::new().expect("create a temp dir");
    let deployed = Command::new(CELLD)
        .arg("deploy")
        .arg(fixture_dir("capture-workload"))
        .args(["--bucket", &spec, "--endpoint", &endpoint])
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
    let client = client();
    let store = Bucket::open(
        &spec,
        Some(&endpoint),
        &region(),
        None,
        Some("shutdown-release"),
    )
    .unwrap_or_else(|error| panic!("open {spec}: {error:#}"));
    let upstream = endpoint
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let proxy = StoreProxy::start(&upstream).await;

    let mut nodes: Vec<Node> = Vec::new();
    let body = async {
        // The first node reaches the store through the proxy.
        nodes.push(Node::spawn(
            home.path(),
            0,
            &spec,
            &format!("http://{}", proxy.address),
            &[
                ("CELLD_SHUTDOWN_TOTAL_MS", &SHUTDOWN_TOTAL_MS.to_string()),
                ("CELLD_TEST_HOLD_AFTER_SHUTDOWN_MS", &HOLD_MS.to_string()),
                // A proof that cannot reach the store fails after two seconds
                // instead of waiting for it, so the stop is retried.
                ("CELLD_LTX_DURABILITY_TIMEOUT_SECS", "2"),
            ],
        ));
        for index in 1..3 {
            nodes.push(Node::spawn(home.path(), index, &spec, &endpoint, &[]));
        }
        for node in &nodes {
            wait_fleet_node_ready(&client, &node.public, &node.home, Duration::from_secs(120))
                .await;
        }
        wait_until_in_fleet(
            "every node to open a log ensemble",
            Duration::from_secs(90),
            &nodes[0].home,
            || {
                let all = nodes
                    .iter()
                    .all(|node| node.log().contains("log ensemble open"));
                async move { all.then_some(()) }
            },
        )
        .await;

        // The first write claims the cell on the first node. The writes after
        // it are acknowledged by the node log while the store stalls: the rows
        // are on the nodes' disks and nowhere else.
        let first = &nodes[0].public;
        let mut acknowledged = BTreeSet::new();
        let put = |id: u32| client.get(format!("{first}/put?o=0&id={id}")).send();
        assert!(put(1).await.expect("the first write").status().is_success());
        acknowledged.insert(1u64);
        proxy.stall(true);
        for id in 2..=25 {
            if let Ok(response) = put(id).await {
                if response.status().is_success() {
                    acknowledged.insert(u64::from(id));
                }
            }
        }
        assert!(
            acknowledged.len() >= 10,
            "only {} writes were acknowledged while the store stalled",
            acknowledged.len()
        );

        // The node is asked to stop while it cannot prove its cell. Its drain
        // runs to the deadline, the replicator takes its handles, and the
        // process is held there. The store answers again, and the stops the
        // deadline cut retry.
        let stopped_at = Instant::now();
        signal_group(nodes[0].child.as_ref().expect("child").id(), "TERM");
        let waiting = Instant::now();
        loop {
            let log = nodes[0].log();
            if log.contains("celld test: holding after the replicator shut down") {
                break;
            }
            let exited = nodes[0]
                .child
                .as_mut()
                .and_then(|child| child.try_wait().ok().flatten());
            assert!(
                exited.is_none() && waiting.elapsed() < Duration::from_secs(60),
                "the first node did not hold after its replicator shut down (exit {exited:?}); \
                 the end of its log:\n{}",
                log.lines()
                    .rev()
                    .filter(|line| !line.contains("log_append_rtt"))
                    .take(25)
                    .collect::<Vec<_>>()
                    .join("\n")
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        // Long enough for the stop that the deadline cut to retry against the
        // replicator that has no handle left.
        tokio::time::sleep(Duration::from_secs(3)).await;
        proxy.stall(false);
        let mut child = nodes[0].child.take().expect("child");
        let _ = tokio::task::spawn_blocking(move || child.wait()).await;
        let exited_after = stopped_at.elapsed();

        // A node that takes the cell over finds every acknowledged row.
        let exited = Instant::now();
        let taken_over = wait_until_in_fleet(
            "another node to take the cell over",
            Duration::from_secs(120),
            &nodes[1].home,
            || async {
                for node in &nodes[1..] {
                    let Ok(response) = client.get(format!("{}/?o=0", node.public)).send().await
                    else {
                        continue;
                    };
                    if response.status().is_success() {
                        return response.text().await.ok();
                    }
                }
                None
            },
        )
        .await;
        let took = exited.elapsed();
        let rows: BTreeSet<u64> = taken_over
            .split(',')
            .filter_map(|row| row.parse().ok())
            .collect();
        let missing: Vec<_> = acknowledged.difference(&rows).collect();
        eprintln!(
            "stopped {} writes acknowledged, exited {exited_after:?} after the stop, \
             taken over {took:?} after that, {} rows missing",
            acknowledged.len(),
            missing.len()
        );
        assert!(missing.is_empty(), "acknowledged and missing: {missing:?}");
    };
    body.await;
    nodes.clear();
    let leftovers = delete_all(&store).await;
    assert!(leftovers.is_empty(), "cleanup left objects: {leftovers:?}");
}
