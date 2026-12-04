// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// The workload definitions, key-family and billing-class rules and the accounting tests follow
// its s3bench tool; the code is rewritten in Rust.
//! What the `s3bench` target does outside the counting proxy: talk to the store
//! directly (create a bucket, list what it holds) and start a runtime against
//! the proxy. celld goes through the shared fleet-node launcher; Cello and
//! Workerd are started from their own command lines, in S3-backed cluster mode.

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

use crate::support::{free_port, Node, OPERATOR_TOKEN};

pub struct Creds {
    pub key: String,
    pub secret: String,
    pub region: String,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn hmac(key: &[u8], data: &str) -> Vec<u8> {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("hmac accepts any key");
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

/// Creates `bucket` on the store at `endpoint` (`http://host:port`) with a
/// SigV4-signed `PUT /<bucket>`, straight to the store and not through the
/// proxy. A bucket that already exists is fine.
pub async fn create_bucket(endpoint: &str, creds: &Creds, bucket: &str) -> Result<(), String> {
    let host = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let now = chrono::Utc::now();
    let (stamp, day) = (
        now.format("%Y%m%dT%H%M%SZ").to_string(),
        now.format("%Y%m%d").to_string(),
    );
    let payload = hex(&Sha256::digest(b""));
    let signed = "host;x-amz-content-sha256;x-amz-date";
    let canonical = format!(
        "PUT\n/{bucket}\n\nhost:{host}\nx-amz-content-sha256:{payload}\nx-amz-date:{stamp}\n\n{signed}\n{payload}"
    );
    let scope = format!("{day}/{}/s3/aws4_request", creds.region);
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
        hex(&Sha256::digest(canonical.as_bytes()))
    );
    let mut key = hmac(format!("AWS4{}", creds.secret).as_bytes(), &day);
    for part in [creds.region.as_str(), "s3", "aws4_request"] {
        key = hmac(&key, part);
    }
    let signature = hex(&hmac(&key, &to_sign));
    let response = reqwest::Client::new()
        .put(format!("{}/{bucket}", endpoint.trim_end_matches('/')))
        .header("x-amz-date", &stamp)
        .header("x-amz-content-sha256", &payload)
        .header(
            "authorization",
            format!(
                "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
                creds.key
            ),
        )
        .send()
        .await
        .map_err(|e| format!("could not reach the store at {endpoint}: {e}"))?;
    match response.status().as_u16() {
        200 | 409 => Ok(()),
        status => Err(format!(
            "creating bucket {bucket} answered {status}: {}",
            response.text().await.unwrap_or_default()
        )),
    }
}

/// Every object in `bucket` as `(key, size)`, listed straight from the store.
pub async fn list_objects(
    endpoint: &str,
    creds: &Creds,
    bucket: &str,
) -> Result<Vec<(String, u64)>, String> {
    use futures_util::TryStreamExt;
    use object_store::ObjectStore;
    let store = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_allow_http(true)
        .with_bucket_name(bucket)
        .with_region(&creds.region)
        .with_access_key_id(&creds.key)
        .with_secret_access_key(&creds.secret)
        .build()
        .map_err(|e| format!("could not set up the store client: {e}"))?;
    store
        .list(None)
        .map_ok(|meta| (meta.location.to_string(), meta.size))
        .try_collect()
        .await
        .map_err(|e| format!("could not list bucket {bucket}: {e}"))
}

/// A child process in its own process group, killed with the group when
/// dropped.
pub struct Proc {
    child: Child,
}

impl Proc {
    fn spawn(mut command: Command, log: &Path) -> Result<Proc, String> {
        use std::os::unix::process::CommandExt;
        let log = std::fs::File::create(log).map_err(|e| format!("could not open a log: {e}"))?;
        let child = command
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(|e| e.to_string())?)
            .stderr(log)
            .process_group(0)
            .spawn()
            .map_err(|e| format!("could not start {:?}: {e}", command.get_program()))?;
        Ok(Proc { child })
    }

    fn exited(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(Some(_)))
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        if !self.exited() {
            let group = format!("-{}", self.child.id());
            let _ = Command::new("kill").args(["-KILL", "--", &group]).status();
            let _ = self.child.wait();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Celld,
    Cello,
    Workerd,
    /// OpenOrange serving the Worker on the Rivet engine. `Spec::bin` is the
    /// engine; the `open-orange` command is in `Spec::env` as `OPENORANGE_BIN`.
    OpenOrange,
}

/// A runtime to measure: its row label, what it is, where its binary is and
/// the settings to add to its environment (`CELLD_*` names for celld).
#[derive(Clone, Debug)]
pub struct Spec {
    pub label: String,
    pub kind: Kind,
    pub bin: Option<String>,
    pub env: Vec<(String, String)>,
    /// How many nodes to start (celld only; the others run one).
    pub nodes: usize,
    /// The most rounds this runtime takes part in: the build under test and
    /// main run every round of each workload (`usize::MAX`), the runtimes
    /// shown for reference run once.
    pub max_rounds: usize,
}

/// A started runtime, stopped when dropped.
pub struct Running {
    /// The address of each node.
    pub publics: Vec<String>,
    /// Where to ask how many cells are dormant, with the bearer token to send.
    probes: Vec<(String, String)>,
    _nodes: Vec<Node>,
    _proc: Option<Proc>,
    _extra: Vec<Proc>,
}

impl Running {
    /// The number of cells the runtime reports dormant (evicted from memory),
    /// or `None` for a runtime that does not report it.
    pub async fn dormant(&self, client: &reqwest::Client) -> Result<Option<u64>, String> {
        if self.probes.is_empty() {
            return Ok(None);
        }
        let mut total = 0;
        for (url, token) in &self.probes {
            let body: serde_json::Value = client
                .get(format!("{url}/state"))
                .bearer_auth(token)
                .send()
                .await
                .map_err(|e| format!("/state: {e}"))?
                .json()
                .await
                .map_err(|e| format!("/state sent no JSON: {e}"))?;
            total += body["phases"]["dormant"]
                .as_u64()
                .ok_or_else(|| "/state has no phases.dormant count".to_owned())?;
        }
        Ok(Some(total))
    }
}

fn tail(path: &Path) -> String {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let lines: Vec<&str> = text.lines().rev().take(8).collect();
    lines.into_iter().rev().collect::<Vec<_>>().join(" / ")
}

#[allow(clippy::too_many_arguments)]
async fn deploy(
    bin: &str,
    fixture: &Path,
    bucket: &str,
    endpoint: &str,
    dir: &Path,
    env: &[(String, String)],
    region: &str,
    clear: bool,
) -> Result<(), String> {
    let mut command = tokio::process::Command::new(bin);
    command
        .arg("deploy")
        .arg(fixture)
        .args(["--bucket", &format!("s3://{bucket}")])
        .args(["--endpoint", endpoint])
        .args(["--region", region])
        .current_dir(dir)
        .envs(env.iter().map(|(k, v)| (k, v)))
        .kill_on_drop(true);
    if clear {
        command.env_clear();
        command.env("PATH", std::env::var("PATH").unwrap_or_default());
        command.envs(env.iter().map(|(k, v)| (k, v)));
    }
    let output = tokio::time::timeout(Duration::from_secs(120), command.output())
        .await
        .map_err(|_| "deploy took longer than 120 s".to_owned())?
        .map_err(|e| format!("could not run deploy: {e}"))?;
    if output.status.success() {
        return Ok(());
    }
    Err(format!(
        "deploy failed: {}",
        String::from_utf8_lossy(&output.stderr)
            .lines()
            .last()
            .unwrap_or("")
    ))
}

async fn ready(
    client: &reqwest::Client,
    urls: &[String],
    timeout: Duration,
    mut alive: impl FnMut() -> bool,
    log: &Path,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        if !alive() {
            return Err(format!("the runtime exited: {}", tail(log)));
        }
        let mut all = true;
        for url in urls {
            all &= client
                .get(url)
                .send()
                .await
                .is_ok_and(|r| r.status().is_success());
        }
        if all {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("not ready after {timeout:?}: {}", tail(log)));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Starts `spec` with the fixture deployed to `bucket`, talking to the store
/// through the proxy at `endpoint`, and waits until it serves the Worker.
#[allow(clippy::too_many_arguments)]
pub async fn launch(
    spec: &Spec,
    dir: &Path,
    fixture: &Path,
    bucket: &str,
    endpoint: &str,
    creds: &Creds,
    idle_s: u64,
    client: &reqwest::Client,
) -> Result<Running, String> {
    let bin = spec
        .bin
        .as_deref()
        .ok_or_else(|| "no binary was provided".to_owned())?;
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    let region = creds.region.as_str();
    let aws = [
        ("AWS_ACCESS_KEY_ID".to_owned(), creds.key.clone()),
        ("AWS_SECRET_ACCESS_KEY".to_owned(), creds.secret.clone()),
        ("AWS_REGION".to_owned(), creds.region.clone()),
        ("AWS_DEFAULT_REGION".to_owned(), creds.region.clone()),
        ("AWS_ENDPOINT_URL".to_owned(), endpoint.to_owned()),
    ];
    match spec.kind {
        Kind::Celld => {
            let mut env: Vec<(String, String)> = aws.to_vec();
            env.push((
                "CELLD_CONFIG_DIR".into(),
                dir.join("deploy-config").display().to_string(),
            ));
            deploy(bin, fixture, bucket, endpoint, dir, &env, region, false).await?;
            let mut node_env: Vec<(String, String)> = vec![
                ("CELLD_DURABILITY".into(), "bucket".into()),
                ("CELLD_IDLE_EVICT_S".into(), idle_s.to_string()),
            ];
            node_env.extend(spec.env.iter().cloned());
            let pairs: Vec<(&str, &str)> = node_env
                .iter()
                .chain(aws.iter())
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            let nodes: Vec<Node> = (0..spec.nodes.max(1))
                .map(|i| Node::spawn_bin(bin, dir, i, &format!("s3://{bucket}"), endpoint, &pairs))
                .collect();
            for node in &nodes {
                node.wait_ready(client).await;
            }
            Ok(Running {
                publics: nodes.iter().map(|n| n.public.clone()).collect(),
                probes: nodes
                    .iter()
                    .map(|n| (n.internal.clone(), OPERATOR_TOKEN.to_owned()))
                    .collect(),
                _nodes: nodes,
                _proc: None,
                _extra: Vec::new(),
            })
        }
        Kind::Cello => {
            let token = format!("{:032x}", rand::random::<u128>());
            let mut env: Vec<(String, String)> = aws.to_vec();
            env.extend([
                ("S3_ENDPOINT".into(), endpoint.to_owned()),
                ("CELLO_DURABILITY".into(), "bucket".into()),
                ("CELLO_DEPLOY_POLL_S".into(), "1".into()),
                ("CELLO_IDLE_EVICT_S".into(), idle_s.to_string()),
                ("CELLO_OPERATOR_TOKEN".into(), token.clone()),
                ("HOME".into(), dir.display().to_string()),
            ]);
            env.extend(spec.env.iter().cloned());
            let mut deploy_env = env.clone();
            deploy_env.extend([
                ("CELLO_NODE".into(), "bench".into()),
                (
                    "CELLO_WATCH".into(),
                    dir.join("watch").display().to_string(),
                ),
            ]);
            deploy(
                bin,
                fixture,
                bucket,
                endpoint,
                dir,
                &deploy_env,
                region,
                true,
            )
            .await?;
            let (public, internal) = (free_port(), free_port());
            let node_dir = dir.join("node-0");
            std::fs::create_dir_all(&node_dir).map_err(|e| e.to_string())?;
            let mut command = Command::new(bin);
            command
                .args([
                    "--bucket",
                    &format!("s3://{bucket}"),
                    "--endpoint",
                    endpoint,
                ])
                .args(["--region", region])
                .args(["--listen", &format!("127.0.0.1:{public}")])
                .args(["--internal-listen", &format!("127.0.0.1:{internal}")])
                .args(["--advertise", &format!("127.0.0.1:{internal}")])
                .env_clear()
                .env("PATH", std::env::var("PATH").unwrap_or_default())
                .envs(env.iter().map(|(k, v)| (k, v)))
                .env("CELLO_NODE", "bench-0")
                .env("CELLO_WATCH", &node_dir)
                .current_dir(&node_dir);
            let log = dir.join("node-0.log");
            let mut proc = Proc::spawn(command, &log)?;
            let url = format!("http://127.0.0.1:{public}/__ready");
            ready(
                client,
                &[url],
                Duration::from_secs(90),
                || !proc.exited(),
                &log,
            )
            .await?;
            Ok(Running {
                publics: vec![format!("http://127.0.0.1:{public}")],
                probes: vec![(format!("http://127.0.0.1:{internal}"), token)],
                _nodes: Vec::new(),
                _proc: Some(proc),
                _extra: Vec::new(),
            })
        }
        Kind::OpenOrange => {
            let orange = spec
                .env
                .iter()
                .find(|(k, _)| k == "OPENORANGE_BIN")
                .map(|(_, v)| v.clone())
                .ok_or("OPENORANGE_BIN was not provided")?;
            let engine_dir = dir.join("engine");
            let logs = engine_dir.join("logs");
            std::fs::create_dir_all(&logs).map_err(|e| e.to_string())?;
            let mut engine = Command::new(bin);
            engine
                .env_clear()
                .env("PATH", std::env::var("PATH").unwrap_or_default())
                .env("HOME", dir)
                .env("AWS_ALLOW_HTTP", "true")
                .env("RIVET__AUTH__INSECURE_ALLOW_UNAUTHENTICATED", "true")
                .env("RIVET__AUTH__ADMIN_TOKEN", "bench")
                .env("RIVET__OBJECT_STORAGE__PRIMARY__S3__BUCKET", bucket)
                .env("RIVET__OBJECT_STORAGE__PRIMARY__S3__ENDPOINT", endpoint)
                .env("RIVET__OBJECT_STORAGE__PRIMARY__S3__REGION", region)
                .env(
                    "RIVET__OBJECT_STORAGE__PRIMARY__S3__ACCESS_KEY_ID",
                    &creds.key,
                )
                .env(
                    "RIVET__OBJECT_STORAGE__PRIMARY__S3__SECRET_ACCESS_KEY",
                    &creds.secret,
                )
                .env("RIVET__OBJECT_STORAGE__PRIMARY__S3__PREFIX", "bench")
                .env("RIVET__STORAGE__AUTO_PROVISION_PARTITIONS", "1")
                .env("RIVET__STORAGE__BALANCING__ENABLED", "false")
                .env("RIVET__STORAGE__LOG_DIRECTORY", &logs)
                .env("RIVET__STORAGE__LOG_SHARD__MAX_DISK_BYTES", "1073741824")
                .env("RIVET__PEGBOARD__NODE_LOST_THRESHOLD", "7000")
                .envs(
                    spec.env
                        .iter()
                        .filter(|(k, _)| k.starts_with("RIVET__"))
                        .map(|(k, v)| (k, v)),
                )
                .current_dir(&engine_dir);
            let engine_log = dir.join("engine.log");
            let mut engine = Proc::spawn(engine, &engine_log)?;
            // The engine listens on its default port.
            let pool = "http://127.0.0.1:6420/pools/default?namespace=default";
            let deadline = Instant::now() + Duration::from_secs(90);
            loop {
                if engine.exited() {
                    return Err(format!("the engine exited: {}", tail(&engine_log)));
                }
                let made = client
                    .put(pool)
                    .json(&serde_json::json!({}))
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success());
                if made {
                    break;
                }
                if Instant::now() >= deadline {
                    return Err(format!("the engine was not ready: {}", tail(&engine_log)));
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            let project = dir.join("app");
            std::fs::create_dir_all(&project).map_err(|e| e.to_string())?;
            for file in ["index.js", "wrangler.jsonc"] {
                std::fs::copy(fixture.join(file), project.join(file)).map_err(|e| e.to_string())?;
            }
            let public = free_port();
            let mut serve = Command::new(&orange);
            serve
                .args(["serve", "-c", "wrangler.jsonc", "--ip", "127.0.0.1"])
                .args(["--port", &public.to_string()])
                .env_clear()
                .env("PATH", std::env::var("PATH").unwrap_or_default())
                .env("HOME", dir)
                .env("RIVET_ENDPOINT", "http://127.0.0.1:6420")
                .env("RIVET_NAMESPACE", "default")
                .current_dir(&project);
            let serve_log = dir.join("serve.log");
            let mut serve = Proc::spawn(serve, &serve_log)?;
            let url = format!("http://127.0.0.1:{public}/__ready");
            ready(
                client,
                &[url],
                Duration::from_secs(90),
                || !serve.exited(),
                &serve_log,
            )
            .await?;
            Ok(Running {
                publics: vec![format!("http://127.0.0.1:{public}")],
                probes: Vec::new(),
                _nodes: Vec::new(),
                _proc: Some(engine),
                _extra: vec![serve],
            })
        }
        Kind::Workerd => {
            let project = dir.join("app");
            std::fs::create_dir_all(&project).map_err(|e| e.to_string())?;
            for file in ["index.js", "wrangler.jsonc"] {
                std::fs::copy(fixture.join(file), project.join(file)).map_err(|e| e.to_string())?;
            }
            let (public, private) = (free_port(), free_port());
            let data = dir.join("data");
            std::fs::create_dir_all(dir.join("tmp")).map_err(|e| e.to_string())?;
            let mut command = Command::new(bin);
            command
                .args(["serve", "--experimental"])
                .arg(&project)
                .args(["--cluster-addr", &format!("127.0.0.1:{private}")])
                .args(["-s", &format!("http=127.0.0.1:{public}")])
                .arg("--data-dir")
                .arg(&data)
                .env_clear()
                .env("PATH", std::env::var("PATH").unwrap_or_default())
                .env("HOME", dir)
                .env("TMPDIR", dir.join("tmp"))
                .envs(aws.iter().map(|(k, v)| (k, v)))
                .env("WORKERD_CLUSTER_BUCKET", format!("s3://{bucket}"))
                .env(
                    "WORKERD_CLUSTER_KEY",
                    format!(
                        "{:032x}{:032x}",
                        rand::random::<u128>(),
                        rand::random::<u128>()
                    ),
                )
                .envs(spec.env.iter().map(|(k, v)| (k, v)))
                .current_dir(dir);
            let log = dir.join("node-0.log");
            let mut proc = Proc::spawn(command, &log)?;
            let urls = [
                format!("http://127.0.0.1:{private}/ready"),
                format!("http://127.0.0.1:{public}/__ready"),
            ];
            ready(
                client,
                &urls,
                Duration::from_secs(90),
                || !proc.exited(),
                &log,
            )
            .await?;
            Ok(Running {
                publics: vec![format!("http://127.0.0.1:{public}")],
                probes: Vec::new(),
                _nodes: Vec::new(),
                _proc: Some(proc),
                _extra: Vec::new(),
            })
        }
    }
}
