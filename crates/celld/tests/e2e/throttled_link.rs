//! A TCP proxy that limits how many bytes a second cross it in each direction,
//! for the tests of what a slow link does to a request that has a timeout.
//!
//! The limit is the link's, not a connection's: requests in flight at once share
//! it, as they share an uplink. The proxy also keeps the request lines it saw.

// The proxy is part of a test harness, outside the execution boundary that the
// disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

/// The request lines seen, and how long the completion of an upload is held.
type Seen = (Arc<Mutex<Vec<String>>>, Arc<AtomicU64>);

/// One direction of the link.
struct Pacer {
    bytes_per_second: f64,
    free_at: Mutex<Instant>,
}

/// How far behind its rate a direction may catch up. A timer that fires late
/// otherwise costs the link the time it was late, for every chunk, and a link of
/// 4 Mbit/s carried 2.6 on macOS.
const CATCH_UP: Duration = Duration::from_millis(200);

impl Pacer {
    /// Wait until `bytes` more may cross.
    async fn pass(&self, bytes: usize) {
        let until = {
            let mut free_at = self.free_at.lock().unwrap();
            let now = Instant::now();
            let start = (*free_at).max(now.checked_sub(CATCH_UP).unwrap_or(now));
            *free_at = start + Duration::from_secs_f64(bytes as f64 / self.bytes_per_second);
            *free_at
        };
        tokio::time::sleep_until(until).await;
    }
}

pub struct ThrottledLink {
    address: String,
    lines: Arc<Mutex<Vec<String>>>,
    /// Milliseconds that the request that completes an upload is held back.
    completion_hold: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}

impl ThrottledLink {
    /// Listen on a port of its own and forward to `upstream` (`host:port`),
    /// letting `up` bytes a second go towards it and `down` come back.
    pub async fn start(upstream: &str, up: u64, down: u64) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        let lines = Arc::new(Mutex::new(Vec::new()));
        let pace = |rate: u64| {
            Arc::new(Pacer {
                bytes_per_second: rate as f64,
                free_at: Mutex::new(Instant::now()),
            })
        };
        let (up, down) = (pace(up), pace(down));
        let completion_hold = Arc::new(AtomicU64::new(0));
        let (upstream, seen) = (upstream.to_string(), lines.clone());
        let hold = completion_hold.clone();
        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (upstream, seen) = (upstream.clone(), seen.clone());
                let (up, down) = (up.clone(), down.clone());
                let hold = hold.clone();
                tokio::spawn(async move {
                    let Ok(server) = TcpStream::connect(&upstream).await else {
                        return;
                    };
                    let (client_read, client_write) = client.into_split();
                    let (server_read, server_write) = server.into_split();
                    let towards =
                        tokio::spawn(copy(client_read, server_write, up, Some((seen, hold))));
                    let back = tokio::spawn(copy(server_read, client_write, down, None));
                    let _ = tokio::join!(towards, back);
                });
            }
        });
        Self {
            address,
            lines,
            completion_hold,
            task,
        }
    }

    /// Hold back the request that completes a multipart upload for `hold`
    /// once it has been seen, which is when a signal reaches a deploy that is
    /// waiting for the store to complete it.
    pub fn hold_completion(&self, hold: Duration) {
        self.completion_hold
            .store(hold.as_millis() as u64, Ordering::SeqCst);
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// The request lines (`PUT /key?partNumber=1&uploadId=x HTTP/1.1`) seen so
    /// far, in order.
    pub fn requests(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }
}

impl Drop for ThrottledLink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn copy(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    pacer: Arc<Pacer>,
    lines: Option<Seen>,
) {
    let mut buffer = vec![0_u8; 8192];
    let mut text = Vec::new();
    while let Ok(read) = from.read(&mut buffer).await {
        if read == 0 {
            break;
        }
        pacer.pass(read).await;
        if let Some((lines, hold)) = &lines {
            text.extend_from_slice(&buffer[..read]);
            while let Some(end) = text.windows(2).position(|pair| pair == b"\r\n") {
                let line = String::from_utf8_lossy(&text[..end])
                    .trim_start_matches('\0')
                    .to_string();
                text.drain(..end + 2);
                if line.ends_with(" HTTP/1.1") {
                    let completes = line.starts_with("POST ") && line.contains("uploadId=");
                    lines.lock().unwrap().push(line);
                    let held = hold.load(Ordering::SeqCst);
                    if completes && held > 0 {
                        tokio::time::sleep(Duration::from_millis(held)).await;
                    }
                }
            }
            // A body has no line ends worth keeping.
            if text.len() > 64 * 1024 {
                text.clear();
            }
        }
        if to.write_all(&buffer[..read]).await.is_err() {
            break;
        }
    }
    let _ = to.shutdown().await;
}
