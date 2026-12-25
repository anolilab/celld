// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! A cell that an idle eviction left on this node, whose kept copy was damaged
//! while the node was down. The start that opens the copy fails. It must not
//! publish the copy as the newest durable image, and the cell must serve every
//! row from the bucket afterwards.

// The test edits a stopped server's state from the outside, so it is not part
// of the execution boundary that the disallowed-methods policy protects.
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use super::harness::{wait_until, Server};

const PAGE: usize = 4096;

fn files(directory: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            files(&path, found);
        } else {
            found.push(path);
        }
    }
}

/// The kept copies of the cells the node evicted.
fn kept_copies(project: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    files(&project.join(".celld/dev/runtime"), &mut found);
    found.retain(|path| path.to_string_lossy().ends_with("db.evicted"));
    found
}

/// Zero one page of each kept copy, as a power loss leaves a page that never
/// reached the disk. The header still reads, so the file opens, and the start
/// that reads the pages behind it fails.
fn zero_page(project: &Path, page: usize) {
    let copies = kept_copies(project);
    assert!(!copies.is_empty(), "the eviction kept no copy");
    for copy in copies {
        let mut bytes = std::fs::read(&copy).expect("read the kept copy");
        assert!(
            bytes.len() >= page * PAGE,
            "the kept copy has no page {page}"
        );
        bytes[(page - 1) * PAGE..page * PAGE].fill(0);
        std::fs::write(&copy, bytes).expect("damage the kept copy");
    }
}

/// Remove the clean-reload certificate and every cell's local files, so the
/// next start restores from the bucket alone.
fn forget_local_state(project: &Path) {
    let runtime = project.join(".celld/dev/runtime");
    let _ = std::fs::remove_file(runtime.join(".clean-reload.json"));
    for entry in std::fs::read_dir(&runtime)
        .expect("runtime directory")
        .flatten()
    {
        if entry.path().is_dir() {
            std::fs::remove_dir_all(entry.path()).expect("remove local cell state");
        }
    }
}

async fn damaged_kept_copy(page: usize) {
    let mut server = Server::start("dormant-rows", &[("CELLD_IDLE_EVICT_S", "1")]).await;
    for label in ["a", "b"] {
        assert_eq!(server.get_text(&format!("/add?label={label}")).await, "ok");
    }
    wait_until("an idle eviction", Duration::from_secs(60), || async {
        server
            .log_text()
            .contains("eviction_durability_barrier")
            .then_some(())
    })
    .await;
    // The kept copy is renamed into place after the eviction's last write.
    tokio::time::sleep(Duration::from_millis(500)).await;
    server
        .restart_after(|project| zero_page(project, page))
        .await;

    // The start that opens the damaged copy fails once. The next request is
    // served from the bucket, and nothing in a later request repeats the
    // failure.
    let client = reqwest::Client::new();
    let mut failures = 0;
    let rows = loop {
        let response = client
            .get(server.url("/list"))
            .timeout(Duration::from_secs(10))
            .send()
            .await;
        match response {
            Ok(response) if response.status().is_success() => {
                break response.text().await.expect("the rows")
            }
            _ => failures += 1,
        }
        assert!(
            failures <= 1,
            "the cell failed {failures} requests in a row"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    assert_eq!(rows, "a,b");

    // Nothing damaged was published: a node with no local state at all reads
    // both rows.
    server.restart_after(forget_local_state).await;
    assert_eq!(server.get_text("/list").await, "a,b");
}

/// The start fails with "cell storage open failed".
#[tokio::test]
async fn a_kept_copy_damaged_where_the_storage_opens_is_not_published() {
    damaged_kept_copy(7).await;
}

/// The start fails reading the actor's name.
#[tokio::test]
async fn a_kept_copy_damaged_where_the_name_is_read_is_not_published() {
    damaged_kept_copy(8).await;
}
