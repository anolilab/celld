use std::collections::BTreeMap;

use super::harness::Server;

/// `tee()` bounds how far one branch may run ahead of the other: past 32 MiB
/// the branch nobody read fails loudly and the one being read keeps going.
/// The fixture runs each check in the isolate.
#[tokio::test]
async fn a_tee_branch_that_falls_32_mib_behind_fails_loudly() {
    let server = Server::start("js-tee-budget", &[]).await;
    let results: BTreeMap<String, String> = server.get_json("/").await;
    assert_eq!(
        results.len(),
        14,
        "the fixture ran a different set of checks: {results:#?}"
    );
    let failed: Vec<_> = results
        .iter()
        .filter(|(_, outcome)| *outcome != "ok")
        .collect();
    assert!(failed.is_empty(), "tee budget checks failed: {failed:#?}");
}
