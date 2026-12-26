//! What a script can learn of the runtime's own names and functions gives it
//! nothing that belongs to another Worker.

use serde_json::Value;

use super::harness::Server;

/// The handles of a report that did something in the parent.
fn live(report: &Value) -> Vec<&Value> {
    report["got"]
        .as_array()
        .expect("a list")
        .iter()
        .filter(|got| got["ran"] == true || got["service"] == true)
        .collect()
}

/// A script sees the name of its own isolate at most, and no other isolate's
/// name follows from it.
#[tokio::test]
async fn the_name_of_an_isolate_says_nothing_about_its_neighbours() {
    let server = Server::start("private-names", &[]).await;
    let out: Value = server.get_json("/neighbour").await;
    assert_eq!(out["works"], true, "{out}");
    assert!(live(&out).is_empty(), "{out}");
    assert_ne!(out["own"], "guessed the others", "{out}");
}

/// A Worker that knows the name of another one's isolate, however it came to it,
/// and writes a message by hand with it gives the receiver nothing live.
#[tokio::test]
async fn a_name_that_a_worker_knows_gives_it_no_stub_of_another() {
    let server = Server::start("private-names", &[]).await;
    let out: Value = server.get_json("/guest").await;
    assert_eq!(out["works"], true, "{out}");
    assert!(
        out["got"].as_array().is_some_and(|got| got.len() > 1),
        "the message by hand did not arrive: {out}"
    );
    assert!(live(&out).is_empty(), "{out}");
}

/// The runtime's scripts are strict, so sloppy code that they call cannot read
/// the arguments of its callers, nor the callers themselves.
#[tokio::test]
async fn sloppy_code_cannot_see_who_called_it() {
    let server = Server::start("private-names", &[]).await;
    let out: Value = server.get_json("/sloppy").await;
    assert_eq!(out["bytes"], false, "the bytes of a key were seen: {out}");
    assert_eq!(out["callers"], Value::Array(vec![]), "{out}");
}

/// The object that holds the runtime's functions has no prototype, so an accessor
/// that a script puts on `Object.prototype` is never called with it.
#[tokio::test]
async fn an_accessor_of_a_script_is_not_handed_the_runtimes_functions() {
    let server = Server::start("private-names", &[]).await;
    let out: Value = server.get_json("/internals").await;
    assert_eq!(out["handed"], 0, "{out}");
    let loaded = out["loaded"].as_array().expect("a list");
    assert!(
        loaded.len() == 5 && loaded.iter().all(|kind| kind != "undefined"),
        "{out}"
    );
}
