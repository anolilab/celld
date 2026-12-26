//! A value revives only the stubs that its sender put in. Another Worker (a
//! loaded one, a service) can change what its own isolate writes into a message,
//! the list of markers included, and a script can build objects of any shape, so
//! a marker that is not the sender's own, or a list that cannot be read, never
//! gives a live stub, a Durable Object or a disposer.

use serde_json::Value;

use super::harness::Server;

fn text(value: &Value) -> String {
    value.to_string()
}

#[tokio::test]
async fn nothing_a_script_writes_becomes_a_live_stub_or_runs_a_disposer() {
    let server = Server::start("forged-markers", &[]).await;
    let out: Value = server.get_json("/").await;
    let object = out.as_object().expect("a report");
    for (name, value) in object {
        let shown = text(value);
        assert!(
            !shown.contains("LIVE"),
            "{name} gave a live handle: {shown}"
        );
        assert!(
            !shown.contains("hi from the parent's object"),
            "{name} reached the parent's object: {shown}"
        );
        assert!(
            !shown.contains("\"parentTargetsRun\":1")
                && !shown.contains("\"parentTargetsRun\":2")
                && !shown.contains("\"parentTargetsRun\":3"),
            "{name} ran a disposer of the parent: {shown}"
        );
    }
    // A Worker's object is data, whatever it lists.
    let plain = text(&out["child, plain"]);
    assert!(plain.contains("\"room\":\"data "), "{plain}");
    assert!(plain.contains("\"parentTargetsRun\":0"), "{plain}");
    // A list that cannot be read refuses the message.
    for name in [
        "child, list damaged",
        "child calls the parent, list damaged",
    ] {
        let shown = text(&out[name]);
        assert!(shown.contains("ERR"), "{name} was not refused: {shown}");
    }
    assert!(
        text(&out["child, list damaged"]).contains("DataCloneError"),
        "{}",
        out["child, list damaged"]
    );
    // A marker that is not the sender's, in a message, a row, or a queue body.
    for name in [
        "instance", "borrowed", "hdr", "syncKv", "list", "many", "txn",
    ] {
        let shown = text(&out["storage"][name]);
        assert!(shown.contains("data "), "storage {name}: {shown}");
    }
}

#[tokio::test]
async fn a_queue_body_that_spells_a_marker_is_data_to_its_consumer() {
    let server = Server::start("forged-markers", &[]).await;
    let _: Value = server.get_json("/").await;
    let got = super::harness::wait_until(
        "the consumer to see the messages",
        std::time::Duration::from_secs(20),
        || async {
            let got: Value = server.get_json("/got").await;
            (got.as_array().is_some_and(|rows| !rows.is_empty())).then_some(got)
        },
    )
    .await;
    for row in got.as_array().unwrap() {
        let kind = row[0].as_str().unwrap_or_default();
        assert!(kind.starts_with("data "), "{row}");
    }
}
