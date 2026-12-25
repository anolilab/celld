//! A facet is a cell of its own, in a loaded Worker's class or in a class its
//! parent exports without binding. What the host checks for a stub made in it,
//! and what it rolls back when the facet aborts, must work for both.

use super::harness::{client, Server};

async fn get(server: &Server, path: &str) -> (u16, String) {
    let response = client()
        .get(server.url(path))
        .send()
        .await
        .unwrap_or_else(|error| panic!("GET {path}: {error}"));
    let status = response.status().as_u16();
    (status, response.text().await.expect("body"))
}

const KINDS: [&str; 2] = ["loaded", "inner"];

#[tokio::test]
async fn a_stub_made_in_a_facet_works() {
    let server = Server::start("facet-stubs", &[]).await;
    for kind in KINDS {
        assert_eq!(
            get(&server, &format!("/f/{kind}/own")).await,
            (200, "own 1".to_string()),
            "{kind}: a stub made in the facet over its own state"
        );
    }
}

#[tokio::test]
async fn an_aborted_facet_rolls_back_its_open_transaction_and_keeps_the_next_write() {
    let mut server = Server::start("facet-stubs", &[]).await;
    for kind in KINDS {
        let (status, _) = get(&server, &format!("/f/{kind}/abort-tx")).await;
        assert_ne!(status, 200, "{kind}: the abort answers an error");
        // The replacement does not read what the aborted facet had not committed.
        assert_eq!(
            get(&server, &format!("/f/{kind}/left")).await,
            (200, "left undefined".to_string()),
            "{kind}: the open transaction was rolled back"
        );
        assert_eq!(
            get(&server, &format!("/f/{kind}/put")).await,
            (200, "put".to_string())
        );
    }
    server.restart().await;
    for kind in KINDS {
        assert_eq!(
            get(&server, &format!("/f/{kind}/get")).await,
            (200, "v kept".to_string()),
            "{kind}: an acknowledged write survives the restart"
        );
    }
}
