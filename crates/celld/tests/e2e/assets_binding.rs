//! The assets binding serves the files of the script that holds it.

use super::harness::Server;

#[derive(serde::Deserialize)]
struct Asset {
    status: u16,
    text: String,
    name: Option<String>,
}

#[tokio::test]
async fn the_assets_binding_serves_the_scripts_own_files() {
    let server = Server::start("assets-binding", &[]).await;
    let asset: Asset = server.get_json("/").await;
    assert_eq!(asset.status, 200);
    assert_eq!(asset.text, "from the assets\n");
    // A header of the `_headers` file, which need not be ASCII.
    assert_eq!(asset.name.as_deref(), Some("café"));
}
