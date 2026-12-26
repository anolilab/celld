// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! `sub/index.html` is served at `sub/`. `/sub` and `/sub/index.html` redirect
//! to `/sub/`, so the directory index the redirect names must answer there.

use super::harness::Server;

fn no_redirects() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("build the client")
}

#[tokio::test]
async fn a_directory_index_answers_at_its_trailing_slash_url() {
    let server = Server::start("static-dir-index", &[]).await;
    let client = no_redirects();

    let answer = client.get(server.url("/sub/")).send().await.unwrap();
    assert_eq!(answer.status(), 200, "/sub/ serves the directory index");
    assert_eq!(answer.text().await.unwrap(), "<h1>sub</h1>\n");

    let answer = client.get(server.url("/")).send().await.unwrap();
    assert_eq!(answer.status(), 200);
    assert_eq!(answer.text().await.unwrap(), "<h1>root</h1>\n");

    for path in ["/sub", "/sub/index.html"] {
        let answer = client.get(server.url(path)).send().await.unwrap();
        assert_eq!(answer.status(), 307, "{path} redirects");
        assert_eq!(
            answer.headers()["location"],
            "/sub/",
            "{path} redirects to the directory"
        );
    }
}

/// A raw answer: the status, the `Location` if any, and the body. The path goes
/// out as written: an HTTP client resolves `.` and `..` itself.
async fn raw_get(server: &Server, path: &str) -> (u16, Option<String>, String) {
    let addr = server
        .url("/")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let mut stream = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let wire = format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    tokio::io::AsyncWriteExt::write_all(&mut stream, wire.as_bytes())
        .await
        .unwrap();
    let mut bytes = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut bytes)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").expect("a head");
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let location = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("location")
            .then(|| value.trim().to_string())
    });
    (status, location, body.to_string())
}

/// A path that is not spelled the way the asset is served is sent to the way it
/// is, and the `Location` writes it as `encodeURIComponent` does, as wrangler's
/// asset worker does.
#[tokio::test]
async fn a_redirect_names_the_path_encoded_and_a_misspelt_path_is_sent_there() {
    let server = Server::start("static-dir-index", &[]).await;
    for (path, location) in [
        ("/caf%C3%A9", "/caf%C3%A9/"),
        ("/a%20b", "/a%20b/"),
        ("/caf%c3%a9/", "/caf%C3%A9/"),
        ("/caf%C3%A9/index.html", "/caf%C3%A9/"),
        ("//", "/"),
        ("/sub//", "/sub/"),
        ("//sub//", "/sub/"),
        ("/sub//?x=1", "/sub/?x=1"),
    ] {
        let (status, found, _) = raw_get(&server, path).await;
        assert_eq!(status, 307, "{path} redirects");
        assert_eq!(found.as_deref(), Some(location), "{path}");
    }
    for (path, body) in [
        ("/caf%C3%A9/", "<h1>café</h1>\n"),
        ("/a%20b/", "<h1>space</h1>\n"),
    ] {
        let (status, _, found) = raw_get(&server, path).await;
        assert_eq!(status, 200, "{path}");
        assert_eq!(found, body, "{path}");
    }
}

/// A URL parser resolves dot segments before a Worker sees the path, so they
/// are not a spelling to redirect from: the asset is served.
#[tokio::test]
async fn dot_segments_are_resolved_as_a_url_does() {
    let server = Server::start("static-dir-index", &[]).await;
    for (path, body) in [
        ("/sub/./", "<h1>sub</h1>\n"),
        ("/sub/../", "<h1>root</h1>\n"),
        ("/sub/%2e%2e/", "<h1>root</h1>\n"),
        ("/sub/%2E/", "<h1>sub</h1>\n"),
        ("/other/../sub/", "<h1>sub</h1>\n"),
    ] {
        let (status, _, found) = raw_get(&server, path).await;
        assert_eq!(status, 200, "{path}");
        assert_eq!(found, body, "{path}");
    }
}

/// What no spelling makes an asset of goes to the Worker: a backslash, a control
/// byte, and a dot segment that only decoding would make.
#[tokio::test]
async fn a_path_that_names_no_asset_falls_through_to_the_worker() {
    let server = Server::start("static-dir-index", &[]).await;
    for path in ["/sub/%5c", "/sub/%09", "/sub/%2f..%2fsub/", "/sub/%00"] {
        let (status, _, body) = raw_get(&server, path).await;
        assert_eq!(status, 404, "{path} falls through to the Worker");
        assert_eq!(body, "worker", "{path}");
    }
}
