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

/// The path goes out as written: an HTTP client resolves `.` and `..` itself.
async fn raw_get(server: &Server, path: &str) -> (u16, String) {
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
    (status, body.to_string())
}

#[tokio::test]
async fn a_path_with_an_empty_or_dot_segment_is_not_served() {
    let server = Server::start("static-dir-index", &[]).await;
    for path in ["/sub//", "/sub/../", "/sub/./", "/sub/%2e%2e/", "//"] {
        let (status, body) = raw_get(&server, path).await;
        assert_eq!(status, 404, "{path} falls through to the Worker");
        assert_eq!(body, "worker", "{path}");
    }
}
