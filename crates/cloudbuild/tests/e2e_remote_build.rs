use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::Command;

use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use cloudbuild::client::{RemoteExecRequest, RpcClient, run_remote_cargo, run_remote_exec};
use cloudbuild::config::HostConfig;
use cloudbuild::server::{ServeOptions, start_server};
use cloudbuild_protocol::{DigestFunction, RelPath, RunnerKind};

fn make_host(addr: SocketAddr, token: Option<&str>) -> HostConfig {
    HostConfig {
        url: format!("ws://{addr}"),
        token: token.map(str::to_owned),
        cf_access_client_id: None,
        cf_access_client_secret: None,
        target: None,
        image: None,
        instance: None,
    }
}

#[tokio::test]
async fn end_to_end_remote_test_build_incremental_and_auth() {
    let state_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();

    fs::create_dir_all(project_dir.path().join("src")).unwrap();
    fs::write(
        project_dir.path().join("Cargo.toml"),
        r#"[package]
name = "demo-app"
version = "0.1.0"
edition = "2024"
"#,
    )
    .unwrap();
    fs::write(
        project_dir.path().join("src/main.rs"),
        r#"fn greeting() -> &'static str { "hello-v1" }

fn main() {
    println!("{}", greeting());
}

#[cfg(test)]
mod tests {
    #[test]
    fn works() {
        assert_eq!(super::greeting(), "hello-v1");
    }
}
"#,
    )
    .unwrap();

    let server = start_server(ServeOptions {
        listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        state_dir: state_dir.path().to_path_buf(),
        token: Some("secret-token-123".to_owned()),
        allow_unauthenticated: false,
        docker_image: None,
        cloudflare_mode: false,
    })
    .await
    .unwrap();

    // 1. Fail-closed auth: bad/missing token must fail to connect.
    let bad_host = make_host(server.addr, Some("wrong-token"));
    assert!(RpcClient::connect(&bad_host, None).await.is_err());

    // 2. Valid token: host.info reports native runner & target triple.
    let host = make_host(server.addr, Some("secret-token-123"));
    let mut rpc = RpcClient::connect(&host, None).await.unwrap();
    let info = rpc.host_info().await.unwrap();
    assert_eq!(info.runner, RunnerKind::Native);
    assert!(!info.target_triple.is_empty());
    assert!(info.digest_functions.contains(&DigestFunction::Blake3));
    assert!(info.digest_functions.contains(&DigestFunction::Sha256));
    drop(rpc);

    // 3. First remote `cargo test` uploads both workspace files and passes.
    let test_run = run_remote_cargo(&host, project_dir.path(), vec!["test".to_owned()], false)
        .await
        .unwrap();
    assert_eq!(test_run.exit_code, 0);
    assert_eq!(test_run.uploaded_blobs, 2);
    assert!(test_run.fetched_artifacts.is_empty());

    // 4. Remote `cargo build` with no edits uploads 0 blobs and fetches executable binary.
    let build_run = run_remote_cargo(&host, project_dir.path(), vec!["build".to_owned()], true)
        .await
        .unwrap();
    assert_eq!(build_run.exit_code, 0);
    assert_eq!(build_run.uploaded_blobs, 0);
    assert!(
        build_run
            .fetched_artifacts
            .iter()
            .any(|p| p.as_str().contains("demo-app")),
        "expected demo-app binary in {:?}",
        build_run.fetched_artifacts
    );

    let bin_name = if cfg!(windows) {
        "demo-app.exe"
    } else {
        "demo-app"
    };
    let bin_path = project_dir.path().join("target/debug").join(bin_name);
    assert!(
        bin_path.is_file(),
        "expected fetched binary at {}",
        bin_path.display()
    );

    let out = Command::new(&bin_path).output().unwrap();
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "hello-v1");

    // 5. Edit 1 file -> incremental sync uploads only 1 blob and produces updated binary.
    fs::write(
        project_dir.path().join("src/main.rs"),
        r#"fn main() { println!("hello-v2"); }
"#,
    )
    .unwrap();
    let build_v2 = run_remote_cargo(&host, project_dir.path(), vec!["build".to_owned()], true)
        .await
        .unwrap();
    assert_eq!(build_v2.exit_code, 0);
    assert_eq!(build_v2.uploaded_blobs, 1);

    let out2 = Command::new(&bin_path).output().unwrap();
    assert!(out2.status.success());
    assert_eq!(String::from_utf8_lossy(&out2.stdout).trim(), "hello-v2");

    // 6. Tool-agnostic remote exec (e.g. Vite/Bun-style build writing `dist/`).
    let web_dir = tempfile::tempdir().unwrap();
    fs::write(web_dir.path().join("index.html"), "<h1>hi</h1>").unwrap();
    let generic = run_remote_exec(
        &host,
        web_dir.path(),
        RemoteExecRequest {
            program: "sh".to_owned(),
            args: vec![
                "-c".to_owned(),
                "mkdir -p dist && cp index.html dist/index.html".to_owned(),
            ],
            fetch_artifacts: true,
            preserve_dirs: vec![RelPath::parse("node_modules").unwrap()],
            artifact_dirs: vec![RelPath::parse("dist").unwrap()],
            constraints: Default::default(),
            capture_output: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(generic.exit_code, 0);
    assert_eq!(
        fs::read_to_string(web_dir.path().join("dist/index.html")).unwrap(),
        "<h1>hi</h1>"
    );

    server.shutdown().await.unwrap();
}

async fn http_roundtrip(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(tok) = token {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let header_end = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status_line = std::str::from_utf8(&resp[..header_end])
        .unwrap()
        .lines()
        .next()
        .unwrap();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, resp[header_end + 4..].to_vec())
}

#[tokio::test]
async fn bazel_http_cache_endpoints_verify_auth_and_sha256() {
    let state_dir = tempfile::tempdir().unwrap();
    let server = start_server(ServeOptions {
        listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        state_dir: state_dir.path().to_path_buf(),
        token: Some("tok-bazel".to_owned()),
        allow_unauthenticated: false,
        docker_image: None,
        cloudflare_mode: false,
    })
    .await
    .unwrap();

    let payload = b"cached-object-bytes";
    let digest_hex: String = Sha256::digest(payload)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let cas_path = format!("/cas/{digest_hex}");

    // Unauthenticated rejected.
    let (status, _) = http_roundtrip(server.addr, "PUT", &cas_path, None, payload).await;
    assert_eq!(status, 401);

    // Mismatched SHA-256 rejected.
    let bad_path = format!("/cas/{}", "0".repeat(64));
    let (status, _) =
        http_roundtrip(server.addr, "PUT", &bad_path, Some("tok-bazel"), payload).await;
    assert_eq!(status, 400);

    // Valid PUT + GET roundtrip.
    let (status, _) =
        http_roundtrip(server.addr, "PUT", &cas_path, Some("tok-bazel"), payload).await;
    assert_eq!(status, 200);
    let (status, body) =
        http_roundtrip(server.addr, "GET", &cas_path, Some("tok-bazel"), b"").await;
    assert_eq!(status, 200);
    assert_eq!(body, payload);

    // ActionCache PUT + GET roundtrip.
    let ac_path = format!("/ac/{digest_hex}");
    let (status, _) = http_roundtrip(
        server.addr,
        "PUT",
        &ac_path,
        Some("tok-bazel"),
        b"action-result",
    )
    .await;
    assert_eq!(status, 200);
    let (status, body) = http_roundtrip(server.addr, "GET", &ac_path, Some("tok-bazel"), b"").await;
    assert_eq!(status, 200);
    assert_eq!(body, b"action-result");

    server.shutdown().await.unwrap();
}
