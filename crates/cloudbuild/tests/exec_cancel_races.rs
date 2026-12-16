use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

use cloudbuild::server::{ServeOptions, start_server};
use cloudbuild_protocol::{
    ColorMode, ExecCancelParams, ExecPhase, ExecRunParams, ExecRunResult, ExecStateParams,
    JsonRpcMessage, JsonRpcRequest, RequestId, WorkspaceId, methods,
};

async fn connect_ws(
    addr: SocketAddr,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let url = format!("ws://{addr}/ws");
    let (ws, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    ws
}

fn make_exec_req(id: u64, ws_id: &str, cmd: &str) -> String {
    let req = JsonRpcRequest::new(
        id,
        methods::EXEC_RUN,
        ExecRunParams {
            workspace_id: WorkspaceId::parse(ws_id).unwrap(),
            program: "sh".to_owned(),
            args: vec!["-c".to_owned(), cmd.to_owned()],
            cwd_rel: None,
            env: BTreeMap::new(),
            color: ColorMode::Never,
            fetch_artifacts: false,
            artifact_dirs: Vec::new(),
        },
    )
    .unwrap();
    serde_json::to_string(&req).unwrap()
}

#[tokio::test]
async fn exec_cancel_sent_as_jsonrpc_request_cancels_running_build() {
    let state_dir = tempfile::tempdir().unwrap();
    let server = start_server(ServeOptions {
        listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        state_dir: state_dir.path().to_path_buf(),
        token: None,
        allow_unauthenticated: true,
        docker_image: None,
        cloudflare_mode: false,
    })
    .await
    .unwrap();

    let mut ws = connect_ws(server.addr).await;
    ws.send(Message::Text(
        make_exec_req(1, "ws-cancel-req", "sleep 30").into(),
    ))
    .await
    .unwrap();

    // Wait for build_id + Running phase.
    let mut build_id = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let frame = timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(txt) = frame
            && let Ok(JsonRpcMessage::Notification(n)) = JsonRpcMessage::parse_str(txt.as_str())
            && n.method == methods::EXEC_STATE
            && let Ok(p) = serde_json::from_value::<ExecStateParams>(n.params)
            && p.phase == ExecPhase::Running
        {
            build_id = Some(p.build_id);
            break;
        }
    }
    let build_id = build_id.expect("never saw ExecPhase::Running");

    // Send exec.cancel as a JSON-RPC REQUEST (with an id), matching JobHub's wire format.
    let cancel_req = JsonRpcRequest::new(
        99,
        methods::EXEC_CANCEL,
        ExecCancelParams {
            build_id: build_id.clone(),
        },
    )
    .unwrap();
    ws.send(Message::Text(
        serde_json::to_string(&cancel_req).unwrap().into(),
    ))
    .await
    .unwrap();

    let mut cancel_ack_ok = false;
    let mut exec_exit_code = None;
    let wait_res = timeout(Duration::from_secs(5), async {
        while let Some(Ok(frame)) = ws.next().await {
            if let Message::Text(txt) = frame
                && let Ok(JsonRpcMessage::Response(resp)) = JsonRpcMessage::parse_str(txt.as_str())
            {
                if resp.id == RequestId::Number(99) {
                    assert!(
                        resp.error.is_none(),
                        "exec.cancel request returned JSON-RPC error: {:?}",
                        resp.error
                    );
                    cancel_ack_ok = true;
                } else if resp.id == RequestId::Number(1) {
                    let res: ExecRunResult =
                        serde_json::from_value(resp.result.expect("missing result")).unwrap();
                    exec_exit_code = Some(res.exit_code);
                    break;
                }
            }
        }
    })
    .await;

    assert!(
        wait_res.is_ok(),
        "timed out waiting for cancelled build to exit"
    );
    assert!(
        cancel_ack_ok,
        "never received ok response for exec.cancel request"
    );
    assert_eq!(exec_exit_code, Some(130));
}

#[tokio::test]
async fn cancelling_or_disconnecting_queued_build_never_spawns_process() {
    let state_dir = tempfile::tempdir().unwrap();
    let marker_dir = tempfile::tempdir().unwrap();
    let b1_gate = marker_dir.path().join("release_b1");
    let b2_ran_marker = marker_dir.path().join("b2_ran");
    let b3_ran_marker = marker_dir.path().join("b3_ran");

    let server = start_server(ServeOptions {
        listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        state_dir: state_dir.path().to_path_buf(),
        token: None,
        allow_unauthenticated: true,
        docker_image: None,
        cloudflare_mode: false,
    })
    .await
    .unwrap();

    // 1. Start Build 1 holding workspace lock for `ws-queued` until b1_gate appears.
    let mut ws1 = connect_ws(server.addr).await;
    let b1_cmd = format!(
        "while [ ! -f '{}' ]; do sleep 0.05; done",
        b1_gate.display()
    );
    ws1.send(Message::Text(make_exec_req(1, "ws-queued", &b1_cmd).into()))
        .await
        .unwrap();
    loop {
        let frame = timeout(Duration::from_secs(3), ws1.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(txt) = frame
            && let Ok(JsonRpcMessage::Notification(n)) = JsonRpcMessage::parse_str(txt.as_str())
            && n.method == methods::EXEC_STATE
            && let Ok(p) = serde_json::from_value::<ExecStateParams>(n.params)
            && p.phase == ExecPhase::Running
        {
            break;
        }
    }

    // 2. Queue Build 2 on the same workspace and cancel it via exec.cancel while STILL queued.
    let mut ws2 = connect_ws(server.addr).await;
    let b2_cmd = format!("echo RAN > '{}'", b2_ran_marker.display());
    ws2.send(Message::Text(make_exec_req(2, "ws-queued", &b2_cmd).into()))
        .await
        .unwrap();
    let b2_id = loop {
        let frame = timeout(Duration::from_secs(3), ws2.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(txt) = frame
            && let Ok(JsonRpcMessage::Notification(n)) = JsonRpcMessage::parse_str(txt.as_str())
            && n.method == methods::EXEC_STATE
            && let Ok(p) = serde_json::from_value::<ExecStateParams>(n.params)
            && p.phase == ExecPhase::Queued
        {
            break p.build_id;
        }
    };
    let cancel_b2 = JsonRpcRequest::new(
        20,
        methods::EXEC_CANCEL,
        ExecCancelParams { build_id: b2_id },
    )
    .unwrap();
    ws2.send(Message::Text(
        serde_json::to_string(&cancel_b2).unwrap().into(),
    ))
    .await
    .unwrap();

    // Build 2 MUST immediately respond with exit_code=130 while Build 1 is STILL holding the lock!
    let b2_exit = timeout(Duration::from_secs(2), async {
        while let Some(Ok(frame)) = ws2.next().await {
            if let Message::Text(txt) = frame
                && let Ok(JsonRpcMessage::Response(resp)) = JsonRpcMessage::parse_str(txt.as_str())
                && resp.id == RequestId::Number(2)
            {
                let res: ExecRunResult =
                    serde_json::from_value(resp.result.expect("missing b2 result")).unwrap();
                return res.exit_code;
            }
        }
        panic!("ws2 closed without b2 result");
    })
    .await
    .expect("cancelled queued build hung waiting for workspace lock");
    assert_eq!(b2_exit, 130);

    // 3. Queue Build 3 on a third connection and immediately drop the WebSocket while queued.
    let mut ws3 = connect_ws(server.addr).await;
    let b3_cmd = format!("echo RAN > '{}'", b3_ran_marker.display());
    ws3.send(Message::Text(make_exec_req(3, "ws-queued", &b3_cmd).into()))
        .await
        .unwrap();
    loop {
        let frame = timeout(Duration::from_secs(3), ws3.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(txt) = frame
            && let Ok(JsonRpcMessage::Notification(n)) = JsonRpcMessage::parse_str(txt.as_str())
            && n.method == methods::EXEC_STATE
            && let Ok(p) = serde_json::from_value::<ExecStateParams>(n.params)
            && p.phase == ExecPhase::Queued
        {
            break;
        }
    }
    let _ = ws3.close(None).await;
    drop(ws3);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 4. Release Build 1 and wait for it to finish cleanly.
    std::fs::write(&b1_gate, b"go").unwrap();
    timeout(Duration::from_secs(5), async {
        while let Some(Ok(frame)) = ws1.next().await {
            if let Message::Text(txt) = frame
                && let Ok(JsonRpcMessage::Response(resp)) = JsonRpcMessage::parse_str(txt.as_str())
                && resp.id == RequestId::Number(1)
            {
                break;
            }
        }
    })
    .await
    .expect("b1 did not finish");

    // Give any buggy queued tasks time to execute if they erroneously spawned.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !b2_ran_marker.exists(),
        "cancelled queued build spawned a process after workspace lock released!"
    );
    assert!(
        !b3_ran_marker.exists(),
        "disconnected queued build spawned a process after workspace lock released!"
    );
}
