use axum::{
    Json,
    routing::{delete, post},
};
use tailsurf::protocol::rest::{CreateStreamRequest, CreateStreamResponse, StreamLinkCredential};

use super::*;

const OWNER_SECRET: &str = "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

#[tokio::test]
async fn view_only_requires_a_command_before_creating_a_session() {
    let output = run_tsf_with_origin(
        Url::parse("http://127.0.0.1:1").expect("test URL"),
        ["terminal", "--view-only"],
        None,
    )
    .await;
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stderr.contains("COMMAND"));
}

#[tokio::test]
async fn rejected_start_removes_the_session_without_announcing_links() {
    let server = terminal_server(true).await;
    let output = run_tsf_with_origin(
        server.origin,
        ["terminal", "--", env!("CARGO_BIN_EXE_tsf"), "--help"],
        None,
    )
    .await;
    assert!(!output.status.success());
    assert!(server.state.deleted.load(Ordering::SeqCst));
    assert!(output.stdout.is_empty(), "{}", output.stdout);
    assert!(!output.stderr.contains(TEST_STREAM_LINK));
    assert!(!output.stderr.contains(OWNER_SECRET));
}

#[cfg(unix)]
#[tokio::test]
async fn a_live_session_accepts_one_interrupt_as_soon_as_it_announces_links() {
    let server = terminal_server(false).await;
    let mut child = tsf_command(&server.origin)
        .args(["terminal", "--", "sleep", "10"])
        .stdout(Stdio::piped())
        .spawn()
        .expect("host terminal");
    let mut stdout = BufReader::new(child.stdout.take().expect("terminal stdout"));
    let mut output = String::new();
    timeout(Duration::from_secs(5), stdout.read_line(&mut output))
        .await
        .expect("host did not announce the session")
        .expect("read announcement");
    interrupt_process(child.id().expect("host PID")).await;
    assert_eq!(wait_for_tsf(&mut child).await.code(), Some(130));
    stdout
        .read_to_string(&mut output)
        .await
        .expect("read links");
    assert!(output.contains("#r="));
    assert!(output.contains("#rw="));
    assert!(!output.contains(OWNER_SECRET));
    assert!(!server.state.deleted.load(Ordering::SeqCst));
}

#[tokio::test]
async fn view_only_json_shares_only_the_observer_and_preserves_command_status() {
    let server = terminal_server(false).await;
    let output = run_tsf_with_origin(
        server.origin,
        [
            "terminal",
            "--json",
            "--view-only",
            "--",
            env!("CARGO_BIN_EXE_tsf"),
            "--invalid-option",
        ],
        None,
    )
    .await;
    assert_eq!(output.status.code(), Some(2), "{}", output.stderr);
    assert!(!server.state.controller_requested.load(Ordering::SeqCst));
    assert!(!output.stdout.contains(OWNER_SECRET));
    let info: serde_json::Value = serde_json::from_str(&output.stdout).expect("session JSON");
    assert_eq!(info["kind"], "terminal");
    assert_eq!(info["links"].as_array().expect("session links").len(), 1);
    let observer = &info["links"][0];
    assert_eq!(observer["link_id"], "observer");
    assert_eq!(observer["permissions"], "read");
    assert_eq!(
        observer["url"],
        format!("http://localhost:3000/t/{TEST_STREAM_ID}#r={TEST_STREAM_LINK}")
    );
}

#[tokio::test]
async fn public_terminal_separates_anonymous_observation_from_control() {
    let server = terminal_server(false).await;
    let output = run_tsf_with_origin(
        server.origin,
        [
            "terminal",
            "--public",
            "--json",
            "--",
            env!("CARGO_BIN_EXE_tsf"),
            "--help",
        ],
        None,
    )
    .await;
    assert!(output.status.success(), "{}", output.stderr);
    let info: serde_json::Value = serde_json::from_str(&output.stdout).expect("session JSON");
    assert_eq!(
        info["public_url"],
        format!("http://localhost:3000/t/{TEST_STREAM_ID}")
    );
    assert_eq!(info["links"].as_array().expect("session links").len(), 1);
    assert_eq!(info["links"][0]["link_id"], "controller");
    assert_eq!(info["links"][0]["permissions"], "read-write");
}

#[tokio::test]
async fn owner_can_opt_in_to_administer_a_public_view_only_session() {
    let server = terminal_server(false).await;
    let output = run_tsf_with_origin(
        server.origin,
        [
            "terminal",
            "--view-only",
            "--public",
            "--json",
            "--show-owner-link",
            "--",
            env!("CARGO_BIN_EXE_tsf"),
            "--help",
        ],
        None,
    )
    .await;
    assert!(output.status.success(), "{}", output.stderr);
    let info: serde_json::Value = serde_json::from_str(&output.stdout).expect("session JSON");
    assert_eq!(info["links"].as_array().expect("session links").len(), 1);
    assert_eq!(
        info["links"][0]["url"],
        format!("http://localhost:3000/t/{TEST_STREAM_ID}#o={OWNER_SECRET}")
    );
    assert_eq!(
        info["public_url"],
        format!("http://localhost:3000/t/{TEST_STREAM_ID}")
    );
}

#[derive(Default)]
struct TerminalState {
    reject_start: bool,
    controller_requested: AtomicBool,
    deleted: AtomicBool,
}

async fn terminal_server(reject_start: bool) -> TestServer<TerminalState> {
    let state = Arc::new(TerminalState {
        reject_start,
        ..Default::default()
    });
    let router = Router::new()
        .route("/api/v1/streams", post(create_terminal))
        .route(
            "/api/v1/streams/{id}",
            delete(|State(state): State<Arc<TerminalState>>| async move {
                state.deleted.store(true, Ordering::SeqCst);
                StatusCode::NO_CONTENT
            }),
        )
        .route(
            "/api/v1/streams/{id}/terminal/input/read",
            get(terminal_socket),
        )
        .route(
            "/api/v1/streams/{id}/terminal/output/write",
            get(terminal_socket),
        )
        .with_state(state.clone());
    TestServer::serve(state, router).await
}

async fn create_terminal(
    State(state): State<Arc<TerminalState>>,
    Json(request): Json<CreateStreamRequest>,
) -> Json<CreateStreamResponse> {
    let metadata = fake_stream_metadata(TEST_STREAM_ID, request.kind);
    let links = request
        .links
        .into_iter()
        .map(|link| {
            if link.permissions.allows_write() && !link.permissions.allows_owner() {
                state.controller_requested.store(true, Ordering::SeqCst);
            }
            StreamLinkCredential {
                link_id: link.link_id,
                permissions: link.permissions,
                secret: if link.permissions.allows_owner() {
                    OWNER_SECRET.parse().expect("owner secret")
                } else {
                    canonical_test_link_secret()
                },
            }
        })
        .collect();
    Json(CreateStreamResponse {
        stream_id: metadata.stream_id,
        kind: request.kind,
        title: request.title,
        visibility: request.visibility,
        created_at: metadata.created_at,
        expires_at: metadata.expires_at,
        web_origin: Url::parse("http://localhost:3000").expect("test web origin"),
        links,
    })
}

async fn terminal_socket(
    State(state): State<Arc<TerminalState>>,
    ws: WebSocketUpgrade,
) -> Response {
    ws.protocols([TSF_WEBSOCKET_PROTOCOL])
        .on_upgrade(move |mut socket| async move {
            let Some(Ok(Message::Binary(open))) = socket.recv().await else {
                return;
            };
            send_server_frame(&mut socket, ServerFrame::Ready(StreamKind::Terminal))
                .await
                .expect("send terminal ready");
            if matches!(
                ClientFrame::decode_bytes(open),
                Ok(ClientFrame::OpenRead { .. })
            ) {
                let metadata = fake_stream_metadata(TEST_STREAM_ID, StreamKind::Terminal);
                send_server_frame(&mut socket, ServerFrame::StreamMetadata(metadata))
                    .await
                    .expect("send terminal metadata");
                let _ = socket.recv().await;
                return;
            }
            while let Some(Ok(Message::Binary(append))) = socket.recv().await {
                let Ok(ClientFrame::AppendBatch(records)) = ClientFrame::decode_bytes(append)
                else {
                    return;
                };
                if state.reject_start {
                    socket
                        .send(Message::Close(Some(CloseFrame {
                            code: 1008,
                            reason: "sequence_mismatch".into(),
                        })))
                        .await
                        .expect("reject terminal start");
                    return;
                }
                let start = records.first().expect("first record").writer_seq_num;
                let end = records.last().expect("last record").writer_seq_num;
                send_test_ack(&mut socket, start, end)
                    .await
                    .expect("acknowledge output");
            }
        })
}
