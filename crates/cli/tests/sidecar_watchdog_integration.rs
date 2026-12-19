//! End-to-end integration tests for SureMimi managed local sidecar hardening:
//! 1. 3-level zero-orphan process tree (`Test Parent -> SureMimi -> Python 3 Worker`):
//!    dropping parent stdin pipe triggers `--parent-stdin-watchdog`, cleanly exiting both
//!    `suremimi` and `python3 -m suremimi.worker` within `< 2000ms` with zero orphans.
//! 2. `SUREMIMI_GAN_TOKEN` environment fallback (no secret exposed in CLI args) +
//!    `--no-sim` empty `TagEngine` mode + clean watchdog exit `< 2000ms`.

use axum::extract::ws::{Message as AxumWsMsg, WebSocketUpgrade};
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use futures_util::StreamExt;
use reqwest::{Client, StatusCode};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::{ChildStderr, ChildStdout, Command};
use tokio::sync::oneshot;

const SUREMIMI_BIN: &str = env!("CARGO_BIN_EXE_suremimi");

struct TempWalDir {
    path: PathBuf,
}

impl TempWalDir {
    fn new(label: &str) -> Self {
        let unique = uuid::Uuid::new_v4().simple().to_string();
        let path = std::env::temp_dir().join(format!(
            "suremimi-sidecar-it-{label}-{}-{}",
            std::process::id(),
            &unique[..8]
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp WAL directory");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempWalDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn extract_bound_http_url(line: &str) -> Option<String> {
    if !line.contains("HTTP REST API") {
        return None;
    }
    let idx = line.find("http://127.0.0.1:")?;
    let candidate = line[idx..].split_whitespace().next()?;
    Some(candidate.trim_end_matches('/').to_string())
}

fn spawn_output_drainers(
    stdout: ChildStdout,
    stderr: ChildStderr,
) -> (
    oneshot::Receiver<String>,
    Arc<Mutex<Vec<String>>>,
    Arc<Mutex<Vec<String>>>,
    tokio::task::JoinHandle<()>,
    tokio::task::JoinHandle<()>,
) {
    let (url_tx, url_rx) = oneshot::channel::<String>();
    let stdout_lines = Arc::new(Mutex::new(Vec::<String>::new()));
    let stderr_lines = Arc::new(Mutex::new(Vec::<String>::new()));

    let out_buf = Arc::clone(&stdout_lines);
    let stdout_task = tokio::spawn(async move {
        let mut url_tx = Some(url_tx);
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if url_tx.is_some() {
                if let Some(url) = extract_bound_http_url(&line) {
                    if let Some(tx) = url_tx.take() {
                        let _ = tx.send(url);
                    }
                }
            }
            if let Ok(mut guard) = out_buf.lock() {
                guard.push(line);
            }
        }
    });

    let err_buf = Arc::clone(&stderr_lines);
    let stderr_task = tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if let Ok(mut guard) = err_buf.lock() {
                guard.push(line);
            }
        }
    });

    (url_rx, stdout_lines, stderr_lines, stdout_task, stderr_task)
}

#[cfg(unix)]
fn is_pid_alive(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        if Path::new(&format!("/proc/{pid}")).exists() {
            return true;
        }
    }
    std::process::Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

#[cfg(not(unix))]
fn is_pid_alive(pid: u32) -> bool {
    std::process::Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .map(|out| String::from_utf8_lossy(&out.stdout).contains(&pid.to_string()))
        .unwrap_or(false)
}

fn format_captured_logs(
    stdout_lines: &Arc<Mutex<Vec<String>>>,
    stderr_lines: &Arc<Mutex<Vec<String>>>,
) -> String {
    let out = stdout_lines
        .lock()
        .map(|g| g.join("\n"))
        .unwrap_or_default();
    let err = stderr_lines
        .lock()
        .map(|g| g.join("\n"))
        .unwrap_or_default();
    format!("--- stdout ---\n{out}\n--- stderr ---\n{err}")
}

#[tokio::test]
async fn parent_stdin_watchdog_exits_mimi_and_python_worker_on_pipe_eof() {
    let wal_dir = TempWalDir::new("watchdog_3level");

    let mut child = Command::new(SUREMIMI_BIN)
        .args([
            "serve",
            "--bind",
            "127.0.0.1:0",
            "--wal-dir",
            wal_dir.path().to_str().expect("utf-8 temp dir"),
            "--parent-stdin-watchdog",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn suremimi sidecar binary");

    let child_stdin = child.stdin.take().expect("piped stdin handle");
    let stdout = child.stdout.take().expect("piped stdout handle");
    let stderr = child.stderr.take().expect("piped stderr handle");
    let (url_rx, stdout_lines, stderr_lines, stdout_task, stderr_task) =
        spawn_output_drainers(stdout, stderr);

    let base_url = tokio::time::timeout(Duration::from_secs(10), url_rx)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for suremimi bound HTTP URL.\n{}",
                format_captured_logs(&stdout_lines, &stderr_lines)
            )
        })
        .unwrap_or_else(|_| {
            panic!(
                "suremimi stdout closed before emitting HTTP URL.\n{}",
                format_captured_logs(&stdout_lines, &stderr_lines)
            )
        });

    let http = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .expect("build reqwest client");

    // Wait until the managed Python 3 worker connects over /ws/v1/worker and reports its PID.
    let worker_deadline = Instant::now() + Duration::from_secs(12);
    let worker_pid: u32 = loop {
        if let Ok(resp) = http
            .get(format!("{base_url}/api/v1/scripts/worker/status"))
            .send()
            .await
        {
            if resp.status() == StatusCode::OK {
                if let Ok(body) = resp.json::<Value>().await {
                    let connected = body["connected"].as_bool().unwrap_or(false);
                    if connected {
                        if let Some(pid) = body["pid"].as_u64() {
                            break u32::try_from(pid).expect("valid worker pid");
                        }
                    }
                }
            }
        }
        assert!(
            Instant::now() < worker_deadline,
            "timed out waiting for Python sidecar worker to connect.\n{}",
            format_captured_logs(&stdout_lines, &stderr_lines)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    assert!(
        is_pid_alive(worker_pid),
        "expected managed Python worker pid={worker_pid} to be alive before stdin EOF"
    );

    // Simulate parent SureAugen sudden death (SIGKILL -9) by dropping ChildStdin without signaling!
    let dropped_at = Instant::now();
    drop(child_stdin);

    let exit_status = tokio::time::timeout(Duration::from_millis(2000), child.wait())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "suremimi failed to exit within 2000ms of parent stdin EOF.\n{}",
                format_captured_logs(&stdout_lines, &stderr_lines)
            )
        })
        .expect("child.wait succeeded");

    let mimi_exit_elapsed = dropped_at.elapsed();
    assert!(
        exit_status.success(),
        "expected suremimi clean exit(0) on stdin EOF, got {exit_status} after {:?}.\n{}",
        mimi_exit_elapsed,
        format_captured_logs(&stdout_lines, &stderr_lines)
    );
    assert!(
        mimi_exit_elapsed < Duration::from_millis(2000),
        "suremimi took too long to exit: {:?}",
        mimi_exit_elapsed
    );

    // Verify level-3 Python worker process is also dead & reaped within < 2000ms of stdin EOF.
    let worker_exit_deadline = dropped_at + Duration::from_millis(2000);
    while is_pid_alive(worker_pid) {
        assert!(
            Instant::now() < worker_exit_deadline,
            "Python worker pid={worker_pid} remained alive > 2000ms after parent stdin EOF (orphan leak!).\n{}",
            format_captured_logs(&stdout_lines, &stderr_lines)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = tokio::time::timeout(Duration::from_millis(500), stdout_task).await;
    let _ = tokio::time::timeout(Duration::from_millis(500), stderr_task).await;

    let captured_out = stdout_lines.lock().expect("stdout lock").join("\n");
    assert!(
        captured_out.contains("parent stdin EOF detected; shutting down SureMimi sidecar cleanly"),
        "expected watchdog tracing message in stdout.\n{}",
        format_captured_logs(&stdout_lines, &stderr_lines)
    );
}

#[derive(Debug)]
struct CapturedGanHandshake {
    header_x_gan_token: Option<String>,
    header_authorization: Option<String>,
    hello_payload: Value,
}

#[derive(Clone)]
struct MockAugenState {
    capture_tx: Arc<Mutex<Option<oneshot::Sender<CapturedGanHandshake>>>>,
}

async fn mock_augen_gan_ws(
    State(state): State<MockAugenState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let header_x_gan_token = headers
        .get("x-gan-token")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let header_authorization = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    ws.on_upgrade(move |mut socket| async move {
        while let Some(Ok(msg)) = socket.next().await {
            if let AxumWsMsg::Text(text) = msg {
                if let Ok(payload) = serde_json::from_str::<Value>(text.as_str()) {
                    if let Some(tx) = state.capture_tx.lock().ok().and_then(|mut g| g.take()) {
                        let _ = tx.send(CapturedGanHandshake {
                            header_x_gan_token,
                            header_authorization,
                            hello_payload: payload,
                        });
                    }
                    break;
                }
            }
        }
    })
}

#[tokio::test]
async fn gan_token_env_fallback_and_no_sim_mode() {
    let wal_dir = TempWalDir::new("gan_env_no_sim");

    // Start a tiny local mock SureAugen GAN WebSocket endpoint to verify SUREMIMI_GAN_TOKEN
    // flows through headers + gan_hello without passing `--gan-token` on the CLI.
    let (handshake_tx, handshake_rx) = oneshot::channel::<CapturedGanHandshake>();
    let mock_state = MockAugenState {
        capture_tx: Arc::new(Mutex::new(Some(handshake_tx))),
    };
    let mock_app = Router::new()
        .route("/ws/v1/gan/mimi", get(mock_augen_gan_ws))
        .with_state(mock_state);
    let mock_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock SureAugen listener");
    let mock_addr = mock_listener.local_addr().expect("mock local_addr");
    let mock_server = tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_app).await;
    });

    let mut child = Command::new(SUREMIMI_BIN)
        .args([
            "serve",
            "--bind",
            "127.0.0.1:0",
            "--wal-dir",
            wal_dir.path().to_str().expect("utf-8 temp dir"),
            "--augen-url",
            &format!("http://{mock_addr}"),
            "--no-sim",
            "--disable-python-worker",
            "--parent-stdin-watchdog",
        ])
        .env("SUREMIMI_GAN_TOKEN", "env-test-secret")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn suremimi in --no-sim mode");

    let child_stdin = child.stdin.take().expect("piped stdin handle");
    let stdout = child.stdout.take().expect("piped stdout handle");
    let stderr = child.stderr.take().expect("piped stderr handle");
    let (url_rx, stdout_lines, stderr_lines, stdout_task, stderr_task) =
        spawn_output_drainers(stdout, stderr);

    let base_url = tokio::time::timeout(Duration::from_secs(10), url_rx)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for suremimi bound HTTP URL.\n{}",
                format_captured_logs(&stdout_lines, &stderr_lines)
            )
        })
        .expect("received HTTP URL");

    let http = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .expect("build reqwest client");

    // 1. Verify `--no-sim` started an empty TagEngine (0 tags, 0 built-in simulator drivers).
    let tags_resp = http
        .get(format!("{base_url}/api/v1/tags"))
        .send()
        .await
        .expect("GET /api/v1/tags");
    assert_eq!(tags_resp.status(), StatusCode::OK);
    let tags_body: Value = tags_resp.json().await.expect("parse /api/v1/tags JSON");
    let tags = tags_body["tags"].as_array().expect("tags JSON array");
    assert_eq!(
        tags.len(),
        0,
        "expected 0 tags in --no-sim mode, got: {tags_body}"
    );

    let drivers_resp = http
        .get(format!("{base_url}/api/v1/drivers"))
        .send()
        .await
        .expect("GET /api/v1/drivers");
    assert_eq!(drivers_resp.status(), StatusCode::OK);
    let drivers_body: Value = drivers_resp
        .json()
        .await
        .expect("parse /api/v1/drivers JSON");
    let drivers = drivers_body["drivers"]
        .as_array()
        .expect("drivers JSON array");
    assert_eq!(
        drivers.len(),
        0,
        "expected 0 drivers in --no-sim mode, got: {drivers_body}"
    );

    // 2. Verify `SUREMIMI_GAN_TOKEN=env-test-secret` env fallback was used for the GAN handshake.
    let handshake = tokio::time::timeout(Duration::from_secs(5), handshake_rx)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for outbound GAN WS handshake.\n{}",
                format_captured_logs(&stdout_lines, &stderr_lines)
            )
        })
        .expect("received GAN handshake");
    assert_eq!(
        handshake.header_x_gan_token.as_deref(),
        Some("env-test-secret")
    );
    assert_eq!(
        handshake.header_authorization.as_deref(),
        Some("Bearer env-test-secret")
    );
    assert_eq!(handshake.hello_payload["type"].as_str(), Some("gan_hello"));
    assert_eq!(
        handshake.hello_payload["token"].as_str(),
        Some("env-test-secret")
    );
    assert_eq!(
        handshake.hello_payload["catalog"]
            .as_array()
            .map(Vec::len),
        Some(0)
    );

    // 3. Drop stdin pipe and confirm clean exit within < 2s.
    let dropped_at = Instant::now();
    drop(child_stdin);

    let exit_status = tokio::time::timeout(Duration::from_millis(2000), child.wait())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "suremimi failed to exit within 2000ms of parent stdin EOF.\n{}",
                format_captured_logs(&stdout_lines, &stderr_lines)
            )
        })
        .expect("child.wait succeeded");

    assert!(
        exit_status.success(),
        "expected clean exit(0) on stdin EOF, got {exit_status} after {:?}",
        dropped_at.elapsed()
    );
    assert!(
        dropped_at.elapsed() < Duration::from_millis(2000),
        "expected clean exit < 2000ms, got {:?}",
        dropped_at.elapsed()
    );

    mock_server.abort();
    let _ = tokio::time::timeout(Duration::from_millis(500), stdout_task).await;
    let _ = tokio::time::timeout(Duration::from_millis(500), stderr_task).await;
}
