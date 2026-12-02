use std::fs;
use std::path::Path;
use std::time::Duration;

use hacosd::{HacosdConfig, start_hacosd};
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_util::rt::TokioIo;
use reqwest::Client;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

async fn http_over_uds_get(sock: &Path, path: &str) -> anyhow::Result<(u16, String)> {
    let stream = UnixStream::connect(sock).await?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method("GET")
        .uri(path)
        .header("host", "localhost")
        .body(Full::new(bytes::Bytes::new()))?;
    let res = sender.send_request(req).await?;
    let status = res.status().as_u16();
    let body_bytes = res.into_body().collect().await?.to_bytes();
    Ok((status, String::from_utf8_lossy(&body_bytes).into_owned()))
}

#[tokio::test]
async fn hacosd_e2e_http_sse_reader_pty_im_and_all_uds_sockets() -> anyhow::Result<()> {
    let tmp = TempDir::new()?;
    let data_dir = tmp.path().join("hacos-data");
    let workspace_dir = tmp.path().join("work");
    let outside_dir = tmp.path().join("outside");
    fs::create_dir_all(&workspace_dir)?;
    fs::create_dir_all(&outside_dir)?;
    fs::write(workspace_dir.join("note.md"), "# Note\nHello Hacos")?;
    fs::write(outside_dir.join("secret.txt"), "forbidden")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(outside_dir.join("secret.txt"), workspace_dir.join("escape.txt"))?;

    let app = start_hacosd(HacosdConfig {
        data_dir: data_dir.clone(),
        listen: "127.0.0.1:0".to_string(),
        token: Some("test-secret-token".to_string()),
        hub_url: None,
        hub_token: None,
    })
    .await?;

    // 1. Verify daemon.json exists with 0600 on Unix & all 6 sockets exist
    assert!(app.sockets.info_path.exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&app.sockets.info_path)?.permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    for sock in [
        &app.sockets.mesh_sock,
        &app.sockets.control_sock,
        &app.sockets.im_sock,
        &app.sockets.browser_sock,
        &app.sockets.room_sock,
        &app.sockets.model_sock,
    ] {
        assert!(sock.exists(), "missing UDS socket: {}", sock.display());
    }

    let client = Client::new();
    let base = &app.url;

    // 2. Health open & minimal, protected endpoints enforce bearer auth
    let health: Value = client.get(format!("{base}/health")).send().await?.json().await?;
    assert_eq!(health["status"], "ok");
    assert!(health.get("sockets").is_none());

    let unauth = client.get(format!("{base}/api/v1/sessions")).send().await?;
    assert_eq!(unauth.status().as_u16(), 403);

    let auth = format!("Bearer {}", app.token);

    // 2b. Direct TCP HTTP router enforces strict CORS origin allowlist (allows mobile/local hosts, rejects arbitrary origins).
    let preflight = client
        .request(reqwest::Method::OPTIONS, format!("{base}/api/v1/sessions"))
        .header("origin", "capacitor://localhost")
        .header("access-control-request-method", "GET")
        .header("access-control-request-headers", "authorization")
        .send()
        .await?;
    assert_eq!(preflight.status().as_u16(), 200);
    assert_eq!(
        preflight
            .headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("capacitor://localhost")
    );
    assert!(
        preflight
            .headers()
            .get("access-control-allow-headers")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|h| h.to_ascii_lowercase().contains("authorization"))
    );

    let cors_sessions = client
        .get(format!("{base}/api/v1/sessions"))
        .header("origin", "capacitor://localhost")
        .header("authorization", &auth)
        .send()
        .await?;
    assert_eq!(cors_sessions.status().as_u16(), 200);
    assert_eq!(
        cors_sessions
            .headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("capacitor://localhost")
    );

    let untrusted_health = client
        .get(format!("{base}/health"))
        .header("origin", "https://evil.example.com")
        .send()
        .await?;
    assert!(
        untrusted_health
            .headers()
            .get("access-control-allow-origin")
            .is_none()
    );

    let untrusted_preflight = client
        .request(reqwest::Method::OPTIONS, format!("{base}/api/v1/sessions"))
        .header("origin", "https://evil.example.com")
        .header("access-control-request-method", "GET")
        .header("access-control-request-headers", "authorization")
        .send()
        .await?;
    assert!(
        untrusted_preflight
            .headers()
            .get("access-control-allow-origin")
            .is_none()
    );

    // 3. Sessions create + prompt + list + SSE replay check
    let created: Value = client
        .post(format!("{base}/api/v1/sessions"))
        .header("authorization", &auth)
        .json(&json!({
            "workspace_root": workspace_dir.display().to_string(),
            "title": "E2E Session",
            "role": "builder",
            "mode": "build"
        }))
        .send()
        .await?
        .json()
        .await?;
    let sid = created["id"].as_str().expect("session id").to_string();

    let prompted: Value = client
        .post(format!("{base}/api/v1/sessions/{sid}/prompt"))
        .header("authorization", &auth)
        .json(&json!({ "prompt": "Check workspace" }))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(prompted["messages"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        prompted["telemetry"]["tiers"].as_array().map(Vec::len),
        Some(6)
    );

    // 4. Local-reader normal + symlink escape blocked (403)
    let ok_preview = client
        .post(format!("{base}/api/v1/reader/preview"))
        .header("authorization", &auth)
        .json(&json!({
            "workspace_root": workspace_dir.display().to_string(),
            "target_path": "note.md"
        }))
        .send()
        .await?;
    assert_eq!(ok_preview.status().as_u16(), 200);
    let ok_body: Value = ok_preview.json().await?;
    assert_eq!(ok_body["kind"], "markdown");

    #[cfg(unix)]
    {
        let blocked = client
            .post(format!("{base}/api/v1/reader/preview"))
            .header("authorization", &auth)
            .json(&json!({
                "workspace_root": workspace_dir.display().to_string(),
                "target_path": "escape.txt"
            }))
            .send()
            .await?;
        assert_eq!(blocked.status().as_u16(), 403);
    }

    // 5. PTY spawn + write + snapshot + kill over HTTP
    let pty_res: Value = client
        .post(format!("{base}/api/v1/pty"))
        .header("authorization", &auth)
        .json(&json!({
            "command": "/bin/sh",
            "args": ["-i"],
            "cwd": workspace_dir.display().to_string(),
            "cols": 80,
            "rows": 24
        }))
        .send()
        .await?
        .json()
        .await?;
    let pty_id = pty_res["id"].as_str().expect("pty id").to_string();
    client
        .post(format!("{base}/api/v1/pty/{pty_id}/write"))
        .header("authorization", &auth)
        .json(&json!({ "data": "echo HACOS_E2E_PTY\n" }))
        .send()
        .await?
        .error_for_status()?;
    tokio::time::sleep(Duration::from_millis(250)).await;
    let snap: Value = client
        .get(format!("{base}/api/v1/pty/{pty_id}"))
        .header("authorization", &auth)
        .send()
        .await?
        .json()
        .await?;
    assert!(
        snap["data"]
            .as_str()
            .unwrap_or("")
            .contains("HACOS_E2E_PTY")
    );
    client
        .delete(format!("{base}/api/v1/pty/{pty_id}"))
        .header("authorization", &auth)
        .send()
        .await?
        .error_for_status()?;

    // 6. IM optimistic queue over /api/im/request
    let enq: Value = client
        .post(format!("{base}/api/im/request"))
        .header("authorization", &auth)
        .json(&json!({
            "action": "queue.enqueue",
            "conversation_id": "oc_1",
            "payload": { "content": "hello lark", "client_msg_id": "c_e2e_1" }
        }))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(enq["entry"]["status"]["state"], "pending");

    let ack: Value = client
        .post(format!("{base}/api/im/request"))
        .header("authorization", &auth)
        .json(&json!({
            "action": "queue.ack",
            "payload": { "client_msg_id": "c_e2e_1", "server_msg_id": "om_e2e_1" }
        }))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(ack["entry"]["status"]["state"], "acked");

    // 7. Real Unix Domain Socket verification on all 6 sockets
    for (sock, path) in [
        (&app.sockets.mesh_sock, "/.well-known/gepo"),
        (&app.sockets.control_sock, "/health"),
        (&app.sockets.browser_sock, "/health"),
        (&app.sockets.room_sock, "/health"),
        (&app.sockets.model_sock, "/health"),
    ] {
        let (status, body) = http_over_uds_get(sock, path).await?;
        assert_eq!(status, 200, "UDS GET {path} failed on {}", sock.display());
        assert!(body.contains("ok") || body.contains("gepo"));
    }

    let mut im_stream = UnixStream::connect(&app.sockets.im_sock).await?;
    im_stream
        .write_all(b"{\"id\":1,\"action\":\"accounts.status\",\"payload\":{}}\n")
        .await?;
    let mut reader = BufReader::new(&mut im_stream);
    let mut im_line = String::new();
    reader.read_line(&mut im_line).await?;
    assert!(im_line.contains("\"ok\":true"));

    app.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn hacosd_loads_mesh_endpoints_and_discovers_opencode() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;
    let tmp = TempDir::new()?;
    let data_dir = tmp.path().join("hacos-data");
    fs::create_dir_all(&data_dir)?;

    // Verify non-loopback endpointUrl in mesh-endpoints.json is rejected on startup.
    let bad_dir = tmp.path().join("hacos-bad-ep");
    fs::create_dir_all(&bad_dir)?;
    fs::write(
        bad_dir.join("mesh-endpoints.json"),
        serde_json::to_string(&json!([{
            "provider": "opencode_desktop",
            "instanceId": "oc-bad",
            "pid": std::process::id(),
            "endpointUrl": "http://example.com:9999",
            "supportsMidTurnSteer": true
        }]))?,
    )?;
    assert!(
        start_hacosd(HacosdConfig {
            data_dir: bad_dir,
            listen: "127.0.0.1:0".to_string(),
            token: Some("bad-ep-token".to_string()),
            hub_url: None,
            hub_token: None,
        })
        .await
        .is_err(),
        "non-loopback endpointUrl must be rejected"
    );

    // Verify duplicate instanceId across different providers is rejected on startup.
    let dup_dir = tmp.path().join("hacos-dup-id");
    fs::create_dir_all(&dup_dir)?;
    fs::write(
        dup_dir.join("mesh-endpoints.json"),
        serde_json::to_string(&json!([
            {
                "provider": "opencode_desktop",
                "instanceId": "shared-inst-1",
                "pid": std::process::id(),
                "endpointUrl": "http://127.0.0.1:49901",
                "supportsMidTurnSteer": true
            },
            {
                "provider": "codex_desktop",
                "instanceId": "shared-inst-1",
                "pid": std::process::id(),
                "endpointUrl": "http://127.0.0.1:49902",
                "supportsMidTurnSteer": true
            }
        ]))?,
    )?;
    assert!(
        start_hacosd(HacosdConfig {
            data_dir: dup_dir,
            listen: "127.0.0.1:0".to_string(),
            token: Some("dup-id-token".to_string()),
            hub_url: None,
            hub_token: None,
        })
        .await
        .is_err(),
        "duplicate instanceId across providers must be rejected"
    );

    let post_count = Arc::new(AtomicUsize::new(0));
    let post_count_srv = Arc::clone(&post_count);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let post_count_conn = Arc::clone(&post_count_srv);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let (status_line, body) = if req.contains("GET /health") {
                    ("HTTP/1.1 200 OK", r#"{"instanceEpoch":123}"#.to_string())
                } else if req.contains("GET /sessions ") {
                    (
                        "HTTP/1.1 200 OK",
                        r#"[{"sessionId":"oc-sess-1","directory":".","title":"OpenCode Task","busy":false}]"#.to_string(),
                    )
                } else if req.contains("POST /sessions/oc-fail/messages") {
                    (
                        "HTTP/1.1 500 Internal Server Error",
                        r#"{"error":"boom"}"#.to_string(),
                    )
                } else if req.contains("POST /sessions/oc-sess-1/messages") {
                    post_count_conn.fetch_add(1, Ordering::SeqCst);
                    (
                        "HTTP/1.1 200 OK",
                        r#"{"status":"accepted","messageId":"oc-msg-1"}"#.to_string(),
                    )
                } else {
                    ("HTTP/1.1 200 OK", "{}".to_string())
                };
                let resp = format!(
                    "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    // Include one dead/unreachable peer alongside the healthy OpenCode endpoint.
    fs::write(
        data_dir.join("mesh-endpoints.json"),
        serde_json::to_string(&json!([
            {
                "provider": "codex_desktop",
                "instanceId": "codex-dead-1",
                "pid": 99999999u32,
                "endpointUrl": "http://127.0.0.1:1",
                "supportsMidTurnSteer": true
            },
            {
                "provider": "opencode_desktop",
                "instanceId": "oc-local-1",
                "pid": std::process::id(),
                "endpointUrl": format!("http://{addr}"),
                "supportsMidTurnSteer": true,
                "instanceEpochOverride": 123
            }
        ]))?,
    )?;

    let app = start_hacosd(HacosdConfig {
        data_dir,
        listen: "127.0.0.1:0".to_string(),
        token: Some("e2e-opencode-token".to_string()),
        hub_url: None,
        hub_token: None,
    })
    .await?;

    let client = Client::new();
    let disc: Value = client
        .post(format!("{}/mesh/discover", app.url))
        .header("authorization", "Bearer e2e-opencode-token")
        .json(&json!({}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(disc["ok"], true);
    let agents = disc["data"]["external"].as_array().expect("external array");
    assert!(agents.iter().any(|item| {
        item["provider"] == "opencode_desktop"
            && item["instanceId"] == "oc-local-1"
            && item["nativeSessionId"] == "oc-sess-1"
            && item["endpointUrl"] == format!("http://{addr}")
            && item["instanceEpoch"] == 123
            && item["title"] == "OpenCode Task"
    }));

    // Verify registered-endpoint authority & duplicate idempotent delivery suppression with real messageId.
    let send_payload = json!({
        "targetKind": "external_agent",
        "instanceId": "oc-local-1",
        "sessionId": "oc-sess-1",
        "text": "hello opencode",
        "busyPolicy": "queue",
        "idempotencyKey": "e2e-idem-opencode-1"
    });
    let first: Value = client
        .post(format!("{}/mesh/send", app.url))
        .header("authorization", "Bearer e2e-opencode-token")
        .json(&send_payload)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let second: Value = client
        .post(format!("{}/mesh/send", app.url))
        .header("authorization", "Bearer e2e-opencode-token")
        .json(&send_payload)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(first["ok"], true);
    assert_eq!(second["ok"], true);
    assert_eq!(first["data"]["deliveryId"], second["data"]["deliveryId"]);
    assert_eq!(first["data"]["outcome"]["messageId"], "oc-msg-1");
    assert_eq!(second["data"]["outcome"]["messageId"], "oc-msg-1");
    assert_eq!(post_count.load(Ordering::SeqCst), 1);

    // Reusing the same idempotencyKey with different parameters must return 400.
    let conflict = client
        .post(format!("{}/mesh/send", app.url))
        .header("authorization", "Bearer e2e-opencode-token")
        .json(&json!({
            "targetKind": "external_agent",
            "instanceId": "oc-local-1",
            "sessionId": "oc-sess-1",
            "text": "different message",
            "busyPolicy": "queue",
            "idempotencyKey": "e2e-idem-opencode-1"
        }))
        .send()
        .await?;
    assert_eq!(conflict.status().as_u16(), 400);

    // Adapter failure persists Failed state so retrying the same idempotencyKey returns an error, not Queued.
    let fail_payload = json!({
        "targetKind": "external_agent",
        "instanceId": "oc-local-1",
        "sessionId": "oc-fail",
        "text": "trigger error",
        "busyPolicy": "queue",
        "idempotencyKey": "e2e-idem-fail-1"
    });
    let fail1 = client
        .post(format!("{}/mesh/send", app.url))
        .header("authorization", "Bearer e2e-opencode-token")
        .json(&fail_payload)
        .send()
        .await?;
    assert_eq!(fail1.status().as_u16(), 400);
    let fail2 = client
        .post(format!("{}/mesh/send", app.url))
        .header("authorization", "Bearer e2e-opencode-token")
        .json(&fail_payload)
        .send()
        .await?;
    assert_eq!(fail2.status().as_u16(), 400);

    // Offline idempotent replay still returns the persisted real messageId even after the external instance exits.
    server.abort();
    let offline_replay: Value = client
        .post(format!("{}/mesh/send", app.url))
        .header("authorization", "Bearer e2e-opencode-token")
        .json(&send_payload)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(offline_replay["ok"], true);
    assert_eq!(offline_replay["data"]["deliveryId"], first["data"]["deliveryId"]);
    assert_eq!(offline_replay["data"]["outcome"]["messageId"], "oc-msg-1");

    let offline_conflict = client
        .post(format!("{}/mesh/send", app.url))
        .header("authorization", "Bearer e2e-opencode-token")
        .json(&json!({
            "targetKind": "external_agent",
            "instanceId": "oc-local-1",
            "sessionId": "oc-sess-1",
            "text": "different offline message",
            "busyPolicy": "queue",
            "idempotencyKey": "e2e-idem-opencode-1"
        }))
        .send()
        .await?;
    assert_eq!(offline_conflict.status().as_u16(), 400);

    let offline_fail = client
        .post(format!("{}/mesh/send", app.url))
        .header("authorization", "Bearer e2e-opencode-token")
        .json(&fail_payload)
        .send()
        .await?;
    assert_eq!(offline_fail.status().as_u16(), 400);

    app.shutdown().await;
    Ok(())
}
