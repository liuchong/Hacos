use domain_proto::generated_api::{FilePreviewRequest, TurnRequest};
use hacos_cli::{
    DaemonTarget, HacosApiClient, auth_store_path, build_pairing_uri, discover_daemon_info,
    list_profiles, login_profile, logout_profile, render_qr_ascii,
};
use hacosd::{HacosdConfig, start_hacosd};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::process::Command;

#[test]
fn auth_store_and_pairing_qr_work_with_redacted_secrets() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let prof = login_profile(dir.path(), "OpenAI", Some("work"), "sk-1234567890abcdef")?;
    assert_eq!(prof.provider, "openai");
    assert_eq!(prof.label, "work");
    assert_eq!(prof.token_redacted, "sk-1...cdef");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(auth_store_path(dir.path()))?
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }

    let profiles = list_profiles(dir.path())?;
    assert_eq!(profiles.len(), 1);
    assert!(logout_profile(dir.path(), "openai", Some("work"))?);
    assert!(list_profiles(dir.path())?.is_empty());

    let uri = build_pairing_uri("https://hub.example.org/", Some("tok_999"));
    assert_eq!(
        uri,
        "hacos://pair?url=https%3A%2F%2Fhub.example.org&token=tok_999"
    );
    let qr = render_qr_ascii(&uri)?;
    assert!(qr.lines().count() >= 10);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hacos_cli_client_and_binary_talk_to_real_hacosd() -> anyhow::Result<()> {
    let tmp = TempDir::new()?;
    let data_dir = tmp.path().join("hacos-home");
    let work_dir = tmp.path().join("workspace");
    std::fs::create_dir_all(&work_dir)?;
    std::fs::write(work_dir.join("hello.rs"), "pub fn greet() {}\n")?;

    let app = start_hacosd(HacosdConfig {
        data_dir: data_dir.clone(),
        listen: "127.0.0.1:0".to_string(),
        token: Some("cli-e2e-token".to_string()),
        hub_url: None,
        hub_token: None,
    })
    .await?;

    let discovered = discover_daemon_info(&data_dir).expect("daemon.json present");
    assert_eq!(discovered.url, app.url);

    let client = HacosApiClient::from_data_dir(&data_dir).expect("from_data_dir");
    assert!(matches!(client.target, DaemonTarget::UnixSocket(_)));
    let health = client.health().await?;
    assert_eq!(health["status"], "ok");

    let created = client
        .create_session(
            Some(&work_dir.display().to_string()),
            Some("CLI Client Test"),
            "builder",
            "build",
        )
        .await?;
    let sid = created["id"].as_str().expect("session id").to_string();

    let detail = client
        .prompt_session(&TurnRequest {
            session_id: sid.clone(),
            prompt: "Inspect hello.rs".to_string(),
            model_id: None,
            provider_id: None,
            mode: Some("build".to_string()),
        })
        .await?;
    assert_eq!(detail["messages"].as_array().map(Vec::len), Some(2));

    let preview = client
        .read_preview(&FilePreviewRequest {
            workspace_root: work_dir.display().to_string(),
            target_path: "hello.rs".to_string(),
            offset: None,
            limit: None,
            mode: None,
        })
        .await?;
    assert_eq!(preview["kind"], "code");

    let models = client.uds_call("model", "list", json!({})).await?;
    assert_eq!(models["ok"], true);

    // Invoke compiled `hacos` binary against live hacosd
    let bin = env!("CARGO_BIN_EXE_hacos");
    let help_out = Command::new(bin).arg("--help").output().await?;
    assert!(help_out.status.success());
    let help_str = String::from_utf8_lossy(&help_out.stdout);
    assert!(help_str.contains("run") && help_str.contains("tui") && help_str.contains("pair"));

    let run_out = Command::new(bin)
        .args([
            "--url",
            &app.url,
            "--token",
            &app.token,
            "--json",
            "run",
            "smoke check",
        ])
        .output()
        .await?;
    assert!(
        run_out.status.success(),
        "hacos run failed: {}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&run_out.stdout)?;
    assert_eq!(parsed["messages"].as_array().map(Vec::len), Some(2));

    let pair_out = Command::new(bin)
        .args(["--url", &app.url, "--token", &app.token, "--json", "pair", "--remote"])
        .output()
        .await?;
    assert!(pair_out.status.success());
    let pair_json: Value = serde_json::from_slice(&pair_out.stdout)?;
    assert!(
        pair_json["uri"]
            .as_str()
            .unwrap_or("")
            .starts_with("hacos://pair?url=")
    );

    let aborted = client.abort_session(&sid).await?;
    assert_eq!(aborted["status"], "aborted");

    app.shutdown().await;
    Ok(())
}
