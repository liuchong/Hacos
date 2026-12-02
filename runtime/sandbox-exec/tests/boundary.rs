use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    time::Duration,
};

use agent_protocol::{SandboxMode, WorkspacePolicy};
use axum::{Router, http::HeaderMap, routing::get};
use patch_engine::{PatchDocument, apply_patch_in_root};
use reqwest::{Method, StatusCode, header::HeaderValue};
use sandbox_exec::{
    CommandRequest, CredentialEgressProxy, EgressError, EgressRoute, ExecPolicyEngine,
    LandlockDriver, SandboxExecutor, SandboxPolicy,
};

#[cfg(unix)]
#[test]
fn rejected_patch_does_not_write_siblings_or_symlink_target()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let workspace = fixture.path().join("workspace");
    let outside = fixture.path().join("outside");
    std::fs::create_dir(&workspace)?;
    std::fs::create_dir(&outside)?;
    std::fs::write(outside.join("fixture.txt"), "outside\n")?;
    std::os::unix::fs::symlink(&outside, workspace.join("linked"))?;
    std::os::unix::fs::symlink(outside.join("fixture.txt"), workspace.join("linked.txt"))?;

    assert!(
        PatchDocument::parse(
            "*** Begin Patch\n*** Add File: ../outside/fixture.txt\n+changed\n*** End Patch"
        )
        .is_err()
    );
    for target in ["linked/fixture.txt", "linked.txt"] {
        let document = PatchDocument::parse(&format!(
            "*** Begin Patch\n*** Add File: sibling.txt\n+inside\n*** Update File: {target}\n@@\n-outside\n+changed\n*** End Patch"
        ))?;
        assert!(apply_patch_in_root(&workspace, &document).is_err());
    }
    assert_eq!(
        std::fs::read_to_string(outside.join("fixture.txt"))?,
        "outside\n"
    );
    assert!(!workspace.join("sibling.txt").exists());
    Ok(())
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn subprocess_environment_and_workspace_permissions_are_enforced()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let workspace = fixture.path().join("workspace");
    std::fs::create_dir(&workspace)?;
    let outside = fixture.path().join("private-fixture.txt");
    std::fs::write(&outside, "private-example")?;
    let root = std::path::Path::new(std::path::MAIN_SEPARATOR_STR);
    let env = root.join("usr/bin/env");
    let cat = root.join("bin/cat");
    let policy = SandboxPolicy {
        workspace: WorkspacePolicy {
            root: workspace,
            sandbox: SandboxMode::ReadOnly,
            network_hosts: BTreeSet::new(),
        },
        timeout: Duration::from_secs(3),
        output_limit: 1024,
    };
    let rules = ExecPolicyEngine::default()
        .allow_command(&env, Vec::new())?
        .allow_command(&cat, Vec::new())?;
    let sandbox = SandboxExecutor::new(policy, rules, LandlockDriver::new(PathBuf::new()));
    let result = sandbox
        .run(CommandRequest {
            program: env,
            args: Vec::new(),
            env: BTreeMap::new(),
        })
        .await?;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let environment = String::from_utf8(result.stdout)?;
    let path = std::env::join_paths([root.join("usr/bin"), root.join("bin")])?;
    let path = format!("PATH={}", path.to_string_lossy());
    let expected = BTreeSet::from([path.as_str(), "TOOL_CREDENTIAL=host-managed"]);
    assert_eq!(environment.lines().collect::<BTreeSet<_>>(), expected);
    let result = sandbox
        .run(CommandRequest {
            program: cat,
            args: vec![outside.to_string_lossy().into_owned()],
            env: BTreeMap::new(),
        })
        .await?;
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    Ok(())
}

#[tokio::test]
async fn approved_egress_substitutes_host_credential_and_denies_other_hosts()
-> Result<(), Box<dyn std::error::Error>> {
    let server = Router::new().route(
        "/api/test",
        get(|headers: HeaderMap| async move {
            if headers
                .get("authorization")
                .is_some_and(|value| value == "Bearer local-fixture-value")
            {
                (StatusCode::OK, "accepted")
            } else {
                (StatusCode::UNAUTHORIZED, "missing grant")
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}/api/", listener.local_addr()?).parse()?;
    let listener = tokio::spawn(async move { axum::serve(listener, server).await });
    let route = EgressRoute::new(
        origin,
        Some(HeaderValue::from_static("Bearer local-fixture-value")),
    )?;
    let proxy = CredentialEgressProxy::new(
        BTreeMap::from([("service".into(), route)]),
        Duration::from_secs(2),
    )?;
    let allowed = BTreeSet::from(["127.0.0.1".into()]);
    let result = proxy
        .forward(&allowed, "service", Method::GET, "test", Vec::new())
        .await?;
    assert_eq!(result, (StatusCode::OK, b"accepted".to_vec()));
    assert_eq!(EgressError::Denied.status_code(), StatusCode::FORBIDDEN);
    assert!(matches!(
        proxy
            .forward(&BTreeSet::new(), "service", Method::GET, "test", Vec::new())
            .await,
        Err(EgressError::Denied)
    ));
    assert!(matches!(
        proxy
            .forward(
                &allowed,
                "service",
                Method::GET,
                "//other.example/test",
                Vec::new()
            )
            .await,
        Err(EgressError::Denied)
    ));
    listener.abort();
    let _ = listener.await;
    Ok(())
}
