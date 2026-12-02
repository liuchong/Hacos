use std::{fs, os::unix::fs::PermissionsExt, time::Duration};

use edge_adapters::{EdgeAdapterError, EdgeAdapterRunner, EdgeToolKind};

fn write_stub(dir: &std::path::Path, name: &str, body: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    fs::write(&path, body).expect("write script stub");
    let mut perms = fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&path, perms).expect("chmod");
    path
}

#[tokio::test]
async fn edge_adapter_handles_success_failure_timeout_and_missing_binary() {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("tempdir");

    let ok_stub = write_stub(
        temp.path(),
        "ok-ffmpeg.sh",
        "#!/bin/sh\nprintf '{\"duration\":12}'\nexit 0\n",
    );
    let fail_stub = write_stub(
        temp.path(),
        "fail-ytdlp.sh",
        "#!/bin/sh\necho 'network forbidden' >&2\nexit 2\n",
    );
    let slow_stub = write_stub(
        temp.path(),
        "slow-soffice.sh",
        "#!/bin/sh\nexec sleep 5\n",
    );

    let runner = EdgeAdapterRunner::default()
        .with_override(EdgeToolKind::Ffmpeg, &ok_stub)
        .with_override(EdgeToolKind::YtDlp, &fail_stub)
        .with_override(EdgeToolKind::Soffice, &slow_stub)
        .with_timeout(Duration::from_secs(2));

    let out = runner
        .run(EdgeToolKind::Ffmpeg, temp.path(), &["-version".into()], None)
        .await
        .expect("ok stub succeeds");
    assert_eq!(out.exit_code, 0);
    assert_eq!(String::from_utf8_lossy(&out.stdout), "{\"duration\":12}");

    let err_fail = runner
        .run(EdgeToolKind::YtDlp, temp.path(), &[], None)
        .await
        .expect_err("nonzero exit structured error");
    assert!(matches!(
        err_fail,
        EdgeAdapterError::NonZeroExit { code: Some(2), .. }
    ));

    let err_timeout = runner
        .run(
            EdgeToolKind::Soffice,
            temp.path(),
            &[],
            Some(Duration::from_millis(120)),
        )
        .await
        .expect_err("timeout structured error");
    assert!(matches!(err_timeout, EdgeAdapterError::TimedOut { .. }));

    let missing_runner = EdgeAdapterRunner::default().with_override(
        EdgeToolKind::Ffmpeg,
        temp.path().join("does-not-exist-binary"),
    );
    let err_missing = missing_runner
        .run(EdgeToolKind::Ffmpeg, temp.path(), &[], None)
        .await
        .expect_err("missing binary structured error");
    assert!(matches!(
        err_missing,
        EdgeAdapterError::BinaryNotFound { .. }
    ));
}
