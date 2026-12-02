use std::collections::HashMap;
use std::time::Duration;

use pty_daemon::{
    DEFAULT_RING_CAPACITY, ProcessLifecycle, ProcessMode, PtyManager, PtySpawnSpec, RingBuffer,
    serve_unix,
};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

#[test]
fn ring_buffer_tracks_monotonic_offsets_and_wraps() {
    let mut ring = RingBuffer::new(1024);
    ring.push(&vec![b'a'; 600]);
    assert_eq!(ring.head(), 0);
    assert_eq!(ring.tail(), 600);

    ring.push(&vec![b'b'; 700]);
    assert_eq!(ring.tail(), 1300);
    assert_eq!(ring.head(), 1300 - 1024);

    let (slice, head, tail) = ring.snapshot_utf8(Some(600));
    assert_eq!(head, 600);
    assert_eq!(tail, 1300);
    assert_eq!(slice.len(), 700);
    assert!(slice.bytes().all(|b| b == b'b'));
    const { assert!(DEFAULT_RING_CAPACITY >= 1024); }
}

#[tokio::test]
async fn pty_spawns_writes_resizes_replays_and_kills_cleanly() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let mgr = PtyManager::new();

    let summary = mgr
        .spawn(PtySpawnSpec {
            command: "/bin/sh".to_string(),
            args: vec!["-i".to_string()],
            cwd: dir.path().to_path_buf(),
            env: HashMap::new(),
            cols: 80,
            rows: 24,
            title: "interactive-sh".to_string(),
            mode: ProcessMode::Pty,
        })
        .await?;
    assert!(summary.running);

    let mut rx = mgr.subscribe(&summary.id).await?;
    mgr.write(&summary.id, b"echo __PTY_MARKER_OK__\n").await?;

    let mut seen = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !seen.contains("__PTY_MARKER_OK__") && tokio::time::Instant::now() < deadline {
        if let Ok(Ok(chunk)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            seen.push_str(&chunk.text_lossy);
        }
    }
    assert!(
        seen.contains("__PTY_MARKER_OK__"),
        "expected PTY marker in output, got: {seen}"
    );

    let resized = mgr.resize(&summary.id, 132, 42).await?;
    assert_eq!(resized.cols, 132);
    assert_eq!(resized.rows, 42);

    let snap = mgr.snapshot(&summary.id, Some(0)).await?;
    assert!(snap.data.contains("__PTY_MARKER_OK__"));
    assert!(snap.tail > 0);

    let _ = mgr.kill(&summary.id).await?;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let after = mgr.get(&summary.id).await?;
    assert!(!after.running);
    assert!(!matches!(after.lifecycle, ProcessLifecycle::Running));
    Ok(())
}

#[tokio::test]
async fn pty_pipe_mode_and_uds_rpc_work() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let mgr = PtyManager::new();
    let sock_path = dir.path().join("pty.sock");
    let handle = serve_unix(&sock_path, mgr.clone()).await?;

    let mut stream = UnixStream::connect(&sock_path).await?;
    stream.write_all(b"{\"op\":\"ping\"}\n").await?;
    let mut reader = BufReader::new(&mut stream);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    assert!(line.contains("\"pty-daemon\""));

    let pipe_sum = mgr
        .spawn(PtySpawnSpec {
            command: "/bin/sh".to_string(),
            args: vec!["-c".to_string(), "printf pipe_ok".to_string()],
            cwd: dir.path().to_path_buf(),
            env: HashMap::new(),
            cols: 80,
            rows: 24,
            title: "pipe-test".to_string(),
            mode: ProcessMode::Pipe,
        })
        .await?;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let snap = mgr.snapshot(&pipe_sum.id, None).await?;
    assert!(snap.data.contains("pipe_ok"));

    handle.shutdown().await;
    Ok(())
}
