//! Detachable `hacosd` supervisor so closing desktop UI preserves live background sessions/IM.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use hacos_cli::{DaemonTarget, HacosApiClient, discover_daemon_info};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachedDaemon {
    pub pid: u64,
    pub url: String,
    pub data_dir: PathBuf,
    pub control_sock: Option<PathBuf>,
    pub im_sock: PathBuf,
    pub browser_sock: PathBuf,
    pub room_sock: PathBuf,
    pub model_sock: PathBuf,
    pub mesh_sock: PathBuf,
    pub token: String,
    pub spawned_here: bool,
}

impl AttachedDaemon {
    /// Drops desktop supervisor handle while deliberately keeping `hacosd` alive in the background.
    pub fn detach(self) -> PathBuf {
        self.data_dir.join("state").join("daemon.json")
    }
}

pub struct DaemonSupervisor;

impl DaemonSupervisor {
    pub async fn attach_if_alive(data_dir: &Path) -> Option<AttachedDaemon> {
        let info = discover_daemon_info(data_dir)?;
        let client = HacosApiClient::new(DaemonTarget::HttpUrl(info.url.clone()), Some(info.token.clone()));
        let health = client.health().await.ok()?;
        if health.get("status").and_then(|s| s.as_str()) != Some("ok") {
            return None;
        }
        Some(AttachedDaemon {
            pid: info.pid,
            url: info.url,
            data_dir: data_dir.to_path_buf(),
            control_sock: info.control_sock,
            im_sock: data_dir.join("desktop").join("im.sock"),
            browser_sock: data_dir.join("desktop").join("browser.sock"),
            room_sock: data_dir.join("desktop").join("room.sock"),
            model_sock: data_dir.join("desktop").join("model.sock"),
            mesh_sock: data_dir.join("state").join("mesh.sock"),
            token: info.token,
            spawned_here: false,
        })
    }

    pub async fn ensure_running(data_dir: &Path, hacosd_bin: &Path) -> Result<AttachedDaemon> {
        if let Some(existing) = Self::attach_if_alive(data_dir).await {
            return Ok(existing);
        }
        if !hacosd_bin.exists() {
            return Err(anyhow!("hacosd binary not found: {}", hacosd_bin.display()));
        }
        std::fs::create_dir_all(data_dir)?;

        let mut cmd = Command::new(hacosd_bin);
        cmd.arg("--data-dir")
            .arg(data_dir)
            .arg("--listen")
            .arg("127.0.0.1:0")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());

        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }

        let _child = cmd
            .spawn()
            .with_context(|| format!("failed spawning detached hacosd from {}", hacosd_bin.display()))?;

        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(mut attached) = Self::attach_if_alive(data_dir).await {
                attached.spawned_here = true;
                return Ok(attached);
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        Err(anyhow!(
            "timed out waiting for hacosd readiness under {}",
            data_dir.display()
        ))
    }

    pub fn stop_detached_pid(pid: u64) -> Result<()> {
        #[cfg(unix)]
        {
            let status = Command::new("kill")
                .arg("-TERM")
                .arg(pid.to_string())
                .status()
                .context("failed invoking kill -TERM")?;
            if !status.success() {
                return Err(anyhow!("kill -TERM {pid} exited with {status}"));
            }
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = pid;
            Ok(())
        }
    }
}
