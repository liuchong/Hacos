use domain_proto::BRAND;
use anyhow::Result;
use serde::Serialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonInstallResult {
    pub platform: &'static str,
    pub service_file: PathBuf,
    pub binary_path: PathBuf,
    pub installed: bool,
}

pub fn render_launchd_plist(binary_path: &Path, data_dir: &Path) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{}</string>
  <key>ProgramArguments</key>
  <array>
    <string>{}</string>
    <string>--data-dir</string>
    <string>{}</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
</dict>
</plist>
"#,
        BRAND.daemon_service_id,
        binary_path.display(),
        data_dir.display()
    )
}

pub fn render_systemd_unit(binary_path: &Path, data_dir: &Path) -> String {
    format!(
        r#"[Unit]
Description={} Headless Control Plane Daemon
After=network.target

[Service]
ExecStart={} --data-dir {}
Restart=always
RestartSec=3

[Install]
WantedBy=default.target
"#,
        BRAND.app_name,
        binary_path.display(),
        data_dir.display()
    )
}

fn service_file_for_home(home: &Path, is_macos: bool) -> PathBuf {
    if is_macos {
        home.join("Library")
            .join("LaunchAgents")
            .join(format!("{}.plist", BRAND.daemon_service_id))
    } else {
        home.join(".config")
            .join("systemd")
            .join("user")
            .join(format!("{}.service", BRAND.daemon_bin))
    }
}

pub fn install_daemon(home: &Path, binary_path: &Path, data_dir: &Path) -> Result<DaemonInstallResult> {
    let is_macos = cfg!(target_os = "macos");
    let svc_path = service_file_for_home(home, is_macos);
    if let Some(parent) = svc_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let content = if is_macos {
        render_launchd_plist(binary_path, data_dir)
    } else {
        render_systemd_unit(binary_path, data_dir)
    };
    std::fs::write(&svc_path, content)?;
    Ok(DaemonInstallResult {
        platform: if is_macos { "macos-launchd" } else { "linux-systemd" },
        service_file: svc_path,
        binary_path: binary_path.to_path_buf(),
        installed: true,
    })
}

pub fn status_daemon(home: &Path) -> DaemonInstallResult {
    let is_macos = cfg!(target_os = "macos");
    let svc_path = service_file_for_home(home, is_macos);
    DaemonInstallResult {
        platform: if is_macos { "macos-launchd" } else { "linux-systemd" },
        installed: svc_path.exists(),
        service_file: svc_path,
        binary_path: PathBuf::from(BRAND.daemon_bin),
    }
}

pub fn uninstall_daemon(home: &Path) -> Result<bool> {
    let is_macos = cfg!(target_os = "macos");
    let svc_path = service_file_for_home(home, is_macos);
    if svc_path.exists() {
        std::fs::remove_file(svc_path)?;
        Ok(true)
    } else {
        Ok(false)
    }
}
