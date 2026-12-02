//! macOS `HacosComputerUse.swift` compilation & JSON-over-stdio permission/automation client.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrustStatus {
    pub accessibility: bool,
}

#[derive(Debug, Clone)]
pub struct ComputerUseClient {
    helper_bin: PathBuf,
}

pub fn compile_swift_helper(swift_src: &Path, out_bin: &Path) -> Result<PathBuf> {
    if !cfg!(target_os = "macos") {
        return Err(anyhow!("HacosComputerUse.swift compilation requires macOS"));
    }
    if !swift_src.exists() {
        return Err(anyhow!(
            "Swift helper source missing: {}",
            swift_src.display()
        ));
    }
    if let Some(parent) = out_bin.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let output = Command::new("swiftc")
        .arg("-O")
        .arg(swift_src)
        .arg("-o")
        .arg(out_bin)
        .output()
        .context("failed invoking swiftc")?;
    if !output.status.success() {
        return Err(anyhow!(
            "swiftc failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(out_bin.to_path_buf())
}

impl ComputerUseClient {
    pub fn new(helper_bin: impl Into<PathBuf>) -> Self {
        Self {
            helper_bin: helper_bin.into(),
        }
    }

    pub fn send_operation(&self, request: Value) -> Result<Value> {
        if !self.helper_bin.exists() {
            return Err(anyhow!(
                "hacos-computer-use binary missing: {}",
                self.helper_bin.display()
            ));
        }
        let mut child = Command::new(&self.helper_bin)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("failed launching {}", self.helper_bin.display()))?;

        if let Some(mut stdin) = child.stdin.take() {
            let line = serde_json::to_vec(&request)?;
            stdin.write_all(&line)?;
            stdin.write_all(b"\n")?;
        }
        let output = child.wait_with_output()?;
        if !output.status.success() {
            return Err(anyhow!(
                "computer use helper exited with {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        let raw = String::from_utf8_lossy(&output.stdout);
        let parsed: Value = serde_json::from_str(raw.trim())
            .with_context(|| format!("invalid JSON from helper: {raw}"))?;
        Ok(parsed)
    }

    pub fn probe_trust(&self) -> Result<TrustStatus> {
        let val = self.send_operation(json!({ "operation": "status" }))?;
        Ok(serde_json::from_value(val)?)
    }
}
