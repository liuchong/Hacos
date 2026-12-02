use crate::adapters::types::AdapterError;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessProbeInfo {
    pub pid: u32,
    pub uid: u32,
    pub birth_marker: String,
    pub epoch: i64,
    pub command: String,
}

pub fn current_effective_uid() -> u32 {
    #[cfg(unix)]
    {
        nix::unistd::Uid::effective().as_raw()
    }
    #[cfg(not(unix))]
    {
        0
    }
}

/// Inspects a live OS PID read-only via `ps` and verifies it belongs to the current UID.
/// Derives a deterministic `epoch` from `(pid, uid, lstart)` so restarts yield a new `instance_epoch`.
pub fn verify_same_uid_process(pid: u32) -> Result<ProcessProbeInfo, AdapterError> {
    let expected_uid = current_effective_uid();
    let output = std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "uid=,lstart=,comm="])
        .output()
        .map_err(|e| AdapterError::Transport(format!("ps failed: {e}")))?;
    if !output.status.success() {
        return Err(AdapterError::InstanceOffline(format!(
            "pid {pid} not present"
        )));
    }
    let raw = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if raw.is_empty() {
        return Err(AdapterError::InstanceOffline(format!("pid {pid} empty")));
    }
    let mut parts = raw.split_whitespace();
    let uid_str = parts
        .next()
        .ok_or_else(|| AdapterError::InstanceOffline(format!("pid {pid} missing uid")))?;
    let actual_uid = uid_str
        .parse::<u32>()
        .map_err(|_| AdapterError::InstanceOffline(format!("invalid uid '{uid_str}'")))?;
    if actual_uid != expected_uid {
        return Err(AdapterError::UidMismatch {
            pid,
            expected: expected_uid,
            actual: actual_uid,
        });
    }
    let rest: Vec<&str> = parts.collect();
    let birth_marker = if rest.len() > 1 {
        rest[..rest.len() - 1].join(" ")
    } else {
        rest.join(" ")
    };
    let command = rest.last().copied().unwrap_or("").to_string();
    let mut hasher = DefaultHasher::new();
    pid.hash(&mut hasher);
    actual_uid.hash(&mut hasher);
    birth_marker.hash(&mut hasher);
    let epoch = (hasher.finish() & 0x7fff_ffff_ffff_ffff) as i64;
    Ok(ProcessProbeInfo {
        pid,
        uid: actual_uid,
        birth_marker,
        epoch,
        command,
    })
}
