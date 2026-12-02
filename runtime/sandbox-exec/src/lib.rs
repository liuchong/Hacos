//! Locks down local subprocess and plugin execution and keeps outbound credentials host-side.

mod egress;
#[cfg(target_os = "linux")]
mod landlock;
#[cfg(feature = "wasm")]
mod wasm;

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::Duration,
};

use agent_protocol::{SandboxMode, WorkspacePolicy};
#[cfg(target_os = "linux")]
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};

pub use egress::{CredentialEgressProxy, EgressError, EgressRoute};
#[cfg(target_os = "linux")]
pub use landlock::run_landlock_worker;
#[cfg(feature = "wasm")]
pub use wasm::WasmPluginSandbox;

#[derive(Debug, Error)]
pub enum SandboxError {
    #[error("command is outside execution policy")]
    Denied,
    #[error("sandbox support is unavailable for this host")]
    Unsupported,
    #[error("sandbox exceeded its deadline")]
    Deadline,
    #[error("sandbox output exceeded its limit")]
    OutputLimit,
    #[error("could not execute the sandbox: {0}")]
    Io(#[from] io::Error),
    #[error("could not encode the sandbox policy: {0}")]
    Encode(#[from] serde_json::Error),
}

#[derive(Debug, Clone)]
pub struct SandboxPolicy {
    pub workspace: WorkspacePolicy,
    pub timeout: Duration,
    pub output_limit: usize,
}

#[derive(Debug, Clone, Default)]
pub struct ExecPolicyEngine {
    commands: BTreeMap<PathBuf, Vec<Vec<String>>>,
    public_env: BTreeSet<String>,
}

#[derive(Debug, Clone)]
pub struct CommandRequest {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
}

pub struct CommandOutput {
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

impl ExecPolicyEngine {
    /// Allows the specified executable and argument prefix in a server-owned profile.
    pub fn allow_command(
        mut self,
        program: &Path,
        prefix: Vec<String>,
    ) -> Result<Self, SandboxError> {
        if !program.is_absolute() {
            return Err(SandboxError::Denied);
        }
        let program = program.canonicalize()?;
        self.commands.entry(program).or_default().push(prefix);
        Ok(self)
    }

    /// Registers only nonsecret variables intended for all modes of this execution profile.
    pub fn allow_public_env(mut self, name: String) -> Self {
        if ["LANG", "LC_ALL", "TZ", "TERM", "NO_COLOR"].contains(&name.as_str()) {
            self.public_env.insert(name);
        }
        self
    }

    fn authorize(&self, request: &CommandRequest) -> Result<PathBuf, SandboxError> {
        if !request.program.is_absolute()
            || request.env.keys().any(|key| !self.public_env.contains(key))
        {
            return Err(SandboxError::Denied);
        }
        let program = request.program.canonicalize()?;
        let approved = self.commands.get(&program).is_some_and(|prefixes| {
            prefixes
                .iter()
                .any(|prefix| request.args.starts_with(prefix))
        });
        if !approved {
            return Err(SandboxError::Denied);
        }
        Ok(program)
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SeatbeltDriver;

impl SeatbeltDriver {
    #[cfg(target_os = "macos")]
    fn command(root: &Path, mode: SandboxMode) -> Command {
        let mut profile = String::from(
            r#"(version 1)
(deny default)
(allow process-exec process-fork sysctl-read)
(allow file-read-metadata file-test-existence)
(allow file-read* (literal (param "ROOT")))
(allow file-read* file-map-executable (subpath (param "SYSTEM")) (subpath (param "USR"))
  (subpath (param "BIN")) (subpath (param "SBIN")) (subpath (param "APPLE"))
  (literal (param "NULL")) (subpath (param "WORKSPACE")))
"#,
        );
        if mode == SandboxMode::WorkspaceWrite {
            profile.push_str(
                r#"(allow file-write* (require-all (subpath (param "WORKSPACE"))
  (require-not (subpath (param "WORKSPACE_GIT")))))
"#,
            );
        }
        let mut command = Command::new(system_path("usr/bin/sandbox-exec"));
        for (key, value) in [
            ("ROOT", system_path("")),
            ("SYSTEM", system_path("System")),
            ("USR", system_path("usr")),
            ("BIN", system_path("bin")),
            ("SBIN", system_path("sbin")),
            ("APPLE", system_path("Library/Apple")),
            ("NULL", system_path("dev/null")),
            ("WORKSPACE", root.to_owned()),
            ("WORKSPACE_GIT", root.join(".git")),
        ] {
            let mut definition = std::ffi::OsString::from(format!("{key}="));
            definition.push(value);
            command.arg("-D").arg(definition);
        }
        command.arg("-p").arg(profile);
        command
    }
}

#[derive(Debug, Clone)]
pub struct LandlockDriver {
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    helper: PathBuf,
}

impl LandlockDriver {
    /// Uses a trusted executable which dispatches the internal worker subcommand.
    pub fn new(helper: PathBuf) -> Self {
        Self { helper }
    }

    #[cfg(target_os = "linux")]
    fn command(&self, root: &Path, mode: SandboxMode) -> Result<Command, SandboxError> {
        if !self.helper.is_absolute() {
            return Err(SandboxError::Denied);
        }
        let mut command = Command::new(&self.helper);
        command
            .arg("sandbox-worker")
            .arg(serde_json::to_string(&WorkerPolicy {
                root: root.to_owned(),
                mode,
            })?);
        Ok(command)
    }
}

#[derive(Serialize, Deserialize)]
#[cfg(target_os = "linux")]
#[serde(deny_unknown_fields)]
struct WorkerPolicy {
    root: PathBuf,
    mode: SandboxMode,
}

#[derive(Clone)]
pub struct SandboxExecutor {
    policy: SandboxPolicy,
    rules: ExecPolicyEngine,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    landlock: LandlockDriver,
}

impl SandboxExecutor {
    pub fn new(policy: SandboxPolicy, rules: ExecPolicyEngine, landlock: LandlockDriver) -> Self {
        Self {
            policy,
            rules,
            landlock,
        }
    }

    pub fn mode(&self) -> SandboxMode {
        self.policy.workspace.sandbox
    }

    pub fn workspace_root(&self) -> &Path {
        &self.policy.workspace.root
    }

    pub async fn run(&self, request: CommandRequest) -> Result<CommandOutput, SandboxError> {
        let program = self.rules.authorize(&request)?;
        let root = self.policy.workspace.root.canonicalize()?;
        if !root.is_dir() || self.policy.output_limit == 0 || self.policy.timeout.is_zero() {
            return Err(SandboxError::Denied);
        }
        self.run_isolated(program, root, request).await
    }

    #[cfg(unix)]
    async fn run_isolated(
        &self,
        program: PathBuf,
        root: PathBuf,
        request: CommandRequest,
    ) -> Result<CommandOutput, SandboxError> {
        #[cfg(target_os = "macos")]
        let mut command = SeatbeltDriver::command(&root, self.policy.workspace.sandbox);
        #[cfg(target_os = "linux")]
        let mut command = self
            .landlock
            .command(&root, self.policy.workspace.sandbox)?;
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        let mut command = return Err(SandboxError::Unsupported);
        let path = std::env::join_paths([system_path("usr/bin"), system_path("bin")])
            .map_err(|_| SandboxError::Unsupported)?;
        command
            .arg(program)
            .args(request.args)
            .env_clear()
            .env("PATH", path)
            .env("TOOL_CREDENTIAL", egress::CREDENTIAL_PLACEHOLDER)
            .envs(request.env)
            .current_dir(root)
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = command.spawn()?;
        let group = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .map(nix::unistd::Pid::from_raw);
        let mut guard = ProcessGroup(group);
        let limit = self.policy.output_limit;
        let stdout = child.stdout.take().ok_or(SandboxError::Unsupported)?;
        let stderr = child.stderr.take().ok_or(SandboxError::Unsupported)?;
        let result = tokio::time::timeout(self.policy.timeout, async {
            tokio::try_join!(
                async { child.wait().await.map_err(SandboxError::from) },
                read_limited(stdout, limit),
                read_limited(stderr, limit),
            )
        })
        .await;
        guard.kill();
        let _ = child.wait().await;
        let (status, stdout, stderr) = result.map_err(|_| SandboxError::Deadline)??;
        if stdout.len().saturating_add(stderr.len()) > limit {
            return Err(SandboxError::OutputLimit);
        }
        Ok(CommandOutput {
            status,
            stdout,
            stderr,
        })
    }

    #[cfg(not(unix))]
    async fn run_isolated(
        &self,
        _program: PathBuf,
        _root: PathBuf,
        _request: CommandRequest,
    ) -> Result<CommandOutput, SandboxError> {
        Err(SandboxError::Unsupported)
    }
}

#[cfg(unix)]
fn system_path(relative: &str) -> PathBuf {
    Path::new(std::path::MAIN_SEPARATOR_STR).join(relative)
}

#[cfg(unix)]
struct ProcessGroup(Option<nix::unistd::Pid>);

#[cfg(unix)]
impl ProcessGroup {
    fn kill(&mut self) {
        if let Some(pid) = self.0.take() {
            let _ = nix::sys::signal::killpg(pid, nix::sys::signal::Signal::SIGKILL);
        }
    }
}

#[cfg(unix)]
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.kill();
    }
}

#[cfg(unix)]
async fn read_limited(
    reader: impl AsyncRead + Unpin,
    limit: usize,
) -> Result<Vec<u8>, SandboxError> {
    let mut output = Vec::new();
    reader
        .take((limit as u64).saturating_add(1))
        .read_to_end(&mut output)
        .await?;
    if output.len() > limit {
        return Err(SandboxError::OutputLimit);
    }
    Ok(output)
}
