use std::{
    ffi::{OsStr, OsString},
    os::unix::process::CommandExt,
    process::Command,
};

use landlock::{
    ABI, Access, AccessFs, CompatLevel, Compatible, Ruleset, RulesetAttr, RulesetCreatedAttr,
    RulesetStatus, path_beneath_rules,
};
use nix::libc;
use seccompiler::{BpfProgram, SeccompAction, SeccompFilter};

use crate::{SandboxError, SandboxMode, WorkerPolicy, system_path};

/// Runs inside a fresh helper process before entering the approved executable.
pub fn run_landlock_worker(
    json_policy: &str,
    program: &OsStr,
    arguments: impl IntoIterator<Item = OsString>,
) -> Result<(), SandboxError> {
    let policy: WorkerPolicy = serde_json::from_str(json_policy)?;
    if !policy.root.is_absolute() || !std::path::Path::new(program).is_absolute() {
        return Err(SandboxError::Denied);
    }
    let abi = ABI::V3;
    let read = AccessFs::from_read(abi) | AccessFs::Execute;
    let all = AccessFs::from_all(abi);
    let workspace_access = match policy.mode {
        SandboxMode::ReadOnly => read,
        SandboxMode::WorkspaceWrite => {
            all & !(AccessFs::MakeChar
                | AccessFs::MakeBlock
                | AccessFs::MakeSock
                | AccessFs::MakeFifo)
        }
    };
    let workspace = landlock::PathFd::new(&policy.root).map_err(|_| SandboxError::Unsupported)?;
    let status = Ruleset::default()
        .set_compatibility(CompatLevel::HardRequirement)
        .handle_access(all)
        .and_then(|rules| rules.create())
        .and_then(|rules| {
            rules.add_rules(path_beneath_rules(
                ["usr", "bin", "lib", "lib64", "dev/null"]
                    .into_iter()
                    .map(system_path)
                    .filter(|path| path.exists()),
                read,
            ))
        })
        .and_then(|rules| rules.add_rule(landlock::PathBeneath::new(workspace, workspace_access)))
        .and_then(|rules| rules.restrict_self())
        .map_err(|_| SandboxError::Unsupported)?;
    if status.ruleset != RulesetStatus::FullyEnforced || !status.no_new_privs {
        return Err(SandboxError::Unsupported);
    }
    restrict_syscalls()?;
    Err(Command::new(program)
        .args(arguments)
        .current_dir(policy.root)
        .exec()
        .into())
}

fn restrict_syscalls() -> Result<(), SandboxError> {
    // Block direct network and host IPC, namespace changes, and detaching from cleanup.
    let denied_syscalls = [
        libc::SYS_socket,
        libc::SYS_socketpair,
        libc::SYS_io_uring_setup,
        libc::SYS_io_uring_enter,
        libc::SYS_ptrace,
        libc::SYS_process_vm_readv,
        libc::SYS_process_vm_writev,
        libc::SYS_pidfd_getfd,
        libc::SYS_unshare,
        libc::SYS_setns,
        libc::SYS_setsid,
        libc::SYS_setpgid,
        libc::SYS_mount,
        libc::SYS_umount2,
    ];
    let architecture = std::env::consts::ARCH
        .try_into()
        .map_err(|_| SandboxError::Unsupported)?;
    let filter: BpfProgram = SeccompFilter::new(
        denied_syscalls
            .into_iter()
            .map(|number| (number, Vec::new()))
            .collect(),
        SeccompAction::Allow,
        SeccompAction::Errno(libc::EPERM as u32),
        architecture,
    )
    .map_err(|_| SandboxError::Unsupported)?
    .try_into()
    .map_err(|_| SandboxError::Unsupported)?;
    seccompiler::apply_filter(&filter).map_err(|_| SandboxError::Unsupported)
}
