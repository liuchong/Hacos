use std::path::PathBuf;
use hacos_cli::{
    install_daemon, install_default_skill, install_skill, resolve_default_skill_source,
    status_daemon, status_skill, uninstall_daemon, uninstall_skill,
};

#[test]
fn sandboxed_daemon_service_and_skill_installer_manage_symlinks_cleanly() {
    let root = std::env::current_dir()
        .expect("cwd")
        .join("target")
        .join(format!("cli_sandbox_{}", std::process::id()));
    let home = root.join("home");
    let source_skill = root.join("repo").join(".agents").join("skills").join("hacos-mesh");
    std::fs::create_dir_all(&source_skill).expect("mkdir skill");
    std::fs::write(source_skill.join("SKILL.md"), "# hacos-mesh\n").expect("write skill");

    let res = install_daemon(&home, &PathBuf::from("/opt/bin/hacosd"), &home.join(".hacos"))
        .expect("install daemon");
    assert!(res.service_file.exists());
    assert!(status_daemon(&home).installed);
    assert!(uninstall_daemon(&home).expect("uninstall daemon"));
    assert!(!status_daemon(&home).installed);

    // Default (--all=false) uses embedded skill even if CWD is a repo, and installs only ~/.agents/skills.
    let embedded_src = resolve_default_skill_source(&home, None).expect("embedded source");
    assert!(embedded_src.join("SKILL.md").is_file());
    let single = install_skill(&home, &embedded_src, false).expect("install single skill");
    assert_eq!(single.linked_targets.len(), 1);
    assert_eq!(status_skill(&home).iter().filter(|(_, ok)| *ok).count(), 1);

    // Explicit --source selects external directory.
    let explicit_src = resolve_default_skill_source(&home, Some(&source_skill)).expect("explicit source");
    assert_eq!(
        explicit_src,
        std::fs::canonicalize(&source_skill).unwrap_or_else(|_| source_skill.clone())
    );

    // Pre-flight check rejects conflicting --all WITHOUT creating earlier links when absent.
    let _ = uninstall_skill(&home).expect("clear before preflight");
    let agents_link = home.join(".agents").join("skills").join("hacos-mesh");
    assert!(agents_link.symlink_metadata().is_err());

    // Refuse to overwrite OR remove an unmanaged user symlink or real directory.
    let unmanaged_link = home.join(".codex").join("skills").join("hacos-mesh");
    std::fs::create_dir_all(unmanaged_link.parent().expect("parent")).expect("mkdir codex");
    let user_target = root.join("user-custom-skill");
    std::fs::create_dir_all(&user_target).expect("mkdir user target");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&user_target, &unmanaged_link).expect("create user symlink");
    #[cfg(not(unix))]
    std::fs::write(unmanaged_link.join("CUSTOM.md"), "user").expect("write custom");

    assert!(install_skill(&home, &source_skill, true).is_err());
    // Pre-flight prevented partial creation of ~/.agents/skills/hacos-mesh.
    assert!(agents_link.symlink_metadata().is_err());
    assert!(unmanaged_link.symlink_metadata().is_ok());
    let _ = std::fs::remove_file(&unmanaged_link);

    // --all installs all 5 targets cleanly, and replacing a recorded path with a user dir/symlink protects it.
    let skill_summary = install_skill(&home, &source_skill, true).expect("install all skills");
    assert_eq!(skill_summary.linked_targets.len(), 5);
    assert!(status_skill(&home).iter().all(|(_, ok)| *ok));

    let replaced_dir = home.join(".cursor").join("skills").join("hacos-mesh");
    let _ = std::fs::remove_file(&replaced_dir);
    std::fs::create_dir_all(&replaced_dir).expect("mkdir user replaced dir");
    std::fs::write(replaced_dir.join("USER_OWNED.md"), "keep me").expect("write user owned");

    let replaced_link = home.join(".claude").join("skills").join("hacos-mesh");
    let _ = std::fs::remove_file(&replaced_link);
    #[cfg(unix)]
    std::os::unix::fs::symlink(&user_target, &replaced_link).expect("user retarget symlink");

    // Both install and uninstall must refuse/skip the user-replaced directory and retargeted symlink.
    assert!(install_skill(&home, &source_skill, true).is_err());
    let removed_partial = uninstall_skill(&home).expect("uninstall remaining 3 managed links");
    assert_eq!(removed_partial.len(), 3);
    assert!(replaced_dir.join("USER_OWNED.md").is_file());
    #[cfg(unix)]
    assert!(replaced_link.symlink_metadata().is_ok());

    // Re-test broken symlink status detection after clearing user replacements.
    let _ = std::fs::remove_dir_all(&replaced_dir);
    let _ = std::fs::remove_file(&replaced_link);
    let reinstall = install_skill(&home, &source_skill, true).expect("reinstall all");
    assert_eq!(reinstall.linked_targets.len(), 5);
    std::fs::remove_dir_all(&source_skill).expect("break symlink target");
    assert!(status_skill(&home).iter().all(|(_, ok)| !*ok));

    let removed = uninstall_skill(&home).expect("uninstall skill");
    assert_eq!(removed.len(), 5);

    // Default install pre-flights both staging dir and all host targets BEFORE writing anything to disk.
    let fresh_home = root.join("fresh-home");
    let conflict_codex = fresh_home.join(".codex").join("skills").join("hacos-mesh");
    std::fs::create_dir_all(&conflict_codex).expect("mkdir unmanaged codex");
    std::fs::write(conflict_codex.join("USER.md"), "user").expect("write user");
    assert!(install_default_skill(&fresh_home, None, true).is_err());
    assert!(
        fresh_home
            .join(".hacos")
            .join("skills")
            .join("hacos-mesh")
            .symlink_metadata()
            .is_err()
    );
    assert!(
        fresh_home
            .join(".agents")
            .join("skills")
            .join("hacos-mesh")
            .symlink_metadata()
            .is_err()
    );

    // Refuse to overwrite an unmanaged ~/.hacos/skills/hacos-mesh staging directory.
    let unmanaged_stage_home = root.join("unmanaged-stage-home");
    let custom_stage = unmanaged_stage_home
        .join(".hacos")
        .join("skills")
        .join("hacos-mesh");
    std::fs::create_dir_all(&custom_stage).expect("mkdir custom stage");
    std::fs::write(custom_stage.join("CUSTOM.md"), "keep").expect("write custom");
    assert!(install_default_skill(&unmanaged_stage_home, None, false).is_err());
    assert!(custom_stage.join("CUSTOM.md").is_file());
    assert!(!custom_stage.join("SKILL.md").exists());

    // Refuse install cleanly when a host parent path (e.g. ~/.codex/skills) is a regular file blocking dir creation.
    let blocked_home = root.join("blocked-parent-home");
    let blocked_codex = blocked_home.join(".codex");
    std::fs::create_dir_all(&blocked_codex).expect("mkdir .codex");
    std::fs::write(blocked_codex.join("skills"), "not a directory").expect("write blocking file");
    assert!(install_default_skill(&blocked_home, None, true).is_err());
    assert!(
        blocked_home
            .join(".hacos")
            .join("skills")
            .join("hacos-mesh")
            .symlink_metadata()
            .is_err()
    );
    assert!(
        blocked_home
            .join(".agents")
            .join("skills")
            .join("hacos-mesh")
            .symlink_metadata()
            .is_err()
    );
    assert!(blocked_codex.join("skills").is_file());

    let _ = std::fs::remove_dir_all(&root);
}
