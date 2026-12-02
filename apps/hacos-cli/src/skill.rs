use anyhow::{Result, bail};
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub const SKILL_NAME: &str = "hacos-mesh";
const MANAGED_MARKER: &str = ".hacos-managed";
const RECEIPT_FILE: &str = ".managed-links.json";
const EMBEDDED_SKILL_MD: &str = include_str!("../../../.agents/skills/hacos-mesh/SKILL.md");

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillInstallSummary {
    pub skill_name: String,
    pub linked_targets: Vec<PathBuf>,
}

fn target_skill_dirs(home: &Path, all: bool) -> Vec<PathBuf> {
    if all {
        vec![
            home.join(".agents").join("skills"),
            home.join(".codex").join("skills"),
            home.join(".cursor").join("skills"),
            home.join(".claude").join("skills"),
            home.join(".gemini").join("config").join("skills"),
        ]
    } else {
        vec![home.join(".agents").join("skills")]
    }
}

fn managed_root_dir(home: &Path) -> PathBuf {
    home.join(".hacos").join("skills").join(SKILL_NAME)
}

fn receipt_path(home: &Path) -> PathBuf {
    managed_root_dir(home).join(RECEIPT_FILE)
}

fn load_receipt(home: &Path) -> BTreeMap<String, String> {
    let path = receipt_path(home);
    let Ok(raw) = std::fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    serde_json::from_str(&raw).unwrap_or_default()
}

fn save_receipt(home: &Path, entries: &BTreeMap<String, String>) -> Result<()> {
    let path = receipt_path(home);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut json = serde_json::to_string_pretty(entries)?;
    json.push('\n');
    std::fs::write(path, json)?;
    Ok(())
}

fn key_for_target(dst: &Path) -> String {
    dst.to_string_lossy().into_owned()
}

fn ensure_creatable_dir(dir: &Path) -> Result<()> {
    let mut ancestors: Vec<&Path> = dir.ancestors().collect();
    ancestors.reverse();
    for anc in ancestors {
        if anc.as_os_str().is_empty() {
            continue;
        }
        match std::fs::symlink_metadata(anc) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
            Err(err) => bail!("cannot access skill directory {}: {err}", anc.display()),
            Ok(meta) if meta.file_type().is_symlink() => {
                if !std::fs::metadata(anc).is_ok_and(|m| m.is_dir()) {
                    bail!(
                        "skill parent symlink does not resolve to a directory: {}",
                        anc.display()
                    );
                }
            }
            Ok(meta) if !meta.is_dir() => {
                bail!(
                    "cannot create skill directory because path is not a directory: {}",
                    anc.display()
                );
            }
            Ok(_) => {}
        }
    }
    Ok(())
}

pub fn preflight_default_skill_source(home: &Path, explicit_source: Option<&Path>) -> Result<()> {
    if let Some(src) = explicit_source {
        if !src.is_dir() || !src.join("SKILL.md").is_file() {
            bail!("source skill dir must contain SKILL.md: {}", src.display());
        }
        return Ok(());
    }

    let staged = managed_root_dir(home);
    if let Some(parent) = staged.parent() {
        ensure_creatable_dir(parent)?;
    }
    match staged.symlink_metadata() {
        Ok(meta) => {
            let is_managed_dir = !meta.file_type().is_symlink()
                && meta.is_dir()
                && (staged.join(MANAGED_MARKER).is_file()
                    || std::fs::read_dir(&staged)?.next().is_none());
            if !is_managed_dir {
                bail!(
                    "refusing to overwrite unmanaged skill staging directory: {}",
                    staged.display()
                );
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => bail!(
            "cannot inspect skill staging directory {}: {err}",
            staged.display()
        ),
    }
    Ok(())
}

fn preflight_target_list(
    target_dirs: &[PathBuf],
    recorded: &BTreeMap<String, String>,
) -> Result<()> {
    for dir in target_dirs {
        ensure_creatable_dir(dir)?;
        let dst = dir.join(SKILL_NAME);
        match dst.symlink_metadata() {
            Ok(_) => {
                if !is_managed_target(&dst, recorded)? {
                    bail!(
                        "refusing to overwrite unmanaged skill entry: {}",
                        dst.display()
                    );
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => bail!("cannot inspect skill target {}: {err}", dst.display()),
        }
    }
    Ok(())
}

pub fn preflight_install_targets(home: &Path, all: bool) -> Result<()> {
    let recorded = load_receipt(home);
    let target_dirs = target_skill_dirs(home, all);
    preflight_target_list(&target_dirs, &recorded)
}

pub fn resolve_default_skill_source(home: &Path, explicit_source: Option<&Path>) -> Result<PathBuf> {
    preflight_default_skill_source(home, explicit_source)?;
    if let Some(src) = explicit_source {
        return Ok(std::fs::canonicalize(src).unwrap_or_else(|_| src.to_path_buf()));
    }

    let staged = managed_root_dir(home);
    std::fs::create_dir_all(&staged)?;
    std::fs::write(staged.join("SKILL.md"), EMBEDDED_SKILL_MD)?;
    std::fs::write(staged.join(MANAGED_MARKER), "hacos-cli\n")?;
    Ok(std::fs::canonicalize(&staged).unwrap_or(staged))
}

pub fn install_default_skill(
    home: &Path,
    explicit_source: Option<&Path>,
    all: bool,
) -> Result<SkillInstallSummary> {
    // Pre-flight source and ALL target dirs before materializing any files on disk.
    preflight_default_skill_source(home, explicit_source)?;
    preflight_install_targets(home, all)?;
    let resolved = resolve_default_skill_source(home, explicit_source)?;
    install_skill(home, &resolved, all)
}

fn is_managed_target(dst: &Path, recorded: &BTreeMap<String, String>) -> Result<bool> {
    let meta = std::fs::symlink_metadata(dst)?;
    if let Some(expected_target) = recorded.get(&key_for_target(dst)) {
        #[cfg(unix)]
        if meta.file_type().is_symlink() {
            let actual_target = std::fs::read_link(dst)?;
            return Ok(actual_target == Path::new(expected_target));
        }
        #[cfg(not(unix))]
        if meta.is_file() {
            let text = std::fs::read_to_string(dst).unwrap_or_default();
            return Ok(text.trim() == format!("pointer:{expected_target}"));
        }
    }
    if meta.is_dir() && !meta.file_type().is_symlink() {
        return Ok(dst.join(MANAGED_MARKER).is_file());
    }
    Ok(false)
}

#[cfg(unix)]
fn create_symlink(src: &Path, dst: &Path) -> Result<()> {
    std::os::unix::fs::symlink(src, dst)?;
    Ok(())
}

#[cfg(not(unix))]
fn create_symlink(src: &Path, dst: &Path) -> Result<()> {
    std::fs::write(dst, format!("pointer:{}\n", src.display()))?;
    Ok(())
}

pub fn install_skill(home: &Path, source_skill_dir: &Path, all: bool) -> Result<SkillInstallSummary> {
    let canonical_source =
        std::fs::canonicalize(source_skill_dir).unwrap_or_else(|_| source_skill_dir.to_path_buf());
    if !canonical_source.is_dir() || !canonical_source.join("SKILL.md").is_file() {
        bail!(
            "source skill dir does not exist or lacks SKILL.md: {}",
            source_skill_dir.display()
        );
    }
    let mut recorded = load_receipt(home);
    let target_dirs = target_skill_dirs(home, all);

    // Pre-flight check ALL parent dirs & targets before mutating disk so partial conflicts never leave orphaned links.
    preflight_target_list(&target_dirs, &recorded)?;

    let mut linked_targets = Vec::new();
    let target_str = canonical_source.to_string_lossy().into_owned();
    for dir in target_dirs {
        std::fs::create_dir_all(&dir)?;
        let dst = dir.join(SKILL_NAME);
        if dst.symlink_metadata().is_ok() {
            if !is_managed_target(&dst, &recorded)? {
                bail!(
                    "refusing to overwrite unmanaged skill entry: {}",
                    dst.display()
                );
            }
            if dst.is_dir() && !dst.is_symlink() {
                std::fs::remove_dir_all(&dst)?;
            } else {
                std::fs::remove_file(&dst)?;
            }
        }
        create_symlink(&canonical_source, &dst)?;
        recorded.insert(key_for_target(&dst), target_str.clone());
        save_receipt(home, &recorded)?;
        linked_targets.push(dst);
    }
    Ok(SkillInstallSummary {
        skill_name: SKILL_NAME.to_string(),
        linked_targets,
    })
}

pub fn status_skill(home: &Path) -> Vec<(PathBuf, bool)> {
    let recorded = load_receipt(home);
    target_skill_dirs(home, true)
        .into_iter()
        .map(|d| {
            let dst = d.join(SKILL_NAME);
            let managed = dst.symlink_metadata().is_ok()
                && is_managed_target(&dst, &recorded).unwrap_or(false);
            let ok = if !managed {
                false
            } else if cfg!(not(unix)) && dst.is_file() {
                std::fs::read_to_string(&dst)
                    .ok()
                    .and_then(|s| s.strip_prefix("pointer:").map(|p| PathBuf::from(p.trim())))
                    .map(|target| target.join("SKILL.md").is_file())
                    .unwrap_or(false)
            } else {
                dst.join("SKILL.md").is_file()
            };
            (dst, ok)
        })
        .collect()
}

pub fn uninstall_skill(home: &Path) -> Result<Vec<PathBuf>> {
    let mut recorded = load_receipt(home);
    let mut removed = Vec::new();
    for dir in target_skill_dirs(home, true) {
        let dst = dir.join(SKILL_NAME);
        let key = key_for_target(&dst);
        if dst.symlink_metadata().is_ok() {
            if !is_managed_target(&dst, &recorded)? {
                if recorded.remove(&key).is_some() {
                    save_receipt(home, &recorded)?;
                }
                continue;
            }
            if dst.is_dir() && !dst.is_symlink() {
                std::fs::remove_dir_all(&dst)?;
            } else {
                std::fs::remove_file(&dst)?;
            }
            recorded.remove(&key);
            save_receipt(home, &recorded)?;
            removed.push(dst);
        } else if recorded.remove(&key).is_some() {
            save_receipt(home, &recorded)?;
        }
    }
    Ok(removed)
}
