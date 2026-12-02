//! Applies context patches inside a directory capability.

use std::{
    collections::HashSet,
    ffi::OsStr,
    io::{self, Read, Write},
    path::{Component, Path, PathBuf},
    sync::Mutex,
};

use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt, OpenOptionsSyncExt};
use cap_std::{
    ambient_authority,
    fs::{Dir, OpenOptions, Permissions},
};
use thiserror::Error;
use uuid::Uuid;

const MAX_PATCH_BYTES: usize = 1024 * 1024;
const MAX_FILE_BYTES: usize = 4 * 1024 * 1024;
const MAX_OPERATIONS: usize = 64;
const MAX_WORKING_SET: usize = 16 * 1024 * 1024;
static PATCH_LOCK: Mutex<()> = Mutex::new(());

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatchHunk {
    anchor: Option<String>,
    old: Vec<String>,
    new: Vec<String>,
    at_end: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Operation {
    Add {
        path: PathBuf,
        text: String,
    },
    Delete {
        path: PathBuf,
    },
    Update {
        path: PathBuf,
        destination: Option<PathBuf>,
        hunks: Vec<PatchHunk>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatchDocument {
    operations: Vec<Operation>,
}

#[derive(Debug, Error)]
pub enum PatchError {
    #[error("invalid patch at line {line}: {message}")]
    Syntax { line: usize, message: &'static str },
    #[error("patch exceeds the supported size")]
    TooLarge,
    #[error("forbidden workspace path: {0:?}")]
    UnsafePath(PathBuf),
    #[error("path appears more than once in the patch: {0:?}")]
    DuplicatePath(PathBuf),
    #[error("patch context is missing or ambiguous in {0:?}")]
    Context(PathBuf),
    #[error("workspace changed during patch preparation at {0:?}")]
    Conflict(PathBuf),
    #[error("patch operation failed for {path:?}: {source}")]
    File {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("patch commit failed and restoring the affected paths also failed")]
    Rollback {
        #[source]
        original: Box<PatchError>,
    },
}

fn syntax(line: usize, message: &'static str) -> PatchError {
    PatchError::Syntax { line, message }
}

fn path_arg(text: &str) -> Result<PathBuf, PatchError> {
    let path = PathBuf::from(text);
    if text.is_empty()
        || text.contains(['\\', ':', '\0'])
        || text
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        || path.components().any(|c| match c {
            Component::Normal(name) => name.to_string_lossy().eq_ignore_ascii_case(".git"),
            _ => true,
        })
    {
        return Err(PatchError::UnsafePath(path));
    }
    Ok(path)
}

impl PatchDocument {
    pub fn impact(&self) -> (usize, usize) {
        let mut touched = 0;
        let mut removed = 0;
        for operation in &self.operations {
            touched += 1;
            match operation {
                Operation::Delete { .. } => removed += 1,
                Operation::Update {
                    destination: Some(_),
                    ..
                } => {
                    touched += 1;
                    removed += 1;
                }
                _ => {}
            }
        }
        (touched, removed)
    }

    pub fn parse(text: &str) -> Result<Self, PatchError> {
        if text.len() > MAX_PATCH_BYTES {
            return Err(PatchError::TooLarge);
        }
        let mut lines = text
            .lines()
            .enumerate()
            .map(|(i, line)| (i + 1, line))
            .peekable();
        if lines.next().map(|(_, line)| line) != Some("*** Begin Patch") {
            return Err(syntax(1, "expected patch start"));
        }
        let mut operations = Vec::new();
        while let Some((line_no, line)) = lines.next() {
            if line == "*** End Patch" && lines.next().is_none() && !operations.is_empty() {
                return Ok(Self { operations });
            }
            if operations.len() >= MAX_OPERATIONS {
                return Err(PatchError::TooLarge);
            }
            let operation = if let Some(path) = line.strip_prefix("*** Add File: ") {
                let mut text = String::new();
                while let Some((_, line)) = lines.next_if(|(_, next)| next.starts_with('+')) {
                    text.push_str(&line[1..]);
                    text.push('\n');
                }
                Operation::Add {
                    path: path_arg(path)?,
                    text,
                }
            } else if let Some(path) = line.strip_prefix("*** Delete File: ") {
                Operation::Delete {
                    path: path_arg(path)?,
                }
            } else if let Some(path) = line.strip_prefix("*** Update File: ") {
                let destination = lines
                    .next_if(|(_, next)| next.starts_with("*** Move to: "))
                    .map(|(_, next)| path_arg(&next["*** Move to: ".len()..]))
                    .transpose()?;
                let mut hunks = Vec::new();
                while let Some((hunk_line, context)) =
                    lines.next_if(|(_, next)| *next == "@@" || next.starts_with("@@ "))
                {
                    let mut hunk = PatchHunk {
                        anchor: context.strip_prefix("@@ ").map(str::to_owned),
                        old: Vec::new(),
                        new: Vec::new(),
                        at_end: false,
                    };
                    while let Some((_, next)) =
                        lines.next_if(|(_, next)| next.starts_with([' ', '+', '-']))
                    {
                        if !next.starts_with('+') {
                            hunk.old.push(next[1..].to_owned());
                        }
                        if !next.starts_with('-') {
                            hunk.new.push(next[1..].to_owned());
                        }
                    }
                    hunk.at_end = lines
                        .next_if(|(_, next)| *next == "*** End of File")
                        .is_some();
                    if hunk.old == hunk.new {
                        return Err(syntax(hunk_line, "expected hunk changes"));
                    }
                    hunks.push(hunk);
                }
                if hunks.is_empty() && destination.is_none() {
                    return Err(syntax(line_no, "expected a hunk or destination"));
                }
                Operation::Update {
                    path: path_arg(path)?,
                    destination,
                    hunks,
                }
            } else {
                return Err(syntax(line_no, "unknown patch operation"));
            };
            operations.push(operation);
        }
        Err(syntax(text.lines().count(), "expected patch end"))
    }
}

#[derive(Debug)]
struct Entry {
    text: String,
    permissions: Option<Permissions>,
}

struct Change {
    path: PathBuf,
    before: Option<Entry>,
    after: Option<Entry>,
}

fn file_error(path: &Path, source: io::Error) -> PatchError {
    PatchError::File {
        path: path.to_owned(),
        source,
    }
}

fn verify_path(dir: &Dir, path: &Path) -> Result<(), PatchError> {
    let mut stem = PathBuf::new();
    for component in path.components() {
        stem.push(component);
        match dir.symlink_metadata(&stem) {
            Ok(metadata) if metadata.is_symlink() => {
                return Err(PatchError::UnsafePath(path.to_owned()));
            }
            Ok(_) => {
                let canonical = dir
                    .canonicalize(&stem)
                    .map_err(|err| file_error(path, err))?;
                if canonical != stem {
                    return Err(PatchError::UnsafePath(path.to_owned()));
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => break,
            Err(err) => return Err(file_error(path, err)),
        }
    }
    Ok(())
}

fn open_parent<'a>(
    root: &Dir,
    path: &'a Path,
    mut created: Option<&mut Vec<PathBuf>>,
) -> io::Result<(Dir, &'a OsStr)> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("missing patch path name"))?;
    let mut parent = root.try_clone()?;
    let mut prefix = PathBuf::new();
    if let Some(directory) = path.parent() {
        for part in directory.iter() {
            prefix.push(part);
            parent = match parent.open_dir_nofollow(part) {
                Ok(directory) => directory,
                Err(error) if error.kind() == io::ErrorKind::NotFound && created.is_some() => {
                    match parent.create_dir(part) {
                        Ok(()) => {
                            if let Some(created) = &mut created {
                                created.push(prefix.clone());
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                        Err(error) => return Err(error),
                    }
                    parent.open_dir_nofollow(part)?
                }
                Err(error) => return Err(error),
            };
        }
    }
    Ok((parent, name))
}

fn read_entry(dir: &Dir, path: &Path) -> Result<Option<Entry>, PatchError> {
    verify_path(dir, path)?;
    let mut options = OpenOptions::new();
    options.read(true).follow(FollowSymlinks::No).nonblock(true);
    let file = match open_parent(dir, path, None)
        .and_then(|(parent, leaf)| parent.open_with(leaf, &options))
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(file_error(path, error)),
    };
    let meta = file.metadata().map_err(|error| file_error(path, error))?;
    if !meta.is_file() {
        return Err(PatchError::UnsafePath(path.to_owned()));
    }
    let mut text = String::new();
    file.take(MAX_FILE_BYTES as u64 + 1)
        .read_to_string(&mut text)
        .map_err(|error| file_error(path, error))?;
    if text.len() > MAX_FILE_BYTES {
        return Err(PatchError::TooLarge);
    }
    Ok(Some(Entry {
        text,
        permissions: Some(meta.permissions()),
    }))
}

fn unique_match(lines: &[&str], sought: &[String], start: usize, at_end: bool) -> Option<usize> {
    if sought.is_empty() {
        return Some(if at_end { lines.len() } else { start });
    }
    let last = lines.len().checked_sub(sought.len())?;
    let first = if at_end { last.max(start) } else { start };
    let normalizers: [fn(&str) -> &str; 3] = [|text| text, str::trim_end, str::trim];
    for normalize in normalizers {
        let mut matches = (first..=last).filter(|&i| {
            lines[i..i + sought.len()]
                .iter()
                .zip(sought)
                .all(|(a, b)| normalize(a) == normalize(b))
        });
        if let Some(found) = matches.next() {
            return if matches.next().is_none() {
                Some(found)
            } else {
                None
            };
        }
    }
    None
}

fn replacement(path: &Path, text: &str, hunks: &[PatchHunk]) -> Result<String, PatchError> {
    if hunks.is_empty() {
        return Ok(text.to_owned());
    }
    let mut lines: Vec<_> = text.lines().collect();
    let mut start = 0;
    for hunk in hunks {
        let context_error = || PatchError::Context(path.to_owned());
        if let Some(anchor) = &hunk.anchor {
            start = unique_match(&lines, std::slice::from_ref(anchor), start, false)
                .ok_or_else(context_error)?
                + 1;
        }
        let offset =
            unique_match(&lines, &hunk.old, start, hunk.at_end).ok_or_else(context_error)?;
        lines.splice(
            offset..offset + hunk.old.len(),
            hunk.new.iter().map(String::as_str),
        );
        start = offset + hunk.new.len();
    }
    let separator = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let mut result = lines.join(separator);
    if !lines.is_empty() && (text.ends_with('\n') || text.is_empty()) {
        result.push_str(separator);
    }
    Ok(result)
}

fn prepare(dir: &Dir, document: &PatchDocument) -> Result<Vec<Change>, PatchError> {
    let mut seen = HashSet::new();
    let mut changes = Vec::new();
    let mut load = |path: &Path| {
        if !seen.insert(path.to_owned()) {
            return Err(PatchError::DuplicatePath(path.to_owned()));
        }
        read_entry(dir, path)
    };
    for operation in &document.operations {
        match operation {
            Operation::Add { path, text } => {
                if load(path)?.is_some() {
                    return Err(PatchError::Conflict(path.clone()));
                }
                changes.push(Change {
                    path: path.clone(),
                    before: None,
                    after: Some(Entry {
                        text: text.clone(),
                        permissions: None,
                    }),
                });
            }
            Operation::Delete { path } => {
                let before = load(path)?.ok_or_else(|| PatchError::Conflict(path.clone()))?;
                changes.push(Change {
                    path: path.clone(),
                    before: Some(before),
                    after: None,
                });
            }
            Operation::Update {
                path,
                destination,
                hunks,
            } => {
                let before = load(path)?.ok_or_else(|| PatchError::Conflict(path.clone()))?;
                let after = Entry {
                    text: replacement(path, &before.text, hunks)?,
                    permissions: before.permissions.clone(),
                };
                if after.text.len() > MAX_FILE_BYTES {
                    return Err(PatchError::TooLarge);
                }
                if let Some(destination) = destination {
                    if load(destination)?.is_some() {
                        return Err(PatchError::Conflict(destination.clone()));
                    }
                    changes.push(Change {
                        path: destination.clone(),
                        before: None,
                        after: Some(after),
                    });
                    changes.push(Change {
                        path: path.clone(),
                        before: Some(before),
                        after: None,
                    });
                } else {
                    changes.push(Change {
                        path: path.clone(),
                        before: Some(before),
                        after: Some(after),
                    });
                }
            }
        }
        let working_set: usize = changes
            .iter()
            .flat_map(|change| [&change.before, &change.after])
            .map(|entry| entry.as_ref().map_or(0, |entry| entry.text.len()))
            .sum();
        if working_set > MAX_WORKING_SET {
            return Err(PatchError::TooLarge);
        }
    }
    Ok(changes)
}

fn replace_entry(
    dir: &Dir,
    path: &Path,
    entry: Option<&Entry>,
    exists: bool,
    created: &mut Vec<PathBuf>,
) -> Result<(), PatchError> {
    verify_path(dir, path)?;
    let (parent, leaf) = open_parent(dir, path, entry.is_some().then_some(created))
        .map_err(|error| file_error(path, error))?;
    let Some(entry) = entry else {
        return parent
            .remove_file(leaf)
            .map_err(|error| file_error(path, error));
    };
    let temporary = format!(".patch-{}", Uuid::new_v4());
    let mut file = parent
        .open_with(&temporary, OpenOptions::new().create_new(true).write(true))
        .map_err(|error| file_error(path, error))?;
    let written = (|| {
        file.write_all(entry.text.as_bytes())?;
        if let Some(permissions) = &entry.permissions {
            file.set_permissions(permissions.clone())?;
        }
        file.sync_all()
    })();
    drop(file);
    let result = written.and_then(|()| {
        if exists {
            parent.rename(&temporary, &parent, leaf)
        } else {
            parent.hard_link(&temporary, &parent, leaf)
        }
    });
    let _ = parent.remove_file(&temporary);
    result.map_err(|error| file_error(path, error))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedFile {
    pub path: PathBuf,
    pub before: Option<String>,
    pub after: Option<String>,
}

/// Validates every target before the first write and restores applied entries on commit failure.
pub fn apply_patch_in_root(
    root: &Path,
    document: &PatchDocument,
) -> Result<Vec<AppliedFile>, PatchError> {
    let _guard = PATCH_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let root = root
        .canonicalize()
        .map_err(|err| file_error(Path::new("."), err))?;
    let dir = Dir::open_ambient_dir(&root, ambient_authority())
        .map_err(|err| file_error(Path::new("."), err))?;
    let changes = prepare(&dir, document)?;
    let mut created = Vec::new();
    for (i, change) in changes.iter().enumerate() {
        let before = change.before.as_ref().map(|entry| entry.text.as_str());
        let result = read_entry(&dir, &change.path).and_then(|current| {
            if current.as_ref().map(|entry| entry.text.as_str()) != before {
                return Err(PatchError::Conflict(change.path.clone()));
            }
            replace_entry(
                &dir,
                &change.path,
                change.after.as_ref(),
                before.is_some(),
                &mut created,
            )
        });
        if let Err(original) = result {
            let mut rollback_failed = false;
            for applied in changes[..i].iter().rev() {
                rollback_failed |= replace_entry(
                    &dir,
                    &applied.path,
                    applied.before.as_ref(),
                    applied.after.is_some(),
                    &mut created,
                )
                .is_err();
            }
            for directory in created.iter().rev() {
                if let Err(error) = open_parent(&dir, directory, None)
                    .and_then(|(parent, leaf)| parent.remove_dir(leaf))
                    && error.kind() != io::ErrorKind::NotFound
                {
                    rollback_failed = true;
                }
            }
            return if rollback_failed {
                Err(PatchError::Rollback {
                    original: Box::new(original),
                })
            } else {
                Err(original)
            };
        }
    }
    Ok(changes
        .into_iter()
        .map(|change| AppliedFile {
            path: change.path,
            before: change.before.map(|entry| entry.text),
            after: change.after.map(|entry| entry.text),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_matching_rejects_unanchored_duplicate_edits() {
        let text = "header\nline\nsection\nline\n";
        let change = PatchHunk {
            anchor: None,
            old: vec!["line".into()],
            new: vec!["changed".into()],
            at_end: false,
        };
        let path = Path::new("fixture.txt");
        assert!(matches!(
            replacement(path, text, std::slice::from_ref(&change)),
            Err(PatchError::Context(_))
        ));
        let anchored = PatchHunk {
            anchor: Some("section".into()),
            ..change
        };
        assert!(
            matches!(replacement(path, text, &[anchored]), Ok(result) if result == "header\nline\nsection\nchanged\n")
        );
    }
}
