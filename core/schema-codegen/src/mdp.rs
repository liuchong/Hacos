//! Parses `.schema.mdp` Markdown schema tables into structured contract definitions.

use std::{fs, path::Path};

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MdpError {
    #[error("failed reading schema {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid schema {path}: {reason}")]
    Parse { path: String, reason: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MdpField {
    pub name: String,
    pub field_type: String,
    pub required: bool,
    pub enum_values: Vec<String>,
    pub max_len: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MdpSection {
    pub name: String,
    pub fields: Vec<MdpField>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MdpDocument {
    pub file_name: String,
    pub root_section: String,
    pub sections: Vec<MdpSection>,
}

fn split_table_cells(line: &str) -> Vec<String> {
    let trimmed = line.trim();
    let inner = trimmed
        .strip_prefix('|')
        .unwrap_or(trimmed)
        .strip_suffix('|')
        .unwrap_or(trimmed);
    inner.split('|').map(|c| c.trim().to_owned()).collect()
}

fn is_separator_row(cells: &[String]) -> bool {
    !cells.is_empty()
        && cells
            .iter()
            .all(|cell| !cell.is_empty() && cell.chars().all(|c| c == '-' || c == ':'))
}

/// Parses every `*.schema.mdp` file in `dir`, returning sorted documents by file name.
pub fn load_mdp_dir(dir: &Path) -> Result<Vec<MdpDocument>, MdpError> {
    let entries = fs::read_dir(dir).map_err(|source| MdpError::Io {
        path: dir.display().to_string(),
        source,
    })?;
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| MdpError::Io {
            path: dir.display().to_string(),
            source,
        })?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("mdp") {
            paths.push(path);
        }
    }
    paths.sort();

    let mut docs = Vec::with_capacity(paths.len());
    for path in paths {
        docs.push(parse_mdp_file(&path)?);
    }
    Ok(docs)
}

pub fn parse_mdp_file(path: &Path) -> Result<MdpDocument, MdpError> {
    let raw = fs::read_to_string(path).map_err(|source| MdpError::Io {
        path: path.display().to_string(),
        source,
    })?;
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("schema.mdp")
        .to_owned();
    parse_mdp_str(&file_name, &raw)
}

pub fn parse_mdp_str(file_name: &str, raw: &str) -> Result<MdpDocument, MdpError> {
    let mut current_heading: Option<String> = None;
    let mut section_names: Vec<String> = Vec::new();
    let mut parsed_sections: Vec<MdpSection> = Vec::new();
    let mut headers: Option<Vec<String>> = None;

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(heading) = trimmed.strip_prefix("# ") {
            let name = heading.trim().to_owned();
            if name != "Sections" {
                parsed_sections.push(MdpSection {
                    name: name.clone(),
                    fields: Vec::new(),
                });
            }
            current_heading = Some(name);
            headers = None;
            continue;
        }
        if !trimmed.starts_with('|') {
            continue;
        }
        let cells = split_table_cells(trimmed);
        if is_separator_row(&cells) {
            continue;
        }
        if headers.is_none() {
            headers = Some(cells);
            continue;
        }
        let Some(ref cols) = headers else {
            continue;
        };
        let Some(ref heading) = current_heading else {
            return Err(MdpError::Parse {
                path: file_name.to_owned(),
                reason: "table row appeared outside section heading".to_owned(),
            });
        };
        let get_col = |target: &str| -> String {
            cols.iter()
                .position(|c| c.eq_ignore_ascii_case(target))
                .and_then(|idx| cells.get(idx))
                .cloned()
                .unwrap_or_default()
        };

        if heading == "Sections" {
            let name = get_col("name");
            if !name.is_empty() {
                section_names.push(name);
            }
            continue;
        }

        let name = get_col("name");
        if name.is_empty() {
            continue;
        }
        let field_type = get_col("type");
        let required = get_col("required").eq_ignore_ascii_case("true");
        let enum_values: Vec<String> = get_col("enum")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect();
        let max_len = get_col("max_len").parse::<usize>().ok();

        if let Some(section) = parsed_sections.iter_mut().find(|s| &s.name == heading) {
            section.fields.push(MdpField {
                name,
                field_type,
                required,
                enum_values,
                max_len,
            });
        }
    }

    let root_section = section_names
        .first()
        .cloned()
        .or_else(|| parsed_sections.first().map(|s| s.name.clone()))
        .unwrap_or_default();

    Ok(MdpDocument {
        file_name: file_name.to_owned(),
        root_section,
        sections: parsed_sections,
    })
}
