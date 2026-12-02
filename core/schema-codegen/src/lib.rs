//! Deterministic contract generator producing Rust DTOs, OpenAPI JSON, and Eliscript bindings
//! from `hacos.manifest.toml` + `server/schemas/`.

pub mod eli_emit;
pub mod mdp;
pub mod openapi_emit;
pub mod rust_emit;

use std::{
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Deserialize)]
struct RootManifest {
    codegen: CodegenPaths,
}

#[derive(Debug, Clone, Deserialize)]
struct CodegenPaths {
    schemas_dir: String,
    rust_out: String,
    openapi_out: String,
    eli_out_dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceField {
    pub name: String,
    pub kind: String,
    pub required: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceEntity {
    pub name: String,
    pub fields: Vec<WorkspaceField>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceEndpoint {
    pub id: String,
    pub op: String,
    pub method: String,
    pub path: String,
    pub summary: String,
    #[serde(default)]
    pub request: Option<String>,
    pub response: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceApiSpec {
    pub version: String,
    pub title: String,
    pub description: String,
    pub entities: Vec<WorkspaceEntity>,
    pub endpoints: Vec<WorkspaceEndpoint>,
}

#[derive(Debug, Clone)]
pub struct CodegenSummary {
    pub digest: String,
    pub written_files: Vec<PathBuf>,
}

fn compute_schema_digest(api_raw: &str, mdp_docs: &[mdp::MdpDocument]) -> Result<String, anyhow::Error> {
    let mut hasher = Sha256::new();
    hasher.update(api_raw.as_bytes());
    let mdp_json = serde_json::to_string(mdp_docs)?;
    hasher.update(mdp_json.as_bytes());
    Ok(format!("{:x}", hasher.finalize())[..16].to_owned())
}

fn sync_file(path: &Path, expected: &str, check_only: bool) -> anyhow::Result<bool> {
    if check_only {
        let current = fs::read_to_string(path)
            .with_context(|| format!("generated file missing for --check: {}", path.display()))?;
        if current != expected {
            bail!(
                "generated artifact out of sync (run `cargo x codegen`): {}",
                path.display()
            );
        }
        return Ok(false);
    }
    if let Ok(existing) = fs::read_to_string(path)
        && existing == expected
    {
        return Ok(false);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, expected).with_context(|| format!("failed writing {}", path.display()))?;
    Ok(true)
}

/// Generates or verifies (`check_only = true`) all cross-stack codegen targets inside `repo_root`.
pub fn generate_all(repo_root: &Path, check_only: bool) -> anyhow::Result<CodegenSummary> {
    let manifest_raw = fs::read_to_string(repo_root.join("hacos.manifest.toml"))
        .context("failed reading hacos.manifest.toml")?;
    let manifest: RootManifest = toml::from_str(&manifest_raw)?;

    let schemas_dir = repo_root.join(&manifest.codegen.schemas_dir);
    let api_path = schemas_dir.join("workspace-api.json");
    let api_raw = fs::read_to_string(&api_path)
        .with_context(|| format!("failed reading {}", api_path.display()))?;
    let api: WorkspaceApiSpec = serde_json::from_str(&api_raw)
        .with_context(|| format!("invalid JSON in {}", api_path.display()))?;
    let mdp_docs = mdp::load_mdp_dir(&schemas_dir)?;
    let digest = compute_schema_digest(&api_raw, &mdp_docs)?;

    let rust_src = rust_emit::emit_rust(&api, &mdp_docs, &digest);
    let openapi_src = openapi_emit::emit_openapi(&api, &mdp_docs, &digest)?;
    let eli_types = eli_emit::emit_eli_types(&api, &mdp_docs, &digest);
    let eli_client = eli_emit::emit_eli_client(&api, &digest);
    let eli_events = eli_emit::emit_eli_events(&digest);

    let eli_dir = repo_root.join(&manifest.codegen.eli_out_dir);
    let targets = [
        (repo_root.join(&manifest.codegen.rust_out), rust_src),
        (repo_root.join(&manifest.codegen.openapi_out), openapi_src),
        (eli_dir.join("types.eli"), eli_types),
        (eli_dir.join("client.eli"), eli_client),
        (eli_dir.join("events.eli"), eli_events),
    ];

    let mut written_files = Vec::new();
    for (path, content) in targets {
        if sync_file(&path, &content, check_only)? {
            written_files.push(path);
        }
    }

    Ok(CodegenSummary {
        digest,
        written_files,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_mdp_and_emits_rust_openapi_and_eli() -> anyhow::Result<()> {
        let doc = mdp::parse_mdp_str(
            "sample.schema.mdp",
            "# Sections\n| name | kind |\n| --- | --- |\n| Sample | object |\n# Sample\n| name | type | required | enum | max_len |\n| --- | --- | --- | --- | --- |\n| id | string | true | | 64 |\n| ref | string | false | a, b | 16 |\n",
        )?;
        assert_eq!(doc.root_section, "Sample");
        assert_eq!(doc.sections[0].fields.len(), 2);

        let api = WorkspaceApiSpec {
            version: "1.0.0".into(),
            title: "Test".into(),
            description: "Desc".into(),
            entities: vec![WorkspaceEntity {
                name: "Item".into(),
                fields: vec![WorkspaceField {
                    name: "id".into(),
                    kind: "string".into(),
                    required: true,
                }],
            }],
            endpoints: vec![WorkspaceEndpoint {
                id: "list_items".into(),
                op: "api-list-items".into(),
                method: "GET".into(),
                path: "/api/v1/items".into(),
                summary: "List items".into(),
                request: None,
                response: "Item[]".into(),
            }],
        };

        let rust = rust_emit::emit_rust(&api, std::slice::from_ref(&doc), "deadbeef");
        assert!(rust.contains("pub struct MdpSample"));
        assert!(rust.contains("pub ref_id: Option<String>"));
        let openapi = openapi_emit::emit_openapi(&api, std::slice::from_ref(&doc), "deadbeef")?;
        assert!(openapi.contains("\"openapi\": \"3.1.0\""));
        let eli = eli_emit::emit_eli_client(&api, "deadbeef");
        assert!(eli.contains("(defun api-list-items (transport params)"));
        Ok(())
    }
}
