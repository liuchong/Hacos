use crate::mdp::{self, Report};
use serde::Serialize;
use serde_json::Value;

#[derive(Clone, Debug, Serialize)]
pub struct SchemaEntry {
    pub name: &'static str,
    pub schema_mdp: &'static str,
}

const SCHEMAS: &[SchemaEntry] = &[
    SchemaEntry {
        name: "collab-envelope",
        schema_mdp: include_str!("../../../server/schemas/collab-envelope.schema.mdp"),
    },
    SchemaEntry {
        name: "presence",
        schema_mdp: include_str!("../../../server/schemas/presence.schema.mdp"),
    },
    SchemaEntry {
        name: "request",
        schema_mdp: include_str!("../../../server/schemas/request.schema.mdp"),
    },
    SchemaEntry {
        name: "broadcast",
        schema_mdp: include_str!("../../../server/schemas/broadcast.schema.mdp"),
    },
    SchemaEntry {
        name: "process-share",
        schema_mdp: include_str!("../../../server/schemas/process-share.schema.mdp"),
    },
    SchemaEntry {
        name: "handoff",
        schema_mdp: include_str!("../../../server/schemas/handoff.schema.mdp"),
    },
    SchemaEntry {
        name: "ack",
        schema_mdp: include_str!("../../../server/schemas/ack.schema.mdp"),
    },
];

/// Lists all embedded MDS/0.1 collaboration schemas.
pub fn list_schemas() -> &'static [SchemaEntry] {
    SCHEMAS
}

/// Returns the raw `.schema.mdp` source for `name` if registered.
pub fn get_schema_source(name: &str) -> Option<&'static str> {
    SCHEMAS
        .iter()
        .find(|entry| entry.name == name)
        .map(|entry| entry.schema_mdp)
}

/// Parses and validates an MDP/1.1 document against the named MDS/0.1 schema.
pub fn validate_mdp_document(schema_name: &str, mdp_text: &str) -> Result<Report, String> {
    let schema_src =
        get_schema_source(schema_name).ok_or_else(|| format!("unknown schema: {schema_name}"))?;
    let schema_val = mdp::parse(schema_src).map_err(|err| format!("schema parse error: {err}"))?;
    let data_val = mdp::parse(mdp_text).map_err(|err| err.to_string())?;
    Ok(mdp::validate(&data_val, &schema_val))
}

/// Validates a parsed JSON value against the named MDS/0.1 schema.
pub fn validate_value(schema_name: &str, data: &Value) -> Result<Report, String> {
    let schema_src =
        get_schema_source(schema_name).ok_or_else(|| format!("unknown schema: {schema_name}"))?;
    let schema_val = mdp::parse(schema_src).map_err(|err| format!("schema parse error: {err}"))?;
    Ok(mdp::validate(data, &schema_val))
}
