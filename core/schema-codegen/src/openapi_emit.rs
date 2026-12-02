//! Emits OpenAPI 3.1.0 JSON from the declarative workspace schema and MDP schemas.

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use crate::{WorkspaceApiSpec, WorkspaceEntity, mdp::MdpDocument};

fn json_type(kind: &str) -> Value {
    match kind {
        "string" => json!({ "type": "string" }),
        "int" | "i64" => json!({ "type": "integer", "format": "int64" }),
        "bool" => json!({ "type": "boolean" }),
        "string_list" => json!({ "type": "array", "items": { "type": "string" } }),
        _ => json!({ "type": "object", "additionalProperties": true }),
    }
}

fn entity_schema(entity: &WorkspaceEntity) -> Value {
    let mut props = Map::new();
    let mut required = Vec::new();
    for field in &entity.fields {
        props.insert(field.name.clone(), json_type(&field.kind));
        if field.required {
            required.push(Value::String(field.name.clone()));
        }
    }
    json!({
        "type": "object",
        "properties": Value::Object(props),
        "required": Value::Array(required),
        "additionalProperties": false
    })
}

fn response_schema(spec: &str) -> Value {
    if let Some(item) = spec.strip_suffix("[]") {
        if item == "json" {
            return json!({ "type": "array", "items": { "type": "object" } });
        }
        return json!({
            "type": "array",
            "items": { "$ref": format!("#/components/schemas/{item}") }
        });
    }
    if spec == "json" {
        json!({ "type": "object", "additionalProperties": true })
    } else {
        json!({ "$ref": format!("#/components/schemas/{spec}") })
    }
}

pub fn emit_openapi(api: &WorkspaceApiSpec, mdp_docs: &[MdpDocument], digest: &str) -> Result<String, serde_json::Error> {
    let mut schemas: BTreeMap<String, Value> = BTreeMap::new();
    for entity in &api.entities {
        schemas.insert(entity.name.clone(), entity_schema(entity));
    }
    for doc in mdp_docs {
        for section in &doc.sections {
            let mut props = Map::new();
            let mut required = Vec::new();
            for field in &section.fields {
                let mut schema_obj = json_type(&field.field_type);
                if let Value::Object(ref mut m) = schema_obj {
                    if !field.enum_values.is_empty() {
                        m.insert(
                            "enum".to_owned(),
                            Value::Array(field.enum_values.iter().cloned().map(Value::String).collect()),
                        );
                    }
                    if let Some(max_len) = field.max_len {
                        m.insert("maxLength".to_owned(), json!(max_len));
                    }
                }
                props.insert(field.name.clone(), schema_obj);
                if field.required {
                    required.push(Value::String(field.name.clone()));
                }
            }
            schemas.insert(
                format!("Mdp{}", section.name.replace('.', "")),
                json!({
                    "type": "object",
                    "properties": Value::Object(props),
                    "required": Value::Array(required),
                }),
            );
        }
    }

    let mut paths: BTreeMap<String, Map<String, Value>> = BTreeMap::new();
    for ep in &api.endpoints {
        let method = ep.method.to_ascii_lowercase();
        let mut op_obj = Map::new();
        op_obj.insert("operationId".to_owned(), Value::String(ep.id.clone()));
        op_obj.insert("summary".to_owned(), Value::String(ep.summary.clone()));
        if let Some(ref req) = ep.request {
            op_obj.insert(
                "requestBody".to_owned(),
                json!({
                    "required": true,
                    "content": {
                        "application/json": { "schema": response_schema(req) }
                    }
                }),
            );
        }
        op_obj.insert(
            "responses".to_owned(),
            json!({
                "200": {
                    "description": "OK",
                    "content": {
                        "application/json": { "schema": response_schema(&ep.response) }
                    }
                }
            }),
        );
        paths
            .entry(ep.path.clone())
            .or_default()
            .insert(method, Value::Object(op_obj));
    }

    let doc = json!({
        "openapi": "3.1.0",
        "info": {
            "title": api.title,
            "version": api.version,
            "description": api.description,
            "x-hacos-schema-digest": digest,
        },
        "paths": paths,
        "components": {
            "schemas": schemas,
        }
    });
    let mut rendered = serde_json::to_string_pretty(&doc)?;
    rendered.push('\n');
    Ok(rendered)
}
