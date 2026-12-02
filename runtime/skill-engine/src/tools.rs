use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use llm_gateway::ToolDefinition;
use serde::Deserialize;
use serde_json::{Value, json};
use tool_runtime::{RuntimeTool, ToolAccess, ToolContext, ToolError, ToolOutcome, ToolRegistry};

use crate::{Skill, SkillEngine};

#[derive(Clone, Copy)]
enum Operation {
    Save,
    List,
    Delete,
    Supersede,
}

struct SkillTool {
    engine: Arc<SkillEngine>,
    operation: Operation,
}

impl SkillEngine {
    pub fn register_tools(self: &Arc<Self>, registry: &mut ToolRegistry) -> Result<(), ToolError> {
        for operation in [
            Operation::Save,
            Operation::List,
            Operation::Delete,
            Operation::Supersede,
        ] {
            registry.register(Arc::new(SkillTool {
                engine: Arc::clone(self),
                operation,
            }))?;
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delete {
    name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Supersede {
    old: String,
    replacement: Skill,
}

fn now_seconds() -> i64 {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    i64::try_from(seconds).unwrap_or(i64::MAX)
}

#[async_trait]
impl RuntimeTool for SkillTool {
    fn definition(&self) -> ToolDefinition {
        let skill = json!({
            "type":"object","properties":{"name":{"type":"string"},"description":{"type":"string"},"body":{"type":"string"}},
            "required":["name","description","body"],"additionalProperties":false
        });
        let (name, description, input_schema) = match self.operation {
            Operation::Save => ("save_skill", "Save a learned skill in this chat.", skill),
            Operation::List => (
                "list_skills",
                "List static and learned skills available to this chat.",
                json!({
                    "type":"object","additionalProperties":false
                }),
            ),
            Operation::Delete => (
                "delete_skill",
                "Remove a learned skill in this chat.",
                json!({
                    "type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false
                }),
            ),
            Operation::Supersede => (
                "supersede_skill",
                "Atomically replace a learned skill with a new named skill.",
                json!({
                    "type":"object","properties":{"old":{"type":"string"},"replacement":skill},
                    "required":["old","replacement"],"additionalProperties":false
                }),
            ),
        };
        ToolDefinition {
            name: name.into(),
            description: description.into(),
            input_schema,
        }
    }

    fn access(&self) -> ToolAccess {
        if matches!(self.operation, Operation::List) {
            ToolAccess::ReadOnly
        } else {
            ToolAccess::Mutating
        }
    }

    async fn invoke(&self, context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        let scope = &context.chat;
        let now = now_seconds();
        let result = match self.operation {
            Operation::Save => {
                let skill: Skill = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
                self.engine
                    .save_skill(scope, skill, now)
                    .await
                    .map(|()| json!({"saved":true}))
            }
            Operation::List => {
                if !args.as_object().is_some_and(serde_json::Map::is_empty) {
                    return Err(ToolError::Invalid);
                }
                self.engine.list_skills(scope).await.map(|skills| json!({
                    "skills": skills.into_iter().map(|skill| json!({"name":skill.name,"description":skill.description})).collect::<Vec<_>>()
                }))
            }
            Operation::Delete => {
                let input: Delete = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
                self.engine
                    .delete_skill(scope, &input.name)
                    .await
                    .map(|deleted| json!({"deleted":deleted}))
            }
            Operation::Supersede => {
                let input: Supersede =
                    serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
                self.engine
                    .supersede(scope, &input.old, input.replacement, now)
                    .await
                    .map(|()| json!({"superseded":true}))
            }
        };
        result
            .map(ToolOutcome::value)
            .map_err(|error| ToolError::Execution(error.to_string()))
    }
}
