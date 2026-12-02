use serde_json::{Map, Value};

pub fn resolve_harness_model(
    harness_id: Option<&str>,
    provider_id: Option<&str>,
    model_id: Option<&str>,
    model_label: Option<&str>,
) -> (Option<String>, Option<String>, String) {
    let mapped = match harness_id.map(str::trim).filter(|s| !s.is_empty()) {
        Some("cloud") => Some(("hacos-cloud", "hacos-cloud", "hacos-cloud/hacos-cloud")),
        Some("codex") => Some(("harness-codex", "gpt-5.4", "codex/gpt-5.4")),
        Some("claude") => Some(("harness-claude", "sonnet", "claude/sonnet")),
        Some("pi") => Some(("harness-pi", "pi-default", "pi/pi-default")),
        Some("agy") => Some(("harness-agy", "agy-default", "agy/agy-default")),
        Some("acp") => Some(("harness-acp", "acp:default", "acp/acp:default")),
        _ => None,
    };

    let explicit_provider = provider_id.map(str::trim).filter(|s| !s.is_empty());
    let explicit_model = model_id.map(str::trim).filter(|s| !s.is_empty());

    let resolved_provider = explicit_provider
        .map(ToString::to_string)
        .or_else(|| mapped.map(|(p, _, _)| p.to_string()));
    let resolved_model = explicit_model
        .map(ToString::to_string)
        .or_else(|| mapped.map(|(_, id, _)| id.to_string()));

    let resolved_label = model_label
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| {
            if let Some((_, _, lbl)) =
                mapped.filter(|_| explicit_provider.is_none() && explicit_model.is_none())
            {
                lbl.to_string()
            } else if let Some(mid) = &resolved_model {
                format!(
                    "{}/{}",
                    resolved_provider.as_deref().unwrap_or("local"),
                    mid
                )
            } else {
                "hacos-native".to_string()
            }
        });

    (resolved_provider, resolved_model, resolved_label)
}

pub fn resolve_local_directory(
    requested: Option<&str>,
    project_key: Option<&str>,
    project_dirs: &Map<String, Value>,
    inherited_projects: &Map<String, Value>,
    fallback_cwd: &str,
) -> String {
    if let Some(req) = requested.map(str::trim).filter(|s| !s.is_empty()) {
        return req.to_string();
    }
    if let Some(pk) = project_key.map(str::trim).filter(|s| !s.is_empty())
        && let Some(dir) = project_dirs
            .get(pk)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        return dir.to_string();
    }
    if let Some(dir) = project_dirs
        .values()
        .find_map(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return dir.to_string();
    }
    if let Some(dir) = inherited_projects
        .values()
        .find_map(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return dir.to_string();
    }
    fallback_cwd.to_string()
}

pub fn format_local_context_prompt(
    bundle: &Value,
    prompt: &str,
    project_key: Option<&str>,
) -> String {
    let title = bundle
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("Shared AI Room");
    let room_id = bundle.get("room_id").and_then(Value::as_str).unwrap_or("");
    let checkpoint = bundle
        .get("checkpoint_text")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");

    let project_list = bundle
        .get("projects")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|p| {
                    let key = p.get("project_key").and_then(Value::as_str).unwrap_or("");
                    let branch = p
                        .get("default_branch")
                        .and_then(Value::as_str)
                        .unwrap_or("main");
                    format!("- {key} ({branch})")
                })
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();

    let node_list = bundle
        .get("online_nodes")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|n| {
                    let node_id = n.get("node_id").and_then(Value::as_str).unwrap_or("");
                    let display_name = n
                        .get("display_name")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let caps = n
                        .get("capabilities")
                        .and_then(Value::as_array)
                        .map(|c| {
                            c.iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(", ")
                        })
                        .unwrap_or_default();
                    format!("- {node_id}: {display_name} [{caps}]")
                })
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();

    let events = bundle
        .get("recent_events")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let start_idx = events.len().saturating_sub(24);
    let history_lines = events[start_idx..]
        .iter()
        .filter_map(|ev| {
            let ev_type = ev.get("event_type").and_then(Value::as_str).unwrap_or("");
            let actor = ev
                .get("actor_name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    ev.get("actor_open_id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or("system");
            let payload = ev.get("payload").unwrap_or(&Value::Null);
            match ev_type {
                "user_message" | "steer_message" => {
                    let text = payload.get("text").and_then(Value::as_str).unwrap_or("");
                    Some(format!("{actor}: {text}"))
                }
                "assistant_final" => {
                    let runner = ev.get("runner_kind").and_then(Value::as_str).unwrap_or("");
                    let model = ev.get("model_label").and_then(Value::as_str).unwrap_or("");
                    let text = payload.get("text").and_then(Value::as_str).unwrap_or("");
                    Some(format!("AI ({runner}/{model}): {text}"))
                }
                "route_decided" => {
                    let target = payload
                        .get("target_user_name")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let reason = payload.get("reason").and_then(Value::as_str).unwrap_or("");
                    Some(format!("[Route] {target}: {reason}"))
                }
                _ => None,
            }
        })
        .collect::<Vec<_>>()
        .join("\n");

    let mut sections = vec![
        format!("<shared_room_context room_id=\"{room_id}\" title=\"{title}\">"),
        format!(
            "Projects:\n{}",
            if project_list.is_empty() {
                "(none)"
            } else {
                &project_list
            }
        ),
        format!(
            "Online member machines:\n{}",
            if node_list.is_empty() {
                "(none)"
            } else {
                &node_list
            }
        ),
    ];
    if !checkpoint.is_empty() {
        sections.push(format!("Room summary:\n{checkpoint}"));
    }
    if !history_lines.is_empty() {
        sections.push(format!("Recent discussion:\n{history_lines}"));
    }
    sections.push(
        "When executing on another member's machine or syncing patches across machines, use `hacos_room` with this room_id. Never expose raw local paths from peers.".to_string(),
    );
    sections.push("</shared_room_context>".to_string());
    if let Some(pk) = project_key.filter(|s| !s.is_empty()) {
        sections.push(format!("[Target project: {pk}]"));
    }
    sections.push(prompt.to_string());

    sections.join("\n\n")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SidecarStepOutcome {
    pub done: bool,
    pub model_label: String,
    pub sent_text: String,
    pub text_delta: Option<String>,
    pub fail_error: Option<String>,
    pub final_text: Option<String>,
}

fn value_is_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|x| x != 0.0 && !x.is_nan()),
        Value::String(s) => !s.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

pub fn evaluate_sidecar_messages(
    messages: &[Value],
    user_message_id: &str,
    sent_text: &str,
    current_model_label: &str,
) -> SidecarStepOutcome {
    let user_idx = messages.iter().position(|m| {
        m.get("type").and_then(Value::as_str) == Some("user")
            && m.get("id").and_then(Value::as_str) == Some(user_message_id)
    });

    let assistant = if let Some(idx) = user_idx {
        messages[idx + 1..]
            .iter()
            .find(|m| m.get("type").and_then(Value::as_str) == Some("assistant"))
    } else {
        messages
            .iter()
            .find(|m| m.get("type").and_then(Value::as_str) == Some("assistant"))
    };

    let idle = if let Some(idx) = user_idx {
        messages[idx + 1..]
            .iter()
            .find(|m| m.get("type").and_then(Value::as_str) == Some("idle"))
    } else {
        messages
            .iter()
            .find(|m| m.get("type").and_then(Value::as_str) == Some("idle"))
    };

    let mut next_model_label = current_model_label.to_string();
    let mut next_sent = sent_text.to_string();
    let mut text_delta = None;
    let mut fail_error = None;
    let mut final_text = None;
    let mut done = false;

    if let Some(ast) = assistant {
        if let Some(model) = ast.get("model")
            && let Some(mid) = model.get("id").and_then(Value::as_str)
            && !mid.is_empty()
        {
            let pid = model
                .get("providerID")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("local");
            next_model_label = format!("{pid}/{mid}");
        }

        let text = ast
            .get("content")
            .and_then(Value::as_array)
            .map(|parts| {
                parts
                    .iter()
                    .filter(|p| p.get("type").and_then(Value::as_str) == Some("text"))
                    .filter_map(|p| p.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default();

        if text.len() > next_sent.len() && text.starts_with(&next_sent) {
            let delta = text[next_sent.len()..].to_string();
            next_sent = text.clone();
            text_delta = Some(delta);
        } else if !text.is_empty() && text != next_sent {
            next_sent = text.clone();
        }

        if let Some(err) = ast.get("error").filter(|v| value_is_truthy(v)) {
            done = true;
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    err.get("type")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or("Local model failed");
            fail_error = Some(msg.to_string());
        } else {
            let completed = ast
                .get("time")
                .and_then(|t| t.get("completed"))
                .is_some_and(value_is_truthy);
            if completed || idle.is_some() {
                done = true;
                let final_body = if !text.is_empty() {
                    text
                } else if !next_sent.is_empty() {
                    next_sent.clone()
                } else {
                    "(本地模型完成)".to_string()
                };
                final_text = Some(final_body);
            }
        }
    }

    SidecarStepOutcome {
        done,
        model_label: next_model_label,
        sent_text: next_sent,
        text_delta,
        fail_error,
        final_text,
    }
}
