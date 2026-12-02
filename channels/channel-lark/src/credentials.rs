use serde_json::{Map, Value, json};
use std::path::Path;

pub fn normalize_region(raw: Option<&str>) -> &'static str {
    let lower = raw.unwrap_or("").trim().to_ascii_lowercase();
    if lower.contains("feishu") {
        "feishu"
    } else {
        "lark"
    }
}

pub fn load_credentials(file_path: &str) -> Value {
    match std::fs::read_to_string(file_path) {
        Ok(raw) => match serde_json::from_str::<Value>(&raw) {
            Ok(Value::Object(map)) => Value::Object(map),
            _ => json!({}),
        },
        Err(_) => json!({}),
    }
}

pub fn save_credentials(file_path: &str, creds: &Value) -> Result<(), String> {
    let path = Path::new(file_path);
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create credentials dir: {e}"))?;
    }
    let serialized = serde_json::to_string_pretty(creds)
        .map_err(|e| format!("failed to serialize lark credentials: {e}"))?;
    std::fs::write(path, serialized).map_err(|e| format!("failed to write lark credentials: {e}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

pub fn read_cli_app_config(cli_config_path: &str) -> Option<Value> {
    let raw = std::fs::read_to_string(cli_config_path).ok()?;
    let parsed: Value = serde_json::from_str(&raw).ok()?;
    let first = parsed.get("apps")?.as_array()?.first()?;
    let app_id = first.get("appId")?.as_str()?.trim();
    if app_id.is_empty() {
        return None;
    }
    let secret = first
        .get("appSecret")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let region = normalize_region(first.get("brand").and_then(Value::as_str));

    let mut out = Map::new();
    out.insert("appId".to_string(), json!(app_id));
    if let Some(sec) = secret {
        out.insert("appSecret".to_string(), json!(sec));
    }
    out.insert("region".to_string(), json!(region));
    Some(Value::Object(out))
}

pub fn build_config_summary(creds: &Value, cli: Option<&Value>) -> Value {
    let app_id = creds
        .get("appId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let app_secret = creds
        .get("appSecret")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let region = creds
        .get("region")
        .and_then(Value::as_str)
        .unwrap_or("lark");
    let auth_mode = creds
        .get("authMode")
        .and_then(Value::as_str)
        .unwrap_or("bot");

    let mut out = Map::new();
    out.insert(
        "configured".to_string(),
        json!(app_id.is_some() && app_secret.is_some()),
    );
    if let Some(aid) = app_id {
        out.insert("appId".to_string(), json!(aid));
    }
    out.insert("hasAppSecret".to_string(), json!(app_secret.is_some()));
    out.insert("region".to_string(), json!(region));
    out.insert("authMode".to_string(), json!(auth_mode));
    out.insert("cliAvailable".to_string(), json!(cli.is_some()));
    if let Some(c) = cli {
        if let Some(caid) = c.get("appId").and_then(Value::as_str) {
            out.insert("cliAppId".to_string(), json!(caid));
        }
        if let Some(creg) = c.get("region").and_then(Value::as_str) {
            out.insert("cliRegion".to_string(), json!(creg));
        }
    }
    Value::Object(out)
}

pub fn handle_creds_action(action: &str, payload: &Value) -> Result<Value, String> {
    match action {
        "creds.load" => {
            let file_path = req_str(payload, "filePath")?;
            Ok(load_credentials(file_path))
        }
        "creds.save" => {
            let file_path = req_str(payload, "filePath")?;
            let creds = payload
                .get("creds")
                .ok_or_else(|| "missing 'creds' object".to_string())?;
            save_credentials(file_path, creds)?;
            Ok(json!({ "ok": true }))
        }
        "creds.readCliConfig" => {
            let cli_path = req_str(payload, "cliConfigPath")?;
            Ok(read_cli_app_config(cli_path).unwrap_or(Value::Null))
        }
        "creds.configSummary" => {
            let file_path = req_str(payload, "filePath")?;
            let cli_path = req_str(payload, "cliConfigPath")?;
            let creds = load_credentials(file_path);
            let cli = read_cli_app_config(cli_path);
            Ok(build_config_summary(&creds, cli.as_ref()))
        }
        "creds.importFromCli" => {
            let file_path = req_str(payload, "filePath")?;
            let cli_path = req_str(payload, "cliConfigPath")?;
            let cli = read_cli_app_config(cli_path)
                .ok_or_else(|| "本机未检测到 lark-cli 应用配置".to_string())?;
            let mut next = match load_credentials(file_path) {
                Value::Object(map) => map,
                _ => Map::new(),
            };
            let prev_has_secret = next
                .get("appSecret")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
            let cli_app_id = cli
                .get("appId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let cli_region = cli
                .get("region")
                .and_then(Value::as_str)
                .unwrap_or("lark")
                .to_string();
            let cli_secret = cli
                .get("appSecret")
                .and_then(Value::as_str)
                .map(ToString::to_string);

            next.insert("appId".to_string(), json!(cli_app_id));
            if let Some(ref sec) = cli_secret {
                next.insert("appSecret".to_string(), json!(sec));
            }
            next.insert("region".to_string(), json!(cli_region));
            if !next.contains_key("authMode") {
                next.insert("authMode".to_string(), json!("bot"));
            }
            let saved_val = Value::Object(next);
            save_credentials(file_path, &saved_val)?;
            let mut summary = match build_config_summary(&saved_val, Some(&cli)) {
                Value::Object(m) => m,
                _ => Map::new(),
            };
            summary.insert("appId".to_string(), json!(cli_app_id));
            summary.insert("region".to_string(), json!(cli_region));
            summary.insert(
                "configured".to_string(),
                json!(cli_secret.is_some() || prev_has_secret),
            );
            Ok(json!({
                "creds": saved_val,
                "summary": Value::Object(summary),
            }))
        }
        other => Err(format!("unknown lark creds action: {other}")),
    }
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}
