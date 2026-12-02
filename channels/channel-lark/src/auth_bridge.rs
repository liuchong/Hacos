use crate::credentials::{load_credentials, normalize_region, save_credentials};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use reqwest::Client;
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

const TOKEN_REFRESH_LEEWAY_MS: i64 = 90_000;

const DIRECT_USER_OAUTH_SCOPES: &str = "contact:user.base:readonly offline_access im:chat:read im:feed.shortcut:write im:message im:message:readonly im:message.p2p_msg:get_as_user im:message.group_msg:get_as_user im:message.send_as_user im:message:recall im:message.reactions:read im:message.reactions:write_only im:resource search:message search:bot docx:document:readonly wiki:wiki:readonly drive:drive.metadata:readonly";

static FLOW_SEQ: AtomicU64 = AtomicU64::new(1);

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn default_api_origin(region: &str) -> &'static str {
    if normalize_region(Some(region)) == "feishu" {
        "https://open.feishu.cn"
    } else {
        "https://open.larksuite.com"
    }
}

pub fn default_accounts_origin(region: &str) -> &'static str {
    if normalize_region(Some(region)) == "feishu" {
        "https://accounts.feishu.cn"
    } else {
        "https://accounts.larksuite.com"
    }
}

fn pick_origin(payload: &Value, key: &str, fallback: &str) -> String {
    payload
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/').to_string())
        .unwrap_or_else(|| fallback.to_string())
}

#[derive(Debug, Clone)]
struct PendingDeviceFlow {
    device_code: String,
    app_id: String,
    app_secret: String,
    region: String,
    interval: u64,
    #[allow(dead_code)]
    expires_at: i64,
}

#[derive(Default)]
pub struct LarkAuthBridgeService {
    file_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    pending_flows: std::sync::Mutex<HashMap<String, PendingDeviceFlow>>,
}

impl LarkAuthBridgeService {
    pub fn new() -> Self {
        Self::default()
    }

    async fn lock_for_file(&self, file_path: &str) -> Arc<Mutex<()>> {
        let mut map = self.file_locks.lock().await;
        if let Some(existing) = map.get(file_path) {
            return Arc::clone(existing);
        }
        let arc = Arc::new(Mutex::new(()));
        map.insert(file_path.to_string(), Arc::clone(&arc));
        arc
    }

    pub fn clear_pending_flows(&self) {
        if let Ok(mut guard) = self.pending_flows.lock() {
            guard.clear();
        }
    }

    pub(crate) async fn ensure_access_token_json(
        &self,
        http: &Client,
        file_path: &str,
        api_origin: &str,
        accounts_origin: &str,
    ) -> Result<Value, String> {
        self.ensure_access_token_action(
            http,
            &json!({
                "filePath": file_path,
                "apiOrigin": api_origin,
                "accountsOrigin": accounts_origin,
            }),
        )
        .await
    }

    pub(crate) async fn ensure_tenant_access_token_json(
        &self,
        http: &Client,
        file_path: &str,
        api_origin: &str,
        accounts_origin: &str,
    ) -> Result<Value, String> {
        self.ensure_tenant_access_token_action(
            http,
            &json!({
                "filePath": file_path,
                "apiOrigin": api_origin,
                "accountsOrigin": accounts_origin,
            }),
        )
        .await
    }

    pub async fn handle_action(
        &self,
        http: &Client,
        action: &str,
        payload: &Value,
    ) -> Result<Value, String> {
        match action {
            "auth.refreshTenantToken" => self.refresh_tenant_token_action(http, payload).await,
            "auth.refreshUserToken" => self.refresh_user_token_action(http, payload).await,
            "auth.ensureAccessToken" => self.ensure_access_token_action(http, payload).await,
            "auth.ensureTenantAccessToken" => {
                self.ensure_tenant_access_token_action(http, payload).await
            }
            "auth.connectBot" => self.connect_bot_action(http, payload).await,
            "auth.startDeviceFlow" => self.start_device_flow_action(http, payload).await,
            "auth.pollDeviceFlow" => self.poll_device_flow_action(http, payload).await,
            "auth.signOut" => self.sign_out_action(payload).await,
            "auth.status" => self.status_action(payload),
            other => Err(format!("unknown lark auth action: {other}")),
        }
    }

    async fn refresh_tenant_token_action(
        &self,
        http: &Client,
        payload: &Value,
    ) -> Result<Value, String> {
        let file_path = req_str(payload, "filePath")?;
        let lock = self.lock_for_file(file_path).await;
        let _guard = lock.lock().await;

        let base_creds = payload
            .get("creds")
            .filter(|v| v.is_object())
            .cloned()
            .unwrap_or_else(|| load_credentials(file_path));
        let next = self
            .refresh_tenant_token_inner(http, payload, file_path, &base_creds)
            .await?;
        Ok(json!({ "creds": next }))
    }

    async fn refresh_tenant_token_inner(
        &self,
        http: &Client,
        payload: &Value,
        file_path: &str,
        creds: &Value,
    ) -> Result<Value, String> {
        let app_id = opt_trimmed(creds.get("appId")).unwrap_or_default();
        let app_secret = opt_trimmed(creds.get("appSecret")).unwrap_or_default();
        if app_id.is_empty() || app_secret.is_empty() {
            return Err("请先填写自己飞书应用的 App ID 和 App Secret".to_string());
        }
        let region = opt_trimmed(creds.get("region")).unwrap_or_else(|| "lark".to_string());
        let api_origin = pick_origin(payload, "apiOrigin", default_api_origin(&region));
        let url = format!("{api_origin}/open-apis/auth/v3/tenant_access_token/internal");
        let res = send_lark_json(
            http.post(url)
                .header("accept", "application/json")
                .json(&json!({ "app_id": app_id, "app_secret": app_secret })),
            false,
        )
        .await?;
        let tok = res
            .get("tenant_access_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "未获取到有效的 tenant_access_token".to_string())?;
        let expire_secs = res.get("expire").and_then(Value::as_i64).unwrap_or(7200).max(60);
        let mut map = creds.as_object().cloned().unwrap_or_default();
        map.insert("tenantAccessToken".to_string(), json!(tok));
        map.insert(
            "tenantTokenExpiresAt".to_string(),
            json!(now_ms() + expire_secs * 1000),
        );
        let next = Value::Object(map);
        save_credentials(file_path, &next)?;
        Ok(next)
    }

    async fn refresh_user_token_action(
        &self,
        http: &Client,
        payload: &Value,
    ) -> Result<Value, String> {
        let file_path = req_str(payload, "filePath")?;
        let lock = self.lock_for_file(file_path).await;
        let _guard = lock.lock().await;

        let base_creds = payload
            .get("creds")
            .filter(|v| v.is_object())
            .cloned()
            .unwrap_or_else(|| load_credentials(file_path));
        let next = self
            .refresh_user_token_inner(http, payload, file_path, &base_creds)
            .await?;
        Ok(json!({ "creds": next }))
    }

    async fn refresh_user_token_inner(
        &self,
        http: &Client,
        payload: &Value,
        file_path: &str,
        creds: &Value,
    ) -> Result<Value, String> {
        let refresh_token = opt_trimmed(creds.get("userRefreshToken")).unwrap_or_default();
        let app_id = opt_trimmed(creds.get("appId")).unwrap_or_default();
        let app_secret = opt_trimmed(creds.get("appSecret")).unwrap_or_default();
        if refresh_token.is_empty() || app_id.is_empty() || app_secret.is_empty() {
            return Err("飞书个人授权已过期，请重新授权".to_string());
        }
        let region = opt_trimmed(creds.get("region")).unwrap_or_else(|| "lark".to_string());
        let accounts_origin =
            pick_origin(payload, "accountsOrigin", default_accounts_origin(&region));
        let url = format!("{accounts_origin}/oauth/v3/token");
        let res = send_lark_json(
            http.post(url)
                .header("accept", "application/json")
                .form(&[
                    ("grant_type", "refresh_token"),
                    ("refresh_token", refresh_token.as_str()),
                    ("client_id", app_id.as_str()),
                    ("client_secret", app_secret.as_str()),
                ]),
            false,
        )
        .await?;
        let access_token = res
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "刷新飞书用户凭证失败".to_string())?;
        let next_refresh = res
            .get("refresh_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(refresh_token.as_str());
        let expires_in = res.get("expires_in").and_then(Value::as_i64);
        let scope = res.get("scope").and_then(Value::as_str).filter(|s| !s.is_empty());

        let mut map = creds.as_object().cloned().unwrap_or_default();
        map.insert("userAccessToken".to_string(), json!(access_token));
        map.insert("userRefreshToken".to_string(), json!(next_refresh));
        if let Some(exp) = expires_in {
            map.insert("userTokenExpiresAt".to_string(), json!(now_ms() + exp * 1000));
        } else {
            map.remove("userTokenExpiresAt");
        }
        if let Some(sc) = scope {
            map.insert("userScope".to_string(), json!(sc));
        }
        let next = Value::Object(map);
        save_credentials(file_path, &next)?;
        Ok(next)
    }

    async fn ensure_access_token_action(
        &self,
        http: &Client,
        payload: &Value,
    ) -> Result<Value, String> {
        let file_path = req_str(payload, "filePath")?;
        let lock = self.lock_for_file(file_path).await;
        let _guard = lock.lock().await;

        let mut creds = load_credentials(file_path);
        if !creds
            .get("connected")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            return Err("飞书尚未连接".to_string());
        }
        let region = opt_trimmed(creds.get("region")).unwrap_or_else(|| "lark".to_string());
        let auth_mode = opt_trimmed(creds.get("authMode")).unwrap_or_else(|| "bot".to_string());
        let now = now_ms();

        if auth_mode == "user" {
            let token = creds
                .get("userAccessToken")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "飞书个人凭证缺失，请重新连接".to_string())?
                .to_string();
            let exp = creds.get("userTokenExpiresAt").and_then(Value::as_i64);
            if let Some(exp_ms) = exp
                && exp_ms <= now + TOKEN_REFRESH_LEEWAY_MS
            {
                creds = self
                    .refresh_user_token_inner(http, payload, file_path, &creds)
                    .await?;
            }
            let out_tok = creds
                .get("userAccessToken")
                .and_then(Value::as_str)
                .unwrap_or(&token)
                .to_string();
            return Ok(json!({
                "token": out_tok,
                "region": region,
                "authMode": auth_mode,
                "creds": creds,
            }));
        }

        let needs_refresh = !matches!(
            (
                creds
                    .get("tenantAccessToken")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty()),
                creds.get("tenantTokenExpiresAt").and_then(Value::as_i64),
            ),
            (Some(_), Some(exp)) if exp > now + TOKEN_REFRESH_LEEWAY_MS
        );
        if needs_refresh {
            creds = self
                .refresh_tenant_token_inner(http, payload, file_path, &creds)
                .await?;
        }
        let out_tok = creds
            .get("tenantAccessToken")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        Ok(json!({
            "token": out_tok,
            "region": region,
            "authMode": auth_mode,
            "creds": creds,
        }))
    }

    async fn ensure_tenant_access_token_action(
        &self,
        http: &Client,
        payload: &Value,
    ) -> Result<Value, String> {
        let file_path = req_str(payload, "filePath")?;
        let lock = self.lock_for_file(file_path).await;
        let _guard = lock.lock().await;

        let mut creds = load_credentials(file_path);
        if !creds
            .get("connected")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            return Err("飞书尚未连接".to_string());
        }
        let region = opt_trimmed(creds.get("region")).unwrap_or_else(|| "lark".to_string());
        let now = now_ms();

        if let (Some(tok), Some(exp)) = (
            creds
                .get("tenantAccessToken")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty()),
            creds.get("tenantTokenExpiresAt").and_then(Value::as_i64),
        ) && exp > now + TOKEN_REFRESH_LEEWAY_MS
        {
            return Ok(json!({
                "token": tok,
                "region": region,
                "creds": creds,
            }));
        }

        let app_id = opt_trimmed(creds.get("appId")).unwrap_or_default();
        let app_secret = opt_trimmed(creds.get("appSecret")).unwrap_or_default();
        if !app_id.is_empty() && !app_secret.is_empty() {
            creds = self
                .refresh_tenant_token_inner(http, payload, file_path, &creds)
                .await?;
            if let Some(tok) = creds
                .get("tenantAccessToken")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                return Ok(json!({
                    "token": tok,
                    "region": region,
                    "creds": creds,
                }));
            }
        }
        drop(_guard);
        self.ensure_access_token_action(http, payload).await
    }

    async fn connect_bot_action(&self, http: &Client, payload: &Value) -> Result<Value, String> {
        let file_path = req_str(payload, "filePath")?;
        let lock = self.lock_for_file(file_path).await;
        let _guard = lock.lock().await;

        let prev = load_credentials(file_path);
        let app_id = opt_trimmed(payload.get("appId"))
            .or_else(|| opt_trimmed(prev.get("appId")))
            .unwrap_or_default();
        let app_secret = opt_trimmed(payload.get("appSecret"))
            .or_else(|| opt_trimmed(prev.get("appSecret")))
            .unwrap_or_default();
        let region = opt_trimmed(payload.get("region"))
            .or_else(|| opt_trimmed(prev.get("region")))
            .unwrap_or_else(|| "lark".to_string());
        if app_id.is_empty() || app_secret.is_empty() {
            return Err("请填写自己的飞书应用 App ID 和 App Secret".to_string());
        }

        let mut seed_map = prev.as_object().cloned().unwrap_or_default();
        seed_map.insert("appId".to_string(), json!(app_id));
        seed_map.insert("appSecret".to_string(), json!(app_secret));
        seed_map.insert("region".to_string(), json!(region));
        seed_map.insert("authMode".to_string(), json!("bot"));
        seed_map.insert("connected".to_string(), json!(true));
        let next_creds = self
            .refresh_tenant_token_inner(http, payload, file_path, &Value::Object(seed_map))
            .await?;

        let tok = next_creds
            .get("tenantAccessToken")
            .and_then(Value::as_str)
            .unwrap_or("");
        let api_origin = pick_origin(payload, "apiOrigin", default_api_origin(&region));
        let bot_url = format!("{api_origin}/open-apis/bot/v3/info");
        let bot_res = send_lark_json(
            http.get(bot_url)
                .header("authorization", format!("Bearer {tok}"))
                .header("accept", "application/json"),
            false,
        )
        .await
        .ok();
        let bot_obj = bot_res.as_ref().and_then(|v| v.get("bot"));
        let bot_open_id = bot_obj
            .and_then(|b| b.get("open_id"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .or_else(|| opt_trimmed(next_creds.get("botOpenId")));
        let bot_name = bot_obj
            .and_then(|b| b.get("app_name"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .or_else(|| opt_trimmed(next_creds.get("botName")))
            .unwrap_or_else(|| app_id.clone());
        let bot_avatar_url = bot_obj
            .and_then(|b| b.get("avatar_url"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or_else(|| opt_trimmed(next_creds.get("botAvatarUrl")));

        let mut final_map = next_creds.as_object().cloned().unwrap_or_default();
        if let Some(ref oid) = bot_open_id {
            final_map.insert("botOpenId".to_string(), json!(oid));
        }
        final_map.insert("botName".to_string(), json!(bot_name));
        if let Some(ref av) = bot_avatar_url {
            final_map.insert("botAvatarUrl".to_string(), json!(av));
        }
        final_map.insert("connected".to_string(), json!(true));
        let final_creds = Value::Object(final_map);
        save_credentials(file_path, &final_creds)?;

        Ok(json!({
            "creds": final_creds,
            "botOpenId": bot_open_id,
            "botName": bot_name,
            "botAvatarUrl": bot_avatar_url,
            "appId": app_id,
        }))
    }

    async fn start_device_flow_action(
        &self,
        http: &Client,
        payload: &Value,
    ) -> Result<Value, String> {
        let file_path = req_str(payload, "filePath")?;
        let lock = self.lock_for_file(file_path).await;
        let _guard = lock.lock().await;

        let prev = load_credentials(file_path);
        let app_id = opt_trimmed(payload.get("appId"))
            .or_else(|| opt_trimmed(prev.get("appId")))
            .unwrap_or_default();
        let app_secret = opt_trimmed(payload.get("appSecret"))
            .or_else(|| opt_trimmed(prev.get("appSecret")))
            .unwrap_or_default();
        let region = opt_trimmed(payload.get("region"))
            .or_else(|| opt_trimmed(prev.get("region")))
            .unwrap_or_else(|| "lark".to_string());
        if app_id.is_empty() || app_secret.is_empty() {
            return Err("请先填写你自己的飞书应用 App ID 和 App Secret".to_string());
        }
        let mut seed_map = prev.as_object().cloned().unwrap_or_default();
        seed_map.insert("appId".to_string(), json!(app_id));
        seed_map.insert("appSecret".to_string(), json!(app_secret));
        seed_map.insert("region".to_string(), json!(region));
        save_credentials(file_path, &Value::Object(seed_map))?;

        let accounts_origin =
            pick_origin(payload, "accountsOrigin", default_accounts_origin(&region));
        let url = format!("{accounts_origin}/oauth/v1/device_authorization");
        let basic = BASE64_STD.encode(format!("{app_id}:{app_secret}").as_bytes());
        let res = send_lark_json(
            http.post(url)
                .header("authorization", format!("Basic {basic}"))
                .header("accept", "application/json")
                .form(&[
                    ("client_id", app_id.as_str()),
                    ("scope", DIRECT_USER_OAUTH_SCOPES),
                ]),
            false,
        )
        .await?;

        let uri = res
            .get("verification_uri_complete")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                res.get("verification_uri")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("");
        let device_code = res
            .get("device_code")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("");
        let user_code = res
            .get("user_code")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("");
        if uri.is_empty() || device_code.is_empty() || user_code.is_empty() {
            return Err("飞书设备授权响应无效".to_string());
        }
        let seq = FLOW_SEQ.fetch_add(1, Ordering::Relaxed);
        let flow_id = format!("flow_{}_{}", now_ms(), seq);
        let expires_in = res.get("expires_in").and_then(Value::as_u64).unwrap_or(300).min(600);
        let interval = res.get("interval").and_then(Value::as_u64).unwrap_or(5);

        if let Ok(mut flows) = self.pending_flows.lock() {
            flows.insert(
                flow_id.clone(),
                PendingDeviceFlow {
                    device_code: device_code.to_string(),
                    app_id,
                    app_secret,
                    region,
                    interval,
                    expires_at: now_ms() + (expires_in as i64) * 1000,
                },
            );
        }

        Ok(json!({
            "flowId": flow_id,
            "userCode": user_code,
            "verificationUri": uri,
            "expiresIn": expires_in,
            "interval": interval,
        }))
    }

    async fn poll_device_flow_action(
        &self,
        http: &Client,
        payload: &Value,
    ) -> Result<Value, String> {
        let file_path = req_str(payload, "filePath")?;
        let flow_id = payload
            .get("flowId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let device_code_override = payload
            .get("deviceCode")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());

        let flow_opt = flow_id.and_then(|fid| {
            self.pending_flows
                .lock()
                .ok()
                .and_then(|g| g.get(fid).cloned())
        });
        let creds = load_credentials(file_path);

        let device_code = device_code_override
            .map(ToString::to_string)
            .or_else(|| flow_opt.as_ref().map(|f| f.device_code.clone()))
            .unwrap_or_default();
        let app_id = flow_opt
            .as_ref()
            .map(|f| f.app_id.clone())
            .or_else(|| opt_trimmed(creds.get("appId")))
            .unwrap_or_default();
        let app_secret = flow_opt
            .as_ref()
            .map(|f| f.app_secret.clone())
            .or_else(|| opt_trimmed(creds.get("appSecret")))
            .unwrap_or_default();
        let region = flow_opt
            .as_ref()
            .map(|f| f.region.clone())
            .or_else(|| opt_trimmed(creds.get("region")))
            .unwrap_or_else(|| "lark".to_string());
        if device_code.is_empty() || app_id.is_empty() || app_secret.is_empty() {
            return Err("授权流程已过期，请重新获取授权码".to_string());
        }

        let accounts_origin =
            pick_origin(payload, "accountsOrigin", default_accounts_origin(&region));
        let token_url = format!("{accounts_origin}/oauth/v3/token");
        let token_res = send_lark_json(
            http.post(token_url)
                .header("accept", "application/json")
                .form(&[
                    ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                    ("device_code", device_code.as_str()),
                    ("client_id", app_id.as_str()),
                    ("client_secret", app_secret.as_str()),
                ]),
            true,
        )
        .await?;

        let err_str = token_res.get("error").and_then(Value::as_str);
        let code_num = token_res.get("code").and_then(Value::as_i64);
        let interval = flow_opt.as_ref().map(|f| f.interval).unwrap_or(5);
        if err_str == Some("authorization_pending") || code_num == Some(20094) {
            return Ok(json!({
                "status": "authorization_pending",
                "retryAfter": interval,
            }));
        }
        if err_str == Some("slow_down") || code_num == Some(20095) {
            return Ok(json!({
                "status": "slow_down",
                "retryAfter": (interval + 2).max(5),
            }));
        }
        if let Some(err) = err_str {
            if let Some(fid) = flow_id
                && let Ok(mut g) = self.pending_flows.lock()
            {
                g.remove(fid);
            }
            if err == "access_denied" {
                return Err("你已取消飞书个人授权".to_string());
            }
            if err == "expired_token" || err == "invalid_grant" {
                return Err("飞书授权码已过期，请重新获取".to_string());
            }
            let desc = token_res
                .get("error_description")
                .and_then(Value::as_str)
                .unwrap_or(err);
            return Err(desc.to_string());
        }

        let access_token = token_res
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "未返回有效的个人授权凭证".to_string())?;

        let api_origin = pick_origin(payload, "apiOrigin", default_api_origin(&region));
        let user_url = format!("{api_origin}/open-apis/authen/v1/user_info");
        let user_res = send_lark_json(
            http.get(user_url)
                .header("authorization", format!("Bearer {access_token}"))
                .header("accept", "application/json"),
            false,
        )
        .await?;

        let data = user_res.get("data");
        let user_open_id = data
            .and_then(|d| d.get("open_id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let display_name = data
            .and_then(|d| d.get("name"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| {
                if user_open_id.is_empty() {
                    "飞书用户".to_string()
                } else {
                    user_open_id.clone()
                }
            });
        let user_avatar_url = data
            .and_then(pick_avatar_from_user_data)
            .or_else(|| opt_trimmed(creds.get("userAvatarUrl")));

        if let Some(fid) = flow_id
            && let Ok(mut g) = self.pending_flows.lock()
        {
            g.remove(fid);
        }

        let lock = self.lock_for_file(file_path).await;
        let _guard = lock.lock().await;
        let latest = load_credentials(file_path);
        let mut map = latest.as_object().cloned().unwrap_or_default();
        map.insert("appId".to_string(), json!(app_id));
        map.insert("appSecret".to_string(), json!(app_secret));
        map.insert("region".to_string(), json!(region));
        map.insert("authMode".to_string(), json!("user"));
        map.insert("userAccessToken".to_string(), json!(access_token));
        map.insert(
            "userRefreshToken".to_string(),
            json!(
                token_res
                    .get("refresh_token")
                    .and_then(Value::as_str)
                    .unwrap_or("")
            ),
        );
        if let Some(exp) = token_res.get("expires_in").and_then(Value::as_i64) {
            map.insert("userTokenExpiresAt".to_string(), json!(now_ms() + exp * 1000));
        } else {
            map.remove("userTokenExpiresAt");
        }
        map.insert(
            "userScope".to_string(),
            json!(token_res.get("scope").and_then(Value::as_str).unwrap_or("")),
        );
        map.insert("userOpenId".to_string(), json!(user_open_id));
        map.insert("userDisplayName".to_string(), json!(display_name));
        if let Some(ref av) = user_avatar_url {
            map.insert("userAvatarUrl".to_string(), json!(av));
        }
        map.insert("connected".to_string(), json!(true));
        let updated = Value::Object(map);
        save_credentials(file_path, &updated)?;

        Ok(json!({
            "status": "connected",
            "creds": updated,
            "userOpenId": user_open_id,
            "displayName": display_name,
            "userAvatarUrl": user_avatar_url,
        }))
    }

    async fn sign_out_action(&self, payload: &Value) -> Result<Value, String> {
        let file_path = req_str(payload, "filePath")?;
        self.clear_pending_flows();
        let lock = self.lock_for_file(file_path).await;
        let _guard = lock.lock().await;

        let prev = load_credentials(file_path);
        let mut next = Map::new();
        if let Some(v) = prev.get("appId") {
            next.insert("appId".to_string(), v.clone());
        }
        if let Some(v) = prev.get("appSecret") {
            next.insert("appSecret".to_string(), v.clone());
        }
        if let Some(v) = prev.get("region") {
            next.insert("region".to_string(), v.clone());
        }
        if let Some(v) = prev.get("authMode") {
            next.insert("authMode".to_string(), v.clone());
        }
        next.insert("connected".to_string(), json!(false));
        let saved = Value::Object(next);
        save_credentials(file_path, &saved)?;
        Ok(json!({ "creds": saved }))
    }

    fn status_action(&self, payload: &Value) -> Result<Value, String> {
        let file_path = req_str(payload, "filePath")?;
        let creds = load_credentials(file_path);
        let auth_mode = opt_trimmed(creds.get("authMode")).unwrap_or_else(|| "bot".to_string());
        let region = opt_trimmed(creds.get("region")).unwrap_or_else(|| "lark".to_string());
        let connected_flag = creds
            .get("connected")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let app_id = creds.get("appId").and_then(Value::as_str).unwrap_or("");
        let app_secret = creds.get("appSecret").and_then(Value::as_str).unwrap_or("");

        if !connected_flag || app_id.is_empty() || app_secret.is_empty() {
            let mut status = Map::new();
            status.insert("connected".to_string(), json!(false));
            status.insert("authMode".to_string(), json!(auth_mode));
            status.insert("region".to_string(), json!(region));
            if !app_id.is_empty() {
                status.insert("appId".to_string(), json!(app_id));
            }
            return Ok(json!({
                "status": Value::Object(status),
                "creds": creds,
                "selfAvatarUrl": "",
                "shouldStartRealtime": false,
                "needsSelfRefresh": false,
            }));
        }

        if auth_mode == "bot" {
            let bot_open_id = creds.get("botOpenId").and_then(Value::as_str);
            let bot_name = creds
                .get("botName")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("机器人");
            let bot_avatar = creds
                .get("botAvatarUrl")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let mut status = Map::new();
            status.insert("connected".to_string(), json!(true));
            status.insert("authMode".to_string(), json!("bot"));
            status.insert("region".to_string(), json!(region));
            status.insert("appId".to_string(), json!(app_id));
            if let Some(uid) = bot_open_id {
                status.insert("userId".to_string(), json!(uid));
            }
            status.insert("displayName".to_string(), json!(bot_name));
            if let Some(av) = bot_avatar {
                status.insert("avatarUrl".to_string(), json!(av));
            }
            return Ok(json!({
                "status": Value::Object(status),
                "creds": creds,
                "selfAvatarUrl": bot_avatar.unwrap_or(""),
                "shouldStartRealtime": true,
                "needsSelfRefresh": bot_avatar.is_none(),
            }));
        }

        let user_token = creds
            .get("userAccessToken")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let user_open_id = creds.get("userOpenId").and_then(Value::as_str);
        let user_display = creds
            .get("userDisplayName")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or(user_open_id);
        let user_avatar = creds
            .get("userAvatarUrl")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());

        let mut status = Map::new();
        status.insert("connected".to_string(), json!(user_token.is_some()));
        status.insert("authMode".to_string(), json!("user"));
        status.insert("region".to_string(), json!(region));
        status.insert("appId".to_string(), json!(app_id));
        if let Some(uid) = user_open_id {
            status.insert("userId".to_string(), json!(uid));
        }
        if let Some(name) = user_display {
            status.insert("displayName".to_string(), json!(name));
        }
        if let Some(av) = user_avatar {
            status.insert("avatarUrl".to_string(), json!(av));
        }
        Ok(json!({
            "status": Value::Object(status),
            "creds": creds,
            "selfAvatarUrl": user_avatar.unwrap_or(""),
            "shouldStartRealtime": true,
            "needsSelfRefresh": user_avatar.is_none(),
        }))
    }
}

pub async fn send_lark_json(
    req: reqwest::RequestBuilder,
    allow_oauth_error: bool,
) -> Result<Value, String> {
    let resp = req
        .send()
        .await
        .map_err(|e| format!("lark http request failed: {e}"))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| format!("failed to read lark response: {e}"))?;
    let payload: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
    let err = payload.get("error").and_then(Value::as_str);
    let code = payload.get("code").and_then(Value::as_i64);
    let desc = payload.get("error_description").and_then(Value::as_str);
    let msg = payload.get("msg").and_then(Value::as_str);

    let is_pending_oauth = err == Some("authorization_pending")
        || err == Some("slow_down")
        || code == Some(20094)
        || code == Some(20095);

    if allow_oauth_error && (err.is_some() || is_pending_oauth) {
        return Ok(payload);
    }
    if !status.is_success() && err.is_none() && !is_pending_oauth {
        let code_suffix = match code {
            Some(c) if c != 0 => format!(" ({c})"),
            _ => String::new(),
        };
        let out_msg = msg
            .map(|m| format!("{m}{code_suffix}"))
            .or_else(|| desc.map(ToString::to_string))
            .unwrap_or_else(|| format!("HTTP {}{}", status.as_u16(), code_suffix));
        return Err(out_msg);
    }
    if let Some(c) = code
        && c != 0
        && !is_pending_oauth
    {
        return Err(msg
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("飞书接口返回错误 ({c})")));
    }
    if let Some(e) = err
        && !is_pending_oauth
    {
        return Err(desc.unwrap_or(e).to_string());
    }
    Ok(payload)
}

fn pick_avatar_from_user_data(d: &Value) -> Option<String> {
    for key in ["avatar_url", "avatar_middle", "avatar_thumb", "avatar_big"] {
        if let Some(s) = d
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
    }
    None
}

fn opt_trimmed(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn req_str<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("missing required string '{key}'"))
}

#[cfg(test)]
mod tests {
    use super::LarkAuthBridgeService;
    use serde_json::json;
    use std::fs;

    #[test]
    fn status_action_handles_disconnected_bot_and_user_modes() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "lark_auth_status_{}_{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        let file = dir.join("creds.json");
        let svc = LarkAuthBridgeService::new();

        let dis = svc
            .status_action(&json!({ "filePath": file.to_string_lossy() }))
            .expect("disconnected status");
        assert_eq!(dis["status"]["connected"], false);
        assert_eq!(dis["status"]["authMode"], "bot");
        assert_eq!(dis["shouldStartRealtime"], false);

        fs::write(
            &file,
            r#"{"connected":true,"appId":"cli_1","appSecret":"sec_1","authMode":"bot","botOpenId":"ou_bot"}"#,
        )
        .expect("write bot creds");
        let bot = svc
            .status_action(&json!({ "filePath": file.to_string_lossy() }))
            .expect("bot status");
        assert_eq!(bot["status"]["connected"], true);
        assert_eq!(bot["status"]["displayName"], "机器人");
        assert_eq!(bot["shouldStartRealtime"], true);
        assert_eq!(bot["needsSelfRefresh"], true);

        fs::write(
            &file,
            r#"{"connected":true,"appId":"cli_1","appSecret":"sec_1","authMode":"user","region":"feishu","userAccessToken":"u_tok","userOpenId":"ou_u","userAvatarUrl":"https://ex.com/a.png"}"#,
        )
        .expect("write user creds");
        let user = svc
            .status_action(&json!({ "filePath": file.to_string_lossy() }))
            .expect("user status");
        assert_eq!(user["status"]["connected"], true);
        assert_eq!(user["status"]["region"], "feishu");
        assert_eq!(user["status"]["displayName"], "ou_u");
        assert_eq!(user["selfAvatarUrl"], "https://ex.com/a.png");
        assert_eq!(user["needsSelfRefresh"], false);

        let _ = fs::remove_dir_all(&dir);
    }
}
