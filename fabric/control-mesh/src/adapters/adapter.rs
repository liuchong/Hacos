use crate::adapters::process::verify_same_uid_process;
use crate::adapters::types::{
    AdapterError, ExternalInstanceInfo, ExternalMessage, ExternalProvider, ExternalSendOutcome,
    ExternalSendRequest, ExternalSessionInfo, ExternalSessionProbe, ExternalTurnStatus,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::RwLock;

#[async_trait]
pub trait ExternalAgentAdapter: Send + Sync {
    fn provider(&self) -> ExternalProvider;
    async fn discover_instances(&self) -> Result<Vec<ExternalInstanceInfo>, AdapterError>;
    async fn list_sessions(
        &self,
        instance: &ExternalInstanceInfo,
    ) -> Result<Vec<ExternalSessionInfo>, AdapterError>;
    async fn probe_session(
        &self,
        instance: &ExternalInstanceInfo,
        session_id: &str,
    ) -> Result<ExternalSessionProbe, AdapterError>;
    async fn read_messages(
        &self,
        instance: &ExternalInstanceInfo,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<ExternalMessage>, AdapterError>;
    async fn create_session(
        &self,
        instance: &ExternalInstanceInfo,
        directory: &str,
        title: Option<&str>,
    ) -> Result<ExternalSessionInfo, AdapterError>;
    async fn send_message(
        &self,
        instance: &ExternalInstanceInfo,
        req: &ExternalSendRequest,
    ) -> Result<ExternalSendOutcome, AdapterError>;
    async fn wait_turn(
        &self,
        instance: &ExternalInstanceInfo,
        session_id: &str,
        timeout: Duration,
    ) -> Result<ExternalTurnStatus, AdapterError>;
    async fn refresh_epoch(
        &self,
        instance: &ExternalInstanceInfo,
    ) -> Result<ExternalInstanceInfo, AdapterError>;
    async fn register_endpoint(&self, ep: RegisteredEndpoint) -> Result<(), AdapterError> {
        let _ = ep;
        Ok(())
    }
}

/// Validates that an external local RPC endpoint uses `http`/`https` and a loopback host.
pub fn validate_local_endpoint_url(endpoint_url: &str) -> Result<(), AdapterError> {
    let parsed = reqwest::Url::parse(endpoint_url)
        .map_err(|e| AdapterError::Transport(format!("invalid endpointUrl '{endpoint_url}': {e}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(AdapterError::Transport(format!(
            "external endpoint must use http or https: {endpoint_url}"
        )));
    }
    let Some(host) = parsed.host_str() else {
        return Err(AdapterError::Transport(format!(
            "external endpoint missing host: {endpoint_url}"
        )));
    };
    let trimmed = host.trim_start_matches('[').trim_end_matches(']');
    let is_loopback = trimmed.eq_ignore_ascii_case("localhost")
        || trimmed
            .parse::<std::net::IpAddr>()
            .map(|ip| ip.is_loopback())
            .unwrap_or(false);
    if !is_loopback {
        return Err(AdapterError::Transport(format!(
            "external endpoint must use loopback host: {endpoint_url}"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisteredEndpoint {
    pub instance_id: String,
    pub pid: u32,
    pub endpoint_url: String,
    pub supports_mid_turn_steer: bool,
    pub instance_epoch_override: Option<i64>,
}

/// Shared non-UI local HTTP/RPC adapter core used across all 6 desktop/CLI AI providers.
pub struct LocalRpcExternalClient {
    provider: ExternalProvider,
    supports_steer: bool,
    endpoints: RwLock<Vec<RegisteredEndpoint>>,
    http: reqwest::Client,
}

impl LocalRpcExternalClient {
    pub fn new(
        provider: ExternalProvider,
        supports_steer: bool,
        request_timeout: Duration,
    ) -> Result<Self, AdapterError> {
        let http = reqwest::Client::builder()
            .timeout(request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| AdapterError::Transport(e.to_string()))?;
        Ok(Self {
            provider,
            supports_steer,
            endpoints: RwLock::new(Vec::new()),
            http,
        })
    }

    pub async fn register_endpoint(&self, ep: RegisteredEndpoint) -> Result<(), AdapterError> {
        validate_local_endpoint_url(&ep.endpoint_url)?;
        let mut guard = self.endpoints.write().await;
        if let Some(existing) = guard.iter_mut().find(|x| x.instance_id == ep.instance_id) {
            *existing = ep;
        } else {
            guard.push(ep);
        }
        Ok(())
    }

    pub async fn discover_all(&self) -> Result<Vec<ExternalInstanceInfo>, AdapterError> {
        let list = self.endpoints.read().await.clone();
        let mut out = Vec::new();
        for ep in list {
            let Ok(probe) = verify_same_uid_process(ep.pid) else {
                continue;
            };
            let url = format!("{}/health", ep.endpoint_url.trim_end_matches('/'));
            let (healthy, server_epoch) = match self.http.get(&url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
                    let epoch = body
                        .get("instanceEpoch")
                        .and_then(Value::as_i64)
                        .or(ep.instance_epoch_override)
                        .unwrap_or(probe.epoch);
                    (true, epoch)
                }
                _ => (false, ep.instance_epoch_override.unwrap_or(probe.epoch)),
            };
            out.push(ExternalInstanceInfo {
                instance_id: ep.instance_id,
                provider: self.provider,
                pid: probe.pid,
                uid: probe.uid,
                instance_epoch: server_epoch,
                endpoint_url: ep.endpoint_url,
                supports_mid_turn_steer: self.supports_steer && ep.supports_mid_turn_steer,
                healthy,
            });
        }
        Ok(out)
    }

    async fn list_sessions_rpc(
        &self,
        instance: &ExternalInstanceInfo,
    ) -> Result<Vec<ExternalSessionInfo>, AdapterError> {
        let url = format!("{}/sessions", instance.endpoint_url.trim_end_matches('/'));
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| AdapterError::Transport(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(AdapterError::Transport(format!(
                "GET {url} returned {}",
                resp.status()
            )));
        }
        resp.json::<Vec<ExternalSessionInfo>>()
            .await
            .map_err(|e| AdapterError::Transport(e.to_string()))
    }

    async fn probe_session_rpc(
        &self,
        instance: &ExternalInstanceInfo,
        session_id: &str,
    ) -> Result<ExternalSessionProbe, AdapterError> {
        let sessions = self.list_sessions_rpc(instance).await?;
        let found = sessions.into_iter().find(|s| s.session_id == session_id);
        Ok(ExternalSessionProbe {
            session_id: session_id.to_string(),
            alive: found.is_some(),
            busy: found.map(|s| s.busy).unwrap_or(false),
        })
    }

    async fn read_messages_rpc(
        &self,
        instance: &ExternalInstanceInfo,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<ExternalMessage>, AdapterError> {
        let url = format!(
            "{}/sessions/{session_id}/messages?limit={limit}",
            instance.endpoint_url.trim_end_matches('/')
        );
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| AdapterError::Transport(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(AdapterError::Transport(format!(
                "GET {url} returned {}",
                resp.status()
            )));
        }
        resp.json::<Vec<ExternalMessage>>()
            .await
            .map_err(|e| AdapterError::Transport(e.to_string()))
    }

    async fn create_session_rpc(
        &self,
        instance: &ExternalInstanceInfo,
        directory: &str,
        title: Option<&str>,
    ) -> Result<ExternalSessionInfo, AdapterError> {
        let url = format!("{}/sessions", instance.endpoint_url.trim_end_matches('/'));
        let resp = self
            .http
            .post(&url)
            .json(&json!({ "directory": directory, "title": title }))
            .send()
            .await
            .map_err(|e| AdapterError::Transport(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(AdapterError::Transport(format!(
                "POST {url} returned {}",
                resp.status()
            )));
        }
        resp.json::<ExternalSessionInfo>()
            .await
            .map_err(|e| AdapterError::Transport(e.to_string()))
    }

    async fn send_message_rpc(
        &self,
        instance: &ExternalInstanceInfo,
        req: &ExternalSendRequest,
    ) -> Result<ExternalSendOutcome, AdapterError> {
        let url = format!(
            "{}/sessions/{}/messages",
            instance.endpoint_url.trim_end_matches('/'),
            req.session_id
        );
        let res = self
            .http
            .post(&url)
            .json(&json!({
                "text": req.text,
                "mode": req.mode,
                "idempotencyKey": req.idempotency_key,
                "metadata": req.metadata,
            }))
            .send()
            .await;
        match res {
            Err(err) if err.is_timeout() => Ok(ExternalSendOutcome::Unknown),
            Err(err) => Err(AdapterError::Transport(err.to_string())),
            Ok(resp) if !resp.status().is_success() => Err(AdapterError::Transport(format!(
                "POST {url} returned {}",
                resp.status()
            ))),
            Ok(resp) => resp
                .json::<ExternalSendOutcome>()
                .await
                .map_err(|e| AdapterError::Transport(e.to_string())),
        }
    }
}

macro_rules! impl_provider_adapter {
    ($name:ident, $provider:expr, $default_steer:expr) => {
        pub struct $name {
            client: LocalRpcExternalClient,
        }

        impl $name {
            pub fn new(request_timeout: Duration) -> Result<Self, AdapterError> {
                Ok(Self {
                    client: LocalRpcExternalClient::new($provider, $default_steer, request_timeout)?,
                })
            }

            pub fn client(&self) -> &LocalRpcExternalClient {
                &self.client
            }
        }

        #[async_trait]
        impl ExternalAgentAdapter for $name {
            fn provider(&self) -> ExternalProvider {
                $provider
            }
            async fn discover_instances(&self) -> Result<Vec<ExternalInstanceInfo>, AdapterError> {
                self.client.discover_all().await
            }
            async fn list_sessions(
                &self,
                instance: &ExternalInstanceInfo,
            ) -> Result<Vec<ExternalSessionInfo>, AdapterError> {
                self.client.list_sessions_rpc(instance).await
            }
            async fn probe_session(
                &self,
                instance: &ExternalInstanceInfo,
                session_id: &str,
            ) -> Result<ExternalSessionProbe, AdapterError> {
                self.client.probe_session_rpc(instance, session_id).await
            }
            async fn read_messages(
                &self,
                instance: &ExternalInstanceInfo,
                session_id: &str,
                limit: usize,
            ) -> Result<Vec<ExternalMessage>, AdapterError> {
                self.client.read_messages_rpc(instance, session_id, limit).await
            }
            async fn create_session(
                &self,
                instance: &ExternalInstanceInfo,
                directory: &str,
                title: Option<&str>,
            ) -> Result<ExternalSessionInfo, AdapterError> {
                self.client.create_session_rpc(instance, directory, title).await
            }
            async fn send_message(
                &self,
                instance: &ExternalInstanceInfo,
                req: &ExternalSendRequest,
            ) -> Result<ExternalSendOutcome, AdapterError> {
                self.client.send_message_rpc(instance, req).await
            }
            async fn wait_turn(
                &self,
                instance: &ExternalInstanceInfo,
                session_id: &str,
                timeout: Duration,
            ) -> Result<ExternalTurnStatus, AdapterError> {
                let deadline = tokio::time::Instant::now() + timeout;
                loop {
                    let probe = self.probe_session(instance, session_id).await?;
                    if !probe.busy {
                        return Ok(ExternalTurnStatus {
                            busy: false,
                            completed: true,
                            last_message_id: None,
                        });
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Ok(ExternalTurnStatus {
                            busy: true,
                            completed: false,
                            last_message_id: None,
                        });
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            async fn refresh_epoch(
                &self,
                instance: &ExternalInstanceInfo,
            ) -> Result<ExternalInstanceInfo, AdapterError> {
                let instances = self.discover_instances().await?;
                instances
                    .into_iter()
                    .find(|i| i.instance_id == instance.instance_id)
                    .ok_or_else(|| AdapterError::InstanceOffline(instance.instance_id.clone()))
            }
            async fn register_endpoint(&self, ep: RegisteredEndpoint) -> Result<(), AdapterError> {
                self.client.register_endpoint(ep).await
            }
        }
    };
}

impl_provider_adapter!(CodexAdapter, ExternalProvider::CodexDesktop, true);
impl_provider_adapter!(CursorAdapter, ExternalProvider::CursorDesktop, false);
impl_provider_adapter!(AntigravityAdapter, ExternalProvider::Antigravity, true);
impl_provider_adapter!(ClaudeLocalAdapter, ExternalProvider::ClaudeLocal, true);
impl_provider_adapter!(OpenCodeAdapter, ExternalProvider::OpenCodeDesktop, true);
impl_provider_adapter!(KimiDshPiAcpAdapter, ExternalProvider::KimiDshPiAcp, false);
