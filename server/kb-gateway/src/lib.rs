//! Knowledge document access with scoped OAuth grants and an outbound URL allowlist.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Extension, Json, Router,
    extract::{Path, Query, State},
    http::{Method, StatusCode},
    response::{IntoResponse, Redirect, Response},
    routing::get,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use domain_proto::Redactor;
use personal_vault::{RecordKey, VaultRecord, VersionedAeadVault};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{AnyPool, Row};
use thiserror::Error;
use url::{Host, Url};
use uuid::Uuid;
use zeroize::Zeroizing;

const MAX_BODY: usize = 2 * 1024 * 1024;
const STATE_TTL_SECONDS: u64 = 5 * 60;

#[derive(Debug, Error)]
pub enum KnowledgeError {
    #[error("unauthorized knowledge access")]
    Denied,
    #[error("invalid knowledge request")]
    Invalid,
    #[error("knowledge provider request failed")]
    Transport,
    #[error("knowledge operation failed")]
    Storage,
}

impl IntoResponse for KnowledgeError {
    fn into_response(self) -> Response {
        let status = match self {
            Self::Denied => StatusCode::FORBIDDEN,
            Self::Invalid => StatusCode::BAD_REQUEST,
            Self::Transport => StatusCode::BAD_GATEWAY,
            Self::Storage => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(json!({"error":self.to_string()}))).into_response()
    }
}

#[derive(Clone)]
pub struct KnowledgePrincipal(pub String);

pub struct OAuthProvider {
    pub authorization: Url,
    pub token: Url,
    pub documents: Url,
    pub callback: Url,
    pub client_id: String,
    pub client_secret: Zeroizing<String>,
    pub scope: String,
    pub allow_writes: bool,
}

struct Pending {
    owner: String,
    provider: String,
    verifier: Zeroizing<String>,
    expires: u64,
}

pub struct KnowledgeGateway {
    providers: BTreeMap<String, OAuthProvider>,
    pending: Mutex<HashMap<String, Pending>>,
    client: reqwest::Client,
    pool: AnyPool,
    vault: Arc<VersionedAeadVault>,
}

#[derive(Deserialize)]
struct Callback {
    state: String,
    code: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct Grant {
    access_token: String,
    expires: u64,
}

impl KnowledgeGateway {
    pub fn new(
        pool: AnyPool,
        vault: Arc<VersionedAeadVault>,
        providers: BTreeMap<String, OAuthProvider>,
    ) -> Result<Self, KnowledgeError> {
        for (name, provider) in &providers {
            if !id(name)
                || provider.client_id.is_empty()
                || ![
                    &provider.authorization,
                    &provider.token,
                    &provider.documents,
                    &provider.callback,
                ]
                .into_iter()
                .all(secure_url)
                || provider.documents.query().is_some()
                || !provider.documents.path().ends_with('/')
            {
                return Err(KnowledgeError::Invalid);
            }
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|_| KnowledgeError::Transport)?;
        Ok(Self {
            providers,
            pending: Mutex::default(),
            client,
            pool,
            vault,
        })
    }

    pub fn protected_routes(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/oauth/{provider}/start", get(start))
            .route(
                "/documents/{provider}/{doc}",
                get(read_document).patch(update_document),
            )
            .with_state(Arc::clone(self))
    }

    pub fn callback_route(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/knowledge/oauth/callback", get(callback))
            .with_state(Arc::clone(self))
    }

    pub fn begin(&self, owner: &str, provider: &str, now: u64) -> Result<Url, KnowledgeError> {
        let config = self
            .providers
            .get(provider)
            .ok_or(KnowledgeError::Invalid)?;
        if !id(owner) {
            return Err(KnowledgeError::Denied);
        }
        let state = Uuid::new_v4().simple().to_string();
        let verifier = Zeroizing::new(format!(
            "{}{}",
            Uuid::new_v4().simple(),
            Uuid::new_v4().simple()
        ));
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let mut entries = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        entries.retain(|_, pending| pending.expires >= now);
        if entries.len() >= 2048 {
            return Err(KnowledgeError::Transport);
        }
        entries.insert(
            state.clone(),
            Pending {
                owner: owner.to_owned(),
                provider: provider.to_owned(),
                verifier,
                expires: now.saturating_add(STATE_TTL_SECONDS),
            },
        );
        let mut url = config.authorization.clone();
        url.query_pairs_mut()
            .append_pair("client_id", &config.client_id)
            .append_pair("response_type", "code")
            .append_pair("state", &state)
            .append_pair("scope", &config.scope)
            .append_pair("redirect_uri", config.callback.as_str())
            .append_pair("code_challenge_method", "S256")
            .append_pair("code_challenge", &challenge);
        Ok(url)
    }

    async fn exchange(&self, callback: Callback, now: u64) -> Result<(), KnowledgeError> {
        if callback.code.is_empty() || callback.code.len() > 4096 || callback.state.len() != 32 {
            return Err(KnowledgeError::Invalid);
        }
        let pending = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&callback.state)
            .filter(|pending| pending.expires >= now)
            .ok_or(KnowledgeError::Denied)?;
        let provider = self
            .providers
            .get(&pending.provider)
            .ok_or(KnowledgeError::Invalid)?;
        let response = self
            .client
            .post(provider.token.clone())
            .form(&[
                ("grant_type", "authorization_code"),
                ("code", callback.code.as_str()),
                ("client_id", provider.client_id.as_str()),
                ("client_secret", provider.client_secret.as_str()),
                ("redirect_uri", provider.callback.as_str()),
                ("code_verifier", pending.verifier.as_str()),
            ])
            .send()
            .await
            .map_err(|_| KnowledgeError::Transport)?;
        let body = Zeroizing::new(limited(response).await?);
        let token: TokenResponse =
            serde_json::from_slice(&body).map_err(|_| KnowledgeError::Transport)?;
        if token.access_token.is_empty() || token.access_token.len() > 8192 {
            return Err(KnowledgeError::Transport);
        }
        let grant = Grant {
            access_token: token.access_token,
            expires: now.saturating_add(token.expires_in.unwrap_or(3600).min(86400)),
        };
        let plaintext =
            Zeroizing::new(serde_json::to_vec(&grant).map_err(|_| KnowledgeError::Storage)?);
        let key = RecordKey {
            owner: &pending.owner,
            kind: "knowledge",
            row_id: &pending.provider,
        };
        let record = self
            .vault
            .seal(key, &plaintext)
            .map_err(|_| KnowledgeError::Storage)?;
        let now = i64::try_from(now).map_err(|_| KnowledgeError::Storage)?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|_| KnowledgeError::Storage)?;
        sqlx::query("INSERT INTO personal_secret(owner,kind,row_id,key_id,nonce,ciphertext,updated_at)
            VALUES($1,'knowledge',$2,$3,$4,$5,$6) ON CONFLICT(owner,kind,row_id) DO UPDATE SET
            key_id=excluded.key_id,nonce=excluded.nonce,ciphertext=excluded.ciphertext,updated_at=excluded.updated_at")
            .bind(&pending.owner).bind(&pending.provider).bind(record.key_id).bind(record.nonce)
            .bind(record.ciphertext).bind(now).execute(&mut *tx).await.map_err(|_| KnowledgeError::Storage)?;
        sqlx::query("INSERT INTO knowledge_grant(principal,provider,secret_row_id,approved_at)
            VALUES($1,$2,$3,$4) ON CONFLICT(principal,provider) DO UPDATE SET approved_at=excluded.approved_at")
            .bind(&pending.owner).bind(&pending.provider).bind(&pending.provider).bind(now)
            .execute(&mut *tx).await.map_err(|_| KnowledgeError::Storage)?;
        tx.commit().await.map_err(|_| KnowledgeError::Storage)?;
        Ok(())
    }

    async fn document(
        &self,
        principal: &KnowledgePrincipal,
        provider: &str,
        doc: &str,
        body: Option<Value>,
    ) -> Result<Value, KnowledgeError> {
        if !id(&principal.0) || !id(doc) {
            return Err(KnowledgeError::Invalid);
        }
        let config = self
            .providers
            .get(provider)
            .ok_or(KnowledgeError::Invalid)?;
        if body.is_some() && !config.allow_writes {
            return Err(KnowledgeError::Denied);
        }
        let row = sqlx::query("SELECT s.key_id,s.nonce,s.ciphertext FROM knowledge_grant g
            JOIN personal_secret s ON s.owner=g.principal AND s.kind='knowledge' AND s.row_id=g.secret_row_id
            WHERE g.principal=$1 AND g.provider=$2")
            .bind(&principal.0).bind(provider).fetch_optional(&self.pool).await
            .map_err(|_| KnowledgeError::Storage)?.ok_or(KnowledgeError::Denied)?;
        let record = VaultRecord {
            key_id: row.try_get("key_id").map_err(|_| KnowledgeError::Storage)?,
            nonce: row.try_get("nonce").map_err(|_| KnowledgeError::Storage)?,
            ciphertext: row
                .try_get("ciphertext")
                .map_err(|_| KnowledgeError::Storage)?,
        };
        let encoded = self
            .vault
            .open(
                RecordKey {
                    owner: &principal.0,
                    kind: "knowledge",
                    row_id: provider,
                },
                &record,
            )
            .map_err(|_| KnowledgeError::Denied)?;
        let grant: Grant = serde_json::from_slice(&encoded).map_err(|_| KnowledgeError::Storage)?;
        if grant.expires < unix_seconds() {
            return Err(KnowledgeError::Denied);
        }
        let token = Zeroizing::new(grant.access_token);
        let url = config
            .documents
            .join(doc)
            .map_err(|_| KnowledgeError::Invalid)?;
        let mut request = self
            .client
            .request(
                if body.is_some() {
                    Method::PATCH
                } else {
                    Method::GET
                },
                url,
            )
            .bearer_auth(token.as_str());
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .await
            .map_err(|_| KnowledgeError::Transport)?;
        let bytes = Zeroizing::new(limited(response).await?);
        let decoded: Value =
            serde_json::from_slice(&bytes).map_err(|_| KnowledgeError::Transport)?;
        Ok(redact_document(decoded, token.as_str()))
    }
}

async fn limited(mut response: reqwest::Response) -> Result<Vec<u8>, KnowledgeError> {
    if !response.status().is_success() {
        return Err(KnowledgeError::Transport);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| KnowledgeError::Transport)?
    {
        if bytes.len().saturating_add(chunk.len()) > MAX_BODY {
            return Err(KnowledgeError::Transport);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn redact_document(value: Value, token: &str) -> Value {
    match value {
        Value::String(text) => Value::String(Redactor::redact_sensitive(
            &text.replace(token, "[REDACTED]"),
        )),
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| redact_document(item, token))
                .collect(),
        ),
        Value::Object(items) => Value::Object(
            items
                .into_iter()
                .map(|(name, item)| {
                    (
                        name.replace(token, "[REDACTED]"),
                        redact_document(item, token),
                    )
                })
                .collect(),
        ),
        value => value,
    }
}

fn id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'@'))
}

fn secure_url(url: &Url) -> bool {
    let local = match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "https" || (local && url.scheme() == "http"))
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

async fn start(
    State(service): State<Arc<KnowledgeGateway>>,
    Extension(principal): Extension<KnowledgePrincipal>,
    Path(provider): Path<String>,
) -> Result<Redirect, KnowledgeError> {
    Ok(Redirect::temporary(
        service
            .begin(&principal.0, &provider, unix_seconds())?
            .as_str(),
    ))
}

async fn callback(
    State(service): State<Arc<KnowledgeGateway>>,
    Query(input): Query<Callback>,
) -> Result<StatusCode, KnowledgeError> {
    service.exchange(input, unix_seconds()).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn read_document(
    State(service): State<Arc<KnowledgeGateway>>,
    Extension(principal): Extension<KnowledgePrincipal>,
    Path((provider, doc)): Path<(String, String)>,
) -> Result<Json<Value>, KnowledgeError> {
    Ok(Json(
        service.document(&principal, &provider, &doc, None).await?,
    ))
}

async fn update_document(
    State(service): State<Arc<KnowledgeGateway>>,
    Extension(principal): Extension<KnowledgePrincipal>,
    Path((provider, doc)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, KnowledgeError> {
    Ok(Json(
        service
            .document(&principal, &provider, &doc, Some(body))
            .await?,
    ))
}
