//! Scope-bound credential storage and execution with host-only plaintext access.

use std::{collections::BTreeMap, sync::Arc};

use aes_gcm::{
    Aes256Gcm, Nonce,
    aead::{Aead, AeadCore, KeyInit, OsRng, Payload},
};
use agent_protocol::ChatScope;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
use domain_proto::Redactor;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{AnyPool, Row};
use thiserror::Error;
use zeroize::Zeroizing;

const MAX_SECRET_BYTES: usize = 16 * 1024;
const MAX_EXECUTION_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const SESSION_LIFETIME: u64 = 2 * 60 * 60;

#[derive(Debug, Error)]
pub enum VaultError {
    #[error("personal action requires a recent verified human direct chat")]
    Denied,
    #[error("invalid credential record")]
    Invalid,
    #[error("credential could not be opened")]
    Authentication,
    #[error("credential vault is not configured")]
    Configuration,
    #[error("credential was not found")]
    Missing,
    #[error("personal operation failed")]
    Execution,
    #[error("credential storage operation failed")]
    Storage(#[from] sqlx::Error),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VaultRecord {
    pub key_id: String,
    pub nonce: String,
    pub ciphertext: String,
}

#[derive(Clone, Copy)]
pub struct RecordKey<'a> {
    pub owner: &'a str,
    pub kind: &'a str,
    pub row_id: &'a str,
}

impl RecordKey<'_> {
    fn aad(self) -> Result<Vec<u8>, VaultError> {
        if [self.owner, self.kind, self.row_id]
            .iter()
            .any(|value| !valid(value))
        {
            return Err(VaultError::Invalid);
        }
        serde_json::to_vec(&("credential", self.owner, self.kind, self.row_id))
            .map_err(|_| VaultError::Invalid)
    }
}

fn valid(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.contains('\0')
}

pub struct VersionedAeadVault {
    keys: BTreeMap<String, Zeroizing<[u8; 32]>>,
    active: String,
}

impl VersionedAeadVault {
    pub fn new(
        keys: BTreeMap<String, Zeroizing<[u8; 32]>>,
        active: String,
    ) -> Result<Self, VaultError> {
        if keys.len() > 32 || !keys.contains_key(&active) || keys.keys().any(|key| !valid(key)) {
            return Err(VaultError::Configuration);
        }
        Ok(Self { keys, active })
    }

    pub fn seal(&self, key: RecordKey<'_>, plaintext: &[u8]) -> Result<VaultRecord, VaultError> {
        if !(1..=MAX_SECRET_BYTES).contains(&plaintext.len()) {
            return Err(VaultError::Invalid);
        }
        let aad = key.aad()?;
        let secret = self
            .keys
            .get(&self.active)
            .ok_or(VaultError::Configuration)?;
        let cipher =
            Aes256Gcm::new_from_slice(secret.as_ref()).map_err(|_| VaultError::Configuration)?;
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let ciphertext = cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: plaintext,
                    aad: &aad,
                },
            )
            .map_err(|_| VaultError::Authentication)?;
        Ok(VaultRecord {
            key_id: self.active.clone(),
            nonce: STANDARD_NO_PAD.encode(nonce),
            ciphertext: STANDARD_NO_PAD.encode(ciphertext),
        })
    }

    pub fn open(
        &self,
        key: RecordKey<'_>,
        record: &VaultRecord,
    ) -> Result<Zeroizing<Vec<u8>>, VaultError> {
        if record.nonce.len() != 16
            || record.ciphertext.len() > (MAX_SECRET_BYTES + 16).div_ceil(3) * 4
        {
            return Err(VaultError::Authentication);
        }
        let secret = self
            .keys
            .get(&record.key_id)
            .ok_or(VaultError::Authentication)?;
        let aad = key.aad()?;
        let nonce = STANDARD_NO_PAD
            .decode(&record.nonce)
            .map_err(|_| VaultError::Authentication)?;
        let nonce: [u8; 12] = nonce.try_into().map_err(|_| VaultError::Authentication)?;
        let bytes = STANDARD_NO_PAD
            .decode(&record.ciphertext)
            .map_err(|_| VaultError::Authentication)?;
        let cipher =
            Aes256Gcm::new_from_slice(secret.as_ref()).map_err(|_| VaultError::Authentication)?;
        cipher
            .decrypt(
                &Nonce::from(nonce),
                Payload {
                    msg: &bytes,
                    aad: &aad,
                },
            )
            .map(Zeroizing::new)
            .map_err(|_| VaultError::Authentication)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrincipalKind {
    Human,
    Application,
}

/// Produced by the trusted channel adapter after verifying the event and its sender.
pub struct VerifiedWebhook {
    pub scope: ChatScope,
    pub principal: String,
    pub kind: PrincipalKind,
    pub issued_at: u64,
}

pub struct PersonalIdentityGuard;

pub struct PersonalAuthorization<'a> {
    owner: &'a str,
    chat_id: &'a str,
}

impl PersonalAuthorization<'_> {
    pub fn owner(&self) -> &str {
        self.owner
    }

    pub fn chat_id(&self) -> &str {
        self.chat_id
    }
}

impl PersonalIdentityGuard {
    pub fn authorize(
        event: &VerifiedWebhook,
        now: u64,
    ) -> Result<PersonalAuthorization<'_>, VaultError> {
        let ChatScope::P2P { owner, chat_id } = &event.scope else {
            return Err(VaultError::Denied);
        };
        if &event.principal != owner
            || !valid(owner)
            || !valid(chat_id)
            || event.kind != PrincipalKind::Human
            || now
                .checked_sub(event.issued_at)
                .is_none_or(|age| age > SESSION_LIFETIME)
        {
            return Err(VaultError::Denied);
        }
        Ok(PersonalAuthorization { owner, chat_id })
    }
}

#[async_trait]
pub trait PersonalTransport: Send + Sync {
    /// Receives plaintext only after scope checks, inside the host.
    async fn execute(
        &self,
        principal: &PersonalAuthorization<'_>,
        operation: &str,
        credential: &[u8],
        input: Value,
    ) -> Result<Value, VaultError>;
}

pub struct ScopedExecutionBroker {
    pool: AnyPool,
    cipher: Arc<VersionedAeadVault>,
    transport: Arc<dyn PersonalTransport>,
}

impl ScopedExecutionBroker {
    pub fn new(
        pool: AnyPool,
        cipher: Arc<VersionedAeadVault>,
        transport: Arc<dyn PersonalTransport>,
    ) -> Self {
        Self {
            pool,
            cipher,
            transport,
        }
    }

    pub async fn store(
        &self,
        event: &VerifiedWebhook,
        now: u64,
        kind: &str,
        row_id: &str,
        plaintext: Zeroizing<Vec<u8>>,
    ) -> Result<(), VaultError> {
        let principal = PersonalIdentityGuard::authorize(event, now)?;
        let key = RecordKey {
            owner: principal.owner,
            kind,
            row_id,
        };
        let ciphertext = self.cipher.seal(key, &plaintext)?;
        let now = i64::try_from(now).map_err(|_| VaultError::Invalid)?;
        sqlx::query("INSERT INTO personal_secret(owner,kind,row_id,key_id,nonce,ciphertext,updated_at)
            VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(owner,kind,row_id) DO UPDATE SET
            key_id=excluded.key_id, nonce=excluded.nonce, ciphertext=excluded.ciphertext, updated_at=excluded.updated_at")
            .bind(key.owner).bind(kind).bind(row_id).bind(ciphertext.key_id).bind(ciphertext.nonce)
            .bind(ciphertext.ciphertext).bind(now).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn run(
        &self,
        event: &VerifiedWebhook,
        now: u64,
        kind: &str,
        row_id: &str,
        operation: &str,
        input: Value,
    ) -> Result<Value, VaultError> {
        let principal = PersonalIdentityGuard::authorize(event, now)?;
        let key = RecordKey {
            owner: principal.owner,
            kind,
            row_id,
        };
        if !valid(operation) {
            return Err(VaultError::Invalid);
        }
        key.aad()?;
        let row = sqlx::query("SELECT key_id,nonce,ciphertext FROM personal_secret WHERE owner=$1 AND kind=$2 AND row_id=$3")
            .bind(key.owner).bind(kind).bind(row_id).fetch_optional(&self.pool).await?.ok_or(VaultError::Missing)?;
        let record = VaultRecord {
            key_id: row.try_get("key_id")?,
            nonce: row.try_get("nonce")?,
            ciphertext: row.try_get("ciphertext")?,
        };
        let secret = self.cipher.open(key, &record)?;
        let response = self
            .transport
            .execute(&principal, operation, &secret, input)
            .await
            .map_err(|_| VaultError::Execution)?;
        if serde_json::to_vec(&response)
            .map_err(|_| VaultError::Execution)?
            .len()
            > MAX_EXECUTION_RESPONSE_BYTES
        {
            return Err(VaultError::Execution);
        }
        let b64 = Zeroizing::new(STANDARD_NO_PAD.encode(secret.as_slice()));
        let plain = std::str::from_utf8(&secret)
            .ok()
            .filter(|value| !value.is_empty());
        Ok(redact(response, plain, &b64))
    }
}

fn redact(value: Value, secret: Option<&str>, encoded: &str) -> Value {
    let redact_string = |text: String| {
        let text = secret.map_or_else(|| text.clone(), |value| text.replace(value, "[REDACTED]"));
        Redactor::redact_sensitive(&text.replace(encoded, "[REDACTED]"))
    };
    match value {
        Value::String(text) => Value::String(redact_string(text)),
        Value::Array(values) => Value::Array(
            values
                .into_iter()
                .map(|value| redact(value, secret, encoded))
                .collect(),
        ),
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(name, value)| (redact_string(name), redact(value, secret, encoded)))
                .collect(),
        ),
        value => value,
    }
}
