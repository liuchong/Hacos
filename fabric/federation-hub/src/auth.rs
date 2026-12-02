use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
};

use axum::http::{HeaderMap, HeaderValue, Method, Uri};
use base64::{Engine, engine::general_purpose::STANDARD};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey, pkcs8::DecodePublicKey};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

const MAX_SKEW_SECONDS: u64 = 60;
const NONCE_TTL_SECONDS: u64 = 180;
const MAX_NONCES: usize = 16_384;

pub const PEER_ID: &str = "x-fed-peer-id";
pub const KEY_ID: &str = "x-fed-key-id";
pub const TIMESTAMP: &str = "x-fed-timestamp";
pub const NONCE: &str = "x-fed-nonce";
pub const SIGNATURE: &str = "x-fed-signature";

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("federation authentication failed")]
    Invalid,
    #[error("federation request timestamp is outside its permitted window")]
    Expired,
    #[error("federation nonce was already consumed")]
    Replay,
    #[error("federation authentication capacity is exhausted")]
    Capacity,
    #[error("invalid federation key configuration")]
    Configuration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerIdentity {
    pub id: String,
    pub public_chats: BTreeSet<String>,
    pub can_vote: bool,
}

struct Peer {
    identity: PeerIdentity,
    keys: BTreeMap<String, VerifyingKey>,
}

#[derive(Default)]
pub struct PeerKeyring(BTreeMap<String, Peer>);

fn token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

impl PeerKeyring {
    pub fn insert_key(
        &mut self,
        identity: PeerIdentity,
        key_id: String,
        key: VerifyingKey,
    ) -> Result<(), AuthError> {
        if !token(&identity.id) || !token(&key_id) || key.is_weak() {
            return Err(AuthError::Configuration);
        }
        if self
            .0
            .values()
            .any(|peer| self_key_reused(&peer.keys, &key))
        {
            return Err(AuthError::Configuration);
        }
        let peer = self.0.entry(identity.id.clone()).or_insert_with(|| Peer {
            identity: identity.clone(),
            keys: BTreeMap::new(),
        });
        if peer.identity != identity || peer.keys.contains_key(&key_id) {
            return Err(AuthError::Configuration);
        }
        peer.keys.insert(key_id, key);
        Ok(())
    }

    pub fn insert_pem(
        &mut self,
        identity: PeerIdentity,
        key_id: String,
        pem: &str,
    ) -> Result<(), AuthError> {
        let key = VerifyingKey::from_public_key_pem(pem).map_err(|_| AuthError::Configuration)?;
        self.insert_key(identity, key_id, key)
    }

    pub(crate) fn allows_chat(&self, peer: &PeerIdentity, chat: &str, voting: bool) -> bool {
        self.0.get(&peer.id).is_some_and(|record| {
            record.identity == *peer
                && record.identity.public_chats.contains(chat)
                && (!voting || record.identity.can_vote)
        })
    }

    pub fn peer_ids(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    pub fn voting_peer_count(&self) -> usize {
        self.0
            .values()
            .filter(|peer| peer.identity.can_vote)
            .count()
    }
}

fn self_key_reused(keys: &BTreeMap<String, VerifyingKey>, candidate: &VerifyingKey) -> bool {
    keys.values().any(|present| present == candidate)
}

fn single<'a>(headers: &'a HeaderMap, key: &str) -> Result<&'a str, AuthError> {
    let all = headers.get_all(key);
    let mut values = all.iter();
    let one = values
        .next()
        .and_then(|value| value.to_str().ok())
        .ok_or(AuthError::Invalid)?;
    if values.next().is_some() {
        return Err(AuthError::Invalid);
    }
    Ok(one)
}

fn request_message(
    method: &Method,
    uri: &Uri,
    timestamp: &str,
    nonce: &str,
    body: &[u8],
) -> Result<String, AuthError> {
    let route = uri.path_and_query().ok_or(AuthError::Invalid)?;
    Ok(format!(
        "{}\n{}\n{timestamp}\n{nonce}\n{}",
        method,
        route.as_str(),
        hex::encode(Sha256::digest(body))
    ))
}

pub struct Ed25519Verifier {
    keyring: Arc<PeerKeyring>,
    nonces: Mutex<HashMap<(String, String), u64>>,
}

impl Ed25519Verifier {
    pub fn new(keyring: Arc<PeerKeyring>) -> Self {
        Self {
            keyring,
            nonces: Mutex::default(),
        }
    }

    pub fn verify(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
        now: u64,
    ) -> Result<PeerIdentity, AuthError> {
        let id = single(headers, PEER_ID)?;
        let key_id = single(headers, KEY_ID)?;
        let timestamp = single(headers, TIMESTAMP)?;
        let nonce = single(headers, NONCE)?;
        let sig = single(headers, SIGNATURE)?;
        if !token(id)
            || !token(key_id)
            || nonce.len() < 16
            || !token(nonce)
            || timestamp.len() > 12
            || sig.len() != 88
        {
            return Err(AuthError::Invalid);
        }
        let timestamp_seconds = timestamp.parse::<u64>().map_err(|_| AuthError::Invalid)?;
        if timestamp_seconds.abs_diff(now) > MAX_SKEW_SECONDS {
            return Err(AuthError::Expired);
        }
        let peer = self.keyring.0.get(id).ok_or(AuthError::Invalid)?;
        let key = peer.keys.get(key_id).ok_or(AuthError::Invalid)?;
        let bytes = STANDARD.decode(sig).map_err(|_| AuthError::Invalid)?;
        let signature = Signature::try_from(bytes.as_slice()).map_err(|_| AuthError::Invalid)?;
        let message = request_message(method, uri, timestamp, nonce, body)?;
        key.verify_strict(message.as_bytes(), &signature)
            .map_err(|_| AuthError::Invalid)?;

        let mut nonces = self
            .nonces
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let index = (id.to_owned(), nonce.to_owned());
        if nonces.get(&index).is_some_and(|expiry| *expiry >= now) {
            return Err(AuthError::Replay);
        }
        if nonces.len() >= MAX_NONCES {
            nonces.retain(|_, expiry| *expiry >= now);
            if nonces.len() >= MAX_NONCES {
                return Err(AuthError::Capacity);
            }
        }
        nonces.insert(index, now.saturating_add(NONCE_TTL_SECONDS));
        Ok(peer.identity.clone())
    }
}

pub struct SigningIdentity {
    id: String,
    key_id: String,
    key: SigningKey,
}

impl SigningIdentity {
    pub fn new(id: String, key_id: String, key: SigningKey) -> Result<Self, AuthError> {
        if !token(&id) || !token(&key_id) {
            return Err(AuthError::Configuration);
        }
        Ok(Self { id, key_id, key })
    }

    pub fn sign(
        &self,
        method: &Method,
        uri: &Uri,
        body: &[u8],
        now: u64,
    ) -> Result<HeaderMap, AuthError> {
        let timestamp = now.to_string();
        let nonce = Uuid::new_v4().simple().to_string();
        let canonical = request_message(method, uri, &timestamp, &nonce, body)?;
        let signature = STANDARD.encode(self.key.sign(canonical.as_bytes()).to_bytes());
        let mut headers = HeaderMap::new();
        for (name, value) in [
            (PEER_ID, self.id.as_str()),
            (KEY_ID, self.key_id.as_str()),
            (TIMESTAMP, &timestamp),
            (NONCE, &nonce),
            (SIGNATURE, &signature),
        ] {
            headers.insert(
                name,
                HeaderValue::from_str(value).map_err(|_| AuthError::Configuration)?,
            );
        }
        Ok(headers)
    }
}
