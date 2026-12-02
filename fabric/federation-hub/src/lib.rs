//! Signed federation requests and deterministic decisions from authenticated peers.

mod auth;
mod decision;

use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, OriginalUri, Path, State},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::json;

pub use auth::{
    AuthError, Ed25519Verifier, KEY_ID, NONCE, PEER_ID, PeerIdentity, PeerKeyring, SIGNATURE,
    SigningIdentity, TIMESTAMP,
};
pub use decision::{Decision, DecisionAggregator, DecisionError, DecisionVote, Verdict};

#[derive(Clone)]
pub struct PeerRouter {
    registry: Arc<PeerKeyring>,
    verifier: Arc<Ed25519Verifier>,
    decisions: Arc<DecisionAggregator>,
}

impl PeerRouter {
    pub fn new(registry: Arc<PeerKeyring>, decisions: Arc<DecisionAggregator>) -> Self {
        let verifier = Arc::new(Ed25519Verifier::new(Arc::clone(&registry)));
        Self {
            registry,
            verifier,
            decisions,
        }
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/federation/v1/well-known", get(well_known))
            .route("/federation/v1/peers", get(peers))
            .route("/federation/v1/work/proposals", post(vote))
            .route("/federation/v1/work/proposals/{id}", get(decision))
            .layer(DefaultBodyLimit::max(64 * 1024))
            .with_state(self)
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

async fn well_known() -> impl IntoResponse {
    Json(
        json!({"signature":"ed25519","peers":"/federation/v1/peers","proposals":"/federation/v1/work/proposals"}),
    )
}

async fn peers(
    State(state): State<PeerRouter>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Response {
    match state
        .verifier
        .verify(&Method::GET, &uri, &headers, &[], now())
    {
        Ok(_) => {
            Json(json!({"peers": state.registry.peer_ids().collect::<Vec<_>>()})).into_response()
        }
        Err(error) => auth_error(error),
    }
}

async fn vote(
    State(state): State<PeerRouter>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let peer = match state
        .verifier
        .verify(&Method::POST, &uri, &headers, &body, now())
    {
        Ok(peer) => peer,
        Err(error) => return auth_error(error),
    };
    let Ok(vote) = serde_json::from_slice::<DecisionVote>(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid proposal vote"})),
        )
            .into_response();
    };
    match state.decisions.record(&peer, vote).await {
        Ok(decision) => Json(decision).into_response(),
        Err(error) => decision_error(error),
    }
}

async fn decision(
    State(state): State<PeerRouter>,
    OriginalUri(uri): OriginalUri,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let peer = match state
        .verifier
        .verify(&Method::GET, &uri, &headers, &[], now())
    {
        Ok(peer) => peer,
        Err(error) => return auth_error(error),
    };
    match state.decisions.get(&peer, &id).await {
        Ok(Some(decision)) => Json(decision).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => decision_error(error),
    }
}

fn auth_error(error: AuthError) -> Response {
    let status = match error {
        AuthError::Capacity => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::UNAUTHORIZED,
    };
    (status, Json(json!({"error":error.to_string()}))).into_response()
}

fn decision_error(error: DecisionError) -> Response {
    let status = match error {
        DecisionError::Denied => StatusCode::FORBIDDEN,
        DecisionError::Invalid => StatusCode::BAD_REQUEST,
        DecisionError::Conflict => StatusCode::CONFLICT,
        DecisionError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({"error":error.to_string()}))).into_response()
}
