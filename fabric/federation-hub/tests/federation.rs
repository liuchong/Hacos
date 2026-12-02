use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    http::{Method, Request, StatusCode, Uri},
};
use ed25519_dalek::SigningKey;
use federation_hub::{
    AuthError, Decision, DecisionAggregator, Ed25519Verifier, PEER_ID, PeerIdentity, PeerKeyring,
    PeerRouter, SIGNATURE, SigningIdentity, TIMESTAMP, Verdict,
};
use http_body_util::BodyExt;
use serde_json::json;
use state_store::StateDatabase;
use tower::ServiceExt;

fn epoch_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[tokio::test]
async fn federation_ed25519_auth_quorum_and_chat_isolation()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let db = StateDatabase::sqlite(&temp.path().join("fed.sqlite"), None).await?;

    let alpha_key = SigningKey::from_bytes(&[11u8; 32]);
    let beta_key = SigningKey::from_bytes(&[22u8; 32]);

    let alpha_id = PeerIdentity {
        id: "peer-alpha".into(),
        public_chats: BTreeSet::from(["pub-room".into()]),
        can_vote: true,
    };
    let beta_id = PeerIdentity {
        id: "peer-beta".into(),
        public_chats: BTreeSet::from(["pub-room".into()]),
        can_vote: true,
    };

    let mut keyring = PeerKeyring::default();
    keyring.insert_key(alpha_id, "k1".into(), alpha_key.verifying_key())?;
    keyring.insert_key(beta_id, "k1".into(), beta_key.verifying_key())?;
    let keyring = Arc::new(keyring);
    let decisions = Arc::new(
        DecisionAggregator::new(db.pool().clone(), Arc::clone(&keyring), 2).await?,
    );
    let app = PeerRouter::new(Arc::clone(&keyring), decisions).router();

    let alpha_signer = SigningIdentity::new("peer-alpha".into(), "k1".into(), alpha_key)?;
    let beta_signer = SigningIdentity::new("peer-beta".into(), "k1".into(), beta_key)?;
    let now = epoch_now();

    // 1. Authorized peer list query
    let uri: Uri = "/federation/v1/peers".parse()?;
    let headers = alpha_signer.sign(&Method::GET, &uri, &[], now)?;
    let mut req = Request::builder().method(Method::GET).uri(uri.clone()).body(Body::empty())?;
    *req.headers_mut() = headers.clone();
    let res = app.clone().oneshot(req).await?;
    assert_eq!(res.status(), StatusCode::OK);

    // 2. Replay of exact nonce/signature is rejected with 401
    let mut replay_req = Request::builder().method(Method::GET).uri(uri.clone()).body(Body::empty())?;
    *replay_req.headers_mut() = headers;
    let replay_res = app.clone().oneshot(replay_req).await?;
    assert_eq!(replay_res.status(), StatusCode::UNAUTHORIZED);

    // 3. Stale timestamp (> 60s skew) rejected directly by verifier & HTTP 401
    let stale_headers = alpha_signer.sign(&Method::GET, &uri, &[], now - 300)?;
    let verifier = Ed25519Verifier::new(Arc::clone(&keyring));
    assert!(matches!(
        verifier.verify(&Method::GET, &uri, &stale_headers, &[], now),
        Err(AuthError::Expired)
    ));
    let mut stale_req = Request::builder().method(Method::GET).uri(uri).body(Body::empty())?;
    *stale_req.headers_mut() = stale_headers;
    assert_eq!(app.clone().oneshot(stale_req).await?.status(), StatusCode::UNAUTHORIZED);

    // 4. Tampered payload rejected with 401
    let vote_uri: Uri = "/federation/v1/work/proposals".parse()?;
    let vote_body = serde_json::to_vec(&json!({
        "proposal_id": "prop-1",
        "public_chat": "pub-room",
        "subject": "Approve release plan",
        "verdict": "approve",
        "rationale": "All checks green"
    }))?;
    let bad_headers = alpha_signer.sign(&Method::POST, &vote_uri, &vote_body, now)?;
    let tampered = serde_json::to_vec(&json!({
        "proposal_id": "prop-1",
        "public_chat": "pub-room",
        "subject": "Tampered",
        "verdict": "reject",
        "rationale": "Hijacked"
    }))?;
    let mut tampered_req = Request::builder()
        .method(Method::POST)
        .uri(vote_uri.clone())
        .body(Body::from(tampered))?;
    *tampered_req.headers_mut() = bad_headers;
    assert_eq!(app.clone().oneshot(tampered_req).await?.status(), StatusCode::UNAUTHORIZED);

    // 5. Corrupt timestamp/signature header rejected cleanly
    let mut forged_headers = alpha_signer.sign(&Method::POST, &vote_uri, &vote_body, now)?;
    forged_headers.insert(TIMESTAMP, "9999999999999".parse()?);
    forged_headers.insert(PEER_ID, "peer-alpha".parse()?);
    forged_headers.insert(SIGNATURE, "A".repeat(88).parse()?);
    let mut forged_req = Request::builder()
        .method(Method::POST)
        .uri(vote_uri.clone())
        .body(Body::from(vote_body.clone()))?;
    *forged_req.headers_mut() = forged_headers;
    assert_eq!(app.clone().oneshot(forged_req).await?.status(), StatusCode::UNAUTHORIZED);

    // 6. Unauthorized private chat denied with 403
    let private_body = serde_json::to_vec(&json!({
        "proposal_id": "prop-priv",
        "public_chat": "p2p-secret-chat",
        "subject": "Leak check",
        "verdict": "approve",
        "rationale": "Should not pass"
    }))?;
    let priv_headers = alpha_signer.sign(&Method::POST, &vote_uri, &private_body, now)?;
    let mut priv_req = Request::builder()
        .method(Method::POST)
        .uri(vote_uri.clone())
        .body(Body::from(private_body))?;
    *priv_req.headers_mut() = priv_headers;
    assert_eq!(app.clone().oneshot(priv_req).await?.status(), StatusCode::FORBIDDEN);

    // 7. Quorum reached across 2 valid peers -> Pending then Approve
    let h1 = alpha_signer.sign(&Method::POST, &vote_uri, &vote_body, now)?;
    let mut r1 = Request::builder()
        .method(Method::POST)
        .uri(vote_uri.clone())
        .body(Body::from(vote_body.clone()))?;
    *r1.headers_mut() = h1;
    let res1 = app.clone().oneshot(r1).await?;
    assert_eq!(res1.status(), StatusCode::OK);
    let d1: Decision = serde_json::from_slice(&res1.into_body().collect().await?.to_bytes())?;
    assert_eq!(d1.verdict, Verdict::Pending);

    let h2 = beta_signer.sign(&Method::POST, &vote_uri, &vote_body, now)?;
    let mut r2 = Request::builder()
        .method(Method::POST)
        .uri(vote_uri)
        .body(Body::from(vote_body))?;
    *r2.headers_mut() = h2;
    let res2 = app.clone().oneshot(r2).await?;
    assert_eq!(res2.status(), StatusCode::OK);
    let d2: Decision = serde_json::from_slice(&res2.into_body().collect().await?.to_bytes())?;
    assert_eq!(d2.verdict, Verdict::Approve);
    assert_eq!(d2.approvals, 2);

    // 8. Query aggregated decision via signed GET
    let get_uri: Uri = "/federation/v1/work/proposals/prop-1".parse()?;
    let h_get = alpha_signer.sign(&Method::GET, &get_uri, &[], now)?;
    let mut r_get = Request::builder()
        .method(Method::GET)
        .uri(get_uri)
        .body(Body::empty())?;
    *r_get.headers_mut() = h_get;
    let res_get = app.oneshot(r_get).await?;
    assert_eq!(res_get.status(), StatusCode::OK);
    let body_bytes = res_get.into_body().collect().await?.to_bytes();
    let d_get: serde_json::Value = serde_json::from_slice(&body_bytes)?;
    assert_eq!(d_get["verdict"], json!("approve"));

    Ok(())
}
