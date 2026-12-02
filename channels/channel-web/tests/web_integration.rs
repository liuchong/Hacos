use std::sync::Arc;

use axum::{
    Json, Router,
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    http::HeaderMap,
    response::Html,
    routing::{get, post},
};
use channel_web::{
    CdpClient, WebDeliverySink, WebSnapshotFetcher, extract_pdf_text, validate_target_url,
    verify_webhook_hmac,
};
use futures_util::StreamExt;
use hmac::{Hmac, Mac};
use job_queue::ProactiveDeliverySink;
use lopdf::{
    Document, Object, Stream, content::{Content, Operation}, dictionary,
};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::net::TcpListener;
use zeroize::Zeroizing;

fn build_sample_pdf_bytes(line: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let mut doc = Document::with_version("1.5");
    let pages_id = doc.new_object_id();
    let font_id = doc.add_object(dictionary! {
        "Type" => "Font",
        "Subtype" => "Type1",
        "BaseFont" => "Helvetica",
    });
    let resources_id = doc.add_object(dictionary! {
        "Font" => dictionary! { "F1" => font_id },
    });
    let content = Content {
        operations: vec![
            Operation::new("BT", vec![]),
            Operation::new("Tf", vec!["F1".into(), 12.into()]),
            Operation::new("Td", vec![72.into(), 720.into()]),
            Operation::new("Tj", vec![Object::string_literal(line)]),
            Operation::new("ET", vec![]),
        ],
    };
    let content_id = doc.add_object(Stream::new(dictionary! {}, content.encode()?));
    let page_id = doc.add_object(dictionary! {
        "Type" => "Page",
        "Parent" => pages_id,
        "Contents" => content_id,
    });
    let pages = dictionary! {
        "Type" => "Pages",
        "Kids" => vec![page_id.into()],
        "Count" => 1,
        "Resources" => resources_id,
        "MediaBox" => vec![0.into(), 0.into(), 612.into(), 792.into()],
    };
    doc.objects.insert(pages_id, Object::Dictionary(pages));
    let catalog_id = doc.add_object(dictionary! {
        "Type" => "Catalog",
        "Pages" => pages_id,
    });
    doc.trailer.set("Root", catalog_id);
    doc.compress();
    let mut bytes = Vec::new();
    doc.save_to(&mut bytes)?;
    Ok(bytes)
}

async fn handle_cdp_ws(ws: WebSocketUpgrade) -> axum::response::Response {
    ws.on_upgrade(|mut socket: WebSocket| async move {
        while let Some(Ok(Message::Text(text))) = socket.next().await {
            if let Ok(val) = serde_json::from_str::<Value>(&text) {
                let id = val.get("id").and_then(Value::as_i64).unwrap_or(1);
                let resp = json!({
                    "id": id,
                    "result": { "result": { "type": "string", "value": "cdp-eval-ok" } }
                });
                let _ = socket.send(Message::Text(resp.to_string().into())).await;
                break;
            }
        }
    })
}

#[tokio::test]
async fn web_ssrf_snapshot_lopdf_cdp_and_webhook_sink() -> Result<(), Box<dyn std::error::Error>> {
    // 1. SSRF blocks loopback & link-local by default.
    assert!(validate_target_url("http://127.0.0.1:8080/admin", false).is_err());
    assert!(validate_target_url("http://169.254.169.254/latest/meta-data", false).is_err());
    assert!(validate_target_url("http://10.0.0.1/internal", true).is_err());

    let delivered_sig = Arc::new(tokio::sync::Mutex::new(None::<(String, Vec<u8>)>));
    let app = Router::new()
        .route(
            "/page",
            get(|| async {
                Html("<html><head><title>Portal</title></head><body><h1>Hello Web</h1><script>x=1</script></body></html>")
            }),
        )
        .route("/cdp", get(handle_cdp_ws))
        .route(
            "/hook",
            post({
                let rec = Arc::clone(&delivered_sig);
                move |headers: HeaderMap, body: axum::body::Bytes| async move {
                    let sig = headers
                        .get("x-web-signature-256")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    *rec.lock().await = Some((sig, body.to_vec()));
                    Json(json!({ "ok": true }))
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 2. Fetcher snapshot strips scripts cleanly.
    let fetcher = WebSnapshotFetcher::new(true)?;
    let snap = fetcher.fetch(&format!("http://{addr}/page")).await?;
    assert_eq!(snap.status, 200);
    assert_eq!(snap.title, "Portal");
    assert_eq!(snap.text, "Portal Hello Web");

    // 3. Pure-Rust lopdf text extraction on real generated PDF bytes.
    let pdf_bytes = build_sample_pdf_bytes("Hello Rust PDF 884210")?;
    let pdf_text = extract_pdf_text(&pdf_bytes)?;
    assert!(pdf_text.contains("Hello Rust PDF 884210"));

    // 4. CDP WebSocket RPC call.
    let eval_out = CdpClient::eval(&format!("ws://{addr}/cdp"), "1 + 1").await?;
    assert_eq!(eval_out["result"]["value"], json!("cdp-eval-ok"));

    // 5. Proactive WebDeliverySink + HMAC verification.
    let secret = Zeroizing::new(b"web-webhook-secret-key-at-least-32-bytes".to_vec());
    let sink = WebDeliverySink::new(
        format!("http://{addr}/hook").parse()?,
        Some(secret.clone()),
    )?;
    let res = sink
        .deliver("web", "user-1", json!({ "msg": "ping" }), "web-key-1")
        .await?;
    assert_eq!(res["delivered"], json!(true));
    let (sig, raw) = delivered_sig.lock().await.clone().expect("hook captured");
    assert!(verify_webhook_hmac(&secret, &raw, &sig));

    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_slice())?;
    mac.update(b"tampered");
    let bad_sig = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));
    assert!(!verify_webhook_hmac(&secret, &raw, &bad_sig));

    srv.abort();
    Ok(())
}
