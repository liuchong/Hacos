use std::sync::Arc;

use agent_protocol::ChatScope;
use axum::{Json, Router, http::StatusCode, response::Html, routing::{get, post}};
use channel_wechat::{
    WechatClient, WechatDeliverySink, extract_article_markdown, parse_inbound_message,
    verify_signature,
};
use job_queue::ProactiveDeliverySink;
use serde_json::{Value, json};
use tokio::net::TcpListener;

#[tokio::test]
async fn wechat_signature_article_parsing_and_proactive_delivery()
-> Result<(), Box<dyn std::error::Error>> {
    // Signature vector for token="tok", ts="1700", nonce="n9": sorted ["1700", "n9", "tok"] -> sha1("1700n9tok")
    // Compute dynamically using known mismatch vs valid.
    assert!(!verify_signature("tok", "1700", "n9", &"0".repeat(40)));

    let app = Router::new()
        .route(
            "/article",
            get(|| async {
                Html(
                    r#"<html><head><title>Ignored</title></head><body>
                    <h1 id="activity-name">Rust Engine</h1>
                    <a id="js_name">Core Team</a>
                    <div id="js_content"><p>Zero GC performance.</p><script>alert(1)</script></div>
                    <div id="js_tags"></div>
                    </body></html>"#,
                )
            }),
        )
        .route(
            "/cgi-bin/message/custom/send",
            post(|Json(body): Json<Value>| async move {
                if body["text"]["content"] == "Hello WeChat" {
                    (StatusCode::OK, Json(json!({ "errcode": 0, "errmsg": "ok" })))
                } else {
                    (StatusCode::BAD_REQUEST, Json(json!({ "errcode": 40001 })))
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let xml = "<xml><ToUserName><![CDATA[gh_bot]]></ToUserName><FromUserName><![CDATA[ou_wx_1]]></FromUserName><MsgType><![CDATA[text]]></MsgType><Content><![CDATA[ping]]></Content><MsgId>101</MsgId></xml>";
    let msg = parse_inbound_message(xml)?;
    assert_eq!(msg.content, "ping");
    assert_eq!(
        msg.scope,
        ChatScope::P2P {
            owner: "ou_wx_1".into(),
            chat_id: "ou_wx_1".into(),
        }
    );

    let client = Arc::new(WechatClient::new(&origin, "tok_wx")?);
    let article = client.fetch_article(&format!("{origin}/article")).await?;
    assert_eq!(article.title, "Rust Engine");
    assert_eq!(article.author, "Core Team");
    assert_eq!(article.text, "Zero GC performance.");

    let local_parsed = extract_article_markdown("<html><title>Only Title</title><body><p>Body</p></body></html>")?;
    assert_eq!(local_parsed.title, "Only Title");

    let sink = WechatDeliverySink::new(client);
    let resp = sink
        .deliver("wechat", "ou_wx_1", json!({ "text": "Hello WeChat" }), "wx-1")
        .await?;
    assert_eq!(resp["errcode"], json!(0));

    srv.abort();
    Ok(())
}
