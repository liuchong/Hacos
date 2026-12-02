use std::{sync::Arc, time::Duration};

use axum::{Router, http::StatusCode, response::IntoResponse, routing::post};
use futures_util::TryStreamExt;
use llm_gateway::{
    AuthCooldown, BudgetLimiter, CircuitBreaker, CompletionRequest, Endpoint, HttpProvider,
    ModelGateway, ProviderAdapter, ProviderEvent, StreamGuard, WireFormat,
};
use tokio::net::TcpListener;

#[tokio::test]
async fn switches_from_rate_limit_and_unavailable_nodes_for_each_wire_format()
-> Result<(), Box<dyn std::error::Error>> {
    let responses = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"result\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}}\n\n";
    let blocks = "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":3}}}\n\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"result\"}}\n\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":2}}\n\ndata: {\"type\":\"message_stop\"}\n\n";
    let content = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"result\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":2}}\n\n";
    let router = Router::new()
        .route(
            "/limited",
            post(|| async { (StatusCode::TOO_MANY_REQUESTS, [("Retry-After", "1")]) }),
        )
        .route(
            "/unavailable",
            post(|| async { StatusCode::SERVICE_UNAVAILABLE }),
        )
        .route(
            "/responses",
            post(move || async move {
                ([("Content-Type", "text/event-stream")], responses).into_response()
            }),
        )
        .route(
            "/blocks",
            post(move || async move {
                ([("Content-Type", "text/event-stream")], blocks).into_response()
            }),
        )
        .route(
            "/content",
            post(move || async move {
                ([("Content-Type", "text/event-stream")], content).into_response()
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    for (style, route) in [
        (WireFormat::Responses, "responses"),
        (WireFormat::MessageBlocks, "blocks"),
        (WireFormat::GenerateContent, "content"),
    ] {
        let mut nodes: Vec<Arc<dyn ProviderAdapter>> = Vec::new();
        for path in ["limited", "unavailable", route] {
            nodes.push(Arc::new(HttpProvider::new(
                Endpoint {
                    completion_url: format!("http://{address}/{path}").parse()?,
                    format: style,
                    model: "fixture".into(),
                    catalog_url: None,
                    embedding_url: None,
                },
                None,
            )?));
        }
        let budget = Arc::new(BudgetLimiter::new(100));
        let gateway = Arc::new(ModelGateway::new(
            nodes,
            StreamGuard {
                idle_timeout: Duration::from_secs(2),
                total_timeout: Duration::from_secs(10),
                event_limit: 32,
            },
            AuthCooldown {
                duration: Duration::from_secs(2),
            },
            CircuitBreaker {
                threshold: 1,
                cooldown: Duration::from_secs(2),
            },
            Arc::clone(&budget),
        )?);
        let events: Vec<_> = gateway
            .stream_completion(CompletionRequest {
                system: "test".into(),
                context: "test".into(),
                history: Vec::new(),
                tools: Vec::new(),
                max_output_tokens: 10,
            })
            .try_collect()
            .await?;
        assert_eq!(events.first(), Some(&ProviderEvent::Text("result".into())));
        assert_eq!(events.last(), Some(&ProviderEvent::End));
        assert_eq!(budget.charged(), 5);
    }
    server.abort();
    let _ = server.await;
    Ok(())
}
