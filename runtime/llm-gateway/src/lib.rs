//! Normalizes completion streams and enforces gateway budgets and failover.

mod decode;
mod http;
mod routing;

use std::{pin::Pin, time::Duration};

use agent_protocol::{ItemKind, TokenUsage, ToolCall};
use async_trait::async_trait;
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub use http::{Endpoint, HttpProvider, WireFormat};
pub use routing::{AuthCooldown, BudgetLimiter, CircuitBreaker, ModelGateway, StreamGuard};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

#[derive(Debug, Clone)]
pub struct CompletionRequest {
    pub system: String,
    pub context: String,
    pub history: Vec<ItemKind>,
    pub tools: Vec<ToolDefinition>,
    pub max_output_tokens: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ProviderEvent {
    Text(String),
    Tool(ToolCall),
    Usage(TokenUsage),
    End,
}

#[derive(Debug, Error)]
pub enum ProviderError {
    #[error("provider returned HTTP {status}")]
    Http {
        status: u16,
        retry_after: Option<Duration>,
    },
    #[error("completion stream did not make progress before its deadline")]
    Deadline,
    #[error("provider response exceeds the configured limit")]
    Limit,
    #[error("provider protocol error")]
    Protocol,
    #[error("provider transport failed")]
    Transport,
    #[error("gateway budget exhausted")]
    Budget,
    #[error("no provider is currently available")]
    Unavailable,
    #[error("provider configuration is invalid")]
    Configuration,
}

impl ProviderError {
    fn can_failover(&self) -> bool {
        matches!(
            self,
            Self::Http {
                status: 401 | 403 | 408 | 429 | 500..=599,
                ..
            } | Self::Deadline
                | Self::Transport
                | Self::Protocol
        )
    }
}

pub type CompletionStream =
    Pin<Box<dyn Stream<Item = Result<ProviderEvent, ProviderError>> + Send>>;

#[async_trait]
pub trait ProviderAdapter: Send + Sync {
    async fn stream_completion(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionStream, ProviderError>;

    fn count_tokens(&self, request: &CompletionRequest) -> u64 {
        let bytes = request
            .history
            .iter()
            .filter_map(|item| serde_json::to_vec(item).ok())
            .map(|item| item.len() as u64)
            .chain([request.system.len() as u64, request.context.len() as u64])
            .chain(
                request
                    .tools
                    .iter()
                    .filter_map(|tool| serde_json::to_vec(tool).ok())
                    .map(|tool| tool.len() as u64),
            )
            .fold(0u64, u64::saturating_add);
        bytes.div_ceil(4)
    }

    async fn models_catalog(&self) -> Result<Vec<String>, ProviderError>;
}

#[async_trait]
pub trait EmbeddingProvider: Send + Sync {
    async fn embed(&self, input: &[String]) -> Result<Vec<Vec<f32>>, ProviderError>;
}

/// Adapts a configured embedding model without exposing its transport or credentials.
pub struct ModelEmbedding<M>(pub M);

#[async_trait]
impl<M> EmbeddingProvider for ModelEmbedding<M>
where
    M: embedding_model::embeddings::EmbeddingModel + Send + Sync,
{
    async fn embed(&self, input: &[String]) -> Result<Vec<Vec<f32>>, ProviderError> {
        if M::MAX_DOCUMENTS == 0 {
            return Err(ProviderError::Configuration);
        }
        let mut vectors = Vec::with_capacity(input.len());
        for batch in input.chunks(M::MAX_DOCUMENTS) {
            let values =
                tokio::time::timeout(Duration::from_secs(30), self.0.embed_texts(batch.to_vec()))
                    .await
                    .map_err(|_| ProviderError::Deadline)?
                    .map_err(|_| ProviderError::Transport)?;
            if values.len() != batch.len() {
                return Err(ProviderError::Protocol);
            }
            for (input, embedding) in batch.iter().zip(values) {
                let vector: Vec<_> = embedding
                    .vec
                    .into_iter()
                    .map(|value| value as f32)
                    .collect();
                if embedding.document != *input
                    || vector.is_empty()
                    || vector.iter().any(|value| !value.is_finite())
                {
                    return Err(ProviderError::Protocol);
                }
                vectors.push(vector);
            }
        }
        Ok(vectors)
    }
}
