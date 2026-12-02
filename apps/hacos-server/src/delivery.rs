//! Proactive multi-channel delivery router bridging `job-queue` schedules to registered channel sinks.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use job_queue::ProactiveDeliverySink;
use serde_json::Value;

#[derive(Default)]
pub struct ChannelDeliveryRouter {
    sinks: BTreeMap<String, Arc<dyn ProactiveDeliverySink>>,
}

impl ChannelDeliveryRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_sink(
        mut self,
        channel: impl Into<String>,
        sink: Arc<dyn ProactiveDeliverySink>,
    ) -> Self {
        self.sinks
            .insert(channel.into().to_ascii_lowercase(), sink);
        self
    }

    pub fn register(
        &mut self,
        channel: impl Into<String>,
        sink: Arc<dyn ProactiveDeliverySink>,
    ) {
        self.sinks
            .insert(channel.into().to_ascii_lowercase(), sink);
    }
}

#[async_trait]
impl ProactiveDeliverySink for ChannelDeliveryRouter {
    async fn deliver(
        &self,
        channel: &str,
        recipient: &str,
        body: Value,
        idempotency_key: &str,
    ) -> Result<Value, String> {
        let key = channel.trim().to_ascii_lowercase();
        let Some(sink) = self.sinks.get(&key) else {
            return Err(format!("unregistered delivery channel: {channel}"));
        };
        sink.deliver(channel, recipient, body, idempotency_key).await
    }
}
