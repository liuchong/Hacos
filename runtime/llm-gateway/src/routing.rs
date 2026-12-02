use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use futures_util::StreamExt;

use crate::{CompletionRequest, CompletionStream, ProviderAdapter, ProviderError, ProviderEvent};

#[derive(Debug)]
pub struct BudgetLimiter {
    remaining: AtomicU64,
    charged: AtomicU64,
}

impl BudgetLimiter {
    pub fn new(tokens: u64) -> Self {
        Self {
            remaining: AtomicU64::new(tokens),
            charged: AtomicU64::new(0),
        }
    }

    pub fn charged(&self) -> u64 {
        self.charged.load(Ordering::Acquire)
    }

    fn reserve(&self, amount: u64) -> Result<Reservation<'_>, ProviderError> {
        self.remaining
            .try_update(Ordering::AcqRel, Ordering::Acquire, |balance| {
                balance.checked_sub(amount)
            })
            .map_err(|_| ProviderError::Budget)?;
        Ok(Reservation {
            budget: self,
            reserved: amount,
            settled: false,
        })
    }
}

struct Reservation<'a> {
    budget: &'a BudgetLimiter,
    reserved: u64,
    settled: bool,
}

impl Reservation<'_> {
    fn settle(&mut self, actual: u64) -> Result<(), ProviderError> {
        self.settled = true;
        self.budget.charged.fetch_add(actual, Ordering::AcqRel);
        if let Some(refund) = self.reserved.checked_sub(actual) {
            self.budget.remaining.fetch_add(refund, Ordering::AcqRel);
            return Ok(());
        }
        let excess = actual - self.reserved;
        self.budget
            .remaining
            .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                Some(remaining.saturating_sub(excess))
            })
            .ok();
        Err(ProviderError::Budget)
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.budget
                .charged
                .fetch_add(self.reserved, Ordering::AcqRel);
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct StreamGuard {
    pub idle_timeout: Duration,
    pub total_timeout: Duration,
    pub event_limit: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct AuthCooldown {
    pub duration: Duration,
}

#[derive(Debug, Clone, Copy)]
pub struct CircuitBreaker {
    pub threshold: u32,
    pub cooldown: Duration,
}

#[derive(Default)]
struct NodeState {
    failures: u32,
    blocked_until: Option<Instant>,
}

struct Node {
    provider: Arc<dyn ProviderAdapter>,
    state: Mutex<NodeState>,
}

pub struct ModelGateway {
    nodes: Vec<Node>,
    stream: StreamGuard,
    auth: AuthCooldown,
    circuit: CircuitBreaker,
    budget: Arc<BudgetLimiter>,
}

impl ModelGateway {
    pub fn new(
        providers: Vec<Arc<dyn ProviderAdapter>>,
        stream: StreamGuard,
        auth: AuthCooldown,
        circuit: CircuitBreaker,
        budget: Arc<BudgetLimiter>,
    ) -> Result<Self, ProviderError> {
        if providers.is_empty()
            || stream.idle_timeout.is_zero()
            || stream.total_timeout.is_zero()
            || stream.event_limit == 0
            || circuit.threshold == 0
        {
            return Err(ProviderError::Configuration);
        }
        Ok(Self {
            nodes: providers
                .into_iter()
                .map(|provider| Node {
                    provider,
                    state: Mutex::default(),
                })
                .collect(),
            stream,
            auth,
            circuit,
            budget,
        })
    }

    fn failure(&self, node: &Node, error: &ProviderError) {
        let mut state = node
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.failures = state.failures.saturating_add(1);
        let cooldown = match error {
            ProviderError::Http {
                status: 401 | 403, ..
            } => self.auth.duration,
            ProviderError::Http {
                status: 429,
                retry_after,
            } => retry_after.unwrap_or(self.circuit.cooldown),
            _ if state.failures >= self.circuit.threshold => self.circuit.cooldown,
            _ => Duration::ZERO,
        };
        if !cooldown.is_zero() {
            state.blocked_until =
                Instant::now().checked_add(cooldown.min(Duration::from_secs(3600)));
        }
    }

    pub fn stream_completion(self: &Arc<Self>, request: CompletionRequest) -> CompletionStream {
        let gateway = Arc::clone(self);
        Box::pin(async_stream::try_stream! {
            let expires = tokio::time::Instant::now() + gateway.stream.total_timeout;
            let mut last_error = ProviderError::Unavailable;
            'nodes: for node in &gateway.nodes {
                {
                    let state = node.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    if state.blocked_until.is_some_and(|until| until > Instant::now()) {
                        continue;
                    }
                }
                let estimate = node.provider.count_tokens(&request);
                let mut reservation = gateway.budget.reserve(estimate.saturating_add(u64::from(request.max_output_tokens)))?;
                let idle_deadline = || expires.min(tokio::time::Instant::now() + gateway.stream.idle_timeout);
                let started = tokio::time::timeout_at(idle_deadline(), node.provider.stream_completion(&request))
                    .await.unwrap_or(Err(ProviderError::Deadline));
                let mut stream = match started {
                    Ok(stream) => stream,
                    Err(error) if error.can_failover() => {
                        gateway.failure(node, &error);
                        reservation.settle(0)?;
                        last_error = error;
                        continue;
                    }
                    Err(error) => {
                        reservation.settle(0)?;
                        Err(error)?
                    }
                };
                let mut visible = false;
                let mut usage: Option<agent_protocol::TokenUsage> = None;
                let mut events = 0;
                let mut output_bytes = 0u64;
                loop {
                    let result = tokio::time::timeout_at(idle_deadline(), stream.next()).await
                        .map_err(|_| ProviderError::Deadline)
                        .and_then(|event| event.unwrap_or(Err(ProviderError::Protocol)));
                    events += 1;
                    if events > gateway.stream.event_limit {
                        Err(ProviderError::Limit)?;
                    }
                    match result {
                        Err(error) if !visible && error.can_failover() => {
                            gateway.failure(node, &error);
                            reservation.settle(usage.map_or(0, |usage| usage.input.saturating_add(usage.output)))?;
                            last_error = error;
                            continue 'nodes;
                        }
                        Err(error) => {
                            gateway.failure(node, &error);
                            Err(error)?;
                        }
                        Ok(ProviderEvent::End) => {
                            let actual = usage.as_ref().map_or_else(
                                || estimate.saturating_add(output_bytes.div_ceil(4)),
                                |usage| usage.input.saturating_add(usage.output),
                            );
                            reservation.settle(actual)?;
                            *node.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = NodeState::default();
                            if let Some(usage) = usage {
                                yield ProviderEvent::Usage(usage);
                            }
                            yield ProviderEvent::End;
                            return;
                        }
                        Ok(ProviderEvent::Usage(current)) => {
                            let prior = usage.get_or_insert_with(Default::default);
                            prior.input = prior.input.max(current.input);
                            prior.cached_input = prior.cached_input.max(current.cached_input);
                            prior.output = prior.output.max(current.output);
                        }
                        Ok(event) => {
                            let bytes = match &event {
                                ProviderEvent::Text(text) => text.len(),
                                ProviderEvent::Tool(call) => call.arguments.to_string().len(),
                                _ => 0,
                            };
                            output_bytes = output_bytes.saturating_add(bytes as u64);
                            visible = true;
                            yield event;
                        }
                    }
                }
            }
            Err(last_error)?;
        })
    }
}
