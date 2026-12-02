use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use agent_engine::{
    AgentEngine, CheckpointStore, ExecutionProfile, ExecutionProfileRegistry, L1SafetyInvariants,
    MutationPolicy, RolloutStore,
};
use agent_protocol::{ChatScope, SandboxMode, WorkspacePolicy};
use anyhow::{Context, anyhow, bail};
use api_gateway::{AccessRegistry, ApiGateway, GatewayPrincipal, GatewayServices, WebhookVerifier};
use async_trait::async_trait;
use axum::Router;
use base64::{Engine, engine::general_purpose::STANDARD};
use domain_proto::BRAND;
use federation_hub::{DecisionAggregator, PeerIdentity, PeerKeyring, PeerRouter};
use hacos_server::delivery::ChannelDeliveryRouter;
use job_queue::{
    ApalisTransport, DeliveryHandler, DynamicScheduleRegistry, HeartbeatTriggerEngine, Job,
    JobHandler, JobQueue,
};
use kb_gateway::{KnowledgeGateway, OAuthProvider};
use llm_gateway::{
    AuthCooldown, BudgetLimiter, CircuitBreaker, Endpoint, HttpProvider, ModelGateway,
    ProviderAdapter, StreamGuard, WireFormat,
};
use mcp_host::{McpLimits, McpServerRouter};
use memory_store::{ChatScope as MemoryScope, DreamCurator, SemanticConsolidator};
use personal_vault::{
    PersonalAuthorization, PersonalTransport, ScopedExecutionBroker, VaultError, VersionedAeadVault,
};
use serde::Deserialize;
use serde_json::{Value, json};
use shared_rooms::cloud::CloudRooms;
use skill_engine::SkillEngine;
use state_store::StateDatabase;
use tokio::{sync::watch, task::JoinHandle};
use tool_runtime::{
    ApplyPatchTool, GixGitTool, HookDispatcher, ToolContext, ToolExecutor, ToolRegistry,
};
use url::{Host, Url};
use zeroize::Zeroizing;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeSettings {
    data_dir: PathBuf,
    database: DatabaseSettings,
    providers: Vec<ProviderSettings>,
    profiles: Vec<ProfileSettings>,
    access: Vec<AccessSettings>,
    budget: u64,
    #[serde(default)]
    webhook_keys: BTreeMap<String, String>,
    federation: Option<FederationSettings>,
    vault: Option<VaultSettings>,
    #[serde(default)]
    knowledge: BTreeMap<String, KnowledgeSettings>,
    #[serde(default)]
    personal_operations: BTreeMap<String, String>,
    mcp_principal: Option<String>,
    worker_concurrency: Option<usize>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum DatabaseSettings {
    Sqlite {
        path: PathBuf,
        vector_extension: Option<PathBuf>,
    },
    Postgres {
        endpoint_env: String,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderSettings {
    model: String,
    endpoint: String,
    format: WireFormat,
    credential_env: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileSettings {
    name: String,
    instructions: String,
    tools: BTreeSet<String>,
    workspace_write: bool,
    #[serde(default)]
    curated_mutations: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AccessSettings {
    id: String,
    chat: ChatScope,
    workspace: PathBuf,
    profiles: BTreeSet<String>,
    token_env: String,
}

#[derive(Deserialize)]
struct FederationSettings {
    quorum: usize,
    peers: Vec<PeerSettings>,
}

#[derive(Deserialize)]
struct PeerSettings {
    id: String,
    chats: BTreeSet<String>,
    voting: bool,
    keys: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct VaultSettings {
    active: String,
    keys: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct KnowledgeSettings {
    authorization: String,
    token_url: String,
    documents: String,
    callback: String,
    client_id: String,
    secret_env: String,
    scope: String,
    #[serde(default)]
    allow_writes: bool,
}

pub struct StartedRuntime {
    pub router: Router,
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl StartedRuntime {
    pub async fn shutdown(self) {
        let _ = self.stop.send(true);
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

pub async fn start(path: &Path) -> anyhow::Result<StartedRuntime> {
    let config = tokio::fs::read(path)
        .await
        .context("cannot read runtime settings")?;
    if config.len() > 256 * 1024 {
        bail!("runtime settings exceed size limit");
    }
    let settings: RuntimeSettings =
        serde_json::from_slice(&config).context("invalid runtime settings")?;
    let database = match &settings.database {
        DatabaseSettings::Sqlite {
            path,
            vector_extension,
        } => StateDatabase::sqlite(path, vector_extension.as_deref()).await?,
        DatabaseSettings::Postgres { endpoint_env } => {
            StateDatabase::postgres(&secret(endpoint_env)?).await?
        }
    };
    let runtime_dir = settings.data_dir;
    let skills_root = runtime_dir.join("skills");
    tokio::fs::create_dir_all(&skills_root).await?;
    let skills = Arc::new(SkillEngine::new(database.pool().clone(), &skills_root).await?);
    let mut tools = ToolRegistry::default();
    tools.register(Arc::new(ApplyPatchTool))?;
    tools.register(Arc::new(GixGitTool))?;
    skills.register_tools(&mut tools)?;
    let executor = Arc::new(ToolExecutor::new(
        tools,
        HookDispatcher::default(),
        None,
        16 * 1024,
    ));
    let permission_map: BTreeMap<_, _> = settings
        .profiles
        .iter()
        .map(|profile| (profile.name.clone(), Arc::new(profile.tools.clone())))
        .collect();
    let profiles = ExecutionProfileRegistry::new(
        settings
            .profiles
            .into_iter()
            .map(|profile| {
                let mode = if profile.workspace_write {
                    SandboxMode::WorkspaceWrite
                } else {
                    SandboxMode::ReadOnly
                };
                let mutations = if !profile.workspace_write {
                    MutationPolicy::Deny
                } else if profile.curated_mutations {
                    MutationPolicy::AllowCurated
                } else {
                    MutationPolicy::RequireApproval
                };
                ExecutionProfile {
                    name: profile.name,
                    instructions: profile.instructions,
                    allowed_tools: Arc::new(profile.tools),
                    sandbox: mode,
                    mutations,
                    max_model_rounds: 12,
                    max_tool_calls: 24,
                    max_output_tokens: 4096,
                    context_bytes: 256 * 1024,
                    safety: L1SafetyInvariants {
                        max_changed_files: 12,
                        max_removed_files: 2,
                        max_removed_share_percent: 25,
                    },
                }
            })
            .collect(),
    )?;
    let mut providers: Vec<Arc<dyn ProviderAdapter>> = Vec::new();
    for provider in settings.providers {
        let credential = provider
            .credential_env
            .as_deref()
            .map(|name| {
                let value = secret(name)?;
                reqwest::header::HeaderValue::from_str(value.as_str())
                    .map_err(|_| anyhow!("invalid model credential"))
            })
            .transpose()?;
        providers.push(Arc::new(HttpProvider::new(
            Endpoint {
                model: provider.model,
                completion_url: provider.endpoint.parse()?,
                catalog_url: None,
                embedding_url: None,
                format: provider.format,
            },
            credential,
        )?));
    }
    let models = Arc::new(ModelGateway::new(
        providers,
        StreamGuard {
            idle_timeout: Duration::from_secs(30),
            total_timeout: Duration::from_secs(180),
            event_limit: 8192,
        },
        AuthCooldown {
            duration: Duration::from_secs(60),
        },
        CircuitBreaker {
            threshold: 2,
            cooldown: Duration::from_secs(30),
        },
        Arc::new(BudgetLimiter::new(settings.budget)),
    )?);
    let engine = Arc::new(
        AgentEngine::new(
            profiles,
            models,
            Arc::clone(&executor),
            RolloutStore::new(runtime_dir.join("rollouts")),
            CheckpointStore::new(runtime_dir.join("checkpoints")),
            Duration::from_secs(120),
        )
        .with_skills(skills),
    );
    let mut entries = Vec::new();
    for entry in settings.access {
        if entry
            .profiles
            .iter()
            .any(|name| !permission_map.contains_key(name))
        {
            bail!("access entry refers to an unknown profile");
        }
        if !matches!(&entry.chat, ChatScope::P2P { owner, .. } if owner == &entry.id)
            && matches!(&entry.chat, ChatScope::P2P { .. })
        {
            bail!("direct-chat owner must match the authenticated principal");
        }
        entries.push((
            secret(&entry.token_env)?,
            GatewayPrincipal {
                id: entry.id,
                chat: entry.chat,
                workspace: WorkspacePolicy {
                    root: tokio::fs::canonicalize(entry.workspace).await?,
                    sandbox: SandboxMode::ReadOnly,
                    network_hosts: BTreeSet::new(),
                },
                profiles: entry.profiles,
            },
        ));
    }
    let mcp = if let Some(id) = settings.mcp_principal {
        let mut matches = entries.iter().filter(|(_, entry)| entry.id == id);
        let principal = matches
            .next()
            .map(|(_, principal)| principal)
            .ok_or_else(|| anyhow!("unknown MCP principal"))?;
        if matches.next().is_some() {
            bail!("MCP principal must resolve to one chat scope");
        }
        let allowed = principal
            .profiles
            .iter()
            .filter_map(|profile| permission_map.get(profile))
            .flat_map(|list| list.iter().cloned())
            .collect();
        let router = McpServerRouter::new(
            Arc::clone(&executor),
            ToolContext {
                session: agent_protocol::SessionId(format!("tools:{}", principal.id)),
                chat: principal.chat.clone(),
                workspace: principal.workspace.clone(),
                allowed_tools: Arc::new(allowed),
            },
            McpLimits {
                timeout: Duration::from_secs(15),
                result_bytes: 64 * 1024,
                wire_bytes: 256 * 1024,
            },
        );
        Some((
            id,
            principal.chat.clone(),
            router.http_router(Default::default()),
        ))
    } else {
        None
    };
    let access = AccessRegistry::new(entries)?;
    let mut webhook_keys = BTreeMap::new();
    for (channel, env) in settings.webhook_keys {
        webhook_keys.insert(channel, Zeroizing::new(secret(&env)?.as_bytes().to_vec()));
    }
    let webhooks = WebhookVerifier::new(webhook_keys)?;
    let rooms = CloudRooms::new(database.pool().clone());
    let federation = if let Some(config) = settings.federation {
        let mut ring = PeerKeyring::default();
        for peer in config.peers {
            let identity = PeerIdentity {
                id: peer.id,
                public_chats: peer.chats,
                can_vote: peer.voting,
            };
            for (id, pem) in peer.keys {
                ring.insert_pem(identity.clone(), id, &pem)?;
            }
        }
        let ring = Arc::new(ring);
        let decisions = Arc::new(
            DecisionAggregator::new(database.pool().clone(), Arc::clone(&ring), config.quorum)
                .await?,
        );
        Some(PeerRouter::new(ring, decisions))
    } else {
        None
    };
    let (knowledge, execution) = configure_credentials(
        &database,
        settings.vault,
        settings.knowledge,
        settings.personal_operations,
    )?;
    let (stop, receiver) = watch::channel(false);
    let mut tasks = Vec::new();
    let schedules = if let Some(concurrency) = settings.worker_concurrency {
        let transport = match &settings.database {
            DatabaseSettings::Sqlite { path, .. } => ApalisTransport::sqlite(path).await?,
            DatabaseSettings::Postgres { endpoint_env } => {
                ApalisTransport::postgres(&secret(endpoint_env)?).await?
            }
        };
        let queue = JobQueue::new(database.pool().clone(), Duration::from_secs(90))?
            .with_transport(transport.clone());
        let schedules = DynamicScheduleRegistry::new(queue.clone());
        let heartbeat = HeartbeatTriggerEngine::new(schedules.clone(), Duration::from_secs(3))?;
        let delivery = DeliveryHandler(Arc::new(ChannelDeliveryRouter::new()));
        let handler = Arc::new(RuntimeJobs {
            memory: database.memory().clone(),
            delivery,
        });
        let worker_stop = receiver.clone();
        tasks.push(tokio::spawn(async move {
            if transport
                .serve(queue, handler, concurrency, worker_stop)
                .await
                .is_err()
            {
                tracing::error!("persistent job worker stopped with an error");
            }
        }));
        tasks.push(tokio::spawn(async move { heartbeat.run(receiver).await }));
        Some(schedules)
    } else {
        None
    };
    let gateway = ApiGateway::new(GatewayServices {
        brand: BRAND,
        database,
        engine,
        access,
        webhooks,
        rooms,
        federation,
        mcp,
        knowledge,
        execution,
        schedules,
    });
    Ok(StartedRuntime {
        router: gateway.router(),
        stop,
        tasks,
    })
}

type CredentialServices = (
    Option<Arc<KnowledgeGateway>>,
    Option<Arc<ScopedExecutionBroker>>,
);

fn configure_credentials(
    database: &StateDatabase,
    settings: Option<VaultSettings>,
    knowledge: BTreeMap<String, KnowledgeSettings>,
    operations: BTreeMap<String, String>,
) -> anyhow::Result<CredentialServices> {
    let Some(settings) = settings else {
        if !knowledge.is_empty() || !operations.is_empty() {
            bail!("credential storage is required");
        }
        return Ok((None, None));
    };
    let mut keys = BTreeMap::new();
    for (id, env) in settings.keys {
        let bytes = Zeroizing::new(
            STANDARD
                .decode(secret(&env)?.as_bytes())
                .map_err(|_| anyhow!("invalid vault key encoding"))?,
        );
        let key: [u8; 32] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| anyhow!("invalid vault key length"))?;
        keys.insert(id, Zeroizing::new(key));
    }
    let vault = Arc::new(VersionedAeadVault::new(keys, settings.active)?);
    let mut providers = BTreeMap::new();
    for (name, config) in knowledge {
        providers.insert(
            name,
            OAuthProvider {
                authorization: config.authorization.parse()?,
                token: config.token_url.parse()?,
                documents: config.documents.parse()?,
                callback: config.callback.parse()?,
                client_id: config.client_id,
                client_secret: secret(&config.secret_env)?,
                scope: config.scope,
                allow_writes: config.allow_writes,
            },
        );
    }
    let knowledge = if providers.is_empty() {
        None
    } else {
        Some(Arc::new(KnowledgeGateway::new(
            database.pool().clone(),
            Arc::clone(&vault),
            providers,
        )?))
    };
    let mut allowed = BTreeMap::new();
    for (operation, endpoint) in operations {
        let url: Url = endpoint.parse()?;
        let local = match url.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if !(url.scheme() == "https" || (local && url.scheme() == "http"))
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            bail!("invalid personal operation endpoint");
        }
        allowed.insert(operation, url);
    }
    let execution = if allowed.is_empty() {
        None
    } else {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(20))
            .build()?;
        Some(Arc::new(ScopedExecutionBroker::new(
            database.pool().clone(),
            vault,
            Arc::new(HttpPersonalTransport { client, allowed }),
        )))
    };
    Ok((knowledge, execution))
}

fn secret(env: &str) -> anyhow::Result<Zeroizing<String>> {
    let value =
        std::env::var(env).map_err(|_| anyhow!("required runtime credential is missing"))?;
    if value.is_empty() {
        bail!("required runtime credential is empty");
    }
    Ok(Zeroizing::new(value))
}

struct HttpPersonalTransport {
    client: reqwest::Client,
    allowed: BTreeMap<String, Url>,
}

#[async_trait]
impl PersonalTransport for HttpPersonalTransport {
    async fn execute(
        &self,
        _: &PersonalAuthorization<'_>,
        operation: &str,
        credential: &[u8],
        input: Value,
    ) -> Result<Value, VaultError> {
        let target = self.allowed.get(operation).ok_or(VaultError::Denied)?;
        let credential = std::str::from_utf8(credential).map_err(|_| VaultError::Invalid)?;
        let mut response = self
            .client
            .post(target.clone())
            .bearer_auth(credential)
            .json(&input)
            .send()
            .await
            .map_err(|_| VaultError::Execution)?;
        if !response.status().is_success() {
            return Err(VaultError::Execution);
        }
        let mut buffer = Zeroizing::new(Vec::new());
        while let Some(chunk) = response.chunk().await.map_err(|_| VaultError::Execution)? {
            if buffer.len().saturating_add(chunk.len()) > 256 * 1024 {
                return Err(VaultError::Execution);
            }
            buffer.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&buffer).map_err(|_| VaultError::Execution)
    }
}

struct RuntimeJobs {
    memory: memory_store::MemoryStore,
    delivery: DeliveryHandler,
}

#[async_trait]
impl JobHandler for RuntimeJobs {
    async fn run(&self, job: &Job) -> Result<Value, String> {
        match job.kind.as_str() {
            "curate_memory" => {
                let scope: MemoryScope = serde_json::from_value(job.payload.clone())
                    .map_err(|_| "invalid memory scope")?;
                let consolidated = SemanticConsolidator(&self.memory)
                    .consolidate(&scope)
                    .await
                    .map_err(|_| "memory consolidation failed")?;
                let insights = DreamCurator(&self.memory)
                    .curate(&scope, job_queue::epoch_now())
                    .await
                    .map_err(|_| "memory curation failed")?;
                Ok(json!({"consolidated":consolidated,"insights":insights.len()}))
            }
            "deliver" | "proactive.deliver" => self.delivery.run(job).await,
            _ => Err("unknown task kind".into()),
        }
    }
}
