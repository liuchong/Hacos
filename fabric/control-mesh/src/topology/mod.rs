use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::broadcast;
use crate::store::{MeshEdgeRecord, MeshStore, StoreError};
use domain_proto::mesh::{DispatchContext, EdgeKind};

#[derive(Debug, Error)]
pub enum TopologyError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopologyNodeKind {
    ImSource,
    InternalSession,
    ChildSession,
    ExternalAgent,
    SubscriptionGroup,
    RemoteNode,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopologyNode {
    pub node_id: String,
    pub kind: TopologyNodeKind,
    pub label: String,
    pub state: String,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopologyEdge {
    pub edge_id: String,
    pub kind: String,
    pub source_node_id: String,
    pub target_node_id: String,
    pub ref_id: String,
    pub enabled: bool,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopologyGraph {
    pub nodes: Vec<TopologyNode>,
    pub edges: Vec<TopologyEdge>,
    pub generated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TopologyDeltaEvent {
    EdgeUpserted {
        edge: TopologyEdge,
    },
    EdgeToggled {
        edge_id: String,
        enabled: bool,
    },
    EdgeRewired {
        edge_id: String,
        new_target_node_id: String,
        migrated_context_id: Option<String>,
    },
}

#[derive(Clone)]
pub struct TopologyService {
    store: MeshStore,
    delta_tx: broadcast::Sender<TopologyDeltaEvent>,
}

impl TopologyService {
    pub fn new(store: MeshStore) -> Self {
        let (delta_tx, _) = broadcast::channel(256);
        Self { store, delta_tx }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<TopologyDeltaEvent> {
        self.delta_tx.subscribe()
    }

    pub fn snapshot(&self) -> Result<TopologyGraph, TopologyError> {
        let mut nodes = Vec::new();
        let mut seen = HashSet::new();

        for conn in self.store.list_im_connections()? {
            if seen.insert(conn.connection_id.clone()) {
                nodes.push(TopologyNode {
                    node_id: conn.connection_id.clone(),
                    kind: TopologyNodeKind::ImSource,
                    label: conn.display_name,
                    state: conn.status,
                    metadata: json!({
                        "channel": conn.channel,
                        "identityKind": conn.identity_kind,
                        "openId": conn.open_id,
                    }),
                });
            }
        }

        let mut derived_edges = Vec::new();
        for agent in self.store.list_mesh_agents()? {
            if !seen.insert(agent.agent_id.clone()) {
                continue;
            }
            let parent_id = agent
                .metadata_json
                .get("parentSessionId")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let kind = match agent.scope.as_str() {
                "external" => TopologyNodeKind::ExternalAgent,
                "remote" => TopologyNodeKind::RemoteNode,
                _ => {
                    if parent_id.is_some() {
                        TopologyNodeKind::ChildSession
                    } else {
                        TopologyNodeKind::InternalSession
                    }
                }
            };
            nodes.push(TopologyNode {
                node_id: agent.agent_id.clone(),
                kind,
                label: if agent.title.is_empty() {
                    agent.agent_id.clone()
                } else {
                    agent.title.clone()
                },
                state: agent.state.clone(),
                metadata: json!({
                    "provider": agent.provider,
                    "directory": agent.directory,
                    "instanceEpoch": agent.instance_epoch,
                    "capabilities": agent.capabilities_json,
                }),
            });
            if let Some(pid) = parent_id {
                derived_edges.push(TopologyEdge {
                    edge_id: format!("parent:{}:{}", pid, agent.agent_id),
                    kind: "parent_child".to_string(),
                    source_node_id: pid,
                    target_node_id: agent.agent_id.clone(),
                    ref_id: agent.agent_id,
                    enabled: true,
                    metadata: json!({}),
                });
            }
        }

        for grp in self.store.list_subscription_groups()? {
            if seen.insert(grp.group_id.clone()) {
                nodes.push(TopologyNode {
                    node_id: grp.group_id.clone(),
                    kind: TopologyNodeKind::SubscriptionGroup,
                    label: grp.name,
                    state: if grp.enabled { "active" } else { "paused" }.to_string(),
                    metadata: json!({
                        "strategy": grp.strategy,
                        "memberAgentIds": grp.member_agent_ids,
                    }),
                });
            }
        }

        let mut edges: Vec<TopologyEdge> = self
            .store
            .list_edges()?
            .into_iter()
            .map(record_to_edge)
            .collect();
        edges.extend(derived_edges);

        Ok(TopologyGraph {
            nodes,
            edges,
            generated_at: now_ms(),
        })
    }

    pub fn connect_edge(
        &self,
        edge_id: Option<String>,
        kind: EdgeKind,
        source_node_id: String,
        target_node_id: String,
        ref_id: String,
        metadata: Value,
    ) -> Result<TopologyEdge, TopologyError> {
        let edge_id = edge_id.unwrap_or_else(|| format!("edge_{}", uuid::Uuid::new_v4().simple()));
        let rec = MeshEdgeRecord {
            edge_id,
            kind,
            source_node_id,
            target_node_id,
            ref_id,
            enabled: true,
            metadata_json: metadata,
            updated_at: now_ms(),
        };
        self.store.upsert_edge(&rec)?;
        let edge = record_to_edge(rec);
        let _ = self
            .delta_tx
            .send(TopologyDeltaEvent::EdgeUpserted { edge: edge.clone() });
        Ok(edge)
    }

    pub fn toggle_edge(&self, edge_id: &str, enabled: bool) -> Result<TopologyEdge, TopologyError> {
        let rec = self.store.toggle_edge(edge_id, enabled, now_ms())?;
        let _ = self.delta_tx.send(TopologyDeltaEvent::EdgeToggled {
            edge_id: edge_id.to_string(),
            enabled,
        });
        Ok(record_to_edge(rec))
    }

    pub fn rewire_edge(
        &self,
        edge_id: &str,
        new_target_node_id: &str,
        migrate_context: Option<&DispatchContext>,
    ) -> Result<TopologyEdge, TopologyError> {
        let rec =
            self.store
                .rewire_edge(edge_id, new_target_node_id, migrate_context, now_ms())?;
        let _ = self.delta_tx.send(TopologyDeltaEvent::EdgeRewired {
            edge_id: edge_id.to_string(),
            new_target_node_id: new_target_node_id.to_string(),
            migrated_context_id: migrate_context.map(|c| c.context_id.clone()),
        });
        Ok(record_to_edge(rec))
    }
}

fn record_to_edge(rec: MeshEdgeRecord) -> TopologyEdge {
    TopologyEdge {
        edge_id: rec.edge_id,
        kind: rec.kind.as_str().to_string(),
        source_node_id: rec.source_node_id,
        target_node_id: rec.target_node_id,
        ref_id: rec.ref_id,
        enabled: rec.enabled,
        metadata: rec.metadata_json,
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MeshAgentRecord;

    #[test]
    fn topology_aggregates_nodes_and_broadcasts_connect_toggle_rewire() {
        let store = MeshStore::open_in_memory().expect("store");
        store
            .upsert_mesh_agent(&MeshAgentRecord {
                agent_id: "int:s1".to_string(),
                scope: "internal".to_string(),
                provider: "native".to_string(),
                instance_id: "local".to_string(),
                instance_epoch: 1,
                native_session_id: "s1".to_string(),
                node_route_id: None,
                directory: Some("/repo".to_string()),
                title: "Session 1".to_string(),
                capabilities_json: json!({ "midTurnSteer": true }),
                state: "online".to_string(),
                last_seen_at: 100,
                metadata_json: json!({}),
            })
            .expect("agent");

        let topo = TopologyService::new(store);
        let mut rx = topo.subscribe();

        let edge = topo
            .connect_edge(
                Some("edge_demo".to_string()),
                EdgeKind::AgentLink,
                "im:conn1".to_string(),
                "int:s1".to_string(),
                "sub_demo".to_string(),
                json!({}),
            )
            .expect("connect");
        assert!(edge.enabled);
        assert!(matches!(
            rx.try_recv().expect("ev1"),
            TopologyDeltaEvent::EdgeUpserted { .. }
        ));

        let toggled = topo.toggle_edge("edge_demo", false).expect("toggle");
        assert!(!toggled.enabled);
        assert!(matches!(
            rx.try_recv().expect("ev2"),
            TopologyDeltaEvent::EdgeToggled { enabled: false, .. }
        ));

        let rewired = topo
            .rewire_edge("edge_demo", "int:s2", None)
            .expect("rewire");
        assert_eq!(rewired.target_node_id, "int:s2");
        assert!(matches!(
            rx.try_recv().expect("ev3"),
            TopologyDeltaEvent::EdgeRewired { .. }
        ));

        let graph = topo.snapshot().expect("snapshot");
        assert_eq!(graph.nodes.len(), 1);
        assert_eq!(graph.edges.len(), 1);
    }
}
