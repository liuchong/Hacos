use wire_protocol::types::TunnelFrame;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc, oneshot};

#[derive(Clone, Debug, Serialize)]
pub struct OnlineRouteInfo {
    pub route_id: String,
    pub team_id: String,
    pub user_id: String,
    pub node_name: String,
    pub device_id: Option<String>,
    pub capabilities: Vec<String>,
}

pub type ResponseHead = (u16, Vec<(String, String)>);

pub struct HttpStreamSink {
    pub head_tx: Option<oneshot::Sender<ResponseHead>>,
    pub chunk_tx: mpsc::Sender<Result<bytes::Bytes, std::io::Error>>,
}

pub struct TunnelHandle {
    pub info: OnlineRouteInfo,
    pub outbound_tx: mpsc::Sender<TunnelFrame>,
    pub shutdown_tx: oneshot::Sender<()>,
    pub http_streams: Arc<RwLock<HashMap<String, HttpStreamSink>>>,
    pub ws_streams: Arc<RwLock<HashMap<String, mpsc::Sender<TunnelFrame>>>>,
    pub im_waiters: Arc<RwLock<HashMap<String, oneshot::Sender<TunnelFrame>>>>,
}

#[derive(Clone, Default)]
pub struct TunnelRegistry {
    inner: Arc<RwLock<HashMap<String, Arc<RegisteredNode>>>>,
}

pub struct RegisteredNode {
    pub info: OnlineRouteInfo,
    pub outbound_tx: mpsc::Sender<TunnelFrame>,
    pub http_streams: Arc<RwLock<HashMap<String, HttpStreamSink>>>,
    pub ws_streams: Arc<RwLock<HashMap<String, mpsc::Sender<TunnelFrame>>>>,
    pub im_waiters: Arc<RwLock<HashMap<String, oneshot::Sender<TunnelFrame>>>>,
    shutdown_tx: RwLock<Option<oneshot::Sender<()>>>,
}

impl RegisteredNode {
    pub async fn send_frame(&self, frame: TunnelFrame) -> Result<(), String> {
        self.outbound_tx
            .send(frame)
            .await
            .map_err(|_| "tunnel outbound channel closed".to_owned())
    }

    pub async fn shutdown(&self) {
        if let Some(tx) = self.shutdown_tx.write().await.take() {
            let _ = tx.send(());
        }
    }
}

impl TunnelRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(
        &self,
        info: OnlineRouteInfo,
        outbound_tx: mpsc::Sender<TunnelFrame>,
        shutdown_tx: oneshot::Sender<()>,
    ) -> Arc<RegisteredNode> {
        let route_id = info.route_id.clone();
        let node = Arc::new(RegisteredNode {
            info,
            outbound_tx,
            http_streams: Arc::new(RwLock::new(HashMap::new())),
            ws_streams: Arc::new(RwLock::new(HashMap::new())),
            im_waiters: Arc::new(RwLock::new(HashMap::new())),
            shutdown_tx: RwLock::new(Some(shutdown_tx)),
        });

        let previous = self.inner.write().await.insert(route_id, node.clone());
        if let Some(prev) = previous {
            prev.shutdown().await;
        }
        node
    }

    pub async fn unregister_if_same(&self, route_id: &str, node: &Arc<RegisteredNode>) -> bool {
        let mut guard = self.inner.write().await;
        if let Some(current) = guard.get(route_id)
            && Arc::ptr_eq(current, node)
        {
            guard.remove(route_id);
            return true;
        }
        false
    }

    pub async fn drop_route(&self, route_id: &str) -> bool {
        let removed = self.inner.write().await.remove(route_id);
        if let Some(node) = removed {
            node.shutdown().await;
            return true;
        }
        false
    }

    pub async fn get_node(&self, route_id: &str) -> Option<Arc<RegisteredNode>> {
        self.inner.read().await.get(route_id).cloned()
    }

    pub async fn list_online_for_team(&self, team_id: &str) -> Vec<OnlineRouteInfo> {
        self.inner
            .read()
            .await
            .values()
            .filter(|n| n.info.team_id == team_id)
            .map(|n| n.info.clone())
            .collect()
    }

    pub async fn is_online(&self, route_id: &str) -> bool {
        self.inner.read().await.contains_key(route_id)
    }
}
