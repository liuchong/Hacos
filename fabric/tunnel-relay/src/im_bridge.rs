use crate::registry::TunnelRegistry;
use wire_protocol::types::TunnelFrame;
use state_store::{AuthContext, CollabStore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::oneshot;
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize)]
pub struct ImDispatchRequest {
    pub channel: String,
    pub conversation_id: String,
    pub sender_id: String,
    pub text: String,
    #[serde(default)]
    pub route_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ImActionRequest {
    pub channel: String,
    pub conversation_id: String,
    pub sender_id: String,
    pub action: String,
    pub target_id: Option<String>,
    #[serde(default)]
    pub route_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Clone, Debug, Serialize)]
pub struct ImDispatchResponse {
    pub dispatch_id: String,
    pub route_id: String,
    pub ok: bool,
    pub summary: String,
    pub detail: Option<String>,
}

pub async fn dispatch_im_command(
    auth: &AuthContext,
    req: ImDispatchRequest,
    registry: &TunnelRegistry,
    store: &CollabStore,
) -> Result<ImDispatchResponse, String> {
    let route_id = resolve_route(
        auth,
        &req.channel,
        &req.conversation_id,
        req.route_id,
        store,
    )?;
    forward_to_node(
        route_id,
        req.channel,
        req.conversation_id,
        req.sender_id,
        req.text,
        req.session_id,
        None,
        req.metadata,
        registry,
    )
    .await
}

pub async fn dispatch_im_action(
    auth: &AuthContext,
    req: ImActionRequest,
    registry: &TunnelRegistry,
    store: &CollabStore,
) -> Result<ImDispatchResponse, String> {
    let route_id = resolve_route(
        auth,
        &req.channel,
        &req.conversation_id,
        req.route_id,
        store,
    )?;
    let text = match &req.target_id {
        Some(tid) => format!("/im-action {} {}", req.action, tid),
        None => format!("/im-action {}", req.action),
    };
    forward_to_node(
        route_id,
        req.channel,
        req.conversation_id,
        req.sender_id,
        text,
        req.session_id,
        Some(req.action),
        req.metadata,
        registry,
    )
    .await
}

fn resolve_route(
    auth: &AuthContext,
    channel: &str,
    conversation_id: &str,
    explicit_route_id: Option<String>,
    store: &CollabStore,
) -> Result<String, String> {
    if let Some(rid) = explicit_route_id.filter(|s| !s.trim().is_empty()) {
        return Ok(rid);
    }
    let binding = store
        .resolve_im_bridge_binding(&auth.team_id, channel, conversation_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("no enabled IM bridge binding for {channel}:{conversation_id}"))?;
    Ok(binding.route_id)
}

#[allow(clippy::too_many_arguments)]
async fn forward_to_node(
    route_id: String,
    channel: String,
    conversation_id: String,
    sender_id: String,
    text: String,
    session_id: Option<String>,
    action_kind: Option<String>,
    metadata: Value,
    registry: &TunnelRegistry,
) -> Result<ImDispatchResponse, String> {
    let dispatch_id = format!("imd_{}", Uuid::new_v4().simple());
    let Some(node) = registry.get_node(&route_id).await else {
        return Ok(ImDispatchResponse {
            dispatch_id,
            route_id,
            ok: false,
            summary: "目标桌面节点当前离线，指令未送达。".to_owned(),
            detail: Some("offline".to_owned()),
        });
    };

    let (tx, rx) = oneshot::channel();
    node.im_waiters
        .write()
        .await
        .insert(dispatch_id.clone(), tx);

    let frame = TunnelFrame::ImDispatch {
        dispatch_id: dispatch_id.clone(),
        channel,
        conversation_id,
        sender_id,
        text,
        session_id,
        action_kind,
        metadata,
    };

    if let Err(err) = node.send_frame(frame).await {
        node.im_waiters.write().await.remove(&dispatch_id);
        return Err(err);
    }

    match tokio::time::timeout(Duration::from_secs(15), rx).await {
        Ok(Ok(TunnelFrame::ImResult {
            dispatch_id,
            ok,
            summary,
            detail,
        })) => Ok(ImDispatchResponse {
            dispatch_id,
            route_id,
            ok,
            summary,
            detail,
        }),
        Ok(Ok(_)) => Err("unexpected frame received for IM dispatch".to_owned()),
        Ok(Err(_)) | Err(_) => {
            node.im_waiters.write().await.remove(&dispatch_id);
            Err("IM dispatch timed out waiting for desktop node".to_owned())
        }
    }
}
