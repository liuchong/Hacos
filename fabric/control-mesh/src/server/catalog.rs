use serde::Serialize;
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OperationSpec {
    pub name: &'static str,
    pub mcp_tool_name: &'static str,
    pub description: &'static str,
    pub read_only: bool,
}

impl OperationSpec {
    pub fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "additionalProperties": true
        })
    }
}

pub const OPERATION_CATALOG: &[OperationSpec] = &[
    OperationSpec {
        name: "status",
        mcp_tool_name: "mesh_status",
        description: "Inspect mesh daemon status, connections, and node counts.",
        read_only: true,
    },
    OperationSpec {
        name: "discover",
        mcp_tool_name: "mesh_discover",
        description: "Discover local external AI instances, internal sessions, and IM sources.",
        read_only: true,
    },
    OperationSpec {
        name: "send",
        mcp_tool_name: "mesh_send",
        description: "Send a message to an internal session or external AI agent.",
        read_only: false,
    },
    OperationSpec {
        name: "read",
        mcp_tool_name: "mesh_read",
        description: "Read recent messages from an external AI agent or IM event history.",
        read_only: true,
    },
    OperationSpec {
        name: "create",
        mcp_tool_name: "mesh_create",
        description: "Create a new session or subscription group.",
        read_only: false,
    },
    OperationSpec {
        name: "sub.list",
        mcp_tool_name: "mesh_sub_list",
        description: "List configured message routing subscriptions.",
        read_only: true,
    },
    OperationSpec {
        name: "sub.upsert",
        mcp_tool_name: "mesh_sub_upsert",
        description: "Create or update a subscription with expectedRevision concurrency.",
        read_only: false,
    },
    OperationSpec {
        name: "sub.preview",
        mcp_tool_name: "mesh_sub_preview",
        description: "Dry-run subscription rule evaluation against recent history with zero side effects.",
        read_only: true,
    },
    OperationSpec {
        name: "rules.get",
        mcp_tool_name: "mesh_rules_get",
        description: "Get persistent Markdown rules for a target session or subscription.",
        read_only: true,
    },
    OperationSpec {
        name: "rules.upsert",
        mcp_tool_name: "mesh_rules_upsert",
        description: "Update persistent Markdown rules with expectedRevision optimistic lock.",
        read_only: false,
    },
    OperationSpec {
        name: "reply",
        mcp_tool_name: "mesh_reply",
        description: "Reply to an IM conversation using a fixed replyContextId.",
        read_only: false,
    },
    OperationSpec {
        name: "acknowledge",
        mcp_tool_name: "mesh_acknowledge",
        description: "Acknowledge delivery, remove service Working reaction, and optionally add Get.",
        read_only: false,
    },
    OperationSpec {
        name: "complete",
        mcp_tool_name: "mesh_complete",
        description: "Complete delivery and decrement shared Working reaction reference count.",
        read_only: false,
    },
    OperationSpec {
        name: "replay",
        mcp_tool_name: "mesh_replay",
        description: "Controlled replay of up to 16 recent events to a target subscription.",
        read_only: false,
    },
    OperationSpec {
        name: "supervise.start",
        mcp_tool_name: "mesh_supervise_start",
        description: "Start idle resume supervision on a long-running task.",
        read_only: false,
    },
    OperationSpec {
        name: "supervise.cancel",
        mcp_tool_name: "mesh_supervise_cancel",
        description: "Cancel active idle supervision.",
        read_only: false,
    },
    OperationSpec {
        name: "topology.snapshot",
        mcp_tool_name: "mesh_topology_snapshot",
        description: "Fetch the global mesh topology graph snapshot.",
        read_only: true,
    },
    OperationSpec {
        name: "topology.connect",
        mcp_tool_name: "mesh_topology_connect",
        description: "Create a directed topology edge between two nodes.",
        read_only: false,
    },
    OperationSpec {
        name: "topology.toggle",
        mcp_tool_name: "mesh_topology_toggle",
        description: "Enable or pause a topology edge and linked subscription.",
        read_only: false,
    },
    OperationSpec {
        name: "topology.rewire",
        mcp_tool_name: "mesh_topology_rewire",
        description: "Atomically rewire a topology edge endpoint with optional context migration.",
        read_only: false,
    },
    OperationSpec {
        name: "im.accounts",
        mcp_tool_name: "mesh_im_accounts",
        description: "List configured IM connections and statuses.",
        read_only: true,
    },
    OperationSpec {
        name: "im_tasks.request",
        mcp_tool_name: "mesh_im_tasks_request",
        description: "Execute local IM inline task overlay and conversation mute/pin preference SQLite operations.",
        read_only: false,
    },
    OperationSpec {
        name: "lark.request",
        mcp_tool_name: "mesh_lark_request",
        description: "Execute Lark PBBP2 WebSocket runtime control, frame codec, and Feishu doc meta/read operations.",
        read_only: false,
    },
    OperationSpec {
        name: "im_bridge.request",
        mcp_tool_name: "mesh_im_bridge_request",
        description: "Execute IM bridge stickers, media staging, context envelope, collab encoding, filtering, and validation operations.",
        read_only: false,
    },
    OperationSpec {
        name: "collab.request",
        mcp_tool_name: "mesh_collab_request",
        description: "Invoke any GEPO collaboration or git patch request against the configured Hub.",
        read_only: false,
    },
    OperationSpec {
        name: "collab.status",
        mcp_tool_name: "mesh_collab_status",
        description: "Fetch the current collaboration connection and actor status snapshot.",
        read_only: true,
    },
    OperationSpec {
        name: "rooms.request",
        mcp_tool_name: "mesh_rooms_request",
        description: "Invoke Shared Multi-AI Rooms operations managed by the headless daemon.",
        read_only: false,
    },
    OperationSpec {
        name: "rooms.status",
        mcp_tool_name: "mesh_rooms_status",
        description: "Fetch the Shared Multi-AI Rooms connection, node, and harness capabilities status.",
        read_only: true,
    },
    OperationSpec {
        name: "tunnel.ensure",
        mcp_tool_name: "mesh_tunnel_ensure",
        description: "Validate remote tunnel hub reachability and return configured hostname.",
        read_only: true,
    },
    OperationSpec {
        name: "tunnel.public_url",
        mcp_tool_name: "mesh_tunnel_public_url",
        description: "Compute public tunnel URL for a given route identifier.",
        read_only: true,
    },
    OperationSpec {
        name: "browser.request",
        mcp_tool_name: "mesh_browser_request",
        description: "Manage persisted browser workspace tabs, bookmarks, and history.",
        read_only: false,
    },
];

pub fn find_operation(op_or_tool: &str) -> Option<&'static OperationSpec> {
    OPERATION_CATALOG
        .iter()
        .find(|spec| spec.name == op_or_tool || spec.mcp_tool_name == op_or_tool)
}
