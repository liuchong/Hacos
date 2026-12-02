pub const MESH_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS im_connections (
    connection_id TEXT PRIMARY KEY,
    channel TEXT NOT NULL,
    identity_kind TEXT NOT NULL,
    display_name TEXT NOT NULL,
    account_ref TEXT NOT NULL,
    app_id TEXT NOT NULL,
    open_id TEXT NOT NULL,
    status TEXT NOT NULL,
    config_json TEXT NOT NULL,
    secret_ref TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS mesh_agents (
    agent_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    provider TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    instance_epoch INTEGER NOT NULL,
    native_session_id TEXT NOT NULL,
    node_route_id TEXT,
    directory TEXT,
    title TEXT NOT NULL,
    capabilities_json TEXT NOT NULL,
    state TEXT NOT NULL,
    last_seen_at INTEGER NOT NULL,
    metadata_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS subscription_groups (
    group_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    strategy TEXT NOT NULL,
    member_agent_ids_json TEXT NOT NULL,
    cursor_index INTEGER NOT NULL DEFAULT 0,
    enabled INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS subscriptions (
    target_key TEXT PRIMARY KEY,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    state TEXT NOT NULL,
    revision INTEGER NOT NULL,
    delivery_mode TEXT NOT NULL,
    busy_policy TEXT NOT NULL,
    rules_json TEXT NOT NULL,
    default_instruction TEXT NOT NULL,
    default_context_policy_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS session_rules (
    target_key TEXT PRIMARY KEY,
    revision INTEGER NOT NULL,
    markdown_text TEXT NOT NULL,
    reply_routes_json TEXT NOT NULL,
    opening_template_id TEXT,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS opening_templates (
    template_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    category TEXT NOT NULL,
    description TEXT NOT NULL,
    instruction_markdown TEXT NOT NULL,
    default_rules_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS reply_contexts (
    reply_context_id TEXT PRIMARY KEY,
    channel TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    thread_id TEXT,
    root_message_id TEXT,
    fixed_identity_kind TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dispatch_contexts (
    context_id TEXT PRIMARY KEY,
    from_agent_id TEXT NOT NULL,
    to_agent_id TEXT NOT NULL,
    root_delivery_id TEXT NOT NULL,
    reply_context_id TEXT,
    summary TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS deliveries (
    delivery_id TEXT PRIMARY KEY,
    origin TEXT NOT NULL,
    target_key TEXT NOT NULL,
    target_agent_id TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    delivery_seq INTEGER NOT NULL,
    state TEXT NOT NULL,
    reply_context_id TEXT NOT NULL,
    dispatch_context_id TEXT,
    payload_json TEXT NOT NULL,
    error_code TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS work_marks (
    mark_id TEXT PRIMARY KEY,
    channel TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    emoji_type TEXT NOT NULL,
    reaction_id TEXT NOT NULL,
    ref_delivery_ids_json TEXT NOT NULL,
    state TEXT NOT NULL,
    lease_expires_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(channel, connection_id, conversation_id, message_id, emoji_type)
);

CREATE TABLE IF NOT EXISTS trigger_filters (
    filter_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    sender_pattern TEXT,
    keyword_pattern TEXT,
    channel_filter TEXT,
    enabled INTEGER NOT NULL DEFAULT 1,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS recipient_policies (
    policy_id TEXT PRIMARY KEY,
    target_type TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    allowed INTEGER NOT NULL DEFAULT 1,
    reason TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE(target_type, principal_id, channel)
);

CREATE TABLE IF NOT EXISTS recipient_optouts (
    target_type TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY(target_type, principal_id, channel)
);

CREATE TABLE IF NOT EXISTS echo_index (
    echo_key TEXT PRIMARY KEY,
    channel TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS session_supervisions (
    target_key TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    idle_threshold_sec INTEGER NOT NULL,
    resume_prompt TEXT NOT NULL,
    max_retries INTEGER NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_check_at INTEGER NOT NULL,
    last_resumed_at INTEGER,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS mesh_edges (
    edge_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    source_node_id TEXT NOT NULL,
    target_node_id TEXT NOT NULL,
    ref_id TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    metadata_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS im_events (
    event_id TEXT PRIMARY KEY,
    channel TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_im_events_lookup
    ON im_events (channel, connection_id, conversation_id, created_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_deliveries_target_seq
    ON deliveries (target_key, delivery_seq DESC);
CREATE INDEX IF NOT EXISTS idx_work_marks_lease
    ON work_marks (state, lease_expires_at);
"#;
