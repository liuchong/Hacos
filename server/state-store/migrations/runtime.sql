CREATE TABLE IF NOT EXISTS runtime_session (
    id TEXT PRIMARY KEY,
    scope_key TEXT NOT NULL,
    profile TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    last_seq BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS runtime_session_by_scope
    ON runtime_session(scope_key, updated_at);

CREATE TABLE IF NOT EXISTS runtime_event (
    session_id TEXT NOT NULL REFERENCES runtime_session(id) ON DELETE CASCADE,
    sequence BIGINT NOT NULL,
    turn_id TEXT NOT NULL,
    body TEXT NOT NULL,
    recorded_at BIGINT NOT NULL,
    PRIMARY KEY (session_id, sequence)
);

CREATE TABLE IF NOT EXISTS task (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('scheduled', 'running', 'succeeded', 'failed')),
    max_attempts BIGINT NOT NULL CHECK (max_attempts > 0),
    attempt BIGINT NOT NULL DEFAULT 0,
    available_at BIGINT NOT NULL,
    lease_until BIGINT,
    lease_id TEXT,
    outcome TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS task_ready
    ON task(state, available_at, created_at);

CREATE TABLE IF NOT EXISTS schedule (
    id TEXT PRIMARY KEY,
    scope_key TEXT NOT NULL,
    name TEXT NOT NULL,
    expression TEXT NOT NULL,
    timezone TEXT NOT NULL,
    payload TEXT NOT NULL,
    next_at BIGINT NOT NULL,
    enabled BIGINT NOT NULL DEFAULT 1,
    updated_at BIGINT NOT NULL,
    UNIQUE (scope_key, name)
);

CREATE INDEX IF NOT EXISTS schedule_due ON schedule(enabled, next_at);

CREATE TABLE IF NOT EXISTS triage_incident (
    fingerprint TEXT PRIMARY KEY,
    component TEXT NOT NULL,
    event TEXT NOT NULL,
    error_class TEXT NOT NULL,
    location TEXT NOT NULL,
    event_count BIGINT NOT NULL CHECK (event_count > 0),
    first_at BIGINT NOT NULL,
    last_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS review_run (
    id TEXT PRIMARY KEY,
    repository TEXT NOT NULL,
    change_id TEXT NOT NULL,
    revision TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    UNIQUE (repository, change_id, revision)
);

CREATE TABLE IF NOT EXISTS review_finding (
    id TEXT PRIMARY KEY,
    repository TEXT NOT NULL,
    change_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    detail TEXT NOT NULL,
    status TEXT NOT NULL,
    first_run TEXT NOT NULL REFERENCES review_run(id),
    last_run TEXT NOT NULL REFERENCES review_run(id),
    UNIQUE (repository, change_id, fingerprint)
);

CREATE TABLE IF NOT EXISTS room_projection (
    id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    title TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    last_seq BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS room_member (
    room_id TEXT NOT NULL REFERENCES room_projection(id) ON DELETE CASCADE,
    principal TEXT NOT NULL,
    role TEXT NOT NULL,
    joined_at BIGINT NOT NULL,
    PRIMARY KEY (room_id, principal)
);

CREATE TABLE IF NOT EXISTS room_event (
    room_id TEXT NOT NULL REFERENCES room_projection(id) ON DELETE CASCADE,
    sequence BIGINT NOT NULL,
    principal TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (room_id, sequence)
);

CREATE TABLE IF NOT EXISTS channel_account (
    channel TEXT NOT NULL,
    account TEXT NOT NULL,
    configuration TEXT NOT NULL,
    state TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (channel, account)
);

CREATE TABLE IF NOT EXISTS channel_event (
    channel TEXT NOT NULL,
    event_id TEXT NOT NULL,
    account TEXT NOT NULL,
    received_at BIGINT NOT NULL,
    PRIMARY KEY (channel, event_id)
);

CREATE TABLE IF NOT EXISTS federation_peer (
    id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    endpoint TEXT,
    policy TEXT NOT NULL,
    updated_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS federation_key (
    peer_id TEXT NOT NULL REFERENCES federation_peer(id) ON DELETE CASCADE,
    key_id TEXT NOT NULL,
    public_key TEXT NOT NULL UNIQUE,
    enabled BIGINT NOT NULL DEFAULT 1,
    PRIMARY KEY (peer_id, key_id)
);

CREATE TABLE IF NOT EXISTS personal_secret (
    owner TEXT NOT NULL,
    kind TEXT NOT NULL,
    row_id TEXT NOT NULL,
    key_id TEXT NOT NULL,
    nonce TEXT NOT NULL,
    ciphertext TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (owner, kind, row_id)
);

CREATE TABLE IF NOT EXISTS knowledge_grant (
    principal TEXT NOT NULL,
    provider TEXT NOT NULL,
    secret_row_id TEXT NOT NULL,
    approved_at BIGINT NOT NULL,
    PRIMARY KEY (principal, provider)
);
