use rusqlite::Connection;

pub fn apply_migrations(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(
        r#"
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA foreign_keys = ON;
        PRAGMA busy_timeout = 5000;

        CREATE TABLE IF NOT EXISTS teams (
            team_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            slug TEXT NOT NULL UNIQUE,
            created_by TEXT NOT NULL,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS team_members (
            team_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            role TEXT NOT NULL,
            joined_at TEXT NOT NULL,
            PRIMARY KEY (team_id, user_id),
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS tokens (
            token_hash TEXT PRIMARY KEY,
            token_id TEXT NOT NULL UNIQUE,
            user_id TEXT NOT NULL,
            team_id TEXT NOT NULL,
            label TEXT NOT NULL,
            is_admin INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            revoked_at TEXT,
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS actors (
            actor_id TEXT PRIMARY KEY,
            team_id TEXT NOT NULL,
            owner_user_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            display_name TEXT NOT NULL,
            provider TEXT,
            state TEXT NOT NULL,
            capabilities_json TEXT NOT NULL,
            current_task TEXT,
            heartbeat_ttl_sec INTEGER NOT NULL,
            lease_expires_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_actors_team_state ON actors(team_id, state);

        CREATE TABLE IF NOT EXISTS broadcasts (
            broadcast_id TEXT PRIMARY KEY,
            team_id TEXT NOT NULL,
            from_actor TEXT NOT NULL,
            title TEXT NOT NULL,
            summary TEXT NOT NULL,
            required_capabilities_json TEXT NOT NULL,
            state TEXT NOT NULL,
            claimed_by TEXT,
            lease_expires_at TEXT,
            im_chat_id TEXT,
            im_message_id TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_broadcasts_team_state ON broadcasts(team_id, state);

        CREATE TABLE IF NOT EXISTS processes (
            process_id TEXT PRIMARY KEY,
            team_id TEXT NOT NULL,
            owner_actor TEXT NOT NULL,
            title TEXT NOT NULL,
            summary TEXT NOT NULL,
            visibility TEXT NOT NULL,
            state TEXT NOT NULL,
            participant_actors_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_processes_team ON processes(team_id, updated_at);

        CREATE TABLE IF NOT EXISTS process_steps (
            step_id TEXT PRIMARY KEY,
            process_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            title TEXT NOT NULL,
            detail TEXT,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY (process_id) REFERENCES processes(process_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_process_steps_proc ON process_steps(process_id, seq);

        CREATE TABLE IF NOT EXISTS handoffs (
            handoff_id TEXT PRIMARY KEY,
            team_id TEXT NOT NULL,
            from_actor TEXT NOT NULL,
            to_actor TEXT,
            accepted_by TEXT,
            title TEXT NOT NULL,
            summary TEXT NOT NULL,
            visibility TEXT NOT NULL,
            state TEXT NOT NULL,
            participant_actors_json TEXT NOT NULL,
            repo_hint TEXT,
            branch_hint TEXT,
            patch_artifact_id TEXT,
            process_id TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_handoffs_team_state ON handoffs(team_id, state);

        CREATE TABLE IF NOT EXISTS artifacts (
            artifact_id TEXT PRIMARY KEY,
            team_id TEXT NOT NULL,
            owner_actor TEXT NOT NULL,
            kind TEXT NOT NULL,
            title TEXT NOT NULL,
            content_type TEXT NOT NULL,
            visibility TEXT NOT NULL,
            participant_actors_json TEXT NOT NULL,
            body TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS acks (
            ack_id TEXT PRIMARY KEY,
            team_id TEXT NOT NULL,
            target_kind TEXT NOT NULL,
            target_id TEXT NOT NULL,
            actor_id TEXT NOT NULL,
            decision TEXT NOT NULL,
            note TEXT,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS events (
            event_id TEXT PRIMARY KEY,
            event_type TEXT NOT NULL,
            team_id TEXT NOT NULL,
            actor_id TEXT,
            target_id TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_events_created ON events(created_at);

        CREATE TABLE IF NOT EXISTS tunnel_routes (
            route_id TEXT PRIMARY KEY,
            team_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            node_name TEXT NOT NULL,
            device_id TEXT,
            status TEXT NOT NULL,
            capabilities_json TEXT NOT NULL,
            last_seen_at TEXT NOT NULL,
            created_at TEXT NOT NULL,
            revoked_at TEXT,
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_tunnel_routes_team_user ON tunnel_routes(team_id, user_id, status);

        CREATE TABLE IF NOT EXISTS tunnel_pairings (
            code_hash TEXT PRIMARY KEY,
            route_id TEXT NOT NULL,
            team_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            redeemed_at TEXT,
            redeemed_by TEXT,
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_tunnel_pairings_route ON tunnel_pairings(route_id, expires_at);

        CREATE TABLE IF NOT EXISTS push_subscriptions (
            id TEXT PRIMARY KEY,
            team_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            route_id TEXT,
            channel TEXT NOT NULL,
            endpoint TEXT NOT NULL,
            token_or_keys_json TEXT NOT NULL,
            device_label TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_push_subs_team_user ON push_subscriptions(team_id, user_id, channel);

        CREATE TABLE IF NOT EXISTS im_bridge_bindings (
            binding_id TEXT PRIMARY KEY,
            team_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            conversation_id TEXT NOT NULL,
            route_id TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(team_id, channel, conversation_id),
            FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_im_bridge_route ON im_bridge_bindings(team_id, route_id);
        "#,
    )?;
    Ok(())
}
