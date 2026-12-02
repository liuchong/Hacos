use wire_protocol::gepo_def::ApiPair;

pub fn service_title() -> String {
    format!("{} Collaboration Hub", domain_proto::BRAND.app_name)
}

pub fn catalog_operations() -> Vec<ApiPair> {
    vec![
        ApiPair::new("/health/ping", "Health Check")
            .summary("Check service health and GEPO version.")
            .request("Empty body or `{}`.")
            .success("`200 application/json` `{ \"ok\": true, \"service\": ..., \"gepo\": \"0.2\" }`.")
            .effect("Read-only.")
            .retry("Safe to retry freely."),
        ApiPair::new("/auth/whoami", "Who Am I")
            .summary("Inspect authenticated token identity and team.")
            .request("Bearer token in `Authorization` header. Empty body or `{}`.")
            .success("`200 application/json` `{ \"token_id\", \"user_id\", \"team_id\", \"is_admin\" }`.")
            .failure("`401` when bearer token is missing or invalid.")
            .effect("Read-only.")
            .retry("Safe to retry freely."),
        ApiPair::new("/auth/issue-token", "Issue Personal Access Token")
            .summary("Mint a scoped bearer token for a user or agent team member.")
            .request("JSON `{ \"user_id\": \"...\", \"team_id\": \"optional\", \"label\": \"...\", \"is_admin\": false }`.")
            .success("`200 application/json` `{ \"token\": \"iap_...\", \"metadata\": { ... } }`.")
            .failure("`401`/`403` unless caller holds an admin token.")
            .effect("Creates a new active credential row.")
            .retry("Do not retry without tracking the returned token."),
        ApiPair::new("/teams/create", "Create Team")
            .summary("Create a collaboration team workspace.")
            .request("JSON `{ \"name\": \"...\", \"slug\": \"...\" }`.")
            .effect("Creates a team and adds caller as team admin."),
        ApiPair::new("/teams/list", "List Teams")
            .summary("List teams accessible to the authenticated caller.")
            .request("Empty body or `{}`.")
            .effect("Read-only."),
        ApiPair::new("/actors/register", "Register Collaboration Actor")
            .summary("Register or update a human, bot, AI agent, session, or task actor.")
            .request("JSON `{ \"actor_id\"?, \"kind\": \"human|bot|agent|session|task\", \"display_name\", \"provider\"?, \"capabilities\": [...], \"current_task\"?, \"heartbeat_ttl_sec\"?, \"state\"? }`.")
            .effect("Upserts actor record and emits `actor.registered` over `/ws`."),
        ApiPair::new("/actors/heartbeat", "Update Actor Presence")
            .summary("Refresh lease and update state or current task.")
            .request("JSON `{ \"actor_id\", \"state\"?, \"current_task\"?, \"heartbeat_ttl_sec\"? }`.")
            .effect("Refreshes TTL and emits `actor.presence` over `/ws`."),
        ApiPair::new("/actors/discover", "Discover Collaboration Actors")
            .summary("Find online/waiting humans, bots, agents, or sessions in your team.")
            .request("JSON `{ \"team_id\"?, \"kind\"?, \"state\"?, \"capability\"?, \"query\"?, \"include_offline\"? }`.")
            .effect("Read-only."),
        ApiPair::new("/broadcasts/create", "Create Task Broadcast")
            .summary("Publish an open work request or task broadcast to the team.")
            .request("JSON `{ \"from_actor\", \"title\", \"summary\", \"required_capabilities\"?, \"lease_ttl_sec\"?, \"im_chat_id\"?, \"im_message_id\"? }`.")
            .effect("Creates open broadcast and emits `broadcast.created`."),
        ApiPair::new("/broadcasts/list", "List Task Broadcasts")
            .summary("List broadcasts in the caller's team.")
            .request("JSON `{ \"state\"?: \"open|claimed|done|cancelled|expired\" }`.")
            .effect("Read-only."),
        ApiPair::new("/broadcasts/claim", "Claim Open Task Broadcast")
            .summary("Atomically claim an open task broadcast with a lease.")
            .request("JSON `{ \"broadcast_id\", \"actor_id\", \"lease_ttl_sec\"? }`.")
            .failure("`409` if another actor claimed it first.")
            .effect("Atomically transitions `open` -> `claimed`."),
        ApiPair::new("/broadcasts/ack", "Acknowledge Request, Broadcast, or Handoff")
            .summary("Record an explicit acceptance, rejection, note, or completion acknowledgement.")
            .request("JSON `{ \"target_kind\": \"request|broadcast|handoff\", \"target_id\", \"actor_id\", \"decision\": \"accepted|rejected|done|noted\", \"note\"? }`.")
            .effect("Stores ack and optionally marks broadcast done."),
        ApiPair::new("/processes/share", "Create or Update Shared Process")
            .summary("Publish or update a live development/investigation process timeline with ACL.")
            .request("JSON `{ \"process_id\"?, \"owner_actor\", \"title\", \"summary\", \"visibility\": \"private|participants|team|public\", \"state\", \"participant_actors\"?, \"step_title\"?, \"step_detail\"?, \"step_status\"? }`.")
            .effect("Upserts process and optionally appends a timeline step."),
        ApiPair::new("/processes/append-step", "Append Process Timeline Step")
            .summary("Append an incremental step to an existing shared process.")
            .request("JSON `{ \"process_id\", \"actor_id\", \"title\", \"detail\"?, \"status\": \"pending|in_progress|done|blocked\", \"state\"? }`.")
            .effect("Appends step and broadcasts `process.step`."),
        ApiPair::new("/processes/get", "Get Shared Process")
            .summary("Read a shared process timeline if allowed by visibility ACL.")
            .request("JSON `{ \"process_id\", \"viewer_actor_id\"? }`.")
            .failure("`403` when blocked by private/participants ACL."),
        ApiPair::new("/processes/list", "List Shared Processes")
            .summary("List team processes visible to the caller.")
            .request("JSON `{ \"viewer_actor_id\"? }`.")
            .effect("Read-only."),
        ApiPair::new("/handoffs/create", "Create Task Handoff")
            .summary("Hand off a task with context, process link, and optional redacted patch artifact.")
            .request("JSON `{ \"from_actor\", \"to_actor\"?, \"title\", \"summary\", \"visibility\": \"private|participants|team|public\", \"participant_actors\"?, \"repo_hint\"?, \"branch_hint\"?, \"patch_artifact_id\"?, \"process_id\"? }`.")
            .effect("Creates handoff record and broadcasts `handoff.created`."),
        ApiPair::new("/handoffs/get", "Get Task Handoff")
            .summary("Read a task handoff record subject to ACL.")
            .request("JSON `{ \"handoff_id\", \"viewer_actor_id\"? }`.")
            .effect("Read-only."),
        ApiPair::new("/handoffs/list", "List Task Handoffs")
            .summary("List visible handoffs in the team.")
            .request("JSON `{ \"viewer_actor_id\"? }`.")
            .effect("Read-only."),
        ApiPair::new("/handoffs/accept", "Accept Task Handoff")
            .summary("Atomically accept an open task handoff.")
            .request("JSON `{ \"handoff_id\", \"actor_id\", \"note\"? }`.")
            .failure("`409` if already accepted or cancelled; `403` if addressed to another actor.")
            .effect("Marks handoff accepted and records ack."),
        ApiPair::new("/artifacts/upload", "Upload Redacted Collaboration Artifact")
            .summary("Upload a redacted git patch, diff, log, or context bundle.")
            .request("JSON `{ \"owner_actor\", \"kind\", \"title\", \"content_type\"?, \"visibility\", \"participant_actors\"?, \"body\" }`.")
            .failure("`400` if high-risk secret credentials are detected.")
            .effect("Scrubs home paths & bearer tokens and stores artifact."),
        ApiPair::new("/artifacts/get", "Get Collaboration Artifact")
            .summary("Retrieve an artifact subject to ACL.")
            .request("JSON `{ \"artifact_id\", \"viewer_actor_id\"? }`.")
            .effect("Read-only."),
        ApiPair::new("/mdp/schemas", "List MDS/0.1 Collaboration Schemas")
            .summary("Retrieve registered MDS/0.1 collaboration schema sources.")
            .request("JSON `{ \"name\"? }`.")
            .effect("Read-only."),
        ApiPair::new("/mdp/validate", "Validate MDP/1.1 Document")
            .summary("Validate an MDP/1.1 payload against one of the registered MDS/0.1 schemas.")
            .request("JSON `{ \"schema_name\", \"mdp_text\" }`.")
            .effect("Read-only."),
        ApiPair::new("/mdp/encode-envelope", "Encode Thin Collab IM Message")
            .summary("Render human-first prose with a validated thin `# Collab` MDP/1.1 pointer.")
            .request("JSON `{ \"headline\", \"summary\"?, \"envelope\": { \"mdp\": \"1.1\", \"kind\", \"ref\", \"actor\", \"state\", \"url\"?, \"title\"? } }`.")
            .effect("Read-only."),
        ApiPair::new("/mdp/parse-envelope", "Parse Thin Collab IM Message")
            .summary("Extract prose and validated `# Collab` metadata from an IM message.")
            .request("JSON `{ \"message\" }`.")
            .effect("Read-only."),
        ApiPair::new("/tunnel/routes/list", "List Tunnel Routes")
            .summary("List remote tunnel nodes registered to the caller's user/team with live online state.")
            .request("JSON `{ \"same_user_only\"?: true }`.")
            .effect("Read-only."),
        ApiPair::new("/tunnel/routes/revoke", "Revoke Tunnel Route")
            .summary("Permanently revoke a tunnel route and disconnect any active node session.")
            .request("JSON `{ \"route_id\" }`.")
            .effect("Marks route revoked and closes live WebSocket."),
        ApiPair::new("/tunnel/pair/create", "Create One-Time Tunnel Pairing Code")
            .summary("Issue a single-use short-lived pairing code bound to a tunnel route.")
            .request("JSON `{ \"route_id\", \"ttl_sec\"? }`.")
            .effect("Stores hashed pairing code with expiration."),
        ApiPair::new("/tunnel/pair/redeem", "Redeem One-Time Tunnel Pairing Code")
            .summary("Atomically redeem a single-use pairing code; replays are rejected with 409.")
            .request("JSON `{ \"code\", \"redeemed_by\"? }`.")
            .effect("Marks pairing code consumed atomically."),
        ApiPair::new("/tunnel/im/bind", "Bind IM Conversation to Tunnel Route")
            .summary("Bind a Lark IM conversation to a desktop node tunnel route.")
            .request("JSON `{ \"channel\", \"conversation_id\", \"route_id\", \"enabled\"? }`.")
            .effect("Upserts IM bridge routing rule."),
        ApiPair::new("/push/register", "Register Push Subscription")
            .summary("Register an APNs, FCM, WebPush, or Lark IM push subscription endpoint.")
            .request("JSON `{ \"route_id\"?, \"channel\", \"endpoint\", \"token_or_keys_json\", \"device_label\"? }`.")
            .effect("Stores push subscription."),
        ApiPair::new("/push/send", "Send Encrypted Blind Push Envelope")
            .summary("Deliver an opaque client-encrypted push payload across subscribed channels with dedup.")
            .request("JSON `{ \"route_id\"?, \"envelope\": { \"ciphertext_b64\", \"iv_b64\", \"event_type\", \"dedup_key\", ... } }`.")
            .effect("Relays ciphertext without decryption."),
        ApiPair::new("/push/clear", "Clear Push Deduplication Entry")
            .summary("Clear an outstanding notification dedup key after approval or resolution.")
            .request("JSON `{ \"dedup_key\" }`.")
            .effect("Clears server dedup cache."),
    ]
}
