use async_trait::async_trait;
use serde_json::json;
use std::sync::{Arc, Mutex};
use control_mesh::delivery::{
    DEFAULT_WORK_MARK_LEASE_MS, DeliveryEngine, DeliveryError, ImActionPort, IngestOutcome,
    TargetDispatchOutcome, TargetDispatchPort, WORKING_EMOJI,
};
use control_mesh::rules::{
    MatchMode, Predicate, PreviewContext, RuleBranch, RuleSpec, TextScope, preview_subscription,
};
use control_mesh::store::{
    MeshStore, OpeningTemplateRecord, RecipientOptoutRecord, SessionRuleRecord, StoreError,
    SubscriptionRecord, TriggerFilterRecord,
};
use domain_proto::im::{ImChannel, ImIdentityKind, ImMentionTarget, NormalizedEvent};
use domain_proto::mesh::{
    BusyPolicy, ContextPolicy, DeliveryMode, SubscriptionState, TargetKind,
};

struct MockImPort {
    added: Mutex<Vec<(String, String, String)>>,     // (msg_id, emoji, returned_reaction_id)
    removed: Mutex<Vec<(String, String)>>,           // (msg_id, reaction_id)
    sent: Mutex<Vec<(String, ImIdentityKind, String)>>, // (conn_id, fixed_kind, text)
}

impl MockImPort {
    fn new() -> Self {
        Self {
            added: Mutex::new(Vec::new()),
            removed: Mutex::new(Vec::new()),
            sent: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl ImActionPort for MockImPort {
    async fn send_message(
        &self,
        _channel: ImChannel,
        connection_id: &str,
        identity_kind: ImIdentityKind,
        _conversation_id: &str,
        _reply_to_message_id: Option<&str>,
        text: &str,
        _mentions: &[ImMentionTarget],
    ) -> Result<String, DeliveryError> {
        let mut g = self.sent.lock().expect("sent");
        let id = format!("om_reply_{}", g.len() + 1);
        g.push((connection_id.to_string(), identity_kind, text.to_string()));
        Ok(id)
    }

    async fn add_reaction(
        &self,
        _channel: ImChannel,
        _connection_id: &str,
        _identity_kind: ImIdentityKind,
        _conversation_id: &str,
        message_id: &str,
        emoji_type: &str,
    ) -> Result<String, DeliveryError> {
        let mut g = self.added.lock().expect("added");
        let rid = format!("svc_react_{}_{}", emoji_type, g.len() + 1);
        g.push((message_id.to_string(), emoji_type.to_string(), rid.clone()));
        Ok(rid)
    }

    async fn remove_reaction(
        &self,
        _channel: ImChannel,
        _connection_id: &str,
        _identity_kind: ImIdentityKind,
        _conversation_id: &str,
        message_id: &str,
        reaction_id: &str,
    ) -> Result<(), DeliveryError> {
        self.removed
            .lock()
            .expect("removed")
            .push((message_id.to_string(), reaction_id.to_string()));
        Ok(())
    }
}

struct MockDispatchPort {
    envelopes: Mutex<Vec<(String, String)>>, // (target_agent_id, rendered_mdp)
}

#[async_trait]
impl TargetDispatchPort for MockDispatchPort {
    async fn dispatch_wakeup(
        &self,
        _sub: &SubscriptionRecord,
        target_agent_id: &str,
        envelope: &control_mesh::rules::WakeupEnvelope,
    ) -> Result<TargetDispatchOutcome, DeliveryError> {
        self.envelopes
            .lock()
            .expect("env")
            .push((target_agent_id.to_string(), envelope.rendered_mdp.clone()));
        Ok(TargetDispatchOutcome::Accepted)
    }
}

fn make_event(id: &str, msg_id: &str, sender: &str, text: &str, ts: i64) -> NormalizedEvent {
    NormalizedEvent {
        event_id: id.to_string(),
        channel: ImChannel::Lark,
        connection_id: "conn_user_1".to_string(),
        principal_id: "ou_me".to_string(),
        conversation_id: "oc_chat_1".to_string(),
        chat_type: "group".to_string(),
        message_id: msg_id.to_string(),
        root_message_id: None,
        parent_message_id: None,
        thread_id: None,
        sender_id: sender.to_string(),
        sender_name: "Tester".to_string(),
        event_kind: "message".to_string(),
        text: text.to_string(),
        mentions: vec![],
        direct_mention_self: true,
        mention_all: false,
        replied_to_self: false,
        thread_root_by_self: false,
        thread_mentioned_self: false,
        thread_participated_by_self: false,
        trigger_kind: "human".to_string(),
        created_at_ms: ts,
        big_emoji: None,
        raw_json: json!({}),
    }
}

fn sample_sub(key: &str, target_id: &str) -> SubscriptionRecord {
    let spec = RuleSpec {
        branches: vec![RuleBranch {
            id: "b1".to_string(),
            name: "Match keyword".to_string(),
            enabled: true,
            predicate: Predicate::Text {
                pattern: "ping".to_string(),
                scope: TextScope::Full,
                mode: MatchMode::Contains,
            },
            instruction_override: None,
            reply_mode: None,
            context_policy: ContextPolicy {
                recent_limit: 5,
                include_thread_context: true,
                max_chars: 4000,
            },
        }],
    };
    SubscriptionRecord {
        target_key: key.to_string(),
        target_kind: TargetKind::InternalSession,
        target_id: target_id.to_string(),
        state: SubscriptionState::Active,
        revision: 1,
        delivery_mode: DeliveryMode::Push,
        busy_policy: BusyPolicy::Steer,
        rules_json: serde_json::to_value(spec).expect("spec json"),
        default_instruction: String::new(),
        default_context_policy: ContextPolicy::default(),
        created_at: 100,
        updated_at: 100,
    }
}

#[tokio::test]
async fn optimistic_revision_lock_and_dry_run_have_zero_side_effects() {
    let store = MeshStore::open_in_memory().expect("store");
    let sub1 = store
        .upsert_subscription(sample_sub("sub_a", "sess_a"), None)
        .expect("insert rev 1");
    assert_eq!(sub1.revision, 1);

    // Simulate two concurrent updates passing expected_revision = 1
    let updated = store
        .upsert_subscription(sample_sub("sub_a", "sess_a"), Some(1))
        .expect("first update succeeds");
    assert_eq!(updated.revision, 2);

    let conflict = store
        .upsert_subscription(sample_sub("sub_a", "sess_a"), Some(1))
        .expect_err("second concurrent update fails");
    assert!(matches!(
        conflict,
        StoreError::RevisionConflict {
            expected: 1,
            actual: 2
        }
    ));

    // Dry-run preview produces zero side effects in DB
    let ev = make_event("ev_dry", "om_dry", "ou_1", "ping dry run", 500);
    let spec: RuleSpec = serde_json::from_value(updated.rules_json).expect("spec");
    let preview = preview_subscription(
        &spec,
        &[ev],
        &PreviewContext {
            target_key: "sub_a".to_string(),
            target_id: "sess_a".to_string(),
            default_channel: ImChannel::Lark,
            default_identity_kind: ImIdentityKind::User,
        },
    );
    assert!(preview[0].matched);
    assert_eq!(store.count_table_rows("deliveries").expect("cnt"), 0);
    assert_eq!(store.count_table_rows("work_marks").expect("cnt"), 0);
}

#[tokio::test]
async fn shared_working_refcount_preserves_human_reactions_and_leases_expire() {
    let store = MeshStore::open_in_memory().expect("store");
    store
        .upsert_opening_template(&OpeningTemplateRecord {
            template_id: "tpl_ops".to_string(),
            name: "Ops".to_string(),
            category: "ops".to_string(),
            description: "desc".to_string(),
            instruction_markdown: "Read persistent rules before acting.".to_string(),
            default_rules_json: json!({}),
            updated_at: 1,
        })
        .expect("tpl");
    store
        .upsert_subscription(sample_sub("sub_1", "agent_1"), None)
        .expect("sub 1");
    store
        .upsert_subscription(sample_sub("sub_2", "agent_2"), None)
        .expect("sub 2");
    store
        .upsert_session_rules(
            SessionRuleRecord {
                target_key: "sub_1".to_string(),
                revision: 1,
                markdown_text: "Rule #1: reply concisely.".to_string(),
                reply_routes_json: json!([]),
                opening_template_id: Some("tpl_ops".to_string()),
                updated_at: 1,
            },
            None,
        )
        .expect("sr");

    // Pre-existing human reaction "human_react_Typing_0" is on the message; MockImPort only tracks service reactions.
    let im_port = Arc::new(MockImPort::new());
    let dispatch_port = Arc::new(MockDispatchPort {
        envelopes: Mutex::new(Vec::new()),
    });
    let engine = DeliveryEngine::new(store.clone(), im_port.clone(), dispatch_port.clone());
    engine.register_connection_identity("conn_user_1", ImIdentityKind::User);

    let outcome = engine
        .ingest_event(make_event("ev_hit", "om_hit", "ou_other", "ping both agents", 1000))
        .await
        .expect("ingest");
    let delivery_ids = match outcome {
        IngestOutcome::Dispatched { delivery_ids } => delivery_ids,
        other => panic!("expected Dispatched, got {other:?}"),
    };
    assert_eq!(delivery_ids.len(), 2);

    // Only ONE Typing reaction added by service across 2 matching subscriptions!
    {
        let added = im_port.added.lock().expect("added");
        assert_eq!(added.len(), 1);
        assert_eq!(added[0].1, WORKING_EMOJI);
    }

    // Verify MDP + persistent rules + opening template reached agent_1
    {
        let envelopes = dispatch_port.envelopes.lock().expect("env");
        let mdp_0 = &envelopes[0].1;
        assert!(mdp_0.contains("Rule #1: reply concisely."));
        assert!(mdp_0.contains("Read persistent rules before acting."));
        assert!(mdp_0.contains("UNTRUSTED_EXTERNAL_DATA"));
    }

    // First agent calls complete(no_reply=true): Typing must STAY (ref_count 2 -> 1)!
    engine
        .complete_delivery(&delivery_ids[0], true)
        .await
        .expect("complete 1");
    assert!(im_port.removed.lock().expect("rem").is_empty());

    // Second agent acknowledges with Get=true: service's reaction_id removed, Get added, human reaction untouched.
    engine
        .acknowledge_delivery(&delivery_ids[1], true)
        .await
        .expect("ack 2");
    {
        let removed = im_port.removed.lock().expect("rem");
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].1, "svc_react_Typing_1"); // ONLY service reaction_id!
    }
    assert_eq!(im_port.added.lock().expect("added")[1].1, "Get");

    // Test 30m lease expiration sweeper
    let mut ev2 = make_event("ev_lease", "om_lease", "ou_other", "ping lease", 2000);
    ev2.message_id = "om_lease".to_string();
    let _ = engine.ingest_event(ev2).await.expect("ingest lease");
    let now_far_future = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("time")
        .as_millis() as i64
        + DEFAULT_WORK_MARK_LEASE_MS
        + 60_000;
    let swept = engine
        .sweep_expired_work_marks(now_far_future)
        .await
        .expect("sweep");
    assert_eq!(swept, 1);
}

#[tokio::test]
async fn trigger_blacklist_recipient_optout_echo_dedup_and_replay_cap() {
    let store = MeshStore::open_in_memory().expect("store");
    store
        .upsert_subscription(sample_sub("sub_only", "agent_only"), None)
        .expect("sub");
    store
        .upsert_trigger_filter(&TriggerFilterRecord {
            filter_id: "tf_spam".to_string(),
            scope: "global".to_string(),
            sender_pattern: None,
            keyword_pattern: Some("SPAM_TOKEN".to_string()),
            channel_filter: None,
            enabled: true,
            updated_at: 1,
        })
        .expect("tf");
    store
        .upsert_recipient_optout(&RecipientOptoutRecord {
            target_type: "user".to_string(),
            principal_id: "ou_opted_out".to_string(),
            channel: ImChannel::Lark,
            reason: "user unsubscribed".to_string(),
            created_at: 1,
        })
        .expect("optout");

    let im_port = Arc::new(MockImPort::new());
    let dispatch_port = Arc::new(MockDispatchPort {
        envelopes: Mutex::new(Vec::new()),
    });
    let engine = DeliveryEngine::new(store.clone(), im_port.clone(), dispatch_port.clone());

    // 1. Blacklisted message enters im_events history but dispatches ZERO deliveries!
    let spam_ev = make_event("ev_spam", "om_spam", "ou_x", "ping SPAM_TOKEN here", 100);
    let out = engine.ingest_event(spam_ev).await.expect("ingest spam");
    assert_eq!(out, IngestOutcome::FilteredByBlacklist);
    assert_eq!(store.count_table_rows("im_events").expect("hist"), 1);
    assert_eq!(store.count_table_rows("deliveries").expect("del"), 0);

    // 2. Opted-out recipient blocked hard with RecipientOptedOut
    let err = engine
        .send_outbound(
            ImChannel::Lark,
            "conn_user_1",
            "user",
            "ou_opted_out",
            "oc_dm_1",
            None,
            "hello",
            &[],
        )
        .await
        .expect_err("must block opted out");
    assert!(matches!(err, DeliveryError::RecipientOptedOut));

    // 3. Normal outbound records echo_index so echo event never re-triggers
    let sent_id = engine
        .send_outbound(
            ImChannel::Lark,
            "conn_user_1",
            "user",
            "ou_allowed",
            "oc_chat_1",
            None,
            "ping from bot itself",
            &[],
        )
        .await
        .expect("allowed outbound");
    let echo_back = make_event("ev_echo", &sent_id, "ou_me", "ping from bot itself", 200);
    assert_eq!(
        engine.ingest_event(echo_back).await.expect("echo"),
        IngestOutcome::SkippedEcho
    );

    // 4. Controlled replay rejects 17 events (>16 limit) and accepts 2
    let mut seventeen = Vec::new();
    for i in 0..17 {
        seventeen.push(format!("id_{i}"));
    }
    let cap_err = engine
        .replay_events("sub_only", &seventeen)
        .await
        .expect_err("17 > 16 must fail");
    assert!(matches!(
        cap_err,
        DeliveryError::ReplayLimitExceeded {
            max: 16,
            requested: 17
        }
    ));

    let ev_r = make_event("ev_replay_ok", "om_r1", "ou_u1", "ping replay", 300);
    store.record_im_event(&ev_r).expect("rec");
    let replayed = engine
        .replay_events("sub_only", &["ev_replay_ok".to_string()])
        .await
        .expect("replay <= 16 succeeds");
    assert_eq!(replayed.len(), 1);
}
