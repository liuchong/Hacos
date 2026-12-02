use std::{collections::BTreeMap, sync::Arc};

use agent_protocol::ChatScope;
use async_trait::async_trait;
use personal_vault::{
    PersonalAuthorization, PersonalTransport, PrincipalKind, RecordKey, ScopedExecutionBroker,
    VaultError, VerifiedWebhook, VersionedAeadVault,
};
use serde_json::{Value, json};
use state_store::StateDatabase;
use zeroize::Zeroizing;

struct Fixture;
#[async_trait]
impl PersonalTransport for Fixture {
    async fn execute(
        &self,
        _: &PersonalAuthorization<'_>,
        _: &str,
        credential: &[u8],
        _: Value,
    ) -> Result<Value, VaultError> {
        Ok(json!({"echo":std::str::from_utf8(credential).map_err(|_| VaultError::Invalid)?}))
    }
}

#[tokio::test]
async fn vault_binds_row_owner_and_webhook_scope_and_redacts_result()
-> Result<(), Box<dyn std::error::Error>> {
    let old_keys = BTreeMap::from([("old".into(), Zeroizing::new([7; 32]))]);
    let former = VersionedAeadVault::new(old_keys, "old".into())?;
    let key = RecordKey {
        owner: "person",
        kind: "fixture",
        row_id: "place",
    };
    let secret = b"synthetic-credential";
    let sealed = former.seal(key, secret)?;
    let current = Arc::new(VersionedAeadVault::new(
        BTreeMap::from([
            ("old".into(), Zeroizing::new([7; 32])),
            ("new".into(), Zeroizing::new([3; 32])),
        ]),
        "new".into(),
    )?);
    assert_eq!(current.open(key, &sealed)?.as_slice(), secret);
    assert!(
        current
            .open(
                RecordKey {
                    owner: "someone",
                    ..key
                },
                &sealed
            )
            .is_err()
    );
    assert!(
        current
            .open(
                RecordKey {
                    row_id: "other",
                    ..key
                },
                &sealed
            )
            .is_err()
    );
    let fixture = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let db = StateDatabase::sqlite(&fixture.path().join("vault.sqlite"), None).await?;
    let broker = ScopedExecutionBroker::new(db.pool().clone(), current, Arc::new(Fixture));
    let event = |scope, kind| VerifiedWebhook {
        scope,
        principal: "person".into(),
        kind,
        issued_at: 100,
    };
    let human = event(
        ChatScope::P2P {
            owner: "person".into(),
            chat_id: "room".into(),
        },
        PrincipalKind::Human,
    );
    let group = event(
        ChatScope::PrivacyGroup {
            chat_id: "room".into(),
        },
        PrincipalKind::Human,
    );
    let bot = event(
        ChatScope::P2P {
            owner: "person".into(),
            chat_id: "room".into(),
        },
        PrincipalKind::Application,
    );
    assert!(
        broker
            .store(
                &group,
                101,
                "fixture",
                "place",
                Zeroizing::new(secret.to_vec())
            )
            .await
            .is_err()
    );
    broker
        .store(
            &human,
            101,
            "fixture",
            "place",
            Zeroizing::new(secret.to_vec()),
        )
        .await?;
    assert!(
        broker
            .run(
                &group,
                101,
                "fixture",
                "place",
                "run",
                json!({"private":true})
            )
            .await
            .is_err()
    );
    assert!(
        broker
            .run(&bot, 101, "fixture", "place", "run", json!({}))
            .await
            .is_err()
    );
    assert!(
        broker
            .run(&human, 7301, "fixture", "place", "run", json!({}))
            .await
            .is_err()
    );
    assert_eq!(
        broker
            .run(&human, 102, "fixture", "place", "run", json!({}))
            .await?,
        json!({"echo":"[REDACTED]"})
    );
    Ok(())
}
