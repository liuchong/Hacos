use channel_lark::{OptimisticMessageQueue, OptimisticSendStatus};

#[test]
fn enforces_per_chat_serial_dispatch_and_idempotent_ack_reconciliation() {
    let q = OptimisticMessageQueue::new();
    let e1 = q.enqueue("oc_chat_1", None, None, "text", "first", Some("cid_1".into()));
    let e2 = q.enqueue("oc_chat_1", None, None, "text", "second", Some("cid_2".into()));
    assert_eq!(e1.status, OptimisticSendStatus::Pending);
    assert_eq!(e2.status, OptimisticSendStatus::Pending);

    // Take first message in flight -> second message is held back for strict FIFO
    let taken1 = q.take_next_pending_for_chat("oc_chat_1").expect("first taken");
    assert_eq!(taken1.client_msg_id, "cid_1");
    assert_eq!(taken1.status, OptimisticSendStatus::InFlight);
    assert!(q.take_next_pending_for_chat("oc_chat_1").is_none());

    // WS echo arrives first, then HTTP response echoes same server ID -> idempotent Acked
    let ack1 = q.ack_from_server("cid_1", "om_srv_1").expect("acked");
    let ack2 = q.ack_from_server("cid_1", "om_srv_1").expect("idempotent");
    assert_eq!(ack1.status, ack2.status);
    assert_eq!(
        q.lookup_by_server_id("om_srv_1").expect("lookup").client_msg_id,
        "cid_1"
    );

    // Second message now eligible
    let taken2 = q.take_next_pending_for_chat("oc_chat_1").expect("second taken");
    assert_eq!(taken2.client_msg_id, "cid_2");
    let failed = q.mark_failed("cid_2", "network timeout", true).expect("failed");
    assert!(matches!(
        failed.status,
        OptimisticSendStatus::Failed {
            retryable: true,
            ..
        }
    ));

    let retried = q.retry("cid_2").expect("retried");
    assert_eq!(retried.status, OptimisticSendStatus::Pending);
    let taken2_again = q.take_next_pending_for_chat("oc_chat_1").expect("taken again");
    assert_eq!(taken2_again.attempts, 2);
}
