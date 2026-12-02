use async_trait::async_trait;
use std::sync::{Arc, Mutex};
use control_mesh::store::MeshStore;
use control_mesh::supervise::{
    SessionSignal, SuperviseAction, SuperviseError, SupervisionDispatchPort, SupervisorEngine,
};
use domain_proto::mesh::SupervisionState;

struct MockSupervisePort {
    prompts: Mutex<Vec<(String, String)>>,
}

#[async_trait]
impl SupervisionDispatchPort for MockSupervisePort {
    async fn send_resume(&self, target_key: &str, prompt: &str) -> Result<(), SuperviseError> {
        self.prompts
            .lock()
            .expect("p")
            .push((target_key.to_string(), prompt.to_string()));
        Ok(())
    }
}

#[tokio::test]
async fn idle_supervisor_resumes_unexpected_idle_and_stops_on_pause_complete_or_budget() {
    let store = MeshStore::open_in_memory().expect("store");
    let port = Arc::new(MockSupervisePort {
        prompts: Mutex::new(Vec::new()),
    });
    let sup = SupervisorEngine::new(store.clone(), port.clone());

    let rec = sup
        .start_supervision("sess_1", 10, "Continue remaining steps.", 3)
        .expect("start");
    let act = sup
        .on_session_signal(
            "sess_1",
            SessionSignal::UnexpectedIdle,
            rec.next_check_at + 100,
        )
        .await
        .expect("idle resume");
    assert_eq!(act, SuperviseAction::Resumed);
    assert_eq!(port.prompts.lock().expect("p").len(), 1);

    // Manual pause / Completed / BudgetExhausted immediately cancel and never revive.
    let cxl = sup
        .on_session_signal("sess_1", SessionSignal::ManualPause, rec.next_check_at + 200)
        .await
        .expect("pause");
    assert_eq!(cxl, SuperviseAction::Cancelled);
    assert_eq!(
        store.get_supervision("sess_1").expect("get").expect("some").state,
        SupervisionState::Cancelled
    );

    let after_idle = sup
        .on_session_signal("sess_1", SessionSignal::UnexpectedIdle, i64::MAX)
        .await
        .expect("idle after cancel");
    assert_eq!(after_idle, SuperviseAction::Ignored);
    assert_eq!(port.prompts.lock().expect("p").len(), 1);

    // BudgetExhausted must also permanently cancel
    let rec2 = sup
        .start_supervision("sess_budget", 5, "Keep going", 5)
        .expect("start 2");
    let b_cxl = sup
        .on_session_signal(
            "sess_budget",
            SessionSignal::BudgetExhausted,
            rec2.next_check_at + 10,
        )
        .await
        .expect("budget exhausted");
    assert_eq!(b_cxl, SuperviseAction::Cancelled);
    assert_eq!(
        sup.on_session_signal("sess_budget", SessionSignal::UnexpectedIdle, i64::MAX)
            .await
            .expect("never revive"),
        SuperviseAction::Ignored
    );
}
