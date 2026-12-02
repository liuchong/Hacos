/// An invalid input at a domain boundary.
#[derive(Debug, thiserror::Error)]
#[error("{field}: {reason}")]
pub struct DomainError {
    pub field: &'static str,
    pub reason: &'static str,
}
