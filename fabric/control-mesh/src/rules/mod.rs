pub mod envelope;
pub mod eval;
pub mod spec;
pub mod templates;

pub use envelope::{WakeupEnvelope, WakeupEnvelopeInput, build_wakeup_envelope};
pub use eval::{
    DryRunPreviewItem, PreviewContext, RuleMatchResult, evaluate_rule_spec, first_matching_branch,
    preview_subscription, resolve_addressed_self, validate_rule_spec,
};
pub use spec::{
    AddressedReason, MatchMode, Predicate, RuleBranch, RuleSpec, RuleValidationError, TextScope,
    MAX_PREDICATE_DEPTH, MAX_RULE_BRANCHES,
};
pub use templates::{OpeningTemplatePreset, builtin_opening_templates};
