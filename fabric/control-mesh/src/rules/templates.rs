use crate::rules::spec::{MatchMode, Predicate, RuleBranch, RuleSpec, TextScope};
use serde::{Deserialize, Serialize};
use domain_proto::mesh::ContextPolicy;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpeningTemplatePreset {
    pub template_id: &'static str,
    pub name: &'static str,
    pub category: &'static str,
    pub description: &'static str,
    pub instruction_markdown: &'static str,
    pub default_rule_spec: RuleSpec,
}

pub fn builtin_opening_templates() -> Vec<OpeningTemplatePreset> {
    vec![
        OpeningTemplatePreset {
            template_id: "group-mention-helper",
            name: "群内 @ 助手",
            category: "support",
            description: "仅在群内被直接提及或回复时唤醒并按原连接回复。",
            instruction_markdown: "仅响应明确向你提问的消息；回答简洁准确，优先使用固定回复上下文原路回发。",
            default_rule_spec: RuleSpec {
                branches: vec![RuleBranch {
                    id: "b-mention-or-addressed".to_string(),
                    name: "Direct mention or addressed reply".to_string(),
                    enabled: true,
                    predicate: Predicate::All(vec![
                        Predicate::TriggerKind(vec!["human".to_string()]),
                        Predicate::Any(vec![
                            Predicate::Mentions {
                                direct_self: Some(true),
                                mention_all: None,
                                user_id: None,
                            },
                            Predicate::AddressedSelf {
                                allowed_reasons: None,
                            },
                        ]),
                    ]),
                    instruction_override: None,
                    reply_mode: Some("thread".to_string()),
                    context_policy: ContextPolicy::default(),
                }],
            },
        },
        OpeningTemplatePreset {
            template_id: "incident-triage",
            name: "值班故障分诊",
            category: "operations",
            description: "匹配告警关键词并附带最近 10 条对话上下文，要求显式 ack 与收尾。",
            instruction_markdown: "先通过 Get 确认已接单，核对近期上下文再排查，完成后调用 complete 清理忙碌标记。",
            default_rule_spec: RuleSpec {
                branches: vec![RuleBranch {
                    id: "b-alert-keyword".to_string(),
                    name: "Incident keyword match".to_string(),
                    enabled: true,
                    predicate: Predicate::All(vec![
                        Predicate::TriggerKind(vec!["human".to_string(), "bot".to_string()]),
                        Predicate::Text {
                            pattern: "(?i)(incident|outage|p0|p1|告警|故障)".to_string(),
                            scope: TextScope::FirstLine,
                            mode: MatchMode::Regex,
                        },
                    ]),
                    instruction_override: None,
                    reply_mode: Some("reply".to_string()),
                    context_policy: ContextPolicy {
                        recent_limit: 10,
                        include_thread_context: true,
                        max_chars: 24_000,
                    },
                }],
            },
        },
    ]
}
