pub mod gepo_def;
pub mod mdp;
pub mod redaction;
pub mod schemas;
pub mod types;

#[cfg(test)]
mod tests {
    use crate::redaction::{detect_high_risk_secret, redact_sensitive};
    use crate::schemas::{list_schemas, validate_mdp_document};
    use crate::types::{CollabEnvelope, encode_im_message, parse_im_message};

    #[test]
    fn encodes_and_parses_human_first_im_envelope() {
        let env = CollabEnvelope {
            mdp: "1.1".to_owned(),
            kind: "broadcast".to_owned(),
            r#ref: "brd_123".to_owned(),
            actor: "act_alice".to_owned(),
            state: "open".to_owned(),
            url: Some("https://collab.example.com/view/processes/proc_1".to_owned()),
            title: Some("Fix Lark avatar rendering".to_owned()),
        };

        let text = encode_im_message(
            "新协作广播：修复 Lark 机器人头像",
            Some("请熟悉 Rust 与 Eliscript 的成员认领处理。"),
            &env,
        )
        .expect("encode im message");

        assert!(text.starts_with("新协作广播：修复 Lark 机器人头像"));
        assert!(text.contains("# Collab"));
        assert!(text.contains("- ref: brd_123"));

        let parsed = parse_im_message(&text).expect("parse im message");
        assert_eq!(parsed.envelope, env);
        assert!(parsed.prose.contains("请熟悉 Rust"));
    }

    #[test]
    fn rejects_invalid_collab_kind_in_envelope() {
        let bad_mdp =
            "# Collab\n\n- mdp: \"1.1\"\n- kind: bogus\n- ref: r1\n- actor: a1\n- state: open\n";
        let report = validate_mdp_document("collab-envelope", bad_mdp).expect("validate call");
        assert!(!report.ok);
    }

    #[test]
    fn validates_all_seven_schemas_exist() {
        assert_eq!(list_schemas().len(), 7);
    }

    #[test]
    fn redacts_tokens_and_paths_and_detects_high_risk_secrets() {
        let dirty = "token Bearer secretTokenValue123456 at /Users/alice/work/repo and /home/bob/x";
        let clean = redact_sensitive(dirty);
        assert!(!clean.contains("secretTokenValue123456"));
        assert!(!clean.contains("/Users/alice"));
        assert!(!clean.contains("/home/bob"));
        assert!(clean.contains("<local-home>"));

        assert!(detect_high_risk_secret("-----BEGIN OPENSSH PRIVATE KEY-----").is_some());
        assert!(detect_high_risk_secret("OPENAI_API_KEY=sk-proj1234567890abcdef").is_some());
        assert!(detect_high_risk_secret("normal patch diff line").is_none());
    }
}
