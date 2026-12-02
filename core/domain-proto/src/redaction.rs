use regex::Regex;
use std::sync::OnceLock;

struct RedactRule {
    regex: Regex,
    replacement: &'static str,
}

fn redaction_rules() -> &'static [RedactRule] {
    static RULES: OnceLock<Vec<RedactRule>> = OnceLock::new();
    RULES.get_or_init(|| {
        let specs = [
            (r"sk-[A-Za-z0-9_-]{12,}", "[REDACTED_TOKEN]"),
            (r"ghp_[A-Za-z0-9]{12,}", "[REDACTED_TOKEN]"),
            (r"github_pat_[A-Za-z0-9_]{12,}", "[REDACTED_TOKEN]"),
            (r"cli_[A-Za-z0-9]{10,}", "[REDACTED_TOKEN]"),
            (r"xox[baprs]-[A-Za-z0-9-]{10,}", "[REDACTED_TOKEN]"),
            (r"AIza[0-9A-Za-z_-]{20,}", "[REDACTED_TOKEN]"),
            (
                r"(?i)Bearer\s+[A-Za-z0-9._-]{12,}",
                "Bearer [REDACTED_TOKEN]",
            ),
            (
                r"eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}",
                "[REDACTED_JWT]",
            ),
            (r"/Users/[A-Za-z0-9._-]+", "<local-home>"),
            (r"/home/[A-Za-z0-9._-]+", "<local-home>"),
        ];
        specs
            .into_iter()
            .filter_map(|(pat, replacement)| {
                Regex::new(pat)
                    .ok()
                    .map(|regex| RedactRule { regex, replacement })
            })
            .collect()
    })
}

fn high_risk_rules() -> &'static [(&'static str, Regex)] {
    static HIGH_RISK: OnceLock<Vec<(&'static str, Regex)>> = OnceLock::new();
    HIGH_RISK.get_or_init(|| {
        let specs = [
            (
                "PEM private key block",
                r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----",
            ),
            ("OpenAI/API sk- secret token", r"\bsk-[A-Za-z0-9_-]{16,}\b"),
            (
                "GitHub personal access token",
                r"\b(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b",
            ),
            ("Lark app cli_ token", r"\bcli_[A-Za-z0-9]{12,}\b"),
            ("Slack xox token", r"\bxox[baprs]-[A-Za-z0-9-]{12,}\b"),
            ("Google API key", r"\bAIza[0-9A-Za-z_-]{24,}\b"),
            (
                ".env secret assignment",
                r#"(?im)^[A-Z0-9_]*(?:API_KEY|SECRET|TOKEN|PASSWORD|PRIVATE_KEY)\s*=\s*['"]?[A-Za-z0-9/+=._-]{16,}['"]?\s*$"#,
            ),
        ];
        specs
            .into_iter()
            .filter_map(|(label, pat)| Regex::new(pat).ok().map(|re| (label, re)))
            .collect()
    })
}

pub struct Redactor;

impl Redactor {
    /// Scrubs credentials, JWTs, bearer headers, and local machine home paths.
    pub fn redact_sensitive(input: &str) -> String {
        let mut out = input.to_owned();
        for rule in redaction_rules() {
            out = rule.regex.replace_all(&out, rule.replacement).into_owned();
        }
        out
    }

    /// Detects high-risk credential material that must be blocked before persistence or outbound send.
    pub fn detect_high_risk_secret(input: &str) -> Option<&'static str> {
        for (label, re) in high_risk_rules() {
            if re.is_match(input) {
                return Some(label);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_tokens_jwt_and_home_paths() {
        let raw = "Authorization: Bearer abcdef1234567890 path=/Users/tester/work jwt=eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signature123 sk-abcdefghijklmnop";
        let scrubbed = Redactor::redact_sensitive(raw);
        assert!(!scrubbed.contains("abcdef1234567890"));
        assert!(!scrubbed.contains("/Users/tester"));
        assert!(!scrubbed.contains("eyJhbGci"));
        assert!(!scrubbed.contains("sk-abcdefghijklmnop"));
        assert!(scrubbed.contains("<local-home>"));
        assert!(scrubbed.contains("[REDACTED_JWT]"));
    }

    #[test]
    fn detects_high_risk_secrets_and_allows_normal_text() {
        assert_eq!(Redactor::detect_high_risk_secret("normal message about build #42"), None);
        assert!(Redactor::detect_high_risk_secret("-----BEGIN EC PRIVATE KEY-----\nabc").is_some());
        assert!(Redactor::detect_high_risk_secret("token sk-1234567890abcdef12").is_some());
        assert!(Redactor::detect_high_risk_secret("ghp_1234567890abcdefghij").is_some());
        assert!(Redactor::detect_high_risk_secret("cli_abcdef123456").is_some());
        assert!(Redactor::detect_high_risk_secret("xoxb-1234567890-abcdef").is_some());
        assert!(Redactor::detect_high_risk_secret("AIzaSyA1234567890abcdefghijklmno").is_some());
        assert!(Redactor::detect_high_risk_secret("API_KEY=super_secret_token_value_123").is_some());
    }
}
