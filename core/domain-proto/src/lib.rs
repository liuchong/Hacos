mod brand;
mod error;
pub mod emoji;
pub mod generated_api;
pub mod im;
pub mod mesh;
pub mod redaction;

pub use brand::{BRAND, BrandMetadata};
pub use error::DomainError;
pub use im::NormalizedEvent;
pub use redaction::Redactor;

/// Extracts a normalized `scheme://authority` origin prefix (no path/query) from a URL.
pub fn normalize_origin(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (scheme, rest) = trimmed.split_once("://")?;
    if scheme.is_empty() || rest.is_empty() || rest.contains('@') {
        return None;
    }
    let authority = rest.split(['/', '?', '#']).next()?;
    if authority.is_empty() {
        return None;
    }
    Some(format!("{}://{}", scheme.to_ascii_lowercase(), authority))
}

/// Loads explicitly configured browser CORS origins from `HACOS_CORS_ORIGINS`.
pub fn cors_origins_from_env() -> Vec<String> {
    std::env::var("HACOS_CORS_ORIGINS")
        .unwrap_or_default()
        .split(',')
        .filter_map(normalize_origin)
        .collect()
}

/// Validates whether an HTTP `Origin` header matches supported local/mobile WebView hosts or configured origins.
pub fn is_allowed_cors_origin(origin: &str, extra_origins: &[String]) -> bool {
    let trimmed = origin.trim();
    if trimmed.is_empty() {
        return false;
    }
    let Some((scheme_raw, authority)) = trimmed.split_once("://") else {
        return false;
    };
    if authority.is_empty() || authority.contains(['/', '?', '#', '@']) {
        return false;
    }
    let scheme = scheme_raw.to_ascii_lowercase();
    let host_lower = authority.to_ascii_lowercase();

    if matches!(
        (scheme.as_str(), host_lower.as_str()),
        ("capacitor" | "ionic" | "tauri" | "app", "localhost")
            | ("http" | "https", "localhost" | "127.0.0.1" | "[::1]")
    ) {
        return true;
    }

    if matches!(scheme.as_str(), "http" | "https") {
        for prefix in ["localhost:", "127.0.0.1:", "[::1]:"] {
            if let Some(port) = host_lower.strip_prefix(prefix)
                && !port.is_empty()
                && port.bytes().all(|b| b.is_ascii_digit())
            {
                return true;
            }
        }
    }

    let normalized = format!("{scheme}://{authority}");
    extra_origins.iter().any(|allowed| allowed == &normalized)
}

#[cfg(test)]
mod cors_tests {
    use super::{is_allowed_cors_origin, normalize_origin};

    #[test]
    fn cors_allowlist_permits_webview_loopback_and_rejects_arbitrary_origins() {
        let extra = normalize_origin("https://hub.example.com/base")
            .into_iter()
            .collect::<Vec<_>>();
        assert!(is_allowed_cors_origin("capacitor://localhost", &extra));
        assert!(is_allowed_cors_origin("ionic://localhost", &extra));
        assert!(is_allowed_cors_origin("https://localhost", &extra));
        assert!(is_allowed_cors_origin("http://localhost:5173", &extra));
        assert!(is_allowed_cors_origin("http://127.0.0.1:4096", &extra));
        assert!(is_allowed_cors_origin("https://[::1]:8443", &extra));
        assert!(is_allowed_cors_origin("https://hub.example.com", &extra));

        assert!(!is_allowed_cors_origin("https://evil.example.com", &extra));
        assert!(!is_allowed_cors_origin("https://localhost.evil.com", &extra));
        assert!(!is_allowed_cors_origin("http://localhost:4096/path", &extra));
        assert!(!is_allowed_cors_origin("http://user@localhost:4096", &extra));
    }
}
