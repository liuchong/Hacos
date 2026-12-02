//! Multi-channel desktop profiles (Stable/Beta/Nightly) and `hacos://` deep-link routing.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use domain_proto::BRAND;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesktopChannel {
    Stable,
    Beta,
    Nightly,
}

impl DesktopChannel {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "beta" => Self::Beta,
            "nightly" => Self::Nightly,
            _ => Self::Stable,
        }
    }

    pub fn from_env() -> Self {
        std::env::var("HACOS_CHANNEL")
            .map(|v| Self::parse(&v))
            .unwrap_or(Self::Stable)
    }

    pub fn id(self) -> &'static str {
        match self {
            Self::Stable => "stable",
            Self::Beta => "beta",
            Self::Nightly => "nightly",
        }
    }

    pub fn window_title(self) -> String {
        match self {
            Self::Stable => BRAND.app_name.to_string(),
            Self::Beta => format!("{} Beta", BRAND.app_name),
            Self::Nightly => format!("{} Nightly", BRAND.app_name),
        }
    }

    pub fn accent_hex(self) -> &'static str {
        match self {
            Self::Stable | Self::Beta => "#0234C0",
            Self::Nightly => "#DF7134",
        }
    }

    pub fn profile_data_dir(self, home: &Path) -> PathBuf {
        match self {
            Self::Stable => home.join(BRAND.data_dir),
            Self::Beta => home.join(format!("{}-beta", BRAND.data_dir)),
            Self::Nightly => home.join(format!("{}-nightly", BRAND.data_dir)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedDeepLink {
    pub kind: String,
    pub route: String,
    pub query: BTreeMap<String, String>,
}

pub fn parse_deep_link(raw_url: &str) -> Option<ParsedDeepLink> {
    let trimmed = raw_url.trim();
    let prefix = format!("{}://", BRAND.url_scheme);
    let body = trimmed.strip_prefix(&prefix)?;
    let (path_part, raw_query) = match body.split_once('?') {
        Some((p, q)) => (p, q),
        None => (body, ""),
    };
    let mut query = BTreeMap::new();
    for pair in raw_query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        query.insert(k.to_string(), v.to_string());
    }
    let segs: Vec<&str> = path_part.split('/').filter(|s| !s.is_empty()).collect();
    let head = segs.first().copied().unwrap_or("");
    let suffix = if raw_query.is_empty() {
        String::new()
    } else {
        format!("?{raw_query}")
    };
    let (kind, route) = match head {
        "session" => ("session", format!("/sessions/{}{suffix}", segs.get(1).copied().unwrap_or(""))),
        "im" => (
            "im",
            format!(
                "/im/{}/{}{suffix}",
                segs.get(1).copied().unwrap_or("lark"),
                segs.get(2).copied().unwrap_or("")
            ),
        ),
        "pair" => ("pair", format!("/pair{suffix}")),
        "approval" => ("approval", format!("/approvals/{}{suffix}", segs.get(1).copied().unwrap_or(""))),
        "share" => ("share", format!("/share{suffix}")),
        _ => ("unknown", format!("/{path_part}{suffix}")),
    };
    Some(ParsedDeepLink {
        kind: kind.to_string(),
        route,
        query,
    })
}
