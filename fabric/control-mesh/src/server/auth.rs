use axum::http::{HeaderMap, StatusCode};
use std::collections::HashMap;
use std::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientRole {
    Admin,
    AgentWrite,
    PlanReadOnly,
}

impl ClientRole {
    pub fn can_write(self) -> bool {
        matches!(self, Self::Admin | Self::AgentWrite)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::AgentWrite => "agent_write",
            Self::PlanReadOnly => "plan_readonly",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClientPrincipal {
    pub principal_id: String,
    pub role: ClientRole,
}

pub struct MeshAuthPolicy {
    tokens: RwLock<HashMap<String, ClientPrincipal>>,
}

impl MeshAuthPolicy {
    pub fn with_admin_token(admin_token: impl Into<String>) -> Self {
        let mut map = HashMap::new();
        map.insert(
            admin_token.into(),
            ClientPrincipal {
                principal_id: "local-admin".to_string(),
                role: ClientRole::Admin,
            },
        );
        Self {
            tokens: RwLock::new(map),
        }
    }

    pub fn register_token(
        &self,
        token: impl Into<String>,
        principal_id: impl Into<String>,
        role: ClientRole,
    ) {
        if let Ok(mut guard) = self.tokens.write() {
            guard.insert(
                token.into(),
                ClientPrincipal {
                    principal_id: principal_id.into(),
                    role,
                },
            );
        }
    }

    pub fn authenticate(
        &self,
        headers: &HeaderMap,
        is_uds_local: bool,
    ) -> Result<ClientPrincipal, (StatusCode, String)> {
        if let Some(auth_val) = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
        {
            let token = auth_val
                .strip_prefix("Bearer ")
                .or_else(|| auth_val.strip_prefix("bearer "))
                .unwrap_or(auth_val)
                .trim();
            if let Ok(guard) = self.tokens.read()
                && let Some(principal) = guard.get(token)
            {
                let mut effective = principal.clone();
                if let Some(mode_hdr) = headers.get("x-mesh-mode").and_then(|v| v.to_str().ok())
                    && mode_hdr.eq_ignore_ascii_case("plan")
                {
                    effective.role = ClientRole::PlanReadOnly;
                }
                return Ok(effective);
            }
            return Err((StatusCode::FORBIDDEN, "invalid bearer token".to_string()));
        }

        if is_uds_local {
            let mut role = ClientRole::Admin;
            if let Some(mode_hdr) = headers.get("x-mesh-mode").and_then(|v| v.to_str().ok())
                && mode_hdr.eq_ignore_ascii_case("plan")
            {
                role = ClientRole::PlanReadOnly;
            }
            return Ok(ClientPrincipal {
                principal_id: "uds-same-uid".to_string(),
                role,
            });
        }

        Err((StatusCode::FORBIDDEN, "missing authorization token".to_string()))
    }
}
