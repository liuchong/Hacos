use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
    time::Duration,
};

use reqwest::{
    Client, Method, StatusCode,
    header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue},
};
use thiserror::Error;
use url::{Host, Url};

pub const CREDENTIAL_PLACEHOLDER: &str = "host-managed";
const MAX_BODY: usize = 1024 * 1024;

#[derive(Debug, Error)]
pub enum EgressError {
    #[error("egress route denied")]
    Denied,
    #[error("egress body exceeds the configured limit")]
    Limit,
    #[error("egress transport failed")]
    Transport,
    #[error("egress response included a protected value")]
    ProtectedValue,
}

impl EgressError {
    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::Denied => StatusCode::FORBIDDEN,
            Self::Limit => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Transport | Self::ProtectedValue => StatusCode::BAD_GATEWAY,
        }
    }
}

pub struct EgressRoute {
    origin: Url,
    grant: Option<HeaderValue>,
}

impl EgressRoute {
    pub fn new(base: Url, mut grant: Option<HeaderValue>) -> Result<Self, EgressError> {
        let local = match base.host() {
            Some(Host::Ipv4(host)) => IpAddr::V4(host).is_loopback(),
            Some(Host::Ipv6(host)) => IpAddr::V6(host).is_loopback(),
            _ => false,
        };
        if !(base.scheme() == "https" || (local && base.scheme() == "http"))
            || base.host().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
            || !base.path().ends_with('/')
        {
            return Err(EgressError::Denied);
        }
        if let Some(value) = &mut grant {
            value.set_sensitive(true);
        }
        Ok(Self {
            origin: base,
            grant,
        })
    }
}

/// Resolves approved route names inside the host and streams bounded, filtered responses.
pub struct CredentialEgressProxy {
    client: Client,
    routes: BTreeMap<String, EgressRoute>,
}

impl CredentialEgressProxy {
    pub fn new(
        routes: BTreeMap<String, EgressRoute>,
        timeout: Duration,
    ) -> Result<Self, EgressError> {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .build()
            .map_err(|_| EgressError::Transport)?;
        Ok(Self { client, routes })
    }

    pub async fn forward(
        &self,
        allowed_hosts: &BTreeSet<String>,
        route_name: &str,
        method: Method,
        path: &str,
        body: Vec<u8>,
    ) -> Result<(StatusCode, Vec<u8>), EgressError> {
        let route = self.routes.get(route_name).ok_or(EgressError::Denied)?;
        let host = route.origin.host_str().ok_or(EgressError::Denied)?;
        if !allowed_hosts.contains(host)
            || !matches!(method, Method::GET | Method::POST)
            || path.starts_with('/')
            || path.contains(['\\', '#'])
            || path
                .split(['/', '?'])
                .any(|part| part == ".." || part == ".")
        {
            return Err(EgressError::Denied);
        }
        if body.len() > MAX_BODY {
            return Err(EgressError::Limit);
        }
        let url = route.origin.join(path).map_err(|_| EgressError::Denied)?;
        if url.origin() != route.origin.origin() || !url.path().starts_with(route.origin.path()) {
            return Err(EgressError::Denied);
        }
        let mut request = self.client.request(method, url);
        if let Some(grant) = &route.grant {
            request = request.header(AUTHORIZATION, grant.clone());
        }
        if !body.is_empty() {
            request = request.header(CONTENT_TYPE, "application/json").body(body);
        }
        let mut response = request.send().await.map_err(|_| EgressError::Transport)?;
        let status = response.status();
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| EgressError::Transport)? {
            if body.len().saturating_add(chunk.len()) > MAX_BODY {
                return Err(EgressError::Limit);
            }
            body.extend_from_slice(&chunk);
        }
        if let Some(grant) = &route.grant {
            let full = grant.as_bytes();
            let value = full
                .iter()
                .position(|byte| *byte == b' ')
                .map_or(full, |index| &full[index + 1..]);
            if !value.is_empty() && body.windows(value.len()).any(|window| window == value) {
                return Err(EgressError::ProtectedValue);
            }
        }
        Ok((status, body))
    }
}
