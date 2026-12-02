use std::{
    collections::HashMap,
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use reqwest::{
    Client, Method, Response, StatusCode,
    header::{ACCEPT, CONTENT_TYPE, HeaderName, HeaderValue},
};
use rmcp::{
    model::ClientJsonRpcMessage,
    transport::streamable_http_client::{
        SseError, StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
    },
};
use sse_stream::{Sse, SseStream};

#[derive(Clone)]
pub struct BoundedHttp {
    pub client: Client,
    pub wire_limit: usize,
    pub overflowed: Arc<AtomicBool>,
}

impl BoundedHttp {
    fn request(
        &self,
        method: Method,
        url: &str,
        session: Option<&str>,
        auth_header: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> reqwest::RequestBuilder {
        let mut request = self
            .client
            .request(method, url)
            .header(ACCEPT, "application/json, text/event-stream");
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if let Some(session) = session {
            request = request.header("Mcp-Session-Id", session);
        }
        if let Some(token) = auth_header {
            request = request.bearer_auth(token);
        }
        request
    }

    fn bytes(&self, response: Response) -> BoxStream<'static, Result<Bytes, io::Error>> {
        let limit = self.wire_limit;
        let overflowed = Arc::clone(&self.overflowed);
        Box::pin(async_stream::try_stream! {
            let mut source = response.bytes_stream();
            let mut total = 0usize;
            while let Some(chunk) = source.next().await {
                let chunk = chunk.map_err(|_| io::Error::other("MCP HTTP body failed"))?;
                total = total.saturating_add(chunk.len());
                if total > limit {
                    overflowed.store(true, Ordering::Release);
                    Err(io::Error::new(io::ErrorKind::InvalidData, "MCP HTTP frame exceeded its limit"))?;
                }
                yield chunk;
            }
        })
    }
}

async fn send(
    request: reqwest::RequestBuilder,
) -> Result<Response, StreamableHttpError<io::Error>> {
    request
        .send()
        .await
        .map_err(|_| StreamableHttpError::Io(io::Error::other("MCP HTTP transport failed")))
}

fn response_type(response: &Response) -> Option<&str> {
    response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::trim)
}

impl StreamableHttpClient for BoundedHttp {
    type Error = io::Error;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        let response = send(
            self.request(
                Method::POST,
                &uri,
                session_id.as_deref(),
                auth_header,
                custom_headers,
            )
            .json(&message),
        )
        .await?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND && session_id.is_some() {
            return Err(StreamableHttpError::SessionExpired);
        }
        if !status.is_success() {
            return Err(StreamableHttpError::UnexpectedServerResponse(
                "MCP HTTP request failed".into(),
            ));
        }
        if matches!(status, StatusCode::ACCEPTED | StatusCode::NO_CONTENT) {
            return Ok(StreamableHttpPostResponse::Accepted);
        }
        let session = response
            .headers()
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        match response_type(&response) {
            Some("text/event-stream") => Ok(StreamableHttpPostResponse::Sse(
                SseStream::from_bytes_stream(self.bytes(response)).boxed(),
                session,
            )),
            Some("application/json") => {
                let mut data = Vec::new();
                let mut source = self.bytes(response);
                while let Some(chunk) = source.next().await {
                    data.extend_from_slice(&chunk?);
                }
                Ok(StreamableHttpPostResponse::Json(
                    serde_json::from_slice(&data)?,
                    session,
                ))
            }
            _ => Err(StreamableHttpError::UnexpectedContentType(None)),
        }
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), StreamableHttpError<Self::Error>> {
        let response = send(self.request(
            Method::DELETE,
            &uri,
            Some(&session_id),
            auth_header,
            custom_headers,
        ))
        .await?;
        if response.status().is_success() || response.status() == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(StreamableHttpError::ServerDoesNotSupportDeleteSession)
        }
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<BoxStream<'static, Result<Sse, SseError>>, StreamableHttpError<Self::Error>> {
        let mut request = self.request(
            Method::GET,
            &uri,
            Some(&session_id),
            auth_header,
            custom_headers,
        );
        if let Some(resume) = last_event_id {
            request = request.header("Last-Event-ID", resume);
        }
        let response = send(request).await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(StreamableHttpError::SessionExpired);
        }
        if !response.status().is_success() || response_type(&response) != Some("text/event-stream")
        {
            return Err(StreamableHttpError::ServerDoesNotSupportSse);
        }
        Ok(SseStream::from_bytes_stream(self.bytes(response)).boxed())
    }
}
