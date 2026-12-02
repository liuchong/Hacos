//! Asynchronous SMTP/IMAP mail channel, MIME parser, OTP extractor, and proactive delivery sink.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use job_queue::ProactiveDeliverySink;
use lettre::{
    AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor,
    message::{Mailbox, header::ContentType},
    transport::smtp::authentication::Credentials,
};
use llm_gateway::ToolDefinition;
use mailparse::{MailHeaderMap, ParsedMail, parse_mail};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};
use tool_runtime::{RuntimeTool, ToolAccess, ToolContext, ToolError, ToolOutcome};
use zeroize::Zeroizing;

#[derive(Debug, Error)]
pub enum MailError {
    #[error("invalid mail address or payload: {0}")]
    Invalid(String),
    #[error("smtp transport failed: {0}")]
    Smtp(String),
    #[error("imap protocol error: {0}")]
    Imap(String),
    #[error("mime parse error: {0}")]
    Parse(String),
    #[error("mail operation timed out")]
    Timeout,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MailTlsMode {
    Plaintext,
    StartTls,
    ImplicitTls,
}

#[derive(Debug, Clone)]
pub struct SmtpConfig {
    pub host: String,
    pub port: u16,
    pub from: String,
    pub username: Option<String>,
    pub password: Option<Zeroizing<String>>,
    pub tls: MailTlsMode,
    pub timeout: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboundEmail {
    pub to: String,
    pub subject: String,
    pub body: String,
    #[serde(default)]
    pub html: bool,
}

/// Asynchronous SMTP sender backed by `lettre`.
#[derive(Clone)]
pub struct SmtpSender {
    config: SmtpConfig,
}

impl SmtpSender {
    pub fn new(config: SmtpConfig) -> Self {
        Self { config }
    }

    pub async fn send(&self, mail: &OutboundEmail) -> Result<String, MailError> {
        let from_mailbox: Mailbox = self
            .config
            .from
            .parse()
            .map_err(|err| MailError::Invalid(format!("from address: {err}")))?;
        let to_mailbox: Mailbox = mail
            .to
            .parse()
            .map_err(|err| MailError::Invalid(format!("to address: {err}")))?;
        let content_type = if mail.html {
            ContentType::TEXT_HTML
        } else {
            ContentType::TEXT_PLAIN
        };
        let message = Message::builder()
            .from(from_mailbox)
            .to(to_mailbox)
            .subject(mail.subject.clone())
            .header(content_type)
            .body(mail.body.clone())
            .map_err(|err| MailError::Invalid(err.to_string()))?;

        let mut builder = match self.config.tls {
            MailTlsMode::Plaintext => {
                AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(&self.config.host)
                    .port(self.config.port)
            }
            MailTlsMode::StartTls => {
                AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(&self.config.host)
                    .map_err(|err| MailError::Smtp(err.to_string()))?
                    .port(self.config.port)
            }
            MailTlsMode::ImplicitTls => {
                AsyncSmtpTransport::<Tokio1Executor>::relay(&self.config.host)
                    .map_err(|err| MailError::Smtp(err.to_string()))?
                    .port(self.config.port)
            }
        }
        .timeout(Some(self.config.timeout));

        if let (Some(user), Some(pass)) = (&self.config.username, &self.config.password) {
            builder = builder.credentials(Credentials::new(user.clone(), pass.to_string()));
        }

        let mailer = builder.build();
        let response = mailer
            .send(message)
            .await
            .map_err(|err| MailError::Smtp(err.to_string()))?;
        Ok(response.message().collect::<Vec<_>>().join(" "))
    }
}

#[derive(Debug, Clone)]
pub struct ImapConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: Zeroizing<String>,
    pub mailbox: String,
    pub timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchedEmail {
    pub uid_or_seq: u32,
    pub from: String,
    pub subject: String,
    pub text_body: String,
    pub verification_code: Option<String>,
}

/// Minimal async RFC 3501 IMAP reader for fetching and parsing verification emails over TCP.
#[derive(Clone)]
pub struct ImapReader {
    config: ImapConfig,
}

impl ImapReader {
    pub fn new(config: ImapConfig) -> Self {
        Self { config }
    }

    pub async fn fetch_recent(&self, max_messages: usize) -> Result<Vec<FetchedEmail>, MailError> {
        let addr = format!("{}:{}", self.config.host, self.config.port);
        let stream = timeout(self.config.timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| MailError::Timeout)?
            .map_err(|err| MailError::Imap(err.to_string()))?;

        let mut reader = BufReader::new(stream);
        read_imap_line(&mut reader, self.config.timeout).await?;

        let login_cmd = format!(
            "A001 LOGIN {} {}\r\n",
            quote_imap(&self.config.username),
            quote_imap(&self.config.password)
        );
        send_and_expect_ok(&mut reader, "A001", &login_cmd, self.config.timeout).await?;

        let select_cmd = format!("A002 SELECT {}\r\n", quote_imap(&self.config.mailbox));
        send_and_expect_ok(&mut reader, "A002", &select_cmd, self.config.timeout).await?;

        let search_lines =
            send_and_collect_tagged(&mut reader, "A003", "A003 SEARCH ALL\r\n", self.config.timeout)
                .await?;
        let mut seqs = parse_search_ids(&search_lines);
        if max_messages > 0 && seqs.len() > max_messages {
            let start = seqs.len() - max_messages;
            seqs = seqs[start..].to_vec();
        }

        let mut emails = Vec::with_capacity(seqs.len());
        for (idx, seq) in seqs.into_iter().enumerate() {
            let tag = format!("A{:03}", 10 + idx);
            let cmd = format!("{tag} FETCH {seq} BODY.PEEK[]\r\n");
            let raw_bytes =
                send_fetch_literal(&mut reader, &tag, &cmd, self.config.timeout).await?;
            let email = parse_raw_mime(seq, &raw_bytes)?;
            emails.push(email);
        }

        let _ = send_and_expect_ok(&mut reader, "A999", "A999 LOGOUT\r\n", self.config.timeout)
            .await;
        Ok(emails)
    }
}

/// Parses raw RFC 5322 MIME bytes using `mailparse` and extracts text body + OTP code.
pub fn parse_raw_mime(uid_or_seq: u32, raw: &[u8]) -> Result<FetchedEmail, MailError> {
    let parsed = parse_mail(raw).map_err(|err| MailError::Parse(err.to_string()))?;
    let from = parsed
        .headers
        .get_first_value("From")
        .unwrap_or_default();
    let subject = parsed
        .headers
        .get_first_value("Subject")
        .unwrap_or_default();
    let text_body = extract_text_part(&parsed)?;
    let verification_code = extract_verification_code(&subject, &text_body);
    Ok(FetchedEmail {
        uid_or_seq,
        from,
        subject,
        text_body,
        verification_code,
    })
}

fn extract_text_part(part: &ParsedMail<'_>) -> Result<String, MailError> {
    if part.subparts.is_empty() {
        let mimetype = part.ctype.mimetype.to_ascii_lowercase();
        let body = part
            .get_body()
            .map_err(|err| MailError::Parse(err.to_string()))?;
        if mimetype == "text/html" {
            return Ok(strip_html_tags(&body));
        }
        return Ok(body);
    }
    for sub in &part.subparts {
        if sub.ctype.mimetype.eq_ignore_ascii_case("text/plain") {
            return extract_text_part(sub);
        }
    }
    for sub in &part.subparts {
        let text = extract_text_part(sub)?;
        if !text.trim().is_empty() {
            return Ok(text);
        }
    }
    Ok(String::new())
}

fn strip_html_tags(input: &str) -> String {
    let re = Regex::new(r"<[^>]+>").unwrap_or_else(|_| unreachable!());
    re.replace_all(input, " ").into_owned()
}

/// Deterministically extracts a 4-8 digit verification / OTP code from email subject/body context.
pub fn extract_verification_code(subject: &str, body: &str) -> Option<String> {
    let combined = format!("{subject}\n{body}");
    // Priority 1: explicit keyword followed within 48 chars by 4-8 digit numeric OTP.
    if let Ok(contextual) = Regex::new(
        r"(?is)(?:verification\s*code|security\s*code|one[-\s]*time\s*(?:password|code)|passcode|otp|pin\s*code|code|验证码|校验码|动态密码|确认码)\D{0,24}(\d{4,8})\b",
    ) && let Some(caps) = contextual.captures(&combined)
        && let Some(m) = caps.get(1)
    {
        return Some(m.as_str().to_string());
    }
    // Priority 2: standalone 6-digit token on its own whitespace boundary when keyword exists anywhere.
    let lowered = combined.to_ascii_lowercase();
    let has_otp_hint = [
        "verify",
        "verification",
        "code",
        "otp",
        "passcode",
        "验证",
        "确认码",
        "登录",
    ]
    .iter()
    .any(|kw| lowered.contains(kw) || combined.contains(kw));
    if has_otp_hint
        && let Ok(standalone) = Regex::new(r"(?m)(?:^|[\s:：(\[])(\d{6})(?:$|[\s.,!?;:\)\]])")
        && let Some(caps) = standalone.captures(&combined)
        && let Some(m) = caps.get(1)
    {
        return Some(m.as_str().to_string());
    }
    None
}

fn quote_imap(value: &str) -> String {
    let sanitized = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace(['\r', '\n'], "");
    format!("\"{sanitized}\"")
}

async fn read_imap_line(
    reader: &mut BufReader<TcpStream>,
    wait: Duration,
) -> Result<String, MailError> {
    let mut line = String::new();
    let read = timeout(wait, reader.read_line(&mut line))
        .await
        .map_err(|_| MailError::Timeout)?
        .map_err(|err| MailError::Imap(err.to_string()))?;
    if read == 0 {
        return Err(MailError::Imap("unexpected EOF from IMAP server".into()));
    }
    Ok(line)
}

async fn send_and_collect_tagged(
    reader: &mut BufReader<TcpStream>,
    tag: &str,
    command: &str,
    wait: Duration,
) -> Result<Vec<String>, MailError> {
    timeout(wait, reader.get_mut().write_all(command.as_bytes()))
        .await
        .map_err(|_| MailError::Timeout)?
        .map_err(|err| MailError::Imap(err.to_string()))?;
    let mut lines = Vec::new();
    loop {
        let line = read_imap_line(reader, wait).await?;
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if let Some(rest) = trimmed.strip_prefix(tag) {
            let rest = rest.trim_start();
            if !rest.to_ascii_uppercase().starts_with("OK") {
                return Err(MailError::Imap(format!("command {tag} failed: {trimmed}")));
            }
            break;
        }
        lines.push(trimmed.to_string());
    }
    Ok(lines)
}

async fn send_and_expect_ok(
    reader: &mut BufReader<TcpStream>,
    tag: &str,
    command: &str,
    wait: Duration,
) -> Result<(), MailError> {
    let _ = send_and_collect_tagged(reader, tag, command, wait).await?;
    Ok(())
}

async fn send_fetch_literal(
    reader: &mut BufReader<TcpStream>,
    tag: &str,
    command: &str,
    wait: Duration,
) -> Result<Vec<u8>, MailError> {
    timeout(wait, reader.get_mut().write_all(command.as_bytes()))
        .await
        .map_err(|_| MailError::Timeout)?
        .map_err(|err| MailError::Imap(err.to_string()))?;

    let mut payload = Vec::new();
    loop {
        let line = read_imap_line(reader, wait).await?;
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if let Some(rest) = trimmed.strip_prefix(tag) {
            let rest = rest.trim_start();
            if !rest.to_ascii_uppercase().starts_with("OK") {
                return Err(MailError::Imap(format!("FETCH {tag} failed: {trimmed}")));
            }
            break;
        }
        if let Some(len) = parse_imap_literal_len(trimmed) {
            let mut buf = vec![0u8; len];
            timeout(wait, reader.read_exact(&mut buf))
                .await
                .map_err(|_| MailError::Timeout)?
                .map_err(|err| MailError::Imap(err.to_string()))?;
            payload = buf;
            // Consume trailing ')' line closing FETCH response if present.
            let _ = read_imap_line(reader, wait).await?;
        }
    }
    if payload.is_empty() {
        return Err(MailError::Imap("empty IMAP FETCH literal".into()));
    }
    Ok(payload)
}

fn parse_imap_literal_len(line: &str) -> Option<usize> {
    let open = line.rfind('{')?;
    let close = line.rfind('}')?;
    if close <= open + 1 {
        return None;
    }
    line[open + 1..close].parse::<usize>().ok()
}

fn parse_search_ids(lines: &[String]) -> Vec<u32> {
    let mut ids = Vec::new();
    for line in lines {
        let upper = line.to_ascii_uppercase();
        if let Some(idx) = upper.find("SEARCH") {
            let tail = &line[idx + "SEARCH".len()..];
            for token in tail.split_whitespace() {
                if let Ok(num) = token.parse::<u32>() {
                    ids.push(num);
                }
            }
        }
    }
    ids
}

/// Proactive scheduled notification sink delivering via SMTP.
pub struct MailDeliverySink {
    sender: Arc<SmtpSender>,
}

impl MailDeliverySink {
    pub fn new(sender: Arc<SmtpSender>) -> Self {
        Self { sender }
    }
}

#[async_trait]
impl ProactiveDeliverySink for MailDeliverySink {
    async fn deliver(
        &self,
        _channel: &str,
        recipient: &str,
        body: Value,
        _idempotency_key: &str,
    ) -> Result<Value, String> {
        let subject = body
            .get("subject")
            .or_else(|| body.get("title"))
            .and_then(Value::as_str)
            .unwrap_or("Notification")
            .to_string();
        let text = body
            .get("body")
            .or_else(|| body.get("text"))
            .or_else(|| body.get("message"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .unwrap_or_else(|| body.to_string());
        let html = body.get("html").and_then(Value::as_bool).unwrap_or(false);
        let status = self
            .sender
            .send(&OutboundEmail {
                to: recipient.to_string(),
                subject,
                body: text,
                html,
            })
            .await
            .map_err(|err| err.to_string())?;
        Ok(json!({ "delivered": true, "smtp_response": status }))
    }
}

pub struct MailSendTool {
    sender: Arc<SmtpSender>,
}

impl MailSendTool {
    pub fn new(sender: Arc<SmtpSender>) -> Self {
        Self { sender }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MailSendArgs {
    to: String,
    subject: String,
    body: String,
    #[serde(default)]
    html: bool,
}

#[async_trait]
impl RuntimeTool for MailSendTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "mail_send".into(),
            description: "Send an outbound email message via the configured SMTP account.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "to": { "type": "string" },
                    "subject": { "type": "string" },
                    "body": { "type": "string" },
                    "html": { "type": "boolean" }
                },
                "required": ["to", "subject", "body"],
                "additionalProperties": false
            }),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::Mutating
    }

    async fn invoke(&self, _context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        let input: MailSendArgs = serde_json::from_value(args).map_err(|_| ToolError::Invalid)?;
        let resp = self
            .sender
            .send(&OutboundEmail {
                to: input.to,
                subject: input.subject,
                body: input.body,
                html: input.html,
            })
            .await
            .map_err(|err| ToolError::Execution(err.to_string()))?;
        Ok(ToolOutcome::value(json!({ "sent": true, "response": resp })))
    }
}

pub struct MailReadOtpTool {
    reader: Arc<ImapReader>,
}

impl MailReadOtpTool {
    pub fn new(reader: Arc<ImapReader>) -> Self {
        Self { reader }
    }
}

#[async_trait]
impl RuntimeTool for MailReadOtpTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "mail_latest_otp".into(),
            description: "Inspect recent mailbox messages and extract verification OTP codes.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "max_messages": { "type": "integer", "minimum": 1, "maximum": 20 }
                },
                "additionalProperties": false
            }),
        }
    }

    fn access(&self) -> ToolAccess {
        ToolAccess::ReadOnly
    }

    async fn invoke(&self, _context: &ToolContext, args: Value) -> Result<ToolOutcome, ToolError> {
        let limit = args
            .get("max_messages")
            .and_then(Value::as_u64)
            .unwrap_or(5)
            .clamp(1, 20) as usize;
        let messages = self
            .reader
            .fetch_recent(limit)
            .await
            .map_err(|err| ToolError::Execution(err.to_string()))?;
        serde_json::to_value(messages)
            .map(ToolOutcome::value)
            .map_err(|err| ToolError::Execution(err.to_string()))
    }
}
