use std::{sync::Arc, time::Duration};

use channel_mail::{
    ImapConfig, ImapReader, MailDeliverySink, MailTlsMode, SmtpConfig, SmtpSender,
    extract_verification_code,
};
use job_queue::ProactiveDeliverySink;
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use zeroize::Zeroizing;

async fn spawn_mock_smtp() -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind smtp");
    let port = listener.local_addr().expect("addr").port();
    let handle = tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut reader = BufReader::new(stream);
            let _ = reader
                .get_mut()
                .write_all(b"220 mock-smtp ESMTP ready\r\n")
                .await;
            let mut in_data = false;
            let mut line = String::new();
            loop {
                line.clear();
                let Ok(n) = reader.read_line(&mut line).await else {
                    break;
                };
                if n == 0 {
                    break;
                }
                let trimmed = line.trim_end_matches(['\r', '\n']);
                if in_data {
                    if trimmed == "." {
                        in_data = false;
                        let _ = reader.get_mut().write_all(b"250 2.0.0 queued\r\n").await;
                    }
                    continue;
                }
                let upper = trimmed.to_ascii_uppercase();
                if upper.starts_with("EHLO") || upper.starts_with("HELO") {
                    let _ = reader
                        .get_mut()
                        .write_all(b"250-mock-smtp\r\n250 SIZE 10485760\r\n")
                        .await;
                } else if upper.starts_with("MAIL FROM") || upper.starts_with("RCPT TO") {
                    let _ = reader.get_mut().write_all(b"250 OK\r\n").await;
                } else if upper == "DATA" {
                    in_data = true;
                    let _ = reader
                        .get_mut()
                        .write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n")
                        .await;
                } else if upper == "QUIT" {
                    let _ = reader.get_mut().write_all(b"221 Bye\r\n").await;
                    break;
                } else {
                    let _ = reader.get_mut().write_all(b"250 OK\r\n").await;
                }
            }
        }
    });
    (port, handle)
}

async fn spawn_mock_imap() -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind imap");
    let port = listener.local_addr().expect("addr").port();
    let raw_mime = concat!(
        "From: security@example.com\r\n",
        "To: alice@example.com\r\n",
        "Subject: Login confirmation\r\n",
        "Content-Type: text/plain; charset=utf-8\r\n",
        "\r\n",
        "Your one-time verification code is 492817. Do not share it.\r\n"
    );
    let handle = tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut reader = BufReader::new(stream);
            let _ = reader
                .get_mut()
                .write_all(b"* OK IMAP4rev1 mock ready\r\n")
                .await;
            let mut line = String::new();
            loop {
                line.clear();
                let Ok(n) = reader.read_line(&mut line).await else {
                    break;
                };
                if n == 0 {
                    break;
                }
                let trimmed = line.trim_end_matches(['\r', '\n']);
                let mut parts = trimmed.splitn(2, ' ');
                let tag = parts.next().unwrap_or("A000");
                let cmd = parts.next().unwrap_or("").to_ascii_uppercase();
                if cmd.starts_with("LOGIN") || cmd.starts_with("SELECT") {
                    let _ = reader
                        .get_mut()
                        .write_all(format!("{tag} OK completed\r\n").as_bytes())
                        .await;
                } else if cmd.starts_with("SEARCH") {
                    let _ = reader
                        .get_mut()
                        .write_all(format!("* SEARCH 1\r\n{tag} OK SEARCH completed\r\n").as_bytes())
                        .await;
                } else if cmd.starts_with("FETCH") {
                    let header = format!("* 1 FETCH (BODY[] {{{}}}\r\n", raw_mime.len());
                    let _ = reader.get_mut().write_all(header.as_bytes()).await;
                    let _ = reader.get_mut().write_all(raw_mime.as_bytes()).await;
                    let _ = reader
                        .get_mut()
                        .write_all(format!(")\r\n{tag} OK FETCH completed\r\n").as_bytes())
                        .await;
                } else if cmd.starts_with("LOGOUT") {
                    let _ = reader
                        .get_mut()
                        .write_all(format!("* BYE\r\n{tag} OK LOGOUT\r\n").as_bytes())
                        .await;
                    break;
                }
            }
        }
    });
    (port, handle)
}

#[tokio::test]
async fn mail_smtp_delivery_imap_fetch_and_otp_extraction()
-> Result<(), Box<dyn std::error::Error>> {
    let (smtp_port, smtp_srv) = spawn_mock_smtp().await;
    let (imap_port, imap_srv) = spawn_mock_imap().await;

    let sender = Arc::new(SmtpSender::new(SmtpConfig {
        host: "127.0.0.1".into(),
        port: smtp_port,
        from: "agent@example.com".into(),
        username: None,
        password: None,
        tls: MailTlsMode::Plaintext,
        timeout: Duration::from_secs(5),
    }));
    let sink = MailDeliverySink::new(sender);
    let sent = sink
        .deliver(
            "mail",
            "alice@example.com",
            json!({ "subject": "Digest", "body": "Ready" }),
            "mail-idemp-1",
        )
        .await?;
    assert_eq!(sent["delivered"], json!(true));

    let reader = ImapReader::new(ImapConfig {
        host: "127.0.0.1".into(),
        port: imap_port,
        username: "alice".into(),
        password: Zeroizing::new("pass".into()),
        mailbox: "INBOX".into(),
        timeout: Duration::from_secs(5),
    });
    let messages = reader.fetch_recent(5).await?;
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].verification_code.as_deref(), Some("492817"));
    assert_eq!(
        extract_verification_code("验证码", "您的登录验证码为 739104，5分钟内有效").as_deref(),
        Some("739104")
    );

    smtp_srv.abort();
    imap_srv.abort();
    Ok(())
}
