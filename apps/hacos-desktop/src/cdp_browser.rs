//! Controlled Chromium/Chrome CDP supervisor, page automation client, and human-takeover state.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Result, anyhow};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

const MAX_LOG_ENTRIES: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutomationMode {
    AgentDriven,
    HumanTakeover,
    Paused,
}

impl AutomationMode {
    pub fn allows_agent_mutation(self) -> bool {
        matches!(self, Self::AgentDriven)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CdpTabInfo {
    pub id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub url: String,
    #[serde(default, rename = "type")]
    pub target_type: String,
    #[serde(default, rename = "webSocketDebuggerUrl")]
    pub web_socket_debugger_url: Option<String>,
}

pub fn persist_browser_profile_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("browser").join("persist-hacos-browser")
}

pub fn discover_chromium_binary() -> Option<PathBuf> {
    let candidates: &[&str] = if cfg!(target_os = "macos") {
        &[
            "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
            "/Applications/Chromium.app/Contents/MacOS/Chromium",
            "/Applications/Brave Browser.app/Contents/MacOS/Brave Browser",
            "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
        ]
    } else if cfg!(target_os = "windows") {
        &[
            "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
            "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe",
        ]
    } else {
        &[
            "/usr/bin/google-chrome",
            "/usr/bin/chromium",
            "/usr/bin/chromium-browser",
            "/snap/bin/chromium",
        ]
    };
    candidates.iter().map(PathBuf::from).find(|p| p.exists())
}

pub struct ManagedBrowserProcess {
    pub child: Child,
    pub cdp_port: u16,
    pub user_data_dir: PathBuf,
}

impl ManagedBrowserProcess {
    pub fn spawn(binary: &Path, data_dir: &Path, cdp_port: u16, headless: bool) -> Result<Self> {
        let user_data_dir = persist_browser_profile_dir(data_dir);
        std::fs::create_dir_all(&user_data_dir)?;
        let mut cmd = Command::new(binary);
        cmd.arg(format!("--remote-debugging-port={cdp_port}"))
            .arg(format!("--user-data-dir={}", user_data_dir.display()))
            .arg("--no-first-run")
            .arg("--no-default-browser-check")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if headless {
            cmd.arg("--headless=new");
        }
        let child = cmd.spawn()?;
        Ok(Self {
            child,
            cdp_port,
            user_data_dir,
        })
    }
}

impl Drop for ManagedBrowserProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Debug, Clone)]
pub struct CdpBrowserClient {
    base_url: String,
    http: reqwest::Client,
    pub mode: AutomationMode,
}

impl CdpBrowserClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
            mode: AutomationMode::AgentDriven,
        }
    }

    pub fn set_mode(&mut self, mode: AutomationMode) {
        self.mode = mode;
    }

    pub async fn list_tabs(&self) -> Result<Vec<CdpTabInfo>> {
        let resp = self
            .http
            .get(format!("{}/json/list", self.base_url))
            .send()
            .await?
            .error_for_status()?;
        Ok(resp.json().await?)
    }

    pub async fn new_tab(&self, url: &str) -> Result<CdpTabInfo> {
        if !self.mode.allows_agent_mutation() {
            return Err(anyhow!(
                "browser automation paused/under human takeover ({:?})",
                self.mode
            ));
        }
        let resp = self
            .http
            .put(format!("{}/json/new?{}", self.base_url, url))
            .send()
            .await?
            .error_for_status()?;
        Ok(resp.json().await?)
    }

    pub async fn close_tab(&self, target_id: &str) -> Result<()> {
        if !self.mode.allows_agent_mutation() {
            return Err(anyhow!(
                "browser automation paused/under human takeover ({:?})",
                self.mode
            ));
        }
        let _ = self
            .http
            .get(format!("{}/json/close/{target_id}", self.base_url))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}

pub struct CdpPageSession {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    next_id: AtomicU64,
    pub mode: AutomationMode,
    pub console_logs: VecDeque<Value>,
    pub network_events: VecDeque<Value>,
}

impl CdpPageSession {
    pub async fn connect(ws_url: &str, mode: AutomationMode) -> Result<Self> {
        let (ws, _) = connect_async(ws_url).await?;
        Ok(Self {
            ws,
            next_id: AtomicU64::new(1),
            mode,
            console_logs: VecDeque::with_capacity(64),
            network_events: VecDeque::with_capacity(64),
        })
    }

    pub fn set_mode(&mut self, mode: AutomationMode) {
        self.mode = mode;
    }

    pub async fn send_command(&mut self, method: &str, params: Value) -> Result<Value> {
        let is_mutating = !matches!(
            method,
            "Page.captureScreenshot" | "Runtime.evaluate" | "DOM.getDocument"
        );
        if is_mutating && !self.mode.allows_agent_mutation() {
            return Err(anyhow!(
                "blocked mutating CDP command `{method}` in mode {:?}",
                self.mode
            ));
        }

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let msg = json!({ "id": id, "method": method, "params": params });
        self.ws.send(Message::Text(msg.to_string().into())).await?;

        while let Some(frame) = self.ws.next().await {
            let msg = frame?;
            let Message::Text(txt) = msg else {
                continue;
            };
            let val: Value = serde_json::from_str(&txt)?;
            if val.get("id").and_then(Value::as_u64) == Some(id) {
                if let Some(err) = val.get("error") {
                    return Err(anyhow!("CDP error: {err}"));
                }
                return Ok(val.get("result").cloned().unwrap_or(Value::Null));
            }
            if let Some(ev_method) = val.get("method").and_then(Value::as_str) {
                if ev_method.starts_with("Runtime.console") || ev_method.starts_with("Log.") {
                    if self.console_logs.len() >= MAX_LOG_ENTRIES {
                        let _ = self.console_logs.pop_front();
                    }
                    self.console_logs.push_back(val);
                } else if ev_method.starts_with("Network.") {
                    if self.network_events.len() >= MAX_LOG_ENTRIES {
                        let _ = self.network_events.pop_front();
                    }
                    self.network_events.push_back(val);
                }
            }
        }
        Err(anyhow!("CDP WebSocket closed before response for {method}"))
    }

    pub async fn navigate(&mut self, url: &str) -> Result<Value> {
        self.send_command("Page.navigate", json!({ "url": url }))
            .await
    }

    pub async fn evaluate(&mut self, expression: &str) -> Result<Value> {
        self.send_command(
            "Runtime.evaluate",
            json!({ "expression": expression, "returnByValue": true }),
        )
        .await
    }

    pub async fn capture_screenshot(&mut self) -> Result<String> {
        let res = self
            .send_command("Page.captureScreenshot", json!({ "format": "png" }))
            .await?;
        Ok(res["data"].as_str().unwrap_or("").to_string())
    }

    pub async fn click_xy(&mut self, x: f64, y: f64) -> Result<()> {
        for kind in ["mousePressed", "mouseReleased"] {
            let _ = self
                .send_command(
                    "Input.dispatchMouseEvent",
                    json!({ "type": kind, "x": x, "y": y, "button": "left", "clickCount": 1 }),
                )
                .await?;
        }
        Ok(())
    }

    pub async fn type_text(&mut self, text: &str) -> Result<()> {
        let _ = self
            .send_command("Input.insertText", json!({ "text": text }))
            .await?;
        Ok(())
    }
}
