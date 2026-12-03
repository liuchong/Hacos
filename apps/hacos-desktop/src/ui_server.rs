//! Embedded loopback static asset server for bundled Hacos Eliscript UI (`ui/dist`).

use std::convert::Infallible;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use http::{HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// Locates a bundled static UI directory containing `index.html`.
///
/// Search priority:
/// 1. Explicit `--ui-dir` / `HACOS_UI_DIR`
/// 2. macOS `.app` bundle resources: `<exe_dir>/../Resources/ui`
/// 3. Sibling `ui/` next to the desktop binary
/// 4. Local workspace build output: `./ui/dist`
pub fn find_bundled_ui_dir(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(dir) = explicit
        && dir.join("index.html").is_file()
    {
        return Some(dir.to_path_buf());
    }

    if let Ok(exe) = std::env::current_exe()
        && let Some(exe_dir) = exe.parent()
    {
        let macos_resources = exe_dir.join("../Resources/ui");
        if macos_resources.join("index.html").is_file() {
            return Some(macos_resources);
        }
        let sibling_ui = exe_dir.join("ui");
        if sibling_ui.join("index.html").is_file() {
            return Some(sibling_ui);
        }
    }

    let dev_dist = PathBuf::from("ui/dist");
    if dev_dist.join("index.html").is_file() {
        return Some(dev_dist);
    }

    None
}

/// Loopback HTTP server serving bundled UI static assets directly inside `hacos-desktop`.
pub struct EmbeddedUiServer {
    url: String,
    root_dir: PathBuf,
    task: JoinHandle<()>,
}

impl EmbeddedUiServer {
    pub async fn start(root_dir: PathBuf) -> Result<Self> {
        let canonical_root = std::fs::canonicalize(&root_dir)
            .with_context(|| format!("failed canonicalizing UI directory {}", root_dir.display()))?;
        if !canonical_root.join("index.html").is_file() {
            anyhow::bail!(
                "bundled UI directory missing index.html: {}",
                canonical_root.display()
            );
        }

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .context("failed binding embedded UI server on 127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let url = format!("http://127.0.0.1:{}", addr.port());
        let shared_root = Arc::new(canonical_root.clone());

        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let root = Arc::clone(&shared_root);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let root = Arc::clone(&root);
                        async move { Ok::<_, Infallible>(serve_static_request(&root, req)) }
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });

        Ok(Self {
            url,
            root_dir: canonical_root,
            task,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }
}

impl Drop for EmbeddedUiServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn serve_static_request(root: &Path, req: Request<Incoming>) -> Response<Full<Bytes>> {
    if req.method() != Method::GET && req.method() != Method::HEAD {
        return text_response(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
    }

    let raw_path = req.uri().path();
    let trimmed = raw_path.trim_start_matches('/');
    let rel = if trimmed.is_empty() { "index.html" } else { trimmed };

    let mut clean_rel = PathBuf::new();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(seg) => clean_rel.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return text_response(StatusCode::FORBIDDEN, "Forbidden");
            }
        }
    }

    let candidate = root.join(&clean_rel);
    let target = if let Ok(canon) = std::fs::canonicalize(&candidate)
        && canon.starts_with(root)
        && canon.is_file()
    {
        canon
    } else if !rel.starts_with("_assets/") && clean_rel.extension().is_none() {
        root.join("index.html")
    } else {
        return text_response(StatusCode::NOT_FOUND, "Not Found");
    };

    let Ok(bytes) = std::fs::read(&target) else {
        return text_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed Reading Asset");
    };

    let mime = mime_for_path(&target);
    let body = if req.method() == Method::HEAD {
        Bytes::new()
    } else {
        Bytes::from(bytes)
    };

    let mut resp = Response::new(Full::new(body));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp
}

fn text_response(status: StatusCode, msg: &'static str) -> Response<Full<Bytes>> {
    let mut resp = Response::new(Full::new(Bytes::from_static(msg.as_bytes())));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

fn mime_for_path(path: &Path) -> &'static str {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "webmanifest" => "application/manifest+json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "wasm" => "application/wasm",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "ttf" => "font/ttf",
        "txt" | "md" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}
