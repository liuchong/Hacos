use std::fmt::Write as _;

/// Self-describing HTTP operation metadata for GEPO 0.2.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApiPair {
    pub path: String,
    pub title: String,
    pub summary: String,
    pub content_type: String,
    pub request: String,
    pub success: String,
    pub failure: String,
    pub effect: String,
    pub retry: String,
}

impl ApiPair {
    /// Creates an operation descriptor initialized with safe GEPO defaults.
    pub fn new(path: impl Into<String>, title: impl Into<String>) -> Self {
        let title = title.into();
        let summary = if title.ends_with('.') {
            title.clone()
        } else {
            format!("{title}.")
        };
        Self {
            path: path.into(),
            title,
            summary,
            content_type: "application/json".to_owned(),
            request: "See method usage details.".to_owned(),
            success: "`200 application/json` response object.".to_owned(),
            failure: "`4xx` or `5xx` error response.".to_owned(),
            effect: "Executes operation.".to_owned(),
            retry: "Do not automatically retry POST on transport uncertainty.".to_owned(),
        }
    }

    /// Sets the concise one-line summary shown in directory listings and usage docs.
    pub fn summary(mut self, summary: impl Into<String>) -> Self {
        self.summary = summary.into();
        self
    }

    /// Sets the expected POST request content type.
    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = content_type.into();
        self
    }

    /// Documents the request payload format.
    pub fn request(mut self, request: impl Into<String>) -> Self {
        self.request = request.into();
        self
    }

    /// Documents the success response payload.
    pub fn success(mut self, success: impl Into<String>) -> Self {
        self.success = success.into();
        self
    }

    /// Documents failure status codes and meanings.
    pub fn failure(mut self, failure: impl Into<String>) -> Self {
        self.failure = failure.into();
        self
    }

    /// Documents side effects and idempotency semantics.
    pub fn effect(mut self, effect: impl Into<String>) -> Self {
        self.effect = effect.into();
        self
    }

    /// Documents retry guidance.
    pub fn retry(mut self, retry: impl Into<String>) -> Self {
        self.retry = retry.into();
        self
    }

    /// Renders the GEPO 0.2 Markdown usage document for `GET /<op>`.
    pub fn usage_markdown(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "# {}\n", self.title);
        let _ = writeln!(out, "GEPO 0.2.\n");
        let _ = writeln!(out, "{}\n", self.summary);
        let _ = writeln!(
            out,
            "- GET on this path returns current usage (this document)."
        );
        let _ = writeln!(
            out,
            "- Invoke via POST `{}` with `Content-Type: {}`.\n",
            self.path, self.content_type
        );
        let _ = writeln!(out, "## Request\n\n{}\n", self.request);
        let _ = writeln!(out, "## Success\n\n{}\n", self.success);
        let _ = writeln!(out, "## Failure\n\n{}\n", self.failure);
        let _ = writeln!(out, "## Effect\n\n{}\n", self.effect);
        let _ = writeln!(out, "## Retry\n\n{}", self.retry);
        out
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeKind {
    Operation,
    Directory,
    Both,
}

impl NodeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Operation => "operation",
            Self::Directory => "directory",
            Self::Both => "operation and directory",
        }
    }
}

pub fn parent_path(path: &str) -> Option<String> {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    match trimmed.rfind('/') {
        Some(0) => Some("/".to_owned()),
        Some(index) => Some(trimmed[..index].to_owned()),
        None => None,
    }
}

pub fn directory_paths(operations: &[ApiPair]) -> Vec<String> {
    let mut directories: Vec<String> = Vec::new();
    for operation in operations {
        let mut current = parent_path(&operation.path);
        while let Some(path) = current {
            if !directories.contains(&path) {
                directories.push(path.clone());
            }
            current = parent_path(&path);
        }
    }
    directories.sort();
    directories
}

pub fn child_paths(operations: &[ApiPair], path: &str) -> Vec<String> {
    let mut children: Vec<String> = operations
        .iter()
        .map(|operation| operation.path.clone())
        .chain(directory_paths(operations))
        .filter(|child| parent_path(child).as_deref() == Some(path))
        .collect();
    children.sort();
    children.dedup();
    children
}

pub fn node_kind(operations: &[ApiPair], path: &str) -> Option<NodeKind> {
    let operation = operations.iter().any(|entry| entry.path == path);
    let directory = !child_paths(operations, path).is_empty();
    match (operation, directory) {
        (true, true) => Some(NodeKind::Both),
        (true, false) => Some(NodeKind::Operation),
        (false, true) => Some(NodeKind::Directory),
        (false, false) => None,
    }
}

/// Renders the GEPO 0.2 directory or operation index at `path` (`/` or `/<dir>`).
pub fn path_index_markdown(
    service_title: &str,
    operations: &[ApiPair],
    path: &str,
) -> Option<String> {
    let kind =
        node_kind(operations, path).or_else(|| (path == "/").then_some(NodeKind::Directory))?;
    let mut output = String::new();
    let _ = writeln!(output, "# {service_title}\n");
    let _ = writeln!(output, "GEPO 0.2. Index of `{path}`\n");
    let _ = writeln!(output, "Path: `{path}`");
    if let Some(parent) = parent_path(path) {
        let _ = writeln!(output, "Parent: `{parent}`");
    }
    let _ = writeln!(output, "Kind: {}", kind.as_str());
    if let Some(operation) = operations.iter().find(|entry| entry.path == path) {
        output.push_str("\n## Usage\n\n");
        output.push_str(&operation.usage_markdown());
    }
    let children = child_paths(operations, path);
    if children.is_empty() {
        output.push_str("\nNo visible operations. The visible capability set is empty.\n");
        return Some(output);
    }
    output.push_str("\n## Children\n\n");
    for child in children {
        output.push_str(&child_line(operations, &child));
        output.push('\n');
    }
    Some(output)
}

fn child_line(operations: &[ApiPair], path: &str) -> String {
    let kind = node_kind(operations, path).unwrap_or(NodeKind::Directory);
    match operations.iter().find(|entry| entry.path == path) {
        Some(operation) => format!("- `{path}` - {} ({})", operation.summary, kind.as_str()),
        None => format!("- `{path}` ({})", kind.as_str()),
    }
}

/// Renders the GEPO 0.2 root discovery document for `GET /?.gepo` and `GET /.well-known/gepo`.
pub fn discovery_markdown(service_title: &str, operations: &[ApiPair]) -> String {
    path_index_markdown(service_title, operations, "/")
        .unwrap_or_else(|| format!("# {service_title}\n\nGEPO 0.2. Index of `/`.\n"))
}
