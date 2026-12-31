//! Model Context Protocol (MCP) client for servers the user configures in
//! `mcp.toml` beside `config.toml`.
//!
//! Each enabled server runs over stdio (`command`, `args`, `env`, `cwd`) or
//! streamable HTTP (`url`, `headers`). At each session start River Pilot
//! connects to the configured servers, lists their tools, and publishes them
//! as ordinary host tools named `mcp__<server>__<tool>`. A call goes back to
//! its server as `tools/call`. MCP tools are offered only to ordinary owner
//! threads, run under `Class::External` approval, and never to external-team,
//! published or memory-agent sessions.
//!
//! The connection state lives in [`crate::app::State::mcp`]. A session's
//! [`crate::config::Mcp::revision`] is part of its `TurnShape`, so editing
//! `mcp.toml` starts a fresh session at each thread's next turn.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    process::Stdio,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use parking_lot::{Mutex, RwLock};
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderName, HeaderValue};
use river_pilot_harness::environment::{GroupChild, Grouped, Leftovers};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::ChildStdin,
    sync::{Mutex as AsyncMutex, oneshot},
};
use tracing::{debug, warn};

use crate::{app::Core, config::Mcp as Settings, config::McpServer};

/// Prefix of every published MCP tool name. Names of built-in River Pilot
/// tools never start with it.
pub const TOOL_PREFIX: &str = "mcp__";
/// Protocol revision this client asks for in `initialize`; a server may
/// answer with another one it supports, which HTTP requests then send back.
const PROTOCOL_VERSION: &str = "2025-06-18";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const CALL_TIMEOUT: Duration = Duration::from_secs(600);
const LIST_PAGES: usize = 100;
const MAX_REPLY_BYTES: usize = 16 * 1024 * 1024;
/// Longest published name, matching the common provider limit.
const MAX_TOOL_NAME: usize = 64;

type ToolsChanged = Arc<dyn Fn() + Send + Sync>;

/// The connected MCP servers and their published tools, kept per host.
#[derive(Default, Clone)]
pub struct Mcp {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    snapshot: RwLock<Arc<Snapshot>>,
    syncing: AsyncMutex<()>,
    /// Bumped when a live server changes the tools it publishes (a
    /// `notifications/tools/list_changed` notification or a reconnect), so a
    /// thread's next turn starts a session that lists them.
    generation: AtomicU64,
}

#[derive(Default)]
struct Snapshot {
    config: Settings,
    /// Connected servers by name, in a stable order so collision-suffixed
    /// published names stay stable across refreshes.
    servers: BTreeMap<String, Connected>,
    /// Targets by published tool name.
    tools: HashMap<String, Published>,
    specs: Vec<river_pilot_harness::Spec>,
    /// A server failed to connect in the last sync; the next sync retries
    /// even when the configuration is unchanged.
    failed: bool,
}

struct Connected {
    server: McpServer,
    client: Arc<Client>,
    listed: Vec<Value>,
}

impl Clone for Connected {
    fn clone(&self) -> Self {
        Self {
            server: self.server.clone(),
            client: self.client.clone(),
            listed: self.listed.clone(),
        }
    }
}

#[derive(Clone)]
struct Published {
    server: String,
    client: Arc<Client>,
    /// The tool name the server knows it by.
    tool: String,
}

impl Mcp {
    /// Refreshes connections and tool lists for `settings`, reusing live
    /// connections while the configuration is unchanged and the last sync
    /// connected every server.
    pub async fn ensure(&self, settings: &Settings) {
        if self.current(settings) {
            return;
        }
        let _guard = self.inner.syncing.lock().await;
        if self.current(settings) {
            return;
        }
        let previous = self.inner.snapshot.read().clone();
        let snapshot = connect(settings, &self.inner).await;
        if previous.failed && !snapshot.failed {
            self.inner.generation.fetch_add(1, Ordering::SeqCst);
        }
        *self.inner.snapshot.write() = Arc::new(snapshot);
    }

    fn current(&self, settings: &Settings) -> bool {
        let snapshot = self.inner.snapshot.read();
        snapshot.config == *settings && !snapshot.failed
    }

    /// Tool specs to offer the model, as published by the last sync.
    pub fn specs(&self) -> Vec<river_pilot_harness::Spec> {
        self.inner.snapshot.read().specs.clone()
    }

    /// Whether live tool-list changes since this daemon started should start
    /// a new session at the next turn.
    pub fn generation(&self) -> u64 {
        self.inner.generation.load(Ordering::SeqCst)
    }

    /// The target for a published tool name, if it came from a connected
    /// server.
    fn target(&self, name: &str) -> Option<Published> {
        self.inner.snapshot.read().tools.get(name).cloned()
    }

    /// Reconnects one server after its connection failed or it announced a
    /// tool-list change, replacing its published tools and bumping the
    /// generation when its list differs. Returns whether the server is
    /// connected again.
    async fn refresh_server(&self, name: &str) -> bool {
        let _guard = self.inner.syncing.lock().await;
        let snapshot = self.inner.snapshot.read().clone();
        let Some(connected) = snapshot.servers.get(name) else {
            return false;
        };
        let server = connected.server.clone();
        let callback = changed_callback(&self.inner, name.to_owned());
        let result =
            tokio::time::timeout(CONNECT_TIMEOUT, connect_one(&server, Some(callback))).await;
        let (client, listed) = match result {
            Ok(Ok(connected)) => connected,
            Ok(Err(error)) => {
                warn!(server = name, error = %format!("{error:#}"), "reconnecting MCP server failed");
                return false;
            }
            Err(_) => {
                warn!(server = name, "reconnecting MCP server timed out");
                return false;
            }
        };
        let current = self.inner.snapshot.read().clone();
        let old_specs = specs_signature(&current.specs);
        let mut next = Snapshot {
            config: current.config.clone(),
            servers: current.servers.clone(),
            tools: HashMap::new(),
            specs: Vec::new(),
            failed: current.failed,
        };
        next.servers.insert(
            name.to_owned(),
            Connected {
                server,
                client: Arc::new(client),
                listed,
            },
        );
        publish(&mut next);
        let changed = specs_signature(&next.specs) != old_specs;
        *self.inner.snapshot.write() = Arc::new(next);
        if changed {
            self.inner.generation.fetch_add(1, Ordering::SeqCst);
        }
        true
    }
}

fn specs_signature(specs: &[river_pilot_harness::Spec]) -> Vec<(String, String, Value)> {
    specs
        .iter()
        .map(|spec| {
            (
                spec.name.clone(),
                spec.description.clone(),
                spec.parameters.clone(),
            )
        })
        .collect()
}

fn changed_callback(inner: &Arc<Inner>, server: String) -> ToolsChanged {
    let weak: Weak<Inner> = Arc::downgrade(inner);
    Arc::new(move || {
        let weak = weak.clone();
        let server = server.clone();
        tokio::spawn(async move {
            let Some(inner) = weak.upgrade() else {
                return;
            };
            Mcp { inner }.refresh_server(&server).await;
        });
    })
}

/// Rebuilds a snapshot's tools and specs from its connected servers.
fn publish(snapshot: &mut Snapshot) {
    let mut used_names = HashSet::new();
    let mut specs = Vec::new();
    let mut tools = HashMap::new();
    for (name, connected) in &snapshot.servers {
        for tool in &connected.listed {
            let Some(tool_name) = tool
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
            else {
                warn!(server = %name, "MCP tool without a name skipped");
                continue;
            };
            let published = published_name(name, &tool_name, &used_names);
            used_names.insert(published.clone());
            let description = tool
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("");
            let description = format!("[MCP server {name}] {description}")
                .trim()
                .to_owned();
            specs.push(river_pilot_harness::Spec {
                name: published.clone(),
                description,
                parameters: input_schema(tool),
                class: river_pilot_harness::Class::External,
            });
            tools.insert(
                published,
                Published {
                    server: name.clone(),
                    client: connected.client.clone(),
                    tool: tool_name,
                },
            );
        }
    }
    snapshot.specs = specs;
    snapshot.tools = tools;
}

/// Prepares MCP tools before a session reads the host's tool specs.
pub async fn prepare(core: &Core) {
    let settings = core.state.config.lock().mcp.clone();
    core.state.mcp.ensure(&settings).await;
}

/// Tool specs the model may see on this host, from the last sync.
pub fn specs(core: &Core) -> Vec<river_pilot_harness::Spec> {
    core.state.mcp.specs()
}

/// Runs an MCP tool call, or `None` when `name` is not an MCP tool name.
/// A name under [`TOOL_PREFIX`] that no connected server published is an
/// error naming the problem.
pub async fn call(core: &Core, name: &str, arguments: Value) -> Option<Result<Value>> {
    if !name.starts_with(TOOL_PREFIX) {
        return None;
    }
    let Some(target) = core.state.mcp.target(name) else {
        return Some(Err(anyhow!(
            "MCP tool {name} is not available; check mcp.toml and send a new message after the server connects"
        )));
    };
    let result = call_tool(&target, name, arguments.clone()).await;
    if result.is_ok() || !transport_failure(&result) {
        return Some(result);
    }
    // The server's connection went away mid-call: reconnect it and retry the
    // call once, so a restarted local server or an expired HTTP session does
    // not fail the thread's tool call.
    if core.state.mcp.refresh_server(&target.server).await
        && let Some(retarget) = core.state.mcp.target(name)
    {
        return Some(call_tool(&retarget, name, arguments).await);
    }
    Some(result)
}

fn transport_failure(result: &Result<Value>) -> bool {
    let Err(error) = result else {
        return false;
    };
    let text = format!("{error:#}").to_ascii_lowercase();
    if !text.starts_with("mcp tool ") {
        return false;
    }
    [
        "closed its connection",
        "did not answer",
        "sending to mcp server",
        "reading mcp reply",
        "decoding mcp reply",
        "reading mcp event stream",
        "closed its stream",
        "connection refused",
        "connection reset",
        "broken pipe",
        "failed:",
    ]
    .iter()
    .any(|needle| text.contains(*needle))
}

async fn call_tool(target: &Published, name: &str, arguments: Value) -> Result<Value> {
    let result = target
        .client
        .request(
            "tools/call",
            json!({"name": target.tool, "arguments": arguments}),
        )
        .await
        .map_err(|error| anyhow!("MCP tool {name} failed: {error:#}"))?;
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let text = render_content(&result);
    if is_error {
        bail!("{text}");
    }
    let mut out = json!({"content": text});
    if let Some(structured) = result.get("structuredContent") {
        out["structuredContent"] = structured.clone();
    }
    Ok(out)
}

/// Plain text a `tools/call` result carries, with non-text content named
/// rather than pasted.
fn render_content(result: &Value) -> String {
    let Some(items) = result.get("content").and_then(Value::as_array) else {
        if let Some(structured) = result.get("structuredContent") {
            return structured.to_string();
        }
        return result.to_string();
    };
    let mut parts = Vec::with_capacity(items.len());
    for item in items {
        match item.get("type").and_then(Value::as_str) {
            Some("text") => {
                parts.push(
                    item.get("text")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                );
            }
            Some("image") => parts.push(format!(
                "[image: {}]",
                item.get("mimeType")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown type")
            )),
            Some("audio") => parts.push(format!(
                "[audio: {}]",
                item.get("mimeType")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown type")
            )),
            Some("resource") => {
                let resource = item.get("resource").cloned().unwrap_or(Value::Null);
                if let Some(text) = resource.get("text").and_then(Value::as_str) {
                    parts.push(text.to_owned());
                } else if let Some(uri) = resource.get("uri").and_then(Value::as_str) {
                    parts.push(format!("[resource: {uri}]"));
                } else {
                    parts.push(resource.to_string());
                }
            }
            Some("resource_link") => {
                let uri = item.get("uri").and_then(Value::as_str).unwrap_or("");
                let name = item.get("name").and_then(Value::as_str).unwrap_or("");
                parts.push(format!("[resource link: {name} {uri}]").trim().to_owned());
            }
            _ => parts.push(item.to_string()),
        }
    }
    if parts.is_empty() {
        result.to_string()
    } else {
        parts.join("\n")
    }
}

/// Connects every enabled server and lists its tools, all at once so one
/// hanging server does not add its timeout to every other one. A server that
/// fails is left out and logged; the rest still publish their tools.
async fn connect(settings: &Settings, inner: &Arc<Inner>) -> Snapshot {
    let mut snapshot = Snapshot {
        config: settings.clone(),
        ..Snapshot::default()
    };
    let mut seen_servers = HashSet::new();
    let mut servers: Vec<McpServer> = Vec::new();
    for server in &settings.servers {
        if !server.enabled {
            continue;
        }
        let name = server.name.trim();
        if name.is_empty() {
            warn!("an MCP server has no name; skipped");
            snapshot.failed = true;
            continue;
        }
        if !seen_servers.insert(name.to_owned()) {
            warn!(server = name, "duplicate MCP server name; skipped");
            snapshot.failed = true;
            continue;
        }
        servers.push(server.clone());
    }
    let outcomes = futures_util::future::join_all(servers.into_iter().map(|server| {
        let inner = inner.clone();
        async move {
            let name = server.name.trim().to_owned();
            let callback = changed_callback(&inner, name.clone());
            match tokio::time::timeout(CONNECT_TIMEOUT, connect_one(&server, Some(callback))).await
            {
                Ok(Ok((client, listed))) => Ok((name, server, client, listed)),
                Ok(Err(error)) => Err((name, format!("{error:#}"))),
                Err(_) => Err((
                    name,
                    format!("timed out after {}s", CONNECT_TIMEOUT.as_secs()),
                )),
            }
        }
    }))
    .await;
    for outcome in outcomes {
        let (name, server, client, listed) = match outcome {
            Ok(connected) => connected,
            Err((name, error)) => {
                warn!(server = %name, %error, "could not connect MCP server");
                snapshot.failed = true;
                continue;
            }
        };
        snapshot.servers.insert(
            name,
            Connected {
                server,
                client: Arc::new(client),
                listed,
            },
        );
    }
    publish(&mut snapshot);
    snapshot
}

fn input_schema(tool: &Value) -> Value {
    let mut schema = match tool.get("inputSchema") {
        Some(Value::Object(map)) => Value::Object(map.clone()),
        _ => json!({}),
    };
    if schema.get("type").is_none() {
        schema["type"] = json!("object");
    }
    if schema.get("properties").is_none() {
        schema["properties"] = json!({});
    }
    schema
}

/// The published name for a server's tool: `mcp__<server>__<tool>`, cut to
/// the provider limit with a stable hash suffix when too long or already
/// taken by another pair that sanitizes the same way.
fn published_name(server: &str, tool: &str, used: &HashSet<String>) -> String {
    let base = format!("{TOOL_PREFIX}{}__{}", slug(server), slug(tool));
    let with_hash = |seed: &str| -> String {
        let suffix = format!("_{:08x}", stable_hash(seed) as u32);
        let room = MAX_TOOL_NAME.saturating_sub(suffix.len());
        let mut name: String = base.chars().take(room).collect();
        name.push_str(&suffix);
        name
    };
    let mut candidate = if base.chars().count() <= MAX_TOOL_NAME {
        base.clone()
    } else {
        with_hash(&format!("{server}\0{tool}"))
    };
    if used.contains(&candidate) {
        candidate = with_hash(&format!("{server}\0{tool}"));
    }
    let mut salt = 0u32;
    while used.contains(&candidate) {
        salt += 1;
        candidate = with_hash(&format!("{server}\0{tool}\0{salt}"));
    }
    candidate
}

fn slug(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        out.push('_');
    }
    out
}

fn stable_hash(text: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// One live connection to an MCP server.
enum Client {
    Stdio(Arc<StdioClient>),
    Http(Arc<HttpClient>),
}

impl Client {
    async fn request(&self, method: &str, params: Value) -> Result<Value> {
        match self {
            Self::Stdio(client) => client.request(method, params).await,
            Self::Http(client) => client.request(method, params).await,
        }
    }

    async fn notify(&self, method: &str, params: Option<Value>) -> Result<()> {
        match self {
            Self::Stdio(client) => client.notify(method, params).await,
            Self::Http(client) => client.notify(method, params).await,
        }
    }

    fn set_protocol(&self, version: Option<String>) {
        if let Self::Http(client) = self {
            *client.protocol.lock() = version;
        }
    }
}

/// Connects one server over its transport, runs the MCP handshake, and lists
/// its tools.
async fn connect_one(
    server: &McpServer,
    changed: Option<ToolsChanged>,
) -> Result<(Client, Vec<Value>)> {
    let client = match (&server.command, &server.url) {
        (Some(command), None) => {
            if command.trim().is_empty() {
                bail!("command is empty");
            }
            Client::Stdio(Arc::new(
                StdioClient::spawn(server, command, changed).await?,
            ))
        }
        (None, Some(url)) => {
            if url.trim().is_empty() {
                bail!("url is empty");
            }
            Client::Http(Arc::new(HttpClient::new(server, url, changed)?))
        }
        (Some(_), Some(_)) => bail!("set either command or url, not both"),
        (None, None) => bail!("needs a command (stdio) or a url (streamable HTTP)"),
    };
    let initialize = client
        .request(
            "initialize",
            json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "river-pilot", "version": env!("CARGO_PKG_VERSION")},
            }),
        )
        .await
        .context("initialize failed")?;
    client.set_protocol(
        initialize
            .get("protocolVersion")
            .and_then(Value::as_str)
            .map(str::to_owned),
    );
    client
        .notify("notifications/initialized", None)
        .await
        .context("initialized notification failed")?;
    let tools = list_tools(&client).await.context("tools/list failed")?;
    Ok((client, tools))
}

async fn list_tools(client: &Client) -> Result<Vec<Value>> {
    let mut tools = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..LIST_PAGES {
        let params = match &cursor {
            Some(cursor) => json!({"cursor": cursor}),
            None => json!({}),
        };
        let result = client.request("tools/list", params).await?;
        if let Some(list) = result.get("tools").and_then(Value::as_array) {
            tools.extend(list.iter().cloned());
        }
        match result
            .get("nextCursor")
            .and_then(Value::as_str)
            .filter(|cursor| !cursor.is_empty())
        {
            Some(next) => cursor = Some(next.to_owned()),
            None => return Ok(tools),
        }
    }
    bail!("tools/list returned more than {LIST_PAGES} pages");
}

type Reply = std::result::Result<Value, String>;

struct StdioInner {
    name: String,
    stdin: AsyncMutex<Option<ChildStdin>>,
    pending: Mutex<HashMap<u64, oneshot::Sender<Reply>>>,
    changed: Option<ToolsChanged>,
    closed: AtomicBool,
}

struct StdioClient {
    inner: Arc<StdioInner>,
    next_id: AtomicU64,
    /// Held so dropping the client ends the server's whole process group.
    child: Mutex<Option<GroupChild>>,
}

impl Drop for StdioClient {
    fn drop(&mut self) {
        // Dropping a `GroupChild` kills its process group and reaps it.
        let _ = self.child.lock().take();
    }
}

impl StdioClient {
    async fn spawn(
        server: &McpServer,
        command: &str,
        changed: Option<ToolsChanged>,
    ) -> Result<Self> {
        let name = server.name.trim().to_owned();
        let mut process = Grouped::new(command);
        process
            .args(&server.args)
            .envs(
                server
                    .env
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(cwd) = &server.cwd {
            process.current_dir(cwd);
        }
        let mut child = process
            .spawn(Leftovers::Kill)
            .with_context(|| format!("spawning `{command}`"))?;
        let stdin = child.take_stdin().context("stdin pipe unavailable")?;
        let stdout = child.take_stdout().context("stdout pipe unavailable")?;
        let inner = Arc::new(StdioInner {
            name: name.clone(),
            stdin: AsyncMutex::new(Some(stdin)),
            pending: Mutex::new(HashMap::new()),
            changed,
            closed: AtomicBool::new(false),
        });
        if let Some(stderr) = child.take_stderr() {
            let name = name.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let line: String = line.chars().take(512).collect();
                    debug!(server = %name, %line, "MCP server stderr");
                }
            });
        }
        {
            let inner = inner.clone();
            let name = name.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(stdout).lines();
                loop {
                    match lines.next_line().await {
                        Ok(Some(line)) => {
                            let line = line.trim();
                            if line.is_empty() {
                                continue;
                            }
                            let Ok(value) = serde_json::from_str::<Value>(line) else {
                                debug!(server = %name, "ignoring non-JSON MCP output");
                                continue;
                            };
                            let id = value.get("id").and_then(Value::as_u64);
                            let method = value.get("method").and_then(Value::as_str);
                            match (id, method) {
                                (Some(id), Some(method)) => {
                                    // A server-initiated request: answer `ping`,
                                    // refuse anything else, so it is never left
                                    // waiting on this client.
                                    let reply = if method == "ping" {
                                        json!({"jsonrpc": "2.0", "id": id, "result": {}})
                                    } else {
                                        json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "error": {"code": -32601, "message": "Method not found"},
                                        })
                                    };
                                    let mut stdin = inner.stdin.lock().await;
                                    if let Some(stdin) = stdin.as_mut()
                                        && let Err(error) =
                                            stdin.write_all(format!("{reply}\n").as_bytes()).await
                                    {
                                        debug!(server = %name, error = %error, "replying to MCP server request failed");
                                    }
                                }
                                (Some(id), None) => {
                                    if let Some(sender) = inner.pending.lock().remove(&id) {
                                        let _ = sender.send(Ok(value));
                                    }
                                }
                                (None, Some("notifications/tools/list_changed")) => {
                                    if let Some(changed) = &inner.changed {
                                        changed();
                                    }
                                }
                                (None, _) => {}
                            }
                        }
                        Ok(None) => break,
                        Err(error) => {
                            debug!(server = %name, error = %error, "reading MCP server output failed");
                            break;
                        }
                    }
                }
                inner.closed.store(true, Ordering::SeqCst);
                let pending: Vec<_> = inner.pending.lock().drain().collect();
                for (_, sender) in pending {
                    let _ = sender.send(Err(format!("MCP server '{name}' closed its connection")));
                }
            });
        }
        Ok(Self {
            inner,
            next_id: AtomicU64::new(1),
            child: Mutex::new(Some(child)),
        })
    }

    async fn write_line(&self, line: &str) -> Result<()> {
        let mut stdin = self.inner.stdin.lock().await;
        let Some(stdin) = stdin.as_mut() else {
            bail!("connection closed");
        };
        stdin.write_all(line.as_bytes()).await?;
        stdin.write_all(b"\n").await?;
        stdin.flush().await?;
        Ok(())
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (sender, receiver) = oneshot::channel();
        if self.inner.closed.load(Ordering::SeqCst) {
            bail!("MCP server '{}' closed its connection", self.inner.name);
        }
        self.inner.pending.lock().insert(id, sender);
        let payload = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        if let Err(error) = self.write_line(&payload.to_string()).await {
            self.inner.pending.lock().remove(&id);
            bail!("MCP server '{}': {error:#}", self.inner.name);
        }
        match tokio::time::timeout(CALL_TIMEOUT, receiver).await {
            Ok(Ok(Ok(value))) => response_result(&self.inner.name, &value),
            Ok(Ok(Err(error))) => bail!("{error}"),
            Ok(Err(_)) => bail!("MCP server '{}' closed its connection", self.inner.name),
            Err(_) => {
                self.inner.pending.lock().remove(&id);
                bail!(
                    "MCP server '{}' did not answer {method} within {}s",
                    self.inner.name,
                    CALL_TIMEOUT.as_secs()
                )
            }
        }
    }

    async fn notify(&self, method: &str, params: Option<Value>) -> Result<()> {
        let mut payload = json!({"jsonrpc": "2.0", "method": method});
        if let Some(params) = params {
            payload["params"] = params;
        }
        self.write_line(&payload.to_string())
            .await
            .map_err(|error| anyhow!("MCP server '{}': {error:#}", self.inner.name))
    }
}

struct HttpClient {
    name: String,
    client: reqwest::Client,
    url: String,
    headers: Vec<(HeaderName, HeaderValue)>,
    next_id: AtomicU64,
    session: Mutex<Option<String>>,
    protocol: Mutex<Option<String>>,
    changed: Option<ToolsChanged>,
}

impl HttpClient {
    fn new(server: &McpServer, url: &str, changed: Option<ToolsChanged>) -> Result<Self> {
        let name = server.name.trim().to_owned();
        let url = reqwest::Url::parse(url).context("invalid MCP server url")?;
        if !matches!(url.scheme(), "http" | "https") {
            bail!("MCP server url must be http or https");
        }
        let mut headers = Vec::with_capacity(server.headers.len());
        for (key, value) in &server.headers {
            let header = HeaderName::from_bytes(key.as_bytes())
                .with_context(|| format!("invalid MCP header name {key:?}"))?;
            let value = HeaderValue::from_str(value)
                .with_context(|| format!("invalid MCP header value for {key:?}"))?;
            headers.push((header, value));
        }
        Ok(Self {
            name,
            client: reqwest::Client::new(),
            url: url.to_string(),
            headers,
            next_id: AtomicU64::new(1),
            session: Mutex::new(None),
            protocol: Mutex::new(None),
            changed,
        })
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let payload = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let response = self.post(&payload, Some(id)).await?;
        let Some(response) = response else {
            bail!(
                "MCP server '{}' answered {method} with no response",
                self.name
            );
        };
        let value = match response {
            Value::Array(items) => items
                .into_iter()
                .find(|item| item.get("id") == Some(&json!(id)))
                .ok_or_else(|| anyhow!("MCP server '{}' answered without id {id}", self.name))?,
            other => other,
        };
        response_result(&self.name, &value)
    }

    async fn notify(&self, method: &str, params: Option<Value>) -> Result<()> {
        let mut payload = json!({"jsonrpc": "2.0", "method": method});
        if let Some(params) = params {
            payload["params"] = params;
        }
        self.post(&payload, None).await?;
        Ok(())
    }

    fn build(&self, payload: &Value) -> reqwest::RequestBuilder {
        let mut request = self
            .client
            .post(&self.url)
            .timeout(CALL_TIMEOUT)
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json, text/event-stream")
            .body(payload.to_string());
        for (name, value) in &self.headers {
            request = request.header(name.clone(), value.clone());
        }
        if let Some(session) = self.session.lock().clone() {
            request = request.header("mcp-session-id", session);
        }
        if let Some(protocol) = self.protocol.lock().clone() {
            request = request.header("mcp-protocol-version", protocol);
        }
        request
    }

    async fn post(&self, payload: &Value, expected_id: Option<u64>) -> Result<Option<Value>> {
        let response = self
            .build(payload)
            .send()
            .await
            .with_context(|| format!("sending to MCP server '{}'", self.name))?;
        if let Some(session) = response
            .headers()
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok())
            .filter(|session| !session.is_empty())
        {
            *self.session.lock() = Some(session.to_owned());
        }
        let status = response.status();
        if !status.is_success() {
            let body: String = response
                .text()
                .await
                .unwrap_or_default()
                .chars()
                .take(2_000)
                .collect();
            let body = body.trim();
            bail!(
                "MCP server '{}' answered {status}{}",
                self.name,
                if body.is_empty() {
                    String::new()
                } else {
                    format!(": {body}")
                }
            );
        }
        let Some(expected_id) = expected_id else {
            return Ok(None);
        };
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        if content_type.contains("text/event-stream") {
            return self.read_sse(response, expected_id).await.map(Some);
        }
        let bytes = response.bytes().await.context("reading MCP reply")?;
        if bytes.len() > MAX_REPLY_BYTES {
            bail!(
                "MCP server '{}' answered with more than {MAX_REPLY_BYTES} bytes",
                self.name
            );
        }
        let value: Value = serde_json::from_slice(&bytes).context("decoding MCP reply as JSON")?;
        notify_list_changed(&value, &self.changed);
        Ok(Some(value))
    }

    async fn read_sse(&self, response: reqwest::Response, expected_id: u64) -> Result<Value> {
        let mut stream = response.bytes_stream();
        let mut buffer: Vec<u8> = Vec::new();
        let mut data = String::new();
        let mut total = 0usize;
        loop {
            let chunk = match stream.next().await {
                Some(Ok(chunk)) => chunk,
                Some(Err(error)) => bail!("reading MCP event stream: {error}"),
                None => break,
            };
            total += chunk.len();
            if total > MAX_REPLY_BYTES {
                bail!(
                    "MCP server '{}' streamed more than {MAX_REPLY_BYTES} bytes",
                    self.name
                );
            }
            buffer.extend_from_slice(&chunk);
            while let Some(position) = buffer.iter().position(|byte| *byte == b'\n') {
                let mut line: Vec<u8> = buffer.drain(..=position).collect();
                line.pop();
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                let line = String::from_utf8_lossy(&line);
                if line.is_empty() {
                    let event = std::mem::take(&mut data);
                    if event.trim().is_empty() {
                        continue;
                    }
                    if let Ok(value) = serde_json::from_str::<Value>(&event) {
                        notify_list_changed(&value, &self.changed);
                    }
                    if let Some(value) = matching_reply(&event, expected_id) {
                        return Ok(value);
                    }
                } else if let Some(rest) = line.strip_prefix("data:") {
                    if !data.is_empty() {
                        data.push('\n');
                    }
                    data.push_str(rest.strip_prefix(' ').unwrap_or(rest));
                }
            }
            if buffer.len() > MAX_REPLY_BYTES {
                bail!("MCP event stream line too long");
            }
        }
        if !data.trim().is_empty()
            && let Some(value) = matching_reply(&data, expected_id)
        {
            return Ok(value);
        }
        bail!(
            "MCP server '{}' closed its stream without answering id {expected_id}",
            self.name
        )
    }
}

/// Calls the tools-changed callback for a `notifications/tools/list_changed`
/// notification delivered in a response body or event.
fn notify_list_changed(value: &Value, changed: &Option<ToolsChanged>) {
    let Some(changed) = changed else {
        return;
    };
    match value {
        Value::Array(items) => {
            for item in items {
                notify_list_changed(item, &Some(changed.clone()));
            }
        }
        other
            if other.get("method").and_then(Value::as_str)
                == Some("notifications/tools/list_changed") =>
        {
            changed();
        }
        _ => {}
    }
}

/// The JSON-RPC response for `id` in one event payload, if it holds one.
fn matching_reply(payload: &str, id: u64) -> Option<Value> {
    let value: Value = serde_json::from_str(payload).ok()?;
    match value {
        Value::Array(items) => items
            .into_iter()
            .find(|item| item.get("id") == Some(&json!(id))),
        other if other.get("id") == Some(&json!(id)) => Some(other),
        _ => None,
    }
}

/// The `result` of a JSON-RPC response, with a JSON-RPC error turned into an
/// error naming the server and code.
fn response_result(server: &str, value: &Value) -> Result<Value> {
    if let Some(error) = value.get("error") {
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown error");
        let code = error
            .get("code")
            .and_then(Value::as_i64)
            .map(|code| format!(" {code}"))
            .unwrap_or_default();
        bail!("MCP server '{server}' error{code}: {message}");
    }
    Ok(value.get("result").cloned().unwrap_or(Value::Null))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn published_names_are_sanitized_unique_and_bounded() {
        let mut used = HashSet::new();
        let name = published_name("github", "create_issue", &used);
        assert_eq!(name, "mcp__github__create_issue");
        assert!(name.len() <= MAX_TOOL_NAME);
        used.insert(name);

        let other = published_name("my server!", "run tool name/1", &used);
        assert!(other.starts_with("mcp__my_server___run_tool_name_1"));
        assert!(!other.chars().any(|ch| ch == ' ' || ch == '!' || ch == '/'));
        assert!(other.chars().count() <= MAX_TOOL_NAME);

        let long = published_name(&"a".repeat(80), &"b".repeat(80), &used);
        assert!(long.chars().count() <= MAX_TOOL_NAME);

        // Two pairs that sanitize to the same base never share a name.
        let mut used = HashSet::new();
        let one = published_name("a", "b_c", &used);
        used.insert(one.clone());
        let two = published_name("a", "b/c", &used);
        assert_ne!(one, two);
        assert!(two.chars().count() <= MAX_TOOL_NAME);

        let mut used = HashSet::new();
        let long_one = published_name(&"s".repeat(70), "one", &used);
        used.insert(long_one.clone());
        let long_two = published_name(&"s".repeat(70), "two", &used);
        assert_ne!(long_one, long_two);
    }

    #[test]
    fn render_content_flattens_text_and_names_other_content() {
        let result = json!({
            "content": [
                {"type": "text", "text": "first"},
                {"type": "image", "mimeType": "image/png", "data": "AAAA"},
                {"type": "resource", "resource": {"uri": "file:///x"}},
                {"type": "text", "text": "last"},
            ]
        });
        assert_eq!(
            render_content(&result),
            "first\n[image: image/png]\n[resource: file:///x]\nlast"
        );
        let structured = json!({"structuredContent": {"answer": 42}});
        assert_eq!(render_content(&structured), "{\"answer\":42}");
    }

    #[test]
    fn input_schema_defaults_to_an_object() {
        assert_eq!(
            input_schema(&json!({})),
            json!({"type":"object","properties":{}})
        );
        assert_eq!(
            input_schema(
                &json!({"inputSchema": {"type":"object","properties":{"q":{"type":"string"}}}})
            ),
            json!({"type":"object","properties":{"q":{"type":"string"}}})
        );
    }

    #[test]
    fn mcp_toml_loads_servers_and_rejects_unknown_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "defaultModel = \"gpt-5.5\"\n").unwrap();
        let mcp = dir.path().join("mcp.toml");
        fs_err::write(
            &mcp,
            r#"
[[servers]]
name = "local"
command = "my-server"
args = ["--flag"]
env = { TOKEN = "x" }
cwd = "/tmp"

[[servers]]
name = "remote"
url = "https://example.com/mcp"
headers = { Authorization = "Bearer y" }
enabled = false
"#,
        )
        .unwrap();
        let mut config = crate::config::load(&path).unwrap();
        assert_eq!(config.mcp.servers.len(), 2);
        assert_eq!(config.mcp.servers[0].name, "local");
        assert!(config.mcp.servers[0].enabled);
        assert_eq!(config.mcp.servers[0].args, ["--flag"]);
        assert!(!config.mcp.servers[1].enabled);
        assert_eq!(
            config.mcp.servers[1]
                .headers
                .get("Authorization")
                .map(String::as_str),
            Some("Bearer y")
        );
        let before = config.mcp.revision();
        config.mcp.servers[1].enabled = true;
        assert_ne!(before, config.mcp.revision());
        // Earlier builds' strict config.toml still loads beside it.
        assert!(mcp.exists());
        let unknown = dir.path().join("bad");
        fs_err::create_dir(&unknown).unwrap();
        fs_err::write(unknown.join("config.toml"), "defaultModel = \"gpt-5.5\"\n").unwrap();
        fs_err::write(
            unknown.join("mcp.toml"),
            "[[servers]]\nname=\"x\"\nbogus=true\n",
        )
        .unwrap();
        let error = crate::config::load(&unknown.join("config.toml"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("mcp"), "{error}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdio_server_lists_tools_and_runs_a_call() {
        let script = r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"fake","version":"1"}}}'
      ;;
    *'"method":"tools/list"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"echo","description":"Echo text back","inputSchema":{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}}]}}'
      ;;
    *'"method":"tools/call"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"echoed: hi"}]}}'
      ;;
  esac
done
"#;
        let server = McpServer {
            name: "fake".into(),
            command: Some("sh".into()),
            args: vec!["-c".into(), script.into()],
            ..McpServer::default()
        };
        let settings = Settings {
            servers: vec![server],
        };
        let mcp = Mcp::default();
        mcp.ensure(&settings).await;
        let specs = mcp.specs();
        assert_eq!(specs.len(), 1, "the fake server publishes one tool");
        assert_eq!(specs[0].name, "mcp__fake__echo");
        assert!(specs[0].description.contains("Echo text back"));
        assert_eq!(
            specs[0].parameters["required"],
            json!(["text"]),
            "the server's input schema is passed through"
        );
        let target = mcp.target("mcp__fake__echo").expect("published");
        let result = call_tool(&target, "mcp__fake__echo", json!({"text":"hi"}))
            .await
            .unwrap();
        assert_eq!(result["content"], "echoed: hi");
        // A failed server connection leaves no tools but does not panic.
        let bad = Settings {
            servers: vec![McpServer {
                name: "missing".into(),
                command: Some("/nonexistent/river-pilot-mcp-server".into()),
                ..McpServer::default()
            }],
        };
        let mcp = Mcp::default();
        mcp.ensure(&bad).await;
        assert!(mcp.specs().is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_server_cannot_publish_a_tool_from_another_server() {
        // Two servers, one failing: the healthy server's tools still publish.
        let ok = McpServer {
            name: "good".into(),
            command: Some("sh".into()),
            args: vec![
                "-c".into(),
                r#"while IFS= read -r line; do case "$line" in *initialize*) printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"g","version":"1"}}}';; *tools/list*) printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"ok","description":"ok"}]}}';; esac; done"#.into(),
            ],
            ..McpServer::default()
        };
        let settings = Settings {
            servers: vec![
                McpServer {
                    name: "bad".into(),
                    url: Some("ftp://example.com".into()),
                    ..McpServer::default()
                },
                ok,
            ],
        };
        let mcp = Mcp::default();
        mcp.ensure(&settings).await;
        let names: Vec<_> = mcp.specs().into_iter().map(|spec| spec.name).collect();
        assert_eq!(names, vec!["mcp__good__ok".to_owned()]);
    }
    #[tokio::test]
    async fn http_server_uses_a_session_id_and_reads_sse_replies() {
        use axum::{
            Json, Router,
            extract::State,
            http::{HeaderMap, HeaderValue, StatusCode, header::CONTENT_TYPE},
            response::{IntoResponse, Response},
            routing::post,
        };

        async fn handler(
            State(seen): State<Arc<Mutex<Vec<Value>>>>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> Response {
            let method = body.get("method").and_then(Value::as_str).unwrap_or("");
            seen.lock().push(json!({
                "body": body.clone(),
                "session": headers.get("mcp-session-id").and_then(|value| value.to_str().ok()),
            }));
            let Some(id) = body.get("id").cloned() else {
                return (StatusCode::ACCEPTED, HeaderMap::new(), String::new()).into_response();
            };
            let result = match method {
                "initialize" => json!({
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "serverInfo": {"name": "fake", "version": "1"},
                }),
                "tools/list" => json!({"tools": [{
                    "name": "echo",
                    "description": "Echo text",
                    "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}},
                }]}),
                "tools/call" => json!({"content": [{"type": "text", "text": "streamed ok"}]}),
                _ => json!({}),
            };
            if method == "tools/call" {
                let payload = json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string();
                let body = format!("event: message\ndata: {payload}\n\n");
                let mut headers = HeaderMap::new();
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
                return (StatusCode::OK, headers, body).into_response();
            }
            let mut headers = HeaderMap::new();
            headers.insert("mcp-session-id", HeaderValue::from_static("sess-1"));
            (
                StatusCode::OK,
                headers,
                Json(json!({"jsonrpc": "2.0", "id": id, "result": result})),
            )
                .into_response()
        }

        let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
        let app = Router::new()
            .route("/mcp", post(handler))
            .with_state(seen.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let settings = Settings {
            servers: vec![McpServer {
                name: "web".into(),
                url: Some(url),
                headers: std::collections::BTreeMap::from([("x-test".into(), "yes".into())]),
                ..McpServer::default()
            }],
        };
        let mcp = Mcp::default();
        mcp.ensure(&settings).await;
        assert_eq!(mcp.specs().len(), 1, "the HTTP server publishes its tool");
        assert_eq!(mcp.specs()[0].name, "mcp__web__echo");
        let target = mcp.target("mcp__web__echo").expect("published");
        let result = call_tool(&target, "mcp__web__echo", json!({"text": "x"}))
            .await
            .unwrap();
        assert_eq!(result["content"], "streamed ok");
        let seen = seen.lock();
        assert!(
            seen.iter()
                .any(|entry| entry["body"]["method"] == "notifications/initialized"),
            "the initialized notification is posted: {seen:?}"
        );
        assert!(
            seen.iter().any(|entry| {
                entry["body"]["method"] == "tools/call" && entry["session"] == "sess-1"
            }),
            "later requests send the session id: {seen:?}"
        );
        drop(seen);
        server.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn tools_list_changed_notification_refreshes_tools_and_generation() {
        let dir = tempfile::tempdir().unwrap();
        let flag = dir.path().join("changed");
        let script = r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"fake","version":"1"}}}'
      ;;
    *'"method":"tools/list"'*)
      if [ -f "$FLAG" ]; then
        printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"echo","description":"Echo"},{"name":"extra","description":"Extra"}]}}'
      else
        printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"echo","description":"Echo"}]}}'
      fi
      ;;
    *'"method":"tools/call"'*)
      touch "$FLAG"
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"called"}]}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"notifications/tools/list_changed"}'
      ;;
  esac
done
"#;
        let server = McpServer {
            name: "dyn".into(),
            command: Some("sh".into()),
            args: vec!["-c".into(), script.into()],
            env: std::collections::BTreeMap::from([(
                "FLAG".into(),
                flag.to_string_lossy().into_owned(),
            )]),
            ..McpServer::default()
        };
        let settings = Settings {
            servers: vec![server],
        };
        let mcp = Mcp::default();
        mcp.ensure(&settings).await;
        assert_eq!(mcp.specs().len(), 1);
        assert_eq!(mcp.generation(), 0);
        let target = mcp.target("mcp__dyn__echo").expect("published");
        let result = call_tool(&target, "mcp__dyn__echo", json!({}))
            .await
            .unwrap();
        assert_eq!(result["content"], "called");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if mcp.specs().len() == 2 && mcp.generation() >= 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "list_changed did not refresh tools: {:?}",
                mcp.specs().iter().map(|s| &s.name).collect::<Vec<_>>()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let names: Vec<String> = mcp.specs().into_iter().map(|spec| spec.name).collect();
        assert_eq!(names, vec!["mcp__dyn__echo", "mcp__dyn__extra"]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_closed_connection_is_reconnected_once_for_the_call() {
        let dir = tempfile::tempdir().unwrap();
        let calls = dir.path().join("calls");
        let script = r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"fake","version":"1"}}}'
      ;;
    *'"method":"tools/list"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"echo","description":"Echo"}]}}'
      ;;
    *'"method":"tools/call"'*)
      echo call >> "$CALLS"
      if [ "$(wc -l < "$CALLS")" -eq 1 ]; then
        exit 1
      fi
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"reconnected"}]}}'
      ;;
  esac
done
"#;
        let server = McpServer {
            name: "flaky".into(),
            command: Some("sh".into()),
            args: vec!["-c".into(), script.into()],
            env: std::collections::BTreeMap::from([(
                "CALLS".into(),
                calls.to_string_lossy().into_owned(),
            )]),
            ..McpServer::default()
        };
        let settings = Settings {
            servers: vec![server],
        };
        let mcp = Mcp::default();
        mcp.ensure(&settings).await;
        let target = mcp.target("mcp__flaky__echo").expect("published");
        let first = call_tool(&target, "mcp__flaky__echo", json!({})).await;
        assert!(first.is_err(), "first call must fail on the closed server");
        // `call` reconnects through the same public entry point used by the host.
        assert!(mcp.refresh_server("flaky").await);
        let target = mcp.target("mcp__flaky__echo").expect("republished");
        let result = call_tool(&target, "mcp__flaky__echo", json!({}))
            .await
            .unwrap();
        assert_eq!(result["content"], "reconnected");
    }
}
