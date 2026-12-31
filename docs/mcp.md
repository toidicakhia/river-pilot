# MCP servers

River Pilot can call tools from [Model Context Protocol](https://modelcontextprotocol.io)
(MCP) servers you configure. MCP is off until a server is listed in
`mcp.toml` beside `config.toml` (`~/.config/river-pilot/mcp.toml`, or beside
the config file a daemon uses).

```toml
[[servers]]
name = "github"
command = "npx"
args = ["-y", "@modelcontextprotocol/server-github"]
env = { GITHUB_PERSONAL_ACCESS_TOKEN = "..." }

[[servers]]
name = "docs"
url = "https://mcp.example.com/mcp"
headers = { Authorization = "Bearer ..." }
```

Each `[[servers]]` entry needs a unique `name`, and either a stdio program or
a streamable HTTP endpoint, never both:

- **stdio:** `command` (program name or absolute path), optional `args`,
  `env` (added to the inherited environment), and `cwd`.
- **Streamable HTTP:** `url` (`http` or `https`), optional `headers`, such as
  `Authorization` for a bearer token.
- `enabled` defaults to `true`; set it to `false` to keep an entry without
  offering its tools.
- Unknown keys are refused, as in the other settings files. `mcp.toml` is not
  sent to the desktop or phone apps (its values can hold credentials), and
  `config.toml` is unchanged, so an older build still loads after a rollback.

## How tools appear

At each thread's session start River Pilot connects to every enabled server,
runs the MCP handshake (`initialize`, `notifications/initialized`), lists its
tools (`tools/list`, following `nextCursor`), and offers them to the model as
ordinary tools named `mcp__<server>__<tool>`. Characters outside letters,
digits, `_` and `-` become `_`; a name longer than 64 characters, or one
another pair already took, ends in a stable hash suffix. The description is
prefixed `[MCP server <name>]`, and the server's `inputSchema` is passed
through unchanged.

A call runs as MCP `tools/call` with the model's arguments. The result's text
content is returned to the model; images, audio, resources and resource links
are named rather than pasted. `isError: true` is returned as a tool error.
Long results are bounded to 20,000 characters with the full output saved to a
capture file, like other tools.

MCP tools are offered only to ordinary owner threads. External-team turns,
published conversations, memory-agent sessions and sessions limited to a
named built-in tool list never see them. They are classified as external
tools for approval: they wait for you when **Settings → Agent → Permissions**
asks first for file edits or shell commands, and run without a prompt when
both run without asking.

## When it applies

- Editing `mcp.toml` changes the MCP revision of a thread's session settings,
  so each thread's next turn starts a fresh session and picks up the new
  server list and tools. Other threads keep their sessions until their next
  turn.
- Connecting a server, including its handshake and tool listing, times out
  after 30 seconds. One tool call times out after 10 minutes.
- A server that cannot be started or fails its handshake is left out and
  logged to the daemon log; the remaining servers still publish their tools.
  The next session tries again.
- A server may send `notifications/tools/list_changed` at any time. River
  Pilot reconnects that server, republishes its tools, and starts a fresh
  session at each thread's next turn so the model sees the new list.
- If a tool call's connection was lost (a restarted stdio server or an
  expired HTTP session), River Pilot reconnects that server once and retries
  the call before returning an error.
- Stdio processes are stopped when the session list is replaced or River
  Pilot exits. Servers are spawned directly, not through a shell.
- Only tools are used: server-provided resources, prompts, sampling and
  OAuth sign-in flows are not implemented. A server-initiated `ping` is
  answered; any other server request is refused.

## Privacy

Your configured MCP server receives the tool name, arguments and whatever
context you or the model put in them, and returns the tool result into the
model's context. River Pilot sends nothing to MCP servers unless you configure
them and the model calls one of their tools. Keep tokens in `env` or `headers`
and keep `mcp.toml` readable only by you (`chmod 600 mcp.toml`). MCP servers
are your own choice, like model providers and web search, and River Pilot
adds no MCP-specific network destination of its own.
