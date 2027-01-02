# Settings

Open Settings with `⌘,` (Ctrl+, off macOS). Everything you change there is
saved to files on the host that runs the work, so you can also edit them by
hand or ask an agent to.

## Where settings live

Settings live in `~/.config/river-pilot/` (`$XDG_CONFIG_HOME/river-pilot` when that is
set, `$RIVER_PILOT_CONFIG_DIR` to put them elsewhere). The main file is
`config.toml`; River Pilot reloads it when it changes. The folder, or any file in
it, may be a link, as a dotfile manager makes one (except `share-providers.toml`,
which must be a regular file with mode 0600): River Pilot watches where it
leads, and follows it when it is repointed. A desktop attached to a
daemon uses that daemon's files, not its own. Newer settings live in files of
their own beside `config.toml`, so that an older build, which rejects keys it
does not know in `config.toml`, still reads the rest of your configuration
after a rollback.

| File | What it holds |
| --- | --- |
| `config.toml` | Providers, the default model and effort, the default working folder, `[harness]` and other core settings ([Connect a model](providers.md)) |
| `api-keys/provider-headers.toml` | Fixed custom request headers for custom providers ([Custom request headers](providers.md#custom-request-headers)) |
| `compaction.toml` | Cap on the automatic compaction trigger for persistent threads ([Context and compaction](using-river-pilot.md#context-and-compaction)) |
| `budgets.toml` | Per-thread and per-warp token caps, warning threshold, and pause behavior ([Token budgets](agents.md#token-budgets)) |
| `sandbox.toml` | Opt-in filesystem-write and network confinement for shell tool commands ([Shell sandbox](#shell-sandbox)) |
| `mcp.toml` | Model Context Protocol servers whose tools agents may call ([MCP servers](mcp.md)) |
| `hosts.toml` | The hosts this one links to, and the default host ([Hosts](hosts.md)) |
| `iroh-hosts.toml` | Opt-in host-to-host SSH routes over Iroh and inbound allowed computers ([Reaching hosts over Iroh](hosts.md#reaching-hosts-over-iroh)) |
| `shared-hosts.toml` | The hosts that are shared daemons, kept out of `hosts.toml` so that an older River Pilot, which reads only that file, never links to one as a trusted host |
| `keybindings.toml` | Your keyboard shortcuts ([Keyboard shortcuts](keyboard-shortcuts.md)) |
| `worktree.toml`, `worktree-cleanup.toml` | Worktree setup timeout and merged-worktree cleanup ([Folders and worktrees](workspaces.md)) |
| `web-search-mode.toml`, `web-search.toml` | Web search mode and Serper limits ([Web search](web-search.md)) |
| `share-providers.toml` | Bring-your-own HTTP share destinations ([Custom HTTP share destinations](byo-http-sharing.md)) |
| `phones.toml` | Whether phones may connect, and where ([Phones](phones.md)) |
| `updates.toml` | Automatic update checks ([Privacy](privacy.md)) |
| `send-after-turn.toml` | Send after the turn ([Using River Pilot](using-river-pilot.md#send-after-the-turn)) |
| `background-replies.toml` | Folding persistent threads' replies to events ([Persistent threads' replies to events](#persistent-threads-replies-to-events)) |
| `chat.toml`, `chat-direction.toml`, `chat-tables.toml`, `title-bar.toml`, `sidebar.toml`, `sidebar-tabs.toml` | Chat text size, chat text direction, full-width tables, the warp in the title bar, folding idle threads in the thread list, the Needs you tab ([Appearance](appearance.md#chat-text-direction), [Split view](using-river-pilot.md#split-view)) |
| `status-bar.toml` | Which widgets the status bar shows, and where ([Appearance](appearance.md#status-bar-widgets)) |
| `web-links.toml` | Whether a web link you open goes to your default browser instead of a browser tab ([Web links](#web-links)) |
| `review-effort.toml` | The reasoning effort of reviewer threads ([Reviewer threads](agents.md#the-reviewer-model)) |
| `decision.toml` | The optional decision model that may approve routine requests ([Decision model](#decision-model)) |
| `memory.toml`, `memory-agent.toml` | Agent memory ([Memory](memory.md)) |
| `http.toml` | Set `http1Only = true` to force HTTP/1.1 behind a proxy that breaks HTTP/2 ([Providers](providers.md#model-gateway-outages)) |
| `themes/` | Your own themes, read on the machine the window runs on ([Appearance](appearance.md#your-own-theme)) |
| `AGENTS.md` | Global instructions every thread reads |
| `skills/` | Your own agent skills, one folder with a `SKILL.md` each. A skill here shadows one of the same name in `~/.agents/skills`, then `~/.claude/skills`; a skill reached twice through symlinks is listed once |

Threads, transcripts, attachments and sign-ins live in the data directory,
`~/.local/share/river-pilot/`.

## Searching settings

Settings opens with the cursor in **Search settings** above its pages; **⌘F**
(`find_in_chat`) returns to it from anywhere in Settings. Typing shows, from
every page at once, each setting whose name, description, menu choices,
`config.toml` key (such as `keepAwake`), or shortcut contains every word
typed, in any order, ignoring case and accents. A page or heading name matches
all the settings under it. Each result is the setting itself, ready to change,
under a **Page › Heading** line that opens the page at that heading. The page
list counts each page's results; clicking a page scrolls to them. The down
arrow or Enter moves to the first result. Esc clears the search, and a second
Esc closes Settings.

**Done** stores what is still unsaved and closes Settings. If a change cannot
be stored, Settings stays open and says so.

## Shell sandbox

`confineShell = true` in `sandbox.toml` runs each shell tool command with
filesystem writes limited to the thread's workspace, its private `TMPDIR` and
its captures directory (plus the standard `/dev` sinks). On Linux this uses a
Landlock ruleset applied per command (through `bwrap` when installed, or a
helper mode of the daemon inside systemd scopes); on macOS it uses
`/usr/bin/sandbox-exec`. `denyNetwork = true` also blocks network access
(Linux Landlock ABI 4+, bubblewrap, or macOS Seatbelt). Both settings are off
by default. The shell sandbox is not implemented on Windows yet: enabling it
there makes shell calls fail with a clear error.

```toml
confineShell = true
denyNetwork = false
```

## Decision model

**Settings → Agent → Model → Decision model** and **Settings → Agent →
Permissions → Let the decision model approve routine requests** configure an
optional one-shot model that may approve requests which would otherwise wait
for you. It is off by default: nothing is read or sent until you choose a
model and turn approval decisions on. The choice is `decision.toml` beside
`config.toml`:

```toml
model = "ollama/qwen3:8b"   # any <provider>/<model> reference, remote or local
approvals = true
# api = "auto"              # auto | chat | decisions
```

`model` is a `<provider>/<model>` reference, including a local server such as
Ollama or LM Studio and remote providers you signed in to. Pick a listed model
from the list, or type a full reference the provider does not list in the
picker — for example `localhost-3425/codiv/pplx-decider-v1.3` for Codiv's
decision models through a magpie gateway. A listed model is asked on its
provider's chat API; a reference the provider does not list is asked on its
OpenAI Decisions API (`POST <baseUrl>/decisions`) with one choice question,
`allow` or `ask`. `api = "decisions"` asks even a listed model there (for a
provider such as Codiv that lists decision-only models); `api = "chat"` keeps
to the chat API only and leaves unlisted references off. A Decisions API
answer allows only when it chooses `allow` with at least 0.8 probability of
`allow`; anything less leaves the approval to you. The configured reference is
never switched to another model. The host that runs a thread uses its own
`decision.toml`, as it does for its other settings.

The decision model only sees requests that would otherwise ask you: turn
**File edits** or **Shell commands** to **Ask first** under Permissions. It
may allow only the rules a user may already allow for a thread — file edits,
shell commands and simulator app actions — and only inside the running turn
of a local, unpublished thread that is not an external-team or shared-daemon
turn. Restricted edits, sharing, actions outside the workspace, sensitive
reads, remote spawns, human-only confirmations and requests outside a turn
always wait for you. It can answer `allow` or leave the approval to you; it
never declines, never grants a rule for a whole thread and never changes the
Permissions policy. A missing model, an unavailable credential, a timeout, an
error, a malformed answer, a stop, or a setting turned off mid-decision all
leave the pending approval for you. A broken `config.toml` closes it along
with the rest of the settings.

An allowed request resolves its card with **Approved by decision model** and
records a local `decision_model` journal entry naming the rule, the tool and
the model's short reason (or the Decisions API's allow probability); the
request text is not copied into the journal.
What the request sends to the model is listed in [Privacy](privacy.md#what-leaves-your-machine).

The setting applies to every thread on this host, whatever project its
workspace holds; a project such as BlossomClient needs no change or
integration of its own.

## Preventing sleep

**Settings → General → Power → Keep the computer awake while agents work**
(`keepAwake`, on by default) holds a `caffeinate -i` assertion while any thread runs a turn or a tool,
and releases it 30 seconds after the last one stops. The display can still sleep.
Closing the lid still sleeps the Mac unless it is on power with an external display.
On a Linux desktop the window holds a `systemd-inhibit --what=idle:sleep` lock
instead while its daemon's agents work: logind grants inhibitors to the
graphical session the window runs in, not to a daemon under `systemd --user`.
A lock that systemd refuses is reported once in the log and not retried. The
window holds one only for a daemon that sends it its state as it attaches
(the `keep_awake_state` capability); against an older daemon it holds none.

## Persistent threads' replies to events

A persistent thread, such as a Chief of Staff or a warp captain, wakes on
every peer event, watch digest and tick, and most of those turns end with a
short reply that says nothing needs you. **Settings → Agent → Messages → Fold
persistent threads' replies to events** (off by default) folds what such a
thread writes into that turn's work, the collapsed block you can open, instead
of showing it as a message. The choice is `fold` in `background-replies.toml`:

```toml
fold = true
```

River Pilot decides from what started the turn, never from what the reply
says. A turn folds when no input from you has reached the thread since its
last turn ended: only peer events and watch digests, requests and answers from
other threads, safety-net ticks and restart notices. Anything from you brings
the rest of the turn back: a message, an answer, a page reply, a reminder or a
resume. These always show:

- messages the thread sends with `notify_user`, its questions and approvals,
  and Needs-you items;
- what it writes after you send it a message or answer its question, in the
  same turn;
- every thread that is not persistent.

A folded reply is never the answer to your request, so it does not count in
the thread's Answers tab. Idle on a persistent thread never alerts or marks
the thread unread either way ([Persistent threads](agents.md#persistent-threads));
`notify_user` still does.

The host that runs the thread decides, from its own `background-replies.toml`,
as each reply is written: turning the setting on or off applies to new
replies, and folded ones stay folded. Every window and phone app shows a
folded reply in the turn's work, an older one included. A desktop attached to
a daemon from before this setting does not offer it.

## Web links

On macOS a web link (`http://` or `https://`) you click opens in a browser tab
beside the chat. **Settings → Appearance → Layout → Open web links in the
default browser** (off by default) sends it to your default browser instead.
The choice is `defaultBrowser` in `web-links.toml`:

```toml
defaultBrowser = true
```

It applies as soon as it is saved, with no restart, from Settings or a hand
edit of the file. A desktop attached to a daemon uses that daemon's file; one
attached to a daemon from before this setting does not offer it and opens
links in a browser tab. Browser tabs are on macOS only, so elsewhere every web
link already opens in the default browser and Settings does not offer the
setting.

The setting covers what you open:

- a web link you click in a chat message, a plan or brief, a Markdown or HTML
  preview, or a Needs-you card;
- **Open on GitHub** (or another forge) in a file link's menu or a file tab's
  menu.

It leaves alone:

- a link's own menu, which offers both **Open in default browser** and **Open
  in River Pilot tab** either way;
- **New browser tab**, an address typed into a tab, a link followed inside a
  page, and the tabs already open: these stay in their tab;
- agents. No agent tool opens or drives a browser tab (navigates, takes a
  screenshot or reads a page), so nothing an agent does changes; a sign-in an
  agent starts opens in the default browser, as before.

River Pilot hands the default browser only an `http` or `https` address with a
host, checked on the host side before it opens anything. It refuses any other,
and tells the thread's agent, never you.
