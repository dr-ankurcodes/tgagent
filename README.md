# tgagent

Qoder CLI as a Telegram bot. Each forum topic (or DM chat) is its own workspace
folder + persistent Qoder CLI session. Streams thinking/tool/answer updates
live, per-session model & effort via an inline Control Panel, file uploads/downloads (with
a self-hosted Bot API server for 2 GB files), and a clean session-reset workflow.

Runs on Android/Termux (or any Linux with Python 3.10+ and `qodercli`).

## Requirements

- `qodercli` on PATH and logged in (`qodercli login`), same user account that
  will run the bot (`~/.qoder` state is reused automatically).
- Python >= 3.10 and `python-telegram-bot` (see `requirements.txt`).
- A Telegram bot (BotFather) added to a **forum supergroup** as an admin with
  at least: *Manage topics*, *Pin messages*. *Delete messages* is optional and
  only used to auto-remove your `/menu`/`/stop` command messages. Bots only
  receive all non-command messages in groups when they are admins or have
  privacy mode disabled via BotFather.
- Optional: local Bot API server (`telegram-bot-api` package in Termux) for
  files up to 2 GB and local-path mode.

## Install (Termux)

```sh
pkg install python
cd ~/tgagent
python3 -m pip install -r requirements.txt        # or: pip install --target pylibs ...
mkdir -p ~/.tgagent
cp config.example.json ~/.tgagent/config.json
# edit ~/.tgagent/config.json: bot_token + allowed_user_ids
python3 -m tgagent
```

State, SQLite DB, logs and workspaces live in `~/.tgagent` by default
(`TGAGENT_HOME` overrides; `TGAGENT_CONFIG` can point to a config file
elsewhere; `TGAGENT_BOT_TOKEN` env overrides the token).

## Bot setup

1. Create a bot with [@BotFather](https://t.me/BotFather), copy its token.
2. Create (or use) a **forum supergroup** (Topics enabled), add the bot as
   admin with: *Manage topics*, *Pin messages*. Keep privacy mode enabled —
   admin bots receive all messages anyway.
3. Put your Telegram numeric user id(s) into `allowed_user_ids`. Everyone else
   is ignored (also in DMs).
4. Create a topic → it becomes a workspace folder + session. In DM the chat
   itself is the session.

## Control Panel & commands

All controls live in one **Control Panel** message (inline buttons), so the chat
stays clean. Open it with **`/menu`** (or the bot's menu button). The panel
updates in place; submenus have **⬅ Back** and **✖ Close** (Close deletes the
panel message). Sending a normal message or file to the agent also closes the
panel automatically.

| Panel button | What it does |
| --- | --- |
| 🤖 Model | Choose the model for this topic/session (inline buttons, ✓ = current) |
| 🎚 Effort | Reasoning effort: `auto none low medium high xhigh max ultracode` |
| 📁 Files | List the 20 newest workspace files (hidden files included; `__pycache__`, internal `outbox/.sent`/`.cleared`/`.tmp_send` skipped); tap to send |
| 📊 Status | Session status (same content as the pinned status block) |
| 🆕 New Session | Deletes the current session (CLI session files), keeps workspace files, starts a fresh session UUID, posts a `NEW SESSION` separator |
| 🗑 New Session + Clear Old Data | Same + deletes all workspace files and the workspace CLI project session dir (confirmation buttons, 60 s, issuer only) |
| ℹ️ Help | Usage help |

Slash commands: only **`/menu`** (open panel; `/start` is accepted as an alias)
and **`/stop`** (stop the running turn, kills the CLI process group; session
stays resumable). The bot deletes your `/menu`/`/stop` command message
best-effort so it doesn't linger (silently skipped if the bot can't delete in
that chat).

A pinned **📌 Status** block is created in each topic/DM on first use and
updated in place (`📌 Status · 🟢 idle` / `💭 thinking…`, location, files, model,
effort) — no buttons and no raw ids.

## How interaction works

- **Text messages** are coalesced: a burst of text messages (e.g. a long prompt
  split by Telegram at 4096 chars, or fast follow-ups) is joined into one
  prompt after ~1.4 s of silence (max 5 s hold).
- **Files / albums** you send are saved to `uploads/` inside the workspace. No
  agent turn is started; the bot replies with a server notice. On the next text
  prompt an invisible-to-you manifest listing the uploaded paths is prepended
  to the prompt (captions on uploads act as the prompt directly). Images are
  also passed via `--attachment` so vision models see them.
- **Failed downloads** are reported in the same manifest (`Failed uploads — NOT
  available on disk; do NOT try to read them`) so the model asks you to resend
  instead of reading a missing file.
- **While a turn is running**, new text is queued (coalesced) and runs right
  after; the bot posts "Queued". Model/effort changes apply from the next turn.
  Starting a new session requires idle (press Stop first).
- **Live turn UI** (ephemeral, keeps the chat clean):
  - One live block per turn: starts as `⏳ Working… · 0:05` (elapsed timer +
    Stop button) and switches to `💭 Thinking… · 0:05` with the last ~800 chars
    of thinking in an expandable blockquote as soon as real thinking arrives
    (no "Thinking" label is shown for non-thinking models). The timer stops
    the moment the result arrives. On success it turns into
    `✅ Done · 12.4s · 2 tools` (thinking tail kept until deletion) and is
    deleted after `ephemeral_ttl_s` (default 5 s); `⏹ Stopped` / `❌ Failed`
    blocks are kept (thinking tail removed) so you can see how a turn ended.
  - Short server replies like "Nothing is running." (e.g. Stop after the turn
    ended) also auto-delete after `ephemeral_ttl_s`.
  - One message per tool call (`🔧 Write …`) edited to `✅`/`❌` with duration
    and output preview; deleted after `ephemeral_ttl_s` following the result.
  - Answer streams live into a message; long answers are split into multiple
    messages (HTML-formatted markdown) and stay.
  - Errors are shown as a separate UI-only message (never sent to the CLI) and
    stay so you can read them.
- **Agent → user files**: tell the agent to deliver a file; a server-side
  system prompt rule tells it to copy files into `outbox/` in the workspace.
  After each successful turn the bot sends every file directly inside
  `outbox/` as a document and moves it to `outbox/.sent/<timestamp>/`.
- **Per-session model/effort** is stored in SQLite and passed on every spawn
  (`-m <modelID>`, `--reasoning-effort <level>`); changing one topic never
  affects others. New topics/DMs start with `default_model` / `default_effort`
  from config (no `-m` / no `--reasoning-effort` if unset → CLI defaults).
  Starting a new session keeps the topic's chosen model and effort.
- **Workspaces**: `~/.tgagent/workspaces/g<chat_id>/t<thread>_<slug>/` for
  forum topics (`general` for thread 0), `.../dm_<chat_id>/` for DMs.

## New session semantics

One topic/DM folder always has exactly one active session. Both actions rotate
the session UUID (the old CLI session's `<uuid>.jsonl` + `<uuid>/` files are
deleted):

- **🆕 New Session** — deletes the current CLI session files, clears pending
  uploads, archives leftover `outbox/` files into `outbox/.cleared/`, creates a
  fresh session UUID, keeps workspace files, posts a `NEW SESSION` separator.
  Telegram chat history is **not** modified (the separator marks the boundary).
- **🗑 New Session + Clear Old Data** — same + deletes everything inside the
  workspace folder and removes the workspace's whole CLI project session dir
  (inline confirmation first).
- Neither action can be undone.

## Runtime state (`~/.tgagent`)

The project folder (e.g. `~/tgagent`) holds only source code and docs.
Everything runtime-related lives in `~/.tgagent` (override with `state_dir` in
config or `TGAGENT_HOME` env):

- `config.json` — bot token, allowed user ids, optional local Bot API URLs, settings
- `state.db` — SQLite: topic/DM → workspace folder, CLI session id, model, effort, pinned-status & panel message ids, pending uploads
- `tgagent.log` — rotating log file
- `workspaces/` — one folder per topic/DM (`g<chat_id>/t<thread>_<slug>/`, `dm_<chat_id>/`) with `uploads/`, `outbox/`, generated files

Never commit `~/.tgagent` (it contains your bot token); it is independent from
the project directory and survives project updates.

## Optional: local Bot API server (2 GB files)

Without a local Bot API server the bot works normally against
`api.telegram.org` with the standard limits: 20 MB download (you → bot) and
50 MB upload (bot → you); uploads above `max_upload_bytes` (45 MB by default in
cloud mode) are automatically split into parts. The local server is optional:
run it and change `base_url` in config.

Cloud Bot API limits: 50 MB upload (bot → you), 20 MB download (you → bot).
A local Bot API server raises both to 2000 MB, and in `--local` mode the bot
can send files by path and receives downloaded files as local paths.

Termux provides a prebuilt package:

```sh
pkg install telegram-bot-api
# api_id / api_hash from https://my.telegram.org
telegram-bot-api --api-id=12345 --api-hash=abcdef... --local \
  --http-port=8081 --dir=$HOME/.tgagent/botapi
```

Then set in `config.json`:

```json
{ "base_url": "http://127.0.0.1:8081/bot" }
```

`base_file_url` defaults to `http://127.0.0.1:8081/file/bot`. Restart tgagent.
When the file being sent exceeds `max_upload_bytes` (default 45 MB cloud / 1900
MB local), it is split into raw `.partNNN` chunks (each ≤ limit) and sent with
reassembly instructions.

## Config reference (`~/.tgagent/config.json`)

| Key | Default | Meaning |
| --- | --- | --- |
| `bot_token` | required | BotFather token |
| `allowed_user_ids` | required | List of Telegram user ids allowed to use the bot |
| `state_dir` | `~/.tgagent` | DB, logs, default workspace root |
| `workspace_root` | `<state_dir>/workspaces` | Where topic workspaces live |
| `qoder_home` | `~/.qoder` | CLI config/sessions dir (for model catalog + session deletion) |
| `qodercli_path` | `qodercli` | Path to qodercli binary |
| `base_url` / `base_file_url` | null | Local Bot API server URLs |
| `models` | null | Model allowlist shown in the panel's model menu: `[{"id": "...", "label": "..."}]` or `["id"]`. `null` = auto-discover all providers from `~/.qoder/settings.json` (custom/BYOK models). Built-in system models (`auto`, `fast`, …) can be added here explicitly |
| `default_model` | null | Model id used by new topics/DMs until you pick one in the panel (auto-added to the model menu if missing). `null` = don't pass `-m` (CLI's own default from `~/.qoder/settings.json`) |
| `default_effort` | `"max"` | Reasoning effort used by new topics/DMs until changed in the panel (`null` = don't pass `--reasoning-effort`) |
| `ephemeral_ttl_s` | `5.0` | Seconds after which a successful turn's live block (with its thinking tail), tool cards, and short server replies auto-delete (`Stopped`/`Failed` blocks and error messages are kept). `0` disables auto-delete |
| `max_upload_mb` | 45 cloud / 1900 local | Above this, files are split into parts |
| `quiet_window_s` | 1.4 | Coalescing quiet window for incoming messages |
| `max_batch_wait_s` | 5.0 | Max hold time for a batch of incoming messages |
| `outbox_enabled` | true | Append the outbox delivery rule to every CLI run |
| `log_level` | INFO | Logging level (log file at `<state_dir>/tgagent.log`) |

## How it drives qodercli

Each user turn spawns one process:

```
qodercli -p --output-format stream-json --include-partial-messages
         --permission-mode bypassPermissions
         --append-system-prompt <outbox rule>
         [--session-id <uuid> | --resume <uuid>]
         [-m <modelID>] [--reasoning-effort <level>]
         [--attachment <image> ...]
         -- <prompt>
```

This is the CLI's print mode (not the SDK daemon): it works with BYOK/custom
provider models (SDK mode currently rejects them for some accounts), loads all
skills/agents/plugins from `~/.qoder`, and streams `thinking_delta`,
`input_json_delta`, `text_delta`, `assistant` (tool_use), `user` (tool_result)
and `result` events. `AskUserQuestion` is not available in print mode, so the
agent asks in plain text (next message answers on the same session).

Security: `bypassPermissions` means the agent can run any shell command with
the Termux user's privileges — restrict `allowed_user_ids` carefully.

## Development

```sh
python3 -m unittest discover -v          # unit tests (fake CLI/messenger)
python3 scripts/smoke_cli.py /tmp/smoke  # end-to-end against real qodercli
```

Layout: `config.py`, `utils.py`, `db.py`, `models.py`, `ui.py` (formatting +
keyboards + Messenger protocol), `render.py` (streaming turn UI), `runner.py`
(CLI subprocess + event parser + outbox system prompt), `sessions.py` (per-topic
ingest/worker queues, uploads, new-session, status card, outbox delivery),
`telegram_bot.py` (PTB wiring + Control Panel), `__main__.py`.
