# tgagent

Qoder CLI as a Telegram bot. Each forum topic (or DM chat) is its own workspace
folder + persistent Qoder CLI session. Per-session model & effort via an inline
Control Panel, live turn UI, file uploads/downloads, and a clean session-reset
workflow.

Runs on Android/Termux (or any Linux with Python 3.10+ and `qodercli`).

## Requirements

- `qodercli` on PATH and logged in (`qodercli login`); `~/.qoder` state is reused.
- Python >= 3.10 and `python-telegram-bot` (`requirements.txt`).
- A Telegram bot (BotFather) added to a **forum supergroup** as an admin with
  *Manage topics* and *Pin messages* (*Delete messages* is optional — used
  to clean up `/menu`/`/start` command messages). Keep privacy mode enabled; admin
  bots receive all messages.
- Optional: local Bot API server (`telegram-bot-api` package in Termux) for
  files up to 2 GB — see below.

Security: turns run with `--permission-mode bypassPermissions` (full shell
access as the Termux user). Keep `allowed_user_ids` tight and the group private.

## Install (Termux)

```sh
pkg install python
cd ~/tgagent
python3 -m pip install -r requirements.txt
mkdir -p ~/.tgagent
cp config.example.json ~/.tgagent/config.json   # edit: bot_token + allowed_user_ids
python3 -m tgagent
```

Runtime state lives in `~/.tgagent` (see [Config reference](#config-reference));
`TGAGENT_HOME` overrides the state dir, `TGAGENT_CONFIG` the config path,
`TGAGENT_BOT_TOKEN` the token.

## Bot setup

1. Create a bot with @BotFather, copy its token.
2. Create a forum supergroup (Topics enabled), add the bot as admin with
   *Manage topics* + *Pin messages*.
3. Put your numeric Telegram user id(s) in `allowed_user_ids` — everyone else
   is ignored (DMs too).
4. A topic becomes a workspace folder + session; the bot immediately posts the
   pinned Status card (in groups/topics it carries a single inline ☰ Menu
   button). In DM, the chat itself is the session.

## Control Panel & commands

All controls live in one **Control Panel** message (inline buttons), updated in
place; submenus have **⬅ Back** and **✖ Close** (Close deletes the panel).
Sending a normal message or file to the agent also closes the panel.

| Panel button | What it does |
| --- | --- |
| 🤖 Model | Choose the model for this topic/session |
| 🎚 Effort | Effort levels supported by the current model (from `~/.qoder/settings.json` `capabilities.thinking.supportedEffortLevels`); models without effort capabilities show only `none` |
| 📁 Files | 20 newest files across the whole workspace (hidden files and `outbox/.sent` included; only `__pycache__` and `.tmp_send` skipped); tap to send |
| 📊 Status | Session status (same content as the pinned block) |
| 🆕 New Session | Start a new session; keeps workspace files |
| 🗑 New Session + Clear Old Data | Start a new session and delete workspace files (inline confirmation, 60 s, issuer only) |
| ℹ️ Help | Usage help |

Slash commands: `/menu` opens the panel; `/start` just refreshes & pins the
Status card; any other slash command gets the reply “Use /menu to open the
control panel.”. In groups/topics the pinned Status card carries a single inline
**☰ Menu** button that opens the panel. The `/menu`/`/start` command messages
are deleted best-effort. Stop a running turn with the **⏹ Stop** button on its
live message.

A pinned **📌 Status** block (`📌 Status · 🟢 idle` / `💭 thinking…`, location,
files, model, effort) is created when a topic is created (or on first use in a
DM) and updated in place — in groups/topics its only button is ☰ Menu; no raw ids.

## Behavior notes

- **Text** is coalesced: bursts (e.g. a prompt split at 4096 chars) join into
  one prompt after ~1.4 s of silence (max 5 s hold).
- **Files/albums** you send are saved to `uploads/` (no turn started, just a
  notice). On the next text prompt a manifest of the uploaded paths is prepended;
  captions act as the prompt directly; images are passed via `--attachment`.
  Failed downloads are listed in the manifest as unavailable (do not read them).
- **While a turn runs**, new text is queued (coalesced) and runs afterwards;
  model/effort changes apply next turn; starting a new session requires idle.
- **Live turn block**: starts `⏳ Working… · 0:05` with a ⏹ Stop button,
  switches to `💭 Thinking… · 0:05` with the last ~800 chars of thinking
  (expandable blockquote) once real thinking arrives. The timer stops when the
  result arrives. Success → `✅ Done · 12.4s · 2 tools` (thinking tail kept),
  deleted after `ephemeral_ttl_s`; `⏹ Stopped` / `❌ Failed` blocks are kept.
- **Tools block**: a separate message (`🔧 Tools · N` + expandable blockquote
  with ⏳ running / ✅ done / ❌ error / ⏹ stopped, duration, brief input and
  short output preview; last 8 tools shown) created only once a tool actually
  starts, updated live and deleted after `ephemeral_ttl_s`. Turn layout is
  fixed: live thinking block first, then Tools block, then streaming answer.
- **Answer**: text from all assistant steps streams into a separate message
  below the Tools block (blank-line separated; split into extra messages only at
  the end if too long); **errors** are a separate persistent UI-only message.
- **Agent → you files**: the agent is told to put deliverable files directly in
  `outbox/`; after a successful turn the bot sends each as a document and moves
  it to `outbox/.sent/<timestamp>/`. The agent's system prompt also states the
  current Bot API backend and effective limits from config (local server
  1900 MB vs cloud 45 MB, plus incoming limits) so it does not assume Telegram's
  50 MB cloud cap or pre-shrink/split large deliverables on its own.
- **Upload progress cue**: before each outgoing file (outbox, split parts or
  📁 Files tap) the bot sends the `upload_document` chat action and posts a
  temporary `📥 Downloading…` notice; the notice is deleted on success or edited
  into the error notice on failure.
- **Rate limiting**: on Telegram `RetryAfter`, a shared per-chat flood gate
  pauses all sends/edits for that chat until the window passes (one backoff
  instead of per-message retries); identical consecutive edits are skipped.
  `status_pulse_s` and the `*_edit_interval_s` keys tune refresh smoothness.
- **Per-session model/effort** is stored in SQLite and passed each spawn
  (`-m <modelID>`, `--reasoning-effort <level>`); topics never affect each other.
  New topics/DMs use `default_model` / `default_effort` (`default_effort` only
  applies when the model has known effort capabilities). New Session keeps the
  topic's chosen model and effort.
- **Workspaces**: `~/.tgagent/workspaces/g<chat_id>/t<thread>_<slug>/`
  (`general` for thread 0) and `.../dm_<chat_id>/`.

## New session

One topic/DM folder has exactly one active session. Both actions rotate the
session UUID (old CLI session `<uuid>.jsonl` + `<uuid>/` are deleted):

- **🆕 New Session** — deletes the current CLI session files, clears pending
  uploads, archives leftover `outbox/` files into `outbox/.cleared/`, keeps
  workspace files, posts a `NEW SESSION` separator.
- **🗑 New Session + Clear Old Data** — same + deletes everything inside the
  workspace folder and the workspace's CLI project session dir.

Telegram chat history is not modified. Neither action can be undone.

## Runtime state (`~/.tgagent`)

- `config.json` — bot token, allowed user ids, settings
- `state.db` — topic/DM → workspace, session id, model, effort, message ids, pending uploads
- `tgagent.log` — rotating log (server-side warnings such as Telegram flood waits are written here)
- `workspaces/` — per-topic/DM folders with `uploads/`, `outbox/`, generated files

Never commit `~/.tgagent` (contains your bot token).

## Optional: local Bot API server (2 GB files)

Cloud Bot API limits are 20 MB download (you → bot) and 50 MB upload (bot →
you); outgoing files above `max_upload_bytes` (45 MB default in cloud mode) are
split into `.partNNN` chunks automatically. A local Bot API server raises both
to 2000 MB, supports local-path file mode (`--local`), and is optional:

```sh
pkg install telegram-bot-api
# api_id / api_hash from https://my.telegram.org
telegram-bot-api --api-id=... --api-hash=... --local \
  --http-port=8081 --http-ip-address=127.0.0.1 --dir=$HOME/.tgagent/botapi
```

Then set `"base_url": "http://127.0.0.1:8081/bot"` in config (`base_file_url`
defaults to `.../file/bot`) and restart tgagent. If the bot was previously
polled on the cloud API, call `logOut` on `api.telegram.org` once before moving
it to the local server.

## Config reference (`~/.tgagent/config.json`)

| Key | Default | Meaning |
| --- | --- | --- |
| `bot_token` | required | BotFather token |
| `allowed_user_ids` | required | Telegram user ids allowed to use the bot |
| `state_dir` | `~/.tgagent` | DB, logs, default workspace root |
| `workspace_root` | `<state_dir>/workspaces` | Topic workspaces |
| `qoder_home` | `~/.qoder` | CLI config/sessions dir (model/effort catalog, session deletion) |
| `qodercli_path` | `qodercli` | Path to qodercli |
| `base_url` / `base_file_url` | null | Local Bot API server URLs |
| `models` | null | Model allowlist in the panel: `[{"id": "...", "label": "..."}]` or `["id"]`; `null` = all providers from `~/.qoder/settings.json` (built-in system models can be added explicitly) |
| `default_model` | null | Model used by new topics/DMs until changed in the panel; `null` = CLI default (`-m` omitted) |
| `default_effort` | `"max"` | Effort used by new topics/DMs until changed in the panel; `null` = `--reasoning-effort` omitted; only applied to models with known effort capabilities |
| `ephemeral_ttl_s` | `5.0` | Seconds before the successful live block (thinking tail) and the Tools block auto-delete; `Stopped`/`Failed` blocks and errors are kept; `0` disables |
| `status_pulse_s` | `2.0` | Seconds between live block timer refreshes (typing action is renewed every ~4 s) |
| `live_edit_interval_s` | `2.0` | Minimum seconds between edits of the live thinking block |
| `answer_edit_interval_s` | `2.0` | Minimum seconds between edits of the streaming answer |
| `tools_edit_interval_s` | `1.5` | Minimum seconds between edits of the Tools block |
| `max_upload_mb` | 45 cloud / 1900 local | Above this, outgoing files are split into parts |
| `quiet_window_s` | 1.4 | Coalescing quiet window |
| `max_batch_wait_s` | 5.0 | Max hold time for a batch |
| `outbox_enabled` | true | Append the outbox delivery rule to each CLI run |
| `log_level` | INFO | Log level (log file at `<state_dir>/tgagent.log`) |

## Development

```sh
python3 -m unittest discover -v          # unit tests (fake CLI/messenger)
python3 scripts/smoke_cli.py /tmp/smoke  # end-to-end against real qodercli
```
