from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import shutil
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Awaitable, Callable, TypeVar

from telegram import (
    Bot,
    BotCommand,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputFile,
    Message,
    Update,
)
from telegram.error import BadRequest, RetryAfter
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from . import utils
from .config import Config
from .db import Database
from .sessions import IncomingFile, Topic, TopicManager
from .ui import Messenger, esc, strip_html

logger = logging.getLogger(__name__)

HELP_TEXT = (
    "<b>tgagent</b> — Qoder CLI over Telegram\n"
    "Each forum topic (or this DM) is its own workspace folder + session.\n\n"
    "Send text to talk to the agent. Send files/albums to save them into <code>uploads/</code>, "
    "then ask your question (a caption on the upload works as the prompt too).\n"
    "The agent delivers files to you by placing them in <code>outbox/</code>.\n\n"
    "<b>Control Panel buttons</b>\n"
    "• 🤖 Model — choose model for this session\n"
    "• 🎚 Effort — reasoning effort for this session\n"
    "• 📁 Files — list workspace files, tap to send\n"
    "• 📊 Status — session status\n"
    "• 🆕 New Session — start a new session / clear conversation (files kept)\n"
    "• 🗑 New Session + Clear Old Data — start a new session + delete workspace files\n\n"
    "Commands: /menu — open the control panel (in groups/topics tap the ☰ Menu button on the Status card). /start — refresh & pin the Status card.\n"
    "Use the ⏹ Stop button on the live message to stop a running turn.\n"
    "The panel updates in place; Close removes it. "
    "Working/tool status messages disappear automatically after a few seconds."
)

COMMANDS = [
    BotCommand("menu", "Open control panel"),
]

# PTB's default HTTP timeouts (5s read/write, 20s media write) are too short for
# file uploads: send_document can time out after Telegram already accepted the
# file, which also leaves the outbox file unarchived and re-sent on every turn.
CONNECT_TIMEOUT_S = 20.0
READ_TIMEOUT_S = 120.0
WRITE_TIMEOUT_S = 300.0
MEDIA_WRITE_TIMEOUT_S = 600.0
POOL_TIMEOUT_S = 10.0


T = TypeVar("T")


class ChatFloodGate:
    """Shared per-chat gate: serializes requests and pauses all callers on RetryAfter."""

    def __init__(self) -> None:
        self._locks: dict[int, asyncio.Lock] = {}
        self._blocked_until: dict[int, float] = {}

    @asynccontextmanager
    async def slot(self, chat_id: int):
        lock = self._locks.get(chat_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[chat_id] = lock
        async with lock:
            while True:
                until = self._blocked_until.get(chat_id, 0.0)
                delay = until - time.monotonic()
                if delay <= 0:
                    break
                await asyncio.sleep(delay + 0.05)
            yield

    def block(self, chat_id: int, exc: RetryAfter) -> float:
        raw = getattr(exc, "retry_after", 1)
        if isinstance(raw, timedelta):
            wait = raw.total_seconds()
        else:
            try:
                wait = float(raw or 1)
            except (TypeError, ValueError):
                wait = 1.0
        if wait <= 0:
            wait = 1.0
        until = time.monotonic() + wait
        if until > self._blocked_until.get(chat_id, 0.0):
            self._blocked_until[chat_id] = until
        return wait

    def is_blocked(self, chat_id: int) -> bool:
        return self._blocked_until.get(chat_id, 0.0) > time.monotonic()


class PTBMessenger:
    """Messenger implementation backed by python-telegram-bot's Bot."""

    def __init__(self, bot: Bot):
        self.bot = bot
        self.gate = ChatFloodGate()

    @staticmethod
    def _th(thread_id: int | None) -> int | None:
        return thread_id if thread_id else None

    async def _attempt(self, chat_id: int, label: str, fn: Callable[[], Awaitable[T]]) -> T:
        async with self.gate.slot(chat_id):
            try:
                return await fn()
            except RetryAfter as e:
                wait = self.gate.block(chat_id, e)
                logger.warning("Telegram flood wait (%s): retry_after=%.1fs", label, wait)
                raise

    async def _with_retry(self, chat_id: int, label: str, fn: Callable[[], Awaitable[T]]) -> T:
        for attempt in range(2):
            try:
                return await self._attempt(chat_id, label, fn)
            except RetryAfter:
                if attempt == 0:
                    continue
                raise
        raise RuntimeError("unreachable")

    async def send_text(self, chat_id: int, thread_id: int, text: str, *, parse_mode: str | None = "HTML",
                        reply_markup: Any = None, silent: bool = False) -> int:
        kwargs: dict[str, Any] = {
            "chat_id": chat_id,
            "text": (text or "")[:4096],
            "parse_mode": parse_mode,
            "reply_markup": reply_markup,
        }
        if silent:
            kwargs["disable_notification"] = True
        th = self._th(thread_id)
        if th is not None:
            kwargs["message_thread_id"] = th

        async def _send() -> int:
            try:
                msg = await self.bot.send_message(**kwargs)
                return msg.message_id
            except BadRequest as e:
                if kwargs.get("parse_mode"):
                    try:
                        kwargs["text"] = strip_html(text or "")[:4096]
                        kwargs["parse_mode"] = None
                        msg = await self.bot.send_message(**kwargs)
                        return msg.message_id
                    except RetryAfter:
                        raise
                    except Exception:
                        raise e
                raise e

        return await self._with_retry(chat_id, "send", _send)

    async def edit_text(self, chat_id: int, message_id: int, text: str, *, parse_mode: str | None = "HTML",
                        reply_markup: Any = None) -> None:
        kwargs: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": (text or "")[:4096],
            "parse_mode": parse_mode,
            # Passing an empty inline keyboard removes any existing keyboard.
            "reply_markup": reply_markup if reply_markup is not None else InlineKeyboardMarkup([]),
        }

        async def _edit() -> None:
            try:
                await self.bot.edit_message_text(**kwargs)
                return
            except BadRequest as e:
                if "not modified" in str(e).lower():
                    return
                if kwargs.get("parse_mode"):
                    try:
                        kwargs["text"] = strip_html(text or "")[:4096]
                        kwargs["parse_mode"] = None
                        await self.bot.edit_message_text(**kwargs)
                        return
                    except RetryAfter:
                        raise
                    except BadRequest as e2:
                        if "not modified" in str(e2).lower():
                            return
                        raise e
                    except Exception:
                        raise e
                raise e

        await self._with_retry(chat_id, "edit", _edit)

    async def delete_message(self, chat_id: int, message_id: int) -> None:
        try:
            async with self.gate.slot(chat_id):
                try:
                    await self.bot.delete_message(chat_id=chat_id, message_id=message_id)
                except RetryAfter as e:
                    wait = self.gate.block(chat_id, e)
                    logger.warning("Telegram flood wait (delete): retry_after=%.1fs", wait)
        except Exception:
            pass

    async def send_document(self, chat_id: int, thread_id: int, path: str, *, caption: str | None = None,
                            parse_mode: str | None = "HTML", reply_markup: Any = None) -> int:
        p = Path(path)
        fh = open(p, "rb")
        try:
            kwargs: dict[str, Any] = {
                "chat_id": chat_id,
                "document": InputFile(fh, filename=p.name),
                "caption": (caption or "")[:1024] or None,
                "parse_mode": parse_mode,
                "reply_markup": reply_markup,
            }
            th = self._th(thread_id)
            if th is not None:
                kwargs["message_thread_id"] = th

            async def _send() -> int:
                fh.seek(0)
                kwargs["document"] = InputFile(fh, filename=p.name)
                try:
                    msg = await self.bot.send_document(**kwargs)
                    return msg.message_id
                except BadRequest as e:
                    if kwargs.get("parse_mode") and kwargs.get("caption"):
                        try:
                            fh.seek(0)
                            kwargs["document"] = InputFile(fh, filename=p.name)
                            kwargs["caption"] = strip_html(caption or "")[:1024]
                            kwargs["parse_mode"] = None
                            msg = await self.bot.send_document(**kwargs)
                            return msg.message_id
                        except RetryAfter:
                            raise
                        except Exception:
                            raise e
                    raise e

            return await self._with_retry(chat_id, "document", _send)
        finally:
            fh.close()

    async def send_action(self, chat_id: int, thread_id: int, action: str = "typing") -> None:
        if self.gate.is_blocked(chat_id):
            return
        try:
            kwargs: dict[str, Any] = {"chat_id": chat_id, "action": action}
            th = self._th(thread_id)
            if th is not None:
                kwargs["message_thread_id"] = th
            await self.bot.send_chat_action(**kwargs)
        except Exception:
            pass

    async def pin_message(self, chat_id: int, message_id: int) -> None:
        try:
            await self.bot.pin_chat_message(chat_id=chat_id, message_id=message_id, disable_notification=True)
        except Exception:
            logger.debug("pin failed", exc_info=True)

    async def unpin_message(self, chat_id: int, message_id: int) -> None:
        try:
            await self.bot.unpin_chat_message(chat_id=chat_id, message_id=message_id)
        except Exception:
            logger.debug("unpin failed", exc_info=True)

    async def answer_callback(self, callback_id: str, text: str | None = None, show_alert: bool = False) -> None:
        try:
            await self.bot.answer_callback_query(
                callback_query_id=callback_id, text=text, show_alert=show_alert
            )
        except Exception:
            pass

    async def save_file(self, file_id: str, dest: str) -> None:
        tf = await self.bot.get_file(file_id)
        fp = getattr(tf, "file_path", None)
        fp_str = str(fp) if fp is not None else ""
        # Local Bot API server (--local) returns an absolute local path.
        if fp_str and os.path.isabs(fp_str) and os.path.isfile(fp_str):
            shutil.copyfile(fp_str, dest)
        else:
            await tf.download_to_drive(custom_path=dest)


# ---------------------------------------------------------------------------
# Update extraction helpers
# ---------------------------------------------------------------------------

def _msg_ts(msg: Message) -> int:
    try:
        return int(msg.date.timestamp())
    except Exception:
        return int(time.time())


def extract_files(msg: Message) -> list[IncomingFile]:
    ts = _msg_ts(msg)
    doc = getattr(msg, "document", None)
    if doc is not None:
        return [IncomingFile(doc.file_id, doc.file_name or f"document_{ts}", doc.mime_type, doc.file_size, "document")]
    photo = getattr(msg, "photo", None)
    if photo:
        p = photo[-1]
        return [IncomingFile(p.file_id, f"photo_{ts}.jpg", "image/jpeg", p.file_size, "photo")]
    video = getattr(msg, "video", None)
    if video is not None:
        return [IncomingFile(video.file_id, video.file_name or f"video_{ts}.mp4", video.mime_type or "video/mp4", video.file_size, "video")]
    anim = getattr(msg, "animation", None)
    if anim is not None:
        return [IncomingFile(anim.file_id, anim.file_name or f"animation_{ts}.mp4", anim.mime_type or "video/mp4", anim.file_size, "animation")]
    audio = getattr(msg, "audio", None)
    if audio is not None:
        return [IncomingFile(audio.file_id, audio.file_name or f"audio_{ts}.mp3", audio.mime_type or "audio/mpeg", audio.file_size, "audio")]
    voice = getattr(msg, "voice", None)
    if voice is not None:
        return [IncomingFile(voice.file_id, f"voice_{ts}.ogg", voice.mime_type or "audio/ogg", voice.file_size, "voice")]
    vn = getattr(msg, "video_note", None)
    if vn is not None:
        return [IncomingFile(vn.file_id, f"videonote_{ts}.mp4", "video/mp4", vn.file_size, "video_note")]
    return []


def _topic_name_from_reply(msg: Message) -> str | None:
    rtm = getattr(msg, "reply_to_message", None)
    if rtm is None:
        return None
    ftc = getattr(rtm, "forum_topic_created", None)
    if ftc is not None:
        return getattr(ftc, "name", None)
    return None


def _kb(rows: list[list[tuple[str, str]]]) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton(label, callback_data=data) for label, data in row] for row in rows]
    )


_BACK_CLOSE: list[tuple[str, str]] = [("⬅ Back", "p:main"), ("✖ Close", "p:close")]


# ---------------------------------------------------------------------------
# Runtime
# ---------------------------------------------------------------------------

@dataclass
class _Confirm:
    chat_id: int
    thread_id: int
    user_id: int
    expires: float
    message_id: int | None = None


class BotRuntime:
    def __init__(self, cfg: Config, db: Database, ui: PTBMessenger):
        self.cfg = cfg
        self.db = db
        self.ui = ui
        self.mgr = TopicManager(cfg, db, ui)
        self.bot_username: str | None = None
        # callback token <-> model id
        self.tokens: dict[str, str] = {}
        self._tok_by_id: dict[str, str] = {}
        for entry in self.mgr.catalog:
            tok = hashlib.md5(entry.id.encode()).hexdigest()[:10]
            self.tokens[tok] = entry.id
            self._tok_by_id[entry.id] = tok
        self.confirms: dict[str, _Confirm] = {}

    # -- helpers -----------------------------------------------------------

    def _get_topic(self, msg: Message) -> Topic:
        is_dm = msg.chat.type == "private"
        thread_id = 0 if is_dm else (msg.message_thread_id or 0)
        return self.mgr.get_or_create(
            chat_id=msg.chat.id, thread_id=thread_id, is_dm=is_dm,
            topic_name=_topic_name_from_reply(msg),
        )

    async def _reply(self, topic: Topic, html: str, *, markup: Any = None) -> int | None:
        try:
            return await self.ui.send_text(topic.chat_id, topic.thread_id, html, parse_mode="HTML", reply_markup=markup)
        except Exception:
            logger.debug("reply failed", exc_info=True)
            return None

    # -- control panel views -------------------------------------------------

    def _view_main(self, topic: Topic) -> tuple[str, InlineKeyboardMarkup]:
        files, _ = topic._workspace_stats()
        pending = len(self.db.list_pending(topic.chat_id, topic.thread_id))
        pend_txt = f" · {pending} pending upload{'s' if pending != 1 else ''}" if pending else ""
        text = (
            "⚙️ <b>Control Panel</b>\n"
            f"{topic.state_label()} · 🤖 <b>{esc(topic.model_display())}</b> · "
            f"🎚 <b>{esc(topic.effort_display())}</b>\n"
            f"📁 {files} files{pend_txt}"
        )
        kb = _kb([
            [("🤖 Model", "p:model"), ("🎚 Effort", "p:effort")],
            [("📁 Files", "p:files"), ("📊 Status", "p:status")],
            [("🆕 New Session", "p:clear")],
            [("🗑 New Session + Clear Old Data", "p:clearall")],
            [("ℹ️ Help", "p:help"), ("✖ Close", "p:close")],
        ])
        return text, kb

    def _view_model(self, topic: Topic) -> tuple[str, InlineKeyboardMarkup]:
        header = "⚙️ <b>Control Panel</b> › 🤖 <b>Model</b>"
        if not self.mgr.catalog:
            text = (
                header + "\nNo models are configured. Add entries to \"models\" in config.json "
                "(or configure providers in ~/.qoder/settings.json), then restart tgagent."
            )
            return text, _kb([_BACK_CLOSE])
        current = topic.effective_model()
        buttons: list[tuple[str, str]] = []
        for entry in self.mgr.catalog:
            tok = self._tok_by_id[entry.id]
            label = entry.label
            if entry.id == current:
                label = "✓ " + label
            buttons.append((label[:60], f"m:{tok}"))
        rows = [buttons[i:i + 2] for i in range(0, len(buttons), 2)]
        rows.append(_BACK_CLOSE)
        return f"{header}\ncurrent: <b>{esc(topic.model_display())}</b>", _kb(rows)

    def _view_effort(self, topic: Topic) -> tuple[str, InlineKeyboardMarkup]:
        header = "⚙️ <b>Control Panel</b> › 🎚 <b>Effort</b>"
        levels = topic.available_efforts()
        current = topic.effective_effort()
        no_effort = levels == ["none"]
        buttons: list[tuple[str, str]] = []
        for lvl in levels:
            if no_effort:
                mark = current in (None, "none")
            else:
                mark = current == lvl
            buttons.append((("✓ " if mark else "") + lvl, f"e:{lvl}"))
        rows = [buttons[i:i + 2] for i in range(0, len(buttons), 2)]
        rows.append(_BACK_CLOSE)
        lines = [
            header,
            f"model: <b>{esc(topic.model_display())}</b>",
            f"current: <b>{esc(current or ('none' if no_effort else 'CLI default'))}</b>",
        ]
        if no_effort:
            lines.append("ℹ️ no effort levels for this model (thinking not enabled) — only <b>none</b>")
        elif current and current not in levels:
            lines.append("⚠️ current effort is not in this model's supported levels")
        return "\n".join(lines), _kb(rows)

    def _view_files(self, topic: Topic) -> tuple[str, InlineKeyboardMarkup]:
        header = "⚙️ <b>Control Panel</b> › 📁 <b>Files</b>"
        files = utils.list_workspace_files(topic.workspace, limit=20)
        if not files:
            return header + "\nWorkspace is empty.", _kb([_BACK_CLOSE])
        topic.file_tokens = {}
        rows: list[list[tuple[str, str]]] = []
        for rel, size in files:
            tok = hashlib.md5(f"{rel}:{time.time()}".encode()).hexdigest()[:10]
            topic.file_tokens[tok] = rel
            name = Path(rel).name
            rows.append([(f"⬇️ {name[:34]} ({utils.human_size(size)})", f"f:{tok}")])
        rows.append(_BACK_CLOSE)
        text = f"{header}\nTap a file to send it ({len(files)} newest files, hidden files included):"
        return text, _kb(rows)

    def _view_status(self, topic: Topic) -> tuple[str, InlineKeyboardMarkup]:
        return "⚙️ <b>Control Panel</b> › 📊 <b>Status</b>\n\n" + topic.card_text(), _kb([_BACK_CLOSE])

    def _view_help(self, topic: Topic) -> tuple[str, InlineKeyboardMarkup]:
        return "⚙️ <b>Control Panel</b> › ℹ️ <b>Help</b>\n\n" + HELP_TEXT, _kb([_BACK_CLOSE])

    def _view_clearall(self, topic: Topic, msg_id: int, user_id: int) -> tuple[str, InlineKeyboardMarkup]:
        count, total = utils.count_workspace_files(topic.workspace)
        tok = uuid.uuid4().hex[:10]
        self.confirms[tok] = _Confirm(
            chat_id=topic.chat_id, thread_id=topic.thread_id,
            user_id=user_id, expires=time.time() + 60, message_id=msg_id,
        )
        text = (
            "⚙️ <b>Control Panel</b> › 🗑 <b>New Session + Clear Old Data</b>\n\n"
            "⚠️ <b>Start a new session and delete old data?</b>\n"
            f"This deletes the current session's conversation history, starts a new session, and deletes "
            f"all workspace files ({count} files, {utils.human_size(total)}). This cannot be undone."
        )
        return text, _kb([[("🗑 Delete Old Data", f"ca:{tok}:yes"), ("Cancel", f"ca:{tok}:no")]])

    # -- control panel message management --------------------------------------

    def _remember_panel(self, topic: Topic, msg_id: int) -> None:
        if topic.panel_message_id != msg_id:
            topic.panel_message_id = msg_id
            self.db.update_topic(topic.chat_id, topic.thread_id, panel_message_id=msg_id)

    async def _show_view(self, topic: Topic, msg_id: int | None,
                         view: tuple[str, InlineKeyboardMarkup]) -> int | None:
        text, kb = view
        if msg_id is not None:
            try:
                await self.ui.edit_text(topic.chat_id, msg_id, text, parse_mode="HTML", reply_markup=kb)
                self._remember_panel(topic, msg_id)
                return msg_id
            except Exception:
                logger.debug("panel edit failed; sending new panel", exc_info=True)
        try:
            new_id = await self.ui.send_text(
                topic.chat_id, topic.thread_id, text, parse_mode="HTML", reply_markup=kb
            )
        except Exception:
            logger.debug("panel send failed", exc_info=True)
            return None
        self._remember_panel(topic, new_id)
        return new_id

    async def _open_panel(self, topic: Topic) -> None:
        await self._show_view(topic, topic.panel_message_id, self._view_main(topic))

    async def _close_panel_if_open(self, topic: Topic) -> None:
        mid = topic.panel_message_id
        if not mid:
            return
        await self.ui.delete_message(topic.chat_id, mid)
        topic.panel_message_id = None
        self.db.update_topic(topic.chat_id, topic.thread_id, panel_message_id=None)

    # -- message handler -----------------------------------------------------

    async def on_message(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        msg = update.message
        if msg is None:
            return
        user = update.effective_user
        if user is None or user.is_bot:
            return
        if user.id not in self.cfg.allowed_user_ids:
            logger.info("ignoring unauthorized user %s in chat %s", user.id, msg.chat.id)
            return
        chat = msg.chat
        is_dm = chat.type == "private"
        if not is_dm and chat.type not in ("supergroup", "group"):
            return
        thread_id = 0 if is_dm else (msg.message_thread_id or 0)

        # Service messages for forum topics
        ftc = getattr(msg, "forum_topic_created", None)
        if ftc is not None:
            t = self.mgr.on_topic_created(chat.id, thread_id, getattr(ftc, "name", None))
            await t.ensure_card()
            return
        fte = getattr(msg, "forum_topic_edited", None)
        if fte is not None:
            name = getattr(fte, "name", None)
            if name:
                t = self.mgr.get_or_create(chat_id=chat.id, thread_id=thread_id, is_dm=False, topic_name=name)
                if t.topic_name != name:
                    t.topic_name = name
                    self.db.update_topic(chat.id, thread_id, topic_name=name)
                    await t.refresh_card()
            return

        topic = self._get_topic(msg)
        await topic.ensure_card()

        text = msg.text
        if text is not None and text.startswith("/"):
            await self._handle_command(topic, msg, text)
            return
        files = extract_files(msg)
        if files or (text is not None and text.strip()):
            await self._close_panel_if_open(topic)
        if files:
            caption = (msg.caption or "").strip() or None
            topic.enqueue_files(files, caption)
            return
        if text is not None and text.strip():
            topic.enqueue_text(text)

    async def _show_status(self, topic: Topic) -> None:
        """Ensure the Status card exists, is fresh, and is pinned (no extra text reply)."""
        await topic.ensure_card()
        if topic.card_message_id:
            await topic.refresh_card()
            try:
                await self.ui.pin_message(topic.chat_id, topic.card_message_id)
            except Exception:
                pass

    # -- commands --------------------------------------------------------------

    async def _handle_command(self, topic: Topic, msg: Message, text: str) -> None:
        parts = text.split(None, 1)
        head = parts[0][1:]
        cmd = head
        if "@" in head:
            cmd, _, target = head.partition("@")
            if self.bot_username and target.lower() != self.bot_username.lower():
                return
        cmd = cmd.lower()
        if cmd in ("menu", "start"):
            # Best-effort: remove the command message to keep the chat clean.
            try:
                await self.ui.delete_message(topic.chat_id, msg.message_id)
            except Exception:
                pass
            if cmd == "start":
                await self._show_status(topic)
            else:
                await self._open_panel(topic)
        else:
            await self._reply(topic, "Use /menu to open the control panel.")

    # -- callbacks ---------------------------------------------------------------

    async def on_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        q = update.callback_query
        if q is None or q.from_user is None:
            return
        if q.from_user.id not in self.cfg.allowed_user_ids:
            await self.ui.answer_callback(q.id, "Not authorized", show_alert=True)
            return
        data = q.data or ""
        msg = q.message
        if msg is None or not isinstance(msg, Message):
            await self.ui.answer_callback(q.id)
            return
        chat_id = msg.chat.id
        is_dm = msg.chat.type == "private"
        thread_id = 0 if is_dm else (msg.message_thread_id or 0)
        topic = self.mgr.get_or_create(chat_id=chat_id, thread_id=thread_id, is_dm=is_dm)
        mid = msg.message_id
        try:
            if data.startswith("stop:"):
                tid = data.split(":", 1)[1]
                ok = await topic.stop_active(tid)
                await self.ui.answer_callback(q.id, "Stopping…" if ok else "Already finished")
            elif data == "menu:open":
                await self.ui.answer_callback(q.id)
                await self._open_panel(topic)
            elif data == "p:close":
                await self.ui.answer_callback(q.id)
                await self.ui.delete_message(chat_id, mid)
                if topic.panel_message_id == mid:
                    topic.panel_message_id = None
                    self.db.update_topic(topic.chat_id, topic.thread_id, panel_message_id=None)
            elif data == "p:main":
                await self.ui.answer_callback(q.id)
                await self._show_view(topic, mid, self._view_main(topic))
            elif data == "p:model":
                await self.ui.answer_callback(q.id)
                await self._show_view(topic, mid, self._view_model(topic))
            elif data == "p:effort":
                await self.ui.answer_callback(q.id)
                await self._show_view(topic, mid, self._view_effort(topic))
            elif data == "p:files":
                await self.ui.answer_callback(q.id)
                await self._show_view(topic, mid, self._view_files(topic))
            elif data == "p:status":
                await self.ui.answer_callback(q.id)
                await self._show_view(topic, mid, self._view_status(topic))
            elif data == "p:help":
                await self.ui.answer_callback(q.id)
                await self._show_view(topic, mid, self._view_help(topic))
            elif data == "p:clear":
                if topic.is_busy():
                    await self.ui.answer_callback(q.id, "Busy — press Stop first", show_alert=True)
                else:
                    await self.ui.answer_callback(q.id, "Starting new session…")
                    await topic.clear(delete_files=False)
                    await self._show_view(topic, mid, self._view_main(topic))
            elif data == "p:clearall":
                if topic.is_busy():
                    await self.ui.answer_callback(q.id, "Busy — press Stop first", show_alert=True)
                else:
                    await self.ui.answer_callback(q.id)
                    await self._show_view(topic, mid, self._view_clearall(topic, mid, q.from_user.id))
            elif data.startswith("m:"):
                tok = data[2:]
                if tok not in self.tokens:
                    await self.ui.answer_callback(q.id, "Unknown model — reopen the panel", show_alert=True)
                    return
                label = await topic.set_model(self.tokens[tok])
                await self._show_view(topic, mid, self._view_main(topic))
                await self.ui.answer_callback(q.id, f"Model: {label}")
            elif data.startswith("e:"):
                val = data[2:]
                if val not in topic.available_efforts():
                    await self.ui.answer_callback(q.id, "Not supported by the current model")
                    return
                await topic.set_effort(val)
                await self._show_view(topic, mid, self._view_main(topic))
                await self.ui.answer_callback(q.id, f"Effort: {val}")
            elif data.startswith("f:"):
                tok = data[2:]
                rel = topic.file_tokens.get(tok)
                if not rel:
                    await self.ui.answer_callback(q.id, "Expired — reopen Files")
                    return
                await self.ui.answer_callback(q.id, "Sending…")
                await topic.send_workspace_file(rel)
            elif data.startswith("ca:"):
                await self._handle_clear_all_callback(topic, q, data, mid)
            else:
                await self.ui.answer_callback(q.id)
        except Exception:
            logger.exception("callback handling failed")
            try:
                await self.ui.answer_callback(q.id)
            except Exception:
                pass

    async def _handle_clear_all_callback(self, topic: Topic, q: Any, data: str, mid: int) -> None:
        parts = data.split(":")
        if len(parts) != 3:
            await self.ui.answer_callback(q.id)
            return
        tok, action = parts[1], parts[2]
        conf = self.confirms.pop(tok, None)
        if conf is None or time.time() > conf.expires:
            await self._show_view(topic, mid, self._view_main(topic))
            await self.ui.answer_callback(q.id, "Expired — nothing was deleted", show_alert=True)
            return
        if q.from_user.id != conf.user_id:
            self.confirms[tok] = conf
            await self.ui.answer_callback(q.id, "Only the user who requested this can confirm", show_alert=True)
            return
        if action == "no":
            await self._show_view(topic, mid, self._view_main(topic))
            await self.ui.answer_callback(q.id, "Cancelled")
            return
        if topic.is_busy():
            self.confirms[tok] = conf
            await self.ui.answer_callback(q.id, "Busy — press Stop first", show_alert=True)
            return
        await self.ui.answer_callback(q.id, "Starting new session…")
        await topic.clear(delete_files=True, edit_message_id=mid)
        # The panel message was replaced by the NEW SESSION separator.
        if topic.panel_message_id == mid:
            topic.panel_message_id = None
            self.db.update_topic(topic.chat_id, topic.thread_id, panel_message_id=None)


async def _on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.error("unhandled error handling update", exc_info=context.error)


def build_application(cfg: Config, db: Database) -> tuple[Application, BotRuntime]:
    holder: dict[str, Any] = {}

    async def _post_init(application: Application) -> None:
        rt: BotRuntime = holder["runtime"]
        rt.bot_username = application.bot.username
        try:
            await application.bot.set_my_commands(COMMANDS)
        except Exception:
            logger.debug("set_my_commands failed", exc_info=True)
        logger.info("bot started as @%s", application.bot.username)

    builder = (
        Application.builder()
        .token(cfg.bot_token)
        .connect_timeout(CONNECT_TIMEOUT_S)
        .read_timeout(READ_TIMEOUT_S)
        .write_timeout(WRITE_TIMEOUT_S)
        .media_write_timeout(MEDIA_WRITE_TIMEOUT_S)
        .pool_timeout(POOL_TIMEOUT_S)
    )
    if cfg.base_url:
        builder = builder.base_url(cfg.base_url)
        if cfg.base_file_url:
            builder = builder.base_file_url(cfg.base_file_url)
    builder = builder.concurrent_updates(False).post_init(_post_init)
    app = builder.build()
    ui = PTBMessenger(app.bot)
    runtime = BotRuntime(cfg, db, ui)
    holder["runtime"] = runtime
    app.add_handler(MessageHandler(filters.UpdateType.MESSAGE, runtime.on_message))
    app.add_handler(CallbackQueryHandler(runtime.on_callback))
    app.add_error_handler(_on_error)
    return app, runtime
