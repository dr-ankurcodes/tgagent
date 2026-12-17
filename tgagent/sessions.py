from __future__ import annotations

import asyncio
import logging
import mimetypes
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import utils
from .config import Config
from .db import Database, PendingFileRow, TopicRow
from .models import ModelEntry, load_catalog, load_effort_info, model_label
from .runner import MAX_PROMPT_BYTES, TurnRunner
from .ui import Messenger, esc, kb_card_menu

logger = logging.getLogger(__name__)

MAX_PROMPT_CHARS = 30_000
IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp"}


@dataclass
class IncomingFile:
    file_id: str
    file_name: str
    mime: str | None = None
    size: int | None = None
    kind: str = "document"


@dataclass
class _Event:
    kind: str  # "text" | "files"
    text: str | None = None
    files: list[IncomingFile] = field(default_factory=list)


@dataclass
class _PromptJob:
    text: str


def is_image_file(row: PendingFileRow) -> bool:
    mime = (row.mime or "").lower()
    if mime.startswith("image/"):
        return True
    return Path(row.path).suffix.lower() in IMAGE_EXTS


def build_manifest(pending: list[PendingFileRow]) -> str:
    ready = [p for p in pending if p.status == "ready"]
    failed = [p for p in pending if p.status != "ready"]
    lines: list[str] = []
    if ready:
        lines.append(
            "User-uploaded files for this message (saved in the workspace; paths are relative to the workspace root):"
        )
        for p in ready:
            lines.append(f"- {p.path} ({p.mime or 'unknown type'}, {utils.human_size(p.size)})")
    if failed:
        lines.append(
            "Failed uploads — these files are NOT available on disk; do NOT try to read them "
            "(briefly ask the user to resend if needed):"
        )
        for p in failed:
            lines.append(f"- {p.original_name or p.path}: {p.error or 'download failed'}")
    if not lines:
        return ""
    return "[System note — uploads]\n" + "\n".join(lines)


def _guess_mime(path: Path) -> str | None:
    mime, _ = mimetypes.guess_type(str(path))
    return mime


class Topic:
    """One chat/topic = one workspace folder + one CLI session."""

    def __init__(self, mgr: "TopicManager", row: TopicRow):
        self.mgr = mgr
        self.cfg: Config = mgr.cfg
        self.db: Database = mgr.db
        self.ui: Messenger = mgr.ui
        self.chat_id = row.chat_id
        self.thread_id = row.thread_id
        self._apply(row)
        self.ingest_q: asyncio.Queue[_Event] = asyncio.Queue()
        self.jobs: asyncio.Queue[_PromptJob] = asyncio.Queue()
        self.active_turn: dict[str, Any] | None = None
        self._ingest_holding = False
        self._ingest_task: asyncio.Task | None = None
        self._worker_task: asyncio.Task | None = None
        self._queued_notified = False
        self.file_tokens: dict[str, str] = {}
        self._ws_cache: tuple[float, int, int] | None = None

    def _apply(self, row: TopicRow) -> None:
        self.workspace = Path(row.workspace)
        self.session_id = row.session_id
        self.session_started = bool(row.session_started)
        self.model = row.model
        self.effort = row.effort
        self.topic_name = row.topic_name
        self.card_message_id = row.card_message_id
        self.panel_message_id = row.panel_message_id
        self.menu_kb_set = bool(row.menu_kb_set)
        self.last_model_label = row.last_model_label

    def _reload(self) -> None:
        row = self.db.get_topic(self.chat_id, self.thread_id)
        if row:
            self._apply(row)

    # -- task management ---------------------------------------------------

    def _ensure_tasks(self) -> None:
        if self._ingest_task is None or self._ingest_task.done():
            self._ingest_task = asyncio.create_task(
                self._ingest_loop(), name=f"ingest-{self.chat_id}-{self.thread_id}"
            )
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(
                self._worker_loop(), name=f"worker-{self.chat_id}-{self.thread_id}"
            )

    def enqueue_text(self, text: str) -> None:
        self._ensure_tasks()
        self.ingest_q.put_nowait(_Event(kind="text", text=text))

    def enqueue_files(self, files: list[IncomingFile], caption: str | None = None) -> None:
        self._ensure_tasks()
        self.ingest_q.put_nowait(_Event(kind="files", files=list(files), text=caption))

    def is_busy(self) -> bool:
        return bool(
            self.active_turn is not None
            or self._ingest_holding
            or not self.ingest_q.empty()
            or not self.jobs.empty()
        )

    async def stop_active(self, turn_id: str | None = None) -> bool:
        at = self.active_turn
        if not at:
            return False
        if turn_id and at.get("id") != turn_id:
            return False
        at["stop"].set()
        return True

    # -- ingest --------------------------------------------------------------

    async def _ingest_loop(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            ev = await self.ingest_q.get()
            self._ingest_holding = True
            try:
                batch = [ev]
                deadline = loop.time() + self.cfg.max_batch_wait_s
                while True:
                    remaining = min(self.cfg.quiet_window_s, deadline - loop.time())
                    if remaining <= 0:
                        break
                    try:
                        nxt = await asyncio.wait_for(self.ingest_q.get(), timeout=remaining)
                    except asyncio.TimeoutError:
                        break
                    batch.append(nxt)
                await self._process_batch(batch)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("ingest batch failed")
            finally:
                self._ingest_holding = False

    async def _process_batch(self, batch: list[_Event]) -> None:
        i, n = 0, len(batch)
        while i < n:
            if batch[i].kind == "text":
                parts: list[str] = []
                while i < n and batch[i].kind == "text":
                    if batch[i].text:
                        parts.append(batch[i].text)
                    i += 1
                text = "\n\n".join(p.strip() for p in parts if p.strip())
                if text:
                    await self._enqueue_prompt(text)
            else:
                files: list[IncomingFile] = []
                caps: list[str] = []
                while i < n and batch[i].kind == "files":
                    files.extend(batch[i].files)
                    if batch[i].text and batch[i].text.strip():
                        caps.append(batch[i].text.strip())
                    i += 1
                caption = "\n\n".join(caps)
                await self._process_files(files, caption)

    def _split_text(self, text: str) -> list[str]:
        if len(text) <= MAX_PROMPT_CHARS:
            return [text]
        chunks: list[str] = []
        cur = ""
        for line in text.split("\n"):
            while len(line) > MAX_PROMPT_CHARS:
                if cur:
                    chunks.append(cur)
                    cur = ""
                chunks.append(line[:MAX_PROMPT_CHARS])
                line = line[MAX_PROMPT_CHARS:]
            if cur and len(cur) + 1 + len(line) > MAX_PROMPT_CHARS:
                chunks.append(cur)
                cur = line
            else:
                cur = f"{cur}\n{line}" if cur else line
        if cur:
            chunks.append(cur)
        return chunks

    async def _enqueue_prompt(self, text: str) -> None:
        text = text.strip()
        if not text:
            return
        for chunk in self._split_text(text):
            self.jobs.put_nowait(_PromptJob(chunk))
        if self.active_turn is not None and not self._queued_notified:
            self._queued_notified = True
            await self._send_notice("⏳ Queued — will run after the current turn.")

    async def _process_files(self, files: list[IncomingFile], caption: str) -> None:
        if not files:
            return
        saved_lines: list[str] = []
        failed_lines: list[str] = []
        for f in files:
            rel, err, size, mime, name = await self._download_one(f)
            if err is None:
                self.db.add_pending(
                    self.chat_id, self.thread_id, rel,
                    original_name=name, mime=mime, size=size, status="ready",
                )
                saved_lines.append(f"• <code>{esc(name)}</code> · {esc(mime or '?')} · {utils.human_size(size)}")
            else:
                self.db.add_pending(
                    self.chat_id, self.thread_id, "",
                    original_name=name, mime=mime, size=size, status="failed", error=err,
                )
                failed_lines.append(f"• <code>{esc(name)}</code> · {esc(err[:120])}")
        lines: list[str] = []
        if saved_lines:
            lines.append(f"📎 <b>Saved {len(saved_lines)} file{'s' if len(saved_lines) != 1 else ''}</b> → <code>uploads/</code>")
            lines.extend(saved_lines)
            lines.append("Send your question/instruction when ready (or attach a caption to the file).")
        if failed_lines:
            lines.append(f"⚠️ <b>{len(failed_lines)} upload{'s' if len(failed_lines) != 1 else ''} failed</b> (not saved):")
            lines.extend(failed_lines)
        if lines:
            await self._send_notice("\n".join(lines))
        if caption:
            await self._enqueue_prompt(caption)
        self._ws_cache = None
        await self.refresh_card()

    async def _download_one(self, f: IncomingFile) -> tuple[str, str | None, int | None, str | None, str]:
        safe = utils.sanitize_filename(f.file_name or f"{f.kind}_{int(time.time())}")
        uploads = self.workspace / "uploads"
        uploads.mkdir(parents=True, exist_ok=True)
        stamp = time.strftime("%Y%m%d-%H%M%S")
        dest = uploads / f"{stamp}_{safe}"
        i = 1
        while dest.exists():
            dest = uploads / f"{stamp}_{i}_{safe}"
            i += 1
        name = f.file_name or dest.name
        try:
            await self.ui.save_file(f.file_id, str(dest))
            size = dest.stat().st_size
            mime = f.mime or _guess_mime(dest)
            return dest.relative_to(self.workspace).as_posix(), None, size, mime, name
        except Exception as e:
            logger.warning("download failed for %s: %s", name, e)
            return "", f"download error: {e}"[:200], f.size, f.mime, name

    async def _send_notice(self, html: str) -> None:
        try:
            await self.ui.send_text(self.chat_id, self.thread_id, html, parse_mode="HTML")
        except Exception:
            logger.debug("notice send failed", exc_info=True)

    # -- worker / turns --------------------------------------------------------

    async def _worker_loop(self) -> None:
        while True:
            job = await self.jobs.get()
            texts = [job.text]
            while True:
                try:
                    nj = self.jobs.get_nowait()
                except asyncio.QueueEmpty:
                    break
                texts.append(nj.text)
            prompt = "\n\n".join(t.strip() for t in texts if t and t.strip())
            if not prompt:
                continue
            try:
                await self._run_turn(prompt)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("turn crashed")
                await self._send_notice("❌ <b>Internal error</b> while running the turn (see logs).")
                try:
                    await self.refresh_card()
                except Exception:
                    pass

    async def _run_turn(self, user_text: str) -> None:
        pending = self.db.list_pending(self.chat_id, self.thread_id)
        manifest = build_manifest(pending)
        self.db.clear_pending(self.chat_id, self.thread_id)
        prompt = (manifest + "\n\n" + user_text) if manifest else user_text
        if len(prompt.encode("utf-8")) > MAX_PROMPT_BYTES:
            await self._send_notice("❌ Prompt too large after adding the upload manifest — please split the message.")
            return

        attachments: list[Path] = []
        for p in pending:
            if p.status == "ready" and is_image_file(p):
                ap = self.workspace / p.path
                if ap.is_file():
                    attachments.append(ap)

        if not self.session_id:
            self.session_id = str(uuid.uuid4())
            self.db.update_topic(self.chat_id, self.thread_id, session_id=self.session_id, session_started=0)

        turn_id = uuid.uuid4().hex[:12]
        stop_event = asyncio.Event()
        self.active_turn = {"id": turn_id, "stop": stop_event, "started": time.time()}
        self._queued_notified = False
        try:
            await self.refresh_card()

            async def _on_init(info: dict) -> None:
                fields: dict[str, Any] = {"session_started": 1}
                sid = info.get("session_id")
                if sid and sid != self.session_id:
                    self.session_id = str(sid)
                    fields["session_id"] = str(sid)
                if info.get("model"):
                    self.last_model_label = str(info["model"])
                    fields["last_model_label"] = self.last_model_label
                self.session_started = True
                self.db.update_topic(self.chat_id, self.thread_id, **fields)

            outcome = None
            for _attempt in range(2):
                runner = TurnRunner(
                    cfg=self.cfg,
                    workspace=self.workspace,
                    session_id=self.session_id,
                    session_started=self.session_started,
                    model=self.effective_model(),
                    effort=self.effective_effort(),
                    attachments=attachments,
                    prompt=prompt,
                    ui=self.ui,
                    chat_id=self.chat_id,
                    thread_id=self.thread_id,
                    stop_event=stop_event,
                    on_init=_on_init,
                    turn_id=turn_id,
                )
                outcome = await runner.run()
                if (
                    not outcome.ok
                    and not outcome.stopped
                    and not self.session_started
                    and outcome.error
                    and "already in use" in outcome.error.lower()
                ):
                    # CLI session exists although the DB thought it was new: resume instead.
                    self.session_started = True
                    self.db.update_topic(self.chat_id, self.thread_id, session_started=1)
                    continue
                break
            assert outcome is not None
        finally:
            self.active_turn = None
        await self.refresh_card()
        if outcome.ok:
            await self._deliver_outbox()

    async def _deliver_outbox(self) -> None:
        files = utils.scan_outbox(self.workspace)
        if not files:
            return
        sent: list[Path] = []
        for f in files[:20]:
            if await self._send_file_path(f):
                sent.append(f)
        if sent:
            utils.archive_sent_files(self.workspace, sent)
            self._ws_cache = None

    async def _upload_notice(self, html: str) -> int | None:
        try:
            return await self.ui.send_text(self.chat_id, self.thread_id, html, parse_mode="HTML")
        except Exception:
            logger.debug("upload notice send failed", exc_info=True)
            return None

    async def _close_upload_notice(self, notice_id: int | None, error_html: str | None) -> None:
        if error_html is not None:
            if notice_id is not None:
                try:
                    await self.ui.edit_text(
                        self.chat_id, notice_id, error_html, parse_mode="HTML", reply_markup=None,
                    )
                    return
                except Exception:
                    logger.debug("upload error edit failed", exc_info=True)
            await self._send_notice(error_html)
            return
        if notice_id is not None:
            try:
                await self.ui.delete_message(self.chat_id, notice_id)
            except Exception:
                logger.debug("upload notice delete failed", exc_info=True)

    async def _upload_action_loop(self, stop: asyncio.Event) -> None:
        try:
            while True:
                try:
                    await asyncio.wait_for(stop.wait(), timeout=4.0)
                    return
                except asyncio.TimeoutError:
                    pass
                try:
                    await self.ui.send_action(self.chat_id, self.thread_id, "upload_document")
                except Exception:
                    pass
        except asyncio.CancelledError:
            pass

    async def _send_file_path(self, path: Path) -> bool:
        try:
            st = path.stat()
        except OSError:
            await self._send_notice(f"❌ File missing: <code>{esc(path.name)}</code>")
            return False
        name = path.name
        limit = self.cfg.max_upload_bytes
        n_parts = max(1, (st.st_size + limit - 1) // limit)
        detail = utils.human_size(st.st_size)
        if n_parts > 1:
            detail += f" in {n_parts} parts"
        try:
            await self.ui.send_action(self.chat_id, self.thread_id, "upload_document")
        except Exception:
            pass
        notice_id = await self._upload_notice(
            f"📥 <b>Downloading…</b> <code>{esc(name)}</code> · {detail}"
        )
        stop_action = asyncio.Event()
        action_task = asyncio.create_task(self._upload_action_loop(stop_action))
        part_paths: list[Path] = []
        parts_dir = self.workspace / ".tmp_send"
        try:
            if n_parts == 1:
                try:
                    await self.ui.send_document(
                        self.chat_id, self.thread_id, str(path),
                        caption=f"{name} · {utils.human_size(st.st_size)}",
                    )
                except Exception as e:
                    await self._close_upload_notice(
                        notice_id, f"❌ Could not send <code>{esc(name)}</code>: {esc(str(e)[:200])}"
                    )
                    return False
                await self._close_upload_notice(notice_id, None)
                return True

            # Split large file into parts (raw byte chunks, concatenate to restore).
            parts_dir.mkdir(exist_ok=True)
            try:
                total = st.st_size
                with open(path, "rb") as src:
                    for i in range(n_parts):
                        part = parts_dir / f"{name}.part{i + 1:03d}"
                        part_paths.append(part)
                        remaining = min(limit, total - i * limit)
                        with open(part, "wb") as dst:
                            while remaining > 0:
                                buf = src.read(min(1024 * 1024, remaining))
                                if not buf:
                                    break
                                dst.write(buf)
                                remaining -= len(buf)
                for i, part in enumerate(part_paths, 1):
                    cap = f"{name} · part {i}/{n_parts} · {utils.human_size(part.stat().st_size)}"
                    if i == 1:
                        cap += " — reassemble in order (cat parts > file)"
                    await self.ui.send_document(self.chat_id, self.thread_id, str(part), caption=cap)
            except Exception as e:
                await self._close_upload_notice(
                    notice_id, f"❌ Failed sending split file <code>{esc(name)}</code>: {esc(str(e)[:200])}"
                )
                return False
            await self._close_upload_notice(notice_id, None)
            return True
        finally:
            stop_action.set()
            action_task.cancel()
            try:
                await action_task
            except (asyncio.CancelledError, Exception):
                pass
            for p in part_paths:
                try:
                    p.unlink()
                except OSError:
                    pass
            if part_paths:
                try:
                    parts_dir.rmdir()
                except OSError:
                    pass

    # -- workspace file commands -------------------------------------------

    async def send_workspace_file(self, relpath: str) -> None:
        relpath = (relpath or "").strip().strip("\"'")
        if not relpath:
            await self._send_notice("No file selected. Reopen 📁 Files from the control panel.")
            return
        p = (self.workspace / relpath).resolve()
        if not utils.is_within(p, self.workspace) or not p.is_file():
            await self._send_notice(f"❌ File not found inside workspace: <code>{esc(relpath)}</code>")
            return
        await self._send_file_path(p)

    # -- clear -------------------------------------------------------------

    def _separator_html(self, note: str) -> str:
        return (
            "━━━━━━━━━━━━━━━━━━\n"
            "<b>🆕 NEW SESSION</b>\n"
            "━━━━━━━━━━━━━━━━━━\n"
            "🧹 Conversation history deleted from the server — cannot be recovered.\n"
            f"{note}\n"
            f"🤖 Model: <b>{esc(self.model_display())}</b> · 🎚 Effort: <b>{esc(self.effort_display())}</b>"
        )

    async def clear(self, *, delete_files: bool, edit_message_id: int | None = None) -> None:
        # Drop anything still buffered/queued (caller ensures we are idle).
        while True:
            try:
                self.ingest_q.get_nowait()
            except asyncio.QueueEmpty:
                break
        while True:
            try:
                self.jobs.get_nowait()
            except asyncio.QueueEmpty:
                break
        old_sid = self.session_id
        archived = 0
        if delete_files:
            file_count, total = utils.clear_workspace(self.workspace)
            note = f"🗑 Workspace deleted: {file_count} files ({utils.human_size(total)}) — cannot be recovered."
        else:
            archived = utils.archive_outbox(self.workspace)
            kept, total = utils.count_workspace_files(self.workspace)
            note = f"📁 Workspace files kept: {kept} files ({utils.human_size(total)})."
            if archived:
                note += f" {archived} pending outbox file{'s' if archived != 1 else ''} archived (not sent)."
        utils.delete_cli_session(self.cfg.qoder_home, self.workspace, old_sid)
        if delete_files:
            utils.delete_cli_project(self.cfg.qoder_home, self.workspace)
        self.db.clear_pending(self.chat_id, self.thread_id)
        new_sid = str(uuid.uuid4())
        self.db.update_topic(
            self.chat_id, self.thread_id, session_id=new_sid, session_started=0, last_model_label=None,
        )
        self._reload()
        self._ws_cache = None
        sep = self._separator_html(note)
        try:
            if edit_message_id is not None:
                await self.ui.edit_text(self.chat_id, edit_message_id, sep, parse_mode="HTML", reply_markup=None)
            else:
                await self.ui.send_text(self.chat_id, self.thread_id, sep, parse_mode="HTML")
        except Exception:
            logger.debug("separator send failed", exc_info=True)
        await self.refresh_card()

    # -- model / effort -------------------------------------------------------

    async def set_model(self, model_id: str | None) -> str:
        self.model = model_id
        self.db.update_topic(self.chat_id, self.thread_id, model=model_id)
        await self.refresh_card()
        return self.mgr.model_label(model_id)

    async def set_effort(self, effort: str | None) -> None:
        # "none" is the synthetic level shown for models without effort
        # capabilities; storing it would pass an invalid --reasoning-effort none.
        if effort == "none":
            effort = None
        self.effort = effort
        self.db.update_topic(self.chat_id, self.thread_id, effort=effort)
        await self.refresh_card()

    def effective_model(self) -> str | None:
        if self.model:
            return self.model
        return self.cfg.default_model or None

    def effective_effort(self) -> str | None:
        if self.effort and self.effort != "none":
            return self.effort
        mid = self.effective_model() or self.mgr.cli_default_model
        if mid and mid in self.mgr.effort_caps:
            return self.cfg.default_effort or None
        return None

    def effort_display(self) -> str:
        eff = self.effective_effort()
        if eff:
            return eff
        mid = self.effective_model() or self.mgr.cli_default_model
        if not (mid and mid in self.mgr.effort_caps):
            return "none"
        return "CLI default"

    def available_efforts(self) -> list[str]:
        return self.mgr.effort_levels(self.effective_model())

    def model_display(self) -> str:
        eff = self.effective_model()
        if eff:
            return self.mgr.model_label(eff)
        if self.last_model_label:
            return self.last_model_label
        return "CLI default"

    def state_label(self) -> str:
        if self.active_turn is not None:
            return "💭 thinking…"
        if self._ingest_holding or not self.jobs.empty() or not self.ingest_q.empty():
            return "⏳ queued"
        return "🟢 idle"

    def location_label(self) -> str:
        if self.chat_id > 0:
            return "DM"
        if self.topic_name:
            return self.topic_name
        if self.thread_id:
            return f"Topic {self.thread_id}"
        return "General"

    # -- card ------------------------------------------------------------------

    def _workspace_stats(self) -> tuple[int, int]:
        now = time.monotonic()
        if self._ws_cache is not None and now - self._ws_cache[0] < 5.0:
            return self._ws_cache[1], self._ws_cache[2]
        count, total = utils.count_workspace_files(self.workspace)
        self._ws_cache = (now, count, total)
        return count, total

    def card_text(self) -> str:
        pending = len(self.db.list_pending(self.chat_id, self.thread_id))
        files, _ = self._workspace_stats()
        pending_txt = ""
        if pending:
            pending_txt = f" · {pending} pending upload{'s' if pending != 1 else ''}"
        lines = [
            f"📌 <b>Status</b> · {self.state_label()}",
            f"💬 {esc(self.location_label())} · 📁 {files} files{pending_txt}",
            f"🤖 <b>{esc(self.model_display())}</b> · 🎚 effort: <b>{esc(self.effort_display())}</b>",
        ]
        return "\n".join(lines)

    async def ensure_card(self) -> None:
        if self.card_message_id:
            return
        await self.refresh_card()

    async def refresh_card(self) -> None:
        text = self.card_text()
        card_markup = kb_card_menu() if self.chat_id < 0 else None
        old_id: int | None = None
        if self.card_message_id is not None:
            try:
                await self.ui.edit_text(
                    self.chat_id, self.card_message_id, text, parse_mode="HTML", reply_markup=card_markup,
                )
                return
            except Exception as e:
                err = str(e).lower()
                missing = any(k in err for k in (
                    "not found", "message_id_invalid", "message to edit not found",
                    "message can't be edited", "message cannot be edited",
                ))
                if not missing:
                    # Transient error (flood/network/etc.): keep the existing card, don't re-pin.
                    logger.warning("card edit failed (%s); keeping existing card", e)
                    return
                logger.warning("card message %s is gone (%s); recreating", self.card_message_id, e)
                old_id = self.card_message_id
                self.card_message_id = None
                self.db.update_topic(self.chat_id, self.thread_id, card_message_id=None)
        try:
            msg_id = await self.ui.send_text(
                self.chat_id, self.thread_id, text, parse_mode="HTML", reply_markup=card_markup,
            )
        except Exception:
            logger.debug("card send failed", exc_info=True)
            return
        self.card_message_id = msg_id
        self.db.update_topic(self.chat_id, self.thread_id, card_message_id=msg_id)
        if old_id is not None:
            try:
                await self.ui.unpin_message(self.chat_id, old_id)
            except Exception:
                pass
        try:
            await self.ui.pin_message(self.chat_id, msg_id)
        except Exception:
            pass

    # -- shutdown --------------------------------------------------------------

    async def shutdown(self) -> None:
        tasks = [t for t in (self._ingest_task, self._worker_task) if t is not None and not t.done()]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._ingest_task = None
        self._worker_task = None




class TopicManager:
    def __init__(self, cfg: Config, db: Database, ui: Messenger):
        self.cfg = cfg
        self.db = db
        self.ui = ui
        self.catalog: list[ModelEntry] = load_catalog(cfg)
        caps, cli_default = load_effort_info(cfg)
        self.cli_default_model: str | None = cli_default
        self.effort_caps: dict[str, tuple[str, ...]] = dict(caps)
        for e in self.catalog:
            if e.efforts:
                self.effort_caps[e.id] = e.efforts
        self._topics: dict[tuple[int, int], Topic] = {}
        Path(cfg.workspace_root).mkdir(parents=True, exist_ok=True)  # type: ignore[arg-type]

    def model_label(self, model_id: str | None) -> str:
        return model_label(self.catalog, model_id)

    def effort_levels(self, model_id: str | None) -> list[str]:
        mid = model_id or self.cli_default_model
        caps = self.effort_caps.get(mid) if mid else None
        if caps:
            return list(caps)
        # No effort levels known for this model (thinking disabled / unknown model)
        return ["none"]

    def get(self, chat_id: int, thread_id: int) -> Topic | None:
        return self._topics.get((chat_id, thread_id))

    def get_or_create(self, *, chat_id: int, thread_id: int, is_dm: bool,
                      topic_name: str | None = None) -> Topic:
        key = (chat_id, thread_id)
        t = self._topics.get(key)
        if t is not None:
            if topic_name and not t.topic_name:
                t.topic_name = topic_name
                self.db.update_topic(chat_id, thread_id, topic_name=topic_name)
            return t
        row = self.db.get_topic(chat_id, thread_id)
        if row is None:
            ws = self._make_workspace(chat_id, thread_id, is_dm=is_dm, topic_name=topic_name)
            row = self.db.create_topic(
                chat_id, thread_id, str(ws), session_id=str(uuid.uuid4()), topic_name=topic_name,
            )
            self._ensure_dirs(Path(row.workspace))
        t = Topic(self, row)
        self._topics[key] = t
        return t

    def on_topic_created(self, chat_id: int, thread_id: int, name: str | None) -> Topic:
        return self.get_or_create(chat_id=chat_id, thread_id=thread_id, is_dm=False, topic_name=name)

    def _make_workspace(self, chat_id: int, thread_id: int, *, is_dm: bool, topic_name: str | None) -> Path:
        root = Path(self.cfg.workspace_root)  # type: ignore[arg-type]
        if is_dm:
            return root / f"dm_{chat_id}"
        base = "general" if thread_id == 0 else f"t{thread_id}"
        slug = utils.slugify(topic_name)
        if slug:
            base = f"{base}_{slug}"
        return root / f"g{chat_id}" / base

    @staticmethod
    def _ensure_dirs(ws: Path) -> None:
        ws.mkdir(parents=True, exist_ok=True)
        (ws / "uploads").mkdir(exist_ok=True)
        (ws / "outbox").mkdir(exist_ok=True)

    async def shutdown(self) -> None:
        for t in list(self._topics.values()):
            await t.shutdown()
