from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from typing import Any

from .ui import Messenger, esc, kb_stop, md_to_html, split_markdown

logger = logging.getLogger(__name__)

_UNSET = object()


@dataclass
class TurnOutcome:
    ok: bool = False
    stopped: bool = False
    error: str | None = None
    result_text: str | None = None
    duration_s: float = 0.0
    num_turns: int = 0
    tool_count: int = 0
    session_id: str | None = None
    init_model_label: str | None = None
    init_seen: bool = False
    raw_result: dict | None = None
    stderr_tail: str = ""


class ThrottledMessage:
    """A single Telegram message whose edits are coalesced/throttled."""

    def __init__(self, ui: Messenger, chat_id: int, thread_id: int, *, min_interval: float = 1.25,
                 parse_mode: str = "HTML"):
        self.ui = ui
        self.chat_id = chat_id
        self.thread_id = thread_id
        self.min_interval = min_interval
        self.parse_mode = parse_mode
        self.msg_id: int | None = None
        self._text: str | None = None
        self._markup: Any = _UNSET
        self._dirty = False
        self._closed = False
        self._last = 0.0
        self._lock = asyncio.Lock()
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._loop())

    async def _loop(self) -> None:
        try:
            while not self._closed:
                await asyncio.sleep(0.2)
                if self._closed:
                    break
                if self._dirty and (time.monotonic() - self._last) >= self.min_interval:
                    await self._flush()
        except asyncio.CancelledError:
            pass

    async def update(self, text: str, *, markup: Any = _UNSET) -> None:
        if self._closed:
            return
        self._text = text
        if markup is not _UNSET:
            self._markup = markup
        self._dirty = True
        if self.msg_id is None:
            await self._flush()

    async def _flush(self) -> None:
        async with self._lock:
            text = self._text or ""
            if self.msg_id is not None and not self._dirty:
                return
            self._dirty = False
            if self.msg_id is None and not text:
                return
            markup = None if self._markup is _UNSET else self._markup
            self._last = time.monotonic()
            try:
                if self.msg_id is None:
                    self.msg_id = await self.ui.send_text(
                        self.chat_id, self.thread_id, text, parse_mode=self.parse_mode, reply_markup=markup
                    )
                else:
                    await self.ui.edit_text(
                        self.chat_id, self.msg_id, text, parse_mode=self.parse_mode, reply_markup=markup
                    )
            except Exception:
                logger.debug("telegram message update failed", exc_info=True)

    async def flush(self) -> None:
        if self._dirty:
            await self._flush()

    async def close(self, *, final_text: str | None = None, final_markup: Any = _UNSET,
                    delete: bool = False) -> int | None:
        self._closed = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None
        if delete:
            if self.msg_id is not None:
                try:
                    await self.ui.delete_message(self.chat_id, self.msg_id)
                except Exception:
                    logger.debug("delete message failed", exc_info=True)
            return self.msg_id
        if final_text is not None:
            self._text = final_text
        if final_markup is not _UNSET:
            self._markup = final_markup
        self._dirty = True
        await self._flush()
        return self.msg_id


def _tool_brief(name: str, inp: Any) -> str:
    try:
        if not isinstance(inp, dict):
            return str(inp)[:220]
        if name == "Bash":
            return str(inp.get("command", ""))[:220]
        for key in ("file_path", "path", "notebook_path", "url", "query", "pattern", "description"):
            if key in inp:
                return f"{key}: {inp[key]}"[:220]
        return json.dumps(inp, ensure_ascii=False)[:220]
    except Exception:
        return ""


class TurnRenderer:
    """Renders one CLI turn into Telegram messages.

    One live block per turn: ``💭 Thinking… · 0:05`` with the thinking tail
    (expandable blockquote), elapsed timer and a Stop button. On success it
    turns into ``✅ Done …`` (deleted after the ephemeral TTL); on stop/failure
    it becomes ``⏹ Stopped`` / ``❌ Failed`` and is kept. Tool cards and the
    streaming answer are separate messages.
    """

    def __init__(self, ui: Messenger, chat_id: int, thread_id: int, turn_id: str,
                 *, thinking_tail: int = 800, live_limit: int = 3800, ephemeral_ttl_s: float = 8.0):
        self.ui = ui
        self.chat_id = chat_id
        self.thread_id = thread_id
        self.turn_id = turn_id
        self.thinking_tail = thinking_tail
        self.live_limit = live_limit
        self.ephemeral_ttl_s = ephemeral_ttl_s
        self._cleanup_tasks: list[asyncio.Task] = []
        self.live = ThrottledMessage(ui, chat_id, thread_id, min_interval=1.0)
        self.answer = ThrottledMessage(ui, chat_id, thread_id, min_interval=1.2)
        self.thinking_buf = ""
        self.answer_buf = ""
        self.tools: dict[str, dict[str, Any]] = {}
        self.tool_count = 0
        self.phase = ""
        self.t0 = time.monotonic()
        self._tasks: list[asyncio.Task] = []
        self._finished = False

    # -- lifecycle -------------------------------------------------------

    async def start(self) -> None:
        for ed in (self.live, self.answer):
            ed.start()
        try:
            await self.ui.send_action(self.chat_id, self.thread_id, "typing")
        except Exception:
            pass
        await self.live.update(self._live_html(), markup=kb_stop(self.turn_id))
        self._tasks.append(asyncio.create_task(self._pulse()))

    def _live_html(self) -> str:
        elapsed = int(time.monotonic() - self.t0)
        has_thinking = bool(self.thinking_buf.strip())
        label = "💭 <b>Thinking…</b>" if has_thinking else "⏳ <b>Working…</b>"
        s = f"{label} · {elapsed // 60}:{elapsed % 60:02d}"
        if self.phase:
            s += f" · {esc(self.phase)}"
        if has_thinking:
            tail = self.thinking_buf[-self.thinking_tail:]
            s += "\n<blockquote expandable>" + esc(tail) + "</blockquote>"
        return s

    async def _pulse(self) -> None:
        try:
            tick = 0
            while not self._finished:
                await asyncio.sleep(1.0)
                if self._finished:
                    break
                tick += 1
                await self.live.update(self._live_html())
                if tick % 4 == 0:
                    try:
                        await self.ui.send_action(self.chat_id, self.thread_id, "typing")
                    except Exception:
                        pass
        except asyncio.CancelledError:
            pass

    def _schedule_delete(self, msg_id: int | None) -> None:
        if not msg_id or self.ephemeral_ttl_s <= 0:
            return
        ttl = self.ephemeral_ttl_s

        async def _later() -> None:
            try:
                await asyncio.sleep(ttl)
                await self.ui.delete_message(self.chat_id, msg_id)
            except Exception:
                pass

        task = asyncio.create_task(_later())
        self._cleanup_tasks.append(task)

        def _drop(t: asyncio.Task) -> None:
            try:
                self._cleanup_tasks.remove(t)
            except ValueError:
                pass

        task.add_done_callback(_drop)

    # -- stream handlers ---------------------------------------------------

    async def add_thinking(self, delta: str) -> None:
        if not delta or self._finished:
            return
        self.thinking_buf += delta
        await self.live.update(self._live_html())

    async def add_text(self, delta: str, *, sep: bool = False) -> None:
        if not delta or self._finished:
            return
        if sep and self.answer_buf.strip():
            self.answer_buf += "\n\n"
        self.answer_buf += delta
        preview = self.answer_buf
        if len(preview) > self.live_limit:
            preview = preview[: self.live_limit] + "…"
        await self.answer.update(md_to_html(preview))

    async def on_tool_start(self, tool_use_id: str, name: str, input_obj: Any) -> None:
        if self._finished:
            return
        self.tool_count += 1
        self.phase = f"🔧 {name}"
        await self.live.update(self._live_html())
        brief = _tool_brief(name, input_obj)
        text = f"🔧 <b>{esc(name)}</b>\n<blockquote expandable><code>{esc(brief)}</code></blockquote>"
        msg_id: int | None = None
        try:
            msg_id = await self.ui.send_text(self.chat_id, self.thread_id, text, parse_mode="HTML")
        except Exception:
            logger.debug("tool message send failed", exc_info=True)
        self.tools[tool_use_id] = {"msg_id": msg_id, "name": name, "t0": time.monotonic()}

    async def on_tool_result(self, tool_use_id: str, preview: str, is_error: bool) -> None:
        if self._finished:
            return
        t = self.tools.get(tool_use_id)
        if not t:
            return
        dur = time.monotonic() - t["t0"]
        icon = "❌" if is_error else "✅"
        text = f"{icon} <b>{esc(t['name'])}</b> · {dur:.1f}s"
        pv = (preview or "").strip()
        if pv:
            if len(pv) > 350:
                pv = pv[:350] + "…"
            text += f"\n<blockquote expandable><code>{esc(pv)}</code></blockquote>"
        if t.get("msg_id") is not None:
            try:
                await self.ui.edit_text(self.chat_id, t["msg_id"], text, parse_mode="HTML")
            except Exception:
                logger.debug("tool message edit failed", exc_info=True)
            if not t.get("scheduled"):
                t["scheduled"] = True
                self._schedule_delete(t["msg_id"])
        self.phase = ""
        await self.live.update(self._live_html())

    # -- finish --------------------------------------------------------------

    async def finish(self, *, ok: bool, stopped: bool, error: str | None, result_text: str | None,
                     duration_s: float, tool_count: int, num_turns: int,
                     result: dict | None = None) -> None:
        if self._finished:
            return
        self._finished = True
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._tasks = []

        # Final answer text.
        final_md = self.answer_buf if self.answer_buf.strip() else (result_text or "")
        if final_md.strip():
            chunks = split_markdown(final_md, 3800)
            first_html = md_to_html(chunks[0])
            await self.answer.close(final_text=first_html, final_markup=None)
            for ch in chunks[1:]:
                try:
                    await self.ui.send_text(self.chat_id, self.thread_id, md_to_html(ch), parse_mode="HTML")
                except Exception:
                    logger.debug("answer chunk send failed", exc_info=True)
        else:
            await self.answer.close()

        # Final live block (Stop button removed).
        dur = duration_s
        if stopped:
            final = f"⏹ <b>Stopped</b> · {dur:.1f}s"
        elif ok:
            final = f"✅ <b>Done</b> · {dur:.1f}s"
            if tool_count:
                final += f" · {tool_count} tools"
            if self.thinking_buf.strip():
                # keep the thinking tail visible until the message auto-deletes
                final += "\n<blockquote expandable>" + esc(self.thinking_buf[-self.thinking_tail:]) + "</blockquote>"
        else:
            final = f"❌ <b>Failed</b> · {dur:.1f}s"
        await self.live.close(final_text=final, final_markup=None)
        if ok:
            # Keep Stopped/Failed blocks; only successful Done blocks self-erase.
            self._schedule_delete(self.live.msg_id)
        for t in self.tools.values():
            mid = t.get("msg_id")
            if mid is not None and not t.get("scheduled"):
                t["scheduled"] = True
                self._schedule_delete(mid)

        if not ok and not stopped and error:
            err = error.strip()
            if len(err) > 1500:
                err = err[:1500] + "…"
            try:
                await self.ui.send_text(
                    self.chat_id, self.thread_id,
                    "❌ <b>Agent error</b>\n<blockquote expandable>" + esc(err) + "</blockquote>",
                    parse_mode="HTML",
                )
            except Exception:
                logger.debug("error notice send failed", exc_info=True)
