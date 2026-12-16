from __future__ import annotations

import html as _html
import re
from typing import Any, Protocol, runtime_checkable

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, KeyboardButton, ReplyKeyboardMarkup


# ---------------------------------------------------------------------------
# Text formatting helpers
# ---------------------------------------------------------------------------

def esc(s: str | None) -> str:
    return _html.escape(s or "", quote=False)


_TAG_RE = re.compile(r"<[^>]+>")


def strip_html(s: str) -> str:
    return _html.unescape(_TAG_RE.sub("", s))


def _inline_md_to_html(s: str) -> str:
    """Convert inline markdown (already HTML-escaped) to Telegram HTML."""
    stash: list[str] = []

    def put(x: str) -> str:
        stash.append(x)
        return f"\x00{len(stash) - 1}\x00"

    # inline code first (protect contents)
    s = re.sub(r"`([^`\n]+)`", lambda m: put("<code>" + m.group(1) + "</code>"), s)

    # links
    def _link(m: re.Match[str]) -> str:
        label, url = m.group(1), m.group(2)
        if url.startswith(("http://", "https://")):
            return put(f'<a href="{url}">{label}</a>')
        return m.group(0)

    s = re.sub(r"\[([^\]\n]+)\]\((https?://[^)\s]+)\)", _link, s)

    # bold
    s = re.sub(r"\*\*([^*\n]+)\*\*", r"<b>\1</b>", s)

    for i, piece in enumerate(stash):
        s = s.replace(f"\x00{i}\x00", piece)
    return s


def md_to_html(md: str) -> str:
    """Best-effort conversion of model markdown to Telegram-safe HTML."""
    out: list[str] = []
    fence_buf: list[str] = []
    in_fence = False
    for line in md.split("\n"):
        stripped = line.strip()
        if stripped.startswith("```"):
            if in_fence:
                out.append("<pre><code>" + esc("\n".join(fence_buf)) + "</code></pre>")
                fence_buf = []
                in_fence = False
            else:
                in_fence = True
                fence_buf = []
            continue
        if in_fence:
            fence_buf.append(line)
            continue
        m = re.match(r"^(#{1,6})\s+(.*)$", line)
        if m:
            out.append("<b>" + _inline_md_to_html(esc(m.group(2))) + "</b>")
            continue
        out.append(_inline_md_to_html(esc(line)))
    if in_fence and fence_buf:
        out.append("<pre><code>" + esc("\n".join(fence_buf)) + "</code></pre>")
    return "\n".join(out)


def _render_chunk(lines: list[str], starts_in_fence: bool, ends_in_fence: bool) -> str:
    prefix = "```\n" if starts_in_fence else ""
    suffix = "\n```" if ends_in_fence else ""
    return prefix + "\n".join(lines) + suffix


def split_markdown(md: str, max_html: int = 3800) -> list[str]:
    """Split markdown into chunks whose converted HTML stays under max_html."""
    if not md:
        return []
    if len(md_to_html(md)) <= max_html:
        return [md]

    chunks: list[str] = []
    cur: list[str] = []
    in_fence = False
    cur_starts_in_fence = False

    def flush() -> None:
        nonlocal cur, cur_starts_in_fence
        if cur:
            chunks.append(_render_chunk(cur, cur_starts_in_fence, in_fence))
            cur = []
            cur_starts_in_fence = in_fence

    for raw_line in md.split("\n"):
        line = raw_line
        is_fence_line = line.lstrip().startswith("```")
        cand = cur + [line]
        cand_in_fence = (not in_fence) if is_fence_line else in_fence
        cand_text = _render_chunk(cand, cur_starts_in_fence, cand_in_fence)
        if cur and len(md_to_html(cand_text)) > max_html:
            flush()
            cand = [line]
            cand_in_fence = (not in_fence) if is_fence_line else in_fence
            cand_text = _render_chunk(cand, cur_starts_in_fence, cand_in_fence)

        if len(md_to_html(cand_text)) > max_html:
            # single line too big: hard-split characters
            rest = line
            while rest:
                lo, hi, best = 1, len(rest), 1
                while lo <= hi:
                    mid = (lo + hi) // 2
                    t = _render_chunk([rest[:mid]], cur_starts_in_fence, cand_in_fence)
                    if len(md_to_html(t)) <= max_html:
                        best = mid
                        lo = mid + 1
                    else:
                        hi = mid - 1
                cur.append(rest[:best])
                rest = rest[best:]
                if is_fence_line:
                    in_fence = not in_fence
                    is_fence_line = False
                    cand_in_fence = in_fence
                flush()
            continue

        cur = cand
        in_fence = cand_in_fence

    flush()
    return [c for c in chunks if c.strip()]


# ---------------------------------------------------------------------------
# Keyboards
# ---------------------------------------------------------------------------

def kb_card_menu() -> InlineKeyboardMarkup:
    """Single inline "☰ Menu" button shown on the pinned Status card in groups/topics."""
    return InlineKeyboardMarkup([[InlineKeyboardButton("☰ Menu", callback_data="menu:open")]])


def kb_stop(turn_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("⏹ Stop", callback_data=f"stop:{turn_id}")]])


# ---------------------------------------------------------------------------
# Messenger abstraction (PTB adapter in telegram_bot.py; fake in tests)
# ---------------------------------------------------------------------------

@runtime_checkable
class Messenger(Protocol):
    async def send_text(self, chat_id: int, thread_id: int, text: str, *, parse_mode: str | None = "HTML",
                        reply_markup: Any = None, silent: bool = False) -> int: ...

    async def edit_text(self, chat_id: int, message_id: int, text: str, *, parse_mode: str | None = "HTML",
                        reply_markup: Any = None) -> None: ...

    async def delete_message(self, chat_id: int, message_id: int) -> None: ...

    async def send_document(self, chat_id: int, thread_id: int, path: str, *, caption: str | None = None,
                            parse_mode: str | None = "HTML", reply_markup: Any = None) -> int: ...

    async def send_action(self, chat_id: int, thread_id: int, action: str = "typing") -> None: ...

    async def pin_message(self, chat_id: int, message_id: int) -> None: ...

    async def unpin_message(self, chat_id: int, message_id: int) -> None: ...

    async def answer_callback(self, callback_id: str, text: str | None = None, show_alert: bool = False) -> None: ...

    async def save_file(self, file_id: str, dest: str) -> None: ...
