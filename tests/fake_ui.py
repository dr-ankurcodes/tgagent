from __future__ import annotations

import itertools
import os
from pathlib import Path
from typing import Any


class FakeMessenger:
    """In-memory Messenger used by tests and the smoke script."""

    def __init__(self) -> None:
        self._ids = itertools.count(1)
        self.messages: dict[int, dict[str, Any]] = {}
        self.documents: list[dict[str, Any]] = []
        self.actions: list[tuple[int, int, str]] = []
        self.pinned: list[tuple[int, int]] = []
        self.unpinned: list[tuple[int, int]] = []
        self.callbacks: list[tuple[str, str | None, bool]] = []
        self.file_sources: dict[str, bytes | Exception] = {}
        self.saved_files: list[tuple[str, str]] = []

    async def send_text(self, chat_id: int, thread_id: int, text: str, *, parse_mode: str | None = "HTML",
                        reply_markup: Any = None, silent: bool = False) -> int:
        mid = next(self._ids)
        self.messages[mid] = {
            "id": mid, "chat_id": chat_id, "thread_id": thread_id, "text": text,
            "parse_mode": parse_mode, "markup": reply_markup, "deleted": False, "edits": [],
            "silent": silent,
        }
        return mid

    async def edit_text(self, chat_id: int, message_id: int, text: str, *, parse_mode: str | None = "HTML",
                        reply_markup: Any = None) -> None:
        if message_id not in self.messages:
            raise RuntimeError("message not found")
        m = self.messages[message_id]
        m["text"] = text
        m["parse_mode"] = parse_mode
        m["markup"] = reply_markup
        m["edits"].append(text)

    async def delete_message(self, chat_id: int, message_id: int) -> None:
        if message_id in self.messages:
            self.messages[message_id]["deleted"] = True

    async def send_document(self, chat_id: int, thread_id: int, path: str, *, caption: str | None = None,
                            parse_mode: str | None = "HTML", reply_markup: Any = None) -> int:
        mid = next(self._ids)
        self.documents.append({
            "message_id": mid, "chat_id": chat_id, "thread_id": thread_id,
            "path": str(path), "caption": caption,
            "size": os.path.getsize(path) if os.path.isfile(path) else -1,
        })
        return mid

    async def send_action(self, chat_id: int, thread_id: int, action: str = "typing") -> None:
        self.actions.append((chat_id, thread_id, action))

    async def pin_message(self, chat_id: int, message_id: int) -> None:
        self.pinned.append((chat_id, message_id))

    async def unpin_message(self, chat_id: int, message_id: int) -> None:
        self.unpinned.append((chat_id, message_id))

    async def answer_callback(self, callback_id: str, text: str | None = None, show_alert: bool = False) -> None:
        self.callbacks.append((callback_id, text, show_alert))

    async def save_file(self, file_id: str, dest: str) -> None:
        src = self.file_sources.get(file_id)
        if isinstance(src, Exception):
            raise src
        Path(dest).parent.mkdir(parents=True, exist_ok=True)
        Path(dest).write_bytes(src if isinstance(src, bytes) else b"file-bytes")

    # -- helpers -------------------------------------------------------------

    def visible(self) -> list[dict[str, Any]]:
        return [m for m in self.messages.values() if not m.get("deleted")]

    def visible_texts(self) -> list[str]:
        return [m["text"] for m in self.visible()]

    def all_text(self) -> str:
        return "\n".join(self.visible_texts())
