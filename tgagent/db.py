from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path


@dataclass
class TopicRow:
    chat_id: int
    thread_id: int
    workspace: str
    session_id: str | None
    session_started: int
    model: str | None
    effort: str | None
    topic_name: str | None
    card_message_id: int | None
    panel_message_id: int | None
    menu_kb_set: int
    last_model_label: str | None
    created_at: float
    updated_at: float


@dataclass
class PendingFileRow:
    id: int
    chat_id: int
    thread_id: int
    path: str
    original_name: str | None
    mime: str | None
    size: int | None
    status: str  # "ready" | "failed"
    error: str | None
    created_at: float


_SCHEMA = """
CREATE TABLE IF NOT EXISTS topics (
    chat_id INTEGER NOT NULL,
    thread_id INTEGER NOT NULL,
    workspace TEXT NOT NULL,
    session_id TEXT,
    session_started INTEGER NOT NULL DEFAULT 0,
    model TEXT,
    effort TEXT,
    topic_name TEXT,
    card_message_id INTEGER,
    panel_message_id INTEGER,
    menu_kb_set INTEGER NOT NULL DEFAULT 0,
    last_model_label TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (chat_id, thread_id)
);
CREATE TABLE IF NOT EXISTS pending_files (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id INTEGER NOT NULL,
    thread_id INTEGER NOT NULL,
    path TEXT NOT NULL,
    original_name TEXT,
    mime TEXT,
    size INTEGER,
    status TEXT NOT NULL,
    error TEXT,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pending_topic ON pending_files(chat_id, thread_id);
"""


class Database:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.conn = sqlite3.connect(str(path))
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(_SCHEMA)
        cols = {r[1] for r in self.conn.execute("PRAGMA table_info(topics)")}
        if "panel_message_id" not in cols:
            self.conn.execute("ALTER TABLE topics ADD COLUMN panel_message_id INTEGER")
        if "menu_kb_set" not in cols:
            self.conn.execute("ALTER TABLE topics ADD COLUMN menu_kb_set INTEGER NOT NULL DEFAULT 0")
        self.conn.commit()

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass

    # -- topics -----------------------------------------------------------

    def get_topic(self, chat_id: int, thread_id: int) -> TopicRow | None:
        cur = self.conn.execute(
            "SELECT * FROM topics WHERE chat_id=? AND thread_id=?", (chat_id, thread_id)
        )
        row = cur.fetchone()
        return TopicRow(**dict(row)) if row else None

    def create_topic(
        self,
        chat_id: int,
        thread_id: int,
        workspace: str,
        *,
        session_id: str | None = None,
        topic_name: str | None = None,
    ) -> TopicRow:
        now = time.time()
        self.conn.execute(
            """INSERT INTO topics (chat_id, thread_id, workspace, session_id, session_started,
                                   model, effort, topic_name, card_message_id, last_model_label,
                                   created_at, updated_at)
               VALUES (?, ?, ?, ?, 0, NULL, NULL, ?, NULL, NULL, ?, ?)""",
            (chat_id, thread_id, workspace, session_id, topic_name, now, now),
        )
        self.conn.commit()
        row = self.get_topic(chat_id, thread_id)
        assert row is not None
        return row

    def update_topic(self, chat_id: int, thread_id: int, **fields) -> None:
        if not fields:
            return
        allowed = {
            "workspace", "session_id", "session_started", "model", "effort",
            "topic_name", "card_message_id", "panel_message_id", "menu_kb_set", "last_model_label",
        }
        bad = set(fields) - allowed
        if bad:
            raise ValueError(f"Unknown topic fields: {bad}")
        fields["updated_at"] = time.time()
        cols = ", ".join(f"{k}=?" for k in fields)
        self.conn.execute(
            f"UPDATE topics SET {cols} WHERE chat_id=? AND thread_id=?",
            (*fields.values(), chat_id, thread_id),
        )
        self.conn.commit()

    # -- pending files ----------------------------------------------------

    def add_pending(
        self,
        chat_id: int,
        thread_id: int,
        path: str,
        *,
        original_name: str | None = None,
        mime: str | None = None,
        size: int | None = None,
        status: str = "ready",
        error: str | None = None,
    ) -> int:
        cur = self.conn.execute(
            """INSERT INTO pending_files (chat_id, thread_id, path, original_name, mime,
                                          size, status, error, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (chat_id, thread_id, path, original_name, mime, size, status, error, time.time()),
        )
        self.conn.commit()
        return int(cur.lastrowid)

    def list_pending(self, chat_id: int, thread_id: int) -> list[PendingFileRow]:
        cur = self.conn.execute(
            "SELECT * FROM pending_files WHERE chat_id=? AND thread_id=? ORDER BY id",
            (chat_id, thread_id),
        )
        return [PendingFileRow(**dict(r)) for r in cur.fetchall()]

    def clear_pending(self, chat_id: int, thread_id: int) -> None:
        self.conn.execute(
            "DELETE FROM pending_files WHERE chat_id=? AND thread_id=?",
            (chat_id, thread_id),
        )
        self.conn.commit()
