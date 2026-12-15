#!/usr/bin/env python3
"""End-to-end smoke test of TurnRunner against the real qodercli (no Telegram).

Usage (from project root):
    python3 scripts/smoke_cli.py [workdir]

Exercises: stream-json parsing, thinking/tool rendering, outbox scanning,
session resume, model switch, image attachment, and Stop.
"""
from __future__ import annotations

import asyncio
import itertools
import json
import os
import struct
import sys
import time
import uuid
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tgagent import utils  # noqa: E402
from tgagent.config import Config  # noqa: E402
from tgagent.models import load_catalog  # noqa: E402
from tgagent.runner import TurnRunner  # noqa: E402


class ConsoleMessenger:
    def __init__(self) -> None:
        self._ids = itertools.count(1)
        self.messages: dict[int, str] = {}

    async def send_text(self, chat_id, thread_id, text, *, parse_mode="HTML", reply_markup=None):
        mid = next(self._ids)
        self.messages[mid] = text
        print(f"  [send #{mid}] {text[:160].replace(chr(10), ' | ')}")
        return mid

    async def edit_text(self, chat_id, message_id, text, *, parse_mode="HTML", reply_markup=None):
        self.messages[message_id] = text
        print(f"  [edit #{message_id}] {text[:160].replace(chr(10), ' | ')}")

    async def delete_message(self, chat_id, message_id):
        self.messages.pop(message_id, None)
        print(f"  [delete #{message_id}]")

    async def send_document(self, chat_id, thread_id, path, *, caption=None, parse_mode="HTML", reply_markup=None):
        mid = next(self._ids)
        print(f"  [document #{mid}] {Path(path).name} caption={caption!r}")
        return mid

    async def send_action(self, chat_id, thread_id, action="typing"):
        pass

    async def pin_message(self, chat_id, message_id):
        pass

    async def answer_callback(self, callback_id, text=None, show_alert=False):
        pass

    async def save_file(self, file_id, dest):
        raise NotImplementedError


def make_png(path: Path, rgb=(255, 0, 0), w=16, h=16) -> None:
    def chunk(tag: bytes, data: bytes) -> bytes:
        c = struct.pack(">I", len(data)) + tag + data
        return c + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    raw = b"".join(b"\x00" + bytes(rgb) * w for _ in range(h))
    png = (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(raw))
        + chunk(b"IEND", b"")
    )
    path.write_bytes(png)


async def main() -> int:
    workdir = Path(sys.argv[1] if len(sys.argv) > 1 else "/tmp/tgagent-smoke")
    ws = workdir / "workspace"
    (ws / "uploads").mkdir(parents=True, exist_ok=True)
    (ws / "outbox").mkdir(parents=True, exist_ok=True)

    cfg = Config(
        bot_token="x", allowed_user_ids={1},
        state_dir=workdir / "state", workspace_root=workdir / "ws", qoder_home=Path.home() / ".qoder",
        qodercli_path=os.environ.get("QODERCLI_BIN", "qodercli"),
    )
    ui = ConsoleMessenger()
    catalog = load_catalog(cfg)
    preferred = [e.id for e in catalog if e.id and ("deepseek-flash" in e.id or "deepseek flash" in e.label.lower())]
    model_id = preferred[0] if preferred else next((e.id for e in catalog if e.id), None)
    print("catalog:", [(e.id, e.label) for e in catalog][:4], "...")
    print("chosen switch model:", model_id)

    session_id = str(uuid.uuid4())
    started = False
    print("\n=== Turn 1: create files + outbox + tools ===")
    runner = TurnRunner(
        cfg=cfg, workspace=ws, session_id=session_id, session_started=started,
        model=None, effort=None, attachments=[],
        prompt=(
            "Use the Write tool to create outbox/report.txt with content 'smoke report'. "
            "Also create notes.txt with content 'hello-smoke'. Then reply with one short sentence."
        ),
        ui=ui, chat_id=1, thread_id=0, stop_event=asyncio.Event(),
    )
    t0 = time.monotonic()
    out = await runner.run()
    print(f"outcome: ok={out.ok} stopped={out.stopped} error={out.error} tools={out.tool_count} "
          f"session={out.session_id} model={out.init_model_label} took={time.monotonic() - t0:.1f}s")
    print("report.txt:", (ws / "outbox" / "report.txt").read_text() if (ws / "outbox" / "report.txt").exists() else "MISSING")
    print("notes.txt:", (ws / "notes.txt").read_text() if (ws / "notes.txt").exists() else "MISSING")
    print("outbox scan:", [p.name for p in utils.scan_outbox(ws)])
    started = out.init_seen

    print("\n=== Turn 2: resume + model switch + image attachment ===")
    png = ws / "uploads" / "red.png"
    make_png(png)
    runner = TurnRunner(
        cfg=cfg, workspace=ws, session_id=session_id, session_started=started,
        model=model_id, effort="low", attachments=[png],
        prompt="Without using any tools, answer in one line: what is in notes.txt and what color is the attached image?",
        ui=ui, chat_id=1, thread_id=0, stop_event=asyncio.Event(),
    )
    t0 = time.monotonic()
    out = await runner.run()
    print(f"outcome: ok={out.ok} error={out.error} took={time.monotonic() - t0:.1f}s model_used={out.init_model_label}")
    print("answer:", (out.result_text or "")[:200])

    print("\n=== Turn 3: stop mid-turn ===")
    stop_event = asyncio.Event()

    async def _trigger_stop():
        await asyncio.sleep(9)
        print("  !! setting stop_event")
        stop_event.set()

    trig = asyncio.create_task(_trigger_stop())
    runner = TurnRunner(
        cfg=cfg, workspace=ws, session_id=session_id, session_started=True,
        model=None, effort=None, attachments=[],
        prompt="Use the Bash tool to run this exact command: sleep 40. Then reply DONE.",
        ui=ui, chat_id=1, thread_id=0, stop_event=stop_event,
    )
    t0 = time.monotonic()
    out = await runner.run()
    await trig
    print(f"outcome: ok={out.ok} stopped={out.stopped} error={out.error} took={time.monotonic() - t0:.1f}s")

    print("\nSMOKE DONE")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
