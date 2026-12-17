import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from tgagent import utils
from tgagent.config import Config
from tgagent.db import Database
from tgagent.render import TurnOutcome
from tgagent.sessions import IncomingFile, TopicManager, build_manifest
from tests.fake_ui import FakeMessenger


async def wait_until(pred, timeout=3.0, interval=0.02):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while loop.time() < end:
        if pred():
            return True
        await asyncio.sleep(interval)
    return pred()


class FakeTurnRunner:
    runs: list["FakeTurnRunner"] = []
    gates: list[asyncio.Event] = []
    fail_next = False

    def __init__(self, **kw):
        self.kw = kw
        FakeTurnRunner.runs.append(self)

    async def run(self):
        if FakeTurnRunner.gates:
            await FakeTurnRunner.gates.pop(0).wait()
        on_init = self.kw.get("on_init")
        if on_init:
            await on_init({"session_id": self.kw.get("session_id"), "model": "Model Display", "version": "test"})
        ok = not FakeTurnRunner.fail_next
        return TurnOutcome(
            ok=ok, stopped=False, error=None if ok else "boom", result_text="done" if ok else None,
            duration_s=0.1, tool_count=0, num_turns=1, init_seen=True,
            session_id=self.kw.get("session_id"),
        )


class TestTopic(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.td = tempfile.TemporaryDirectory()
        root = Path(self.td.name)
        self.cfg = Config(
            bot_token="t", allowed_user_ids={1},
            state_dir=root / "state", workspace_root=root / "workspaces", qoder_home=root / "qoder",
            quiet_window_s=0.05, max_batch_wait_s=0.15,
        )
        self.cfg.state_dir.mkdir(parents=True, exist_ok=True)
        self.db = Database(self.cfg.db_path)
        self.ui = FakeMessenger()
        self.mgr = TopicManager(self.cfg, self.db, self.ui)
        self.topic = self.mgr.get_or_create(chat_id=100, thread_id=7, is_dm=False, topic_name="Demo Topic")
        FakeTurnRunner.runs.clear()
        FakeTurnRunner.gates.clear()
        FakeTurnRunner.fail_next = False
        self.patch = mock.patch("tgagent.sessions.TurnRunner", FakeTurnRunner)
        self.patch.start()

    async def asyncTearDown(self):
        await self.topic.shutdown()
        self.patch.stop()
        self.db.close()
        self.td.cleanup()

    async def test_workspace_created(self):
        self.assertTrue(self.topic.workspace.is_dir())
        self.assertTrue((self.topic.workspace / "uploads").is_dir())
        self.assertTrue((self.topic.workspace / "outbox").is_dir())
        self.assertIn("t7_demo-topic", str(self.topic.workspace))
        self.assertIsNotNone(self.topic.session_id)
        card = self.topic.card_text()
        self.assertNotIn(self.topic.session_id[:8], card)
        self.assertIn("Status", card)

    async def test_refresh_card_transient_and_recreate(self):
        t = self.mgr.get_or_create(chat_id=-100999, thread_id=3, is_dm=False, topic_name="Card Topic")
        await t.ensure_card()
        old_id = t.card_message_id
        pins_before = len(self.ui.pinned)

        # transient edit failure: keep the existing card, no new message/pin
        orig_edit = self.ui.edit_text

        async def boom(*a, **kw):
            raise RuntimeError("flood wait")

        self.ui.edit_text = boom
        try:
            await t.refresh_card()
        finally:
            self.ui.edit_text = orig_edit
        self.assertEqual(t.card_message_id, old_id)
        self.assertEqual(len(self.ui.pinned), pins_before)

        # message gone: recreate, unpin old, pin new
        self.ui.messages.pop(old_id)
        await t.refresh_card()
        self.assertIsNotNone(t.card_message_id)
        self.assertNotEqual(t.card_message_id, old_id)
        self.assertIn((t.chat_id, old_id), self.ui.unpinned)
        self.assertIn((t.chat_id, t.card_message_id), self.ui.pinned)

    async def test_menu_button_on_card_for_groups(self):
        from telegram import InlineKeyboardMarkup
        t = self.mgr.get_or_create(chat_id=-100123, thread_id=5, is_dm=False, topic_name="KB Topic")
        await t.ensure_card()
        self.assertIsNotNone(t.card_message_id)
        card = self.ui.messages[t.card_message_id]
        self.assertIsInstance(card["markup"], InlineKeyboardMarkup)
        btn = card["markup"].inline_keyboard[0][0]
        self.assertEqual(btn.text, "☰ Menu")
        self.assertEqual(btn.callback_data, "menu:open")
        self.assertEqual(len(self.ui.visible()), 1)  # card only, no extra messages

        # editing keeps the button
        await t.refresh_card()
        card = self.ui.messages[t.card_message_id]
        self.assertIsInstance(card["markup"], InlineKeyboardMarkup)

        # DM card has no menu button
        dm = self.mgr.get_or_create(chat_id=555, thread_id=0, is_dm=True)
        await dm.ensure_card()
        self.assertIsNone(self.ui.messages[dm.card_message_id]["markup"])

    async def test_effort_levels_per_model(self):
        qh = self.cfg.qoder_home
        qh.mkdir(parents=True, exist_ok=True)
        (qh / "settings.json").write_text(json.dumps({
            "model": {"name": "pidA/mA"},
            "providers": {
                "pidA": {"models": [{
                    "model": "mA", "displayName": "Model A",
                    "capabilities": {"thinking": {"supportedEffortLevels": ["low", "high", "max"]}},
                }]},
                "pidB": {"models": [{
                    "model": "mB", "displayName": "Model B",
                    "capabilities": {"thinking": {"supportedEffortLevels": ["max"]}},
                }]},
                "pidC": {"models": [{"model": "mC", "displayName": "Model C"}]},
            },
        }))
        mgr = TopicManager(self.cfg, self.db, FakeMessenger())
        t = mgr.get_or_create(chat_id=200, thread_id=0, is_dm=True)
        # no explicit model -> CLI settings default model (pidA/mA) capabilities
        self.assertEqual(t.available_efforts(), ["low", "high", "max"])
        self.assertEqual(t.effective_effort(), "max")
        await t.set_model("pidB/mB")
        self.assertEqual(t.available_efforts(), ["max"])
        self.assertEqual(t.effective_effort(), "max")
        await t.set_model("pidC/mC")  # model without thinking capabilities
        self.assertEqual(t.available_efforts(), ["none"])
        self.assertIsNone(t.effective_effort())
        self.assertEqual(t.effort_display(), "none")
        # choosing the synthetic "none" level must not store/pass --reasoning-effort none
        await t.set_effort("none")
        self.assertIsNone(t.effort)
        self.assertIsNone(t.effective_effort())
        t.effort = "none"  # legacy value from an older DB
        self.assertIsNone(t.effective_effort())
        await t.set_model("unknown/x")
        self.assertEqual(t.available_efforts(), ["none"])
        self.assertEqual(t.effort_display(), "none")

    async def test_config_default_model_and_override(self):
        self.cfg.default_model = "auto"
        try:
            self.assertEqual(self.topic.effective_model(), "auto")
            # unknown model (no capabilities) -> no default effort flag
            self.assertIsNone(self.topic.effective_effort())
            self.topic.enqueue_text("hi")
            self.assertTrue(await wait_until(lambda: len(FakeTurnRunner.runs) == 1))
            self.assertEqual(FakeTurnRunner.runs[0].kw["model"], "auto")
            self.assertIsNone(FakeTurnRunner.runs[0].kw["effort"])

            await self.topic.set_model("qoder-custom-x/m")
            await self.topic.set_effort("low")
            self.assertEqual(self.topic.effective_model(), "qoder-custom-x/m")
            self.topic.enqueue_text("again")
            self.assertTrue(await wait_until(lambda: len(FakeTurnRunner.runs) == 2))
            self.assertEqual(FakeTurnRunner.runs[1].kw["model"], "qoder-custom-x/m")
            self.assertEqual(FakeTurnRunner.runs[1].kw["effort"], "low")
        finally:
            self.cfg.default_model = None

    async def test_text_coalescing_and_started_flag(self):
        self.topic.enqueue_text("hello")
        self.topic.enqueue_text("world")
        self.assertTrue(await wait_until(lambda: len(FakeTurnRunner.runs) == 1))
        r = FakeTurnRunner.runs[0]
        self.assertEqual(r.kw["prompt"], "hello\n\nworld")
        self.assertFalse(r.kw["session_started"])
        self.assertTrue(await wait_until(lambda: self.db.get_topic(100, 7).session_started == 1))
        self.assertEqual(self.db.get_topic(100, 7).last_model_label, "Model Display")

        self.topic.enqueue_text("again")
        self.assertTrue(await wait_until(lambda: len(FakeTurnRunner.runs) == 2))
        r2 = FakeTurnRunner.runs[1]
        self.assertTrue(r2.kw["session_started"])
        self.assertEqual(r2.kw["session_id"], r.kw["session_id"])

    async def test_files_then_prompt_manifest_and_attachment(self):
        self.ui.file_sources["f1"] = b"color-data"
        self.topic.enqueue_files([IncomingFile("f1", "note.txt", "text/plain", 10)])
        self.assertTrue(await wait_until(
            lambda: len(self.db.list_pending(100, 7)) == 1
            and any("Saved 1 file" in t for t in self.ui.visible_texts())
        ))
        pending = self.db.list_pending(100, 7)
        self.assertEqual(pending[0].status, "ready")
        self.assertTrue(pending[0].path.startswith("uploads/"))
        self.assertTrue((self.topic.workspace / pending[0].path).is_file())

        self.topic.enqueue_text("read it")
        self.assertTrue(await wait_until(lambda: len(FakeTurnRunner.runs) == 1))
        prompt = FakeTurnRunner.runs[0].kw["prompt"]
        self.assertIn("uploads/", prompt)
        self.assertIn("note.txt", prompt)
        self.assertIn("read it", prompt)
        self.assertLess(prompt.index("note.txt"), prompt.index("read it"))
        self.assertEqual(FakeTurnRunner.runs[0].kw["attachments"], [])
        self.assertEqual(self.db.list_pending(100, 7), [])

        # image upload -> attachments list
        self.ui.file_sources["f2"] = b"\x89PNG-fake"
        self.topic.enqueue_files([IncomingFile("f2", "shot.png", "image/png", 9)])
        self.assertTrue(await wait_until(lambda: len(self.db.list_pending(100, 7)) == 1))
        self.topic.enqueue_text("what is this")
        self.assertTrue(await wait_until(lambda: len(FakeTurnRunner.runs) == 2))
        kw = FakeTurnRunner.runs[1].kw
        self.assertIn("shot.png", kw["prompt"])
        self.assertEqual(len(kw["attachments"]), 1)
        self.assertTrue(str(kw["attachments"][0]).endswith(".png"))
        self.assertTrue(Path(kw["attachments"][0]).is_file())

    async def test_failed_download_manifest(self):
        self.ui.file_sources["bad"] = RuntimeError("boom")
        self.topic.enqueue_files([IncomingFile("bad", "broken.pdf", "application/pdf", 10)], caption="explain")
        self.assertTrue(await wait_until(lambda: len(FakeTurnRunner.runs) == 1))
        prompt = FakeTurnRunner.runs[0].kw["prompt"]
        self.assertIn("Failed uploads", prompt)
        self.assertIn("broken.pdf", prompt)
        self.assertIn("do NOT try to read", prompt)
        self.assertIn("explain", prompt)
        self.assertTrue(any("failed" in t.lower() for t in self.ui.visible_texts()))
        self.assertEqual(self.db.list_pending(100, 7), [])
        self.assertEqual(FakeTurnRunner.runs[0].kw["attachments"], [])

    async def test_queue_while_busy_coalesces(self):
        gate = asyncio.Event()
        FakeTurnRunner.gates.append(gate)
        self.topic.enqueue_text("first")
        self.assertTrue(await wait_until(lambda: self.topic.active_turn is not None))
        self.assertIn("thinking", self.topic.card_text())
        self.topic.enqueue_text("second")
        self.topic.enqueue_text("third")
        self.assertTrue(await wait_until(lambda: any("Queued" in t for t in self.ui.visible_texts())))
        gate.set()
        self.assertTrue(await wait_until(lambda: len(FakeTurnRunner.runs) == 2))
        self.assertEqual(FakeTurnRunner.runs[0].kw["prompt"], "first")
        self.assertEqual(FakeTurnRunner.runs[1].kw["prompt"], "second\n\nthird")

    async def test_model_effort_and_clear(self):
        await self.topic.set_model("qoder-custom-x/model")
        await self.topic.set_effort("high")
        self.topic.enqueue_text("hi")
        self.assertTrue(await wait_until(lambda: len(FakeTurnRunner.runs) == 1))
        kw = FakeTurnRunner.runs[0].kw
        self.assertEqual(kw["model"], "qoder-custom-x/model")
        self.assertEqual(kw["effort"], "high")
        self.assertFalse(kw["session_started"])
        old_sid = self.topic.session_id

        # set up CLI session file + outbox leftover + uploads file + pending row
        proj = self.cfg.qoder_home / "projects" / utils.encoded_project_dir(self.topic.workspace)
        proj.mkdir(parents=True, exist_ok=True)
        (proj / f"{old_sid}.jsonl").write_text("{}")
        (proj / old_sid).mkdir()
        outbox = self.topic.workspace / "outbox"
        (outbox / "unsent.txt").write_text("u")
        up = self.topic.workspace / "uploads" / "keep.txt"
        up.write_text("k")
        self.db.add_pending(100, 7, "uploads/keep.txt", original_name="keep.txt", size=1, status="ready")

        await self.topic.clear(delete_files=False)
        self.assertNotEqual(self.topic.session_id, old_sid)
        row = self.db.get_topic(100, 7)
        self.assertEqual(row.session_id, self.topic.session_id)
        self.assertEqual(row.session_started, 0)
        self.assertIsNone(row.last_model_label)
        self.assertEqual(row.model, "qoder-custom-x/model")
        self.assertEqual(row.effort, "high")
        self.assertFalse((proj / f"{old_sid}.jsonl").exists())
        self.assertFalse((proj / old_sid).exists())
        self.assertTrue(up.exists())
        self.assertEqual(utils.scan_outbox(self.topic.workspace), [])
        self.assertEqual(len(list((outbox / ".cleared").rglob("unsent.txt"))), 1)
        self.assertEqual(self.db.list_pending(100, 7), [])
        sep = "\n".join(self.ui.visible_texts())
        self.assertIn("NEW SESSION", sep)
        self.assertIn("Workspace files kept", sep)
        self.assertIn("Conversation history deleted", sep)
        self.assertNotIn(row.session_id[:8], sep)
        self.assertNotIn("Session:", sep)

        # clear-all deletes files and the workspace's whole CLI project dir
        await self.topic.clear(delete_files=True)
        self.assertFalse(up.exists())
        self.assertFalse(proj.exists())
        self.assertEqual(utils.count_workspace_files(self.topic.workspace)[0], 0)
        sep2 = self.ui.visible_texts()[-1]
        self.assertIn("Workspace deleted", sep2)

    async def test_outbox_delivery(self):
        outbox = self.topic.workspace / "outbox"
        report = outbox / "report.txt"
        report.write_text("the report")
        (outbox / ".hidden.txt").write_text("x")
        self.topic.enqueue_text("go")
        self.assertTrue(await wait_until(lambda: len(self.ui.documents) == 1))
        self.assertTrue(await wait_until(lambda: utils.scan_outbox(self.topic.workspace) == []))
        doc = self.ui.documents[0]
        self.assertTrue(doc["path"].endswith("report.txt"))
        self.assertIn("report.txt", doc["caption"])
        self.assertTrue((outbox / ".hidden.txt").exists())
        self.assertEqual(len(list((outbox / ".sent").rglob("report.txt"))), 1)

    async def test_send_workspace_file(self):
        (self.topic.workspace / "hello.txt").write_text("hi")
        await self.topic.send_workspace_file("hello.txt")
        self.assertEqual(len(self.ui.documents), 1)
        self.assertTrue(any(a[2] == "upload_document" for a in self.ui.actions))
        self.assertFalse(any("Downloading" in t for t in self.ui.visible_texts()))
        await self.topic.send_workspace_file("../outside.txt")
        self.assertEqual(len(self.ui.documents), 1)
        self.assertTrue(any("File not found" in t for t in self.ui.visible_texts()))

    async def test_stop_active(self):
        ev = asyncio.Event()
        self.topic.active_turn = {"id": "abc", "stop": ev, "started": time.time()}
        self.assertFalse(await self.topic.stop_active("nope"))
        self.assertFalse(ev.is_set())
        self.assertTrue(await self.topic.stop_active("abc"))
        self.assertTrue(ev.is_set())
        self.topic.active_turn = None
        self.assertFalse(await self.topic.stop_active())


class TestManifest(unittest.TestCase):
    def test_build_manifest_empty(self):
        self.assertEqual(build_manifest([]), "")


if __name__ == "__main__":
    unittest.main()
