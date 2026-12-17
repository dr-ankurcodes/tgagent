import asyncio
import unittest
from pathlib import Path

from tgagent.config import Config
from tgagent.runner import TurnRunner, extract_error_text, flatten_content
from tests.fake_ui import FakeMessenger


def make_runner(**kw) -> TurnRunner:
    cfg = kw.pop("cfg", None) or Config(bot_token="t", allowed_user_ids={1}, qodercli_path="/usr/bin/env")
    defaults = dict(
        cfg=cfg, workspace=Path("/tmp"), session_id="sid-1", session_started=False,
        model=None, effort=None, attachments=[], prompt="hello",
        ui=FakeMessenger(), chat_id=1, thread_id=0, stop_event=asyncio.Event(),
    )
    defaults.update(kw)
    return TurnRunner(**defaults)


class TestRunnerArgs(unittest.TestCase):
    def test_new_session_args(self):
        args = make_runner().build_args()
        self.assertEqual(args[0], "/usr/bin/env")
        self.assertIn("--permission-mode", args)
        self.assertEqual(args[args.index("--permission-mode") + 1], "bypassPermissions")
        self.assertIn("--include-partial-messages", args)
        self.assertIn("--session-id", args)
        self.assertNotIn("--resume", args)
        self.assertEqual(args[args.index("--session-id") + 1], "sid-1")
        self.assertEqual(args[-2:], ["--", "hello"])
        self.assertIn("--append-system-prompt", args)
        self.assertIn("outbox/", args[args.index("--append-system-prompt") + 1])

    def test_resume_model_effort_attachment(self):
        r = make_runner(session_started=True, model="qoder-custom-x/m", effort="high",
                        attachments=[Path("/tmp/a.png")], prompt="-starts-with-dash")
        args = r.build_args()
        self.assertIn("--resume", args)
        self.assertNotIn("--session-id", args)
        self.assertEqual(args[args.index("--resume") + 1], "sid-1")
        self.assertEqual(args[args.index("-m") + 1], "qoder-custom-x/m")
        self.assertEqual(args[args.index("--reasoning-effort") + 1], "high")
        self.assertEqual(args[args.index("--attachment") + 1], "/tmp/a.png")
        self.assertEqual(args[-2:], ["--", "-starts-with-dash"])

    def test_outbox_prompt_disabled(self):
        cfg = Config(bot_token="t", allowed_user_ids={1}, outbox_enabled=False)
        args = make_runner(cfg=cfg).build_args()
        self.assertNotIn("--append-system-prompt", args)

    def test_system_prompt_local_bot_api(self):
        cfg = Config(bot_token="t", allowed_user_ids={1}, base_url="http://127.0.0.1:8081/bot")
        args = make_runner(cfg=cfg).build_args()
        prompt = args[args.index("--append-system-prompt") + 1]
        self.assertIn("outbox/", prompt)
        self.assertIn("local Telegram Bot API server", prompt)
        self.assertIn("do NOT apply", prompt)
        self.assertIn("1900 MB", prompt)
        self.assertIn("never assume", prompt.lower())

    def test_system_prompt_cloud_limits(self):
        cfg = Config(bot_token="t", allowed_user_ids={1})
        args = make_runner(cfg=cfg).build_args()
        prompt = args[args.index("--append-system-prompt") + 1]
        self.assertIn("public Telegram Bot API", prompt)
        self.assertIn("45 MB", prompt)

    def test_system_prompt_respects_max_upload_mb(self):
        cfg = Config(bot_token="t", allowed_user_ids={1}, max_upload_mb=10)
        args = make_runner(cfg=cfg).build_args()
        prompt = args[args.index("--append-system-prompt") + 1]
        self.assertIn("10 MB", prompt)


class TestHelpers(unittest.TestCase):
    def test_extract_error_text(self):
        self.assertEqual(extract_error_text({"result": "boom", "errors": ["x"]}), "boom")
        self.assertEqual(extract_error_text({"errors": ["a", "b"]}), "a; b")
        self.assertIn("subtype", extract_error_text({"subtype": "error_during_execution"}))

    def test_flatten_content(self):
        self.assertEqual(flatten_content("abc"), "abc")
        self.assertEqual(flatten_content([{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]), "a\nb")
        self.assertEqual(flatten_content({"text": "hi"}), "hi")
        self.assertIn("k", flatten_content({"k": "v"}))


if __name__ == "__main__":
    unittest.main()
