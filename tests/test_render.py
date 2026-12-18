import asyncio
import unittest

from tgagent.render import ThrottledMessage, TurnRenderer
from tgagent.ui import md_to_html
from tests.fake_ui import FakeMessenger


class TestRenderer(unittest.IsolatedAsyncioTestCase):
    async def test_skip_identical_edits(self):
        ui = FakeMessenger()
        tm = ThrottledMessage(ui, 1, 0, min_interval=0)
        tm.start()
        await tm.update("hello")
        mid = tm.msg_id
        self.assertIsNotNone(mid)
        edits_before = len(ui.messages[mid]["edits"])
        await tm.update("hello")
        await tm.flush()
        self.assertEqual(len(ui.messages[mid]["edits"]), edits_before)
        await tm.update("changed")
        await tm.flush()
        self.assertEqual(ui.messages[mid]["text"], "changed")
        self.assertEqual(len(ui.messages[mid]["edits"]), edits_before + 1)
        await tm.close()

    async def test_configurable_intervals(self):
        r = TurnRenderer(
            FakeMessenger(), 1, 0, "tidcfg",
            status_pulse_s=3.0, live_interval_s=4.0, answer_interval_s=5.0, tools_interval_s=6.0,
        )
        self.assertEqual(r.status_pulse_s, 3.0)
        self.assertEqual(r.live.min_interval, 4.0)
        self.assertEqual(r.answer.min_interval, 5.0)
        self.assertEqual(r.tools_block.min_interval, 6.0)

    async def test_streaming_success(self):
        ui = FakeMessenger()
        r = TurnRenderer(ui, 1, 0, "tid1", ephemeral_ttl_s=0)
        await r.start()
        self.assertEqual(len(ui.visible()), 1)
        self.assertIn("Working", ui.visible()[0]["text"])
        self.assertNotIn("Thinking", ui.visible()[0]["text"])
        self.assertIsNotNone(ui.visible()[0]["markup"])

        await r.add_thinking("Let me think")
        await r.add_thinking(" more")
        await r.live.flush()
        self.assertTrue(any("Let me think more" in t and "Thinking" in t for t in ui.visible_texts()))

        await r.add_text("Hel")
        await r.add_text("lo **world**")
        await r.answer.flush()
        self.assertTrue(any("<b>world</b>" in t for t in ui.visible_texts()))

        self.assertFalse(any("🔧" in t for t in ui.visible_texts()))
        await r.on_tool_start("tool1", "Bash", {"command": "echo hi"})
        await r.tools_block.flush()
        self.assertTrue(any("Bash" in t and "echo hi" in t for t in ui.visible_texts()))
        await r.on_tool_result("tool1", "hi", False)
        await r.tools_block.flush()
        self.assertTrue(any("✅" in t for t in ui.visible_texts()))
        self.assertEqual(sum("🔧 <b>Tools</b>" in t for t in ui.visible_texts()), 1)
        live = next(m for m in ui.visible() if "Thinking" in m["text"] or "Working" in m["text"])
        self.assertNotIn("🔧", live["text"])

        await r.finish(ok=True, stopped=False, error=None, result_text="Hello **world**",
                       duration_s=1.5, tool_count=1, num_turns=1)

        texts = ui.visible_texts()
        self.assertIn(md_to_html("Hello **world**"), texts)
        live = next(m for m in ui.visible() if "Done" in m["text"])
        self.assertIn("Done", live["text"])
        self.assertIn("1 tools", live["text"])
        self.assertIsNone(live["markup"])
        # thinking tail stays in the (TTL-managed) live block
        self.assertIn("Let me think more", live["text"])
        self.assertNotIn("Status", live["text"])

    async def test_finish_error(self):
        ui = FakeMessenger()
        r = TurnRenderer(ui, 1, 0, "tid2", ephemeral_ttl_s=0)
        await r.start()
        await r.finish(ok=False, stopped=False, error="quota exceeded", result_text=None,
                       duration_s=0.5, tool_count=0, num_turns=0)
        texts = ui.visible_texts()
        self.assertTrue(any("Failed" in t for t in texts))
        self.assertTrue(any("Agent error" in t and "quota exceeded" in t for t in texts))

    async def test_finish_stopped_keeps_partial(self):
        ui = FakeMessenger()
        r = TurnRenderer(ui, 1, 0, "tid3", ephemeral_ttl_s=0)
        await r.start()
        await r.add_text("partial answer")
        await r.finish(ok=False, stopped=True, error=None, result_text=None,
                       duration_s=0.7, tool_count=0, num_turns=0)
        texts = ui.visible_texts()
        self.assertTrue(any("Stopped" in t for t in texts))
        self.assertIn(md_to_html("partial answer"), texts)

    async def test_long_answer_split(self):
        ui = FakeMessenger()
        r = TurnRenderer(ui, 1, 0, "tid4", ephemeral_ttl_s=0)
        await r.start()
        long_text = "\n".join(f"line {i} " + "z" * 40 for i in range(300))
        await r.finish(ok=True, stopped=False, error=None, result_text=long_text,
                       duration_s=2.0, tool_count=0, num_turns=1)
        answer_msgs = [m for m in ui.visible() if "line 0" in m["text"] or "line 299" in m["text"] or "z" in m["text"]]
        self.assertGreaterEqual(len(answer_msgs), 2)
        for m in ui.visible():
            self.assertLessEqual(len(m["text"]), 4096)
        joined = "\n".join(m["text"] for m in ui.visible())
        self.assertIn("line 299", joined)

    async def test_tools_single_block(self):
        ui = FakeMessenger()
        r = TurnRenderer(ui, 1, 0, "tid6", ephemeral_ttl_s=0)
        await r.start()
        await r.on_tool_start("a", "Bash", {"command": "echo one"})
        await r.on_tool_start("b", "Write", {"file_path": "/tmp/x.txt"})
        await r.tools_block.flush()
        tools_msgs = [m for m in ui.visible() if "🔧 <b>Tools</b>" in m["text"]]
        self.assertEqual(len(tools_msgs), 1)
        txt = tools_msgs[0]["text"]
        self.assertIn("echo one", txt)
        self.assertIn("/tmp/x.txt", txt)
        self.assertIn("Tools</b> · 2", txt)
        self.assertIn("<blockquote expandable>", txt.split("🔧 <b>Tools</b>")[1])
        await r.on_tool_result("a", "one", False)
        await r.on_tool_result("b", "oops", True)
        await r.tools_block.flush()
        tools_msgs = [m for m in ui.visible() if "🔧 <b>Tools</b>" in m["text"]]
        self.assertEqual(len(tools_msgs), 1)
        self.assertIn("✅", tools_msgs[0]["text"])
        self.assertIn("❌", tools_msgs[0]["text"])
        await r.finish(ok=True, stopped=False, error=None, result_text="done",
                       duration_s=0.2, tool_count=2, num_turns=1)

    async def test_ttl_autodelete_live_and_tools(self):
        ui = FakeMessenger()
        r = TurnRenderer(ui, 1, 0, "tid5", ephemeral_ttl_s=0.05)
        await r.start()
        await r.add_thinking("some thoughts")
        await r.on_tool_start("t1", "Bash", {"command": "echo hi"})
        await r.on_tool_result("t1", "hi", False)
        await r.live.flush()
        self.assertTrue(any("Bash" in t for t in ui.visible_texts()))
        await r.finish(ok=True, stopped=False, error=None, result_text="final answer",
                       duration_s=0.2, tool_count=1, num_turns=1)
        self.assertTrue(any("Done" in t and "some thoughts" in t for t in ui.visible_texts()))
        await asyncio.sleep(0.2)
        texts = ui.visible_texts()
        self.assertFalse(any("Done" in t for t in texts))
        self.assertFalse(any("Bash" in t for t in texts))
        self.assertFalse(any("some thoughts" in t for t in texts))
        self.assertIn(md_to_html("final answer"), texts)

    async def test_answer_below_tools_block(self):
        ui = FakeMessenger()
        r = TurnRenderer(ui, 1, 0, "tidorder", ephemeral_ttl_s=0)
        await r.start()
        await r.add_text("Let me check.")
        await r.answer.flush()
        await r.on_tool_start("t1", "Bash", {"command": "ls"})
        await r.tools_block.flush()
        await r.add_text("\n\nDone listing.")
        await r.answer.flush()
        await r.finish(ok=True, stopped=False, error=None, result_text=None,
                       duration_s=0.2, tool_count=1, num_turns=1)
        visible = ui.visible()
        idx_live = next(i for i, m in enumerate(visible) if "✅ <b>Done</b>" in m["text"])
        idx_tools = next(i for i, m in enumerate(visible) if "🔧 <b>Tools</b>" in m["text"])
        idx_answer = next(i for i, m in enumerate(visible) if "Let me check." in m["text"])
        self.assertLess(idx_live, idx_tools)
        self.assertLess(idx_tools, idx_answer)
        self.assertEqual(sum("🔧 <b>Tools</b>" in m["text"] for m in visible), 1)
        self.assertEqual(sum("Let me check." in m["text"] for m in visible), 1)

    async def test_no_tools_section_without_tools(self):
        ui = FakeMessenger()
        r = TurnRenderer(ui, 1, 0, "tidnotools", ephemeral_ttl_s=0)
        await r.start()
        await r.add_text("hello")
        await r.answer.flush()
        self.assertFalse(any("🔧" in t for t in ui.visible_texts()))
        await r.finish(ok=True, stopped=False, error=None, result_text="hello",
                       duration_s=0.1, tool_count=0, num_turns=1)
        texts = ui.visible_texts()
        self.assertFalse(any("🔧" in t for t in texts))
        self.assertIn(md_to_html("hello"), texts)

    async def test_keep_stopped_and_failed_status(self):
        for stopped in (True, False):
            ui = FakeMessenger()
            r = TurnRenderer(ui, 1, 0, "tidx", ephemeral_ttl_s=0.05)
            await r.start()
            await r.finish(ok=False, stopped=stopped, error=None if stopped else "boom",
                           result_text=None, duration_s=0.1, tool_count=0, num_turns=0)
            await asyncio.sleep(0.2)
            label = "Stopped" if stopped else "Failed"
            self.assertTrue(any(label in t for t in ui.visible_texts()), label)


if __name__ == "__main__":
    unittest.main()
