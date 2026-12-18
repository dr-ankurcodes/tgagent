import time
import unittest
from types import SimpleNamespace

from telegram.error import RetryAfter

from tgagent.telegram_bot import PTBMessenger


class FakeBot:
    def __init__(self) -> None:
        self.calls: list[float] = []
        self.fail_sends = 0

    async def send_message(self, **kwargs):
        self.calls.append(time.monotonic())
        if self.fail_sends > 0:
            self.fail_sends -= 1
            raise RetryAfter(retry_after=0.05)
        return SimpleNamespace(message_id=len(self.calls))


class TestFloodGate(unittest.IsolatedAsyncioTestCase):
    async def test_retry_after_retries_once_and_blocks_chat(self):
        bot = FakeBot()
        bot.fail_sends = 1
        m = PTBMessenger(bot)
        t0 = time.monotonic()
        mid = await m.send_text(1, 0, "hi")
        elapsed = time.monotonic() - t0
        self.assertEqual(mid, 2)
        self.assertEqual(len(bot.calls), 2)
        self.assertGreaterEqual(elapsed, 0.05)
        self.assertFalse(m.gate.is_blocked(1))

    async def test_shared_gate_pauses_same_chat_only(self):
        bot = FakeBot()
        m = PTBMessenger(bot)
        m.gate.block(1, RetryAfter(retry_after=0.15))
        t0 = time.monotonic()
        await m.send_text(1, 0, "same chat")
        self.assertGreaterEqual(time.monotonic() - t0, 0.15)

        m.gate.block(1, RetryAfter(retry_after=0.2))
        t0 = time.monotonic()
        await m.send_text(2, 0, "other chat")
        self.assertLess(time.monotonic() - t0, 0.1)
        self.assertEqual(len(bot.calls), 2)


if __name__ == "__main__":
    unittest.main()
