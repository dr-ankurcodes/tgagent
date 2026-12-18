from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from pathlib import Path
from typing import Any, Awaitable, Callable

from .config import Config
from .render import TurnOutcome, TurnRenderer
from .ui import Messenger

logger = logging.getLogger(__name__)

OUTBOX_PROMPT = (
    "You run as a coding agent on a remote device, controlled by the user through a Telegram bot (tgagent). "
    "The user chats from Telegram and cannot see the workspace filesystem or your terminal directly; "
    "they only see your plain-text replies and any files you explicitly deliver.\n"
    "Telegram file delivery rule (outbox):\n"
    "- Files the user sends you are saved under uploads/ (paths are listed in their message).\n"
    "- To deliver a file to the user, place it directly inside the outbox/ folder in the workspace root "
    "(e.g. outbox/report.pdf or outbox/random.txt). Files directly in outbox/ are uploaded to the user "
    "automatically after your reply; subfolders or dotfiles inside outbox/ are NOT delivered.\n"
    "- Whenever the user asks you to create, generate, export, save, or send a file (or anything they should "
    "see/download), write the final file directly into outbox/ - not the workspace root. Files elsewhere in "
    "the workspace are invisible to the user unless copied into outbox/.\n"
    "- Do not put temporary or unrelated files in outbox/.\n"
    "- Do not claim a file was sent/delivered unless you placed it directly in outbox/ (the bridge uploads "
    "it right after your reply)."
)

MAX_PROMPT_BYTES = 120_000
STREAM_LIMIT = 64 * 1024 * 1024


def build_system_prompt(cfg: Config) -> str:
    """Outbox rules plus the actual Telegram delivery environment from config."""
    limit_mb = cfg.max_upload_bytes / (1024 * 1024)
    limit = f"{limit_mb:g} MB"
    if cfg.base_url:
        backend = (
            "a local Telegram Bot API server with extended limits (public Telegram cloud limits, "
            "including the 50 MB upload cap, do NOT apply)"
        )
        incoming = "up to 2000 MB per file"
    else:
        backend = "the public Telegram Bot API (standard cloud limits apply)"
        incoming = "up to 20 MB per file"
    env = (
        "\n\nCurrent Telegram delivery environment (from tgagent config):\n"
        f"- Bot API backend: {backend}.\n"
        f"- Outgoing file limit per message: {limit}. If a deliverable exceeds this limit the bridge "
        "automatically splits it into .partNNN chunks and sends every part, so do not pre-split, "
        "shrink, compress or downscale deliverables yourself unless the user asks.\n"
        f"- Base any size-related decision or warning on this actual limit ({limit}); never assume "
        "the public Telegram 50 MB cap when it differs. Do not add unsolicited warnings about "
        "Telegram upload limits — the bridge handles delivery.\n"
        f"- Incoming user uploads: {incoming}.\n"
    )
    return OUTBOX_PROMPT + env


def flatten_content(content: Any) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, dict):
                if item.get("type") == "text":
                    parts.append(str(item.get("text", "")))
                elif "text" in item:
                    parts.append(str(item.get("text", "")))
                else:
                    parts.append(json.dumps(item, ensure_ascii=False)[:500])
            else:
                parts.append(str(item))
        return "\n".join(parts)
    if isinstance(content, dict):
        if "text" in content:
            return str(content.get("text"))
        return json.dumps(content, ensure_ascii=False)[:500]
    return str(content)


def extract_error_text(d: dict) -> str:
    res = d.get("result")
    if isinstance(res, str) and res.strip():
        return res.strip()
    errs = d.get("errors")
    if isinstance(errs, list) and errs:
        joined = "; ".join(str(e) for e in errs if str(e).strip())
        if joined:
            return joined[:2000]
    return f"result subtype={d.get('subtype')} error_code={d.get('error_code')}"


async def kill_process_group(proc: asyncio.subprocess.Process, grace: float = 2.0) -> None:
    if proc.returncode is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError):
        try:
            proc.terminate()
        except Exception:
            pass
    try:
        await asyncio.wait_for(proc.wait(), grace)
        return
    except asyncio.TimeoutError:
        pass
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        try:
            proc.kill()
        except Exception:
            pass
    try:
        await asyncio.wait_for(proc.wait(), 2.0)
    except Exception:
        pass


class TurnRunner:
    """Runs one qodercli print-mode turn and renders it via TurnRenderer."""

    def __init__(
        self,
        *,
        cfg: Config,
        workspace: Path,
        session_id: str | None,
        session_started: bool,
        model: str | None,
        effort: str | None,
        attachments: list[Path],
        prompt: str,
        ui: Messenger,
        chat_id: int,
        thread_id: int,
        stop_event: asyncio.Event,
        on_init: Callable[[dict], Awaitable[None]] | None = None,
        turn_id: str | None = None,
    ):
        self.cfg = cfg
        self.workspace = workspace
        self.session_id = session_id
        self.session_started = session_started
        self.model = model
        self.effort = effort
        self.attachments = attachments
        self.prompt = prompt
        self.ui = ui
        self.chat_id = chat_id
        self.thread_id = thread_id
        self.stop_event = stop_event
        self.on_init = on_init
        import uuid

        self.turn_id = turn_id or uuid.uuid4().hex[:12]
        self.t0 = time.monotonic()

    def build_args(self) -> list[str]:
        args: list[str] = [
            self.cfg.qodercli_path,
            "-p",
            "--output-format", "stream-json",
            "--include-partial-messages",
            "--permission-mode", "bypassPermissions",
        ]
        if self.cfg.outbox_enabled:
            args += ["--append-system-prompt", build_system_prompt(self.cfg)]
        if self.session_started and self.session_id:
            args += ["--resume", self.session_id]
        elif self.session_id:
            args += ["--session-id", self.session_id]
        if self.model:
            args += ["-m", self.model]
        if self.effort:
            args += ["--reasoning-effort", self.effort]
        for p in self.attachments:
            args += ["--attachment", str(p)]
        args += ["--", self.prompt]
        return args

    async def run(self) -> TurnOutcome:
        renderer = TurnRenderer(
            self.ui, self.chat_id, self.thread_id, self.turn_id,
            ephemeral_ttl_s=self.cfg.ephemeral_ttl_s,
            status_pulse_s=self.cfg.status_pulse_s,
            live_interval_s=self.cfg.live_edit_interval_s,
            answer_interval_s=self.cfg.answer_edit_interval_s,
            tools_interval_s=self.cfg.tools_edit_interval_s,
        )
        await renderer.start()
        outcome = TurnOutcome(ok=False, session_id=self.session_id)
        proc: asyncio.subprocess.Process | None = None
        stderr_task: asyncio.Task | None = None
        stop_task: asyncio.Task | None = None
        stderr_tail = ""
        try:
            try:
                proc = await asyncio.create_subprocess_exec(
                    *self.build_args(),
                    cwd=str(self.workspace),
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    limit=STREAM_LIMIT,
                    start_new_session=True,
                )
            except OSError as e:
                outcome.error = f"failed to start qodercli: {e}"
                await renderer.finish(
                    ok=False, stopped=False, error=outcome.error, result_text=None,
                    duration_s=time.monotonic() - self.t0, tool_count=0, num_turns=0, result=None,
                )
                return outcome

            async def _drain_stderr() -> None:
                nonlocal stderr_tail
                assert proc is not None and proc.stderr is not None
                try:
                    while True:
                        chunk = await proc.stderr.read(4096)
                        if not chunk:
                            break
                        stderr_tail = (stderr_tail + chunk.decode("utf-8", "replace"))[-4000:]
                except Exception:
                    pass

            async def _watch_stop() -> None:
                try:
                    await self.stop_event.wait()
                    assert proc is not None
                    await kill_process_group(proc, grace=1.5)
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.debug("stop watcher failed", exc_info=True)

            stderr_task = asyncio.create_task(_drain_stderr())
            stop_task = asyncio.create_task(_watch_stop())

            raw_result: dict | None = None
            got_result = False
            session_id = self.session_id
            model_label: str | None = None
            step_text = ""
            step_thinking = ""
            saw_step_text = False
            saw_step_thinking = False
            sep_pending = False
            tool_count = 0

            assert proc.stdout is not None
            while True:
                try:
                    line = await proc.stdout.readline()
                except ValueError:
                    # line exceeded limit; skip
                    continue
                if not line:
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                except Exception:
                    continue
                if not isinstance(d, dict):
                    continue
                t = d.get("type")
                if t == "system" and d.get("subtype") == "init":
                    outcome.init_seen = True
                    if d.get("session_id"):
                        session_id = str(d["session_id"])
                    model_label = d.get("model")
                    outcome.session_id = session_id
                    outcome.init_model_label = model_label
                    if self.on_init:
                        try:
                            await self.on_init({
                                "session_id": session_id,
                                "model": model_label,
                                "version": d.get("qodercli_version"),
                            })
                        except Exception:
                            logger.debug("on_init callback failed", exc_info=True)
                elif t == "stream_event":
                    ev = d.get("event") or {}
                    et = ev.get("type")
                    delta = ev.get("delta") or {}
                    if et == "message_start":
                        saw_step_text = False
                        saw_step_thinking = False
                        step_text = ""
                        step_thinking = ""
                        sep_pending = bool(renderer.answer_buf.strip())
                    elif et == "content_block_delta":
                        dt = delta.get("type")
                        if dt == "thinking_delta":
                            txt = delta.get("thinking") or ""
                            if txt:
                                saw_step_thinking = True
                                step_thinking += txt
                                await renderer.add_thinking(txt)
                        elif dt == "text_delta":
                            txt = delta.get("text") or ""
                            if txt:
                                if sep_pending:
                                    await renderer.add_text(txt, sep=True)
                                    sep_pending = False
                                else:
                                    await renderer.add_text(txt)
                                saw_step_text = True
                                step_text += txt
                elif t == "assistant":
                    msg = d.get("message") or {}
                    for b in msg.get("content") or []:
                        if not isinstance(b, dict):
                            continue
                        bt = b.get("type")
                        if bt == "tool_use":
                            tool_count += 1
                            await renderer.on_tool_start(str(b.get("id")), str(b.get("name")), b.get("input"))
                        elif bt == "text" and not saw_step_text:
                            txt = b.get("text") or ""
                            if txt:
                                if sep_pending and renderer.answer_buf.strip():
                                    await renderer.add_text(txt, sep=True)
                                else:
                                    await renderer.add_text(txt)
                                sep_pending = False
                                saw_step_text = True
                                step_text += txt
                        elif bt == "thinking" and not saw_step_thinking:
                            txt = b.get("thinking") or ""
                            if txt:
                                saw_step_thinking = True
                                step_thinking += txt
                                await renderer.add_thinking(txt)
                elif t == "user":
                    msg = d.get("message") or {}
                    for b in msg.get("content") or []:
                        if isinstance(b, dict) and b.get("type") == "tool_result":
                            pv = flatten_content(b.get("content"))
                            await renderer.on_tool_result(str(b.get("tool_use_id")), pv, bool(b.get("is_error")))
                elif t == "result":
                    raw_result = d
                    got_result = True
                    break

            stopped = self.stop_event.is_set()
            duration = time.monotonic() - self.t0
            outcome.duration_s = duration
            outcome.tool_count = tool_count

            async def _cleanup(grace: float) -> None:
                if proc is not None and proc.returncode is None:
                    try:
                        await asyncio.wait_for(proc.wait(), grace)
                    except asyncio.TimeoutError:
                        await kill_process_group(proc)
                if stop_task is not None:
                    stop_task.cancel()
                    try:
                        await stop_task
                    except (asyncio.CancelledError, Exception):
                        pass
                if stderr_task is not None:
                    try:
                        await asyncio.wait_for(stderr_task, 2.0)
                    except Exception:
                        stderr_task.cancel()
                        try:
                            await stderr_task
                        except (asyncio.CancelledError, Exception):
                            pass
                outcome.stderr_tail = stderr_tail

            if stopped:
                outcome.ok = False
                outcome.stopped = True
                await renderer.finish(
                    ok=False, stopped=True, error=None, result_text=None,
                    duration_s=duration, tool_count=tool_count, num_turns=0, result=raw_result,
                )
                await _cleanup(1.5)
                return outcome

            if raw_result is not None:
                outcome.raw_result = raw_result
                try:
                    outcome.num_turns = int(raw_result.get("num_turns") or 0)
                except Exception:
                    outcome.num_turns = 0
                if raw_result.get("is_error") or raw_result.get("subtype") != "success":
                    outcome.ok = False
                    outcome.error = extract_error_text(raw_result)
                else:
                    outcome.ok = True
                    res_text = raw_result.get("result")
                    outcome.result_text = res_text if isinstance(res_text, str) else None
                # Finish the UI immediately; process teardown can linger for seconds after result.
                await renderer.finish(
                    ok=outcome.ok, stopped=False, error=outcome.error, result_text=outcome.result_text,
                    duration_s=duration, tool_count=tool_count, num_turns=outcome.num_turns, result=raw_result,
                )
                await _cleanup(1.5)
                return outcome

            # No result line: process exited / EOF -> collect stderr and exit info.
            await _cleanup(1.0)
            rc = proc.returncode
            outcome.ok = False
            detail = (outcome.stderr_tail or "").strip()
            if detail:
                outcome.error = detail[-1500:] + f"\n(exit code {rc})"
            else:
                outcome.error = f"qodercli exited with code {rc} without a result"
            await renderer.finish(
                ok=False, stopped=False, error=outcome.error, result_text=None,
                duration_s=duration, tool_count=tool_count, num_turns=0, result=None,
            )
            return outcome
        except asyncio.CancelledError:
            # Task cancelled (shutdown): kill the CLI process group and finalize UI, then re-raise.
            if proc is not None and proc.returncode is None:
                await kill_process_group(proc)
            for task in (stop_task, stderr_task):
                if task is not None:
                    task.cancel()
            try:
                await renderer.finish(
                    ok=False, stopped=True, error=None, result_text=None,
                    duration_s=time.monotonic() - self.t0, tool_count=outcome.tool_count,
                    num_turns=0, result=None,
                )
            except Exception:
                pass
            raise
        except Exception as e:
            logger.exception("turn runner crashed")
            outcome.ok = False
            outcome.error = f"internal error: {e}"
            try:
                await renderer.finish(
                    ok=False, stopped=False, error=outcome.error, result_text=None,
                    duration_s=time.monotonic() - self.t0, tool_count=outcome.tool_count,
                    num_turns=0, result=None,
                )
            except Exception:
                pass
            if proc is not None and proc.returncode is None:
                await kill_process_group(proc)
            return outcome
