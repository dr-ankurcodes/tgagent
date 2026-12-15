from __future__ import annotations

import os
import re
import shutil
import time
from pathlib import Path


def now_ts() -> float:
    return time.time()


def human_size(n: int | float | None) -> str:
    if n is None:
        return "?"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            if unit == "B":
                return f"{int(n)} B"
            return f"{n:.1f} {unit}"
        n /= 1024.0
    return f"{n:.1f} TB"


_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


def sanitize_filename(name: str | None, fallback: str = "file") -> str:
    name = (name or "").strip().replace("\\", "/").split("/")[-1]
    stem, dot, ext = name.rpartition(".")
    if not dot:
        stem, ext = name, ""
    stem = _SAFE_NAME_RE.sub("_", stem).strip("._") or fallback
    ext = _SAFE_NAME_RE.sub("", ext)[:16]
    if ext:
        out = f"{stem[:80]}.{ext}"
    else:
        out = stem[:80]
    return out or fallback


def slugify(name: str | None, max_len: int = 24) -> str:
    if not name:
        return ""
    s = re.sub(r"[^A-Za-z0-9]+", "-", name.strip().lower()).strip("-")
    s = re.sub(r"-{2,}", "-", s)
    return s[:max_len].strip("-")


def is_within(child: Path, parent: Path) -> bool:
    try:
        child.resolve().relative_to(parent.resolve())
        return True
    except ValueError:
        return False


# ---------------------------------------------------------------------------
# Qoder CLI session files
# ---------------------------------------------------------------------------

def encoded_project_dir(workspace: Path) -> str:
    """CLI encodes the project cwd by replacing path separators with dashes."""
    return str(workspace.resolve()).replace("/", "-").replace(os.sep, "-")


def delete_cli_session(qoder_home: Path, workspace: Path, session_id: str | None) -> int:
    """Delete the CLI session record (jsonl + per-session dir) for a session id.

    Returns number of removed paths. Searches the expected project dir first and
    falls back to globbing all project dirs in case the encoding changed.
    """
    if not session_id:
        return 0
    removed = 0
    projects = Path(qoder_home) / "projects"
    if not projects.is_dir():
        return 0
    candidates: list[Path] = []
    expected = projects / encoded_project_dir(workspace)
    candidates.append(expected)
    for d in projects.iterdir():
        if d.is_dir() and d != expected:
            candidates.append(d)
    for proj in candidates:
        sess_jsonl = proj / f"{session_id}.jsonl"
        sess_dir = proj / session_id
        if sess_jsonl.is_file():
            try:
                sess_jsonl.unlink()
                removed += 1
            except OSError:
                pass
        if sess_dir.is_dir():
            try:
                shutil.rmtree(sess_dir, ignore_errors=True)
                removed += 1
            except OSError:
                pass
    return removed


def delete_cli_project(qoder_home: Path, workspace: Path) -> int:
    """Remove all CLI session data recorded for this workspace cwd (its whole project dir)."""
    projects = Path(qoder_home) / "projects"
    if not projects.is_dir():
        return 0
    target = projects / encoded_project_dir(workspace)
    if not target.is_dir():
        return 0
    removed = 0
    try:
        removed = sum(1 for _ in target.iterdir())
    except OSError:
        pass
    shutil.rmtree(target, ignore_errors=True)
    return removed


# ---------------------------------------------------------------------------
# Workspace helpers
# ---------------------------------------------------------------------------

def count_workspace_files(workspace: Path) -> tuple[int, int]:
    """Count regular files and total bytes under workspace (all, incl. hidden dirs)."""
    count = 0
    total = 0
    if not workspace.is_dir():
        return 0, 0
    for root, dirs, files in os.walk(workspace):
        for f in files:
            p = Path(root) / f
            try:
                st = p.stat()
            except OSError:
                continue
            if p.is_file():
                count += 1
                total += st.st_size
    return count, total


def clear_workspace(workspace: Path) -> tuple[int, int]:
    """Remove everything inside workspace, keep the directory itself."""
    files, total = count_workspace_files(workspace)
    if workspace.is_dir():
        for child in workspace.iterdir():
            try:
                if child.is_dir() and not child.is_symlink():
                    shutil.rmtree(child, ignore_errors=True)
                else:
                    child.unlink()
            except OSError:
                pass
    workspace.mkdir(parents=True, exist_ok=True)
    (workspace / "uploads").mkdir(exist_ok=True)
    (workspace / "outbox").mkdir(exist_ok=True)
    return files, total


def list_workspace_files(workspace: Path, limit: int = 20) -> list[tuple[str, int]]:
    """List workspace files (relative paths, newest first), including hidden files.

    Skips __pycache__ and tgagent's internal temp/archive dirs: .tmp_send, outbox/.sent, outbox/.cleared.
    """
    out: list[tuple[float, str, int]] = []
    if not workspace.is_dir():
        return []
    ws = workspace.resolve()
    for root, dirs, files in os.walk(ws):
        rel_root = Path(root).relative_to(ws)
        pruned = []
        for d in dirs:
            rp = rel_root / d
            if d == "__pycache__":
                continue
            if d == ".tmp_send" and rel_root == Path("."):
                continue
            if len(rp.parts) == 2 and rp.parts[0] == "outbox" and d in (".sent", ".cleared"):
                continue
            pruned.append(d)
        dirs[:] = pruned
        for f in files:
            p = Path(root) / f
            try:
                st = p.stat()
            except OSError:
                continue
            if not p.is_file():
                continue
            rel = p.relative_to(ws).as_posix()
            out.append((st.st_mtime, rel, st.st_size))
    out.sort(reverse=True)
    return [(rel, size) for _, rel, size in out[:limit]]


# ---------------------------------------------------------------------------
# Outbox
# ---------------------------------------------------------------------------

def scan_outbox(workspace: Path) -> list[Path]:
    """Files directly inside outbox/ (non-hidden, regular files only)."""
    outbox = workspace / "outbox"
    if not outbox.is_dir():
        return []
    out: list[Path] = []
    for child in sorted(outbox.iterdir(), key=lambda p: p.name):
        if child.name.startswith("."):
            continue
        if child.is_file():
            out.append(child)
    return out


def archive_outbox(workspace: Path, subdir: str = ".cleared") -> int:
    """Move direct outbox files into outbox/<subdir>/<timestamp>/ (out of the scan path)."""
    files = scan_outbox(workspace)
    if not files:
        return 0
    dest_dir = workspace / "outbox" / subdir / time.strftime("%Y%m%d-%H%M%S")
    dest_dir.mkdir(parents=True, exist_ok=True)
    moved = 0
    for f in files:
        try:
            shutil.move(str(f), str(dest_dir / f.name))
            moved += 1
        except OSError:
            pass
    return moved


def archive_sent_files(workspace: Path, files: list[Path]) -> None:
    if not files:
        return
    dest_dir = workspace / "outbox" / ".sent" / time.strftime("%Y%m%d-%H%M%S")
    dest_dir.mkdir(parents=True, exist_ok=True)
    for f in files:
        try:
            shutil.move(str(f), str(dest_dir / f.name))
        except OSError:
            pass
