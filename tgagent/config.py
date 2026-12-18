from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


def _expand(p: str | Path) -> Path:
    return Path(os.path.expanduser(str(p)))


@dataclass
class Config:
    bot_token: str
    allowed_user_ids: set[int] = field(default_factory=set)
    state_dir: Path = field(default_factory=lambda: Path("~/.tgagent").expanduser())
    workspace_root: Path | None = None
    qoder_home: Path = field(default_factory=lambda: Path("~/.qoder").expanduser())
    qodercli_path: str = "qodercli"
    base_url: str | None = None
    base_file_url: str | None = None
    models: list[dict[str, str]] | None = None
    default_model: str | None = None
    default_effort: str | None = "max"
    ephemeral_ttl_s: float = 5.0
    status_pulse_s: float = 2.0
    live_edit_interval_s: float = 2.0
    answer_edit_interval_s: float = 2.0
    tools_edit_interval_s: float = 1.5
    max_upload_mb: float | None = None
    quiet_window_s: float = 1.4
    max_batch_wait_s: float = 5.0
    outbox_enabled: bool = True
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        self.allowed_user_ids = {int(x) for x in self.allowed_user_ids}
        self.state_dir = _expand(self.state_dir)
        self.qoder_home = _expand(self.qoder_home)
        if self.workspace_root is None:
            self.workspace_root = self.state_dir / "workspaces"
        else:
            self.workspace_root = _expand(self.workspace_root)
        if self.base_url:
            self.base_url = self.base_url.rstrip("/")
            if not self.base_file_url:
                # http://host/bot -> http://host/file/bot
                if self.base_url.endswith("/bot"):
                    self.base_file_url = self.base_url[: -len("/bot")] + "/file/bot"
                else:
                    self.base_file_url = self.base_url
        if self.base_file_url:
            self.base_file_url = self.base_file_url.rstrip("/")

    @property
    def db_path(self) -> Path:
        return self.state_dir / "state.db"

    @property
    def log_path(self) -> Path:
        return self.state_dir / "tgagent.log"

    @property
    def max_upload_bytes(self) -> int:
        if self.max_upload_mb is not None:
            return int(self.max_upload_mb * 1024 * 1024)
        # Local Bot API server allows 2000 MB; cloud Bot API allows 50 MB.
        return (1900 if self.base_url else 45) * 1024 * 1024

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Config":
        known = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        clean = {k: v for k, v in data.items() if k in known}
        if "workspace_root" in clean and clean["workspace_root"]:
            clean["workspace_root"] = _expand(clean["workspace_root"])
        if "qoder_home" in clean and clean["qoder_home"]:
            clean["qoder_home"] = _expand(clean["qoder_home"])
        if "state_dir" in clean and clean["state_dir"]:
            clean["state_dir"] = _expand(clean["state_dir"])
        return cls(**clean)


def load_config(path: str | Path | None = None) -> Config:
    """Load config from JSON file (TGAGENT_CONFIG or $TGAGENT_HOME/config.json)."""
    explicit = path or os.environ.get("TGAGENT_CONFIG")
    if explicit:
        cfg_path = _expand(explicit)
    else:
        state = _expand(os.environ.get("TGAGENT_HOME", "~/.tgagent"))
        cfg_path = state / "config.json"
    if not cfg_path.exists():
        raise FileNotFoundError(
            f"Config file not found: {cfg_path}. Copy config.example.json and fill it in."
        )
    raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    token = os.environ.get("TGAGENT_BOT_TOKEN") or raw.get("bot_token") or ""
    raw["bot_token"] = token
    cfg = Config.from_dict(raw)
    if not cfg.bot_token:
        raise ValueError("bot_token is required (config or TGAGENT_BOT_TOKEN env)")
    if not cfg.allowed_user_ids:
        raise ValueError("allowed_user_ids must list at least one Telegram user id")
    return cfg
