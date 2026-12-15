from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import Config


@dataclass(frozen=True)
class ModelEntry:
    id: str
    label: str


def _discover_settings_models(cfg: Config) -> list[ModelEntry]:
    entries: list[ModelEntry] = []
    settings = Path(cfg.qoder_home) / "settings.json"
    try:
        raw = json.loads(settings.read_text(encoding="utf-8"))
    except Exception:
        return entries
    providers: dict[str, Any] = raw.get("providers") or {}
    if not isinstance(providers, dict):
        return entries
    for pid, prov in providers.items():
        if not isinstance(prov, dict):
            continue
        models = prov.get("models") or []
        if not isinstance(models, list):
            continue
        for m in models:
            if not isinstance(m, dict):
                continue
            mid = m.get("model")
            if not mid:
                continue
            label = m.get("displayName") or mid
            entries.append(ModelEntry(id=f"{pid}/{mid}", label=label))
    return entries


def load_catalog(cfg: Config) -> list[ModelEntry]:
    """Build the server-side model allowlist shown by /model.

    Sources (in order):
      1. cfg.models override, if provided and non-empty
      2. ~/.qoder/settings.json `providers` (custom/BYOK models)
    If cfg.default_model is set and not already present, it is appended so the
    menu can mark it as current.
    """
    entries: list[ModelEntry] = []
    seen: set[str] = set()

    def add(mid: str | None, label: str | None = None) -> None:
        if not mid:
            return
        mid = str(mid)
        if mid in seen:
            return
        seen.add(mid)
        entries.append(ModelEntry(id=mid, label=label or mid.rsplit("/", 1)[-1]))

    if cfg.models:
        for item in cfg.models:
            if isinstance(item, str):
                add(item)
            elif isinstance(item, dict):
                add(item.get("id"), item.get("label"))
    else:
        for e in _discover_settings_models(cfg):
            add(e.id, e.label)

    if cfg.default_model:
        add(cfg.default_model)
    return entries


def model_label(catalog: list[ModelEntry], model_id: str | None) -> str:
    for e in catalog:
        if e.id == model_id:
            return e.label
    if model_id:
        return model_id.rsplit("/", 1)[-1]
    return "CLI default"
