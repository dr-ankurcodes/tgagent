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
    efforts: tuple[str, ...] | None = None


def _read_settings(cfg: Config) -> dict[str, Any]:
    settings = Path(cfg.qoder_home) / "settings.json"
    try:
        raw = json.loads(settings.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return raw if isinstance(raw, dict) else {}


def _model_efforts(m: dict[str, Any]) -> tuple[str, ...] | None:
    """Per-model effort levels from capabilities.thinking.supportedEffortLevels."""
    cap = m.get("capabilities")
    if not isinstance(cap, dict):
        return None
    th = cap.get("thinking")
    if not isinstance(th, dict):
        return None
    levels = th.get("supportedEffortLevels")
    if not isinstance(levels, list):
        return None
    out = tuple(str(x) for x in levels if isinstance(x, str) and x.strip())
    return out or None


def _discover_settings_models(raw: dict[str, Any]) -> list[ModelEntry]:
    entries: list[ModelEntry] = []
    providers: Any = raw.get("providers") or {}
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
            entries.append(ModelEntry(id=f"{pid}/{mid}", label=label, efforts=_model_efforts(m)))
    return entries


def load_effort_info(cfg: Config) -> tuple[dict[str, tuple[str, ...]], str | None]:
    """Return (model id -> supported effort levels, CLI settings default model id)."""
    raw = _read_settings(cfg)
    caps: dict[str, tuple[str, ...]] = {}
    for e in _discover_settings_models(raw):
        if e.efforts:
            caps[e.id] = e.efforts
    default_name = None
    model_section = raw.get("model")
    if isinstance(model_section, dict):
        name = model_section.get("name")
        if isinstance(name, str) and name:
            default_name = name
    return caps, default_name


def load_catalog(cfg: Config) -> list[ModelEntry]:
    """Build the server-side model allowlist shown in the panel's model menu.

    Sources (in order):
      1. cfg.models override, if provided and non-empty
      2. ~/.qoder/settings.json `providers` (custom/BYOK models)
    If cfg.default_model is set and not already present, it is appended so the
    menu can mark it as current. Effort capabilities are attached whenever the
    model id is present in settings.json.
    """
    raw = _read_settings(cfg)
    discovered = _discover_settings_models(raw)
    caps = {e.id: e.efforts for e in discovered if e.efforts}

    entries: list[ModelEntry] = []
    seen: set[str] = set()

    def add(mid: str | None, label: str | None = None, efforts: tuple[str, ...] | None = None) -> None:
        if not mid:
            return
        mid = str(mid)
        if mid in seen:
            return
        seen.add(mid)
        entries.append(ModelEntry(
            id=mid,
            label=label or mid.rsplit("/", 1)[-1],
            efforts=efforts if efforts is not None else caps.get(mid),
        ))

    if cfg.models:
        for item in cfg.models:
            if isinstance(item, str):
                add(item)
            elif isinstance(item, dict):
                add(item.get("id"), item.get("label"))
    else:
        for e in discovered:
            add(e.id, e.label, e.efforts)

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
