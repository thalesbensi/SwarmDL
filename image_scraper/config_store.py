"""Persistent default settings and named presets stored in ~/.swarmdl_config.json."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

DEFAULT_CONFIG_PATH = Path.home() / ".swarmdl_config.json"

PATH_FIELDS = {"output", "cookies", "user_data_dir"}
SETTING_FIELDS = (
    "output",
    "media",
    "workers",
    "pages",
    "scrolls",
    "concurrency",
    "timeout",
    "min_bytes",
    "min_width",
    "min_height",
    "formats",
    "convert",
    "cookies",
    "user_data_dir",
    "headed",
    "quiet",
    "no_index",
    "sequential",
    "proxy",
    "dry_run",
    "delay",
    "zip_output",
    "skip_existing",
    "user_agent",
    "headers",
    "smart_filter",
)


def _read_store(config_path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    if not config_path.is_file():
        return {"defaults": {}, "presets": {}}
    try:
        data = json.loads(config_path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            data.setdefault("defaults", {})
            data.setdefault("presets", {})
            return data
    except Exception:
        pass
    return {"defaults": {}, "presets": {}}


def _write_store(store: dict[str, Any], config_path: Path = DEFAULT_CONFIG_PATH) -> Path:
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(json.dumps(store, indent=2, ensure_ascii=False), encoding="utf-8")
    return config_path


def extract_settings(args: argparse.Namespace) -> dict[str, Any]:
    """Serialize current argparse settings into a JSON-safe dictionary."""
    out: dict[str, Any] = {}
    for field in SETTING_FIELDS:
        if not hasattr(args, field):
            continue
        val = getattr(args, field)
        if isinstance(val, Path):
            out[field] = str(val)
        else:
            out[field] = val
    return out


def apply_settings_dict(
    args: argparse.Namespace,
    settings: dict[str, Any],
    *,
    only_unset_vs: argparse.Namespace | None = None,
) -> None:
    """Apply saved settings dict onto args, optionally preserving explicit CLI overrides."""
    for key, val in settings.items():
        if key not in SETTING_FIELDS or not hasattr(args, key):
            continue
        if only_unset_vs is not None and getattr(args, key) != getattr(only_unset_vs, key):
            continue
        if key in PATH_FIELDS:
            setattr(args, key, Path(val) if val else None)
        else:
            setattr(args, key, val)


def save_defaults(args: argparse.Namespace, config_path: Path = DEFAULT_CONFIG_PATH) -> Path:
    store = _read_store(config_path)
    store["defaults"] = extract_settings(args)
    return _write_store(store, config_path)


def load_defaults(config_path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    store = _read_store(config_path)
    defaults = store.get("defaults", {})
    return defaults if isinstance(defaults, dict) else {}


def clear_defaults(config_path: Path = DEFAULT_CONFIG_PATH) -> Path:
    store = _read_store(config_path)
    store["defaults"] = {}
    return _write_store(store, config_path)


def save_preset(name: str, args: argparse.Namespace, config_path: Path = DEFAULT_CONFIG_PATH) -> Path:
    cleaned = name.strip().lower()
    if not cleaned:
        raise ValueError("Preset name cannot be empty.")
    store = _read_store(config_path)
    store.setdefault("presets", {})[cleaned] = extract_settings(args)
    return _write_store(store, config_path)


def load_preset(name: str, config_path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    cleaned = name.strip().lower()
    store = _read_store(config_path)
    presets = store.get("presets", {})
    if cleaned not in presets:
        raise KeyError(f"Preset {name!r} not found.")
    return presets[cleaned]


def delete_preset(name: str, config_path: Path = DEFAULT_CONFIG_PATH) -> bool:
    cleaned = name.strip().lower()
    store = _read_store(config_path)
    presets = store.get("presets", {})
    if cleaned in presets:
        del presets[cleaned]
        _write_store(store, config_path)
        return True
    return False


def list_presets(config_path: Path = DEFAULT_CONFIG_PATH) -> list[str]:
    store = _read_store(config_path)
    presets = store.get("presets", {})
    return sorted(presets.keys()) if isinstance(presets, dict) else []
