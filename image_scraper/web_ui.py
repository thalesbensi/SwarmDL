"""Local browser Web UI dashboard for SwarmDL (zero external web framework deps)."""

from __future__ import annotations

import asyncio
import io
import json
import mimetypes
import os
import re
import shutil
import subprocess
import sys
import threading
import uuid
import webbrowser
import zipfile
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from .config_store import (
    DEFAULT_CONFIG_PATH,
    delete_preset as store_delete_preset,
    list_presets as store_list_presets,
    load_preset as store_load_preset,
)
from .downloader import DownloadEvent
from .gallery_index import (
    build_gallery_index,
    collect_gallery_stats,
    dedupe_gallery,
    get_scraped_urls,
    update_manifest,
)
from .queue_runner import (
    JobResult,
    parse_urls_from_text,
    prepare_url_queue,
    run_bulk_queue,
    save_failed_urls,
)
from .utils import (
    KNOWN_IMAGE_EXTS,
    KNOWN_VIDEO_EXTS,
    parse_allowed_formats,
    url_to_folder_name,
    zip_folder,
)


@dataclass
class WebJobState:
    job_id: str
    status: str = "running"  # "running" | "done" | "error"
    total: int = 0
    completed: int = 0
    workers: dict[str, str] = field(default_factory=dict)
    logs: list[dict[str, str]] = field(default_factory=list)
    results: list[dict[str, Any]] = field(default_factory=list)
    error: str | None = None
    lock: threading.Lock = field(default_factory=threading.Lock)

    def add_log(self, level: str, message: str, worker: str = "") -> None:
        with self.lock:
            self.logs.append({"level": level, "worker": worker, "message": message})


class WebJobManager:
    """Thread-safe manager for background scrape jobs triggered from the Web UI."""

    def __init__(self, output_dir: Path) -> None:
        self.output_dir = output_dir
        self._jobs: dict[str, WebJobState] = {}
        self._lock = threading.Lock()

    def get_job(self, job_id: str) -> WebJobState | None:
        with self._lock:
            return self._jobs.get(job_id)

    def start_job(self, payload: dict[str, Any]) -> tuple[WebJobState, list[tuple[str, str]]]:
        raw_text = str(payload.get("urls", ""))
        raw_tokens = parse_urls_from_text(raw_text)
        valid_urls, invalid_entries = prepare_url_queue(raw_tokens)

        skip_existing = bool(payload.get("skip_existing", False))
        dry_run = bool(payload.get("dry_run", False))
        if skip_existing and not dry_run and valid_urls:
            scraped = get_scraped_urls(self.output_dir)
            filtered: list[str] = []
            for u in valid_urls:
                folder = self.output_dir / url_to_folder_name(u)
                if u.rstrip("/") in scraped or (folder.is_dir() and any(folder.iterdir())):
                    continue
                filtered.append(u)
            valid_urls = filtered

        job_id = uuid.uuid4().hex[:10]
        state = WebJobState(job_id=job_id, total=len(valid_urls))
        with self._lock:
            self._jobs[job_id] = state

        if not valid_urls:
            state.status = "done"
            state.add_log("INFO", "No new valid URLs to scrape.")
            return state, invalid_entries

        workers = max(1, min(int(payload.get("workers", 3)), len(valid_urls)))
        media_mode = str(payload.get("media", "all"))
        if media_mode not in {"all", "images", "videos"}:
            media_mode = "all"

        raw_scrolls = str(payload.get("scrolls", "5")).strip().lower()
        scroll_passes: int | str = "auto" if raw_scrolls == "auto" else max(0, int(raw_scrolls or 0))
        max_pages = max(1, int(payload.get("pages", 1)))
        min_width = max(0, int(payload.get("min_width", 0)))
        min_height = max(0, int(payload.get("min_height", 0)))
        min_bytes = max(0, int(payload.get("min_bytes", 0)))
        delay_seconds = max(0.0, float(payload.get("delay", 0.0)))
        formats_raw = str(payload.get("formats", "") or "")
        allowed_formats = parse_allowed_formats(formats_raw)
        convert_raw = str(payload.get("convert", "") or "").strip().lower()
        convert_to = convert_raw if convert_raw in {"jpg", "png", "webp"} else None
        sequential = bool(payload.get("sequential", False))
        smart_filter = bool(payload.get("smart_filter", False))
        zip_output = bool(payload.get("zip_output", False))
        proxy = str(payload.get("proxy", "") or "").strip() or None

        state.add_log("QUEUE", f"Queued {len(valid_urls)} URL(s) across {workers} worker(s).")

        def _runner() -> None:
            def on_worker_start(wid: int, idx: int, url: str) -> None:
                with state.lock:
                    state.workers[f"W{wid}"] = f"({idx}/{len(valid_urls)}) Loading {url}"
                state.add_log("START", f"({idx}/{len(valid_urls)}) {url}", f"W{wid}")

            def on_worker_status(wid: int, _url: str, msg: str) -> None:
                with state.lock:
                    state.workers[f"W{wid}"] = msg
                state.add_log("INFO", msg, f"W{wid}")

            def on_job_found(wid: int, url: str, total: int, breakdown: str) -> None:
                bd = f" ({breakdown})" if breakdown else ""
                state.add_log("FOUND", f"Encountered {total} media item(s){bd}", f"W{wid}")
                with state.lock:
                    state.workers[f"W{wid}"] = f"Downloading 0/{total} from {url}"

            def on_job_progress(wid: int, url: str, ev: DownloadEvent) -> None:
                with state.lock:
                    state.workers[f"W{wid}"] = f"Downloading {ev.completed}/{ev.total} from {url}"
                if ev.status == "saved":
                    state.add_log("SAVED", f"{ev.filename} ({ev.size_bytes or 0} B) [{ev.media_kind}]", f"W{wid}")
                elif ev.status == "duplicate":
                    state.add_log("DUP", f"Skipped duplicate: {ev.url}", f"W{wid}")
                elif ev.status == "skipped":
                    state.add_log("SKIP", f"{ev.reason or 'skipped'}: {ev.url}", f"W{wid}")
                else:
                    state.add_log("FAIL", f"{ev.reason or 'error'}: {ev.url}", f"W{wid}")

            def on_job_done(wid: int, res: JobResult) -> None:
                with state.lock:
                    state.completed += 1
                    state.workers[f"W{wid}"] = "idle"
                if res.status == "ok" and res.summary:
                    state.add_log(
                        "DONE",
                        f"{res.url} — {res.summary.saved} saved ({res.summary.total_bytes_saved} B)",
                        f"W{wid}",
                    )
                elif res.status == "dry_run":
                    state.add_log(
                        "DRY",
                        f"{res.url} — {res.discovered_images} image(s), {res.discovered_videos} video(s)",
                        f"W{wid}",
                    )
                elif res.status == "no_media":
                    state.add_log("WARN", f"{res.url} — no media found", f"W{wid}")
                else:
                    state.add_log("ERROR", f"{res.url} — {res.error or 'failed'}", f"W{wid}")

            try:
                results = asyncio.run(
                    run_bulk_queue(
                        valid_urls,
                        self.output_dir,
                        workers=workers,
                        media_mode=media_mode,
                        scroll_passes=scroll_passes,
                        max_pages=max_pages,
                        min_bytes=min_bytes,
                        min_width=min_width,
                        min_height=min_height,
                        allowed_formats=allowed_formats,
                        convert_to=convert_to,
                        sequential=sequential,
                        smart_filter=smart_filter,
                        proxy=proxy,
                        dry_run=dry_run,
                        delay_seconds=delay_seconds,
                        on_worker_start=on_worker_start,
                        on_worker_status=on_worker_status,
                        on_job_found=on_job_found,
                        on_job_progress=on_job_progress,
                        on_job_done=on_job_done,
                    )
                )

                serialized: list[dict[str, Any]] = []
                failed_urls: list[str] = []
                saved_any = False
                for res in results:
                    if res.status == "ok" and res.summary and res.output_dir:
                        if res.summary.saved > 0:
                            saved_any = True
                            update_manifest(self.output_dir, res.output_dir.name, source_url=res.url)
                            if zip_output:
                                zp = zip_folder(res.output_dir)
                                state.add_log("ZIP", f"Created {zp.name} ({zp.stat().st_size} B)")
                        serialized.append(
                            {
                                "url": res.url,
                                "status": res.status,
                                "images": res.summary.saved_images,
                                "videos": res.summary.saved_videos,
                                "bytes": res.summary.total_bytes_saved,
                                "folder": res.output_dir.name,
                            }
                        )
                    elif res.status == "dry_run":
                        serialized.append(
                            {
                                "url": res.url,
                                "status": "dry_run",
                                "images": res.discovered_images,
                                "videos": res.discovered_videos,
                                "bytes": 0,
                                "folder": "",
                            }
                        )
                    else:
                        if res.status == "failed":
                            failed_urls.append(res.url)
                        serialized.append(
                            {
                                "url": res.url,
                                "status": res.status,
                                "images": 0,
                                "videos": 0,
                                "bytes": 0,
                                "folder": "",
                                "error": res.error or "",
                            }
                        )

                if saved_any:
                    build_gallery_index(self.output_dir)
                if not dry_run:
                    save_failed_urls(self.output_dir, failed_urls)

                with state.lock:
                    state.results = serialized
                    state.status = "done"
            except Exception as exc:
                with state.lock:
                    state.error = str(exc)
                    state.status = "error"
                state.add_log("ERROR", f"Job failed: {exc}")

        threading.Thread(target=_runner, daemon=True).start()
        return state, invalid_entries


def _open_folder_in_os(target: Path) -> None:
    resolved = target.resolve()
    if sys.platform == "win32":
        os.startfile(str(resolved))  # type: ignore[attr-defined]
    elif sys.platform == "darwin":
        subprocess.Popen(["open", str(resolved)])
    else:
        subprocess.Popen(["xdg-open", str(resolved)])


def _save_raw_preset(name: str, settings: dict[str, Any], config_path: Path = DEFAULT_CONFIG_PATH) -> None:
    cleaned = name.strip().lower()
    if not cleaned:
        raise ValueError("Preset name cannot be empty.")
    data: dict[str, Any] = {"defaults": {}, "presets": {}}
    if config_path.is_file():
        try:
            loaded = json.loads(config_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                data = loaded
                data.setdefault("defaults", {})
                data.setdefault("presets", {})
        except Exception:
            pass
    data["presets"][cleaned] = settings
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")


def _list_gallery_payload(base_dir: Path) -> dict[str, Any]:
    stats_rows = collect_gallery_stats(base_dir)
    folders: list[dict[str, Any]] = []
    total_images = 0
    total_videos = 0
    total_bytes = 0

    for row in stats_rows:
        fname = str(row["name"])
        subdir = base_dir / fname
        files: list[dict[str, str]] = []
        if subdir.is_dir():
            for fp in sorted((f for f in subdir.iterdir() if f.is_file()), key=lambda f: f.name.lower()):
                ext = fp.suffix.lower()
                if ext in KNOWN_IMAGE_EXTS:
                    files.append({"name": fp.name, "kind": "image", "size": fp.stat().st_size})
                elif ext in KNOWN_VIDEO_EXTS:
                    files.append({"name": fp.name, "kind": "video", "size": fp.stat().st_size})
        imgs = int(row["images"])  # type: ignore[arg-type]
        vids = int(row["videos"])  # type: ignore[arg-type]
        sz = int(row["bytes"])  # type: ignore[arg-type]
        total_images += imgs
        total_videos += vids
        total_bytes += sz
        folders.append(
            {
                "name": fname,
                "source_url": row["source_url"],
                "scraped_at": row["scraped_at"],
                "images": imgs,
                "videos": vids,
                "bytes": sz,
                "has_zip": bool(row["has_zip"]),
                "mtime": subdir.stat().st_mtime if subdir.is_dir() else 0,
                "files": files,
            }
        )

    return {
        "output_dir": str(base_dir.resolve()),
        "total_folders": len(folders),
        "total_images": total_images,
        "total_videos": total_videos,
        "total_bytes": total_bytes,
        "folders": folders,
    }


DASHBOARD_HTML = r"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>SwarmDL — Local Web UI</title>
  <style>
    :root {
      color-scheme: dark;
      --bg: #0b0e14;
      --surface: #141923;
      --surface-2: #1b2230;
      --border: #283244;
      --text: #e6edf3;
      --muted: #8b949e;
      --accent: #38bdf8;
      --green: #34d399;
      --yellow: #fbbf24;
      --red: #f87171;
      --magenta: #c084fc;
      --thumb-min: 185px;
      --thumb-h: 165px;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
    }
    .topbar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 14px 24px;
      background: var(--surface);
      border-bottom: 1px solid var(--border);
      position: sticky;
      top: 0;
      z-index: 20;
      gap: 16px;
      flex-wrap: wrap;
    }
    .brand { display: flex; align-items: center; gap: 10px; }
    .brand h1 { margin: 0; font-size: 1.25rem; color: var(--accent); letter-spacing: 0.3px; }
    .brand span { color: var(--muted); font-size: 0.85rem; }
    .tabs { display: flex; gap: 8px; }
    .tab-btn {
      background: var(--surface-2);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 8px 14px;
      border-radius: 8px;
      cursor: pointer;
      font-weight: 500;
    }
    .tab-btn.active { border-color: var(--accent); color: var(--accent); }
    .container { max-width: 1280px; margin: 0 auto; padding: 20px 24px 48px; }
    .panel {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 18px;
      margin-bottom: 20px;
    }
    .panel h2 { margin: 0 0 12px; font-size: 1.05rem; }
    .panel-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
      margin-bottom: 10px;
    }
    .panel-head h2 { margin: 0; }
    .file-attach-row {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }
    .scroll-input-row {
      display: flex;
      align-items: center;
      gap: 8px;
    }
    .scroll-input-row input[type="number"] {
      flex: 1;
      min-width: 0;
    }
    .scroll-auto-label {
      display: flex;
      align-items: center;
      gap: 4px;
      color: var(--text);
      font-size: 0.82rem;
      white-space: nowrap;
      cursor: pointer;
    }
    textarea {
      width: 100%;
      min-height: 105px;
      background: var(--bg);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px 12px;
      font-family: ui-monospace, Consolas, monospace;
      font-size: 0.9rem;
      resize: vertical;
      transition: border-color 0.15s ease, box-shadow 0.15s ease;
    }
    textarea.drag-over {
      border-color: var(--accent);
      box-shadow: 0 0 0 2px rgba(56, 189, 248, 0.25);
    }
    .opts-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(150px, 1fr));
      gap: 10px;
      margin-top: 12px;
    }
    label.field {
      display: flex;
      flex-direction: column;
      gap: 4px;
      font-size: 0.8rem;
      color: var(--muted);
    }
    input[type="text"], input[type="number"], input[type="search"], select {
      background: var(--bg);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 7px 9px;
      font-size: 0.86rem;
    }
    .checks {
      display: flex;
      flex-wrap: wrap;
      gap: 16px;
      margin-top: 12px;
      font-size: 0.86rem;
    }
    .checks label { display: flex; align-items: center; gap: 6px; cursor: pointer; }
    .actions { display: flex; gap: 10px; align-items: center; margin-top: 14px; flex-wrap: wrap; }
    .btn {
      background: var(--accent);
      color: #06121c;
      border: none;
      padding: 9px 18px;
      border-radius: 8px;
      font-weight: 600;
      cursor: pointer;
    }
    .btn:disabled { opacity: 0.5; cursor: not-allowed; }
    .btn.secondary {
      background: var(--surface-2);
      color: var(--text);
      border: 1px solid var(--border);
    }
    .btn.danger {
      background: transparent;
      color: var(--red);
      border: 1px solid rgba(248, 113, 113, 0.45);
    }
    .btn.danger:hover {
      background: rgba(248, 113, 113, 0.12);
    }
    .folder-actions {
      display: flex;
      gap: 6px;
      flex-wrap: wrap;
      align-items: center;
    }
    .progress-wrap {
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 999px;
      height: 12px;
      overflow: hidden;
      margin: 10px 0;
    }
    .progress-bar {
      height: 100%;
      width: 0%;
      background: linear-gradient(90deg, var(--accent), var(--green));
      transition: width 0.25s ease;
    }
    .workers-row { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 10px; }
    .worker-pill {
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 5px 10px;
      font-size: 0.8rem;
      color: var(--muted);
      max-width: 100%;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .worker-pill strong { color: var(--magenta); margin-right: 6px; }
    .log-box {
      background: #07090d;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px 12px;
      height: 240px;
      overflow-y: auto;
      font-family: ui-monospace, Consolas, monospace;
      font-size: 0.8rem;
      line-height: 1.5;
    }
    .log-line { white-space: pre-wrap; word-break: break-all; }
    .lvl-SAVED, .lvl-DONE, .lvl-FOUND { color: var(--green); }
    .lvl-ERROR, .lvl-FAIL { color: var(--red); }
    .lvl-WARN, .lvl-DUP, .lvl-SKIP { color: var(--yellow); }
    .lvl-QUEUE, .lvl-START, .lvl-DRY, .lvl-ZIP { color: var(--accent); }
    .lvl-INFO { color: var(--muted); }
    .gallery-toolbar {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
      margin-bottom: 16px;
    }
    .gallery-explorer {
      display: grid;
      grid-template-columns: 270px 1fr;
      gap: 18px;
      align-items: start;
    }
    .gallery-explorer.sidebar-collapsed {
      grid-template-columns: 1fr;
    }
    .gallery-explorer.sidebar-collapsed .dir-sidebar {
      display: none;
    }
    @media (max-width: 820px) {
      .gallery-explorer {
        grid-template-columns: 1fr;
      }
    }
    .dir-sidebar {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 12px;
      position: sticky;
      top: 74px;
      max-height: calc(100vh - 96px);
      overflow-y: auto;
    }
    .dir-search {
      width: 100%;
      margin-bottom: 8px;
      padding: 6px 8px;
      font-size: 0.8rem;
    }
    .dir-sidebar-title {
      font-size: 0.78rem;
      text-transform: uppercase;
      letter-spacing: 0.6px;
      color: var(--muted);
      margin: 0 0 8px 4px;
    }
    .dir-item {
      display: flex;
      flex-direction: column;
      gap: 2px;
      width: 100%;
      text-align: left;
      background: transparent;
      border: 1px solid transparent;
      border-radius: 8px;
      padding: 8px 10px;
      color: var(--text);
      cursor: pointer;
      margin-bottom: 4px;
    }
    .dir-item:hover {
      background: var(--surface-2);
    }
    .dir-item.active {
      background: var(--surface-2);
      border-color: var(--accent);
    }
    .dir-item-name {
      font-size: 0.86rem;
      font-weight: 500;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .dir-item-meta {
      font-size: 0.74rem;
      color: var(--muted);
    }
    .folder-card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 16px;
      margin-bottom: 20px;
    }
    .folder-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      flex-wrap: wrap;
      margin-bottom: 12px;
    }
    .folder-head h3 { margin: 0; font-size: 1rem; word-break: break-all; }
    .folder-meta { color: var(--muted); font-size: 0.8rem; margin-top: 2px; }
    .grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(var(--thumb-min), 1fr));
      gap: 10px;
    }
    .media-card {
      position: relative;
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      overflow: hidden;
    }
    .media-card img, .media-card video {
      width: 100%;
      height: var(--thumb-h);
      object-fit: cover;
      display: block;
      background: #000;
    }
    .card-del {
      position: absolute;
      top: 6px;
      right: 6px;
      background: rgba(11, 14, 20, 0.8);
      color: var(--red);
      border: 1px solid rgba(248, 113, 113, 0.5);
      border-radius: 6px;
      width: 24px;
      height: 24px;
      font-size: 0.9rem;
      line-height: 1;
      cursor: pointer;
      opacity: 0;
      transition: opacity 0.15s ease;
    }
    .media-card:hover .card-del { opacity: 1; }
    .card-expand {
      position: absolute;
      top: 6px;
      left: 6px;
      background: rgba(11, 14, 20, 0.8);
      color: var(--accent);
      border: 1px solid rgba(56, 189, 248, 0.5);
      border-radius: 6px;
      width: 24px;
      height: 24px;
      font-size: 0.85rem;
      line-height: 1;
      cursor: pointer;
      opacity: 0;
      transition: opacity 0.15s ease;
      z-index: 2;
    }
    .media-card:hover .card-expand { opacity: 1; }
    .media-card.selected {
      border-color: var(--accent);
      box-shadow: 0 0 0 2px rgba(56, 189, 248, 0.35);
    }
    .card-check {
      position: absolute;
      top: 6px;
      left: 6px;
      width: 20px;
      height: 20px;
      cursor: pointer;
      accent-color: var(--accent);
      z-index: 2;
    }
    .select-bar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      flex-wrap: wrap;
      gap: 10px;
      background: var(--surface-2);
      border: 1px solid var(--accent);
      border-radius: 10px;
      padding: 10px 14px;
      margin-bottom: 14px;
    }
    .load-more-row {
      display: flex;
      justify-content: center;
      gap: 10px;
      margin-top: 14px;
    }
    .lb-toolbar {
      position: fixed;
      top: 16px;
      right: 20px;
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
      z-index: 1002;
    }
    .lb-btn {
      background: rgba(27, 34, 48, 0.9);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 12px;
      font-size: 0.84rem;
      cursor: pointer;
      text-decoration: none;
    }
    .lb-btn:hover { border-color: var(--accent); color: var(--accent); }
    .lb-btn.danger { color: var(--red); border-color: rgba(248, 113, 113, 0.5); }
    .lb-btn.active { border-color: var(--green); color: var(--green); }
    .media-card img { cursor: zoom-in; }
    .caption {
      padding: 5px 8px;
      font-size: 0.76rem;
      color: var(--muted);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .hidden { display: none !important; }
    #lightbox {
      display: none;
      position: fixed;
      inset: 0;
      background: rgba(0, 0, 0, 0.92);
      z-index: 1000;
      align-items: center;
      justify-content: center;
      flex-direction: column;
      padding: 20px;
    }
    #lightbox.open { display: flex; }
    .lb-stage {
      display: flex;
      align-items: center;
      justify-content: center;
      gap: 16px;
      max-width: 96vw;
    }
    #lightbox img {
      max-width: 84vw;
      max-height: 82vh;
      border-radius: 8px;
      transition: transform 0.1s ease;
      cursor: zoom-in;
      user-select: none;
    }
    #lightbox img.zoomed {
      cursor: grab;
    }
    #lightbox img.dragging {
      cursor: grabbing;
      transition: none;
    }
    #lightbox video {
      max-width: 84vw;
      max-height: 82vh;
      border-radius: 8px;
      background: #000;
    }
    .lb-nav {
      background: rgba(27, 34, 48, 0.85);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 999px;
      width: 44px;
      height: 44px;
      font-size: 1.4rem;
      cursor: pointer;
      flex-shrink: 0;
    }
    .lb-nav:hover { border-color: var(--accent); color: var(--accent); }
    .lb-close {
      position: fixed;
      top: 16px;
      right: 20px;
      background: rgba(27, 34, 48, 0.85);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 12px;
      cursor: pointer;
    }
    #lb-cap { color: var(--muted); margin-top: 10px; font-size: 0.9rem; }
    .confirm-toggle {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      font-size: 0.82rem;
      color: var(--text);
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 10px;
      cursor: pointer;
      user-select: none;
    }
    .undo-toast {
      position: fixed;
      bottom: 22px;
      left: 50%;
      transform: translateX(-50%);
      background: var(--surface-2);
      border: 1px solid var(--accent);
      color: var(--text);
      border-radius: 10px;
      padding: 10px 16px;
      display: flex;
      align-items: center;
      gap: 14px;
      box-shadow: 0 10px 30px rgba(0, 0, 0, 0.55);
      z-index: 1200;
      font-size: 0.88rem;
    }
  </style>
</head>
<body>
  <div class="topbar">
    <div class="brand">
      <h1>SwarmDL</h1>
      <span>Local Web Dashboard</span>
    </div>
    <div class="tabs">
      <button class="tab-btn active" id="tab-scrape" onclick="switchTab('scrape')">Scrape &amp; Queue</button>
      <button class="tab-btn" id="tab-gallery" onclick="switchTab('gallery')">Gallery</button>
    </div>
  </div>

  <div class="container">
    <div id="view-scrape">
      <div class="panel">
        <div class="panel-head">
          <h2>URLs to Scrape (one or more per line, or drop a .txt file)</h2>
          <div class="file-attach-row">
            <select id="preset-select" onchange="applySelectedPreset()" title="Load saved preset">
              <option value="">Presets...</option>
            </select>
            <button type="button" class="btn secondary" style="padding:6px 10px;font-size:0.82rem;" onclick="saveCurrentPreset()">Save Preset</button>
            <button type="button" class="btn secondary" style="padding:6px 10px;font-size:0.82rem;" onclick="deleteSelectedPreset()">Del Preset</button>
            <input type="file" id="urls-file" accept=".txt,.csv,text/plain" class="hidden" onchange="handleUrlsFile(event)" />
            <button type="button" class="btn secondary" style="padding:6px 12px;font-size:0.82rem;" onclick="document.getElementById('urls-file').click()">Attach URLs File (.txt)</button>
            <button type="button" class="btn secondary" style="padding:6px 10px;font-size:0.82rem;" onclick="clearUrls()">Clear</button>
            <span id="file-badge" style="color: var(--muted); font-size: 0.8rem;"></span>
          </div>
        </div>
        <textarea id="urls" placeholder="https://example.com/gallery&#10;https://another-site.com/photos&#10;(or drag &amp; drop a .txt file here)"></textarea>
        <div class="opts-grid">
          <label class="field">Media
            <select id="opt-media">
              <option value="all">All (Images &amp; Videos)</option>
              <option value="images">Images only</option>
              <option value="videos">Videos only</option>
            </select>
          </label>
          <label class="field">Workers
            <input id="opt-workers" type="number" min="1" max="12" value="3" />
          </label>
          <label class="field">Pages (Pagination)
            <input id="opt-pages" type="number" min="1" max="100" value="1" />
          </label>
          <div class="field" style="display:flex;flex-direction:column;gap:4px;font-size:0.8rem;color:var(--muted);">
            <span>Scrolls</span>
            <div class="scroll-input-row">
              <input id="opt-scrolls" type="number" min="0" value="5" />
              <label class="scroll-auto-label">
                <input type="checkbox" id="opt-scrolls-auto" onchange="toggleAutoScroll()" /> Auto
              </label>
            </div>
          </div>
          <label class="field">Convert Images
            <select id="opt-convert">
              <option value="">None (Keep Original)</option>
              <option value="jpg">JPG</option>
              <option value="png">PNG</option>
              <option value="webp">WebP</option>
            </select>
          </label>
          <label class="field">Min Width (px)
            <input id="opt-min-width" type="number" min="0" value="0" />
          </label>
          <label class="field">Min Height (px)
            <input id="opt-min-height" type="number" min="0" value="0" />
          </label>
          <label class="field">Formats (e.g. jpg,png)
            <input id="opt-formats" type="text" placeholder="all" />
          </label>
          <label class="field">Delay (seconds)
            <input id="opt-delay" type="number" min="0" step="0.5" value="0" />
          </label>
          <label class="field">Proxy URL
            <input id="opt-proxy" type="text" placeholder="http://127.0.0.1:8080" />
          </label>
        </div>
        <div class="checks">
          <label><input type="checkbox" id="opt-smart-filter" /> Smart filter (skip banners/icons/UI)</label>
          <label><input type="checkbox" id="opt-sequential" /> Sequential names (001.jpg)</label>
          <label><input type="checkbox" id="opt-zip" /> Auto-ZIP folders</label>
          <label><input type="checkbox" id="opt-skip" /> Skip already scraped</label>
          <label><input type="checkbox" id="opt-dry" /> Dry-run preview</label>
        </div>
        <div class="actions">
          <button class="btn" id="btn-start" onclick="startScrape()">Start Scrape</button>
          <span id="job-status" style="color: var(--muted); font-size: 0.88rem;"></span>
        </div>
      </div>

      <div class="panel">
        <h2>Live Progress &amp; Worker Logs</h2>
        <div class="progress-wrap"><div class="progress-bar" id="prog-bar"></div></div>
        <div class="workers-row" id="workers-row"></div>
        <div class="log-box" id="log-box"><div class="log-line lvl-INFO">Ready. Paste one or more URLs above and click Start Scrape.</div></div>
      </div>
    </div>

    <div id="view-gallery" class="hidden">
      <div class="gallery-toolbar">
        <div id="gallery-stats" style="color: var(--muted); font-size: 0.9rem;">Loading gallery...</div>
        <div style="display: flex; gap: 8px; flex-wrap: wrap;">
          <select id="g-folder" onchange="selectFolder(this.value)" title="Select directory">
            <option value="__all__">All Folders</option>
          </select>
          <select id="g-sort" onchange="renderDirectoryControls(); renderGallery();" title="Sort folders">
            <option value="newest">Sort: Newest</option>
            <option value="name">Sort: Name A–Z</option>
            <option value="size">Sort: Largest</option>
            <option value="count">Sort: Most Media</option>
          </select>
          <select id="g-size" onchange="setThumbSize(this.value)" title="Thumbnail size">
            <option value="compact">Size: Compact</option>
            <option value="medium" selected>Size: Medium</option>
            <option value="large">Size: Large</option>
          </select>
          <input id="g-search" type="search" placeholder="Filter folders or files..." oninput="renderGallery()" />
          <select id="g-kind" onchange="renderGallery()">
            <option value="all">All Media</option>
            <option value="image">Images</option>
            <option value="video">Videos</option>
          </select>
          <label class="confirm-toggle" title="Ask for confirmation before deleting files or folders">
            <input type="checkbox" id="opt-confirm-delete" checked onchange="saveConfirmDeletePref()" />
            Confirm delete
          </label>
          <button class="btn secondary" id="btn-undo-delete" onclick="undoLastDelete()" disabled title="Revert last deletion (Ctrl+Z)">Undo</button>
          <button class="btn danger" id="btn-flush-trash" onclick="flushTrash()" disabled title="Permanently empty gallery/.trash">Flush Trash</button>
          <button class="btn secondary" id="btn-sidebar-toggle" onclick="toggleSidebar()" title="Toggle directory sidebar">Hide Sidebar</button>
          <button class="btn secondary" id="btn-select-mode" onclick="toggleSelectMode()">Select</button>
          <button class="btn secondary" onclick="loadGallery()">Refresh</button>
          <button class="btn secondary" onclick="runDedupe()">Dedupe</button>
        </div>
      </div>
      <div id="select-bar" class="select-bar hidden">
        <div id="select-count" style="font-weight:600;color:var(--accent);">0 selected</div>
        <div style="display:flex;gap:8px;flex-wrap:wrap;">
          <button class="btn secondary" style="padding:6px 12px;font-size:0.82rem;" onclick="selectAllVisible()">Select All Visible</button>
          <button class="btn secondary" style="padding:6px 12px;font-size:0.82rem;" onclick="clearSelection()">Clear</button>
          <button class="btn secondary" style="padding:6px 12px;font-size:0.82rem;" onclick="moveSelectedFiles()">Move to Folder</button>
          <button class="btn" style="padding:6px 12px;font-size:0.82rem;" onclick="downloadSelectedZip()">Download Selected ZIP</button>
          <button class="btn danger" style="padding:6px 12px;font-size:0.82rem;" onclick="deleteSelectedFiles()">Delete Selected</button>
        </div>
      </div>
      <div class="gallery-explorer" id="gallery-explorer">
        <aside class="dir-sidebar" id="dir-sidebar">
          <div class="dir-sidebar-title">Directories</div>
          <input id="dir-search" class="dir-search" type="search" placeholder="Filter directories..." oninput="renderDirectoryControls()" />
          <div id="dir-list"></div>
        </aside>
        <div id="gallery-list"></div>
      </div>
    </div>
  </div>

  <div id="lightbox" onclick="if (event.target.id === 'lightbox') closeLb()">
    <div class="lb-toolbar">
      <button type="button" class="lb-btn" id="lb-zoom-out" onclick="adjustZoom(-0.5)" title="Zoom Out (-)">&minus;</button>
      <button type="button" class="lb-btn" id="lb-zoom-btn" onclick="setZoom(1)" title="Reset Zoom (0)">100%</button>
      <button type="button" class="lb-btn" id="lb-zoom-in" onclick="adjustZoom(0.5)" title="Zoom In (+)">+</button>
      <button type="button" class="lb-btn" id="lb-play-btn" onclick="toggleSlideshow()" title="Play/Pause (Space)">&#9654; Play</button>
      <a class="lb-btn" id="lb-dl-btn" href="#" download>Download</a>
      <button type="button" class="lb-btn danger" onclick="deleteCurrentLb()">Delete</button>
      <button type="button" class="lb-btn" onclick="closeLb()">Close (Esc)</button>
    </div>
    <div class="lb-stage">
      <button type="button" class="lb-nav" onclick="stepLb(-1)" title="Previous (Left Arrow)">&#8249;</button>
      <img id="lb-img" src="" alt="" draggable="false" onload="updateLbCaption()" onclick="handleLbImgClick()" />
      <video id="lb-video" controls class="hidden" onloadedmetadata="updateLbCaption()"></video>
      <button type="button" class="lb-nav" onclick="stepLb(1)" title="Next (Right Arrow)">&#8250;</button>
    </div>
    <div id="lb-cap"></div>
  </div>

  <div id="undo-toast" class="undo-toast hidden">
    <span id="undo-toast-msg">Deleted item</span>
    <button type="button" class="btn" style="padding:5px 12px;font-size:0.82rem;" onclick="undoToastAction()">Undo</button>
    <button type="button" class="btn secondary" style="padding:5px 9px;font-size:0.8rem;" onclick="hideUndoToast()">&times;</button>
  </div>

  <script>
    let activeJobId = null;
    let logCursor = 0;
    let pollTimer = null;
    let galleryData = null;
    let selectedFolder = "__all__";
    let presetsCache = {};
    let lightboxItems = [];
    let lightboxIdx = 0;
    let lightboxZoom = 1;
    let panX = 0;
    let panY = 0;
    let isDragging = false;
    let dragStartX = 0;
    let dragStartY = 0;
    let didDrag = false;
    let slideshowTimer = null;
    let undoCount = 0;
    let trashBytes = 0;
    let lastUndoId = null;
    let undoToastTimer = null;
    let selectMode = false;
    let selectedKeys = new Set();
    let visibleKeys = [];
    const PAGE_SIZE = 60;
    const folderLimits = {};

    function fmtBytes(b) {
      if (b < 1024) return b + " B";
      if (b < 1048576) return (b / 1024).toFixed(1) + " KB";
      return (b / 1048576).toFixed(2) + " MB";
    }

    function toggleAutoScroll() {
      const isAuto = document.getElementById("opt-scrolls-auto").checked;
      const input = document.getElementById("opt-scrolls");
      input.disabled = isAuto;
    }

    async function loadFileIntoTextarea(file) {
      if (!file) return;
      const text = await file.text();
      const ta = document.getElementById("urls");
      const existing = ta.value.trim();
      ta.value = existing ? `${existing}\n${text.trim()}` : text.trim();
      const lines = text.split(/\r?\n/).map(l => l.trim()).filter(l => l && !l.startsWith("#"));
      document.getElementById("file-badge").textContent = `Loaded ${lines.length} line(s) from ${file.name}`;
    }

    async function handleUrlsFile(event) {
      const file = event.target.files && event.target.files[0];
      await loadFileIntoTextarea(file);
      event.target.value = "";
    }

    function clearUrls() {
      document.getElementById("urls").value = "";
      document.getElementById("file-badge").textContent = "";
    }

    function collectFormSettings() {
      const scrollsAuto = document.getElementById("opt-scrolls-auto").checked;
      return {
        media: document.getElementById("opt-media").value,
        workers: Number(document.getElementById("opt-workers").value || 3),
        pages: Number(document.getElementById("opt-pages").value || 1),
        scrolls: scrollsAuto ? "auto" : Number(document.getElementById("opt-scrolls").value || 0),
        convert: document.getElementById("opt-convert").value || null,
        min_width: Number(document.getElementById("opt-min-width").value || 0),
        min_height: Number(document.getElementById("opt-min-height").value || 0),
        formats: document.getElementById("opt-formats").value || "",
        delay: Number(document.getElementById("opt-delay").value || 0),
        proxy: document.getElementById("opt-proxy").value || null,
        sequential: document.getElementById("opt-sequential").checked,
        smart_filter: document.getElementById("opt-smart-filter").checked,
        zip_output: document.getElementById("opt-zip").checked,
        skip_existing: document.getElementById("opt-skip").checked,
        dry_run: document.getElementById("opt-dry").checked,
      };
    }

    function applyFormSettings(s) {
      if (!s) return;
      if (s.media) document.getElementById("opt-media").value = s.media;
      if (s.workers != null) document.getElementById("opt-workers").value = s.workers;
      if (s.pages != null) document.getElementById("opt-pages").value = s.pages;
      if (String(s.scrolls).toLowerCase() === "auto") {
        document.getElementById("opt-scrolls-auto").checked = true;
      } else if (s.scrolls != null) {
        document.getElementById("opt-scrolls-auto").checked = false;
        document.getElementById("opt-scrolls").value = s.scrolls;
      }
      toggleAutoScroll();
      document.getElementById("opt-convert").value = s.convert || "";
      if (s.min_width != null) document.getElementById("opt-min-width").value = s.min_width;
      if (s.min_height != null) document.getElementById("opt-min-height").value = s.min_height;
      document.getElementById("opt-formats").value = s.formats || "";
      if (s.delay != null) document.getElementById("opt-delay").value = s.delay;
      document.getElementById("opt-proxy").value = s.proxy || "";
      document.getElementById("opt-sequential").checked = Boolean(s.sequential);
      document.getElementById("opt-smart-filter").checked = Boolean(s.smart_filter);
      document.getElementById("opt-zip").checked = Boolean(s.zip_output);
      document.getElementById("opt-skip").checked = Boolean(s.skip_existing);
      document.getElementById("opt-dry").checked = Boolean(s.dry_run);
    }

    async function loadPresets() {
      const res = await fetch("/api/presets");
      const data = await res.json();
      presetsCache = data.presets || {};
      const sel = document.getElementById("preset-select");
      const current = sel.value;
      sel.innerHTML = `<option value="">Presets...</option>` +
        Object.keys(presetsCache).sort().map(n =>
          `<option value="${escapeAttr(n)}">${escapeHtml(n)}</option>`
        ).join("");
      if (current && presetsCache[current]) sel.value = current;
    }

    function applySelectedPreset() {
      const name = document.getElementById("preset-select").value;
      if (name && presetsCache[name]) {
        applyFormSettings(presetsCache[name]);
        document.getElementById("file-badge").textContent = `Loaded preset "${name}"`;
      }
    }

    async function saveCurrentPreset() {
      const name = prompt("Preset name (e.g. wallpapers, videos):");
      if (!name || !name.trim()) return;
      await fetch("/api/presets", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action: "save", name: name.trim(), settings: collectFormSettings() }),
      });
      await loadPresets();
      document.getElementById("preset-select").value = name.trim().toLowerCase();
      document.getElementById("file-badge").textContent = `Saved preset "${name.trim().toLowerCase()}"`;
    }

    async function deleteSelectedPreset() {
      const name = document.getElementById("preset-select").value;
      if (!name) return;
      if (!confirm(`Delete preset "${name}"?`)) return;
      await fetch("/api/presets", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action: "delete", name }),
      });
      await loadPresets();
      document.getElementById("file-badge").textContent = `Deleted preset "${name}"`;
    }

    function switchTab(name) {
      document.getElementById("view-scrape").classList.toggle("hidden", name !== "scrape");
      document.getElementById("view-gallery").classList.toggle("hidden", name !== "gallery");
      document.getElementById("tab-scrape").classList.toggle("active", name === "scrape");
      document.getElementById("tab-gallery").classList.toggle("active", name === "gallery");
      if (name === "gallery") loadGallery();
    }

    async function startScrape() {
      const urls = document.getElementById("urls").value.trim();
      if (!urls) return;
      const btn = document.getElementById("btn-start");
      btn.disabled = true;
      logCursor = 0;
      document.getElementById("log-box").innerHTML = "";
      document.getElementById("prog-bar").style.width = "0%";
      document.getElementById("job-status").textContent = "Starting...";

      const scrollsAuto = document.getElementById("opt-scrolls-auto").checked;
      const payload = {
        urls,
        media: document.getElementById("opt-media").value,
        workers: Number(document.getElementById("opt-workers").value || 3),
        pages: Number(document.getElementById("opt-pages").value || 1),
        scrolls: scrollsAuto ? "auto" : String(document.getElementById("opt-scrolls").value || "0"),
        convert: document.getElementById("opt-convert").value,
        min_width: Number(document.getElementById("opt-min-width").value || 0),
        min_height: Number(document.getElementById("opt-min-height").value || 0),
        formats: document.getElementById("opt-formats").value,
        delay: Number(document.getElementById("opt-delay").value || 0),
        proxy: document.getElementById("opt-proxy").value,
        sequential: document.getElementById("opt-sequential").checked,
        smart_filter: document.getElementById("opt-smart-filter").checked,
        zip_output: document.getElementById("opt-zip").checked,
        skip_existing: document.getElementById("opt-skip").checked,
        dry_run: document.getElementById("opt-dry").checked,
      };

      const res = await fetch("/api/scrape", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const data = await res.json();
      activeJobId = data.job_id;
      pollJob();
    }

    async function pollJob() {
      if (!activeJobId) return;
      const res = await fetch(`/api/jobs/${activeJobId}?since=${logCursor}`);
      const job = await res.json();

      const pct = job.total > 0 ? Math.round((job.completed / job.total) * 100) : 100;
      document.getElementById("prog-bar").style.width = pct + "%";
      document.getElementById("job-status").textContent =
        `${job.status.toUpperCase()} — ${job.completed}/${job.total} URL(s)`;

      const wRow = document.getElementById("workers-row");
      wRow.innerHTML = Object.entries(job.workers || {})
        .map(([k, v]) => `<div class="worker-pill"><strong>${k}</strong>${escapeHtml(v)}</div>`)
        .join("");

      const box = document.getElementById("log-box");
      for (const entry of job.logs || []) {
        const div = document.createElement("div");
        div.className = `log-line lvl-${entry.level}`;
        const pfx = entry.worker ? `[${entry.worker}] ` : "";
        div.textContent = `${pfx}[${entry.level}] ${entry.message}`;
        box.appendChild(div);
      }
      if ((job.logs || []).length > 0) {
        logCursor += job.logs.length;
        box.scrollTop = box.scrollHeight;
      }

      if (job.status === "running") {
        pollTimer = setTimeout(pollJob, 400);
      } else {
        document.getElementById("btn-start").disabled = false;
      }
    }

    function initConfirmDeletePref() {
      const saved = localStorage.getItem("swarmdl_confirm_delete");
      const cb = document.getElementById("opt-confirm-delete");
      if (saved !== null) cb.checked = saved === "true";
    }

    function saveConfirmDeletePref() {
      const cb = document.getElementById("opt-confirm-delete");
      localStorage.setItem("swarmdl_confirm_delete", String(cb.checked));
    }

    function shouldConfirmDelete() {
      return document.getElementById("opt-confirm-delete").checked;
    }

    function updateUndoButton(count, tBytes = null) {
      undoCount = Math.max(0, Number(count || 0));
      if (tBytes !== null && tBytes !== undefined) {
        trashBytes = Math.max(0, Number(tBytes || 0));
      }
      const btn = document.getElementById("btn-undo-delete");
      btn.disabled = undoCount === 0;
      btn.textContent = undoCount > 0 ? `Undo (${undoCount})` : "Undo";

      const flushBtn = document.getElementById("btn-flush-trash");
      const hasTrash = undoCount > 0 || trashBytes > 0;
      flushBtn.disabled = !hasTrash;
      flushBtn.textContent = trashBytes > 0 ? `Flush Trash (${fmtBytes(trashBytes)})` : "Flush Trash";
    }

    async function flushTrash() {
      const sizeText = trashBytes > 0 ? ` (${fmtBytes(trashBytes)})` : "";
      if (!confirm(`Permanently delete all items in trash${sizeText}? This cannot be undone.`)) return;
      const res = await fetch("/api/flush-trash", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({}),
      });
      if (!res.ok) return;
      updateUndoButton(0, 0);
      hideUndoToast();
      await loadGallery();
    }

    function showUndoToast(message, undoId) {
      lastUndoId = undoId || null;
      document.getElementById("undo-toast-msg").textContent = message;
      document.getElementById("undo-toast").classList.remove("hidden");
      if (undoToastTimer) clearTimeout(undoToastTimer);
      undoToastTimer = setTimeout(hideUndoToast, 8000);
    }

    function hideUndoToast() {
      if (undoToastTimer) {
        clearTimeout(undoToastTimer);
        undoToastTimer = null;
      }
      document.getElementById("undo-toast").classList.add("hidden");
    }

    async function undoToastAction() {
      await undoLastDelete(lastUndoId);
    }

    async function undoLastDelete(specificId = null) {
      const res = await fetch("/api/undo", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(specificId ? { undo_id: specificId } : {}),
      });
      if (!res.ok) return;
      const data = await res.json();
      updateUndoButton(data.remaining_undo);
      hideUndoToast();
      await loadGallery();
    }

    async function loadGallery() {
      const res = await fetch("/api/gallery");
      galleryData = await res.json();
      updateUndoButton(galleryData.undo_count || 0, galleryData.trash_bytes || 0);
      document.getElementById("gallery-stats").textContent =
        `${galleryData.total_folders} folder(s) · ${galleryData.total_images} image(s) · ${galleryData.total_videos} video(s) · ${fmtBytes(galleryData.total_bytes)}`;

      const folderNames = new Set(galleryData.folders.map(f => f.name));
      if (selectedFolder !== "__all__" && !folderNames.has(selectedFolder)) {
        selectedFolder = "__all__";
      }
      renderDirectoryControls();
      renderGallery();
    }

    function selectFolder(folderName) {
      selectedFolder = folderName || "__all__";
      document.getElementById("g-folder").value = selectedFolder;
      renderDirectoryControls();
      renderGallery();
    }

    function getSortedFolders() {
      if (!galleryData) return [];
      const sortMode = document.getElementById("g-sort").value || "newest";
      const list = [...galleryData.folders];
      if (sortMode === "name") {
        list.sort((a, b) => a.name.localeCompare(b.name));
      } else if (sortMode === "size") {
        list.sort((a, b) => (b.bytes || 0) - (a.bytes || 0));
      } else if (sortMode === "count") {
        list.sort((a, b) => (b.images + b.videos) - (a.images + a.videos));
      } else {
        list.sort((a, b) => (b.mtime || 0) - (a.mtime || 0));
      }
      return list;
    }

    function setThumbSize(mode) {
      const root = document.documentElement;
      if (mode === "compact") {
        root.style.setProperty("--thumb-min", "130px");
        root.style.setProperty("--thumb-h", "115px");
      } else if (mode === "large") {
        root.style.setProperty("--thumb-min", "270px");
        root.style.setProperty("--thumb-h", "240px");
      } else {
        root.style.setProperty("--thumb-min", "185px");
        root.style.setProperty("--thumb-h", "165px");
      }
    }

    function toggleSidebar() {
      const el = document.getElementById("gallery-explorer");
      const collapsed = el.classList.toggle("sidebar-collapsed");
      document.getElementById("btn-sidebar-toggle").textContent = collapsed ? "Show Sidebar" : "Hide Sidebar";
    }

    function renderDirectoryControls() {
      if (!galleryData) return;
      const sortedFolders = getSortedFolders();
      const dirQ = (document.getElementById("dir-search").value || "").toLowerCase().trim();
      const filteredDirs = dirQ
        ? sortedFolders.filter(f => f.name.toLowerCase().includes(dirQ) || (f.source_url || "").toLowerCase().includes(dirQ))
        : sortedFolders;

      const sel = document.getElementById("g-folder");
      sel.innerHTML = `<option value="__all__">All Folders (${galleryData.total_folders})</option>` +
        sortedFolders.map(f =>
          `<option value="${escapeAttr(f.name)}">${escapeHtml(f.name)} (${f.images + f.videos})</option>`
        ).join("");
      sel.value = selectedFolder;

      const dirList = document.getElementById("dir-list");
      const allBtn = `
        <button type="button" class="dir-item ${selectedFolder === '__all__' ? 'active' : ''}" onclick="selectFolder('__all__')">
          <span class="dir-item-name">&#128193; All Folders</span>
          <span class="dir-item-meta">${galleryData.total_folders} dir · ${galleryData.total_images} img · ${galleryData.total_videos} vid</span>
        </button>`;
      const folderBtns = filteredDirs.map(f => `
        <button type="button" class="dir-item ${selectedFolder === f.name ? 'active' : ''}" title="${escapeAttr(f.name)}" onclick="selectFolder('${escapeAttr(f.name)}')">
          <span class="dir-item-name">&#128194; ${escapeHtml(f.name)}</span>
          <span class="dir-item-meta">${f.images} img · ${f.videos} vid · ${fmtBytes(f.bytes)}</span>
        </button>`).join("");
      dirList.innerHTML = allBtn + folderBtns;
    }

    function itemKey(folder, file) {
      return `${folder}\0${file}`;
    }

    function parseItemKey(key) {
      const idx = key.indexOf("\0");
      return { folder: key.slice(0, idx), file: key.slice(idx + 1) };
    }

    function toggleSelectMode() {
      selectMode = !selectMode;
      const btn = document.getElementById("btn-select-mode");
      btn.style.borderColor = selectMode ? "var(--accent)" : "";
      btn.style.color = selectMode ? "var(--accent)" : "";
      if (!selectMode) selectedKeys.clear();
      updateSelectBar();
      renderGallery();
    }

    function toggleItemSelect(folder, file) {
      const k = itemKey(folder, file);
      if (selectedKeys.has(k)) selectedKeys.delete(k);
      else selectedKeys.add(k);
      updateSelectBar();
      renderGallery();
    }

    function selectAllVisible() {
      for (const k of visibleKeys) selectedKeys.add(k);
      updateSelectBar();
      renderGallery();
    }

    function clearSelection() {
      selectedKeys.clear();
      updateSelectBar();
      renderGallery();
    }

    function updateSelectBar() {
      const bar = document.getElementById("select-bar");
      bar.classList.toggle("hidden", !selectMode);
      document.getElementById("select-count").textContent = `${selectedKeys.size} selected`;
    }

    async function moveSelectedFiles() {
      if (!selectedKeys.size) return;
      const target = prompt(`Move ${selectedKeys.size} selected file(s) to folder (existing or new):`);
      if (!target || !target.trim()) return;
      const items = [...selectedKeys].map(parseItemKey);
      const res = await fetch("/api/batch-move", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ items, target_folder: target.trim() }),
      });
      const data = await res.json();
      if (!res.ok) {
        alert(data.error || "Could not move files.");
        return;
      }
      selectedKeys.clear();
      updateSelectBar();
      loadGallery();
    }

    async function deleteSelectedFiles() {
      if (!selectedKeys.size) return;
      if (shouldConfirmDelete() && !confirm(`Delete ${selectedKeys.size} selected file(s)?`)) return;
      const count = selectedKeys.size;
      const items = [...selectedKeys].map(parseItemKey);
      const res = await fetch("/api/batch-delete", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ items }),
      });
      const data = await res.json();
      selectedKeys.clear();
      updateSelectBar();
      updateUndoButton(data.undo_count);
      if (data.undo_id) showUndoToast(`Deleted ${count} file(s)`, data.undo_id);
      loadGallery();
    }

    async function downloadSelectedZip() {
      if (!selectedKeys.size) return;
      const items = [...selectedKeys].map(parseItemKey);
      const res = await fetch("/api/batch-zip", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ items }),
      });
      if (!res.ok) return;
      const blob = await res.blob();
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = "swarmdl_selected.zip";
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
    }

    function loadMoreFolder(folderName, all = false) {
      if (all) {
        folderLimits[folderName] = Number.MAX_SAFE_INTEGER;
      } else {
        folderLimits[folderName] = (folderLimits[folderName] || PAGE_SIZE) + PAGE_SIZE;
      }
      renderGallery();
    }

    async function renameFolder(folder) {
      const next = prompt(`Rename folder "${folder}" to:`, folder);
      if (!next || !next.trim() || next.trim() === folder) return;
      const res = await fetch("/api/rename-folder", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ folder, new_name: next.trim() }),
      });
      const data = await res.json();
      if (!res.ok) {
        alert(data.error || "Could not rename folder.");
        return;
      }
      if (selectedFolder === folder) selectedFolder = data.new_name;
      loadGallery();
    }

    function renderGallery() {
      if (!galleryData) return;
      const q = (document.getElementById("g-search").value || "").toLowerCase().trim();
      const kind = document.getElementById("g-kind").value;
      const root = document.getElementById("gallery-list");
      root.innerHTML = "";
      lightboxItems = [];
      visibleKeys = [];

      for (const f of getSortedFolders()) {
        if (selectedFolder !== "__all__" && f.name !== selectedFolder) continue;
        const folderMatch = !q || f.name.toLowerCase().includes(q) || (f.source_url || "").toLowerCase().includes(q);
        const visibleFiles = f.files.filter(file => {
          const kindOk = kind === "all" || file.kind === kind;
          const textOk = folderMatch || file.name.toLowerCase().includes(q);
          return kindOk && textOk;
        });
        if (visibleFiles.length === 0) continue;

        const limit = folderLimits[f.name] || PAGE_SIZE;
        const shownFiles = visibleFiles.slice(0, limit);
        const remaining = visibleFiles.length - shownFiles.length;

        const sec = document.createElement("div");
        sec.className = "folder-card";
        const zipBtn = f.has_zip
          ? `<a class="btn secondary" style="text-decoration:none;font-size:0.8rem;padding:5px 10px;" href="/media/${encodeURIComponent(f.name + '.zip')}">Download ZIP</a>`
          : `<button class="btn secondary" style="font-size:0.8rem;padding:5px 10px;" onclick="createZip('${escapeAttr(f.name)}')">Create ZIP</button>`;

        const loadMoreHtml = remaining > 0
          ? `<div class="load-more-row">
               <button class="btn secondary" style="font-size:0.82rem;padding:6px 14px;" onclick="loadMoreFolder('${escapeAttr(f.name)}', false)">Load More (${remaining} remaining)</button>
               <button class="btn secondary" style="font-size:0.82rem;padding:6px 12px;" onclick="loadMoreFolder('${escapeAttr(f.name)}', true)">Show All (${visibleFiles.length})</button>
             </div>`
          : "";

        sec.innerHTML = `
          <div class="folder-head">
            <div>
              <h3>${escapeHtml(f.name)}</h3>
              <div class="folder-meta">${f.images} img · ${f.videos} vid · ${fmtBytes(f.bytes)} ${f.source_url ? '· ' + escapeHtml(f.source_url) : ''}</div>
            </div>
            <div class="folder-actions">
              <button class="btn secondary" style="font-size:0.8rem;padding:5px 10px;" onclick="openFolderInExplorer('${escapeAttr(f.name)}')">Open Folder</button>
              <button class="btn secondary" style="font-size:0.8rem;padding:5px 10px;" onclick="renameFolder('${escapeAttr(f.name)}')">Rename</button>
              ${zipBtn}
              <button class="btn danger" style="font-size:0.8rem;padding:5px 10px;" onclick="deleteFolder('${escapeAttr(f.name)}')">Delete</button>
            </div>
          </div>
          <div class="grid">
            ${shownFiles.map(file => {
              const src = `/media/${encodeURIComponent(f.name)}/${encodeURIComponent(file.name)}`;
              const key = itemKey(f.name, file.name);
              visibleKeys.push(key);
              const isSel = selectedKeys.has(key);
              const lbIndex = lightboxItems.length;
              lightboxItems.push({
                src,
                kind: file.kind,
                folder: f.name,
                file: file.name,
                size: file.size || 0,
                caption: `${f.name} / ${file.name}`,
              });
              let mediaEl;
              let expandEl = "";
              if (file.kind === "video") {
                mediaEl = `<video src="${src}" controls preload="metadata"></video>`;
                if (!selectMode) {
                  expandEl = `<button type="button" class="card-expand" title="Expand video in lightbox" onclick="openLb(${lbIndex})">&#x2922;</button>`;
                }
              } else {
                const onImgClick = selectMode
                  ? `toggleItemSelect('${escapeAttr(f.name)}', '${escapeAttr(file.name)}')`
                  : `openLb(${lbIndex})`;
                mediaEl = `<img src="${src}" alt="${escapeAttr(file.name)}" loading="lazy" onclick="${onImgClick}" />`;
              }
              const checkEl = selectMode
                ? `<input type="checkbox" class="card-check" ${isSel ? 'checked' : ''} onchange="toggleItemSelect('${escapeAttr(f.name)}', '${escapeAttr(file.name)}')" />`
                : `<button type="button" class="card-del" title="Delete file" onclick="deleteFile('${escapeAttr(f.name)}', '${escapeAttr(file.name)}')">&times;</button>`;
              return `<div class="media-card ${isSel ? 'selected' : ''}">${expandEl}${checkEl}${mediaEl}<div class="caption" title="${escapeAttr(file.name)}">${escapeHtml(file.name)}</div></div>`;
            }).join("")}
          </div>
          ${loadMoreHtml}
        `;
        root.appendChild(sec);
      }

      if (!root.children.length) {
        root.innerHTML = `<div class="panel" style="text-align:center;color:var(--muted);">No matching media found.</div>`;
      }
    }

    async function openFolderInExplorer(folder) {
      await fetch("/api/open-folder", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ folder }),
      });
    }

    async function deleteFile(folder, file) {
      if (shouldConfirmDelete() && !confirm(`Delete "${file}" from "${folder}"?`)) return;
      const res = await fetch("/api/delete", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ folder, file }),
      });
      const data = await res.json();
      updateUndoButton(data.undo_count);
      if (data.undo_id) showUndoToast(`Deleted "${file}"`, data.undo_id);
      loadGallery();
    }

    async function deleteFolder(folder) {
      if (shouldConfirmDelete() && !confirm(`Delete entire folder "${folder}" and all its files?`)) return;
      const res = await fetch("/api/delete", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ folder }),
      });
      const data = await res.json();
      if (selectedFolder === folder) selectedFolder = "__all__";
      updateUndoButton(data.undo_count);
      if (data.undo_id) showUndoToast(`Deleted folder "${folder}"`, data.undo_id);
      loadGallery();
    }

    async function createZip(folder) {
      await fetch("/api/zip", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ folder }),
      });
      loadGallery();
    }

    async function runDedupe() {
      const res = await fetch("/api/dedupe", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ dry_run: false }),
      });
      const data = await res.json();
      alert(`Removed ${data.removed} duplicate(s), freed ${fmtBytes(data.bytes_reclaimed)}.`);
      loadGallery();
    }

    function updateLbCaption() {
      if (!lightboxItems.length) return;
      const item = lightboxItems[lightboxIdx];
      let dims = "";
      if (item.kind === "video") {
        const vid = document.getElementById("lb-video");
        if (vid.videoWidth && vid.videoHeight) dims = ` · ${vid.videoWidth}×${vid.videoHeight}`;
      } else {
        const img = document.getElementById("lb-img");
        if (img.naturalWidth && img.naturalHeight) dims = ` · ${img.naturalWidth}×${img.naturalHeight}`;
      }
      const sz = item.size ? ` · ${fmtBytes(item.size)}` : "";
      document.getElementById("lb-cap").textContent =
        `${lightboxIdx + 1} / ${lightboxItems.length} — ${item.caption}${dims}${sz}`;
    }

    function applyImgTransform() {
      const img = document.getElementById("lb-img");
      img.style.transform = `translate(${panX}px, ${panY}px) scale(${lightboxZoom})`;
      img.classList.toggle("zoomed", lightboxZoom > 1);
      document.getElementById("lb-zoom-btn").textContent = `${Math.round(lightboxZoom * 100)}%`;
    }

    function setZoom(level) {
      lightboxZoom = Math.max(1, Math.min(5, Math.round(level * 100) / 100));
      if (lightboxZoom <= 1) {
        panX = 0;
        panY = 0;
      }
      applyImgTransform();
    }

    function adjustZoom(delta) {
      const item = lightboxItems[lightboxIdx];
      if (item && item.kind === "video") return;
      setZoom(lightboxZoom + delta);
    }

    function handleLbImgClick() {
      if (didDrag) {
        didDrag = false;
        return;
      }
      setZoom(lightboxZoom > 1 ? 1 : 2);
    }

    function openLb(idx) {
      if (!lightboxItems.length) return;
      setZoom(1);
      const vid = document.getElementById("lb-video");
      const img = document.getElementById("lb-img");
      vid.pause();

      lightboxIdx = ((idx % lightboxItems.length) + lightboxItems.length) % lightboxItems.length;
      const item = lightboxItems[lightboxIdx];
      const isVid = item.kind === "video";

      img.classList.toggle("hidden", isVid);
      vid.classList.toggle("hidden", !isVid);
      document.getElementById("lb-zoom-out").classList.toggle("hidden", isVid);
      document.getElementById("lb-zoom-btn").classList.toggle("hidden", isVid);
      document.getElementById("lb-zoom-in").classList.toggle("hidden", isVid);

      if (isVid) {
        vid.src = item.src;
      } else {
        vid.removeAttribute("src");
        img.src = item.src;
      }
      const dl = document.getElementById("lb-dl-btn");
      dl.href = item.src;
      dl.download = item.file;
      updateLbCaption();
      document.getElementById("lightbox").classList.add("open");
    }

    function stepLb(delta) {
      if (!lightboxItems.length) return;
      openLb(lightboxIdx + delta);
    }

    function stopSlideshow() {
      if (slideshowTimer) {
        clearInterval(slideshowTimer);
        slideshowTimer = null;
      }
      const btn = document.getElementById("lb-play-btn");
      btn.innerHTML = "&#9654; Play";
      btn.classList.remove("active");
    }

    function toggleSlideshow() {
      if (slideshowTimer) {
        stopSlideshow();
        return;
      }
      const btn = document.getElementById("lb-play-btn");
      btn.innerHTML = "&#9208; Pause";
      btn.classList.add("active");
      slideshowTimer = setInterval(() => stepLb(1), 3000);
    }

    async function deleteCurrentLb() {
      if (!lightboxItems.length) return;
      const item = lightboxItems[lightboxIdx];
      if (shouldConfirmDelete() && !confirm(`Delete "${item.file}" from "${item.folder}"?`)) return;
      const res = await fetch("/api/delete", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ folder: item.folder, file: item.file }),
      });
      const data = await res.json();
      updateUndoButton(data.undo_count);
      if (data.undo_id) showUndoToast(`Deleted "${item.file}"`, data.undo_id);
      lightboxItems.splice(lightboxIdx, 1);
      if (!lightboxItems.length) {
        closeLb();
      } else {
        openLb(lightboxIdx);
      }
      loadGallery();
    }

    function closeLb() {
      stopSlideshow();
      const vid = document.getElementById("lb-video");
      vid.pause();
      vid.removeAttribute("src");
      document.getElementById("lightbox").classList.remove("open");
    }

    // Drag-to-pan when zoomed in lightbox
    const lbImgEl = document.getElementById("lb-img");
    lbImgEl.addEventListener("mousedown", e => {
      if (lightboxZoom <= 1 || e.button !== 0) return;
      isDragging = true;
      didDrag = false;
      dragStartX = e.clientX - panX;
      dragStartY = e.clientY - panY;
      lbImgEl.classList.add("dragging");
    });
    window.addEventListener("mousemove", e => {
      if (!isDragging) return;
      const nx = e.clientX - dragStartX;
      const ny = e.clientY - dragStartY;
      if (Math.abs(nx - panX) > 3 || Math.abs(ny - panY) > 3) didDrag = true;
      panX = nx;
      panY = ny;
      applyImgTransform();
    });
    window.addEventListener("mouseup", () => {
      if (!isDragging) return;
      isDragging = false;
      lbImgEl.classList.remove("dragging");
    });

    document.addEventListener("keydown", e => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "z") {
        const galleryVisible = !document.getElementById("view-gallery").classList.contains("hidden");
        const activeTag = (document.activeElement && document.activeElement.tagName || "").toLowerCase();
        if (galleryVisible && undoCount > 0 && activeTag !== "input" && activeTag !== "textarea") {
          e.preventDefault();
          undoLastDelete();
          return;
        }
      }
      const lb = document.getElementById("lightbox");
      if (!lb.classList.contains("open")) return;
      if (e.key === "Escape") closeLb();
      else if (e.key === "ArrowLeft") stepLb(-1);
      else if (e.key === "ArrowRight") stepLb(1);
      else if (e.key === " ") {
        e.preventDefault();
        toggleSlideshow();
      } else if (e.key === "+" || e.key === "=") {
        adjustZoom(0.5);
      } else if (e.key === "-") {
        adjustZoom(-0.5);
      } else if (e.key === "0") {
        setZoom(1);
      }
    });

    document.getElementById("lightbox").addEventListener("wheel", e => {
      if (!document.getElementById("lightbox").classList.contains("open")) return;
      e.preventDefault();
      adjustZoom(e.deltaY < 0 ? 0.25 : -0.25);
    }, { passive: false });

    // Drag-and-drop .txt file support on the URLs textarea
    const urlsArea = document.getElementById("urls");
    urlsArea.addEventListener("dragover", e => {
      e.preventDefault();
      urlsArea.classList.add("drag-over");
    });
    urlsArea.addEventListener("dragleave", () => urlsArea.classList.remove("drag-over"));
    urlsArea.addEventListener("drop", async e => {
      e.preventDefault();
      urlsArea.classList.remove("drag-over");
      const file = e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files[0];
      if (file) await loadFileIntoTextarea(file);
    });

    initConfirmDeletePref();
    loadPresets();

    function escapeHtml(s) {
      return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
    }
    function escapeAttr(s) {
      return escapeHtml(s).replace(/"/g, "&quot;").replace(/'/g, "&#39;");
    }
  </script>
</body>
</html>
"""


class TrashManager:
    """Soft-delete trash bin inside gallery/.trash/ with full undo/revert recovery."""

    def __init__(self, base_dir: Path) -> None:
        self.base_dir = base_dir
        self.trash_root = base_dir / ".trash"
        self._stack: list[dict[str, Any]] = []
        self._lock = threading.Lock()

    def undo_count(self) -> int:
        with self._lock:
            return len(self._stack)

    def trash_size_bytes(self) -> int:
        if not self.trash_root.is_dir():
            return 0
        total = 0
        for p in self.trash_root.rglob("*"):
            if p.is_file():
                try:
                    total += p.stat().st_size
                except OSError:
                    pass
        return total

    def flush(self) -> dict[str, int]:
        bytes_freed = self.trash_size_bytes()
        with self._lock:
            cleared = len(self._stack)
            self._stack.clear()
        shutil.rmtree(self.trash_root, ignore_errors=True)
        return {"cleared": cleared, "bytes_freed": bytes_freed}

    def _unique_dest(self, dest: Path) -> Path:
        if not dest.exists():
            return dest
        counter = 2
        while True:
            candidate = dest.parent / f"{dest.stem}_{counter}{dest.suffix}"
            if not candidate.exists():
                return candidate
            counter += 1

    def trash_file(self, folder: str, file_name: str, file_path: Path) -> str:
        undo_id = uuid.uuid4().hex[:10]
        bucket = self.trash_root / undo_id
        bucket.mkdir(parents=True, exist_ok=True)
        stored = bucket / file_name
        shutil.move(str(file_path), str(stored))
        with self._lock:
            self._stack.append(
                {
                    "id": undo_id,
                    "kind": "file",
                    "label": file_name,
                    "folder": folder,
                    "file": file_name,
                    "stored": str(stored),
                    "bucket": str(bucket),
                }
            )
        return undo_id

    def trash_folder(
        self,
        folder: str,
        folder_path: Path,
        zip_path: Path | None,
        manifest_entry: dict[str, Any] | None,
    ) -> str:
        undo_id = uuid.uuid4().hex[:10]
        bucket = self.trash_root / undo_id
        bucket.mkdir(parents=True, exist_ok=True)
        stored_dir = bucket / "folder"
        shutil.move(str(folder_path), str(stored_dir))
        stored_zip: str | None = None
        if zip_path is not None and zip_path.is_file():
            zdest = bucket / zip_path.name
            shutil.move(str(zip_path), str(zdest))
            stored_zip = str(zdest)
        with self._lock:
            self._stack.append(
                {
                    "id": undo_id,
                    "kind": "folder",
                    "label": folder,
                    "folder": folder,
                    "stored_dir": str(stored_dir),
                    "stored_zip": stored_zip,
                    "manifest_entry": manifest_entry,
                    "bucket": str(bucket),
                }
            )
        return undo_id

    def trash_batch(self, items: list[tuple[str, str, Path]]) -> str:
        undo_id = uuid.uuid4().hex[:10]
        bucket = self.trash_root / undo_id
        bucket.mkdir(parents=True, exist_ok=True)
        entries: list[dict[str, str]] = []
        for idx, (folder, file_name, fpath) in enumerate(items, start=1):
            stored = bucket / f"{idx:04d}_{file_name}"
            shutil.move(str(fpath), str(stored))
            entries.append({"folder": folder, "file": file_name, "stored": str(stored)})
        with self._lock:
            self._stack.append(
                {
                    "id": undo_id,
                    "kind": "batch",
                    "label": f"{len(entries)} file(s)",
                    "entries": entries,
                    "bucket": str(bucket),
                }
            )
        return undo_id

    def undo(self, undo_id: str | None = None) -> dict[str, Any] | None:
        with self._lock:
            if not self._stack:
                return None
            if undo_id:
                idx = next((i for i, e in enumerate(self._stack) if e["id"] == undo_id), None)
                if idx is None:
                    return None
                entry = self._stack.pop(idx)
            else:
                entry = self._stack.pop()
            remaining = len(self._stack)

        kind = entry["kind"]
        restored = 0
        if kind == "file":
            stored = Path(entry["stored"])
            if stored.is_file():
                dest_dir = self.base_dir / entry["folder"]
                dest_dir.mkdir(parents=True, exist_ok=True)
                dest = self._unique_dest(dest_dir / entry["file"])
                shutil.move(str(stored), str(dest))
                restored = 1
        elif kind == "folder":
            stored_dir = Path(entry["stored_dir"])
            if stored_dir.is_dir():
                dest = self.base_dir / entry["folder"]
                if dest.exists():
                    dest = self._unique_dest(dest)
                shutil.move(str(stored_dir), str(dest))
                restored = 1
                if entry.get("stored_zip"):
                    sz = Path(entry["stored_zip"])
                    if sz.is_file():
                        shutil.move(str(sz), str(self.base_dir / f"{dest.name}.zip"))
                if entry.get("manifest_entry"):
                    manifest_path = self.base_dir / "manifest.json"
                    mdata: dict[str, Any] = {}
                    if manifest_path.is_file():
                        try:
                            loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
                            if isinstance(loaded, dict):
                                mdata = loaded
                        except Exception:
                            mdata = {}
                    mdata[dest.name] = entry["manifest_entry"]
                    manifest_path.write_text(json.dumps(mdata, indent=2, ensure_ascii=False), encoding="utf-8")
        elif kind == "batch":
            for sub in entry["entries"]:
                stored = Path(sub["stored"])
                if stored.is_file():
                    dest_dir = self.base_dir / sub["folder"]
                    dest_dir.mkdir(parents=True, exist_ok=True)
                    dest = self._unique_dest(dest_dir / sub["file"])
                    shutil.move(str(stored), str(dest))
                    restored += 1

        bucket = Path(entry["bucket"])
        shutil.rmtree(bucket, ignore_errors=True)
        return {
            "restored": restored,
            "kind": kind,
            "label": entry["label"],
            "remaining_undo": remaining,
        }


def create_web_server(
    output_dir: Path,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    config_path: Path = DEFAULT_CONFIG_PATH,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer serving the SwarmDL local Web UI and JSON API."""
    output_dir.mkdir(parents=True, exist_ok=True)
    base_resolved = output_dir.resolve()
    manager = WebJobManager(output_dir)
    trash = TrashManager(base_resolved)

    class SwarmDLWebHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def _send_json(self, code: int, payload: Any) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or 0)
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            data = json.loads(raw.decode("utf-8"))
            return data if isinstance(data, dict) else {}

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/" or path == "/index.html":
                body = DASHBOARD_HTML.encode("utf-8")
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path == "/api/gallery":
                payload = _list_gallery_payload(output_dir)
                payload["undo_count"] = trash.undo_count()
                payload["trash_bytes"] = trash.trash_size_bytes()
                self._send_json(HTTPStatus.OK, payload)
                return

            if path == "/api/presets":
                names = store_list_presets(config_path)
                presets = {name: store_load_preset(name, config_path) for name in names}
                self._send_json(HTTPStatus.OK, {"presets": presets})
                return

            if path.startswith("/api/jobs/"):
                job_id = path[len("/api/jobs/"):].strip("/")
                state = manager.get_job(job_id)
                if state is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"})
                    return
                qs = parse_qs(parsed.query)
                since = int(qs.get("since", ["0"])[0] or 0)
                with state.lock:
                    payload = {
                        "job_id": state.job_id,
                        "status": state.status,
                        "total": state.total,
                        "completed": state.completed,
                        "workers": dict(state.workers),
                        "logs": state.logs[since:],
                        "results": list(state.results),
                        "error": state.error,
                    }
                self._send_json(HTTPStatus.OK, payload)
                return

            if path.startswith("/media/"):
                rel = unquote(path[len("/media/"):]).lstrip("/")
                target = (base_resolved / rel).resolve()
                if not target.is_relative_to(base_resolved) or not target.is_file():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "File not found"})
                    return
                ctype, _ = mimetypes.guess_type(target.name)
                data = target.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", ctype or "application/octet-stream")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path

            try:
                body = self._read_json_body()
            except Exception:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid JSON body"})
                return

            if path == "/api/scrape":
                state, invalid = manager.start_job(body)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "job_id": state.job_id,
                        "queued": state.total,
                        "invalid": [{"url": u, "error": e} for u, e in invalid],
                    },
                )
                return

            if path == "/api/zip":
                folder_name = str(body.get("folder", "")).strip()
                target = (base_resolved / folder_name).resolve()
                if not folder_name or not target.is_relative_to(base_resolved) or not target.is_dir():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Folder not found"})
                    return
                zp = zip_folder(target)
                self._send_json(HTTPStatus.OK, {"zip_name": zp.name, "bytes": zp.stat().st_size})
                return

            if path == "/api/dedupe":
                dry_run = bool(body.get("dry_run", False))
                dups, reclaimed = dedupe_gallery(output_dir, dry_run=dry_run)
                self._send_json(
                    HTTPStatus.OK,
                    {"removed": len(dups), "bytes_reclaimed": reclaimed, "dry_run": dry_run},
                )
                return

            if path == "/api/open-folder":
                folder_name = str(body.get("folder", "")).strip()
                target = (base_resolved / folder_name).resolve() if folder_name else base_resolved
                if not target.is_relative_to(base_resolved) or not target.is_dir():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Folder not found"})
                    return
                try:
                    _open_folder_in_os(target)
                    self._send_json(HTTPStatus.OK, {"opened": str(target)})
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
                return

            if path == "/api/delete":
                folder_name = str(body.get("folder", "")).strip()
                file_name = str(body.get("file", "") or "").strip()
                if not folder_name:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Missing folder"})
                    return
                folder_target = (base_resolved / folder_name).resolve()
                if not folder_target.is_relative_to(base_resolved) or folder_target == base_resolved:
                    self._send_json(HTTPStatus.FORBIDDEN, {"error": "Invalid folder path"})
                    return

                if file_name:
                    file_target = (folder_target / file_name).resolve()
                    if not file_target.is_relative_to(folder_target) or not file_target.is_file():
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": "File not found"})
                        return
                    undo_id = trash.trash_file(folder_name, file_name, file_target)
                    if (output_dir / "index.html").is_file():
                        build_gallery_index(output_dir)
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "deleted": "file",
                            "folder": folder_name,
                            "file": file_name,
                            "undo_id": undo_id,
                            "undo_count": trash.undo_count(),
                        },
                    )
                    return

                if not folder_target.is_dir():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Folder not found"})
                    return
                zip_sibling = base_resolved / f"{folder_name}.zip"
                manifest_entry = None
                manifest_path = output_dir / "manifest.json"
                if manifest_path.is_file():
                    try:
                        mdata = json.loads(manifest_path.read_text(encoding="utf-8"))
                        if isinstance(mdata, dict) and folder_name in mdata:
                            manifest_entry = mdata.pop(folder_name)
                            manifest_path.write_text(json.dumps(mdata, indent=2, ensure_ascii=False), encoding="utf-8")
                    except Exception:
                        pass
                undo_id = trash.trash_folder(
                    folder_name,
                    folder_target,
                    zip_sibling if zip_sibling.is_file() else None,
                    manifest_entry,
                )
                if (output_dir / "index.html").is_file():
                    build_gallery_index(output_dir)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "deleted": "folder",
                        "folder": folder_name,
                        "undo_id": undo_id,
                        "undo_count": trash.undo_count(),
                    },
                )
                return

            if path == "/api/rename-folder":
                old_name = str(body.get("folder", "")).strip()
                new_name = str(body.get("new_name", "")).strip()
                if not old_name or not new_name:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Both folder and new_name are required"})
                    return
                if (
                    "/" in new_name
                    or "\\" in new_name
                    or new_name in {".", ".."}
                    or re.search(r'[<>:"/\\|?*\x00-\x1f]', new_name)
                ):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid characters in new folder name"})
                    return
                old_target = (base_resolved / old_name).resolve()
                new_target = (base_resolved / new_name).resolve()
                if (
                    not old_target.is_relative_to(base_resolved)
                    or old_target == base_resolved
                    or not old_target.is_dir()
                ):
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Folder not found"})
                    return
                if not new_target.is_relative_to(base_resolved) or new_target == base_resolved:
                    self._send_json(HTTPStatus.FORBIDDEN, {"error": "Invalid target path"})
                    return
                if new_target.exists():
                    self._send_json(HTTPStatus.CONFLICT, {"error": f"Folder {new_name!r} already exists"})
                    return
                old_target.rename(new_target)
                old_zip = base_resolved / f"{old_name}.zip"
                if old_zip.is_file():
                    old_zip.rename(base_resolved / f"{new_name}.zip")
                manifest_path = output_dir / "manifest.json"
                if manifest_path.is_file():
                    try:
                        mdata = json.loads(manifest_path.read_text(encoding="utf-8"))
                        if isinstance(mdata, dict) and old_name in mdata:
                            mdata[new_name] = mdata.pop(old_name)
                            manifest_path.write_text(json.dumps(mdata, indent=2, ensure_ascii=False), encoding="utf-8")
                    except Exception:
                        pass
                if (output_dir / "index.html").is_file():
                    build_gallery_index(output_dir)
                self._send_json(HTTPStatus.OK, {"renamed": True, "old_name": old_name, "new_name": new_name})
                return

            if path == "/api/batch-delete":
                items = body.get("items")
                if not isinstance(items, list):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Expected items list"})
                    return
                to_trash: list[tuple[str, str, Path]] = []
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    fname = str(item.get("folder", "")).strip()
                    file_name = str(item.get("file", "")).strip()
                    if not fname or not file_name:
                        continue
                    ftarget = (base_resolved / fname / file_name).resolve()
                    if ftarget.is_relative_to(base_resolved) and ftarget.is_file():
                        to_trash.append((fname, file_name, ftarget))
                undo_id = trash.trash_batch(to_trash) if to_trash else None
                if to_trash and (output_dir / "index.html").is_file():
                    build_gallery_index(output_dir)
                self._send_json(
                    HTTPStatus.OK,
                    {"deleted": len(to_trash), "undo_id": undo_id, "undo_count": trash.undo_count()},
                )
                return

            if path == "/api/undo":
                undo_id = str(body.get("undo_id", "") or "").strip() or None
                restored = trash.undo(undo_id)
                if restored is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Nothing to undo"})
                    return
                if (output_dir / "index.html").is_file():
                    build_gallery_index(output_dir)
                restored["trash_bytes"] = trash.trash_size_bytes()
                self._send_json(HTTPStatus.OK, restored)
                return

            if path == "/api/flush-trash":
                result = trash.flush()
                self._send_json(
                    HTTPStatus.OK,
                    {**result, "undo_count": 0, "trash_bytes": 0},
                )
                return

            if path == "/api/batch-zip":
                items = body.get("items")
                if not isinstance(items, list) or not items:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Expected non-empty items list"})
                    return
                resolved_files: list[tuple[str, Path]] = []
                folders_seen: set[str] = set()
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    fname = str(item.get("folder", "")).strip()
                    file_name = str(item.get("file", "")).strip()
                    if not fname or not file_name:
                        continue
                    ftarget = (base_resolved / fname / file_name).resolve()
                    if ftarget.is_relative_to(base_resolved) and ftarget.is_file():
                        resolved_files.append((fname, ftarget))
                        folders_seen.add(fname)
                if not resolved_files:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "No valid files found"})
                    return
                buf = io.BytesIO()
                multi_folder = len(folders_seen) > 1
                with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                    for fname, ftarget in resolved_files:
                        arcname = f"{fname}/{ftarget.name}" if multi_folder else ftarget.name
                        zf.write(ftarget, arcname=arcname)
                zip_bytes = buf.getvalue()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/zip")
                self.send_header("Content-Disposition", 'attachment; filename="swarmdl_selected.zip"')
                self.send_header("Content-Length", str(len(zip_bytes)))
                self.end_headers()
                self.wfile.write(zip_bytes)
                return

            if path == "/api/batch-move":
                items = body.get("items")
                target_folder = str(body.get("target_folder", "")).strip()
                if not isinstance(items, list) or not items or not target_folder:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "items and target_folder are required"})
                    return
                if (
                    "/" in target_folder
                    or "\\" in target_folder
                    or target_folder in {".", ".."}
                    or re.search(r'[<>:"/\\|?*\x00-\x1f]', target_folder)
                ):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid target folder name"})
                    return
                dest_dir = (base_resolved / target_folder).resolve()
                if not dest_dir.is_relative_to(base_resolved) or dest_dir == base_resolved:
                    self._send_json(HTTPStatus.FORBIDDEN, {"error": "Invalid target folder path"})
                    return
                dest_dir.mkdir(parents=True, exist_ok=True)
                moved_count = 0
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    src_folder = str(item.get("folder", "")).strip()
                    file_name = str(item.get("file", "")).strip()
                    if not src_folder or not file_name or src_folder == target_folder:
                        continue
                    src_path = (base_resolved / src_folder / file_name).resolve()
                    if not src_path.is_relative_to(base_resolved) or not src_path.is_file():
                        continue
                    dest_path = dest_dir / src_path.name
                    counter = 2
                    while dest_path.exists():
                        dest_path = dest_dir / f"{src_path.stem}_{counter}{src_path.suffix}"
                        counter += 1
                    src_path.replace(dest_path)
                    moved_count += 1
                if moved_count and (output_dir / "index.html").is_file():
                    build_gallery_index(output_dir)
                self._send_json(HTTPStatus.OK, {"moved": moved_count, "target_folder": target_folder})
                return

            if path == "/api/presets":
                action = str(body.get("action", "save")).strip().lower()
                name = str(body.get("name", "")).strip()
                if not name:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Preset name required"})
                    return
                if action == "delete":
                    deleted = store_delete_preset(name, config_path)
                    self._send_json(HTTPStatus.OK, {"deleted": deleted, "name": name.lower()})
                    return
                settings = body.get("settings")
                if not isinstance(settings, dict):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Missing settings object"})
                    return
                try:
                    _save_raw_preset(name, settings, config_path)
                    self._send_json(HTTPStatus.OK, {"saved": True, "name": name.lower()})
                except ValueError as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    return ThreadingHTTPServer((host, port), SwarmDLWebHandler)


def run_web_ui(
    output_dir: Path,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    open_browser: bool = True,
) -> int:
    """Start the local Web UI server and block until Ctrl+C."""
    server = create_web_server(output_dir, host=host, port=port)
    actual_port = server.server_address[1]
    url = f"http://{host}:{actual_port}"
    print(f"SwarmDL Web UI running at {url}  (Press Ctrl+C to stop)")
    if open_browser:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()
    return 0
