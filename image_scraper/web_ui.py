"""Local browser Web UI dashboard for SwarmDL (zero external web framework deps)."""

from __future__ import annotations

import asyncio
import json
import mimetypes
import threading
import uuid
import webbrowser
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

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
                    files.append({"name": fp.name, "kind": "image"})
                elif ext in KNOWN_VIDEO_EXTS:
                    files.append({"name": fp.name, "kind": "video"})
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
      grid-template-columns: repeat(auto-fill, minmax(185px, 1fr));
      gap: 10px;
    }
    .media-card {
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      overflow: hidden;
    }
    .media-card img, .media-card video {
      width: 100%;
      height: 165px;
      object-fit: cover;
      display: block;
      background: #000;
    }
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
      cursor: zoom-out;
    }
    #lightbox.open { display: flex; }
    #lightbox img { max-width: 95vw; max-height: 85vh; border-radius: 8px; }
    #lb-cap { color: var(--muted); margin-top: 10px; font-size: 0.9rem; }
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
          <h2>URLs to Scrape (one or more per line)</h2>
          <div class="file-attach-row">
            <input type="file" id="urls-file" accept=".txt,.csv,text/plain" class="hidden" onchange="handleUrlsFile(event)" />
            <button type="button" class="btn secondary" style="padding:6px 12px;font-size:0.82rem;" onclick="document.getElementById('urls-file').click()">Attach URLs File (.txt)</button>
            <button type="button" class="btn secondary" style="padding:6px 10px;font-size:0.82rem;" onclick="clearUrls()">Clear</button>
            <span id="file-badge" style="color: var(--muted); font-size: 0.8rem;"></span>
          </div>
        </div>
        <textarea id="urls" placeholder="https://example.com/gallery&#10;https://another-site.com/photos"></textarea>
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
          <input id="g-search" type="search" placeholder="Filter folders or files..." oninput="renderGallery()" />
          <select id="g-kind" onchange="renderGallery()">
            <option value="all">All Media</option>
            <option value="image">Images</option>
            <option value="video">Videos</option>
          </select>
          <button class="btn secondary" onclick="loadGallery()">Refresh</button>
          <button class="btn secondary" onclick="runDedupe()">Dedupe</button>
        </div>
      </div>
      <div class="gallery-explorer">
        <aside class="dir-sidebar" id="dir-sidebar">
          <div class="dir-sidebar-title">Directories</div>
          <div id="dir-list"></div>
        </aside>
        <div id="gallery-list"></div>
      </div>
    </div>
  </div>

  <div id="lightbox" onclick="this.classList.remove('open')">
    <img id="lb-img" src="" alt="" />
    <div id="lb-cap"></div>
  </div>

  <script>
    let activeJobId = null;
    let logCursor = 0;
    let pollTimer = null;
    let galleryData = null;
    let selectedFolder = "__all__";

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

    async function handleUrlsFile(event) {
      const file = event.target.files && event.target.files[0];
      if (!file) return;
      const text = await file.text();
      const ta = document.getElementById("urls");
      const existing = ta.value.trim();
      ta.value = existing ? `${existing}\n${text.trim()}` : text.trim();
      const lines = text.split(/\r?\n/).map(l => l.trim()).filter(l => l && !l.startsWith("#"));
      document.getElementById("file-badge").textContent = `Loaded ${lines.length} line(s) from ${file.name}`;
      event.target.value = "";
    }

    function clearUrls() {
      document.getElementById("urls").value = "";
      document.getElementById("file-badge").textContent = "";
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

    async function loadGallery() {
      const res = await fetch("/api/gallery");
      galleryData = await res.json();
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

    function renderDirectoryControls() {
      if (!galleryData) return;
      const sel = document.getElementById("g-folder");
      sel.innerHTML = `<option value="__all__">All Folders (${galleryData.total_folders})</option>` +
        galleryData.folders.map(f =>
          `<option value="${escapeAttr(f.name)}">${escapeHtml(f.name)} (${f.images + f.videos})</option>`
        ).join("");
      sel.value = selectedFolder;

      const dirList = document.getElementById("dir-list");
      const allBtn = `
        <button type="button" class="dir-item ${selectedFolder === '__all__' ? 'active' : ''}" onclick="selectFolder('__all__')">
          <span class="dir-item-name">&#128193; All Folders</span>
          <span class="dir-item-meta">${galleryData.total_folders} dir · ${galleryData.total_images} img · ${galleryData.total_videos} vid</span>
        </button>`;
      const folderBtns = galleryData.folders.map(f => `
        <button type="button" class="dir-item ${selectedFolder === f.name ? 'active' : ''}" title="${escapeAttr(f.name)}" onclick="selectFolder('${escapeAttr(f.name)}')">
          <span class="dir-item-name">&#128194; ${escapeHtml(f.name)}</span>
          <span class="dir-item-meta">${f.images} img · ${f.videos} vid · ${fmtBytes(f.bytes)}</span>
        </button>`).join("");
      dirList.innerHTML = allBtn + folderBtns;
    }

    function renderGallery() {
      if (!galleryData) return;
      const q = (document.getElementById("g-search").value || "").toLowerCase().trim();
      const kind = document.getElementById("g-kind").value;
      const root = document.getElementById("gallery-list");
      root.innerHTML = "";

      for (const f of galleryData.folders) {
        if (selectedFolder !== "__all__" && f.name !== selectedFolder) continue;
        const folderMatch = !q || f.name.toLowerCase().includes(q) || (f.source_url || "").toLowerCase().includes(q);
        const visibleFiles = f.files.filter(file => {
          const kindOk = kind === "all" || file.kind === kind;
          const textOk = folderMatch || file.name.toLowerCase().includes(q);
          return kindOk && textOk;
        });
        if (visibleFiles.length === 0) continue;

        const sec = document.createElement("div");
        sec.className = "folder-card";
        const zipBtn = f.has_zip
          ? `<a class="btn secondary" style="text-decoration:none;font-size:0.8rem;padding:5px 10px;" href="/media/${encodeURIComponent(f.name + '.zip')}">Download ZIP</a>`
          : `<button class="btn secondary" style="font-size:0.8rem;padding:5px 10px;" onclick="createZip('${escapeAttr(f.name)}')">Create ZIP</button>`;

        sec.innerHTML = `
          <div class="folder-head">
            <div>
              <h3>${escapeHtml(f.name)}</h3>
              <div class="folder-meta">${f.images} img · ${f.videos} vid · ${fmtBytes(f.bytes)} ${f.source_url ? '· ' + escapeHtml(f.source_url) : ''}</div>
            </div>
            <div>${zipBtn}</div>
          </div>
          <div class="grid">
            ${visibleFiles.map(file => {
              const src = `/media/${encodeURIComponent(f.name)}/${encodeURIComponent(file.name)}`;
              const mediaEl = file.kind === "video"
                ? `<video src="${src}" controls preload="metadata"></video>`
                : `<img src="${src}" alt="${escapeAttr(file.name)}" loading="lazy" onclick="openLb('${src}', '${escapeAttr(file.name)}')" />`;
              return `<div class="media-card">${mediaEl}<div class="caption" title="${escapeAttr(file.name)}">${escapeHtml(file.name)}</div></div>`;
            }).join("")}
          </div>
        `;
        root.appendChild(sec);
      }

      if (!root.children.length) {
        root.innerHTML = `<div class="panel" style="text-align:center;color:var(--muted);">No matching media found.</div>`;
      }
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

    function openLb(src, cap) {
      document.getElementById("lb-img").src = src;
      document.getElementById("lb-cap").textContent = cap;
      document.getElementById("lightbox").classList.add("open");
    }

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


def create_web_server(
    output_dir: Path,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer serving the SwarmDL local Web UI and JSON API."""
    output_dir.mkdir(parents=True, exist_ok=True)
    base_resolved = output_dir.resolve()
    manager = WebJobManager(output_dir)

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
                self._send_json(HTTPStatus.OK, _list_gallery_payload(output_dir))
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
