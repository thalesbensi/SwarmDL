"""Offline HTML gallery viewer and JSON manifest generator for gallery/."""

from __future__ import annotations

import hashlib
import html
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

from .utils import KNOWN_IMAGE_EXTS, KNOWN_VIDEO_EXTS


def update_manifest(
    base_dir: Path,
    folder_name: str,
    *,
    source_url: str,
    pages_crawled: int = 1,
) -> Path:
    """Update gallery/manifest.json with metadata for a scraped folder."""
    base_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = base_dir / "manifest.json"

    data: dict[str, dict[str, object]] = {}
    if manifest_path.is_file():
        try:
            loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                data = loaded
        except Exception:
            data = {}

    data[folder_name] = {
        "source_url": source_url,
        "scraped_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "pages_crawled": pages_crawled,
    }
    manifest_path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    return manifest_path


def get_scraped_urls(base_dir: Path) -> set[str]:
    """Return the set of source URLs recorded in manifest.json whose folders still exist."""
    manifest_path = base_dir / "manifest.json"
    if not manifest_path.is_file():
        return set()
    try:
        loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
    except Exception:
        return set()
    if not isinstance(loaded, dict):
        return set()

    scraped: set[str] = set()
    for folder_name, meta in loaded.items():
        if not isinstance(meta, dict):
            continue
        folder = base_dir / folder_name
        if not folder.is_dir():
            continue
        src = str(meta.get("source_url", "")).strip()
        if src:
            scraped.add(src.rstrip("/"))
    return scraped


def collect_gallery_stats(base_dir: Path) -> list[dict[str, object]]:
    """Collect per-folder image/video counts, byte sizes, and manifest metadata inside base_dir."""
    if not base_dir.is_dir():
        return []

    manifest_path = base_dir / "manifest.json"
    manifest: dict[str, dict[str, object]] = {}
    if manifest_path.is_file():
        try:
            loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                manifest = loaded
        except Exception:
            manifest = {}

    rows: list[dict[str, object]] = []
    for subdir in sorted(
        (p for p in base_dir.iterdir() if p.is_dir() and not p.name.startswith(".")),
        key=lambda p: p.name.lower(),
    ):
        img_count = 0
        vid_count = 0
        other_count = 0
        total_bytes = 0
        for file_path in subdir.iterdir():
            if not file_path.is_file():
                continue
            ext = file_path.suffix.lower()
            total_bytes += file_path.stat().st_size
            if ext in KNOWN_IMAGE_EXTS:
                img_count += 1
            elif ext in KNOWN_VIDEO_EXTS:
                vid_count += 1
            else:
                other_count += 1

        meta = manifest.get(subdir.name, {})
        rows.append(
            {
                "name": subdir.name,
                "images": img_count,
                "videos": vid_count,
                "other": other_count,
                "bytes": total_bytes,
                "has_zip": (base_dir / f"{subdir.name}.zip").is_file(),
                "source_url": str(meta.get("source_url", "")),
                "scraped_at": str(meta.get("scraped_at", "")),
            }
        )
    return rows


def _sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def dedupe_gallery(
    base_dir: Path,
    *,
    dry_run: bool = False,
) -> tuple[list[tuple[Path, Path]], int]:
    """Find (and optionally delete) duplicate media files across all folders in base_dir.

    Returns ``(duplicates, bytes_reclaimed)`` where each item is ``(duplicate_path, kept_original_path)``.
    """
    if not base_dir.is_dir():
        return [], 0

    seen: dict[str, Path] = {}
    duplicates: list[tuple[Path, Path]] = []
    bytes_reclaimed = 0

    media_exts = KNOWN_IMAGE_EXTS | KNOWN_VIDEO_EXTS
    for subdir in sorted(
        (p for p in base_dir.iterdir() if p.is_dir() and not p.name.startswith(".")),
        key=lambda p: p.name.lower(),
    ):
        for file_path in sorted((f for f in subdir.iterdir() if f.is_file()), key=lambda f: f.name.lower()):
            if file_path.suffix.lower() not in media_exts:
                continue
            digest = _sha256_file(file_path)
            if digest in seen:
                size = file_path.stat().st_size
                duplicates.append((file_path, seen[digest]))
                bytes_reclaimed += size
                if not dry_run:
                    file_path.unlink(missing_ok=True)
            else:
                seen[digest] = file_path

    if duplicates and not dry_run and (base_dir / "index.html").is_file():
        build_gallery_index(base_dir)

    return duplicates, bytes_reclaimed


def build_gallery_index(base_dir: Path) -> Path:
    """Scan base_dir and generate a self-contained offline index.html gallery viewer."""
    base_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = base_dir / "manifest.json"
    manifest: dict[str, dict[str, object]] = {}
    if manifest_path.is_file():
        try:
            loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                manifest = loaded
        except Exception:
            manifest = {}

    folders: list[dict[str, object]] = []
    total_images = 0
    total_videos = 0

    for subdir in sorted(
        (p for p in base_dir.iterdir() if p.is_dir() and not p.name.startswith(".")),
        key=lambda p: p.name.lower(),
    ):
        images: list[str] = []
        videos: list[str] = []
        for file_path in sorted((f for f in subdir.iterdir() if f.is_file()), key=lambda f: f.name.lower()):
            ext = file_path.suffix.lower()
            if ext in KNOWN_IMAGE_EXTS:
                images.append(file_path.name)
            elif ext in KNOWN_VIDEO_EXTS:
                videos.append(file_path.name)

        if not images and not videos:
            continue

        total_images += len(images)
        total_videos += len(videos)
        meta = manifest.get(subdir.name, {})
        folders.append(
            {
                "name": subdir.name,
                "source_url": str(meta.get("source_url", "")),
                "scraped_at": str(meta.get("scraped_at", "")),
                "images": images,
                "videos": videos,
            }
        )

    sections_html: list[str] = []
    for folder in folders:
        fname = str(folder["name"])
        source_url = str(folder["source_url"])
        scraped_at = str(folder["scraped_at"])
        images = folder["images"]
        videos = folder["videos"]

        source_link = ""
        if source_url:
            esc_url = html.escape(source_url, quote=True)
            source_link = f'<a class="source-link" href="{esc_url}" target="_blank" rel="noopener">{esc_url}</a>'

        meta_bits = [f"{len(images)} img", f"{len(videos)} vid"]
        if scraped_at:
            meta_bits.append(scraped_at.replace("T", " ").replace("+00:00", " UTC"))

        cards: list[str] = []
        for img_name in images:  # type: ignore[union-attr]
            rel_src = f"{quote(fname)}/{quote(img_name)}"
            esc_name = html.escape(img_name)
            cards.append(
                f'<div class="card" data-kind="image" data-name="{esc_name.lower()}">'
                f'<img src="{rel_src}" alt="{esc_name}" loading="lazy" onclick="openLightbox(this.src, this.alt)" />'
                f'<div class="caption" title="{esc_name}">{esc_name}</div>'
                f"</div>"
            )

        for vid_name in videos:  # type: ignore[union-attr]
            rel_src = f"{quote(fname)}/{quote(vid_name)}"
            esc_name = html.escape(vid_name)
            cards.append(
                f'<div class="card" data-kind="video" data-name="{esc_name.lower()}">'
                f'<video src="{rel_src}" controls preload="metadata"></video>'
                f'<div class="caption" title="{esc_name}">{esc_name}</div>'
                f"</div>"
            )

        esc_folder = html.escape(fname)
        sections_html.append(
            f'<section class="folder" data-folder="{esc_folder.lower()}">'
            f'<div class="folder-header">'
            f'<div><h2>{esc_folder}</h2>{source_link}</div>'
            f'<span class="badge">{" · ".join(meta_bits)}</span>'
            f"</div>"
            f'<div class="grid">{"".join(cards)}</div>'
            f"</section>"
        )

    empty_notice = (
        '<p class="empty">No downloaded media folders found yet.</p>'
        if not sections_html
        else ""
    )

    page_html = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>SwarmDL Gallery</title>
  <style>
    :root {{
      color-scheme: dark;
      --bg: #0f1117;
      --surface: #181c25;
      --border: #2a3140;
      --text: #e6edf3;
      --muted: #8b949e;
      --accent: #38bdf8;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      padding: 24px;
    }}
    header {{
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      padding-bottom: 16px;
      border-bottom: 1px solid var(--border);
      margin-bottom: 24px;
    }}
    h1 {{ margin: 0; font-size: 1.5rem; color: var(--accent); }}
    .stats {{ color: var(--muted); font-size: 0.9rem; margin-top: 4px; }}
    .controls {{ display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }}
    input[type="search"] {{
      background: var(--surface);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 8px 12px;
      border-radius: 8px;
      min-width: 220px;
    }}
    button.filter-btn {{
      background: var(--surface);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 8px 12px;
      border-radius: 8px;
      cursor: pointer;
    }}
    button.filter-btn.active {{
      border-color: var(--accent);
      color: var(--accent);
    }}
    section.folder {{
      margin-bottom: 32px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 16px;
    }}
    .folder-header {{
      display: flex;
      justify-content: space-between;
      align-items: flex-start;
      gap: 12px;
      margin-bottom: 14px;
      flex-wrap: wrap;
    }}
    .folder-header h2 {{ margin: 0; font-size: 1.1rem; word-break: break-all; }}
    .source-link {{
      display: inline-block;
      color: var(--muted);
      font-size: 0.82rem;
      text-decoration: none;
      margin-top: 4px;
      word-break: break-all;
    }}
    .source-link:hover {{ color: var(--accent); }}
    .badge {{
      font-size: 0.8rem;
      color: var(--muted);
      background: var(--bg);
      padding: 4px 10px;
      border-radius: 999px;
      border: 1px solid var(--border);
      white-space: nowrap;
    }}
    .grid {{
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(200px, 1fr));
      gap: 12px;
    }}
    .card {{
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      overflow: hidden;
      display: flex;
      flex-direction: column;
    }}
    .card img, .card video {{
      width: 100%;
      height: 180px;
      object-fit: cover;
      display: block;
      background: #000;
    }}
    .card img {{ cursor: zoom-in; }}
    .caption {{
      padding: 6px 8px;
      font-size: 0.78rem;
      color: var(--muted);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }}
    .empty {{ color: var(--muted); text-align: center; padding: 48px 0; }}
    #lightbox {{
      display: none;
      position: fixed;
      inset: 0;
      background: rgba(0, 0, 0, 0.9);
      z-index: 1000;
      align-items: center;
      justify-content: center;
      flex-direction: column;
      padding: 24px;
      cursor: zoom-out;
    }}
    #lightbox.open {{ display: flex; }}
    #lightbox img {{ max-width: 95vw; max-height: 85vh; border-radius: 8px; }}
    #lightbox .lb-caption {{ color: var(--muted); margin-top: 10px; font-size: 0.9rem; }}
  </style>
</head>
<body>
  <header>
    <div>
      <h1>SwarmDL Gallery</h1>
      <div class="stats">{len(folders)} folder(s) · {total_images} image(s) · {total_videos} video(s)</div>
    </div>
    <div class="controls">
      <input id="search" type="search" placeholder="Filter folders or files..." oninput="applyFilters()" />
      <button class="filter-btn active" data-filter="all" onclick="setKind('all', this)">All</button>
      <button class="filter-btn" data-filter="image" onclick="setKind('image', this)">Images</button>
      <button class="filter-btn" data-filter="video" onclick="setKind('video', this)">Videos</button>
    </div>
  </header>
  <main>
    {empty_notice}
    {"".join(sections_html)}
  </main>
  <div id="lightbox" onclick="closeLightbox()">
    <img id="lb-img" src="" alt="" />
    <div id="lb-caption" class="lb-caption"></div>
  </div>
  <script>
    let currentKind = "all";
    function setKind(kind, btn) {{
      currentKind = kind;
      document.querySelectorAll(".filter-btn").forEach(b => b.classList.remove("active"));
      btn.classList.add("active");
      applyFilters();
    }}
    function applyFilters() {{
      const q = (document.getElementById("search").value || "").toLowerCase().trim();
      document.querySelectorAll("section.folder").forEach(sec => {{
        const folderMatch = !q || sec.dataset.folder.includes(q);
        let visibleCards = 0;
        sec.querySelectorAll(".card").forEach(card => {{
          const kindOk = currentKind === "all" || card.dataset.kind === currentKind;
          const textOk = folderMatch || card.dataset.name.includes(q);
          const show = kindOk && textOk;
          card.style.display = show ? "" : "none";
          if (show) visibleCards++;
        }});
        sec.style.display = visibleCards > 0 ? "" : "none";
      }});
    }}
    function openLightbox(src, alt) {{
      document.getElementById("lb-img").src = src;
      document.getElementById("lb-caption").textContent = alt;
      document.getElementById("lightbox").classList.add("open");
    }}
    function closeLightbox() {{
      document.getElementById("lightbox").classList.remove("open");
    }}
    document.addEventListener("keydown", e => {{ if (e.key === "Escape") closeLightbox(); }});
  </script>
</body>
</html>
"""
    index_path = base_dir / "index.html"
    index_path.write_text(page_html, encoding="utf-8")
    return index_path
