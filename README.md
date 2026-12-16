# SwarmDL

[![Tests](https://github.com/thalesbensi/SwarmDL/actions/workflows/tests.yml/badge.svg)](https://github.com/thalesbensi/SwarmDL/actions/workflows/tests.yml)

A terminal-based Python **image and video scraper** powered by **Playwright**, **httpx**, **Rich**, and **yt-dlp**. Give it one or many URLs and SwarmDL renders pages in headless Chromium with concurrent workers, extracts images, videos, and streams, and downloads everything into its own per-URL folder inside `gallery/`.

## Features

- **Interactive terminal mode**: prompts for URLs in a loop, supports pasting multiple URLs at once, multi-line `bulk` paste mode, or loading from a text file (`file urls.txt`).
- **Bulk queue & parallel Playwright workers**: scrape many URLs at once using a shared Chromium browser with multiple concurrent workers (`-w` / `--workers`, default `3`), live per-worker progress bars, and a combined bulk summary table.
- **Per-URL organization**: automatically creates a clean, unique folder per URL inside `gallery/` (e.g., `gallery/example.com_photos_a1b2c3/`).
- **JavaScript & lazy-loading support**: renders pages with Playwright Chromium and auto-scrolls to trigger `IntersectionObserver` and infinite-scroll galleries.
- **Images, videos & streams**:
  - **Images**: `<img>` (`src`, `currentSrc`, `srcset`, `data-src`, etc.), `<picture><source>`, CSS `background-image`, Open Graph/Twitter meta tags, video `poster`s, and inline `data:image/...` URIs.
  - **Direct videos**: `<video>`, `<video><source>`, `og:video` / `twitter:player:stream`, and network-intercepted `.mp4`, `.webm`, `.mov`, `.m4v`, `.ogv`, `.mkv`, `.avi` files.
  - **Streams & platforms**: HLS (`.m3u8`), DASH (`.mpd`), and supported `yt-dlp` platforms (YouTube, Vimeo, Reddit, TikTok, etc.), automatically using Playwright's bundled `ffmpeg` when available.
- **Live log feedback & progress bar**: timestamped `[INFO]`, `[FOUND]`, `[SAVED]`, `[DUP]`, `[SKIP]`, and `[FAIL]` logs above a live progress bar with real-time counters and a final summary table.
- **Smart downloading & filtering**: reuses browser cookies and `Referer`, streams large video files to disk, detects file extensions from headers/magic bytes, filters by resolution/format or one-click `--smart-filter` (skips banners, icons, logos, tiny thumbnails, and `<nav>`/`<header>`/`<footer>`/`<aside>` UI chrome), auto-converts raster images, and skips duplicate files via SHA-256 hashing.
- **Offline HTML gallery viewer**: automatically generates `gallery/index.html` and `gallery/manifest.json` so you can browse, search, and zoom all downloaded images and videos locally in your browser.
- **Local Web UI dashboard (`--web`)**: launch a zero-dependency local browser dashboard (`http://127.0.0.1:8765`) to paste bulk URLs, configure options, monitor live worker logs/progress, dedupe, ZIP, and browse `gallery/` in one place.
- **Windows quick launcher**: includes `swarmdl.bat` for double-click or terminal use with UTF-8 output enabled.

## Requirements

- Python 3.10+
- Playwright Chromium browser (installed during setup)

## Setup

1. Create and activate a virtual environment:
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```
2. Install SwarmDL and its dependencies (this also installs the `swarmdl` CLI command):
   ```powershell
   pip install -e .
   ```
   *(Or install dependencies only with `pip install -r requirements.txt`.)*
3. Install Playwright's Chromium browser:
   ```powershell
   python -m playwright install chromium
   ```

## Usage

### Global CLI command (`swarmdl`)

Once installed with `pip install -e .` (in your activated venv or globally), you can run `swarmdl` from any directory:

```powershell
swarmdl
swarmdl https://example.com
swarmdl -f urls.txt -w 4 --convert jpg --zip
swarmdl --stats
swarmdl --web
```

### Local Web UI Dashboard (`--web`)

Prefer a visual interface in your browser? Launch SwarmDL's built-in local dashboard:

```powershell
.\swarmdl.bat --web
# or if installed globally:
swarmdl --web
# custom port:
swarmdl --web --port 9000
```

You can also type `web` anytime inside interactive mode (press `Ctrl+C` to return to the terminal).

The dashboard runs locally at `http://127.0.0.1:8765` and includes:
- **Scrape & Queue tab**: paste single or bulk URLs, attach or drag-and-drop a `.txt` URL list, load/save shared presets, toggle Auto scroll, Smart Filter, conversion, ZIP, dry-run, or proxy, and watch live worker progress and color-coded logs.
- **Gallery tab**: collapsible file-explorer directory sidebar (with quick directory search) + folder dropdown selector, sort (`Newest`, `Name`, `Largest`, `Most Media`) and thumbnail size (`Compact`, `Medium`, `Large`) controls, **Select** mode (move to folder, batch delete, and download selected as ZIP), **Confirm delete** toggle with soft-delete **Undo** recovery (`Undo` button, toast banner & `Ctrl+Z`), **Rename Folder**, enhanced photo & video lightbox slideshow (`←`/`→`/`Space` Play-Pause/`+`/`-`/`0`, scroll-wheel zoom + drag-to-pan, `Esc`, resolution + file size, Download, Delete), lazy **Load More** pagination for huge folders, inline & expandable video playback, **Open Folder** in File Explorer, **Create / Download ZIP**, and cross-folder **Dedupe**.

### Windows batch launcher (`swarmdl.bat`)

Double-click `swarmdl.bat` to open interactive mode, or run it from PowerShell / Command Prompt with any options:

```powershell
.\swarmdl.bat
.\swarmdl.bat https://example.com
.\swarmdl.bat https://site1.com https://site2.com https://site3.com --workers 3
.\swarmdl.bat --file urls.txt --workers 4
.\swarmdl.bat https://example.com --media videos --scrolls 10
```

### Bulk scraping (queue + multiple workers)

You can feed a batch of URLs in any of these ways:
- **From a text file** (one or more URLs per line, `#` comments ignored):
  ```powershell
  .\swarmdl.bat -f urls.txt -w 4
  ```
- **Multiple CLI arguments**:
  ```powershell
  .\swarmdl.bat https://site1.com https://site2.com https://site3.com -w 3
  ```
- **Inside interactive mode**:
  - Paste multiple URLs separated by spaces or commas on one line
  - Type `bulk` to paste a multi-line list of URLs (press Enter on an empty line to start)
  - Type `file urls.txt` to load a file directly
  - Type `retry` to re-run any failed URLs saved in `gallery/failed_urls.txt`
  - Type `config` to view all current session settings
  - Type `set <option> <value>` to change any setting on the fly (e.g., `set workers 5`, `set pages 3`, `set scrolls auto`, `set smart-filter on`, `set min-width 800`, `set formats jpg,png`, `set convert jpg`, `set delay 1.5`, `set cookies cookies.txt`, `set media videos`, `set index off`)
  - Type `save` / `reset` to persist or clear default settings, or `preset save|load|list|delete <name>` to manage named presets
  - Type `web` to launch the Local Web UI dashboard in your browser (`http://127.0.0.1:8765`)
  - Type `index` to rebuild `gallery/index.html` on demand, `open` to launch it in your browser, `open-last` to open the last downloaded folder, `list`/`stats` to inspect downloaded folders and disk usage, `dedupe` to clean cross-folder duplicates, or `zip [folder]` to pack a folder into a `.zip` archive

### Python CLI (`scraper.py`)

**Interactive mode** (prompts for URLs in a loop):
```powershell
.\.venv\Scripts\python.exe scraper.py
```

**Direct URL mode**:
```powershell
.\.venv\Scripts\python.exe scraper.py https://example.com
```

**Examples**:
```powershell
# Smart-filter out banners/icons/UI chrome, auto-scroll, and convert to JPG
swarmdl https://example.com --smart-filter --scrolls auto --convert jpg

# Download only videos across 3 paginated pages and pack into a ZIP
swarmdl https://example.com --media videos --pages 3 --zip

# Bulk scrape from a file with 4 workers, polite delay, and skip already-scraped URLs
swarmdl -f urls.txt -w 4 --delay 1.5 --skip-existing

# Preview discovered media without downloading anything
swarmdl https://example.com --dry-run
```

### CLI Options

| Option | Default | Description |
| --- | --- | --- |
| `urls` | *(interactive)* | One or more URLs to scrape. Omit (with no `--file`) to enter interactive mode |
| `-f, --file` | *(none)* | Text file containing URLs to scrape in bulk (one or more per line, `#` comments ignored) |
| `-w, --workers` | `3` | Number of concurrent Playwright workers for bulk URL scraping |
| `-o, --output` | `<project>/gallery` | Base output folder (defaults to the project's `gallery/` folder regardless of CWD) |
| `--media` | `all` | Media types to download: `all`, `images`, or `videos` |
| `--scrolls` | `5` | Number of scroll passes, or `auto` to scroll until the page stops loading new content |
| `--pages` | `1` | Max pages to crawl per URL by following pagination "Next" links |
| `--concurrency` | `8` | Maximum simultaneous downloads per worker |
| `--min-bytes` | `0` | Skip files smaller than this size in bytes |
| `--min-width` | `0` | Skip images narrower than this width in pixels |
| `--min-height` | `0` | Skip images shorter than this height in pixels |
| `--formats` | *(all)* | Comma-separated allowed file extensions (e.g. `jpg,png,webp,mp4`) |
| `--smart-filter` | `false` | Skip banners, skyscraper ads, icons, logos, tiny thumbnails, and nav/header/footer UI chrome |
| `--convert` | *(none)* | Auto-convert downloaded raster images to `jpg`, `png`, or `webp` |
| `--sequential` | `false` | Rename downloaded files sequentially (`001.jpg`, `002.png`, ...) |
| `--timeout` | `30` | Page load timeout in seconds |
| `--headed` | `false` | Show the Chromium browser window while scraping |
| `--cookies` | *(none)* | Path to a Netscape `cookies.txt` file for authenticated sites |
| `--user-data-dir` | *(none)* | Path to a Chromium profile directory to reuse a logged-in session |
| `--proxy` | *(none)* | HTTP or SOCKS5 proxy URL for Playwright, `httpx`, and `yt-dlp` |
| `--user-agent` | *(default)* | Custom User-Agent string for Playwright, `httpx`, and `yt-dlp` |
| `-H, --header` | *(none)* | Extra HTTP header in `Key: Value` format (repeatable) |
| `-q, --quiet` | `false` | Hide per-file log lines and show only progress bar & summary |
| `--no-index` | `false` | Skip updating `gallery/index.html` and `gallery/manifest.json` |
| `--preset` | *(none)* | Load a saved named preset from `~/.swarmdl_config.json` |
| `--retry-failed` | `false` | Retry failed URLs saved in `<output>/failed_urls.txt` |
| `--dry-run` | `false` | Scan and preview discovered images/videos without downloading files |
| `--delay` | `0` | Polite delay in seconds between requests/pages to avoid rate limits |
| `--zip` | `false` | Pack each scraped folder into a `.zip` archive inside `<output>/` |
| `--stats` | `false` | Display a table of downloaded folders, counts, and disk usage, then exit |
| `--skip-existing` | `false` | Skip URLs already recorded in `<output>/manifest.json` whose folders still exist |
| `--dedupe` | `false` | Scan all folders in `<output>/` and remove cross-folder duplicate media (combine with `--dry-run` to preview) |
| `--web` | `false` | Launch the local browser Web UI dashboard |
| `--port` | `8765` | Port for the local Web UI server |
| `--no-browser` | `false` | Do not auto-open the browser when starting `--web` |

## Output Structure

By default, every scraped URL is saved in its own subfolder inside the project's `gallery/` directory (no matter which folder you run `swarmdl` from):

```text
gallery/
├── index.html              # Offline gallery viewer (search, filter, lightbox)
├── manifest.json           # Scraped URL metadata
├── failed_urls.txt         # Created only when URLs fail (used by --retry-failed / retry)
├── example.com/
│   ├── hero.jpg
│   └── banner.png
├── example.com_gallery_cats_3f8a1c/
│   ├── photo_01.webp
│   └── clip.mp4
└── example.com_gallery_cats_3f8a1c.zip   # Optional archive when --zip is used
```

## Project Structure

```text
swarmdl/
├── .github/workflows/
│   └── tests.yml           # GitHub Actions CI workflow (unittest + Playwright)
├── pyproject.toml          # Package metadata & `swarmdl` console script entry point
├── scraper.py              # CLI entry point
├── swarmdl.bat             # Windows launcher (UTF-8 + venv)
├── requirements.txt        # Python dependencies
├── image_scraper/
│   ├── cli.py              # Interactive prompt, ASCII banner, bulk CLI & live logs
│   ├── config_store.py     # Persistent default settings & named presets (~/.swarmdl_config.json)
│   ├── queue_runner.py     # Bulk URL queue, parallel Playwright workers & failed URL retry
│   ├── extractor.py        # Playwright DOM, smart-filter, pagination & network extraction
│   ├── downloader.py       # Async image/video downloader & yt-dlp integration
│   ├── gallery_index.py    # Offline HTML gallery viewer, stats & cross-folder dedupe
│   ├── web_ui.py           # Zero-dependency local Web UI dashboard & JSON API
│   └── utils.py            # URL normalization, cookies, filtering, conversion & ZIP export
└── tests/
    └── test_scraper.py     # Unit & end-to-end Playwright tests
```

## Running Tests

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```
