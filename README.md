# Terminal Image Scraper

A terminal-based Python image scraper powered by **Playwright** and **httpx**. It prompts you for a URL, renders the page in headless Chromium (supporting JavaScript-heavy and lazy-loaded sites), and downloads all discovered images into separate per-URL folders inside `gallerie/`.

## Features

- **Interactive terminal prompt**: asks for a URL, downloads all images, prints a summary, and lets you scrape more URLs in a loop.
- **Per-URL folders**: organizes downloads into `gallerie/<site-and-path-folder>/` so every URL gets its own folder.
- **JavaScript & lazy-loading support**: renders pages with Playwright Chromium and auto-scrolls to trigger lazy-loaded galleries.
- **Broad media detection**: extracts `<img>`, `<picture><source>`, CSS `background-image`, inline `data:image/...`, `<video>`/`<source>`, Open Graph/Twitter video tags, network-loaded `.mp4`/`.webm`/`.mov` files, and HLS/DASH streams (`.m3u8`/`.mpd`) or supported `yt-dlp` video platforms.
- **Smart downloading & live logs**: streams direct video downloads, uses `yt-dlp` (with Playwright's bundled `ffmpeg` when available) for streams/platforms, deduplicates files by SHA-256 hash, and shows timestamped live progress logs.

## Setup

1. Create and activate the virtual environment (already created if you ran setup):
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```
2. Install Python dependencies:
   ```powershell
   pip install -r requirements.txt
   ```
3. Install Playwright's Chromium browser:
   ```powershell
   python -m playwright install chromium
   ```

## Usage

### Interactive mode (prompts for URLs)

```powershell
.\.venv\Scripts\python.exe scraper.py
```

### Direct URL mode

```powershell
.\.venv\Scripts\python.exe scraper.py https://example.com
```

### Useful options

| Option | Default | Description |
| --- | --- | --- |
| `-o, --output` | `gallerie` | Base output folder |
| `--media` | `all` | Media types to download: `all`, `images`, or `videos` |
| `--scrolls` | `5` | Number of auto-scroll passes for lazy-loaded media |
| `--concurrency` | `8` | Max simultaneous downloads |
| `--min-bytes` | `0` | Skip files smaller than this size in bytes |
| `--timeout` | `30` | Page load timeout in seconds |
| `--headed` | `false` | Show the Chromium browser window while scraping |
| `-q, --quiet` | `false` | Hide per-file log lines and show only progress bar & summary |

## Running Tests

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```
