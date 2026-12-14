# Media Web Scrapper

A terminal-based Python **image and video scraper** powered by **Playwright**, **httpx**, **Rich**, and **yt-dlp**. Give it a URL and it renders the page in headless Chromium (handling JavaScript-heavy and lazy-loaded sites), extracts images, videos, and streams, and downloads everything into its own per-URL folder inside `gallerie/`.

## Features

- **Interactive terminal mode**: prompts for URLs in a loop so you can scrape multiple pages in one session (or pass a URL directly via CLI).
- **Per-URL organization**: automatically creates a clean, unique folder per URL inside `gallerie/` (e.g., `gallerie/example.com_photos_a1b2c3/`).
- **JavaScript & lazy-loading support**: renders pages with Playwright Chromium and auto-scrolls to trigger `IntersectionObserver` and infinite-scroll galleries.
- **Images, videos & streams**:
  - **Images**: `<img>` (`src`, `currentSrc`, `srcset`, `data-src`, etc.), `<picture><source>`, CSS `background-image`, Open Graph/Twitter meta tags, video `poster`s, and inline `data:image/...` URIs.
  - **Direct videos**: `<video>`, `<video><source>`, `og:video` / `twitter:player:stream`, and network-intercepted `.mp4`, `.webm`, `.mov`, `.m4v`, `.ogv`, `.mkv`, `.avi` files.
  - **Streams & platforms**: HLS (`.m3u8`), DASH (`.mpd`), and supported `yt-dlp` platforms (YouTube, Vimeo, Reddit, TikTok, etc.), automatically using Playwright's bundled `ffmpeg` when available.
- **Live log feedback & progress bar**: timestamped `[INFO]`, `[FOUND]`, `[SAVED]`, `[DUP]`, `[SKIP]`, and `[FAIL]` logs above a live progress bar with real-time counters and a final summary table.
- **Smart downloading**: reuses browser cookies and `Referer`, streams large video files to disk, detects file extensions from headers/magic bytes, and skips duplicate files via SHA-256 hashing.
- **Windows quick launcher**: includes `scraper.bat` for double-click or terminal use with UTF-8 output enabled.

## Requirements

- Python 3.10+
- Playwright Chromium browser (installed during setup)

## Setup

1. Create and activate a virtual environment:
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

### Windows batch launcher (`scraper.bat`)

Double-click `scraper.bat` to open interactive mode, or run it from PowerShell / Command Prompt with any options:

```powershell
.\scraper.bat
.\scraper.bat https://example.com
.\scraper.bat https://example.com --media videos --scrolls 10
```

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
# Download only images and skip tiny icons (< 10 KB)
.\scraper.bat https://example.com --media images --min-bytes 10240

# Download only videos with extra scrolling for lazy-loaded pages
.\scraper.bat https://example.com --media videos --scrolls 10

# Save to a custom output folder and watch the browser window
.\scraper.bat https://example.com -o downloads --headed

# Hide per-file log lines and show only the progress bar and summary
.\scraper.bat https://example.com --quiet
```

### CLI Options

| Option | Default | Description |
| --- | --- | --- |
| `url` | *(interactive)* | URL to scrape. Omit to enter interactive prompt mode |
| `-o, --output` | `gallerie` | Base output folder |
| `--media` | `all` | Media types to download: `all`, `images`, or `videos` |
| `--scrolls` | `5` | Number of auto-scroll passes to trigger lazy-loaded media |
| `--concurrency` | `8` | Maximum simultaneous downloads |
| `--min-bytes` | `0` | Skip files smaller than this size in bytes |
| `--timeout` | `30` | Page load timeout in seconds |
| `--headed` | `false` | Show the Chromium browser window while scraping |
| `-q, --quiet` | `false` | Hide per-file log lines and show only progress bar & summary |

## Output Structure

Each scraped URL is saved in its own subfolder inside `gallerie/`:

```text
gallerie/
├── example.com/
│   ├── hero.jpg
│   └── banner.png
└── example.com_gallery_cats_3f8a1c/
    ├── photo_01.webp
    └── clip.mp4
```

## Project Structure

```text
media-web-scrapper/
├── scraper.py              # CLI entry point
├── scraper.bat             # Windows launcher (UTF-8 + venv)
├── requirements.txt        # Python dependencies
├── image_scraper/
│   ├── cli.py              # Interactive prompt, live logs, progress bar & summary
│   ├── extractor.py        # Playwright DOM & network media extraction
│   ├── downloader.py       # Async image/video downloader & yt-dlp integration
│   └── utils.py            # URL normalization, folder naming & format detection
└── tests/
    └── test_scraper.py     # Unit & end-to-end Playwright tests
```

## Running Tests

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```
