"""Interactive terminal CLI for the image & video scraper (single + bulk queue)."""

from __future__ import annotations

import argparse
import asyncio
import os
import subprocess
import sys
import webbrowser
from datetime import datetime
from pathlib import Path

from rich.console import Console
from rich.markup import escape
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TaskID,
    TaskProgressColumn,
    TextColumn,
    TimeElapsedColumn,
)
from rich.prompt import Prompt
from rich.table import Table

from .config_store import (
    apply_settings_dict,
    clear_defaults,
    delete_preset,
    list_presets,
    load_defaults,
    load_preset,
    save_defaults,
    save_preset,
)
from .downloader import (
    DownloadEvent,
    DownloadSummary,
    download_media,
    has_ytdlp_extractor,
)
from .extractor import extract_media_from_url
from .gallery_index import (
    build_gallery_index,
    collect_gallery_stats,
    dedupe_gallery,
    get_scraped_urls,
    update_manifest,
)
from .queue_runner import (
    JobResult,
    format_source_breakdown,
    load_failed_urls,
    load_urls_from_file,
    parse_urls_from_text,
    prepare_url_queue,
    run_bulk_queue,
    save_failed_urls,
)
from .utils import (
    normalize_url,
    parse_allowed_formats,
    parse_http_headers,
    parse_playwright_proxy,
    url_to_folder_name,
    zip_folder,
)
from .web_ui import run_web_ui

console = Console()
_LAST_SAVED_FOLDER: Path | None = None
DEFAULT_GALLERIE_DIR = Path(__file__).resolve().parent.parent / "gallerie"


def open_path_in_os(target: Path) -> None:
    """Open a file (e.g. index.html) or directory in the OS default browser/file manager."""
    resolved = target.resolve()
    if resolved.suffix.lower() in {".html", ".htm"}:
        webbrowser.open(resolved.as_uri())
        return
    if sys.platform == "win32":
        os.startfile(str(resolved))  # type: ignore[attr-defined]
    elif sys.platform == "darwin":
        subprocess.Popen(["open", str(resolved)])
    else:
        subprocess.Popen(["xdg-open", str(resolved)])


def _timestamp() -> str:
    return datetime.now().strftime("%H:%M:%S")


def _format_bytes(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.2f} MB"


def _short_url(url: str, max_len: int = 64) -> str:
    if url.startswith("data:"):
        header = url.split(",", 1)[0]
        return f"{header},<inline>"
    if len(url) <= max_len:
        return url
    return f"{url[: max_len - 3]}..."


def _log(target_console: Console, level: str, style: str, message: str, *, prefix: str = "") -> None:
    pfx = f"[bold magenta][{prefix}][/bold magenta] " if prefix else ""
    target_console.print(f"[dim][{_timestamp()}][/dim] {pfx}[{style}][{level:<5}][/{style}] {message}")


def _parse_scrolls_arg(value: str) -> int | str:
    cleaned = value.strip().lower()
    if cleaned == "auto":
        return "auto"
    try:
        n = int(cleaned)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("scrolls must be a non-negative integer or 'auto'.") from exc
    if n < 0:
        raise argparse.ArgumentTypeError("scrolls must be >= 0 or 'auto'.")
    return n


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="swarmdl",
        description="SwarmDL — terminal-based image & video scraper that saves media per URL into gallerie/.",
    )
    parser.add_argument(
        "urls",
        nargs="*",
        help="One or more URLs to scrape. If omitted (and no --file), starts interactive mode.",
    )
    parser.add_argument(
        "-f",
        "--file",
        type=Path,
        help="Path to a text file containing URLs to scrape in bulk (one or more per line).",
    )
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=3,
        help="Number of concurrent Playwright workers for bulk URL scraping (default: 3).",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=DEFAULT_GALLERIE_DIR,
        help=f"Base output directory (default: {DEFAULT_GALLERIE_DIR}).",
    )
    parser.add_argument(
        "--media",
        choices=["all", "images", "videos"],
        default="all",
        help="Which media types to download: all, images, or videos (default: all).",
    )
    parser.add_argument(
        "--scrolls",
        type=_parse_scrolls_arg,
        default=5,
        help="Number of auto-scroll passes or 'auto' to scroll until the page stops growing (default: 5).",
    )
    parser.add_argument(
        "--pages",
        type=int,
        default=1,
        help="Max pages to crawl per URL by following pagination 'Next' links (default: 1).",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=8,
        help="Maximum concurrent downloads per worker (default: 8).",
    )
    parser.add_argument(
        "--min-bytes",
        type=int,
        default=0,
        help="Skip files smaller than this size in bytes (default: 0).",
    )
    parser.add_argument(
        "--min-width",
        type=int,
        default=0,
        help="Skip images narrower than this width in pixels (default: 0).",
    )
    parser.add_argument(
        "--min-height",
        type=int,
        default=0,
        help="Skip images shorter than this height in pixels (default: 0).",
    )
    parser.add_argument(
        "--formats",
        type=str,
        default="",
        help="Comma-separated allowed file extensions (e.g. 'jpg,png,webp,mp4').",
    )
    parser.add_argument(
        "--smart-filter",
        action="store_true",
        help="Skip banners, icons, logos, tiny thumbnails, and nav/header/footer UI chrome.",
    )
    parser.add_argument(
        "--convert",
        choices=["jpg", "png", "webp"],
        default=None,
        help="Automatically convert downloaded raster images to jpg, png, or webp.",
    )
    parser.add_argument(
        "--sequential",
        action="store_true",
        help="Rename downloaded files sequentially (001.jpg, 002.png, ...) instead of original names.",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=30,
        help="Page load timeout in seconds (default: 30).",
    )
    parser.add_argument(
        "--headed",
        action="store_true",
        help="Show the Chromium browser window while scraping.",
    )
    parser.add_argument(
        "--cookies",
        type=Path,
        help="Path to a Netscape cookies.txt file to inject into browser & downloader sessions.",
    )
    parser.add_argument(
        "--user-data-dir",
        type=Path,
        help="Path to a Chromium user data directory to reuse a logged-in browser profile.",
    )
    parser.add_argument(
        "--proxy",
        type=str,
        default=None,
        help="HTTP or SOCKS5 proxy URL (e.g. 'http://127.0.0.1:8080' or 'socks5://user:pass@host:1080').",
    )
    parser.add_argument(
        "--user-agent",
        type=str,
        default=None,
        help="Custom User-Agent string for Playwright, httpx, and yt-dlp.",
    )
    parser.add_argument(
        "-H",
        "--header",
        dest="headers",
        action="append",
        default=[],
        help="Extra HTTP header in 'Key: Value' format (repeatable).",
    )
    parser.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Hide per-file log lines and only show the progress bar and summary.",
    )
    parser.add_argument(
        "--no-index",
        action="store_true",
        help="Skip updating gallerie/manifest.json and gallerie/index.html after scraping.",
    )
    parser.add_argument(
        "--preset",
        type=str,
        default=None,
        help="Load a saved named preset from ~/.swarmdl_config.json.",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Retry URLs saved in <output>/failed_urls.txt from the last failed run.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Scan pages and preview discovered images/videos without downloading files.",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help="Polite delay in seconds between requests/pages to avoid rate limits (default: 0).",
    )
    parser.add_argument(
        "--zip",
        dest="zip_output",
        action="store_true",
        help="Pack each scraped folder into a .zip archive inside <output>/.",
    )
    parser.add_argument(
        "--stats",
        action="store_true",
        help="Show a summary table of all downloaded folders and storage usage in <output>/, then exit.",
    )
    parser.add_argument(
        "--skip-existing",
        action="store_true",
        help="Skip URLs already recorded in <output>/manifest.json whose folders still exist.",
    )
    parser.add_argument(
        "--dedupe",
        action="store_true",
        help="Scan all folders in <output>/ and remove cross-folder duplicate media (use with --dry-run to preview).",
    )
    parser.add_argument(
        "--web",
        action="store_true",
        help="Launch the local browser Web UI dashboard.",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8765,
        help="Port for the local Web UI server (default: 8765).",
    )
    parser.add_argument(
        "--no-browser",
        action="store_true",
        help="Do not automatically open the browser when starting --web.",
    )
    return parser


def _print_summary(url: str, summary: DownloadSummary) -> None:
    table = Table(title="Scrape Summary", show_header=False, box=None, padding=(0, 2))
    table.add_column("Metric", style="bold cyan")
    table.add_column("Value")

    table.add_row("Source URL", url)
    table.add_row("Saved Folder", str(summary.output_dir.resolve()))
    table.add_row("Media Encountered", str(summary.total_found))
    table.add_row("Downloaded", f"[bold green]{summary.saved}[/bold green]")
    if summary.saved_images or summary.saved_videos:
        table.add_row("  Images Saved", str(summary.saved_images))
        table.add_row("  Videos Saved", str(summary.saved_videos))
    if summary.total_bytes_saved:
        table.add_row("Total Size", _format_bytes(summary.total_bytes_saved))
    if summary.skipped_duplicate:
        table.add_row("Duplicates Skipped", str(summary.skipped_duplicate))
    if summary.skipped_small:
        table.add_row("Too Small Skipped", str(summary.skipped_small))
    if summary.skipped_filtered:
        table.add_row("Filtered Out", str(summary.skipped_filtered))
    if summary.skipped_invalid:
        table.add_row("Invalid Skipped", str(summary.skipped_invalid))
    if summary.failed:
        table.add_row("Failed", f"[yellow]{summary.failed}[/yellow]")

    console.print()
    console.print(Panel(table, border_style="green" if summary.saved > 0 else "yellow"))


def _print_bulk_summary(results: list[JobResult], base_output: Path) -> None:
    table = Table(title="Bulk Queue Summary", show_lines=False)
    table.add_column("#", justify="right", style="dim")
    table.add_column("URL", overflow="fold")
    table.add_column("Status", justify="center")
    table.add_column("Images", justify="right")
    table.add_column("Videos", justify="right")
    table.add_column("Size", justify="right")
    table.add_column("Folder", overflow="fold")

    total_images = 0
    total_videos = 0
    total_bytes = 0
    ok_count = 0
    fail_count = 0

    for res in results:
        if res.status == "ok" and res.summary:
            ok_count += 1
            imgs = res.summary.saved_images
            vids = res.summary.saved_videos
            size = res.summary.total_bytes_saved
            total_images += imgs
            total_videos += vids
            total_bytes += size
            status_cell = "[bold green]OK[/bold green]"
            folder_cell = res.output_dir.name if res.output_dir else "-"
            table.add_row(
                str(res.index),
                _short_url(res.url, 48),
                status_cell,
                str(imgs),
                str(vids),
                _format_bytes(size),
                folder_cell,
            )
        elif res.status == "dry_run":
            ok_count += 1
            total_images += res.discovered_images
            total_videos += res.discovered_videos
            table.add_row(
                str(res.index),
                _short_url(res.url, 48),
                "[bold cyan]DRY-RUN[/bold cyan]",
                str(res.discovered_images),
                str(res.discovered_videos),
                "-",
                "(preview)",
            )
        elif res.status == "no_media":
            ok_count += 1
            table.add_row(
                str(res.index),
                _short_url(res.url, 48),
                "[yellow]NO MEDIA[/yellow]",
                "0",
                "0",
                "0 B",
                "-",
            )
        else:
            fail_count += 1
            err = _short_url(res.error or "error", 32)
            table.add_row(
                str(res.index),
                _short_url(res.url, 48),
                "[bold red]FAILED[/bold red]",
                "-",
                "-",
                "-",
                f"[red]{escape(err)}[/red]",
            )

    console.print()
    console.print(table)
    console.print(
        Panel.fit(
            f"[bold cyan]Completed:[/bold cyan] {ok_count}/{len(results)} URLs succeeded"
            + (f" ([bold red]{fail_count} failed[/bold red])" if fail_count else "")
            + f"  |  [bold green]{total_images} images[/bold green], "
            + f"[bold magenta]{total_videos} videos[/bold magenta] "
            + f"({_format_bytes(total_bytes)})\n"
            + f"[dim]Saved under:[/dim] {escape(str(base_output.resolve()))}",
            border_style="green" if fail_count == 0 else "yellow",
        )
    )


async def scrape_single_url(raw_url: str, args: argparse.Namespace) -> int:
    try:
        url = normalize_url(raw_url)
    except ValueError as exc:
        console.print(f"[bold red]Invalid URL:[/bold red] {exc}")
        return 1

    folder_name = url_to_folder_name(url)
    dest_dir = args.output / folder_name

    if getattr(args, "skip_existing", False) and not getattr(args, "dry_run", False):
        scraped = get_scraped_urls(args.output)
        if url.rstrip("/") in scraped or (dest_dir.is_dir() and any(dest_dir.iterdir())):
            _log(console, "SKIP", "yellow", f"Already scraped (skip-existing): {escape(url)}")
            return 0

    _log(console, "INFO", "bold cyan", f"Target folder: [bold]{escape(str(dest_dir))}[/bold]")

    try:
        extra_headers = parse_http_headers(getattr(args, "headers", None))
    except ValueError as exc:
        console.print(f"[bold red]Invalid header:[/bold red] {escape(str(exc))}")
        return 1

    try:
        with console.status("[bold cyan]Starting browser...", spinner="dots") as status:

            def on_status(msg: str) -> None:
                status.update(f"[bold cyan]{escape(msg)}")
                if not args.quiet:
                    _log(status.console, "INFO", "cyan", escape(msg))

            extraction = await extract_media_from_url(
                url,
                scroll_passes=args.scrolls if isinstance(args.scrolls, str) else max(0, args.scrolls),
                timeout_ms=max(5, args.timeout) * 1000,
                max_pages=max(1, getattr(args, "pages", 1)),
                page_delay_seconds=max(0.0, float(getattr(args, "delay", 0.0))),
                headed=args.headed,
                cookies_file=getattr(args, "cookies", None),
                user_data_dir=getattr(args, "user_data_dir", None),
                proxy=getattr(args, "proxy", None),
                user_agent=getattr(args, "user_agent", None),
                extra_headers=extra_headers or None,
                smart_filter=getattr(args, "smart_filter", False),
                status_callback=on_status,
            )
    except Exception as exc:
        err_text = str(exc)
        _log(console, "ERROR", "bold red", f"Failed to load page: {escape(err_text)}")
        save_failed_urls(args.output, [url])
        if "Executable doesn't exist" in err_text or "playwright install" in err_text.lower():
            console.print(
                "[yellow]Hint:[/yellow] Install Playwright's Chromium browser first with:\n"
                "  [bold]python -m playwright install chromium[/bold]"
            )
        return 1

    media_mode = getattr(args, "media", "all")
    image_urls = extraction.image_urls if media_mode in {"all", "images"} else []
    video_urls = extraction.video_urls if media_mode in {"all", "videos"} else []

    ytdlp_urls: list[str] = []
    if media_mode in {"all", "videos"} and not video_urls and has_ytdlp_extractor(extraction.page_url):
        ytdlp_urls.append(extraction.page_url)

    total = len(image_urls) + len(video_urls) + len(ytdlp_urls)
    if total == 0:
        _log(console, "WARN", "yellow", f"No media encountered on {escape(extraction.page_url)}")
        return 0

    breakdown_text = format_source_breakdown(
        extraction.source_counts,
        media_mode=media_mode,
        ytdlp_count=len(ytdlp_urls),
    )
    breakdown = f" ({breakdown_text})" if breakdown_text else ""
    if getattr(args, "dry_run", False):
        _log(
            console,
            "DRY",
            "bold cyan",
            f"Preview only — encountered [bold]{total}[/bold] media item(s){escape(breakdown)} "
            f"({len(image_urls)} image(s), {len(video_urls) + len(ytdlp_urls)} video(s)). No files downloaded.",
        )
        if not args.quiet:
            for idx, img_u in enumerate(image_urls, start=1):
                _log(console, "IMG", "cyan", f"#{idx:02d} {escape(_short_url(img_u, 90))}")
            for idx, vid_u in enumerate(video_urls + ytdlp_urls, start=1):
                _log(console, "VID", "magenta", f"#{idx:02d} {escape(_short_url(vid_u, 90))}")
        return 0

    _log(
        console,
        "FOUND",
        "bold green",
        f"Encountered [bold]{total}[/bold] media item(s){escape(breakdown)}. Starting download...",
    )

    counters = {"saved": 0, "skipped": 0, "failed": 0}

    with Progress(
        SpinnerColumn(),
        TextColumn("[bold cyan]{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        MofNCompleteColumn(),
        TextColumn("[dim]|[/dim] {task.fields[stats]}"),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        task_id = progress.add_task(
            "Downloading",
            total=total,
            stats="[green]0 saved[/green] [yellow]0 skipped[/yellow] [red]0 failed[/red]",
        )

        def on_progress(event: DownloadEvent) -> None:
            kind_badge = "[magenta]video[/magenta]" if event.media_kind == "video" else "[cyan]image[/cyan]"
            if event.status == "saved":
                counters["saved"] += 1
                if not args.quiet:
                    size_str = _format_bytes(event.size_bytes or 0)
                    _log(
                        progress.console,
                        "SAVED",
                        "bold green",
                        f"[bold]{escape(event.filename or '')}[/bold] [dim]({size_str})[/dim] [{kind_badge}]",
                    )
            elif event.status == "duplicate":
                counters["skipped"] += 1
                if not args.quiet:
                    _log(
                        progress.console,
                        "DUP",
                        "yellow",
                        f"{escape(_short_url(event.url))} [dim]— duplicate content, skipped[/dim]",
                    )
            elif event.status == "skipped":
                counters["skipped"] += 1
                if not args.quiet:
                    reason = event.reason or "skipped"
                    _log(
                        progress.console,
                        "SKIP",
                        "dim yellow",
                        f"{escape(_short_url(event.url))} [dim]— {escape(reason)}[/dim]",
                    )
            else:
                counters["failed"] += 1
                if not args.quiet:
                    reason = event.reason or "download error"
                    _log(
                        progress.console,
                        "FAIL",
                        "bold red",
                        f"{escape(_short_url(event.url))} [dim]— {escape(reason)}[/dim]",
                    )

            stats = (
                f"[green]{counters['saved']} saved[/green] "
                f"[yellow]{counters['skipped']} skipped[/yellow] "
                f"[red]{counters['failed']} failed[/red]"
            )
            progress.update(task_id, completed=event.completed, stats=stats)

        summary = await download_media(
            image_urls,
            dest_dir,
            video_urls=video_urls,
            ytdlp_urls=ytdlp_urls,
            referer=extraction.page_url,
            user_agent=extraction.user_agent,
            cookies=extraction.cookies,
            cookies_file=getattr(args, "cookies", None),
            concurrency=args.concurrency,
            min_bytes=args.min_bytes,
            min_width=max(0, getattr(args, "min_width", 0)),
            min_height=max(0, getattr(args, "min_height", 0)),
            allowed_formats=parse_allowed_formats(getattr(args, "formats", "")),
            convert_to=getattr(args, "convert", None),
            sequential=getattr(args, "sequential", False),
            smart_filter=getattr(args, "smart_filter", False),
            proxy=getattr(args, "proxy", None),
            extra_headers=extra_headers or None,
            delay_seconds=max(0.0, float(getattr(args, "delay", 0.0))),
            progress_callback=on_progress,
        )

    global _LAST_SAVED_FOLDER
    if summary.saved > 0:
        _LAST_SAVED_FOLDER = dest_dir
        if getattr(args, "zip_output", False):
            zip_path = zip_folder(dest_dir)
            if not args.quiet:
                _log(
                    console,
                    "ZIP",
                    "cyan",
                    f"Created archive: [bold]{escape(zip_path.name)}[/bold] [dim]({_format_bytes(zip_path.stat().st_size)})[/dim]",
                )

    if summary.saved > 0 and not getattr(args, "no_index", False):
        update_manifest(
            args.output,
            dest_dir.name,
            source_url=extraction.page_url,
            pages_crawled=extraction.pages_crawled,
        )
        index_path = build_gallery_index(args.output)
        if not args.quiet:
            _log(console, "INDEX", "cyan", f"Updated gallery viewer: [bold]{escape(str(index_path.resolve()))}[/bold]")

    _print_summary(extraction.page_url, summary)
    return 0


async def scrape_bulk_urls(raw_urls: list[str], args: argparse.Namespace) -> int:
    valid_urls, invalid_entries = prepare_url_queue(raw_urls)

    for raw, err in invalid_entries:
        _log(console, "WARN", "yellow", f"Skipping invalid URL {escape(raw)!r}: {escape(err)}")

    if not valid_urls:
        _log(console, "ERROR", "bold red", "No valid URLs to process.")
        return 1

    if getattr(args, "skip_existing", False) and not getattr(args, "dry_run", False):
        scraped = get_scraped_urls(args.output)
        remaining: list[str] = []
        skipped_count = 0
        for u in valid_urls:
            folder = args.output / url_to_folder_name(u)
            if u.rstrip("/") in scraped or (folder.is_dir() and any(folder.iterdir())):
                skipped_count += 1
                if not args.quiet:
                    _log(console, "SKIP", "yellow", f"Already scraped: {escape(u)}")
            else:
                remaining.append(u)
        if skipped_count:
            _log(console, "INFO", "cyan", f"Skipped {skipped_count} already-scraped URL(s).")
        valid_urls = remaining
        if not valid_urls:
            _log(console, "INFO", "green", "All URLs were already scraped. Nothing to do.")
            return 0

    if len(valid_urls) == 1:
        return await scrape_single_url(valid_urls[0], args)

    worker_count = max(1, min(getattr(args, "workers", 3), len(valid_urls)))
    media_mode = getattr(args, "media", "all")

    _log(
        console,
        "QUEUE",
        "bold cyan",
        f"Queued [bold]{len(valid_urls)}[/bold] URLs across [bold]{worker_count}[/bold] Playwright worker(s).",
    )

    worker_tasks: dict[int, TaskID] = {}

    with Progress(
        SpinnerColumn(),
        TextColumn("{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        queue_task = progress.add_task("[bold cyan]Queue[/bold cyan]", total=len(valid_urls))
        for wid in range(1, worker_count + 1):
            worker_tasks[wid] = progress.add_task(
                f"[magenta]W{wid}[/magenta] [dim]idle[/dim]",
                total=1,
                completed=0,
            )

        def on_worker_start(wid: int, job_idx: int, url: str) -> None:
            short = _short_url(url, 42)
            progress.update(
                worker_tasks[wid],
                description=f"[magenta]W{wid}[/magenta] [cyan]({job_idx}/{len(valid_urls)}) {escape(short)}[/cyan]",
                total=None,
                completed=0,
            )
            if not args.quiet:
                _log(progress.console, "START", "cyan", f"({job_idx}/{len(valid_urls)}) {escape(url)}", prefix=f"W{wid}")

        def on_worker_status(wid: int, _url: str, msg: str) -> None:
            if not args.quiet:
                _log(progress.console, "INFO", "dim cyan", escape(msg), prefix=f"W{wid}")

        def on_job_found(wid: int, url: str, total: int, breakdown: str) -> None:
            short = _short_url(url, 38)
            progress.update(
                worker_tasks[wid],
                description=f"[magenta]W{wid}[/magenta] [green]{escape(short)}[/green]",
                total=total,
                completed=0,
            )
            bd = f" ({breakdown})" if breakdown else ""
            if not args.quiet:
                _log(
                    progress.console,
                    "FOUND",
                    "bold green",
                    f"Encountered [bold]{total}[/bold] media item(s){escape(bd)}",
                    prefix=f"W{wid}",
                )

        def on_job_progress(wid: int, _url: str, event: DownloadEvent) -> None:
            progress.update(worker_tasks[wid], completed=event.completed, total=event.total)
            if args.quiet:
                return
            kind_badge = "[magenta]video[/magenta]" if event.media_kind == "video" else "[cyan]image[/cyan]"
            if event.status == "saved":
                size_str = _format_bytes(event.size_bytes or 0)
                _log(
                    progress.console,
                    "SAVED",
                    "green",
                    f"[bold]{escape(event.filename or '')}[/bold] [dim]({size_str})[/dim] [{kind_badge}]",
                    prefix=f"W{wid}",
                )
            elif event.status == "duplicate":
                _log(
                    progress.console,
                    "DUP",
                    "yellow",
                    f"{escape(_short_url(event.url, 56))} [dim]— duplicate[/dim]",
                    prefix=f"W{wid}",
                )
            elif event.status == "skipped":
                _log(
                    progress.console,
                    "SKIP",
                    "dim yellow",
                    f"{escape(_short_url(event.url, 56))} [dim]— {escape(event.reason or 'skipped')}[/dim]",
                    prefix=f"W{wid}",
                )
            else:
                _log(
                    progress.console,
                    "FAIL",
                    "red",
                    f"{escape(_short_url(event.url, 56))} [dim]— {escape(event.reason or 'error')}[/dim]",
                    prefix=f"W{wid}",
                )

        def on_job_done(wid: int, result: JobResult) -> None:
            progress.advance(queue_task, 1)
            progress.update(
                worker_tasks[wid],
                description=f"[magenta]W{wid}[/magenta] [dim]idle[/dim]",
                total=1,
                completed=1,
            )
            if result.status == "ok" and result.summary:
                _log(
                    progress.console,
                    "DONE",
                    "bold green",
                    f"{escape(_short_url(result.url, 56))} — "
                    f"{result.summary.saved} saved ({_format_bytes(result.summary.total_bytes_saved)})",
                    prefix=f"W{wid}",
                )
            elif result.status == "dry_run":
                _log(
                    progress.console,
                    "DRY",
                    "bold cyan",
                    f"{escape(_short_url(result.url, 56))} — "
                    f"{result.discovered_images} image(s), {result.discovered_videos} video(s) (preview)",
                    prefix=f"W{wid}",
                )
            elif result.status == "no_media":
                _log(
                    progress.console,
                    "WARN",
                    "yellow",
                    f"{escape(_short_url(result.url, 56))} — no media encountered",
                    prefix=f"W{wid}",
                )
            else:
                _log(
                    progress.console,
                    "ERROR",
                    "bold red",
                    f"{escape(_short_url(result.url, 56))} — {escape(result.error or 'failed')}",
                    prefix=f"W{wid}",
                )

        try:
            extra_headers = parse_http_headers(getattr(args, "headers", None))
        except ValueError as exc:
            _log(console, "ERROR", "bold red", f"Invalid header: {escape(str(exc))}")
            return 1

        try:
            results = await run_bulk_queue(
                valid_urls,
                args.output,
                workers=worker_count,
                media_mode=media_mode,
                scroll_passes=args.scrolls if isinstance(args.scrolls, str) else max(0, args.scrolls),
                max_pages=max(1, getattr(args, "pages", 1)),
                concurrency=args.concurrency,
                min_bytes=args.min_bytes,
                min_width=max(0, getattr(args, "min_width", 0)),
                min_height=max(0, getattr(args, "min_height", 0)),
                allowed_formats=parse_allowed_formats(getattr(args, "formats", "")),
                convert_to=getattr(args, "convert", None),
                sequential=getattr(args, "sequential", False),
                smart_filter=getattr(args, "smart_filter", False),
                timeout_ms=max(5, args.timeout) * 1000,
                headed=args.headed,
                cookies_file=getattr(args, "cookies", None),
                user_data_dir=getattr(args, "user_data_dir", None),
                proxy=getattr(args, "proxy", None),
                user_agent=getattr(args, "user_agent", None),
                extra_headers=extra_headers or None,
                dry_run=getattr(args, "dry_run", False),
                delay_seconds=max(0.0, float(getattr(args, "delay", 0.0))),
                on_worker_start=on_worker_start,
                on_worker_status=on_worker_status,
                on_job_found=on_job_found,
                on_job_progress=on_job_progress,
                on_job_done=on_job_done,
            )
        except Exception as exc:
            err_text = str(exc)
            _log(console, "ERROR", "bold red", f"Browser launch failed: {escape(err_text)}")
            if "Executable doesn't exist" in err_text or "playwright install" in err_text.lower():
                console.print(
                    "[yellow]Hint:[/yellow] Install Playwright's Chromium browser first with:\n"
                    "  [bold]python -m playwright install chromium[/bold]"
                )
            return 1

    global _LAST_SAVED_FOLDER
    for res in results:
        if res.status == "ok" and res.summary and res.summary.saved > 0 and res.output_dir:
            _LAST_SAVED_FOLDER = res.output_dir
            if getattr(args, "zip_output", False):
                zip_path = zip_folder(res.output_dir)
                if not args.quiet:
                    _log(
                        console,
                        "ZIP",
                        "cyan",
                        f"Created archive: [bold]{escape(zip_path.name)}[/bold] [dim]({_format_bytes(zip_path.stat().st_size)})[/dim]",
                    )

    if not getattr(args, "no_index", False):
        saved_any = False
        for res in results:
            if res.status == "ok" and res.summary and res.summary.saved > 0 and res.output_dir:
                update_manifest(args.output, res.output_dir.name, source_url=res.url)
                saved_any = True
        if saved_any:
            index_path = build_gallery_index(args.output)
            if not args.quiet:
                _log(console, "INDEX", "cyan", f"Updated gallery viewer: [bold]{escape(str(index_path.resolve()))}[/bold]")

    failed_urls = [r.url for r in results if r.status == "failed"]
    failed_path = save_failed_urls(args.output, failed_urls)
    if failed_path is not None:
        _log(
            console,
            "WARN",
            "yellow",
            f"Saved {len(failed_urls)} failed URL(s) to [bold]{escape(str(failed_path))}[/bold] "
            "(use [bold]retry[/bold] or [bold]--retry-failed[/bold] to retry).",
        )

    _print_bulk_summary(results, args.output)
    return 0 if not failed_urls else 1


def _read_bulk_interactive_urls() -> list[str]:
    console.print(
        "[cyan]Bulk paste mode:[/cyan] Paste URLs (one or more per line). "
        "Press [bold]Enter[/bold] on an empty line to start the queue."
    )
    lines: list[str] = []
    while True:
        try:
            line = input("  > ").strip()
        except EOFError:
            break
        if not line:
            break
        lines.append(line)
    return parse_urls_from_text("\n".join(lines))


def _parse_bool(raw: str) -> bool:
    val = raw.strip().lower()
    if val in {"1", "true", "yes", "on"}:
        return True
    if val in {"0", "false", "no", "off"}:
        return False
    raise ValueError("Use on/off or true/false.")


def apply_interactive_setting(args: argparse.Namespace, key: str, raw_value: str) -> str:
    """Validate and apply a live interactive setting change to args. Returns a confirmation string."""
    opt = key.strip().lower().replace("_", "-")
    val = raw_value.strip()
    val_unquoted = val.strip('"').strip("'")
    low = val_unquoted.lower()
    is_clear = low in {"none", "null", "clear", "off", "all", "-"}

    if opt == "media":
        if low not in {"all", "images", "videos"}:
            raise ValueError("media must be 'all', 'images', or 'videos'.")
        args.media = low
        return f"media = {args.media}"

    if opt == "workers":
        n = int(val_unquoted)
        if n < 1:
            raise ValueError("workers must be >= 1.")
        args.workers = n
        return f"workers = {args.workers}"

    if opt == "pages":
        n = int(val_unquoted)
        if n < 1:
            raise ValueError("pages must be >= 1.")
        args.pages = n
        return f"pages = {args.pages}"

    if opt == "scrolls":
        if low == "auto":
            args.scrolls = "auto"
            return "scrolls = auto"
        n = int(val_unquoted)
        if n < 0:
            raise ValueError("scrolls must be >= 0 or 'auto'.")
        args.scrolls = n
        return f"scrolls = {args.scrolls}"

    if opt == "concurrency":
        n = int(val_unquoted)
        if n < 1:
            raise ValueError("concurrency must be >= 1.")
        args.concurrency = n
        return f"concurrency = {args.concurrency}"

    if opt == "timeout":
        n = int(val_unquoted)
        if n < 5:
            raise ValueError("timeout must be >= 5 seconds.")
        args.timeout = n
        return f"timeout = {args.timeout}s"

    if opt == "min-bytes":
        n = int(val_unquoted)
        if n < 0:
            raise ValueError("min-bytes must be >= 0.")
        args.min_bytes = n
        return f"min-bytes = {args.min_bytes}"

    if opt == "min-width":
        n = int(val_unquoted)
        if n < 0:
            raise ValueError("min-width must be >= 0.")
        args.min_width = n
        return f"min-width = {args.min_width}px"

    if opt == "min-height":
        n = int(val_unquoted)
        if n < 0:
            raise ValueError("min-height must be >= 0.")
        args.min_height = n
        return f"min-height = {args.min_height}px"

    if opt in {"formats", "format"}:
        if is_clear:
            args.formats = ""
            return "formats = all"
        parsed = parse_allowed_formats(val_unquoted)
        if not parsed:
            raise ValueError("Provide comma-separated formats like 'jpg,png,webp' or 'all'.")
        args.formats = ",".join(sorted(ext.lstrip(".") for ext in parsed))
        return f"formats = {args.formats}"

    if opt == "convert":
        if low in {"none", "null", "clear", "off", "-"}:
            args.convert = None
            return "convert = none"
        if low == "jpeg":
            low = "jpg"
        if low not in {"jpg", "png", "webp"}:
            raise ValueError("convert must be 'jpg', 'png', 'webp', or 'none'.")
        args.convert = low
        return f"convert = {args.convert}"

    if opt == "cookies":
        if low in {"none", "null", "clear", "off", "-"}:
            args.cookies = None
            return "cookies = none"
        p = Path(val_unquoted)
        if not p.is_file():
            raise ValueError(f"Cookies file not found: {p}")
        args.cookies = p
        return f"cookies = {args.cookies}"

    if opt in {"user-data-dir", "profile"}:
        if low in {"none", "null", "clear", "off", "-"}:
            args.user_data_dir = None
            return "user-data-dir = none"
        args.user_data_dir = Path(val_unquoted)
        return f"user-data-dir = {args.user_data_dir}"

    if opt == "output":
        if not val_unquoted:
            raise ValueError("output folder cannot be empty.")
        args.output = Path(val_unquoted)
        return f"output = {args.output}"

    if opt == "headed":
        args.headed = _parse_bool(val_unquoted)
        return f"headed = {'on' if args.headed else 'off'}"

    if opt == "quiet":
        args.quiet = _parse_bool(val_unquoted)
        return f"quiet = {'on' if args.quiet else 'off'}"

    if opt == "index":
        enabled = _parse_bool(val_unquoted)
        args.no_index = not enabled
        return f"index = {'on' if enabled else 'off'}"

    if opt == "sequential":
        args.sequential = _parse_bool(val_unquoted)
        return f"sequential = {'on' if args.sequential else 'off'}"

    if opt == "proxy":
        if low in {"none", "null", "clear", "off", "-"}:
            args.proxy = None
            return "proxy = none"
        parse_playwright_proxy(val_unquoted)  # Validate syntax
        args.proxy = val_unquoted
        return f"proxy = {args.proxy}"

    if opt == "dry-run":
        args.dry_run = _parse_bool(val_unquoted)
        return f"dry-run = {'on' if args.dry_run else 'off'}"

    if opt == "delay":
        d = float(val_unquoted)
        if d < 0:
            raise ValueError("delay must be >= 0 seconds.")
        args.delay = d
        return f"delay = {args.delay}s"

    if opt in {"zip", "zip-output"}:
        args.zip_output = _parse_bool(val_unquoted)
        return f"zip = {'on' if args.zip_output else 'off'}"

    if opt == "skip-existing":
        args.skip_existing = _parse_bool(val_unquoted)
        return f"skip-existing = {'on' if args.skip_existing else 'off'}"

    if opt == "smart-filter":
        args.smart_filter = _parse_bool(val_unquoted)
        return f"smart-filter = {'on' if args.smart_filter else 'off'}"

    if opt == "user-agent":
        if low in {"none", "null", "clear", "off", "-"}:
            args.user_agent = None
            return "user-agent = default"
        args.user_agent = val_unquoted
        return f"user-agent = {args.user_agent}"

    if opt in {"header", "headers"}:
        if low in {"none", "null", "clear", "off", "-"}:
            args.headers = []
            return "headers = none"
        parsed = parse_http_headers([val_unquoted])
        existing = parse_http_headers(getattr(args, "headers", None))
        existing.update(parsed)
        args.headers = [f"{k}: {v}" for k, v in existing.items()]
        return f"headers = {len(args.headers)} set"

    raise ValueError(
        f"Unknown setting {key!r}. Available: media, workers, pages, scrolls, concurrency, "
        "timeout, min-bytes, min-width, min-height, formats, convert, cookies, "
        "user-data-dir, output, headed, quiet, index, sequential, proxy, dry-run, delay, "
        "zip, skip-existing, user-agent, header."
    )


def _run_dedupe_command(base_dir: Path, *, dry_run: bool = False, interactive: bool = False) -> None:
    if interactive and not dry_run:
        dups, reclaimed = dedupe_gallery(base_dir, dry_run=True)
        if not dups:
            console.print(f"[green]No cross-folder duplicates found in {escape(str(base_dir))}.[/green]")
            return
        console.print(
            f"Found [bold yellow]{len(dups)}[/bold yellow] duplicate file(s) across folders "
            f"([bold]{_format_bytes(reclaimed)}[/bold] reclaimable):"
        )
        for dup, orig in dups[:15]:
            console.print(
                f"  [yellow]DUP[/yellow] {escape(str(dup.relative_to(base_dir)))} "
                f"[dim](same as {escape(str(orig.relative_to(base_dir)))})[/dim]"
            )
        if len(dups) > 15:
            console.print(f"  [dim]... and {len(dups) - 15} more[/dim]")
        confirm = Prompt.ask("Delete these duplicate files?", choices=["y", "n"], default="n")
        if confirm.lower() != "y":
            console.print("[dim]Dedupe cancelled.[/dim]")
            return
        removed, freed = dedupe_gallery(base_dir, dry_run=False)
        console.print(
            f"[bold green]Removed {len(removed)} duplicate(s)[/bold green], "
            f"freed [bold]{_format_bytes(freed)}[/bold]."
        )
        return

    dups, reclaimed = dedupe_gallery(base_dir, dry_run=dry_run)
    if not dups:
        console.print(f"[green]No cross-folder duplicates found in {escape(str(base_dir))}.[/green]")
        return
    if dry_run:
        console.print(
            f"[cyan][DRY-RUN][/cyan] Would remove [bold yellow]{len(dups)}[/bold yellow] duplicate(s) "
            f"and free [bold]{_format_bytes(reclaimed)}[/bold]."
        )
    else:
        console.print(
            f"[bold green]Removed {len(dups)} duplicate(s)[/bold green], "
            f"freed [bold]{_format_bytes(reclaimed)}[/bold]."
        )


def _print_gallery_stats(base_dir: Path) -> None:
    rows = collect_gallery_stats(base_dir)
    if not rows:
        console.print(f"[dim]No downloaded folders found in {escape(str(base_dir.resolve()))}.[/dim]")
        return

    table = Table(title=f"Gallery Folders ({base_dir})", show_lines=False)
    table.add_column("#", justify="right", style="dim")
    table.add_column("Folder", style="bold cyan", overflow="fold")
    table.add_column("Images", justify="right")
    table.add_column("Videos", justify="right")
    table.add_column("Size", justify="right")
    table.add_column("ZIP", justify="center")
    table.add_column("Source URL", style="dim", overflow="fold")

    total_imgs = 0
    total_vids = 0
    total_bytes = 0

    for idx, row in enumerate(rows, start=1):
        imgs = int(row["images"])  # type: ignore[arg-type]
        vids = int(row["videos"])  # type: ignore[arg-type]
        size = int(row["bytes"])  # type: ignore[arg-type]
        total_imgs += imgs
        total_vids += vids
        total_bytes += size
        table.add_row(
            str(idx),
            escape(str(row["name"])),
            str(imgs),
            str(vids),
            _format_bytes(size),
            "[green]yes[/green]" if row["has_zip"] else "[dim]-[/dim]",
            escape(_short_url(str(row["source_url"]), 44)) if row["source_url"] else "-",
        )

    console.print(table)
    console.print(
        Panel.fit(
            f"[bold cyan]{len(rows)} folder(s)[/bold cyan]  |  "
            f"[bold green]{total_imgs} image(s)[/bold green]  |  "
            f"[bold magenta]{total_vids} video(s)[/bold magenta]  |  "
            f"[bold]Total: {_format_bytes(total_bytes)}[/bold]",
            border_style="cyan",
        )
    )


def _print_config(args: argparse.Namespace) -> None:
    table = Table(title="Current SwarmDL Settings", show_header=True)
    table.add_column("Option", style="bold cyan")
    table.add_column("Value")
    table.add_column("Example Command", style="dim")

    table.add_row("output", str(args.output), "set output downloads")
    table.add_row("media", str(args.media), "set media images | videos | all")
    table.add_row("workers", str(args.workers), "set workers 4")
    table.add_row("pages", str(getattr(args, "pages", 1)), "set pages 3")
    table.add_row("scrolls", str(args.scrolls), "set scrolls 10 | auto")
    table.add_row("concurrency", str(args.concurrency), "set concurrency 8")
    table.add_row("min-bytes", str(args.min_bytes), "set min-bytes 10240")
    table.add_row("min-width", f"{getattr(args, 'min_width', 0)}px", "set min-width 800")
    table.add_row("min-height", f"{getattr(args, 'min_height', 0)}px", "set min-height 600")
    table.add_row("formats", getattr(args, "formats", "") or "all", "set formats jpg,png,webp")
    table.add_row("convert", getattr(args, "convert", None) or "none", "set convert jpg | png | webp | none")
    table.add_row("cookies", str(getattr(args, "cookies", None) or "none"), "set cookies cookies.txt")
    table.add_row("user-data-dir", str(getattr(args, "user_data_dir", None) or "none"), "set user-data-dir C:\\profile")
    table.add_row("headed", "on" if args.headed else "off", "set headed on | off")
    table.add_row("quiet", "on" if args.quiet else "off", "set quiet on | off")
    table.add_row("index", "off" if getattr(args, "no_index", False) else "on", "set index on | off")
    table.add_row("sequential", "on" if getattr(args, "sequential", False) else "off", "set sequential on | off")
    table.add_row("proxy", str(getattr(args, "proxy", None) or "none"), "set proxy http://127.0.0.1:8080")
    table.add_row("dry-run", "on" if getattr(args, "dry_run", False) else "off", "set dry-run on | off")
    table.add_row("delay", f"{getattr(args, 'delay', 0.0)}s", "set delay 1.5")
    table.add_row("zip", "on" if getattr(args, "zip_output", False) else "off", "set zip on | off")
    table.add_row("skip-existing", "on" if getattr(args, "skip_existing", False) else "off", "set skip-existing on | off")
    table.add_row("smart-filter", "on" if getattr(args, "smart_filter", False) else "off", "set smart-filter on | off")
    table.add_row("user-agent", str(getattr(args, "user_agent", None) or "default"), "set user-agent Mozilla/5.0 ...")
    hdrs = getattr(args, "headers", None) or []
    table.add_row("headers", f"{len(hdrs)} set" if hdrs else "none", "set header X-Token: abc | none")

    console.print(table)


SWARMDL_ASCII_ART = [
    (r" ____                              ____  _     ", "#38bdf8"),
    (r"/ ___|_      ____ _ _ __ _ __ ___ |  _ \| |    ", "#60a5fa"),
    (r"\___ \ \ /\ / / _` | '__| '_ ` _ \| | | | |    ", "#818cf8"),
    (r" ___) \ V  V / (_| | |  | | | | | | |_| | |___ ", "#a78bfa"),
    (r"|____/ \_/\_/ \__,_|_|  |_| |_| |_|____/|_____|", "#c084fc"),
]


def _print_banner() -> None:
    console.print()
    for line, color in SWARMDL_ASCII_ART:
        console.print(f"[bold {color}]{escape(line)}[/bold {color}]")
    console.print("[dim]  Terminal Image & Video Scraper  •  Parallel Playwright Workers[/dim]\n")


async def _run_interactive(args: argparse.Namespace) -> int:
    _print_banner()
    console.print(
        Panel.fit(
            f"Saves each URL's images and videos into its own folder inside [bold]{args.output}/[/bold].\n"
            f"Bulk workers: [bold]{args.workers}[/bold]  |  Media: [bold]{args.media}[/bold]  |  "
            f"Pages: [bold]{getattr(args, 'pages', 1)}[/bold]\n\n"
            "[dim]Commands:[/dim]\n"
            "  • Paste [bold]one URL[/bold] or [bold]multiple URLs[/bold] (space/comma separated)\n"
            "  • Type [bold]bulk[/bold] to paste a multi-line list of URLs\n"
            "  • Type [bold]file <path>[/bold] to queue URLs from a text file (e.g. [dim]file urls.txt[/dim])\n"
            "  • Type [bold]retry[/bold] to re-run failed URLs from [dim]failed_urls.txt[/dim]\n"
            "  • Type [bold]config[/bold] to view all current settings\n"
            "  • Type [bold]set <option> <value>[/bold] to change any setting live (e.g. [dim]set pages 3[/dim], [dim]set convert jpg[/dim])\n"
            "  • Type [bold]save[/bold] / [bold]reset[/bold] or [bold]preset save|load|list|delete <name>[/bold] to manage presets\n"
            "  • Type [bold]web[/bold] to launch the Local Web UI dashboard ([dim]http://127.0.0.1:"
            f"{getattr(args, 'port', 8765)}[/dim])\n"
            "  • Type [bold]index[/bold], [bold]open[/bold] (gallery), [bold]open-last[/bold], [bold]list[/bold]/[bold]stats[/bold], [bold]dedupe[/bold], or [bold]zip [folder][/bold]\n"
            "  • Type [bold]q[/bold] or press [bold]Ctrl+C[/bold] to exit",
            border_style="cyan",
        )
    )

    while True:
        try:
            raw_input = Prompt.ask("\n[bold green]Enter URL(s) or command[/bold green]").strip()
        except (EOFError, KeyboardInterrupt):
            console.print("\n[dim]Goodbye![/dim]")
            return 0

        if not raw_input:
            continue

        lower = raw_input.lower()
        if lower in {"q", "quit", "exit"}:
            console.print("[dim]Goodbye![/dim]")
            return 0

        if lower in {"config", "settings", "help"}:
            _print_config(args)
            continue

        if lower == "save":
            cfg_path = save_defaults(args)
            console.print(f"[green]Saved current settings as defaults:[/green] [dim]{escape(str(cfg_path))}[/dim]")
            continue

        if lower in {"reset", "reset defaults"}:
            fresh = build_parser().parse_args([])
            for field, val in vars(fresh).items():
                if field not in {"urls", "file", "preset"}:
                    setattr(args, field, val)
            if lower == "reset defaults":
                clear_defaults()
                console.print("[green]Reset session settings and cleared saved defaults.[/green]")
            else:
                console.print("[green]Reset session settings to built-in defaults.[/green]")
            continue

        if lower == "preset" or lower.startswith("preset "):
            parts = raw_input.split(maxsplit=2)
            sub = parts[1].lower() if len(parts) >= 2 else "list"
            if sub == "list":
                names = list_presets()
                if names:
                    console.print(f"[cyan]Saved presets:[/cyan] {', '.join(f'[bold]{escape(n)}[/bold]' for n in names)}")
                else:
                    console.print("[dim]No presets saved yet. Save one with:[/dim] [bold]preset save <name>[/bold]")
            elif sub == "save" and len(parts) == 3:
                try:
                    save_preset(parts[2], args)
                    console.print(f"[green]Saved preset:[/green] [bold]{escape(parts[2].strip().lower())}[/bold]")
                except ValueError as exc:
                    console.print(f"[bold red]Error:[/bold red] {escape(str(exc))}")
            elif sub == "load" and len(parts) == 3:
                try:
                    preset_data = load_preset(parts[2])
                    apply_settings_dict(args, preset_data)
                    console.print(f"[green]Loaded preset:[/green] [bold]{escape(parts[2].strip().lower())}[/bold]")
                except KeyError as exc:
                    console.print(f"[bold red]{escape(str(exc))}[/bold red]")
            elif sub in {"delete", "del", "rm"} and len(parts) == 3:
                if delete_preset(parts[2]):
                    console.print(f"[green]Deleted preset:[/green] [bold]{escape(parts[2].strip().lower())}[/bold]")
                else:
                    console.print(f"[yellow]Preset not found:[/yellow] {escape(parts[2])}")
            elif len(parts) == 2:
                # Shorthand: `preset <name>` loads the preset directly
                try:
                    preset_data = load_preset(parts[1])
                    apply_settings_dict(args, preset_data)
                    console.print(f"[green]Loaded preset:[/green] [bold]{escape(parts[1].strip().lower())}[/bold]")
                except KeyError:
                    console.print(
                        "[yellow]Usage:[/yellow] [bold]preset list[/bold] | "
                        "[bold]preset save <name>[/bold] | [bold]preset load <name>[/bold] | "
                        "[bold]preset delete <name>[/bold]"
                    )
            else:
                console.print(
                    "[yellow]Usage:[/yellow] [bold]preset list[/bold] | "
                    "[bold]preset save <name>[/bold] | [bold]preset load <name>[/bold] | "
                    "[bold]preset delete <name>[/bold]"
                )
            continue

        if lower == "set" or lower.startswith("set "):
            parts = raw_input.split(maxsplit=2)
            if len(parts) < 3:
                console.print(
                    "[yellow]Usage:[/yellow] [bold]set <option> <value>[/bold] "
                    "(type [bold]config[/bold] to see all options)"
                )
                continue
            try:
                confirmation = apply_interactive_setting(args, parts[1], parts[2])
                console.print(f"[green]Updated:[/green] [bold]{escape(confirmation)}[/bold]")
            except ValueError as exc:
                console.print(f"[bold red]Invalid setting:[/bold red] {escape(str(exc))}")
            continue

        if lower == "bulk":
            try:
                bulk_urls = _read_bulk_interactive_urls()
            except KeyboardInterrupt:
                console.print("\n[dim]Bulk input cancelled.[/dim]")
                continue
            if not bulk_urls:
                console.print("[yellow]No URLs entered.[/yellow]")
                continue
            await scrape_bulk_urls(bulk_urls, args)
            continue

        if lower.startswith("file "):
            file_arg = raw_input[5:].strip().strip('"').strip("'")
            file_path = Path(file_arg)
            if not file_path.is_file():
                console.print(f"[bold red]File not found:[/bold red] {escape(str(file_path))}")
                continue
            file_urls = load_urls_from_file(file_path)
            if not file_urls:
                console.print(f"[yellow]No URLs found in {escape(str(file_path))}[/yellow]")
                continue
            await scrape_bulk_urls(file_urls, args)
            continue

        if lower == "retry":
            retry_urls = load_failed_urls(args.output)
            if not retry_urls:
                console.print(f"[dim]No failed URLs found in {escape(str(args.output / 'failed_urls.txt'))}.[/dim]")
                continue
            console.print(f"[cyan]Retrying {len(retry_urls)} failed URL(s)...[/cyan]")
            await scrape_bulk_urls(retry_urls, args)
            continue

        if lower == "web":
            console.print(
                f"[cyan]Starting SwarmDL Web UI on http://127.0.0.1:{getattr(args, 'port', 8765)} "
                "(press Ctrl+C to return to terminal)...[/cyan]"
            )
            run_web_ui(
                args.output,
                port=getattr(args, "port", 8765),
                open_browser=not getattr(args, "no_browser", False),
            )
            continue

        if lower in {"list", "ls", "stats"}:
            _print_gallery_stats(args.output)
            continue

        if lower == "dedupe" or lower.startswith("dedupe "):
            arg_tail = lower[6:].strip()
            if arg_tail in {"--yes", "-y", "apply"}:
                _run_dedupe_command(args.output, dry_run=False, interactive=False)
            elif arg_tail in {"--dry-run", "dry-run", "preview"}:
                _run_dedupe_command(args.output, dry_run=True, interactive=False)
            else:
                _run_dedupe_command(args.output, dry_run=getattr(args, "dry_run", False), interactive=True)
            continue

        if lower == "zip" or lower.startswith("zip "):
            target_arg = raw_input[3:].strip().strip('"').strip("'")
            if target_arg:
                candidate = args.output / target_arg
                target_folder = candidate if candidate.is_dir() else Path(target_arg)
            else:
                target_folder = _LAST_SAVED_FOLDER if (_LAST_SAVED_FOLDER and _LAST_SAVED_FOLDER.is_dir()) else None  # type: ignore[assignment]
            if not target_folder or not target_folder.is_dir():
                console.print(
                    "[yellow]No folder to zip.[/yellow] Scrape a URL first or run [bold]zip <folder_name>[/bold]."
                )
                continue
            zip_path = zip_folder(target_folder)
            console.print(
                f"[green]Created archive:[/green] [bold]{escape(str(zip_path.resolve()))}[/bold] "
                f"[dim]({_format_bytes(zip_path.stat().st_size)})[/dim]"
            )
            continue

        if lower == "index":
            index_path = build_gallery_index(args.output)
            console.print(f"[green]Rebuilt gallery index:[/green] [bold]{escape(str(index_path.resolve()))}[/bold]")
            continue

        if lower == "open":
            index_path = args.output / "index.html"
            if not index_path.is_file():
                index_path = build_gallery_index(args.output)
            try:
                open_path_in_os(index_path)
                console.print(f"[green]Opened gallery in browser:[/green] [bold]{escape(str(index_path.resolve()))}[/bold]")
            except Exception as exc:
                console.print(f"[bold red]Could not open gallery:[/bold red] {escape(str(exc))}")
            continue

        if lower in {"open-last", "open last"}:
            target_folder = _LAST_SAVED_FOLDER if (_LAST_SAVED_FOLDER and _LAST_SAVED_FOLDER.is_dir()) else args.output
            if not target_folder.exists():
                console.print(f"[yellow]Folder does not exist yet:[/yellow] {escape(str(target_folder))}")
                continue
            try:
                open_path_in_os(target_folder)
                console.print(f"[green]Opened folder:[/green] [bold]{escape(str(target_folder.resolve()))}[/bold]")
            except Exception as exc:
                console.print(f"[bold red]Could not open folder:[/bold red] {escape(str(exc))}")
            continue

        if lower.startswith("workers "):
            val = raw_input[8:].strip()
            try:
                confirmation = apply_interactive_setting(args, "workers", val)
                console.print(f"[green]Updated:[/green] [bold]{escape(confirmation)}[/bold]")
            except ValueError as exc:
                console.print(f"[bold red]Invalid worker count:[/bold red] {escape(str(exc))}")
            continue

        tokens = parse_urls_from_text(raw_input)
        if len(tokens) > 1:
            await scrape_bulk_urls(tokens, args)
        else:
            await scrape_single_url(tokens[0], args)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    defaults_ns = parser.parse_args([])
    args = parser.parse_args(argv)

    # Apply saved defaults, then optional named preset (preserving explicit CLI flags)
    saved_defaults = load_defaults()
    if saved_defaults:
        apply_settings_dict(args, saved_defaults, only_unset_vs=defaults_ns)

    if args.preset:
        try:
            preset_data = load_preset(args.preset)
            apply_settings_dict(args, preset_data, only_unset_vs=defaults_ns)
        except KeyError as exc:
            console.print(f"[bold red]{escape(str(exc))}[/bold red]")
            return 1

    if getattr(args, "stats", False):
        _print_gallery_stats(args.output)
        return 0

    if getattr(args, "dedupe", False):
        _run_dedupe_command(args.output, dry_run=getattr(args, "dry_run", False), interactive=False)
        return 0

    if getattr(args, "web", False):
        return run_web_ui(
            args.output,
            port=getattr(args, "port", 8765),
            open_browser=not getattr(args, "no_browser", False),
        )

    collected_urls: list[str] = []
    if getattr(args, "retry_failed", False):
        retry_urls = load_failed_urls(args.output)
        if not retry_urls:
            console.print(f"[yellow]No failed URLs found in {escape(str(args.output / 'failed_urls.txt'))}.[/yellow]")
            return 0
        collected_urls.extend(retry_urls)

    if args.file:
        if not args.file.is_file():
            console.print(f"[bold red]URL file not found:[/bold red] {escape(str(args.file))}")
            return 1
        collected_urls.extend(load_urls_from_file(args.file))

    if args.urls:
        for entry in args.urls:
            collected_urls.extend(parse_urls_from_text(entry))

    try:
        if collected_urls:
            if len(collected_urls) == 1:
                return asyncio.run(scrape_single_url(collected_urls[0], args))
            return asyncio.run(scrape_bulk_urls(collected_urls, args))
        return asyncio.run(_run_interactive(args))
    except KeyboardInterrupt:
        console.print("\n[dim]Interrupted. Exiting.[/dim]")
        return 130


if __name__ == "__main__":
    sys.exit(main())
