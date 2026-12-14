"""Interactive terminal CLI for the image & video scraper."""

from __future__ import annotations

import argparse
import asyncio
import sys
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
    TaskProgressColumn,
    TextColumn,
    TimeElapsedColumn,
)
from rich.prompt import Prompt
from rich.table import Table

from .downloader import (
    DownloadEvent,
    DownloadSummary,
    download_media,
    has_ytdlp_extractor,
)
from .extractor import extract_media_from_url
from .utils import normalize_url, url_to_folder_name

console = Console()


def _timestamp() -> str:
    return datetime.now().strftime("%H:%M:%S")


def _format_bytes(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.2f} MB"


def _short_url(url: str, max_len: int = 72) -> str:
    if url.startswith("data:"):
        header = url.split(",", 1)[0]
        return f"{header},<inline>"
    if len(url) <= max_len:
        return url
    return f"{url[: max_len - 3]}..."


def _log(target_console: Console, level: str, style: str, message: str) -> None:
    target_console.print(f"[dim][{_timestamp()}][/dim] [{style}][{level:<5}][/{style}] {message}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="scraper",
        description="Terminal-based image & video scraper that saves media per URL into gallerie/.",
    )
    parser.add_argument(
        "url",
        nargs="?",
        help="URL to scrape. If omitted, starts interactive mode and prompts for URLs.",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=Path("gallerie"),
        help="Base output directory (default: gallerie).",
    )
    parser.add_argument(
        "--media",
        choices=["all", "images", "videos"],
        default="all",
        help="Which media types to download: all, images, or videos (default: all).",
    )
    parser.add_argument(
        "--scrolls",
        type=int,
        default=5,
        help="Number of auto-scroll passes to trigger lazy-loaded media (default: 5).",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=8,
        help="Maximum concurrent downloads (default: 8).",
    )
    parser.add_argument(
        "--min-bytes",
        type=int,
        default=0,
        help="Skip files smaller than this size in bytes (default: 0).",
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
        "-q",
        "--quiet",
        action="store_true",
        help="Hide per-file log lines and only show the progress bar and summary.",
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
    if summary.skipped_invalid:
        table.add_row("Invalid Skipped", str(summary.skipped_invalid))
    if summary.failed:
        table.add_row("Failed", f"[yellow]{summary.failed}[/yellow]")

    console.print()
    console.print(Panel(table, border_style="green" if summary.saved > 0 else "yellow"))


async def scrape_single_url(raw_url: str, args: argparse.Namespace) -> int:
    try:
        url = normalize_url(raw_url)
    except ValueError as exc:
        console.print(f"[bold red]Invalid URL:[/bold red] {exc}")
        return 1

    folder_name = url_to_folder_name(url)
    dest_dir = args.output / folder_name
    _log(console, "INFO", "bold cyan", f"Target folder: [bold]{escape(str(dest_dir))}[/bold]")

    try:
        with console.status("[bold cyan]Starting browser...", spinner="dots") as status:

            def on_status(msg: str) -> None:
                status.update(f"[bold cyan]{escape(msg)}")
                if not args.quiet:
                    _log(status.console, "INFO", "cyan", escape(msg))

            extraction = await extract_media_from_url(
                url,
                scroll_passes=max(0, args.scrolls),
                timeout_ms=max(5, args.timeout) * 1000,
                headed=args.headed,
                status_callback=on_status,
            )
    except Exception as exc:
        err_text = str(exc)
        _log(console, "ERROR", "bold red", f"Failed to load page: {escape(err_text)}")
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

    label_map = {
        "img": "<img>",
        "picture": "<picture>",
        "css": "CSS background",
        "meta": "meta tag",
        "video": "<video>",
        "stream": "stream",
    }
    allowed_sources = set()
    if media_mode in {"all", "images"}:
        allowed_sources.update({"img", "picture", "css", "meta"})
    if media_mode in {"all", "videos"}:
        allowed_sources.update({"video", "stream"})

    breakdown_parts = [
        f"{count} {label_map.get(src, src)}"
        for src, count in extraction.source_counts.items()
        if count > 0 and src in allowed_sources
    ]
    if ytdlp_urls:
        breakdown_parts.append(f"{len(ytdlp_urls)} yt-dlp platform video")
    breakdown = f" ({', '.join(breakdown_parts)})" if breakdown_parts else ""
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
            concurrency=args.concurrency,
            min_bytes=args.min_bytes,
            progress_callback=on_progress,
        )

    _print_summary(extraction.page_url, summary)
    return 0


async def _run_interactive(args: argparse.Namespace) -> int:
    console.print(
        Panel.fit(
            "[bold cyan]Image & Video Scraper[/bold cyan]\n"
            f"Saves each URL's images and videos into its own folder inside [bold]{args.output}/[/bold].\n"
            "Type [bold]q[/bold] or press [bold]Ctrl+C[/bold] to exit.",
            border_style="cyan",
        )
    )

    while True:
        try:
            raw_url = Prompt.ask("\n[bold green]Enter URL to scrape[/bold green]").strip()
        except (EOFError, KeyboardInterrupt):
            console.print("\n[dim]Goodbye![/dim]")
            return 0

        if not raw_url:
            continue
        if raw_url.lower() in {"q", "quit", "exit"}:
            console.print("[dim]Goodbye![/dim]")
            return 0

        await scrape_single_url(raw_url, args)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.url:
            return asyncio.run(scrape_single_url(args.url, args))
        return asyncio.run(_run_interactive(args))
    except KeyboardInterrupt:
        console.print("\n[dim]Interrupted. Exiting.[/dim]")
        return 130


if __name__ == "__main__":
    sys.exit(main())
