"""Interactive terminal CLI for the image & video scraper (single + bulk queue)."""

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
    TaskID,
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
from .gallery_index import build_gallery_index, update_manifest
from .queue_runner import (
    JobResult,
    format_source_breakdown,
    load_urls_from_file,
    parse_urls_from_text,
    prepare_url_queue,
    run_bulk_queue,
)
from .utils import normalize_url, parse_allowed_formats, url_to_folder_name

console = Console()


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
        "--convert",
        choices=["jpg", "png", "webp"],
        default=None,
        help="Automatically convert downloaded raster images to jpg, png, or webp.",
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
                max_pages=max(1, getattr(args, "pages", 1)),
                headed=args.headed,
                cookies_file=getattr(args, "cookies", None),
                user_data_dir=getattr(args, "user_data_dir", None),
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

    breakdown_text = format_source_breakdown(
        extraction.source_counts,
        media_mode=media_mode,
        ytdlp_count=len(ytdlp_urls),
    )
    breakdown = f" ({breakdown_text})" if breakdown_text else ""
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
            progress_callback=on_progress,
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
            results = await run_bulk_queue(
                valid_urls,
                args.output,
                workers=worker_count,
                media_mode=media_mode,
                scroll_passes=max(0, args.scrolls),
                max_pages=max(1, getattr(args, "pages", 1)),
                concurrency=args.concurrency,
                min_bytes=args.min_bytes,
                min_width=max(0, getattr(args, "min_width", 0)),
                min_height=max(0, getattr(args, "min_height", 0)),
                allowed_formats=parse_allowed_formats(getattr(args, "formats", "")),
                convert_to=getattr(args, "convert", None),
                timeout_ms=max(5, args.timeout) * 1000,
                headed=args.headed,
                cookies_file=getattr(args, "cookies", None),
                user_data_dir=getattr(args, "user_data_dir", None),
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

    _print_bulk_summary(results, args.output)
    return 0 if all(r.status != "failed" for r in results) else 1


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


async def _run_interactive(args: argparse.Namespace) -> int:
    console.print(
        Panel.fit(
            "[bold cyan]SwarmDL[/bold cyan] [dim]— Image & Video Scraper[/dim]\n"
            f"Saves each URL's images and videos into its own folder inside [bold]{args.output}/[/bold].\n"
            f"Bulk workers: [bold]{args.workers}[/bold]  |  Media mode: [bold]{args.media}[/bold]\n\n"
            "[dim]Commands:[/dim]\n"
            "  • Paste [bold]one URL[/bold] or [bold]multiple URLs[/bold] (space/comma separated)\n"
            "  • Type [bold]bulk[/bold] to paste a multi-line list of URLs\n"
            "  • Type [bold]file <path>[/bold] to queue URLs from a text file (e.g. [dim]file urls.txt[/dim])\n"
            "  • Type [bold]workers <n>[/bold] to change concurrent worker count\n"
            "  • Type [bold]index[/bold] to rebuild the offline HTML gallery viewer\n"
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

        if lower == "index":
            index_path = build_gallery_index(args.output)
            console.print(f"[green]Rebuilt gallery index:[/green] [bold]{escape(str(index_path.resolve()))}[/bold]")
            continue

        if lower.startswith("workers "):
            val = raw_input[8:].strip()
            try:
                new_workers = int(val)
                if new_workers < 1:
                    raise ValueError
                args.workers = new_workers
                console.print(f"[green]Updated bulk workers to [bold]{args.workers}[/bold].[/green]")
            except ValueError:
                console.print("[bold red]Invalid worker count.[/bold red] Example: [bold]workers 4[/bold]")
            continue

        tokens = parse_urls_from_text(raw_input)
        if len(tokens) > 1:
            await scrape_bulk_urls(tokens, args)
        else:
            await scrape_single_url(tokens[0], args)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    collected_urls: list[str] = []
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
