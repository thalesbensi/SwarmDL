"""Bulk URL queue runner with concurrent Playwright workers."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from playwright.async_api import async_playwright

from .downloader import (
    DownloadEvent,
    DownloadSummary,
    download_media,
    has_ytdlp_extractor,
)
from .extractor import extract_media_from_url
from .utils import normalize_url, parse_playwright_proxy, url_to_folder_name


@dataclass
class JobResult:
    index: int
    url: str
    status: str  # "ok" | "no_media" | "dry_run" | "failed"
    output_dir: Path | None = None
    summary: DownloadSummary | None = None
    error: str | None = None
    discovered_images: int = 0
    discovered_videos: int = 0


def parse_urls_from_text(text: str) -> list[str]:
    """Extract raw URL tokens from multi-line, space-, or comma-separated text.

    Lines starting with '#' are treated as comments and ignored.
    """
    urls: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        for token in re.split(r"[\s,]+", stripped):
            token = token.strip()
            if token and not token.startswith("#"):
                urls.append(token)
    return urls


def load_urls_from_file(path: Path) -> list[str]:
    """Load URLs from a text file (one or more per line, '#' comments ignored)."""
    content = path.read_text(encoding="utf-8")
    return parse_urls_from_text(content)


def save_failed_urls(base_dir: Path, failed_urls: list[str]) -> Path | None:
    """Save failed URLs to base_dir/failed_urls.txt, or remove it if none failed."""
    failed_path = base_dir / "failed_urls.txt"
    unique_failed = list(dict.fromkeys(u.strip() for u in failed_urls if u.strip()))
    if not unique_failed:
        failed_path.unlink(missing_ok=True)
        return None
    base_dir.mkdir(parents=True, exist_ok=True)
    header = "# Failed URLs from last SwarmDL run — retry with: swarmdl --retry-failed\n"
    failed_path.write_text(header + "\n".join(unique_failed) + "\n", encoding="utf-8")
    return failed_path


def load_failed_urls(base_dir: Path) -> list[str]:
    """Load failed URLs from base_dir/failed_urls.txt if it exists."""
    failed_path = base_dir / "failed_urls.txt"
    if not failed_path.is_file():
        return []
    return load_urls_from_file(failed_path)


def prepare_url_queue(raw_urls: list[str]) -> tuple[list[str], list[tuple[str, str]]]:
    """Normalize and deduplicate raw URLs, returning (valid_urls, invalid_entries)."""
    valid: list[str] = []
    seen: set[str] = set()
    invalid: list[tuple[str, str]] = []

    for raw in raw_urls:
        try:
            normalized = normalize_url(raw)
        except ValueError as exc:
            invalid.append((raw, str(exc)))
            continue
        if normalized not in seen:
            seen.add(normalized)
            valid.append(normalized)

    return valid, invalid


def format_source_breakdown(
    source_counts: dict[str, int],
    *,
    media_mode: str,
    ytdlp_count: int = 0,
) -> str:
    """Format a human-readable media source breakdown string."""
    label_map = {
        "img": "<img>",
        "picture": "<picture>",
        "css": "CSS background",
        "meta": "meta tag",
        "video": "<video>",
        "stream": "stream",
    }
    allowed_sources: set[str] = set()
    if media_mode in {"all", "images"}:
        allowed_sources.update({"img", "picture", "css", "meta"})
    if media_mode in {"all", "videos"}:
        allowed_sources.update({"video", "stream"})

    parts = [
        f"{count} {label_map.get(src, src)}"
        for src, count in source_counts.items()
        if count > 0 and src in allowed_sources
    ]
    if ytdlp_count > 0:
        parts.append(f"{ytdlp_count} yt-dlp platform video")
    return ", ".join(parts)


async def run_bulk_queue(
    urls: list[str],
    output_dir: Path,
    *,
    workers: int = 3,
    media_mode: str = "all",
    scroll_passes: int | str = 5,
    max_pages: int = 1,
    concurrency: int = 8,
    min_bytes: int = 0,
    min_width: int = 0,
    min_height: int = 0,
    allowed_formats: set[str] | None = None,
    convert_to: str | None = None,
    sequential: bool = False,
    smart_filter: bool = False,
    timeout_ms: int = 30_000,
    headed: bool = False,
    cookies_file: Path | None = None,
    user_data_dir: Path | None = None,
    proxy: str | None = None,
    user_agent: str | None = None,
    extra_headers: dict[str, str] | None = None,
    dry_run: bool = False,
    delay_seconds: float = 0.0,
    on_worker_start: Callable[[int, int, str], None] | None = None,
    on_worker_status: Callable[[int, str, str], None] | None = None,
    on_job_found: Callable[[int, str, int, str], None] | None = None,
    on_job_progress: Callable[[int, str, DownloadEvent], None] | None = None,
    on_job_done: Callable[[int, JobResult], None] | None = None,
) -> list[JobResult]:
    """Process a queue of URLs concurrently using a shared Playwright browser and N workers."""
    if not urls:
        return []

    worker_count = max(1, min(workers, len(urls)))
    queue: asyncio.Queue[tuple[int, str]] = asyncio.Queue()
    for idx, url in enumerate(urls, start=1):
        queue.put_nowait((idx, url))

    results: dict[int, JobResult] = {}

    async with async_playwright() as p:
        pw_proxy = parse_playwright_proxy(proxy) if proxy else None
        shared_browser = None
        shared_persistent_ctx = None
        if user_data_dir is not None:
            launch_kwargs: dict[str, object] = {
                "headless": not headed,
                "viewport": {"width": 1440, "height": 900},
                "ignore_https_errors": True,
                "proxy": pw_proxy,
            }
            if user_agent:
                launch_kwargs["user_agent"] = user_agent
            if extra_headers:
                launch_kwargs["extra_http_headers"] = extra_headers
            shared_persistent_ctx = await p.chromium.launch_persistent_context(
                str(user_data_dir),
                **launch_kwargs,  # type: ignore[arg-type]
            )
        else:
            shared_browser = await p.chromium.launch(headless=not headed, proxy=pw_proxy)  # type: ignore[arg-type]

        try:

            async def worker_loop(worker_id: int) -> None:
                jobs_handled = 0
                while True:
                    try:
                        job_index, url = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    if jobs_handled > 0 and delay_seconds > 0:
                        await asyncio.sleep(delay_seconds)
                    jobs_handled += 1

                    dest_dir = output_dir / url_to_folder_name(url)
                    if on_worker_start:
                        on_worker_start(worker_id, job_index, url)

                    try:
                        extraction = await extract_media_from_url(
                            url,
                            scroll_passes=scroll_passes if isinstance(scroll_passes, str) else max(0, scroll_passes),
                            timeout_ms=timeout_ms,
                            max_pages=max(1, max_pages),
                            page_delay_seconds=max(0.0, delay_seconds),
                            headed=headed,
                            browser=shared_browser,
                            persistent_context=shared_persistent_ctx,
                            cookies_file=cookies_file,
                            user_agent=user_agent,
                            extra_headers=extra_headers,
                            smart_filter=smart_filter,
                            status_callback=(
                                (lambda msg, _wid=worker_id, _u=url: on_worker_status(_wid, _u, msg))
                                if on_worker_status
                                else None
                            ),
                        )

                        image_urls = extraction.image_urls if media_mode in {"all", "images"} else []
                        video_urls = extraction.video_urls if media_mode in {"all", "videos"} else []
                        ytdlp_urls: list[str] = []
                        if media_mode in {"all", "videos"} and not video_urls and has_ytdlp_extractor(extraction.page_url):
                            ytdlp_urls.append(extraction.page_url)

                        total_media = len(image_urls) + len(video_urls) + len(ytdlp_urls)
                        if total_media == 0:
                            job_result = JobResult(
                                index=job_index,
                                url=extraction.page_url,
                                status="no_media",
                                output_dir=dest_dir,
                            )
                        else:
                            breakdown = format_source_breakdown(
                                extraction.source_counts,
                                media_mode=media_mode,
                                ytdlp_count=len(ytdlp_urls),
                            )
                            if on_job_found:
                                on_job_found(worker_id, extraction.page_url, total_media, breakdown)

                            if dry_run:
                                job_result = JobResult(
                                    index=job_index,
                                    url=extraction.page_url,
                                    status="dry_run",
                                    output_dir=dest_dir,
                                    discovered_images=len(image_urls),
                                    discovered_videos=len(video_urls) + len(ytdlp_urls),
                                )
                            else:
                                summary = await download_media(
                                    image_urls,
                                    dest_dir,
                                    video_urls=video_urls,
                                    ytdlp_urls=ytdlp_urls,
                                    referer=extraction.page_url,
                                    user_agent=extraction.user_agent,
                                    cookies=extraction.cookies,
                                    cookies_file=cookies_file,
                                    concurrency=concurrency,
                                    min_bytes=min_bytes,
                                    min_width=min_width,
                                    min_height=min_height,
                                    allowed_formats=allowed_formats,
                                    convert_to=convert_to,
                                    sequential=sequential,
                                    smart_filter=smart_filter,
                                    proxy=proxy,
                                    extra_headers=extra_headers,
                                    delay_seconds=max(0.0, delay_seconds),
                                    progress_callback=(
                                        (lambda ev, _wid=worker_id, _u=extraction.page_url: on_job_progress(_wid, _u, ev))
                                        if on_job_progress
                                        else None
                                    ),
                                )
                                job_result = JobResult(
                                    index=job_index,
                                    url=extraction.page_url,
                                    status="ok",
                                    output_dir=dest_dir,
                                    summary=summary,
                                )
                    except Exception as exc:
                        job_result = JobResult(
                            index=job_index,
                            url=url,
                            status="failed",
                            output_dir=dest_dir,
                            error=str(exc),
                        )
                    finally:
                        queue.task_done()

                    results[job_index] = job_result
                    if on_job_done:
                        on_job_done(worker_id, job_result)

            worker_tasks = [
                asyncio.create_task(worker_loop(wid))
                for wid in range(1, worker_count + 1)
            ]
            await asyncio.gather(*worker_tasks)
        finally:
            if shared_persistent_ctx is not None:
                await shared_persistent_ctx.close()
            if shared_browser is not None:
                await shared_browser.close()

    return [results[i] for i in sorted(results)]
