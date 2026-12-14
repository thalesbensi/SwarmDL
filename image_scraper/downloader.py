"""Async media downloader for images, direct videos, and HLS/DASH/yt-dlp streams."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

import httpx

from .utils import (
    build_unique_filepath,
    convert_image_bytes,
    decode_data_uri,
    detect_image_extension,
    detect_video_extension,
    find_ffmpeg_path,
    get_image_dimensions,
    is_stream_url,
    smart_filter_image_reason,
)


@dataclass
class DownloadEvent:
    completed: int
    total: int
    url: str
    status: str  # "saved" | "duplicate" | "skipped" | "failed"
    media_kind: str = "image"  # "image" | "video"
    filename: str | None = None
    size_bytes: int | None = None
    reason: str | None = None


@dataclass
class DownloadSummary:
    output_dir: Path
    total_found: int = 0
    saved: int = 0
    saved_images: int = 0
    saved_videos: int = 0
    total_bytes_saved: int = 0
    skipped_duplicate: int = 0
    skipped_invalid: int = 0
    skipped_small: int = 0
    skipped_filtered: int = 0
    failed: int = 0
    saved_files: list[Path] = field(default_factory=list)


def has_ytdlp_extractor(url: str) -> bool:
    """Return True if yt-dlp has a dedicated (non-generic) extractor for this URL."""
    try:
        from yt_dlp.extractor import list_extractor_classes

        for ie in list_extractor_classes():
            if getattr(ie, "IE_NAME", "") == "generic":
                continue
            if ie.suitable(url):
                return True
    except Exception:
        return False
    return False


def _download_with_ytdlp_sync(
    url: str,
    output_dir: Path,
    *,
    referer: str,
    user_agent: str,
    cookies_file: Path | None = None,
    proxy: str | None = None,
    extra_headers: dict[str, str] | None = None,
) -> list[Path]:
    """Download a video or HLS/DASH stream using yt-dlp and return newly created file paths."""
    import yt_dlp

    before = {p.resolve() for p in output_dir.iterdir() if p.is_file()}
    ffmpeg_path = find_ffmpeg_path()

    ydl_opts: dict[str, object] = {
        "outtmpl": str(output_dir / "%(title).80s_%(id)s.%(ext)s"),
        "format": "bestvideo+bestaudio/best" if ffmpeg_path else "best",
        "merge_output_format": "mp4",
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "noplaylist": True,
        "http_headers": {
            "User-Agent": user_agent,
            "Referer": referer,
            **(extra_headers or {}),
        },
        "restrictfilenames": True,
    }
    if ffmpeg_path:
        ydl_opts["ffmpeg_location"] = ffmpeg_path
    if cookies_file is not None:
        ydl_opts["cookiefile"] = str(cookies_file)
    if proxy:
        ydl_opts["proxy"] = proxy

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        ydl.download([url])

    after = [p for p in output_dir.iterdir() if p.is_file() and p.resolve() not in before]
    return after


async def download_media(
    image_urls: list[str],
    output_dir: Path,
    *,
    video_urls: list[str] | None = None,
    ytdlp_urls: list[str] | None = None,
    referer: str,
    user_agent: str,
    cookies: dict[str, str] | None = None,
    cookies_file: Path | None = None,
    concurrency: int = 8,
    min_bytes: int = 0,
    min_width: int = 0,
    min_height: int = 0,
    allowed_formats: set[str] | None = None,
    convert_to: str | None = None,
    sequential: bool = False,
    smart_filter: bool = False,
    proxy: str | None = None,
    extra_headers: dict[str, str] | None = None,
    delay_seconds: float = 0.0,
    timeout_seconds: float = 30.0,
    progress_callback: Callable[[DownloadEvent], None] | None = None,
) -> DownloadSummary:
    """Download images, direct video files, and stream/yt-dlp videos into output_dir."""
    output_dir.mkdir(parents=True, exist_ok=True)
    vids = list(video_urls or [])
    yt_urls = list(ytdlp_urls or [])

    work_items: list[tuple[str, str]] = (
        [(u, "image") for u in image_urls]
        + [(u, "stream" if is_stream_url(u) else "video") for u in vids]
        + [(u, "ytdlp") for u in yt_urls]
    )

    summary = DownloadSummary(output_dir=output_dir, total_found=len(work_items))
    if not work_items:
        return summary

    seen_hashes: set[str] = set()
    hash_lock = asyncio.Lock()
    semaphore = asyncio.Semaphore(max(1, concurrency))
    completed = 0
    seq_counter = 0

    headers = {
        "User-Agent": user_agent,
        "Referer": referer,
        "Accept": "*/*",
        **(extra_headers or {}),
    }

    async with httpx.AsyncClient(
        headers=headers,
        cookies=cookies or {},
        follow_redirects=True,
        timeout=httpx.Timeout(timeout_seconds),
        proxy=proxy or None,
        verify=False,
    ) as client:

        async def _save_image_bytes(
            index: int,
            url: str,
            data: bytes,
            ext: str,
        ) -> tuple[str, str | None, int | None, str | None]:
            nonlocal seq_counter
            size_bytes = len(data)
            if smart_filter:
                junk_reason = smart_filter_image_reason(url, ext, data)
                if junk_reason:
                    summary.skipped_filtered += 1
                    return "skipped", None, size_bytes, junk_reason

            if allowed_formats and ext.lower() not in allowed_formats:
                summary.skipped_filtered += 1
                return "skipped", None, size_bytes, f"format {ext} excluded"

            if min_bytes > 0 and size_bytes < min_bytes:
                summary.skipped_small += 1
                return "skipped", None, size_bytes, f"below min size ({size_bytes} B < {min_bytes} B)"

            if min_width > 0 or min_height > 0:
                dims = get_image_dimensions(data, ext)
                if dims is not None:
                    width, height = dims
                    if width < min_width or height < min_height:
                        summary.skipped_filtered += 1
                        return (
                            "skipped",
                            None,
                            size_bytes,
                            f"below min dimensions ({width}x{height} < {min_width}x{min_height})",
                        )

            digest = hashlib.sha256(data).hexdigest()
            async with hash_lock:
                if digest in seen_hashes:
                    summary.skipped_duplicate += 1
                    return "duplicate", None, size_bytes, "duplicate content"
                seen_hashes.add(digest)
                out_data, out_ext = (
                    convert_image_bytes(data, ext, convert_to) if convert_to else (data, ext)
                )
                out_size = len(out_data)
                if sequential:
                    seq_counter += 1
                    file_index = seq_counter
                else:
                    file_index = index
                filepath = build_unique_filepath(
                    output_dir, url, out_ext, file_index, sequential=sequential
                )
                filepath.write_bytes(out_data)
                summary.saved += 1
                summary.saved_images += 1
                summary.total_bytes_saved += out_size
                summary.saved_files.append(filepath)
                return "saved", filepath.name, out_size, None

        async def fetch_image(index: int, url: str) -> DownloadEvent:
            nonlocal completed
            status_label = "failed"
            filename: str | None = None
            size_bytes: int | None = None
            reason: str | None = None

            try:
                async with semaphore:
                    if url.startswith("data:"):
                        decoded = decode_data_uri(url)
                        if not decoded:
                            summary.skipped_invalid += 1
                            status_label = "skipped"
                            reason = "invalid inline data URI"
                        else:
                            data, ext = decoded
                            status_label, filename, size_bytes, reason = await _save_image_bytes(
                                index, url, data, ext
                            )
                    else:
                        if delay_seconds > 0:
                            await asyncio.sleep(delay_seconds)
                        response = await client.get(url)
                        if response.status_code >= 400:
                            summary.failed += 1
                            status_label = "failed"
                            reason = f"HTTP {response.status_code}"
                        else:
                            data = response.content
                            ext = detect_image_extension(
                                response.headers.get("content-type"),
                                str(response.url),
                                data,
                            )
                            if not ext:
                                summary.skipped_invalid += 1
                                status_label = "skipped"
                                ctype = (response.headers.get("content-type") or "unknown").split(";")[0]
                                reason = f"non-image ({ctype})"
                            else:
                                status_label, filename, size_bytes, reason = await _save_image_bytes(
                                    index, str(response.url), data, ext
                                )
            except Exception as exc:
                summary.failed += 1
                status_label = "failed"
                reason = type(exc).__name__

            completed += 1
            return DownloadEvent(
                completed=completed,
                total=len(work_items),
                url=url,
                status=status_label,
                media_kind="image",
                filename=filename,
                size_bytes=size_bytes,
                reason=reason,
            )

        async def fetch_direct_video(index: int, url: str) -> DownloadEvent:
            nonlocal completed, seq_counter
            status_label = "failed"
            filename: str | None = None
            size_bytes: int | None = None
            reason: str | None = None
            temp_path = output_dir / f".tmp_video_{index}.part"

            try:
                async with semaphore:
                    if delay_seconds > 0:
                        await asyncio.sleep(delay_seconds)
                    async with client.stream("GET", url) as response:
                        if response.status_code >= 400:
                            summary.failed += 1
                            status_label = "failed"
                            reason = f"HTTP {response.status_code}"
                        else:
                            ctype = response.headers.get("content-type")
                            if is_stream_url(str(response.url), ctype):
                                # Redirected to an HLS/DASH playlist — hand off to yt-dlp
                                return await fetch_via_ytdlp(url)

                            hasher = hashlib.sha256()
                            first_chunk = b""
                            total_len = 0

                            with temp_path.open("wb") as fh:
                                async for chunk in response.aiter_bytes(chunk_size=65536):
                                    if not first_chunk:
                                        first_chunk = chunk[:512]
                                    hasher.update(chunk)
                                    fh.write(chunk)
                                    total_len += len(chunk)

                            ext = detect_video_extension(ctype, str(response.url), first_chunk)
                            if not ext or total_len == 0:
                                temp_path.unlink(missing_ok=True)
                                summary.skipped_invalid += 1
                                status_label = "skipped"
                                short_ct = (ctype or "unknown").split(";")[0]
                                reason = f"non-video ({short_ct})"
                            elif allowed_formats and ext.lower() not in allowed_formats:
                                temp_path.unlink(missing_ok=True)
                                summary.skipped_filtered += 1
                                status_label = "skipped"
                                reason = f"format {ext} excluded"
                            elif min_bytes > 0 and total_len < min_bytes:
                                temp_path.unlink(missing_ok=True)
                                summary.skipped_small += 1
                                status_label = "skipped"
                                reason = f"below min size ({total_len} B < {min_bytes} B)"
                            else:
                                size_bytes = total_len
                                digest = hasher.hexdigest()
                                async with hash_lock:
                                    if digest in seen_hashes:
                                        temp_path.unlink(missing_ok=True)
                                        summary.skipped_duplicate += 1
                                        status_label = "duplicate"
                                        reason = "duplicate content"
                                    else:
                                        seen_hashes.add(digest)
                                        if sequential:
                                            seq_counter += 1
                                            file_index = seq_counter
                                        else:
                                            file_index = index
                                        filepath = build_unique_filepath(
                                            output_dir,
                                            str(response.url),
                                            ext,
                                            file_index,
                                            sequential=sequential,
                                        )
                                        temp_path.replace(filepath)
                                        filename = filepath.name
                                        summary.saved += 1
                                        summary.saved_videos += 1
                                        summary.total_bytes_saved += size_bytes
                                        summary.saved_files.append(filepath)
                                        status_label = "saved"
            except Exception as exc:
                temp_path.unlink(missing_ok=True)
                summary.failed += 1
                status_label = "failed"
                reason = type(exc).__name__

            completed += 1
            return DownloadEvent(
                completed=completed,
                total=len(work_items),
                url=url,
                status=status_label,
                media_kind="video",
                filename=filename,
                size_bytes=size_bytes,
                reason=reason,
            )

        async def fetch_via_ytdlp(url: str) -> DownloadEvent:
            nonlocal completed
            status_label = "failed"
            filename: str | None = None
            size_bytes: int | None = None
            reason: str | None = None

            try:
                async with semaphore:
                    created = await asyncio.to_thread(
                        _download_with_ytdlp_sync,
                        url,
                        output_dir,
                        referer=referer,
                        user_agent=user_agent,
                        cookies_file=cookies_file,
                        proxy=proxy,
                        extra_headers=extra_headers,
                    )
                if created:
                    total_created_size = sum(p.stat().st_size for p in created)
                    async with hash_lock:
                        for p in created:
                            summary.saved += 1
                            summary.saved_videos += 1
                            summary.saved_files.append(p)
                        summary.total_bytes_saved += total_created_size
                    filename = ", ".join(p.name for p in created)
                    size_bytes = total_created_size
                    status_label = "saved"
                else:
                    summary.failed += 1
                    status_label = "failed"
                    reason = "yt-dlp produced no file"
            except Exception as exc:
                summary.failed += 1
                status_label = "failed"
                reason = f"yt-dlp: {type(exc).__name__}"

            completed += 1
            return DownloadEvent(
                completed=completed,
                total=len(work_items),
                url=url,
                status=status_label,
                media_kind="video",
                filename=filename,
                size_bytes=size_bytes,
                reason=reason,
            )

        async def run_item(index: int, url: str, kind: str) -> None:
            if kind == "image":
                event = await fetch_image(index, url)
            elif kind == "video":
                event = await fetch_direct_video(index, url)
            else:
                event = await fetch_via_ytdlp(url)

            if progress_callback:
                progress_callback(event)

        tasks = [
            asyncio.create_task(run_item(idx, item_url, item_kind))
            for idx, (item_url, item_kind) in enumerate(work_items, start=1)
        ]
        await asyncio.gather(*tasks)

    return summary


# Backwards-compatible alias
download_images = download_media
