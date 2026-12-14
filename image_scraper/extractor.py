"""Playwright-based media extractor for static and JavaScript-heavy pages."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable
from urllib.parse import unquote, urljoin, urlparse

from playwright.async_api import Browser, BrowserContext, Response, async_playwright
from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from .utils import (
    KNOWN_VIDEO_EXTS,
    VIDEO_CONTENT_TYPE_TO_EXT,
    is_stream_url,
    load_netscape_cookies,
    parse_playwright_proxy,
    pick_best_srcset_url,
)

EXTRACT_MEDIA_JS = r"""
(smartFilter) => {
  const results = [];
  const isUiChrome = (el) => {
    if (!smartFilter || !el || typeof el.closest !== "function") return false;
    return Boolean(
      el.closest('nav, header, footer, aside, [role="banner"], [role="navigation"], [role="complementary"]')
    );
  };
  const push = (val, kind, source) => {
    if (typeof val === "string") {
      const trimmed = val.trim();
      if (trimmed) results.push({ type: "url", value: trimmed, kind, source });
    }
  };

  // 1. <img> elements (rendered src, srcset, and common lazy-loading attributes)
  for (const img of document.querySelectorAll("img")) {
    if (isUiChrome(img)) continue;
    push(img.currentSrc, "image", "img");
    push(img.getAttribute("src"), "image", "img");
    for (const attr of ["data-src", "data-original", "data-lazy-src", "data-url", "data-image"]) {
      push(img.getAttribute(attr), "image", "img");
    }
    for (const srcsetAttr of ["srcset", "data-srcset", "data-lazy-srcset"]) {
      const srcset = img.getAttribute(srcsetAttr);
      if (srcset) {
        results.push({ type: "srcset", value: srcset, kind: "image", source: "img" });
      }
    }
  }

  // 2. <picture><source> elements
  for (const source of document.querySelectorAll("picture source")) {
    if (isUiChrome(source)) continue;
    for (const srcsetAttr of ["srcset", "data-srcset"]) {
      const srcset = source.getAttribute(srcsetAttr);
      if (srcset) {
        results.push({ type: "srcset", value: srcset, kind: "image", source: "picture" });
      }
    }
  }

  // 3. CSS background-image: url(...)
  const urlRegex = /url\(\s*(['"]?)(.*?)\1\s*\)/gi;
  for (const el of document.querySelectorAll("*")) {
    if (isUiChrome(el)) continue;
    const bg = window.getComputedStyle(el).backgroundImage;
    if (!bg || bg === "none") continue;
    let match;
    while ((match = urlRegex.exec(bg)) !== null) {
      push(match[2], "image", "css");
    }
  }

  // 4. Open Graph / Twitter meta images
  for (const meta of document.querySelectorAll(
    'meta[property="og:image"], meta[property="og:image:url"], meta[name="twitter:image"], meta[name="twitter:image:src"]'
  )) {
    push(meta.getAttribute("content"), "image", "meta");
  }

  // 5. <video> and <video><source> elements
  for (const video of document.querySelectorAll("video")) {
    push(video.currentSrc, "video", "video");
    push(video.getAttribute("src"), "video", "video");
    for (const attr of ["data-src", "data-video-src", "data-url"]) {
      push(video.getAttribute(attr), "video", "video");
    }
    push(video.getAttribute("poster"), "image", "img");
    for (const source of video.querySelectorAll("source")) {
      push(source.getAttribute("src"), "video", "video");
      push(source.getAttribute("data-src"), "video", "video");
    }
  }

  // 6. Open Graph / Twitter meta videos
  for (const meta of document.querySelectorAll(
    'meta[property="og:video"], meta[property="og:video:url"], meta[property="og:video:secure_url"], meta[name="twitter:player:stream"]'
  )) {
    push(meta.getAttribute("content"), "video", "video");
  }

  return results;
}
"""

EXTRACT_NEXT_PAGE_JS = r"""
() => {
  // 1. Standard rel="next" on <link> or <a>
  const relNext = document.querySelector('a[rel~="next"][href], link[rel~="next"][href]');
  if (relNext) {
    const href = relNext.getAttribute("href");
    if (href && href.trim()) return href.trim();
  }

  // 2. Anchor with aria-label or title indicating next page
  const nextWord = /\b(next(\s+page)?|pr[oó]xim[ao]|siguiente)\b/i;
  const nextArrow = /^([>›»→]|next(\s+page)?(\s*[>›»→])?)$/i;

  for (const a of document.querySelectorAll("a[href]")) {
    const href = (a.getAttribute("href") || "").trim();
    if (!href || href.startsWith("#") || href.startsWith("javascript:")) continue;
    const aria = (a.getAttribute("aria-label") || "").trim();
    const title = (a.getAttribute("title") || "").trim();
    if (nextWord.test(aria) || nextWord.test(title)) {
      return href;
    }
  }

  // 3. Anchor with visible "Next" / "»" / "›" text
  for (const a of document.querySelectorAll("a[href]")) {
    const href = (a.getAttribute("href") || "").trim();
    if (!href || href.startsWith("#") || href.startsWith("javascript:")) continue;
    const text = (a.textContent || "").trim();
    if (text && text.length <= 24 && nextArrow.test(text)) {
      return href;
    }
  }

  return null;
}
"""


@dataclass
class ExtractionResult:
    page_url: str
    image_urls: list[str]
    video_urls: list[str] = field(default_factory=list)
    cookies: dict[str, str] = field(default_factory=dict)
    user_agent: str = ""
    source_counts: dict[str, int] = field(default_factory=dict)
    pages_crawled: int = 1


def _resolve_candidate(raw_val: str, final_url: str, *, allow_data: bool) -> str | None:
    val = raw_val.strip()
    if not val:
        return None
    if val.startswith("data:image/"):
        return val if allow_data else None
    if val.startswith(("http://", "https://")):
        return val.split("#", 1)[0]
    if val.startswith("//"):
        scheme = final_url.split("://", 1)[0] if "://" in final_url else "https"
        return f"{scheme}:{val}".split("#", 1)[0]
    if val.startswith(("javascript:", "blob:", "about:", "#", "data:")):
        return None
    return urljoin(final_url, val).split("#", 1)[0]


async def _extract_with_context(
    context: BrowserContext,
    url: str,
    *,
    scroll_passes: int | str,
    scroll_delay_ms: int,
    timeout_ms: int,
    max_pages: int = 1,
    page_delay_seconds: float = 0.0,
    cookies_file: Path | None = None,
    extra_headers: dict[str, str] | None = None,
    smart_filter: bool = False,
    close_context: bool = True,
    notify: Callable[[str], None],
) -> ExtractionResult:
    if cookies_file is not None:
        pw_cookies = load_netscape_cookies(cookies_file)
        if pw_cookies:
            await context.add_cookies(pw_cookies)  # type: ignore[arg-type]
            notify(f"Loaded {len(pw_cookies)} cookie(s) from {cookies_file.name}")

    network_video_items: list[tuple[str, str]] = []

    def on_response(response: Response) -> None:
        try:
            resp_url = response.url
            if not resp_url.startswith(("http://", "https://")):
                return
            ctype = (response.headers.get("content-type") or "").split(";")[0].strip().lower()
            if is_stream_url(resp_url, ctype):
                network_video_items.append((resp_url, "stream"))
                return
            url_ext = Path(unquote(urlparse(resp_url).path)).suffix.lower()
            if ctype in VIDEO_CONTENT_TYPE_TO_EXT or ctype.startswith("video/") or url_ext in KNOWN_VIDEO_EXTS:
                network_video_items.append((resp_url, "video"))
        except Exception:
            pass

    page = await context.new_page()
    if extra_headers:
        await page.set_extra_http_headers(extra_headers)
    page.on("response", on_response)

    seen_images: set[str] = set()
    seen_videos: set[str] = set()
    image_urls: list[str] = []
    video_urls: list[str] = []
    source_counts: dict[str, int] = {
        "img": 0,
        "picture": 0,
        "css": 0,
        "meta": 0,
        "video": 0,
        "stream": 0,
    }

    visited_pages: set[str] = set()
    current_url = url
    first_final_url = url
    pages_crawled = 0
    total_pages_limit = max(1, max_pages)
    start_host = urlparse(url).netloc.lower()

    try:
        while current_url and pages_crawled < total_pages_limit:
            normalized_current = current_url.split("#", 1)[0]
            if normalized_current in visited_pages:
                break
            visited_pages.add(normalized_current)
            pages_crawled += 1

            page_prefix = f"[Page {pages_crawled}/{total_pages_limit}] " if total_pages_limit > 1 else ""
            notify(f"{page_prefix}Loading {current_url}...")
            await page.goto(current_url, wait_until="domcontentloaded", timeout=timeout_ms)
            final_url = page.url
            visited_pages.add(final_url.split("#", 1)[0])
            if pages_crawled == 1:
                first_final_url = final_url
                start_host = urlparse(final_url).netloc.lower()
            notify(f"{page_prefix}Page loaded: {final_url}")

            # Wait briefly for initial dynamic content / XHR requests
            try:
                await page.wait_for_load_state("networkidle", timeout=min(timeout_ms, 8000))
            except PlaywrightTimeoutError:
                notify(f"{page_prefix}Network still active; continuing after initial wait...")

            # Auto-scroll to trigger IntersectionObserver & lazy-loaded galleries
            is_auto_scroll = isinstance(scroll_passes, str) and scroll_passes.lower() == "auto"
            max_scrolls = 50 if is_auto_scroll else max(0, int(scroll_passes))
            if max_scrolls > 0:
                last_height = await page.evaluate("() => document.body ? document.body.scrollHeight : 0")
                last_media_count = await page.evaluate(
                    "() => document.querySelectorAll('img, video').length"
                )
                stable_rounds = 0
                for i in range(max_scrolls):
                    label = f"auto #{i + 1}" if is_auto_scroll else f"{i + 1}/{max_scrolls}"
                    notify(f"{page_prefix}Scrolling page ({label}, height: {last_height}px)...")
                    await page.evaluate("() => window.scrollBy(0, Math.floor(window.innerHeight * 0.9))")
                    await asyncio.sleep(scroll_delay_ms / 1000.0)
                    new_height = await page.evaluate("() => document.body ? document.body.scrollHeight : 0")
                    new_media_count = await page.evaluate(
                        "() => document.querySelectorAll('img, video').length"
                    )
                    at_bottom = await page.evaluate(
                        "() => (window.innerHeight + window.scrollY) >= (document.body ? document.body.scrollHeight : 0) - 5"
                    )
                    if at_bottom and new_height == last_height and new_media_count == last_media_count:
                        stable_rounds += 1
                        if (is_auto_scroll and stable_rounds >= 2) or (not is_auto_scroll and i >= 1):
                            notify(f"{page_prefix}Reached bottom of page (stabilized after {i + 1} pass(es)).")
                            break
                    else:
                        stable_rounds = 0
                    last_height = new_height
                    last_media_count = new_media_count

                # Scroll back to top and wait briefly for any triggered network media
                await page.evaluate("() => window.scrollTo(0, 0)")
                try:
                    await page.wait_for_load_state("networkidle", timeout=3000)
                except PlaywrightTimeoutError:
                    pass

            notify(f"{page_prefix}Scanning DOM for image and video sources...")
            raw_items: list[Any] = await page.evaluate(EXTRACT_MEDIA_JS, smart_filter)

            for item in raw_items:
                if not isinstance(item, dict):
                    continue
                item_type = item.get("type")
                raw_val = str(item.get("value", "")).strip()
                kind = str(item.get("kind", "image"))
                source = str(item.get("source", "img"))

                candidate: str | None = None
                if item_type == "srcset":
                    candidate = pick_best_srcset_url(raw_val, base_url=final_url)
                    if candidate and not candidate.startswith("data:"):
                        candidate = candidate.split("#", 1)[0]
                elif item_type == "url":
                    candidate = _resolve_candidate(raw_val, final_url, allow_data=(kind == "image"))

                if not candidate:
                    continue

                if kind == "video":
                    if candidate not in seen_videos:
                        seen_videos.add(candidate)
                        video_urls.append(candidate)
                        bucket = "stream" if is_stream_url(candidate) else "video"
                        source_counts[bucket] = source_counts.get(bucket, 0) + 1
                else:
                    if candidate not in seen_images:
                        seen_images.add(candidate)
                        image_urls.append(candidate)
                        source_counts[source] = source_counts.get(source, 0) + 1

            # Follow pagination "Next" link if more pages requested
            if pages_crawled < total_pages_limit:
                next_href: str | None = await page.evaluate(EXTRACT_NEXT_PAGE_JS)
                if next_href:
                    next_url = urljoin(final_url, next_href).split("#", 1)[0]
                    if urlparse(next_url).netloc.lower() == start_host and next_url not in visited_pages:
                        notify(f"Following next page link -> {next_url}")
                        if page_delay_seconds > 0:
                            await asyncio.sleep(page_delay_seconds)
                        current_url = next_url
                        continue
                break

        user_agent = await page.evaluate("() => navigator.userAgent")
        raw_cookies = await context.cookies()
        cookies = {c["name"]: c["value"] for c in raw_cookies}
    finally:
        await page.close()
        if close_context:
            await context.close()

    # Merge network-intercepted videos and streams
    for net_url, bucket in network_video_items:
        resolved = net_url.split("#", 1)[0]
        if resolved not in seen_videos:
            seen_videos.add(resolved)
            video_urls.append(resolved)
            source_counts[bucket] = source_counts.get(bucket, 0) + 1

    return ExtractionResult(
        page_url=first_final_url,
        image_urls=image_urls,
        video_urls=video_urls,
        cookies=cookies,
        user_agent=user_agent,
        source_counts=source_counts,
        pages_crawled=pages_crawled,
    )


async def _extract_with_browser(
    browser: Browser,
    url: str,
    *,
    scroll_passes: int | str,
    scroll_delay_ms: int,
    timeout_ms: int,
    max_pages: int = 1,
    page_delay_seconds: float = 0.0,
    cookies_file: Path | None = None,
    user_agent: str | None = None,
    extra_headers: dict[str, str] | None = None,
    smart_filter: bool = False,
    notify: Callable[[str], None],
) -> ExtractionResult:
    ctx_kwargs: dict[str, Any] = {
        "viewport": {"width": 1440, "height": 900},
        "ignore_https_errors": True,
    }
    if user_agent:
        ctx_kwargs["user_agent"] = user_agent
    if extra_headers:
        ctx_kwargs["extra_http_headers"] = extra_headers

    context = await browser.new_context(**ctx_kwargs)
    return await _extract_with_context(
        context,
        url,
        scroll_passes=scroll_passes,
        scroll_delay_ms=scroll_delay_ms,
        timeout_ms=timeout_ms,
        max_pages=max_pages,
        page_delay_seconds=page_delay_seconds,
        cookies_file=cookies_file,
        extra_headers=extra_headers,
        smart_filter=smart_filter,
        close_context=True,
        notify=notify,
    )


async def extract_media_from_url(
    url: str,
    *,
    scroll_passes: int | str = 5,
    scroll_delay_ms: int = 800,
    timeout_ms: int = 30_000,
    max_pages: int = 1,
    page_delay_seconds: float = 0.0,
    headed: bool = False,
    browser: Browser | None = None,
    persistent_context: BrowserContext | None = None,
    cookies_file: Path | None = None,
    user_data_dir: Path | None = None,
    proxy: str | None = None,
    user_agent: str | None = None,
    extra_headers: dict[str, str] | None = None,
    smart_filter: bool = False,
    status_callback: Callable[[str], None] | None = None,
) -> ExtractionResult:
    """Render a page in Chromium, scroll to trigger lazy loading, and collect image & video URLs.

    If ``browser`` or ``persistent_context`` is provided, reuses it (ideal for parallel workers
    in bulk mode). Otherwise launches and closes its own browser/profile instance.
    """

    def notify(msg: str) -> None:
        if status_callback:
            status_callback(msg)

    if persistent_context is not None:
        return await _extract_with_context(
            persistent_context,
            url,
            scroll_passes=scroll_passes,
            scroll_delay_ms=scroll_delay_ms,
            timeout_ms=timeout_ms,
            max_pages=max_pages,
            page_delay_seconds=page_delay_seconds,
            cookies_file=cookies_file,
            extra_headers=extra_headers,
            smart_filter=smart_filter,
            close_context=False,
            notify=notify,
        )

    if browser is not None:
        return await _extract_with_browser(
            browser,
            url,
            scroll_passes=scroll_passes,
            scroll_delay_ms=scroll_delay_ms,
            timeout_ms=timeout_ms,
            max_pages=max_pages,
            page_delay_seconds=page_delay_seconds,
            cookies_file=cookies_file,
            user_agent=user_agent,
            extra_headers=extra_headers,
            smart_filter=smart_filter,
            notify=notify,
        )

    async with async_playwright() as p:
        pw_proxy = parse_playwright_proxy(proxy) if proxy else None
        if user_data_dir is not None:
            notify(f"Launching Chromium with profile {user_data_dir}...")
            launch_kwargs: dict[str, Any] = {
                "headless": not headed,
                "viewport": {"width": 1440, "height": 900},
                "ignore_https_errors": True,
                "proxy": pw_proxy,
            }
            if user_agent:
                launch_kwargs["user_agent"] = user_agent
            if extra_headers:
                launch_kwargs["extra_http_headers"] = extra_headers
            ctx = await p.chromium.launch_persistent_context(str(user_data_dir), **launch_kwargs)
            return await _extract_with_context(
                ctx,
                url,
                scroll_passes=scroll_passes,
                scroll_delay_ms=scroll_delay_ms,
                timeout_ms=timeout_ms,
                max_pages=max_pages,
                page_delay_seconds=page_delay_seconds,
                cookies_file=cookies_file,
                extra_headers=extra_headers,
                smart_filter=smart_filter,
                close_context=True,
                notify=notify,
            )

        notify("Launching headless Chromium...")
        owned_browser = await p.chromium.launch(headless=not headed, proxy=pw_proxy)  # type: ignore[arg-type]
        try:
            return await _extract_with_browser(
                owned_browser,
                url,
                scroll_passes=scroll_passes,
                scroll_delay_ms=scroll_delay_ms,
                timeout_ms=timeout_ms,
                max_pages=max_pages,
                page_delay_seconds=page_delay_seconds,
                cookies_file=cookies_file,
                user_agent=user_agent,
                extra_headers=extra_headers,
                smart_filter=smart_filter,
                notify=notify,
            )
        finally:
            await owned_browser.close()


# Backwards-compatible alias
extract_images_from_url = extract_media_from_url
