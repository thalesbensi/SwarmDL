"""Unit and end-to-end tests for the terminal image scraper."""

from __future__ import annotations

import asyncio
import base64
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from image_scraper.cli import (
    apply_interactive_setting,
    build_parser,
    scrape_bulk_urls,
    scrape_single_url,
)
from image_scraper.config_store import (
    apply_settings_dict,
    clear_defaults,
    delete_preset,
    list_presets,
    load_defaults,
    load_preset,
    save_defaults,
    save_preset,
)
from image_scraper.downloader import has_ytdlp_extractor
from image_scraper.gallery_index import (
    collect_gallery_stats,
    dedupe_gallery,
    get_scraped_urls,
    update_manifest,
)
from image_scraper.web_ui import create_web_server
from image_scraper.queue_runner import (
    load_failed_urls,
    load_urls_from_file,
    parse_urls_from_text,
    prepare_url_queue,
    save_failed_urls,
)
from image_scraper.utils import (
    build_unique_filepath,
    convert_image_bytes,
    decode_data_uri,
    detect_image_extension,
    detect_video_extension,
    get_image_dimensions,
    is_stream_url,
    load_netscape_cookies,
    normalize_url,
    parse_allowed_formats,
    parse_http_headers,
    parse_playwright_proxy,
    pick_best_srcset_url,
    smart_filter_image_reason,
    url_to_folder_name,
    zip_folder,
)

# Minimal valid 1x1 PNG bytes
PNG_1X1 = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8b0AAAAASUVORK5CYII="
)
# Distinct 1x1 PNG (red pixel)
PNG_RED = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)
# Minimal valid 1x1 GIF
GIF_1X1 = base64.b64decode("R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7")
# Minimal SVG
SVG_SAMPLE = b'<svg xmlns="http://www.w3.org/2000/svg" width="10" height="10"><rect width="10" height="10" fill="blue"/></svg>'
# Minimal MP4 ftyp box header (valid ISO BMFF signature)
MP4_SAMPLE = b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom"


class UtilsTests(unittest.TestCase):
    def test_normalize_url(self) -> None:
        self.assertEqual(normalize_url("example.com/gallery"), "https://example.com/gallery")
        self.assertEqual(normalize_url("http://127.0.0.1:8080/test"), "http://127.0.0.1:8080/test")
        with self.assertRaises(ValueError):
            normalize_url("")
        with self.assertRaises(ValueError):
            normalize_url("ftp://example.com/img.png")

    def test_url_to_folder_name_unique_and_safe(self) -> None:
        root = url_to_folder_name("https://www.example.com/")
        self.assertEqual(root, "example.com")

        p1 = url_to_folder_name("https://example.com/gallery/cats?page=1")
        p2 = url_to_folder_name("https://example.com/gallery/cats?page=2")
        self.assertNotEqual(p1, p2)
        for ch in '<>:"/\\|?*':
            self.assertNotIn(ch, p1)
            self.assertNotIn(ch, p2)

    def test_pick_best_srcset_url(self) -> None:
        srcset = "/img-small.jpg 400w, /img-large.jpg 1200w, /img-med.jpg 800w"
        best = pick_best_srcset_url(srcset, base_url="https://example.com/page")
        self.assertEqual(best, "https://example.com/img-large.jpg")

    def test_detect_image_extension(self) -> None:
        self.assertEqual(detect_image_extension("image/png", "https://x.test/a", PNG_1X1), ".png")
        self.assertEqual(detect_image_extension(None, "https://x.test/noext", GIF_1X1), ".gif")
        self.assertEqual(detect_image_extension("application/octet-stream", "https://x.test/a", SVG_SAMPLE), ".svg")
        self.assertIsNone(detect_image_extension("text/html", "https://x.test/a.png", b"<html>error</html>"))
        self.assertIsNone(detect_image_extension("image/png", "https://x.test/a.png", b"<!DOCTYPE html><html>404</html>"))

    def test_decode_data_uri(self) -> None:
        uri = "data:image/png;base64," + base64.b64encode(PNG_1X1).decode("ascii")
        decoded = decode_data_uri(uri)
        self.assertIsNotNone(decoded)
        raw, ext = decoded  # type: ignore[misc]
        self.assertEqual(raw, PNG_1X1)
        self.assertEqual(ext, ".png")

    def test_detect_video_and_stream(self) -> None:
        self.assertEqual(detect_video_extension("video/mp4", "https://x.test/v", MP4_SAMPLE), ".mp4")
        self.assertEqual(detect_video_extension(None, "https://x.test/noext", MP4_SAMPLE), ".mp4")
        self.assertIsNone(detect_video_extension("text/html", "https://x.test/v.mp4", b"<html>404</html>"))
        self.assertTrue(is_stream_url("https://cdn.example.com/live/master.m3u8"))
        self.assertTrue(is_stream_url("https://cdn.example.com/stream", "application/vnd.apple.mpegurl"))
        self.assertFalse(is_stream_url("https://cdn.example.com/clip.mp4", "video/mp4"))
        self.assertTrue(has_ytdlp_extractor("https://www.youtube.com/watch?v=dQw4w9WgXcQ"))
        self.assertFalse(has_ytdlp_extractor("https://example.com/regular-page"))

    def test_parse_and_prepare_bulk_urls(self) -> None:
        raw_text = """
        # Comment line to ignore
        example.com/one, https://example.com/two
        https://example.com/one
        ftp://bad.example.com/file
        """
        tokens = parse_urls_from_text(raw_text)
        self.assertEqual(len(tokens), 4)
        valid, invalid = prepare_url_queue(tokens)
        self.assertEqual(valid, ["https://example.com/one", "https://example.com/two"])
        self.assertEqual(len(invalid), 1)
        self.assertEqual(invalid[0][0], "ftp://bad.example.com/file")

    def test_parse_allowed_formats_and_dimensions(self) -> None:
        self.assertEqual(parse_allowed_formats("jpeg, PNG, .webp"), {".jpg", ".png", ".webp"})
        self.assertIsNone(parse_allowed_formats(""))
        self.assertEqual(get_image_dimensions(PNG_1X1, ".png"), (1, 1))
        self.assertIsNone(get_image_dimensions(SVG_SAMPLE, ".svg"))

    def test_load_netscape_cookies(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cf = Path(tmp) / "cookies.txt"
            cf.write_text(
                "# Netscape HTTP Cookie File\n"
                "example.com\tFALSE\t/\tTRUE\t1999999999\tsid\tabc123\n"
                "#HttpOnly_.example.com\tTRUE\t/app\tFALSE\t0\tauth\txyz\n",
                encoding="utf-8",
            )
            parsed = load_netscape_cookies(cf)
            self.assertEqual(len(parsed), 2)
            self.assertEqual(parsed[0]["name"], "sid")
            self.assertEqual(parsed[0]["secure"], True)
            self.assertEqual(parsed[1]["name"], "auth")
            self.assertEqual(parsed[1]["httpOnly"], True)

    def test_convert_image_bytes(self) -> None:
        jpg_bytes, ext = convert_image_bytes(PNG_RED, ".png", "jpg")
        self.assertEqual(ext, ".jpg")
        self.assertTrue(jpg_bytes.startswith(b"\xff\xd8\xff"))

        # SVG should remain untouched
        svg_out, svg_ext = convert_image_bytes(SVG_SAMPLE, ".svg", "jpg")
        self.assertEqual(svg_ext, ".svg")
        self.assertEqual(svg_out, SVG_SAMPLE)

    def test_apply_interactive_settings(self) -> None:
        parser = build_parser()
        args = parser.parse_args([])

        apply_interactive_setting(args, "media", "videos")
        apply_interactive_setting(args, "pages", "4")
        apply_interactive_setting(args, "min-width", "800")
        apply_interactive_setting(args, "min-height", "600")
        apply_interactive_setting(args, "formats", "jpeg, png")
        apply_interactive_setting(args, "convert", "webp")
        apply_interactive_setting(args, "index", "off")
        apply_interactive_setting(args, "headed", "on")

        self.assertEqual(args.media, "videos")
        self.assertEqual(args.pages, 4)
        self.assertEqual(args.min_width, 800)
        self.assertEqual(args.min_height, 600)
        self.assertEqual(args.formats, "jpg,png")
        self.assertEqual(args.convert, "webp")
        self.assertTrue(args.no_index)
        self.assertTrue(args.headed)

        apply_interactive_setting(args, "convert", "none")
        apply_interactive_setting(args, "formats", "all")
        apply_interactive_setting(args, "index", "on")
        self.assertIsNone(args.convert)
        self.assertEqual(args.formats, "")
        self.assertFalse(args.no_index)

        with self.assertRaises(ValueError):
            apply_interactive_setting(args, "unknown-opt", "123")
        with self.assertRaises(ValueError):
            apply_interactive_setting(args, "pages", "0")

    def test_persistent_config_and_presets(self) -> None:
        parser = build_parser()
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "swarmdl_config.json"
            args = parser.parse_args(["--workers", "5", "--min-width", "1200", "--convert", "jpg"])
            save_defaults(args, cfg)

            loaded_defaults = load_defaults(cfg)
            fresh = parser.parse_args([])
            defaults_ns = parser.parse_args([])
            apply_settings_dict(fresh, loaded_defaults, only_unset_vs=defaults_ns)
            self.assertEqual(fresh.workers, 5)
            self.assertEqual(fresh.min_width, 1200)
            self.assertEqual(fresh.convert, "jpg")

            # Explicit CLI override should not be overwritten by saved defaults
            cli_override = parser.parse_args(["--workers", "2"])
            apply_settings_dict(cli_override, loaded_defaults, only_unset_vs=defaults_ns)
            self.assertEqual(cli_override.workers, 2)
            self.assertEqual(cli_override.min_width, 1200)

            save_preset("wallpapers", args, cfg)
            self.assertEqual(list_presets(cfg), ["wallpapers"])
            preset_data = load_preset("wallpapers", cfg)
            self.assertEqual(preset_data["min_width"], 1200)

            self.assertTrue(delete_preset("wallpapers", cfg))
            self.assertEqual(list_presets(cfg), [])
            clear_defaults(cfg)
            self.assertEqual(load_defaults(cfg), {})

    def test_failed_urls_save_load_and_clear(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "gallery"
            path = save_failed_urls(base, ["https://a.test/1", "https://b.test/2", "https://a.test/1"])
            self.assertIsNotNone(path)
            self.assertEqual(load_failed_urls(base), ["https://a.test/1", "https://b.test/2"])

            # Empty list should remove failed_urls.txt
            self.assertIsNone(save_failed_urls(base, []))
            self.assertEqual(load_failed_urls(base), [])

    def test_sequential_renaming(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            p1 = build_unique_filepath(d, "https://cdn.test/a9f83b72c1.png", ".png", 1, sequential=True)
            self.assertEqual(p1.name, "001.png")
            p1.write_bytes(PNG_1X1)
            p2 = build_unique_filepath(d, "https://cdn.test/xyz999.jpg", ".jpg", 2, sequential=True)
            self.assertEqual(p2.name, "002.jpg")

        parser = build_parser()
        args = parser.parse_args([])
        apply_interactive_setting(args, "sequential", "on")
        self.assertTrue(args.sequential)

    def test_auto_scroll_parsing(self) -> None:
        parser = build_parser()
        args = parser.parse_args(["--scrolls", "auto"])
        self.assertEqual(args.scrolls, "auto")

        args2 = parser.parse_args([])
        apply_interactive_setting(args2, "scrolls", "auto")
        self.assertEqual(args2.scrolls, "auto")
        apply_interactive_setting(args2, "scrolls", "7")
        self.assertEqual(args2.scrolls, 7)

    def test_proxy_parsing_and_interactive_setting(self) -> None:
        self.assertEqual(
            parse_playwright_proxy("http://127.0.0.1:8080"),
            {"server": "http://127.0.0.1:8080"},
        )
        self.assertEqual(
            parse_playwright_proxy("socks5://alice:secret@proxy.test:1080"),
            {"server": "socks5://proxy.test:1080", "username": "alice", "password": "secret"},
        )
        with self.assertRaises(ValueError):
            parse_playwright_proxy("ftp://bad.proxy:21")

        parser = build_parser()
        args = parser.parse_args([])
        apply_interactive_setting(args, "proxy", "http://127.0.0.1:8080")
        self.assertEqual(args.proxy, "http://127.0.0.1:8080")
        apply_interactive_setting(args, "proxy", "none")
        self.assertIsNone(args.proxy)

    def test_delay_and_dry_run_settings(self) -> None:
        parser = build_parser()
        args = parser.parse_args(["--delay", "1.5", "--dry-run"])
        self.assertEqual(args.delay, 1.5)
        self.assertTrue(args.dry_run)

        apply_interactive_setting(args, "delay", "0.25")
        apply_interactive_setting(args, "dry-run", "off")
        self.assertEqual(args.delay, 0.25)
        self.assertFalse(args.dry_run)

        with self.assertRaises(ValueError):
            apply_interactive_setting(args, "delay", "-1")

    def test_zip_folder_preserves_dots_in_name(self) -> None:
        import zipfile

        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp) / "example.com"
            folder.mkdir()
            (folder / "hero.png").write_bytes(PNG_1X1)

            zip_path = zip_folder(folder)
            self.assertEqual(zip_path.name, "example.com.zip")
            self.assertTrue(zip_path.is_file())
            with zipfile.ZipFile(zip_path) as zf:
                self.assertEqual(zf.namelist(), ["hero.png"])

        parser = build_parser()
        args = parser.parse_args([])
        apply_interactive_setting(args, "zip", "on")
        self.assertTrue(args.zip_output)

    def test_collect_gallery_stats(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "gallery"
            f1 = base / "site_a"
            f1.mkdir(parents=True)
            (f1 / "pic.png").write_bytes(PNG_1X1)
            (f1 / "clip.mp4").write_bytes(MP4_SAMPLE)
            zip_folder(f1)
            update_manifest(base, "site_a", source_url="https://site-a.test/gallery")

            rows = collect_gallery_stats(base)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["name"], "site_a")
            self.assertEqual(rows[0]["images"], 1)
            self.assertEqual(rows[0]["videos"], 1)
            self.assertEqual(rows[0]["bytes"], len(PNG_1X1) + len(MP4_SAMPLE))
            self.assertTrue(rows[0]["has_zip"])
            self.assertEqual(rows[0]["source_url"], "https://site-a.test/gallery")
            self.assertEqual(get_scraped_urls(base), {"https://site-a.test/gallery"})

        parser = build_parser()
        args = parser.parse_args([])
        apply_interactive_setting(args, "skip-existing", "on")
        self.assertTrue(args.skip_existing)

    def test_cross_folder_dedupe(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "gallery"
            fa = base / "folder_a"
            fb = base / "folder_b"
            fa.mkdir(parents=True)
            fb.mkdir(parents=True)
            (fa / "img1.png").write_bytes(PNG_1X1)
            (fb / "img1_copy.png").write_bytes(PNG_1X1)
            (fb / "unique.png").write_bytes(PNG_RED)

            # Dry run finds duplicate without deleting
            dups, reclaimed = dedupe_gallery(base, dry_run=True)
            self.assertEqual(len(dups), 1)
            self.assertEqual(reclaimed, len(PNG_1X1))
            self.assertTrue((fb / "img1_copy.png").is_file())

            # Real run deletes only the duplicate
            dups2, _ = dedupe_gallery(base, dry_run=False)
            self.assertEqual(len(dups2), 1)
            self.assertTrue((fa / "img1.png").is_file())
            self.assertFalse((fb / "img1_copy.png").is_file())
            self.assertTrue((fb / "unique.png").is_file())

    def test_custom_headers_and_user_agent_parsing(self) -> None:
        self.assertEqual(
            parse_http_headers(["X-Api-Key: secret:123", "Accept-Language: en-US"]),
            {"X-Api-Key": "secret:123", "Accept-Language": "en-US"},
        )
        with self.assertRaises(ValueError):
            parse_http_headers(["MissingColonHeader"])

        parser = build_parser()
        args = parser.parse_args([])
        apply_interactive_setting(args, "user-agent", "SwarmBot/1.0")
        apply_interactive_setting(args, "header", "X-Test: ok")
        self.assertEqual(args.user_agent, "SwarmBot/1.0")
        self.assertEqual(args.headers, ["X-Test: ok"])
        apply_interactive_setting(args, "headers", "none")
        self.assertEqual(args.headers, [])

    def test_smart_filter_heuristics(self) -> None:
        import io
        from PIL import Image

        def make_png(w: int, h: int) -> bytes:
            b = io.BytesIO()
            Image.new("RGB", (w, h), color=(30, 140, 220)).save(b, format="PNG")
            return b.getvalue()

        photo_400x300 = make_png(400, 300)
        banner_1200x150 = make_png(1200, 150)
        icon_64x64 = make_png(64, 64)

        self.assertIsNone(smart_filter_image_reason("https://site.test/photos/sunset.png", ".png", photo_400x300))
        self.assertIsNotNone(smart_filter_image_reason("https://site.test/photos/wide.png", ".png", banner_1200x150))
        self.assertIsNotNone(smart_filter_image_reason("https://site.test/photos/tiny.png", ".png", icon_64x64))
        self.assertIsNotNone(smart_filter_image_reason("https://site.test/assets/site-logo.png", ".png", photo_400x300))
        self.assertIsNotNone(smart_filter_image_reason("https://site.test/assets/ui.svg", ".svg", SVG_SAMPLE))

        parser = build_parser()
        args = parser.parse_args([])
        apply_interactive_setting(args, "smart-filter", "on")
        self.assertTrue(args.smart_filter)


class _MockGalleryHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return  # Keep test output quiet

    def do_GET(self) -> None:  # noqa: N802
        inline_uri = "data:image/png;base64," + base64.b64encode(PNG_RED).decode("ascii")
        if self.path == "/gallery-a":
            html = f"""<!doctype html>
            <html>
              <head>
                <style>
                  .hero {{ width: 50px; height: 50px; background-image: url('/assets/bg.svg'); }}
                </style>
              </head>
              <body>
                <img src="/assets/photo.png" alt="static" />
                <img src="/assets/photo-copy.png" alt="duplicate bytes" />
                <img src="{inline_uri}" alt="inline" />
                <div class="hero"></div>
                <video controls>
                  <source src="/assets/clip.mp4" type="video/mp4" />
                </video>
                <div id="dynamic"></div>
                <script>
                  const img = document.createElement('img');
                  img.src = '/assets/dynamic.gif';
                  document.getElementById('dynamic').appendChild(img);
                </script>
              </body>
            </html>""".encode("utf-8")
            self._send(200, "text/html; charset=utf-8", html)
        elif self.path == "/gallery-b":
            html = b"""<!doctype html>
            <html><body><img src="/assets/photo.png" /></body></html>"""
            self._send(200, "text/html; charset=utf-8", html)
        elif self.path in {"/assets/photo.png", "/assets/photo-copy.png"}:
            self._send(200, "image/png", PNG_1X1)
        elif self.path == "/assets/dynamic.gif":
            self._send(200, "image/gif", GIF_1X1)
        elif self.path == "/assets/bg.svg":
            self._send(200, "image/svg+xml", SVG_SAMPLE)
        elif self.path == "/assets/clip.mp4":
            self._send(200, "video/mp4", MP4_SAMPLE)
        else:
            self._send(404, "text/html", b"<html>Not Found</html>")

    def _send(self, code: int, content_type: str, body: bytes) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class EndToEndScraperTests(unittest.TestCase):
    def test_scrape_two_urls_into_separate_gallery_folders(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockGalleryHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                parser = build_parser()
                args = parser.parse_args(["--output", str(gallery_dir), "--scrolls", "1"])

                url_a = f"http://127.0.0.1:{port}/gallery-a"
                url_b = f"http://127.0.0.1:{port}/gallery-b"

                rc_a = asyncio.run(scrape_single_url(url_a, args))
                rc_b = asyncio.run(scrape_single_url(url_b, args))

                self.assertEqual(rc_a, 0)
                self.assertEqual(rc_b, 0)

                subfolders = sorted(p for p in gallery_dir.iterdir() if p.is_dir())
                self.assertEqual(len(subfolders), 2)

                folder_a = gallery_dir / url_to_folder_name(url_a)
                folder_b = gallery_dir / url_to_folder_name(url_b)

                files_a = list(folder_a.iterdir())
                files_b = list(folder_b.iterdir())

                # gallery-a has 4 unique images + 1 video: photo.png, inline red png, dynamic.gif, bg.svg, clip.mp4
                # (photo-copy.png has identical bytes to photo.png and is deduplicated)
                self.assertEqual(len(files_a), 5)
                self.assertEqual({f.suffix for f in files_a}, {".png", ".gif", ".svg", ".mp4"})

                # gallery-b has 1 image: photo.png
                self.assertEqual(len(files_b), 1)
                self.assertEqual(files_b[0].suffix, ".png")
        finally:
            server.shutdown()
            server.server_close()

    def test_bulk_queue_with_parallel_workers(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockGalleryHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                gallery_dir = tmp_path / "gallery"
                urls_file = tmp_path / "urls.txt"

                url_a = f"http://127.0.0.1:{port}/gallery-a"
                url_b = f"http://127.0.0.1:{port}/gallery-b"
                urls_file.write_text(
                    f"# Batch list\n{url_a}\n{url_b}\n{url_a}\n",
                    encoding="utf-8",
                )

                loaded = load_urls_from_file(urls_file)
                parser = build_parser()
                args = parser.parse_args(
                    ["--output", str(gallery_dir), "--workers", "2", "--scrolls", "1"]
                )

                rc = asyncio.run(scrape_bulk_urls(loaded, args))
                self.assertEqual(rc, 0)

                folder_a = gallery_dir / url_to_folder_name(url_a)
                folder_b = gallery_dir / url_to_folder_name(url_b)

                self.assertEqual(len(list(folder_a.iterdir())), 5)
                self.assertEqual(len(list(folder_b.iterdir())), 1)
        finally:
            server.shutdown()
            server.server_close()

    def test_dimension_and_format_filtering(self) -> None:
        import io
        from PIL import Image

        buf = io.BytesIO()
        Image.new("RGB", (64, 64), color=(10, 120, 200)).save(buf, format="PNG")
        png_64x64 = buf.getvalue()

        class _FilterHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/filter-test":
                    body = (
                        b'<!doctype html><html><body>'
                        b'<img src="/small.png" />'
                        b'<img src="/large.png" />'
                        b'<img src="/anim.gif" />'
                        b'</body></html>'
                    )
                    self._send(200, "text/html", body)
                elif self.path == "/small.png":
                    self._send(200, "image/png", PNG_1X1)
                elif self.path == "/large.png":
                    self._send(200, "image/png", png_64x64)
                elif self.path == "/anim.gif":
                    self._send(200, "image/gif", GIF_1X1)
                else:
                    self._send(404, "text/plain", b"404")

            def _send(self, code: int, ct: str, body: bytes) -> None:
                self.send_response(code)
                self.send_header("Content-Type", ct)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), _FilterHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                parser = build_parser()
                args = parser.parse_args(
                    [
                        "--output",
                        str(gallery_dir),
                        "--scrolls",
                        "0",
                        "--min-width",
                        "50",
                        "--min-height",
                        "50",
                        "--formats",
                        "png",
                    ]
                )
                url = f"http://127.0.0.1:{port}/filter-test"
                rc = asyncio.run(scrape_single_url(url, args))
                self.assertEqual(rc, 0)

                saved = list((gallery_dir / url_to_folder_name(url)).iterdir())
                self.assertEqual(len(saved), 1)
                self.assertEqual(saved[0].name, "large.png")
        finally:
            server.shutdown()
            server.server_close()

    def test_pagination_crawling(self) -> None:
        class _PagedHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/album/1":
                    body = (
                        b'<!doctype html><html><body>'
                        b'<img src="/img/page1.png" />'
                        b'<a rel="next" href="/album/2">Next</a>'
                        b'</body></html>'
                    )
                    self._send(200, "text/html", body)
                elif self.path == "/album/2":
                    body = (
                        b'<!doctype html><html><body>'
                        b'<img src="/img/page2.png" />'
                        b'</body></html>'
                    )
                    self._send(200, "text/html", body)
                elif self.path == "/img/page1.png":
                    self._send(200, "image/png", PNG_1X1)
                elif self.path == "/img/page2.png":
                    self._send(200, "image/png", PNG_RED)
                else:
                    self._send(404, "text/plain", b"404")

            def _send(self, code: int, ct: str, body: bytes) -> None:
                self.send_response(code)
                self.send_header("Content-Type", ct)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), _PagedHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                parser = build_parser()
                args = parser.parse_args(
                    ["--output", str(gallery_dir), "--scrolls", "0", "--pages", "3"]
                )
                url = f"http://127.0.0.1:{port}/album/1"
                rc = asyncio.run(scrape_single_url(url, args))
                self.assertEqual(rc, 0)

                saved_names = sorted(p.name for p in (gallery_dir / url_to_folder_name(url)).iterdir())
                self.assertEqual(saved_names, ["page1.png", "page2.png"])
        finally:
            server.shutdown()
            server.server_close()

    def test_cookies_import_for_authenticated_page(self) -> None:
        class _AuthHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:  # noqa: N802
                cookie_hdr = self.headers.get("Cookie", "")
                if "session=secret123" not in cookie_hdr:
                    self._send(403, "text/plain", b"Forbidden")
                    return
                if self.path == "/private":
                    body = b'<!doctype html><html><body><img src="/private-img.png" /></body></html>'
                    self._send(200, "text/html", body)
                elif self.path == "/private-img.png":
                    self._send(200, "image/png", PNG_1X1)
                else:
                    self._send(404, "text/plain", b"404")

            def _send(self, code: int, ct: str, body: bytes) -> None:
                self.send_response(code)
                self.send_header("Content-Type", ct)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), _AuthHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                gallery_dir = tmp_path / "gallery"
                cookies_file = tmp_path / "cookies.txt"
                cookies_file.write_text(
                    "# Netscape HTTP Cookie File\n"
                    "127.0.0.1\tFALSE\t/\tFALSE\t0\tsession\tsecret123\n",
                    encoding="utf-8",
                )

                parser = build_parser()
                args = parser.parse_args(
                    [
                        "--output",
                        str(gallery_dir),
                        "--scrolls",
                        "0",
                        "--cookies",
                        str(cookies_file),
                    ]
                )
                url = f"http://127.0.0.1:{port}/private"
                rc = asyncio.run(scrape_single_url(url, args))
                self.assertEqual(rc, 0)

                saved = list((gallery_dir / url_to_folder_name(url)).iterdir())
                self.assertEqual(len(saved), 1)
                self.assertEqual(saved[0].name, "private-img.png")
        finally:
            server.shutdown()
            server.server_close()

    def test_auto_convert_images_to_jpg(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockGalleryHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                parser = build_parser()
                args = parser.parse_args(
                    [
                        "--output",
                        str(gallery_dir),
                        "--scrolls",
                        "0",
                        "--media",
                        "images",
                        "--convert",
                        "jpg",
                    ]
                )
                url = f"http://127.0.0.1:{port}/gallery-b"
                rc = asyncio.run(scrape_single_url(url, args))
                self.assertEqual(rc, 0)

                saved = list((gallery_dir / url_to_folder_name(url)).iterdir())
                self.assertEqual(len(saved), 1)
                self.assertEqual(saved[0].name, "photo.jpg")
                self.assertTrue(saved[0].read_bytes().startswith(b"\xff\xd8\xff"))
        finally:
            server.shutdown()
            server.server_close()

    def test_gallery_index_and_manifest_generation(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockGalleryHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                parser = build_parser()
                args = parser.parse_args(["--output", str(gallery_dir), "--scrolls", "0"])
                url = f"http://127.0.0.1:{port}/gallery-a"

                rc = asyncio.run(scrape_single_url(url, args))
                self.assertEqual(rc, 0)

                index_path = gallery_dir / "index.html"
                manifest_path = gallery_dir / "manifest.json"
                self.assertTrue(index_path.is_file())
                self.assertTrue(manifest_path.is_file())

                html_text = index_path.read_text(encoding="utf-8")
                self.assertIn("SwarmDL Gallery", html_text)
                self.assertIn("photo.png", html_text)
                self.assertIn("<video", html_text)
                self.assertIn("clip.mp4", html_text)

                # Verify --no-index skips creating index.html
                gallery_no_idx = Path(tmp) / "gallery_noindex"
                args_no_idx = parser.parse_args(
                    ["--output", str(gallery_no_idx), "--scrolls", "0", "--no-index"]
                )
                rc2 = asyncio.run(scrape_single_url(url, args_no_idx))
                self.assertEqual(rc2, 0)
                self.assertFalse((gallery_no_idx / "index.html").exists())
        finally:
            server.shutdown()
            server.server_close()

    def test_dry_run_skips_downloading_files(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockGalleryHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                parser = build_parser()
                args = parser.parse_args(
                    ["--output", str(gallery_dir), "--scrolls", "0", "--dry-run"]
                )
                url = f"http://127.0.0.1:{port}/gallery-a"

                rc = asyncio.run(scrape_single_url(url, args))
                self.assertEqual(rc, 0)
                self.assertFalse(gallery_dir.exists())
        finally:
            server.shutdown()
            server.server_close()

    def test_zip_archive_export_on_scrape(self) -> None:
        import zipfile

        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockGalleryHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                parser = build_parser()
                args = parser.parse_args(
                    ["--output", str(gallery_dir), "--scrolls", "0", "--zip"]
                )
                url = f"http://127.0.0.1:{port}/gallery-b"

                rc = asyncio.run(scrape_single_url(url, args))
                self.assertEqual(rc, 0)

                folder_name = url_to_folder_name(url)
                zip_path = gallery_dir / f"{folder_name}.zip"
                self.assertTrue(zip_path.is_file())
                with zipfile.ZipFile(zip_path) as zf:
                    self.assertEqual(zf.namelist(), ["photo.png"])
        finally:
            server.shutdown()
            server.server_close()

    def test_custom_user_agent_and_headers_e2e(self) -> None:
        class _HeaderGateHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:  # noqa: N802
                if self.headers.get("X-Api-Key") != "top-secret" or "SwarmCustomUA" not in self.headers.get(
                    "User-Agent", ""
                ):
                    self._send(403, "text/plain", b"Forbidden")
                    return
                if self.path == "/gated":
                    body = b'<!doctype html><html><body><img src="/gated.png" /></body></html>'
                    self._send(200, "text/html", body)
                elif self.path == "/gated.png":
                    self._send(200, "image/png", PNG_1X1)
                else:
                    self._send(404, "text/plain", b"404")

            def _send(self, code: int, ct: str, body: bytes) -> None:
                self.send_response(code)
                self.send_header("Content-Type", ct)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), _HeaderGateHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                parser = build_parser()
                args = parser.parse_args(
                    [
                        "--output",
                        str(gallery_dir),
                        "--scrolls",
                        "0",
                        "--user-agent",
                        "SwarmCustomUA/2.0",
                        "-H",
                        "X-Api-Key: top-secret",
                    ]
                )
                url = f"http://127.0.0.1:{port}/gated"
                rc = asyncio.run(scrape_single_url(url, args))
                self.assertEqual(rc, 0)

                saved = list((gallery_dir / url_to_folder_name(url)).iterdir())
                self.assertEqual(len(saved), 1)
                self.assertEqual(saved[0].name, "gated.png")
        finally:
            server.shutdown()
            server.server_close()

    def test_web_ui_scrape_and_gallery_api(self) -> None:
        import time
        import httpx

        gallery_server = ThreadingHTTPServer(("127.0.0.1", 0), _MockGalleryHandler)
        gallery_port = gallery_server.server_address[1]
        threading.Thread(target=gallery_server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                cfg_path = Path(tmp) / "web_presets.json"
                web_server = create_web_server(
                    gallery_dir, host="127.0.0.1", port=0, config_path=cfg_path
                )
                web_port = web_server.server_address[1]
                threading.Thread(target=web_server.serve_forever, daemon=True).start()
                base_url = f"http://127.0.0.1:{web_port}"

                try:
                    with httpx.Client(timeout=10.0) as client:
                        # 1. Dashboard HTML
                        r_home = client.get(f"{base_url}/")
                        self.assertEqual(r_home.status_code, 200)
                        self.assertIn("SwarmDL", r_home.text)
                        self.assertIn("opt-scrolls-auto", r_home.text)
                        self.assertIn("urls-file", r_home.text)
                        self.assertIn("dir-sidebar", r_home.text)
                        self.assertIn("g-folder", r_home.text)
                        self.assertIn("preset-select", r_home.text)
                        self.assertIn("g-sort", r_home.text)
                        self.assertIn("g-size", r_home.text)
                        self.assertIn("stepLb", r_home.text)
                        self.assertIn("btn-select-mode", r_home.text)
                        self.assertIn("lb-play-btn", r_home.text)
                        self.assertIn("loadMoreFolder", r_home.text)
                        self.assertIn("renameFolder", r_home.text)
                        self.assertIn("dir-search", r_home.text)
                        self.assertIn("btn-sidebar-toggle", r_home.text)
                        self.assertIn("lb-zoom-btn", r_home.text)
                        self.assertIn("moveSelectedFiles", r_home.text)
                        self.assertIn("lb-video", r_home.text)
                        self.assertIn("applyImgTransform", r_home.text)
                        self.assertIn("opt-confirm-delete", r_home.text)
                        self.assertIn("btn-undo-delete", r_home.text)
                        self.assertIn("btn-flush-trash", r_home.text)

                        # 2. Trigger scrape via API
                        target_url = f"http://127.0.0.1:{gallery_port}/gallery-b"
                        r_start = client.post(
                            f"{base_url}/api/scrape",
                            json={"urls": target_url, "scrolls": 0, "workers": 1},
                        )
                        self.assertEqual(r_start.status_code, 200)
                        job_id = r_start.json()["job_id"]

                        # 3. Poll job until done
                        job_data = {}
                        for _ in range(50):
                            job_data = client.get(f"{base_url}/api/jobs/{job_id}").json()
                            if job_data["status"] != "running":
                                break
                            time.sleep(0.2)
                        self.assertEqual(job_data["status"], "done")
                        self.assertEqual(job_data["completed"], 1)

                        # 4. Verify gallery API & media file serving
                        g_data = client.get(f"{base_url}/api/gallery").json()
                        self.assertEqual(g_data["total_folders"], 1)
                        self.assertEqual(g_data["total_images"], 1)
                        folder_name = g_data["folders"][0]["name"]

                        r_media = client.get(f"{base_url}/media/{folder_name}/photo.png")
                        self.assertEqual(r_media.status_code, 200)
                        self.assertEqual(r_media.content, PNG_1X1)

                        # 5. Path traversal protection
                        r_bad = client.get(f"{base_url}/media/..%2F..%2Fsecret.txt")
                        self.assertEqual(r_bad.status_code, 404)

                        # 6. ZIP creation via API
                        r_zip = client.post(f"{base_url}/api/zip", json={"folder": folder_name})
                        self.assertEqual(r_zip.status_code, 200)
                        self.assertEqual(r_zip.json()["zip_name"], f"{folder_name}.zip")

                        # 7. Presets save, load, and delete via API
                        r_psave = client.post(
                            f"{base_url}/api/presets",
                            json={"action": "save", "name": "hd", "settings": {"min_width": 1920, "convert": "jpg"}},
                        )
                        self.assertEqual(r_psave.status_code, 200)
                        r_plist = client.get(f"{base_url}/api/presets").json()
                        self.assertEqual(r_plist["presets"]["hd"]["min_width"], 1920)
                        r_pdel = client.post(
                            f"{base_url}/api/presets",
                            json={"action": "delete", "name": "hd"},
                        )
                        self.assertTrue(r_pdel.json()["deleted"])

                        # 8. Rename folder via API (also renames .zip)
                        r_rename = client.post(
                            f"{base_url}/api/rename-folder",
                            json={"folder": folder_name, "new_name": "renamed_album"},
                        )
                        self.assertEqual(r_rename.status_code, 200)
                        self.assertTrue((gallery_dir / "renamed_album").is_dir())
                        self.assertTrue((gallery_dir / "renamed_album.zip").is_file())
                        folder_name = "renamed_album"

                        # 9. Batch Move, Batch ZIP & Batch Delete via API
                        r_bmove = client.post(
                            f"{base_url}/api/batch-move",
                            json={
                                "items": [{"folder": folder_name, "file": "photo.png"}],
                                "target_folder": "curated_picks",
                            },
                        )
                        self.assertEqual(r_bmove.status_code, 200)
                        self.assertEqual(r_bmove.json()["moved"], 1)
                        self.assertTrue((gallery_dir / "curated_picks" / "photo.png").is_file())
                        self.assertFalse((gallery_dir / folder_name / "photo.png").exists())

                        r_bzip = client.post(
                            f"{base_url}/api/batch-zip",
                            json={"items": [{"folder": "curated_picks", "file": "photo.png"}]},
                        )
                        self.assertEqual(r_bzip.status_code, 200)
                        self.assertEqual(r_bzip.headers.get("content-type"), "application/zip")

                        r_bdel = client.post(
                            f"{base_url}/api/batch-delete",
                            json={"items": [{"folder": "curated_picks", "file": "photo.png"}]},
                        )
                        self.assertEqual(r_bdel.status_code, 200)
                        self.assertEqual(r_bdel.json()["deleted"], 1)
                        self.assertFalse((gallery_dir / "curated_picks" / "photo.png").exists())

                        # Undo batch delete restores photo.png
                        r_undo1 = client.post(f"{base_url}/api/undo", json={})
                        self.assertEqual(r_undo1.status_code, 200)
                        self.assertEqual(r_undo1.json()["restored"], 1)
                        self.assertTrue((gallery_dir / "curated_picks" / "photo.png").is_file())

                        # 10. Delete folder via API & undo restore (and reject path traversal)
                        r_del_bad = client.post(f"{base_url}/api/delete", json={"folder": "../outside"})
                        self.assertEqual(r_del_bad.status_code, 403)

                        r_del_folder = client.post(
                            f"{base_url}/api/delete",
                            json={"folder": folder_name},
                        )
                        self.assertEqual(r_del_folder.status_code, 200)
                        self.assertFalse((gallery_dir / folder_name).exists())

                        # .trash must not appear in /api/gallery
                        g_after_del = client.get(f"{base_url}/api/gallery").json()
                        self.assertNotIn(".trash", [f["name"] for f in g_after_del["folders"]])
                        self.assertEqual(g_after_del["undo_count"], 1)

                        # Undo folder delete restores folder and its .zip
                        r_undo2 = client.post(f"{base_url}/api/undo", json={})
                        self.assertEqual(r_undo2.status_code, 200)
                        self.assertTrue((gallery_dir / folder_name).is_dir())
                        self.assertTrue((gallery_dir / f"{folder_name}.zip").is_file())

                        # 11. Flush trash permanently clears .trash
                        r_del_again = client.post(
                            f"{base_url}/api/delete",
                            json={"folder": "curated_picks", "file": "photo.png"},
                        )
                        self.assertEqual(r_del_again.status_code, 200)
                        self.assertTrue((gallery_dir / ".trash").is_dir())

                        r_flush = client.post(f"{base_url}/api/flush-trash", json={})
                        self.assertEqual(r_flush.status_code, 200)
                        self.assertEqual(r_flush.json()["cleared"], 1)
                        self.assertGreater(r_flush.json()["bytes_freed"], 0)
                        self.assertFalse((gallery_dir / ".trash").exists())
                        self.assertEqual(client.post(f"{base_url}/api/undo", json={}).status_code, 404)
                finally:
                    web_server.shutdown()
                    web_server.server_close()
        finally:
            gallery_server.shutdown()
            gallery_server.server_close()

    def test_smart_filter_e2e(self) -> None:
        import io
        from PIL import Image

        def make_png(w: int, h: int, color: tuple[int, int, int]) -> bytes:
            b = io.BytesIO()
            Image.new("RGB", (w, h), color=color).save(b, format="PNG")
            return b.getvalue()

        good_photo = make_png(400, 300, (10, 100, 200))
        nav_photo = make_png(400, 300, (200, 100, 10))
        banner = make_png(1200, 150, (50, 200, 50))
        tiny_icon = make_png(64, 64, (150, 50, 150))
        logo_big = make_png(400, 300, (80, 80, 80))

        class _SmartHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/smart":
                    body = (
                        b'<!doctype html><html><body>'
                        b'<nav><img src="/nav-hero.png" /></nav>'
                        b'<main>'
                        b'  <img src="/real-photo.png" />'
                        b'  <img src="/top-promo.png" />'
                        b'  <img src="/tiny.png" />'
                        b'  <img src="/company-logo.png" />'
                        b'</main>'
                        b'</body></html>'
                    )
                    self._send(200, "text/html", body)
                elif self.path == "/nav-hero.png":
                    self._send(200, "image/png", nav_photo)
                elif self.path == "/real-photo.png":
                    self._send(200, "image/png", good_photo)
                elif self.path == "/top-promo.png":
                    self._send(200, "image/png", banner)
                elif self.path == "/tiny.png":
                    self._send(200, "image/png", tiny_icon)
                elif self.path == "/company-logo.png":
                    self._send(200, "image/png", logo_big)
                else:
                    self._send(404, "text/plain", b"404")

            def _send(self, code: int, ct: str, body: bytes) -> None:
                self.send_response(code)
                self.send_header("Content-Type", ct)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), _SmartHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()

        try:
            with tempfile.TemporaryDirectory() as tmp:
                gallery_dir = Path(tmp) / "gallery"
                parser = build_parser()
                args = parser.parse_args(
                    ["--output", str(gallery_dir), "--scrolls", "0", "--smart-filter"]
                )
                url = f"http://127.0.0.1:{port}/smart"
                rc = asyncio.run(scrape_single_url(url, args))
                self.assertEqual(rc, 0)

                saved = list((gallery_dir / url_to_folder_name(url)).iterdir())
                self.assertEqual(len(saved), 1)
                self.assertEqual(saved[0].name, "real-photo.png")
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
