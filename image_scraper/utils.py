"""URL normalization, folder naming, srcset parsing, and image type detection."""

from __future__ import annotations

import base64
import hashlib
import io
import os
import re
import shutil
import zipfile
from pathlib import Path
from urllib.parse import unquote, urljoin, urlparse

WINDOWS_INVALID_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
MULTI_UNDERSCORE = re.compile(r"_+")
WINDOWS_RESERVED_NAMES = {
    "CON",
    "PRN",
    "AUX",
    "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}

CONTENT_TYPE_TO_EXT: dict[str, str] = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "image/avif": ".avif",
    "image/svg+xml": ".svg",
    "image/bmp": ".bmp",
    "image/x-ms-bmp": ".bmp",
    "image/x-icon": ".ico",
    "image/vnd.microsoft.icon": ".ico",
    "image/tiff": ".tiff",
    "image/heic": ".heic",
    "image/heif": ".heif",
}

KNOWN_IMAGE_EXTS = {
    ".jpg",
    ".jpeg",
    ".png",
    ".gif",
    ".webp",
    ".avif",
    ".svg",
    ".bmp",
    ".ico",
    ".tiff",
    ".tif",
    ".heic",
    ".heif",
}

VIDEO_CONTENT_TYPE_TO_EXT: dict[str, str] = {
    "video/mp4": ".mp4",
    "video/webm": ".webm",
    "video/quicktime": ".mov",
    "video/ogg": ".ogv",
    "video/x-m4v": ".m4v",
    "video/x-msvideo": ".avi",
    "video/x-matroska": ".mkv",
    "video/mpeg": ".mpeg",
    "video/3gpp": ".3gp",
}

KNOWN_VIDEO_EXTS = {
    ".mp4",
    ".webm",
    ".mov",
    ".m4v",
    ".ogv",
    ".avi",
    ".mkv",
    ".mpeg",
    ".mpg",
    ".3gp",
}

STREAM_EXTS = {".m3u8", ".mpd"}
STREAM_CONTENT_TYPES = {
    "application/vnd.apple.mpegurl",
    "application/x-mpegurl",
    "audio/mpegurl",
    "audio/x-mpegurl",
    "application/dash+xml",
}


def normalize_url(raw_url: str) -> str:
    """Ensure the URL has an http(s) scheme and a valid network host."""
    cleaned = raw_url.strip()
    if not cleaned:
        raise ValueError("URL cannot be empty.")

    if not re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", cleaned):
        cleaned = f"https://{cleaned}"

    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError(f"Unsupported URL scheme: {parsed.scheme!r}. Use http or https.")
    if not parsed.netloc or "." not in parsed.netloc and parsed.hostname not in {"localhost", "127.0.0.1"}:
        raise ValueError(f"Invalid URL host: {cleaned!r}")

    return cleaned


def _sanitize_segment(text: str, max_len: int = 60) -> str:
    """Sanitize a string into a safe Windows/POSIX filename or folder segment."""
    sanitized = WINDOWS_INVALID_CHARS.sub("_", text)
    sanitized = re.sub(r"\s+", "_", sanitized)
    sanitized = MULTI_UNDERSCORE.sub("_", sanitized).strip("._ ")
    if len(sanitized) > max_len:
        sanitized = sanitized[:max_len].rstrip("._ ")
    if not sanitized or sanitized.upper() in WINDOWS_RESERVED_NAMES:
        sanitized = f"item_{sanitized}" if sanitized else "item"
    return sanitized


def url_to_folder_name(url: str) -> str:
    """Convert a URL into a readable, unique, filesystem-safe folder name."""
    parsed = urlparse(url)
    host = (parsed.netloc or "site").lower()
    if host.startswith("www."):
        host = host[4:]

    path_part = unquote(parsed.path).strip("/")
    query_part = unquote(parsed.query).strip()

    host_safe = _sanitize_segment(host, max_len=40)
    if not path_part and not query_part:
        return host_safe

    slug_source = path_part.replace("/", "_")
    if query_part:
        slug_source = f"{slug_source}_{query_part}" if slug_source else query_part

    slug_safe = _sanitize_segment(slug_source, max_len=36)
    short_hash = hashlib.sha1(url.encode("utf-8")).hexdigest()[:6]
    return f"{host_safe}_{slug_safe}_{short_hash}"


def pick_best_srcset_url(srcset: str, base_url: str = "") -> str | None:
    """Parse an HTML srcset string and return the highest-resolution candidate URL."""
    if not srcset or not srcset.strip():
        return None

    best_url: str | None = None
    best_score = -1.0

    # Split on commas that separate srcset candidates (not commas inside data URIs)
    candidates = re.split(r",\s+(?=\S)", srcset.strip())
    for candidate in candidates:
        parts = candidate.strip().split()
        if not parts:
            continue
        raw_candidate_url = parts[0].rstrip(",")
        if not raw_candidate_url:
            continue

        score = 1.0
        if len(parts) > 1:
            descriptor = parts[1].lower()
            try:
                if descriptor.endswith("w"):
                    score = float(descriptor[:-1])
                elif descriptor.endswith("x"):
                    score = float(descriptor[:-1]) * 1000.0
            except ValueError:
                score = 1.0

        if score >= best_score:
            best_score = score
            best_url = raw_candidate_url

    if best_url and base_url:
        return urljoin(base_url, best_url)
    return best_url


def detect_extension_from_bytes(data: bytes) -> str | None:
    """Identify common image formats from magic bytes."""
    if len(data) < 4:
        return None

    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return ".png"
    if data.startswith(b"\xff\xd8\xff"):
        return ".jpg"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return ".gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return ".webp"
    if len(data) >= 12 and data[4:8] == b"ftyp" and data[8:12] in {b"avif", b"avis"}:
        return ".avif"
    if data.startswith(b"BM"):
        return ".bmp"
    if data.startswith(b"\x00\x00\x01\x00"):
        return ".ico"
    if data.startswith((b"II*\x00", b"MM\x00*")):
        return ".tiff"

    # Check for SVG XML text
    head = data[:512].lstrip()
    if head.startswith(b"<svg") or (head.startswith(b"<?xml") and b"<svg" in head.lower()):
        return ".svg"

    return None


def detect_image_extension(
    content_type: str | None,
    url: str,
    data: bytes,
) -> str | None:
    """Determine the image file extension from headers, bytes, and URL.

    Returns None if the payload does not appear to be an image.
    """
    mime = (content_type or "").split(";")[0].strip().lower()
    if mime in CONTENT_TYPE_TO_EXT:
        # Verify it's not an HTML error page masquerading with a wrong header
        head = data[:64].lstrip().lower()
        if head.startswith((b"<!doctype html", b"<html")):
            return None
        return CONTENT_TYPE_TO_EXT[mime]

    # Reject explicit non-image text/html or json responses
    if mime and (mime.startswith("text/html") or mime.startswith("application/json")):
        return None

    magic_ext = detect_extension_from_bytes(data)
    if magic_ext:
        return magic_ext

    # Fallback to URL path extension if content-type was generic (e.g. octet-stream)
    url_ext = Path(unquote(urlparse(url).path)).suffix.lower()
    if url_ext in KNOWN_IMAGE_EXTS:
        if url_ext == ".jpeg":
            return ".jpg"
        return url_ext

    return None


def is_stream_url(url: str, content_type: str | None = None) -> bool:
    """Return True if the URL or content-type looks like an HLS/DASH video stream."""
    mime = (content_type or "").split(";")[0].strip().lower()
    if mime in STREAM_CONTENT_TYPES:
        return True
    url_ext = Path(unquote(urlparse(url).path)).suffix.lower()
    return url_ext in STREAM_EXTS


def detect_video_extension_from_bytes(data: bytes) -> str | None:
    """Identify common video container formats from magic bytes."""
    if len(data) < 12:
        return None

    # ISO Base Media File Format (MP4, MOV, M4V) — exclude AVIF images
    if data[4:8] == b"ftyp" and data[8:12] not in {b"avif", b"avis"}:
        brand = data[8:12]
        if brand == b"qt  ":
            return ".mov"
        if brand in {b"M4V ", b"M4VH", b"M4VP"}:
            return ".m4v"
        return ".mp4"

    # Matroska / WebM EBML header
    if data.startswith(b"\x1a\x45\xdf\xa3"):
        if b"webm" in data[:64].lower():
            return ".webm"
        return ".mkv"

    # Ogg container
    if data.startswith(b"OggS"):
        return ".ogv"

    # AVI container
    if data[:4] == b"RIFF" and data[8:12] == b"AVI ":
        return ".avi"

    return None


def detect_video_extension(
    content_type: str | None,
    url: str,
    data: bytes,
) -> str | None:
    """Determine the video file extension from headers, bytes, and URL."""
    mime = (content_type or "").split(";")[0].strip().lower()
    if mime in VIDEO_CONTENT_TYPE_TO_EXT:
        head = data[:64].lstrip().lower()
        if head.startswith((b"<!doctype html", b"<html")):
            return None
        return VIDEO_CONTENT_TYPE_TO_EXT[mime]

    if mime and (mime.startswith("text/html") or mime.startswith("application/json")):
        return None

    magic_ext = detect_video_extension_from_bytes(data)
    if magic_ext:
        return magic_ext

    url_ext = Path(unquote(urlparse(url).path)).suffix.lower()
    if url_ext in KNOWN_VIDEO_EXTS:
        return url_ext

    return None


def find_ffmpeg_path() -> str | None:
    """Locate ffmpeg on PATH or inside Playwright's local browser cache."""
    on_path = shutil.which("ffmpeg")
    if on_path:
        return on_path

    local_app_data = os.environ.get("LOCALAPPDATA")
    if local_app_data:
        pw_dir = Path(local_app_data) / "ms-playwright"
        if pw_dir.exists():
            for candidate in sorted(pw_dir.glob("ffmpeg-*/ffmpeg-win64.exe"), reverse=True):
                if candidate.is_file():
                    return str(candidate)
    return None


def parse_allowed_formats(raw: str | None) -> set[str] | None:
    """Parse a comma-separated list of file extensions (e.g. 'jpg,png,webp') into normalized '.ext' forms."""
    if not raw or not raw.strip():
        return None
    formats: set[str] = set()
    for token in re.split(r"[\s,]+", raw.strip()):
        cleaned = token.strip().lower().lstrip(".")
        if not cleaned:
            continue
        if cleaned == "jpeg":
            cleaned = "jpg"
        elif cleaned == "tif":
            cleaned = "tiff"
        formats.add(f".{cleaned}")
    return formats or None


def get_image_dimensions(data: bytes, ext: str) -> tuple[int, int] | None:
    """Return (width, height) for raster image bytes using Pillow, or None if unavailable."""
    if ext.lower() == ".svg":
        return None
    try:
        from PIL import Image

        with Image.open(io.BytesIO(data)) as img:
            return img.size
    except Exception:
        return None


def load_netscape_cookies(path: Path) -> list[dict[str, object]]:
    """Parse a Netscape cookies.txt file into Playwright-compatible cookie dicts."""
    cookies: list[dict[str, object]] = []
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        http_only = False
        if line.startswith("#HttpOnly_"):
            http_only = True
            line = line[len("#HttpOnly_"):]
        elif line.startswith("#"):
            continue

        parts = line.split("\t")
        if len(parts) < 7:
            continue

        domain, _flag, cookie_path, secure_str, expires_str, name, value = parts[:7]
        if not name or not domain:
            continue

        cookie: dict[str, object] = {
            "name": name,
            "value": value,
            "domain": domain,
            "path": cookie_path or "/",
            "secure": secure_str.upper() == "TRUE",
            "httpOnly": http_only,
        }
        try:
            expires_val = int(expires_str)
            if expires_val > 0:
                cookie["expires"] = expires_val
        except ValueError:
            pass

        cookies.append(cookie)
    return cookies


def convert_image_bytes(data: bytes, current_ext: str, target_format: str) -> tuple[bytes, str]:
    """Convert raster image bytes to target_format ('jpg', 'png', or 'webp') using Pillow.

    Leaves SVG and animated GIFs unchanged, and returns original bytes if already in target format.
    """
    fmt = target_format.strip().lower().lstrip(".")
    if fmt == "jpeg":
        fmt = "jpg"
    if fmt not in {"jpg", "png", "webp"}:
        return data, current_ext

    target_ext = f".{fmt}"
    if current_ext.lower() == ".svg" or current_ext.lower() == target_ext:
        return data, current_ext

    try:
        from PIL import Image

        with Image.open(io.BytesIO(data)) as img:
            # Preserve animated GIFs / WebPs rather than flattening them to a single frame
            if getattr(img, "is_animated", False) and getattr(img, "n_frames", 1) > 1:
                return data, current_ext

            out = io.BytesIO()
            if fmt == "jpg":
                if img.mode in {"RGBA", "LA"} or (img.mode == "P" and "transparency" in img.info):
                    rgba = img.convert("RGBA")
                    bg = Image.new("RGB", rgba.size, (255, 255, 255))
                    bg.paste(rgba, mask=rgba.split()[-1])
                    rgb = bg
                else:
                    rgb = img.convert("RGB")
                rgb.save(out, format="JPEG", quality=92, optimize=True)
            elif fmt == "png":
                img.save(out, format="PNG", optimize=True)
            else:
                img.save(out, format="WEBP", quality=90)
            return out.getvalue(), target_ext
    except Exception:
        return data, current_ext


def decode_data_uri(data_uri: str) -> tuple[bytes, str] | None:
    """Decode a data:image/... URI into (raw_bytes, extension)."""
    match = re.match(r"^data:(image/[a-zA-Z0-9.+-]+)(;[^,]*)?,(.*)$", data_uri, re.DOTALL)
    if not match:
        return None

    mime = match.group(1).lower()
    params = (match.group(2) or "").lower()
    payload = match.group(3)

    ext = CONTENT_TYPE_TO_EXT.get(mime)
    if not ext:
        return None

    try:
        if ";base64" in params:
            raw = base64.b64decode(payload, validate=False)
        else:
            raw = unquote(payload).encode("utf-8")
    except Exception:
        return None

    if not raw:
        return None

    return raw, ext


def build_unique_filepath(
    dest_dir: Path,
    url: str,
    ext: str,
    index: int,
    *,
    sequential: bool = False,
) -> Path:
    """Build a unique, safe output file path inside dest_dir."""
    if sequential:
        num = max(1, index)
        candidate = dest_dir / f"{num:03d}{ext}"
        while candidate.exists():
            num += 1
            candidate = dest_dir / f"{num:03d}{ext}"
        return candidate

    if url.startswith("data:"):
        stem = f"inline_image_{index:03d}"
    else:
        raw_name = Path(unquote(urlparse(url).path)).stem
        stem = _sanitize_segment(raw_name, max_len=64) if raw_name else f"image_{index:03d}"
        if stem == "item":
            stem = f"image_{index:03d}"

    candidate = dest_dir / f"{stem}{ext}"
    counter = 2
    while candidate.exists():
        candidate = dest_dir / f"{stem}_{counter}{ext}"
        counter += 1
    return candidate


def parse_playwright_proxy(proxy_url: str) -> dict[str, str]:
    """Convert a proxy URL (http://user:pass@host:port or socks5://...) into a Playwright proxy dict."""
    cleaned = proxy_url.strip()
    if not cleaned:
        raise ValueError("Proxy URL cannot be empty.")
    if "://" not in cleaned:
        cleaned = f"http://{cleaned}"
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https", "socks5", "socks5h"} or not parsed.hostname:
        raise ValueError(f"Invalid proxy URL: {proxy_url!r}")

    port_part = f":{parsed.port}" if parsed.port else ""
    scheme = "socks5" if parsed.scheme == "socks5h" else parsed.scheme
    result: dict[str, str] = {"server": f"{scheme}://{parsed.hostname}{port_part}"}
    if parsed.username:
        result["username"] = unquote(parsed.username)
    if parsed.password:
        result["password"] = unquote(parsed.password)
    return result


def zip_folder(folder: Path) -> Path:
    """Pack all files inside folder into '<folder.name>.zip' alongside folder."""
    if not folder.is_dir():
        raise FileNotFoundError(f"Folder not found: {folder}")
    zip_path = folder.parent / f"{folder.name}.zip"
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for item in sorted(folder.rglob("*")):
            if item.is_file():
                zf.write(item, arcname=item.relative_to(folder))
    return zip_path


def parse_http_headers(raw_headers: list[str] | None) -> dict[str, str]:
    """Parse a list of 'Key: Value' strings into a dictionary of HTTP headers."""
    parsed: dict[str, str] = {}
    if not raw_headers:
        return parsed
    for entry in raw_headers:
        if ":" not in entry:
            raise ValueError(f"Invalid header {entry!r}. Expected 'Key: Value'.")
        key, value = entry.split(":", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            raise ValueError(f"Header name cannot be empty in {entry!r}.")
        parsed[key] = value
    return parsed


SMART_FILTER_JUNK_URL_RE = re.compile(
    r"(?:^|[/_\-.])("
    r"favicon|icons?|logos?|sprites?|avatars?|emojis?|badges?|banners?|"
    r"ads?|advert|pixel|track(?:er|ing)|spinner|load(?:er|ing)|placeholder|btn|button"
    r")(?:$|[/_\-.0-9])",
    re.IGNORECASE,
)


def smart_filter_image_reason(url: str, ext: str, data: bytes) -> str | None:
    """Return a skip reason if an image looks like UI chrome, an icon, or an ad banner, else None."""
    low_ext = ext.lower()
    if low_ext in {".ico", ".svg"}:
        return f"smart-filter: UI format ({low_ext})"

    if not url.startswith("data:"):
        url_path = unquote(urlparse(url).path)
        if SMART_FILTER_JUNK_URL_RE.search(url_path):
            return "smart-filter: UI/icon/banner URL pattern"

    dims = get_image_dimensions(data, low_ext)
    if dims is not None:
        w, h = dims
        if w < 200 or h < 200 or (w * h) < 50_000:
            return f"smart-filter: small image ({w}x{h})"
        aspect = max(w / h, h / w) if w > 0 and h > 0 else 999.0
        if aspect > 3.5:
            return f"smart-filter: banner/skyscraper aspect ratio ({w}x{h})"

    return None
