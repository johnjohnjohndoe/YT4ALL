import os
import re
import time
import socket
import shutil
import asyncio
import secrets
import tempfile
import ipaddress
import urllib.parse
import urllib.request
from collections import defaultdict, deque
from typing import Dict, Any, Optional

from fastapi import FastAPI, HTTPException, Query, Request, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import yt_dlp

# =============================================================================
# CONFIGURATION (Override with Environment Variables on Render if needed)
# =============================================================================
ENV = os.getenv("ENV", "production").lower()
ALLOWED_ORIGINS = [
    o.strip()
    for o in os.getenv(
        "ALLOWED_ORIGINS",
        "https://yt4all.online,https://www.yt4all.online,http://localhost:8000,http://127.0.0.1:8000",
    ).split(",")
    if o.strip()
]
# Keep concurrency low (2) on Render's 512 MB free tier to prevent out-of-memory restarts
MAX_CONCURRENT_DOWNLOADS = int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "2"))
MAX_DURATION_SECONDS = int(os.getenv("MAX_DURATION_SECONDS", "7200"))  # 2 hours
MAX_FILESIZE_BYTES = int(os.getenv("MAX_FILESIZE_MB", "250")) * 1024 * 1024  # 250 MB cap
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "1200"))  # 20 minutes
READY_FILE_TTL_SECONDS = int(os.getenv("READY_FILE_TTL_SECONDS", "300"))  # 5 minutes
CACHE_MAX_ITEMS = 500

INFO_RATE_LIMIT = 15       # requests per minute per IP
DOWNLOAD_RATE_LIMIT = 5    # downloads per minute per IP

# Optional yt-dlp overrides (set via Render Environment Variables — no code edits needed)
YTDLP_VERBOSE = os.getenv("YTDLP_VERBOSE", "false").lower() in ("1", "true", "yes")
YT_PLAYER_CLIENTS = [
    c.strip() for c in os.getenv("YT_PLAYER_CLIENTS", "").split(",") if c.strip()
]
YT_PROXY = os.getenv("YT_PROXY", "").strip()


def find_deno_binary() -> Optional[str]:
    found = shutil.which("deno")
    if found:
        return found
    try:
        import deno
        return deno.find_deno_bin()
    except Exception:
        return None


def find_cookie_file() -> Optional[str]:
    for candidate in ("/etc/secrets/cookies.txt", "cookies.txt"):
        if os.path.isfile(candidate):
            return candidate
    return None


HAS_FFMPEG = shutil.which("ffmpeg") is not None
DENO_BIN = find_deno_binary()

app = FastAPI(
    title="YT4All Video Downloader",
    docs_url=None if ENV == "production" else "/docs",
    redoc_url=None if ENV == "production" else "/redoc",
    openapi_url=None if ENV == "production" else "/openapi.json",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type"],
)

os.makedirs("public", exist_ok=True)
app.mount("/static", StaticFiles(directory="public"), name="static")

# =============================================================================
# IN-MEMORY STATE (Rate Limiting, Metadata Cache, Ready Files, Concurrency)
# =============================================================================
download_semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)
info_cache: Dict[str, Dict[str, Any]] = {}
ready_files: Dict[str, Dict[str, Any]] = {}
rate_buckets: Dict[str, deque] = defaultdict(deque)


def build_ytdlp_base_opts() -> Dict[str, Any]:
    opts: Dict[str, Any] = {
        "verbose": YTDLP_VERBOSE,
        "quiet": not YTDLP_VERBOSE,
        "no_warnings": not YTDLP_VERBOSE,
        "noplaylist": True,
        "sleep_requests": 1,
        "socket_timeout": 20,
        "retries": 2,
    }
    if DENO_BIN:
        opts["js_runtimes"] = {"deno": {"path": DENO_BIN}}
    cookie_file = find_cookie_file()
    if cookie_file:
        opts["cookiefile"] = cookie_file
    if YT_PLAYER_CLIENTS:
        opts["extractor_args"] = {
            "youtube": {"player_client": YT_PLAYER_CLIENTS}
        }
    if YT_PROXY:
        opts["proxy"] = YT_PROXY
    return opts


def get_client_ip(request: Request) -> str:
    cf_ip = request.headers.get("cf-connecting-ip")
    if cf_ip:
        return cf_ip.strip()
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def enforce_rate_limit(ip: str, bucket: str, max_requests: int, window_sec: int = 60):
    now = time.time()
    if len(rate_buckets) > 2000:
        stale_keys = [k for k, dq in rate_buckets.items() if not dq or now - dq[-1] > window_sec]
        for k in stale_keys:
            rate_buckets.pop(k, None)

    key = f"{bucket}:{ip}"
    q = rate_buckets[key]
    while q and now - q[0] > window_sec:
        q.popleft()
    if len(q) >= max_requests:
        raise HTTPException(
            status_code=429,
            detail="Too many requests. Please wait a minute and try again.",
        )
    q.append(now)


def validate_public_url(raw_url: str) -> str:
    url = raw_url.strip()
    if not url or len(url) > 2048:
        raise HTTPException(status_code=400, detail="Please provide a valid URL.")

    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise HTTPException(status_code=400, detail="Only valid http:// or https:// links are allowed.")

    host = parsed.hostname.lower()
    if host in ("localhost", "localhost.localdomain") or host.endswith(".local") or host.endswith(".internal"):
        raise HTTPException(status_code=400, detail="Invalid or restricted host.")

    # SSRF protection: resolve DNS and reject private/loopback/link-local/unspecified IPs
    try:
        infos = socket.getaddrinfo(host, None)
        for info in infos:
            ip_str = info[4][0]
            ip_obj = ipaddress.ip_address(ip_str)
            if (
                ip_obj.is_private
                or ip_obj.is_loopback
                or ip_obj.is_link_local
                or ip_obj.is_multicast
                or ip_obj.is_reserved
                or ip_obj.is_unspecified
            ):
                raise HTTPException(status_code=400, detail="Restricted network address.")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=400, detail="Could not resolve the provided domain.")

    return url


def is_youtube_url(raw_url: str) -> bool:
    host = (urllib.parse.urlparse(raw_url.strip()).hostname or "").lower()
    return (
        host in ("youtu.be", "youtube.com", "youtube-nocookie.com")
        or host.endswith(".youtube.com")
        or host.endswith(".youtube-nocookie.com")
    )


def guess_media_type(filepath: str) -> str:
    ext = os.path.splitext(filepath)[1].lower()
    return {
        ".mp4": "video/mp4",
        ".webm": "video/webm",
        ".mkv": "video/x-matroska",
        ".mov": "video/quicktime",
        ".mp3": "audio/mpeg",
        ".m4a": "audio/mp4",
        ".ogg": "audio/ogg",
        ".wav": "audio/wav",
    }.get(ext, "application/octet-stream")


def sanitize_filename(name: str, fallback: str = "yt4all-video.mp4") -> str:
    base, ext = os.path.splitext(name or "")
    base = re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", base).strip()
    base = re.sub(r"\s+", " ", base)[:80].strip(". ")
    ext = re.sub(r"[^a-zA-Z0-9.]", "", ext).lower()
    if not base:
        return fallback
    if not ext or len(ext) > 6:
        ext = os.path.splitext(fallback)[1] or ".mp4"
    return f"{base}{ext}"


def cleanup_dir(path: str):
    shutil.rmtree(path, ignore_errors=True)


def cleanup_ready_file(token: str):
    entry = ready_files.pop(token, None)
    if entry:
        cleanup_dir(entry["tmp_dir"])


def cleanup_expired_ready_files():
    cutoff = time.time() - READY_FILE_TTL_SECONDS
    expired = [tok for tok, info in ready_files.items() if info["ts"] < cutoff]
    for tok in expired:
        cleanup_ready_file(tok)


def cleanup_stale_temp_dirs():
    active_dirs = {entry["tmp_dir"] for entry in ready_files.values()}
    tmp_root = tempfile.gettempdir()
    cutoff = time.time() - 900  # 15 minutes
    try:
        for entry in os.listdir(tmp_root):
            if entry.startswith("yt4all_"):
                full_path = os.path.join(tmp_root, entry)
                if full_path in active_dirs:
                    continue
                if os.path.isdir(full_path) and os.path.getmtime(full_path) < cutoff:
                    shutil.rmtree(full_path, ignore_errors=True)
    except Exception:
        pass


def unwrap_single_entry(info: Any) -> Dict[str, Any]:
    if not info:
        raise HTTPException(status_code=400, detail="No video metadata returned.")
    if info.get("_type") == "playlist" and info.get("entries"):
        entries = [e for e in info["entries"] if e]
        if not entries:
            raise HTTPException(status_code=400, detail="No downloadable video found in this link.")
        return entries[0]
    return info


@app.on_event("startup")
async def start_background_cleaner():
    print(
        f"[YT4All Startup] yt-dlp={yt_dlp.version.__version__} | "
        f"deno={DENO_BIN or 'MISSING'} | "
        f"ffmpeg={'OK' if HAS_FFMPEG else 'MISSING'} | "
        f"cookies={find_cookie_file() or 'NONE'} | "
        f"player_clients={YT_PLAYER_CLIENTS or 'default'} | "
        f"proxy={'SET' if YT_PROXY else 'NONE'} | "
        f"max_concurrent={MAX_CONCURRENT_DOWNLOADS} | "
        f"max_mb={MAX_FILESIZE_BYTES // (1024 * 1024)}",
        flush=True,
    )

    async def cleaner_loop():
        while True:
            await asyncio.sleep(180)
            cleanup_expired_ready_files()
            cleanup_stale_temp_dirs()

    asyncio.create_task(cleaner_loop())


# =============================================================================
# STATIC & PWA ROUTES
# =============================================================================
@app.api_route("/", methods=["GET", "HEAD"])
def serve_home():
    return FileResponse("public/index.html")


@app.get("/manifest.json")
def serve_manifest():
    return FileResponse("public/manifest.json", media_type="application/manifest+json")


@app.get("/sw.js")
def serve_sw():
    return FileResponse("public/sw.js", media_type="application/javascript")


@app.get("/health")
def health():
    return {
        "status": "ok",
        "active_slots_free": download_semaphore._value,
        "ffmpeg": HAS_FFMPEG,
    }


# =============================================================================
# VIDEO INFO API (With Caching + 4K/8K Rewarded Unlock Options)
# =============================================================================
class FetchRequest(BaseModel):
    url: str


def extract_video_metadata(url: str) -> Dict[str, Any]:
    ydl_opts = build_ytdlp_base_opts()
    ydl_opts["skip_download"] = True

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        raw_info = ydl.extract_info(url, download=False)
    info = unwrap_single_entry(raw_info)

    if info.get("is_live"):
        raise HTTPException(status_code=400, detail="Live streams cannot be downloaded.")

    duration = info.get("duration") or 0
    if duration and duration > MAX_DURATION_SECONDS:
        raise HTTPException(
            status_code=400,
            detail="Videos longer than 2 hours are not supported on this server.",
        )

    real_formats = []
    seen_heights = set()

    # Prefer combined video+audio (progressive) formats at each height before higher-bitrate DASH streams
    sorted_formats = sorted(
        info.get("formats") or [],
        key=lambda x: (
            x.get("height") or 0,
            1 if (x.get("acodec") not in (None, "none")) else 0,
            1 if x.get("ext") == "mp4" else 0,
            x.get("tbr") or 0,
        ),
        reverse=True,
    )

    for f in sorted_formats:
        ext = (f.get("ext") or "").lower()
        height = f.get("height")
        vcodec = f.get("vcodec")
        acodec = f.get("acodec")
        filesize = f.get("filesize") or f.get("filesize_approx") or 0

        if filesize and filesize > MAX_FILESIZE_BYTES:
            continue

        has_video = vcodec not in (None, "none")
        has_both = has_video and (acodec not in (None, "none"))

        if ext in ("mp4", "webm") and has_video and height and height not in seen_heights:
            seen_heights.add(height)
            kind = "video+audio" if has_both else "video"
            size_mb = f"~{round(filesize / (1024 * 1024), 1)} MB" if filesize else "Auto size"
            protocol = (f.get("protocol") or "").lower()
            # Only treat plain HTTP/HTTPS progressive MP4 files as direct CDN links (never DASH/HLS manifests)
            direct_url = (
                f.get("url")
                if (has_both and ext == "mp4" and protocol in ("http", "https") and f.get("url"))
                else None
            )

            real_formats.append({
                "format_id": f["format_id"],
                "height": height,
                "label": (
                    f"{height}p Full HD"
                    if height == 1080
                    else (f"{height}p HD" if height >= 720 else f"{height}p")
                ),
                "ext": "MP4",
                "kind": kind,
                "size": size_mb,
                "requires_ad": height > 1080,
                "badge": (
                    "Watch Ad to Unlock"
                    if height > 1080
                    else ("Recommended" if height == 1080 else ("Fast" if height == 720 else ""))
                ),
                "direct_url": direct_url,
            })

    # Fallback if extractor didn't list per-height MP4/WebM formats
    if not real_formats:
        real_formats.append({
            "format_id": "best",
            "height": 0,
            "label": "Best Available Quality",
            "ext": "MP4",
            "kind": "video+audio",
            "size": "Auto size",
            "requires_ad": False,
            "badge": "Recommended",
            "direct_url": None,
        })

    max_height = real_formats[0]["height"]
    best_real_format_id = real_formats[0]["format_id"]

    final_formats = []
    if max_height > 0 and max_height <= 1080:
        final_formats.append({
            "format_id": best_real_format_id,
            "height": 4320,
            "label": "8K Ultra HD (Max Available)",
            "ext": "MP4",
            "kind": "video+audio",
            "size": "Maximum Quality",
            "requires_ad": True,
            "badge": "Watch Ad to Unlock",
            "direct_url": None,
        })
        final_formats.append({
            "format_id": best_real_format_id,
            "height": 2160,
            "label": "4K Ultra HD (Max Available)",
            "ext": "MP4",
            "kind": "video+audio",
            "size": "Maximum Quality",
            "requires_ad": True,
            "badge": "Watch Ad to Unlock",
            "direct_url": None,
        })
    elif max_height > 1080 and max_height < 4320:
        final_formats.append({
            "format_id": best_real_format_id,
            "height": 4320,
            "label": "8K Ultra HD (Max Available)",
            "ext": "MP4",
            "kind": "video+audio",
            "size": "Maximum Quality",
            "requires_ad": True,
            "badge": "Watch Ad to Unlock",
            "direct_url": None,
        })

    for rf in real_formats[:6]:
        final_formats.append(rf)

    # Always include Audio Only option
    final_formats.append({
        "format_id": "bestaudio",
        "height": 0,
        "label": "Audio Only (MP3)" if HAS_FFMPEG else "Audio Only (Best Available)",
        "ext": "MP3" if HAS_FFMPEG else "M4A",
        "kind": "audio",
        "size": "High Bitrate",
        "requires_ad": False,
        "badge": "Audio",
        "direct_url": None,
    })

    return {
        "title": info.get("title") or "Video",
        "thumbnail": info.get("thumbnail") or "",
        "duration": info.get("duration_string") or "",
        "extractor": info.get("extractor_key") or "Web",
        "max_real_height": max_height,
        "formats": final_formats,
    }


@app.post("/api/info")
async def get_video_info(payload: FetchRequest, request: Request):
    ip = get_client_ip(request)
    enforce_rate_limit(ip, "info", INFO_RATE_LIMIT)
    url = validate_public_url(payload.url)

    now = time.time()
    cached = info_cache.get(url)
    if cached and (now - cached["ts"] < CACHE_TTL_SECONDS):
        return JSONResponse(cached["data"])

    try:
        data = await asyncio.to_thread(extract_video_metadata, url)
    except HTTPException:
        raise
    except Exception as e:
        err_text = str(e)
        print(f"[YT4All /api/info ERROR] url={url} err={err_text}", flush=True)
        if is_youtube_url(url) and not YT_PROXY and not find_cookie_file():
            if any(tok in err_text for tok in ("429", "403", "Failed to extract any player response", "Sign in to confirm")):
                raise HTTPException(
                    status_code=400,
                    detail="YouTube blocked this server IP. Use the hosted YouTube button on the homepage, or configure YT_PROXY / cookies.txt in Render.",
                )
        raise HTTPException(status_code=400, detail=f"Could not fetch video info: {err_text}")

    if len(info_cache) >= CACHE_MAX_ITEMS:
        oldest_key = min(info_cache, key=lambda k: info_cache[k]["ts"])
        info_cache.pop(oldest_key, None)

    info_cache[url] = {"ts": now, "data": data}
    return JSONResponse(data)


# =============================================================================
# DOWNLOAD & THUMBNAIL ENDPOINTS (No More download.json Errors)
# =============================================================================
def run_ytdlp_download(url: str, format_id: str, kind: str, tmp_dir: str) -> str:
    outtmpl = os.path.join(tmp_dir, "%(title).80s.%(ext)s")
    ydl_opts = build_ytdlp_base_opts()
    ydl_opts["outtmpl"] = outtmpl
    ydl_opts["max_filesize"] = MAX_FILESIZE_BYTES

    if kind == "audio" or format_id == "bestaudio":
        ydl_opts["format"] = "bestaudio/best"
        if HAS_FFMPEG:
            ydl_opts["postprocessors"] = [{
                "key": "FFmpegExtractAudio",
                "preferredcodec": "mp3",
                "preferredquality": "192",
            }]
    elif HAS_FFMPEG:
        if format_id and format_id != "best":
            ydl_opts["format"] = (
                f"{format_id}[acodec!=none][vcodec!=none]/"
                f"{format_id}+bestaudio/"
                "best[ext=mp4][acodec!=none][vcodec!=none]/"
                "bestvideo+bestaudio/best"
            )
        else:
            ydl_opts["format"] = (
                "best[ext=mp4][acodec!=none][vcodec!=none]/"
                "bestvideo+bestaudio/best"
            )
        ydl_opts["merge_output_format"] = "mp4"
    else:
        if format_id and format_id != "best":
            ydl_opts["format"] = (
                f"{format_id}[acodec!=none][vcodec!=none]/"
                "best[ext=mp4][acodec!=none][vcodec!=none]/"
                "best[acodec!=none][vcodec!=none]/best"
            )
        else:
            ydl_opts["format"] = (
                "best[ext=mp4][acodec!=none][vcodec!=none]/"
                "best[acodec!=none][vcodec!=none]/best"
            )

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        raw_info = ydl.extract_info(url, download=True)
        info = unwrap_single_entry(raw_info)

        requested = info.get("requested_downloads") or []
        if requested and requested[0].get("filepath") and os.path.exists(requested[0]["filepath"]):
            return requested[0]["filepath"]

        filename = ydl.prepare_filename(info)
        if kind == "audio" or format_id == "bestaudio":
            mp3_path = os.path.splitext(filename)[0] + ".mp3"
            if os.path.exists(mp3_path):
                return mp3_path
        if os.path.exists(filename):
            return filename
        mp4_path = os.path.splitext(filename)[0] + ".mp4"
        if os.path.exists(mp4_path):
            return mp4_path

        # Final fallback: pick largest downloaded file inside tmp_dir
        candidates = [
            os.path.join(tmp_dir, f)
            for f in os.listdir(tmp_dir)
            if os.path.isfile(os.path.join(tmp_dir, f)) and not f.endswith((".part", ".ytdl"))
        ]
        if candidates:
            return max(candidates, key=os.path.getsize)
        return filename


@app.get("/api/file/{token}")
async def serve_ready_file(token: str):
    if not re.fullmatch(r"[A-Za-z0-9_-]{16,64}", token):
        raise HTTPException(status_code=404, detail="Invalid download link.")
    entry = ready_files.get(token)
    if not entry or not os.path.exists(entry["path"]):
        cleanup_ready_file(token)
        raise HTTPException(status_code=404, detail="Download link expired. Please tap Download again.")
    return FileResponse(
        path=entry["path"],
        filename=entry["filename"],
        media_type=guess_media_type(entry["path"]),
    )


@app.get("/api/download")
async def download_video(
    request: Request,
    background_tasks: BackgroundTasks,
    url: str = Query(...),
    format_id: str = Query("best"),
    kind: str = Query("video+audio"),
    mode: str = Query("redirect"),
):
    ip = get_client_ip(request)
    enforce_rate_limit(ip, "download", DOWNLOAD_RATE_LIMIT)
    clean_url = validate_public_url(url)
    cleanup_expired_ready_files()

    # Zero-bandwidth shortcut: if a matching cached progressive MP4 URL exists, return it directly
    cached = info_cache.get(clean_url)
    if cached and kind != "audio":
        cached_title = cached["data"].get("title") or "yt4all-video"
        for fmt in cached["data"].get("formats", []):
            if fmt.get("format_id") == format_id and fmt.get("direct_url"):
                direct_link = fmt["direct_url"]
                safe_name = sanitize_filename(f"{cached_title}.mp4", "yt4all-video.mp4")
                if mode == "json":
                    return JSONResponse({"url": direct_link, "filename": safe_name, "direct": True})
                return RedirectResponse(url=direct_link, status_code=302)

    tmp_dir = tempfile.mkdtemp(prefix="yt4all_")
    try:
        async with download_semaphore:
            filename = await asyncio.to_thread(run_ytdlp_download, clean_url, format_id, kind, tmp_dir)
    except HTTPException:
        cleanup_dir(tmp_dir)
        raise
    except Exception as e:
        cleanup_dir(tmp_dir)
        print(f"[YT4All /api/download ERROR] url={clean_url} fmt={format_id} err={e}", flush=True)
        raise HTTPException(status_code=500, detail=f"Download failed: {str(e)}")

    if not filename or not os.path.exists(filename) or os.path.getsize(filename) < 1024:
        cleanup_dir(tmp_dir)
        raise HTTPException(status_code=500, detail="Processed file is empty or missing.")

    default_ext = ".mp3" if (kind == "audio" and HAS_FFMPEG) else os.path.splitext(filename)[1] or ".mp4"
    safe_name = sanitize_filename(os.path.basename(filename), f"yt4all-video{default_ext}")

    if mode == "json":
        token = secrets.token_urlsafe(16)
        ready_files[token] = {
            "path": filename,
            "filename": safe_name,
            "tmp_dir": tmp_dir,
            "ts": time.time(),
        }
        return JSONResponse({"url": f"/api/file/{token}", "filename": safe_name, "direct": False})

    background_tasks.add_task(cleanup_dir, tmp_dir)
    return FileResponse(
        path=filename,
        filename=safe_name,
        media_type=guess_media_type(filename),
    )


@app.get("/api/thumbnail")
async def download_thumbnail(request: Request, url: str = Query(...)):
    ip = get_client_ip(request)
    enforce_rate_limit(ip, "info", INFO_RATE_LIMIT)
    clean_url = validate_public_url(url)

    def fetch_bytes():
        req = urllib.request.Request(clean_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            final_url = resp.geturl()
            if final_url and final_url != clean_url:
                validate_public_url(final_url)
            ctype = (resp.headers.get("Content-Type") or "image/jpeg").split(";")[0].strip().lower()
            if not ctype.startswith("image/"):
                raise HTTPException(status_code=400, detail="URL is not a valid image.")
            data = resp.read(10 * 1024 * 1024)  # 10 MB max
            if not data:
                raise HTTPException(status_code=400, detail="Thumbnail image was empty.")
            return data, ctype

    try:
        img_bytes, content_type = await asyncio.to_thread(fetch_bytes)
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=400, detail="Could not download thumbnail.")

    ext = "png" if "png" in content_type else ("webp" if "webp" in content_type else "jpg")
    return StreamingResponse(
        iter([img_bytes]),
        media_type=content_type,
        headers={"Content-Disposition": f'attachment; filename="yt4all-thumbnail.{ext}"'},
    )
