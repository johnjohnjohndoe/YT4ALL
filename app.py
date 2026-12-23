import os
import time
import socket
import shutil
import asyncio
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
# CONFIGURATION (Can be overridden with Environment Variables on Render)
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
MAX_CONCURRENT_DOWNLOADS = int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "4"))
MAX_DURATION_SECONDS = int(os.getenv("MAX_DURATION_SECONDS", "7200"))  # 2 hours
MAX_FILESIZE_BYTES = int(os.getenv("MAX_FILESIZE_MB", "500")) * 1024 * 1024  # 500 MB
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "1200"))  # 20 minutes
CACHE_MAX_ITEMS = 500

INFO_RATE_LIMIT = 15       # requests per minute per IP
DOWNLOAD_RATE_LIMIT = 5    # downloads per minute per IP

# Optional yt-dlp debugging & network overrides (set via Render Environment Variables)
YTDLP_VERBOSE = os.getenv("YTDLP_VERBOSE", "true").lower() in ("1", "true", "yes")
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
# IN-MEMORY STATE (Rate Limiting, Metadata Cache, Concurrency Limiter)
# =============================================================================
download_semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)
info_cache: Dict[str, Dict[str, Any]] = {}
rate_buckets: Dict[str, deque] = defaultdict(deque)


def build_ytdlp_base_opts() -> Dict[str, Any]:
    opts: Dict[str, Any] = {
        "verbose": YTDLP_VERBOSE,
        "quiet": not YTDLP_VERBOSE,
        "no_warnings": not YTDLP_VERBOSE,
        "noplaylist": True,
        "sleep_requests": 1,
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
    # Support Cloudflare and Render reverse proxy headers
    cf_ip = request.headers.get("cf-connecting-ip")
    if cf_ip:
        return cf_ip.strip()
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def enforce_rate_limit(ip: str, bucket: str, max_requests: int, window_sec: int = 60):
    now = time.time()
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

    # SSRF protection: resolve DNS and reject private/loopback/link-local IPs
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
            ):
                raise HTTPException(status_code=400, detail="Restricted network address.")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=400, detail="Could not resolve the provided domain.")

    return url


def cleanup_dir(path: str):
    shutil.rmtree(path, ignore_errors=True)


def cleanup_stale_temp_dirs():
    tmp_root = tempfile.gettempdir()
    cutoff = time.time() - 900  # 15 minutes
    try:
        for entry in os.listdir(tmp_root):
            if entry.startswith("yt4all_"):
                full_path = os.path.join(tmp_root, entry)
                if os.path.isdir(full_path) and os.path.getmtime(full_path) < cutoff:
                    shutil.rmtree(full_path, ignore_errors=True)
    except Exception:
        pass


@app.on_event("startup")
async def start_background_cleaner():
    print(
        f"[YT4All Startup] yt-dlp={yt_dlp.version.__version__} | "
        f"deno={DENO_BIN or 'MISSING'} | "
        f"ffmpeg={'OK' if HAS_FFMPEG else 'MISSING'} | "
        f"cookies={find_cookie_file() or 'NONE'} | "
        f"player_clients={YT_PLAYER_CLIENTS or 'default'} | "
        f"proxy={'SET' if YT_PROXY else 'NONE'}",
        flush=True,
    )

    async def cleaner_loop():
        while True:
            await asyncio.sleep(600)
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
    return {"status": "ok", "active_slots_free": download_semaphore._value}


# =============================================================================
# VIDEO INFO API (With Caching + 4K/8K Rewarded Unlock Options)
# =============================================================================
class FetchRequest(BaseModel):
    url: str


def extract_video_metadata(url: str) -> Dict[str, Any]:
    ydl_opts = build_ytdlp_base_opts()
    ydl_opts["skip_download"] = True

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=False)

    if not info:
        raise HTTPException(status_code=400, detail="No video metadata returned.")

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

    for f in sorted(
        info.get("formats") or [],
        key=lambda x: (x.get("height") or 0, x.get("tbr") or 0),
        reverse=True,
    ):
        ext = f.get("ext", "")
        height = f.get("height")
        vcodec = f.get("vcodec", "none")
        acodec = f.get("acodec", "none")
        filesize = f.get("filesize") or f.get("filesize_approx") or 0

        if filesize and filesize > MAX_FILESIZE_BYTES:
            continue

        if ext in ("mp4", "webm") and vcodec != "none" and height and height not in seen_heights:
            seen_heights.add(height)
            has_both = acodec != "none"
            kind = "video+audio" if has_both else "video"
            size_mb = f"~{round(filesize / (1024 * 1024), 1)} MB" if filesize else "Auto size"
            protocol = f.get("protocol") or ""
            direct_url = (
                f.get("url")
                if (has_both and ext == "mp4" and protocol.startswith("http"))
                else None
            )

            real_formats.append({
                "format_id": f["format_id"],
                "height": height,
                "label": f"{height}p Full HD" if height == 1080 else (f"{height}p HD" if height >= 720 else f"{height}p"),
                "ext": "MP4",
                "kind": kind,
                "size": size_mb,
                "requires_ad": height > 1080,
                "badge": "Watch Ad to Unlock" if height > 1080 else ("Recommended" if height == 1080 else ("Fast" if height == 720 else "")),
                "direct_url": direct_url,
            })

    max_height = real_formats[0]["height"] if real_formats else 0
    best_real_format_id = real_formats[0]["format_id"] if real_formats else "best"

    final_formats = []

    # Rewarded Ad Ultra HD Tiers:
    # Always offer 8K and 4K unlock tiers; if source is <= 1080p, they map to the max real quality available
    if max_height <= 1080:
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
    elif max_height < 4320:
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
        "title": info.get("title", "Video"),
        "thumbnail": info.get("thumbnail", ""),
        "duration": info.get("duration_string", ""),
        "extractor": info.get("extractor_key", "Web"),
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
        print(f"[YT4All /api/info ERROR] url={url} err={e}", flush=True)
        raise HTTPException(status_code=400, detail=f"Could not fetch video info: {str(e)}")

    if len(info_cache) >= CACHE_MAX_ITEMS:
        oldest_key = min(info_cache, key=lambda k: info_cache[k]["ts"])
        info_cache.pop(oldest_key, None)

    info_cache[url] = {"ts": now, "data": data}
    return JSONResponse(data)


# =============================================================================
# DOWNLOAD & THUMBNAIL ENDPOINTS (Concurrency Controlled)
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
        fmt = f"{format_id}+bestaudio/best" if format_id != "best" else "bestvideo+bestaudio/best"
        ydl_opts["format"] = fmt
        ydl_opts["merge_output_format"] = "mp4"
    else:
        # Without ffmpeg, only pick a combined video+audio format so downloads don't crash or lose audio
        if format_id != "best":
            ydl_opts["format"] = (
                f"{format_id}[acodec!=none]/"
                "best[ext=mp4][acodec!=none][vcodec!=none]/"
                "best[acodec!=none][vcodec!=none]/best"
            )
        else:
            ydl_opts["format"] = (
                "best[ext=mp4][acodec!=none][vcodec!=none]/"
                "best[acodec!=none][vcodec!=none]/best"
            )

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        requested = info.get("requested_downloads") or []
        if requested and requested[0].get("filepath") and os.path.exists(requested[0]["filepath"]):
            return requested[0]["filepath"]
        filename = ydl.prepare_filename(info)
        if kind == "audio" or format_id == "bestaudio":
            mp3_path = os.path.splitext(filename)[0] + ".mp3"
            if os.path.exists(mp3_path):
                return mp3_path
        if not os.path.exists(filename):
            mp4_path = os.path.splitext(filename)[0] + ".mp4"
            if os.path.exists(mp4_path):
                return mp4_path
        return filename


@app.get("/api/download")
async def download_video(
    request: Request,
    background_tasks: BackgroundTasks,
    url: str = Query(...),
    format_id: str = Query("best"),
    kind: str = Query("video+audio"),
):
    ip = get_client_ip(request)
    enforce_rate_limit(ip, "download", DOWNLOAD_RATE_LIMIT)
    clean_url = validate_public_url(url)

    # Zero-bandwidth shortcut: if cached format has a safe direct progressive MP4 URL, redirect
    cached = info_cache.get(clean_url)
    if cached and kind == "video+audio":
        for fmt in cached["data"].get("formats", []):
            if fmt.get("format_id") == format_id and fmt.get("direct_url") and not fmt.get("requires_ad"):
                return RedirectResponse(url=fmt["direct_url"], status_code=302)

    tmp_dir = tempfile.mkdtemp(prefix="yt4all_")
    try:
        async with download_semaphore:
            filename = await asyncio.to_thread(run_ytdlp_download, clean_url, format_id, kind, tmp_dir)
    except Exception as e:
        cleanup_dir(tmp_dir)
        print(f"[YT4All /api/download ERROR] url={clean_url} fmt={format_id} err={e}", flush=True)
        raise HTTPException(status_code=500, detail=f"Download failed: {str(e)}")

    if not filename or not os.path.exists(filename):
        cleanup_dir(tmp_dir)
        raise HTTPException(status_code=500, detail="Processed file not found.")

    background_tasks.add_task(cleanup_dir, tmp_dir)
    return FileResponse(
        path=filename,
        filename=os.path.basename(filename),
        media_type="application/octet-stream",
    )


@app.get("/api/thumbnail")
async def download_thumbnail(request: Request, url: str = Query(...)):
    ip = get_client_ip(request)
    enforce_rate_limit(ip, "info", INFO_RATE_LIMIT)
    clean_url = validate_public_url(url)

    def fetch_bytes():
        req = urllib.request.Request(clean_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            ctype = resp.headers.get("Content-Type", "image/jpeg")
            if not ctype.startswith("image/"):
                raise HTTPException(status_code=400, detail="URL is not a valid image.")
            data = resp.read(10 * 1024 * 1024)  # 10 MB max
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
