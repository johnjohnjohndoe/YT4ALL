import os, re, time, socket, shutil, asyncio, secrets, tempfile, ipaddress
import urllib.error, urllib.parse, urllib.request
from collections import defaultdict, deque
from typing import Dict, Any, List, Optional, Tuple

from fastapi import FastAPI, HTTPException, Query, Request, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import yt_dlp

# Configuration (override via Render Environment Variables if needed)
ENV = os.getenv("ENV", "production").lower()
ALLOWED_ORIGINS = [
    o.strip() for o in os.getenv(
        "ALLOWED_ORIGINS",
        "https://yt4all.online,https://www.yt4all.online,http://localhost:8000,http://127.0.0.1:8000",
    ).split(",") if o.strip()
]
MAX_CONCURRENT_DOWNLOADS = int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "2"))
MAX_DURATION_SECONDS = int(os.getenv("MAX_DURATION_SECONDS", "7200"))
MAX_FILESIZE_BYTES = int(os.getenv("MAX_FILESIZE_MB", "250")) * 1024 * 1024
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "1200"))
READY_FILE_TTL_SECONDS = int(os.getenv("READY_FILE_TTL_SECONDS", "300"))
MAX_READY_FILES = int(os.getenv("MAX_READY_FILES", "15"))
CACHE_MAX_ITEMS, MAX_FALLBACK_ATTEMPTS = 500, 3
INFO_RATE_LIMIT, DOWNLOAD_RATE_LIMIT = 15, 5

YTDLP_VERBOSE = os.getenv("YTDLP_VERBOSE", "false").lower() in ("1", "true", "yes")
YT_PLAYER_CLIENTS = [c.strip() for c in os.getenv("YT_PLAYER_CLIENTS", "").split(",") if c.strip()]
YT_PROXY = os.getenv("YT_PROXY", "").strip()

TRACKING_QUERY_PARAMS = {
    "igsh", "igshid", "jplx", "fbclid", "gclid", "si", "feature", "is_from_webapp",
    "sender_device", "web_id", "_r", "_t", "checksum", "tt_from", "u_code", "fl",
    "fe", "share_id", "share_link_id",
}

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
    for c in ("/etc/secrets/cookies.txt", "cookies.txt"):
        if os.path.isfile(c):
            return c
    return None

def load_chrome_impersonate_target():
    try:
        import curl_cffi  # noqa: F401
        from yt_dlp.networking.impersonate import ImpersonateTarget
        return ImpersonateTarget.from_str("chrome")
    except Exception:
        return None

HAS_FFMPEG = shutil.which("ffmpeg") is not None
DENO_BIN = find_deno_binary()
CHROME_IMPERSONATE_TARGET = load_chrome_impersonate_target()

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

download_semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)
info_cache: Dict[str, Dict[str, Any]] = {}
strategy_cache: Dict[str, Dict[str, Any]] = {}
ready_files: Dict[str, Dict[str, Any]] = {}
rate_buckets: Dict[str, deque] = defaultdict(deque)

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
        for k in [k for k, dq in rate_buckets.items() if not dq or now - dq[-1] > window_sec]:
            rate_buckets.pop(k, None)
    q = rate_buckets[f"{bucket}:{ip}"]
    while q and now - q[0] > window_sec:
        q.popleft()
    if len(q) >= max_requests:
        raise HTTPException(status_code=429, detail="Too many requests. Please wait a minute and try again.")
    q.append(now)

def validate_public_url(raw_url: str) -> str:
    url = raw_url.strip()
    if not url or len(url) > 2048:
        raise HTTPException(status_code=400, detail="Please provide a valid URL.")
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise HTTPException(status_code=400, detail="Only valid http:// or https:// links are allowed.")
    host = parsed.hostname.lower()
    if host in ("localhost", "localhost.localdomain") or host.endswith((".local", ".internal")):
        raise HTTPException(status_code=400, detail="Invalid or restricted host.")
    try:
        for info in socket.getaddrinfo(host, None):
            ip_obj = ipaddress.ip_address(info[4][0])
            if ip_obj.is_private or ip_obj.is_loopback or ip_obj.is_link_local or ip_obj.is_multicast or ip_obj.is_reserved or ip_obj.is_unspecified:
                raise HTTPException(status_code=400, detail="Restricted network address.")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=400, detail="Could not resolve the provided domain.")
    return url

def host_matches(hostname: str, domains: Tuple[str, ...]) -> bool:
    h = (hostname or "").lower().rstrip(".")
    return any(h == d or h.endswith("." + d) for d in domains)

def strip_tracking_params(raw_url: str) -> str:
    parsed = urllib.parse.urlparse(raw_url.strip())
    if not parsed.query:
        return urllib.parse.urlunparse(parsed._replace(fragment=""))
    pairs = [(k, v) for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=False)
             if k.lower() not in TRACKING_QUERY_PARAMS and not k.lower().startswith("utm_")]
    return urllib.parse.urlunparse(parsed._replace(query=urllib.parse.urlencode(pairs), fragment=""))

def is_youtube_url(u: str) -> bool:
    return host_matches(urllib.parse.urlparse(u).hostname or "", ("youtu.be", "youtube.com", "youtube-nocookie.com"))
def is_vimeo_url(u: str) -> bool:
    return host_matches(urllib.parse.urlparse(u).hostname or "", ("vimeo.com",))
def is_instagram_url(u: str) -> bool:
    return host_matches(urllib.parse.urlparse(u).hostname or "", ("instagram.com",))
def is_tiktok_url(u: str) -> bool:
    return host_matches(urllib.parse.urlparse(u).hostname or "", ("tiktok.com", "tiktokv.com"))
def is_facebook_url(u: str) -> bool:
    return host_matches(urllib.parse.urlparse(u).hostname or "", ("facebook.com", "fb.watch"))

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None

def resolve_redirect_safely(raw_url: str, max_hops: int = 4, mobile_ua: bool = True) -> str:
    current = raw_url.strip()
    ua = ("Mozilla/5.0 (Linux; Android 13; Mobile) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"
          if mobile_ua else
          "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
    opener = urllib.request.build_opener(_NoRedirect())
    for _ in range(max_hops):
        req = urllib.request.Request(current, headers={"User-Agent": ua, "Accept": "text/html,application/xhtml+xml"})
        try:
            with opener.open(req, timeout=7):
                break
        except urllib.error.HTTPError as e:
            if e.code in (301, 302, 303, 307, 308) and e.headers.get("Location"):
                try:
                    current = validate_public_url(urllib.parse.urljoin(current, e.headers["Location"]))
                    continue
                except HTTPException:
                    break
            break
        except Exception:
            break
    return current

def extract_youtube_id(raw_url: str) -> Optional[str]:
    parsed = urllib.parse.urlparse(raw_url.strip())
    host = (parsed.hostname or "").lower().removeprefix("www.").removeprefix("m.")
    vid = None
    if host == "youtu.be":
        vid = parsed.path.lstrip("/").split("/")[0]
    elif host in ("youtube.com", "youtube-nocookie.com", "music.youtube.com"):
        if parsed.path == "/watch":
            vid = urllib.parse.parse_qs(parsed.query).get("v", [None])[0]
        else:
            parts = [p for p in parsed.path.split("/") if p]
            if len(parts) >= 2 and parts[0] in ("shorts", "embed", "live", "v"):
                vid = parts[1]
    return vid if vid and re.fullmatch(r"[A-Za-z0-9_-]{11}", vid) else None

def build_vimeo_candidates(raw_url: str) -> List[Dict[str, Any]]:
    clean = strip_tracking_params(raw_url)
    parsed = urllib.parse.urlparse(clean)
    host = (parsed.hostname or "").lower()
    embed_url, canonical_url = None, clean
    if host in ("vimeo.com", "www.vimeo.com", "m.vimeo.com"):
        m = re.match(r"^/(\d+)(?:/([A-Za-z0-9]+))?/?$", parsed.path)
        if m:
            vid = m.group(1)
            h_val = m.group(2) or urllib.parse.parse_qs(parsed.query).get("h", [None])[0]
            embed_url = f"https://player.vimeo.com/video/{vid}?h={h_val}" if h_val and re.fullmatch(r"[A-Za-z0-9]+", h_val) else f"https://player.vimeo.com/video/{vid}"
    elif host == "player.vimeo.com":
        embed_url = clean
        m = re.match(r"^/video/(\d+)/?$", parsed.path)
        if m:
            vid = m.group(1)
            h_val = urllib.parse.parse_qs(parsed.query).get("h", [None])[0]
            canonical_url = f"https://vimeo.com/{vid}/{h_val}" if h_val and re.fullmatch(r"[A-Za-z0-9]+", h_val) else f"https://vimeo.com/{vid}"
    cands: List[Dict[str, Any]] = []
    if embed_url:
        cands.append({"url": embed_url, "label": "vimeo-player", "use_impersonate": False, "player_clients": None})
        if CHROME_IMPERSONATE_TARGET is not None:
            cands.append({"url": embed_url, "label": "vimeo-player-impersonate", "use_impersonate": True, "player_clients": None})
    if canonical_url != embed_url:
        cands.append({"url": canonical_url, "label": "vimeo-web", "use_impersonate": False, "player_clients": None})
    return cands

def build_instagram_candidates(raw_url: str) -> List[Dict[str, Any]]:
    clean = strip_tracking_params(raw_url)
    parsed = urllib.parse.urlparse(clean)
    resolved = strip_tracking_params(resolve_redirect_safely(clean, 4, True)) if parsed.path.startswith("/share/") else clean
    parsed = urllib.parse.urlparse(resolved)
    m = re.match(r"^/(reel|reels|p|tv)/([A-Za-z0-9_-]+)/?", parsed.path)
    cands: List[Dict[str, Any]] = []
    if m:
        seg = "reel" if m.group(1) == "reels" else m.group(1)
        canonical = f"https://www.instagram.com/{seg}/{m.group(2)}/"
        cands.append({"url": canonical, "label": "ig-canonical", "use_impersonate": False, "player_clients": None})
        if CHROME_IMPERSONATE_TARGET is not None:
            cands.append({"url": canonical, "label": "ig-canonical-impersonate", "use_impersonate": True, "player_clients": None})
        cands.append({"url": f"{canonical}embed/captioned/", "label": "ig-embed", "use_impersonate": False, "player_clients": None})
    else:
        cands.append({"url": resolved, "label": "ig-resolved", "use_impersonate": False, "player_clients": None})
        if resolved != clean:
            cands.append({"url": clean, "label": "ig-original", "use_impersonate": False, "player_clients": None})
        if CHROME_IMPERSONATE_TARGET is not None:
            cands.append({"url": resolved, "label": "ig-impersonate", "use_impersonate": True, "player_clients": None})
    return cands

def build_tiktok_candidates(raw_url: str) -> List[Dict[str, Any]]:
    clean = strip_tracking_params(raw_url)
    parsed = urllib.parse.urlparse(clean)
    host = (parsed.hostname or "").lower()
    is_short = host in ("vm.tiktok.com", "vt.tiktok.com") or parsed.path.startswith("/t/")
    resolved = strip_tracking_params(resolve_redirect_safely(clean, 4, False)) if is_short else clean
    parsed = urllib.parse.urlparse(resolved)
    vm = re.search(r"/(?:video|photo|embed/v2)/(\d+)", parsed.path)
    embed_url = f"https://www.tiktok.com/embed/v2/{vm.group(1)}" if vm else None
    cands: List[Dict[str, Any]] = []
    if CHROME_IMPERSONATE_TARGET is not None:
        cands.append({"url": resolved, "label": "tiktok-impersonate", "use_impersonate": True, "player_clients": None})
    cands.append({"url": resolved, "label": "tiktok-default", "use_impersonate": False, "player_clients": None})
    if embed_url and embed_url != resolved:
        cands.append({"url": embed_url, "label": "tiktok-embed", "use_impersonate": CHROME_IMPERSONATE_TARGET is not None, "player_clients": None})
    elif resolved != clean:
        cands.append({"url": clean, "label": "tiktok-original", "use_impersonate": False, "player_clients": None})
    return cands

def build_youtube_candidates(raw_url: str) -> List[Dict[str, Any]]:
    vid = extract_youtube_id(raw_url)
    canonical = f"https://www.youtube.com/watch?v={vid}" if vid else strip_tracking_params(raw_url)
    cands: List[Dict[str, Any]] = [{"url": canonical, "label": "yt-default", "use_impersonate": False, "player_clients": YT_PLAYER_CLIENTS or None}]
    if not YT_PLAYER_CLIENTS:
        cands.append({"url": canonical, "label": "yt-fallback-clients", "use_impersonate": False, "player_clients": ["web_embedded", "tv_samsung", "visionos"]})
    if CHROME_IMPERSONATE_TARGET is not None:
        cands.append({"url": canonical, "label": "yt-impersonate", "use_impersonate": True, "player_clients": YT_PLAYER_CLIENTS or None})
    return cands

def build_extraction_candidates(raw_url: str, preferred: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    if is_vimeo_url(raw_url):
        cands = build_vimeo_candidates(raw_url)
    elif is_instagram_url(raw_url):
        cands = build_instagram_candidates(raw_url)
    elif is_tiktok_url(raw_url):
        cands = build_tiktok_candidates(raw_url)
    elif is_youtube_url(raw_url):
        cands = build_youtube_candidates(raw_url)
    else:
        clean = strip_tracking_params(raw_url)
        cands = []
        if is_facebook_url(raw_url) and CHROME_IMPERSONATE_TARGET is not None:
            cands.append({"url": clean, "label": "fb-impersonate", "use_impersonate": True, "player_clients": None})
        cands.append({"url": clean, "label": "default", "use_impersonate": False, "player_clients": None})
        if CHROME_IMPERSONATE_TARGET is not None and not is_facebook_url(raw_url):
            cands.append({"url": clean, "label": "default-impersonate", "use_impersonate": True, "player_clients": None})
    if preferred:
        cands.insert(0, {"url": preferred["url"], "label": preferred.get("label", "cached-winner"), "use_impersonate": bool(preferred.get("use_impersonate", False)), "player_clients": preferred.get("player_clients")})
    unique, seen = [], set()
    for c in cands:
        key = (c["url"], c["use_impersonate"], tuple(c["player_clients"] or ()))
        if key not in seen:
            seen.add(key)
            unique.append(c)
    return unique[:MAX_FALLBACK_ATTEMPTS]

def build_ytdlp_base_opts(use_impersonate: bool = False, player_clients: Optional[List[str]] = None) -> Dict[str, Any]:
    opts: Dict[str, Any] = {
        "verbose": YTDLP_VERBOSE, "quiet": not YTDLP_VERBOSE, "no_warnings": not YTDLP_VERBOSE,
        "noplaylist": True, "sleep_requests": 1, "socket_timeout": 18, "retries": 1,
    }
    if DENO_BIN:
        opts["js_runtimes"] = {"deno": {"path": DENO_BIN}}
    cookie_file = find_cookie_file()
    if cookie_file:
        opts["cookiefile"] = cookie_file
    if player_clients:
        opts["extractor_args"] = {"youtube": {"player_client": list(player_clients)}}
    if YT_PROXY:
        opts["proxy"] = YT_PROXY
    if use_impersonate and CHROME_IMPERSONATE_TARGET is not None:
        opts["impersonate"] = CHROME_IMPERSONATE_TARGET
    return opts

PERMANENT_MARKERS = ["live streams cannot be downloaded", "videos longer than 2 hours", "video unavailable", "private video", "this video is private", "has been removed", "account has been terminated", "not found", "http error 404", "copyright"]

def is_permanent_error(err_text: str) -> bool:
    low = (err_text or "").lower()
    return any(m in low for m in PERMANENT_MARKERS)

def format_friendly_error(raw_url: str, err_text: str) -> str:
    low = (err_text or "").lower()
    if is_youtube_url(raw_url) and any(t in low for t in ("429", "403", "failed to extract any player response", "sign in to confirm", "bot")):
        return "YouTube blocked this server IP. Use the hosted YouTube button on the homepage, or set YT_PROXY / cookies.txt in Render."
    if is_instagram_url(raw_url):
        if "/share/" in raw_url.lower() and ("429" in low or "generic" in low):
            return "Instagram blocked this /share/ link. Open the link in your browser, copy the /reel/ or /p/ URL, and paste it here."
        if any(t in low for t in ("can't be seen by certain audiences", "login required", "cookies", "rate-limit")):
            return "Instagram restricted this post or asked for login from this server. Only unrestricted public Reels/posts download without cookies."
    if is_vimeo_url(raw_url) and any(t in low for t in ("logged-in", "cookies", "password", "private", "401", "unauthorized")):
        return "This Vimeo video is private, password-protected, or blocks anonymous embedding."
    if is_tiktok_url(raw_url) and any(t in low for t in ("403", "impersonat", "forbidden", "captcha")):
        return "TikTok blocked this automated request. Add curl_cffi>=0.17.0 to requirements.txt on Render to enable browser impersonation."
    if "private" in low:
        return "This video is private and cannot be downloaded."
    if "unavailable" in low or "removed" in low or "http error 404" in low:
        return "This video is unavailable or has been removed."
    if "429" in low:
        return "The platform temporarily rate-limited this server IP. Please wait a minute and try again."
    return "Could not fetch this video right now. Make sure the link is public and try again."

def guess_media_type(fp: str) -> str:
    return {".mp4": "video/mp4", ".webm": "video/webm", ".mkv": "video/x-matroska", ".mov": "video/quicktime",
            ".mp3": "audio/mpeg", ".m4a": "audio/mp4", ".ogg": "audio/ogg", ".wav": "audio/wav"}.get(os.path.splitext(fp)[1].lower(), "application/octet-stream")

def sanitize_filename(name: str, fallback: str = "yt4all-video.mp4") -> str:
    base, ext = os.path.splitext(name or "")
    base = re.sub(r"\s+", " ", re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", base)).strip()[:80].strip(". ")
    ext = re.sub(r"[^a-zA-Z0-9.]", "", ext).lower()
    if not base:
        return fallback
    return f"{base}{ext if ext and len(ext) <= 6 else (os.path.splitext(fallback)[1] or '.mp4')}"

def cleanup_dir(path: str):
    shutil.rmtree(path, ignore_errors=True)

def cleanup_ready_file(token: str):
    entry = ready_files.pop(token, None)
    if entry:
        cleanup_dir(entry["tmp_dir"])

def cleanup_expired_ready_files():
    cutoff = time.time() - READY_FILE_TTL_SECONDS
    for tok in [t for t, info in ready_files.items() if info["ts"] < cutoff]:
        cleanup_ready_file(tok)
    while len(ready_files) >= MAX_READY_FILES:
        cleanup_ready_file(min(ready_files, key=lambda t: ready_files[t]["ts"]))

def cleanup_stale_temp_dirs():
    active = {e["tmp_dir"] for e in ready_files.values()}
    tmp_root, cutoff = tempfile.gettempdir(), time.time() - 900
    try:
        for e in os.listdir(tmp_root):
            p = os.path.join(tmp_root, e)
            if e.startswith("yt4all_") and p not in active and os.path.isdir(p) and os.path.getmtime(p) < cutoff:
                shutil.rmtree(p, ignore_errors=True)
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

def store_cache_entry(key: str, data: Dict[str, Any], winner: Dict[str, Any]):
    now = time.time()
    if len(info_cache) >= CACHE_MAX_ITEMS:
        old = min(info_cache, key=lambda k: info_cache[k]["ts"])
        info_cache.pop(old, None)
        strategy_cache.pop(old, None)
    info_cache[key] = {"ts": now, "data": data}
    strategy_cache[key] = {"ts": now, **winner}

def get_cached_strategy(key: str) -> Optional[Dict[str, Any]]:
    e = strategy_cache.get(key)
    return e if e and (time.time() - e["ts"] < CACHE_TTL_SECONDS) else None

@app.on_event("startup")
async def start_background_cleaner():
    print(f"[YT4All Startup] yt-dlp={yt_dlp.version.__version__} | deno={DENO_BIN or 'MISSING'} | ffmpeg={'OK' if HAS_FFMPEG else 'MISSING'} | impersonate={'chrome' if CHROME_IMPERSONATE_TARGET is not None else 'NONE'} | cookies={find_cookie_file() or 'NONE'} | player_clients={YT_PLAYER_CLIENTS or 'default'} | proxy={'SET' if YT_PROXY else 'NONE'} | max_concurrent={MAX_CONCURRENT_DOWNLOADS} | max_mb={MAX_FILESIZE_BYTES // (1024 * 1024)}", flush=True)
    async def loop():
        while True:
            await asyncio.sleep(180)
            cleanup_expired_ready_files()
            cleanup_stale_temp_dirs()
    asyncio.create_task(loop())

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
    return {"status": "ok", "active_slots_free": download_semaphore._value, "ffmpeg": HAS_FFMPEG, "impersonate": CHROME_IMPERSONATE_TARGET is not None}

class FetchRequest(BaseModel):
    url: str

def parse_info_to_response(info: Dict[str, Any]) -> Dict[str, Any]:
    if info.get("is_live"):
        raise HTTPException(status_code=400, detail="Live streams cannot be downloaded.")
    duration = info.get("duration") or 0
    if duration and duration > MAX_DURATION_SECONDS:
        raise HTTPException(status_code=400, detail="Videos longer than 2 hours are not supported on this server.")
    real_formats, seen = [], set()
    sorted_fmts = sorted(
        info.get("formats") or [],
        key=lambda x: (x.get("height") or 0, 1 if (x.get("acodec") not in (None, "none")) else 0, 1 if x.get("ext") == "mp4" else 0, x.get("tbr") or 0),
        reverse=True,
    )
    for f in sorted_fmts:
        ext, h = (f.get("ext") or "").lower(), f.get("height")
        fs = f.get("filesize") or f.get("filesize_approx") or 0
        if fs and fs > MAX_FILESIZE_BYTES:
            continue
        has_v = f.get("vcodec") not in (None, "none")
        has_both = has_v and f.get("acodec") not in (None, "none")
        if ext in ("mp4", "webm") and has_v and h and h not in seen:
            seen.add(h)
            proto = (f.get("protocol") or "").lower()
            direct = f.get("url") if (has_both and ext == "mp4" and proto in ("http", "https") and f.get("url")) else None
            real_formats.append({
                "format_id": f["format_id"], "height": h,
                "label": f"{h}p Full HD" if h == 1080 else (f"{h}p HD" if h >= 720 else f"{h}p"),
                "ext": "MP4", "kind": "video+audio" if has_both else "video",
                "size": f"~{round(fs / (1024 * 1024), 1)} MB" if fs else "Auto size",
                "requires_ad": h > 1080,
                "badge": "Watch Ad to Unlock" if h > 1080 else ("Recommended" if h == 1080 else ("Fast" if h == 720 else "")),
                "direct_url": direct,
            })
    if not real_formats:
        real_formats.append({"format_id": "best", "height": 0, "label": "Best Available Quality", "ext": "MP4", "kind": "video+audio", "size": "Auto size", "requires_ad": False, "badge": "Recommended", "direct_url": None})
    max_h, best_id = real_formats[0]["height"], real_formats[0]["format_id"]
    final_formats = []
    if 0 < max_h <= 1080:
        final_formats.append({"format_id": best_id, "height": 4320, "label": "8K Ultra HD (Max Available)", "ext": "MP4", "kind": "video+audio", "size": "Maximum Quality", "requires_ad": True, "badge": "Watch Ad to Unlock", "direct_url": None})
        final_formats.append({"format_id": best_id, "height": 2160, "label": "4K Ultra HD (Max Available)", "ext": "MP4", "kind": "video+audio", "size": "Maximum Quality", "requires_ad": True, "badge": "Watch Ad to Unlock", "direct_url": None})
    elif 1080 < max_h < 4320:
        final_formats.append({"format_id": best_id, "height": 4320, "label": "8K Ultra HD (Max Available)", "ext": "MP4", "kind": "video+audio", "size": "Maximum Quality", "requires_ad": True, "badge": "Watch Ad to Unlock", "direct_url": None})
    final_formats.extend(real_formats[:6])
    final_formats.append({"format_id": "bestaudio", "height": 0, "label": "Audio Only (MP3)" if HAS_FFMPEG else "Audio Only (Best Available)", "ext": "MP3" if HAS_FFMPEG else "M4A", "kind": "audio", "size": "High Bitrate", "requires_ad": False, "badge": "Audio", "direct_url": None})
    return {"title": info.get("title") or "Video", "thumbnail": info.get("thumbnail") or "", "duration": info.get("duration_string") or "", "extractor": info.get("extractor_key") or "Web", "max_real_height": max_h, "formats": final_formats}

def extract_video_metadata_smart(raw_url: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    candidates = build_extraction_candidates(raw_url)
    last_err = "Unknown extraction error"
    for idx, cand in enumerate(candidates, 1):
        cand_url = validate_public_url(cand["url"])
        opts = build_ytdlp_base_opts(cand["use_impersonate"], cand["player_clients"])
        opts["skip_download"] = True
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                data = parse_info_to_response(unwrap_single_entry(ydl.extract_info(cand_url, download=False)))
            if idx > 1:
                print(f"[YT4All /api/info RECOVERED] attempt={idx} strategy={cand['label']} url={cand_url}", flush=True)
            return data, cand
        except HTTPException:
            raise
        except Exception as e:
            last_err = str(e)
            print(f"[YT4All /api/info ATTEMPT {idx}/{len(candidates)} FAIL] strategy={cand['label']} url={cand_url} err={last_err}", flush=True)
            if is_permanent_error(last_err):
                break
    raise RuntimeError(last_err)

@app.post("/api/info")
async def get_video_info(payload: FetchRequest, request: Request):
    enforce_rate_limit(get_client_ip(request), "info", INFO_RATE_LIMIT)
    url = await asyncio.to_thread(validate_public_url, payload.url)
    cached = info_cache.get(url)
    if cached and (time.time() - cached["ts"] < CACHE_TTL_SECONDS):
        return JSONResponse(cached["data"])
    try:
        data, winner = await asyncio.to_thread(extract_video_metadata_smart, url)
    except HTTPException:
        raise
    except Exception as e:
        print(f"[YT4All /api/info ERROR] url={url} err={e}", flush=True)
        raise HTTPException(status_code=400, detail=format_friendly_error(url, str(e)))
    store_cache_entry(url, data, winner)
    return JSONResponse(data)

def build_format_selector(url: str, format_id: str, kind: str) -> Tuple[str, bool]:
    if kind == "audio" or format_id == "bestaudio":
        return "bestaudio/best", True
    if is_tiktok_url(url):
        return (f"{format_id}/best[ext=mp4][acodec!=none][vcodec!=none]/b" if format_id and format_id != "best" else "best[ext=mp4][acodec!=none][vcodec!=none]/b"), False
    if HAS_FFMPEG:
        return ((f"{format_id}[acodec!=none][vcodec!=none]/{format_id}+bestaudio/best[ext=mp4][acodec!=none][vcodec!=none]/bestvideo+bestaudio/best") if format_id and format_id != "best" else "best[ext=mp4][acodec!=none][vcodec!=none]/bestvideo+bestaudio/best"), False
    return ((f"{format_id}[acodec!=none][vcodec!=none]/best[ext=mp4][acodec!=none][vcodec!=none]/best[acodec!=none][vcodec!=none]/best") if format_id and format_id != "best" else "best[ext=mp4][acodec!=none][vcodec!=none]/best[acodec!=none][vcodec!=none]/best"), False

def run_ytdlp_download_smart(raw_url: str, format_id: str, kind: str, tmp_dir: str, preferred: Optional[Dict[str, Any]] = None) -> Tuple[str, Dict[str, Any]]:
    candidates = build_extraction_candidates(raw_url, preferred=preferred)
    fmt_selector, is_audio = build_format_selector(raw_url, format_id, kind)
    last_err = "Unknown download error"
    for idx, cand in enumerate(candidates, 1):
        for old_f in os.listdir(tmp_dir):
            try:
                os.remove(os.path.join(tmp_dir, old_f))
            except Exception:
                pass
        cand_url = validate_public_url(cand["url"])
        opts = build_ytdlp_base_opts(cand["use_impersonate"], cand["player_clients"])
        opts.update({"outtmpl": os.path.join(tmp_dir, "%(title).80s.%(ext)s"), "max_filesize": MAX_FILESIZE_BYTES, "format": fmt_selector})
        if is_audio and HAS_FFMPEG:
            opts["postprocessors"] = [{"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": "192"}]
        elif HAS_FFMPEG:
            opts["merge_output_format"] = "mp4"
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = unwrap_single_entry(ydl.extract_info(cand_url, download=True))
                req_dls = info.get("requested_downloads") or []
                if req_dls and req_dls[0].get("filepath") and os.path.exists(req_dls[0]["filepath"]):
                    return req_dls[0]["filepath"], cand
                fname = ydl.prepare_filename(info)
                for p in (os.path.splitext(fname)[0] + ".mp3" if is_audio else None, fname, os.path.splitext(fname)[0] + ".mp4"):
                    if p and os.path.exists(p):
                        return p, cand
                leftovers = [os.path.join(tmp_dir, f) for f in os.listdir(tmp_dir) if os.path.isfile(os.path.join(tmp_dir, f)) and not f.endswith((".part", ".ytdl"))]
                return (max(leftovers, key=os.path.getsize) if leftovers else fname), cand
        except HTTPException:
            raise
        except Exception as e:
            last_err = str(e)
            print(f"[YT4All /api/download ATTEMPT {idx}/{len(candidates)} FAIL] strategy={cand['label']} url={cand_url} err={last_err}", flush=True)
            if is_permanent_error(last_err):
                break
    raise RuntimeError(last_err)

@app.get("/api/file/{token}")
async def serve_ready_file(token: str):
    if not re.fullmatch(r"[A-Za-z0-9_-]{16,64}", token):
        raise HTTPException(status_code=404, detail="Invalid download link.")
    entry = ready_files.get(token)
    if not entry or not os.path.exists(entry["path"]):
        cleanup_ready_file(token)
        raise HTTPException(status_code=404, detail="Download link expired. Please tap Download again.")
    return FileResponse(path=entry["path"], filename=entry["filename"], media_type=guess_media_type(entry["path"]))

@app.get("/api/download")
async def download_video(request: Request, background_tasks: BackgroundTasks, url: str = Query(...), format_id: str = Query("best"), kind: str = Query("video+audio"), mode: str = Query("redirect")):
    enforce_rate_limit(get_client_ip(request), "download", DOWNLOAD_RATE_LIMIT)
    clean_url = await asyncio.to_thread(validate_public_url, url)
    cleanup_expired_ready_files()
    cached = info_cache.get(clean_url)
    if cached and kind != "audio":
        title = cached["data"].get("title") or "yt4all-video"
        for fmt in cached["data"].get("formats", []):
            if fmt.get("format_id") == format_id and fmt.get("direct_url"):
                safe = sanitize_filename(f"{title}.mp4", "yt4all-video.mp4")
                return JSONResponse({"url": fmt["direct_url"], "filename": safe, "direct": True}) if mode == "json" else RedirectResponse(url=fmt["direct_url"], status_code=302)
    tmp_dir = tempfile.mkdtemp(prefix="yt4all_")
    try:
        async with download_semaphore:
            filename, winner = await asyncio.to_thread(run_ytdlp_download_smart, clean_url, format_id, kind, tmp_dir, get_cached_strategy(clean_url))
    except HTTPException:
        cleanup_dir(tmp_dir)
        raise
    except Exception as e:
        cleanup_dir(tmp_dir)
        print(f"[YT4All /api/download ERROR] url={clean_url} fmt={format_id} err={e}", flush=True)
        raise HTTPException(status_code=500, detail=format_friendly_error(clean_url, str(e)))
    if not filename or not os.path.exists(filename) or os.path.getsize(filename) < 1024:
        cleanup_dir(tmp_dir)
        raise HTTPException(status_code=500, detail="Processed file is empty or missing.")
    strategy_cache[clean_url] = {"ts": time.time(), **winner}
    default_ext = ".mp3" if (kind == "audio" and HAS_FFMPEG) else os.path.splitext(filename)[1] or ".mp4"
    safe_name = sanitize_filename(os.path.basename(filename), f"yt4all-video{default_ext}")
    if mode == "json":
        token = secrets.token_urlsafe(16)
        ready_files[token] = {"path": filename, "filename": safe_name, "tmp_dir": tmp_dir, "ts": time.time()}
        return JSONResponse({"url": f"/api/file/{token}", "filename": safe_name, "direct": False})
    background_tasks.add_task(cleanup_dir, tmp_dir)
    return FileResponse(path=filename, filename=safe_name, media_type=guess_media_type(filename))

@app.get("/api/thumbnail")
async def download_thumbnail(request: Request, url: str = Query(...)):
    enforce_rate_limit(get_client_ip(request), "info", INFO_RATE_LIMIT)
    clean_url = await asyncio.to_thread(validate_public_url, url)
    def fetch_bytes():
        opener, current = urllib.request.build_opener(_NoRedirect()), clean_url
        for _ in range(4):
            try:
                with opener.open(urllib.request.Request(current, headers={"User-Agent": "Mozilla/5.0"}), timeout=12) as resp:
                    ctype = (resp.headers.get("Content-Type") or "image/jpeg").split(";")[0].strip().lower()
                    if not ctype.startswith("image/"):
                        raise HTTPException(status_code=400, detail="URL is not a valid image.")
                    data = resp.read(10 * 1024 * 1024)
                    if not data:
                        raise HTTPException(status_code=400, detail="Thumbnail image was empty.")
                    return data, ctype
            except urllib.error.HTTPError as e:
                if e.code in (301, 302, 303, 307, 308) and e.headers.get("Location"):
                    current = validate_public_url(urllib.parse.urljoin(current, e.headers["Location"]))
                    continue
                raise HTTPException(status_code=400, detail="Could not download thumbnail.")
        raise HTTPException(status_code=400, detail="Too many redirects while fetching thumbnail.")
    try:
        img_bytes, content_type = await asyncio.to_thread(fetch_bytes)
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=400, detail="Could not download thumbnail.")
    ext = "png" if "png" in content_type else ("webp" if "webp" in content_type else "jpg")
    return StreamingResponse(iter([img_bytes]), media_type=content_type, headers={"Content-Disposition": f'attachment; filename="yt4all-thumbnail.{ext}"'})
# YT4ALL_END
