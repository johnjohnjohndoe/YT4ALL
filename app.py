import os
import re
import time
import socket
import shutil
import asyncio
import secrets
import tempfile
import ipaddress
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict, deque
from typing import Dict, Any, List, Optional, Tuple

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
MAX_READY_FILES = int(os.getenv("MAX_READY_FILES", "15"))
CACHE_MAX_ITEMS = 500
MAX_FALLBACK_ATTEMPTS = 3

INFO_RATE_LIMIT = 15       # requests per minute per IP
DOWNLOAD_RATE_LIMIT = 5    # downloads per minute per IP

# Optional yt-dlp overrides (set via Render Environment Variables — no code edits needed)
YTDLP_VERBOSE = os.getenv("YTDLP_VERBOSE", "false").lower() in ("1", "true", "yes")
YT_PLAYER_CLIENTS = [
    c.strip() for c in os.getenv("YT_PLAYER_CLIENTS", "").split(",") if c.strip()
]
YT_PROXY = os.getenv("YT_PROXY", "").strip()

TRACKING_QUERY_PARAMS = {
    "igsh", "igshid", "jplx", "fbclid", "gclid", "si", "feature",
    "is_from_webapp", "sender_device", "web_id", "_r", "_t", "checksum",
    "tt_from", "u_code", "fl", "fe", "share_id", "share_link_id",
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
    for candidate in ("/etc/secrets/cookies.txt", "cookies.txt"):
        if os.path.isfile(candidate):
            return candidate
    return None


def load_chrome_impersonate_target():
    """Detect optional curl_cffi browser impersonation target without requiring it."""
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

# =============================================================================
# IN-MEMORY STATE (Rate Limiting, Metadata & Winning Strategy Cache, Ready Files)
# =============================================================================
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


def host_matches(hostname: str, domains: Tuple[str, ...]) -> bool:
    h = (hostname or "").lower().rstrip(".")
    return any(h == d or h.endswith("." + d) for d in domains)


def strip_tracking_params(raw_url: str) -> str:
    parsed = urllib.parse.urlparse(raw_url.strip())
    if not parsed.query:
        return urllib.parse.urlunparse(parsed._replace(fragment=""))
    pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=False)
    filtered = [
        (k, v)
        for k, v in pairs
        if k.lower() not in TRACKING_QUERY_PARAMS and not k.lower().startswith("utm_")
    ]
    clean_query = urllib.parse.urlencode(filtered)
    return urllib.parse.urlunparse(parsed._replace(query=clean_query, fragment=""))


def is_youtube_url(raw_url: str) -> bool:
    return host_matches(urllib.parse.urlparse(raw_url).hostname or "", ("youtu.be", "youtube.com", "youtube-nocookie.com"))


def is_vimeo_url(raw_url: str) -> bool:
    return host_matches(urllib.parse.urlparse(raw_url).hostname or "", ("vimeo.com",))


def is_instagram_url(raw_url: str) -> bool:
    return host_matches(urllib.parse.urlparse(raw_url).hostname or "", ("instagram.com",))


def is_tiktok_url(raw_url: str) -> bool:
    return host_matches(urllib.parse.urlparse(raw_url).hostname or "", ("tiktok.com", "tiktokv.com"))


def is_facebook_url(raw_url: str) -> bool:
    return host_matches(urllib.parse.urlparse(raw_url).hostname or "", ("facebook.com", "fb.watch"))


def resolve_redirect_safely(raw_url: str, max_hops: int = 4, mobile_ua: bool = True) -> str:
    """Resolve short/share URL redirects hop-by-hop while validating every target against SSRF."""
    current = raw_url.strip()

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    ua = (
        "Mozilla/5.0 (Linux; Android 13; Mobile) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"
        if mobile_ua
        else "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
    opener = urllib.request.build_opener(NoRedirect())
    for _ in range(max_hops):
        req = urllib.request.Request(
            current,
            headers={"User-Agent": ua, "Accept": "text/html,application/xhtml+xml"},
        )
        try:
            with opener.open(req, timeout=7):
                break
        except urllib.error.HTTPError as e:
            if e.code in (301, 302, 303, 307, 308):
                loc = e.headers.get("Location")
                if not loc:
                    break
                next_url = urllib.parse.urljoin(current, loc)
                try:
                    current = validate_public_url(next_url)
                except HTTPException:
                    break
                continue
            break
        except Exception:
            break
    return current


# =============================================================================
# SMART SELF-ANALYZING PLATFORM STRATEGIES (Auto-Normalize + Auto-Fallback)
# =============================================================================
def extract_youtube_id(raw_url: str) -> Optional[str]:
    parsed = urllib.parse.urlparse(raw_url.strip())
    host = (parsed.hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    if host.startswith("m."):
        host = host[2:]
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
    if vid and re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
        return vid
    return None


def build_vimeo_candidates(raw_url: str) -> List[Dict[str, Any]]:
    candidates: List[Dict[str, Any]] = []
    clean = strip_tracking_params(raw_url)
    parsed = urllib.parse.urlparse(clean)
    host = (parsed.hostname or "").lower()

    embed_url = None
    canonical_url = clean

    if host in ("vimeo.com", "www.vimeo.com", "m.vimeo.com"):
        m = re.match(r"^/(\d+)(?:/([A-Za-z0-9]+))?/?$", parsed.path)
        if m:
            vid, path_hash = m.group(1), m.group(2)
            qs = urllib.parse.parse_qs(parsed.query)
            h_val = path_hash or qs.get("h", [None])[0]
            if h_val and re.fullmatch(r"[A-Za-z0-9]+", h_val):
                embed_url = f"https://player.vimeo.com/video/{vid}?h={h_val}"
            else:
                embed_url = f"https://player.vimeo.com/video/{vid}"
    elif host == "player.vimeo.com":
        embed_url = clean
        m = re.match(r"^/video/(\d+)/?$", parsed.path)
        if m:
            vid = m.group(1)
            qs = urllib.parse.parse_qs(parsed.query)
            h_val = qs.get("h", [None])[0]
            canonical_url = f"https://vimeo.com/{vid}/{h_val}" if (h_val and re.fullmatch(r"[A-Za-z0-9]+", h_val)) else f"https://vimeo.com/{vid}"

    # 1. Try player.vimeo.com FIRST (bypasses Vimeo's logged-in web client gate)
    if embed_url:
        candidates.append({"url": embed_url, "label": "vimeo-player", "use_impersonate": False, "player_clients": None})
        if CHROME_IMPERSONATE_TARGET is not None:
            candidates.append({"url": embed_url, "label": "vimeo-player-impersonate", "use_impersonate": True, "player_clients": None})
    # 2. Fall back to main vimeo.com URL (useful if embed player is domain-locked or cookies are provided)
    if canonical_url != embed_url:
        candidates.append({"url": canonical_url, "label": "vimeo-web", "use_impersonate": False, "player_clients": None})
    return candidates


def build_instagram_candidates(raw_url: str) -> List[Dict[str, Any]]:
    candidates: List[Dict[str, Any]] = []
    clean = strip_tracking_params(raw_url)
    parsed = urllib.parse.urlparse(clean)

    # Resolve /share/... URLs safely to canonical /reel/ or /p/ URL when possible
    resolved = clean
    if parsed.path.startswith("/share/"):
        maybe = resolve_redirect_safely(clean, max_hops=4, mobile_ua=True)
        resolved = strip_tracking_params(maybe)
        parsed = urllib.parse.urlparse(resolved)

    # Normalize /reels/<code> -> /reel/<code>/
    path = parsed.path
    m = re.match(r"^/(reel|reels|p|tv)/([A-Za-z0-9_-]+)/?", path)
    if m:
        kind_seg = "reel" if m.group(1) == "reels" else m.group(1)
        code = m.group(2)
        canonical = f"https://www.instagram.com/{kind_seg}/{code}/"
        embed_cap = f"https://www.instagram.com/{kind_seg}/{code}/embed/captioned/"
        candidates.append({"url": canonical, "label": "ig-canonical", "use_impersonate": False, "player_clients": None})
        if CHROME_IMPERSONATE_TARGET is not None:
            candidates.append({"url": canonical, "label": "ig-canonical-impersonate", "use_impersonate": True, "player_clients": None})
        candidates.append({"url": embed_cap, "label": "ig-embed", "use_impersonate": False, "player_clients": None})
    else:
        candidates.append({"url": resolved, "label": "ig-resolved", "use_impersonate": False, "player_clients": None})
        if resolved != clean:
            candidates.append({"url": clean, "label": "ig-original", "use_impersonate": False, "player_clients": None})
        if CHROME_IMPERSONATE_TARGET is not None:
            candidates.append({"url": resolved, "label": "ig-impersonate", "use_impersonate": True, "player_clients": None})
    return candidates


def build_tiktok_candidates(raw_url: str) -> List[Dict[str, Any]]:
    candidates: List[Dict[str, Any]] = []
    clean = strip_tracking_params(raw_url)
    parsed = urllib.parse.urlparse(clean)
    host = (parsed.hostname or "").lower()

    resolved = clean
    if host in ("vm.tiktok.com", "vt.tiktok.com") or parsed.path.startswith("/t/"):
        maybe = resolve_redirect_safely(clean, max_hops=4, mobile_ua=False)
        resolved = strip_tracking_params(maybe)
        parsed = urllib.parse.urlparse(resolved)

    vid_match = re.search(r"/(?:video|photo|embed/v2)/(\d+)", parsed.path)
    embed_url = f"https://www.tiktok.com/embed/v2/{vid_match.group(1)}" if vid_match else None

    # TikTok actively blocks non-browser TLS fingerprints -> prefer Chrome impersonation when curl_cffi exists
    if CHROME_IMPERSONATE_TARGET is not None:
        candidates.append({"url": resolved, "label": "tiktok-impersonate", "use_impersonate": True, "player_clients": None})
    candidates.append({"url": resolved, "label": "tiktok-default", "use_impersonate": False, "player_clients": None})
    if embed_url and embed_url != resolved:
        candidates.append({
            "url": embed_url,
            "label": "tiktok-embed",
            "use_impersonate": CHROME_IMPERSONATE_TARGET is not None,
            "player_clients": None,
        })
    elif resolved != clean:
        candidates.append({"url": clean, "label": "tiktok-original", "use_impersonate": False, "player_clients": None})
    return candidates


def build_youtube_candidates(raw_url: str) -> List[Dict[str, Any]]:
    candidates: List[Dict[str, Any]] = []
    vid = extract_youtube_id(raw_url)
    canonical = f"https://www.youtube.com/watch?v={vid}" if vid else strip_tracking_params(raw_url)

    # Attempt 1: yt-dlp default (2026.12.12 keeps tv_samsung, visionos, web_embedded) or user env override
    candidates.append({
        "url": canonical,
        "label": "yt-default",
        "use_impersonate": False,
        "player_clients": YT_PLAYER_CLIENTS or None,
    })
    # Attempt 2: Explicit embed/TV fallback clients (only if env override not forced)
    if not YT_PLAYER_CLIENTS:
        candidates.append({
            "url": canonical,
            "label": "yt-fallback-clients",
            "use_impersonate": False,
            "player_clients": ["web_embedded", "tv_samsung", "visionos"],
        })
    # Attempt 3: Retry with browser impersonation if curl_cffi is available
    if CHROME_IMPERSONATE_TARGET is not None:
        candidates.append({
            "url": canonical,
            "label": "yt-impersonate",
            "use_impersonate": True,
            "player_clients": YT_PLAYER_CLIENTS or None,
        })
    return candidates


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
        pref_item = {
            "url": preferred["url"],
            "label": preferred.get("label", "cached-winner"),
            "use_impersonate": bool(preferred.get("use_impersonate", False)),
            "player_clients": preferred.get("player_clients"),
        }
        cands.insert(0, pref_item)

    # Deduplicate while preserving priority order and cap total attempts
    unique: List[Dict[str, Any]] = []
    seen = set()
    for c in cands:
        key = (c["url"], c["use_impersonate"], tuple(c["player_clients"] or ()))
        if key not in seen:
            seen.add(key)
            unique.append(c)
    return unique[:MAX_FALLBACK_ATTEMPTS]


def build_ytdlp_base_opts(
    use_impersonate: bool = False,
    player_clients: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Build yt-dlp options. Intentionally avoids custom User-Agent so extractors keep native headers."""
    opts: Dict[str, Any] = {
        "verbose": YTDLP_VERBOSE,
        "quiet": not YTDLP_VERBOSE,
        "no_warnings": not YTDLP_VERBOSE,
        "noplaylist": True,
        "sleep_requests": 1,
        "socket_timeout": 18,
        "retries": 1,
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


def is_permanent_error(err_text: str) -> bool:
    low = (err_text or "").lower()
    permanent_markers = (
        "live streams cannot be downloaded",
        "videos longer than 2 hours",
  
