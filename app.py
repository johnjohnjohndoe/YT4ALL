import os, re, time, json, hmac, html, base64, socket, shutil, asyncio, hashlib, secrets, tempfile, ipaddress, subprocess
import urllib.error, urllib.parse, urllib.request
from datetime import datetime, timezone, timedelta
from collections import defaultdict, deque
from typing import Dict, Any, List, Optional, Tuple

from fastapi import FastAPI, HTTPException, Query, Request, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import yt_dlp

# Config (put secrets in Render Environment Variables, never in GitHub)
ENV = os.getenv("ENV", "production").lower()
DEFAULT_ORIGINS = "https://yt4all.online,https://www.yt4all.online" if ENV == "production" else "https://yt4all.online,https://www.yt4all.online,http://localhost:8000,http://127.0.0.1:8000"
ALLOWED_ORIGINS = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", DEFAULT_ORIGINS).split(",") if o.strip()]
ALLOWED_HOSTS = {urllib.parse.urlparse(o).hostname.lower() for o in ALLOWED_ORIGINS if urllib.parse.urlparse(o).hostname}

MAX_CONCURRENT = int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "2"))
MAX_DURATION = int(os.getenv("MAX_DURATION_SECONDS", "7200"))
MAX_BYTES = int(os.getenv("MAX_FILESIZE_MB", "250")) * 1024 * 1024
MAX_READY, MAX_READY_BYTES = int(os.getenv("MAX_READY_FILES", "15")), int(os.getenv("MAX_READY_TOTAL_MB", "300")) * 1024 * 1024
BW_LIMIT_BYTES = int(os.getenv("MONTHLY_BANDWIDTH_MB", "5000")) * 1024 * 1024
CACHE_TTL, READY_TTL, CACHE_MAX, MAX_ATTEMPTS = 1200, 300, 500, 3
INFO_RL, DL_RL, LOGIN_MAX_FAILS, LOGIN_WIN, SESS_TTL = 15, 8, 5, 900, 8 * 3600

YTDLP_VERBOSE = os.getenv("YTDLP_VERBOSE", "false").lower() in ("1", "true", "yes")
YT_CLIENTS = [c.strip() for c in os.getenv("YT_PLAYER_CLIENTS", "").split(",") if c.strip()]
YT_PROXY = os.getenv("YT_PROXY", "").strip()

RAW_ADM = "/" + os.getenv("ADMIN_PATH", "admin").strip().strip("/")
ADMIN_PATH = RAW_ADM if re.fullmatch(r"/[A-Za-z0-9_-]{3,40}", RAW_ADM) else "/admin"
ADMIN_USER, ADMIN_PASS = os.getenv("ADMIN_USERNAME", "").strip(), os.getenv("ADMIN_PASSWORD", "")
ADMIN_ENABLED = bool(ADMIN_USER and ADMIN_PASS)
SESS_SECRET = (os.getenv("SESSION_SECRET", "").strip() or secrets.token_urlsafe(32)).encode("utf-8")
ADM_COOKIE = "yt4all_adm_sess"
RENDER_API_KEY, RENDER_SVC_ID = os.getenv("RENDER_API_KEY", "").strip(), os.getenv("RENDER_SERVICE_ID", "").strip()

TRACKING_QS = {"igsh", "igshid", "jplx", "fbclid", "gclid", "si", "feature", "is_from_webapp", "sender_device", "web_id", "_r", "_t", "checksum", "tt_from", "u_code", "fl", "fe", "share_id", "share_link_id"}
PERMANENT_ERRS = ("live streams cannot be downloaded", "videos longer than 2 hours", "video unavailable", "private video", "this video is private", "has been removed", "account has been terminated", "video not found", "page not found", "http error 404", "copyright")
PLATFORMS = ("youtube", "vimeo", "instagram", "tiktok", "facebook", "other")
IG_B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
IST, START_TS = timezone(timedelta(hours=5, minutes=30)), time.time()
STATS_FILE = os.path.join(tempfile.gettempdir(), "yt4all_stats_v1.json")

def _find_deno() -> Optional[str]:
    found = shutil.which("deno")
    if found: return found
    try:
        import deno
        return deno.find_deno_bin()
    except Exception: return None

def _find_cookies() -> Optional[str]:
    for c in (("/etc/secrets/cookies.txt",) if ENV == "production" else ("/etc/secrets/cookies.txt", "cookies.txt")):
        if os.path.isfile(c): return c
    return None

def _load_impersonate():
    try:
        import curl_cffi  # noqa: F401
        from yt_dlp.networking.impersonate import ImpersonateTarget
        return ImpersonateTarget.from_str("chrome")
    except Exception: return None

HAS_FFMPEG, DENO_BIN, CHROME_IMP = shutil.which("ffmpeg") is not None, _find_deno(), _load_impersonate()

app = FastAPI(title="YT4All", docs_url=None if ENV == "production" else "/docs", redoc_url=None if ENV == "production" else "/redoc", openapi_url=None if ENV == "production" else "/openapi.json")
app.add_middleware(CORSMiddleware, allow_origins=ALLOWED_ORIGINS, allow_credentials=False, allow_methods=["GET", "POST"], allow_headers=["Content-Type"])
os.makedirs("public", exist_ok=True)
app.mount("/static", StaticFiles(directory="public"), name="static")

dl_sem = asyncio.Semaphore(MAX_CONCURRENT)
info_cache: Dict[str, Dict[str, Any]] = {}
strat_cache: Dict[str, Dict[str, Any]] = {}
ready_files: Dict[str, Dict[str, Any]] = {}
rate_buckets: Dict[str, deque] = defaultdict(deque)
render_bw_cache: Dict[str, Any] = {"ts": 0.0, "data": None}

# Analytics (in-memory + ephemeral JSON snapshot; resets on Render spin-down/redeploy)
def _new_stats() -> Dict[str, Any]:
    now = datetime.now(IST)
    return {
        "month": now.strftime("%Y-%m"), "started_at": now.strftime("%d %b %Y, %I:%M %p IST"),
        "videos_streamed": 0, "audio_streamed": 0, "cdn_redirects": 0, "yt_embed_clicks": 0,
        "thumbnails": 0, "fetches": 0, "errors": 0, "stream_bytes": 0, "thumb_bytes": 0, "http_bytes": 0,
        "platforms": {p: {"fetches": 0, "downloads": 0, "redirects": 0, "bytes": 0, "errors": 0} for p in PLATFORMS},
        "recent": [],
    }

def _load_stats() -> Dict[str, Any]:
    try:
        if os.path.isfile(STATS_FILE):
            with open(STATS_FILE, "r", encoding="utf-8") as fh:
                d = json.load(fh)
            if isinstance(d, dict) and d.get("month") == datetime.now(IST).strftime("%Y-%m"):
                base = _new_stats()
                base.update({k: v for k, v in d.items() if k in base and k != "platforms"})
                for p in PLATFORMS:
                    if isinstance(d.get("platforms", {}).get(p), dict): base["platforms"][p].update(d["platforms"][p])
                return base
    except Exception: pass
    return _new_stats()

STATS: Dict[str, Any] = _load_stats()
_stats_dirty = False

def _save_stats():
    global _stats_dirty
    if not _stats_dirty: return
    try:
        with open(STATS_FILE + ".tmp", "w", encoding="utf-8") as fh: json.dump(STATS, fh)
        os.replace(STATS_FILE + ".tmp", STATS_FILE)
        _stats_dirty = False
    except Exception: pass

def _check_month():
    global STATS, _stats_dirty
    if STATS.get("month") != datetime.now(IST).strftime("%Y-%m"):
        STATS, _stats_dirty = _new_stats(), True

def record_event(plat: str, action: str, mode: str, detail: str = "", nbytes: int = 0, ok: bool = True):
    global _stats_dirty
    _check_month()
    p = plat if plat in STATS["platforms"] else "other"
    pm = STATS["platforms"][p]
    if action == "fetch": STATS["fetches"] += 1; pm["fetches"] += 1
    elif action == "stream_video": STATS["videos_streamed"] += 1; STATS["stream_bytes"] += nbytes; pm["downloads"] += 1; pm["bytes"] += nbytes
    elif action == "stream_audio": STATS["audio_streamed"] += 1; STATS["stream_bytes"] += nbytes; pm["downloads"] += 1; pm["bytes"] += nbytes
    elif action == "redirect": STATS["cdn_redirects"] += 1; pm["downloads"] += 1; pm["redirects"] += 1
    elif action == "yt_button": STATS["yt_embed_clicks"] += 1; pm["downloads"] += 1
    elif action == "thumbnail": STATS["thumbnails"] += 1; STATS["thumb_bytes"] += nbytes
    if not ok: STATS["errors"] += 1; pm["errors"] += 1
    STATS["recent"].insert(0, {"ts": datetime.now(IST).strftime("%d %b %I:%M %p"), "platform": p.title(), "mode": mode, "detail": re.sub(r"[^\w .:+/-]", "", str(detail))[:28], "size_mb": round(nbytes / 1048576, 2) if nbytes else 0.0, "ok": bool(ok)})
    del STATS["recent"][40:]
    _stats_dirty = True

# Security Middleware, Real IP (Render/Cloudflare), Origin Check & Admin Auth
@app.middleware("http")
async def security_headers_mw(request: Request, call_next):
    resp = await call_next(request)
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["X-Frame-Options"] = "DENY"
    resp.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    resp.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
    if ENV == "production": resp.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
    path = request.url.path
    if path.startswith(ADMIN_PATH) or path.startswith("/api/"):
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["X-Robots-Tag"] = "noindex, nofollow, noarchive"
    if not path.startswith(("/api/file/", "/api/download", "/api/thumbnail")):
        cl = resp.headers.get("content-length")
        if cl and cl.isdigit(): _check_month(); STATS["http_bytes"] += int(cl)
    return resp

def _valid_ip(v: str) -> Optional[str]:
    try: return str(ipaddress.ip_address(v.strip())) if v else None
    except ValueError: return None

def get_client_ip(request: Request) -> str:
    for h in ("cf-connecting-ip", "true-client-ip"):
        ip = _valid_ip(request.headers.get(h, ""))
        if ip: return ip
    xff = request.headers.get("x-forwarded-for", "")
    for part in reversed(xff.split(",")):
        ip = _valid_ip(part)
        if ip: return ip
    return (_valid_ip(request.client.host) or request.client.host) if request.client and request.client.host else "unknown"

def check_same_origin(request: Request):
    hosts = set(ALLOWED_HOSTS)
    if request.url.hostname: hosts.add(request.url.hostname.lower())
    for h in ("origin", "referer"):
        val = request.headers.get(h, "").strip()
        if val:
            ph = (urllib.parse.urlparse(val).hostname or "").lower()
            if ph and ph not in hosts: raise HTTPException(status_code=403, detail="Cross-origin request blocked.")

def _b64e(b: bytes) -> str: return base64.urlsafe_b64encode(b).rstrip(b"=").decode("ascii")
def _b64d(s: str) -> bytes: return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))
def _eq(a: str, b: str) -> bool: return hmac.compare_digest(hashlib.sha256(a.encode()).digest(), hashlib.sha256(b.encode()).digest())

def make_token(user: str) -> str:
    pl = _b64e(json.dumps({"u": user, "exp": int(time.time()) + SESS_TTL}).encode())
    return f"{pl}.{_b64e(hmac.new(SESS_SECRET, pl.encode('ascii'), hashlib.sha256).digest())}"

def is_admin(request: Request) -> bool:
    if not ADMIN_ENABLED: return False
    tok = request.cookies.get(ADM_COOKIE, "")
    if "." not in tok or len(tok) > 512: return False
    pl, sig = tok.split(".", 1)
    if not hmac.compare_digest(sig, _b64e(hmac.new(SESS_SECRET, pl.encode("ascii"), hashlib.sha256).digest())): return False
    try:
        d = json.loads(_b64d(pl).decode())
        return d.get("exp", 0) > time.time() and _eq(str(d.get("u", "")), ADMIN_USER)
    except Exception: return False

def require_admin(request: Request):
    if not ADMIN_ENABLED: raise HTTPException(status_code=404, detail="Not Found")
    if not is_admin(request): raise HTTPException(status_code=401, detail="Unauthorized")

def enforce_rl(ip: str, bucket: str, limit: int, win: int = 60, peek: bool = False):
    now = time.time()
    if len(rate_buckets) > 2000:
        for k in [k for k, dq in rate_buckets.items() if not dq or now - dq[-1] > 900]: rate_buckets.pop(k, None)
    q = rate_buckets[f"{bucket}:{ip}"]
    while q and now - q[0] > win: q.popleft()
    if len(q) >= limit: raise HTTPException(status_code=429, detail="Too many requests. Please wait and try again.")
    if not peek: q.append(now)

def validate_url(raw: str) -> str:
    url = raw.strip()
    if not url or len(url) > 2048: raise HTTPException(status_code=400, detail="Please provide a valid URL.")
    p = urllib.parse.urlparse(url)
    if p.scheme not in ("http", "https") or not p.hostname or p.username or p.password or p.port not in (None, 80, 443):
        raise HTTPException(status_code=400, detail="Only standard public http:// or https:// links are allowed.")
    host = p.hostname.lower()
    if host in ("localhost", "localhost.localdomain") or host.endswith((".local", ".internal")):
        raise HTTPException(status_code=400, detail="Invalid or restricted host.")
    try:
        for info in socket.getaddrinfo(host, None):
            ip = ipaddress.ip_address(info[4][0])
            if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved or ip.is_unspecified:
                raise HTTPException(status_code=400, detail="Restricted network address.")
    except HTTPException: raise
    except Exception: raise HTTPException(status_code=400, detail="Could not resolve the provided domain.")
    return url

# Platform helpers + smart fallback strategies
def _hmatch(host: str, domains: Tuple[str, ...]) -> bool:
    h = (host or "").lower().rstrip(".")
    return any(h == d or h.endswith("." + d) for d in domains)

def _clean_qs(url: str) -> str:
    p = urllib.parse.urlparse(url.strip())
    if not p.query: return urllib.parse.urlunparse(p._replace(fragment=""))
    pairs = [(k, v) for k, v in urllib.parse.parse_qsl(p.query) if k.lower() not in TRACKING_QS and not k.lower().startswith("utm_")]
    return urllib.parse.urlunparse(p._replace(query=urllib.parse.urlencode(pairs), fragment=""))

def is_yt(u: str) -> bool: return _hmatch(urllib.parse.urlparse(u).hostname or "", ("youtu.be", "youtube.com", "youtube-nocookie.com"))
def is_vimeo(u: str) -> bool: return _hmatch(urllib.parse.urlparse(u).hostname or "", ("vimeo.com",))
def is_ig(u: str) -> bool: return _hmatch(urllib.parse.urlparse(u).hostname or "", ("instagram.com",))
def is_tt(u: str) -> bool: return _hmatch(urllib.parse.urlparse(u).hostname or "", ("tiktok.com", "tiktokv.com"))
def is_fb(u: str) -> bool: return _hmatch(urllib.parse.urlparse(u).hostname or "", ("facebook.com", "fb.watch"))
def detect_platform(u: str) -> str:
    return "youtube" if is_yt(u) else ("vimeo" if is_vimeo(u) else ("instagram" if is_ig(u) else ("tiktok" if is_tt(u) else ("facebook" if is_fb(u) else "other"))))

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl): return None

def _build_opener() -> urllib.request.OpenerDirector:
    handlers: List[Any] = [_NoRedirect()]
    if YT_PROXY: handlers.insert(0, urllib.request.ProxyHandler({"http": YT_PROXY, "https": YT_PROXY}))
    return urllib.request.build_opener(*handlers)

def _http_get_noredir(url: str, headers: Dict[str, str], use_imp: bool = False, timeout: int = 7, max_bytes: int = 262144) -> Tuple[int, Dict[str, str], str]:
    validate_url(url)
    if use_imp and CHROME_IMP is not None:
        try:
            import curl_cffi.requests as creq
            proxies = {"http": YT_PROXY, "https": YT_PROXY} if YT_PROXY else None
            r = creq.get(url, headers=headers, impersonate="chrome", allow_redirects=False, timeout=timeout, proxies=proxies)
            lh = {k.lower(): str(v) for k, v in r.headers.items()}
            body = (r.content[:max_bytes]).decode("utf-8", errors="ignore") if r.status_code not in (301, 302, 303, 307, 308) else ""
            return int(r.status_code), lh, body
        except Exception:
            pass
    opener = _build_opener()
    req = urllib.request.Request(url, headers=headers)
    try:
        with opener.open(req, timeout=timeout) as r:
            lh = {k.lower(): str(v) for k, v in r.headers.items()}
            body = r.read(max_bytes).decode("utf-8", errors="ignore")
            return int(r.status), lh, body
    except urllib.error.HTTPError as e:
        lh = {k.lower(): str(v) for k, v in (e.headers.items() if e.headers else [])}
        body = ""
        if e.code not in (301, 302, 303, 307, 308):
            try: body = e.read(max_bytes).decode("utf-8", errors="ignore")
            except Exception: pass
        return int(e.code), lh, body

def _download_media_url(url: str, dest_path: str, referer: str = "", max_bytes: int = 0) -> int:
    """Download a direct media URL safely (validates every redirect hop, blocks HTML error pages)."""
    cap = max_bytes or MAX_BYTES
    hdrs = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if referer: hdrs["Referer"] = referer
    cur = validate_url(url)
    opener = _build_opener()
    for _ in range(5):
        req = urllib.request.Request(cur, headers=hdrs)
        try:
            with opener.open(req, timeout=30) as r:
                ct = (r.headers.get("Content-Type") or "").split(";")[0].strip().lower()
                if ct.startswith(("text/html", "application/json")):
                    raise RuntimeError(f"CDN returned {ct} instead of video")
                total = 0
                with open(dest_path, "wb") as out_f:
                    while chunk := r.read(65536):
                        total += len(chunk)
                        if total > cap:
                            raise HTTPException(status_code=400, detail="File exceeds server limit.")
                        out_f.write(chunk)
                if total < 1024:
                    raise RuntimeError(f"Downloaded media too small ({total} bytes)")
                return total
        except urllib.error.HTTPError as e:
            if e.code in (301, 302, 303, 307, 308) and e.headers and e.headers.get("Location"):
                cur = validate_url(urllib.parse.urljoin(cur, e.headers["Location"]))
                continue
            raise RuntimeError(f"CDN HTTP {e.code}")
    raise RuntimeError("Too many CDN redirects")

def _resolve_hop(url: str, hops: int = 4, mobile: bool = True) -> str:
    ua = "Mozilla/5.0 (Linux; Android 13; Mobile) AppleWebKit/537.36 Chrome/131.0.0.0 Mobile Safari/537.36" if mobile else "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"
    cur = url.strip()
    for _ in range(hops):
        try: code, hdrs, _ = _http_get_noredir(cur, {"User-Agent": ua}, False, 7, 0)
        except Exception: break
        if code in (301, 302, 303, 307, 308) and hdrs.get("location"):
            try: cur = validate_url(urllib.parse.urljoin(cur, hdrs["location"])); continue
            except HTTPException: break
        break
    return cur

# Instagram /share/ resolver + direct embed MP4 fallback
def _ig_media_id_to_shortcode(media_id: str) -> Optional[str]:
    digits = str(media_id).split("_", 1)[0].strip()
    if not digits.isdigit(): return None
    n = int(digits)
    if n <= 0: return None
    chars = []
    while n > 0:
        n, rem = divmod(n, 64)
        chars.append(IG_B64[rem])
    code = "".join(reversed(chars))
    return code if 5 <= len(code) <= 20 else None

def _ig_canonical_from_url(u: str) -> Optional[str]:
    if not u: return None
    raw = html.unescape(u.strip())
    if raw.startswith("/"): raw = "https://www.instagram.com" + raw
    p = urllib.parse.urlparse(raw)
    if not _hmatch(p.hostname or "", ("instagram.com",)): return None
    m = re.match(r"^/(reel|reels|p|tv)/([A-Za-z0-9_-]{5,24})/?", p.path)
    if m:
        seg = "reel" if m.group(1) == "reels" else m.group(1)
        return f"https://www.instagram.com/{seg}/{m.group(2)}/"
    if "/accounts/login" in p.path:
        nxt = urllib.parse.parse_qs(p.query).get("next", [""])[0]
        if nxt: return _ig_canonical_from_url(urllib.parse.unquote(nxt))
    return None

def _norm_ig_text(body: str) -> str:
    s = re.sub(r'\\+"', '"', body)
    s = re.sub(r'\\+/', '/', s)
    for hx, ch in (('u0026', '&'), ('u0025', '%'), ('u003d', '='), ('u003f', '?'), ('u002f', '/'), ('x26', '&'), ('x3d', '='), ('x2f', '/')):
        s = re.sub(rf'\\+{hx}', ch, s, flags=re.I)
    return s

def _ig_canonical_from_html(body: str) -> Optional[str]:
    if not body: return None
    for pat in (
        r'<link[^>]+rel=["\']canonical["\'][^>]+href=["\']([^"\']+)["\']',
        r'<meta[^>]+property=["\']og:url["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:url["\']',
    ):
        for m in re.findall(pat, body, re.I):
            c = _ig_canonical_from_url(m)
            if c: return c
    norm = _norm_ig_text(body)
    m = re.search(r"https?://(?:www\.)?instagram\.com/(reel|reels|p|tv)/([A-Za-z0-9_-]{5,24})", norm)
    if m:
        return f"https://www.instagram.com/{'reel' if m.group(1)=='reels' else m.group(1)}/{m.group(2)}/"
    m = re.search(r'"shortcode"\s*:\s*"([A-Za-z0-9_-]{5,24})"', norm)
    if m: return f"https://www.instagram.com/reel/{m.group(1)}/"
    for pat in (r'instagram://media\?id=(\d{10,25})', r'"media_id"\s*:\s*"(\d{10,25})'):
        m = re.search(pat, norm)
        if m and (sc := _ig_media_id_to_shortcode(m.group(1))):
            return f"https://www.instagram.com/reel/{sc}/"
    return None

def _resolve_ig_share(raw_url: str) -> Tuple[Optional[str], str]:
    clean = _clean_qs(raw_url)
    profiles = [
        ({"User-Agent": "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)", "Accept": "text/html,*/*"}, True),
        ({"User-Agent": "WhatsApp/2.24.0 A", "Accept": "*/*"}, False),
        ({"User-Agent": "curl/8.7.1", "Accept": "*/*"}, False),
        ({"User-Agent": "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36", "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", "Accept-Language": "en-US,en;q=0.9", "Sec-Fetch-Dest": "document", "Sec-Fetch-Mode": "navigate", "Upgrade-Insecure-Requests": "1"}, True),
    ]
    diag = []
    for hdrs, try_imp in profiles:
        cur = clean
        for _ in range(4):
            try: code, rh, body = _http_get_noredir(cur, hdrs, use_imp=(try_imp and CHROME_IMP is not None), timeout=6, max_bytes=262144)
            except Exception:
                diag.append(f"{hdrs['User-Agent'][:10]}:err"); break
            loc = rh.get("location", "")
            diag.append(f"{hdrs['User-Agent'][:10]}:{code}")
            if loc:
                got = _ig_canonical_from_url(urllib.parse.urljoin(cur, loc))
                if got:
                    print(f"[YT4All ig-share RESOLVED] {clean} -> {got} via {hdrs['User-Agent'][:16]}", flush=True)
                    return got, ",".join(diag)
                nxt = urllib.parse.urljoin(cur, loc)
                try:
                    validate_url(nxt)
                    if is_ig(nxt) and "/accounts/login" not in nxt:
                        cur = nxt; continue
                except HTTPException:
                    pass
                break
            if body:
                got = _ig_canonical_from_html(body)
                if got:
                    print(f"[YT4All ig-share HTML] {clean} -> {got} via {hdrs['User-Agent'][:16]}", flush=True)
                    return got, ",".join(diag)
            break
    print(f"[YT4All ig-share UNRESOLVED] {clean} diag={','.join(diag)}", flush=True)
    return None, ",".join(diag)

def _unescape_media_url(raw: str) -> Optional[str]:
    if not raw: return None
    s = html.unescape(_norm_ig_text(raw)).strip().strip('"').strip("'")
    if not s.startswith(("http://", "https://")): return None
    try: return validate_url(s)
    except HTTPException: return None

def _extract_ig_embed_info(canon_url: str) -> Optional[Dict[str, Any]]:
    m = re.match(r"^/(reel|p|tv)/([A-Za-z0-9_-]{5,24})/?", urllib.parse.urlparse(canon_url).path)
    if not m: return None
    seg, code = m.group(1), m.group(2)
    embed_urls = [f"https://www.instagram.com/{seg}/{code}/embed/captioned/", f"https://www.instagram.com/{seg}/{code}/embed/"]
    if seg != "reel": embed_urls.append(f"https://www.instagram.com/reel/{code}/embed/captioned/")
    hdr_sets = [
        {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36", "Accept": "text/html,application/xhtml+xml", "Accept-Language": "en-US,en;q=0.9", "Referer": "https://www.instagram.com/"},
        {"User-Agent": "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)", "Accept": "text/html,*/*"},
    ]
    for eurl in embed_urls:
        for hdrs in hdr_sets:
            try: st, _, body = _http_get_noredir(eurl, hdrs, use_imp=(CHROME_IMP is not None), timeout=8, max_bytes=400000)
            except Exception: continue
            if st != 200 or not body: continue
            norm = _norm_ig_text(body)
            video_url = None
            for pat in (
                r'"video_url"\s*:\s*"(https?://[^"]+)"',
                r'<meta[^>]+property=["\']og:video(?::secure_url)?["\'][^>]+content=["\']([^"\']+)["\']',
                r'<video[^>]+src=["\']([^"\']+)["\']',
            ):
                mm = re.search(pat, norm, re.I)
                if mm and (cand := _unescape_media_url(mm.group(1))):
                    video_url = cand; break
            if not video_url: continue
            thumb_url = ""
            for tpat in (
                r'"display_url"\s*:\s*"(https?://[^"]+)"',
                r'"thumbnail_src"\s*:\s*"(https?://[^"]+)"',
                r'<img[^>]+class=["\'][^"\']*EmbeddedMediaImage[^"\']*["\'][^>]+src=["\']([^"\']+)["\']',
                r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']',
            ):
                tm = re.search(tpat, norm, re.I)
                if tm and (tval := _unescape_media_url(tm.group(1))):
                    thumb_url = tval; break
            title = f"Instagram Reel ({code})"
            cm = re.search(r'<div[^>]+class=["\'][^"\']*Caption[^"\']*["\'][^>]*>(.*?)</div>', body, re.I | re.S)
            if cm:
                txt = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", cm.group(1)))).strip()
                if txt: title = txt[:90]
            print(f"[YT4All ig-embed RECOVERED] code={code} from={eurl}", flush=True)
            return {
                "title": title, "thumbnail": thumb_url, "duration": "", "extractor": "Instagram (Embed)", "max_real_height": 1080,
                "formats": [
                    {"format_id": "ig_direct", "height": 1080, "label": "Best Available MP4", "ext": "MP4", "kind": "video+audio", "size": "1-Tap MP4 Save", "requires_ad": False, "badge": "Recommended", "direct_url": video_url, "server_only": True},
                    {"format_id": "bestaudio", "height": 0, "label": "Audio Only (MP3)" if HAS_FFMPEG else "Audio Only (Best Available)", "ext": "MP3" if HAS_FFMPEG else "M4A", "kind": "audio", "size": "High Bitrate", "requires_ad": False, "badge": "Audio", "direct_url": None},
                ],
                "_winner": {"url": canon_url, "label": "ig-embed-direct", "imp": False, "pc": None, "direct_video_url": video_url},
            }
    return None

def _yt_id(url: str) -> Optional[str]:
    p = urllib.parse.urlparse(url.strip())
    h = (p.hostname or "").lower().removeprefix("www.").removeprefix("m.")
    if h == "youtu.be": vid = p.path.lstrip("/").split("/")[0]
    elif h in ("youtube.com", "youtube-nocookie.com", "music.youtube.com"):
        parts = [x for x in p.path.split("/") if x]
        vid = urllib.parse.parse_qs(p.query).get("v", [None])[0] if p.path == "/watch" else (parts[1] if len(parts) >= 2 and parts[0] in ("shorts", "embed", "live", "v") else None)
    else: vid = None
    return vid if vid and re.fullmatch(r"[A-Za-z0-9_-]{11}", vid) else None

def build_candidates(raw: str, pref: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    clean, cands = _clean_qs(raw), []
    p = urllib.parse.urlparse(clean)
    host = (p.hostname or "").lower()
    if is_vimeo(raw):
        embed, web = None, clean
        if host in ("vimeo.com", "www.vimeo.com", "m.vimeo.com") and (m := re.match(r"^/(\d+)(?:/([A-Za-z0-9]+))?/?$", p.path)):
            hv = m.group(2) or urllib.parse.parse_qs(p.query).get("h", [None])[0]
            embed = f"https://player.vimeo.com/video/{m.group(1)}" + (f"?h={hv}" if hv and re.fullmatch(r"[A-Za-z0-9]+", hv) else "")
        elif host == "player.vimeo.com" and (m := re.match(r"^/video/(\d+)/?$", p.path)):
            hv = urllib.parse.parse_qs(p.query).get("h", [None])[0]
            embed, web = clean, f"https://vimeo.com/{m.group(1)}" + (f"/{hv}" if hv and re.fullmatch(r"[A-Za-z0-9]+", hv) else "")
        if embed:
            cands.append({"url": embed, "label": "vimeo-player", "imp": False, "pc": None})
            if CHROME_IMP is not None: cands.append({"url": embed, "label": "vimeo-player-imp", "imp": True, "pc": None})
        if web != embed: cands.append({"url": web, "label": "vimeo-web", "imp": False, "pc": None})
    elif is_ig(raw):
        canon = _ig_canonical_from_url(clean)
        if not canon and p.path.startswith("/share/"):
            canon, _ = _resolve_ig_share(clean)
            if not canon and (sm := re.match(r"^/share/(reel|reels|p|tv)/([A-Za-z0-9_-]{5,24})/?", p.path)):
                seg = "reel" if sm.group(1) == "reels" else sm.group(1)
                canon = f"https://www.instagram.com/{seg}/{sm.group(2)}/"
        if canon:
            cands.append({"url": canon, "label": "ig-canonical", "imp": False, "pc": None})
            if CHROME_IMP is not None: cands.append({"url": canon, "label": "ig-imp", "imp": True, "pc": None})
            cands.append({"url": f"{canon}embed/captioned/", "label": "ig-embed", "imp": False, "pc": None})
        else:
            cands.append({"url": clean, "label": "ig-share-raw", "imp": False, "pc": None})
    elif is_tt(raw):
        res = _clean_qs(_resolve_hop(clean, 4, False)) if (host in ("vm.tiktok.com", "vt.tiktok.com") or p.path.startswith("/t/")) else clean
        vm = re.search(r"/(?:video|photo|embed/v2)/(\d+)", urllib.parse.urlparse(res).path)
        if CHROME_IMP is not None: cands.append({"url": res, "label": "tt-imp", "imp": True, "pc": None})
        cands.append({"url": res, "label": "tt-default", "imp": False, "pc": None})
        if vm: cands.append({"url": f"https://www.tiktok.com/embed/v2/{vm.group(1)}", "label": "tt-embed", "imp": CHROME_IMP is not None, "pc": None})
    elif is_yt(raw):
        vid = _yt_id(raw)
        canon = f"https://www.youtube.com/watch?v={vid}" if vid else clean
        cands.append({"url": canon, "label": "yt-default", "imp": False, "pc": YT_CLIENTS or None})
        if not YT_CLIENTS: cands.append({"url": canon, "label": "yt-fallback", "imp": False, "pc": ["web_embedded", "tv_samsung", "visionos"]})
        if CHROME_IMP is not None: cands.append({"url": canon, "label": "yt-imp", "imp": True, "pc": YT_CLIENTS or None})
    else:
        if is_fb(raw) and CHROME_IMP is not None: cands.append({"url": clean, "label": "fb-imp", "imp": True, "pc": None})
        cands.append({"url": clean, "label": "default", "imp": False, "pc": None})
        if CHROME_IMP is not None and not is_fb(raw): cands.append({"url": clean, "label": "default-imp", "imp": True, "pc": None})
    if pref: cands.insert(0, {"url": pref["url"], "label": pref.get("label", "cached"), "imp": bool(pref.get("imp")), "pc": pref.get("pc")})
    out, seen = [], set()
    for c in cands:
        k = (c["url"], c["imp"], tuple(c["pc"] or ()))
        if k not in seen: seen.add(k); out.append(c)
    return out[:MAX_ATTEMPTS]

def _ydl_opts(imp: bool = False, pc: Optional[List[str]] = None) -> Dict[str, Any]:
    o: Dict[str, Any] = {"verbose": YTDLP_VERBOSE, "quiet": not YTDLP_VERBOSE, "no_warnings": not YTDLP_VERBOSE, "noplaylist": True, "sleep_requests": 1, "socket_timeout": 18, "retries": 1}
    if DENO_BIN: o["js_runtimes"] = {"deno": {"path": DENO_BIN}}
    if (cf := _find_cookies()): o["cookiefile"] = cf
    if pc: o["extractor_args"] = {"youtube": {"player_client": list(pc)}}
    if YT_PROXY: o["proxy"] = YT_PROXY
    if imp and CHROME_IMP is not None: o["impersonate"] = CHROME_IMP
    return o

def _friendly_err(url: str, err: str) -> str:
    low = (err or "").lower()
    if is_yt(url) and any(t in low for t in ("429", "403", "failed to extract any player response", "sign in to confirm", "bot")):
        return "YouTube blocked this server IP. Use the hosted YouTube button on the homepage, or set YT_PROXY / cookies.txt in Render."
    if is_ig(url):
        if "/share/" in url.lower() and ("429" in low or "generic" in low or "unresolved" in low):
            return "Instagram rate-limited this server IP (HTTP 429) while resolving your /share/ link. Wait a minute, add curl_cffi>=0.17.0 or YT_PROXY on Render, or paste the /reel/ link."
        if any(t in low for t in ("can't be seen by certain audiences", "login required", "cookies", "rate-limit")):
            return "Instagram restricted this post or asked for login from this server IP. Only unrestricted public Reels/posts download without cookies or a proxy."
    if is_vimeo(url) and any(t in low for t in ("logged-in", "cookies", "password", "private", "401", "unauthorized")): return "This Vimeo video is private, password-protected, or blocks anonymous embedding."
    if is_tt(url) and any(t in low for t in ("403", "impersonat", "forbidden", "captcha")): return "TikTok blocked this automated request. Add curl_cffi>=0.17.0 to requirements.txt on Render."
    if "private" in low: return "This video is private and cannot be downloaded."
    if "unavailable" in low or "removed" in low or "http error 404" in low: return "This video is unavailable or has been removed."
    if "429" in low: return "The platform temporarily rate-limited this server IP. Please wait a minute and retry."
    if "cdn http 403" in low or "cdn returned text/html" in low: return "The platform blocked direct download of this video link. Please tap Fetch Video again and retry."
    return "Could not fetch this video right now. Make sure the link is public and try again."

# Disk, cleanup & optional Render Metrics API
def _mime(fp: str) -> str:
    return {".mp4": "video/mp4", ".webm": "video/webm", ".mkv": "video/x-matroska", ".mov": "video/quicktime", ".mp3": "audio/mpeg", ".m4a": "audio/mp4", ".ogg": "audio/ogg", ".wav": "audio/wav"}.get(os.path.splitext(fp)[1].lower(), "application/octet-stream")

def _safe_name(name: str, fb: str = "yt4all-video.mp4") -> str:
    b, ext = os.path.splitext(name or "")
    b = re.sub(r"\s+", " ", re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", b)).strip()[:80].strip(". ")
    ext = re.sub(r"[^a-zA-Z0-9.]", "", ext).lower()
    return f"{b}{ext if ext and len(ext) <= 6 else (os.path.splitext(fb)[1] or '.mp4')}" if b else fb

def _rm_ready(tok: str):
    e = ready_files.pop(tok, None)
    if e: shutil.rmtree(e["tmp_dir"], ignore_errors=True)

def _ready_bytes() -> int:
    t = 0
    for e in list(ready_files.values()):
        try: t += os.path.getsize(e["path"])
        except Exception: pass
    return t

def _clean_ready():
    cut = time.time() - READY_TTL
    for tok in [k for k, v in list(ready_files.items()) if v["ts"] < cut]: _rm_ready(tok)
    while len(ready_files) >= MAX_READY or (ready_files and _ready_bytes() > MAX_READY_BYTES):
        _rm_ready(min(ready_files, key=lambda k: ready_files[k]["ts"]))

def _clean_stale():
    act, root, cut = {e["tmp_dir"] for e in ready_files.values()}, tempfile.gettempdir(), time.time() - 900
    try:
        for e in os.listdir(root):
            p = os.path.join(root, e)
            if e.startswith("yt4all_") and p not in act and os.path.isdir(p) and os.path.getmtime(p) < cut: shutil.rmtree(p, ignore_errors=True)
    except Exception: pass

def _fetch_render_bw() -> Optional[Dict[str, Any]]:
    if not RENDER_API_KEY or not RENDER_SVC_ID: return None
    if time.time() - render_bw_cache["ts"] < 300 and render_bw_cache["data"] is not None: return render_bw_cache["data"]
    now = datetime.now(timezone.utc)
    qs = urllib.parse.urlencode({"startTime": str(int(datetime(now.year, now.month, 1, tzinfo=timezone.utc).timestamp())), "endTime": str(int(now.timestamp())), "resource": RENDER_SVC_ID})
    try:
        with urllib.request.urlopen(urllib.request.Request(f"https://api.render.com/v1/metrics/bandwidth?{qs}", headers={"Accept": "application/json", "Authorization": f"Bearer {RENDER_API_KEY}"}), timeout=6) as r:
            pl = json.loads(r.read().decode())
        total, unit = 0.0, ""
        for item in (pl if isinstance(pl, list) else pl.get("items", [pl]) if isinstance(pl, dict) else []):
            if not isinstance(item, dict): continue
            u = str(item.get("unit", "")).lower(); unit = u or unit
            mult = 1 / 1048576 if ("byte" in u and "mega" not in u and "giga" not in u) else (1024.0 if ("gb" in u or "giga" in u) else (1 / 1024 if ("kb" in u or "kilo" in u) else 1.0))
            for pt in item.get("values") or []:
                if isinstance(pt, dict) and isinstance(pt.get("value"), (int, float)): total += float(pt["value"]) * mult
        res = {"ok": True, "used_mb": round(total, 2), "unit": unit or "mb"}
    except Exception:
        res = {"ok": False, "error": "Render Metrics API check failed (verify scoped key permission: View service metrics)."}
    render_bw_cache.update({"ts": time.time(), "data": res})
    return res

def _unwrap(info: Any) -> Dict[str, Any]:
    if not info: raise HTTPException(status_code=400, detail="No video metadata returned.")
    if info.get("_type") == "playlist" and info.get("entries"):
        ents = [e for e in info["entries"] if e]
        if not ents: raise HTTPException(status_code=400, detail="No downloadable video found in this link.")
        return ents[0]
    return info

@app.on_event("startup")
async def _startup():
    print(f"[YT4All Startup] yt-dlp={yt_dlp.version.__version__} | deno={DENO_BIN or 'MISSING'} | ffmpeg={'OK' if HAS_FFMPEG else 'MISSING'} | imp={'chrome' if CHROME_IMP else 'NONE'} | cookies={_find_cookies() or 'NONE'} | proxy={'SET' if YT_PROXY else 'NONE'} | admin={'ON' if ADMIN_ENABLED else 'OFF'} | max_conc={MAX_CONCURRENT}", flush=True)
    async def loop():
        while True: await asyncio.sleep(180); _clean_ready(); _clean_stale(); _save_stats()
    asyncio.create_task(loop())

# Public routes
@app.api_route("/", methods=["GET", "HEAD"])
def home(): return FileResponse("public/index.html")
@app.get("/manifest.json")
def manifest(): return FileResponse("public/manifest.json", media_type="application/manifest+json")
@app.get("/sw.js")
def sw(): return FileResponse("public/sw.js", media_type="application/javascript")
@app.get("/robots.txt")
def robots(): return PlainTextResponse("User-agent: *\nDisallow: /api/\n")
@app.get("/health")
def health(): return {"status": "ok", "active_slots_free": dl_sem._value, "ffmpeg": HAS_FFMPEG, "impersonate": CHROME_IMP is not None}

class FetchReq(BaseModel): url: str
class TrackReq(BaseModel): platform: str; action: str; detail: str = ""

@app.post("/api/track")
async def track_event(payload: TrackReq, request: Request):
    check_same_origin(request); enforce_rl(get_client_ip(request), "info", INFO_RL)
    if payload.platform != "youtube" or payload.action not in ("fetch", "button"): raise HTTPException(status_code=400, detail="Invalid event.")
    det = re.sub(r"[^A-Za-z0-9_-]", "", payload.detail)[:16]
    record_event("youtube", "fetch" if payload.action == "fetch" else "yt_button", "YT Fetch" if payload.action == "fetch" else "YT Embed (0 MB)", det, 0, True)
    return {"ok": True}

def _parse_info(info: Dict[str, Any]) -> Dict[str, Any]:
    if info.get("is_live"): raise HTTPException(status_code=400, detail="Live streams cannot be downloaded.")
    if (info.get("duration") or 0) > MAX_DURATION: raise HTTPException(status_code=400, detail="Videos longer than 2 hours are not supported on this server.")
    rf, seen = [], set()
    for f in sorted(info.get("formats") or [], key=lambda x: (x.get("height") or 0, 1 if x.get("acodec") not in (None, "none") else 0, 1 if x.get("ext") == "mp4" else 0, x.get("tbr") or 0), reverse=True):
        ext, h, fs = (f.get("ext") or "").lower(), f.get("height"), f.get("filesize") or f.get("filesize_approx") or 0
        if fs and fs > MAX_BYTES: continue
        hv, both = f.get("vcodec") not in (None, "none"), f.get("vcodec") not in (None, "none") and f.get("acodec") not in (None, "none")
        if ext in ("mp4", "webm") and hv and h and h not in seen:
            seen.add(h)
            direct = f.get("url") if (both and ext == "mp4" and (f.get("protocol") or "").lower() in ("http", "https") and f.get("url")) else None
            rf.append({"format_id": f["format_id"], "height": h, "label": f"{h}p Full HD" if h == 1080 else (f"{h}p HD" if h >= 720 else f"{h}p"), "ext": "MP4", "kind": "video+audio" if both else "video", "size": f"~{round(fs/1048576,1)} MB" if fs else "Auto size", "requires_ad": h > 1080, "badge": "Watch Ad to Unlock" if h > 1080 else ("Recommended" if h == 1080 else ("Fast" if h == 720 else "")), "direct_url": direct})
    if not rf: rf.append({"format_id": "best", "height": 0, "label": "Best Available Quality", "ext": "MP4", "kind": "video+audio", "size": "Auto size", "requires_ad": False, "badge": "Recommended", "direct_url": None})
    mh, bid, out = rf[0]["height"], rf[0]["format_id"], []
    if 0 < mh <= 1080:
        out += [{"format_id": bid, "height": 4320, "label": "8K Ultra HD (Max Available)", "ext": "MP4", "kind": "video+audio", "size": "Maximum Quality", "requires_ad": True, "badge": "Watch Ad to Unlock", "direct_url": None}, {"format_id": bid, "height": 2160, "label": "4K Ultra HD (Max Available)", "ext": "MP4", "kind": "video+audio", "size": "Maximum Quality", "requires_ad": True, "badge": "Watch Ad to Unlock", "direct_url": None}]
    elif 1080 < mh < 4320:
        out.append({"format_id": bid, "height": 4320, "label": "8K Ultra HD (Max Available)", "ext": "MP4", "kind": "video+audio", "size": "Maximum Quality", "requires_ad": True, "badge": "Watch Ad to Unlock", "direct_url": None})
    out.extend(rf[:6])
    out.append({"format_id": "bestaudio", "height": 0, "label": "Audio Only (MP3)" if HAS_FFMPEG else "Audio Only (Best Available)", "ext": "MP3" if HAS_FFMPEG else "M4A", "kind": "audio", "size": "High Bitrate", "requires_ad": False, "badge": "Audio", "direct_url": None})
    return {"title": info.get("title") or "Video", "thumbnail": info.get("thumbnail") or "", "duration": info.get("duration_string") or "", "extractor": info.get("extractor_key") or "Web", "max_real_height": mh, "formats": out}

def _extract_info_smart(raw: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    cands, last = build_candidates(raw), "Unknown error"
    if is_ig(raw) and cands and cands[0].get("label") == "ig-share-raw":
        raise RuntimeError("ig-share-unresolved 429")
    for i, c in enumerate(cands, 1):
        cu = validate_url(c["url"])
        opts = _ydl_opts(c["imp"], c["pc"]); opts["skip_download"] = True
        try:
            with yt_dlp.YoutubeDL(opts) as ydl: return _parse_info(_unwrap(ydl.extract_info(cu, download=False))), c
        except HTTPException: raise
        except Exception as e:
            last = str(e); print(f"[YT4All info {i}/{len(cands)}] {c['label']} err={last}", flush=True)
            if any(m in last.lower() for m in PERMANENT_ERRS): break
    if is_ig(raw):
        canon = next((_ig_canonical_from_url(c["url"]) for c in cands if _ig_canonical_from_url(c["url"])), None)
        if canon and (emb := _extract_ig_embed_info(canon)):
            winner = emb.pop("_winner")
            return emb, winner
    raise RuntimeError(last)

@app.post("/api/info")
async def get_info(payload: FetchReq, request: Request):
    check_same_origin(request); enforce_rl(get_client_ip(request), "info", INFO_RL)
    url = await asyncio.to_thread(validate_url, payload.url)
    plat, cached = detect_platform(url), info_cache.get(url)
    if cached and (time.time() - cached["ts"] < CACHE_TTL):
        record_event(plat, "fetch", "Fetch (Cache)", "", 0, True); return JSONResponse(cached["data"])
    try: data, win = await asyncio.to_thread(_extract_info_smart, url)
    except HTTPException as he: record_event(plat, "fetch", "Fetch Error", f"HTTP {he.status_code}", 0, False); raise
    except Exception as e:
        print(f"[YT4All /api/info ERROR] url={url} err={e}", flush=True)
        record_event(plat, "fetch", "Fetch Error", "Blocked", 0, False)
        raise HTTPException(status_code=400, detail=_friendly_err(url, str(e)))
    if len(info_cache) >= CACHE_MAX:
        old = min(info_cache, key=lambda k: info_cache[k]["ts"]); info_cache.pop(old, None); strat_cache.pop(old, None)
    now = time.time(); info_cache[url] = {"ts": now, "data": data}; strat_cache[url] = {"ts": now, **win}
    record_event(plat, "fetch", "Fetch", win.get("label", ""), 0, True)
    return JSONResponse(data)

def _save_direct_with_fallback(vurl: str, title: str, tmp: str, is_audio: bool, referer: str) -> str:
    safe_base = _safe_name(f"{title}.mp4", "yt4all-video.mp4")
    mp4_tmp = os.path.join(tmp, safe_base)
    _download_media_url(vurl, mp4_tmp, referer=referer)
    if is_audio and HAS_FFMPEG:
        mp3_tmp = os.path.join(tmp, os.path.splitext(safe_base)[0] + ".mp3")
        subprocess.run(["ffmpeg", "-y", "-i", mp4_tmp, "-vn", "-ab", "192k", mp3_tmp], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=45)
        if os.path.exists(mp3_tmp) and os.path.getsize(mp3_tmp) > 1024:
            return mp3_tmp
    return mp4_tmp

def _dl_smart(raw: str, fid: str, kind: str, tmp: str, pref: Optional[Dict[str, Any]], cached_direct: Optional[str] = None, cached_title: str = "yt4all-video") -> Tuple[str, Dict[str, Any]]:
    is_audio = (kind == "audio" or fid == "bestaudio")
    ref = "https://www.instagram.com/" if is_ig(raw) else ("https://www.facebook.com/" if is_fb(raw) else ("https://vimeo.com/" if is_vimeo(raw) else ""))
    # Fast path: download cached direct CDN URL straight onto the server with safe redirects & matching headers
    if cached_direct:
        try:
            fn = _save_direct_with_fallback(cached_direct, cached_title, tmp, is_audio, ref)
            return fn, (pref or {"url": raw, "label": "direct-server-proxy", "imp": False, "pc": None})
        except HTTPException: raise
        except Exception as ex:
            print(f"[YT4All direct-proxy FAIL] url={raw} err={ex}", flush=True)
    if is_audio: sel = "bestaudio/best"
    elif is_tt(raw): sel = f"{fid}/best[ext=mp4][acodec!=none][vcodec!=none]/b" if fid and fid != "best" else "best[ext=mp4][acodec!=none][vcodec!=none]/b"
    elif HAS_FFMPEG: sel = (f"{fid}[acodec!=none][vcodec!=none]/{fid}+bestaudio/best[ext=mp4][acodec!=none][vcodec!=none]/bestvideo+bestaudio/best" if fid and fid != "best" else "best[ext=mp4][acodec!=none][vcodec!=none]/bestvideo+bestaudio/best")
    else: sel = (f"{fid}[acodec!=none][vcodec!=none]/best[ext=mp4][acodec!=none][vcodec!=none]/best[acodec!=none][vcodec!=none]/best" if fid and fid != "best" else "best[ext=mp4][acodec!=none][vcodec!=none]/best[acodec!=none][vcodec!=none]/best")
    cands, last = build_candidates(raw, pref), "Unknown error"
    if is_ig(raw) and cands and cands[0].get("label") == "ig-share-raw":
        raise RuntimeError("ig-share-unresolved 429")
    # Skip yt-dlp 429 delay when downloading ig_direct — go straight to fresh embed URL first
    if not (is_ig(raw) and fid == "ig_direct"):
        for i, c in enumerate(cands, 1):
            for oldf in os.listdir(tmp):
                try: os.remove(os.path.join(tmp, oldf))
                except Exception: pass
            cu, opts = validate_url(c["url"]), _ydl_opts(c["imp"], c["pc"])
            opts.update({"outtmpl": os.path.join(tmp, "%(title).80s.%(ext)s"), "max_filesize": MAX_BYTES, "format": sel})
            if is_audio and HAS_FFMPEG: opts["postprocessors"] = [{"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": "192"}]
            elif HAS_FFMPEG: opts["merge_output_format"] = "mp4"
            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    info = _unwrap(ydl.extract_info(cu, download=True))
                    rd = info.get("requested_downloads") or []
                    if rd and rd[0].get("filepath") and os.path.exists(rd[0]["filepath"]): return rd[0]["filepath"], c
                    fn = ydl.prepare_filename(info)
                    for p in (os.path.splitext(fn)[0] + ".mp3" if is_audio else None, fn, os.path.splitext(fn)[0] + ".mp4"):
                        if p and os.path.exists(p): return p, c
                    left = [os.path.join(tmp, f) for f in os.listdir(tmp) if os.path.isfile(os.path.join(tmp, f)) and not f.endswith((".part", ".ytdl"))]
                    return (max(left, key=os.path.getsize) if left else fn), c
            except HTTPException: raise
            except Exception as e:
                last = str(e); print(f"[YT4All dl {i}/{len(cands)}] {c['label']} err={last}", flush=True)
                if any(m in last.lower() for m in PERMANENT_ERRS): break
    if is_ig(raw):
        canon = next((_ig_canonical_from_url(c["url"]) for c in cands if _ig_canonical_from_url(c["url"])), None)
        if canon and (emb := _extract_ig_embed_info(canon)):
            vurl = emb["formats"][0]["direct_url"]
            try:
                fn = _save_direct_with_fallback(vurl, emb.get("title") or cached_title, tmp, is_audio, "https://www.instagram.com/")
                return fn, emb["_winner"]
            except HTTPException: raise
            except Exception as ex:
                last = f"{last} | embed_dl={ex}"
                print(f"[YT4All ig-embed-dl FAIL] url={canon} err={ex}", flush=True)
    raise RuntimeError(last)

@app.get("/api/file/{token}")
async def serve_file(token: str):
    if not re.fullmatch(r"[A-Za-z0-9_-]{16,64}", token): raise HTTPException(status_code=404, detail="Invalid link.")
    e = ready_files.get(token)
    if not e or not os.path.exists(e["path"]): _rm_ready(token); raise HTTPException(status_code=404, detail="Link expired. Tap Download again.")
    if not e.get("counted"):
        record_event(e["plat"], "stream_audio" if e["is_audio"] else "stream_video", "Render Stream", e["ext"], os.path.getsize(e["path"]), True); e["counted"] = True
    return FileResponse(path=e["path"], filename=e["filename"], media_type=_mime(e["path"]))

@app.get("/api/download")
async def download_video(request: Request, bg: BackgroundTasks, url: str = Query(...), format_id: str = Query("best"), kind: str = Query("video+audio"), mode: str = Query("redirect"), server: int = Query(0)):
    check_same_origin(request); enforce_rl(get_client_ip(request), "download", DL_RL)
    clean_url = await asyncio.to_thread(validate_url, url)
    plat = detect_platform(clean_url); _clean_ready()
    cached = info_cache.get(clean_url)
    cached_direct, cached_title = None, "yt4all-video"
    if cached:
        cached_title = cached["data"].get("title") or "yt4all-video"
        for fmt in cached["data"].get("formats", []):
            if fmt.get("format_id") == format_id and fmt.get("direct_url"):
                cached_direct = fmt["direct_url"]
                # Only redirect directly for non-Instagram/non-server_only links when user didn't force server save
                if kind != "audio" and server == 0 and not fmt.get("server_only") and format_id != "ig_direct":
                    safe = _safe_name(f"{cached_title}.mp4")
                    record_event(plat, "redirect", "CDN Redirect (0 MB)", fmt.get("label", "MP4"), 0, True)
                    return JSONResponse({"url": cached_direct, "filename": safe, "direct": True}) if mode == "json" else RedirectResponse(url=cached_direct, status_code=302)
                break
    sc = strat_cache.get(clean_url)
    pref = sc if sc and (time.time() - sc["ts"] < CACHE_TTL) else None
    tmp = tempfile.mkdtemp(prefix="yt4all_")
    try:
        async with dl_sem: fn, win = await asyncio.to_thread(_dl_smart, clean_url, format_id, kind, tmp, pref, cached_direct, cached_title)
    except HTTPException: shutil.rmtree(tmp, ignore_errors=True); record_event(plat, "download", "DL Error", format_id, 0, False); raise
    except Exception as e:
        shutil.rmtree(tmp, ignore_errors=True); print(f"[YT4All /api/download ERROR] {e}", flush=True)
        record_event(plat, "download", "DL Error", format_id, 0, False)
        raise HTTPException(status_code=500, detail=_friendly_err(clean_url, str(e)) if ENV == "production" else str(e))
    if not fn or not os.path.exists(fn) or os.path.getsize(fn) < 1024:
        shutil.rmtree(tmp, ignore_errors=True); record_event(plat, "download", "Empty", format_id, 0, False)
        raise HTTPException(status_code=500, detail="Processed file is empty or missing.")
    strat_cache[clean_url] = {"ts": time.time(), **win}
    is_audio = (kind == "audio" or format_id == "bestaudio")
    ext = ".mp3" if (is_audio and HAS_FFMPEG) else os.path.splitext(fn)[1] or ".mp4"
    safe = _safe_name(os.path.basename(fn), f"yt4all-video{ext}")
    if mode == "json":
        tok = secrets.token_urlsafe(16)
        ready_files[tok] = {"path": fn, "filename": safe, "tmp_dir": tmp, "ts": time.time(), "plat": plat, "is_audio": is_audio, "ext": ext.lstrip(".").upper(), "counted": False}
        return JSONResponse({"url": f"/api/file/{tok}", "filename": safe, "direct": False})
    record_event(plat, "stream_audio" if is_audio else "stream_video", "Render Stream", ext.lstrip(".").upper(), os.path.getsize(fn), True)
    bg.add_task(shutil.rmtree, tmp, True)
    return FileResponse(path=fn, filename=safe, media_type=_mime(fn))

@app.get("/api/thumbnail")
async def download_thumb(request: Request, url: str = Query(...)):
    check_same_origin(request); enforce_rl(get_client_ip(request), "info", INFO_RL)
    clean_url = await asyncio.to_thread(validate_url, url)
    def fetch():
        opener, cur = _build_opener(), clean_url
        for _ in range(4):
            try:
                with opener.open(urllib.request.Request(cur, headers={"User-Agent": "Mozilla/5.0"}), timeout=12) as r:
                    ct = (r.headers.get("Content-Type") or "image/jpeg").split(";")[0].strip().lower()
                    if not ct.startswith("image/"): raise HTTPException(status_code=400, detail="URL is not a valid image.")
                    b = r.read(10 * 1024 * 1024)
                    if not b: raise HTTPException(status_code=400, detail="Empty thumbnail.")
                    return b, ct
            except urllib.error.HTTPError as e:
                if e.code in (301, 302, 303, 307, 308) and e.headers.get("Location"):
                    cur = validate_url(urllib.parse.urljoin(cur, e.headers["Location"])); continue
                raise HTTPException(status_code=400, detail="Could not download thumbnail.")
        raise HTTPException(status_code=400, detail="Too many redirects.")
    try: img, ct = await asyncio.to_thread(fetch)
    except HTTPException: raise
    except Exception: raise HTTPException(status_code=400, detail="Could not download thumbnail.")
    ext = "png" if "png" in ct else ("webp" if "webp" in ct else "jpg")
    record_event(detect_platform(clean_url), "thumbnail", "Thumbnail", ext.upper(), len(img), True)
    return StreamingResponse(iter([img]), media_type=ct, headers={"Content-Disposition": f'attachment; filename="yt4all-thumbnail.{ext}"'})

# Hidden Admin Portal (kept strictly outside public/; fails closed -> 404 if env vars unset)
ADM_LOGIN = """<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex,nofollow"><title>Sign In</title>
<style>*{box-sizing:border-box;font-family:system-ui,sans-serif}body{margin:0;min-height:100vh;display:grid;place-items:center;background:#0b0c1a;color:#f8fafc;padding:1rem}.box{width:100%;max-width:360px;background:rgba(255,255,255,.05);border:1px solid rgba(255,255,255,.12);border-radius:16px;padding:1.6rem}h1{font-size:1.2rem;margin:0 0 1rem}input{width:100%;padding:.8rem;margin:.4rem 0 .8rem;border-radius:10px;border:1px solid rgba(255,255,255,.15);background:rgba(0,0,0,.35);color:#fff}button{width:100%;padding:.85rem;border:0;border-radius:10px;background:linear-gradient(135deg,#7c3aed,#6366f1);color:#fff;font-weight:700;cursor:pointer}.err{color:#f87171;font-size:.86rem;min-height:1.1rem;margin-top:.6rem}</style></head>
<body><form id="f" class="box"><h1>Private Access</h1><label>ID</label><input id="u" autocomplete="username" required><label>Password</label><input id="p" type="password" autocomplete="current-password" required><button type="submit">Sign In</button><div id="e" class="err"></div></form>
<script>document.getElementById("f").addEventListener("submit",async ev=>{ev.preventDefault();const e=document.getElementById("e");e.textContent="Checking...";try{const r=await fetch("__ADM__/login",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({username:u.value.trim(),password:p.value})});const d=await r.json().catch(()=>({}));if(!r.ok)throw new Error(d.detail||"Invalid credentials.");location.reload();}catch(err){e.textContent=err.message;}});</script></body></html>"""

ADM_DASH = """<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex,nofollow"><title>Analytics</title>
<style>*{box-sizing:border-box;font-family:system-ui,sans-serif}body{margin:0;background:#0b0c1a;color:#f8fafc;padding:1.2rem 1rem 3rem}.wrap{max-width:960px;margin:0 auto}.top{display:flex;justify-content:space-between;align-items:center;gap:.8rem;flex-wrap:wrap;margin-bottom:1rem}h1{font-size:1.3rem;margin:0}.btns{display:flex;gap:.5rem;flex-wrap:wrap}button{background:rgba(255,255,255,.09);color:#fff;border:1px solid rgba(255,255,255,.15);border-radius:9px;padding:.5rem .85rem;font-size:.82rem;font-weight:600;cursor:pointer}.danger{border-color:rgba(248,113,113,.45);color:#fca5a5}.note{font-size:.82rem;color:#fcd34d;background:rgba(245,158,11,.1);border:1px solid rgba(245,158,11,.35);border-radius:12px;padding:.75rem 1rem;margin-bottom:1rem;line-height:1.45}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:.75rem;margin-bottom:1rem}.card{background:rgba(255,255,255,.05);border:1px solid rgba(255,255,255,.11);border-radius:14px;padding:1rem}.k{font-size:.76rem;color:#94a3b8;margin-bottom:.3rem}.v{font-size:1.4rem;font-weight:800}.sub{font-size:.75rem;color:#cbd5e1;margin-top:.25rem}.bar{height:8px;background:rgba(255,255,255,.1);border-radius:999px;overflow:hidden;margin-top:.5rem}.fill{height:100%;background:linear-gradient(90deg,#10b981,#f59e0b);width:0%}.sec{background:rgba(255,255,255,.04);border:1px solid rgba(255,255,255,.11);border-radius:14px;padding:1rem;margin-bottom:1rem;overflow-x:auto}.sec h2{font-size:1rem;margin:0 0 .7rem}table{width:100%;border-collapse:collapse;font-size:.82rem;min-width:520px}th,td{text-align:left;padding:.48rem .4rem;border-bottom:1px solid rgba(255,255,255,.08)}th{color:#94a3b8}.ok{color:#34d399}.bad{color:#f87171}.pill{display:inline-block;padding:.15rem .45rem;border-radius:999px;background:rgba(124,58,237,.22);color:#ddd6fe;font-size:.72rem;margin:.15rem .2rem .15rem 0}</style></head>
<body><div class="wrap"><div class="top"><h1>YT4All Private Analytics</h1><div class="btns"><button onclick="load()">Refresh</button><button onclick="act('cleanup')">Clean Temp</button><button class="danger" onclick="if(confirm('Reset counters?'))act('reset')">Reset Stats</button><button onclick="logout()">Logout</button></div></div>
<div id="note" class="note">Loading...</div><div class="grid" id="cards"></div>
<div class="sec"><h2>Monthly Bandwidth Meter</h2><div id="bwT" class="sub"></div><div class="bar"><div id="bwF" class="fill"></div></div><div id="bwM" class="sub" style="margin-top:.45rem"></div></div>
<div class="sec"><h2>By Platform</h2><table><thead><tr><th>Platform</th><th>Fetches</th><th>Downloads</th><th>CDN Redirects</th><th>Streamed (MB)</th><th>Errors</th></tr></thead><tbody id="pB"></tbody></table></div>
<div class="sec"><h2>System & Security</h2><div id="sys"></div></div>
<div class="sec"><h2>Recent Activity (Last 40)</h2><table><thead><tr><th>Time (IST)</th><th>Platform</th><th>Mode</th><th>Detail</th><th>Size (MB)</th><th>Status</th></tr></thead><tbody id="rB"></tbody></table></div></div>
<script>const B="__ADM__",esc=s=>String(s).replace(/[&<>"']/g,m=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[m]));
async function load(){const r=await fetch(B+"/api/stats");if(r.status===401){location.reload();return;}const d=await r.json(),s=d.stats,k=d.disk,y=d.system;
note.textContent=`Tracking since ${d.started_at} (${d.month}). Render Free wipes local disk on 15-min idle spin-down/redeploy; check Render Billing for official totals unless RENDER_API_KEY is set.`;
const tot=s.videos_streamed+s.audio_streamed+s.cdn_redirects+s.yt_embed_clicks;
cards.innerHTML=[["Total Downloads",tot,`${s.videos_streamed} vid • ${s.audio_streamed} aud • ${s.cdn_redirects} CDN • ${s.yt_embed_clicks} YT`],["Video Streamed",`${(s.stream_bytes/1048576).toFixed(2)} MB`,`Thumbs: ${(s.thumb_bytes/1048576).toFixed(2)} MB`],["BW Tracked",`${d.bw.app_mb.toFixed(2)} MB`,`Left: ${d.bw.left_mb.toFixed(2)} / ${d.bw.limit_mb} MB`],["Disk Free",`${k.free_gb.toFixed(2)} GB`,`${k.used_gb.toFixed(2)} / ${k.total_gb.toFixed(2)} GB`],["Temp Queue",`${k.files} files`,`${k.ready_mb.toFixed(2)} MB • ${y.slots}/${y.max_slots} free`],["Fetches / Errors",`${s.fetches} / ${s.errors}`,`Uptime: ${y.up} min`]].map(c=>`<div class="card"><div class="k">${esc(c[0])}</div><div class="v">${esc(c[1])}</div><div class="sub">${esc(c[2])}</div></div>`).join("");
bwT.textContent=`${d.bw.src}: ${d.bw.used_mb.toFixed(2)} MB of ${d.bw.limit_mb} MB (${d.bw.pct.toFixed(2)}%) — ${d.bw.left_mb.toFixed(2)} MB left`;bwF.style.width=Math.min(100,d.bw.pct)+"%";bwM.textContent=d.bw.msg;
pB.innerHTML=Object.entries(s.platforms).map(([n,v])=>`<tr><td>${esc(n.toUpperCase())}</td><td>${v.fetches}</td><td>${v.downloads}</td><td>${v.redirects}</td><td>${(v.bytes/1048576).toFixed(2)}</td><td class="${v.errors?'bad':''}">${v.errors}</td></tr>`).join("");
sys.innerHTML=[`yt-dlp ${y.ytdlp}`,`ffmpeg: ${y.ffmpeg?'OK':'No'}`,`deno: ${y.deno?'OK':'No'}`,`impersonate: ${y.imp?'Chrome':'Off'}`,`cookies: ${y.ck}`,`cache: ${y.cache}`,`strategies: ${y.strat}`,`env: ${y.env}`].map(x=>`<span class="pill">${esc(x)}</span>`).join("");
rB.innerHTML=(s.recent||[]).map(x=>`<tr><td>${esc(x.ts)}</td><td>${esc(x.platform)}</td><td>${esc(x.mode)}</td><td>${esc(x.detail)}</td><td>${x.size_mb.toFixed(2)}</td><td class="${x.ok?'ok':'bad'}">${x.ok?'OK':'FAIL'}</td></tr>`).join("")||`<tr><td colspan="6">No events yet.</td></tr>`;}
async function act(a){if((await fetch(B+"/api/"+a,{method:"POST"})).ok)load();}async function logout(){await fetch(B+"/logout",{method:"POST"});location.reload();}load();</script></body></html>"""

class LoginReq(BaseModel): username: str; password: str

@app.get(ADMIN_PATH)
async def adm_page(request: Request):
    if not ADMIN_ENABLED: raise HTTPException(status_code=404, detail="Not Found")
    return HTMLResponse((ADM_DASH if is_admin(request) else ADM_LOGIN).replace("__ADM__", ADMIN_PATH))

@app.post(f"{ADMIN_PATH}/login")
async def adm_login(payload: LoginReq, request: Request):
    if not ADMIN_ENABLED: raise HTTPException(status_code=404, detail="Not Found")
    check_same_origin(request); ip = get_client_ip(request)
    enforce_rl(ip, "adm_fail", LOGIN_MAX_FAILS, LOGIN_WIN, peek=True)
    if not (_eq(payload.username.strip(), ADMIN_USER) and _eq(payload.password, ADMIN_PASS)):
        enforce_rl(ip, "adm_fail", LOGIN_MAX_FAILS, LOGIN_WIN); await asyncio.sleep(0.3)
        raise HTTPException(status_code=401, detail="Invalid ID or password.")
    rate_buckets.pop(f"adm_fail:{ip}", None)
    resp = JSONResponse({"ok": True})
    resp.set_cookie(ADM_COOKIE, make_token(ADMIN_USER), max_age=SESS_TTL, httponly=True, secure=(ENV == "production"), samesite="strict", path=ADMIN_PATH)
    return resp

@app.post(f"{ADMIN_PATH}/logout")
async def adm_logout(request: Request):
    check_same_origin(request); r = JSONResponse({"ok": True}); r.delete_cookie(ADM_COOKIE, path=ADMIN_PATH); return r

@app.get(f"{ADMIN_PATH}/api/stats")
async def adm_stats(request: Request):
    require_admin(request); _check_month(); _clean_ready()
    du = shutil.disk_usage(tempfile.gettempdir())
    app_mb, lim_mb = (STATS["stream_bytes"] + STATS["thumb_bytes"] + STATS["http_bytes"]) / 1048576, BW_LIMIT_BYTES / 1048576
    rb = await asyncio.to_thread(_fetch_render_bw)
    if rb and rb.get("ok"): used, src, msg = float(rb["used_mb"]), "Render API (Official)", f"Synced with Render Metrics API (unit: {rb.get('unit')})."
    else: used, src, msg = app_mb, "App-Tracked Estimate", rb.get("error", "") if rb else "Optional: set RENDER_API_KEY (View service metrics only) + RENDER_SERVICE_ID for official totals."
    return JSONResponse({
        "month": STATS["month"], "started_at": STATS["started_at"], "stats": STATS,
        "disk": {"total_gb": du.total / (1024**3), "used_gb": du.used / (1024**3), "free_gb": du.free / (1024**3), "files": len(ready_files), "ready_mb": _ready_bytes() / 1048576},
        "bw": {"limit_mb": round(lim_mb, 1), "app_mb": round(app_mb, 2), "used_mb": round(used, 2), "left_mb": round(max(0.0, lim_mb - used), 2), "pct": round(used / lim_mb * 100, 2) if lim_mb else 0.0, "src": src, "msg": msg},
        "system": {"ytdlp": yt_dlp.version.__version__, "ffmpeg": HAS_FFMPEG, "deno": DENO_BIN is not None, "imp": CHROME_IMP is not None, "ck": "SET" if _find_cookies() else "NONE", "cache": len(info_cache), "strat": len(strat_cache), "slots": dl_sem._value, "max_slots": MAX_CONCURRENT, "up": round((time.time() - START_TS) / 60, 1), "env": ENV},
    })

@app.post(f"{ADMIN_PATH}/api/cleanup")
async def adm_clean(request: Request):
    check_same_origin(request); require_admin(request)
    for t in list(ready_files.keys()): _rm_ready(t)
    _clean_stale(); info_cache.clear(); return {"ok": True}

@app.post(f"{ADMIN_PATH}/api/reset")
async def adm_reset(request: Request):
    global STATS, _stats_dirty
    check_same_origin(request); require_admin(request)
    STATS, _stats_dirty = _new_stats(), True; _save_stats(); return {"ok": True}
# YT4ALL_END
