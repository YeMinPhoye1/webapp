import asyncio
import os
import re
import secrets
import shutil
import socket
import tempfile
import time
from collections import defaultdict
from aiohttp import web, ClientSession, ClientTimeout, TCPConnector

try:
    import yt_dlp
except ImportError:
    yt_dlp = None

# ---- Configuration (Optimized for VPSFree IPv4 + Vercel Proxy + Fast Start) ----
TOKEN_TTL_SEC = 1800            # 30 minutes per stream token
EXTRACT_CACHE_TTL_SEC = 1200    # 20 minutes yt-dlp URL cache
MAX_CONCURRENT_STREAMS = 12     # Protect VPS bandwidth/RAM
RATE_LIMIT_PER_MIN = 30         # Max stream-prepare calls per IP per minute
AUDIO_CHUNK_WINDOW = 524_288    # 512 KB per HTTP 206 range window (instant start!)
VIDEO_CHUNK_WINDOW = 1_048_576  # 1.0 MB per HTTP 206 range window (smooth seeking!)
READ_BLOCK_SIZE = 65_536        # 64 KB streaming block

_STREAM_TOKENS = {}
_EXTRACT_CACHE = {}
_IP_RATE = defaultdict(list)
_STREAM_SEM = asyncio.Semaphore(MAX_CONCURRENT_STREAMS)
_RANGE_RE = re.compile(r"^bytes=(\d+)-(\d*)$")
_HTTP_SESSION = None


async def _get_http_session() -> ClientSession:
    global _HTTP_SESSION
    if _HTTP_SESSION is None or _HTTP_SESSION.closed:
        # Force IPv4 (AF_INET) so upstream googlevideo IP matches yt-dlp's source_address=0.0.0.0!
        connector = TCPConnector(family=socket.AF_INET, limit=24, ttl_dns_cache=300)
        timeout = ClientTimeout(total=None, sock_connect=10, sock_read=20)
        _HTTP_SESSION = ClientSession(connector=connector, timeout=timeout)
    return _HTTP_SESSION


async def _close_http_session(app):
    global _HTTP_SESSION
    if _HTTP_SESSION is not None and not _HTTP_SESSION.closed:
        await _HTTP_SESSION.close()
        _HTTP_SESSION = None


def _cleanup_expired():
    now = time.time()
    for k in [k for k, v in _STREAM_TOKENS.items() if v["exp"] <= now]:
        _STREAM_TOKENS.pop(k, None)
    for k in [k for k, v in _EXTRACT_CACHE.items() if v["exp"] <= now]:
        _EXTRACT_CACHE.pop(k, None)


def _check_rate_limit(ip: str) -> bool:
    now = time.time()
    bucket = [t for t in _IP_RATE[ip] if now - t < 60.0]
    _IP_RATE[ip] = bucket
    if len(bucket) >= RATE_LIMIT_PER_MIN:
        return False
    bucket.append(now)
    return True


def _find_cookiefile():
    base_dir = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(base_dir, "cookies.txt"),
        os.path.join(base_dir, "youtube_cookies.txt"),
        "/etc/secrets/cookies.txt",
    ]
    for p in candidates:
        if os.path.isfile(p) and os.path.getsize(p) > 20:
            return p
    return None


def _extract_stream_sync(url: str, mode: str) -> dict:
    if yt_dlp is None:
        raise RuntimeError("yt_dlp is not installed in this Python environment")

    if mode == "video":
        # Direct HTTP progressive MP4 with BOTH video + audio (excludes HLS m3u8/DASH manifests)
        fmt = (
            "best[ext=mp4][height<=480][acodec!=none][vcodec!=none][protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "best[ext=mp4][height<=720][acodec!=none][vcodec!=none][protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "18/"
            "best[acodec!=none][vcodec!=none][protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "best[acodec!=none][vcodec!=none]/best"
        )
    else:
        # Direct HTTP audio-only preferring M4A (AAC) for 100% Android/iOS/Desktop WebView playback
        fmt = (
            "bestaudio[ext=m4a][protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "bestaudio[ext=mp4][protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "bestaudio[ext=webm][protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "bestaudio[protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "bestaudio/best"
        )

    tmp_cookie = None
    try:
        opts = {
            "format": fmt,
            "quiet": True,
            "no_warnings": True,
            "noplaylist": True,
            "skip_download": True,
            "source_address": "0.0.0.0",   # Match bot.py: IPv4-only prevents IPv6 hangs & 403 mismatch
            "socket_timeout": 10,
            "retries": 1,
        }
        cookiefile = _find_cookiefile()
        if cookiefile:
            fd, tmp_cookie = tempfile.mkstemp(prefix="mmvs_ck_", suffix=".txt")
            os.close(fd)
            shutil.copy2(cookiefile, tmp_cookie)
            opts["cookiefile"] = tmp_cookie

        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=False)
    finally:
        if tmp_cookie and os.path.exists(tmp_cookie):
            try:
                os.remove(tmp_cookie)
            except OSError:
                pass

    if not info:
        raise RuntimeError("Media info could not be extracted")
    if "entries" in info and info["entries"]:
        info = next((e for e in info["entries"] if e), info["entries"][0])

    direct_url = info.get("url")
    ext = (info.get("ext") or "").lower()
    req_headers = dict(info.get("http_headers") or {})

    if not direct_url and info.get("requested_formats"):
        rf = info["requested_formats"][0]
        direct_url = rf.get("url")
        ext = (rf.get("ext") or ext).lower()
        req_headers.update(rf.get("http_headers") or {})

    if not direct_url:
        raise RuntimeError("No direct stream URL found")

    if mode == "video":
        ctype = "video/mp4" if ext in ("mp4", "m4v", "") else ("video/webm" if ext == "webm" else "video/mp4")
    else:
        if ext in ("m4a", "mp4"):
            ctype = "audio/mp4"
        elif ext == "webm":
            ctype = "audio/webm"
        elif ext == "mp3":
            ctype = "audio/mpeg"
        elif ext in ("ogg", "opus"):
            ctype = "audio/ogg"
        else:
            ctype = "audio/mp4"

    return {
        "direct_url": direct_url,
        "headers": req_headers,
        "content_type": ctype,
        "title": info.get("title") or "",
        "thumb": info.get("thumbnail") or "",
        "duration": info.get("duration") or 0,
    }


async def handle_stream_prepare(request: web.Request) -> web.Response:
    _cleanup_expired()
    ip = (
        request.headers.get("CF-Connecting-IP")
        or request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        or request.remote
        or "unknown"
    )
    if not _check_rate_limit(ip):
        return web.json_response(
            {"ok": False, "error": "ခဏစောင့်ပြီးမှ ပြန်ဖွင့်ပေးပါ (Rate limit)"},
            status=429,
            headers={"Cache-Control": "no-store"},
        )

    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    url = str(body.get("url") or "").strip()
    mode = "video" if str(body.get("mode") or "audio").lower() == "video" else "audio"

    if not re.match(r"^https?://\S+$", url, re.I) or len(url) > 1500:
        return web.json_response({"ok": False, "error": "Invalid URL"}, status=400)

    cache_key = (url, mode)
    now = time.time()
    cached = _EXTRACT_CACHE.get(cache_key)
    if cached and cached["exp"] > now:
        extracted = cached
    else:
        loop = asyncio.get_running_loop()
        try:
            extracted = await asyncio.wait_for(
                loop.run_in_executor(None, _extract_stream_sync, url, mode),
                timeout=14.0,
            )
            extracted["exp"] = now + EXTRACT_CACHE_TTL_SEC
            _EXTRACT_CACHE[cache_key] = extracted
        except asyncio.TimeoutError:
            return web.json_response(
                {"ok": False, "error": "Stream extract timeout"},
                status=504,
                headers={"Cache-Control": "no-store"},
            )
        except Exception as exc:
            return web.json_response(
                {"ok": False, "error": f"Stream extract failed: {str(exc)[:140]}"},
                status=502,
                headers={"Cache-Control": "no-store"},
            )

    token = secrets.token_urlsafe(18)
    _STREAM_TOKENS[token] = {
        "direct_url": extracted["direct_url"],
        "headers": extracted["headers"],
        "content_type": extracted["content_type"],
        "mode": mode,
        "exp": now + TOKEN_TTL_SEC,
    }

    return web.json_response(
        {
            "ok": True,
            "stream_url": f"/api/stream/{token}",
            "mode": mode,
            "title": extracted.get("title", ""),
            "thumb": extracted.get("thumb", ""),
            "duration": extracted.get("duration", 0),
        },
        headers={"Cache-Control": "no-store"},
    )


async def handle_stream_proxy(request: web.Request) -> web.StreamResponse:
    token = request.match_info.get("token", "")
    entry = _STREAM_TOKENS.get(token)
    if not entry or entry["exp"] <= time.time():
        return web.Response(status=404, text="Stream expired")

    upstream_url = entry["direct_url"]
    mode = entry["mode"]
    chunk_window = VIDEO_CHUNK_WINDOW if mode == "video" else AUDIO_CHUNK_WINDOW

    base_headers = {}
    for k, v in (entry.get("headers") or {}).items():
        if k.lower() in ("user-agent", "referer", "origin", "accept-language"):
            base_headers[k] = v
    if "User-Agent" not in base_headers:
        base_headers["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    base_headers["Accept-Encoding"] = "identity"

    client_range = request.headers.get("Range", "").strip()
    upstream_range = ""
    capped = False
    if client_range:
        m = _RANGE_RE.match(client_range)
        if m:
            start = int(m.group(1))
            end_str = m.group(2)
            if end_str:
                end = min(int(end_str), start + chunk_window - 1)
            else:
                end = start + chunk_window - 1
            upstream_range = f"bytes={start}-{end}"
            capped = True
        else:
            upstream_range = client_range
    elif request.method == "GET":
        upstream_range = f"bytes=0-{chunk_window - 1}"
        capped = True

    session = await _get_http_session()
    async with _STREAM_SEM:
        req_headers = dict(base_headers)
        if upstream_range:
            req_headers["Range"] = upstream_range

        method = "HEAD" if request.method == "HEAD" else "GET"
        async with session.request(method, upstream_url, headers=req_headers, allow_redirects=True) as up:
            if up.status == 416 and capped:
                retry_headers = dict(base_headers)
                if client_range:
                    retry_headers["Range"] = client_range
                async with session.request(method, upstream_url, headers=retry_headers, allow_redirects=True) as up2:
                    return await _pipe_upstream(request, up2, entry["content_type"])
            return await _pipe_upstream(request, up, entry["content_type"])


async def _pipe_upstream(request: web.Request, up, fallback_ctype: str) -> web.StreamResponse:
    if up.status >= 400:
        return web.Response(status=up.status, text="Upstream stream error")

    ctype = up.headers.get("Content-Type") or fallback_ctype
    if ctype.startswith("application/octet-stream"):
        ctype = fallback_ctype

    resp_headers = {
        "Content-Type": ctype,
        "Accept-Ranges": "bytes",
        "Cache-Control": "private, max-age=600",
    }
    if "Content-Range" in up.headers:
        resp_headers["Content-Range"] = up.headers["Content-Range"]
    if "Content-Length" in up.headers:
        resp_headers["Content-Length"] = up.headers["Content-Length"]

    if request.method == "HEAD":
        return web.Response(status=up.status, headers=resp_headers)

    resp = web.StreamResponse(status=up.status, headers=resp_headers)
    await resp.prepare(request)
    try:
        async for chunk in up.content.iter_chunked(READ_BLOCK_SIZE):
            await resp.write(chunk)
        await resp.write_eof()
    except (ConnectionResetError, asyncio.CancelledError, OSError):
        pass
    return resp


def register_stream_routes(app: web.Application):
    app.router.add_post("/api/stream-prepare", handle_stream_prepare)
    app.router.add_get("/api/stream/{token}", handle_stream_proxy)
    app.on_cleanup.append(_close_http_session)
