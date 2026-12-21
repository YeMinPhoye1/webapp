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
SEARCH_CACHE_TTL_SEC = 600      # 10 minutes public search/inspect cache
MAX_CONCURRENT_STREAMS = 12     # Protect VPS bandwidth/RAM
RATE_LIMIT_PER_MIN = 35         # Max API calls per IP per minute
AUDIO_CHUNK_WINDOW = 524_288    # 512 KB per HTTP 206 range window
VIDEO_CHUNK_WINDOW = 1_048_576  # 1.0 MB per HTTP 206 range window
READ_BLOCK_SIZE = 65_536        # 64 KB streaming block

_STREAM_TOKENS = {}
_EXTRACT_CACHE = {}
_SEARCH_CACHE = {}
_INSPECT_CACHE = {}
_IP_RATE = defaultdict(list)
_STREAM_SEM = asyncio.Semaphore(MAX_CONCURRENT_STREAMS)
_RANGE_RE = re.compile(r"^bytes=(\d+)-(\d*)$")
_HTTP_SESSION = None


async def _get_http_session() -> ClientSession:
    global _HTTP_SESSION
    if _HTTP_SESSION is None or _HTTP_SESSION.closed:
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
    for store in (_STREAM_TOKENS, _EXTRACT_CACHE, _SEARCH_CACHE, _INSPECT_CACHE):
        for k in [k for k, v in store.items() if v["exp"] <= now]:
            store.pop(k, None)


def _get_client_ip(request: web.Request) -> str:
    return (
        request.headers.get("CF-Connecting-IP")
        or request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        or request.remote
        or "unknown"
    )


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


def _fmt_duration(sec) -> str:
    try:
        total = int(float(sec or 0))
    except (TypeError, ValueError):
        return ""
    if total <= 0:
        return ""
    h = total // 3600
    m = (total % 3600) // 60
    s = total % 60
    if h > 0:
        return f"{h}:{m:02d}:{s:02d}"
    return f"{m:02d}:{s:02d}"


def _detect_platform(url: str):
    u = str(url or "").lower()
    if "youtu.be" in u or "youtube.com" in u:
        return "YOUTUBE", True
    if "tiktok.com" in u:
        return "TIKTOK", False
    if "spotify.com" in u:
        return "SPOTIFY", False
    if "instagram.com" in u or "instagr.am" in u:
        return "INSTAGRAM", False
    if "facebook.com" in u or "fb.watch" in u or "fb.com" in u:
        return "FACEBOOK", False
    if "twitter.com" in u or "x.com" in u:
        return "X / TWITTER", False
    if "pinterest." in u or "pin.it" in u:
        return "PINTEREST", False
    if "soundcloud.com" in u:
        return "SOUNDCLOUD", False
    return "MEDIA", False


# ============================================================
# 1) PUBLIC SEARCH ENDPOINT (POST /api/public/search)
#    Gives Website full YouTube Search (Tracks / Artist / Lyrics)
# ============================================================
def _public_search_sync(query: str, search_type: str) -> list:
    if yt_dlp is None:
        raise RuntimeError("yt_dlp is not installed")

    q_clean = query.strip()
    if search_type == "lyrics":
        search_expr = f"ytsearch12:{q_clean} lyrics"
    elif search_type == "artist":
        search_expr = f"ytsearch12:{q_clean}"
    else:
        search_expr = f"ytsearch12:{q_clean}"

    opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "extract_flat": "in_playlist",
        "noplaylist": True,
        "source_address": "0.0.0.0",
        "socket_timeout": 8,
        "retries": 1,
    }

    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(search_expr, download=False)

    entries = (info or {}).get("entries") or []
    items = []
    seen = set()

    for e in entries:
        if not e:
            continue
        vid_id = e.get("id") or ""
        raw_url = e.get("url") or e.get("webpage_url") or ""
        if vid_id and re.match(r"^[A-Za-z0-9_-]{11}$", vid_id):
            watch_url = f"https://www.youtube.com/watch?v={vid_id}"
        elif raw_url.startswith("http"):
            watch_url = raw_url
        else:
            continue

        if watch_url in seen:
            continue
        seen.add(watch_url)

        title = (e.get("title") or "").strip()
        if not title:
            continue

        channel = (e.get("channel") or e.get("uploader") or "").strip()
        dur_str = _fmt_duration(e.get("duration"))
        thumb = ""
        thumbs = e.get("thumbnails")
        if isinstance(thumbs, list) and thumbs:
            # Prefer a clean medium thumbnail
            thumb = thumbs[-1].get("url") or thumbs[0].get("url") or ""
        if not thumb and e.get("thumbnail"):
            thumb = e.get("thumbnail")
        if not thumb and vid_id and re.match(r"^[A-Za-z0-9_-]{11}$", vid_id):
            thumb = f"https://i.ytimg.com/vi/{vid_id}/hqdefault.jpg"

        items.append(
            {
                "title": title,
                "channel": channel,
                "duration": dur_str,
                "thumb": thumb,
                "url": watch_url,
                "webPayload": watch_url,
            }
        )
        if len(items) >= 12:
            break

    return items


async def handle_public_search(request: web.Request) -> web.Response:
    _cleanup_expired()
    if not _check_rate_limit(_get_client_ip(request)):
        return web.json_response(
            {"ok": False, "error": "ခဏစောင့်ပြီးမှ ပြန်ရှာပေးပါ (Rate limit)"},
            status=429,
            headers={"Cache-Control": "no-store"},
        )

    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    query = str(body.get("query") or "").strip()
    search_type = str(body.get("type") or "youtube").strip().lower()
    if search_type not in ("youtube", "artist", "lyrics"):
        search_type = "youtube"

    if len(query) < 2 or len(query) > 200:
        return web.json_response({"ok": False, "error": "အနည်းဆုံး စာလုံး ၂ လုံး ရိုက်ပါ"}, status=400)

    cache_key = (query.lower(), search_type)
    now = time.time()
    cached = _SEARCH_CACHE.get(cache_key)
    if cached and cached["exp"] > now:
        return web.json_response(
            {"ok": True, "items": cached["items"]},
            headers={"Cache-Control": "no-store"},
        )

    loop = asyncio.get_running_loop()
    try:
        items = await asyncio.wait_for(
            loop.run_in_executor(None, _public_search_sync, query, search_type),
            timeout=10.0,
        )
        _SEARCH_CACHE[cache_key] = {"items": items, "exp": now + SEARCH_CACHE_TTL_SEC}
        return web.json_response(
            {"ok": True, "items": items},
            headers={"Cache-Control": "no-store"},
        )
    except asyncio.TimeoutError:
        return web.json_response(
            {"ok": False, "error": "Search timeout — ထပ်စမ်းကြည့်ပါ"},
            status=504,
            headers={"Cache-Control": "no-store"},
        )
    except Exception as exc:
        return web.json_response(
            {"ok": False, "error": f"Search error: {str(exc)[:120]}"},
            status=502,
            headers={"Cache-Control": "no-store"},
        )


# ============================================================
# 2) PUBLIC INSPECT ENDPOINT (POST /api/public/inspect)
#    Gives Website full Link Preview (TikTok, IG, FB, YT, X, etc.)
# ============================================================
def _public_inspect_sync(url: str) -> dict:
    if yt_dlp is None:
        raise RuntimeError("yt_dlp is not installed")

    tmp_cookie = None
    try:
        opts = {
            "quiet": True,
            "no_warnings": True,
            "noplaylist": True,
            "skip_download": True,
            "source_address": "0.0.0.0",
            "socket_timeout": 8,
            "retries": 1,
        }
        cookiefile = _find_cookiefile()
        if cookiefile:
            fd, tmp_cookie = tempfile.mkstemp(prefix="mmvs_inck_", suffix=".txt")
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
        raise RuntimeError("Could not inspect URL")
    if "entries" in info and info["entries"]:
        info = next((e for e in info["entries"] if e), info["entries"][0])

    plat_name, is_yt = _detect_platform(url)
    return {
        "ok": True,
        "platform": plat_name,
        "is_youtube": is_yt,
        "title": (info.get("title") or url).strip(),
        "author": (info.get("channel") or info.get("uploader") or plat_name).strip(),
        "thumb": info.get("thumbnail") or "",
        "duration": _fmt_duration(info.get("duration")),
    }


async def handle_public_inspect(request: web.Request) -> web.Response:
    _cleanup_expired()
    if not _check_rate_limit(_get_client_ip(request)):
        return web.json_response(
            {"ok": False, "error": "ခဏစောင့်ပြီးမှ ပြန်စစ်ပေးပါ (Rate limit)"},
            status=429,
            headers={"Cache-Control": "no-store"},
        )

    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    url = str(body.get("url") or "").strip()
    if not re.match(r"^https?://\S+$", url, re.I) or len(url) > 1500:
        return web.json_response({"ok": False, "error": "Invalid URL"}, status=400)

    now = time.time()
    cached = _INSPECT_CACHE.get(url)
    if cached and cached["exp"] > now:
        return web.json_response(cached["data"], headers={"Cache-Control": "no-store"})

    loop = asyncio.get_running_loop()
    try:
        data = await asyncio.wait_for(
            loop.run_in_executor(None, _public_inspect_sync, url),
            timeout=9.0,
        )
        _INSPECT_CACHE[url] = {"data": data, "exp": now + SEARCH_CACHE_TTL_SEC}
        return web.json_response(data, headers={"Cache-Control": "no-store"})
    except asyncio.TimeoutError:
        return web.json_response(
            {"ok": False, "error": "Inspect timeout"},
            status=504,
            headers={"Cache-Control": "no-store"},
        )
    except Exception as exc:
        return web.json_response(
            {"ok": False, "error": f"Inspect failed: {str(exc)[:120]}"},
            status=502,
            headers={"Cache-Control": "no-store"},
        )


# ============================================================
# 3) AUDIO + VIDEO STREAM PROXY ENDPOINTS
# ============================================================
def _extract_stream_sync(url: str, mode: str) -> dict:
    if yt_dlp is None:
        raise RuntimeError("yt_dlp is not installed in this Python environment")

    if mode == "video":
        fmt = (
            "best[ext=mp4][height<=480][acodec!=none][vcodec!=none][protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "best[ext=mp4][height<=720][acodec!=none][vcodec!=none][protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "18/"
            "best[acodec!=none][vcodec!=none][protocol^=http][protocol!*=m3u8][protocol!*=dash]/"
            "best[acodec!=none][vcodec!=none]/best"
        )
    else:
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
            "source_address": "0.0.0.0",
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
    if not _check_rate_limit(_get_client_ip(request)):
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


def _route_exists(app: web.Application, method: str, path: str) -> bool:
    for r in app.router.routes():
        res = getattr(r, "resource", None)
        if getattr(res, "canonical", None) == path and getattr(r, "method", "").upper() == method.upper():
            return True
    return False


def register_stream_routes(app: web.Application):
    if not _route_exists(app, "POST", "/api/stream-prepare"):
        app.router.add_post("/api/stream-prepare", handle_stream_prepare)
    if not _route_exists(app, "GET", "/api/stream/{token}"):
        app.router.add_get("/api/stream/{token}", handle_stream_proxy)
    if not _route_exists(app, "POST", "/api/public/search"):
        app.router.add_post("/api/public/search", handle_public_search)
    if not _route_exists(app, "POST", "/api/public/inspect"):
        app.router.add_post("/api/public/inspect", handle_public_inspect)
    if _close_http_session not in app.on_cleanup:
        app.on_cleanup.append(_close_http_session)
