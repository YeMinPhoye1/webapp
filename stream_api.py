import asyncio
from match_music import rank as rank_music, words as _lyric_words
import math
from concurrent.futures import ThreadPoolExecutor
import os
import re
import secrets
import shutil
import socket
import tempfile
import time
import hashlib
import hmac
import json
import sqlite3
import sys
import threading
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from urllib.parse import quote, urlparse, parse_qs, parse_qsl, urlencode
from aiohttp import web, ClientSession, ClientTimeout, TCPConnector

try:
    import yt_dlp
except ImportError:
    yt_dlp = None

# A bounded pool for public lookups only. Waiters never share a user response,
# a Telegram identity, clip output or a stream token.
def _limit(name, default, high):
    try:
        return max(1, min(high, int(os.getenv(name, default))))
    except (TypeError, ValueError):
        return default


class _BoundedStore(dict):
    def __init__(self, limit):
        super().__init__()
        self.limit = limit

    def __setitem__(self, key, value):
        if key in self:
            self.pop(key)
        elif len(self) >= self.limit:
            self.pop(next(iter(self)))
        super().__setitem__(key, value)


class _AtCapacity(Exception):
    pass


class _SharedLookups:
    def __init__(self, workers, limit):
        self.workers = workers
        self.limit = max(limit,workers)
        self.jobs = {}
        self.pool = None

    async def run(self, key, function, args, timeout):
        loop = asyncio.get_running_loop()
        current = self.jobs.get(key)
        if current is None:
            if len(self.jobs) >= self.limit:
                raise _AtCapacity()
            if self.pool is None:
                self.pool = ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="mmvs-lookup")
            deadline = time.monotonic() + timeout
            def invoke():
                if time.monotonic() >= deadline:
                    raise TimeoutError()
                return function(*args)
            current = loop.run_in_executor(self.pool, invoke)
            self.jobs[key] = current
            def cleanup(f):
                if self.jobs.get(key) is f:
                    self.jobs.pop(key, None)
                if not f.cancelled():
                    f.exception()
            current.add_done_callback(cleanup)
        # A timeout on one socket must not cancel a lookup other users still need.
        return await asyncio.wait_for(asyncio.shield(current), timeout)

    def close(self):
        if self.pool is not None:
            self.pool.shutdown(wait=False,cancel_futures=True)
            self.pool = None
        self.jobs.clear()


_LOOKUPS = _SharedLookups(_limit('MMVS_LOOKUPS',2,8), _limit('MMVS_PENDING',8,32))
_CLIP_MAX_PENDING = _limit('MMVS_CLIP_PENDING',4,10)
_CLIP_PENDING = 0
_CACHE_SWEEP_DUE = 0.0
MMVS_APP_DIR = None


def _busy_response():
    return web.json_response({"ok": False, "code":"BUSY",
        "error":"လောလောဆယ် လူများနေပါတယ်။ ခဏနေ ပြန်စမ်းပေးပါ။"},
        status=503, headers={"Retry-After":"4", "Cache-Control":"no-store"})


async def _sweeper(app):
    async def tick():
        while True:
            await asyncio.sleep(20)
            _cleanup_expired(force=True)
    task = asyncio.create_task(tick())
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task,return_exceptions=True)
        pending = list(_STREAM_JOBS.values())
        for lookup in pending:
            lookup.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        _STREAM_TICKETS.clear()
        _LOOKUPS.close()


async def _run_clip_command(cmd):
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL)
    try:
        return await proc.wait()
    finally:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()


# ---- Configuration (Optimized for VPSFree IPv4 + Vercel Proxy + Fast Start) ----
TOKEN_TTL_SEC = 1800            # 30 minutes per stream token
EXTRACT_CACHE_TTL_SEC = 1200    # 20 minutes yt-dlp URL cache
SEARCH_CACHE_TTL_SEC = 600      # 10 minutes public search/inspect/playlist cache
CLIP_TTL_SEC = 600              # 10 minutes trimmed clip temp file retention
LYRICS_CACHE_TTL_SEC = 86400    # 24 hours synced lyrics cache
MAX_COVER_PROXY_BYTES = 3_145_728  # 3 MB max cover image proxy
_ALLOWED_COVER_HOSTS = (
    "ytimg.com", "ggpht.com", "googleusercontent.com",
    "mzstatic.com", "scdn.co", "spotifycdn.com", "sndcdn.com",
    "tiktokcdn.com", "tiktokcdn-us.com", "tiktokcdn-eu.com",
    "fbcdn.net", "cdninstagram.com", "pinimg.com", "twimg.com",
    "vimeocdn.com", "vimeo.com",
)
MAX_CLIP_AUDIO_SEC = 180        # Max 3 min audio clip/ringtone
MAX_CLIP_VIDEO_SEC = 120        # Max 2 min video clip
MAX_CONCURRENT_STREAMS = 12     # Protect VPS bandwidth/RAM
MAX_CONCURRENT_CLIPS = _limit("MMVS_CLIPS",1,3)
RATE_LIMIT_PER_MIN = 75         # Max API calls per IP per minute
AUDIO_CHUNK_WINDOW = 524_288    # 512 KB per HTTP 206 range window
VIDEO_CHUNK_WINDOW = 1_048_576  # 1.0 MB per HTTP 206 range window
READ_BLOCK_SIZE = 65_536        # 64 KB streaming block

_STREAM_TOKENS = {}
_EXTRACT_CACHE = _BoundedStore(180)
_SEARCH_CACHE = _BoundedStore(250)
_INSPECT_CACHE = _BoundedStore(250)
_PLAYLIST_CACHE = _BoundedStore(48)
_LYRICS_CACHE = _BoundedStore(160)
_CLIP_FILES = {}
_CLIP_TICKETS = {}
_IP_RATE = defaultdict(list)
_STREAM_SEM = asyncio.Semaphore(MAX_CONCURRENT_STREAMS)
_CLIP_SEM = asyncio.Semaphore(MAX_CONCURRENT_CLIPS)
_RANGE_RE = re.compile(r"^bytes=(\d+)-(\d*)$")
_HTTP_SESSION = None


async def _get_http_session() -> ClientSession:
    global _HTTP_SESSION
    if _HTTP_SESSION is None or _HTTP_SESSION.closed:
        connector = TCPConnector(family=socket.AF_INET, limit=24, ttl_dns_cache=300)
        timeout = ClientTimeout(total=None, sock_connect=10, sock_read=20)
        _HTTP_SESSION = ClientSession(connector=connector, timeout=timeout)
    return _HTTP_SESSION


def _safe_remove(path: str):
    if path and os.path.exists(path):
        try:
            os.remove(path)
        except OSError:
            pass


async def _close_http_session(app):
    global _HTTP_SESSION
    if _HTTP_SESSION is not None and not _HTTP_SESSION.closed:
        await _HTTP_SESSION.close()
        _HTTP_SESSION = None
    tasks=[item["task"] for item in _CLIP_TICKETS.values()]
    for task in tasks: task.cancel()
    await asyncio.gather(*tasks,return_exceptions=True)
    _CLIP_TICKETS.clear()
    for k in list(_CLIP_FILES.keys()):
        entry = _CLIP_FILES.pop(k, None)
        if entry:
            _safe_remove(entry.get("path"))


def _cleanup_expired(force=False):
    global _CACHE_SWEEP_DUE
    now = time.time()
    if not force and now < _CACHE_SWEEP_DUE:
        return
    _CACHE_SWEEP_DUE = now + 4
    for ip, times in list(_IP_RATE.items()):
        if not times or times[-1] < now - 60:
            _IP_RATE.pop(ip,None)
    for store in (_STREAM_TICKETS, _STREAM_TOKENS, _EXTRACT_CACHE, _SEARCH_CACHE, _INSPECT_CACHE, _PLAYLIST_CACHE, _LYRICS_CACHE):
        for k in [k for k, v in store.items() if v["exp"] <= now]:
            store.pop(k, None)
    for key,ticket in list(_CLIP_TICKETS.items()):
        if ticket["exp"]<=now and ticket["task"].done():
            _CLIP_TICKETS.pop(key,None)
    for k in [k for k, v in _CLIP_FILES.items() if v["exp"] <= now]:
        entry = _CLIP_FILES.pop(k, None)
        if entry:
            _safe_remove(entry.get("path"))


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
    base_dir = globals().get("MMVS_APP_DIR") or os.path.dirname(os.path.abspath(__file__))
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


def _sanitize_filename(name: str, fallback: str = "mmvs_clip") -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\r\n]+', "", str(name or "")).strip()
    cleaned = re.sub(r"\s+", " ", cleaned)[:64].strip()
    return cleaned or fallback


# ============================================================
# 1) PUBLIC SEARCH ENDPOINT (POST /api/public/search) — Official-First Ranking
# ============================================================
_NON_OFFICIAL_INTENT_RE = re.compile(
    r"\b(?:cover|remix|slowed|reverb|nightcore|sped\s*up|karaoke|instrumental|"
    r"live|acoustic|unplugged|lyrics?|lyric|interview|reaction|piano|guitar|"
    r"tutorial|mashup|1\s*hour|loop|8d|parody|shorts|podcast)\b",
    re.I,
)
_LYRIC_CHANNEL_RE = re.compile(
    r"(?:7clouds|syrebralvibes|unique\s*vibes|chilltracks|latinnow|pizza\s*music|"
    r"vibe\s*music|shadow\s*music|latin\s*hype|dope\s*lyrics|cassiopeia|aura\s*melodic|"
    r"royal\s*bass|lyric\s*video|lyrics\s*channel|music\s*lyrics|clouds\s*nation)",
    re.I,
)
_HARD_PENALTY_TERMS = (
    "interview", "reaction", "podcast", "behind the scenes", "making of",
    "parody", "cover", "karaoke", "instrumental", "tutorial", "piano cover",
    "guitar cover", "1 hour", "10 hours", "loop", "mashup", "tik tok", "tiktok",
    "sing ", "sings ", "singing",
)
_SOFT_PENALTY_TERMS = (
    "slowed", "reverb", "nightcore", "sped up", "8d audio", "remix",
    "acoustic", "unplugged", "live at", "live performance", "lyric video", "lyrics",
)


def _score_search_entry(title: str, channel: str, dur_sec: int, view_count: int, query: str, search_type: str, rank_idx: int) -> float:
    t_low = title.lower()
    c_low = channel.lower()
    q_low = query.lower()
    score = max(0.0, 14.0 - rank_idx * 0.9)

    # 1) Strong official signals
    if re.search(r"\bofficial\s+music\s+video\b|\bofficial\s+video\b|\bofficial\s+mv\b", t_low):
        score += 56.0
    elif re.search(r"\bofficial\s+audio\b|\bofficial\s+visualizer\b", t_low):
        score += 50.0
    elif re.search(r"\bofficial\s+lyric\s+video\b", t_low):
        score += 34.0
    elif "official" in t_low:
        score += 22.0

    if channel.endswith(" - Topic"):
        score += 48.0
    elif re.search(r"vevo$", c_low):
        score += 50.0
    elif "official" in c_low:
        score += 20.0

    # 2) View count signal (Official MVs usually have millions-billions of views)
    if view_count and view_count > 100:
        score += min(46.0, math.log10(view_count) * 5.2)

    # 3) Query word match ratio
    q_tokens = [w for w in re.split(r"[\s\-–—_.,!?'\"()\[\]]+", q_low) if len(w) >= 2]
    if q_tokens:
        hay = t_low + " " + c_low
        matched = sum(1 for w in q_tokens if w in hay)
        score += (matched / len(q_tokens)) * 26.0

    # 4) Duration sanity (normal songs are ~1:30 - 8:00)
    wants_long = bool(re.search(r"\b(?:mix|playlist|album|full|1\s*hour|nonstop|compilation)\b", q_low))
    if 0 < dur_sec < 65:
        score -= 42.0  # Shorts / snippets
    elif 95 <= dur_sec <= 480:
        score += 12.0
    elif dur_sec > 720 and not wants_long:
        score -= 36.0

    # 5) Penalize non-official junk unless user explicitly asked for it
    if search_type != "lyrics":
        if _LYRIC_CHANNEL_RE.search(c_low):
            score -= 34.0
        if "apple music" in c_low and "apple music" not in q_low:
            score -= 58.0
        for term in _HARD_PENALTY_TERMS:
            if term in t_low and term.strip() not in q_low:
                score -= 54.0
                break
        for term in _SOFT_PENALTY_TERMS:
            if term in t_low and term not in q_low:
                # Don't double-penalize Official Lyric Video
                if term in ("lyric video", "lyrics") and "official" in t_low:
                    continue
                score -= 26.0
                break

    return score


def _yt_flat_search(search_expr: str) -> list:
    opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "extract_flat": "in_playlist",
        "noplaylist": True,
        "source_address": "0.0.0.0",
        "socket_timeout": 7,
        "retries": 1,
    }
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(search_expr, download=False)
        return (info or {}).get("entries") or []
    except Exception:
        return []


def _public_search_sync(query: str, search_type: str, resolve_only: bool = False) -> list:
    if yt_dlp is None:
        raise RuntimeError("yt_dlp is not installed")

    q_clean = query.strip()
    if resolve_only:
        if _NON_OFFICIAL_INTENT_RE.search(q_clean):
            exprs = [f"ytsearch5:{q_clean}"]
        else:
            exprs = [f"ytsearch5:{q_clean} official audio"]
    elif search_type == "lyrics":
        exprs = [f"ytsearch12:{q_clean} lyrics"]
    elif search_type == "artist":
        literal=q_clean.replace('"','')
        exprs = [f'ytsearch18:"{literal}" songs', f"ytsearch18:{q_clean}"]
    else:
        if _NON_OFFICIAL_INTENT_RE.search(q_clean):
            exprs = [f"ytsearch12:{q_clean}"]
        else:
            # Fetch normal + official music video results in parallel so Official MV / Topic / VEVO always surface #1
            exprs = [f"ytsearch18:{q_clean}", 'ytsearch12:"'+q_clean.replace('"','')+'" song' ]

    raw_batches = []
    if len(exprs) == 1:
        raw_batches.append(_yt_flat_search(exprs[0]))
    else:
        with ThreadPoolExecutor(max_workers=2) as pool:
            futs = [pool.submit(_yt_flat_search, ex) for ex in exprs]
            for fut in futs:
                raw_batches.append(fut.result())

    candidates = []
    seen = {}

    for batch in raw_batches:
        for idx, e in enumerate(batch):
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

            title = (e.get("title") or "").strip()
            if not title:
                continue

            channel = (e.get("channel") or e.get("uploader") or "").strip()
            dur_sec = int(float(e.get("duration") or 0))
            view_count = int(float(e.get("view_count") or 0))
            sc = _score_search_entry(title, channel, dur_sec, view_count, q_clean, search_type, idx)

            if watch_url in seen:
                prev = seen[watch_url]
                if sc > prev["_score"]:
                    prev["_score"] = sc
                continue

            thumb = ""
            thumbs = e.get("thumbnails")
            if isinstance(thumbs, list) and thumbs:
                thumb = thumbs[-1].get("url") or thumbs[0].get("url") or ""
            if not thumb and e.get("thumbnail"):
                thumb = e.get("thumbnail")
            if not thumb and vid_id and re.match(r"^[A-Za-z0-9_-]{11}$", vid_id):
                thumb = f"https://i.ytimg.com/vi/{vid_id}/hqdefault.jpg"

            is_official = bool(
                re.search(r"\bofficial\b", title, re.I)
                or channel.endswith(" - Topic")
                or re.search(r"vevo$", channel, re.I)
            )
            item = {
                "title": title,
                "channel": channel,
                "duration": _fmt_duration(dur_sec),
                "duration_sec": dur_sec,
                "thumb": thumb,
                "url": watch_url,
                "webPayload": watch_url,
                "official": is_official,
                "_score": sc,
            }
            seen[watch_url] = item
            candidates.append(item)

    candidates.sort(key=lambda x: x["_score"], reverse=True)
    out = []
    max_out = 3 if resolve_only else 12
    if not resolve_only:
        candidates=rank_music(candidates,q_clean,search_type)
    for it in candidates[:max_out]:
        it.pop("_score", None)
        out.append(it)
    return out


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
        if not isinstance(body,dict):
            raise ValueError("Expected a JSON object")
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    query = str(body.get("query") or "").strip()
    search_type = str(body.get("type") or "youtube").strip().lower()
    resolve_only = bool(body.get("resolve"))
    if search_type not in ("youtube", "artist", "lyrics"):
        search_type = "youtube"

    if not query or len(query) > 200:
        return web.json_response({"ok": False, "error": "စာလုံး ၁ လုံးမှ ၂၀၀ အထိ ရိုက်ပါ"}, status=400)

    cache_key = (query.lower(), search_type, "r" if resolve_only else "f")
    full_cache_key = (query.lower(), search_type, "f")
    now = time.time()
    cached = _SEARCH_CACHE.get(cache_key) or (_SEARCH_CACHE.get(full_cache_key) if resolve_only else None)
    if cached and cached["exp"] > now:
        return web.json_response(
            {"ok": True, "items": cached["items"]},
            headers={"Cache-Control": "no-store"},
        )

    loop = asyncio.get_running_loop()
    try:
        items = await _LOOKUPS.run(("search",cache_key), _public_search_sync, (query, search_type, resolve_only,), 13.5)
        _SEARCH_CACHE[cache_key] = {"items": items, "exp": now + SEARCH_CACHE_TTL_SEC}
        return web.json_response(
            {"ok": True, "items": items},
            headers={"Cache-Control": "no-store"},
        )
    except _AtCapacity:
        return _busy_response()
    except asyncio.TimeoutError:
        return web.json_response(
            {"ok": False, "error": "Search timeout — ထပ်စမ်းကြည့်ပါ"},
            status=504,
            headers={"Cache-Control": "no-store"},
        )
    except Exception as exc:
        return web.json_response(
            {"ok": False, "error": "ခဏနေ ပြန်စမ်းပေးပါ။"},
            status=502,
            headers={"Cache-Control": "no-store"},
        )


# ============================================================
# 2) PUBLIC INSPECT ENDPOINT (POST /api/public/inspect)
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
        _safe_remove(tmp_cookie)

    if not info:
        raise RuntimeError("Could not inspect URL")
    if "entries" in info and info["entries"]:
        info = next((e for e in info["entries"] if e), info["entries"][0])

    plat_name, is_yt = _detect_platform(url)
    dur_sec = int(float(info.get("duration") or 0))
    return {
        "ok": True,
        "platform": plat_name,
        "is_youtube": is_yt,
        "title": (info.get("title") or url).strip(),
        "author": (info.get("channel") or info.get("uploader") or plat_name).strip(),
        "thumb": info.get("thumbnail") or "",
        "duration": _fmt_duration(dur_sec),
        "duration_sec": dur_sec,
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
        if not isinstance(body,dict):
            raise ValueError("Expected a JSON object")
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
        data = await _LOOKUPS.run(("inspect",url), _public_inspect_sync, (url,), 9.0)
        _INSPECT_CACHE[url] = {"data": data, "exp": now + SEARCH_CACHE_TTL_SEC}
        return web.json_response(data, headers={"Cache-Control": "no-store"})
    except _AtCapacity:
        return _busy_response()
    except asyncio.TimeoutError:
        return web.json_response(
            {"ok": False, "error": "Inspect timeout"},
            status=504,
            headers={"Cache-Control": "no-store"},
        )
    except Exception as exc:
        return web.json_response(
            {"ok": False, "error": "ခဏနေ ပြန်စမ်းပေးပါ။"},
            status=502,
            headers={"Cache-Control": "no-store"},
        )


# ============================================================
# 3) YOUTUBE PLAYLIST BATCH PICKER (POST /api/public/playlist)
# ============================================================
def _extract_playlist_sync(url: str) -> dict:
    if yt_dlp is None:
        raise RuntimeError("yt_dlp is not installed")

    # Normalize watch?v=...&list=... into clean playlist URL so yt-dlp reads full playlist cleanly
    target_url = url
    try:
        parsed = urlparse(url)
        qs = parse_qs(parsed.query)
        if qs.get("list") and ("youtube.com" in parsed.netloc.lower() or "youtu.be" in parsed.netloc.lower()):
            list_id = qs["list"][0]
            target_url = f"https://www.youtube.com/playlist?list={list_id}"
    except Exception:
        pass

    opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "extract_flat": "in_playlist",
        "noplaylist": False,
        "playlistend": 40,
        "source_address": "0.0.0.0",
        "socket_timeout": 10,
        "retries": 1,
    }

    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(target_url, download=False)

    if not info:
        raise RuntimeError("Playlist မတွေ့ပါ")

    pl_title = (info.get("title") or "YouTube Playlist").strip()
    entries = info.get("entries") or []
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
        if not title or title.lower() in ("[deleted video]", "[private video]"):
            continue

        channel = (e.get("channel") or e.get("uploader") or "").strip()
        dur_sec = int(float(e.get("duration") or 0))
        thumb = ""
        thumbs = e.get("thumbnails")
        if isinstance(thumbs, list) and thumbs:
            thumb = thumbs[-1].get("url") or thumbs[0].get("url") or ""
        if not thumb and e.get("thumbnail"):
            thumb = e.get("thumbnail")
        if not thumb and vid_id and re.match(r"^[A-Za-z0-9_-]{11}$", vid_id):
            thumb = f"https://i.ytimg.com/vi/{vid_id}/hqdefault.jpg"

        items.append(
            {
                "title": title,
                "channel": channel,
                "duration": _fmt_duration(dur_sec),
                "duration_sec": dur_sec,
                "thumb": thumb,
                "url": watch_url,
                "webPayload": watch_url,
            }
        )
        if len(items) >= 40:
            break

    return {
        "ok": True,
        "playlist_title": pl_title,
        "count": len(items),
        "items": items,
    }


async def handle_public_playlist(request: web.Request) -> web.Response:
    _cleanup_expired()
    if not _check_rate_limit(_get_client_ip(request)):
        return web.json_response(
            {"ok": False, "error": "ခဏစောင့်ပြီးမှ ပြန်စစ်ပေးပါ (Rate limit)"},
            status=429,
            headers={"Cache-Control": "no-store"},
        )

    try:
        body = await request.json()
        if not isinstance(body,dict):
            raise ValueError("Expected a JSON object")
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    url = str(body.get("url") or "").strip()
    if not re.match(r"^https?://\S+$", url, re.I) or len(url) > 1500:
        return web.json_response({"ok": False, "error": "Invalid Playlist URL"}, status=400)

    now = time.time()
    cached = _PLAYLIST_CACHE.get(url)
    if cached and cached["exp"] > now:
        return web.json_response(cached["data"], headers={"Cache-Control": "no-store"})

    loop = asyncio.get_running_loop()
    try:
        data = await _LOOKUPS.run(("playlist",url), _extract_playlist_sync, (url,), 13.0)
        if not data.get("items"):
            return web.json_response(
                {"ok": False, "error": "Playlist ထဲမှာ ဗီဒီယို မတွေ့ပါ (Private ဖြစ်နေနိုင်ပါတယ်)"},
                status=404,
                headers={"Cache-Control": "no-store"},
            )
        _PLAYLIST_CACHE[url] = {"data": data, "exp": now + SEARCH_CACHE_TTL_SEC}
        return web.json_response(data, headers={"Cache-Control": "no-store"})
    except _AtCapacity:
        return _busy_response()
    except asyncio.TimeoutError:
        return web.json_response(
            {"ok": False, "error": "Playlist ဖတ်ချိန် ကြာနေပါတယ် — ထပ်စမ်းကြည့်ပါ"},
            status=504,
            headers={"Cache-Control": "no-store"},
        )
    except Exception as exc:
        return web.json_response(
            {"ok": False, "error": "ခဏနေ ပြန်စမ်းပေးပါ။"},
            status=502,
            headers={"Cache-Control": "no-store"},
        )


# ============================================================
# 4) AUDIO + VIDEO STREAM PROXY ENDPOINTS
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
        _safe_remove(tmp_cookie)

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


# Short answers for mobile connections. A slow extractor stays in the bounded
# worker pool and writes the cache even when the first HTTP request goes away.
_STREAM_JOBS = {}
_STREAM_TICKETS = {}
_STREAM_WAIT = 0.65
_STREAM_DEADLINE = 45.0


async def _resolve_media(key):
    url, mode = key
    try:
        value = await _LOOKUPS.run(("media", url, mode), _extract_stream_sync, key, _STREAM_DEADLINE)
        value["exp"] = time.time() + EXTRACT_CACHE_TTL_SEC
        _EXTRACT_CACHE[key] = value
        return value
    finally:
        if _STREAM_JOBS.get(key) is asyncio.current_task():
            _STREAM_JOBS.pop(key, None)


def _stream_reply(data, status=200):
    return web.json_response(data, status=status, headers={"Cache-Control": "no-store"})


def _stream_error(code, mobile):
    # A gateway can replace upstream 50x errors with unparseable HTML.
    reason = {
        "EXPIRED": (410, "Preparation expired"),
        "STREAM_TIMEOUT": (504, "Stream extract timeout"),
        "UNAVAILABLE": (502, "Stream unavailable"),
        "BUSY": (503, "Server busy"),
    }
    status, message = reason[code]
    if not mobile and code == "BUSY":
        return _busy_response()
    return _stream_reply({"ok": False, "code": code, "error": message}, 200 if mobile else status)


def _stream_done(task):
    if not task.cancelled():
        task.exception()


async def handle_stream_prepare(request: web.Request) -> web.Response:
    _cleanup_expired()
    if not _check_rate_limit(_get_client_ip(request)):
        return _stream_reply({"ok": False, "code": "LIMIT", "error": "Rate limit"}, 429)
    try:
        body = await request.json()
        if not isinstance(body, dict):
            raise ValueError()
    except Exception:
        return _stream_reply({"ok": False, "error": "Invalid JSON"}, 400)

    now = time.time()
    mobile = body.get("async") is True
    ticket = body.get("ticket")
    if ticket is not None:
        if not mobile or not isinstance(ticket, str) or not re.fullmatch(r"[A-Za-z0-9_-]{32}", ticket):
            return _stream_reply({"ok": False, "error": "Invalid ticket"}, 400)
        job = _STREAM_TICKETS.get(ticket)
        if not job or job["exp"] <= now:
            return _stream_error("EXPIRED", True)
        key, task = job["key"], job["task"]
        url, mode = key
        if "reply" in job:
            return _stream_reply(job["reply"])
        extracted = None
    else:
        url = str(body.get("url") or "").strip()
        mode = "video" if str(body.get("mode") or "audio").lower() == "video" else "audio"
        if not re.fullmatch(r"https?://\S+", url) or len(url) > 1500:
            return _stream_reply({"ok": False, "error": "Invalid URL"}, 400)
        url = _clip_watch_url(url) or url
        key = (url, mode)
        extracted = _EXTRACT_CACHE.get(key)
        if not extracted or extracted["exp"] <= now:
            extracted = None
            task = _STREAM_JOBS.get(key)
            if task is None:
                if len(_STREAM_JOBS) >= _LOOKUPS.limit:
                    return _stream_error("BUSY", mobile)
                task = asyncio.create_task(_resolve_media(key))
                task.add_done_callback(_stream_done)
                _STREAM_JOBS[key] = task

    if extracted is None:
        # wait() neither cancels a shared job nor confuses a completed task's
        # own TimeoutError with the end of a short poll.
        if not task.done():
            await asyncio.wait({task}, timeout=_STREAM_WAIT if mobile else 14.0)
        if not task.done():
            if not mobile:
                return _stream_error("STREAM_TIMEOUT", False)
            if ticket is None:
                if len(_STREAM_TICKETS) >= 256:
                    return _stream_error("BUSY", True)
                ticket = secrets.token_urlsafe(24)
                _STREAM_TICKETS[ticket] = {"task": task, "key": key, "exp": now + 75}
            return _stream_reply({"ok": True, "pending": True, "ticket": ticket,
                                  "retry_ms": 1600}, 202)
        if task.cancelled():
            return _stream_error("EXPIRED", mobile)
        try:
            extracted = task.result()
        except _AtCapacity:
            return _stream_error("BUSY", mobile)
        except (asyncio.TimeoutError, TimeoutError):
            return _stream_error("STREAM_TIMEOUT", mobile)
        except Exception:
            return _stream_error("UNAVAILABLE", mobile)

    if ticket is not None and "reply" in job:
        return _stream_reply(job["reply"])
    if len(_STREAM_TOKENS) >= 2048:
        _cleanup_expired(force=True)
        if len(_STREAM_TOKENS) >= 2048:
            return _stream_error("BUSY", mobile)
    token = secrets.token_urlsafe(18)
    _STREAM_TOKENS[token] = {
        "direct_url": extracted["direct_url"],
        "headers": extracted["headers"],
        "content_type": extracted["content_type"],
        "mode": mode, "key": key,
        "exp": time.time() + TOKEN_TTL_SEC,
    }
    reply = {"ok": True, "stream_url": f"/api/stream/{token}", "mode": mode,
             "title": extracted.get("title", ""), "thumb": extracted.get("thumb", ""),
             "duration": extracted.get("duration", 0)}
    if ticket is not None:
        job["reply"] = reply
    return _stream_reply(reply)


def _discard_invalid_media(entry, status):
    if status not in (401, 403, 404, 410):
        return
    key = entry.get("key")
    old = _EXTRACT_CACHE.get(key)
    if old and old["direct_url"] == entry["direct_url"]:
        _EXTRACT_CACHE.pop(key, None)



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
            _discard_invalid_media(entry, up.status)
            if up.status == 416 and capped:
                retry_headers = dict(base_headers)
                if client_range:
                    retry_headers["Range"] = client_range
                async with session.request(method, upstream_url, headers=retry_headers, allow_redirects=True) as up2:
                    _discard_invalid_media(entry, up2.status)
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


# ============================================================
# 5) VISUAL CLIP TRIMMER (POST /api/public/clip -> GET /api/clip/{token})
#    Trims exact Start..End audio (MP3) or video (MP4) using ffmpeg
# ============================================================
def clip_times(body, mode):
    start=float(body.get("start",0))
    end=float(body["end"] if "end" in body else 0)
    limit=MAX_CLIP_VIDEO_SEC if mode=="video" else MAX_CLIP_AUDIO_SEC
    if (mode not in ("audio","video") or not math.isfinite(start) or not math.isfinite(end)
        or not 0<=start<10**8 or not 1<=end-start<=limit):
        raise ValueError
    return start,end


CLIP_BUILD = "R7.4"
# Private uploads update the bot job again before sending. Keep preparation
# below its 300 s stale-job limit, including the initial Telegram status send.
_CLIP_PRIVATE_SECONDS = 265
_CLIP_SOURCE_SECONDS = 180
_CLIP_SECTION_SECONDS = 55



async def handle_clip_version(request):
    # A deployment check must not load a user, create a job or contact YouTube.
    return web.json_response({"clip": CLIP_BUILD}, headers={"Cache-Control": "no-store"})


def _clip_error(code, text, tag=""):
    if tag:
        text = f"{text} [{CLIP_BUILD} {tag}]"
    return web.json_response({"ok": False, "error": text}, status=code, headers={"Cache-Control": "no-store"})


def _clip_input(body):
    if not isinstance(body,dict): raise ValueError
    url=str(body.get("url") or "").strip()
    mode=str(body.get("mode") or "audio").lower()
    if not re.fullmatch(r"https?://\S+",url,re.I) or len(url)>1500: raise ValueError
    start,end=clip_times(body,mode)
    return url,mode,start,end


async def handle_public_clip(request: web.Request) -> web.Response:
    _cleanup_expired()
    if not _check_rate_limit(_get_client_ip(request)): return _busy_response()
    try:
        body=await request.json()
        _clip_input(body)
    except (TypeError,ValueError,OverflowError):
        return _clip_error(400,"လင့်ခ်နဲ့ Clip ဖြတ်မယ့်အချိန် ပြန်စစ်ပါ။")
    if body.get("background") is not True:
        return await prepare_clip(body)
    if len(_CLIP_TICKETS)>=100 or sum(not t["task"].done() for t in _CLIP_TICKETS.values())>=_CLIP_MAX_PENDING:
        return _busy_response()
    ticket=secrets.token_urlsafe(24)
    _CLIP_TICKETS[ticket]={"exp":time.time()+CLIP_TTL_SEC,"task":asyncio.create_task(prepare_clip(body))}
    return web.json_response({"ok":True,"ticket":ticket,"pending":True},status=202,headers={"Cache-Control":"no-store"})


async def handle_clip_status(request):
    _cleanup_expired()
    try:
        token=(await request.json()).get("ticket")
        if not isinstance(token,str) or len(token)!=32: raise ValueError
    except (AttributeError,TypeError,ValueError):
        return _clip_error(400,"Clip နံပါတ် မမှန်ပါ။")
    ticket=_CLIP_TICKETS.get(token)
    if not ticket or ticket["exp"]<=time.time():
        return _clip_error(404,"Clip သက်တမ်းကုန်သွားပါပြီ။ ပြန်ဖြတ်ပေးပါ။")
    task=ticket["task"]
    if not task.done():
        return web.json_response({"ok":True,"pending":True},status=202,headers={"Cache-Control":"no-store"})
    # Repeated status reads must not reuse a previously prepared aiohttp Response.
    result=task.result()
    return web.json_response(json.loads(result.body),status=result.status,headers={"Cache-Control":"no-store"})


async def prepare_clip(body, private=False):
    timing = {"stage": "queue"}
    started = time.monotonic()
    try:
        # Guest browsers poll for 170 s. Keep their existing deadline.
        async with asyncio.timeout(_CLIP_PRIVATE_SECONDS if private else 145):
            return await _render_clip(body, private, timing)
    except asyncio.TimeoutError:
        stage = timing["stage"]
        print(f"[Clip {CLIP_BUILD}] timeout: {stage} elapsed={time.monotonic()-started:.1f}s", flush=True)
        text = {
            "queue": "ရှေ့က Clip တွေ မပြီးသေးလို့ စောင့်ချိန်ကုန်သွားပါတယ်။ ခဏနေ ပြန်စမ်းပါ။",
            "stream": "မူရင်း Stream ကို ဖွင့်ဖို့ စောင့်ချိန်ကုန်သွားပါတယ်။",
            "source": "မူရင်းဖိုင် ဒေါင်းလုဒ်လုပ်ချိန် ကြာနေပါတယ်။ ခဏနေ ပြန်စမ်းပါ။",
            "trim": "ဆာဗာမှာ ဖိုင်ဖြတ်ချိန် ကြာနေပါတယ်။ ခဏနေ ပြန်စမ်းပါ။",
        }[stage]
        return _clip_error(504, text, stage + "-timeout")
    except Exception as exc:
        print(f"[Clip {CLIP_BUILD}]", timing["stage"], type(exc).__name__, flush=True)
        return _clip_error(502, "Clip ဖန်တီးရာမှာ အမှားတစ်ခု ဖြစ်သွားပါတယ်။", "prepare")


def _clip_watch_url(url):
    """Match the website's single-video URLs. Never use a supplied host or
    query string for a fallback with the bot's download settings."""
    from urllib.parse import urlsplit
    try:
        u = urlsplit(url)
        if (u.scheme not in ("http", "https") or u.username is not None or
                u.password is not None or u.port not in (None, 443 if u.scheme == "https" else 80)):
            return None
    except (ValueError, TypeError):
        return None
    host = u.hostname or ""
    path = u.path.rstrip("/")
    if host in ("youtu.be", "www.youtu.be"):
        vid = path.removeprefix("/")
    elif re.fullmatch(r"(?:(?:www|m|music)\.)?youtube(?:-nocookie)?\.com", host):
        if path == "/watch":
            ids = parse_qs(u.query, keep_blank_values=True).get("v", [])
            vid = ids[0] if len(ids) == 1 else ""
        else:
            match = re.fullmatch(r"/(?:shorts|live|embed|v)/([^/]+)", path)
            vid = match.group(1) if match else ""
    else:
        return None
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
        return "https://www.youtube.com/watch?v=" + vid
    return None


def _clip_source_args(folder, mode, private):
    """Use the running bot's download settings only for an authenticated clip."""
    audio = "bestaudio[ext=m4a]/bestaudio/best[height<=480]/best"
    video = ("bestvideo[height<=720][vcodec^=avc1]+bestaudio[ext=m4a]/"
             "best[height<=720][ext=mp4]/bestvideo[height<=720]+bestaudio/best")
    fmt = audio if mode == "audio" else video
    template = os.path.join(folder, "source.%(ext)s")
    args = ["--no-playlist", "--playlist-end", "1", "--quiet", "--no-progress",
            "--no-warnings", "--socket-timeout", "12", "--retries", "1",
            "--fragment-retries", "1", "--extractor-retries", "1",
            "--abort-on-unavailable-fragments", "--match-filter", "!is_live",
            "--max-filesize", "96M", "--merge-output-format", "mp4",
            "--output", template]
    bot = sys.modules.get("__main__") if private else None
    settings = {}
    if callable(getattr(bot, "build_ydl_opts", None)):
        proxy = getattr(bot, "get_youtube_proxy", lambda **kw: (None, ""))(auto_start=False)[0]
        settings = bot.build_ydl_opts(template, "mp3" if mode == "audio" else "video",
                                      "m4a" if mode == "audio" else "720", True, None,
                                      None, None, proxy_url=proxy)
        fmt = settings.get("format") or fmt
        if settings.get("proxy"):
            args.extend(["--proxy", settings["proxy"]])
        for name, runtime in (settings.get("js_runtimes") or {}).items():
            args.extend(["--js-runtimes", name + ":" + runtime["path"]])
        for component in settings.get("remote_components") or ():
            args.extend(["--remote-components", component])
    if private:
        # Never let yt-dlp write its cookie jar over the bot's original.
        jar = os.path.join(folder, "cookies.txt")
        if callable(getattr(bot, "load_cookie_lines", None)) and callable(getattr(bot, "write_temp_cookie_file", None)):
            lines, _ = bot.load_cookie_lines()
            if lines:
                bot.write_temp_cookie_file(jar, lines)
        if not os.path.exists(jar):
            src = _find_cookiefile()
            if src:
                shutil.copyfile(src, jar)
        if os.path.exists(jar):
            args.extend(["--cookies", jar])
    if not settings.get("proxy"):
        args.append("--force-ipv4")
    # Use the same bounded HTTP chunks as the bot's ordinary media downloads.
    args.extend(["--http-chunk-size", "5M", "--concurrent-fragments", "2"])
    return args + ["--format", fmt]


async def _clip_fetch(args):
    # A separate process lets cancellation stop network I/O and a possible
    # FFmpeg merge before the temporary directory is deleted. No bot messages.
    import shlex
    import signal
    config = shlex.join(args).encode("utf-8")
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "yt_dlp", "--ignore-config", "--config-locations", "-",
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE, start_new_session=os.name == "posix")
    try:
        _, errors = await proc.communicate(config)
        return proc.returncode, errors.lower()
    finally:
        if proc.returncode is None:
            try:
                if os.name == "posix":
                    os.killpg(proc.pid, signal.SIGKILL)
                else:
                    proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()


def _clip_file(folder, stem):
    # Only complete files, never a .part, a split track or the cookie jar.
    paths = [ent.path for ent in os.scandir(folder) if ent.is_file(follow_symlinks=False)
             and re.fullmatch(re.escape(stem) + r"\.(?:mp4|m4a|webm|mkv|mov|opus|ogg|mp3|aac)", ent.name)
             and ent.stat().st_size > 0]
    return paths[0] if len(paths) == 1 else None


async def _download_clip_source(folder, watch, mode, private, end):
    args = _clip_source_args(folder, mode, private)
    # FFmpeg section downloads don't support SOCKS. Keep yt-dlp's native
    # download route for those connections and for late cuts. For early cuts
    # keep the original time origin, including a little extra for codec delay.
    proxy = args[args.index("--proxy") + 1] if "--proxy" in args else ""
    prefix = private and end <= 240 and not proxy.lower().startswith("socks")
    async with asyncio.timeout(_CLIP_SOURCE_SECONDS if private else 70):
        if prefix:
            # A failed partial transfer must never become a full-file retry's
            # input. Give each attempt a distinct file name.
            options = list(args)
            options[options.index("--output") + 1] = os.path.join(folder, "prefix.%(ext)s")
            options += ["--download-sections", f"*0-{math.ceil(end)+2}"]
            try:
                async with asyncio.timeout(_CLIP_SECTION_SECONDS):
                    rc, reason = await _clip_fetch(options + [watch])
                if rc == 0:
                    path = _clip_file(folder, "prefix")
                    if path:
                        return path
            except asyncio.TimeoutError:
                rc, reason = 1, b"section timeout"
            print(f"[Clip {CLIP_BUILD}] section failed, trying native download", flush=True)
        rc, reason = await _clip_fetch(args + [watch])
        # As in the regular bot flow, a malformed cookie jar shouldn't prevent
        # a public media request. Never retry a Telegram upload.
        bad_jar = (b"netscape", b"expired cookies", b"cookies are no longer valid",
                   b"invalid cookie", b"failed to load cookies")
        if rc and "--cookies" in args and any(s in reason for s in bad_jar):
            idx = args.index("--cookies")
            del args[idx:idx + 2]
            rc, reason = await _clip_fetch(args + [watch])
    if rc == 0:
        path = _clip_file(folder, "source")
        if path:
            return path
    # Never surface signed media URLs, proxy details or cookies in logs or chat.
    if b"no such option" in reason or b"no module named" in reason:
        code, msg = "version", "ဆာဗာမှာ Bot သုံးတဲ့ Python ရဲ့ yt-dlp ကို အပ်ဒိတ်လုပ်ပေးပါ။"
    elif any(s in reason for s in (b"sign in", b"cookies", b"confirm", b"403", b"429")):
        code, msg = "access", "YouTube က ဖိုင်ယူခွင့် မပေးသေးပါ။ Bot ရဲ့ YouTube ချိတ်ဆက်မှုကို စစ်ပေးပါ။"
    elif b"private video" in reason or b"video unavailable" in reason:
        code, msg = "unavailable", "ဒီဗီဒီယိုကို YouTube မှာ အများပြည်သူ ဖွင့်လို့ရမရ စစ်ပါ။"
    elif b"timed out" in reason or b"network" in reason:
        code, msg = "network", "ဆာဗာက YouTube ကို ချိတ်မရသေးပါ။ ခဏနေ ပြန်စမ်းပါ။"
    elif b"format is not available" in reason:
        code, msg = "format", "ဒီဖိုင်အတွက် လိုအပ်တဲ့ အသံ သို့မဟုတ် ရုပ်သံပုံစံ မရပါ။"
    elif rc == 0:
        code, msg = "size_or_live", "တိုက်ရိုက်ထုတ်လွှင့်နေတဲ့ဖိုင်နဲ့ ဖိုင်ကြီးတွေကို ဒီနည်းနဲ့ ဖြတ်မရပါ။"
    else:
        code, msg = "source", "YouTube ဖိုင်ကို ဆာဗာက ရယူမရပါ။ Bot ရဲ့ yt-dlp ကို စစ်ပေးပါ။"
    print("[Clip R7.4] source:", code, flush=True)
    return _clip_error(502, msg, code)


async def _clip_source_info(path):
    # The web page can offer 180 seconds when the original length is unknown.
    # Probe the actual source to reject an empty cut and clamp its filename.
    binary = shutil.which("ffprobe")
    if not binary:
        return {}
    proc = await asyncio.create_subprocess_exec(
        binary, "-v", "error", "-protocol_whitelist", "file", "-show_entries", "format=duration:stream=codec_type,codec_name",
        "-of", "json", path, stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
    try:
        async with asyncio.timeout(5):
            output, _ = await proc.communicate()
        info = json.loads(output)
        streams = info.get("streams", [])
        result = {}
        for st in streams:
            kind = st.get("codec_type")
            if kind in ("video", "audio"):
                result.setdefault(kind + "_codec", st.get("codec_name"))
        result["duration"] = float(info.get("format", {}).get("duration") or 0)
        return result
    except (TypeError, ValueError, asyncio.TimeoutError):
        return {}
    finally:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()


async def _stream_clip(ffmpeg_bin, url, mode, start, end, body, private):
    key = (url, mode)
    cached = _EXTRACT_CACHE.get(key)
    if cached and cached["exp"] > time.time():
        try:
            return await _finish_clip(ffmpeg_bin, mode, start, end, cached, body, private)
        except RuntimeError:
            if _EXTRACT_CACHE.get(key) is cached:
                _EXTRACT_CACHE.pop(key, None)
    fresh = await _LOOKUPS.run(("media", url, mode), _extract_stream_sync, key, 20.0)
    fresh["exp"] = time.time() + EXTRACT_CACHE_TTL_SEC
    _EXTRACT_CACHE[key] = fresh
    try:
        return await _finish_clip(ffmpeg_bin, mode, start, end, fresh, body, private)
    except RuntimeError:
        if _EXTRACT_CACHE.get(key) is fresh:
            _EXTRACT_CACHE.pop(key, None)
        raise


async def _render_clip(body, private, timing):
    global _CLIP_PENDING
    ffmpeg_bin = shutil.which("ffmpeg")
    if not ffmpeg_bin:
        return _clip_error(503, "ဆာဗာမှာ FFmpeg လိုနေပါတယ်။")
    url, mode, start, end = _clip_input(body)
    watch = _clip_watch_url(url)
    if _CLIP_PENDING >= _CLIP_MAX_PENDING:
        return _busy_response()
    _CLIP_PENDING += 1
    try:
        async with _CLIP_SEM:
            if len(_CLIP_FILES) >= 80 or shutil.disk_usage(tempfile.gettempdir()).free < 512 * 1024**2:
                return _busy_response()
            timing["stage"] = "stream"
            try:
                direct_seconds = (65 if private else 40) if watch else None
                async with asyncio.timeout(direct_seconds):
                    return await _stream_clip(ffmpeg_bin, watch or url, mode, start, end, body, private)
            except _AtCapacity:
                return _busy_response()
            except Exception as exc:
                print("[Clip R7.4] stream:", type(exc).__name__, "fallback:", bool(watch), flush=True)
                if not watch:
                    if isinstance(exc, asyncio.TimeoutError):
                        raise
                    if _detect_platform(url)[1]:
                        return _clip_error(400, "YouTube ဗီဒီယိုတစ်ခုရဲ့ Share လင့်ခ်ကို ထည့်ပေးပါ။", "link")
                    return _clip_error(502, "မူရင်းဆိုက်က ဖိုင်ယူမရပါ။ တိုက်ရိုက်ဖွင့်လို့ရတဲ့ လင့်ခ်နဲ့ ပြန်စမ်းပါ။", "stream")
            if yt_dlp is None:
                return _clip_error(503, "ဆာဗာမှာ yt-dlp လိုနေပါတယ်။")
            with tempfile.TemporaryDirectory(prefix="mmvs_source_") as folder:
                timing["stage"] = "source"
                path = await _download_clip_source(folder, watch, mode, private, end)
                if isinstance(path, web.Response):
                    return path
                try:
                    timing["stage"] = "trim"
                    source = {"local_path": path, **await _clip_source_info(path)}
                    return await _finish_clip(ffmpeg_bin, mode, start, end, source, body, private)
                except RuntimeError:
                    return _clip_error(502, "ဖိုင်ရပေမဲ့ Clip ဖြတ်မရပါ။ ရွေးထားတဲ့အချိန်နဲ့ ဖိုင်ကြာချိန်ကို စစ်ပါ။", "trim")
    finally:
        _CLIP_PENDING -= 1


async def _finish_clip(ffmpeg_bin, mode, start, end, extracted, body, private=False):
    duration = float(extracted.get("duration") or 0)
    if duration > 0:
        if start >= duration:
            return _clip_error(400, "စမယ့်အချိန်က ဖိုင်ကြာချိန်ထက် ကျော်နေပါတယ်။")
        end = min(end, duration)
    clip_dur = end - start
    ext = "mp4" if mode == "video" else "mp3"
    ctype = "video/mp4" if mode == "video" else "audio/mpeg"
    fd, out_path = tempfile.mkstemp(prefix="mmvs_clip_", suffix=f".{ext}")
    os.close(fd)

    try:
        cmd = [ffmpeg_bin, "-nostdin", "-y", "-loglevel", "error"]
        local = extracted.get("local_path")
        if local:
            cmd.extend(["-protocol_whitelist", "file"])
        else:
            hdr_lines = []
            ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
            for k, v in (extracted.get("headers") or {}).items():
                kl = k.lower()
                if kl == "user-agent":
                    ua = v
                elif kl in ("referer", "origin"):
                    hdr_lines.append(f"{k}: {v}")

            cmd.extend([
                "-rw_timeout", "15000000",
                "-reconnect", "1",
                "-reconnect_streamed", "1",
                "-reconnect_delay_max", "2",
                "-user_agent", ua,
            ])
            if hdr_lines:
                cmd.extend(["-headers", "\r\n".join(hdr_lines) + "\r\n"])
        cmd.extend([
            "-ss", f"{start:.2f}",
            "-i", local or extracted["direct_url"],
            "-t", f"{clip_dur:.2f}",
        ])

        if mode == "video":
            cmd.extend([
                "-map", "0:V:0", "-map", "0:a:0?",
                "-c:v", "copy",
                "-c:a", "aac",
                "-b:a", "128k",
                "-movflags", "+faststart",
                out_path,
            ])
        else:
            cmd.extend([
                "-vn",
                "-c:a", "libmp3lame",
                "-b:a", "192k",
                out_path,
            ])

        # A zero-start H.264 clip is already at a random-access point. Avoid
        # decoding and encoding the entire video on low-CPU VPS instances.
        # Nonzero starts need frame-accurate seeking, even if the input is H.264.
        encode = mode == "video" and (start > 0 or (local and extracted.get("video_codec") != "h264"))
        for attempt in range(2):
            run = list(cmd)
            if mode == "video" and encode:
                idx = run.index("-c:v")
                run[idx:idx+2] = ["-c:v", "libx264", "-pix_fmt", "yuv420p", "-preset", "superfast",
                                  "-crf", "26", "-threads", "1"]
            elif mode == "video" and local and extracted.get("audio_codec") == "aac":
                idx = run.index("-c:a")
                run[idx:idx+4] = ["-c:a", "copy"]
            result = await _run_clip_command(run)
            if not result and os.path.isfile(out_path) and os.path.getsize(out_path) >= 1024:
                if mode != "video" or encode or not local:
                    break
                actual = (await _clip_source_info(out_path)).get("duration")
                if actual and abs(actual - clip_dur) <= 0.12:
                    break
            if mode != "video" or encode or attempt:
                raise RuntimeError("Trim failed")
            encode = True

        base_name = _sanitize_filename(extracted.get("title") or body.get("title") or "mmvs_clip")
        tag = f"{int(start)}s-{int(end)}s"
        filename = f"{base_name}_{tag}.{ext}"
        size_bytes = os.path.getsize(out_path)

        token = secrets.token_urlsafe(18)
        entry = {
            "path": out_path,
            "filename": filename,
            "content_type": ctype,
            "exp": time.time() + CLIP_TTL_SEC,
        }

        if private:
            return entry
        response = web.json_response(
            {
                "ok": True,
                "download_url": f"/api/clip/{token}",
                "filename": filename,
                "size_bytes": size_bytes,
                "duration": round(clip_dur, 1),
            },
            headers={"Cache-Control": "no-store"},
        )
        _CLIP_FILES[token] = entry
        return response
    except BaseException:
        _safe_remove(out_path)
        raise


async def handle_clip_download(request: web.Request) -> web.StreamResponse:
    _cleanup_expired()
    token = request.match_info.get("token", "")
    entry = _CLIP_FILES.get(token)
    if not entry or entry["exp"] <= time.time() or not os.path.isfile(entry["path"]):
        return web.Response(status=404, text="Clip expired or not found")

    path = entry["path"]
    filename = entry["filename"]
    ascii_fallback = re.sub(r"[^\x20-\x7E]+", "_", filename).replace('"', "") or "mmvs_clip"
    disp = f"attachment; filename=\"{ascii_fallback}\"; filename*=UTF-8''{quote(filename)}"
    size = os.path.getsize(path)

    resp = web.StreamResponse(
        status=200,
        headers={
            "Content-Type": entry["content_type"],
            "Content-Length": str(size),
            "Content-Disposition": disp,
            "Cache-Control": "private, max-age=300",
        },
    )
    await resp.prepare(request)
    try:
        with open(path, "rb") as f:
            while True:
                chunk = f.read(READ_BLOCK_SIZE)
                if not chunk:
                    break
                await resp.write(chunk)
        await resp.write_eof()
    except (ConnectionResetError, asyncio.CancelledError, OSError):
        pass
    return resp


# ============================================================
# 6) SYNCED LYRICS (POST /api/public/lyrics-sync) via LRCLIB + Fallback
# ============================================================
_NOISE_BRACKET_RE = re.compile(
    r"[\(\[\{]\s*[^\)\]\}]*(?:official|music\s*video|lyric\s*video|lyrics?|audio|mv|hd|4k|"
    r"live|perf(?:ormance)?|ver(?:sion)?\.?|acoustic|unplugged|cover|remix|slowed|reverb|"
    r"nightcore|sped\s*up|visualizer|instrumental|karaoke|studio|session|piano|guitar|"
    r"color\s*coded|eng\s*sub|myanmar\s*sub|mm\s*sub|ost|feat\.?|ft\.?|prod\.?)[^\)\]\}]*[\)\]\}]",
    re.I,
)
_TRAILING_FEAT_RE = re.compile(r"\s+(?:feat\.?|ft\.?|featuring)\s+.*$", re.I)


def _norm_cmp(s: str) -> str:
    return _lyric_words(s).replace(" ","")


def _clean_track_query(title: str, artist: str):
    t = str(title or "").strip()
    a = str(artist or "").strip()

    a = re.sub(r"\s*-\s*Topic$", "", a, flags=re.I).strip()
    a = re.sub(r"\s*VEVO$", "", a, flags=re.I).strip()
    a = re.sub(r"\s*Official$", "", a, flags=re.I).strip()

    t = re.split(r"\s+\|\s+", t)[0].strip()
    t = _NOISE_BRACKET_RE.sub("", t).strip()
    t = re.sub(r"[\(\[\{]\s*(?:official|acoustic|lyric|mv|audio|live|cover|remix|ver).*$", "", t, flags=re.I).strip()
    t = _TRAILING_FEAT_RE.sub("", t).strip()
    t = re.sub(r"\s{2,}", " ", t).strip(" -–—")

    if re.search(r"\s+[-–—]\s+", t):
        left, right = re.split(r"\s+[-–—]\s+", t, maxsplit=1)
        left, right = left.strip(), right.strip()
        generic_artists = ("youtube", "media", "music", "vevo", "topic", "official", "")
        is_reupload = bool(_LYRIC_CHANNEL_RE.search(a))
        a_norm = _norm_cmp(a)
        l_norm = _norm_cmp(left)
        if left and right:
            if (a.lower() in generic_artists or a.lower().startswith("saved ") or is_reupload):
                a, t = left, right
            elif a_norm and l_norm == a_norm:
                a = left
                t = right

    if a and t.lower().startswith(a.lower() + " - "):
        t = t[len(a) + 3:].strip()
    if _LYRIC_CHANNEL_RE.search(a) or a.lower() in ("youtube","media","music","topic","vevo","unknown","official"):
        a = ""
    t = _TRAILING_FEAT_RE.sub("", t).strip(" -–—")
    return t[:120], a[:80]


def _lyric_seconds(value):
    try:
        n=float(value or 0)
        return round(n) if 0<n<=86400 else 0
    except (TypeError, ValueError,OverflowError):
        return 0


def _lyric_match(row, title, artist, duration=0, my_only=False):
    """Do not infer a singer from a title hit or a similar duration."""
    if not isinstance(row,dict) or row.get("instrumental") is True: return None
    t,a=_norm_cmp(title),_norm_cmp(artist)
    found_artist=re.sub(r"\s*(?:[-–—]\s*Topic|\bOfficial(?: Artist Channel)?|VEVO)$","",str(row.get("artistName") or ""),flags=re.I)
    if not a or not t or a!=_norm_cmp(found_artist) or t!=_norm_cmp(row.get("trackName")): return None
    sec=_lyric_seconds(row.get("duration"))
    if duration and sec and abs(duration-sec)>min(18,max(8,duration*.06)): return None
    def text(field):
        v=row.get(field)
        return v.strip() if isinstance(v,str) and len(v)<=250000 else ""
    synced,plain=text("syncedLyrics"),text("plainLyrics")
    if not re.search(r"\[\d{1,2}:\d{2}(?:[.:]\d{1,3})?\]",synced): synced=""
    def mm(v): return bool(re.search(r"[\u1000-\u109f\uaa60-\uaa7f\ua9e0-\ua9ff]",v))
    if my_only or mm(synced) or mm(plain):
        if not mm(synced): synced=""
        if not mm(plain): plain=""
    if not synced and not plain: return None
    return dict(trackName=title,artistName=artist,duration=sec,
                syncedLyrics=synced,plainLyrics=plain,source="lrclib")


def _pick_lrclib_hit(arr,title,artist,duration,my_only=False):
    valid=(_lyric_match(item,title,artist,duration,my_only) for item in arr if isinstance(item,dict))
    def priority(x):
        mm=bool(re.search(r"[\u1000-\u109f\uaa60-\uaa7f\ua9e0-\ua9ff]",x["syncedLyrics"]+x["plainLyrics"]))
        delta=abs(duration-x["duration"]) if duration and x["duration"] else 9999
        return (mm,bool(x["syncedLyrics"]),-delta)
    return max((x for x in valid if x),key=priority,default=None)


def _my_caption_url(vid):
    """Only creator-supplied Burmese captions from this exact public video, never search by title."""
    if not yt_dlp or not re.fullmatch(r"[\w-]{11}",vid,re.ASCII): return None
    opts=dict(quiet=True,no_warnings=True,noplaylist=True,skip_download=True,
              socket_timeout=3,retries=0,extractor_retries=0,ignore_no_formats_error=True)
    with yt_dlp.YoutubeDL(opts) as ydl:
        info=ydl.extract_info("https://www.youtube.com/watch?v="+vid,download=False)
    if not info or info.get("id")!=vid: return None
    for lang,items in (info.get("subtitles") or {}).items():
        if lang.lower().split("-")[0] not in ("my","mya","bur"): continue
        for item in items:
            if not isinstance(item,dict) or item.get("ext")!="json3": continue
            link=item.get("url") or ""
            parsed=urlparse(link)
            if (parsed.scheme!="https" or parsed.netloc not in ("www.youtube.com","youtube.com","m.youtube.com")
                    or parsed.path!="/api/timedtext"): continue
            args=parse_qs(parsed.query)
            if args.get("v")!=[vid] or "tlang" in args or "asr" in args.get("kind",[]): continue
            return link
    return None


def _caption_text(data,vid,title,artist,duration):
    events=data.get("events") if isinstance(data,dict) else None
    if not isinstance(events,list): return None
    plain=[]; lines=[]
    for e in events[:3000]:
        if not isinstance(e,dict) or not isinstance(e.get("segs"),list): continue
        value="".join(str(s.get("utf8") or "") for s in e["segs"] if isinstance(s,dict))
        value=" ".join(value.split()).strip()
        if not value: continue
        try: ms=int(e["tStartMs"])
        except (KeyError,TypeError,ValueError,OverflowError): continue
        if ms<0 or ms>=6000000 or (duration and ms>1000*(duration+2)): continue
        plain.append(value)
        lines.append(f"[{ms//60000:02}:{(ms//1000)%60:02}.{ms%1000:03}]"+value)
    if len(lines)<2 or not re.search(r"[\u1000-\u109f]"," ".join(plain)): return None
    return dict(artistName=artist,trackName=title,duration=duration,videoId=vid,source="video-my",
                syncedLyrics="\n".join(lines),plainLyrics="\n".join(plain))


async def _video_lyrics(session,vid,title,artist,duration):
    link=await _LOOKUPS.run(("my-caption",vid),_my_caption_url,(vid,),4.0)
    if not link:return None
    async with session.get(link,allow_redirects=False,timeout=ClientTimeout(total=2)) as resp:
        if resp.status!=200: return None
        return _caption_text(await resp.json(content_type=None),vid,title,artist,duration)


async def _lrclib_exact(session,title,artist,duration,my_only):
    if not title or not artist:return None
    params={"track_name":title,"artist_name":artist}
    async def read(action):
        p=dict(params)
        if action=="get" and duration: p["duration"]=str(duration)
        try:
            async with session.get("https://lrclib.net/api/"+action,params=p,
                    headers={"User-Agent":"MMVideoSaver/1.0 (https://mmvideosaver.online)"},
                    timeout=ClientTimeout(total=4)) as resp:
                if resp.status!=200:return []
                j=await resp.json()
                return j[:50] if isinstance(j,list) else [j]
        except Exception: return []
    a,b=await asyncio.gather(read("get"),read("search"))
    return _pick_lrclib_hit(a+b,title,artist,duration,my_only)


async def handle_public_lyrics_sync(request: web.Request) -> web.Response:
    _cleanup_expired()
    def reply(payload,status=200):
        return web.json_response(payload,status=status,headers={"Cache-Control":"no-store"})
    if not _check_rate_limit(_get_client_ip(request)):
        return reply({"ok":False,"error":"ခဏစောင့်ပြီးမှ ပြန်ရှာပေးပါ"},429)
    try:
        body=await request.json()
        if not isinstance(body,dict):raise ValueError
    except Exception:return reply({"ok":False,"error":"Invalid JSON"},400)
    title,artist=_clean_track_query(str(body.get("title") or "")[:400],str(body.get("artist") or "")[:180])
    duration=_lyric_seconds(body.get("duration"))
    vid=str(body.get("videoId") or "")
    if vid and not re.fullmatch(r"[A-Za-z0-9_-]{11}",vid):return reply(dict(ok=False,error="Invalid video ID"),400)
    my_only=body.get("myOnly") is True or bool(re.search(r"[\u1000-\u109f]",title+" "+artist))
    if not _norm_cmp(title) and not vid:return reply({"ok":False,"error":"သီချင်းနာမည် ထည့်ပေးပါ"},400)
    key=("exact-3",_norm_cmp(title),_norm_cmp(artist),duration,vid,my_only)
    cached=_LYRICS_CACHE.get(key)
    if cached and cached["exp"]>time.time() and cached["data"].get("ok"):
        return reply(cached["data"])
    session=await _get_http_session()
    got=await _lrclib_exact(session,title,artist,duration,my_only)
    if vid and (not got or not got.get("syncedLyrics")):
        try:
            cap=await _video_lyrics(session,vid,title,artist,duration)
            if cap:got=cap
        except Exception:
            pass  # A caption timeout must not discard an already verified plain-text match.
    if not got:
        return reply(dict(ok=False,code="NO_VERIFIED_LYRICS",error="ကိုက်ညီတဲ့ စာသား မတွေ့သေးပါ။"))
    result={"ok":True,**got}
    _LYRICS_CACHE[key]={"data":result,"exp":time.time()+LYRICS_CACHE_TTL_SEC}
    return reply(result)


# ============================================================
# 7) COVER IMAGE PROXY (GET /api/public/cover-proxy?url=...)
#    Prevents tainted <canvas> errors for Blur BG & Adaptive Glow
# ============================================================
def _is_allowed_cover_host(host: str) -> bool:
    h = str(host or "").lower().rstrip(".")
    return any(h == suffix or h.endswith("." + suffix) for suffix in _ALLOWED_COVER_HOSTS)


async def handle_public_cover_proxy(request: web.Request) -> web.Response:
    url = str(request.query.get("url") or "").strip()
    if not re.match(r"^https?://\S+$", url, re.I) or len(url) > 1500:
        return web.Response(status=400, text="Invalid cover URL")

    parsed = urlparse(url)
    if not _is_allowed_cover_host(parsed.hostname or ""):
        return web.Response(status=403, text="Host not allowed")

    session = await _get_http_session()
    try:
        async with session.get(
            url,
            headers={"User-Agent": "Mozilla/5.0", "Accept": "image/*"},
            allow_redirects=True,
            timeout=ClientTimeout(total=8),
        ) as up:
            if up.status != 200:
                return web.Response(status=up.status, text="Cover fetch error")
            if not _is_allowed_cover_host(up.url.host or ""):
                return web.Response(status=403, text="Redirect host not allowed")
            ctype = (up.headers.get("Content-Type") or "image/jpeg").split(";")[0].strip().lower()
            if not ctype.startswith("image/"):
                return web.Response(status=415, text="Not an image")
            buf = bytearray()
            async for chunk in up.content.iter_chunked(32_768):
                buf.extend(chunk)
                if len(buf) > MAX_COVER_PROXY_BYTES:
                    return web.Response(status=413, text="Image too large")
            return web.Response(
                body=bytes(buf),
                status=200,
                headers={
                    "Content-Type": ctype,
                    "Cache-Control": "public, max-age=86400",
                    "Access-Control-Allow-Origin": "*",
                },
            )
    except Exception:
        return web.Response(status=502, text="Cover proxy error")


# ============================================================
# 8) ANONYMOUS WEB ANALYTICS + PERSISTENT CLOUD PROFILE (SQLite)
#    Survives restarts & browser storage clears; Owner-only stats
# ============================================================
_MMT_TZ = timezone(timedelta(hours=6, minutes=30))
_DB_LOCK = threading.Lock()
_WEB_DB_CONN = None
_PROFILE_COOKIE = "mmvs_wid"
_PROFILE_COOKIE_MAX_AGE = 34_560_000  # 400 days
_MAX_PROFILE_JSON_BYTES = 262_144     # 256 KB max per user cloud backup
_PID_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")
_HANDLE_RE = re.compile(r"^[a-z0-9_.-]{3,24}$")


def _mmt_today_str(ts: float = None) -> str:
    dt = datetime.fromtimestamp(ts if ts is not None else time.time(), tz=_MMT_TZ)
    return dt.strftime("%Y-%m-%d")


def _get_web_db() -> sqlite3.Connection:
    global _WEB_DB_CONN
    if _WEB_DB_CONN is not None:
        return _WEB_DB_CONN
    base_dir = globals().get("MMVS_APP_DIR") or os.path.dirname(os.path.abspath(__file__))
    db_path = os.path.join(base_dir, "mmvs_web.db")
    try:
        conn = sqlite3.connect(db_path, check_same_thread=False, timeout=10.0)
    except Exception:
        conn = sqlite3.connect("/tmp/mmvs_web.db", check_same_thread=False, timeout=10.0)
    conn.row_factory = sqlite3.Row
    with conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_visitors (
                vid TEXT PRIMARY KEY,
                first_seen INTEGER NOT NULL,
                last_seen INTEGER NOT NULL,
                visits INTEGER NOT NULL DEFAULT 0,
                searches INTEGER NOT NULL DEFAULT 0,
                plays INTEGER NOT NULL DEFAULT 0,
                device TEXT NOT NULL DEFAULT ''
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_daily_visitors (
                day TEXT NOT NULL,
                vid TEXT NOT NULL,
                PRIMARY KEY (day, vid)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_daily_stats (
                day TEXT PRIMARY KEY,
                visits INTEGER NOT NULL DEFAULT 0,
                searches INTEGER NOT NULL DEFAULT 0,
                plays INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_totals (
                key TEXT PRIMARY KEY,
                val INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_recent_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                vid TEXT NOT NULL,
                kind TEXT NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                device TEXT NOT NULL DEFAULT ''
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_profiles (
                pid TEXT PRIMARY KEY,
                handle TEXT UNIQUE,
                pin_hash TEXT NOT NULL DEFAULT '',
                data_json TEXT NOT NULL DEFAULT '{}',
                updated_at INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_owner_config (
                key TEXT PRIMARY KEY,
                val TEXT NOT NULL DEFAULT ''
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_handoffs (
                token TEXT PRIMARY KEY,
                mode TEXT NOT NULL,
                quality TEXT NOT NULL DEFAULT '',
                url TEXT NOT NULL DEFAULT '',
                title TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}',
                created_at INTEGER NOT NULL,
                expires_at INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_feedback (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                kind TEXT NOT NULL DEFAULT 'feedback',
                message TEXT NOT NULL,
                contact TEXT NOT NULL DEFAULT '',
                source TEXT NOT NULL DEFAULT 'web',
                sender_name TEXT NOT NULL DEFAULT '',
                sender_id TEXT NOT NULL DEFAULT '',
                device TEXT NOT NULL DEFAULT '',
                meta_json TEXT NOT NULL DEFAULT '{}',
                status TEXT NOT NULL DEFAULT 'open'
            )
            """
        )
    _WEB_DB_CONN = conn
    return conn


def _detect_device_label(ua: str, hint: str = "") -> str:
    if hint and len(hint) <= 24:
        return re.sub(r"[^A-Za-z0-9 _.-]+", "", hint).strip() or "Web"
    u = str(ua or "").lower()
    if "iphone" in u or "ipad" in u:
        return "iOS"
    if "android" in u:
        return "Android"
    if "windows" in u:
        return "Windows"
    if "mac os" in u or "macintosh" in u:
        return "macOS"
    if "linux" in u:
        return "Linux"
    return "Web"


def _set_profile_cookie(resp: web.StreamResponse, pid: str, request: web.Request):
    if not pid or not _PID_RE.match(pid):
        return
    is_https = (
        request.scheme == "https"
        or request.headers.get("X-Forwarded-Proto", "").lower() == "https"
        or "https://" in request.headers.get("Origin", "").lower()
    )
    resp.set_cookie(
        _PROFILE_COOKIE,
        pid,
        max_age=_PROFILE_COOKIE_MAX_AGE,
        path="/",
        httponly=True,
        samesite="Lax",
        secure=is_https,
    )


def _resolve_pid_from_request(request: web.Request, body: dict) -> str:
    body_pid = str((body or {}).get("pid") or (body or {}).get("vid") or "").strip()
    cookie_pid = str(request.cookies.get(_PROFILE_COOKIE) or "").strip()
    if body_pid and _PID_RE.match(body_pid):
        return body_pid
    if cookie_pid and _PID_RE.match(cookie_pid):
        return cookie_pid
    return ""


def _hash_pin(pin: str, salt: str = "") -> str:
    if not salt:
        salt = secrets.token_hex(8)
    digest = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), salt.encode("utf-8"), 60_000).hex()
    return f"{salt}${digest}"


def _verify_pin(pin: str, stored: str) -> bool:
    if not stored or "$" not in stored:
        return False
    salt, expected = stored.split("$", 1)
    calc = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), salt.encode("utf-8"), 60_000).hex()
    return hmac.compare_digest(calc, expected)


def _extract_bot_auth_config():
    bot_token = ""
    owner_ids = set()

    def _collect_ids(val):
        if val is None:
            return
        if isinstance(val, int) and val > 0:
            owner_ids.add(val)
        elif isinstance(val, (list, tuple, set)):
            for x in val:
                _collect_ids(x)
        elif isinstance(val, str):
            for part in re.split(r"[\s,;]+", val.strip()):
                if part.isdigit():
                    owner_ids.add(int(part))

    for mod_name in ("__main__", "bot", "config"):
        mod = sys.modules.get(mod_name)
        if not mod:
            continue
        if not bot_token:
            for attr in ("BOT_TOKEN", "TELEGRAM_BOT_TOKEN", "TOKEN", "API_TOKEN"):
                v = getattr(mod, attr, None)
                if isinstance(v, str) and ":" in v and len(v) > 20:
                    bot_token = v.strip()
                    break
        for attr in ("OWNER_ID", "ADMIN_ID", "OWNER_IDS", "ADMIN_IDS", "ADMINS"):
            _collect_ids(getattr(mod, attr, None))

    if not bot_token:
        for env_k in ("BOT_TOKEN", "TELEGRAM_BOT_TOKEN", "TOKEN", "API_TOKEN"):
            v = os.environ.get(env_k, "").strip()
            if ":" in v and len(v) > 20:
                bot_token = v
                break
    for env_k in ("OWNER_ID", "ADMIN_ID", "OWNER_IDS", "ADMIN_IDS"):
        _collect_ids(os.environ.get(env_k))

    return bot_token, owner_ids


def _verify_owner_request(request: web.Request):
    init_data = str(request.headers.get("X-Telegram-Init-Data") or "").strip()
    if not init_data:
        return False, "Missing Telegram auth"

    bot_token, owner_ids = _extract_bot_auth_config()
    if not bot_token:
        return False, "Bot token not configured"
    if not owner_ids:
        return False, "Owner ID not configured"

    try:
        pairs = dict(parse_qsl(init_data, keep_blank_values=True))
    except Exception:
        return False, "Invalid initData"

    recv_hash = pairs.pop("hash", "")
    if not recv_hash:
        return False, "Missing hash"

    data_check_string = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
    secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
    calc_hash = hmac.new(secret_key, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(calc_hash, recv_hash):
        return False, "Auth signature mismatch"

    try:
        auth_date = int(pairs.get("auth_date") or 0)
    except ValueError:
        auth_date = 0
    if auth_date and abs(int(time.time()) - auth_date) > 7 * 86400:
        return False, "Session expired"

    try:
        user_obj = json.loads(pairs.get("user") or "{}")
        uid = int(user_obj.get("id") or 0)
    except Exception:
        return False, "Invalid user payload"

    if uid not in owner_ids:
        return False, "Owner access only"
    return True, uid


def _record_web_event_sync(vid: str, event: str, detail: str, device: str):
    now = int(time.time())
    day = _mmt_today_str(now)
    col_map = {"visit": "visits", "search": "searches", "play": "plays"}
    col = col_map.get(event, "visits")
    clean_detail = re.sub(r"[\r\n\t]+", " ", str(detail or "")).strip()[:96]
    clean_dev = str(device or "Web")[:24]

    with _DB_LOCK:
        conn = _get_web_db()
        with conn:
            conn.execute(
                """
                INSERT INTO web_visitors (vid, first_seen, last_seen, visits, searches, plays, device)
                VALUES (?, ?, ?, 0, 0, 0, ?)
                ON CONFLICT(vid) DO UPDATE SET
                    last_seen = excluded.last_seen,
                    device = CASE WHEN excluded.device != '' THEN excluded.device ELSE web_visitors.device END
                """,
                (vid, now, now, clean_dev),
            )
            conn.execute(
                f"UPDATE web_visitors SET {col} = {col} + 1 WHERE vid = ?",
                (vid,),
            )
            conn.execute(
                "INSERT OR IGNORE INTO web_daily_visitors (day, vid) VALUES (?, ?)",
                (day, vid),
            )
            conn.execute(
                f"""
                INSERT INTO web_daily_stats (day, {col}) VALUES (?, 1)
                ON CONFLICT(day) DO UPDATE SET {col} = {col} + 1
                """,
                (day,),
            )
            conn.execute(
                """
                INSERT INTO web_totals (key, val) VALUES (?, 1)
                ON CONFLICT(key) DO UPDATE SET val = val + 1
                """,
                (col,),
            )
            conn.execute(
                "INSERT INTO web_recent_events (ts, vid, kind, detail, device) VALUES (?, ?, ?, ?, ?)",
                (now, vid, event, clean_detail, clean_dev),
            )
            # Prune recent events table to keep last 250 entries
            conn.execute(
                """
                DELETE FROM web_recent_events
                WHERE id NOT IN (SELECT id FROM web_recent_events ORDER BY id DESC LIMIT 250)
                """
            )


def _fetch_web_stats_sync() -> dict:
    today = _mmt_today_str()
    with _DB_LOCK:
        conn = _get_web_db()
        total_visitors = int(conn.execute("SELECT COUNT(*) FROM web_visitors").fetchone()[0])
        today_visitors = int(
            conn.execute("SELECT COUNT(*) FROM web_daily_visitors WHERE day = ?", (today,)).fetchone()[0]
        )
        totals_rows = conn.execute("SELECT key, val FROM web_totals").fetchall()
        totals = {r["key"]: int(r["val"]) for r in totals_rows}

        today_row = conn.execute(
            "SELECT visits, searches, plays FROM web_daily_stats WHERE day = ?", (today,)
        ).fetchone()
        today_visits = int(today_row["visits"]) if today_row else 0
        today_searches = int(today_row["searches"]) if today_row else 0
        today_plays = int(today_row["plays"]) if today_row else 0

        cloud_profiles = int(
            conn.execute("SELECT COUNT(*) FROM web_profiles WHERE LENGTH(data_json) > 4").fetchone()[0]
        )
        linked_accounts = int(
            conn.execute("SELECT COUNT(*) FROM web_profiles WHERE handle IS NOT NULL AND handle != ''").fetchone()[0]
        )

        # Last 7 days daily breakdown (MMT)
        now_dt = datetime.now(_MMT_TZ)
        daily_7d = []
        for delta in range(7):
            d_str = (now_dt - timedelta(days=delta)).strftime("%Y-%m-%d")
            d_vis = int(
                conn.execute("SELECT COUNT(*) FROM web_daily_visitors WHERE day = ?", (d_str,)).fetchone()[0]
            )
            d_row = conn.execute(
                "SELECT visits, searches, plays FROM web_daily_stats WHERE day = ?", (d_str,)
            ).fetchone()
            daily_7d.append(
                {
                    "day": d_str,
                    "visitors": d_vis,
                    "visits": int(d_row["visits"]) if d_row else 0,
                    "searches": int(d_row["searches"]) if d_row else 0,
                    "plays": int(d_row["plays"]) if d_row else 0,
                }
            )

        ev_rows = conn.execute(
            """
            SELECT e.ts, e.vid, e.kind, e.detail, e.device, COALESCE(p.handle, '') AS handle
            FROM web_recent_events e
            LEFT JOIN web_profiles p ON p.pid = e.vid
            ORDER BY e.id DESC
            LIMIT 40
            """
        ).fetchall()
        recent_activity = [
            {
                "ts": int(r["ts"]),
                "vid": str(r["vid"])[-6:],
                "handle": str(r["handle"] or "").strip(),
                "kind": r["kind"],
                "detail": r["detail"],
                "device": r["device"],
            }
            for r in ev_rows
        ]

    return {
        "ok": True,
        "today": today,
        "total_visitors": total_visitors,
        "today_visitors": today_visitors,
        "total_visits": totals.get("visits", 0),
        "today_visits": today_visits,
        "total_searches": totals.get("searches", 0),
        "today_searches": today_searches,
        "total_plays": totals.get("plays", 0),
        "today_plays": today_plays,
        "cloud_profiles": cloud_profiles,
        "linked_accounts": linked_accounts,
        "daily_7d": daily_7d,
        "recent_activity": recent_activity,
    }


async def handle_public_web_track(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:
        body = {}

    event = str((body or {}).get("event") or "visit").strip().lower()
    if event not in ("visit", "search", "play"):
        event = "visit"
    detail = str((body or {}).get("detail") or "").strip()[:96]
    device = _detect_device_label(request.headers.get("User-Agent", ""), str((body or {}).get("device") or ""))

    vid = _resolve_pid_from_request(request, body)
    if not vid:
        vid = "w_" + secrets.token_urlsafe(12)

    loop = asyncio.get_running_loop()
    try:
        await loop.run_in_executor(None, _record_web_event_sync, vid, event, detail, device)
    except Exception:
        pass

    resp = web.json_response({"ok": True, "vid": vid}, headers={"Cache-Control": "no-store"})
    _set_profile_cookie(resp, vid, request)
    return resp


async def handle_owner_web_stats(request: web.Request) -> web.Response:
    ok, info, _ = _verify_owner_any(request)
    if not ok:
        return web.json_response({"ok": False, "error": str(info)}, status=403, headers={"Cache-Control": "no-store"})

    loop = asyncio.get_running_loop()
    try:
        data = await loop.run_in_executor(None, _fetch_web_stats_sync)
        return web.json_response(data, headers={"Cache-Control": "no-store"})
    except Exception as exc:
        return web.json_response(
            {"ok": False, "error": f"Web stats error: {str(exc)[:100]}"},
            status=500,
            headers={"Cache-Control": "no-store"},
        )


def _sanitize_profile_data(raw) -> dict:
    if not isinstance(raw, dict):
        return {}
    clean = {
        "favorites": raw.get("favorites") if isinstance(raw.get("favorites"), list) else [],
        "folders": raw.get("folders") if isinstance(raw.get("folders"), list) else [],
        "recent_searches": raw.get("recent_searches") if isinstance(raw.get("recent_searches"), list) else [],
        "recent_links": raw.get("recent_links") if isinstance(raw.get("recent_links"), list) else [],
        "theme": "light" if raw.get("theme") == "light" else "dark",
    }
    clean["favorites"] = clean["favorites"][:100]
    clean["folders"] = clean["folders"][:30]
    clean["recent_searches"] = clean["recent_searches"][:10]
    clean["recent_links"] = clean["recent_links"][:8]
    return clean


def _profile_load_sync(pid: str):
    if not pid:
        return None
    with _DB_LOCK:
        conn = _get_web_db()
        row = conn.execute(
            "SELECT pid, handle, data_json, updated_at FROM web_profiles WHERE pid = ?",
            (pid,),
        ).fetchone()
    if not row:
        return None
    try:
        data = json.loads(row["data_json"] or "{}")
    except Exception:
        data = {}
    return {
        "pid": row["pid"],
        "handle": row["handle"] or "",
        "data": data,
        "updated_at": int(row["updated_at"] or 0),
    }


def _lookup_profile_handle_sync(pid: str) -> str:
    if not pid:
        return ""
    with _DB_LOCK:
        conn = _get_web_db()
        row = conn.execute(
            "SELECT handle FROM web_profiles WHERE pid = ?",
            (pid,),
        ).fetchone()
    return str(row["handle"] or "").strip() if row else ""


def _profile_save_sync(pid: str, data: dict) -> int:
    now = int(time.time())
    d_json = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    if len(d_json.encode("utf-8")) > _MAX_PROFILE_JSON_BYTES:
        raise ValueError("Profile size limit exceeded")
    with _DB_LOCK:
        conn = _get_web_db()
        with conn:
            conn.execute(
                """
                INSERT INTO web_profiles (pid, handle, pin_hash, data_json, updated_at, created_at)
                VALUES (?, NULL, '', ?, ?, ?)
                ON CONFLICT(pid) DO UPDATE SET
                    data_json = excluded.data_json,
                    updated_at = excluded.updated_at
                """,
                (pid, d_json, now, now),
            )
    return now


def _profile_account_sync(pid: str, handle: str, pin: str, local_data: dict) -> dict:
    now = int(time.time())
    with _DB_LOCK:
        conn = _get_web_db()
        existing = conn.execute(
            "SELECT pid, handle, pin_hash, data_json, updated_at FROM web_profiles WHERE handle = ?",
            (handle,),
        ).fetchone()
        if existing:
            if not _verify_pin(pin, existing["pin_hash"]):
                return {"ok": False, "status": 401, "error": "ဒီ Cloud ID ရှိပြီးသားဖြစ်ပြီး PIN မမှန်ပါ — PIN ပြန်စစ်ပါ သို့မဟုတ် တခြားနာမည်ရွေးပါ"}
            try:
                data = json.loads(existing["data_json"] or "{}")
            except Exception:
                data = {}
            return {
                "ok": True,
                "mode": "restored",
                "pid": existing["pid"],
                "handle": existing["handle"],
                "data": data,
                "updated_at": int(existing["updated_at"] or 0),
            }

        # Create / link new Cloud ID to this pid (preserving current local_data)
        target_pid = pid if (pid and _PID_RE.match(pid)) else ("w_" + secrets.token_urlsafe(12))
        d_json = json.dumps(local_data, ensure_ascii=False, separators=(",", ":"))
        if len(d_json.encode("utf-8")) > _MAX_PROFILE_JSON_BYTES:
            return {"ok": False, "status": 413, "error": "Data size limit exceeded"}
        pin_h = _hash_pin(pin)
        with conn:
            # If target_pid already had a different handle, create a fresh pid for the new account
            cur = conn.execute("SELECT handle FROM web_profiles WHERE pid = ?", (target_pid,)).fetchone()
            if cur and cur["handle"] and cur["handle"] != handle:
                target_pid = "w_" + secrets.token_urlsafe(12)
            conn.execute(
                """
                INSERT INTO web_profiles (pid, handle, pin_hash, data_json, updated_at, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(pid) DO UPDATE SET
                    handle = excluded.handle,
                    pin_hash = excluded.pin_hash,
                    data_json = excluded.data_json,
                    updated_at = excluded.updated_at
                """,
                (target_pid, handle, pin_h, d_json, now, now),
            )
        return {
            "ok": True,
            "mode": "created",
            "pid": target_pid,
            "handle": handle,
            "data": local_data,
            "updated_at": now,
        }


async def handle_public_profile_load(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:
        body = {}

    cookie_pid = str(request.cookies.get(_PROFILE_COOKIE) or "").strip()
    body_pid = str((body or {}).get("pid") or "").strip()

    # Try body_pid first, then cookie_pid
    candidates = []
    if body_pid and _PID_RE.match(body_pid):
        candidates.append(body_pid)
    if cookie_pid and _PID_RE.match(cookie_pid) and cookie_pid not in candidates:
        candidates.append(cookie_pid)

    loop = asyncio.get_running_loop()
    found = None
    for cand in candidates:
        res = await loop.run_in_executor(None, _profile_load_sync, cand)
        if res is not None:
            found = res
            break

    if found:
        resp = web.json_response(
            {
                "ok": True,
                "pid": found["pid"],
                "handle": found["handle"],
                "has_account": bool(found["handle"]),
                "data": found["data"],
                "updated_at": found["updated_at"],
            },
            headers={"Cache-Control": "no-store"},
        )
        _set_profile_cookie(resp, found["pid"], request)
        return resp

    new_pid = candidates[0] if candidates else ("w_" + secrets.token_urlsafe(12))
    resp = web.json_response(
        {
            "ok": True,
            "pid": new_pid,
            "handle": "",
            "has_account": False,
            "data": None,
            "updated_at": 0,
        },
        headers={"Cache-Control": "no-store"},
    )
    _set_profile_cookie(resp, new_pid, request)
    return resp


async def handle_public_profile_save(request: web.Request) -> web.Response:
    if not _check_rate_limit(_get_client_ip(request)):
        return web.json_response({"ok": False, "error": "Rate limit"}, status=429)

    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    pid = _resolve_pid_from_request(request, body)
    if not pid:
        pid = "w_" + secrets.token_urlsafe(12)

    clean_data = _sanitize_profile_data((body or {}).get("data"))
    loop = asyncio.get_running_loop()
    try:
        updated_at = await loop.run_in_executor(None, _profile_save_sync, pid, clean_data)
    except ValueError as ve:
        return web.json_response({"ok": False, "error": str(ve)}, status=413)
    except Exception as exc:
        return web.json_response({"ok": False, "error": f"Save error: {str(exc)[:100]}"}, status=500)

    resp = web.json_response(
        {"ok": True, "pid": pid, "updated_at": updated_at},
        headers={"Cache-Control": "no-store"},
    )
    _set_profile_cookie(resp, pid, request)
    return resp


async def handle_public_profile_account(request: web.Request) -> web.Response:
    if not _check_rate_limit(_get_client_ip(request)):
        return web.json_response({"ok": False, "error": "ခဏစောင့်ပြီးမှ ပြန်စမ်းပါ"}, status=429)

    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    raw_handle = str((body or {}).get("handle") or "").strip().lower().lstrip("@")
    pin = str((body or {}).get("pin") or "").strip()

    if not _HANDLE_RE.match(raw_handle):
        return web.json_response(
            {"ok": False, "error": "Cloud ID ကို အင်္ဂလိပ်စာလုံး/ဂဏန်း ၃–၂၄ လုံး (ဥပမာ — yemin01) ရိုက်ထည့်ပါ"},
            status=400,
        )
    if len(pin) < 4 or len(pin) > 20:
        return web.json_response(
            {"ok": False, "error": "PIN / Password ကို အနည်းဆုံး ၄ လုံး ရိုက်ထည့်ပါ"},
            status=400,
        )

    pid = _resolve_pid_from_request(request, body)
    local_data = _sanitize_profile_data((body or {}).get("data"))

    loop = asyncio.get_running_loop()
    res = await loop.run_in_executor(None, _profile_account_sync, pid, raw_handle, pin, local_data)
    if not res.get("ok"):
        return web.json_response(
            {"ok": False, "error": res.get("error", "Account error")},
            status=int(res.get("status") or 400),
            headers={"Cache-Control": "no-store"},
        )

    resp = web.json_response(
        {
            "ok": True,
            "mode": res["mode"],
            "pid": res["pid"],
            "handle": res["handle"],
            "data": res["data"],
            "updated_at": res["updated_at"],
        },
        headers={"Cache-Control": "no-store"},
    )
    _set_profile_cookie(resp, res["pid"], request)
    return resp


# ============================================================
# 9) SECURE WEBSITE OWNER AUTH + INTERNAL TG DASHBOARD BRIDGE
#    - Web Owner PIN can ONLY be set/changed from Telegram Owner Dashboard
#    - Brute-force locked (5 fails / 15 min per IP)
#    - Signed 30-day HttpOnly cookie + X-Owner-Session header with session versioning
# ============================================================
_OWNER_SESS_COOKIE = "mmvs_owner_sess"
_OWNER_SESS_TTL_SEC = 30 * 86400
_OWNER_LOGIN_FAILS = defaultdict(list)


def _owner_cfg_get(key: str, default: str = "") -> str:
    with _DB_LOCK:
        conn = _get_web_db()
        row = conn.execute("SELECT val FROM web_owner_config WHERE key = ?", (key,)).fetchone()
    return str(row["val"]) if row and row["val"] is not None else default


def _owner_cfg_set(key: str, val: str):
    with _DB_LOCK:
        conn = _get_web_db()
        with conn:
            conn.execute(
                """
                INSERT INTO web_owner_config (key, val) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET val = excluded.val
                """,
                (key, str(val)),
            )


def _get_owner_session_secret() -> bytes:
    salt = _owner_cfg_get("session_secret", "")
    if not salt:
        salt = secrets.token_hex(32)
        _owner_cfg_set("session_secret", salt)
    bot_token, _ = _extract_bot_auth_config()
    material = f"mmvs-owner-sess|{salt}|{bot_token}".encode("utf-8")
    return hashlib.sha256(material).digest()


def _get_owner_session_ver() -> int:
    try:
        return max(1, int(_owner_cfg_get("session_ver", "1") or "1"))
    except ValueError:
        return 1


def _bump_owner_session_ver() -> int:
    nxt = _get_owner_session_ver() + 1
    _owner_cfg_set("session_ver", str(nxt))
    return nxt


def _sign_owner_session_token(owner_uid: int) -> str:
    now = int(time.time())
    ver = _get_owner_session_ver()
    nonce = secrets.token_urlsafe(8)
    payload = f"{int(owner_uid)}.{now}.{ver}.{nonce}"
    sig = hmac.new(_get_owner_session_secret(), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    return f"{payload}.{sig}"


def _verify_owner_session_token(token: str):
    tok = str(token or "").strip()
    if not tok or len(tok) > 160:
        return False, "Missing owner session"
    parts = tok.split(".")
    if len(parts) != 5:
        return False, "Malformed owner session"
    uid_s, ts_s, ver_s, nonce, recv_sig = parts
    try:
        uid = int(uid_s)
        issued = int(ts_s)
        ver = int(ver_s)
    except ValueError:
        return False, "Invalid owner session"
    if not _owner_cfg_get("pin_hash", ""):
        return False, "Web owner login disabled"
    if ver != _get_owner_session_ver():
        return False, "Session revoked"
    now = int(time.time())
    if issued <= 0 or now - issued > _OWNER_SESS_TTL_SEC or issued > now + 300:
        return False, "Session expired"
    payload = f"{uid_s}.{ts_s}.{ver_s}.{nonce}"
    calc_sig = hmac.new(_get_owner_session_secret(), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(calc_sig, recv_sig):
        return False, "Invalid session signature"
    _, owner_ids = _extract_bot_auth_config()
    if owner_ids and uid not in owner_ids:
        return False, "Owner mismatch"
    return True, uid


def _verify_owner_any(request: web.Request):
    ok_tg, info_tg = _verify_owner_request(request)
    if ok_tg:
        return True, info_tg, "telegram"
    hdr_tok = str(request.headers.get("X-Owner-Session") or "").strip()
    ck_tok = str(request.cookies.get(_OWNER_SESS_COOKIE) or "").strip()
    for cand in (hdr_tok, ck_tok):
        if cand:
            ok_w, info_w = _verify_owner_session_token(cand)
            if ok_w:
                return True, info_w, "web"
    return False, info_tg if request.headers.get("X-Telegram-Init-Data") else "Owner login required", ""


def _set_owner_session_cookie(resp: web.StreamResponse, token: str, request: web.Request):
    is_https = (
        request.scheme == "https"
        or request.headers.get("X-Forwarded-Proto", "").lower() == "https"
        or "https://" in request.headers.get("Origin", "").lower()
    )
    resp.set_cookie(
        _OWNER_SESS_COOKIE,
        token,
        max_age=_OWNER_SESS_TTL_SEC,
        path="/",
        httponly=True,
        samesite="Lax",
        secure=is_https,
    )


def _clear_owner_session_cookie(resp: web.StreamResponse, request: web.Request):
    is_https = (
        request.scheme == "https"
        or request.headers.get("X-Forwarded-Proto", "").lower() == "https"
        or "https://" in request.headers.get("Origin", "").lower()
    )
    resp.set_cookie(
        _OWNER_SESS_COOKIE,
        "",
        max_age=0,
        path="/",
        httponly=True,
        samesite="Lax",
        secure=is_https,
    )


def _check_owner_login_lockout(ip: str) -> bool:
    now = time.time()
    recent = [t for t in _OWNER_LOGIN_FAILS[ip] if now - t < 900.0]
    _OWNER_LOGIN_FAILS[ip] = recent
    return len(recent) < 5


def _record_owner_login_fail(ip: str):
    _OWNER_LOGIN_FAILS[ip].append(time.time())


def _make_internal_owner_init_data(bot_token: str, owner_uid: int) -> str:
    pairs = {
        "auth_date": str(int(time.time())),
        "query_id": "MMVS_INTERNAL_OWNER",
        "user": json.dumps({"id": int(owner_uid), "first_name": "Owner", "username": "owner"}, separators=(",", ":")),
    }
    dcs = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
    secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
    pairs["hash"] = hmac.new(secret_key, dcs.encode("utf-8"), hashlib.sha256).hexdigest()
    return urlencode(pairs)


_DETECTED_LOCAL_PORT = 0


def _get_local_server_port(request: web.Request = None) -> int:
    global _DETECTED_LOCAL_PORT
    if request is not None:
        try:
            sockname = request.transport.get_extra_info("sockname") if request.transport else None
            if isinstance(sockname, (tuple, list)) and len(sockname) >= 2 and int(sockname[1]) > 0:
                _DETECTED_LOCAL_PORT = int(sockname[1])
                return _DETECTED_LOCAL_PORT
        except Exception:
            pass
    if _DETECTED_LOCAL_PORT > 0:
        return _DETECTED_LOCAL_PORT
    try:
        if not os.environ.get("RENDER_EXTERNAL_URL") and os.getenv("WEBAPP_PORT"):
            return int(os.environ["WEBAPP_PORT"])
        return int(os.environ.get("PORT") or 8080)
    except ValueError:
        return 8080


async def handle_owner_web_pin(request: web.Request) -> web.Response:
    ok_tg, info_tg = _verify_owner_request(request)
    if not ok_tg:
        # Allow web owner ONLY to check status or revoke all sessions
        ok_any, _, via = _verify_owner_any(request)
        if not ok_any:
            return web.json_response(
                {"ok": False, "error": "Telegram Owner Dashboard ကနေပဲ PIN သတ်မှတ်နိုင်ပါတယ်"},
                status=403,
                headers={"Cache-Control": "no-store"},
            )
        try:
            body = await request.json()
        except Exception:
            body = {}
        act = str((body or {}).get("action") or "status").strip().lower()
        if act == "status":
            return web.json_response(
                {"ok": True, "pin_configured": bool(_owner_cfg_get("pin_hash", "")), "via": via},
                headers={"Cache-Control": "no-store"},
            )
        if act == "revoke":
            _bump_owner_session_ver()
            resp = web.json_response({"ok": True, "revoked": True}, headers={"Cache-Control": "no-store"})
            _clear_owner_session_cookie(resp, request)
            return resp
        return web.json_response(
            {"ok": False, "error": "PIN အသစ်ပြောင်းဖို့ Telegram Owner Dashboard မှ ပြင်ပေးပါ"},
            status=403,
            headers={"Cache-Control": "no-store"},
        )

    try:
        body = await request.json()
    except Exception:
        body = {}

    action = str((body or {}).get("action") or "status").strip().lower()
    if action == "status":
        return web.json_response(
            {"ok": True, "pin_configured": bool(_owner_cfg_get("pin_hash", ""))},
            headers={"Cache-Control": "no-store"},
        )

    if action == "disable":
        _owner_cfg_set("pin_hash", "")
        _bump_owner_session_ver()
        return web.json_response(
            {"ok": True, "pin_configured": False, "message": "Website Owner Login ကို ပိတ်လိုက်ပါပြီ"},
            headers={"Cache-Control": "no-store"},
        )

    if action == "revoke":
        _bump_owner_session_ver()
        return web.json_response(
            {"ok": True, "pin_configured": bool(_owner_cfg_get("pin_hash", "")), "revoked": True},
            headers={"Cache-Control": "no-store"},
        )

    if action == "set":
        pin = str((body or {}).get("pin") or "").strip()
        if len(pin) < 4 or len(pin) > 32:
            return web.json_response(
                {"ok": False, "error": "Web Owner PIN ကို အနည်းဆုံး ၄ လုံး (အများဆုံး ၃၂ လုံး) ရိုက်ထည့်ပါ"},
                status=400,
                headers={"Cache-Control": "no-store"},
            )
        salt = secrets.token_hex(12)
        digest = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), salt.encode("utf-8"), 100_000).hex()
        _owner_cfg_set("pin_hash", f"{salt}${digest}")
        _bump_owner_session_ver()
        return web.json_response(
            {"ok": True, "pin_configured": True, "message": "Website Owner PIN သိမ်းပြီးပါပြီ"},
            headers={"Cache-Control": "no-store"},
        )

    return web.json_response({"ok": False, "error": "Unknown action"}, status=400)


def _verify_owner_pin_hash(pin: str, stored: str) -> bool:
    if not stored or "$" not in stored:
        return False
    salt, expected = stored.split("$", 1)
    calc = hashlib.pbkdf2_hmac("sha256", pin.encode("utf-8"), salt.encode("utf-8"), 100_000).hex()
    return hmac.compare_digest(calc, expected)


async def handle_owner_web_login(request: web.Request) -> web.Response:
    ip = _get_client_ip(request)
    if not _check_owner_login_lockout(ip):
        return web.json_response(
            {"ok": False, "error": "PIN မှားများနေလို့ ၁၅ မိနစ် စောင့်ပြီးမှ ပြန်စမ်းပါ"},
            status=429,
            headers={"Cache-Control": "no-store"},
        )

    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    stored_hash = _owner_cfg_get("pin_hash", "")
    if not stored_hash:
        return web.json_response(
            {"ok": False, "error": "Telegram Mini App -> Owner Dashboard မှာ Web PIN အရင်သတ်မှတ်ပေးပါ"},
            status=403,
            headers={"Cache-Control": "no-store"},
        )

    pin = str((body or {}).get("pin") or "").strip()
    if not pin or not _verify_owner_pin_hash(pin, stored_hash):
        _record_owner_login_fail(ip)
        return web.json_response(
            {"ok": False, "error": "Owner PIN မမှန်ပါ"},
            status=401,
            headers={"Cache-Control": "no-store"},
        )

    _, owner_ids = _extract_bot_auth_config()
    owner_uid = min(owner_ids) if owner_ids else 1
    _OWNER_LOGIN_FAILS.pop(ip, None)
    token = _sign_owner_session_token(owner_uid)

    resp = web.json_response(
        {"ok": True, "is_owner": True, "owner_token": token},
        headers={"Cache-Control": "no-store"},
    )
    _set_owner_session_cookie(resp, token, request)
    return resp


async def handle_owner_web_session(request: web.Request) -> web.Response:
    ok, _, via = _verify_owner_any(request)
    return web.json_response(
        {
            "ok": True,
            "is_owner": bool(ok),
            "via": via if ok else "",
            "pin_configured": bool(_owner_cfg_get("pin_hash", "")),
        },
        headers={"Cache-Control": "no-store"},
    )


async def handle_owner_web_logout(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:
        body = {}
    if (body or {}).get("all_devices"):
        ok, _, _ = _verify_owner_any(request)
        if ok:
            _bump_owner_session_ver()
    resp = web.json_response({"ok": True}, headers={"Cache-Control": "no-store"})
    _clear_owner_session_cookie(resp, request)
    return resp


async def handle_owner_web_dashboard(request: web.Request) -> web.Response:
    ok, uid, via = _verify_owner_any(request)
    if not ok:
        return web.json_response(
            {"ok": False, "error": "Owner login required"},
            status=403,
            headers={"Cache-Control": "no-store"},
        )

    bot_token, owner_ids = _extract_bot_auth_config()
    if not bot_token or not owner_ids:
        return web.json_response(
            {"ok": False, "error": "Bot config unavailable"},
            status=500,
            headers={"Cache-Control": "no-store"},
        )

    target_uid = uid if (isinstance(uid, int) and uid in owner_ids) else min(owner_ids)
    internal_init = _make_internal_owner_init_data(bot_token, target_uid)
    local_port = _get_local_server_port(request)
    local_url = f"http://127.0.0.1:{local_port}/api/owner/dashboard"

    session = await _get_http_session()
    try:
        async with session.post(
            local_url,
            json={},
            headers={
                "Content-Type": "application/json",
                "X-Telegram-Init-Data": internal_init,
            },
            timeout=ClientTimeout(total=10),
        ) as up:
            raw_text = await up.text()
            try:
                data = json.loads(raw_text)
            except Exception:
                data = {"ok": False, "error": f"Upstream HTTP {up.status}"}
            return web.json_response(data, status=up.status, headers={"Cache-Control": "no-store"})
    except Exception as exc:
        return web.json_response(
            {"ok": False, "error": f"TG dashboard bridge error: {str(exc)[:100]}"},
            status=502,
            headers={"Cache-Control": "no-store"},
        )


# ============================================================
# 10) ONE-CLICK WEBSITE -> TELEGRAM BOT DIRECT HANDOFF
#     Eliminates Copy/Paste: Website creates wh_<token> deep link,
#     Telegram /start wh_<token> executes exact download/action directly.
# ============================================================
_HANDOFF_TTL_SEC = 1800  # 30 minutes
_HANDOFF_TOKEN_RE = re.compile(r"^wh_[A-Za-z0-9_-]{8,32}$")
_ALLOWED_HANDOFF_MODES = ("video", "mp3", "photo", "lyrics", "summary", "lyrics_search", "batch")


def _extract_bot_username() -> str:
    for mod_name in ("__main__", "bot", "config"):
        mod = sys.modules.get(mod_name)
        if not mod:
            continue
        for attr in ("BOT_USERNAME", "BOT_USER", "USERNAME"):
            v = getattr(mod, attr, None)
            if isinstance(v, str) and v.strip():
                return v.strip().lstrip("@")
    env_u = str(os.environ.get("BOT_USERNAME") or "").strip().lstrip("@")
    return env_u or "mm_videosaver_bot"


def _create_handoff_sync(mode: str, quality: str, url: str, title: str, extra: dict) -> str:
    now = int(time.time())
    exp = now + _HANDOFF_TTL_SEC
    token = "wh_" + secrets.token_urlsafe(9)
    p_json = json.dumps(extra or {}, ensure_ascii=False, separators=(",", ":"))
    if len(p_json.encode("utf-8")) > 32_768:
        p_json = "{}"
    with _DB_LOCK:
        conn = _get_web_db()
        with conn:
            conn.execute("DELETE FROM web_handoffs WHERE expires_at <= ?", (now,))
            conn.execute(
                """
                INSERT INTO web_handoffs (token, mode, quality, url, title, payload_json, created_at, expires_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (token, mode, quality[:24], url[:1500], title[:200], p_json, now, exp),
            )
    return token


def _load_handoff_sync(token: str):
    if not token or not _HANDOFF_TOKEN_RE.match(token):
        return None
    now = int(time.time())
    with _DB_LOCK:
        conn = _get_web_db()
        row = conn.execute(
            "SELECT token, mode, quality, url, title, payload_json, expires_at FROM web_handoffs WHERE token = ?",
            (token,),
        ).fetchone()
    if not row or int(row["expires_at"] or 0) <= now:
        return None
    try:
        extra = json.loads(row["payload_json"] or "{}")
    except Exception:
        extra = {}
    return {
        "token": row["token"],
        "mode": row["mode"],
        "quality": row["quality"],
        "url": row["url"],
        "title": row["title"],
        "extra": extra if isinstance(extra, dict) else {},
    }


def _make_internal_user_init_data(bot_token: str, tg_user) -> str:
    uid = int(getattr(tg_user, "id", 0) or 0)
    first_name = str(getattr(tg_user, "first_name", "") or "User")[:64]
    last_name = str(getattr(tg_user, "last_name", "") or "")[:64]
    username = str(getattr(tg_user, "username", "") or "")[:64]
    user_payload = {"id": uid, "first_name": first_name}
    if last_name:
        user_payload["last_name"] = last_name
    if username:
        user_payload["username"] = username
    pairs = {
        "auth_date": str(int(time.time())),
        "query_id": "MMVS_WEB_HANDOFF",
        "user": json.dumps(user_payload, ensure_ascii=False, separators=(",", ":")),
    }
    dcs = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
    secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
    pairs["hash"] = hmac.new(secret_key, dcs.encode("utf-8"), hashlib.sha256).hexdigest()
    return urlencode(pairs)


def _handoff_mode_label(mode: str, quality: str) -> str:
    if mode == "video":
        return f"Video {quality or '720'}p"
    if mode == "mp3":
        return "Audio M4A" if (quality == "m4a" or not quality) else f"MP3 {quality}kbps"
    if mode == "photo":
        return "Photo / Thumbnail"
    if mode == "lyrics":
        return "Full Lyrics"
    if mode == "summary":
        return "YouTube Summary (MM)"
    if mode == "lyrics_search":
        return "AI Lyrics Search"
    if mode == "batch":
        return "Playlist Batch"
    return "Download"


def _html_esc_simple(s: str) -> str:
    return (
        str(s or "")
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


async def handle_public_handoff(request: web.Request) -> web.Response:
    _get_local_server_port(request)
    if not _check_rate_limit(_get_client_ip(request)):
        return web.json_response(
            {"ok": False, "error": "ခဏစောင့်ပြီးမှ ပြန်နှိပ်ပေးပါ (Rate limit)"},
            status=429,
            headers={"Cache-Control": "no-store"},
        )

    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    mode = str((body or {}).get("mode") or "mp3").strip().lower()
    if mode not in _ALLOWED_HANDOFF_MODES:
        mode = "mp3"
    quality = str((body or {}).get("quality") or "").strip()[:24]
    url = str((body or {}).get("url") or "").strip()[:1500]
    title = str((body or {}).get("title") or "").strip()[:200]
    payload = str((body or {}).get("payload") or "").strip()[:1500]

    extra = {}
    if payload:
        extra["payload"] = payload
    raw_items = (body or {}).get("items")
    if isinstance(raw_items, list) and raw_items:
        clean_items = []
        for it in raw_items[:20]:
            if isinstance(it, dict) and (it.get("url") or it.get("title")):
                clean_items.append(
                    {
                        "url": str(it.get("url") or "").strip()[:500],
                        "title": str(it.get("title") or "").strip()[:120],
                    }
                )
        if clean_items:
            extra["items"] = clean_items

    if not url and not payload and not title and not extra.get("items"):
        return web.json_response({"ok": False, "error": "Missing target media"}, status=400)

    loop = asyncio.get_running_loop()
    try:
        token = await loop.run_in_executor(None, _create_handoff_sync, mode, quality, url, title, extra)
    except Exception as exc:
        return web.json_response(
            {"ok": False, "error": f"Handoff error: {str(exc)[:100]}"},
            status=500,
            headers={"Cache-Control": "no-store"},
        )

    bot_user = _extract_bot_username()
    deep_link = f"https://t.me/{bot_user}?start={token}"
    return web.json_response(
        {"ok": True, "token": token, "deep_link": deep_link, "bot": bot_user},
        headers={"Cache-Control": "no-store"},
    )


async def _call_local_bot_api(path: str, init_data: str, payload: dict, timeout_sec: float = 15.0) -> dict:
    port = _get_local_server_port(None)
    local_url = f"http://127.0.0.1:{port}{path}"
    session = await _get_http_session()
    try:
        async with session.post(
            local_url,
            json=payload or {},
            headers={
                "Content-Type": "application/json",
                "X-Telegram-Init-Data": init_data,
            },
            timeout=ClientTimeout(total=timeout_sec),
        ) as resp:
            txt = await resp.text()
            try:
                data = json.loads(txt)
            except Exception:
                data = {"ok": False, "error": f"HTTP {resp.status}"}
            return data if isinstance(data, dict) else {"ok": False, "error": "Invalid response"}
    except Exception as exc:
        return {"ok": False, "error": str(exc)[:120]}


async def handle_web_handoff_start(message, start_arg: str) -> bool:
    token = str(start_arg or "").strip()
    if not _HANDOFF_TOKEN_RE.match(token):
        return False

    loop = asyncio.get_running_loop()
    item = await loop.run_in_executor(None, _load_handoff_sync, token)
    bot_user = _extract_bot_username()

    if not item:
        try:
            await message.answer(
                "⏳ <b>ဒီ Website Link က သက်တမ်းကုန်သွားပါပြီ။</b>\n"
                "Website (https://mmvideosaver.online) မှာ ခလုတ်ပြန်နှိပ်ပြီး ဝင်ပေးပါ။",
                parse_mode="HTML",
            )
        except Exception:
            pass
        return True

    bot_token, _ = _extract_bot_auth_config()
    tg_user = getattr(message, "from_user", None)
    if not bot_token or not tg_user:
        return False

    internal_init = _make_internal_user_init_data(bot_token, tg_user)

    # 1) Register user & enforce Force-Sub via /api/me
    me_res = await _call_local_bot_api("/api/me", internal_init, {}, timeout_sec=10.0)
    if me_res.get("code") == "NOT_SUBSCRIBED":
        ch_url = me_res.get("channel_url") or "https://t.me/MelodyScript"
        retry_url = f"https://t.me/{bot_user}?start={token}"
        kb = None
        try:
            from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
            kb = InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="📢 Channel Join ရန်", url=ch_url)],
                    [InlineKeyboardButton(text="✅ Join ပြီးပါပြီ — ဆက်လုပ်မယ်", url=retry_url)],
                ]
            )
        except Exception:
            pass
        await message.answer(
            "🔒 <b>Channel Join ရန် လိုအပ်ပါသည်</b>\n\n"
            "အောက်က Channel ကို အရင် Join ထားပြီး <b>Join ပြီးပါပြီ — ဆက်လုပ်မယ်</b> ခလုတ်ကို ပြန်နှိပ်လိုက်တာနဲ့ ချက်ချင်း ဒေါင်းပေးပါမယ်။",
            parse_mode="HTML",
            reply_markup=kb,
        )
        return True

    mode = item["mode"]
    quality = item["quality"]
    url = (item["url"] or "").strip()
    title = (item["title"] or "").strip()
    extra = item.get("extra") or {}
    payload_txt = str(extra.get("payload") or "").strip()

    # 2) AI By-Lyrics Search Handoff
    if mode == "lyrics_search":
        query = payload_txt or title
        wait_msg = await message.answer(
            f"🔎 <b>သီချင်းစာသားဖြင့် ရှာဖွေနေပါတယ်...</b>\n<i>{_html_esc_simple(query[:120])}</i>",
            parse_mode="HTML",
        )
        sr = await _call_local_bot_api("/api/search", internal_init, {"query": query, "type": "lyrics"}, timeout_sec=20.0)
        items = sr.get("items") if isinstance(sr.get("items"), list) else []
        ident = sr.get("identified") if isinstance(sr.get("identified"), dict) else None
        if not sr.get("ok") or not items:
            try:
                await wait_msg.edit_text(
                    f"❌ <b>ရှာမတွေ့ပါ:</b> {_html_esc_simple(sr.get('error') or 'တခြားစာသားနဲ့ ပြန်ရှာကြည့်ပါ')}",
                    parse_mode="HTML",
                )
            except Exception:
                pass
            return True

        lines = []
        if ident and (ident.get("title") or ident.get("artist")):
            id_line = f"{ident.get('title') or ''}" + (f" — {ident.get('artist')}" if ident.get("artist") else "")
            lines.append(f"✨ <b>Identified:</b> {_html_esc_simple(id_line)}\n")
        lines.append("🎵 <b>ဒေါင်းချင်တဲ့ သီချင်းကို တန်းနှိပ်ရွေးပါ:</b>")

        kb_rows = []
        try:
            from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
            for idx, it in enumerate(items[:5], start=1):
                it_url = str(it.get("url") or "").strip()
                it_title = str(it.get("title") or "Track").strip()
                if not it_url:
                    continue
                t_m4a = await loop.run_in_executor(None, _create_handoff_sync, "mp3", "m4a", it_url, it_title, {})
                t_vid = await loop.run_in_executor(None, _create_handoff_sync, "video", "720", it_url, it_title, {})
                short_t = it_title[:36] + ("…" if len(it_title) > 36 else "")
                lines.append(f"{idx}. {_html_esc_simple(it_title[:75])}")
                kb_rows.append([
                    InlineKeyboardButton(text=f"🎵 {idx}. M4A", url=f"https://t.me/{bot_user}?start={t_m4a}"),
                    InlineKeyboardButton(text=f"🎬 {idx}. 720p", url=f"https://t.me/{bot_user}?start={t_vid}"),
                ])
            kb = InlineKeyboardMarkup(inline_keyboard=kb_rows) if kb_rows else None
        except Exception:
            kb = None

        try:
            await wait_msg.edit_text("\n".join(lines), parse_mode="HTML", reply_markup=kb)
        except Exception:
            await message.answer("\n".join(lines), parse_mode="HTML", reply_markup=kb)
        return True

    # 3) Batch Playlist Handoff (starts #1 immediately + creates 1-tap buttons for the rest)
    if mode == "batch":
        batch_items = extra.get("items") if isinstance(extra.get("items"), list) else []
        if not batch_items and payload_txt:
            batch_items = [{"url": ln.strip(), "title": ln.strip()} for ln in payload_txt.splitlines() if ln.strip().startswith("http")]
        if not batch_items:
            await message.answer("❌ Playlist Link မတွေ့ပါ။")
            return True

        first = batch_items[0]
        dl_res = await _call_local_bot_api(
            "/api/download",
            internal_init,
            {"url": first["url"], "mode": "mp3", "quality": quality or "m4a", "title": first.get("title") or ""},
            timeout_sec=15.0,
        )
        rest = batch_items[1:15]
        kb = None
        if rest:
            try:
                from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
                rows = []
                for idx, it in enumerate(rest, start=2):
                    tk = await loop.run_in_executor(
                        None, _create_handoff_sync, "mp3", quality or "m4a", it["url"], it.get("title") or "", {}
                    )
                    lbl = f"⬇ {idx}. {(it.get('title') or 'Track')[:34]}"
                    rows.append([InlineKeyboardButton(text=lbl, url=f"https://t.me/{bot_user}?start={tk}")])
                kb = InlineKeyboardMarkup(inline_keyboard=rows)
            except Exception:
                pass

        if dl_res.get("ok"):
            msg_txt = f"⚡ <b>Playlist Batch ({len(batch_items)} ပုဒ်)</b>\n1. {_html_esc_simple(first.get('title') or first['url'])} ကို စဒေါင်းနေပါပြီ။"
            if rest:
                msg_txt += "\n\nကျန်တဲ့သီချင်းတွေကို ၁ ပုဒ်ပြီးတာနဲ့ အောက်ကခလုတ်တွေကနေ တန်းနှိပ်ဒေါင်းနိုင်ပါတယ် 👇"
            await message.answer(msg_txt, parse_mode="HTML", reply_markup=kb)
        else:
            await message.answer(
                f"⚠️ {_html_esc_simple(dl_res.get('error') or 'ဒေါင်းမရသေးပါ — ခဏနေ ပြန်နှိပ်ပေးပါ')}",
                parse_mode="HTML",
                reply_markup=kb,
            )
        return True

    # 4) Direct Media Action: video / mp3 / photo / lyrics / summary
    is_http = bool(re.match(r"^https?://\S+$", url, re.I))
    is_apple = bool(re.match(r"^https?://(?:music|itunes)\.apple\.com/", url, re.I))
    if (not is_http) or is_apple:
        q_resolve = payload_txt if (payload_txt and not payload_txt.startswith("http")) else title
        if q_resolve:
            try:
                hits = await asyncio.wait_for(
                    loop.run_in_executor(None, _public_search_sync, q_resolve, "youtube", True),
                    timeout=10.0,
                )
                if hits and hits[0].get("url"):
                    url = hits[0]["url"]
                    if not title:
                        title = hits[0].get("title") or q_resolve
            except Exception:
                pass

    if not re.match(r"^https?://\S+$", url, re.I):
        await message.answer("❌ ဒီသီချင်း Link ကို ရှာမရပါ — Website မှာ ပြန်စမ်းကြည့်ပေးပါ။")
        return True

    label = _handoff_mode_label(mode, quality)
    dl_res = await _call_local_bot_api(
        "/api/download",
        internal_init,
        {"url": url, "mode": mode, "quality": quality, "title": title},
        timeout_sec=15.0,
    )

    if dl_res.get("ok"):
        disp_title = title or url
        await message.answer(
            f"⚡ <b>Website မှ တိုက်ရိုက်ချိတ်ဆက်ပြီးပါပြီ</b>\n"
            f"📌 {_html_esc_simple(disp_title[:120])}\n"
            f"🎯 <b>{_html_esc_simple(label)}</b> — ခဏစောင့်ပေးပါ၊ Chat ထဲ တိုက်ရိုက်ပို့ပေးပါမယ်။",
            parse_mode="HTML",
        )
        return True

    retry_kb = None
    try:
        from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
        retry_kb = InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text="🔄 ပြန်စမ်းမယ်", url=f"https://t.me/{bot_user}?start={token}")]]
        )
    except Exception:
        pass

    err_msg = dl_res.get("error") or "တောင်းဆိုမှု မအောင်မြင်ပါ"
    if dl_res.get("code") == "BUSY":
        await message.answer(
            "⏳ <b>လက်ရှိ ၁ ပုဒ် ဒေါင်းနေဆဲဖြစ်ပါတယ်</b>\nပြီးသွားတာနဲ့ အောက်ကခလုတ်ကို ပြန်နှိပ်လိုက်ရုံပါပဲ။",
            parse_mode="HTML",
            reply_markup=retry_kb,
        )
    else:
        await message.answer(
            f"⚠️ <b>{_html_esc_simple(err_msg)}</b>",
            parse_mode="HTML",
            reply_markup=retry_kb,
        )
    return True


# ============================================================
# 11) FEEDBACK & BUG REPORT SYSTEM (SQLite + Instant TG Alert)
#     - Public submission from Web Mode & Telegram Mini App
#     - Spam protected (max 5 reports / 10 min per IP)
#     - Instant Telegram DM alert to Owner + Owner Dashboard Inbox
# ============================================================
_FEEDBACK_RATE = defaultdict(list)
_ALLOWED_FB_KINDS = ("bug", "feature", "feedback")


def _check_feedback_rate(ip: str) -> bool:
    now = time.time()
    recent = [t for t in _FEEDBACK_RATE[ip] if now - t < 600.0]
    _FEEDBACK_RATE[ip] = recent
    if len(recent) >= 5:
        return False
    recent.append(now)
    return True


def _extract_verified_tg_user(request: web.Request):
    init_data = str(request.headers.get("X-Telegram-Init-Data") or "").strip()
    if not init_data:
        return None
    bot_token, _ = _extract_bot_auth_config()
    if not bot_token:
        return None
    try:
        pairs = dict(parse_qsl(init_data, keep_blank_values=True))
        recv_hash = pairs.pop("hash", "")
        if not recv_hash:
            return None
        dcs = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
        secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
        calc_hash = hmac.new(secret_key, dcs.encode("utf-8"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calc_hash, recv_hash):
            return None
        user_obj = json.loads(pairs.get("user") or "{}")
        uid = int(user_obj.get("id") or 0)
        if uid <= 0:
            return None
        return {
            "id": uid,
            "first_name": str(user_obj.get("first_name") or "").strip()[:64],
            "last_name": str(user_obj.get("last_name") or "").strip()[:64],
            "username": str(user_obj.get("username") or "").strip()[:64],
        }
    except Exception:
        return None


def _insert_feedback_sync(
    kind: str,
    message: str,
    contact: str,
    source: str,
    sender_name: str,
    sender_id: str,
    device: str,
    meta: dict,
) -> dict:
    now = int(time.time())
    m_json = json.dumps(meta or {}, ensure_ascii=False, separators=(",", ":"))[:1024]
    with _DB_LOCK:
        conn = _get_web_db()
        with conn:
            cur = conn.execute(
                """
                INSERT INTO web_feedback
                    (ts, kind, message, contact, source, sender_name, sender_id, device, meta_json, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'open')
                """,
                (now, kind, message, contact, source, sender_name, sender_id, device, m_json),
            )
            row_id = int(cur.lastrowid or 0)
    return {
        "id": row_id,
        "ts": now,
        "kind": kind,
        "message": message,
        "contact": contact,
        "source": source,
        "sender_name": sender_name,
        "sender_id": sender_id,
        "device": device,
        "meta": meta or {},
        "status": "open",
    }


def _list_feedback_sync(limit: int = 60) -> dict:
    with _DB_LOCK:
        conn = _get_web_db()
        open_count = int(
            conn.execute("SELECT COUNT(*) FROM web_feedback WHERE status = 'open'").fetchone()[0]
        )
        total_count = int(conn.execute("SELECT COUNT(*) FROM web_feedback").fetchone()[0])
        rows = conn.execute(
            """
            SELECT id, ts, kind, message, contact, source, sender_name, sender_id, device, meta_json, status
            FROM web_feedback
            ORDER BY CASE WHEN status = 'open' THEN 0 ELSE 1 END, id DESC
            LIMIT ?
            """,
            (max(1, min(100, int(limit))),),
        ).fetchall()

    items = []
    for r in rows:
        try:
            meta = json.loads(r["meta_json"] or "{}")
        except Exception:
            meta = {}
        items.append(
            {
                "id": int(r["id"]),
                "ts": int(r["ts"]),
                "kind": r["kind"],
                "message": r["message"],
                "contact": r["contact"],
                "source": r["source"],
                "sender_name": r["sender_name"],
                "sender_id": r["sender_id"],
                "device": r["device"],
                "meta": meta if isinstance(meta, dict) else {},
                "status": r["status"],
            }
        )
    return {"ok": True, "open_count": open_count, "total_count": total_count, "items": items}


def _update_feedback_sync(fb_id: int, action: str) -> bool:
    with _DB_LOCK:
        conn = _get_web_db()
        with conn:
            if action == "resolve":
                cur = conn.execute("UPDATE web_feedback SET status = 'resolved' WHERE id = ?", (fb_id,))
            elif action == "reopen":
                cur = conn.execute("UPDATE web_feedback SET status = 'open' WHERE id = ?", (fb_id,))
            elif action == "delete":
                cur = conn.execute("DELETE FROM web_feedback WHERE id = ?", (fb_id,))
            else:
                return False
            return cur.rowcount > 0


async def _notify_owner_feedback(entry: dict):
    bot_token, owner_ids = _extract_bot_auth_config()
    if not bot_token or not owner_ids:
        return

    kind = entry.get("kind", "feedback")
    kind_lbl = (
        "🐞 Bug Report" if kind == "bug"
        else ("✨ Feature Request" if kind == "feature" else "💬 Feedback")
    )
    src_lbl = "Telegram Mini App" if entry.get("source") == "telegram" else "Website"
    sender_parts = []
    if entry.get("sender_name"):
        sender_parts.append(entry["sender_name"])
    if entry.get("sender_id"):
        sender_parts.append(f"ID: {entry['sender_id']}")
    if entry.get("device"):
        sender_parts.append(entry["device"])
    sender_line = " · ".join(sender_parts) or "Anonymous"

    lines = [
        f"<b>{kind_lbl}</b> (#{entry.get('id', 0)})",
        f"📍 <b>Source:</b> {_html_esc_simple(src_lbl)}",
        f"👤 <b>From:</b> {_html_esc_simple(sender_line)}",
    ]
    if entry.get("contact"):
        lines.append(f"📩 <b>Contact:</b> {_html_esc_simple(entry['contact'])}")
    meta = entry.get("meta") or {}
    diag_parts = []
    if meta.get("tab"):
        diag_parts.append(f"Tab: {meta['tab']}")
    if meta.get("url"):
        diag_parts.append(f"Link: {str(meta['url'])[:120]}")
    if diag_parts:
        lines.append(f"🧭 <i>{_html_esc_simple(' | '.join(diag_parts))}</i>")
    lines.append("")
    lines.append(_html_esc_simple(entry.get("message", "")[:900]))

    text = "\n".join(lines)
    api_url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    session = await _get_http_session()
    for oid in list(owner_ids)[:3]:
        try:
            async with session.post(
                api_url,
                json={
                    "chat_id": int(oid),
                    "text": text,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
                timeout=ClientTimeout(total=8),
            ) as _:
                pass
        except Exception:
            pass


async def handle_public_feedback(request: web.Request) -> web.Response:
    ip = _get_client_ip(request)
    if not _check_feedback_rate(ip):
        return web.json_response(
            {"ok": False, "error": "ခဏစောင့်ပြီးမှ ထပ်ပို့ပေးပါ (၁၀ မိနစ်အတွင်း အများဆုံး ၅ ကြိမ်)"},
            status=429,
            headers={"Cache-Control": "no-store"},
        )

    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)

    kind = str((body or {}).get("kind") or "feedback").strip().lower()
    if kind not in _ALLOWED_FB_KINDS:
        kind = "feedback"

    message = str((body or {}).get("message") or "").strip()
    if len(message) < 5:
        return web.json_response(
            {"ok": False, "error": "အကြောင်းအရာကို အနည်းဆုံး စာလုံး ၅ လုံး ရေးပေးပါ"},
            status=400,
        )
    message = message[:1200]
    contact = str((body or {}).get("contact") or "").strip()[:64]
    device = _detect_device_label(request.headers.get("User-Agent", ""), str((body or {}).get("device") or ""))

    raw_meta = (body or {}).get("meta")
    meta = {}
    if isinstance(raw_meta, dict):
        if raw_meta.get("tab"):
            meta["tab"] = str(raw_meta["tab"]).strip()[:24]
        if raw_meta.get("url"):
            meta["url"] = str(raw_meta["url"]).strip()[:240]

    tg_user = _extract_verified_tg_user(request)
    if tg_user:
        source = "telegram"
        full_name = f"{tg_user['first_name']} {tg_user['last_name']}".strip() or "Telegram User"
        if tg_user["username"]:
            sender_name = f"{full_name} (@{tg_user['username']})"
            if not contact:
                contact = f"@{tg_user['username']}"
        else:
            sender_name = full_name
        sender_id = str(tg_user["id"])
    else:
        source = "web"
        vid = _resolve_pid_from_request(request, body)
        web_handle = ""
        if vid:
            try:
                web_handle = await asyncio.get_running_loop().run_in_executor(
                    None, _lookup_profile_handle_sync, vid
                )
            except Exception:
                web_handle = ""
        if web_handle:
            sender_name = f"@{web_handle}"
        else:
            sender_name = f"Web #{vid[-6:]}" if vid else "Web Visitor"
        sender_id = vid[-12:] if vid else ""

    loop = asyncio.get_running_loop()
    try:
        entry = await loop.run_in_executor(
            None, _insert_feedback_sync, kind, message, contact, source, sender_name, sender_id, device, meta
        )
    except Exception as exc:
        return web.json_response(
            {"ok": False, "error": f"Save error: {str(exc)[:100]}"},
            status=500,
            headers={"Cache-Control": "no-store"},
        )

    # Fire-and-forget Telegram notification to Owner
    try:
        asyncio.create_task(_notify_owner_feedback(entry))
    except Exception:
        pass

    return web.json_response(
        {"ok": True, "id": entry["id"], "message": "ပေးပို့ပြီးပါပြီ — ကျေးဇူးတင်ပါတယ်"},
        headers={"Cache-Control": "no-store"},
    )


async def handle_owner_feedback(request: web.Request) -> web.Response:
    ok, info, _ = _verify_owner_any(request)
    if not ok:
        return web.json_response(
            {"ok": False, "error": str(info)},
            status=403,
            headers={"Cache-Control": "no-store"},
        )

    try:
        body = await request.json()
    except Exception:
        body = {}

    action = str((body or {}).get("action") or "list").strip().lower()
    loop = asyncio.get_running_loop()

    if action in ("resolve", "reopen", "delete"):
        try:
            fb_id = int((body or {}).get("id") or 0)
        except (TypeError, ValueError):
            fb_id = 0
        if fb_id <= 0:
            return web.json_response({"ok": False, "error": "Invalid report ID"}, status=400)
        updated = await loop.run_in_executor(None, _update_feedback_sync, fb_id, action)
        if not updated:
            return web.json_response({"ok": False, "error": "Report not found"}, status=404)
        res = await loop.run_in_executor(None, _list_feedback_sync, 60)
        return web.json_response(res, headers={"Cache-Control": "no-store"})

    res = await loop.run_in_executor(None, _list_feedback_sync, 60)
    return web.json_response(res, headers={"Cache-Control": "no-store"})


def _route_exists(app: web.Application, method: str, path: str) -> bool:
    for r in app.router.routes():
        res = getattr(r, "resource", None)
        if getattr(res, "canonical", None) == path and getattr(r, "method", "").upper() == method.upper():
            return True
    return False


def register_stream_routes(app: web.Application):
    routes = [
        ("POST", "/api/stream-prepare", handle_stream_prepare),
        ("GET", "/api/stream/{token}", handle_stream_proxy),
        ("POST", "/api/public/search", handle_public_search),
        ("POST", "/api/public/inspect", handle_public_inspect),
        ("POST", "/api/public/playlist", handle_public_playlist),
        ("GET", "/api/public/clip-version", handle_clip_version),
        ("POST", "/api/public/clip", handle_public_clip),
        ("POST", "/api/public/clip-status", handle_clip_status),
        ("GET", "/api/clip/{token}", handle_clip_download),
        ("POST", "/api/public/lyrics-sync", handle_public_lyrics_sync),
        ("GET", "/api/public/cover-proxy", handle_public_cover_proxy),
        ("POST", "/api/public/web-track", handle_public_web_track),
        ("POST", "/api/owner/web-stats", handle_owner_web_stats),
        ("POST", "/api/public/profile/load", handle_public_profile_load),
        ("POST", "/api/public/profile/save", handle_public_profile_save),
        ("POST", "/api/public/profile/account", handle_public_profile_account),
        ("POST", "/api/owner/web-pin", handle_owner_web_pin),
        ("POST", "/api/owner/web-login", handle_owner_web_login),
        ("POST", "/api/owner/web-session", handle_owner_web_session),
        ("POST", "/api/owner/web-logout", handle_owner_web_logout),
        ("POST", "/api/owner/web-dashboard", handle_owner_web_dashboard),
        ("POST", "/api/public/handoff", handle_public_handoff),
        ("POST", "/api/public/feedback", handle_public_feedback),
        ("POST", "/api/owner/feedback", handle_owner_feedback),
    ]
    for method, path, handler in routes:
        if not _route_exists(app, method, path):
            if method == "POST":
                app.router.add_post(path, handler)
            else:
                app.router.add_get(path, handler)
    if _sweeper not in app.cleanup_ctx:
        app.cleanup_ctx.append(_sweeper)
    if _close_http_session not in app.on_cleanup:
        app.on_cleanup.append(_close_http_session)
