#!/usr/bin/env python3
"""
MM Video Saver — Audio & Video Stream API Installer for VPS (bot.py)
"""
import os
import re
import sys
import shutil
import subprocess
import py_compile

STREAM_API_CODE = 'import asyncio\nimport os\nimport re\nimport secrets\nimport time\nfrom collections import defaultdict\nfrom aiohttp import web, ClientSession, ClientTimeout\n\ntry:\n    import yt_dlp\nexcept ImportError:\n    yt_dlp = None\n\n# ---- Configuration ----\nTOKEN_TTL_SEC = 1800            # 30 minutes per stream token\nEXTRACT_CACHE_TTL_SEC = 1200    # 20 minutes yt-dlp URL cache\nMAX_CONCURRENT_STREAMS = 10     # Protect VPS bandwidth/RAM\nRATE_LIMIT_PER_MIN = 25         # Max stream-prepare calls per IP per minute\nAUDIO_CHUNK_WINDOW = 1_572_864  # 1.5 MB per HTTP 206 range window\nVIDEO_CHUNK_WINDOW = 2_621_440  # 2.5 MB per HTTP 206 range window\nREAD_BLOCK_SIZE = 65_536        # 64 KB streaming block\n\n_STREAM_TOKENS = {}\n_EXTRACT_CACHE = {}\n_IP_RATE = defaultdict(list)\n_STREAM_SEM = asyncio.Semaphore(MAX_CONCURRENT_STREAMS)\n_RANGE_RE = re.compile(r"^bytes=(\\d+)-(\\d*)$")\n\n\ndef _cleanup_expired():\n    now = time.time()\n    for k in [k for k, v in _STREAM_TOKENS.items() if v["exp"] <= now]:\n        _STREAM_TOKENS.pop(k, None)\n    for k in [k for k, v in _EXTRACT_CACHE.items() if v["exp"] <= now]:\n        _EXTRACT_CACHE.pop(k, None)\n\n\ndef _check_rate_limit(ip: str) -> bool:\n    now = time.time()\n    bucket = [t for t in _IP_RATE[ip] if now - t < 60.0]\n    _IP_RATE[ip] = bucket\n    if len(bucket) >= RATE_LIMIT_PER_MIN:\n        return False\n    bucket.append(now)\n    return True\n\n\ndef _find_cookiefile():\n    base_dir = os.path.dirname(os.path.abspath(__file__))\n    for name in ("cookies.txt", "youtube_cookies.txt", "yt_cookies.txt"):\n        p = os.path.join(base_dir, name)\n        if os.path.isfile(p) and os.path.getsize(p) > 20:\n            return p\n    return None\n\n\ndef _extract_stream_sync(url: str, mode: str) -> dict:\n    if yt_dlp is None:\n        raise RuntimeError("yt_dlp is not installed in this Python environment")\n\n    if mode == "video":\n        fmt = (\n            "best[ext=mp4][height<=480][acodec!=none][vcodec!=none]/"\n            "best[ext=mp4][height<=720][acodec!=none][vcodec!=none]/"\n            "best[ext=mp4][acodec!=none][vcodec!=none]/18/"\n            "best[acodec!=none][vcodec!=none]/best"\n        )\n    else:\n        fmt = "bestaudio[ext=m4a]/bestaudio[ext=mp4]/bestaudio[ext=webm]/bestaudio/best"\n\n    opts = {\n        "format": fmt,\n        "quiet": True,\n        "no_warnings": True,\n        "noplaylist": True,\n        "skip_download": True,\n        "socket_timeout": 15,\n        "retries": 2,\n    }\n    cookiefile = _find_cookiefile()\n    if cookiefile:\n        opts["cookiefile"] = cookiefile\n\n    with yt_dlp.YoutubeDL(opts) as ydl:\n        info = ydl.extract_info(url, download=False)\n\n    if not info:\n        raise RuntimeError("Media info could not be extracted")\n    if "entries" in info and info["entries"]:\n        info = next((e for e in info["entries"] if e), info["entries"][0])\n\n    direct_url = info.get("url")\n    ext = (info.get("ext") or "").lower()\n    req_headers = dict(info.get("http_headers") or {})\n\n    if not direct_url and info.get("requested_formats"):\n        rf = info["requested_formats"][0]\n        direct_url = rf.get("url")\n        ext = (rf.get("ext") or ext).lower()\n        req_headers.update(rf.get("http_headers") or {})\n\n    if not direct_url:\n        raise RuntimeError("No direct stream URL found")\n\n    if mode == "video":\n        ctype = "video/mp4" if ext in ("mp4", "m4v", "") else ("video/webm" if ext == "webm" else "video/mp4")\n    else:\n        if ext in ("m4a", "mp4"):\n            ctype = "audio/mp4"\n        elif ext == "webm":\n            ctype = "audio/webm"\n        elif ext == "mp3":\n            ctype = "audio/mpeg"\n        elif ext in ("ogg", "opus"):\n            ctype = "audio/ogg"\n        else:\n            ctype = "audio/mp4"\n\n    return {\n        "direct_url": direct_url,\n        "headers": req_headers,\n        "content_type": ctype,\n        "title": info.get("title") or "",\n        "thumb": info.get("thumbnail") or "",\n        "duration": info.get("duration") or 0,\n    }\n\n\nasync def handle_stream_prepare(request: web.Request) -> web.Response:\n    _cleanup_expired()\n    ip = (\n        request.headers.get("CF-Connecting-IP")\n        or request.headers.get("X-Forwarded-For", "").split(",")[0].strip()\n        or request.remote\n        or "unknown"\n    )\n    if not _check_rate_limit(ip):\n        return web.json_response(\n            {"ok": False, "error": "ခဏစောင့်ပြီးမှ ပြန်ဖွင့်ပေးပါ (Rate limit)"},\n            status=429,\n            headers={"Cache-Control": "no-store"},\n        )\n\n    try:\n        body = await request.json()\n    except Exception:\n        return web.json_response({"ok": False, "error": "Invalid JSON"}, status=400)\n\n    url = str(body.get("url") or "").strip()\n    mode = "video" if str(body.get("mode") or "audio").lower() == "video" else "audio"\n\n    if not re.match(r"^https?://\\S+$", url, re.I) or len(url) > 1500:\n        return web.json_response({"ok": False, "error": "Invalid URL"}, status=400)\n\n    cache_key = (url, mode)\n    now = time.time()\n    cached = _EXTRACT_CACHE.get(cache_key)\n    if cached and cached["exp"] > now:\n        extracted = cached\n    else:\n        loop = asyncio.get_running_loop()\n        try:\n            extracted = await loop.run_in_executor(None, _extract_stream_sync, url, mode)\n            extracted["exp"] = now + EXTRACT_CACHE_TTL_SEC\n            _EXTRACT_CACHE[cache_key] = extracted\n        except Exception as exc:\n            return web.json_response(\n                {"ok": False, "error": f"Stream extract failed: {str(exc)[:140]}"},\n                status=502,\n                headers={"Cache-Control": "no-store"},\n            )\n\n    token = secrets.token_urlsafe(18)\n    _STREAM_TOKENS[token] = {\n        "direct_url": extracted["direct_url"],\n        "headers": extracted["headers"],\n        "content_type": extracted["content_type"],\n        "mode": mode,\n        "exp": now + TOKEN_TTL_SEC,\n    }\n\n    return web.json_response(\n        {\n            "ok": True,\n            "stream_url": f"/api/stream/{token}",\n            "mode": mode,\n            "title": extracted.get("title", ""),\n            "thumb": extracted.get("thumb", ""),\n            "duration": extracted.get("duration", 0),\n        },\n        headers={"Cache-Control": "no-store"},\n    )\n\n\nasync def handle_stream_proxy(request: web.Request) -> web.StreamResponse:\n    token = request.match_info.get("token", "")\n    entry = _STREAM_TOKENS.get(token)\n    if not entry or entry["exp"] <= time.time():\n        return web.Response(status=404, text="Stream expired")\n\n    upstream_url = entry["direct_url"]\n    mode = entry["mode"]\n    chunk_window = VIDEO_CHUNK_WINDOW if mode == "video" else AUDIO_CHUNK_WINDOW\n\n    base_headers = {}\n    for k, v in (entry.get("headers") or {}).items():\n        if k.lower() in ("user-agent", "referer", "origin", "accept-language"):\n            base_headers[k] = v\n    if "User-Agent" not in base_headers:\n        base_headers["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"\n    base_headers["Accept-Encoding"] = "identity"\n\n    client_range = request.headers.get("Range", "").strip()\n    upstream_range = ""\n    capped = False\n    if client_range:\n        m = _RANGE_RE.match(client_range)\n        if m:\n            start = int(m.group(1))\n            end_str = m.group(2)\n            if end_str:\n                end = min(int(end_str), start + chunk_window - 1)\n            else:\n                end = start + chunk_window - 1\n            upstream_range = f"bytes={start}-{end}"\n            capped = True\n        else:\n            upstream_range = client_range\n    elif request.method == "GET":\n        upstream_range = f"bytes=0-{chunk_window - 1}"\n        capped = True\n\n    timeout = ClientTimeout(total=None, sock_connect=12, sock_read=25)\n    async with _STREAM_SEM:\n        async with ClientSession(timeout=timeout) as session:\n            req_headers = dict(base_headers)\n            if upstream_range:\n                req_headers["Range"] = upstream_range\n\n            method = "HEAD" if request.method == "HEAD" else "GET"\n            async with session.request(method, upstream_url, headers=req_headers, allow_redirects=True) as up:\n                if up.status == 416 and capped:\n                    retry_headers = dict(base_headers)\n                    if client_range:\n                        retry_headers["Range"] = client_range\n                    async with session.request(method, upstream_url, headers=retry_headers, allow_redirects=True) as up2:\n                        return await _pipe_upstream(request, up2, entry["content_type"])\n                return await _pipe_upstream(request, up, entry["content_type"])\n\n\nasync def _pipe_upstream(request: web.Request, up, fallback_ctype: str) -> web.StreamResponse:\n    if up.status >= 400:\n        return web.Response(status=up.status, text="Upstream stream error")\n\n    ctype = up.headers.get("Content-Type") or fallback_ctype\n    if ctype.startswith("application/octet-stream"):\n        ctype = fallback_ctype\n\n    resp_headers = {\n        "Content-Type": ctype,\n        "Accept-Ranges": "bytes",\n        "Cache-Control": "private, max-age=600",\n    }\n    if "Content-Range" in up.headers:\n        resp_headers["Content-Range"] = up.headers["Content-Range"]\n    if "Content-Length" in up.headers:\n        resp_headers["Content-Length"] = up.headers["Content-Length"]\n\n    if request.method == "HEAD":\n        return web.Response(status=up.status, headers=resp_headers)\n\n    resp = web.StreamResponse(status=up.status, headers=resp_headers)\n    await resp.prepare(request)\n    try:\n        async for chunk in up.content.iter_chunked(READ_BLOCK_SIZE):\n            await resp.write(chunk)\n        await resp.write_eof()\n    except (ConnectionResetError, asyncio.CancelledError, OSError):\n        pass\n    return resp\n\n\ndef register_stream_routes(app: web.Application):\n    app.router.add_post("/api/stream-prepare", handle_stream_prepare)\n    app.router.add_get("/api/stream/{token}", handle_stream_proxy)\n    app.router.add_head("/api/stream/{token}", handle_stream_proxy)\n'


def find_bot_py():
    if len(sys.argv) > 1 and os.path.isfile(sys.argv[1]):
        return os.path.abspath(sys.argv[1])

    try:
        out = subprocess.check_output(
            ["systemctl", "show", "-p", "ExecStart", "-p", "WorkingDirectory", "mmbot"],
            text=True,
            stderr=subprocess.DEVNULL,
        )
        workdir = ""
        exec_line = ""
        for line in out.splitlines():
            if line.startswith("WorkingDirectory="):
                workdir = line.split("=", 1)[1].strip()
            elif line.startswith("ExecStart="):
                exec_line = line.split("=", 1)[1].strip()
        m = re.search(r"(/[^;\s]+?\.py)\b", exec_line)
        if m and os.path.isfile(m.group(1)):
            return os.path.abspath(m.group(1))
        if workdir and os.path.isfile(os.path.join(workdir, "bot.py")):
            return os.path.abspath(os.path.join(workdir, "bot.py"))
    except Exception:
        pass

    for base in ("/root", "/opt", "/home", "/srv"):
        if not os.path.isdir(base):
            continue
        for root, dirs, files in os.walk(base):
            dirs[:] = [d for d in dirs if d not in (".git", "venv", ".venv", "__pycache__", "node_modules")]
            if "bot.py" in files:
                cand = os.path.join(root, "bot.py")
                try:
                    txt = open(cand, "r", encoding="utf-8", errors="ignore").read()
                    if "/health" in txt and ("/api/me" in txt or "/api/inspect" in txt):
                        return os.path.abspath(cand)
                except Exception:
                    pass
    return None


def patch_bot(bot_path: str):
    bot_dir = os.path.dirname(bot_path)
    stream_api_path = os.path.join(bot_dir, "stream_api.py")
    backup_path = bot_path + ".bak_before_stream"

    with open(stream_api_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(STREAM_API_CODE)
    py_compile.compile(stream_api_path, doraise=True)
    print(f"[OK] Wrote & verified {stream_api_path}")

    with open(bot_path, "r", encoding="utf-8") as f:
        src = f.read()

    if "register_stream_routes" in src:
        print(f"[OK] {bot_path} already has register_stream_routes() wired.")
        return True

    shutil.copy2(bot_path, backup_path)
    print(f"[OK] Backed up {bot_path} -> {backup_path}")

    pat_router = re.compile(
        r'^(?P<indent>[ \t]*)(?P<var>[A-Za-z_][A-Za-z0-9_]*)\.router\.add_(?:get|post)\(\s*["\'](?:/health|/api/me|/api/inspect)["\'][^\n]*\)\s*$',
        re.MULTILINE,
    )
    m = pat_router.search(src)

    pat_add_routes = re.compile(
        r'^(?P<indent>[ \t]*)(?P<var>[A-Za-z_][A-Za-z0-9_]*)\.add_routes\([\s\S]*?\)\s*$',
        re.MULTILINE,
    )

    if m:
        indent = m.group("indent")
        app_var = m.group("var")
        hook = f"\n{indent}from stream_api import register_stream_routes\n{indent}register_stream_routes({app_var})"
        new_src = src[: m.end()] + hook + src[m.end() :]
    else:
        m2 = pat_add_routes.search(src)
        if not m2:
            print("[ERR] Could not automatically locate aiohttp route registration in bot.py.")
            print("Please share the lines around '/health' in bot.py.")
            return False
        indent = m2.group("indent")
        app_var = m2.group("var")
        hook = f"\n{indent}from stream_api import register_stream_routes\n{indent}register_stream_routes({app_var})"
        new_src = src[: m2.end()] + hook + src[m2.end() :]

    with open(bot_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(new_src)

    try:
        py_compile.compile(bot_path, doraise=True)
        print(f"[OK] Patched & syntax-verified {bot_path} (app var: {app_var})")
        return True
    except Exception as e:
        shutil.copy2(backup_path, bot_path)
        print(f"[ERR] Syntax check failed ({e}) — restored original {bot_path} safely.")
        return False


def main():
    bot_path = find_bot_py()
    if not bot_path:
        print("[ERR] Could not find bot.py automatically. Run: python3 install_stream.py /path/to/bot.py")
        sys.exit(1)
    print(f"[INFO] Found bot.py at: {bot_path}")
    if patch_bot(bot_path):
        print("[OK] Done! Now run: systemctl restart mmbot")
    else:
        sys.exit(1)


if __name__ == "__main__":
    main()
