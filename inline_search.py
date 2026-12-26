"""Public artwork and inline cards. No live audio or account lookup is needed for a text query."""
from html import escape
from pathlib import Path
import re
from urllib.parse import urlsplit
from aiohttp import web
from aiogram.types import (InlineKeyboardButton, InlineKeyboardMarkup,
                           InlineQueryResultArticle, InputTextMessageContent)

ICON_PATH = "/api/public/mmvs-search-v1.png"
ICON = Path(__file__).with_name("mmvs-search.png").read_bytes()
if not ICON.startswith(b"\x89PNG\r\n\x1a\n"):
    raise ValueError("Missing or invalid VPS/mmvs-search.png")

async def icon(request):
    return web.Response(body=ICON, content_type="image/png", headers={
        "Cache-Control":"public, max-age=86400", "X-Content-Type-Options":"nosniff"})

def icon_url(site):
    parsed = urlsplit(site)
    if parsed.scheme == "https" and parsed.hostname and not (parsed.username or parsed.password):
        return "https://" + parsed.netloc + ICON_PATH
    return "https://mmvideosaver.online" + ICON_PATH

def hint(site, username, query="", failed=False):
    if failed:
        title = "ခဏနေ ပြန်ရှာကြည့်ပါ"
        detail = "ရှာဖွေရေးဆာဗာဆီက အဖြေ မရသေးပါ။"
    elif query:
        title = "ကိုက်ညီတဲ့ သီချင်း မတွေ့ပါ"
        detail = "စာလုံးပေါင်း စစ်ပါ။ အဆိုတော်နာမည် ထည့်ရှာနိုင်ပါတယ်။"
    else:
        title = "သီချင်းနာမည် ရိုက်ရှာပါ"
        detail = "ဥပမာ  •  ကျေးဇူးပါ  သို့မဟုတ်  အဆိုတော်နဲ့ သီချင်းနာမည်"
    text = "🎧 <b>MM Video Saver</b>\n" + escape(title) + "\n<code>@" + escape(username or "mm_videosaver_bot") + " ကျေးဇူးပါ</code>"
    return InlineQueryResultArticle(
        id="mm_retry" if failed else "no_res" if query else "help_hint", title=title,
        description=detail, thumbnail_url=icon_url(site), thumbnail_width=160, thumbnail_height=160,
        input_message_content=InputTextMessageContent(message_text=text, parse_mode="HTML"))

def card(vid, item, username, signature, cached=False):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{11}", vid or ""):
        return None
    link = "https://youtu.be/" + vid
    title = str(item.get("title") or "YouTube").strip()[:120]
    channel = str(item.get("channel") or "YouTube").strip()[:50]
    duration = str(item.get("duration") or "")[:12]
    summary = " · ".join(x for x in ("⏱ "+duration if duration else "", channel,
                                      "အသံဖိုင်ရှိပြီး" if cached else "") if x)
    rows = []
    if username:
        base = "https://t.me/"+username+"?start="
        rows.append([InlineKeyboardButton(text="🎧 M4A",url=base+"ytm4a_"+vid),
                     InlineKeyboardButton(text="🎬 Video / MP3",url=base+"yt_"+vid)])
        if cached:
            # A second tap offers Telegram's native cached audio on the direct URL path.
            rows.append([InlineKeyboardButton(text="🎵 အသံဖိုင် တိုက်ရိုက်ပို့မယ်",
                                              switch_inline_query_current_chat=link)])
    body = "🎵 <b>"+escape(title)+"</b>\n"+escape(summary)+"\n🔗 "+link+signature
    return InlineQueryResultArticle(
        id="track_"+vid, title=title, description=summary,
        thumbnail_url=f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg",
        thumbnail_width=480, thumbnail_height=360,
        input_message_content=InputTextMessageContent(message_text=body,parse_mode="HTML"),
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows) if rows else None)

def recent(cache, username, signature):
    # Keep only public YouTube IDs from the existing suggestions. Never expose a file ID.
    out, seen = [], set()
    for key in reversed(cache):
        entry=cache[key]
        if entry.get("media_type")!="audio" or not entry.get("file_id"): continue
        match=re.fullmatch(r"yt_([a-zA-Z0-9_-]{11})_mp3_[a-z0-9]+",key)
        if not match or match[1] in seen: continue
        seen.add(match[1])
        out.append(card(match[1],entry,username,signature,True))
        if len(out)==5: break
    return out

def has_audio(cache, vid):
    for quality in ("m4a","320","192","128"):
        item=cache.get(f"yt_{vid}_mp3_{quality}") or {}
        if item.get("media_type")=="audio" and item.get("file_id"): return True
    return False
