"""Create a VPS-only version in memory. Never open the original bot for writing."""
import ast

HELPERS = r'''
_mm_live = {}
_mm_notices = {}
_mm_sweep = 0.0

def _mm_delivery():
    import delivery
    if "_mm_queue" not in globals():
        globals()["_mm_queue"]=delivery.Delivery(globals())
    return globals()["_mm_queue"]


def _mm_clean_jobs():
    global _mm_sweep
    now = time.time()
    if now < _mm_sweep:
        return
    _mm_sweep = now + 20
    for uid, item in list(webapp_user_jobs.items()):
        if not item.get("active") and now - (item.get("finished_at") or 0) > 20:
            webapp_user_jobs.pop(uid, None)


def _mm_find(uid, msg_id=None):
    return next((key for key, (who, mid) in _mm_live.items()
                 if who == uid and (not msg_id or mid == msg_id)), None)


def _mm_position(key):
    try:
        return queued_job_ids.index(key)+1
    except ValueError:
        return 0


def _mm_status(uid):
    line=_mm_delivery().lines.get(uid)
    if line:
        return f"📥 လက်ရှိဖိုင်အပါအဝင် {len(line)} ခု ရှိပါတယ်။ တစ်ခုပြီးတာနဲ့ နောက်တစ်ခု ဆက်လုပ်ပေးမယ်။"
    key = _mm_find(uid)
    pos = _mm_position(key)
    if pos == 1:
        return "⏳ စောင့်နေတဲ့အထဲမှာ မင်းအလှည့်က ပထမပါ။ လက်ရှိဖိုင်ပြီးရင် စလုပ်ပေးမယ်။"
    if pos:
        return f"⏳ မင်းအလှည့်က နံပါတ် {pos} ပါ။ ရှေ့မှာ {pos-1} ဖိုင် စောင့်နေပါတယ်။"
    job = _webapp_job_get(uid)
    if key or uid in active_user_jobs:
        return "📥 ဖိုင်ကို ပြင်ဆင်နေပါတယ်။ ပြီးရင် Chat ထဲ ပို့ပေးမယ်။"
    if job and not job.get("active"):
        return "✅ နောက်ဆုံးဖိုင် ပို့ပြီးပါပြီ။" if job.get("status")=="done" else "နောက်ဆုံးအလုပ် မအောင်မြင်ပါ။ လင့်ခ် ပြန်ပို့ပြီး စမ်းပါ။"
    return "လောလောဆယ် စောင့်နေတဲ့ဖိုင် မရှိပါဘူး။ ဒေါင်းချင်တဲ့ လင့်ခ် ပို့နိုင်ပါတယ်။"


async def _mm_queued_notice(key, pos, label, chat_id, msg_id):
    try:
        if key not in queued_job_ids:
            return
        await asyncio.wait_for(safe_edit_text(
            f"⏳ {label} အတွက် တန်းစီထားပါတယ်။ အလှည့်နံပါတ် {pos} ပါ။\nအလှည့်ပြန်ကြည့်ရန် /status",
            chat_id, msg_id), 5)
    except Exception:
        pass


async def _mm_wait_notice(key):
    notice = _mm_notices.pop(key, None)
    if notice is not None:
        await notice


def _mm_keyboard(private):
    rows = []
    if private and WEBAPP_URL.startswith("https://"):
        rows.append([InlineKeyboardButton(text="Open App · MM Video Saver", web_app=WebAppInfo(url=WEBAPP_URL))])
    if private:
        rows.append([InlineKeyboardButton(text="⏳ အလှည့်ကြည့်မယ်", callback_data="mm_status"),
                     InlineKeyboardButton(text="📖 သုံးနည်း", callback_data="mm_help")])
    if BOT_USERNAME:
        share_text = quote("MM Video Saver နဲ့ သီချင်းနဲ့ ဗီဒီယိုတွေ သိမ်းကြည့်ပါ။")
        share_url = f"https://t.me/share/url?url=https://t.me/{BOT_USERNAME}&text={share_text}"
        rows.append([InlineKeyboardButton(text="📤 သူငယ်ချင်းများကို မျှဝေရန်", url=share_url)])
    return InlineKeyboardMarkup(inline_keyboard=rows) if rows else None


_MM_INTRO = (
    "🎧 <b>MM Video Saver</b>\n\n"
    "ဗီဒီယိုလင့်ခ် ပို့ပါ။ ပြီးရင် <b>720p</b> ဒါမှမဟုတ် <b>MP3</b> ကို တစ်ချက်နှိပ်ပြီး ရွေးနိုင်တယ်။\n\n"
    "သီချင်းရှာချင်ရင် သီချင်းနာမည် ဒါမှမဟုတ် အဆိုတော်နာမည်ကို ရိုက်ပို့ပါ။\n"
    "ကိုယ်သိမ်းထားတာတွေ ကြည့်ဖို့ /fav ကို နှိပ်ပါ။"
)
_MM_HELP = (
    "📖 <b>အသုံးပြုနည်း</b>\n\n" 
    "Website ရဲ့ Library မှာ Telegram နဲ့ ချိတ်မယ် ကို နှိပ်ပါ။\n\n"
    "<b>သိမ်းမယ်</b>  လင့်ခ်ပို့ပြီး ဗီဒီယို၊ သီချင်း ဒါမှမဟုတ် ပုံကို ရွေးပါ။ "
    "ဒေတာချွေတာချင်ရင် Video ထဲက 360p ကို ရွေးပါ။\n\n"
    "<b>သီချင်းရှာမယ်</b>\n"
    "/search Photograph  ·  သီချင်းနာမည်\n"
    "/artist Ed Sheeran  ·  အဆိုတော်\n"
    "/lyrics  ·  မှတ်မိတဲ့စာသားနဲ့ ရှာမယ်\n"
    "/text  ·  သီချင်းစာသားကြည့်မယ်\n\n"
    "<b>ဖိုင်ပြင်မယ်</b>  အသံဖိုင် ဒါမှမဟုတ် ဗီဒီယိုဖိုင်ကို ပို့ပြီး အပိုင်းဖြတ်တာ၊ MP3 ပြောင်းတာနဲ့ Karaoke ကို ရွေးပါ။\n"
    "/card  ·  သီချင်းစာသားပုံ ထုတ်မယ်\n"
    "/summary  ·  YouTube ဗီဒီယို အနှစ်ချုပ်မယ်\n\n"
    "/status  ·  ကိုယ့်အလှည့်ကြည့်မယ်\n"
    "/fav  ·  သိမ်းထားတာတွေကြည့်မယ်\n"
    "/invite  ·  ဖိတ်မယ်      /top  ·  အဆင့်ကြည့်မယ်"
)


async def _mm_worker_script(request):
    index=globals().get("MMVS_WEBSITE")
    if index:
        worker=os.path.join(os.path.dirname(index),"mmvs-sw.js")
        if os.path.isfile(worker):
            return web.FileResponse(worker,headers={"Content-Type":"application/javascript; charset=utf-8",
                                                   "Cache-Control":"no-cache","Service-Worker-Allowed":"/"})
    return web.Response(status=404,text="Worker unavailable")

def _mm_tracks(query,n):
    from match_music import rank, search_text
    query=search_text(query)
    if not query: return []
    return rank(_search_youtube_sync(query,max(20,2*n)),query,"youtube")[:n]


def _mm_store_favorites(uid,items):
    import shared_library
    if shared_library.store is None or shared_library.store.update_from_bot(uid,items) is None:
        raise RuntimeError("Telegram Library not ready")


def _mm_backup_favorites(uid,items):
    import shared_library
    shared_library.store.backup(uid,items)


async def _mm_greet(chat_id,send):
    import shared_library
    import logging
    if chat_id<=0: return
    pending=globals().setdefault("_mm_greetings",set())
    if chat_id in pending: return
    pending.add(chat_id)
    try:
        text=_MM_INTRO.replace("@mm_videosaver_bot","@"+BOT_USERNAME) if BOT_USERNAME else _MM_INTRO
        await send(text,parse_mode=ParseMode.HTML,reply_markup=_mm_keyboard(True))
        if not WEBAPP_URL.startswith("https://"):
            logging.warning("Mini App requires the configured HTTPS WEBAPP_URL")
            return
        keyboard=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="Mini App",web_app=WebAppInfo(url=WEBAPP_URL))]])
        pin_text="✨ MM Video Saver Mini App ဖွင့်ရန် ညာဘက်ခလုတ်ကို နှိပ်ပါ"
        try:
            msg=await bot.send_message(chat_id,pin_text,reply_markup=keyboard,disable_notification=True)
            await bot.pin_chat_message(chat_id=chat_id,message_id=msg.message_id,disable_notification=True)
        except Exception as exc:
            logging.warning("Mini App message or pin failed: %s",type(exc).__name__)
            return
        # Remove only our own previous shortcut, and only once the new one is pinned.
        try:
            if shared_library.store is not None:
                db=shared_library.store.db
                with db:
                    prev=db.execute("SELECT mid FROM pins WHERE uid=?",(chat_id,)).fetchone()
                    db.execute("INSERT OR REPLACE INTO pins VALUES (?,?)",(chat_id,msg.message_id))
                if prev and prev[0]!=msg.message_id:
                    await bot.unpin_chat_message(chat_id=chat_id,message_id=prev[0])
        except Exception as exc:
            logging.info("Previous shortcut already unpinned or unavailable: %s",type(exc).__name__)
    finally:
        pending.discard(chat_id)


@dp.message(Command("connect","disconnect"))
async def mm_library_link(message: Message):
    import shared_library
    user=message.from_user
    if not user or message.chat.type!="private" or message.chat.id!=user.id: return
    off=message.text.split()[0].split("@")[0].lower()=="/disconnect"
    if not off:
        if is_user_banned(user.id): return
        if not await is_user_allowed(user):
            pending_start_payloads[user.id]="connect"
            await send_force_sub_prompt(user.id)
            return
    pending_start_payloads.pop(user.id,None)
    await shared_library.connect(user.id,user,bot,off)


@dp.message(Command("status", "queue"))
async def mm_queue_status(message: Message):
    if not message.from_user or message.chat.type != "private" or is_user_banned(message.from_user.id):
        return
    if not await is_user_allowed(message.from_user):
        await send_force_sub_prompt(message.chat.id)
        return
    await message.reply(_mm_status(message.from_user.id))


'''

QUEUE = '''        # Check + put is atomic on this event loop. There is no await between them.
        job_id = uuid.uuid4().hex
        label = format_media_label(mode, quality)
        download_queue.put_nowait(
            (job_id, chat_id, user_id, username, msg_id, url, mode, quality, link_id, silent_fail, reply_to_msg_id)
        )
        handed_to_worker = True
        queued_job_ids.append(job_id)
        _mm_live[job_id] = (user_id,msg_id)
        pos = len(queued_job_ids)
        if not silent_fail and (active_workers_count >= MAX_WORKERS or pos > 1):
            _mm_notices[job_id] = asyncio.create_task(_mm_queued_notice(job_id,pos,label,chat_id,msg_id))
'''


def build(source):
    src = source.replace('\r\n','\n')
    tree = ast.parse(src)
    names = {n.name for n in tree.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef))}
    required = {'execute_start_payload','process_media_request','download_worker','handle_callbacks',
                'register_webapp_routes','send_welcome','_webapp_job_get'}
    if not required <= names or '_mm_position' in names or 'from mm_link import' in src:
        raise ValueError('Use the original MM Video Saver bot.py, not a previously generated copy.')

    def sub(a,b):
        nonlocal src
        if src.count(a)!=1:
            raise ValueError('Unrecognized bot revision near '+a[:55])
        src=src.replace(a,b,1)

    def block(after,a,end,new):
        nonlocal src
        p=src.index(after)
        i=src.index(a,p)
        j=src.index(end,i)
        if '\nasync def ' in src[i:j] or '\ndef ' in src[i:j]:
            raise ValueError('Unrecognized function layout near '+after[:45])
        src=src[:i]+new+src[j:]

    tag='@dp.message(Command("start", "help"))'
    intro=src[src.index('    welcome_text = (',src.index('async def send_welcome(')):src.index('    await message.reply(\n        welcome_text,',src.index('async def send_welcome('))]
    intro=intro.strip().replace('welcome_text = (','_MM_INTRO = (').replace('{inline_hint}', '@mm_videosaver_bot').replace(' & ', ' &amp; ')
    helpers=HELPERS[:HELPERS.index('_MM_INTRO = (')]+intro+'\n'+HELPERS[HELPERS.index('_MM_HELP = ('):]
    sub(tag,helpers+tag)
    block('async def send_welcome(', '    inline_hint = ', '\n\n@dp.message(F.chat.type == "private", F.photo)',
          '''    help_requested = bool(cmd_parts and cmd_parts[0].split("@",1)[0] == "/help")
    await message.reply(_MM_HELP if help_requested else _MM_INTRO,
                        parse_mode=ParseMode.HTML,
                        reply_markup=_mm_keyboard(message.chat.type=="private"))
''')
    anchor='    if data == "close_msg":'
    sub(anchor,'''    if data.startswith(("mm_yes:","mm_no:")):
        import shared_library
        await shared_library.answer_link(call)
        return
    if data in ("mm_status", "mm_help"):
        if call.message.chat.type != "private" or chat_id != user_id:
            await call.answer()
            return
        if not await is_user_allowed(call.from_user):
            await call.answer()
            await send_force_sub_prompt(chat_id)
            return
        if data == "mm_status":
            await call.answer(_mm_status(user_id)[:195],show_alert=True)
        else:
            await call.answer()
            await call.message.answer(_MM_HELP,parse_mode=ParseMode.HTML)
        return

'''+anchor)
    marker='        BotCommand(command="start", description="Bot စတင်အသုံးပြုရန်"),'
    sub(marker,marker+'\n        BotCommand(command="status", description="ကိုယ့်ဖိုင် တန်းစီနေတဲ့အလှည့် ကြည့်မယ်"),')
    anchor='            InlineKeyboardButton(text="🎬 Video (MP4)", callback_data=f"menu|video|{link_id}"),'
    sub("\n"+anchor,'''
            InlineKeyboardButton(text="⚡ Video 720p", callback_data=f"dl|video|720|{link_id}"),
            InlineKeyboardButton(text="🎧 MP3 192k", callback_data=f"dl|mp3|192|{link_id}"),
        ],
        [
            InlineKeyboardButton(text="🎬 Video အရွယ်ရွေး", callback_data=f"menu|video|{link_id}"),''')
    sub('text="🎵 Music (Audio)", callback_data=f"menu|mp3|{link_id}"','text="🎵 အသံအမျိုးအစား", callback_data=f"menu|mp3|{link_id}"')
    block('async def process_media_request(', '        job_id = uuid.uuid4().hex[:8]', '    except Exception as e:',QUEUE)
    sub('            label_name = format_media_label(mode, quality)','            await _mm_wait_notice(job_id)\n            label_name = format_media_label(mode, quality)')
    sub('            cleanup_temp_files(file_prefix)\n            active_user_jobs.discard(user_id)', '''            _mm_live.pop(job_id,None)
            _mm_notices.pop(job_id,None)
            cleanup_temp_files(file_prefix)
            if not _mm_find(user_id):
                active_user_jobs.discard(user_id)''')
    sub('def _webapp_job_get(user_id: int) -> dict | None:\n    now = time.time()', '''def _webapp_job_get(user_id: int) -> dict | None:
    _mm_clean_jobs()
    now = time.time()''')
    sub('    if job.get("active"):\n        if (now - float(job.get("updated_at")', '''    if job.get("active"):
        current = _mm_find(user_id, job.get("msg_id"))
        if current:
            pos = _mm_position(current)
            if pos:
                return dict(job, queue_position=pos,status="queued",stage_text=f"အလှည့်နံပါတ် {pos} · ရှေ့မှာ {pos-1} ဖိုင် စောင့်နေပါတယ်။")
            if job.get("status")=="queued":
                return dict(job,status="running",stage_text="ဖိုင်ကို စတင်ပြင်ဆင်နေပါတယ်။")
            return dict(job)
        if (now - float(job.get("updated_at")''')
    sub('    now = time.time()\n    entry = {\n        "job_id": uuid.uuid4().hex[:8],','    _mm_clean_jobs()\n    now = time.time()\n    entry = {\n        "job_id": uuid.uuid4().hex[:8],')
    sub('def register_webapp_routes(app: web.Application):\n','''def register_webapp_routes(app: web.Application):
    import stream_api as _mm_api
    _mm_api.register_stream_routes(app)
''')
    sub('async def execute_start_payload(chat_id: int, user, payload: str) -> bool:\n','''async def execute_start_payload(chat_id: int, user, payload: str) -> bool:
    if payload and payload.startswith("wh_") and chat_id == user.id:
        from types import SimpleNamespace
        from functools import partial
        import stream_api as _mm_api
        proxy = SimpleNamespace(from_user=user, answer=partial(bot.send_message,chat_id))
        if await _mm_api.handle_web_handoff_start(proxy,payload):
            return True
''')
    # Reuse the already attached Telegram file if the same file was queued twice
    # and became available while this user's request was waiting.
    sub('            await _mm_wait_notice(job_id)\n', '''            await _mm_wait_notice(job_id)
            if await find_cached_entry_for_key(make_cache_key(url,mode,quality),check_firestore=False):
                if await try_send_cached_media(chat_id,user_id,msg_id,url,mode,quality,reply_to_msg_id=reply_to_msg_id):
                    continue
''')
    anchor = 'async def handle_root(request: web.Request) -> web.Response:\n'
    if src.count(anchor)==1:
        sub(anchor,anchor+'''    index = globals().get("MMVS_WEBSITE")
    if index and os.path.isfile(index):
        return web.FileResponse(index, headers={"Content-Type":"text/html; charset=utf-8", "Cache-Control":"no-cache"})
''')
    # Preserve the full original introduction and the share keyboard.
    sub("    await message.reply(_MM_HELP if help_requested else _MM_INTRO,\n                        parse_mode=ParseMode.HTML,\n                        reply_markup=_mm_keyboard(message.chat.type==\"private\"))",'''    if help_requested or message.chat.type!="private":
        await message.reply(_MM_HELP if help_requested else _MM_INTRO,parse_mode=ParseMode.HTML,
                            reply_markup=_mm_keyboard(message.chat.type=="private"))
    else:
        await _mm_greet(message.chat.id,message.reply)''')
    sub('    if payload and payload.startswith("wh_") and chat_id == user.id:', '''    if payload and payload.startswith("pair_") and chat_id==user.id:
        import shared_library
        await shared_library.offer(chat_id,user,payload[5:],bot)
        return True
    if payload=="connect" and chat_id==user.id:
        import shared_library
        await shared_library.connect(chat_id,user,bot)
        return True
    if payload and payload.startswith("wh_") and chat_id == user.id:''')
    sub('''            if pending_pl:
                await execute_start_payload(chat_id, call.from_user, pending_pl)''','''            if pending_pl and await execute_start_payload(chat_id, call.from_user, pending_pl):
                return
            if call.message.chat.type=="private" and chat_id==user_id:
                await _mm_greet(chat_id,call.message.answer)''')
    sub('''        if start_payload:
            pending_start_payloads[message.from_user.id] = start_payload''','''        if start_payload:
            pending_start_payloads[message.from_user.id] = start_payload
        else:
            pending_start_payloads.pop(message.from_user.id,None)''')
    sub('    await credit_referral_if_pending(message.from_user)\n\n    if start_payload', '''    pending_start_payloads.pop(message.from_user.id,None)
    await credit_referral_if_pending(message.from_user)

    if start_payload''')
    # Use a single name matcher for bot chat, inline search, and the authenticated search fallback.
    for a,b in [('clean_query','5'),('query','6'),('q','8')]:
        sub(f'asyncio.to_thread(_search_youtube_sync, {a}, {b})',f'asyncio.to_thread(_mm_tracks, {a}, {b})')
    sub('    if len(clean_query) < 2:', '    if not clean_query:')
    sub('    if len(query) < 2:', '    if not query:')
    sub('    if len(q) < 2:', '    if not q:')
    src=src.replace('    if len(clean_artist) < 2:', '    if not clean_artist:')
    src=src.replace('အနည်းဆုံး စာလုံး ၂ လုံး ရိုက်ပို့ပေးပါ။','ရိုက်ပို့ပေးပါ။').replace('အနည်းဆုံး စာလုံး ၂ လုံး ရိုက်ပါ','ရှာချင်တဲ့ နာမည် ရိုက်ပါ')
    sub('''        f"{clean_artist} official song",
        f"{clean_artist} lyrics audio",''','''        clean_artist,
        '"'+clean_artist.replace('"','')+'" songs',''')
    sub('    # Deduplicate duplicate uploads of the exact same song while keeping the highest-scored version', '''    from match_music import rank as _rank_music
    matched=_rank_music([x[1] for x in ranked],clean_artist,"artist")
    ranked=[(1,item) for item in matched]
    if not ranked: return None
    # Deduplicate duplicate uploads after exact-name matching.''')
    sub('    _mm_api.register_stream_routes(app)', '''    _mm_api.register_stream_routes(app)
    import shared_library
    app.router.add_post("/api/library",shared_library.endpoint)''')
    sub('    asyncio.create_task(asyncio.to_thread(init_database))','''    # Finish migrating legacy favorites before accepting any changes to them.
    await asyncio.to_thread(init_database)
    import shared_library
    shared_library.start(globals())''')
    src=src.replace("raw_favs[:30]","raw_favs[:200]").replace("fav_list[:30]","fav_list[:200]").replace("max 30). Returns","max 200). Returns")
    src=src.replace('if len(cur) > 30:\n            cur = cur[:30]', 'if len(cur) > 200:\n            cur = cur[:200]').replace('{total_f}/30','{total_f}/200')
    src=src.replace("2 <= len(cand) <= 60","1 <= len(cand) <= 60")
    sub('    notify_if_watched(message.from_user, f"Bot ကို ဝင်သုံးသည် ({message.text})")', '''    if "pair_" not in (message.text or ""):
        notify_if_watched(message.from_user, f"Bot ကို ဝင်သုံးသည် ({message.text})")
    if message.chat.type=="private":
        import shared_library
        if shared_library.store is not None:
            shared_library.store.refresh_name(message.from_user)''')
    # All writes run on the bot loop. Commit before altering the in-memory view.
    for expression in ['cur','new_list','[]']:
        line='        user_favorites[user_id] = '+expression+'\n'
        if src.count(line)!=(2 if expression=='cur' else 1): raise ValueError('Favorites layout changed')
        src=src.replace(line,'        _mm_store_favorites(user_id,'+expression+')\n'+line)
    src=src.replace('asyncio.create_task(asyncio.to_thread(_save_user_favorites_firestore_sync, user_id, snap))','_mm_backup_favorites(user_id,snap)')
    sub('asyncio.create_task(asyncio.to_thread(_save_user_favorites_firestore_sync, user_id, []))','_mm_backup_favorites(user_id,[])')
    src=src.replace('    if err:\n        return err','    if err is not None:\n        return err')
    # /text and linked "Full Lyrics" must not reuse older title-only entries.
    src=src.replace('make_cache_key(url, "lyrics", "full")','make_cache_key(url, "lyrics", "verified3")')
    src=src.replace('make_cache_key(top_url, "lyrics", "full")','make_cache_key(top_url, "lyrics", "verified3")')
    sub('    norm_q_key = f"q_{hashlib.sha256(clean_q.lower()', '    norm_q_key = f"verified3_q_{hashlib.sha256(clean_q.lower()')
    block('def _fetch_lrclib_full_lyrics_sync(', 'def _fetch_lrclib_full_lyrics_sync(', '\ndef _extract_lyrics_from_description(', r'''def _fetch_lrclib_full_lyrics_sync(query: str, title_hint: str = "", artist_hint: str = "", seconds=0) -> dict | None:
    from stream_api import _clean_track_query, _pick_lrclib_hit, _lyric_seconds, _norm_cmp
    title,artist=_clean_track_query(query,artist_hint)
    if not artist and title_hint:
        t,a=_clean_track_query(title_hint,"")
        if _norm_cmp(t)==_norm_cmp(title): artist=a
    if not title or not artist: return None
    my=bool(re.search(r"[\u1000-\u109f]",title+artist))
    try:
        response=requests.get("https://lrclib.net/api/search",params={"track_name":title,"artist_name":artist},
                              headers=BROWSER_HEADERS,timeout=7)
        if response.status_code!=200: return None
        rows=response.json()
        if not isinstance(rows,list):return None
        best=_pick_lrclib_hit(rows[:50],title,artist,_lyric_seconds(seconds),my)
        if not best:return None
        text=best["plainLyrics"] or _strip_lrc_timestamps(best["syncedLyrics"])
        if len(text)<100 or sum(bool(line.strip()) for line in text.splitlines())<5:return None
        return dict(title=title,artist=artist,lyrics=_clean_lyrics_text_output(text),source="database")
    except Exception:
        return None

''')
    block('async def handle_get_lyrics_by_url(', '                lrc_res = await asyncio.to_thread(_fetch_lrclib_full_lyrics_sync, title, title)', '                if lrc_res and lrc_res.get("lyrics"):', '''                lrc_res = await asyncio.to_thread(_fetch_lrclib_full_lyrics_sync, title, title, artist, (yt_info or {}).get("duration") if is_youtube_url(url) else 0)
''')
    sub('_fetch_lrclib_full_lyrics_sync, title, title)', '_fetch_lrclib_full_lyrics_sync, title, title, artist)')
    sub('_fetch_lrclib_full_lyrics_sync, base_title, base_title)', '_fetch_lrclib_full_lyrics_sync, base_title, base_title, performer)')
    sub('''            # Prefer official LRCLIB database FIRST (studio-accurate order, casing & stanzas) over messy fan-channel YT captions/descriptions
            if title:''','''            if yt_lyrics_fallback and re.search(r"[\\u1000-\\u109f]",yt_lyrics_fallback):
                lyrics_text=yt_lyrics_fallback
            if title and not lyrics_text:''')
    sub('''            lrc_query_primary = title if (title and clean_q.lower() in title.lower()) else clean_q''','''            artist=(top_yt or {}).get("channel") or ""
            lrc_query_primary = title if title else clean_q''')
    for arg in ("lrc_query_primary","clean_q"):
        old='_fetch_lrclib_full_lyrics_sync, '+arg+', f"{clean_q} {title}")'
        sub(old,old[:-1]+", artist)")
    sub('                cand_urls = [it["url"] for it in yt_matches[:3] if it.get("url")]','                cand_urls = [top_url] if top_url else []')
    sub('                for cm_cand in yt_matches[:2]:','                for cm_cand in yt_matches[:1]:')
    block('async def handle_get_lyrics_by_url(', '                if not lyric_vid_url and title:', '                if lyric_vid_url:', '')
    health='async def handle_health(request: web.Request) -> web.Response:\n    return web.json_response(\n        {'
    if health in src:
        sub(health,health+'\n            "build": "R7",')
    # Inline articles accept a thumbnail. Telegram controls the icon for cached audio.
    sub('    app.router.add_post("/api/library",shared_library.endpoint)', '''    app.router.add_post("/api/library",shared_library.endpoint)
    import inline_search
    app.router.add_get(inline_search.ICON_PATH, inline_search.icon)
    app.router.add_get("/mmvs-sw.js",_mm_worker_script)''')
    block('async def handle_inline_query(', '    results = []', '    # Case A:', '''    import inline_search
    results = []
    if not query:
        results.append(inline_search.hint(WEBAPP_URL,bot_uname))
        signature=bot_signature()
        with cache_lock:
            results.extend(inline_search.recent(media_cache,bot_uname,signature))
        try:
            await inline_query.answer(results,cache_time=5,is_personal=True)
        except Exception as exc:
            print("[Inline hint]",type(exc).__name__)
        return

''')
    block('async def handle_inline_query(', '    # Case B:', '_mm_live = {}', '''    # Name results always have a cover and never depend on sequential cache lookups.
    failed=False
    try:
        async with asyncio.timeout(8.5):
            async with extract_semaphore:
                items=await asyncio.to_thread(_mm_tracks,query,8)
    except Exception as exc:
        print("[Inline search]",type(exc).__name__)
        failed=True
        items=[]

    seen=set()
    for item in items:
        url=item.get("url") or ""
        if not is_youtube_url(url): continue
        vid=extract_youtube_id(url)
        if not vid or vid in seen: continue
        seen.add(vid)
        with cache_lock:
            cached=inline_search.has_audio(media_cache,vid)
        result=inline_search.card(vid,item,bot_uname,bot_signature(),cached)
        if result is not None: results.append(result)
    if not results: results.append(inline_search.hint(WEBAPP_URL,bot_uname,query,failed))
    try:
        await inline_query.answer(results,cache_time=0 if failed else 10,is_personal=True)
    except Exception as exc:
        print("[Inline reply]",type(exc).__name__)


''')
    # Keep the original media worker, access checks and daily quotas. Only the
    # queue can call the internal function after resolving the authenticated user.
    marker='async def handle_api_download(request: web.Request) -> web.Response:'
    pos=src.index('    raw_url = extract_first_url(',src.index(marker))
    src=src[:pos]+'''    return _mm_delivery().submit(user,payload)


async def _mm_run_download(user,payload):
'''+src[pos:]
    summary='''            "busy": _webapp_job_is_busy(user.id),
            "job": _webapp_job_get(user.id),'''
    if src.count(summary)!=2: raise ValueError("Incompatible download status handlers")
    src=src.replace(summary,'            **_mm_delivery().status(user.id),')
    sub('    app.router.add_get("/mmvs-sw.js",_mm_worker_script)', '''    app.router.add_get("/mmvs-sw.js",_mm_worker_script)
    app.on_shutdown.append(_mm_delivery().close)''')
    # Private bot buttons, deep links, linked browser and Mini App share the same FIFO.
    # Groups keep their own chat destination and reply-to behavior.
    anchor='        _, mode, quality, link_id = parts'
    pos=src.index('        if mode == "photo":',src.index(anchor,src.index('    # Download Trigger')))
    src=src[:pos]+'''        if call.message.chat.type=="private" and chat_id==user_id:
            import json as _json
            result=_mm_delivery().submit(call.from_user,dict(url=url,mode=mode,quality=quality,
                title=user_link_titles.get(link_id,"")))
            info=_json.loads(result.body)
            if not info["ok"]:
                await call.answer(info["error"],show_alert=True)
            elif not info["added"]:
                await call.answer("ဒီဖိုင် တန်းစီထားပြီးပါပြီ။")
            else:
                await call.answer(f"အလှည့် {info['position']} • ပြီးရင် ဒီမှာ ပို့ပေးမယ်။")
            return

'''+src[pos:]
    pos=src.index('        link_id = store_user_link(url)',src.index('    if payload.startswith("ytm4a_"):'))
    src=src[:pos]+'''        if chat_id==user.id:
            import json as _json
            info=_json.loads(_mm_delivery().submit(user,dict(url=url,mode="mp3",quality="m4a")).body)
            if not info["ok"]: await bot.send_message(chat_id,info["error"])
            elif info["position"]!=1: await bot.send_message(chat_id,"တန်းစီထားပြီးပါပြီ။")
            return True
'''+src[pos:]
    sub('    if user_id not in OWNER_IDS and user_id in active_user_jobs:\n        return\n',
        '    if user_id in active_user_jobs or user_id in _mm_delivery().lines:\n        return\n')
    compile(src,'bot_vps.py','exec')
    return src
