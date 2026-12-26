"""A private Library per verified Telegram user. Never trust a browser-provided user ID or Cloud handle."""
import asyncio
import hashlib
import json
import logging
from pathlib import Path
import re
import secrets
import sqlite3
import time
from urllib.parse import urlsplit,parse_qs
from aiohttp import web

COOKIE="__Host-mmvs_library"
LIFETIME=30*86400
PAIR_COOKIE="__Host-mmvs_pair"
LINK_TTL=300
MAX_ITEMS=200
MAX_FOLDERS=40
MAX_TRACKS=150
log=logging.getLogger("mmvs.library")
store=None

def telegram_handle(user):
    handle=str(getattr(user,"username","") or "").strip()
    return "@"+handle if re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]{0,31}",handle) else ""

def display_name(user):
    full=" ".join(str(getattr(user,key,"") or "").strip() for key in ("first_name","last_name"))
    name=" ".join(full.split())
    return name[:160] or telegram_handle(user) or "Telegram"

def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()

def clean_url(value):
    s=str(value or "").strip()
    if not s or len(s)>2048 or any(c.isspace() for c in s): return ""
    try:
        p=urlsplit(s)
        if p.scheme in ("http","https") and p.hostname and not (p.username or p.password):
            return s
    except ValueError: pass
    return ""

def media_key(url):
    p=urlsplit(url)
    h=(p.hostname or "").lower().removeprefix("www.")
    yt=""
    if h=="youtu.be": yt=p.path.strip("/")
    if h in ("youtube.com","music.youtube.com","m.youtube.com"):
        if p.path=="/watch": yt=parse_qs(p.query).get("v",[""])[0]
        elif p.path.startswith(("/shorts/","/live/","/embed/")): yt=p.path.split("/")[2]
    return "yt:"+yt if re.fullmatch(r"[a-zA-Z0-9_-]{11}",yt) else url

def tracks(items,limit):
    if not isinstance(items,list) or len(items)>limit: raise ValueError("tracks")
    out=[]; ids=set(); seen=set()
    for t in items:
        if not isinstance(t,dict): raise ValueError("track")
        u=clean_url(t.get("url"))
        if not u: raise ValueError("url")
        key=media_key(u)
        if key in seen: continue
        seen.add(key)
        tid=str(t.get("id") or "")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,12}",tid) or tid in ids: tid=secrets.token_hex(6)
        ids.add(tid)
        row=dict(id=tid,url=u,title=str(t.get("title") or u)[:180],webPayload=u)
        for field,maxlen in [("channel",120),("duration",20),("sourceKind",24)]:
            if t.get(field): row[field]=str(t[field])[:maxlen]
        for field in ("thumb","originalUrl","previewUrl"):
            if field=="thumb" and t.get("derivedCover") and key.startswith("yt:") and t.get(field)=="https://i.ytimg.com/vi/"+key[3:]+"/hqdefault.jpg":
                continue
            v=clean_url(t.get(field))
            if v: row[field]=v
        if t.get("isItunes") is True: row.update(isItunes=True,webPayload=str(t.get("webPayload") or u)[:400])
        out.append(row)
    return out

def clean_data(raw):
    if not isinstance(raw,dict): raise ValueError("data")
    fs=raw.get("folders")
    if not isinstance(fs,list) or len(fs)>MAX_FOLDERS: raise ValueError("folders")
    folders=[]; used=set()
    for f in fs:
        if not isinstance(f,dict): raise ValueError("folder")
        fid=str(f.get("id") or "")
        if not re.fullmatch(r"fld_[a-zA-Z0-9_-]{1,64}",fid) or fid in used: raise ValueError("folder")
        used.add(fid)
        folders.append(dict(id=fid,name=str(f.get("name") or "Playlist")[:40],items=tracks(f.get("items"),MAX_TRACKS)))
    return dict(favorites=tracks(raw.get("favorites"),MAX_ITEMS),folders=folders)

def response_covers(data):
    """Decorate copies only. A read never edits SQLite, the mirror or the user's source."""
    def cover(row):
        if not isinstance(row,dict) or clean_url(row.get("thumb")): return row
        alt=clean_url(row.get("thumbnail") or row.get("thumbnail_url"))
        if alt: return dict(row,thumb=alt)
        u=clean_url(row.get("url") or row.get("webPayload"))
        if not u: return row
        p=urlsplit(u)
        host=(p.hostname or "").removeprefix("www.")
        path=p.path.rstrip("/")
        v=""
        if host=="youtu.be": v=path.lstrip("/")
        elif host in ("youtube.com","m.youtube.com","music.youtube.com","youtube-nocookie.com"):
            if path=="/watch":
                values=parse_qs(p.query.replace("&amp;","&"),keep_blank_values=True).get("v",[])
                if len(values)==1: v=values[0]
            else:
                match=re.fullmatch(r"/(?:live|shorts|embed|v)/([A-Za-z0-9_-]{11})",path)
                if match: v=match[1]
        if not re.fullmatch(r"[A-Za-z0-9_-]{11}",v): return row
        return dict(row,thumb=f"https://i.ytimg.com/vi/{v}/hqdefault.jpg",derivedCover=True)
    return dict(data,favorites=[cover(t) for t in data["favorites"]],
                folders=[dict(f,items=[cover(t) for t in f["items"]]) for f in data["folders"]])

def blank():
    return dict(favorites=[],folders=[dict(id="fld_chill",name="Chill",items=[]),dict(id="fld_sad",name="Sad",items=[])])

class Store:
    def __init__(self,path,env):
        self.env=env
        self.db=sqlite3.connect(path,timeout=2.0)
        self.db.row_factory=sqlite3.Row
        self.db.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS libraries(uid INTEGER PRIMARY KEY,rev INTEGER NOT NULL,data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS link_requests(
          ref TEXT PRIMARY KEY,proof TEXT UNIQUE NOT NULL,mark TEXT NOT NULL,expires INTEGER NOT NULL,
          state TEXT NOT NULL DEFAULT 'waiting',uid INTEGER,name TEXT,handle TEXT);
        CREATE INDEX IF NOT EXISTS link_expiry ON link_requests(expires);
        CREATE TABLE IF NOT EXISTS sessions(hash TEXT PRIMARY KEY,uid INTEGER,name TEXT,expires INTEGER);
        CREATE TABLE IF NOT EXISTS pins(uid INTEGER PRIMARY KEY,mid INTEGER);
        CREATE INDEX IF NOT EXISTS session_owner ON sessions(uid);
        CREATE TABLE IF NOT EXISTS session_handles(uid INTEGER PRIMARY KEY,handle TEXT NOT NULL);
        CREATE TRIGGER IF NOT EXISTS drop_inactive_handle AFTER DELETE ON sessions
            WHEN NOT EXISTS(SELECT 1 FROM sessions WHERE uid=OLD.uid)
            BEGIN DELETE FROM session_handles WHERE uid=OLD.uid; END;
        """)
        self.checked_names=set()
        self.locks={}
        # Only already-migrated accounts override the old Firebase cache, including an intentional empty library.
        with env["users_lock"]:
            for r in self.db.execute("SELECT uid,data FROM libraries"):
                env["user_favorites"][r["uid"]]=json.loads(r["data"])["favorites"]

    def _record_profile(self,uid,name,handle):
        # Keep the existing sessions schema usable by earlier releases.
        self.db.execute("UPDATE sessions SET name=? WHERE uid=? AND name IS NOT ?",(name,uid,name))
        self.db.execute("""INSERT INTO session_handles(uid,handle)
                            SELECT ?,? WHERE EXISTS(SELECT 1 FROM sessions WHERE uid=?)
                            ON CONFLICT(uid) DO UPDATE SET handle=excluded.handle
                            WHERE handle IS NOT excluded.handle""",(uid,handle,uid))

    def refresh_name(self,user):
        name=display_name(user)
        with self.db:
            self._record_profile(user.id,name,telegram_handle(user))
        return name

    def begin(self,old):
        now=int(time.time())
        ref=secrets.token_urlsafe(18)
        proof=secrets.token_urlsafe(32)
        mark=secrets.choice("🍎🍉🥑🍓🍇🍋🍑🥕")+" "+secrets.choice("🌙🌼⭐🌈🚲🚀🎧⚽")
        with self.db:
            self.db.execute("DELETE FROM link_requests WHERE expires<=? OR proof=?",(now,digest(old)))
            self.db.execute("DELETE FROM sessions WHERE expires<=?",(now,))
            if self.db.execute("SELECT count(*) FROM link_requests").fetchone()[0]>=10000:
                raise OverflowError
            self.db.execute("INSERT INTO link_requests(ref,proof,mark,expires) VALUES (?,?,?,?)",
                            (digest(ref),digest(proof),mark,now+LINK_TTL))
        return ref,proof,mark

    def prompt(self,ref,user):
        if not re.fullmatch(r"[A-Za-z0-9_-]{24}",ref): return None
        with self.db:
            n=self.db.execute("""UPDATE link_requests SET uid=?,state='prompted'
                WHERE ref=? AND expires>? AND (state='waiting' OR (state='prompted' AND uid=?))""",
                (user.id,digest(ref),int(time.time()),user.id)).rowcount
            if n:
                return self.db.execute("SELECT mark FROM link_requests WHERE ref=?",(digest(ref),)).fetchone()[0]

    def decide(self,ref,user,approve):
        with self.db:
            n=self.db.execute("""UPDATE link_requests SET state=?, name=?, handle=?
                WHERE ref=? AND expires>? AND uid=? AND state='prompted'""",
                ("approved" if approve else "denied",display_name(user),telegram_handle(user),digest(ref),int(time.time()),user.id)).rowcount
            if n and approve:
                self._record_profile(user.id,display_name(user),telegram_handle(user))
            return n==1

    def poll(self,ref,proof,cancel=False):
        now=int(time.time())
        key=(digest(ref),digest(proof))
        with self.db:
            if cancel:
                self.db.execute("DELETE FROM link_requests WHERE ref=? AND proof=?",key)
                return "cancelled",None
            row=self.db.execute("SELECT * FROM link_requests WHERE ref=? AND proof=? AND expires>?",(*key,now)).fetchone()
            if not row: return "expired",None
            if row["state"] in ("waiting","prompted"): return row["state"],None
            # Consume exactly once in the same transaction that creates the session.
            n=self.db.execute("DELETE FROM link_requests WHERE ref=? AND proof=? AND expires>?",(*key,now)).rowcount
            if n!=1: return "expired",None
            if row["state"]!="approved" or self.env["is_user_banned"](row["uid"]):
                return "denied",None
            sid=secrets.token_urlsafe(32)
            self.db.execute("INSERT INTO sessions(hash,uid,name,expires) VALUES (?,?,?,?)",
                            (digest(sid),row["uid"],row["name"],now+LIFETIME))
            self._record_profile(row["uid"],row["name"],row["handle"])
            return "linked",sid

    def revoke(self,uid):
        with self.db:
            self.db.execute("DELETE FROM link_requests WHERE uid=?",(uid,))
            self.db.execute("DELETE FROM sessions WHERE uid=?",(uid,))

    def identity(self,sid):
        if not sid: return None
        return self.db.execute("SELECT uid,name,handle FROM sessions LEFT JOIN session_handles USING(uid) WHERE hash=? AND expires>?",(digest(sid),int(time.time()))).fetchone()

    def exit(self,sid,proof):
        with self.db:
            self.db.execute("DELETE FROM sessions WHERE hash=?",(digest(sid),))
            self.db.execute("DELETE FROM link_requests WHERE proof=?",(digest(proof),))

    def snapshot(self,uid):
        row=self.db.execute("SELECT rev,data FROM libraries WHERE uid=?",(uid,)).fetchone()
        if row: return row["rev"],json.loads(row["data"])
        data=blank()
        with self.env["users_lock"]: data["favorites"]=list(self.env["user_favorites"].get(uid,[]))
        return 0,data

    def commit(self,uid,data,rev):
        data=clean_data(data)
        raw=json.dumps(data,ensure_ascii=False,separators=(",",":"))
        if len(raw.encode())>850000: raise ValueError("size")
        with self.db:
            if rev==0:
                n=self.db.execute("INSERT OR IGNORE INTO libraries VALUES (?,1,?)",(uid,raw)).rowcount
            else:
                n=self.db.execute("UPDATE libraries SET rev=rev+1,data=? WHERE uid=? AND rev=?",(raw,uid,rev)).rowcount
            if n!=1: return None
        return data

    def update_from_bot(self,uid,items):
        # Mutating Telegram commands run on the event loop before their first await.
        row=self.db.execute("SELECT rev,data FROM libraries WHERE uid=?",(uid,)).fetchone()
        rev,data=(row["rev"],json.loads(row["data"])) if row else (0,blank())
        data["favorites"]=items
        return self.commit(uid,data,rev)

    def backup(self,uid,items):
        if self.env.get("firestore_db") is not None:
            async def mirror():
                lock=self.locks.setdefault(uid,asyncio.Lock())
                async with lock:
                    await asyncio.to_thread(self.env["_save_user_favorites_firestore_sync"],uid,items)
            asyncio.create_task(mirror())

    async def handle(self,request):
        def reply(status=200,**body):
            return web.json_response(dict(body,build="R7"),status=status,headers={"Cache-Control":"private, no-store","Vary":"Cookie"})
        def error(status,reason):
            return reply(status,ok=False,error=reason)
        env=self.env
        origin=request.headers.get("Origin")
        site=urlsplit(env["WEBAPP_URL"])
        if (request.headers.get("X-MMVS-Library")!="1" or request.content_type!="application/json"
            or request.headers.get("Sec-Fetch-Site")=="cross-site"
            or (origin and origin not in {site.scheme+"://"+site.netloc,"https://mmvideosaver.online","https://www.mmvideosaver.online"})):
            return error(403,"Website ကနေ ပြန်ဝင်ပါ။")
        try:
            b=await request.json()
            if not isinstance(b,dict): raise ValueError
        except (ValueError,TypeError):
            return error(400,"Invalid data")
        op=b.get("op")
        sid=request.cookies.get(COOKIE,"")
        new=None
        if request.headers.get("X-Telegram-Init-Data"):
            if op not in ("read","save","revoke"): return error(403,"Invalid action")
            user,err=await env["_authenticate_webapp_request"](request,require_sub=True)
            if err is not None: return err
            uid=user.id
            if op=="revoke":
                self.revoke(uid)
                return reply(ok=True)
            name,handle=self.refresh_name(user),telegram_handle(user)
        else:
            proof=request.cookies.get(PAIR_COOKIE,"")
            if op=="exit":
                self.exit(sid,proof)
                resp=reply(ok=True,linked=False)
                resp.set_cookie(COOKIE,"",secure=True,httponly=True,samesite="Lax",max_age=0,path="/")
                return resp
            ident=self.identity(sid)
            if op=="begin" and not ident:
                from stream_api import _get_client_ip,_check_rate_limit
                try:
                    if not _check_rate_limit("link:"+_get_client_ip(request)): raise OverflowError
                    ref,proof,mark=self.begin(proof)
                except OverflowError: return error(429,"တစ်မိနစ်စောင့်ပြီး ပြန်စမ်းပါ။")
                resp=reply(ok=True,ref=ref,mark=mark,ttl=LINK_TTL)
                resp.set_cookie(PAIR_COOKIE,proof,secure=True,httponly=True,samesite="Lax",max_age=LINK_TTL,path="/")
                return resp
            if op=="cancel" and ident:
                return reply(ok=True,state="linked")
            if op in ("poll","cancel") and not ident:
                ref=b.get("ref")
                if not isinstance(ref,str) or not re.fullmatch(r"[A-Za-z0-9_-]{24}",ref):
                    return error(400,"Invalid link")
                status,new=self.poll(ref,proof,op=="cancel")
                if not new: return reply(ok=True,linked=False,state=status)
                ident=self.identity(new)
            if not ident: return reply(200 if op=="read" else 401,ok=op=="read",linked=False,error="Telegram ပြန်ချိတ်ပါ။")
            uid,name,handle=ident["uid"],ident["name"],ident["handle"]
            if env["is_user_banned"](uid): return error(403,"အသုံးပြုခွင့်မရှိပါ။")
            if op in ("download","status"):
                # The cookie selects the recipient. A stale tab cannot send to a new login.
                if b.get("account")!=str(uid):
                    return error(409,"Telegram အကောင့် ပြောင်းသွားပါတယ်။ Refresh နှိပ်ပါ။")
                delivery=env["_mm_delivery"]()
                if op=="status": return reply(ok=True,**delivery.status(uid))
                from stream_api import _check_rate_limit
                if not _check_rate_limit("delivery:"+str(uid)):
                    return error(429,"ခဏစောင့်ပြီး ပြန်နှိပ်ပါ။")
                user=env["_WebAppUserProxy"](dict(id=uid,first_name=name,username=(handle or "").lstrip("@")))
                if not await env["is_user_allowed"](user):
                    return error(403,"Bot ရဲ့ Channel ကို ဝင်ထားကြောင်း စစ်ပါ။")
                def valid():
                    current=self.identity(sid)
                    return bool(current and current["uid"]==uid)
                return delivery.submit(user,b,valid)
            # Older sessions did not keep a separate display name. Fetch the profile once.
            if handle is None and env.get("bot") and uid not in self.checked_names:
                self.checked_names.add(uid)
                try:
                    profile=await asyncio.wait_for(env["bot"].get_chat(uid),2)
                    if profile.id==uid: name,handle=self.refresh_name(profile),telegram_handle(profile)
                except Exception:
                    pass
                if not self.identity(new or sid): return error(401,"Telegram ပြန်ချိတ်ပါ။")
        if op not in ("read","save","begin","poll"): return error(400,"Invalid action")
        rev,data=self.snapshot(uid)
        if op=="save":
            if b.get("account")!=str(uid) or b.get("rev")!=rev:
                return error(409,"Library ပြောင်းထားပါတယ်။ Refresh နှိပ်ပြီး ပြန်စမ်းပါ။")
            try: saved=self.commit(uid,b.get("data"),rev)
            except (ValueError,TypeError): return error(422,"စာရင်းအရွယ်အစား သို့မဟုတ် သီချင်းလင့်ခ် စစ်ပေးပါ။")
            if saved is None: return error(409,"Refresh နှိပ်ပြီး ပြန်စမ်းပါ။")
            with env["users_lock"]: env["user_favorites"][uid]=saved["favorites"]
            if data["favorites"]!=saved["favorites"]: self.backup(uid,saved["favorites"])
            rev,data=rev+1,saved
        resp=reply(ok=True,linked=True,account=str(uid),name=name,handle=handle or "",rev=rev,data=response_covers(data),
                   **(env["_mm_delivery"]().status(uid) if "_mm_delivery" in env and op!="save" else {}))
        if new: resp.set_cookie(COOKIE,new,httponly=True,secure=True,samesite="Lax",max_age=LIFETIME,path="/")
        return resp

def start(env):
    global store
    base=Path(env["__file__"]).resolve().parent
    path=base/"mmvs_library.db"
    path.touch(mode=0o600,exist_ok=True)
    store=Store(path,env)

async def endpoint(request):
    if store is None: return web.json_response({"ok":False,"error":"Library စတင်နေပါတယ်။"},status=503)
    return await store.handle(request)

async def offer(chat,user,ref,bot):
    if chat!=user.id or store is None or store.env["is_user_banned"](user.id): return
    mark=store.prompt(ref,user)
    if not mark:
        await bot.send_message(chat,"ဒီလင့်ခ်ကို သုံးလို့မရတော့ပါ။ Website ရဲ့ Library မှာ ထပ်ချိတ်ပါ။")
        return
    from aiogram.types import InlineKeyboardMarkup,InlineKeyboardButton
    keyboard=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=mark+"  အတည်ပြုမယ်",callback_data="mm_yes:"+ref)],
        [InlineKeyboardButton(text="မချိတ်တော့ဘူး",callback_data="mm_no:"+ref)]])
    await bot.send_message(chat,"ဒီ Browser နဲ့ Telegram Library ချိတ်မလား။\n\n"+mark+
        "\n\nကိုယ်တိုင် mmvideosaver.online မှာ ချိတ်ထားပြီး ဒီပုံနှစ်ခုလုံး တူမှ အတည်ပြုပါ။ "
        "ချိတ်ထားတဲ့စက်က သီချင်းစာရင်းနဲ့ Folder တွေကို ပြင်နိုင်ပြီး ဒီ Chat ထဲ ဖိုင်ဒေါင်းခိုင်းနိုင်မယ်။ "
        "တခြားသူပို့တဲ့ လင့်ခ်ဆိုရင် မချိတ်ပါနဲ့။",reply_markup=keyboard)

async def answer_link(call):
    user=call.from_user
    chat=call.message.chat
    if chat.type!="private" or user.id!=chat.id or store is None or store.env["is_user_banned"](user.id):
        await call.answer()
        return
    action,_,ref=(call.data or "").partition(":")
    approve=action=="mm_yes"
    if approve and not await store.env["is_user_allowed"](user):
        await call.answer("Channel ဝင်ပြီးမှ ပြန်နှိပ်ပါ။",show_alert=True)
        return
    if not store.decide(ref,user,approve):
        await call.answer("ဒီလင့်ခ်ကို သုံးလို့မရတော့ပါ။",show_alert=True)
        return
    note=("✅ အတည်ပြုပြီးပါပြီ။ မူလ Browser ကို ပြန်ဖွင့်လိုက်ရင် ချိတ်ပေးပါမယ်။"
          if approve else "ချိတ်ဆက်မှုကို ပယ်ဖျက်လိုက်ပါပြီ။")
    await call.answer()
    try:
        await call.message.edit_text(note)
    except Exception:
        await call.message.answer(note)

async def connect(chat,user,bot,disconnect=False):
    if user.id!=chat or not store: return
    if disconnect:
        store.revoke(chat)
        await bot.send_message(chat,"ဒီအကောင့်နဲ့ ချိတ်ထားတဲ့ Web စက်အားလုံးကို ဖြုတ်ပြီးပါပြီ။ Library ရှိနေပါသေးတယ်။")
        return
    # Redirect old bookmarks to the new flow. Never issue a copyable login code.
    await bot.send_message(chat,"ချိတ်ချင်တဲ့ Browser မှာ mmvideosaver.online ကိုဖွင့်ပြီး Library ထဲက “Telegram နဲ့ ချိတ်မယ်” ကို နှိပ်ပါ။")
