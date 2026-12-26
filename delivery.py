"""One ordered download queue per authenticated Telegram chat. Runs on the bot loop."""
import asyncio
from collections import deque
from dataclasses import dataclass
import json
import logging
import secrets
from urllib.parse import urlsplit
from aiohttp import web

FORMATS = {"video": ("720","1080","480","360"), "mp3": ("m4a","320","192","128"),
           "photo": ("best",), "lyrics": ("full",), "summary": ("mm",), "clip": ("audio","video")}
PER_CHAT=20
TOTAL=160
log=logging.getLogger("mmvs.delivery")


def response(status=200, **data):
    return web.json_response(data, status=status, headers={"Cache-Control":"private, no-store","Vary":"Cookie"})


def normalize(item):
    if not isinstance(item,dict):
        raise ValueError
    mode=str(item.get("mode") or "video").lower()
    if mode not in FORMATS:
        raise ValueError
    url=str(item.get("url") or "").strip()
    u=urlsplit(url)
    if (len(url)>1500 or u.scheme not in ("https","http") or not u.hostname or u.username is not None
        or u.password is not None or any(c.isspace() or ord(c)<32 for c in url)):
        raise ValueError
    quality=str(item.get("quality") or FORMATS[mode][0]).lower()
    if quality not in FORMATS[mode]:
        raise ValueError
    data=dict(url=url,mode=mode,quality=quality,title=str(item.get("title") or "").strip()[:100])
    if mode=="clip":
        import stream_api
        data["start"],data["end"]=stream_api.clip_times(item,quality)
    return data


@dataclass
class Ticket:
    user: object
    data: dict
    valid: object
    key: tuple
    ident: str
    running: bool=False


class Delivery:
    def __init__(self,env):
        self.env=env
        self.lines={}
        self.runners={}
        self.slots=asyncio.Semaphore(12)
        self.clips=asyncio.Semaphore(2)

    def status(self,uid):
        line=self.lines.get(uid)
        env=self.env
        busy=env["_webapp_job_is_busy"](uid)
        job=env["_webapp_job_get"](uid)
        if line:
            head=line[0]
            if not (job and job.get("active") and (busy or head.running)):
                job=dict(job_id=head.ident,active=True,status="queued",progress=0,
                         label=head.data["mode"].upper(),title=head.data["title"] or "Media",
                         stage_text="ရှေ့ကအလုပ် ပြီးတာနဲ့ ဆက်လုပ်ပေးပါမယ်။" if busy and not head.running else "စတင်ပြင်ဆင်နေပါတယ်။")
            job=dict(job, waiting=len(line)-1, total=len(line))
        return dict(busy=bool(line or busy), job=job)

    def submit(self,user,payload,valid=None):
        """Validate and reserve without yielding. The recipient comes only from the verified session."""
        uid=user.id
        env=self.env
        if uid<=0 or env["is_user_banned"](uid) or (valid and not valid()):
            return response(403,ok=False,error="Telegram ချိတ်ဆက်မှုကို ပြန်စစ်ပါ။")
        if not env["check_daily_limit"](uid)[0]:
            return response(429,ok=False,error="ဒီနေ့အတွက် ဒေါင်းလုဒ် အရေအတွက် ပြည့်သွားပါပြီ။")
        try:
            if not isinstance(payload,dict): raise ValueError
            if payload.get("mode")=="batch":
                items=payload.get("items")
                if not isinstance(items,list) or not 1<=len(items)<=PER_CHAT: raise ValueError
                files=[normalize(dict(x,mode="mp3",quality="m4a")) for x in items if isinstance(x,dict)]
                if len(files)!=len(items): raise ValueError
            else:
                files=[normalize(payload)]
        except (ValueError,TypeError,OverflowError):
            return response(400,ok=False,error="လင့်ခ်၊ ဖိုင်အမျိုးအစားနဲ့ ဖြတ်မယ့်အချိန်ကို စစ်ပါ။")
        line=self.lines.get(uid,deque())
        keys={t.key for t in line}
        new=[]
        for data in files:
            key=tuple(data.get(k) for k in ("url","mode","quality","start","end"))
            if key in keys: continue
            keys.add(key)
            new.append(Ticket(user,data,valid,key,secrets.token_hex(8)))
        if len(line)+len(new)>PER_CHAT or sum(map(len,self.lines.values()))+len(new)>TOTAL:
            return response(429,ok=False,code="QUEUE_FULL",error="တန်းစီစာရင်း ပြည့်နေပါတယ်။ ဖိုင်နည်းနည်းနဲ့ ပြန်စမ်းပါ။")
        position=len(line)+1
        line.extend(new)
        self.lines[uid]=line
        if uid not in self.runners:
            self.runners[uid]=asyncio.create_task(self._drain(uid,line))
        return response(ok=True,added=len(new),position=position if new else None,**self.status(uid))

    async def _idle(self,uid):
        # process_media_request can transfer ownership to download_worker. Wait for the
        # final upload/cleanup, not just for a message or HTTP acknowledgement.
        while self.env["_webapp_job_is_busy"](uid):
            await asyncio.sleep(.25)

    def _error(self,ticket,reason):
        uid=ticket.user.id
        self.env["_webapp_job_start"](uid,ticket.data["title"],ticket.data["mode"].upper(),reason)
        self.env["_webapp_job_finish"](uid,False,reason)

    async def _drain(self,uid,line):
        try:
            while line:
                ticket=line[0]
                try:
                    await self._idle(uid)
                    async with self.slots:
                        if ticket.valid and not ticket.valid():
                            continue
                        if self.env["is_user_banned"](uid) or not await self.env["is_user_allowed"](ticket.user):
                            self._error(ticket,"Telegram အသုံးပြုခွင့်ကို ပြန်စစ်ပါ။")
                            continue
                        await self._idle(uid)
                        if ticket.valid and not ticket.valid(): continue
                        if self.env["is_user_banned"](uid) or not self.env["check_daily_limit"](uid)[0]:
                            self._error(ticket,"အသုံးပြုခွင့် သို့မဟုတ် နေ့စဉ်ကန့်သတ်ချက်ကို စစ်ပါ။")
                            continue
                        ticket.running=True
                        if ticket.data["mode"]=="clip":
                            async with self.clips:
                                if not ticket.valid or ticket.valid():
                                    await self._idle(uid)
                                    await self._clip(ticket)
                        else:
                            result=await self.env["_mm_run_download"](ticket.user,ticket.data)
                            if result.status>=400:
                                detail=json.loads(result.body)
                                self._error(ticket,detail.get("error") or "စတင်မရသေးပါ။")
                            await self._idle(uid)
                except Exception as exc:
                    log.warning("Delivery failed (%s)",type(exc).__name__)
                    if not self.env["_webapp_job_is_busy"](uid):
                        self._error(ticket,"ဖိုင်ကို ပို့မရပါ။ ပြန်စမ်းပါ။")
                finally:
                    line.popleft()
        finally:
            self.lines.pop(uid,None)
            self.runners.pop(uid,None)

    async def _clip(self,ticket):
        import stream_api
        env=self.env
        uid=ticket.user.id
        data=ticket.data
        mode=data["quality"]
        label="Video Clip" if mode=="video" else "MP3 Clip"
        env["active_user_jobs"].add(uid)
        status=None
        entry=None
        reason="Clip ဖြတ်မရသေးပါ။ လင့်ခ်နဲ့ အချိန်ကို စစ်ပါ။"
        try:
            env["_webapp_job_start"](uid,data["title"],label,"Clip ဖြတ်နေပါတယ်။")
            status=await asyncio.wait_for(env["bot"].send_message(uid,"✂️ "+label+" ဖြတ်နေပါတယ်…"),20)
            result=await stream_api.prepare_clip(dict(data,mode=mode),private=True)
            if isinstance(result,web.Response):
                reason=json.loads(result.body).get("error") or reason
                raise ValueError("Clip rejected")
            entry=result
            reason="Clip ကို Telegram ဆီ ပို့မရသေးပါ။ အချိန်ပိုတိုအောင် ဖြတ်ကြည့်ပါ။"
            env["_webapp_job_sync_text"](uid,status.message_id,"Telegram ဆီ ပို့နေပါတယ်။")
            media=env["FSInputFile"](entry["path"],filename=entry["filename"])
            if mode=="video":
                send=env["bot"].send_video(uid,video=media,supports_streaming=True)
            else:
                send=env["bot"].send_audio(uid,audio=media)
            await asyncio.wait_for(send,120)
            env["_webapp_job_finish"](uid,True,"Clip ကို Telegram ထဲ ပို့ပြီးပါပြီ။")
            try:
                env["record_download_stat"](uid)
                await asyncio.wait_for(env["bot"].delete_message(uid,status.message_id),6)
            except Exception:
                pass
        except Exception as exc:
            log.info("Clip delivery failed (%s)",type(exc).__name__)
            env["_webapp_job_finish"](uid,False,reason)
            if status:
                try: await asyncio.wait_for(env["safe_edit_text"](reason,uid,status.message_id),6)
                except Exception: pass
        finally:
            if entry: stream_api._safe_remove(entry["path"])
            env["active_user_jobs"].discard(uid)

    async def close(self,app):
        tasks=list(self.runners.values())
        for task in tasks: task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
