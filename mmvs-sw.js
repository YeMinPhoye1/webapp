// MM Video Saver. Store only our anonymous static HTML, never Telegram launch data,
// API requests, Library responses, cookies, songs or download links.
"use strict";
const SHELL="mmvs-launch-r7";
const KEY=new URL("/",self.location.origin).href;
const KEEP_MS=7*86400000;
const TEMPORARY=new Set([500,502,503,504]);

async function savedPage(){
  try {
    const cache=await caches.open(SHELL);
    const page=await cache.match(KEY);
    if(page && Date.now()-Number(page.headers.get("X-MMVS-Saved"))<KEEP_MS) return page;
    if(page) await cache.delete(KEY);
  } catch (_) {}
  return null;
}

async function pageFromNetwork(url,timeout){
  const ctrl=new AbortController();
  const timer=setTimeout(()=>ctrl.abort(),timeout);
  try {
    // No inherited requests, fragments or session headers. Only public routes.
    const r=await fetch(url,{signal:ctrl.signal,credentials:"omit",cache:"no-store",redirect:"follow",referrerPolicy:"no-referrer"});
    if(r.redirected && new URL(r.url).origin!==self.location.origin) throw Error("external redirect");
    if(TEMPORARY.has(r.status)) throw Error("unavailable");
    if(r.status!==200 || !/^text\/html\b/i.test(r.headers.get("Content-Type")||"")) return r;
    // Also detect resets in the middle of a download, before committing a navigation.
    const bytes=await r.arrayBuffer();
    const headers=new Headers(r.headers);
    for(const key of ["content-encoding","content-length","transfer-encoding","set-cookie"]) headers.delete(key);
    const start=new TextDecoder().decode(bytes.slice(0,800));
    const end=new TextDecoder().decode(bytes.slice(-256));
    const known=start.includes("<!-- MMVS public shell R7 -->");
    if((known || start.includes("<!DOCTYPE html>") && !end.includes("</html>")) && !end.includes("<!-- MMVS shell complete -->")) throw Error("incomplete");
    if(known && new URL(r.url).origin===self.location.origin){
      headers.set("X-MMVS-Saved",String(Date.now()));
      try {
        const cache=await caches.open(SHELL);
        await cache.put(KEY,new Response(bytes.slice(0),{headers}));
      } catch (_) {} // Storage may be unavailable in a private WebView.
    }
    return new Response(bytes,{headers});
  } finally { clearTimeout(timer); }
}

self.addEventListener("install",event=>{
  event.waitUntil((async()=>{
    try { await pageFromNetwork(KEY,8000); } catch (_) {}
    await self.skipWaiting();
  })());
});
self.addEventListener("activate",event=>event.waitUntil(self.clients.claim()));

async function navigate(path){
  const backup=await savedPage();
  try { return await pageFromNetwork(path,backup?3000:7000); }
  catch (_) {
    if(backup) return backup;
    // The first attempt can have failed before the initial cache was populated.
    try { return await pageFromNetwork(path,6500); }
    catch (_) {
      return new Response('<!doctype html><html lang="my"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>MM Video Saver</title><body style="background:#08182b;color:white;text-align:center;font:15px/2 system-ui;padding:24vh 16px"><h2>MM Video Saver</h2><p>လိုင်းပြတ်သွားလို့ ဖွင့်မရသေးပါ။</p><button style="border:none;border-radius:20px;padding:12px 28px;background:#79efde;font:inherit" onclick="location.reload()">ပြန်ဖွင့်မယ်</button><script>addEventListener("online",()=>location.reload(),{once:true})</script></body></html>',
        {status:503,headers:{"Content-Type":"text/html;charset=utf-8","Cache-Control":"no-store"}});
    }
  }
}
self.addEventListener("fetch",event=>{
  const r=event.request;
  if(r.method!=="GET" || r.mode!=="navigate") return;
  const url=new URL(r.url);
  if(url.origin!==self.location.origin || url.search || !["/","/app","/index.html"].includes(url.pathname)) return;
  event.respondWith(navigate(url.pathname));
});
