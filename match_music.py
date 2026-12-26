"""Rank names before popularity. Preserve combining marks used by Myanmar script."""
import re
import unicodedata
from urllib.parse import urlsplit,parse_qs

MY = re.compile(r"[\u1000-\u109f\uaa60-\uaa7f\ua9e0-\ua9ff]")
INVISIBLE = re.compile(r"[\u200b-\u200f\u2060\ufeff]")
DIVIDER = re.compile(r"\s+[-:]\s*|[-:]\s+|[–—|•]|(?<=[\u1000-\u109f])-|-(?=[\u1000-\u109f])")
SUFFIX = re.compile(r"\s*[\[(【|•-]*\s*\b(?:official(?: music video| mv| audio| video| visualizer| lyrics? video| lyrics?)?|music video|lyrics? video|audio|lyrics|mv)\b\s*[\])】]*\s*$",re.I)
ARTIST_SUFFIX = re.compile(r"(?:\s*[-–—]?\s*(?:\btopic|\bofficial(?: artist channel)?|vevo))+$", re.I)
VARIANTS = {"cover","remix","mashup","karaoke","reaction","instrumental","tutorial","interview","shorts","slowed","nightcore","sped","reverb","parody","teaser"}

def search_text(s):
    return " ".join(INVISIBLE.sub("",unicodedata.normalize("NFC",str(s or ""))).split())[:200]

def words(s):
    s = INVISIBLE.sub("",unicodedata.normalize("NFC",str(s or ""))).lower()
    s = re.sub(r"(?<=[a-z0-9])(?=[\u1000-\u109f])|(?<=[\u1000-\u109f])(?=[a-z0-9])", " ", s)
    return " ".join("".join(c if unicodedata.category(c)[0] in "LMN" else " " for c in s).split())

def artist(s):
    return words(ARTIST_SUFFIX.sub("",str(s or "").strip()))

def clean(s):
    s=str(s or "")
    return words(SUFFIX.sub("",s)) or words(s)

def compact(s):
    # Ignore optional spaces inside Burmese text, never inside English words.
    return re.sub(r"(?<=[\u1000-\u109f]) (?=[\u1000-\u109f])","",s)

def tier(item, query, mode):
    q=compact(words(query))
    if not q: return 0
    title=str(item.get("title") or "")
    channel=compact(artist(item.get("channel") or item.get("artist")))
    parts=DIVIDER.split(title)
    names=[channel]
    if len(parts)>1:
        names.append(compact(artist(parts[0])))
        names.extend(compact(artist(x)) for x in re.split(r"\s+(?:feat\.?|ft\.?|featuring|x|&)\s+|,\s*",parts[0],flags=re.I))
    def phrase(s): return " "+q+" " in " "+s+" "
    def all_tokens(s):
        tokens=s.split()
        return all(t in tokens or (len(t)>=3 and MY.search(t) and t in s) for t in q.split())
    def myanmar(s): return len(q)>=3 and MY.search(q) and q in s
    if mode=="artist":
        if channel==q: return 6
        if q in names or len(parts)>1 and compact(clean(parts[-1]))==q: return 5
        if any(phrase(s) for s in names): return 3
        if any(all_tokens(s) for s in names): return 2
        return 1 if any(myanmar(s) for s in names) else 0
    whole=compact(words(title))
    trimmed=compact(clean(title))
    tracks=[trimmed,whole]
    if len(parts)>1:
        tracks.append(compact(clean(" ".join(parts[1:]))))
        # Some uploads place the title before the performer.
        if channel==compact(artist(clean(parts[-1]))) or (names[1]!=channel and MY.search(parts[0])):
            tracks.append(compact(clean(parts[0])))
    if q==channel: return 8
    if q in tracks: return 9
    if len(parts)>1 and q==compact(clean(parts[-1])+" "+clean(parts[0])): return 9
    if channel and q in (compact(channel+" "+trimmed),compact(trimmed+" "+channel)): return 9
    if q in names: return 6
    if len(parts)>1 and names[1]==channel and phrase(channel) and not phrase(tracks[2]): return 0
    if any(phrase(s) for s in tracks): return 7
    if all_tokens(whole) or all_tokens(whole+" "+channel): return 5
    if myanmar(whole): return 4
    return 0

def row_key(item):
    url=str(item.get("url") or "")
    if not url: return None
    try:
        p=urlsplit(url)
        host=(p.hostname or "").removeprefix("www.")
        vid=""
        if host=="youtu.be": vid=p.path.strip("/")
        elif host in {"youtube.com","m.youtube.com","music.youtube.com","youtube-nocookie.com"}:
            if p.path=="/watch": vid=parse_qs(p.query).get("v",[""])[0]
            elif p.path.startswith(("/live/","/embed/","/shorts/","/v/")): vid=p.path.split("/")[2]
        if re.fullmatch(r"[a-zA-Z0-9_-]{11}",vid): return "yt:"+vid
    except ValueError: pass
    return url

def rank(items,query,mode):
    if mode=="lyrics": return items
    pool=[t for t in items if isinstance(t,dict)]
    q=words(query)
    if not q: return []
    rows=[(tier(row,q,mode),row) for row in pool]
    # A conversational ending is relaxed only when there is no literal match.
    if mode!="artist" and not any(k for k,_ in rows) and MY.search(q):
        shorter=re.sub(r"(?<=ပါ)(?:တယ်|လို့|တဲ့)$","",q)
        if shorter!=q and len(shorter)>=5:
            rows=[(tier(row,shorter,mode),row) for row in pool]
    floor=5 if mode=="artist" and any(k>=5 for k,_ in rows) else 1
    if mode!="artist" and MY.search(q) and any(k==9 for k,_ in rows): floor=7
    def unrequested(t):
        return bool((set(words(t.get("title")).split()) & VARIANTS) - set(q.split()))
    if floor==7 and any(k==9 and not unrequested(t) for k,t in rows):
        rows=[(k,t) for k,t in rows if not unrequested(t)]
    def priority(pair):
        k,t=pair
        if mode=="artist": return (-k,0)
        title=set(words(t.get("title")).split())
        variant=unrequested(t)
        if k in (6,8): return (-k+2*variant,3*variant)
        official="official" in title or bool(t.get("official")) or bool(re.search(r" - Topic$|VEVO$",str(t.get("channel","")),re.I))
        return (-k+2*variant,3*variant-int(official))
    seen=set()
    out=[]
    for k,row in sorted(rows,key=priority):
        if k<floor: continue
        key=row_key(row)
        if key and key in seen: continue
        if key: seen.add(key)
        out.append(row)
    return out
