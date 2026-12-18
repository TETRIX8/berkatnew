"""Anonymous counters. Only fixed labels are accepted, never paths or user identifiers."""
import asyncio
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta
import sqlite3

from aiohttp import web
from market_stats import MSK

PAGES = dict(home="Главная", catalog="Каталог", city="Города", ad="Объявления",
             prices="Обзор цен", cars="Статья · авто", flats="Статья · квартиры", houses="Статья · дома",land="Статья · участки",other="Прочие")
SOURCES = dict(google="Google", yandex="Яндекс", direct="Без источника", internal="Внутри сайта", external="Другие сайты")
CLICKS = dict(cars="Автомобили", flats="Квартиры",houses="Дома",land="Участки")
TRACK = """<script>(() => {
if(navigator.webdriver || /bot|spider|crawler|headless/i.test(navigator.userAgent))return;
const send=s=>navigator.sendBeacon && navigator.sendBeacon('/api/market-event',s);
let source='direct',last='';
if(document.referrer)try {
 const h=new URL(document.referrer).hostname;
 source=h===location.hostname?'internal':/^(www\\.)?google\\.(ru|com)$/.test(h)?'google':/^(www\\.)?(ya\\.ru|yandex\\.(ru|com))$/.test(h)?'yandex':'external';
}catch{}
function view(){
 const p=location.pathname;
 if(last===p)return;
 last=p;
 const page=p==='/'?'home':p==='/prices'?'prices':/^\\/prices\\/(cars|flats|houses|land)$/.test(p)?p.split('/')[2]:p.startsWith('/ad/')?'ad':p.startsWith('/g/')?'city':p.startsWith('/c/')||p==='/cats'?'catalog':'other';
 send(page+':'+source);source='internal';
}
view();
addEventListener('popstate',view);
const push=history.pushState;
history.pushState=function(...args){const result=push.apply(this,args);view();return result};
document.addEventListener('click',e=>{
 if(e.target.closest('a.action,.chart a')&&location.pathname.startsWith('/prices'))
 send('click:'+(location.pathname.split('/')[2]||document.querySelector('nav [aria-current]')?.href.split('topic=')[1]||'cars'));
},true);
})();</script>"""


def today():
    return datetime.now(MSK).date()


def save(folder, batch):
    with closing(sqlite3.connect(folder/"market-metrics.sqlite",timeout=2)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS hits(day TEXT, page TEXT, src TEXT, n INTEGER,
                    PRIMARY KEY(day,page,src))""")
        db.executemany("""INSERT INTO hits VALUES(?,?,?,?) ON CONFLICT(day,page,src)
                       DO UPDATE SET n=n+excluded.n""", [(*k,v) for k,v in batch.items()])
        db.execute("DELETE FROM hits WHERE day<?",((today()-timedelta(days=89)).isoformat(),))


def stats(folder, days):
    pages, sources, clicks = Counter(), Counter(), Counter()
    daily = {(today()-timedelta(days=i)).isoformat():[0,0,0] for i in reversed(range(days))}
    if (folder/"market-metrics.sqlite").exists():
        with closing(sqlite3.connect(folder/"market-metrics.sqlite")) as db:
            first=db.execute("SELECT MIN(day) FROM hits").fetchone()[0]
            if first:
                daily={day:v for day,v in daily.items() if day>=first}
            for day,page,src,n in db.execute("SELECT * FROM hits WHERE day>=?",(min(daily,default=""),)):
                if day not in daily:
                    continue
                if page=="click":
                    clicks[CLICKS[src]]+=n
                    daily[day][2]+=n
                else:
                    pages[PAGES[page]]+=n
                    daily[day][0]+=n
                    if src!="internal":
                        sources[SOURCES[src]]+=n
                        daily[day][1]+=n
    return pages,sources,clicks,daily


def install(app,folder,canon):
    pending=Counter()
    async def event(r):
        if r.headers.get("Origin")!=canon or not 1 <= (r.content_length or 0) <= 32:
            raise web.HTTPForbidden()
        fields=(await r.read()).decode("ascii","ignore").split(":")
        if len(fields)!=2:
            raise web.HTTPBadRequest()
        page,src=fields
        if not ((page in PAGES and src in SOURCES) or (page=="click" and src in CLICKS)):
            raise web.HTTPBadRequest()
        pending[today().isoformat(),page,src]+=1
        return web.Response(status=204,headers={"Cache-Control":"no-store"})

    async def flush():
        if pending:
            batch=pending.copy()
            pending.clear()
            try:
                await asyncio.to_thread(save,folder,batch)
            except sqlite3.Error:
                pending.update(batch)

    async def worker(app):
        stop=asyncio.Event()
        async def loop():
            while not stop.is_set():
                try:
                    await asyncio.wait_for(stop.wait(),timeout=10)
                except asyncio.TimeoutError:
                    pass
                await flush()
        task=asyncio.create_task(loop())
        yield
        stop.set()
        await task
    app.cleanup_ctx.append(worker)
    app.router.add_post("/api/market-event",event)
