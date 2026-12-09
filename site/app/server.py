"""Berkat New: web server + API + background crawler (ROLE=web|crawler|all).

- SQLite (WAL) + FTS5 full-text search
- quick crawl (first pages of every category) every QUICK_EVERY seconds
- full crawl every FULL_EVERY seconds, removes ads that disappeared from the source
- ad details (properties, full text) fetched on demand and cached
- image proxy: berkat.ru photos resized to WebP and cached on disk
"""
from __future__ import annotations

import asyncio
import hashlib
import html
import io
import json
import os
import re
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import aiohttp
from aiohttp import web
from PIL import Image, ImageOps

import berkat_parser as bp

DATA = Path(os.environ.get("DATA_DIR", "/data"))
WEB = Path(os.environ.get("WEB_DIR", "/web"))
DB_PATH = DATA / "berkat.db"
IMG_DIR = DATA / "img"
IMG_CACHE_MAX = int(os.environ.get("IMG_CACHE_MB", "2500")) * 1024 * 1024
QUICK_EVERY = int(os.environ.get("QUICK_EVERY", "600"))
QUICK_PAGES = int(os.environ.get("QUICK_PAGES", "3"))
FULL_EVERY = int(os.environ.get("FULL_EVERY", str(6 * 3600)))
DETAIL_TTL = 6 * 3600
SITE_NAME = os.environ.get("SITE_NAME", "Berkat New")
IMG_WIDTHS = (240, 400, 640, 960)
ROLE = os.environ.get("ROLE", "all")  # all | web | crawler

pool = ThreadPoolExecutor(max_workers=2)

# ------------------------------------------------------------------ database
SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS ads(
  id INTEGER PRIMARY KEY, url TEXT, title TEXT, text TEXT, cat TEXT, sub TEXT, sub_name TEXT,
  brand TEXT, price INTEGER, price_raw TEXT, author TEXT, phone TEXT, city TEXT,
  views INTEGER DEFAULT 0, comments INTEGER DEFAULT 0, ts INTEGER, photos TEXT, nphotos INTEGER,
  pinned INTEGER DEFAULT 0, first_seen INTEGER, last_seen INTEGER,
  props TEXT, full_text TEXT, expires INTEGER, detail_ts INTEGER
);
CREATE INDEX IF NOT EXISTS ix_ts ON ads(ts DESC);
CREATE INDEX IF NOT EXISTS ix_cat_ts ON ads(cat, ts DESC);
CREATE INDEX IF NOT EXISTS ix_cat_sub_ts ON ads(cat, sub, ts DESC);
CREATE INDEX IF NOT EXISTS ix_city ON ads(city);
CREATE INDEX IF NOT EXISTS ix_price ON ads(price);
CREATE INDEX IF NOT EXISTS ix_views ON ads(views DESC);
CREATE INDEX IF NOT EXISTS ix_phone ON ads(phone);
CREATE VIRTUAL TABLE IF NOT EXISTS ads_fts USING fts5(
  title, text, brand, sub_name, content='ads', content_rowid='id',
  tokenize='unicode61 remove_diacritics 2'
);
CREATE TRIGGER IF NOT EXISTS ads_ai AFTER INSERT ON ads BEGIN
  INSERT INTO ads_fts(rowid, title, text, brand, sub_name) VALUES (new.id, new.title, new.text, new.brand, new.sub_name);
END;
CREATE TRIGGER IF NOT EXISTS ads_ad AFTER DELETE ON ads BEGIN
  INSERT INTO ads_fts(ads_fts, rowid, title, text, brand, sub_name) VALUES ('delete', old.id, old.title, old.text, old.brand, old.sub_name);
END;
CREATE TRIGGER IF NOT EXISTS ads_au AFTER UPDATE OF title, text, brand, sub_name ON ads BEGIN
  INSERT INTO ads_fts(ads_fts, rowid, title, text, brand, sub_name) VALUES ('delete', old.id, old.title, old.text, old.brand, old.sub_name);
  INSERT INTO ads_fts(rowid, title, text, brand, sub_name) VALUES (new.id, new.title, new.text, new.brand, new.sub_name);
END;
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
"""


def connect() -> sqlite3.Connection:
    con = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA cache_size=-32000")
    con.execute("PRAGMA temp_store=MEMORY")
    con.execute("PRAGMA mmap_size=268435456")
    return con


class _ThreadDB:
    """One SQLite connection per thread (WAL: readers never block the crawler's writes)."""

    def __init__(self):
        self.local = threading.local()

    def conn(self) -> sqlite3.Connection:
        c = getattr(self.local, "c", None)
        if c is None:
            c = self.local.c = connect()
        return c

    def __getattr__(self, name):
        return getattr(self.conn(), name)

    def __enter__(self):
        return self.conn().__enter__()

    def __exit__(self, *exc):
        return self.conn().__exit__(*exc)


DATA.mkdir(parents=True, exist_ok=True)
IMG_DIR.mkdir(parents=True, exist_ok=True)
db = _ThreadDB()
db.executescript(SCHEMA)
db_lock = asyncio.Lock()


def kv_get(k, default=None):
    r = db.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return json.loads(r["v"]) if r else default


def kv_set(k, v):
    with db:  # always commit: an open implicit transaction would lock out the crawler thread
        db.execute("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, json.dumps(v)))


UPSERT = """
INSERT INTO ads(id,url,title,text,cat,sub,sub_name,brand,price,price_raw,author,phone,city,views,comments,ts,
                photos,nphotos,pinned,first_seen,last_seen)
VALUES(:id,:url,:title,:text,:cat,:sub,:sub_name,:brand,:price,:price_raw,:author,:phone,:city,:views,:comments,:ts,
       :photos_json,:nphotos,:pinned,:now,:now)
ON CONFLICT(id) DO UPDATE SET
  url=excluded.url, title=excluded.title, text=excluded.text, cat=excluded.cat, sub=excluded.sub,
  sub_name=excluded.sub_name, brand=excluded.brand, price=excluded.price, price_raw=excluded.price_raw,
  author=COALESCE(excluded.author, ads.author), phone=excluded.phone, city=excluded.city, views=excluded.views,
  comments=excluded.comments, ts=COALESCE(excluded.ts, ads.ts), photos=excluded.photos, nphotos=excluded.nphotos,
  pinned=excluded.pinned, last_seen=excluded.last_seen,
  detail_ts=CASE WHEN ads.title IS NOT excluded.title OR ads.text IS NOT excluded.text THEN NULL ELSE ads.detail_ts END
"""


def save_ads(ads: list[dict]) -> int:
    now = int(time.time())
    rows = []
    seen = set()
    for a in ads:
        if a["id"] in seen:
            continue
        seen.add(a["id"])
        rows.append({**a, "photos_json": json.dumps(a["photos"], separators=(",", ":")),
                     "nphotos": len(a["photos"]), "pinned": int(a["pinned"]), "now": now})
    with db:
        db.executemany(UPSERT, rows)
    return len(rows)


# --------------------------------------------------------------- meta cache
META: dict = {}


def build_meta() -> dict:
    cats = []
    total = 0
    counts = {r["cat"]: r["n"] for r in db.execute("SELECT cat, COUNT(*) n FROM ads GROUP BY cat")}
    subs: dict[str, list] = {}
    for r in db.execute(
        "SELECT cat, sub, MAX(sub_name) name, COUNT(*) n FROM ads WHERE sub IS NOT NULL GROUP BY cat, sub ORDER BY n DESC"
    ):
        subs.setdefault(r["cat"], []).append({"slug": r["sub"], "name": r["name"], "count": r["n"]})
    for c in bp.CATEGORIES:
        n = counts.get(c["slug"], 0)
        total += n
        cats.append({**c, "count": n, "subs": subs.get(c["slug"], [])})
    cities = [
        {"name": r["city"], "count": r["n"]}
        for r in db.execute(
            "SELECT city, COUNT(*) n FROM ads WHERE city IS NOT NULL AND city<>'' GROUP BY city ORDER BY n DESC LIMIT 40"
        )
    ]
    day_ago = int(time.time()) - 86400
    fresh = db.execute("SELECT COUNT(*) FROM ads WHERE ts>=?", (day_ago,)).fetchone()[0]
    return {
        "site": SITE_NAME, "total": total, "fresh24h": fresh, "categories": cats, "cities": cities,
        "updated_at": kv_get("last_crawl_at"), "full_at": kv_get("last_full_at"),
    }


def refresh_meta():
    global META
    META = build_meta()


# ----------------------------------------------------------------- crawler
crawl_state = {"running": None, "progress": ""}


async def crawl(full: bool):
    kind = "full" if full else "quick"
    if crawl_state["running"]:
        return
    crawl_state["running"] = kind
    started = int(time.time())
    total = 0
    try:
        async with bp.Fetcher(concurrency=3 if full else 4, delay=0.2 if full else 0.05) as f:
            for c in bp.CATEGORIES:
                crawl_state["progress"] = f"{kind}: {c['name']}"
                try:
                    ads, ok, pages = await bp.crawl_category(f, c["slug"], None if full else QUICK_PAGES)
                    if ads:
                        total += await asyncio.get_running_loop().run_in_executor(pool, save_ads, ads)
                except Exception as exc:
                    print(f"[{kind}] {c['slug']} failed: {exc!r}")
                    continue
                if full and pages and ok >= pages * 0.97:
                    prev = kv_get(f"full_start:{c['slug']}")
                    if prev:
                        with db:
                            gone = db.execute("DELETE FROM ads WHERE cat=? AND last_seen<?", (c["slug"], prev)).rowcount
                        if gone:
                            print(f"[{c['slug']}] удалено исчезнувших: {gone}")
                    kv_set(f"full_start:{c['slug']}", started)
                print(f"[{kind}] {c['slug']}: {len(ads)} ads, pages {ok}/{pages}")
        with db:
            kv_set("last_crawl_at", int(time.time()))
            if full:
                kv_set("last_full_at", int(time.time()))
        refresh_meta()
        print(f"[{kind}] done: {total} ads in {int(time.time()) - started}s")
    except Exception as exc:
        print(f"[{kind}] crawl error: {exc!r}")
    finally:
        crawl_state["running"] = None
        crawl_state["progress"] = ""


async def scheduler(app=None):
    await asyncio.sleep(2)
    while True:
        try:
            last_full = kv_get("last_full_at") or 0
            if time.time() - last_full > FULL_EVERY:
                await crawl(full=True)
            else:
                await crawl(full=False)
        except Exception as exc:
            print("scheduler:", exc)
        await asyncio.sleep(QUICK_EVERY)


async def meta_refresher(app):
    """Web role: pick up fresh counters after the crawler process finishes a pass."""
    seen = kv_get("last_crawl_at")
    while True:
        await asyncio.sleep(30)
        try:
            cur = kv_get("last_crawl_at")
            if cur != seen:
                seen = cur
                cache_clear()
                await asyncio.get_running_loop().run_in_executor(pool, refresh_meta)
        except Exception as exc:
            print("meta:", exc)


async def img_janitor(app):
    while True:
        await asyncio.sleep(3600)
        try:
            await asyncio.get_running_loop().run_in_executor(pool, _clean_img_cache)
        except Exception as exc:
            print("janitor:", exc)


def _clean_img_cache():
    files = [(p.stat().st_atime, p.stat().st_size, p) for p in IMG_DIR.rglob("*.webp")]
    size = sum(f[1] for f in files)
    if size <= IMG_CACHE_MAX:
        return
    files.sort()
    for _, sz, p in files:
        p.unlink(missing_ok=True)
        size -= sz
        if size < IMG_CACHE_MAX * 0.8:
            break


# --------------------------------------------------------------------- API
CARD_COLS = "id,title,cat,sub,sub_name,brand,price,price_raw,city,views,ts,photos,nphotos,pinned"


def card(r: sqlite3.Row) -> dict:
    photos = json.loads(r["photos"] or "[]")
    return {
        "id": r["id"], "title": r["title"], "cat": r["cat"], "sub": r["sub"], "sub_name": r["sub_name"],
        "brand": r["brand"], "price": r["price"], "price_raw": r["price_raw"], "city": r["city"],
        "views": r["views"], "ts": r["ts"], "photo": photos[0][1] if photos else None,
        "nphotos": r["nphotos"], "pinned": bool(r["pinned"]),
    }


_fts_clean = re.compile(r"[^\w\s-]", re.U)


def fts_query(q: str) -> str | None:
    words = [w for w in _fts_clean.sub(" ", q.lower()).replace("-", " ").split() if w]
    if not words:
        return None
    return " ".join(f'"{w}"*' for w in words[:8])


SORTS = {
    "new": "a.ts DESC",
    "cheap": "a.price IS NULL OR a.price<100, a.price ASC, a.ts DESC",
    "expensive": "a.price IS NULL OR a.price<100, a.price DESC, a.ts DESC",
    "popular": "a.views DESC",
}


def _int(v, default=None, lo=None, hi=None):
    try:
        x = int(v)
    except (TypeError, ValueError):
        return default
    if lo is not None:
        x = max(lo, x)
    if hi is not None:
        x = min(hi, x)
    return x


def query_ads(p) -> dict:
    where, args = [], []
    cat, sub = p.get("cat"), p.get("sub")
    if cat:
        where.append("a.cat=?"); args.append(cat)
    if sub:
        where.append("a.sub=?"); args.append(sub)
    if p.get("city"):
        where.append("a.city=?"); args.append(p["city"])
    pmin, pmax = _int(p.get("min")), _int(p.get("max"))
    if pmin is not None:
        where.append("a.price>=?"); args.append(pmin)
    if pmax is not None:
        where.append("a.price<=?"); args.append(pmax)
    if p.get("photo") in ("1", "true"):
        where.append("a.nphotos>0")
    if p.get("days"):
        where.append("a.ts>=?"); args.append(int(time.time()) - _int(p.get("days"), 1, 1, 365) * 86400)
    if p.get("ids"):
        ids = [int(x) for x in str(p["ids"]).split(",")[:200] if x.isdigit()]
        where.append(f"a.id IN ({','.join('?' * len(ids)) or 'NULL'})"); args.extend(ids)
    fq = fts_query(p.get("q", ""))
    frm = "ads a"
    if fq:
        frm = "ads_fts JOIN ads a ON a.id=ads_fts.rowid"
        where.append("ads_fts MATCH ?"); args.append(fq)
    sort = p.get("sort") or ("rank" if fq else "new")
    order = "ads_fts.rank" if sort == "rank" and fq else SORTS.get(sort, SORTS["new"])
    if sort == "new" and not fq and not p.get("ids"):
        order = "a.ts DESC"
    limit = _int(p.get("limit"), 24, 1, 60)
    page = _int(p.get("page"), 1, 1, 2000)
    w = (" WHERE " + " AND ".join(where)) if where else ""
    cols = ",".join(f"a.{c}" for c in CARD_COLS.split(","))
    rows = db.execute(f"SELECT {cols} FROM {frm}{w} ORDER BY {order} LIMIT ? OFFSET ?",
                      (*args, limit, (page - 1) * limit)).fetchall()
    if page == 1 and len(rows) < limit:
        total = len(rows)
    else:
        total = db.execute(f"SELECT COUNT(*) FROM {frm}{w}", args).fetchone()[0]
    return {"items": [card(r) for r in rows], "total": total, "page": page, "limit": limit}


def json_resp(data, max_age=30):
    return web.json_response(
        data, dumps=lambda d: json.dumps(d, ensure_ascii=False, separators=(",", ":")),
        headers={"Cache-Control": f"public, max-age={max_age}"},
    )


async def api_meta(request):
    if not META:
        await asyncio.get_running_loop().run_in_executor(pool, refresh_meta)
    return json_resp({**META, "crawl": crawl_state}, 60)


async def api_ads(request):
    p = dict(request.query)
    data = await asyncio.get_running_loop().run_in_executor(pool, query_ads, p)
    return json_resp(data, 30)


_home = {"t": 0, "d": None}


def cache_clear():
    _home["t"] = 0


async def api_home(request):
    def build():
        latest = query_ads({"limit": 24, "photo": "1"})["items"]
        popular = [card(r) for r in db.execute(
            f"SELECT {CARD_COLS} FROM ads WHERE ts>=? AND nphotos>0 AND pinned=0 ORDER BY views DESC LIMIT 16",
            (int(time.time()) - 3 * 86400,))]
        cars = query_ads({"cat": "avto", "sub": "legkovye-avtomobili", "photo": "1", "limit": 12})["items"]
        realty = query_ads({"cat": "nedvizhimost", "photo": "1", "limit": 12})["items"]
        return {"latest": latest, "popular": popular, "cars": cars, "realty": realty}
    if not _home["d"] or time.time() - _home["t"] > 120:
        _home["d"] = await asyncio.get_running_loop().run_in_executor(pool, build)
        _home["t"] = time.time()
    return json_resp(_home["d"], 60)


detail_sem = asyncio.Semaphore(3)
http: aiohttp.ClientSession | None = None


async def fetch_detail(row) -> dict | None:
    async with detail_sem:
        try:
            async with http.get(row["url"], timeout=aiohttp.ClientTimeout(total=8)) as r:
                if r.status == 404:
                    return {"gone": True}
                if r.status != 200:
                    return None
                body = (await r.read()).decode("utf-8", errors="replace")
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return None
    return await asyncio.get_running_loop().run_in_executor(pool, bp.parse_detail_page, body)


def full_ad(r: sqlite3.Row) -> dict:
    d = dict(r)
    d["photos"] = json.loads(d["photos"] or "[]")
    d["props"] = json.loads(d["props"]) if d.get("props") else []
    d["pinned"] = bool(d["pinned"])
    return d


detail_jobs: dict[int, asyncio.Task] = {}


async def refresh_detail(ad_id: int, row) -> bool:
    """Fetch the ad page, store props/full text. Returns False if the ad was removed at the source."""
    det = await fetch_detail(row)
    if det and det.get("gone"):
        with db:
            db.execute("DELETE FROM ads WHERE id=?", (ad_id,))
        return False
    if det:
        photos = json.loads(row["photos"] or "[]")
        known = {big for _, big in photos}
        for big in det["photos"]:
            if big not in known:
                photos.append([big, big])
        with db:
            db.execute(
                "UPDATE ads SET props=?, full_text=?, expires=?, author=COALESCE(?,author), ts=COALESCE(?,ts),"
                " photos=?, nphotos=?, detail_ts=? WHERE id=?",
                (json.dumps(det["props"], ensure_ascii=False), det["full_text"], det["expires"], det["author"],
                 det["ts"], json.dumps(photos), len(photos), int(time.time()), ad_id))
    return True


def detail_job(ad_id: int, row) -> asyncio.Task:
    job = detail_jobs.get(ad_id)
    if job is None:
        job = asyncio.create_task(refresh_detail(ad_id, row))
        detail_jobs[ad_id] = job
        job.add_done_callback(lambda _: detail_jobs.pop(ad_id, None))
    return job


async def api_ad(request):
    """Answers instantly from the DB; ?wait=1 waits for the on-demand detail fetch (props, full text)."""
    ad_id = _int(request.match_info["id"])
    row = db.execute("SELECT * FROM ads WHERE id=?", (ad_id,)).fetchone()
    if not row:
        raise web.HTTPNotFound(text='{"error":"not found"}', content_type="application/json")
    pending = False
    if not row["detail_ts"] or time.time() - row["detail_ts"] > DETAIL_TTL:
        job = detail_job(ad_id, row)
        if request.query.get("wait") == "1":
            try:
                alive = await asyncio.wait_for(asyncio.shield(job), 9)
            except asyncio.TimeoutError:
                alive = True
            if not alive:
                raise web.HTTPGone(text='{"error":"removed"}', content_type="application/json")
            row = db.execute("SELECT * FROM ads WHERE id=?", (ad_id,)).fetchone() or row
        else:
            pending = True
    ad = full_ad(row)
    ad["pending"] = pending
    similar = [card(r) for r in db.execute(
        f"SELECT {CARD_COLS} FROM ads WHERE cat=? AND sub IS ? AND id<>? AND nphotos>0 ORDER BY ts DESC LIMIT 12",
        (row["cat"], row["sub"], ad_id))]
    same_author = []
    if row["phone"]:
        same_author = [card(r) for r in db.execute(
            f"SELECT {CARD_COLS} FROM ads WHERE phone=? AND id<>? ORDER BY ts DESC LIMIT 8", (row["phone"], ad_id))]
    return json_resp({"ad": ad, "similar": similar, "same_author": same_author}, 5 if pending else 60)


async def api_suggest(request):
    q = request.query.get("q", "")
    fq = fts_query(q)
    if not fq or len(q.strip()) < 2:
        return json_resp({"items": []})
    rows = db.execute(
        "SELECT a.id, a.title, a.cat, a.price FROM ads_fts JOIN ads a ON a.id=ads_fts.rowid "
        "WHERE ads_fts MATCH ? ORDER BY ads_fts.rank LIMIT 8", (fq,)).fetchall()
    return json_resp({"items": [dict(r) for r in rows]}, 120)


# ------------------------------------------------------------- image proxy
_img_path = re.compile(r"^upload/[\w\-./]+\.(?:jpe?g|png|gif|webp)$", re.I)
img_sem = asyncio.Semaphore(6)
img_inflight: dict[str, asyncio.Future] = {}


def _resize(raw: bytes, w: int) -> bytes:
    im = Image.open(io.BytesIO(raw))
    im = ImageOps.exif_transpose(im)
    if im.mode not in ("RGB", "RGBA"):
        im = im.convert("RGBA" if "transparency" in im.info else "RGB")
    if im.width > w:
        im = im.resize((w, max(1, round(im.height * w / im.width))), Image.LANCZOS)
    out = io.BytesIO()
    im.save(out, "WEBP", quality=76 if w <= 640 else 80, method=4)
    return out.getvalue()


async def img_proxy(request):
    path = request.match_info["path"]
    w = _int(request.query.get("w"), 640)
    w = min(IMG_WIDTHS, key=lambda x: abs(x - w))
    if not _img_path.match(path) or ".." in path:
        raise web.HTTPNotFound()
    key = hashlib.sha1(f"{path}|{w}".encode()).hexdigest()
    fp = IMG_DIR / key[:2] / f"{key}.webp"
    headers = {"Cache-Control": "public, max-age=2592000, immutable", "Content-Type": "image/webp"}
    if fp.exists():
        return web.FileResponse(fp, headers=headers)
    fut = img_inflight.get(key)
    if fut is None:
        fut = asyncio.get_running_loop().create_future()
        img_inflight[key] = fut
        try:
            async with img_sem:
                async with http.get(f"{bp.BASE_URL}/{path}", timeout=aiohttp.ClientTimeout(total=15)) as r:
                    if r.status != 200:
                        raise web.HTTPNotFound()
                    raw = await r.read()
            data = await asyncio.get_running_loop().run_in_executor(pool, _resize, raw, w)
            fp.parent.mkdir(exist_ok=True)
            tmp = fp.with_suffix(".tmp")
            tmp.write_bytes(data)
            tmp.replace(fp)
            fut.set_result(data)
        except Exception as exc:
            fut.set_exception(exc)
            fut.exception()  # mark retrieved
            raise web.HTTPNotFound() if not isinstance(exc, web.HTTPException) else exc
        finally:
            img_inflight.pop(key, None)
    else:
        try:
            data = await fut
        except Exception:
            raise web.HTTPNotFound()
    return web.Response(body=data, headers=headers)


# ------------------------------------------------------------- SPA + SEO
INDEX_TPL = ""
_index_mtime = 0.0


def load_index():
    """index.html is re-read when it changes on disk, so frontend deploys need no restart."""
    global INDEX_TPL, _index_mtime
    p = WEB / "index.html"
    m = p.stat().st_mtime
    if m != _index_mtime:
        INDEX_TPL, _index_mtime = p.read_text(encoding="utf-8"), m


def page_meta(path: str) -> tuple[str, str, str | None]:
    title = f"{SITE_NAME} — доска объявлений Ингушетии"
    desc = ("Свежие объявления Ингушетии: авто, недвижимость, работа, услуги и тысячи товаров. "
            "Удобный поиск, фильтры и обновление каждые 10 минут.")
    image = None
    m = re.match(r"^/ad/(\d+)", path)
    if m:
        r = db.execute("SELECT title, text, price_raw, city, photos FROM ads WHERE id=?", (int(m.group(1)),)).fetchone()
        if r:
            title = f"{r['title']} — {r['price_raw'] or 'цена не указана'} · {SITE_NAME}"
            desc = (f"{r['city'] + ': ' if r['city'] else ''}{r['text'] or ''}")[:220]
            photos = json.loads(r["photos"] or "[]")
            if photos:
                image = f"/img/{photos[0][1].lstrip('/')}?w=960"
    m = re.match(r"^/c/([\w-]+)(?:/([\w-]+))?", path)
    if m and m.group(1) in bp.CATEGORY_NAMES:
        name = bp.CATEGORY_NAMES[m.group(1)]
        if m.group(2):
            r = db.execute("SELECT sub_name FROM ads WHERE cat=? AND sub=? LIMIT 1", (m.group(1), m.group(2))).fetchone()
            if r and r["sub_name"]:
                name = f"{r['sub_name']} — {name}"
        title = f"{name} — объявления Ингушетии · {SITE_NAME}"
        desc = f"Объявления в категории «{name}»: актуальные цены, фото и контакты продавцов."
    return title, desc, image


async def spa(request):
    path = request.path
    title, desc, image = page_meta(path)
    host = f"{request.scheme}://{request.host}"
    meta = (
        f"<title>{html.escape(title)}</title>\n"
        f'<meta name="description" content="{html.escape(desc)}">\n'
        f'<meta property="og:title" content="{html.escape(title)}">\n'
        f'<meta property="og:description" content="{html.escape(desc)}">\n'
        f'<meta property="og:type" content="website">\n'
        f'<meta property="og:url" content="{html.escape(host + path)}">\n'
        f'<link rel="canonical" href="{html.escape(host + path)}">\n'
    )
    if image:
        meta += f'<meta property="og:image" content="{html.escape(host + image)}">\n'
    load_index()
    body = INDEX_TPL.replace("<!--META-->", meta)
    return web.Response(text=body, content_type="text/html",
                        headers={"Cache-Control": "no-cache"})


async def robots(request):
    return web.Response(text="User-agent: *\nAllow: /\n", content_type="text/plain")


@web.middleware
async def errors_mw(request, handler):
    try:
        return await handler(request)
    except web.HTTPException:
        raise
    except Exception as exc:
        print("error", request.path, repr(exc))
        return web.json_response({"error": "internal"}, status=500)


async def on_start(app):
    global http, INDEX_TPL
    load_index()
    http = aiohttp.ClientSession(headers={"User-Agent": bp.USER_AGENT, "Accept-Language": "ru-RU,ru;q=0.9"},
                                 connector=aiohttp.TCPConnector(limit=12, ttl_dns_cache=600))
    asyncio.get_running_loop().run_in_executor(pool, refresh_meta)  # don't delay startup
    app["tasks"] = [asyncio.create_task(img_janitor(app)), asyncio.create_task(meta_refresher(app))]
    if ROLE == "all":  # single-process mode (local dev); in production the crawler runs in its own container
        app["tasks"].append(asyncio.create_task(scheduler(app)))


async def on_stop(app):
    for t in app.get("tasks", []):
        t.cancel()
    if http:
        await http.close()


def make_app() -> web.Application:
    app = web.Application(middlewares=[errors_mw])
    app.router.add_get("/api/meta", api_meta)
    app.router.add_get("/api/home", api_home)
    app.router.add_get("/api/ads", api_ads)
    app.router.add_get("/api/ad/{id:\\d+}", api_ad)
    app.router.add_get("/api/suggest", api_suggest)
    app.router.add_get("/img/{path:.+}", img_proxy)
    app.router.add_get("/robots.txt", robots)
    if (WEB / "assets").exists():
        app.router.add_static("/assets", WEB / "assets")
    app.router.add_get("/", spa)
    app.router.add_get("/{tail:(c|ad|search|fav|cats)(/.*)?}", spa)
    app.on_startup.append(on_start)
    app.on_cleanup.append(on_stop)
    return app


if __name__ == "__main__":
    if ROLE == "crawler":
        asyncio.run(scheduler())
    else:
        web.run_app(make_app(), host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), access_log=None)
