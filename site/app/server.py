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
import urllib.parse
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
# 640px originals downloaded by the GitHub Action (photos.py), named sha1("upload/...").webp
SRC_DIR = DATA / "src"
SRC_MAX = int(os.environ.get("PHOTO_SRC_MB", "7000")) * 1024 * 1024
GH_PHOTOS = os.environ.get("GH_PHOTOS", "https://api.github.com/repos/TETRIX8/berkatnew/releases/tags/photos")
QUICK_EVERY = int(os.environ.get("QUICK_EVERY", "600"))
QUICK_PAGES = int(os.environ.get("QUICK_PAGES", "3"))
FULL_EVERY = int(os.environ.get("FULL_EVERY", str(6 * 3600)))
DETAIL_TTL = 6 * 3600
SITE_NAME = os.environ.get("SITE_NAME", "Berkat New")
IMG_WIDTHS = (240, 400, 640, 960)
ROLE = os.environ.get("ROLE", "all")  # all | web | crawler
# Data source: berkat.ru directly, or the JSON that the GitHub Action of TETRIX8/berkatnew publishes
# (parsed_data/, parser v3). "auto" = GitHub data whenever it is newer + direct crawl while berkat.ru answers.
SOURCE = os.environ.get("SOURCE", "auto")  # auto | direct | github
GITHUB_DATA = os.environ.get("GITHUB_DATA",
                             "https://raw.githubusercontent.com/TETRIX8/berkatnew/main/parsed_data").rstrip("/")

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
CREATE INDEX IF NOT EXISTS ix_city_ts ON ads(city, ts DESC);
CREATE INDEX IF NOT EXISTS ix_city_cat_ts ON ads(city, cat, ts DESC);
CREATE INDEX IF NOT EXISTS ix_city_cat_sub_ts ON ads(city, cat, sub, ts DESC);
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
SRC_DIR.mkdir(parents=True, exist_ok=True)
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
  sub_name=excluded.sub_name, price=excluded.price, price_raw=excluded.price_raw,
  author=COALESCE(excluded.author, ads.author), phone=excluded.phone, city=excluded.city, views=excluded.views,
  comments=excluded.comments, ts=COALESCE(excluded.ts, ads.ts), photos=excluded.photos, nphotos=excluded.nphotos,
  pinned=excluded.pinned, last_seen=excluded.last_seen, brand=COALESCE(excluded.brand, ads.brand),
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


ACTIVE_AD = "a.id > 0 AND trim(coalesce(a.title, '')) != '' AND (coalesce(a.expires, 0) <= 0 OR a.expires > unixepoch())"


def build_meta() -> dict:
    cats = []
    total = 0
    counts = {r["cat"]: r["n"] for r in db.execute(f"SELECT cat, COUNT(*) n FROM ads a WHERE {ACTIVE_AD} GROUP BY cat")}
    subs: dict[str, list] = {}
    for r in db.execute(
        f"SELECT cat, sub, MAX(sub_name) name, COUNT(*) n FROM ads a WHERE {ACTIVE_AD} AND sub IS NOT NULL GROUP BY cat, sub ORDER BY n DESC"
    ):
        subs.setdefault(r["cat"], []).append({"slug": r["sub"], "name": r["name"], "count": r["n"]})
    for c in bp.CATEGORIES:
        n = counts.get(c["slug"], 0)
        total += n
        cats.append({**c, "count": n, "subs": subs.get(c["slug"], [])})
    cities = [
        {"name": r["city"], "count": r["n"]}
        for r in db.execute(
            f"SELECT city, COUNT(*) n FROM ads a WHERE {ACTIVE_AD} AND city IS NOT NULL AND city<>'' GROUP BY city ORDER BY n DESC LIMIT 40"
        )
    ]
    day_ago = int(time.time()) - 86400
    fresh = db.execute(f"SELECT COUNT(*) FROM ads a WHERE {ACTIVE_AD} AND ts>=?", (day_ago,)).fetchone()[0]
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


# ------------------------------------------------- source health + GitHub data
src_state = {"down_until": 0.0}


def source_down() -> bool:
    return time.time() < src_state["down_until"]


def mark_source_down(sec=600):
    src_state["down_until"] = time.time() + sec


async def source_alive() -> bool:
    """berkat.ru blocks some server IPs: a cheap probe so we don't spend 20 min on timeouts every cycle."""
    try:
        async with aiohttp.ClientSession(headers={"User-Agent": bp.USER_AGENT}) as s:
            async with s.get(bp.BASE_URL + "/", timeout=aiohttp.ClientTimeout(total=12)) as r:
                return r.status < 500
    except Exception:
        return False


def _rel(u: str | None) -> str | None:
    if not u:
        return None
    return u[len(bp.BASE_URL):] if u.startswith(bp.BASE_URL) else u


def gh_record_to_ad(r: dict) -> dict | None:
    """parsed_data record (berkat_parser_v2.py v3 _export_record) -> the dict save_ads() expects."""
    if not r.get("id") or not r.get("title"):
        return None
    cat = (r.get("category_url") or "").rstrip("/").rsplit("/", 1)[-1]
    big, th = r.get("photos") or [], r.get("thumbs") or []
    photos = [[_rel(th[i]) if i < len(th) and th[i] else _rel(b), _rel(b)] for i, b in enumerate(big) if b]
    return {
        "id": int(r["id"]), "url": r.get("url") or f"{bp.BASE_URL}/{r['id']}.html", "title": r["title"],
        "text": r.get("description") or "", "cat": cat, "sub": r.get("subcategory_slug"),
        "sub_name": r.get("subcategory"), "brand": None, "price": r.get("price_value"),
        "price_raw": r.get("price") or None, "author": r.get("author"), "phone": r.get("phone"),
        "city": r.get("location") or None, "views": r.get("views") or 0, "comments": r.get("comments") or 0,
        "ts": r.get("published_ts"), "photos": photos, "pinned": bool(r.get("pinned")),
    }


async def crawl_github() -> bool:
    """Import the latest GitHub Action export if it is newer than what we have. True if something was imported."""
    if crawl_state["running"]:
        return False
    started = int(time.time())
    timeout = aiohttp.ClientTimeout(total=120)
    async with aiohttp.ClientSession(headers={"User-Agent": "berkatnew-importer"}) as s:
        async def get(name):
            for attempt in range(3):
                try:
                    async with s.get(f"{GITHUB_DATA}/{name}", timeout=timeout) as r:
                        if r.status == 200:
                            return json.loads(await r.read())
                        print(f"[github] {name}: HTTP {r.status}")
                except Exception as exc:
                    print(f"[github] {name}: {exc!r}")
                await asyncio.sleep(3 * (attempt + 1))
            return None

        idx = await get("index.json")
        if idx and (idx.get("version") or 0) >= 4:
            return await _github_v4(idx, get)
        if not idx or (idx.get("version") or 0) < 3:
            print("[github] index.json missing or old format (needs parser v3)")
            return False
        if idx.get("updated_at") == kv_get("github_updated_at"):
            return False
        crawl_state["running"] = "github"
        total = 0
        try:
            for c in idx.get("categories", []):
                crawl_state["progress"] = f"github: {c.get('name')}"
                ads, ok = [], 0
                for page in c.get("pages", []):
                    data = await get(f"{c['directory'].rstrip('/')}/{page}")
                    if data is None:
                        continue
                    ok += 1
                    ads += [a for a in map(gh_record_to_ad, data) if a]
                if not ads:
                    continue
                total += await asyncio.get_running_loop().run_in_executor(pool, save_ads, ads)
                cat = ads[0]["cat"]
                # the export is a full pass: ads that vanished from it are gone from the source
                src_ok = c.get("source_pages_ok") or 0
                if ok == len(c.get("pages", [])) and src_ok and src_ok >= (c.get("source_pages") or 0) * 0.97:
                    with db:
                        gone = db.execute("DELETE FROM ads WHERE cat=? AND last_seen<?", (cat, started)).rowcount
                    if gone:
                        print(f"[github] {cat}: удалено исчезнувших {gone}")
                print(f"[github] {cat}: {len(ads)} ads, files {ok}/{len(c.get('pages', []))}")
            kv_set("github_updated_at", idx.get("updated_at"))
            kv_set("last_crawl_at", int(time.time()))
            kv_set("last_full_at", int(time.time()))
            refresh_meta()
            print(f"[github] done: {total} ads from export {idx.get('updated_at')} in {int(time.time()) - started}s")
            return total > 0
        finally:
            crawl_state["running"] = None
            crawl_state["progress"] = ""


async def _github_v4(idx: dict, get) -> bool:
    """Incremental export: new.json = only new/changed ads, ids.json = ids of every live ad (weekly)."""
    did = False
    new = idx.get("new") or {}
    if new.get("updated_at") and new["updated_at"] != kv_get("gh_new_at"):
        data = await get(idx.get("files", {}).get("new", "new.json"))
        if data is not None:
            ads = [a for a in map(gh_record_to_ad, data.get("ads", [])) if a]
            n = await asyncio.get_running_loop().run_in_executor(pool, save_ads, ads) if ads else 0
            kv_set("gh_new_at", new["updated_at"])
            print(f"[github] new.json: {n} новых/обновлённых ({new['updated_at']})")
            did = True
    ids = idx.get("ids") or {}
    if ids.get("updated_at") and ids["updated_at"] != kv_get("gh_ids_at"):
        data = await get(idx.get("files", {}).get("ids", "ids.json"))
        if data is not None:
            def prune():
                gone_total = 0
                for cat, c in (data.get("categories") or {}).items():
                    live = c.get("ids") or []
                    if not live or (c.get("pages_ok") or 0) < (c.get("pages") or 1) * 0.97:
                        print(f"[github] ids {cat}: неполный проход, удаление пропущено")
                        continue
                    with db:
                        db.execute("CREATE TEMP TABLE IF NOT EXISTS live_ids(id INTEGER PRIMARY KEY)")
                        db.execute("DELETE FROM live_ids")
                        db.executemany("INSERT OR IGNORE INTO live_ids VALUES(?)", ((i,) for i in live))
                        # keep ads that appeared after the full pass started (they may be missing from it)
                        gone = db.execute("DELETE FROM ads WHERE cat=? AND id NOT IN (SELECT id FROM live_ids) "
                                          "AND first_seen < ?", (cat, int(time.time()) - 86400)).rowcount
                    gone_total += gone
                return gone_total
            gone = await asyncio.get_running_loop().run_in_executor(pool, prune)
            kv_set("gh_ids_at", ids["updated_at"])
            kv_set("last_full_at", int(time.time()))
            print(f"[github] ids.json: удалено снятых {gone}")
            did = True
    if did:
        kv_set("last_crawl_at", int(time.time()))
        refresh_meta()
    return did


async def import_photos() -> int:
    """Fetch new photo batches from the GitHub release "photos" (made by photos.py in the Action)."""
    seen = set(kv_get("photo_batches") or [])
    async with aiohttp.ClientSession(headers={"User-Agent": "berkatnew-importer",
                                              "Accept": "application/vnd.github+json"}) as s:
        async with s.get(GH_PHOTOS, timeout=aiohttp.ClientTimeout(total=30)) as r:
            if r.status != 200:
                print(f"[photos] release: HTTP {r.status}")
                return 0
            rel = await r.json()
        assets = [a for a in rel.get("assets", []) if a["name"].startswith("batch-") and a["name"] not in seen]
        total = 0
        for a in sorted(assets, key=lambda a: a["name"]):
            tmp = DATA / f"{a['name']}.part"
            try:
                async with s.get(a["browser_download_url"], timeout=aiohttp.ClientTimeout(total=900)) as r:
                    if r.status != 200:
                        print(f"[photos] {a['name']}: HTTP {r.status}")
                        continue
                    with open(tmp, "wb") as f:
                        async for chunk in r.content.iter_chunked(1 << 16):
                            f.write(chunk)
                n = await asyncio.get_running_loop().run_in_executor(pool, _unpack_photos, tmp)
                total += n
                seen.add(a["name"])
                kv_set("photo_batches", sorted(seen)[-200:])
                print(f"[photos] {a['name']}: {n} фото")
            except Exception as exc:
                print(f"[photos] {a['name']}: {exc!r}")
            finally:
                tmp.unlink(missing_ok=True)
    if total:
        await asyncio.get_running_loop().run_in_executor(pool, _clean_src)
    return total


def _unpack_photos(tar_path: Path) -> int:
    import tarfile
    n = 0
    with tarfile.open(tar_path) as tar:
        aliases = {}
        for m in tar:
            if not m.isfile():
                continue
            if m.name == "aliases.json":
                aliases = json.loads(tar.extractfile(m).read())
                continue
            k = m.name[:-5]
            if not re.fullmatch(r"[0-9a-f]{40}", k) or not m.name.endswith(".webp") or m.size > 3_000_000:
                continue
            dst = SRC_DIR / k[:2] / f"{k}.webp"
            dst.parent.mkdir(exist_ok=True)
            tmp = dst.with_suffix(".tmp")
            tmp.write_bytes(tar.extractfile(m).read())
            tmp.replace(dst)
            n += 1
        for tk, k in aliases.items():  # thumbnail path -> same picture (hard link, no extra space)
            if not (re.fullmatch(r"[0-9a-f]{40}", tk) and re.fullmatch(r"[0-9a-f]{40}", k)):
                continue
            src, dst = SRC_DIR / k[:2] / f"{k}.webp", SRC_DIR / tk[:2] / f"{tk}.webp"
            if src.exists() and not dst.exists():
                dst.parent.mkdir(exist_ok=True)
                try:
                    os.link(src, dst)
                except OSError:
                    pass
    return n


def _clean_src():
    files = [(p.stat().st_mtime, p.stat().st_size, p) for p in SRC_DIR.rglob("*.webp")]
    size = sum(f[1] for f in files)
    if size <= SRC_MAX:
        return
    files.sort()
    for _, sz, p in files:
        p.unlink(missing_ok=True)
        size -= sz
        if size < SRC_MAX * 0.9:
            break


async def scheduler(app=None):
    await asyncio.sleep(2)
    while True:
        try:
            if SOURCE in ("auto", "github"):
                await crawl_github()
                if time.time() - (kv_get("photos_checked_at") or 0) > 1200:
                    kv_set("photos_checked_at", int(time.time()))
                    try:
                        await import_photos()
                    except Exception as exc:
                        print("[photos]", exc)
            if SOURCE == "direct" or (SOURCE == "auto" and await source_alive()):
                last_full = kv_get("last_full_at") or 0
                await crawl(full=time.time() - last_full > FULL_EVERY)
            elif SOURCE == "auto":
                print("[direct] berkat.ru недоступен с сервера — данные только из GitHub")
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


def query_ads(p, *, count_total=True) -> dict:
    where, args = [ACTIVE_AD], []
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
        frm = "ads_fts CROSS JOIN ads a ON a.id=ads_fts.rowid"  # CROSS: FTS drives the loop (else 70 s with a cat filter)
        where.append("ads_fts MATCH ?"); args.append(fq)
    sort = p.get("sort") or ("rank" if fq else "new")
    order = "ads_fts.rank" if sort == "rank" and fq else SORTS.get(sort, SORTS["new"])
    if sort == "new" and not fq and not p.get("ids"):
        order = "a.ts DESC"
        if p.get("city"):
            # Without statistics SQLite may prefer ix_city + a temp sort for id > 0.
            index = "ix_city_cat_sub_ts" if cat and sub else "ix_city_cat_ts" if cat else "ix_city_ts"
            frm = f"ads a INDEXED BY {index}"
    limit = _int(p.get("limit"), 24, 1, 60)
    page = _int(p.get("page"), 1, 1, 2000)
    w = (" WHERE " + " AND ".join(where)) if where else ""
    cols = ",".join(f"a.{c}" for c in CARD_COLS.split(","))
    rows = db.execute(f"SELECT {cols} FROM {frm}{w} ORDER BY {order} LIMIT ? OFFSET ?",
                      (*args, limit, (page - 1) * limit)).fetchall()
    if not count_total:
        # SSR and home rails consume only the items. Avoid scanning every match.
        return {"items": [card(r) for r in rows]}
    if page == 1 and len(rows) < limit:
        total = len(rows)
    else:
        total = db.execute(f"SELECT COUNT(*) FROM {frm}{w}", args).fetchone()[0]
    return {"items": [card(r) for r in rows], "total": total, "page": page, "limit": limit}


def json_resp(data, max_age=30):
    return web.json_response(
        data, dumps=lambda d: json.dumps(d, ensure_ascii=False, separators=(",", ":")),
        headers={"Cache-Control": f"public, max-age={max_age}", "X-Robots-Tag": "noindex"},
    )


_photos_todo = {"at": 0, "data": None}


def _build_photos_todo(limit: int = 30000) -> list:
    """Ads whose first photo is not yet in SRC_DIR (newest first): the queue for photos.py in the Action."""
    out = []
    for r in db.execute("SELECT id, photos FROM ads WHERE nphotos>0 ORDER BY ts DESC"):
        try:
            th, big = json.loads(r["photos"])[0]
        except Exception:
            continue
        k = hashlib.sha1(big.lstrip("/").encode()).hexdigest()
        if (SRC_DIR / k[:2] / f"{k}.webp").exists():
            continue
        out.append([r["id"], bp.BASE_URL + big, bp.BASE_URL + (th or big)])
        if len(out) >= limit:
            break
    return out


async def api_photos_todo(request):
    if not _photos_todo["data"] or time.time() - _photos_todo["at"] > 600:
        _photos_todo["data"] = await asyncio.get_running_loop().run_in_executor(pool, _build_photos_todo)
        _photos_todo["at"] = time.time()
    resp = web.json_response(_photos_todo["data"], headers={"Cache-Control": "no-store", "X-Robots-Tag": "noindex"})
    resp.enable_compression()
    return resp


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
    return json_resp(await asyncio.get_running_loop().run_in_executor(pool, home_data), 60)


detail_sem = asyncio.Semaphore(3)
http: aiohttp.ClientSession | None = None


async def fetch_detail(row) -> dict | None:
    if source_down():
        return None
    async with detail_sem:
        try:
            async with http.get(row["url"], timeout=aiohttp.ClientTimeout(total=8)) as r:
                if r.status == 404:
                    return {"gone": True}
                if r.status != 200:
                    return None
                body = (await r.read()).decode("utf-8", errors="replace")
        except (aiohttp.ClientError, asyncio.TimeoutError):
            mark_source_down()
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
    return json_resp(ad_payload(row, pending), 5 if pending else 60)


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


NOIMG_SVG = (
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 400 300" preserveAspectRatio="xMidYMid slice">'
    '<style>.b{fill:url(#g)}.i{fill:none;stroke:#7d8494;stroke-width:6;stroke-linecap:round;stroke-linejoin:round;opacity:.55}'
    '.t{font:600 17px Manrope,system-ui,sans-serif;fill:#7d8494;opacity:.8}'
    '@media(prefers-color-scheme:dark){.s1{stop-color:#131a26}.s2{stop-color:#0f1520}}</style>'
    '<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop class="s1" offset="0" stop-color="#f8f6f2"/>'
    '<stop class="s2" offset="1" stop-color="#ece8df"/></linearGradient></defs>'
    '<rect class="b" width="400" height="300"/>'
    '<g class="i" transform="translate(170 104)"><rect x="0" y="10" width="60" height="44" rx="9"/>'
    '<path d="M18 10l6-9h12l6 9"/><circle cx="30" cy="32" r="11"/></g>'
    '<text class="t" x="200" y="196" text-anchor="middle">Фото скоро появится</text></svg>'
).encode()


def noimg_resp():
    return web.Response(body=NOIMG_SVG, headers={"Content-Type": "image/svg+xml", "Cache-Control": "public, max-age=300",
                                                 "X-Robots-Tag": "noindex"})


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
    sk = hashlib.sha1(path.encode()).hexdigest()
    src = SRC_DIR / sk[:2] / f"{sk}.webp"
    if src.exists():
        try:
            data = await asyncio.get_running_loop().run_in_executor(pool, _resize, src.read_bytes(), w)
            fp.parent.mkdir(exist_ok=True)
            tmp = fp.with_suffix(f".{os.getpid()}.tmp")
            tmp.write_bytes(data)
            tmp.replace(fp)
            return web.Response(body=data, headers=headers)
        except Exception as exc:
            print("src photo:", path, exc)
    original = f"{bp.BASE_URL}/{path}"
    if source_down():
        return noimg_resp()
    fut = img_inflight.get(key)
    if fut is None:
        fut = asyncio.get_running_loop().create_future()
        img_inflight[key] = fut
        try:
            async with img_sem:
                async with http.get(original, timeout=aiohttp.ClientTimeout(total=15, sock_connect=5)) as r:
                    if r.status != 200:
                        if r.status in (403, 429, 503):  # source blocks us: stop hammering it for a while
                            mark_source_down()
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
            if isinstance(exc, (aiohttp.ClientError, asyncio.TimeoutError)):
                mark_source_down()
            return noimg_resp()
        finally:
            img_inflight.pop(key, None)
    else:
        try:
            data = await fut
        except Exception:
            return noimg_resp()
    return web.Response(body=data, headers=headers)



# ------------------------------------------------------------- AI assistant «Ахмед»
# Free rule-based query understanding (category / city / price / words -> FTS search) with canned FAQ
# answers, so most messages cost nothing. If data/openrouter.key exists, a light OpenRouter model is
# asked first to turn free text into the same filters (falls back to the rules on any error).
OR_KEY_FILE = DATA / "openrouter.key"
OR_MODEL = os.environ.get("OPENROUTER_MODEL", "google/gemini-2.0-flash-lite-001")

FAQ = [
    (r"что (это|за сайт)|кто вы|о сайте|беркат нью\??$|что такое",
     "Беркат Нью — доска объявлений Ингушетии в новом формате: {total} объявлений, быстрый поиск и фильтры. "
     "Новые объявления добавляются автоматически каждый день. Регистрация не нужна 🙌"),
    (r"(как|где).{0,20}(пода|разме|добав|выстав).{0,15}объявл",
     "Подать объявление можно на berkat.ru — оно само появится и у нас, обычно в течение дня. "
     "Мы собираем объявления автоматически, поэтому отдельно у нас подавать ничего не нужно."),
    (r"(как|где).{0,20}(связ|позвон|написа|контакт|номер)",
     "Откройте объявление — там кнопки «Позвонить» и «WhatsApp» продавца. Звонок в одно касание, без регистрации ☎️"),
    (r"(удали|убрать|снять).{0,20}(объявл|мо[её])|правообладат",
     "Если это ваше объявление и его нужно убрать — напишите на {email}, удалим. "
     "Объявления, снятые на berkat.ru, исчезают у нас автоматически."),
    (r"избранн|сохрани",
     "Нажмите ♡ на карточке — объявление попадёт в «Избранное» (внизу экрана). Хранится прямо в браузере, без входа."),
    (r"(как|часто).{0,15}обновл|свеж(ие|ее)?\s*$",
     "Новые объявления подтягиваются автоматически каждый день, свежие — сверху. Хотите покажу самые новые? Напишите, что ищете 🙂"),
    (r"^(салам|ассалам|привет|здравств|добр(ый|ое|ого)|хай|ку\b)",
     "Ва алейкум ассалам! 🤝 Я Ахмед, помогу найти что нужно. Напишите, например: «Приора до 300 тысяч в Назрани»."),
    (r"^(спасибо|баркал|благодар|рахмат)",
     "Баркал и вам! 🙏 Если что-то ещё нужно — я здесь."),
]

ASSIST_CATS = [  # (regex on the message, cat, sub, keep word in the text search)
    (r"запчаст|бампер|фар[аы]|двигател|коробк", "avto", "avtozapchasti-i-prinadlezhnosti", True),
    (r"шин[аы]?\b|резин|диск[иа]?\b", "avto", "shiny-i-diski", True),
    (r"грузов|камаз|газел|спецтехн|трактор|экскават", "avto", "gruzoviki-avtobusy-spectehnika", True),
    (r"эвакуатор|грузоперевоз|такси", "avto", "transportnye-uslugi", True),
    (r"мото|скутер|квадроцикл", "avto", "moto-transport", True),
    (r"приор|лад[аы]|ваз|весту|веста|гранта|калин|нив[аы]|тойот|камри|мерседес|мерс\b|бмв|bmw|ауди|audi|хендай|хундай|"
     r"солярис|киа\b|kia|рио\b|лексус|прадо|крузак|фольксваген|поло\b|шкод|опел|рено|нисан|ниссан|митсубиси|хонд|"
     r"мазд|шевроле|гелик|жигул|семерк|девятк|четырк", "avto", "legkovye-avtomobili", True),
    (r"машин|авто(мобил)?|тачк|иномарк", "avto", "legkovye-avtomobili", False),
    (r"квартир|однушк|двушк|трешк|студи", "nedvizhimost", "kvartira", False),
    (r"\bдом\b|дома\b|домик|коттедж|особняк", "nedvizhimost", "dom", False),
    (r"участ|земл|\bсоток|сотки", "nedvizhimost", "zemelnyi-uchastok", False),
    (r"магазин|офис|помещени|склад|коммерч", "nedvizhimost", "kommercheskaja-nedvizhimost", True),
    (r"недвижим|аренд|сниму|сдам|сдаю", "nedvizhimost", None, False),
    (r"резюме|ищу работу|ищу подработ", "rabota", "ischu-rabotu", False),
    (r"ваканси|работ[ауы]|подработ|требует|нуж(ен|на|ны) (сотрудн|работ|продав|водител|повар|швея|охран)", "rabota", "vakansii", False),
    (r"айфон|iphone|самсунг|samsung|сяоми|xiaomi|редми|redmi|поко|poco|хонор|honor|телефон|смартфон", "telefony", "telefony", True),
    (r"сим.?карт|номер(а)? с паспорт|красив(ый|ые) номер", "telefony", "sim-nomera-passport", False),
    (r"ноутбук|ноут\b|макбук|macbook", "kompyuter", "noutbuki", True),
    (r"компьютер|\bпк\b|видеокарт|процессор|монитор", "kompyuter", None, True),
    (r"плейстейшн|playstation|ps[45]|xbox|приставк", "kompyuter", "igrovye-pristavki", True),
    (r"холодильник|стиральн|телевизор|кондиционер|пылесос|микроволн|плит[аы]", "bytovaja-elektronika", None, True),
    (r"диван|шкаф|кроват|кухн|стол\b|стуль|мебел", "mebel", None, True),
    (r"коров|бык|теля|телок|овц|баран|ягн|коз[аыу]|лошад|конь|кон[еи]й|скот", "selskoe-hozjaistvo", "zhivotnye", True),
    (r"куриц|кур[ыа]\b|индюк|утк|гус[ия]|цыпл|птиц", "selskoe-hozjaistvo", "pticy", True),
    (r"сено|комбикорм|ячмен|корм", "selskoe-hozjaistvo", "korma", True),
    (r"пчел|мед\b|мёд", "selskoe-hozjaistvo", "pchely", True),
    (r"бесплатн|даром|отдам|отдаю", "besplatno", None, False),
    (r"строймат|кирпич|блок[иа]?\b|цемент|песок|арматур|профлист|плитк|ремонт квартир|сантехник|электрик|сварщик|сварк", "stroitelstvo-remont", None, True),
    (r"одежд|обув|плать|куртк|костюм|кроссовк", "lichnye-veschi", "odezhda", True),
    (r"репетитор|курсы|юрист|адвокат|фотограф|тамад|праздник|свадьб", "uslugi", None, True),
]
STOP = set("хочу купить куплю продам продаю продается найди найти найдите покажи покажите ищу ищем нужна нужен нужно нужны "
           "мне нам есть ли где какие какой какая можно пожалуйста плиз в во на за до от по с со и или для под не "
           "недорого дешево дешевле дорого руб рублей рубля р тыс тысяч тысячи т млн миллион миллиона к объявления "
           "объявление объявлений ингушетии ингушетия ингушетию свежие свежий новые новый б/у бу хороший хорошая "
           "срочно цена цене ценой подешевле около примерно".split())
_assist_hits: dict[str, list[float]] = {}


def _norm_money(n: str, unit: str | None) -> int | None:
    try:
        v = float(n.replace(" ", "").replace(",", "."))
    except ValueError:
        return None
    u = (unit or "").lower()
    if u.startswith(("млн", "милл", "лям")):
        v *= 1_000_000
    elif u.startswith(("тыс", "т", "к", "косар")):
        v *= 1000
    elif v < 3000:  # «до 300» about cars/houses almost always means thousands
        v *= 1000
    return int(v)


def assist_rules(text: str) -> dict:
    t = text.lower().replace("ё", "е")
    f: dict = {}
    num = r"(\d[\d\s]*[.,]?\d*)\s*(млн|миллион\w*|лям\w*|тыс\w*|т\.?|к\b|косар\w*)?"
    m = re.search(r"(?:до|дешевле|не дороже|максимум|макс|в пределах|за)\s*" + num, t)
    if m:
        f["max"] = _norm_money(m.group(1), m.group(2))
    m = re.search(r"(?:от|дороже|минимум)\s*" + num, t)
    if m:
        f["min"] = _norm_money(m.group(1), m.group(2))
    t_noprice = re.sub(r"(?:до|дешевле|не дороже|максимум|макс|в пределах|за|от|дороже|минимум)\s*" + num, " ", t)
    for c in META.get("cities", []):
        stem = c["name"].lower().replace("ё", "е")[:max(4, len(c["name"]) - 2)]
        if re.search(r"\b" + re.escape(stem), t_noprice):
            f["city"] = c["name"]
            t_noprice = re.sub(r"\b" + re.escape(stem) + r"\w*", " ", t_noprice)
            break
    for rx, cat, sub, keep in ASSIST_CATS:
        if re.search(rx, t_noprice):
            f["cat"] = cat
            if sub:
                f["sub"] = sub
            if not keep:
                t_noprice = re.sub(r"\w*(?:" + rx + r")\w*", " ", t_noprice)
            break
    if re.search(r"свеж|нов(ые|ое|ых)|сегодня", t):
        f["days"] = "3"
    words = [w for w in re.findall(r"[a-zа-я0-9]+", t_noprice) if w not in STOP and (len(w) > 1 or w.isdigit())]
    if words:
        f["q"] = " ".join(words[:5])
    return f


async def assist_llm(text: str) -> dict | None:
    if not OR_KEY_FILE.is_file():
        return None
    cats = "; ".join(f"{c['slug']}: {c['name']} ({', '.join(s['slug'] for s in c['subs'][:12])})"
                     for c in META.get("categories", []) if c["count"])
    cities = ", ".join(c["name"] for c in META.get("cities", [])[:25])
    sys_p = ("Ты переводишь запрос покупателя с доски объявлений Ингушетии в фильтры поиска. Ответь ТОЛЬКО JSON: "
             '{"q": "2-4 ключевых слова или пусто", "cat": "slug или пусто", "sub": "slug или пусто", '
             '"city": "город из списка или пусто", "min": число или null, "max": число или null}. '
             f"Категории: {cats}. Города: {cities}. Цены в рублях («300 тыс» = 300000).")
    try:
        async with aiohttp.ClientSession() as s:
            async with s.post("https://openrouter.ai/api/v1/chat/completions", timeout=aiohttp.ClientTimeout(total=8),
                              headers={"Authorization": "Bearer " + OR_KEY_FILE.read_text().strip(),
                                       "HTTP-Referer": CANON, "X-Title": SITE_RU},
                              json={"model": OR_MODEL, "temperature": 0, "max_tokens": 120,
                                    "response_format": {"type": "json_object"},
                                    "messages": [{"role": "system", "content": sys_p},
                                                 {"role": "user", "content": text[:300]}]}) as r:
                data = await r.json(content_type=None)
        raw = data["choices"][0]["message"]["content"]
        f = json.loads(raw[raw.find("{"):raw.rfind("}") + 1])
        out = {k: f[k] for k in ("q", "cat", "sub", "city") if isinstance(f.get(k), str) and f[k].strip()}
        for k in ("min", "max"):
            if isinstance(f.get(k), (int, float)) and f[k] > 0:
                out[k] = int(f[k])
        if out.get("cat") and not find_cat(out["cat"]):
            out.pop("cat"); out.pop("sub", None)
        return out
    except Exception as exc:
        print("assistant llm:", repr(exc))
        return None


def _assist_link(f: dict) -> str:
    base = f"/c/{f['cat']}" + (f"/{f['sub']}" if f.get("sub") else "") if f.get("cat") else "/search"
    qs = {k: str(f[k]) for k in ("q", "city", "min", "max", "days") if f.get(k)}
    return base + ("?" + urllib.parse.urlencode(qs) if qs else "")


def _assist_search(f: dict) -> tuple[dict, dict]:
    p = {k: v for k, v in f.items() if k in ("q", "cat", "sub", "city", "min", "max", "days")}
    p["limit"], p["sort"] = 6, "new"
    for drop in ((), ("days",), ("q",), ("city",), ("min", "max")):  # loosen step by step until something is found
        for k in drop:
            p.pop(k, None)
        if len(p) <= 2:  # nothing left to search by: better say «not found» than show random ads
            break
        res = query_ads(dict(p))
        if res["items"]:
            return res, {k: v for k, v in p.items() if k not in ("limit", "sort")}
    return {"items": [], "total": 0}, f


def _assist_reply(f: dict, total: int, loosened: bool) -> str:
    what = []
    if f.get("sub") or f.get("cat"):
        c = find_cat(f["cat"]) if f.get("cat") else None
        s = next((x for x in c["subs"] if x["slug"] == f.get("sub")), None) if c else None
        what.append((s or c or {}).get("name", "").lower())
    if f.get("q"):
        what.append(f"«{f['q']}»")
    if f.get("city"):
        what.append(f"· город {f['city']}")
    if f.get("max"):
        what.append(f"до {fnum(f['max'])} ₽")
    if f.get("min"):
        what.append(f"от {fnum(f['min'])} ₽")
    desc = " ".join(x for x in what if x)
    if not total:
        return "Ва, ничего не нашёл 😔 Попробуйте сказать иначе — например «Приора до 300 тысяч» или «квартира в Магасе»."
    head = "Точно по запросу не нашлось, но вот похожее" if loosened else "Ва, смотрите что нашёл"
    return f"{head}{': ' + desc if desc else ''} — {n_ads(total)}. Вот самые свежие 👇"


async def api_assistant(request):
    ip = request.headers.get("X-Forwarded-For", request.remote or "").split(",")[0].strip()
    now = time.time()
    hits = [t for t in _assist_hits.get(ip, []) if now - t < 60]
    if len(hits) >= 20:
        return json_resp({"reply": "Слишком много вопросов подряд 🙂 Подождите минутку.", "items": []}, 0)
    _assist_hits[ip] = hits + [now]
    if len(_assist_hits) > 5000:
        _assist_hits.clear()
    try:
        body = await request.json()
    except Exception:
        body = {}
    text = re.sub(r"\s+", " ", str(body.get("q", ""))).strip()[:300]
    if not text:
        return json_resp({"reply": "Напишите, что ищете — например «Камри в Назрани до 2 млн».", "items": []}, 0)
    if not META:
        await asyncio.get_running_loop().run_in_executor(pool, refresh_meta)
    low = text.lower().replace("ё", "е")
    for rx, ans in FAQ:
        if re.search(rx, low):
            return json_resp({"reply": ans.format(total=fnum(META.get("total", 0)), email=CONTACT_EMAIL),
                              "items": [], "faq": True}, 0)
    f = assist_rules(text)
    if not f.get("cat") and len(text.split()) > 2:  # rules unsure -> ask the light model (only if a key is set)
        llm = await assist_llm(text)
        if llm:
            f = llm
    res, used = await asyncio.get_running_loop().run_in_executor(pool, _assist_search, f)
    loosened = set(used) != {k for k in f if k in ("q", "cat", "sub", "city", "min", "max", "days")}
    return json_resp({"reply": _assist_reply(used, res.get("total", 0), loosened), "items": res["items"],
                      "link": _assist_link(used), "total": res.get("total", 0), "filters": used}, 0)


# ------------------------------------------------------------- SPA + SEO
# Every page is server-rendered for search engines (title/description/canonical/OG/JSON-LD + real HTML
# content in <main>), and the SPA boots from the same data embedded as window.__SSR (no second request).
CANON = os.environ.get("CANONICAL_URL", "https://berkatnew.ru").rstrip("/")
CANON_HOST = CANON.split("://", 1)[1]
CONTACT_EMAIL = os.environ.get("CONTACT_EMAIL", "tetrixuno@gmail.com")
NO_PRODUCT_CATS = {"rabota", "uslugi", "poisk-lyudei-vstrechi", "islam", "besplatno"}
MSK = 3 * 3600
MONTHS = ["янв", "фев", "мар", "апр", "мая", "июн", "июл", "авг", "сен", "окт", "ноя", "дек"]
ROOT_FILES = re.compile(r"^[\w.-]+\.(?:ico|png|svg|webmanifest|html|txt)$")

INDEX_TPL = ""
_index_mtime = 0.0
_page_cache: dict[str, tuple[float, str, int]] = {}  # rendered HTML of hot pages (home), 60 s
SITE_RU = "Беркат Нью"


def load_index():
    """index.html is re-read when it changes on disk, so frontend deploys need no restart.
    style.css is inlined into the page: one render-blocking request less (PageSpeed)."""
    global INDEX_TPL, _index_mtime
    p, css = WEB / "index.html", WEB / "assets" / "style.css"
    m = p.stat().st_mtime + (css.stat().st_mtime if css.is_file() else 0)
    if m != _index_mtime:
        tpl = p.read_text(encoding="utf-8")
        if css.is_file():
            tpl = re.sub(r'<link rel="stylesheet" href="/assets/style\.css[^"]*">',
                         lambda _: "<style>" + css.read_text(encoding="utf-8") + "</style>", tpl, count=1)
        INDEX_TPL, _index_mtime = tpl, m
        _page_cache.clear()


def e(s) -> str:
    return html.escape(str(s if s is not None else ""), quote=True)


def fnum(n) -> str:
    return f"{int(n or 0):,}".replace(",", "\u00a0")


def plural(n, one, few, many) -> str:
    n = abs(int(n or 0))
    m10, m100 = n % 10, n % 100
    return one if m10 == 1 and m100 != 11 else few if 2 <= m10 <= 4 and not 12 <= m100 <= 14 else many


def n_ads(n) -> str:
    return f"{fnum(n)} {plural(n, 'объявление', 'объявления', 'объявлений')}"


def currency(ad) -> tuple[str, str]:
    raw = (ad["price_raw"] or "").lower()
    if "$" in raw or "дол" in raw:
        return " $", "USD"
    if "€" in raw or "евро" in raw:
        return " €", "EUR"
    return " ₽", "RUB"


def price_text(ad) -> str | None:
    if ad["price"] and ad["price"] >= 100:  # sellers often put 1-99 as a placeholder
        return fnum(ad["price"]) + currency(ad)[0]
    return None


def fdate(ts, long=False) -> str:
    if not ts:
        return ""
    t = time.gmtime(ts + MSK)
    s = f"{t.tm_mday} {MONTHS[t.tm_mon - 1]} {t.tm_year}"
    return s + (f" в {t.tm_hour:02d}:{t.tm_min:02d}" if long else "")


def img_url(path, w=400) -> str:
    return f"/img/{path.lstrip('/')}?w={w}" if path else ""


def clean_text(s, n=None) -> str:
    s = re.sub(r"\s+", " ", s or "").strip()
    if n and len(s) > n:
        s = s[:n].rsplit(" ", 1)[0].rstrip(",.;:-–— ") + "…"
    return s


def ld_json(obj) -> str:
    return ('<script type="application/ld+json">'
            + json.dumps(obj, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/") + "</script>")


# Headings for the most searched sections (Yandex Wordstat, Dec 2026: «беркат авто», «беркат работа/вакансии»,
# «беркат сельское хозяйство», «беркат животные», «беркат участки», «беркат квартира», «беркат бесплатно»…)
CAT_SEO = {
    "avto": "Авто и транспорт в Ингушетии — продажа машин с пробегом",
    "avto/legkovye-avtomobili": "Авто с пробегом в Ингушетии — продажа машин",
    "rabota": "Работа в Ингушетии — свежие вакансии",
    "rabota/vakansii": "Вакансии в Ингушетии — свежая работа",
    "rabota/ischu-rabotu": "Ищу работу в Ингушетии — резюме",
    "nedvizhimost": "Недвижимость в Ингушетии — квартиры, дома, участки",
    "nedvizhimost/kvartira": "Квартиры в Ингушетии — продажа и аренда",
    "nedvizhimost/dom": "Дома в Ингушетии — продажа и аренда",
    "nedvizhimost/zemelnyi-uchastok": "Земельные участки в Ингушетии",
    "selskoe-hozjaistvo": "Сельское хозяйство в Ингушетии — животные, птица, корма",
    "selskoe-hozjaistvo/zhivotnye": "Животные в Ингушетии — продажа скота",
    "telefony/telefony": "Телефоны в Ингушетии — купить бу и новые",
    "besplatno": "Бесплатные объявления Ингушетии — отдам даром",
    "raznoe": "Разное — объявления Ингушетии",
}


def top_cities(n=5) -> str:
    names = [c["name"] for c in META.get("cities", [])[:n]]
    return ", ".join(names) if names else "Магас, Назрань, Карабулак, Малгобек, Сунжа"


def find_cat(slug):
    return next((c for c in META.get("categories", []) if c["slug"] == slug), None)


def ssr_card(c: dict) -> str:
    p = price_text(c)
    photo = (f'<img src="{img_url(c["photo"], 400)}" srcset="{img_url(c["photo"], 240)} 240w, {img_url(c["photo"], 400)} 400w" '
             f'sizes="(max-width:720px) 48vw, 260px" alt="{e(c["title"])}" loading="lazy" decoding="async">'
             if c["photo"] else '<div class="noimg"></div>')
    meta = " · ".join(x for x in (c.get("city") or c.get("sub_name"), fdate(c["ts"])) if x)
    return (f'<article class="card"><div class="card-img ok">{photo}</div><div class="card-b">'
            f'<div class="price{"" if p else " none"}">{p or "Цена договорная"}</div>'
            f'<a class="card-t stretch" href="/ad/{c["id"]}">{e(c["title"])}</a>'
            f'<div class="card-m"><span>{e(meta)}</span></div></div></article>')


def grid(cards) -> str:
    return '<div class="grid">' + "".join(ssr_card(c) for c in cards) + "</div>" if cards else ""


def crumbs(items) -> tuple[str, dict]:
    """items: [(name, path)], the last one is the current page."""
    parts = ['<a href="/">Главная</a>']
    for i, (name, path) in enumerate(items):
        parts.append(f"<span>{e(name)}</span>" if i == len(items) - 1 else f'<a href="{path}">{e(name)}</a>')
    ld = {"@context": "https://schema.org", "@type": "BreadcrumbList", "itemListElement": [
        {"@type": "ListItem", "position": i + 1, "name": n, "item": CANON + p}
        for i, (n, p) in enumerate([("Главная", "/")] + list(items))]}
    return '<div class="crumbs">' + "<i>/</i>".join(parts) + "</div>", ld


def item_list(cards) -> dict:
    return {"@context": "https://schema.org", "@type": "ItemList", "itemListElement": [
        {"@type": "ListItem", "position": i + 1, "url": f"{CANON}/ad/{c['id']}", "name": c["title"]}
        for i, c in enumerate(cards)]}


def meta_payload() -> dict:
    return {**META, "crawl": crawl_state, "seo": CAT_SEO}


def home_data() -> dict:
    if not _home["d"] or time.time() - _home["t"] > 120:
        latest = query_ads({"limit": 24, "photo": "1"}, count_total=False)["items"]
        popular = [card(r) for r in db.execute(
            f"SELECT {CARD_COLS} FROM ads a WHERE {ACTIVE_AD} AND ts>=? AND nphotos>0 AND pinned=0 ORDER BY views DESC LIMIT 16",
            (int(time.time()) - 3 * 86400,))]
        cars = query_ads({"cat": "avto", "sub": "legkovye-avtomobili", "photo": "1", "limit": 12}, count_total=False)["items"]
        realty = query_ads({"cat": "nedvizhimost", "photo": "1", "limit": 12}, count_total=False)["items"]
        _home["d"], _home["t"] = {"latest": latest, "popular": popular, "cars": cars, "realty": realty}, time.time()
    return _home["d"]


def ad_payload(row, pending: bool) -> dict:
    ad_id = row["id"]
    ad = full_ad(row)
    ad["pending"] = pending
    similar = [card(r) for r in db.execute(
        f"SELECT {CARD_COLS} FROM ads a WHERE {ACTIVE_AD} AND cat=? AND sub IS ? AND id<>? AND nphotos>0 ORDER BY ts DESC LIMIT 12",
        (row["cat"], row["sub"], ad_id))]
    same_author = []
    if row["phone"]:
        same_author = [card(r) for r in db.execute(
            f"SELECT {CARD_COLS} FROM ads a WHERE {ACTIVE_AD} AND phone=? AND id<>? ORDER BY ts DESC LIMIT 8", (row["phone"], ad_id))]
    return {"ad": ad, "similar": similar, "same_author": same_author}


def new_page(**kw) -> dict:
    pg = {"status": 200, "title": f"{SITE_NAME} — доска объявлений Ингушетии", "desc": "", "image": None,
          "robots": "index, follow, max-image-preview:large", "body": "", "ld": [], "ssr": {}, "og_type": "website"}
    pg.update(kw)
    return pg


def page_404(text="Возможно, ссылка устарела или страница была удалена.", status=404, title="Страница не найдена"):
    return new_page(status=status, title=f"{title} — {SITE_NAME}", desc=text, robots="noindex, follow",
                    body=f'<div class="wrap empty"><h1>{e(title)}</h1><p>{e(text)}</p>'
                         f'<a class="btn btn-p" href="/cats">Открыть каталог</a></div>')


def rights_body() -> str:
    m = e(CONTACT_EMAIL)
    return f"""<div class="wrap page-h"><div class="crumbs"><a href="/">Главная</a><i>/</i><span>Правообладателям</span></div>
<h1>Правообладателям и контакты</h1></div>
<div class="wrap prose">
<p>{SITE_NAME} — информационный агрегатор объявлений Ингушетии. Объявления автоматически собираются из открытых
источников (сайт <a href="https://berkat.ru" target="_blank" rel="noopener nofollow">berkat.ru</a>), у каждого объявления
есть ссылка на оригинал. Ответственность за содержание объявлений несут их авторы.</p>
<h2>Как удалить материал</h2>
<p>Если вы правообладатель или автор объявления и считаете, что материал нарушает ваши права, напишите нам на
<a href="mailto:{m}"><b>{m}</b></a>. В письме укажите:</p>
<ul>
<li>ссылку на страницу {SITE_NAME} (например, <code>{e(CANON)}/ad/123456</code>);</li>
<li>какой материал нарушает права (текст, фотографии, контакты);</li>
<li>документ или иное подтверждение ваших прав на материал;</li>
<li>ваши контактные данные для ответа.</li>
</ul>
<p>Мы рассмотрим обращение и удалим материал, если права подтвердятся. Объявления, снятые с публикации на
источнике, удаляются с сайта автоматически при следующем обновлении.</p>
<h2>Контакты</h2>
<p>Электронная почта: <a href="mailto:{m}">{m}</a></p>
</div>"""


def catalog_nav(path, current, total):
    """Expose the main category sequence, without multiplying filter and city combinations."""
    last = min(2000, (total + 23) // 24)
    if last < 2:
        return ""
    # Short jumps keep deeper results reachable without walking thousands of pages.
    pages = {1, current, last}
    for step in (1, 10, 100):
        pages.update((current - step, current + step))
    links = []
    for number in sorted(p for p in pages if 1 <= p <= last):
        if number == current:
            links.append(f'<span class="chip on" aria-current="page">{number}</span>')
        else:
            url = path if number == 1 else f"{path}?page={number}"
            links.append(f'<a class="chip" href="{e(url)}" target="_self" aria-label="Страница {number}">{number}</a>')
    return ('<nav class="wrap subs" id="catalog-pages" aria-label="Страницы объявлений">'
            + "".join(links) + "</nav>")


def build_page(path: str, query: dict, row=None, gone=False) -> dict:
    total = META.get("total", 0)
    noindex_q = "noindex, follow" if query else None
    parts = [p for p in path.split("/") if p]

    if not parts:  # home
        cats = [c for c in META.get("categories", []) if c["count"]]
        data = home_data()
        body = (f'<section class="wrap page-h"><h1>Свежие объявления Ингушетии — {SITE_RU}</h1>'
                f'<p>{n_ads(total)} — транспорт, недвижимость, работа, услуги, телефоны и тысячи товаров. '
                f'Новые объявления каждый день.</p></section>'
                f'<section class="wrap sec"><div class="sec-h"><h2>Категории</h2></div><div class="cats">'
                + "".join(f'<a class="cat" href="/c/{c["slug"]}"><div><b>{e(c["name"])}</b><br>'
                          f'<small>{fnum(c["count"])}</small></div></a>' for c in cats)
                + '</div></section><section class="wrap sec"><div class="sec-h"><h2>Свежие объявления</h2></div>'
                + grid(data["latest"]) + "</section>")
        ld = [{"@context": "https://schema.org", "@type": "WebSite", "name": SITE_NAME, "alternateName": "Беркат Нью",
               "url": CANON + "/", "inLanguage": "ru-RU",
               "potentialAction": {"@type": "SearchAction", "target": CANON + "/search?q={search_term_string}",
                                   "query-input": "required name=search_term_string"}},
              {"@context": "https://schema.org", "@type": "Organization", "name": SITE_NAME, "url": CANON + "/",
               "logo": CANON + "/icon-512.png", "email": CONTACT_EMAIL,
               "contactPoint": {"@type": "ContactPoint", "email": CONTACT_EMAIL, "contactType": "customer support",
                                "availableLanguage": "Russian"}}]
        return new_page(
            title=f"{SITE_RU} — свежие объявления Ингушетии: авто, работа, недвижимость",
            desc=(f"{SITE_RU}: {n_ads(total)} Ингушетии — авто с пробегом, работа и вакансии, квартиры, дома и "
                  f"земельные участки, сельское хозяйство. Свежие объявления каждый день."),
            robots=noindex_q or "index, follow, max-image-preview:large", body=body, ld=ld,
            ssr={"/api/home": data})

    if parts[0] == "c" and len(parts) in (2, 3):
        c = find_cat(parts[1])
        sub = parts[2] if len(parts) == 3 else None
        s = next((x for x in c["subs"] if x["slug"] == sub), None) if c and sub else None
        if not c or (sub and not s):
            return page_404()
        name, count = (s["name"], s["count"]) if s else (c["name"], c["count"])
        if not count:
            return page_404()
        filters = {k: query[k] for k in ("city", "min", "max", "photo", "days", "sort", "q", "page") if k in query}
        items = query_ads({**filters, "cat": c["slug"], "sub": sub, "limit": 24}, count_total=False)["items"]
        if not items and (not filters or set(filters) == {"page"}):
            return page_404()
        seo = CAT_SEO.get(f"{c['slug']}/{sub}" if s else c["slug"])
        cr = [(c["name"], f"/c/{c['slug']}")] + ([(s["name"], f"/c/{c['slug']}/{sub}")] if s else [])
        ch, bl = crumbs(cr)
        subs = "".join(f'<a class="chip{" on" if x["slug"] == sub else ""}" href="/c/{c["slug"]}/{x["slug"]}">'
                       f'{e(x["name"])} <small>{fnum(x["count"])}</small></a>' for x in c["subs"])
        body = (f'<div class="wrap page-h">{ch}<h1>{e(seo or name + " в Ингушетии")} <small>{fnum(count)}</small></h1>'
                + (f'<div class="subs">{subs}</div>' if subs else "") + "</div>"
                + f'<div class="wrap" style="padding-bottom:30px">{grid(items)}</div>')
        parent = f" ({c['name']})" if s else ""
        return new_page(
            title=f"{seo or name + ' в Ингушетии'} — {n_ads(count)} | {SITE_RU}",
            desc=(f"{seo or name + parent + ' в Ингушетии'}: {n_ads(count)} с фото, ценами и телефонами продавцов. "
                  f"Свежие объявления каждый день — {top_cities()}."),
            robots=noindex_q or "index, follow, max-image-preview:large", body=body,
            ld=[bl, item_list(items)] if items else [bl])

    if parts[0] == "ad" and len(parts) == 2 and parts[1].isdigit():
        if gone:
            return page_404("Объявление снято с публикации автором.", 410, "Объявление снято с публикации")
        if row is None or not (row["title"] or "").strip(" "):
            return page_404("Объявление не найдено или уже снято с публикации.", 404, "Объявление не найдено")
        payload = ad_payload(row, pending=not row["detail_ts"] or time.time() - row["detail_ts"] > DETAIL_TTL)
        ad = payload["ad"]
        c = find_cat(ad["cat"]) or {"name": bp.CATEGORY_NAMES.get(ad["cat"], ad["cat"]), "slug": ad["cat"]}
        cr = [(c["name"], f"/c/{ad['cat']}")]
        if ad["sub"] and ad["sub_name"]:
            cr.append((ad["sub_name"], f"/c/{ad['cat']}/{ad['sub']}"))
        cr.append((ad["title"], f"/ad/{ad['id']}"))
        ch, bl = crumbs(cr)
        text = ad["full_text"] or ad["text"] or ""
        p = price_text(ad)
        photos = [ph[1] for ph in ad["photos"]]
        city = ad["city"] or ""
        gal = "".join(f'<img src="{img_url(ph, 960 if i == 0 else 640)}" alt="{e(ad["title"])} — фото {i + 1}"'
                      f'{"" if i == 0 else " loading=lazy"} decoding="async">' for i, ph in enumerate(photos[:10]))
        props = "".join(f'<div class="prop"><span>{e(k)}</span><b>{e(v)}</b></div>' for k, v in ad["props"])
        desc_html = "<br>".join(e(line) for line in text.splitlines())
        body = (f'<div class="wrap page-h" style="padding-bottom:12px">{ch}</div><div class="wrap ad">'
                f'<div class="ad-gal">{gal}</div><div class="ad-body">'
                + (f'<h2>Характеристики</h2><div class="props">{props}</div>' if props else "")
                + (f'<h2>Описание</h2><div class="desc">{desc_html}</div>' if text else "")
                + f'</div><aside class="ad-side"><div class="panel"><div class="ad-price">{p or "Цена не указана"}</div>'
                f'<h1 class="ad-title">{e(ad["title"])}</h1><div class="ad-meta">'
                + (f'<span class="meta-i">{e(city)}</span>' if city else "")
                + f'<span class="meta-i">Опубликовано {fdate(ad["ts"], True)}</span>'
                f'<span class="meta-i">{fnum(ad["views"])} просмотров</span></div></div>'
                f'<div class="ad-meta"><span class="meta-i">ID {ad["id"]}</span>'
                f'<a class="meta-i" href="{e(ad["url"])}" rel="noopener nofollow" target="_blank">Оригинал на berkat.ru</a>'
                f'<a class="meta-i" href="/rights">Пожаловаться</a></div></aside></div>'
                + (f'<section class="wrap sec"><div class="sec-h"><h2>Похожие объявления</h2></div>'
                   f'{grid(payload["similar"])}</section>' if payload["similar"] else ""))
        ld = [bl]
        url = f"{CANON}/ad/{ad['id']}"
        if p and ad["cat"] not in NO_PRODUCT_CATS:
            offer = {"@type": "Offer", "price": ad["price"], "priceCurrency": currency(ad)[1],
                     "availability": "https://schema.org/InStock", "url": url}
            if ad.get("expires"):
                offer["priceValidUntil"] = time.strftime("%Y-%m-%d", time.gmtime(ad["expires"] + MSK))
            if city:
                offer["areaServed"] = {"@type": "City", "name": city}
            prod = {"@context": "https://schema.org", "@type": "Product", "name": ad["title"], "sku": str(ad["id"]),
                    "category": " > ".join(n for n, _ in cr[:-1]), "offers": offer,
                    "description": clean_text(text, 500) or ad["title"]}
            if photos:
                prod["image"] = [CANON + img_url(ph, 960) for ph in photos[:6]]
            if ad.get("brand"):
                prod["brand"] = {"@type": "Brand", "name": ad["brand"]}
            ld.append(prod)
        where = f", {city}" if city else ", Ингушетия"
        title = f"{ad['title']} — {p or 'цена не указана'}{where} №{ad['id']} | {SITE_RU}"
        desc = clean_text(text, 155) or f"{ad['title']}. {c['name']}."
        if p:
            desc = clean_text(f"{p}. {desc}", 160)
        desc = clean_text(f"№{ad['id']}{where}. {desc}", 160)
        return new_page(title=title, desc=desc, body=body, ld=ld, og_type="product" if len(ld) > 1 else "website",
                        robots=noindex_q or "index, follow, max-image-preview:large",
                        image=img_url(photos[0], 960) if photos else None,
                        ssr={f"/api/ad/{ad['id']}": payload})

    if parts == ["cats"]:
        cats = [c for c in META.get("categories", []) if c["count"]]
        ch, bl = crumbs([("Каталог", "/cats")])
        body = (f'<div class="wrap page-h">{ch}<h1>Каталог объявлений <small>{fnum(total)}</small></h1></div>'
                '<div class="wrap allcats">' + "".join(
                    f'<div class="allcat"><a class="allcat-h" href="/c/{c["slug"]}"><div><b>{e(c["name"])}</b>'
                    f'<small>{n_ads(c["count"])}</small></div></a><ul>'
                    + "".join(f'<li><a href="/c/{c["slug"]}/{s["slug"]}"><span>{e(s["name"])}</span>'
                              f'<small>{fnum(s["count"])}</small></a></li>' for s in c["subs"])
                    + "</ul></div>" for c in cats) + "</div>")
        return new_page(title=f"Каталог объявлений Ингушетии — все категории | {SITE_RU}",
                        desc=f"Все категории доски объявлений Ингушетии: {n_ads(total)}. "
                             "Транспорт, недвижимость, работа, услуги, электроника, мебель и многое другое.",
                        robots=noindex_q or "index, follow", body=body, ld=[bl])

    if parts == ["rights"]:
        _, bl = crumbs([("Правообладателям", "/rights")])
        return new_page(title=f"Правообладателям и контакты — {SITE_NAME}",
                        desc=f"Как удалить объявление или материал с {SITE_NAME}: напишите на {CONTACT_EMAIL}.",
                        robots=noindex_q or "index, follow", body=rights_body(), ld=[bl])

    if parts == ["search"]:
        q = clean_text(query.get("q", ""), 80)
        return new_page(title=f"{'«' + q + '» — поиск' if q else 'Все объявления'} — {SITE_NAME}",
                        desc="Поиск по объявлениям Ингушетии.", robots="noindex, follow",
                        body=f'<div class="wrap page-h"><h1>{e("«" + q + "»" if q else "Все объявления")}</h1></div>')

    if parts == ["fav"]:
        return new_page(title=f"Избранное — {SITE_NAME}", desc="Сохранённые объявления.", robots="noindex, follow",
                        body='<div class="wrap page-h"><h1>Избранное</h1></div>')

    return page_404()


async def spa(request):
    path = request.path
    if "//" in path:
        raise web.HTTPNotFound()
    if path != "/" and path.endswith("/"):
        raise web.HTTPMovedPermanently(path.rstrip("/") + (f"?{request.query_string}" if request.query_string else ""))
    # the home page is the same for everyone: serve it from a 60 s cache (TTFB for PageSpeed / crawlers)
    cache_key = path if path == "/" and not request.query_string and request.host.split(":")[0] == CANON_HOST else None
    if cache_key:
        load_index()
        hit = _page_cache.get(cache_key)
        if hit and time.time() - hit[0] < 60:
            return web.Response(text=hit[1], status=hit[2], content_type="text/html", headers={"Cache-Control": "no-cache"})
    if not META:
        await asyncio.get_running_loop().run_in_executor(pool, refresh_meta)
    row, gone = None, False
    m = re.fullmatch(r"/ad/([0-9]{1,19})", path)
    if m:
        ad_id = int(m.group(1))
        if 0 < ad_id < 2**63 and path != f"/ad/{ad_id}":
            raise web.HTTPMovedPermanently(f"/ad/{ad_id}")
        row = db.execute("SELECT * FROM ads WHERE id=?", (ad_id,)).fetchone() if 0 < ad_id < 2**63 else None
        # SSR reads the same local snapshot for every visitor. The API refreshes details.
        gone = bool(row and row["expires"] and 0 < row["expires"] <= time.time())
    query = {k: v for k, v in request.query.items() if v}
    catalog = re.fullmatch(r"/c/[^/]+", path)
    plain_list = catalog and not (set(request.query) - {"page"})
    number = 1
    if plain_list and "page" in request.query:
        raw = request.query["page"]
        if len(request.query.getall("page")) != 1 or not re.fullmatch(r"[1-9][0-9]{0,3}", raw) or int(raw) > 2000:
            raise web.HTTPNotFound(headers={"X-Robots-Tag": "noindex"})
        number = int(raw)
        if number == 1:
            raise web.HTTPMovedPermanently(request.rel_url.with_query(None))
    pg = await asyncio.get_running_loop().run_in_executor(pool, build_page, path, query, row, gone)

    canonical = CANON + path
    if plain_list and pg["status"] == 200:
        cat = find_cat(path.split("/")[-1])
        pg["body"] += catalog_nav(path, number, cat["count"])
        if number > 1:
            canonical += f"?page={number}"
            pg["robots"] = "index, follow, max-image-preview:large"
            pg["title"] = f'{cat["name"]} в Ингушетии — страница {number} | {SITE_RU}'
            pg["desc"] = f'{cat["name"]}, страница {number}. ' + pg["desc"]
            pg["body"] = pg["body"].replace("</h1>", f" — страница {number}</h1>", 1)
    image = CANON + pg["image"] if pg["image"] else CANON + "/og.png"
    head = [
        f"<title>{e(pg['title'])}</title>",
        f'<meta name="description" content="{e(pg["desc"])}">',
        f'<meta name="robots" content="{pg["robots"]}">',
    ]
    if pg["status"] == 200:
        head.append(f'<link rel="canonical" href="{e(canonical)}">')
    head += [
        f'<meta property="og:site_name" content="{e(SITE_NAME)}">',
        '<meta property="og:locale" content="ru_RU">',
        f'<meta property="og:type" content="{pg["og_type"]}">',
        f'<meta property="og:title" content="{e(pg["title"])}">',
        f'<meta property="og:description" content="{e(pg["desc"])}">',
        f'<meta property="og:url" content="{e(canonical)}">',
        f'<meta property="og:image" content="{e(image)}">',
    ]
    if not pg["image"]:
        head += ['<meta property="og:image:width" content="1200">', '<meta property="og:image:height" content="630">']
    head += [
        f'<meta property="og:image:alt" content="{e(pg["title"])}">',
        '<meta name="twitter:card" content="summary_large_image">',
        f'<meta name="twitter:title" content="{e(pg["title"])}">',
        f'<meta name="twitter:description" content="{e(pg["desc"])}">',
        f'<meta name="twitter:image" content="{e(image)}">',
    ]
    structured = "".join(ld_json(x) for x in pg["ld"])
    ssr = {"/api/meta": meta_payload(), **pg["ssr"]}
    hydrate = ("<script>window.__SSR=" + json.dumps(ssr, ensure_ascii=False, separators=(",", ":"))
                .replace("</", "<\\/").replace("\u2028", "\\u2028").replace("\u2029", "\\u2029") + "</script>")

    load_index()
    ftr = "".join(f'<a href="/c/{c["slug"]}">{e(c["name"])}</a>' for c in META.get("categories", []) if c["count"])
    body = (INDEX_TPL.replace("<!--META-->", "\n".join(head))
            .replace('<main id="app" tabindex="-1"></main>', f'<main id="app" tabindex="-1">{pg["body"]}</main>{structured}{hydrate}')
            .replace('<div class="ftr-cols" id="ftr-cats"></div>', f'<div class="ftr-cols" id="ftr-cats">{ftr}</div>')
            .replace('<span id="year"></span>', f'<span id="year">{time.gmtime().tm_year}</span>'))
    headers = {"Cache-Control": "no-cache"}
    if request.host.split(":")[0] != CANON_HOST:
        headers["X-Robots-Tag"] = "noindex"  # temporary/technical hosts must not be indexed
    if cache_key:
        _page_cache[cache_key] = (time.time(), body, pg["status"])
    return web.Response(text=body, status=pg["status"], content_type="text/html", headers=headers)


# SEO-analytics scrapers, content harvesters and aggressive crawlers: they only eat server resources and
# copy the content; search engines and AI *search/answer* bots (which bring visitors, see /llms.txt) stay allowed.
BLOCKED_BOTS = (
    "AhrefsBot", "AhrefsSiteAudit", "SemrushBot", "SemrushBot-SA", "SiteAuditBot", "MJ12bot", "DotBot", "BLEXBot",
    "rogerbot", "SerpstatBot", "serpstatbot", "MegaIndex", "MegaIndex.ru", "LinkpadBot", "SEOkicks", "seoscanners",
    "DataForSeoBot", "Barkrowler", "BacklinksExtendedBot", "ZoominfoBot", "SeekportBot", "Seekport", "PetalBot",
    "AspiegelBot", "Bytespider", "CCBot", "Diffbot", "Omgilibot", "omgili", "ImagesiftBot", "img2dataset",
    "magpie-crawler", "Scrapy", "PiplBot", "SEOlyticsCrawler", "Linguee", "Mail.RU_Bot/Fast", "Sogou web spider",
    "Baiduspider", "YisouSpider", "360Spider", "coccocbot", "MauiBot", "TurnitinBot", "WotBox", "GrapeshotCrawler",
    "proximic", "SemanticScholarBot", "Timpibot", "VelenPublicWebCrawler", "Webzio-Extended", "ISSCyberRiskCrawler",
    "Amazonbot", "FacebookBot", "meta-externalagent", "anthropic-ai", "cohere-ai", "cohere-training-data-crawler",
)
AI_SEARCH_BOTS = ("OAI-SearchBot", "ChatGPT-User", "GPTBot", "ClaudeBot", "Claude-User", "Claude-SearchBot",
                  "PerplexityBot", "Perplexity-User", "Google-Extended", "Applebot", "Applebot-Extended",
                  "YandexAdditional", "YandexAdditionalBot", "DuckAssistBot", "MistralAI-User")


async def robots(request):
    if request.host.split(":")[0] != CANON_HOST:
        return web.Response(text="User-agent: *\nDisallow: /\n", content_type="text/plain")
    rules = "Disallow: /fav\nDisallow: /search\nAllow: /\n"
    clean = ("Clean-param: city&min&max&days&photo&sort&q /c/\n"
             "Clean-param: utm_source&utm_medium&utm_campaign&utm_content&utm_term&yclid&gclid&fbclid&from /\n")
    out = [
        "# Беркат Нью — свежие объявления Ингушетии. Краткое описание сайта для ИИ: /llms.txt\n",
        f"User-agent: *\n{rules}",
        f"User-agent: Yandex\n{rules}{clean}",
        f"User-agent: Googlebot\n{rules}",
        "User-agent: " + "\nUser-agent: ".join(AI_SEARCH_BOTS) + f"\n{rules}",
        "# парсеры, SEO-сканеры и сборщики контента\nUser-agent: " + "\nUser-agent: ".join(BLOCKED_BOTS) + "\nDisallow: /\n",
        f"Sitemap: {CANON}/sitemap.xml\n",
    ]
    return web.Response(text="\n".join(out), content_type="text/plain",
                        headers={"Cache-Control": "public, max-age=3600"})


async def llms_txt(request):
    """llms.txt (llmstxt.org): a short Markdown map of the site for AI assistants and answer engines."""
    if not META:
        await asyncio.get_running_loop().run_in_executor(pool, refresh_meta)
    cats = [c for c in META.get("categories", []) if c["count"]]
    lines = [
        f"# {SITE_RU} ({SITE_NAME})",
        "",
        f"> {SITE_RU} — доска объявлений Ингушетии: {n_ads(META.get('total', 0))} о продаже авто, квартир, домов и "
        f"земельных участков, работе и вакансиях, услугах, телефонах, сельском хозяйстве и животных. "
        f"Города: {top_cities(8)}. Новые объявления добавляются автоматически каждый день.",
        "",
        "Сайт бесплатный и без регистрации. Объявления собираются из открытых источников; у каждого есть цена, "
        "фото, город, дата и контакты продавца (телефон, WhatsApp). Ответственность за содержание несут авторы.",
        "",
        "## Главные страницы",
        "",
        f"- [Главная — свежие объявления Ингушетии]({CANON}/): популярное, авто, недвижимость, новые объявления",
        f"- [Каталог всех категорий]({CANON}/cats): все разделы и подразделы со счётчиками",
        f"- [Правообладателям и контакты]({CANON}/rights): удаление материалов, почта {CONTACT_EMAIL}",
        "",
        "## Категории",
        "",
    ]
    for c in cats:
        subs = ", ".join(f"[{s['name']}]({CANON}/c/{c['slug']}/{s['slug']})" for s in c["subs"] if s["count"])
        lines.append(f"- [{c['name']} в Ингушетии]({CANON}/c/{c['slug']}): {n_ads(c['count'])}"
                     + (f". Подразделы: {subs}" if subs else ""))
    lines += [
        "",
        "## Как устроены ссылки",
        "",
        f"- Объявление: `{CANON}/ad/<id>` — заголовок, цена, описание, фото, город, дата, телефон продавца",
        f"- Категория: `{CANON}/c/<категория>` и `{CANON}/c/<категория>/<подкатегория>`; фильтры: "
        "`?city=Назрань&min=&max=&photo=1&sort=new|cheap|expensive`",
        f"- Карта сайта со всеми объявлениями: {CANON}/sitemap.xml",
        "",
        "## Optional",
        "",
        f"- [Поиск по объявлениям]({CANON}/search?q=): например {CANON}/search?q=приора",
    ]
    return web.Response(text="\n".join(lines) + "\n", content_type="text/markdown", charset="utf-8",
                        headers={"Cache-Control": "public, max-age=3600"})


# ----------------------------------------------------------------- sitemaps
SITEMAP_CHUNK = 40000
_sm_cache: dict[str, tuple[float, bytes]] = {}


def _sm_build(name: str) -> bytes | None:
    if name == "sitemap":
        n = db.execute(f"SELECT COUNT(*) FROM ads a WHERE {ACTIVE_AD}").fetchone()[0]
        files = ["sitemap-pages.xml"] + [f"sitemap-ads-{i + 1}.xml" for i in range(-(-n // SITEMAP_CHUNK))]
        body = "".join(f"<sitemap><loc>{CANON}/{f}</loc></sitemap>" for f in files)
        return ('<?xml version="1.0" encoding="UTF-8"?>\n<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                + body + "</sitemapindex>").encode()
    if name == "sitemap-pages":
        urls = [("/", "always", "1.0"), ("/cats", "daily", "0.8"), ("/rights", "monthly", "0.2")]
        for c in META.get("categories", []):
            if c["count"]:
                urls.append((f"/c/{c['slug']}", "hourly", "0.9"))
                urls += [(f"/c/{c['slug']}/{s['slug']}", "hourly", "0.8") for s in c["subs"] if s["count"]]
        body = "".join(f"<url><loc>{e(CANON + u)}</loc><changefreq>{f}</changefreq>"
                       f"<priority>{p}</priority></url>" for u, f, p in urls)
        return ('<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                + body + "</urlset>").encode()
    m = re.fullmatch(r"sitemap-ads-([1-9][0-9]{0,8})", name)
    if m:
        k = int(m.group(1))
        rows = db.execute(f"SELECT id, photos FROM ads a WHERE {ACTIVE_AD} ORDER BY id LIMIT ? OFFSET ?",
                          (SITEMAP_CHUNK, (k - 1) * SITEMAP_CHUNK)).fetchall()
        if not rows:
            return None
        out = ['<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" '
               'xmlns:image="http://www.google.com/schemas/sitemap-image/1.1">']
        for r in rows:
            photos = json.loads(r["photos"] or "[]")
            im = (f"<image:image><image:loc>{e(CANON + img_url(photos[0][1], 960))}</image:loc></image:image>"
                  if photos else "")
            out.append(f"<url><loc>{CANON}/ad/{r['id']}</loc>{im}</url>")
        out.append("</urlset>")
        return "".join(out).encode()
    return None


async def sitemap(request):
    name = request.match_info["name"]
    if name == "sitemap-pages" and not META:
        await asyncio.get_running_loop().run_in_executor(pool, refresh_meta)
    hit = _sm_cache.get(name)
    if hit and time.time() - hit[0] < 1800:
        data = hit[1]
    else:
        data = await asyncio.get_running_loop().run_in_executor(pool, _sm_build, name)
        if data is None:
            raise web.HTTPNotFound()
        _sm_cache[name] = (time.time(), data)
    return web.Response(body=data, content_type="application/xml", charset="utf-8",
                        headers={"Cache-Control": "public, max-age=1800"})


async def root_file(request):
    """favicon, icons, og image, manifest and webmaster verification files from web/."""
    name = request.match_info["name"]
    fp = WEB / name
    if name == "index.html" or not ROOT_FILES.match(name) or not fp.is_file():
        return await spa(request)
    return web.FileResponse(fp, headers={"Cache-Control": "public, max-age=86400"})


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
    app.router.add_get("/api/photos-todo", api_photos_todo)
    app.router.add_get("/api/home", api_home)
    app.router.add_get("/api/ads", api_ads)
    app.router.add_get("/api/ad/{id:\\d+}", api_ad)
    app.router.add_get("/api/suggest", api_suggest)
    app.router.add_post("/api/assistant", api_assistant)
    app.router.add_get("/img/{path:.+}", img_proxy)
    app.router.add_get("/robots.txt", robots)
    app.router.add_get("/llms.txt", llms_txt)
    app.router.add_get("/{name:sitemap(?:-pages|-ads-\\d+)?}.xml", sitemap)
    if (WEB / "assets").exists():
        app.router.add_static("/assets", WEB / "assets")
    app.router.add_get("/", spa)
    app.router.add_get("/{name:[^/]+\\.[a-z]+}", root_file)
    app.router.add_get("/{tail:.*}", spa)
    app.on_startup.append(on_start)
    app.on_cleanup.append(on_stop)
    return app


if __name__ == "__main__":
    if ROLE == "crawler":
        asyncio.run(scheduler())
    else:
        web.run_app(make_app(), host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), access_log=None)
