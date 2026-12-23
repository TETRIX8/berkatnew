"""Berkat.ru parser.

Fast list-page parser: every category listing page on berkat.ru already contains
title, photos, text, price, phone, city, views and date for 150 ads, so a full
crawl needs ~900 requests instead of one request per ad.

Usage as a library (see server.py) or as a CLI that writes paginated JSON:

    python berkat_parser.py --out parsed_data            # full crawl
    python berkat_parser.py --out parsed_data --pages 3  # only first 3 pages per category
"""
from __future__ import annotations

import argparse
import asyncio
import json
import re
import shutil
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urljoin

import aiohttp
from selectolax.lexbor import LexborHTMLParser as HTMLParser, LexborNode as Node

BASE_URL = "https://berkat.ru"
MSK = timezone(timedelta(hours=3))
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
)

# Top-level categories of berkat.ru (slug = path on berkat.ru).
CATEGORIES = [
    {"slug": "avto", "name": "Транспорт"},
    {"slug": "nedvizhimost", "name": "Недвижимость"},
    {"slug": "telefony", "name": "Телефоны"},
    {"slug": "stroitelstvo-remont", "name": "Строительство"},
    {"slug": "rabota", "name": "Работа"},
    {"slug": "uslugi", "name": "Услуги"},
    {"slug": "kompyuter", "name": "Компьютеры"},
    {"slug": "bytovaja-elektronika", "name": "Бытовая техника"},
    {"slug": "mebel", "name": "Мебель"},
    {"slug": "lichnye-veschi", "name": "Личные вещи"},
    {"slug": "selskoe-hozjaistvo", "name": "Сельское хозяйство"},
    {"slug": "biznes", "name": "Бизнес"},
    {"slug": "sport-otdyh-hobbi", "name": "Спорт и отдых"},
    {"slug": "ohota-i-rybalka", "name": "Охота и рыбалка"},
    {"slug": "medicina-krasota", "name": "Красота и здоровье"},
    {"slug": "prodovolstvie", "name": "Продовольствие"},
    {"slug": "besplatno", "name": "Бесплатно"},
    {"slug": "poisk-lyudei-vstrechi", "name": "Поиск людей"},
    {"slug": "islam", "name": "Ислам"},
    {"slug": "raznoe", "name": "Разное"},
]
CATEGORY_NAMES = {c["slug"]: c["name"] for c in CATEGORIES}

_ws = re.compile(r"[ \t ]+")
_int = re.compile(r"\d+")
_rel = re.compile(r"(Сегодня|Вчера)\s*(\d{1,2}):(\d{2})", re.I)
_dmy = re.compile(r"(\d{2})\.(\d{2})\.(\d{4})(?:\s+(\d{1,2}):(\d{2}))?")
_upload = re.compile(r"^/upload/[\w\-./]+\.(?:jpe?g|png|gif|webp)$", re.I)


def clean(s: str | None) -> str:
    if not s:
        return ""
    return _ws.sub(" ", s).strip()


def clean_multiline(s: str | None) -> str:
    if not s:
        return ""
    lines = [clean(x) for x in s.replace("\r", "").split("\n")]
    out, blank = [], 0
    for line in lines:
        if not line:
            blank += 1
            if blank > 1 or not out:
                continue
        else:
            blank = 0
        out.append(line)
    return "\n".join(out).strip()


def to_int(s: str | None) -> int | None:
    if not s:
        return None
    digits = "".join(_int.findall(s))
    return int(digits) if digits else None


def parse_date(node: Node | None, now: datetime | None = None) -> int | None:
    """Unix timestamp from a 'Дата:' span (either <time datetime> or 'Сегодня 12:30')."""
    if node is None:
        return None
    t = node.css_first("time[datetime]")
    if t is not None:
        try:
            dt = datetime.fromisoformat(t.attributes["datetime"])
            # list markup has date in <time> and HH:MM in a sibling span
            tm = node.css_first("span.time")
            if tm is not None and dt.hour == 0 and dt.minute == 0:
                hh, mm = (int(x) for x in tm.text(strip=True).split(":")[:2])
                dt = dt.replace(hour=hh, minute=mm)
            return int(dt.timestamp())
        except (ValueError, KeyError):
            pass
    text = node.text(separator=" ", strip=True)
    now = now or datetime.now(MSK)
    m = _rel.search(text)
    if m:
        day = now.date() - timedelta(days=1 if m.group(1).lower() == "вчера" else 0)
        dt = datetime(day.year, day.month, day.day, int(m.group(2)), int(m.group(3)), tzinfo=MSK)
        return int(dt.timestamp())
    m = _dmy.search(text)
    if m:
        d, mo, y, hh, mm = m.groups()
        dt = datetime(int(y), int(mo), int(d), int(hh or 0), int(mm or 0), tzinfo=MSK)
        return int(dt.timestamp())
    return None


def _upload_path(href: str | None) -> str | None:
    if not href:
        return None
    if href.startswith(BASE_URL):
        href = href[len(BASE_URL):]
    return href if _upload.match(href) else None


@dataclass
class ListPage:
    ads: list[dict] = field(default_factory=list)
    last_page: int = 1
    total: int | None = None


def parse_list_page(html: str, category_slug: str) -> ListPage:
    tree = HTMLParser(html)
    page = ListPage()

    cnt = tree.css_first("span.board_items_count")
    if cnt is not None:
        page.total = to_int(cnt.text())
    for a in tree.css("div.pagebar a.pagebar_page"):
        m = re.search(r"[?&]page=(\d+)", a.attributes.get("href") or "")
        if m:
            page.last_page = max(page.last_page, int(m.group(1)))

    now = datetime.now(MSK)
    for item in tree.css("div.board_list_item"):
        try:
            ad = _parse_list_item(item, category_slug, now)
        except Exception as exc:  # one broken card must not kill the page
            print(f"warn: card parse error: {exc}")
            continue
        if ad:
            page.ads.append(ad)
    return page


def _parse_list_item(item: Node, category_slug: str, now: datetime) -> dict | None:
    item_id = to_int((item.attributes.get("id") or "").rsplit("_", 1)[-1])
    link = item.css_first("h3.board_list_item_title a[href]")
    if not item_id or link is None:
        return None
    href = link.attributes.get("href") or ""

    photos = []
    for a in item.css("div.photos a[href]"):
        big = _upload_path(a.attributes.get("href"))
        thumb = _upload_path(a.attributes.get("data-thumb"))
        if big:
            photos.append([thumb or big, big])

    text_node = item.css_first("p.board_list_item_text")
    ad = {
        "id": item_id,
        "url": urljoin(BASE_URL, href),
        "title": clean(link.text()),
        "text": clean(text_node.text()) if text_node is not None else "",
        "cat": category_slug,
        "sub": None,
        "sub_name": None,
        "brand": None,
        "price": None,
        "price_raw": None,
        "author": None,
        "phone": None,
        "city": None,
        "views": 0,
        "comments": 0,
        "ts": None,
        "photos": photos,
        "pinned": item.css_first(".board_actions_link_admin_top") is not None,
    }

    footer = item.css_first("div.board_list_footer_left")
    if footer is None:
        return ad

    crumbs = [a for a in footer.css("a[href]") if (a.attributes.get("href") or "").startswith("/board/")]
    if len(crumbs) >= 2:
        parts = crumbs[1].attributes["href"].strip("/").split("/")
        if len(parts) >= 3:
            ad["sub"] = parts[2]
            ad["sub_name"] = clean(crumbs[1].text())

    for span in footer.iter():
        if span.tag != "span":
            continue
        txt = clean(span.text(separator=" "))
        has_inner = any(ch.tag == "span" for ch in span.iter())
        if span.css_first("a[href^='/board/']") is not None or not txt:
            continue
        if "class" not in span.attributes:
            ad["brand"] = ad["brand"] or clean(txt)
        elif txt.startswith("ID:"):
            continue
        elif txt.startswith("Цена:"):
            b = span.css_first("b")
            value = to_int(b.text()) if b is not None else to_int(txt)
            ad["price"] = value if value is not None and value < 10 ** 12 else None
            ad["price_raw"] = clean(txt.replace("Цена:", ""))
        elif txt.startswith("Телефон"):
            tel = span.css_first("a[href^='tel:']")
            ad["phone"] = clean(tel.text()) if tel is not None else clean(txt.split(":", 1)[-1])
        elif txt.startswith("Комментарии"):
            ad["comments"] = to_int(txt) or 0
        elif txt.startswith("Просмотры"):
            ad["views"] = to_int(txt) or 0
        elif txt.startswith("Дата"):
            ad["ts"] = parse_date(span, now)
        elif has_inner:
            ad["city"] = clean(txt)
        else:
            ad["author"] = clean(txt)
    return ad


def parse_detail_page(html: str) -> dict:
    """Extra data only available on the ad page: properties, full text, dates."""
    tree = HTMLParser(html)
    out: dict = {"props": [], "full_text": None, "expires": None, "author": None, "ts": None, "photos": []}

    for tr in tree.css(".board_item_props tr"):
        k, v = tr.css_first("td.title"), tr.css_first("td.value")
        if k is not None and v is not None:
            key, val = clean(k.text()), clean(v.text(separator=" "))
            if key and val:
                out["props"].append([key, val])

    for d in tree.css("span.board_item_date"):
        txt = clean(d.text(separator=" "))
        t = d.css_first("time[datetime]")
        if t is None:
            continue
        try:
            ts = int(datetime.fromisoformat(t.attributes["datetime"]).timestamp())
        except (ValueError, KeyError):
            continue
        if txt.startswith("Размещено"):
            out["expires"] = ts
        else:
            out["ts"] = ts

    author = tree.css_first(".board_item_contacts b")
    if author is not None and clean(author.text()):
        out["author"] = clean(author.text())

    seen = set()
    scope = tree.css_first("div.board_item") or tree.body
    for a in scope.css("a[href]"):
        p = _upload_path(a.attributes.get("href"))
        if p and "photos-big" in p and p not in seen:
            seen.add(p)
            out["photos"].append(p)

    # must be last: removes the info blocks (dates, contacts) nested inside the description
    desc = tree.css_first("div.board_item_desc")
    if desc is not None:
        for junk in desc.css("div.board_item_info, div.board_item_info_gray, div.clearboth, script"):
            junk.decompose()
        out["full_text"] = clean_multiline(desc.text(deep=True, separator=""))
    return out


class Fetcher:
    """Polite HTTP client: limited concurrency, retries with backoff."""

    def __init__(self, concurrency: int = 3, delay: float = 0.15):
        self.sem = asyncio.Semaphore(concurrency)
        self.delay = delay
        self.session: aiohttp.ClientSession | None = None

    async def __aenter__(self):
        self.session = aiohttp.ClientSession(
            headers={"User-Agent": USER_AGENT, "Accept-Language": "ru-RU,ru;q=0.9"},
            timeout=aiohttp.ClientTimeout(total=45, connect=10),
            connector=aiohttp.TCPConnector(limit=8, ttl_dns_cache=600),
        )
        return self

    async def __aexit__(self, *exc):
        await self.session.close()

    async def get(self, url: str, retries: int = 4) -> tuple[int, str | None]:
        for attempt in range(retries):
            try:
                async with self.sem:
                    async with self.session.get(url) as r:
                        if r.status == 200:
                            body = (await r.read()).decode("utf-8", errors="replace")
                            await asyncio.sleep(self.delay)
                            return 200, body
                        if r.status == 404:
                            return 404, None
                        status = r.status
                        if status in (401, 403, 429, 502, 503, 504) or r.headers.get("Retry-After"):
                            raise RuntimeError(f"HTTP {status} from {url}; stopping this run and keeping the last snapshot")
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                status = 0
                if attempt == retries - 1:
                    print(f"fetch failed {url}: {exc!r}")
            await asyncio.sleep(min(20, 1.5 * 2 ** attempt))
        return status, None


async def crawl_category(fetcher: Fetcher, slug: str, max_pages: int | None = None):
    """Yields lists of ads page by page. Returns (pages_ok, pages_total) via StopAsyncIteration-free API."""
    first_url = f"{BASE_URL}/{slug}"
    status, html = await fetcher.get(first_url)
    if not html:
        return [], 0, 1
    first = parse_list_page(html, slug)
    last = first.last_page if max_pages is None else min(first.last_page, max_pages)

    async def one(n: int):
        _, body = await fetcher.get(f"{first_url}?page={n}")
        return parse_list_page(body, slug).ads if body else None

    results = await asyncio.gather(*(one(n) for n in range(2, last + 1)))
    ads = list(first.ads)
    ok = 1
    for r in results:
        if r is not None:
            ok += 1
            ads.extend(r)
    return ads, ok, last


# ---------------------------------------------------------------- CLI export
PAGE_SIZE = 250
# keep directory names of the previous parser version so existing consumers don't break
LEGACY_SLUGS = {"avto": "transport", "nedvizhimost": "real-estate", "rabota": "jobs", "uslugi": "services", "raznoe": "other"}


def export_slug(slug: str) -> str:
    return LEGACY_SLUGS.get(slug, slug)


def _export_record(ad: dict) -> dict:
    ts = ad.get("ts")
    return {
        "id": ad["id"],
        "title": ad["title"],
        "url": ad["url"],
        "category": CATEGORY_NAMES.get(ad["cat"], ad["cat"]),
        "category_slug": export_slug(ad["cat"]),
        "category_url": f"{BASE_URL}/{ad['cat']}",
        "subcategory": ad.get("sub_name"),
        "subcategory_slug": ad.get("sub"),
        "location": ad.get("city") or "",
        "description": ad.get("text") or "",
        "price": ad.get("price_raw") or "",
        "price_value": ad.get("price"),
        "phone": ad.get("phone"),
        "author": ad.get("author"),
        "photos": [urljoin(BASE_URL, big) for _, big in ad.get("photos", [])],
        "thumbs": [urljoin(BASE_URL, th) for th, _ in ad.get("photos", [])],
        "published_at": datetime.fromtimestamp(ts, MSK).strftime("%d.%m.%Y %H:%M") if ts else "",
        "published_ts": ts,
        "views": ad.get("views") or 0,
        "comments": ad.get("comments") or 0,
        "pinned": ad.get("pinned", False),
    }


def _write_json(path: Path, value) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


async def export(out_dir: Path, max_pages: int | None, concurrency: int) -> None:
    tmp = out_dir.with_name(out_dir.name + ".tmp")
    if tmp.exists():
        shutil.rmtree(tmp)
    tmp.mkdir(parents=True)
    started = time.time()
    index_cats = []
    async with Fetcher(concurrency=concurrency) as fetcher:
        for cat in CATEGORIES:
            t0 = time.time()
            ads, ok, total = await crawl_category(fetcher, cat["slug"], max_pages)
            uniq = {}
            for ad in ads:
                uniq.setdefault(ad["id"], ad)
            records = sorted(
                (_export_record(a) for a in uniq.values()),
                key=lambda r: (r["pinned"], r["published_ts"] or 0),
                reverse=True,
            )
            slug = export_slug(cat["slug"])
            cat_dir = tmp / slug
            cat_dir.mkdir()
            pages = []
            for start in range(0, len(records), PAGE_SIZE):
                name = f"page-{start // PAGE_SIZE + 1:04d}.json"
                _write_json(cat_dir / name, records[start:start + PAGE_SIZE])
                pages.append(name)
            index_cats.append({
                "name": cat["name"], "slug": slug, "path": f"/{cat['slug']}",
                "records": len(records), "page_size": PAGE_SIZE, "pages": pages,
                "directory": f"{slug}/", "source_pages": total, "source_pages_ok": ok,
            })
            print(f"[{cat['name']}] {len(records)} объявлений, страниц {ok}/{total}, {time.time() - t0:.1f} c")
    total_records = sum(c["records"] for c in index_cats)
    if total_records == 0:
        raise SystemExit("Парсер не нашёл ни одного объявления — старые данные не трогаем")
    _write_json(tmp / "index.json", {
        "name": "Berkat.ru parsed data", "version": 3,
        "updated_at": datetime.now(timezone.utc).isoformat(), "source": BASE_URL,
        "page_size": PAGE_SIZE, "records": total_records, "categories": index_cats,
    })
    if out_dir.exists():
        shutil.rmtree(out_dir)
    tmp.rename(out_dir)
    print(f"Готово: {total_records} объявлений за {time.time() - started:.0f} c")


# ------------------------------------------------- incremental export (v4)
# The site already has every ad, so the scheduled runs only fetch what is new:
#   --mode new : walk each category from page 1 until we reach ads already seen last time -> new.json
#   --mode ids : full pass, but store only the ids of live ads (ids.json) so the site can drop removed ones
# Small files instead of 120 MB per run -> the repository stops growing.
NEW_MARGIN = 3 * 3600      # re-take ads a bit older than the last seen one (bumps, late edits)
NEW_MAX_PAGES = 40         # safety cap per category (150 ads per page)
FIRST_RUN_PAGES = 3


def _load_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def _write_index(out_dir: Path, **section) -> None:
    idx = _load_json(out_dir / "index.json", {})
    if idx.get("version") != 4:
        idx = {}
    idx.update({"name": "Berkat.ru parsed data", "version": 4, "source": BASE_URL,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "files": {"new": "new.json", "ids": "ids.json", "state": "state.json"}})
    idx.update(section)
    _write_json(out_dir / "index.json", idx)


async def export_new(out_dir: Path, concurrency: int) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    state = _load_json(out_dir / "state.json", {})
    started = time.time()
    found: dict[int, dict] = {}
    async with Fetcher(concurrency=concurrency) as fetcher:
        for cat in CATEGORIES:
            slug, since = cat["slug"], state.get(cat["slug"])
            cutoff = (since - NEW_MARGIN) if since else None
            max_ts, pages = since or 0, 0
            for n in range(1, NEW_MAX_PAGES + 1):
                url = f"{BASE_URL}/{slug}" + (f"?page={n}" if n > 1 else "")
                status, html = await fetcher.get(url)
                if not html:
                    raise RuntimeError(f"No listing body for {slug} page {n} (status {status}); keeping the last snapshot")
                page = parse_list_page(html, slug)
                if n == 1 and not page.ads and page.total != 0:
                    raise RuntimeError(f"No listings parsed for {slug}; keeping the last snapshot")
                pages = n
                fresh = 0
                for ad in page.ads:
                    ts = ad.get("ts") or 0
                    max_ts = max(max_ts, ts)
                    if cutoff is None or ts >= cutoff or ad.get("pinned"):
                        found.setdefault(ad["id"], ad)
                        if not ad.get("pinned"):
                            fresh += 1
                if n >= page.last_page:
                    break
                if cutoff is None and n >= FIRST_RUN_PAGES:
                    break
                if cutoff is not None and fresh == 0:  # the whole page is older than what we already have
                    break
            if max_ts:
                state[slug] = max_ts
            print(f"[{cat['name']}] страниц {pages}, новых {sum(1 for a in found.values() if a['cat'] == slug)}")
    if not found:
        print("No changes; keeping the last snapshot")
        return
    records = sorted((_export_record(a) for a in found.values()), key=lambda r: r["published_ts"] or 0, reverse=True)
    now = datetime.now(timezone.utc).isoformat()
    _write_json(out_dir / "new.json", {"updated_at": now, "count": len(records), "ads": records})
    _write_json(out_dir / "state.json", state)
    _write_index(out_dir, new={"updated_at": now, "count": len(records)})
    print(f"Готово: {len(records)} новых/обновлённых за {time.time() - started:.0f} c")


async def export_ids(out_dir: Path, concurrency: int, photos_todo: str | None = None) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    state = _load_json(out_dir / "state.json", {})
    started = time.time()
    cats = {}
    firsts: dict[int, list] = {}  # id -> [id, big, thumb] of the first photo, for photos.py
    async with Fetcher(concurrency=concurrency) as fetcher:
        for cat in CATEGORIES:
            ads, ok, total = await crawl_category(fetcher, cat["slug"])
            ids = sorted({a["id"] for a in ads})
            ts = max((a.get("ts") or 0 for a in ads), default=0)
            if ts:
                state[cat["slug"]] = max(state.get(cat["slug"], 0), ts)
            cats[cat["slug"]] = {"ids": ids, "pages_ok": ok, "pages": total}
            for a in ads:
                if a.get("photos") and a["id"] not in firsts:
                    th, big = a["photos"][0]
                    firsts[a["id"]] = [a["id"], urljoin(BASE_URL, big), urljoin(BASE_URL, th or big)]
            print(f"[{cat['name']}] {len(ids)} id, страниц {ok}/{total}")
    if not sum(len(c["ids"]) for c in cats.values()):
        raise SystemExit("Полный проход ничего не нашёл — ids.json не трогаем")
    now = datetime.now(timezone.utc).isoformat()
    _write_json(out_dir / "ids.json", {"updated_at": now, "categories": cats})
    if photos_todo:  # newest first, so fresh ads get their photo before very old ones
        _write_json(Path(photos_todo), sorted(firsts.values(), key=lambda t: -t[0]))
    _write_json(out_dir / "state.json", state)
    _write_index(out_dir, ids={"updated_at": now, "count": sum(len(c["ids"]) for c in cats.values())})
    print(f"Готово: {sum(len(c['ids']) for c in cats.values())} живых объявлений за {time.time() - started:.0f} c")


def main() -> None:
    ap = argparse.ArgumentParser(description="Berkat.ru → JSON for berkatnew.ru")
    ap.add_argument("--out", default="parsed_data")
    ap.add_argument("--mode", choices=("new", "ids", "full"), default="new",
                    help="new: only new ads (twice a day); ids: ids of live ads (weekly); full: old full export")
    ap.add_argument("--pages", type=int, default=None, help="full mode: max list pages per category")
    ap.add_argument("--concurrency", type=int, default=4)
    ap.add_argument("--photos-todo", default=None, help="ids mode: also write [[id, photo, thumb]] here for photos.py")
    args = ap.parse_args()
    if args.mode == "new":
        asyncio.run(export_new(Path(args.out), args.concurrency))
    elif args.mode == "ids":
        asyncio.run(export_ids(Path(args.out), args.concurrency, args.photos_todo))
    else:
        asyncio.run(export(Path(args.out), args.pages, args.concurrency))


if __name__ == "__main__":
    main()
