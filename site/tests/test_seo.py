"""Run as a standalone process. No production DB, scheduler or external HTTP."""
import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from xml.etree import ElementTree as ET

from aiohttp.test_utils import TestClient, TestServer
from selectolax.lexbor import LexborHTMLParser

site = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(site / "app"))
data = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
os.environ.update(DATA_DIR=data.name, WEB_DIR=str(site / "web"), ROLE="web",
                  CANONICAL_URL="https://berkatnew.ru")
import server as s


async def run():
    now = int(time.time())
    with s.db:
        for i in range(1, 106):
            s.db.execute(
                """INSERT INTO ads(id, title, text, url, cat, city, ts, expires, price, photos, nphotos)
                   VALUES (?, ?, 'Описание', '/', 'avto', 'Назрань', ?, ?, ?, ?, 1)""",
                (i, "" if i == 3 else "Тестовый автомобиль", now, now - 60 if i == 4 else None,
                 i * 1000, json.dumps([["", "upload/demo.jpg"]])))
    s.refresh_meta()
    app = s.make_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    async with TestClient(TestServer(app)) as client:
        async def get(path, status=200, agent="Googlebot", host=s.CANON_HOST):
            r = await client.get(path, headers={"Host": host, "User-Agent": agent}, allow_redirects=False)
            raw = await r.text()
            assert r.status == status, (path, r.status)
            if host != s.CANON_HOST:
                assert r.headers["X-Robots-Tag"] == "noindex"
            return raw

        assert s.CANON + "/sitemap.xml" in await get("/robots.txt")
        paths = ["/", "/cats", "/c/avto", "/ad/1", "/ad/2"]
        if hasattr(s, "seo_for_path"):
            paths.append("/g/nazran")
        titles, descriptions = set(), set()
        for path in paths:
            raw = await get(path)
            doc = LexborHTMLParser(raw)
            assert raw.index("<h1") < raw.index("window.__SSR")
            assert len(doc.css("h1")) == 1 and doc.css("main a[href]"), path
            assert doc.css_first("link[rel=canonical]").attributes["href"] == s.CANON + path
            assert doc.css_first("meta[name=robots]").attributes["content"].startswith("index")
            titles.add(doc.css_first("title").text())
            descriptions.add(doc.css_first("meta[name=description]").attributes["content"])
            types = {json.loads(x.text())["@type"] for x in doc.css('script[type="application/ld+json"]')}
            assert types and (not path.startswith("/ad/") or "Product" in types), path
        assert len(titles) == len(descriptions) == len(paths)
        assert "Описание" in await get("/ad/1", agent="YandexBot")
        await get("/", host="preview.invalid")
        await get("/ad/01", 301)
        for path in ["/c/avto?min=999999", "/c/avto?page=2&sort=price", "/ad/1?q=x", "/search?q=test"]:
            raw = await get(path)
            assert 'content="noindex, follow"' in raw
            if "min=" in path:
                assert 'href="/ad/' not in raw
        for path, code in [("/missing", 404), ("/ad/4", 410), ("/ad/3", 404), ("/ad/999", 404)]:
            if hasattr(s, "seo_for_path") and path in ("/ad/3", "/ad/999"):
                code = 410
            raw = await get(path, code)
            assert "noindex" in raw and 'rel="canonical"' not in raw
        first = LexborHTMLParser(await get("/c/avto"))
        second = LexborHTMLParser(await get("/c/avto?page=2"))
        assert first.css_first('#catalog-pages a[href="/c/avto?page=2"]')
        assert second.css_first('#catalog-pages a[href="/c/avto"]')
        assert second.css_first("link[rel=canonical]").attributes["href"] == s.CANON + "/c/avto?page=2"
        assert second.css_first("meta[name=robots]").attributes["content"].startswith("index")
        assert "страница 2" in second.css_first("h1").text()
        await get("/c/avto?page=1", 301)
        for part in ["0", "0002", "6", "2001", "2&page=3"]:
            await get("/c/avto?page=" + part, 404)
        def links(doc):
            return {a.attributes["href"] for a in doc.css("main .card a")}
        assert len(links(second)) == 24 and links(first).isdisjoint(links(second))
        # Exercise the actual city query and inspect its ordering plan.
        statements = []
        s.db.execute("SELECT 1").connection.set_trace_callback(statements.append)
        city = s.query_ads({"city": "Назрань"}, count_total=False)
        s.db.execute("SELECT 1").connection.set_trace_callback(None)
        assert len(city["items"]) == 24
        sql = next(q for q in statements if "ORDER BY a.ts DESC" in q)
        plan = " ".join(row[-1] for row in s.db.execute("EXPLAIN QUERY PLAN " + sql))
        assert "ix_city_ts" in plan and "TEMP B-TREE" not in plan, plan
        assert s.query_ads({"q": "автомобиль"})["total"] == 103
        for path in ["/sitemap.xml", "/sitemap-pages.xml", "/sitemap-ads-1.xml"]:
            xml = ET.fromstring(await get(path))
            assert not xml.findall(".//{*}lastmod")
            urls = [x.text for x in xml.findall("./*/{*}loc")]
            assert urls and len(set(urls)) == len(urls)
            if "ads-" in path:
                assert set(urls) == {s.CANON + f"/ad/{i}" for i in range(1, 106) if i not in (3, 4)}
        for part in ["0", "01", "2"]:
            await get(f"/sitemap-ads-{part}.xml", 404)
    print("SEO HTTP checks passed", paths)


if __name__ == "__main__":
    asyncio.run(run())
