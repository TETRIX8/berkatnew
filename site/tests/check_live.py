"""Read-only public checks. Print paths, status and timing, never response bodies."""
import re
import time
from xml.etree import ElementTree as ET

import aiohttp
import asyncio
from selectolax.lexbor import LexborHTMLParser

BASE = "https://berkatnew.ru"


async def run():
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=40)) as client:
        async def fetch(path, expected=(200,)):
            start = time.monotonic()
            async with client.get(BASE + path, allow_redirects=False) as response:
                print(path, response.status, round(time.monotonic() - start, 2),
                      response.headers.get("X-Vercel-Cache"), flush=True)
                assert response.status in expected, path
                body = await response.read()
                if response.status == 200:
                    assert "noindex" not in response.headers.get("X-Robots-Tag", "").lower()
                return body

        async def page(path, expected=(200,), indexed=True):
            raw = await fetch(path, expected)
            assert b"</html>" in raw.lower(), path
            doc = LexborHTMLParser(raw)
            robots = doc.css_first("meta[name=robots]").attributes["content"]
            assert ("noindex" not in robots) == indexed, path
            if indexed:
                assert len(doc.css("h1")) == 1 and doc.css("title") and doc.css("main a[href]"), path
                assert doc.css_first("link[rel=canonical]").attributes["href"] == BASE + path
            return doc

        assert (BASE + "/sitemap.xml").encode() in await fetch("/robots.txt")
        for path in ["/sitemap.xml", "/sitemap-pages.xml", "/sitemap-ads-1.xml"]:
            root = ET.fromstring(await fetch(path))
            urls = [x.text for x in root.findall("./*/{*}loc")]
            assert urls and len(urls) <= 50000 and len(set(urls)) == len(urls)
            assert all(x.startswith(BASE + "/") for x in urls)
        home = await page("/")
        ad = next(a.attributes["href"] for a in home.css("main a[href]")
                  if re.fullmatch(r"/ad/[0-9]+", a.attributes["href"]))
        for path in ["/c/avto", "/g/nazran", ad]:
            await page(path)
        second = await page("/c/avto?page=2")
        assert second.css_first('#catalog-pages a[href="/c/avto"]')
        assert second.css_first('#catalog-pages a[href="/c/avto?page=3"]')
        await page("/c/avto?min=5000", indexed=False)
        await page("/c/avto?min=5000&page=2", indexed=False)
        await page("/ad/999999999999", (404, 410), False)
        await fetch("/c/avto/", (301, 308))


if __name__ == "__main__":
    asyncio.run(run())
