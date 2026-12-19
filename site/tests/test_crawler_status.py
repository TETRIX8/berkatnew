"""Offline crawler regression test. Run with python site/tests/test_crawler_status.py."""
import asyncio
import os
from pathlib import Path
import sys
import tempfile

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

site = Path(__file__).resolve().parents[1]
tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
os.environ.update(DATA_DIR=tmp.name, WEB_DIR=str(site / "web"), ROLE="web")
sys.path.insert(0, str(site / "app"))
import server
from server import bp


async def check():
    calls = []
    status = 403
    body = ""

    async def page(req):
        calls.append(req.path)
        return web.Response(status=status, text=body, headers={"Retry-After": "7200"})

    source = web.Application()
    source.router.add_get("/{path:.*}", page)
    app = server.make_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    async with TestServer(source) as origin, TestClient(TestServer(app)) as client:
        bp.BASE_URL = str(origin.make_url("/")).rstrip("/")
        bp.CATEGORIES = bp.CATEGORIES[:2]
        slug = bp.CATEGORIES[0]["slug"]
        server.kv_set("last_full_at", 1)
        server.kv_set("last_crawl_at", 2)
        server.kv_set("full_start:" + slug, 3)
        for status in (403, 429):
            server.src_state["down_until"] = 0
            assert not await server.source_alive()
            assert server.source_down()
            calls.clear()
            await server.crawl(full=True)
            assert calls == ["/" + slug], calls
            assert server.src_state["down_until"] > server.time.time() + 7000
            assert not server.crawl_state["running"]

        server.src_state["down_until"] = 0
        status, body = 200, "<html>No cards</html>"
        await server.crawl(full=True)
        assert server.kv_get("full_start:" + slug) == 3
        meta = await (await client.get("/api/meta")).json()
        assert (meta["updated_at"], meta["full_at"]) == (2, 1)

        server.mark_source_down()
        async def export(name):
            return {"ads": [{"id": 1001, "title": "Sample", "photos": ["/fixture.jpg"],
                             "category_url": "https://example.org/" + slug}]}
        assert await server._github_v4({"new":{"updated_at":"sample"}}, export)
        assert server.kv_get("gh_new_at") == "sample"
        assert server.kv_get("last_crawl_at") > 2
        result = await (await client.get("/api/ads?limit=10")).json()
        assert result["total"] == 1
        assert 'href="/ad/1001"' in await (await client.get("/")).text()

        server.src_state["down_until"] = 0
        bp.CATEGORIES = bp.CATEGORIES[:1]
        body = '<div class="board_list_item" id="ad_1002"><h3 class="board_list_item_title"><a href="/1002.html">Sample</a></h3></div>'
        assert await server.source_alive()
        await server.crawl(full=True)
        meta = await (await client.get("/api/meta")).json()
        assert meta["full_at"] > 1 and meta["total"] == 2, meta["total"]
        assert server.kv_get("full_start:" + slug) > 3


if __name__ == "__main__":
    asyncio.run(check())
    server.db.close()
    print("Crawler tests passed")
