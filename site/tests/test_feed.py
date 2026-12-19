"""Exercise the actual scheduler and HTTP importer against loopback and temporary SQLite."""
import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
import tempfile
from unittest.mock import AsyncMock, Mock, patch

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

ROOT = Path(__file__).resolve().parents[1]
temp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
os.environ.update(DATA_DIR=temp.name, WEB_DIR=str(ROOT / "web"), ROLE="crawler")
os.environ.pop("SOURCE", None)
sys.path.insert(0, str(ROOT / "app"))
import server


async def test():
    assert server.SOURCE == "github"
    files = {}
    requests = []
    now = datetime.now(timezone.utc)
    def snapshot(offset, rows):
        stamp = (now + timedelta(seconds=offset)).isoformat()
        info = {"updated_at": stamp, "count": len(rows)}
        files["index.json"] = {"version": 4, "new": info}
        files["new.json"] = {**info, "ads": rows}

    async def serve(request):
        name = request.match_info["file"]
        requests.append(name)
        if name not in files:
            return web.Response(status=503)
        return web.json_response(files[name])

    async def sleep(seconds):
        if seconds == server.QUICK_EVERY:
            raise asyncio.CancelledError
    server.asyncio.sleep.side_effect = sleep

    async def tick():
        requests.clear()
        try:
            await server.scheduler()
        except asyncio.CancelledError:
            pass
        assert requests and requests[0] == "index.json"
        server.source_alive.assert_not_awaited()
        server.crawl.assert_not_awaited()

    def state():
        return list(server.db.iterdump())

    feed = web.Application()
    feed.router.add_get("/{file}", serve)
    app = server.make_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    async with TestServer(feed) as origin, TestClient(TestServer(app)) as client:
        server.GITHUB_DATA = str(origin.make_url("/")).rstrip("/")
        one = dict(id=11, title="First", category_url="https://example.org/avto", photos=["/fixture.jpg"])
        two = dict(one, id=22, title="Second")
        snapshot(-600, [one])
        await tick()
        assert requests == ["index.json", "new.json"]
        snapshot(-300, [dict(one, title="Updated"), two])
        await tick()
        items = (await (await client.get("/api/ads?limit=10")).json())["items"]
        assert {a["id"]: a["title"] for a in items} == {11: "Updated", 22: "Second"}
        assert 'href="/ad/22"' in await (await client.get("/")).text()
        server.db.execute("UPDATE ads SET first_seen=1")
        server.db.commit()
        saved = state()
        await tick()
        assert requests == ["index.json"] and saved == state()
        snapshot(-500, [one])
        await tick()
        assert requests == ["index.json"] and saved == state()
        snapshot(-200, [])
        await tick()
        assert saved == state()
        snapshot(-120, [one])
        files["new.json"]["count"] = 2
        await tick()
        assert saved == state()
        del files["new.json"]
        await tick()
        assert requests.count("new.json") == 3 and saved == state()
        files.clear()
        await tick()
        assert requests == ["index.json"] * 3 and saved == state()
        snapshot(-300, [one, two])
        old = (now - timedelta(days=3)).isoformat()
        files["index.json"]["ids"] = dict(updated_at=old, count=1)
        files["ids.json"] = dict(updated_at=old, categories={"avto":dict(ids=[11],pages=1,pages_ok=1)})
        await tick()
        assert saved == state()
        snapshot(-60, [dict(two, id=33)])
        await tick()
        assert (await (await client.get("/api/meta")).json())["total"] == 3


if __name__ == "__main__":
    with (
        patch.object(server, "asyncio", Mock(wraps=asyncio, sleep=AsyncMock())),
        patch.object(server, "crawl", AsyncMock()),
        patch.object(server, "source_alive", AsyncMock()),
        patch.object(server, "import_photos", AsyncMock()),
    ):
        asyncio.run(test())
    server.db.close()
    print("GitHub-only scheduler tests passed")
