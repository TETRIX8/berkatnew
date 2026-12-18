"""Isolated integration checks, including the real application router and sitemap."""
import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from urllib.error import HTTPError

from aiohttp.test_utils import TestClient, TestServer

ROOT = Path(__file__).resolve().parents[1]
TEMP = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
os.environ.update(DATA_DIR=TEMP.name, WEB_DIR=str(ROOT / "web"),
                  CANONICAL_URL="https://berkatnew.ru", ROLE="web")
sys.path.insert(0,str(ROOT / "app"))
import market
import market_stats as stats
import server


def seed():
    now = int(time.time())
    def add(i, price, raw="500000 руб.", text="Продаётся автомобиль", ts=now, expires=None):
        server.db.execute("""INSERT INTO ads
            (id,city,cat,sub,price,price_raw,title,text,ts,expires,nphotos,photos)
            VALUES (?,'Назрань','avto','legkovye-avtomobili',?,?,'PRIVATE',?,?,?,0,'[]')""",
            (i,price,raw,text,ts,expires))
    with server.db:
        for i in range(1,31):
            add(i,i*100000,f"{i*100000} руб.")
        add(31,500000)
        add(32,500000,raw="500000 $")
        add(33,500000,text="Сдам в аренду")
        add(34,900000,ts=now-40*86400)
        add(35,400000,expires=now-10)
    server.refresh_meta()
    d, = stats.collect(server.db,now)
    assert d["n"] == sum(d["counts"]) == 30
    assert (d["median"], d["q1"], d["q3"]) == (1550000,825000,2275000)
    return d


def expect_error(fn):
    try:
        fn()
    except ValueError:
        return
    raise AssertionError("Invalid change accepted")


def generate_tests(db,key):
    assert "ключа" in market.generate(db,key,None)
    import market_web
    def template():
        data = market.reports(market.DATA, True)
        assert not data["cars"]["note"]
        return market_web.render(data, "cars", True, "https://berkatnew.ru/prices/cars", True)
    fallback = template()
    assert "Как сравнивать предложения" in fallback
    calls = []
    def fake(path, token=None, body=None):
        calls.append(path)
        if path=="models":
            return {"data":[{"id":market.MODEL,"pricing":{"prompt":"0","completion":"0"}}]}
        assert body["model"].endswith(":free")
        assert "models" not in body and "plugins" not in body
        assert body["provider"]["allow_fallbacks"] is False
        assert set(body["provider"]["max_price"].values()) == {0}
        assert set(json.loads(body["messages"][1]["content"])) == {"topic","median","q1","q3","n"}
        assert "PRIVATE" not in json.dumps(body)
        raise HTTPError("mock",429,"rate limit",None,None)

    def deferred(call):
        assert "отложена" in market.generate(db,key,"test",call)
        assert not db.execute("SELECT note FROM reports").fetchone()[0]
        with db:
            db.execute("UPDATE reports SET retry=0")
    assert "отложена" in market.generate(db,key,"test",fake)
    assert template() == fallback
    assert "не готова" in market.generate(db,key,"test",fake)
    with db:
        db.execute("UPDATE reports SET retry=0")
    assert calls == ["models","chat/completions"]
    deferred(lambda *args: {"data":[{"id":market.MODEL,"pricing":{"prompt":"0.02","completion":"0"}}]})
    def response(note):
        return lambda *args: fake("models") if args[0]=="models" else {"choices":[{"message":{"content":note}}]}
    deferred(response("Сумма выросла на 500 рублей. "*5))
    note = "Для сравнения предложений ориентируйтесь на медиану и учитывайте состояние автомобиля при выборе."
    deferred(response(note))
    note="\n\n".join((note,"Уточните причину низкой цены и проверьте, потребуются ли расходы на ремонт кузова автомобиля.",
                      "До осмотра попросите продавца подробно рассказать об истории обслуживания автомобиля."))
    row = db.execute("SELECT * FROM reports").fetchone()
    digest = market.revision(row)
    assert "Проверьте" in market.generate(db,key,"test",response(note))
    with db:
        db.execute("UPDATE reports SET retry=0")
    count = len(calls)
    assert "не готова" in market.generate(db,key,"test",fake)
    assert len(calls)==count and market.reports(market.DATA,True)["cars"]["note"]==note
    expect_error(lambda:market.review(db,key,digest,True))


async def run():
    data = market.DATA
    app = server.make_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    async with TestClient(TestServer(app)) as client:
        async def get(path,status=200):
            r = await client.get(path,headers={"Host":"berkatnew.ru"})
            assert r.status==status,(path,r.status)
            return await r.text()
        await get("/prices",404)
        assert stats.collect(server.db)==[]
        d=seed()
        db=market.connect(data)
        expect_error(lambda:market.enqueue(db,dict(d,n=0)))
        key=market.enqueue(db,d)
        assert market.enqueue(db,d)==key
        assert db.execute("SELECT COUNT(*) FROM reports").fetchone()[0]==1
        generate_tests(db,key)
        assert market.reports(data,True)["cars"]["draft"]
        assert not market.reports(data)
        await get("/prices/cars",404)
        assert "/prices" not in await get("/sitemap-pages.xml")
        assert 'href="/prices"' not in await get("/")
        row=db.execute("SELECT * FROM reports").fetchone()
        market.review(db,key,market.revision(row),True)
        server._sm_cache.clear()
        server._page_cache.clear()
        assert 'href="/prices"' in await get("/")
        assert (await get("/sitemap-pages.xml")).count("/prices")==2
        assert 'href="/prices/cars"' in await get("/prices")
        article=await get("/prices/cars")
        assert all(p in article for p in row["note"].split("\n\n"))
        await get("/prices/flats",404)
        assert "noindex" in await get("/prices?topic=cars")
        with db:
            db.execute("UPDATE reports SET stamp=0")
        await get("/prices",404)
        db.close()
    print("Market tests passed")


if __name__ == "__main__":
    asyncio.run(run())
