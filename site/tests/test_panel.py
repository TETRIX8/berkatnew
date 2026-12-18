"""Exercise login, CSRF, counters and the review workflow without a live account."""
import hashlib
import re
from aiohttp import web
from test_market import asyncio, json, market, seed, TestClient, TestServer
import market_panel as panel


async def run():
    path="/testonlyeditor123"
    folder=market.DATA
    (folder/"market-panel.json").write_text(json.dumps(dict(path=path,hash=hashlib.sha256(b"test-only").hexdigest())))
    seed()
    app=web.Application()
    origin="https://berkatnew.ru"
    panel.install(app,folder,origin,lambda:None)
    async with TestClient(TestServer(app)) as c:
        async def post(action, status=303, **args):
            r=await c.post(path,data=dict(action=action,**args),headers=headers,allow_redirects=False)
            assert r.status==status,(r.status,action)
            return r
        headers={}
        await post("login",403,code="test-only")
        headers["Origin"]=origin
        await post("login",401,code="bad")
        r=await post("login",code="test-only")
        assert r.headers["Referrer-Policy"]=="same-origin"
        cookie=r.cookies[panel.COOKIE]
        assert cookie["secure"] and cookie["httponly"] and cookie["samesite"]=="Strict"
        headers["Cookie"]=panel.COOKIE+"="+cookie.value
        async def page(url=path):
            r=await c.get(url,headers=headers)
            assert r.status==200 and "no-store" in r.headers["Cache-Control"]
            return await r.text()
        csrf=re.search('name="csrf" value="([^"]+)',await page())[1]
        await post("collect",403)
        await post("collect",csrf=csrf)
        assert 'target="_blank" rel="noopener noreferrer"' in await page()
        item=re.search('name="item" value="([^"]+:\\w+)"',await page())[1]
        assert "Предпросмотр" in await page(path+"?preview="+item.split(":")[0])
        assert not market.reports(folder)
        await post("approve",csrf=csrf,item=item)
        assert market.reports(folder)
        assert 'value="edit_ai"' in await page()
        note="Сопоставляйте цены автомобилей с похожим пробегом и обязательно проверяйте состояние кузова."
        note="\n\n".join((note,"Уточните причину низкой цены и проверьте, потребуются ли расходы на ремонт кузова автомобиля.",
                      "До осмотра попросите продавца подробно рассказать об истории обслуживания автомобиля."))
        def fake(path,*args):
            if path=="models":
                return {"data":[{"id":market.MODEL,"pricing":{"prompt":"0","completion":"0"}}]}
            return {"choices":[{"message":{"content":note}}]}
        key=item.split(":")[0]
        db=market.connect(folder)
        assert "Проверьте" in market.generate(db,key,"test",fake,editorial=True)
        assert "не готова" in market.generate(db,key,"test",fake,editorial=True)
        db.close()
        preview=await page(path+"?preview="+key)
        assert all(p in preview for p in note.split("\n\n"))
        assert not market.reports(folder)["cars"]["note"]
        item=re.search('name="item" value="([^"]+:\\w+)"',await page())[1]
        await post("accept_note",csrf=csrf,item=item)
        assert market.reports(folder)["cars"]["note"]==note
        await post("withdraw",csrf=csrf,item=item)
        assert not market.reports(folder)
        for msg,code in [("home:google",204),("click:cars",204),("unknown:google",400)]:
            assert (await c.post("/api/market-event",data=msg,headers=headers)).status==code
        await post("logout",csrf=csrf)
        assert "Вход в редакцию" in await page()
    pages,sources,clicks,daily=panel.metrics.stats(folder,1)
    assert list(daily.values())==[[1,1,1]]
    assert 'class="plot"' in panel.plot(daily,0)
    assert pages["Главная"]==sources["Google"]==clicks["Автомобили"]==1
    print("Panel tests passed")


if __name__=="__main__":
    asyncio.run(run())
