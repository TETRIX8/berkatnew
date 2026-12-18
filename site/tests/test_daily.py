"""No external calls. Check region-specific imports, spending guard and draft boundaries."""
from test_market import market, seed, server, json, time
import market_daily as daily
import market_web

folder=market.DATA
seed()
db=market.connect(folder)
daily.setup(db)
now=int(time.time())
day=daily.datetime.fromtimestamp(now,market.MSK).date().isoformat()
assert daily.import_sheet(db,'фраза;запросы\nкупить дом в назрани;1 000\nкупить дом в назрани;12\nснять дом;20',day)==1
assert db.execute('select n from demand').fetchone()[0]==1000
assert not daily.rank([("купить дом в москве",15),("купить дом в назрани 123",50)])
def fail(*args):
    raise AssertionError("Unexpected paid request")
assert daily.sync(db,folder,now,fail)=="API выключен"
cfg=folder/"market-wordstat.json"
cfg.write_text(json.dumps(dict(folder="test",key="test",region=1,allow_billing=False)))
assert daily.sync(db,folder,now,fail)=="API выключен"
assert "автомобили" in daily.run(folder,now).lower()
assert daily.run(folder,now)=="Сегодня уже выполнялось"
assert not market_web.paths(folder)
cfg.write_text(json.dumps(dict(folder="test",key="test",region=1,allow_billing=True)))
def fake(cfg,phrase):
    return [dict(phrase=phrase,count="300")]
assert daily.sync(db,folder,now,fake).endswith("4")
assert daily.sync(db,folder,now,fail).endswith("0")
assert db.execute("SELECT COUNT(*) FROM api_usage").fetchone()[0]==4
assert market.reports(folder,True)["cars"]["draft"]
assert len(market_web.paths(folder))==0
print("Daily tests passed")
