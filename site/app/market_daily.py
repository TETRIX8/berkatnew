"""One editorial candidate per day. No publication, no paid requests by default."""
from contextlib import closing
import csv
from datetime import datetime
import io
import json
import re
import sqlite3
import time
import urllib.request

import market

PHRASES = dict(cars="купить авто",flats="купить квартиру в назрани",
               houses="купить дом в назрани",land="купить участок в назрани")
PATTERNS = dict(cars=r"авто|машин[аыу]|автомобил[ьи]",flats=r"квартир[аыу]",
                houses=r"дом[аы]?",land=r"участ(?:ок|ки)|земл[яю]")
DAY=86400


def setup(db):
    db.execute("""CREATE TABLE IF NOT EXISTS demand(
        slug TEXT PRIMARY KEY,stamp INTEGER,phrase TEXT,n INTEGER,source TEXT)""")
    db.execute("CREATE TABLE IF NOT EXISTS runs(day TEXT PRIMARY KEY, result TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS api_usage(day TEXT,slug TEXT,PRIMARY KEY(day,slug))")
    db.execute("CREATE TABLE IF NOT EXISTS journal(stamp INTEGER,action TEXT,result TEXT)")


def rank(rows):
    best={}
    for phrase,count in rows:
        phrase=" ".join(phrase.lower().split())
        digits="".join(str(count).split())
        if not re.fullmatch("[а-яё -]{4,90}",phrase) or not re.fullmatch("[0-9]{1,10}",digits):
            continue
        if not int(digits) or re.search(r"снять|аренд|прокат|посуточ|игр[аы]|ремонт|работ|кредит",phrase):
            continue
        if not re.search(r"\b(?:купить|продаж[аи]|цен[аыу]|стоит)\b",phrase):
            continue
        topics=[k for k,p in PATTERNS.items() if re.search(r"\b(?:"+p+r")\b",phrase)]
        if len(topics)!=1:
            continue
        slug=topics[0]
        if slug!="cars" and "назран" not in phrase:
            continue
        if int(digits)>best.get(slug,(0,""))[0]:
            best[slug]=(int(digits),phrase)
    return best


def ingest(db,rows,stamp,source):
    best=rank(rows)
    with db:
        for slug,(n,phrase) in best.items():
            db.execute("""INSERT INTO demand VALUES (?,?,?,?,?) ON CONFLICT(slug) DO UPDATE SET
             stamp=excluded.stamp,phrase=excluded.phrase,n=excluded.n,source=excluded.source
             WHERE excluded.stamp>=demand.stamp""",(slug,stamp,phrase,n,source))
    return len(best)


def import_sheet(db,raw,day):
    setup(db)
    stamp=int(datetime.strptime(day,"%Y-%m-%d").replace(tzinfo=market.MSK).timestamp())
    if not time.time()-30*DAY<=stamp<=time.time():
        raise ValueError("Старая выгрузка")
    lines=raw.lstrip("\ufeff")
    delim=max(("\t",";",","),key=lines.count)
    rows=csv.reader(io.StringIO(lines),delimiter=delim)
    return ingest(db,((r[0],r[1]) for r in rows if len(r)>=2),stamp,"Выгрузка")


def fetch(cfg,phrase):
    class Direct(urllib.request.HTTPRedirectHandler):
        def redirect_request(self,*args):
            return None
    body=dict(folderId=cfg["folder"],regions=[str(cfg["region"])],phrase=phrase,numPhrases="100")
    req=urllib.request.Request("https://searchapi.api.cloud.yandex.net/v2/wordstat/topRequests",
        data=json.dumps(body).encode(),headers={"Authorization":"Api-Key "+cfg["key"],"Content-Type":"application/json"})
    with urllib.request.build_opener(Direct()).open(req,timeout=15) as response:
        return json.load(response)["results"]


def sync(db,folder,now,request=fetch):
    path=folder/"market-wordstat.json"
    if not path.is_file():
        return "API выключен"
    cfg=json.loads(path.read_text())
    if cfg.get("allow_billing") is not True or not all(cfg.get(k) for k in ("key","folder","region")):
        return "API выключен"
    day=datetime.fromtimestamp(now,market.MSK).date().isoformat()
    tasks=[]
    with db:
        db.execute("BEGIN IMMEDIATE")
        used=db.execute("SELECT COUNT(*) FROM api_usage WHERE day LIKE ?",(day[:7]+"%",)).fetchone()[0]
        for slug,phrase in PHRASES.items():
            if used>=30:
                break
            if db.execute("SELECT 1 FROM api_usage WHERE slug=? AND day>=?",(slug,
                    datetime.fromtimestamp(now-6*DAY,market.MSK).date().isoformat())).fetchone():
                continue
            db.execute("INSERT INTO api_usage VALUES (?,?)",(day,slug))
            used+=1
            tasks.append(phrase)
    for phrase in tasks:
        results=request(cfg,phrase)
        ingest(db,((r["phrase"],r["count"]) for r in results),now,"API")
    return f"Вордстат · запросов {len(tasks)}"


def select(db,folder,now):
    with closing(sqlite3.connect((folder/"berkat.db").resolve().as_uri()+"?mode=ro",uri=True)) as source:
        data=market.collect(source,now)
    scores={r["slug"]:r["n"] for r in db.execute("SELECT * FROM demand WHERE stamp>=?",(now-30*DAY,))}
    data.sort(key=lambda d:(scores.get(d["slug"],0),d["n"]),reverse=True)
    with db:
        db.execute("BEGIN IMMEDIATE")
        for d in data:
            row=db.execute("SELECT * FROM reports WHERE slug=? ORDER BY stamp DESC LIMIT 1",(d["slug"],)).fetchone()
            if row:
                if row["status"]=="draft" and row["stamp"]>now-7*DAY:
                    if not row["note"] and row["retry"]<=now:
                        return d["slug"],row["id"]
                    continue
                if row["stamp"]>now-7*DAY or row["pending"]:
                    continue
                if row["status"] in ("archived","rejected"):
                    continue
                if row["status"]=="draft":
                    continue
            return d["slug"],market.enqueue(db,d)
    return None


def run(folder,now=None):
    now=int(now or time.time())
    day=datetime.fromtimestamp(now,market.MSK).date().isoformat()
    with closing(market.connect(folder)) as db:
        setup(db)
        with db:
            if not db.execute("INSERT OR IGNORE INTO runs VALUES (?,?)",(day,"В работе")).rowcount:
                return "Сегодня уже выполнялось"
        try:
            status=sync(db,folder,now)
        except Exception:
            status="Вордстат недоступен"
        try:
            candidate=select(db,folder,now)
            if candidate:
                slug,key=candidate
                note=market.generate(db,key,market.secret(folder))
                result=market.TOPICS[slug]["name"]+" · "+note
            else:
                result="Нет новых подходящих срезов"
        except Exception:
            result="Ошибка обработки среза"
        msg=status+" · "+result
        with db:
            db.execute("UPDATE runs SET result=? WHERE day=?",(msg,day))
            db.execute("INSERT INTO journal VALUES(?,?,?)",(now,"Ежедневный запуск",msg))
        return msg


if __name__=="__main__":
    print(run(market.DATA))
