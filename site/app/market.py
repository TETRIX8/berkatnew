"""Editorial queue for market reports. No write or generation endpoint on the public site."""
import argparse
import hashlib
import json
import os
import re
import sqlite3
import time
import urllib.request
from contextlib import closing
from datetime import datetime
from pathlib import Path

from market_stats import DAYS, MIN_SAMPLE, MSK, TOPICS, collect

MODEL = "nvidia/nemotron-3.5-lightning:free"
BASE = "https://openrouter.ai/api/v1/"
MAX_AGE = 45 * 86400
DATA = Path(os.environ.get("DATA_DIR", "/data"))


def connect(folder):
    db = sqlite3.connect(folder / "market.sqlite", timeout=5)
    db.row_factory = sqlite3.Row
    db.execute("""CREATE TABLE IF NOT EXISTS reports(
        id TEXT PRIMARY KEY, slug TEXT, stamp INTEGER, facts TEXT, note TEXT DEFAULT '',
        status TEXT DEFAULT 'draft', retry INTEGER DEFAULT 0, reviewed INTEGER,
        UNIQUE(slug,stamp))""")
    if "pending" not in {r[1] for r in db.execute("PRAGMA table_info(reports)")}:
        db.execute("ALTER TABLE reports ADD COLUMN pending TEXT NOT NULL DEFAULT ''")
    return db


def valid(d):
    try:
        edges = TOPICS[d["slug"]]["bounds"]
        return (set(d) == {"slug","end","start","median","q1","q3","n","counts"}
                and all(type(d[k]) is int for k in ("start","end","n","q1","median","q3"))
                and d["end"] - d["start"] == DAYS*86400
                and d["end"] <= time.time()+300 and d["n"] >= MIN_SAMPLE
                and edges[0] <= d["q1"] <= d["median"] <= d["q3"] < edges[-1]
                and len(d["counts"]) == len(edges)-1 and sum(d["counts"]) == d["n"]
                and all(type(n) is int and n >= 0 for n in d["counts"]))
    except (TypeError, KeyError, ValueError):
        return False


def enqueue(db, d):
    if not valid(d):
        raise ValueError("Недостаточно данных или неверный срез")
    text = json.dumps(d, sort_keys=True)
    identity = {k:v for k,v in d.items() if k not in ("start","end")}
    day = datetime.fromtimestamp(d["end"], MSK).date().isoformat()
    key = hashlib.sha256((day+json.dumps(identity,sort_keys=True)).encode()).hexdigest()[:16]
    with db:
        db.execute("INSERT OR IGNORE INTO reports(id,slug,stamp,facts) VALUES (?,?,?,?)",
                   (key,d["slug"],d["end"],text))
        row = db.execute("SELECT id FROM reports WHERE slug=? AND stamp=?", (d["slug"],d["end"])).fetchone()
    return row[0] if row else key


def safe_note(text):
    # Reject numerical claims, markup, links and contact details. Review prose separately.
    if isinstance(text,str) and "\n\n" in text:
        parts=text.split("\n\n")
        return len(parts)==len(set(parts))==3 and all(safe_note(p) for p in parts)
    return (isinstance(text,str) and 80 <= len(text) <= 650
            and re.fullmatch(r"[А-Яа-яЁё ,.:!?«»—–\-]+",text)
            and not re.search(r"\b(?:нол|нул|один|одн|дв[аеу]|три|четыр|пят|шест|семь|восем|девят|десят|сот|тысяч|миллион|процент|рубл|вдвое|втрое|половин|большинств|вырос|сниз|подешев|подорож)\w*",text,re.I))


def request_json(endpoint, key=None, payload=None):
    headers = {"Content-Type":"application/json"}
    if key:
        headers["Authorization"] = "Bearer " + key
    body = json.dumps(payload).encode() if payload else None
    req = urllib.request.Request(BASE+endpoint, data=body,headers=headers)
    # Never redirect a request carrying a secret.
    class Direct(urllib.request.HTTPRedirectHandler):
        def redirect_request(self,*args):
            return None
    with urllib.request.build_opener(Direct()).open(req, timeout=35) as res:
        return json.load(res)


def secret(folder):
    path = folder/"market-openrouter.key"
    return os.environ.get("OPENROUTER_API_KEY") or (path.read_text().strip() if path.is_file() else "")


def free_model(call=request_json):
    model = next(m for m in call("models")["data"] if m["id"] == MODEL)
    rates = model["pricing"]
    return MODEL.endswith(":free") and all(float(rates[k]) == 0 for k in ("prompt","completion")) and all(
        float(rates.get(k,0)) == 0 for k in ("request","internal_reasoning","input_cache_read","input_cache_write"))


def generate(db, key, token, call=request_json, *, editorial=False):
    if not token:
        return "Нет серверного ключа. Черновик сохранён."
    now = int(time.time())
    with db:
        changed = db.execute("""UPDATE reports SET retry=? WHERE id=? AND status=?
                            AND note='' AND pending='' AND retry<=? AND stamp>=?""",
                            (now+3600,key,"approved" if editorial else "draft",now,now-MAX_AGE)).rowcount
    if not changed:
        return "Запись не готова к генерации."
    try:
        d = json.loads(db.execute("SELECT facts FROM reports WHERE id=?",(key,)).fetchone()[0])
        if not valid(d):
            raise ValueError()
        if not free_model(call):
            raise ValueError()
        facts = {k:d[k] for k in ("n","q1","median","q3")}
        facts["topic"] = TOPICS[d["slug"]]["title"]
        focus={"houses":"площадь и материал стен дома, ремонт крыши, отопление и подключение воды",
               "land":"площадь участка и подъезд к нему, стоимость подключения электричества, границы участка",
               "cars":"год выпуска и пробег, стоимость ремонта кузова, история обслуживания",
               "flats":"площадь квартиры и этаж, замена проводки, состояние отделки"}[d["slug"]]
        response = call("chat/completions",token,{
            "model": MODEL, "max_tokens": 2048, "reasoning":{"enabled":False}, "temperature": 0.2,
            "provider":{"allow_fallbacks":False,"max_price":{"prompt":0,"completion":0,"request":0}},
            "messages":[{"role":"system","content":
                "Напиши по-русски короткий практический разбор для покупателя. Только три абзаца без заголовков, "
                "разделяй пустой строкой. В каждом абзаце по два коротких предложения, от ста до двухсот символов. "
                "Начни абзацы словами Сравните, Проверьте, Уточните соответственно. "
                "Темы абзацев по порядку — "+focus+". Объясни, как покупатель может проверить эти детали. "
                "Обращайся на вы. Без юридических советов, выводов о рынке, чисел даже прописью, долей и сумм. "
                "Пиши исключительно русскими буквами. Не используй иностранные слова и разметку."},
                {"role":"user","content":json.dumps(facts,ensure_ascii=False)}]})
        body=response["choices"][0]["message"]["content"].strip()
        parts=[" ".join(p.split()) for p in re.split(r"\n\s*\n",body)]
        if len(parts)==1:
            parts=[p.strip() for p in body.splitlines() if p.strip()]
        note="\n\n".join(parts)
        if len(parts)!=3 or not safe_note(note):
            return "Генерация отложена на час. Ответ не прошёл проверку структуры или текста."
    except urllib.error.HTTPError as exc:
        return f"Генерация отложена на час. OpenRouter HTTP {exc.code}."
    except Exception:
        return "Генерация отложена на час. Модель недоступна или ответ неполный."
    with db:
        if editorial:
            changed=db.execute("UPDATE reports SET pending=? WHERE id=? AND status='approved' AND note='' AND pending=''",(note,key))
        else:
            changed=db.execute("UPDATE reports SET note=? WHERE id=? AND status='draft' AND note=''",(note,key))
        if not changed.rowcount:
            return "Статус изменился, текст не сохранён."
    return "Проверьте текст перед публикацией."


def revision(row):
    return hashlib.sha256((row["facts"]+row["note"]+row["pending"]).encode()).hexdigest()[:12]


def review_update(db,key,digest,publish):
    with db:
        db.execute("BEGIN IMMEDIATE")
        row=db.execute("SELECT * FROM reports WHERE id=? AND status='approved'",(key,)).fetchone()
        if not row or revision(row)!=digest or not safe_note(row["pending"]):
            raise ValueError("Повторно проверьте текст")
        if publish:
            if row["stamp"]<time.time()-MAX_AGE or not valid(json.loads(row["facts"])):
                raise ValueError("Срез устарел")
            db.execute("UPDATE reports SET note=pending,pending='',reviewed=? WHERE id=?",(int(time.time()),key))
        else:
            db.execute("UPDATE reports SET pending='',retry=? WHERE id=?",(row["stamp"]+MAX_AGE+1,key))


def review(db, key, digest, publish):
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM reports WHERE id=? AND status='draft'",(key,)).fetchone()
        if not row or revision(row) != digest:
            raise ValueError("Повторно проверьте версию черновика")
        if publish:
            if not valid(json.loads(row["facts"])) or (row["note"] and not safe_note(row["note"])):
                raise ValueError("Недопустимый срез")
            if row["stamp"] < time.time()-MAX_AGE or db.execute(
                    "SELECT 1 FROM reports WHERE slug=? AND status='approved' AND stamp>=?",
                    (row["slug"],row["stamp"])).fetchone():
                raise ValueError("Срез устарел")
            db.execute("UPDATE reports SET status='archived' WHERE slug=? AND status='approved'",(row["slug"],))
        db.execute("UPDATE reports SET status=?,reviewed=? WHERE id=?",
                   ("approved" if publish else "rejected",int(time.time()),key))


def reports(folder, preview=False):
    if not (folder/"market.sqlite").is_file():
        return {}
    result = {}
    try:
        with closing(sqlite3.connect((folder/"market.sqlite").resolve().as_uri()+"?mode=ro", uri=True, timeout=0.1)) as db:
            db.row_factory = sqlite3.Row
            for row in db.execute("""SELECT * FROM reports WHERE ((status='approved' AND reviewed IS NOT NULL) OR (? AND status='draft'))
                                     AND stamp>=? ORDER BY stamp DESC""",(preview,int(time.time())-MAX_AGE)):
                d = json.loads(row["facts"])
                if valid(d) and (not row["note"] or safe_note(row["note"])):
                    result.setdefault(d["slug"],dict(d,note=row["note"],draft=row["status"]=="draft"))
    except (sqlite3.Error,ValueError):
        return {}
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command",choices=["collect","list","write","approve","reject","preview"])
    parser.add_argument("id",nargs="?")
    parser.add_argument("digest",nargs="?")
    args = parser.parse_args()
    if args.command=="preview":
        from market_web import preview
        return preview(DATA)
    with closing(connect(DATA)) as db:
        if args.command=="collect":
            with closing(sqlite3.connect((DATA/"berkat.db").resolve().as_uri()+"?mode=ro",uri=True)) as source:
                for d in collect(source):
                    print(d["slug"],enqueue(db,d))
        if args.command=="list":
            for row in db.execute("SELECT * FROM reports WHERE status='draft' ORDER BY stamp DESC"):
                print(row["id"],revision(row),row["facts"],row["note"] or "Текст по шаблону")
        if args.command=="write":
            print(generate(db,args.id,secret(DATA)))
        if args.command in ("approve","reject"):
            review(db,args.id,args.digest,args.command=="approve")


if __name__=="__main__":
    main()
