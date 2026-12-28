"""Private editorial console, enabled only by a server-side configuration."""
import asyncio
from collections import deque
from contextlib import closing
from datetime import datetime
import hashlib
from html import escape
import json
import re
import secrets
import sqlite3
import time

from aiohttp import web
import market
import market_daily
import market_web
import market_metrics as metrics

COOKIE = "__Host-market"
HEAD = {"Cache-Control":"private, no-store", "X-Robots-Tag":"noindex, nofollow, noarchive",
        "Referrer-Policy":"same-origin", "X-Frame-Options":"DENY",
        "Content-Security-Policy":"default-src 'none'; style-src 'unsafe-inline'; font-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"}
STYLE = """
*{box-sizing:border-box}body{margin:0;background:#f4f6f2;color:#123831;font:16px/1.5 system-ui}
main{width:min(1120px,94%);margin:28px auto}h1,h2,p{margin:0 0 12px}h1{font-size:clamp(24px,4vw,36px)}h2{font-size:18px}
header,.row{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap}
section,article,.notice{border:1px solid #dfe6df;background:white;padding:20px;border-radius:20px;margin:14px 0;min-width:0;overflow-wrap:anywhere}
article{background:#f8faf8}small,footer{color:#516c64}strong{font-size:32px;display:block}
.grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:14px}
button,input,a{font:inherit;font-weight:600;border:0;border-radius:12px;padding:10px 14px;cursor:pointer;text-decoration:none}
button{color:white;background:#06755c}button:hover{background:#064d41}a,.notice{background:#dcf4e9;color:#05543f}
input{border:1px solid #aac5ba;width:100%;margin:12px 0;cursor:text}.warn{background:#8c3832}
form{margin:0;display:flex;gap:8px;flex-wrap:wrap}details{margin-top:12px}summary{cursor:pointer;color:#09644e}
meter{width:100%;height:14px;accent-color:#06755c}nav{display:flex;gap:6px;flex-wrap:wrap;margin:16px 0}
.active{color:#fff;background:#084c42}.login{max-width:430px;margin:12vh auto}
.plot{display:flex;align-items:end;justify-content:space-around;gap:2px;height:118px;margin:12px 0 4px;background:repeating-linear-gradient(0deg,#e1eae6 0 1px,transparent 1px 29px)}
.plot i{display:block;position:relative;max-width:46px;flex:1;background:var(--ink);border-radius:5px 5px 0 0}
.plot i:hover{filter:brightness(.76)}.plot b{position:absolute;bottom:100%;left:50%;transform:translateX(-50%);font:600 12px system-ui}
table{width:100%;font-size:clamp(11px,2vw,15px);text-align:right}td,th{padding:5px 1px;border-bottom:1px solid #e6ede8}td:first-child,th:first-child{text-align:left}
@media(max-width:740px){.grid{grid-template-columns:1fr;gap:0}section,article{padding:14px;margin:6px 0}main{margin:14px auto}button,a{font-size:14px;padding:10px}}
"""


def tracker(folder):
    return metrics.TRACK if (folder/"market-panel.json").is_file() else ""


def html(content,status=200):
    return web.Response(text='<!doctype html><html lang="ru"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        '<title>Редакция · Berkat New</title><style>'+STYLE+'</style><main>'+content+'</main></html>',
        content_type="text/html",status=status,headers=HEAD)


def login(msg="",status=200):
    return html(f"""<section class="login"><small>BERKAT NEW</small><h1>Вход в редакцию</h1>
    <p>{msg}</p><form method="post"><label for="code">Код доступа</label>
    <input id="code" name="code" type="password" maxlength="100" required autocomplete="current-password">
    <button name="action" value="login">Войти</button></form></section>""",status)


def plot(daily,index):
    if not daily:
        return ""
    top=max(v[index] for v in daily.values()) or 1
    color=("#078468","#5068bf","#c07523")[index]
    bars=""
    for day,nums in daily.items():
        n=nums[index]
        label=f"<b>{n}</b>" if len(daily)<=7 else ""
        bars+=f'<i title="{day} · {n}" style="height:{80*n/top:.3f}%">{label}</i>'
    def short(day):
        return day[8:10]+"."+day[5:7]
    last=short(max(daily)) if len(daily)>1 else "МСК"
    return f'<div class="plot" aria-hidden="true" style="--ink:{color}">{bars}</div><small class="row">{short(min(daily))}<span>{last}</span></small><hr style="border:1px solid #eef2ef">'


def table(title,items,daily,index):
    total=max(items.values(),default=0) or 1
    rows="".join(f'<div class="row"><span>{escape(k)}</span><b>{v}</b></div><meter value="{v}" max="{total}"></meter>'
                 for k,v in sorted(items.items(),key=lambda x:-x[1]))
    return f'<section><h2>{title}</h2><strong>{sum(items.values())}</strong>{plot(daily,index)}{rows or "Пока нет данных"}</section>'


def dashboard(folder,path,session,days):
    def form(action,title,row=None,warn=False):
        ident="" if not row else row["id"]+":"+market.revision(row)
        return f"""<form method="post"><input type="hidden" name="csrf" value="{session['csrf']}">
        <input type="hidden" name="item" value="{ident}">
        <button class="{'warn' if warn else ''}" name="action" value="{action}">{title}</button></form>"""
    pages,sources,clicks,daily=metrics.stats(folder,days)
    history_rows="".join(f"<tr><td>{day[8:10]}.{day[5:7]}</td><td>{a}</td><td>{b}</td><td>{c}</td></tr>" for day,(a,b,c) in reversed(daily.items()))
    links="".join(f'<a class="{"active" if n==days else ""}" href="{path}?days={n}">{title}</a>'
                  for n,title in [(1,"Сегодня"),(7,"7 дней"),(30,"30 дней")])
    msg=session.pop("msg","")
    notice=f'<p class="notice">{escape(msg)}</p>' if msg else ""
    key="Ключ задан" if market.secret(folder) else "Нет ключа · доступен шаблон"
    with closing(market.connect(folder)) as db:
        market_daily.setup(db)
        trends=db.execute("SELECT * FROM demand WHERE stamp>=? ORDER BY n DESC",(int(time.time())-30*86400,)).fetchall()
        rows=db.execute("SELECT * FROM reports ORDER BY stamp DESC LIMIT 100").fetchall()
        history=db.execute("SELECT stamp,action,result FROM journal ORDER BY rowid DESC LIMIT 20").fetchall()
    cards=""
    demand="".join(f'<p>{escape(r["phrase"])} · <b>{r["n"]}</b> <small>{r["source"]} · {clock(r["stamp"])[:10]}</small></p>' for r in trends)
    today=datetime.now(market.MSK).date().isoformat()
    for row in rows:
        d=json.loads(row["facts"])
        if not market.valid(d):
            continue
        name=market.TOPICS[d["slug"]]["title"]
        status=row["status"]
        label=dict(draft="Черновик",approved="Одобрено",archived="Архив",rejected="Отклонено")[status]
        actions=f'<a target="_blank" rel="noopener noreferrer" href="{path}?preview={row["id"]}">Читать статью ↗</a>'
        if status=="draft" and row["stamp"]>=time.time()-market.MAX_AGE:
            if not row["note"]:
                if row["retry"]>time.time():
                    actions+=f'<small>Повтор после {clock(row["retry"])}</small>'
                else:
                    actions+=form("write","Запустить ИИ",row)
            actions+=form("approve","Одобрить и опубликовать",row)+form("reject","Отклонить",row,True)
        elif status=="approved":
            if row["pending"]:
                label+=" · новый текст ИИ на проверке"
                actions+=form("accept_note","Опубликовать текст ИИ",row)+form("drop_note","Отклонить текст",row,True)
            elif not row["note"] and row["stamp"]>=time.time()-market.MAX_AGE:
                if row["retry"]<=time.time():
                    actions+=form("edit_ai","Создать черновик ИИ",row)
                elif row["retry"]<=row["stamp"]+market.MAX_AGE:
                    actions+=f'<small>Повтор после {clock(row["retry"])}</small>'
                else:
                    actions+='<small>Текст ИИ отклонён</small>'
            actions+=form("withdraw","Снять с публикации",row,True)
        if row["stamp"]<time.time()-market.MAX_AGE:
            label+=" · срез устарел"
        editor=""
        if status=="draft":
            editor=f"""<details><summary>Редактировать статью</summary>
            <form method="post"><input type="hidden" name="csrf" value="{session['csrf']}">
            <input type="hidden" name="item" value="{row['id']}:{market.revision(row)}">
            <p>Разделите три абзаца пустыми строками. Числа вставит сайт.</p>
            <textarea name="sheet" rows="12" style="width:100%;font:inherit" maxlength="2000">{escape(row['note'])}</textarea>
            <button name="action" value="edit">Сохранить без публикации</button></form></details>"""
        cards+=f"""<article><small>{label} · {clock(d['end'])} МСК</small><h2>{name}</h2>
        <p>Медиана предложений · <b>{market_web.num(d['median'])} ₽</b> · {d['n']} объявлений</p>
        <p style="white-space:pre-line">{escape(row['pending'] or row['note']) or 'Текст по шаблону'}</p><div class="row">{actions}</div>{editor}</article>"""
    logs="".join(f'<p><small>{clock(ts)} · {escape(a)}</small><br>{escape(t)}</p>' for ts,a,t in history)
    return f"""<header><div><small>BERKAT NEW / РЕДАКЦИЯ</small><h1>Обзор сайта</h1></div>{form('logout','Выйти')}</header>
    {notice}<nav>{links}</nav><div class="grid">{table("Просмотры",pages,daily,0)}{table("Входы на сайт",sources,daily,1)}{table("Из цен в каталог",clicks,daily,2)}</div>
    <section>Считаем просмотры разделов и клики, без идентификации людей. Входы исключают внутренние переходы.
    Данные с запуска счётчика, обновление до 10 секунд, время московское.
    <details><summary>Данные по дням</summary><table><tr><th>Дата</th><th>Просмотры</th><th>Входы</th><th>Клики</th></tr>{history_rows}</table></details></section>
    <section><h2>Темы из Яндекс Вордстата</h2>
    <p>Показываем самую частую подходящую фразу по каждой теме за последние 30 дней. Частотности разных фраз не складываются.</p>
    {demand or '<p>Нет свежей выгрузки. Приоритет тем определяется числом объявлений.</p>'}
    <details><summary>Импортировать запросы</summary>
    <p>В Вордстате выберите Ингушетию и «Топы запросов». Скопируйте два столбца с фразой и частотностью. Для недвижимости укажите Назрань в запросе.</p>
    <form method="post"><input type="hidden" name="csrf" value="{session['csrf']}">
    <label>Дата выгрузки<input type="date" name="day" required value="{today}" max="{today}"></label>
    <textarea name="sheet" required rows="6" style="width:100%" maxlength="20000" aria-label="Фраза и число запросов"></textarea>
    <button name="action" value="import">Загрузить данные</button></form></details>
    <p>До одного черновика в день. Публикация после проверки редактором.</p>{form("daily","Запустить ежедневный подбор")}</section>
    <section><h2>OpenRouter · только бесплатно</h2><p>{market.MODEL} · {key}</p>
    <div class="row">{form("check","Проверить модель и ключ")}<small>Один сохранённый абзац на срез. Публикация вручную.</small></div></section>
    <section><div class="row"><h2>Цены и статьи</h2>{form("collect","Собрать свежие данные")}</div>
    {cards or 'Пока нет срезов'}</section><section><h2>Последние действия</h2>{logs or 'Действий пока нет'}</section>"""


def clock(ts):
    return datetime.fromtimestamp(ts,market.MSK).strftime("%d.%m.%Y %H:%M")


def perform(folder,action,item,sheet="",day=""):
    if action=="daily":
        return market_daily.run(folder)
    with closing(market.connect(folder)) as db:
        if action=="import":
            n=market_daily.import_sheet(db,sheet,day)
            return f"Подходящих тем в выгрузке — {n}."
        if action=="check":
            if not market.free_model():
                return "Генерация остановлена. Модель не бесплатна."
            token=market.secret(folder)
            if not token:
                return "Бесплатная модель доступна. Ключ отсутствует, генерация отключена."
            try:
                market.request_json("key",token)["data"]
            except Exception:
                return "Модель бесплатна. Не удалось подтвердить ключ."
            return "Бесплатная модель найдена, ключ принят. Текст не генерировался."
        if action=="collect":
            with closing(sqlite3.connect((folder/"berkat.db").resolve().as_uri()+"?mode=ro",uri=True)) as src:
                data=market.collect(src)
            before=db.total_changes
            for d in data:
                market.enqueue(db,d)
            return f"Тем с достаточной выборкой — {len(data)}. Новых черновиков — {db.total_changes-before}."
        key,_,digest=item.partition(":")
        row=db.execute("SELECT * FROM reports WHERE id=?",(key,)).fetchone()
        if not row or digest!=market.revision(row):
            return "Версия изменилась. Проверьте текст заново."
        if action=="write":
            return market.generate(db,key,market.secret(folder))
        if action=="edit":
            note=sheet.replace("\r","").strip()
            if len(note.split("\n\n"))!=3 or not market.safe_note(note):
                return "Проверьте текст. Нужны три абзаца по 80–650 знаков без чисел, ссылок и разметки."
            with db:
                updated=db.execute("UPDATE reports SET note=? WHERE id=? AND status='draft' AND note=?",
                                   (note,key,row["note"]))
            return "Черновик сохранён." if updated.rowcount else "Версия изменилась."
        if action=="edit_ai":
            return market.generate(db,key,market.secret(folder),editorial=True)
        if action in ("accept_note","drop_note"):
            market.review_update(db,key,digest,action=="accept_note")
            return "Текст опубликован." if action=="accept_note" else "Текст отклонён."
        if action=="withdraw":
            with db:
                db.execute("UPDATE reports SET status='archived' WHERE id=? AND status='approved'",(key,))
            return "Материал снят с публикации."
        market.review(db,key,digest,action=="approve")
        return "Опубликовано." if action=="approve" else "Черновик отклонён."



def install(app,folder,canon,clear):
    config=folder/"market-panel.json"
    if not config.is_file():
        return
    cfg=json.loads(config.read_text())
    path=cfg["path"]
    assert re.fullmatch(r"/[a-z0-9]{12,48}",path)
    sessions={}
    failures=deque()
    lock=asyncio.Lock()
    metrics.install(app,folder,canon)
    with closing(market.connect(folder)) as db:
        db.execute("CREATE TABLE IF NOT EXISTS journal(stamp INTEGER,action TEXT,result TEXT)")

    async def panel(r):
        now=time.monotonic()
        for sid in list(sessions):
            if sessions[sid]["until"]<=now:
                sessions.pop(sid,None)
        sid=r.cookies.get(COOKIE,"")
        session=sessions.get(sid)
        if r.method=="GET":
            if not session:
                return login()
            if "preview" in r.query:
                with closing(market.connect(folder)) as db:
                    row=db.execute("SELECT * FROM reports WHERE id=?",(r.query["preview"],)).fetchone()
                if not row:
                    return html("Нет материала",404)
                d=json.loads(row["facts"])
                d.update(note=row["pending"] or row["note"],draft=True)
                body=market_web.render({d["slug"]:d},d["slug"],True,canon+"/prices/"+d["slug"],True)
                body=body.replace('/prices?topic='+d["slug"],path).replace("← Все цены","← Редакция")
                return web.Response(text=body,headers=HEAD,content_type="text/html")
            days=r.query.get("days","7")
            return html(await asyncio.to_thread(dashboard,folder,path,session,int(days) if days in ("1","7","30") else 7))
        if (r.headers.get("Origin")!=canon or r.content_type!="application/x-www-form-urlencoded"
                or not 1 <= (r.content_length or 0) <= (150000 if session else 1024)):
            return html("Запрос отклонён",403)
        data=await r.post()
        action=data.get("action","")
        redirect=web.Response(status=303,headers={**HEAD,"Location":path})
        if action=="login":
            while failures and failures[0]<now-300:
                failures.popleft()
            if len(failures)>=12:
                return login("Повторите через пять минут.",429)
            if not secrets.compare_digest(hashlib.sha256(data.get("code","").encode()).hexdigest(),cfg["hash"]):
                failures.append(now)
                return login("Неверный код.",401)
            if len(sessions)>=12:
                sessions.pop(next(iter(sessions)))
            sid=secrets.token_urlsafe(32)
            sessions[sid]=dict(until=now+3600,csrf=secrets.token_hex(24))
            redirect.set_cookie(COOKIE,sid,secure=True,httponly=True,samesite="Strict",path="/",max_age=3600)
            return redirect
        if not session or not secrets.compare_digest(data.get("csrf","").encode(),session["csrf"].encode()):
            return html("Войдите заново",403)
        if action=="logout":
            sessions.pop(sid,None)
            redirect.set_cookie(COOKIE,"",secure=True,httponly=True,samesite="Strict",path="/",max_age=0)
            return redirect
        labels=dict(collect="Новый срез",check="Проверка ИИ",write="Черновик ИИ",approve="Одобрение",
                    reject="Отклонение",withdraw="Снятие",edit_ai="Черновик к статье",
                    accept_note="Публикация текста",drop_note="Отклонение текста")
        labels.update({"import":"Вордстат","daily":"Подбор тем","edit":"Правка статьи"})
        if action not in labels or lock.locked():
            return html("Операция недоступна, обновите страницу.",409)
        async with lock:
            try:
                msg=await asyncio.to_thread(perform,folder,action,data.get("item",""),data.get("sheet",""),data.get("day",""))
            except Exception:
                msg="Не удалось выполнить операцию. Проверьте доступность сервиса и версию материала."
            if action in ("approve","withdraw"):
                clear()
            with closing(market.connect(folder)) as db,db:
                db.execute("INSERT INTO journal VALUES(?,?,?)",(int(time.time()),labels[action],msg))
            session["msg"]=msg
        return redirect

    app.router.add_get(path,panel,allow_head=False)
    app.router.add_post(path,panel)
