"""Server-rendered market landing and editorial reports. No client-side API dependency."""
from datetime import datetime
from html import escape
from pathlib import Path
from urllib.parse import urlencode

from aiohttp import web

import market
import market_metrics
from market_stats import CITIES, DAYS, MSK, TOPICS

HERE = Path(__file__).parent
CSS = (HERE / "market.css").read_text(encoding="utf-8")
LANDSCAPE = (HERE / "market.svg").read_text(encoding="utf-8")
SITE = "https://berkatnew.ru"
ICONS = {
    "houses":"M2 11L12 3l10 8M5 9v12h14V9M10 21v-7h4v7",
    "land":"M2 17l5-12h10l5 12-10 4zM7 5l5 16M5 11h14",
    "cars": "M3 16v-5l2-1 2-5h10l2 5 2 1v5H3zm2 0v3m14-3v3M5 10h14M6 13h2m8 0h2",
    "flats": "M4 21V4h10v17M14 9h6v12M2 21h20M8 8h2m-2 4h2m-2 4h2m7-3h.1m-.1 4h.1",
    "arrow": "M4 12h16m-7-7 7 7-7 7",
    "calendar": "M4 5h16v16H4zM8 3v4m8-4v4M4 10h16",
    "graph": "M4 19V9m5 10V4m5 15v-7m5 7V7",
}


def icon(name):
    return f'<svg aria-hidden="true" width="21" height="21" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="{ICONS[name]}"/></svg>'


def num(x):
    return f"{x:,}".replace(",", " ")


def date(ts):
    return datetime.fromtimestamp(ts, MSK).strftime("%d.%m.%Y")


def listings(slug, low, high):
    t = TOPICS[slug]
    params = {"min":low, "max":high}
    if slug!="cars":
        params["city"] = CITIES[0]
    return escape(f"{SITE}/c/{t['cat']}/{t['sub']}?" + urlencode(params))


def chart(d):
    slug = d["slug"]
    edges = TOPICS[slug]["bounds"]
    rows = []
    for a,b,n in zip(edges, edges[1:], d["counts"]):
        width = 100*n/max(d["counts"])
        current = ' class="focus"' if a <= d["median"] < b else ""
        label = f"{num(a)} – {num(b)}"
        rows.append(f'<a{current} href="{listings(slug,a,b-1)}" aria-label="От {num(a)} до {num(b-1)} рублей, объявлений в выборке {n}. Открыть каталог">'
                    f'<span>{label}</span><i><b style="width:{width:.2f}%"></b></i><strong>{num(n)}</strong></a>')
    return f"""<section class="panel chart"><div class="row"><h2>Распределение цен</h2>{icon('graph')}</div>
    <div class="row guide"><span>Цена, ₽</span><span>Объявления</span></div>
    {''.join(rows)}
    <div class="legend"><i></i> Диапазон с медианой</div>
    <p>Выберите строку, чтобы открыть объявления в этом диапазоне. Верхняя граница не включена.</p></section>"""


def story(d, full):
    slug = d["slug"]
    a,b = num(d["q1"]),num(d["q3"])
    noun = dict(cars="автомобилей",flats="квартир",houses="домов",land="земельных участков")[slug]
    tips = ("Сравнивайте машины одной модели и года выпуска. Уточните пробег и состояние кузова. "
            "Проверьте, указана ли полная стоимость машины или только первый платёж." if slug=="cars" else
            "Сопоставьте площадь, район и состояние отделки. Разделите полную цену каждой квартиры "
            "на её площадь, чтобы сравнить стоимость квадратного метра.")
    if slug=="houses":
        tips="Сравните площадь дома и участка, состояние крыши и отопления. Уточните, входят ли в стоимость хозяйственные постройки."
    if slug=="land":
        tips="Сравните стоимость сотки и расходы на подведение коммуникаций. Уточните границы участка и разрешённое использование земли."
    parts=escape(d["note"]).split("\n\n") if d["note"] else [tips]
    tips=parts[0]
    if full:
        i = d["counts"].index(max(d["counts"]))
        lower, upper = TOPICS[slug]["bounds"][i:i+2]
        offers = d["counts"][i]
        share = round(100 * offers / d["n"])
        guide="".join(f"<h3>{heading}</h3><p>{paragraph}</p>" for heading,paragraph in zip(
            ("Что влияет на сравнение","Как проверить низкую цену","Что спросить перед просмотром"),parts))
        return f"""<section class="panel story"><span class="over">Разбор цен</span><h2>Как сравнивать предложения</h2>
        <p>За период с {date(d['start'])} по {date(d['end'])} медианная цена {noun} в выборке составила
        <b>{num(d['median'])} ₽</b>. Это середина ряда, если расположить цены от меньшей к большей.</p>
        <p>Между нижним и верхним квартилями — <b>от {a} до {b} ₽</b>. На этот интервал приходится примерно половина предложений. Он не определяет справедливую цену конкретного объекта.</p>
        <p>В диапазоне от {num(lower)} до {num(upper)} ₽ больше всего объявлений в этой разбивке — {num(offers)} из {num(d['n'])} ({share}%). Границы интервалов различаются, поэтому по числу объявлений нельзя судить о спросе.</p>
        {guide}
        <a class="action" href="{listings(slug,d['q1'],d['q3'])}">Посмотреть предложения {icon('arrow')}</a></section>"""
    return f"""<section class="panel story"><span class="over">Разбор цен</span><h2>На какой бюджет ориентироваться?</h2>
    <p>Примерно половина предложений попадает в диапазон <b>от {a} до {b} ₽</b>.</p>
    <p>{tips}</p>
    <a class="more" href="/prices/{slug}">Читать разбор {icon('arrow')}</a></section>"""


def render(data, slug, full, canonical, noindex):
    d = data[slug]
    spec = TOPICS[slug]
    title = spec["title"] if full else "Цены в Ингушетии"
    desc = f'{spec["name"]} · {spec["area"]}. Медиана {num(d["median"])} ₽ по данным Berkat New на {date(d["end"])}.'
    tabs = "".join(f'<a href="/prices?topic={k}"' + (' aria-current="page"' if k==slug else '') +
                   f'>{icon(k)}{t["name"]}</a>' for k,t in TOPICS.items() if k in data)
    if full:
        tabs = f'<a href="/prices?topic={slug}">← Все цены</a>'
    stamp = "Предпросмотр · " if d["draft"] else ""
    robots = "noindex, follow" if noindex else "index, follow"
    region = ", ".join(CITIES) if slug=="cars" else CITIES[0]
    return f"""<!doctype html><html lang="ru"><head><meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>{title} — Berkat New</title><meta name="description" content="{desc}">
    <meta name="robots" content="{robots}"><link rel="canonical" href="{escape(canonical)}">
    <style>{CSS}</style></head><body>
    <header><div class="wrap row"><a class="logo" href="{SITE}/"><svg aria-hidden="true" width="36" height="36" viewBox="0 0 40 40"><rect width="40" height="40" rx="12" fill="#087860"/><path d="M17 33.5 18.4 14h3.2l1.4 19.5zM15.6 14 20 6.5l4.4 7.5z" fill="#fff"/></svg>Berkat<span>New</span></a>
    <a href="{SITE}/cats">Каталог {icon('arrow')}</a></div></header>
    <main class="wrap">
    <div class="heading"><div><div class="over">{stamp}Цены предложений</div><h1>{title}</h1></div>
    <span class="date">{icon('calendar')} Срез на {date(d['end'])}</span></div>
    <nav>{tabs}</nav>
    <section class="hero">{LANDSCAPE}<div class="hero-copy">
    <div class="area">{spec['name']} <span>·</span> {spec['area']}</div>
    <div class="value">{num(d['median'])} ₽</div>
    <div class="hint">Медиана цен предложений за {DAYS} дней</div>
    <div class="facts"><div><small>Объявлений</small><strong>{num(d['n'])}</strong></div>
    <div><small>Центральные 50% цен</small><strong>{num(d['q1'])} – {num(d['q3'])} ₽</strong></div></div></div>
    </section>
    <div class="grid">{chart(d)}<aside>{story(d,full)}
    <details class="panel"><summary>Как мы считаем цены</summary>
    <p>Источник — объявления Berkat New, активные по данным базы на {date(d['end'])}. Учитываем публикации за последние {DAYS} дней по московскому времени. Города выборки — {region}.</p>
    <p>Берём цены в рублях от {num(spec['bounds'][0])} до {num(spec['bounds'][-1])} ₽ исключая верхнюю границу. Исключаем повторы с одинаковым городом, ценой, заголовком и описанием, а также явные запросы на покупку, аренду и авансовые платежи. Фильтры могут пропустить ошибки продавцов.</p>
    <p>Это запрашиваемые цены. Итоговые суммы сделок неизвестны. В каталоге отображаются текущие предложения по цене, без ограничений среза по дате и повторам. Для автомобилей открыт весь регион.</p></details></aside></div>
    <div class="related">{''.join(f'<a href="/prices/{k}">{TOPICS[k]["title"]}</a>' for k in TOPICS if k in data and (not full or k!=slug))}</div>
    <footer>Обзор Berkat New · {date(d['start'])} — {date(d['end'])}</footer></main></body></html>"""


def paths(folder):
    data = market.reports(folder)
    return (["/prices"] + ["/prices/"+k for k in data]) if data else []


def install(app, folder, canon, preview=False):
    async def report(request):
        data = market.reports(folder, preview)
        article = request.match_info.get("slug")
        slug = article or request.query.get("topic") or next((k for k in TOPICS if k in data),None)
        if slug not in data:
            raise web.HTTPNotFound(text="Недостаточно проверенных данных для обзора.",
                                   headers={"X-Robots-Tag":"noindex","Cache-Control":"no-store"})
        hidden = preview or bool(request.query_string) or request.host.split(":")[0] != canon.split("://")[1]
        headers = {"Cache-Control":"no-store" if preview else "public, max-age=300"}
        if hidden:
            headers["X-Robots-Tag"] = "noindex"
        html = render(data,slug,bool(article),canon+request.path,hidden)
        if not preview and (folder/"market-panel.json").is_file():
            html = html.replace("</body>",market_metrics.TRACK+"</body>")
        return web.Response(text=html,
                            content_type="text/html",headers=headers)
    app.router.add_get("/prices",report)
    app.router.add_get("/prices/{slug}",report)


def preview(folder):
    app = web.Application()
    install(app,folder,SITE,preview=True)
    app.router.add_static("/assets/fonts",HERE.parent/"web/assets/fonts")
    web.run_app(app,host="127.0.0.1",port=8741,access_log=None)
