"""Price observations. Only summary statistics leave the read-only ads connection."""
import re
import time
from datetime import timedelta, timezone
from statistics import median, quantiles

MSK = timezone(timedelta(hours=3))
DAYS = 30
MIN_SAMPLE = 30
CITIES = ("Назрань", "Магас", "Сунжа", "Карабулак", "Малгобек")
TOPICS = {
    "cars": {"name": "Автомобили", "area": "Пять городов Ингушетии",
             "title": "Сколько стоят автомобили в Ингушетии",
             "cat": "avto", "sub": "legkovye-avtomobili",
             "bounds": [100000, 300000, 500000, 800000, 1200000, 2000000, 20000000]},
    "flats": {"name": "Квартиры", "area": "Назрань",
              "title": "Сколько стоят квартиры в Назрани",
              "cat": "nedvizhimost", "sub": "kvartira",
              "bounds": [1000000, 2500000, 3500000, 4500000, 5500000, 7000000, 50000000]},
    "houses": {"name":"Дома", "area":"Назрань", "title":"Сколько стоит дом в Назрани",
               "cat":"nedvizhimost","sub":"dom",
               "bounds":[1000000,3000000,5000000,7000000,10000000,15000000,80000000]},
    "land": {"name":"Участки", "area":"Назрань","title":"Сколько стоит участок в Назрани",
             "cat":"nedvizhimost","sub":"zemelnyi-uchastok",
             "bounds":[100000,500000,1000000,2000000,3000000,5000000,50000000]},
}
EXCLUDE = re.compile(r"\b(?:куплю|сниму|ищу|сдам|сда[её]тся|сдаю|аренд\w*|прокат|посуточно|выкуплю|взнос|ежемесячно|за\s+метр|за\s+кв|в\s+месяц)\b|/\s*м[²2]|[$€]", re.I)


def collect(db, now=None):
    now = int(time.time() if now is None else now)
    start = now - DAYS * 86400
    result = []
    for slug, spec in TOPICS.items():
        edges = spec["bounds"]
        seen = set()
        prices = []
        rows = db.execute("""
            SELECT city,price,price_raw,title,coalesce(nullif(full_text,''),text,'')
            FROM ads WHERE cat=? AND sub=? AND ts BETWEEN ? AND ?
            AND price >= ? AND price < ? AND (expires IS NULL OR expires<=0 OR expires>?)
            AND trim(coalesce(title,''))<>''""",
            (spec["cat"], spec["sub"], start, now, edges[0], edges[-1], now))
        for city, price, raw, title, body in rows:
            if city not in (CITIES if slug == "cars" else CITIES[:1]):
                continue
            if slug in ("land","houses") and re.search(r"за\s+сот|/\s*сот|помесячно|суточно|первоначальн",title+" "+body,re.I):
                continue
            if not isinstance(price, int) or not re.fullmatch(r"[\d\s.,]+(?:руб(?:лей|ля)?\.?|₽)", (raw or "").strip(), re.I):
                continue
            if EXCLUDE.search(title + " " + body):
                continue
            key = (city, price, " ".join(title.casefold().split()), " ".join(body.casefold().split()))
            if key not in seen:
                seen.add(key)
                prices.append(price)
        if len(prices) < MIN_SAMPLE:
            continue
        low, _, high = quantiles(prices, n=4, method="inclusive")
        result.append(dict(slug=slug, start=start, end=now, n=len(prices),
                           median=round(median(prices)), q1=round(low), q3=round(high),
                           counts=[sum(a <= x < b for x in prices) for a,b in zip(edges, edges[1:])]))
    return result
