"""Small, sequential, read-only SEO export of public berkatnew.ru HTML."""
import argparse
from datetime import datetime, timezone
import hashlib
import http.client
import json
from pathlib import Path
import re
import sys
import time
from urllib.parse import urljoin, urlsplit
from urllib.robotparser import RobotFileParser

from selectolax.lexbor import LexborHTMLParser

HOST = "berkatnew.ru"
BASE = "https://" + HOST
UA = "BerkatSEOExport/1.0 (+https://berkatnew.ru/; public HTML audit)"
MAX_BODY = 1_500_000
MAX_CACHE = 512_000
MAX_REQUESTS = 12
PAGE = re.compile(r"/(?:(?:cats|rights|prices(?:/[a-z-]+)?|ad/\d{1,9}|[cg]/[a-z0-9-]+(?:/[a-z0-9-]+){0,2})/?)?")
AMOUNT = r"(?:\d{1,3}(?: \d{3}){1,2}|\d{1,9})(?:[.,]\d{1,2})?"
PRICE = re.compile(r"(?<![\d+])"+AMOUNT+r"(?:\s*[–—-]\s*"+AMOUNT+r")?\s*(?:₽|руб(?:лей|ля)?\b)",re.I)
CONTACT = re.compile(
    r"(?i)(?:[\w.+-]{1,128}\s*@\s*[\w.-]+|@[\w.]+|(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog|wa\.me)/\S+"
    r"|\b(?:телеграм|telegram|ватсап|whatsapp|тг)\b\s*[:=–-]?\s*@?[\w.+()-]+"
    r"|(?:\+?\d[\s().–-]*){6,}\d)"
)
BLOCK = re.compile(r"(?i)captcha|капч[ау]|verify you are human|checking your browser|подтвердите,? что вы не робот|cf-chl-|cloudflare challenge")
LOGIN = re.compile(r"(?i)^(?:войти|вход|авторизация|sign in|log ?in|требуется авторизация|войдите в аккаунт)(?:\b|$)")
META = {"description", "robots", "og:title", "og:description", "og:type", "twitter:title", "twitter:description"}
HEADERS = {"content-type", "date", "last-modified", "cache-control", "x-robots-tag", "x-vercel-cache", "age"}


class Stop(Exception):
    """Stop the whole source. Never try the cache."""


class Invalid(Exception):
    pass


def now():
    return datetime.now(timezone.utc).isoformat()


def clean(value, limit=500):
    text = " ".join(value.split())
    chunks=[]
    start=0
    for m in PRICE.finditer(text):
        chunks.extend((CONTACT.sub("[скрыто]",text[start:m.start()]),m[0]))
        start=m.end()
    chunks.append(CONTACT.sub("[скрыто]",text[start:]))
    return "".join(chunks)[:limit]


def public_url(value, base=BASE + "/", image=False):
    if not isinstance(value, str) or not value or len(value) > 512 or re.search(r"[\s\\\x00-\x1f]", value):
        return None
    try:
        p = urlsplit(urljoin(base, value))
    except ValueError:
        return None
    if p.scheme != "https" or p.netloc.lower() != HOST or not p.path or ".." in p.path:
        return None
    if image:
        if not re.fullmatch(r"/(?:img|assets|images|upload)/[a-zA-Z0-9_./-]+", p.path):
            return None
    elif not PAGE.fullmatch(p.path):
        return None
    return BASE + p.path


def page_url(value, base=BASE + "/"):
    if not value or "?" in value or "#" in value or not value.startswith(("https://", "/")):
        return None
    return public_url(value, base)


def safe_headers(headers):
    return {k.lower(): v[:180] for k, v in headers.items()
            if k.lower() in HEADERS and isinstance(v, str) and re.fullmatch(r"[\w ./,;:=+*()-]{1,180}", v)}


def structured(obj, depth=0):
    """Keep only non-personal schema.org types and a small set of fields."""
    if depth > 5:
        return None
    if isinstance(obj, list):
        return [v for x in obj[:20] if (v := structured(x, depth+1))]
    if not isinstance(obj, dict):
        return None
    kind = obj.get("@type")
    if kind is not None and kind not in ("Product","Offer","AggregateOffer","Article","WebPage","WebSite",
                                          "CollectionPage","BreadcrumbList","ListItem","ItemList","NewsArticle"):
        return None
    out = {"@type": kind} if kind else {}
    for key in ("@graph","offers","itemListElement","item","mainEntity"):
        if key in obj:
            if key=="item" and isinstance(obj[key],str):
                val=public_url(obj[key])
            else:
                val=structured(obj[key],depth+1)
            if val:
                out[key]=val
    if kind:
        for key in ("headline","name","datePublished","dateModified","priceCurrency","position","price","numberOfItems"):
            val=obj.get(key)
            if isinstance(val,(str,int,float)) and not isinstance(val,bool):
                if key=="price" and re.fullmatch(r"\d{1,9}(?:\.\d{1,2})?",str(val)):
                    out[key]=str(val)
                else:
                    out[key]=clean(str(val),180)
        if obj.get("url") and (url:=public_url(obj["url"])):
            out["url"]=url
    return out or None


def result(url):
    return dict(source_url=url,status="partial",timestamp=now(),title="",meta={},links=[],images=[],
                text="",json_ld=[],prices=[],headers={},errors=[])


def extract(raw, url, row):
    tree=LexborHTMLParser(raw)
    def text(node):
        return node.text(separator=" ",strip=True) if node else ""
    title=text(tree.css_first("title"))
    heading=text(tree.css_first("h1"))
    if (BLOCK.search(raw) or LOGIN.search(title) or LOGIN.search(heading)
            or tree.css_first('input[type="password"],form[action*="/login"]')):
        raise Stop("challenge_or_login")
    if tree.css_first('meta[http-equiv="refresh" i]'):
        raise Stop("html_redirect")
    if not re.search(r"(?i)<(?:!doctype\s+html|html|head|body|title|main|article|section|h[1-6]|p|div|a|img)\b",raw):
        raise Invalid("invalid_html")
    row["title"]=clean(title,250)
    for node in tree.css("meta[content]")[:80]:
        attrs=node.attributes
        key=(attrs.get("name") or attrs.get("property") or "").lower()
        if key in META:
            row["meta"][key]=clean(attrs.get("content") or "")
    canonical=tree.css_first('link[rel="canonical"]')
    if canonical and (href:=public_url(canonical.attributes.get("href"),url)):
        row["meta"]["canonical"]=href
    for node in tree.css('script[type="application/ld+json"]')[:8]:
        try:
            if len(node.text()) > 100_000:
                raise ValueError()
            data=structured(json.loads(node.text()))
            if data:
                row["json_ld"].extend(data if isinstance(data,list) else [data])
        except (ValueError, RecursionError):
            row["errors"].append("invalid_json_ld")
    for node in reversed(tree.css("script,style,template,noscript,svg,[hidden],[aria-hidden=true],form")):
        node.decompose()
    for node in reversed(tree.css("[class],[id],[style]")):
        a=node.attributes
        if (re.search(r"(?i)phone|contact|seller|author|telegram|whatsapp", (a.get("class") or "")+" "+(a.get("id") or ""))
                or re.search(r"(?i)display\s*:\s*none|visibility\s*:\s*hidden",a.get("style") or "")):
            node.decompose()
    for node in tree.css("a[href]"):
        href=node.attributes.get("href") or ""
        if href.startswith(("#","?")):
            continue
        link=public_url(href,url)
        if link and link not in row["links"]:
            row["links"].append(link)
            if len(row["links"])>=100:
                break
    for node in tree.css("img"):
        src=public_url(node.attributes.get("src") or node.attributes.get("data-src"),url,True)
        if src:
            row["images"].append(dict(src=src,alt=clean(node.attributes.get("alt") or "",180)))
            if len(row["images"])>=40:
                break
    main=tree.css_first("main") or tree.css_first("article") or tree.body
    visible=" ".join(text(main).split())
    row["text"]=clean(visible,12000)
    row["prices"]=list(dict.fromkeys(m[0].strip() for m in PRICE.finditer(row["text"])))[:50]
    if not (row["text"] or row["title"] or row["images"] or row["links"] or row["json_ld"] or row["meta"]):
        if re.fullmatch(r"(?is)(?:\s|<!doctype html>|</?(?:html|head|body|main|div|section|p|br)\b[^>]*>)*",raw):
            return False
        raise Invalid("no_public_content")
    if not row["text"] and not row["images"]:
        row["errors"].append("missing_main_content")
    return True



def http_get(url, cap):
    conn=http.client.HTTPSConnection(HOST,timeout=10)
    try:
        conn.request("GET",urlsplit(url).path,headers={"User-Agent":UA,"Accept-Encoding":"identity","Connection":"close"})
        r=conn.getresponse()
        headers={k.lower():v for k,v in r.getheaders()}
        if r.status in (401,403,429) or 300<=r.status<400:
            return r.status,headers,b""
        body=r.read(cap+1)
        if len(body)>cap:
            raise Stop("response_limit")
        if r.length:
            raise Invalid("truncated_response")
        return r.status,headers,body
    finally:
        conn.close()


class Export:
    def __init__(self,cache=None,request=http_get,sleep=time.sleep,budget=MAX_REQUESTS):
        self.cache=cache
        self.request=request
        self.sleep=sleep
        self.budget=min(MAX_REQUESTS,budget)
        self.bytes_left=5_000_000
        self.delay=1
        self.used=0
        self.robots=None

    def allowed(self,url):
        if not self.robots.can_fetch(UA,url):
            raise Stop("robots_denied")

    def get(self,url,row=None):
        if self.used>=self.budget or self.bytes_left<=0:
            raise Stop("request_budget")
        if self.used:
            self.sleep(self.delay)
        self.used+=1
        cap=min(self.bytes_left,256000 if row is None else MAX_BODY)
        try:
            code,headers,raw=self.request(url,cap)
        except TimeoutError:
            self.bytes_left-=cap
            return "timeout",None
        except (OSError,http.client.HTTPException):
            raise Stop("transport_error")
        self.bytes_left-=len(raw)
        if len(raw)>cap:
            raise Stop("response_limit")
        if row is not None:
            row["headers"]=safe_headers(headers)
            row["http_status"]=code
        if code in (401,403,429) or "www-authenticate" in headers or headers.get("cf-mitigated")=="challenge":
            raise Stop(f"blocked_http_{code}")
        if 300<=code<400:
            dest=headers.get("location","")
            if row is None or not page_url(dest,url):
                raise Stop("unsafe_redirect")
            return "redirect",page_url(dest,url)
        if headers.get("content-encoding","identity").lower()!="identity":
            raise Stop("unexpected_encoding")
        body=raw.decode("utf-8-sig",errors="replace")
        if (BLOCK.search(body) or LOGIN.search(body.strip())
                or re.search(r"""(?is)<(?:title|h1)\b[^>]*>\s*(?:вход|войти|авторизация|sign in|log ?in)\b|<input\b[^>]*type\s*=\s*['"]?password|<form\b[^>]*action\s*=\s*['"]?[^>]*(?:login|signin|/auth)""",body)):
            raise Stop("challenge_or_login")
        if 500<=code<=599:
            return f"http_{code}",None
        if code not in (200,204):
            raise Invalid(f"http_{code}")
        if not body.strip():
            return "empty",None
        mime=headers.get("content-type","").split(";")[0].strip().lower()
        if mime not in (("text/plain",) if row is None else ("text/html","application/xhtml+xml")):
            raise Invalid("unexpected_content_type")
        if "\ufffd" in body or "\0" in body:
            raise Invalid("invalid_encoding")
        return "ok",body

    def rules(self):
        try:
            status,body=self.get(BASE+"/robots.txt")
            if status!="ok" or "<html" in body.lower() or not re.search(r"(?im)^\s*user-agent\s*:",body):
                raise Stop("robots_unavailable")
            # Fail closed on wildcard exclusions not supported by all stdlib versions.
            if re.search(r"(?im)^\s*disallow\s*:[^#\r\n]*[*$]",body):
                raise Stop("unsupported_robots_rule")
            self.robots=RobotFileParser()
            self.robots.parse(body.splitlines())
            self.delay=max(1,self.robots.crawl_delay(UA) or 0)
            rate=self.robots.request_rate(UA)
            if rate and rate.requests:
                self.delay=max(self.delay,rate.seconds/rate.requests)
            if self.delay>30:
                raise Stop("robots_delay_exceeds_budget")
        except Invalid as exc:
            raise Stop("robots_"+str(exc))

    def cache_path(self,url):
        return self.cache/(hashlib.sha256(url.encode()).hexdigest()+".json")

    def remember(self,row):
        if not self.cache or row["status"]!="ok" or row.get("final_url")!=row["source_url"]:
            return
        if re.search("no-store|private",row["headers"].get("cache-control",""),re.I):
            return
        try:
            self.cache.mkdir(mode=0o700,parents=True,exist_ok=True)
            data=json.dumps(row,ensure_ascii=False).encode()
            if len(data)<=MAX_CACHE:
                path=self.cache_path(row["source_url"])
                if not path.is_symlink():
                    path.write_bytes(data)
        except OSError:
            row["errors"].append("cache_write_failed")

    def fallback(self,row):
        if not self.cache or row.get("final_url")!=row["source_url"]:
            return
        url=row["source_url"]
        self.allowed(url)
        try:
            path=self.cache_path(url)
            if path.is_symlink() or not path.is_file() or path.stat().st_size>MAX_CACHE:
                return
            old=json.loads(path.read_bytes())
            age=datetime.now(timezone.utc)-datetime.fromisoformat(old["timestamp"])
            if (old["source_url"]!=url or old["final_url"]!=url or old["status"]!="ok"
                    or old["http_status"]!=200 or not 0<=age.total_seconds()<=7*86400):
                return
            fields=dict(title=clean(old["title"],250),text=clean(old["text"],12000),
                        meta={k:clean(v) for k,v in old["meta"].items() if k in META},
                        links=[v for v in old["links"][:100] if public_url(v)==v and v],
                        images=[dict(src=i["src"],alt=clean(i["alt"],180)) for i in old["images"][:40]
                                if i["src"] and public_url(i["src"],image=True)==i["src"]],
                        prices=[v for v in old["prices"][:50] if PRICE.fullmatch(v)],
                        json_ld=structured(old["json_ld"]))
            if not fields["text"] and not fields["images"]:
                return
            if (canonical:=public_url(old["meta"].get("canonical"))):
                fields["meta"]["canonical"]=canonical
            row.update(**fields,status="fallback",cached_at=old["timestamp"])
        except (KeyError,AttributeError,TypeError,ValueError,OSError,RecursionError):
            row["errors"].append("invalid_cache")

    def page(self,row):
        url=row["source_url"]
        visited=set()
        retries=0
        while True:
            self.allowed(url)
            row.update(final_url=url,headers={},http_status=None)
            reason,data=self.get(url,row)
            if reason=="redirect":
                visited.add(url)
                if data in visited or len(visited)>2:
                    raise Stop("redirect_limit")
                url=data
                continue
            if reason=="ok":
                if extract(data,url,row):
                    row["status"]="partial" if "invalid_json_ld" in row["errors"] or "missing_main_content" in row["errors"] else "ok"
                    self.remember(row)
                    return
                reason="empty_html"
            row["errors"].append(reason)
            if retries:
                self.fallback(row)
                return
            retries+=1
            self.sleep(2)

    def run(self,urls):
        stopped=None
        for url in urls:
            row=result(url)
            try:
                if stopped:
                    raise Stop("skipped_"+stopped)
                if page_url(url)!=url:
                    raise Invalid("invalid_source")
                if not self.robots:
                    self.rules()
                self.page(row)
            except Stop as exc:
                stopped=str(exc)
                row["errors"].append(stopped)
            except Invalid as exc:
                row["errors"].append(str(exc))
            yield row


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("urls",nargs="*",default=[BASE+"/prices"])
    parser.add_argument("--limit",type=int,choices=range(1,11),default=3)
    parser.add_argument("--cache-dir",type=Path,help="Trusted private directory for sanitized results only")
    args=parser.parse_args()
    urls=list(dict.fromkeys(args.urls))
    if len(urls)>args.limit or any(page_url(url)!=url for url in urls):
        parser.error("Use up to --limit public HTTPS URLs on berkatnew.ru without queries or fragments")
    for row in Export(args.cache_dir).run(urls):
        print(json.dumps(row,ensure_ascii=False,allow_nan=False),flush=True)


if __name__=="__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
