"""Offline tests. No production requests."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from seo_export import BASE, Export, MAX_BODY, page_url

URL=BASE+"/prices"
NEXT=BASE+"/prices/cars"
ROBOTS=(200,{"content-type":"text/plain"},b"User-agent: *\nAllow: /\n")


def html(text="<p>Да</p>",status=200,**headers):
    return status,{"content-type":"text/html",**headers},text.encode()


class Tests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory=Path(tmp.name)
        row=self.run_export([html()])[0]
        self.assertEqual(row["status"],"ok")
        self.assertEqual(row["text"],"Да")

    def run_export(self,replies,urls=(URL,),robots=ROBOTS,budget=12):
        self.client=Export(self.directory,Mock(side_effect=[robots,*replies]),Mock(),budget)
        self.client.fallback=Mock(wraps=self.client.fallback)
        return list(self.client.run(urls))

    def test_allowed_fallback(self):
        for response in [TimeoutError(),html("temporary",503),html("",204),html("  "),html("<html><body></body></html>")]:
            with self.subTest(response=response):
                row,=self.run_export([response,response])
                self.assertEqual(self.client.used,3)
                self.client.sleep.assert_any_call(2)
                self.assertEqual(row["status"],"fallback")
                self.assertEqual(row["text"],"Да")
                self.assertIn("cached_at",row)

    def test_retry_success(self):
        row,=self.run_export([html("oops",500),html("<p>OK</p>")])
        self.assertEqual((row["status"],row["text"]),("ok","OK"))
        self.client.fallback.assert_not_called()

    def test_stop(self):
        for response in [html("blocked",i) for i in [401,403,429]]+[
            html("<h1>CAPTCHA</h1>",503),html("<form><input type=password></form>"),
            html("<title>Вход</title>"),html("<p>Подтвердите, что вы не робот</p>"),
            html("",302,location="/login"),html("",301,location="http://berkatnew.ru/prices"),
            html("",302,location="//example.org/prices")]:
            with self.subTest(response=response):
                row,skipped=self.run_export([response],[URL,NEXT])
                self.assertEqual(self.client.used,2)
                self.client.fallback.assert_not_called()
                self.assertEqual(row["status"],"partial")
                self.assertTrue(skipped["errors"][0].startswith("skipped_"))

    def test_retry_blocked(self):
        row,=self.run_export([TimeoutError(),html("denied",403)])
        self.assertEqual(row["errors"],["timeout","blocked_http_403"])
        self.client.fallback.assert_not_called()

    def test_robots(self):
        for robots in [html("unavailable",503),TimeoutError(),
                       (200,ROBOTS[1],b"User-agent: *\nDisallow: /prices\n")]:
            row,=self.run_export([],robots=robots)
            self.assertEqual(row["status"],"partial")
            self.assertEqual(self.client.used,1)
            self.client.fallback.assert_not_called()

    def test_redirect(self):
        redir=html("",302,location="/prices/cars")
        row,=self.run_export([redir,html()])
        self.assertEqual(row["final_url"],NEXT)
        row,=self.run_export([redir],robots=(200,ROBOTS[1],b"User-agent: *\nDisallow: /prices/cars"))
        self.assertEqual(row["errors"],["robots_denied"])
        self.client.fallback.assert_not_called()

    def test_partial(self):
        good,bad=self.run_export([html(),html("unavailable",502),TimeoutError()],[URL,NEXT])
        self.assertEqual((good["status"],bad["status"]),("ok","partial"))
        self.assertEqual(bad["errors"],["http_502","timeout"])
        self.assertFalse(bad["text"])
        for response in (html("missing",404),html("not html"),(200,{"content-type":"application/json"},b"{}")):
            row,=self.run_export([response])
            self.assertEqual(row["status"],"partial")
            self.client.fallback.assert_not_called()

    def test_limits(self):
        row,=self.run_export([TimeoutError()],budget=2)
        self.assertEqual(row["errors"][-1],"request_budget")
        self.client.fallback.assert_not_called()
        row,=self.run_export([html("X"*(MAX_BODY+1))])
        self.assertEqual(row["errors"],["response_limit"])
        for value in ["https://berkatnew.ru@evil.org/", "http://berkatnew.ru/","/img/x","/prices?token=bad","/admin"]:
            self.assertIsNone(page_url(value))

    def test_expired_or_mismatched_cache(self):
        path=self.client.cache_path(URL)
        original=json.loads(path.read_text(encoding="utf-8"))
        for change in (dict(timestamp="2020-01-01T00:00:00+00:00"),dict(source_url=NEXT)):
            path.write_text(json.dumps({**original,**change}),encoding="utf-8")
            row,=self.run_export([TimeoutError(),TimeoutError()])
            self.assertEqual(row["status"],"partial")
            self.assertFalse(row["text"])

    def test_short_page_and_range(self):
        row,=self.run_export([html("<main>Телефоны 1 500 000 – 2 000 000 ₽</main>")])
        self.assertEqual(row["prices"],["1 500 000 – 2 000 000 ₽"])
        self.assertTrue(row["text"].startswith("Телефоны"))
        row,=self.run_export([html("<p>Я</p>")])
        self.assertEqual(row["status"],"ok")
        self.assertEqual(self.client.used,2)

    def test_privacy(self):
        raw="""<title>Товар</title><meta name="description" content="mail@test.invalid">
        <script type="application/ld+json">{"@type":"Product","offers":{"@type":"Offer","price":"550000"},
            "seller":{"@type":"Person","name":"Secret"},"telephone":"Secret"}</script>
        <main><span hidden>Secret</span><p class="price">550 000 ₽</p>
        <p>+7 (900) 123-45-67 @Secret https://t.me/Secret</p><div class="seller">Secret</div>
        <a href="/cats">Каталог</a><a href="tel:Secret">Звонок</a>
        <img src="/img/example.webp?token=Secret" alt="Фото">
        <script>Secret</script></main>"""
        row,=self.run_export([html(raw,**{"set-cookie":"Secret","age":"10"})])
        self.assertEqual(row["prices"],["550 000 ₽"])
        self.assertEqual(row["links"],[BASE+"/cats"])
        self.assertEqual(row["images"],[dict(src=BASE+"/img/example.webp",alt="Фото")])
        self.assertEqual(row["json_ld"][0]["offers"]["price"],"550000")
        self.assertEqual(row["headers"]["age"],"10")
        for s in ("Secret","123-45","test.invalid","set-cookie"):
            self.assertNotIn(s,json.dumps(row))


if __name__=="__main__":
    unittest.main()
