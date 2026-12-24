"""Download ad photos in the GitHub Action and ship them to the site as a release asset.

The site's own server can no longer load photos from berkat.ru, so the Action does it:
  * every ad from parsed_data/new.json -> all its photos (up to MAX_PER_AD);
  * old ads (list from the weekly full pass, --todo) -> the first photo only, a budget per run.
Each photo is resized to 640 px WebP and named sha1("upload/...jpg").webp, packed into
batch-<run>.tar and uploaded to the release "photos". The server imports new batches.
Progress (ids already done, backfill queue) lives in the same release as state.json.gz,
so the git repository does not grow.

Polite on purpose: 3 parallel downloads, a pause after each, stops on a run of 403/429.
"""
from __future__ import annotations

import argparse
import asyncio
import gzip
import hashlib
import io
import json
import os
import subprocess
import tarfile
import time
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
from PIL import Image, ImageOps

RELEASE = "photos"
WIDTH = 640
MAX_PER_AD = 6
KEEP_BATCHES = 12
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")


def rel(url: str) -> str:
    return urlparse(url).path.lstrip("/")


def key(path: str) -> str:
    return hashlib.sha1(path.encode()).hexdigest()


def gh(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["gh", *args], check=check, capture_output=True, text=True)


def ensure_release() -> None:
    if gh("release", "view", RELEASE, check=False).returncode != 0:
        gh("release", "create", RELEASE, "--title", "Фото объявлений",
           "--notes", "Пакеты фото для berkatnew.ru, обновляются Action'ом", "--latest=false")


def load_state(work: Path) -> dict:
    r = gh("release", "download", RELEASE, "-p", "state.json.gz", "-D", str(work), "--clobber", check=False)
    p = work / "state.json.gz"
    if r.returncode == 0 and p.exists():
        st = json.loads(gzip.decompress(p.read_bytes()))
        p.unlink()
        return st
    return {"done": [], "todo": []}


def resize(raw: bytes) -> bytes:
    im = Image.open(io.BytesIO(raw))
    im = ImageOps.exif_transpose(im)
    if im.mode not in ("RGB", "RGBA"):
        im = im.convert("RGBA" if "transparency" in im.info else "RGB")
    if im.width > WIDTH:
        im = im.resize((WIDTH, max(1, round(im.height * WIDTH / im.width))), Image.LANCZOS)
    out = io.BytesIO()
    im.save(out, "WEBP", quality=74, method=4)
    return out.getvalue()


class Blocked(Exception):
    pass


async def run(jobs: list[tuple[int, str, str | None]], deadline: float, concurrency: int, delay: float):
    """jobs: (ad_id, big_url, thumb_url). Returns {big_key: webp}, {thumb_key: big_key}, finished ad ids."""
    files: dict[str, bytes] = {}
    aliases: dict[str, str] = {}
    need: dict[int, int] = {}
    ok: dict[int, int] = {}
    for ad_id, _, _ in jobs:
        need[ad_id] = need.get(ad_id, 0) + 1
    sem = asyncio.Semaphore(concurrency)
    blocked = 0
    stop = False

    async with aiohttp.ClientSession(headers={"User-Agent": UA, "Accept": "image/avif,image/webp,image/*,*/*;q=0.8"},
                                     timeout=aiohttp.ClientTimeout(total=30, connect=10),
                                     connector=aiohttp.TCPConnector(limit=4)) as s:
        async def fetch(url):
            nonlocal blocked, stop
            for attempt in range(3):
                try:
                    async with s.get(url) as r:
                        if r.status == 200:
                            blocked = 0
                            return await r.read()
                        if r.status == 404:
                            return b""
                        if r.status in (403, 429, 503):
                            blocked += 1
                            if blocked >= 15 and not stop:
                                print(f"источник отвечает {r.status} подряд — останавливаюсь")
                                stop = True
                except (aiohttp.ClientError, asyncio.TimeoutError):
                    pass
                if stop:
                    return None
                await asyncio.sleep(2 * (attempt + 1))
            return None

        async def one(ad_id, big, thumb):
            if stop or time.time() > deadline:
                return
            k = key(rel(big))
            if k not in files:
                async with sem:
                    if stop or time.time() > deadline:
                        return
                    raw = await fetch(big)
                    await asyncio.sleep(delay)
                if raw is None:
                    return
                if raw:  # b"" = 404, photo removed at the source: nothing to keep, but done
                    try:
                        files[k] = await asyncio.get_running_loop().run_in_executor(None, resize, raw)
                    except Exception:
                        pass  # broken image: skip, do not retry forever
            if thumb and k in files:
                tk = key(rel(thumb))
                if tk != k:
                    aliases[tk] = k
            ok[ad_id] = ok.get(ad_id, 0) + 1

        chunk = 200
        for i in range(0, len(jobs), chunk):
            if stop or time.time() > deadline:
                break
            await asyncio.gather(*(one(*j) for j in jobs[i:i + chunk]))
            if i and i % 2000 == 0:
                print(f"  ...{i} из {len(jobs)}, фото {len(files)}")

    done = {ad for ad, n in need.items() if ok.get(ad, 0) >= n}
    return files, aliases, done


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--new", default="parsed_data/new.json")
    ap.add_argument("--todo", help="JSON from the weekly full pass: [[id, big, thumb], ...]")
    ap.add_argument("--minutes", type=float, default=25)
    ap.add_argument("--backfill-max", type=int, default=12000, help="old ads per run")
    ap.add_argument("--site", default="https://berkatnew.ru/api/photos-todo", help="queue of ads without photos")
    ap.add_argument("--concurrency", type=int, default=3)
    ap.add_argument("--delay", type=float, default=0.25)
    ap.add_argument("--work", default="photos_work")
    a = ap.parse_args()

    work = Path(a.work)
    work.mkdir(exist_ok=True)
    ensure_release()
    st = load_state(work)
    done = set(st.get("done", []))
    todo = [t for t in st.get("todo", []) if t[0] not in done]

    site = None
    site_ok = False
    if a.site:  # the site knows exactly which ads still have no photo: use its queue
        try:
            import urllib.request
            req = urllib.request.Request(a.site, headers={"User-Agent": "berkatnew-photos"})
            with urllib.request.urlopen(req, timeout=60) as r:
                site = json.loads(r.read())
            site_ok = True
            print(f"очередь с сайта: {len(site)} объявлений без фото")
        except Exception as exc:
            print(f"очередь с сайта недоступна: {exc!r}")
    site_ids = {t[0] for t in (site or [])} if site_ok else set()
    if site_ok:
        # The server's queue is authoritative: source photos may have been pruned
        # after an earlier run marked the corresponding ad as done.
        todo = list(site or [])
    elif a.todo and Path(a.todo).exists():
        fresh = json.loads(Path(a.todo).read_text(encoding="utf-8"))
        todo = [t for t in fresh if t[0] not in done]
        live = {t[0] for t in fresh}
        done &= live | {t[0] for t in todo}  # forget removed ads so the state stays small
        print(f"очередь старых объявлений пересобрана: {len(todo)}")

    jobs: list[tuple[int, str, str | None]] = []
    try:
        new = json.loads(Path(a.new).read_text(encoding="utf-8")).get("ads", [])
    except Exception:
        new = []
    new_ids = set()
    for ad in new:
        if ad["id"] in done and ad["id"] not in site_ids:
            continue
        thumbs = ad.get("thumbs") or []
        for n, big in enumerate((ad.get("photos") or [])[:MAX_PER_AD]):
            jobs.append((ad["id"], big, thumbs[n] if n < len(thumbs) else None))
        new_ids.add(ad["id"])
    back = [t for t in todo if t[0] not in new_ids][:a.backfill_max]
    jobs += [(t[0], t[1], t[2] if len(t) > 2 else None) for t in back]
    print(f"новых объявлений {len(new_ids)}, старых в этом запуске {len(back)}, фото к загрузке {len(jobs)}")

    deadline = time.time() + a.minutes * 60
    files, aliases, finished = asyncio.run(run(jobs, deadline, a.concurrency, a.delay))
    done |= finished
    # ads without photos in new.json are trivially done
    done |= {ad["id"] for ad in new if not ad.get("photos")}
    if site_ok:
        todo = [t for t in todo if t[0] not in finished]
    else:
        todo = [t for t in todo if t[0] not in done]

    if files:
        name = f"batch-{os.environ.get('GITHUB_RUN_ID', int(time.time()))}.tar"
        tar_path = work / name
        with tarfile.open(tar_path, "w") as tar:
            for k, data in files.items():
                ti = tarfile.TarInfo(f"{k}.webp")
                ti.size = len(data)
                ti.mtime = int(time.time())
                tar.addfile(ti, io.BytesIO(data))
            meta = json.dumps({"aliases": aliases, "count": len(files)}).encode()
            ti = tarfile.TarInfo("aliases.json")
            ti.size = len(meta)
            tar.addfile(ti, io.BytesIO(meta))
        gh("release", "upload", RELEASE, str(tar_path), "--clobber")
        print(f"загружен {name}: {len(files)} фото, {tar_path.stat().st_size / 1e6:.0f} МБ")

    state_path = work / "state.json.gz"
    state_path.write_bytes(gzip.compress(json.dumps({"done": sorted(done), "todo": todo},
                                                    separators=(",", ":")).encode()))
    gh("release", "upload", RELEASE, str(state_path), "--clobber")

    # keep only the newest batches (the server checks every hour, so a dozen is plenty)
    assets = json.loads(gh("release", "view", RELEASE, "--json", "assets").stdout)["assets"]
    batches = sorted((x for x in assets if x["name"].startswith("batch-")),
                     key=lambda x: int(x["name"][6:-4]) if x["name"][6:-4].isdigit() else 0)
    for x in batches[:-KEEP_BATCHES]:
        gh("release", "delete-asset", RELEASE, x["name"], "-y", check=False)
    print(f"готово: сделано объявлений {len(done)}, в очереди старых {len(todo)}")


if __name__ == "__main__":
    main()
