"""Index the existing public photos release. Never contact listing origins or extract tar paths."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import tarfile
import urllib.parse
import urllib.request

REPO = "TETRIX8/berkatnew"
API = f"https://api.github.com/repos/{REPO}/releases/tags/photos"
KEY = r"[a-f0-9]{40}"


class GithubOnly(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        url = urllib.parse.urlsplit(newurl)
        if url.scheme != "https" or url.netloc not in {"github.com", "release-assets.githubusercontent.com",
                                                      "objects.githubusercontent.com"}:
            raise ValueError("unexpected redirect")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


client = urllib.request.build_opener(urllib.request.ProxyHandler({}), GithubOnly())


def download(asset):
    name = asset["name"]
    if not re.fullmatch(r"batch-\d+\.tar",name):
        raise ValueError("unexpected filename")
    path = Path(name)
    url = f"https://github.com/{REPO}/releases/download/photos/{name}"
    if asset["browser_download_url"] != url or asset["content_type"] not in ("application/x-tar","application/octet-stream"):
        raise ValueError("bad release metadata")
    size = asset["size"]
    if not 0 < size < 800_000_000 or shutil.disk_usage(".").free < size + 8_000_000_000:
        raise ValueError("size or free space")
    if not path.exists():
        part = path.with_suffix(".part")
        with client.open(url,timeout=60) as res, part.open("wb") as target:
            if res.status != 200 or res.headers.get_content_type() not in ("application/octet-stream","application/x-tar"):
                raise ValueError("unexpected download type")
            remaining = size
            while remaining:
                chunk = res.read(min(remaining, 1024*1024))
                if not chunk:
                    raise ValueError("short archive")
                target.write(chunk)
                remaining -= len(chunk)
            if res.read(1):
                raise ValueError("excess data")
        part.replace(path)
    with path.open("rb") as f:
        digest = hashlib.file_digest(f,"sha256").hexdigest()
    if path.stat().st_size != size or asset.get("digest") != "sha256:"+digest:
        raise ValueError("release SHA-256 mismatch")
    return path


def index(path):
    photos, aliases = {}, {}
    with tarfile.open(path,"r:") as archive:
        for member in archive:
            if not member.isfile():
                continue
            if member.name == "aliases.json" and member.size <= 8_000_000:
                data = json.load(archive.extractfile(member))
                for alias, key in data.get("aliases",data).items():
                    if re.fullmatch(KEY,alias) and isinstance(key,str) and re.fullmatch(KEY,key):
                        aliases[alias]=key
            if re.fullmatch(KEY+r"\.webp",member.name) and 12 <= member.size <= 3_000_000:
                photos[member.name[:-5]]=[path.name,member.offset_data,member.size]
    return photos,aliases


def main():
    os.umask(0o077)
    with client.open(API,timeout=25) as res:
        assets=json.load(res)["assets"]
    photos,aliases={},{}
    batches=[a for a in assets if re.fullmatch(r"batch-\d+\.tar",a["name"])]
    if not batches or sum(a["size"] for a in batches)>6_000_000_000:
        raise ValueError("unexpected release size")
    for a in sorted(batches,key=lambda x:x["name"],reverse=True):
        p,al=index(download(a))
        photos.update(p)
        aliases.update(al)
        print(a["name"],len(p),len(al),flush=True)
    Path("index.json").write_text(json.dumps(dict(photos=photos,aliases=aliases)))
    print("unique",len(photos),len(aliases))


if __name__=="__main__":
    main()
