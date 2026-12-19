"""Repair missing published photo keys only. Run on a private staging directory with a verified release index."""
import argparse
from collections import Counter
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile

from PIL import Image, ImageOps

Image.MAX_IMAGE_PIXELS = 12_000_000
KEY = r"[0-9a-f]{40}"
WIDTHS = (240,400,640,960)
ACTIVE = """SELECT id,photos FROM ads a WHERE a.id>0 AND trim(coalesce(a.title,''))<>''
AND (coalesce(a.expires,0)<=0 OR a.expires>unixepoch()) AND nphotos>0 ORDER BY ts DESC"""


def key(path):
    return hashlib.sha1(path.lstrip("/").encode()).hexdigest()


def filename(root,k):
    if not re.fullmatch(KEY,k):
        raise ValueError("invalid key")
    return root/k[:2]/(k+".webp")


def inventory(root):
    return {f.name[:-5]: f.stat().st_size for p in os.scandir(root) if p.is_dir(follow_symlinks=False)
            for f in os.scandir(p.path) if f.name.endswith(".webp") and f.is_file(follow_symlinks=False)}


def plan(data,index):
    src=inventory(data/"src")
    cache=inventory(data/"img")
    available=index["photos"]
    aliases=index["aliases"]
    counts=Counter(src_bytes=sum(src.values()),release_keys=len(available),
                   already_present=len(available.keys() & src.keys()))
    all_keys, missing, covers, broken=set(),set(),set(),set()
    jobs={}
    control=[]
    db=sqlite3.connect((data/"berkat.db").resolve().as_uri()+"?mode=ro",uri=True)
    try:
        for aid,raw in db.execute(ACTIVE):
            counts["cards"]+=1
            try:
                pairs=json.loads(raw)
            except ValueError:
                counts["bad_records"]+=1
                continue
            card_missing=False
            for pos,(small,big) in enumerate(pairs):
                path=big.lstrip("/")
                if not re.fullmatch(r"upload/[\w\-./]+\.(?:jpe?g|png|gif|webp)",path,re.I) or ".." in path:
                    counts["bad_paths"]+=1
                    continue
                k=key(path)
                all_keys.add(k)
                if src.get(k):
                    if pos==0 and k in available and len(control)<6:
                        control.append([aid,pos,k])
                    continue
                counts["missing_refs"]+=1
                card_missing=True
                if pos==0:
                    covers.add(k)
                    counts["missing_cover_cards"]+=1
                if k not in missing:
                    widths=[w for w in WIDTHS if cache.get(key(f"{path}|{w}"))]
                    if widths:
                        counts["any_cached_width"]+=1
                    if 400 in widths:
                        counts["cached_400"]+=1
                    if not widths:
                        broken.add(k)
                missing.add(k)
                if pos==0 and k in broken:
                    counts["cover_cards_without_cache"]+=1
                # A manifest mapping is valid only for the exact public key.
                source=k if k in available else aliases.get(k)
                if source in available and k not in src:
                    if k not in jobs or pos<jobs[k][1]:
                        jobs[k]=[aid,pos,k,source]
            counts["affected_cards"]+=int(card_missing)
    finally:
        db.close()
    counts.update(unique=len(all_keys), missing_unique=len(missing),missing_covers=len(covers),
                  missing_all_widths=len(broken),recoverable=len(jobs),
                  recoverable_covers=len(covers & jobs.keys()))
    return dict(counts=dict(counts), jobs=sorted(jobs.values(),key=lambda x:x[1]), control=control)


def prepare(raw):
    if len(raw)>3_000_000 or raw[:4]!=b"RIFF" or raw[8:12]!=b"WEBP":
        raise ValueError("expected WebP")
    with Image.open(io.BytesIO(raw)) as im:
        if (im.format!="WEBP" or im.get_format_mimetype()!="image/webp" or im.width*im.height>12_000_000
                or im.n_frames!=1 or max(im.size)>10000):
            raise ValueError("unsupported image")
        im.load()
        if im.width<=640 and im.height<=1600 and not any(k in im.info for k in ("exif","xmp","icc_profile")):
            return raw
        im=ImageOps.exif_transpose(im)
        im.thumbnail((640,1600),Image.Resampling.LANCZOS)
        out=io.BytesIO()
        im.save(out,"WEBP",quality=74,method=4)
        return out.getvalue()


def install(src,k,payload,existing=None):
    dst=filename(src,k)
    dst.parent.mkdir(exist_ok=True)
    if dst.parent.is_symlink() or dst.is_symlink() or dst.exists():
        return False
    tmp=None
    try:
        if existing is None:
            with tempfile.NamedTemporaryFile(dir=dst.parent,delete=False) as f:
                tmp=Path(f.name)
                f.write(payload)
                f.flush()
                os.chmod(tmp,0o644)
                os.fsync(f.fileno())
            existing=tmp
        os.link(existing,dst)
        return True
    except FileExistsError:
        return False
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def member(index,source):
    name,offset,size=index["photos"][source]
    if not re.fullmatch(r"batch-\d+\.tar",name) or not 12<=size<=3_000_000 or offset<512:
        raise ValueError("invalid release member")
    with open(name,"rb") as f:
        f.seek(offset-512)
        if f.read(512).split(b"\0",1)[0]!=(source+".webp").encode():
            raise ValueError("wrong archive entry")
        raw=f.read(size)
    if len(raw)!=size:
        raise ValueError("truncated release")
    return name,size,prepare(raw)


def run(data,index,manifest,limit):
    src=data/"src"
    sizes=inventory(src)
    logical=sum(sizes.values())
    stats=Counter()
    hashes={}
    with open("added.jsonl","a",encoding="utf-8") as log:
        for aid,pos,k,source in manifest["jobs"]:
            if stats["added"]>=limit:
                break
            if k in sizes:
                continue
            if source!=k and index["aliases"].get(k)!=source:
                raise ValueError("unverified alias")
            name,size,payload=member(index,source)
            if len(payload)>3_000_000 or logical+len(payload)>6500*1024**2 or shutil.disk_usage(src).free<8_000_000_000:
                raise ValueError("storage guard")
            digest=hashlib.sha256(payload).hexdigest()
            if install(src,k,payload,hashes.get(digest)):
                path=filename(src,k)
                log.write(json.dumps(dict(key=k,source=source,archive=name,bytes_in=size,bytes_out=len(payload),
                                          sha256=digest,inode=path.stat().st_ino))+"\n")
                log.flush()
                os.fsync(log.fileno())
                stats.update(added=1,bytes_in=size,bytes_out=len(payload),disk_bytes=0 if digest in hashes else len(payload))
                hashes[digest]=path
                logical+=len(payload)
    return dict(stats)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--data",type=Path,default=Path("/data"))
    parser.add_argument("--apply",type=int,choices=range(1,501),metavar="1..500")
    args=parser.parse_args()
    index=json.loads(Path("index.json").read_bytes())
    if not args.apply:
        manifest=plan(args.data,index)
        for _,_,k,source in manifest["jobs"]:
            _,size,payload=member(index,source)
            manifest["counts"]["input_bytes"]=manifest["counts"].get("input_bytes",0)+size
            manifest["counts"]["output_bytes"]=manifest["counts"].get("output_bytes",0)+len(payload)
        Path("plan.json").write_text(json.dumps(manifest))
        print(manifest["counts"])
    else:
        print(run(args.data,index,json.loads(Path("plan.json").read_bytes()),args.apply))
