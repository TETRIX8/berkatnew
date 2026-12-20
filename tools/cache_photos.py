"""Restore missing local WebP sources from exact-path /img cache entries. No network."""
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

Image.MAX_IMAGE_PIXELS=12_000_000
WIDTHS=(960,640,400,240)
ACTIVE="""SELECT id,photos FROM ads WHERE id>0 AND trim(coalesce(title,''))<>'' AND
(coalesce(expires,0)<=0 OR expires>unixepoch()) AND nphotos>0"""


def key(path):
    return hashlib.sha1(path.encode()).hexdigest()


def file(folder,k):
    if not re.fullmatch('[a-f0-9]{40}',k):
        raise ValueError('bad key')
    return folder/k[:2]/(k+'.webp')


def keys(folder):
    return {f[:-5] for part in folder.iterdir() if re.fullmatch('[a-f0-9]{2}',part.name)
            and not part.is_symlink() for f in os.listdir(part) if f.endswith('.webp')}


def read_db(data):
    return sqlite3.connect((data/'berkat.db').resolve().as_uri()+'?mode=ro', uri=True)


def inventory(data):
    src=keys(data/'src')
    cache=keys(data/'img')
    counts=Counter(src=len(src),cache=len(cache))
    missing=set()
    jobs={}
    seen=set()
    db=read_db(data)
    for aid,raw in db.execute(ACTIVE):
        counts["cards"]+=1
        affected=False
        for pos,(small,big) in enumerate(json.loads(raw)):
            path=big.lstrip('/')
            if not re.fullmatch(r'upload/[\w\-./]+\.(?:jpe?g|png|gif|webp)',path,re.I) or '..' in path:
                counts["invalid_path"]+=1
                continue
            k=key(path)
            seen.add(k)
            if k in src:
                continue
            missing.add(k)
            affected=True
            counts["references"]+=1
            counts["covers"]+=pos==0
            if k in jobs:
                continue
            options=[(w,key(path+'|'+str(w))) for w in WIDTHS if key(path+'|'+str(w)) in cache]
            if options:
                jobs[k]=(aid,pos,options)
                counts['max_'+str(options[0][0])]+=1
        counts["affected_cards"]+=affected
    db.close()
    counts.update(unique=len(seen),missing=len(missing),candidates=len(jobs))
    return counts,jobs


def webp(raw):
    if len(raw)>3_000_000 or raw[:4]!=b'RIFF' or raw[8:12]!=b'WEBP':
        raise ValueError('not WebP')
    with Image.open(io.BytesIO(raw)) as im:
        if (im.format!='WEBP' or im.get_format_mimetype()!='image/webp' or im.n_frames!=1 or
                im.width*im.height>12_000_000 or min(im.size)<16 or max(im.size)>10000):
            raise ValueError('unsafe dimensions')
        im.load()
        w,h=im.size
        if w<=960 and h<=1920 and not im.info.keys() & {'icc_profile','exif','xmp'}:
            return raw,w,h
        im=ImageOps.exif_transpose(im)
        im.thumbnail((960,1920),Image.Resampling.LANCZOS)
        out=io.BytesIO()
        im.save(out,'WEBP',quality=78,method=4)
        return out.getvalue(),im.width,im.height


def read_image(data,ck):
    f=file(data/'img',ck)
    if f.is_symlink() or f.parent.is_symlink() or not f.is_file() or f.stat().st_size>3_000_000:
        raise ValueError('invalid cache file')
    raw=f.read_bytes()
    pic,w,h=webp(raw)
    return pic,w,h,len(raw)


def digest(payload):
    return hashlib.sha256(payload).hexdigest()


def plan(data,jobs):
    rows=[]
    counts=Counter()
    for k,(aid,pos,options) in jobs.items():
        valid=[]
        for width,ck in options:
            try:
                payload,w,h,n=read_image(data,ck)
            except (OSError,ValueError,Image.DecompressionBombError):
                counts['bad_cache']+=1
                continue
            valid.append((w*h,width,dict(k=k,aid=aid,pos=pos,cache=ck,variant=width,
                                       width=w,height=h,sha256=digest(payload),size=len(payload),original=n)))
        if valid:
            row=max(valid)[2]
            rows.append(row)
            counts['input_bytes']+=row['original']
            counts['output_bytes']+=row['size']
    rows.sort(key=lambda r:(r['pos']!=0,-r['width'],-r['aid']))
    counts.update(valid=len(rows),unique_images=len(set(r['sha256'] for r in rows)))
    return counts,rows


def publish(dst,payload,duplicate=None):
    dst.parent.mkdir(exist_ok=True)
    if dst.parent.is_symlink() or dst.is_symlink() or dst.exists():
        return False
    tmp=None
    try:
        if duplicate is None:
            with tempfile.NamedTemporaryFile(dir=dst.parent,delete=False) as out:
                tmp=Path(out.name)
                out.write(payload)
                out.flush()
                os.chmod(tmp,0o644)
                os.fsync(out.fileno())
            duplicate=tmp
        os.link(duplicate,dst)
        return True
    except FileExistsError:
        return False
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def apply(data,rows,limit):
    root=data/'src'
    counts=Counter()
    dedup={}
    if Path('added.jsonl').is_file():
        for line in Path('added.jsonl').read_text().splitlines():
            old=json.loads(line)
            dedup[old['sha256']]=file(root,old['k'])
    db=read_db(data)
    with open('added.jsonl','a') as log:
        for r in rows:
            if counts['added']>=limit:
                break
            dst=file(root,r['k'])
            if dst.exists():
                continue
            if shutil.disk_usage(root).free<8_000_000_000:
                raise RuntimeError('low disk')
            entry=db.execute(ACTIVE+' AND id=?',(r['aid'],)).fetchone()
            if not entry or len(json.loads(entry[1]))<=r['pos']:
                continue
            path=json.loads(entry[1])[r['pos']][1].lstrip('/')
            if key(path)!=r['k'] or key(path+'|'+str(r['variant']))!=r['cache']:
                counts['changed']+=1
                continue
            try:
                payload,_,_,_=read_image(data,r['cache'])
            except (OSError,ValueError):
                counts['expired']+=1
                continue
            if digest(payload)!=r['sha256']:
                counts['changed']+=1
                continue
            other=dedup.get(r['sha256'])
            if other and (not other.is_file() or other.is_symlink() or other.read_bytes()!=payload):
                other=None
            if publish(dst,payload,other):
                log.write(json.dumps(dict(r,inode=dst.stat().st_ino,linked=bool(other)))+'\n')
                log.flush()
                os.fsync(log.fileno())
                counts.update(added=1,bytes_written=0 if other else len(payload))
                dedup[r['sha256']]=dst
    db.close()
    return counts


if __name__=='__main__':
    os.umask(0o022)
    parser=argparse.ArgumentParser()
    parser.add_argument('--apply',type=int)
    parser.add_argument('--check',action='store_true')
    data=Path('/data')
    args=parser.parse_args()
    if args.apply is None:
        counts,jobs=inventory(data)
        print(dict(counts),flush=True)
        if not args.check:
            info,rows=plan(data,jobs)
            print(dict(info),flush=True)
            Path('plan.json').write_text(json.dumps(rows))
    else:
        if not 1<=args.apply<=500:
            raise SystemExit('batch too large')
        print(dict(apply(data,json.loads(Path('plan.json').read_text()),args.apply)),flush=True)
