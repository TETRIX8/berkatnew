import io
import json
from pathlib import Path
import sqlite3
import tempfile
import tarfile
from contextlib import chdir
import unittest

from PIL import Image
import photo_repair as r
import photo_inventory


def sample(size=(64,32),fmt="WEBP"):
    b=io.BytesIO()
    exif=Image.Exif()
    exif[0x010F]="remove me"
    Image.new("RGB",size,"blue").save(b,fmt,exif=exif.tobytes())
    return b.getvalue()


class Repair(unittest.TestCase):
    def test_release_and_atomic_pilot(self):
        with tempfile.TemporaryDirectory() as work, chdir(work):
            root=Path(work)
            (root/"src").mkdir()
            name=Path("batch-123.tar")
            k=r.key("upload/main.jpg")
            alias=r.key("upload/alias.jpg")
            with tarfile.open(name,"w") as archive:
                for path,content in [(k+".webp",sample()),("../wrong.webp",sample()),
                                   ("aliases.json",json.dumps({"aliases":{alias:k},"count":1}).encode())]:
                    info=tarfile.TarInfo(path)
                    info.size=len(content)
                    archive.addfile(info,io.BytesIO(content))
            photos,aliases=photo_inventory.index(name)
            self.assertEqual(list(photos),[k])
            self.assertEqual(aliases,{alias:k})
            idx=dict(photos=photos,aliases=aliases)
            plan=dict(jobs=[[1,0,k,k],[2,1,alias,k]])
            self.assertEqual(r.run(root,idx,plan,2)["added"],2)
            self.assertTrue(r.filename(root/"src",k).samefile(r.filename(root/"src",alias)))
            self.assertFalse(r.run(root,idx,plan,2))
            self.assertEqual(len(Path("added.jsonl").read_text().splitlines()),2)

    def test_check_webp(self):
        for size,expected in [((1280,640),(640,320)),((64,32),(64,32))]:
            data=r.prepare(sample(size))
            with Image.open(io.BytesIO(data)) as im:
                self.assertEqual(im.size,expected)
                self.assertNotIn("exif",im.info)
        for data in [b"not an image",sample(fmt="JPEG")]:
            with self.assertRaises(ValueError):
                r.prepare(data)

    def test_plan_and_publish(self):
        with tempfile.TemporaryDirectory() as work:
            folder=Path(work)
            src=folder/"src"
            src.mkdir()
            (folder/"img").mkdir()
            db=sqlite3.connect(folder/"berkat.db")
            db.execute("create table ads(id,photos,nphotos,title,expires,ts)")
            pair=["/upload/s.jpg","/upload/b.jpg"]
            key=r.key(pair[1])
            rows=json.dumps([pair,["/upload/t.jpg","/upload/missing.jpg"]])
            with db:
                db.executemany("insert into ads values(?,?,2,'Sample',?,0)",[(1,rows,0),(2,rows,0),(3,rows,1)])
            db.close()
            index={"photos":{key:[]},"aliases":{}}
            plan=r.plan(folder,index)
            self.assertEqual(plan["counts"]["cards"],2)
            self.assertEqual(plan["counts"]["missing_unique"],2)
            self.assertEqual(len(plan["jobs"]),1)
            self.assertFalse(any(src.iterdir()))
            payload=r.prepare(sample())
            self.assertTrue(r.install(src,key,payload))
            self.assertFalse(r.install(src,key,b"bad"))
            self.assertEqual(r.filename(src,key).read_bytes(),payload)
            self.assertEqual(r.plan(folder,index)["jobs"],[])
            with self.assertRaises(ValueError):
                r.filename(src,"../outside")


if __name__=="__main__":
    unittest.main()
