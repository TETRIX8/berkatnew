import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import chdir
from pathlib import Path
from PIL import Image
import cache_photos as cp


class Tests(unittest.TestCase):
    def test_restore(self):
        with tempfile.TemporaryDirectory() as work, chdir(work):
            data=Path(work)
            (data/'src').mkdir()
            (data/'img').mkdir()
            db=sqlite3.connect(data/'berkat.db')
            db.execute("create table ads(id,photos,nphotos,title,expires)")
            paths=['upload/a.jpg','upload/b.jpg','upload/c.jpg','upload/missing.jpg']
            with db:
                db.execute("insert into ads values(1,?,4,'Test',0)",(json.dumps([["",s] for s in paths]),))
            db.close()
            for s in paths[:3]:
                for w in [240,640]:
                    f=cp.file(data/'img',cp.key(s+'|'+str(w)))
                    f.parent.mkdir(exist_ok=True)
                    Image.new('RGB',(w,160),'blue').save(f,'WEBP')
            original=cp.file(data/'src',cp.key(paths[2]))
            original.parent.mkdir(exist_ok=True)
            original.write_bytes(b'keep')
            stat,jobs=cp.inventory(data)
            self.assertEqual((stat['missing'],stat['candidates']),(3,2))
            info,rows=cp.plan(data,jobs)
            self.assertEqual(info['unique_images'],1)
            self.assertEqual(rows[0]['width'],640)
            self.assertFalse(Path('added.jsonl').exists())
            self.assertEqual(cp.apply(data,rows,1)['added'],1)
            self.assertEqual(cp.apply(data,rows,500)['added'],1)
            self.assertEqual(cp.apply(data,rows,500)['added'],0)
            self.assertEqual(len(Path('added.jsonl').read_text().splitlines()),2)
            self.assertTrue(cp.file(data/'src',cp.key(paths[0])).samefile(cp.file(data/'src',cp.key(paths[1]))))
            self.assertEqual(original.read_bytes(),b'keep')
            self.assertEqual(cp.inventory(data)[0]['missing'],1)

    def test_reject(self):
        with self.assertRaises(ValueError):
            cp.webp(b'<svg>not a photo</svg>')
        b=io.BytesIO()
        Image.new('RGB',(180,310),'blue').save(b,'WEBP',xmp=b'private')
        raw,w,h=cp.webp(b.getvalue())
        self.assertEqual((w,h),(180,310))
        self.assertNotIn('xmp',Image.open(io.BytesIO(raw)).info)


if __name__=='__main__':
    unittest.main()
