import asyncio
import hashlib
from io import BytesIO
import os
from pathlib import Path
import sys
import tempfile

from aiohttp.test_utils import TestClient,TestServer
from aiohttp import web
from PIL import Image

temp=tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
os.environ.update(DATA_DIR=temp.name,ROLE="web")
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"site/app"))
import server


def put(root,k,w):
    key=hashlib.sha1(k.encode()).hexdigest()
    f=root/key[:2]/(key+'.webp')
    f.parent.mkdir(exist_ok=True)
    Image.new("RGB",(w,180),"red").save(f,"WEBP")
    return f


async def run():
    path='upload/test.jpg'
    server.mark_source_down(900)
    app=web.Application()
    app.router.add_get("/img/{path:.+}",server.img_proxy)
    async with TestClient(TestServer(app)) as client:
        async def image(w):
            res=await client.get('/img/'+path+'?w='+str(w))
            assert res.status==200 and res.content_type=='image/webp'
            return Image.open(BytesIO(await res.read())).width
        res=await client.get('/img/'+path+'?w=960')
        assert res.content_type=='image/svg+xml' and res.headers['Cache-Control']=='no-store'
        put(server.IMG_DIR,path+'|400',400)
        assert await image(960)==400
        assert await image(240)==240
        assert await image(400)==400
        put(server.SRC_DIR,path,800)
        assert await image(960)==800
        assert await asyncio.gather(*(image(640) for _ in range(6)))==[640]*6
        other=await client.get('/img/upload/other.jpg?w=640')
        assert other.content_type=='image/svg+xml'
        print('Delivery tests passed')


if __name__=="__main__":
    asyncio.run(run())
    server.db.close()
