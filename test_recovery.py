import asyncio
import os
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import httpx
from downloads import Downloader
from recovery import Recovery, single_release


async def test(path):
    now = int(time.time())
    name = 'Example.Show.S02E03.1080p.Group'
    def event(ep, age=90000):
        return dict(tvdbid=123, season=2, episode=ep, show_name='Example Show',
                    resource=name.replace('E03',f'E{ep:02}'), status='Snatched',
                    date=datetime.fromtimestamp(now-age, timezone.utc).strftime('%Y-%m-%d %H:%M:%S'))
    for raw in ('Example Show Season 2','Example.Show.S02E03E04','Example.Show.S02E03-04',
                'Example.Show.S02E04','Wrong.S02E03','Example.Show.S02E03.E04'):
        assert not single_release((123,2,3),dict(event(3),resource=raw))
    events = [event(i) for i in range(3,25)]
    writes, slots, history = [], [], []
    info = {'status':'Snatched'}
    show = {'show_name':'Example Show','paused':0}
    async def sc(cmd, **kw):
        if cmd=='shows':
            return {'123':show}
        if cmd=='history':
            return events
        if cmd=='show.seasons':
            return {'2':{str(i):info for i in range(3,25)}}
        assert cmd=='postprocess' and kw['failed']==1 and kw['delete']==0
        assert kw['path'].startswith('/__bridge_missing__/')
        writes.append(kw['release_name'])
        if timeout:
            raise TimeoutError()
    def handler(req):
        mode = req.url.params['mode']
        if offline and mode=='history':
            return httpx.Response(403)
        return httpx.Response(200,json={mode:{'slots':slots if mode=='queue' else history}})
    def worker(dry=False):
        r=Recovery(sc,dry)
        client=Downloader('SABNZBD')
        client.http=httpx.AsyncClient(transport=httpx.MockTransport(handler))
        r.clients=[client]
        return r

    offline=timeout=False
    disabled=Recovery(sc,False)
    disabled.start()
    assert disabled.task is None
    os.environ['ENABLE_STALE_DOWNLOAD_RECOVERY']='true'
    for dry in (True,False):
        with patch.dict(os.environ, DOWNLOAD_RECOVERY_DRY_RUN=str(not dry)):
            r=worker(dry)
            assert r.preview
            await r.scan()
            assert not writes and not path.exists()
            await r.close()
    r=worker()
    await r.scan()
    assert writes==[e['resource'] for e in events[:5]]
    await r.close()
    r=worker()
    await r.scan()
    assert writes==[e['resource'] for e in events[:10]]
    await r.close()
    writes.clear()
    path.unlink()
    events[:]=[event(3)]
    r=worker()
    offline=True
    await r.scan()
    offline=False
    show['paused']=1
    await r.scan()
    show['paused']=0
    for status in ('Downloaded','Archived','Wanted','Skipped'):
        info['status']=status
        await r.scan()
    info['status']='Snatched'
    for filename in ('Example.Show.S02E03.Retry','Example Show Season 2',name):
        slots[:]=[dict(filename=filename,status='Paused',mb=100,mbleft=70)]
        await r.scan()
    slots.clear()
    history[:]=[dict(name='Example.Show.S02E03.Other',completed=now-50,status='Completed')]
    await r.scan()
    history.clear()
    events[:]=[event(3,4000)]
    await r.scan()
    history.append(dict(name=name,completed=now-3000,status='Failed'))
    await r.scan()
    assert not writes
    r.confirmed=True
    history[0]['completed']=now-60
    await r.scan()
    assert not writes
    history[0]['completed']=now-3000
    timeout=True
    await r.scan()
    await r.scan()
    assert writes==[name]
    await r.close()
    print('PASS dry runs, stale and failed recovery, cooldown, restart, timeout, active retries and protections')


with tempfile.TemporaryDirectory() as tmp:
    path=Path(tmp)/'recovery.json'
    with patch.dict(os.environ,dict(DOWNLOAD_RECOVERY_STORE=str(path),SICKCHILL_TIMEZONE='UTC',
                    SABNZBD_URL='http://sab',SABNZBD_API_KEY='mock',DOWNLOAD_RECOVERY_DRY_RUN='false'),clear=True):
        asyncio.run(test(path))
