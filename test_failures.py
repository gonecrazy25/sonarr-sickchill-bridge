"""Exercise the read-only queue using synthetic releases and mock HTTP."""
import asyncio
import os
import time
from datetime import datetime, timezone
from unittest.mock import patch
import httpx
from downloads import Queue, reason


async def run():
    now = int(time.time())
    def date(age):
        return datetime.fromtimestamp(now-age, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')

    def name(n):
        return f'Example.S02E{n:02}.First'

    failed = [dict(name=name(i), category='tv', status='Failed', completed=now-300)
              for i in range(2, 25)]
    calls = []
    def handler(req):
        mode = req.url.params['mode']
        calls.append(mode)
        assert req.method == 'GET'
        if mode == 'history':
            assert req.url.params['limit'] == '75'
            return httpx.Response(200, json={'history': {'slots': failed}})
        return httpx.Response(200, json={'queue': {'slots': [
            dict(filename='Example.S02E02.Retry.nzb', cat='tv', status='Downloading',
                 mb='100', mbleft='45', timeleft='00:00:15')]}})

    q = Queue()
    c = q.clients[0]
    c.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    await q.startup()
    assert c.online and calls == ['queue', 'history']
    q.until = time.monotonic()+100
    q.entries = [dict(episodeId=i, title=name(i), _date=date(3600)) for i in range(2,25)]
    q.entries[0].update(title='Example.S02E02.Retry', _date=date(40))
    async def read():
        return await q.records(None, None, None)
    rows = await read()
    assert len(rows)==1 and rows[0]['progress']==55 and '_date' not in rows[0]
    assert q.summary == (23,1,22,0,1)
    with patch.dict(os.environ, HIDE_FAILED_DOWNLOADS='false'):
        assert len(await read())==23
    q.entries[1]['_date']=date(60)
    assert len(await read())==2  # same release snatched again after failure
    q.entries[2]['title']='Unmatched'
    assert len(await read())==2 and q.summary[3]==1
    with patch.dict(os.environ, HIDE_STALE_SNATCHED='false'):
        assert len(await read())==3
    with patch.dict(os.environ, SICKCHILL_TIMEZONE=''):
        assert any(r['episodeId']==4 for r in await read())
    c.until=0
    with patch.dict(os.environ, CHECK_FAILED_DOWNLOADS='false'):
        await read()
        assert not c.failed and calls[-1]=='queue'
    await c.http.aclose()
    c.http=httpx.AsyncClient(transport=httpx.MockTransport(
        lambda req: httpx.Response(403,text='API Key Incorrect secret-value')))
    c.until=0
    assert len(await read())==23 and not c.online
    await q.close()
    with patch.dict(os.environ, CHECK_DOWNLOADERS_ON_STARTUP='false'):
        q=Queue()
        await q.startup()
        assert q.clients[0].http is None
    with patch.dict(os.environ, SABNZBD_ENABLED='false'):
        q=Queue()
        q.until=time.monotonic()+100
        q.entries=[dict(episodeId=1, title='a', _date=date(3600))]
        assert len(await read())==1
    try:
        httpx.Response(403,request=httpx.Request('GET','http://test/api?apikey=secret-value'),
                       text='API Key Incorrect secret-value').raise_for_status()
    except httpx.HTTPStatusError as exc:
        assert '403' in reason(exc) and 'secret-value' not in reason(exc)
    print('PASS failed releases, retry precedence, stale grace, startup, offline and secret-safe diagnostics')


with patch.dict(os.environ, dict(SABNZBD_ENABLED='true', SABNZBD_URL='http://sab',
                SABNZBD_API_KEY='fake', SABNZBD_CATEGORY='tv', DOWNLOAD_HISTORY_CHECK_LIMIT='75',
                SICKCHILL_TIMEZONE='UTC'), clear=True):
    asyncio.run(run())
