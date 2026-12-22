import asyncio
import os
import httpx
os.environ.update(SICKCHILL_API_KEY='mockSC', SONARR_API_KEY='mockBridge',
                  SABNZBD_API_KEY='mockSAB', QBITTORRENT_PASSWORD='mockPassword',
                  QBITTORRENT_USERNAME='test', SABNZBD_URL='http://sab',
                  QBITTORRENT_URL='http://qb', SABNZBD_CATEGORY='tv',
                  QBITTORRENT_CATEGORY='tv', ENABLE_DOWNLOAD_SYNC='true')
import app
from downloads import Queue

rows = []
for show,s,e,title in [(100001,3,7,'Example.A.S03E07.1080p'),
                       (100002,13,8,'Example.B.S13E08.1080p'),
                       (100003,6,5,'Example.C.S06E05.1080p')]:
    for date,status in [('01','Snatched'),('02','Downloaded')]:
        rows.append(dict(tvdbid=show,season=s,episode=e,date=date,status=status,
                         resource=title+('.mkv' if date=='02' else '')))
calls=[]
async def sc(cmd,**kwargs):
    if cmd=='history':
        return rows
    assert cmd=='show.seasons'
    return {str(r['season']):{str(r['episode']):{'status':'Snatched' if r['tvdbid']!=100003 else 'Archived'}}
            for r in rows if r['tvdbid']==kwargs['tvdbid']}

def handler(req):
    calls.append(req.url.host)
    if req.url.host=='sab':
        if req.url.params['mode']=='history':
            return httpx.Response(200,json={'history':{'slots':[]}})
        assert req.url.params['apikey']=='mockSAB'
        return httpx.Response(200,json={'queue':{'slots':[
            dict(filename=rows[0]['resource']+'.nzb',mb='100',mbleft='25',cat=c,
                 status='Downloading',timeleft='0:02:20') for c in ['tv','other']]}})
    if req.url.path.endswith('/login'):
        return httpx.Response(200,text='Ok.',headers={'set-cookie':'SID=test; Path=/'})
    assert 'SID=test' in req.headers['cookie']
    return httpx.Response(200,json=[dict(name=rows[1]['resource'],size=100,amount_left=60,
        state=state,category='tv',eta=120) for state in ['downloading','uploading']])

async def run():
    app.sc=sc
    import tempfile
    from pathlib import Path
    with tempfile.TemporaryDirectory() as tmp:
        app.JOB_STORE=Path(tmp)/"jobs.json"
        app.JOB_STORE.write_text('{"100001":[3]}')
        app.DRY_RUN=True
        await app.restore_pending_jobs()
        await asyncio.sleep(0)
        assert app._jobs and app.JOB_STORE.read_text()=='{"100001":[3]}'
        app._jobs.clear()
    assert 'mock' not in app.redact_log_text('mockSAB mockPassword mockSC mockBridge')
    assert not (await app.sonarr_queue())['records']
    del rows[1::2]
    for sab,qb in [(False,False),(True,False),(False,True),(True,True)]:
        os.environ.update(SABNZBD_ENABLED=str(sab),QBITTORRENT_ENABLED=str(qb))
        queue=app.downloads=Queue()
        calls.clear()
        for client in queue.clients:
            client.http=httpx.AsyncClient(transport=httpx.MockTransport(handler))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app.app),
                                     base_url='http://test',headers={'X-Api-Key':'mockBridge'}) as api:
            data=(await api.get('/api/v3/queue?includeEpisode=true')).json()
            assert data['totalRecords']==2
            a,b=sorted(data['records'],key=lambda r:r['seasonNumber'])
            assert a['episode']['episodeNumber']==7
            assert a.get('progress')==(75 if sab else None)
            assert b.get('progress')==(40 if qb else None)
            assert (await api.get('/api/v3/queue/status')).json()['count']==2
            assert len((await api.get('/api/v3/queue/details?seriesId=100001')).json())==1
            assert len((await api.get('/api/v3/queue?pageSize=1')).json()['records'])==1
            assert calls.count('qb')==2*qb and calls.count('sab')==2*sab
        if sab and qb:
            queue.clients[0].items+=queue.clients[1].items
            assert all('progress' not in r for r in await app.sonarr_queue_details(seriesId=100002))
            async def fail():
                raise httpx.ConnectError('offline')
            queue.clients[0].fetch=fail
            queue.clients[0].until=0
            assert (await app.sonarr_queue_details(seriesId=100002))[0]['progress']==40
        await queue.close()
    os.environ['ENABLE_DOWNLOAD_SYNC']='false'
    assert await Queue().records(None,None,None)==[]
    print('PASS history, archived, all client combinations, category, seeding, ambiguity, offline, pagination, caching and redaction')

asyncio.run(run())
