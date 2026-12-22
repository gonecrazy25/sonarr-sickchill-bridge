import os,sys,asyncio
import tempfile
os.environ.update(JOB_STORE=tempfile.mktemp(),ENABLE_DOWNLOAD_SYNC='false')
os.environ.update(SICKCHILL_API_KEY='test-sc',SONARR_API_KEY='test-bridge',DRY_RUN='false')
sys.path.insert(0,str(__import__('pathlib').Path(__file__).parent))
import app
from fastapi.testclient import TestClient
shows={'110001':{'tvdbid':110001,'show_name':'Example A','status':'Ended'}}
seasons={'1':{'1':{'status':'Archived','file_size':0,'location':''},'2':{'status':'Skipped','file_size':0,'location':''}},'2':{'1':{'status':'Skipped','file_size':0,'location':''}}}
commands=[]
async def mocked(cmd,**params):
 commands.append((cmd,params))
 if cmd=='shows':return shows
 if cmd=='show.seasons':return seasons
 if cmd=='sb.getrootdirs':return [{'location':'/media/files','valid':1}]
 if cmd=='sb':return {'api_version':5}
 if cmd=='episode.setstatus':
  seasons[str(params['season'])][str(params['episode'])]['status']=params['status'];return {'status':'success'}
 if cmd=='sb.searchtvdb':return {'results':[{'name':'Example B','tvdbid':120002,'first_aired':'2023-01-05'}]}
 if cmd=='show.addnew':shows[str(params['indexerid'])]={'tvdbid':params['indexerid'],'show_name':'Example B'};return {'status':'success'}
 raise RuntimeError(cmd)
app.sc=mocked
c=TestClient(app.app);h={'X-Api-Key':'test-bridge'}
assert c.get('/api/v3/rootfolder',headers=h).status_code==200
assert c.get('/api/v3/rootFolder?apikey=test-bridge').status_code==200
assert c.get('/api/v3/qualityProfile?apikey=test-bridge').status_code==200
assert c.get('/api/v3/languageProfile?apikey=test-bridge').status_code==200
assert c.get('/api/v3/system/status?apikey=test-bridge').status_code==200
assert c.get('/api/v3/qualityprofile?apikey=test-bridge').status_code==200
assert c.get('/api/v3/series/lookup?term=tvdb:120002',headers=h).json()[0]['id'] is None
r=c.get('/api/v3/episode?seriesId=110001',headers=h);assert r.status_code==200, r.text
assert r.json()[0]['hasFile'] is True
r=c.put('/api/v3/series',headers=h,json={'id':110001,'seasons':[{'seasonNumber':1,'monitored':True}]});assert r.status_code==200,r.text
assert seasons['1']['1']['status']=='Archived' and seasons['1']['2']['status']=='wanted' and seasons['2']['1']['status']=='Skipped'
assert c.delete('/api/v3/series/110001?deleteFiles=true',headers=h).status_code==403
r=c.post('/api/v3/series',headers=h,json={'tvdbId':120002,'rootFolderPath':'/media/files','seasons':[{'seasonNumber':1,'monitored':True}]});assert r.status_code==201,r.text
assert any(cmd=='show.addnew' and pars['future_status']=='wanted' and pars['status']=='skipped' for cmd,pars in commands)
print('PASS: auth, lookup, root, archived virtual file, season update preserving archived, deletion block, new show defaults')

for name in ('RefreshSeries', 'RescanSeries', 'RefreshMonitoredDownloads'):
 r=c.post('/api/v3/command',headers=h,json={'name':name,'seriesId':110001})
 assert r.status_code==200,r.text
 assert r.json()['status']=='completed'
 assert c.get('/api/v3/command/'+str(r.json()['id']),headers=h).status_code==200
assert c.post('/api/v3/command',headers=h,json={'name':'UnsupportedCommand'}).status_code==501
assert not any(cmd=='sb.dailysearch' for cmd,pars in commands)
print('PASS: refresh/rescan commands acknowledged without unwanted SickChill searches')

assert c.get('/health').json()['version']==app.BRIDGE_VERSION
r=c.get('/api/v3/queue?apikey=test-bridge&includeEpisode=true')
assert r.status_code==200 and r.json()['totalRecords']==0 and r.json()['records']==[],r.text
assert c.get('/api/v3/queue/details',headers=h).json()==[]
assert c.get('/api/v3/queue/status',headers=h).status_code==200
print('PASS: v0.6.4 queue endpoints and version')

# The unfiltered /series route must enrich *every* show, not only tvdbId-filtered ones.
all_series=c.get('/api/v3/series',headers=h)
assert all_series.status_code==200,all_series.text
original=next(show for show in all_series.json() if show['tvdbId']==110001)
assert len(original['seasons'])==2,original
assert original['statistics']['episodeCount']==3,original
assert original['statistics']['episodeFileCount']==1,original
assert original['seasons'][0]['statistics']['episodeFileCount']==1,original
assert c.get('/api/v3/series?tvdbId=110001',headers=h).json()[0]['statistics']['episodeFileCount']==1
print('PASS: full-library scan includes seasons, counts and archived as downloaded')

# One SickChill show having an API-level error must not break every other show.
old_sc = app.sc
async def partly_broken(cmd, **params):
 if cmd == 'show.seasons' and params.get('tvdbid') == 120002:
  from fastapi import HTTPException
  raise HTTPException(502, 'SickChill show.seasons: Unable to find show')
 return await old_sc(cmd, **params)
app.sc = partly_broken
r = c.get('/api/v3/series', headers=h)
assert r.status_code == 200, r.text
assert [show['tvdbId'] for show in r.json()] == [110001], r.text
assert r.json()[0]['statistics']['episodeFileCount'] == 1
assert c.get('/api/v3/series?tvdbId=120002', headers=h).status_code == 502
print('PASS: failed show omitted but healthy shows retain correct stats')

# Year-numbered season IDs must be encoded and decoded without collisions.
assert app.episode_id(110001, 2026, 1) != app.episode_id(110003, 26, 1)
eid = app.episode_id(110001, 2026, 1)
tvdb, rem = divmod(eid, app.EPISODE_ID_MULTIPLIER)
season, ep = divmod(rem, 1000)
assert (tvdb, season, ep) == (110001, 2026, 1)
app.sc=old_sc
seasons['2026'] = {'1': {'status': 'Skipped', 'file_size': 0, 'location': ''}, '2': {'status': 'Archived', 'file_size': 0, 'location': ''}}
r=c.get('/api/v3/series?tvdbId=110001',headers=h)
assert r.status_code == 200,r.text
assert any(x['seasonNumber']==2026 for x in r.json()[0]['seasons'])
r=c.get('/api/v3/episode?seriesId=110001',headers=h)
assert r.status_code == 200,r.text
assert any(x['seasonNumber']==2026 and x['hasFile'] for x in r.json())
r=c.put('/api/v3/episode/monitor', headers=h, json={'episodeIds':[eid], 'monitored':True})
assert r.status_code == 200,r.text
assert seasons['2026']['1']['status']=='wanted'
assert seasons['2026']['2']['status']=='Archived'
print('PASS: year-numbered seasons (2026) in scans, episode listing and monitoring')
