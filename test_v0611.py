import os, sys, asyncio, tempfile
os.environ.update(SICKCHILL_API_KEY='fake-sc', SONARR_API_KEY='fake-bridge', DRY_RUN='false', ADD_WAIT_SECONDS='3', JOB_STORE=tempfile.mktemp(prefix='bridge_jobs_', suffix='.json'))
sys.path.insert(0, os.path.dirname(__file__))
import app
from fastapi import BackgroundTasks
from fastapi.responses import JSONResponse
shows={}; seasons={'1':{'1':{'status':'Skipped','location':'','file_size':0},'2':{'status':'Archived','location':'','file_size':0}},'2':{'1':{'status':'Skipped','location':'','file_size':0}}}
commands=[]
async def mock_sc(cmd,**kw):
    commands.append((cmd,kw))
    if cmd=='shows': return shows
    if cmd=='sb.getrootdirs': return [{'location':'/media/files','valid':1}]
    if cmd=='show.addnew':
        shows[str(kw['indexerid'])]={'tvdbid':kw['indexerid'],'show_name':'Example C'}; return {}
    if cmd=='show.seasons':return seasons
    if cmd=='episode.setstatus':
        await asyncio.sleep(0.01)
        seasons[str(kw['season'])][str(kw['episode'])]['status']='Wanted'; return {}
    raise AssertionError(cmd)
app.sc=mock_sc
async def run():
    body={'tvdbId':130003,'title':'Example C','rootFolderPath':'/media/files','seasons':[{'seasonNumber':2,'monitored':True}]}
    jobs=BackgroundTasks()
    item, created=await app.create_or_update_series(body,allow_create=True,tasks=jobs)
    assert created and item['id']==130003
    assert len(commands)==3 # shows, roots, add; no episode mutations yet
    assert len(app._jobs)==1
    assert seasons['2']['1']['status']=='Skipped'
    assert len(jobs.tasks)==1
    await jobs()
    assert seasons['2']['1']['status']=='Wanted'
    assert seasons['1']['1']['status']=='Skipped'
    assert seasons['1']['2']['status']=='Archived'
    assert not app._jobs
    print('PASS immediate acknowledgment, durable pending work, season-only changes, archived protection')
asyncio.run(run())
