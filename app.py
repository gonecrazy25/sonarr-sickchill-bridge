import os
import re
import logging
import asyncio
import json
from pathlib import Path
from datetime import datetime, timezone
from urllib.parse import quote

import httpx
from fastapi import FastAPI, HTTPException, Request, BackgroundTasks
from fastapi.responses import JSONResponse

logging.basicConfig(level=os.getenv('LOG_LEVEL', 'INFO'))
# Do not expose SickChill API credentials embedded in request URLs.
logging.getLogger('httpx').setLevel(logging.WARNING)
log = logging.getLogger('sonarr-sickchill-bridge')
from downloads import Queue, reason
downloads = Queue()
from recovery import Recovery
BRIDGE_VERSION = '0.7.2'
app = FastAPI(title='Sonarr-SickChill Bridge', version=BRIDGE_VERSION, docs_url=None, redoc_url=None)
SC_URL = os.getenv('SICKCHILL_URL', 'http://sickchill:8081').rstrip('/')
SC_KEY = os.getenv('SICKCHILL_API_KEY', '')
BRIDGE_KEY = os.getenv('SONARR_API_KEY', '')

# Redact secrets *after* formatting, so this also protects Uvicorn access logs,
# nested exception messages and HTTPX output without breaking Uvicorn's own
# access-log formatter (which expects positional tuple arguments).
_SECRET_IN_URL = re.compile(r'(?i)(/api/)([a-z0-9]{20,})(?=/|\?|$)')
_SECRET_IN_QUERY = re.compile(r'(?i)([?&](?:api_?key|token|access_token)=)[^&\s\"\']+')
_SECRET_IN_HEADER = re.compile(r'(?i)(\b(?:x-api-key|authorization)\s*[:=]\s*)(?:bearer\s+)?[^,;\s\"\']+')

def redact_log_text(text):
    text = str(text)
    for secret in (SC_KEY, BRIDGE_KEY, os.getenv('SABNZBD_API_KEY'), os.getenv('QBITTORRENT_PASSWORD')):
        if secret:
            text = text.replace(secret, '[REDACTED]')
    text = _SECRET_IN_URL.sub(r'\1[REDACTED]', text)
    text = _SECRET_IN_QUERY.sub(r'\1[REDACTED]', text)
    text = _SECRET_IN_HEADER.sub(r'\1[REDACTED]', text)
    return text

class RedactingFormatter(logging.Formatter):
    def __init__(self, wrapped):
        super().__init__()
        self.wrapped = wrapped

    def format(self, record):
        return redact_log_text(self.wrapped.format(record))

def install_log_redaction():
    # Uvicorn creates/reconfigures its handlers at startup, so call this
    # in the startup event as well as during module import.
    for logger_name in ('', 'uvicorn', 'uvicorn.access', 'uvicorn.error', 'httpx', 'httpcore', 'sonarr-sickchill-bridge'):
        logger = logging.getLogger(logger_name)
        for handler in logger.handlers:
            if not isinstance(handler.formatter, RedactingFormatter):
                handler.setFormatter(RedactingFormatter(handler.formatter or logging.Formatter('%(levelname)s:%(name)s:%(message)s')))

install_log_redaction()
DEFAULT_ROOT = os.getenv('DEFAULT_ROOT', '/media/files')
TIMEOUT = float(os.getenv('REQUEST_TIMEOUT', '30'))
ARCHIVED_AS_DOWNLOADED = os.getenv('ARCHIVED_AS_DOWNLOADED', 'true').strip().lower() in ('true', 'yes', '1', 'on')

def flag(name, default=False):
    return os.getenv(name, str(default)).strip().lower() in ('true', 'yes', '1', 'on')

DRY_RUN = flag('DRY_RUN', True)

@app.on_event('startup')
async def log_startup_version():
    install_log_redaction()
    log.info('=======================================================')
    log.info('Sonarr-to-SickChill Bridge v%s starting', BRIDGE_VERSION)
    log.info('=======================================================')
    log.info('Download sync=%s enabled clients=%s', downloads.active,
             [client.prefix for client in downloads.clients])
    if flag('CHECK_API_COMPATIBILITY', True):
        try:
            info = await asyncio.wait_for(sc('sb'), 4)
            required = {'shows','show.seasons','sb.searchtvdb','sb.getrootdirs','episode.setstatus','show.addnew'}
            if downloads.active:
                required.add('history')
            missing = required.difference(info.get('api_commands', []))
            log.info('SickChill %s API %s', info.get('sc_version'), info.get('api_version'))
            if missing or info.get('api_version') != 5:
                log.warning('Check SickChill compatibility. Missing commands %s', sorted(missing))
        except Exception as exc:
            log.warning('SickChill startup check unavailable (%s)', type(exc).__name__)
    await downloads.startup()
    recovery.start()


@app.on_event('shutdown')
async def close_clients():
    await recovery.close()
    await downloads.close()


ALLOW_ADDITIONS = flag('ALLOW_ADDITIONS', True)
ALLOW_EPISODE_CHANGES = flag('ALLOW_EPISODE_CHANGES', True)
ALLOW_DELETIONS = flag('ALLOW_DELETIONS', False)
ALLOW_FILE_DELETIONS = flag('ALLOW_FILE_DELETIONS', False)
PRESERVE_ARCHIVED = flag('PRESERVE_ARCHIVED', True)
PRESERVE_DOWNLOADED = flag('PRESERVE_DOWNLOADED', True)
SEARCH_ON_REQUEST = flag('SEARCH_ON_REQUEST', True)
INCLUDE_SPECIALS = flag('INCLUDE_SPECIALS', False)
NEW_SHOW_STATUS = os.getenv('NEW_SHOW_STATUS', 'skipped').lower()
FUTURE_EPISODE_STATUS = os.getenv('FUTURE_EPISODE_STATUS', 'wanted').lower()
ADD_WAIT_SECONDS = int(os.getenv('ADD_WAIT_SECONDS', '45'))
JOB_STORE = Path(os.getenv('JOB_STORE', '/config/pending_jobs.json'))
_jobs = {}
_job_lock = asyncio.Lock()
SERIES_SCAN_CONCURRENCY = max(1, min(20, int(os.getenv('SERIES_SCAN_CONCURRENCY', '6'))))
SERIES_SCAN_STRICT = flag('SERIES_SCAN_STRICT', False)
# SickChill 2024.3.1 TVDB lookup provides show metadata but no season list.
# Seerr builds the selected-season payload using the returned season entries.
# These are *selection placeholders*, not claims that seasons exist.
LOOKUP_SEASON_MAX = max(1, min(999, int(os.getenv('LOOKUP_SEASON_MAX', '40'))))
LOOKUP_YEAR_START = max(1000, min(9999, int(os.getenv('LOOKUP_YEAR_START', '1950'))))
LOOKUP_YEAR_END = max(LOOKUP_YEAR_START, min(9999, int(os.getenv('LOOKUP_YEAR_END', '2050'))))

if NEW_SHOW_STATUS not in ('wanted', 'skipped', 'ignored') or FUTURE_EPISODE_STATUS not in ('wanted', 'skipped', 'ignored'):
    raise RuntimeError('Invalid new show or future episode status')

if not SC_KEY or not BRIDGE_KEY:
    raise RuntimeError('SICKCHILL_API_KEY and SONARR_API_KEY must be set')

# Persist season work before returning success to Seerr. This also makes a
# container restart safe: uncompleted jobs are replayed on startup.
def _persist_jobs():
    JOB_STORE.parent.mkdir(parents=True, exist_ok=True)
    tmp = JOB_STORE.with_suffix('.tmp')
    tmp.write_text(json.dumps(_jobs, sort_keys=True), encoding='utf-8')
    os.replace(tmp, JOB_STORE)

@app.on_event('startup')
async def restore_pending_jobs():
    # Fail early with a clear diagnostic instead of an HTTP 500 on first request.
    try:
        JOB_STORE.parent.mkdir(parents=True, exist_ok=True)
        test_path = JOB_STORE.parent / '.bridge-write-check'
        test_path.write_text('ok', encoding='utf-8')
        test_path.unlink()
    except OSError as exc:
        log.error('Persistent job directory %s is not writable by container UID %d: %s. Fix ownership of bind mount or use a named volume.', JOB_STORE.parent, os.geteuid(), type(exc).__name__)
        raise RuntimeError('JOB_STORE directory not writable; check Docker volume permissions') from exc
    if JOB_STORE.exists():
        try:
            saved = json.loads(JOB_STORE.read_text(encoding='utf-8'))
            if not isinstance(saved, dict):
                raise ValueError('Expected JSON object')
            _jobs.update(saved)
        except (ValueError, OSError) as exc:
            log.error('Cannot load pending jobs: %s', type(exc).__name__)
            return
    if _jobs and (DRY_RUN or not ALLOW_EPISODE_CHANGES):
        log.warning("Pending season jobs paused while episode changes are disabled")
        return
    if _jobs:
        log.warning('Resuming %d pending season update jobs', len(_jobs))
        asyncio.create_task(_drain_jobs())

async def _enqueue_job(tvdb: int, wanted: set[int]):
    async with _job_lock:
        key = str(tvdb)
        merged = set(_jobs.get(key, {}).get('seasons', [])) | wanted
        _jobs[key] = {'seasons': sorted(merged)}
        _persist_jobs()
        log.info('Queued season updates tvdb=%d seasons=%s', tvdb, sorted(merged))

async def _drain_jobs():
    # A second lock guards the processor, separately from the store lock.
    async with _worker_lock:
        while True:
            async with _job_lock:
                if not _jobs:
                    return
                key = next(iter(_jobs))
                selected = set(_jobs[key]['seasons'])
            try:
                await wait_for_seasons(int(key), selected)
                outcome = await mark_seasons(int(key), selected)
                log.info('Completed queued request tvdb=%s seasons=%s changed=%d skipped=%d',
                         key, sorted(selected), outcome['changed'], outcome['skipped'])
            except Exception as exc:
                log.error('Pending request tvdb=%s failed; remains queued for restart: %s: %s',
                          key, type(exc).__name__, str(exc)[:180])
                # Prevent an infinite busy retry loop. Persisted job can be
                # resumed by restarting container after correcting the cause.
                return
            async with _job_lock:
                current = set(_jobs.get(key, {}).get('seasons', []))
                remaining = current - selected
                if remaining:
                    _jobs[key] = {'seasons': sorted(remaining)}
                else:
                    _jobs.pop(key, None)
                _persist_jobs()

_worker_lock = asyncio.Lock()

def immediate_series_response(tvdb: int, body: dict, existing: dict | None = None):
    row = existing or {'tvdbid': tvdb, 'show_name': body.get('title') or f'TVDB {tvdb}',
                       'status': 'Continuing', 'paused': 0}
    item = convert_show(str(tvdb), row)
    root = body.get('rootFolderPath') or DEFAULT_ROOT
    item['rootFolderPath'] = root
    item['path'] = root.rstrip('/') + '/' + item['title']
    item['seasons'] = [{'seasonNumber': n, 'monitored': True} for n in sorted(selected_seasons(body))]
    return item

@app.middleware('http')
async def auth(request: Request, call_next):
    if request.url.path == '/health':
        return await call_next(request)
    provided = request.headers.get('X-Api-Key') or request.query_params.get('apikey') or request.query_params.get('apiKey')
    import secrets
    if not provided or not secrets.compare_digest(provided, BRIDGE_KEY):
        return JSONResponse(status_code=401, content={'message': 'Invalid API key'})
    return await call_next(request)

async def sc(cmd: str, **params):
    url = f'{SC_URL}/api/{quote(SC_KEY, safe="")}/'
    async with httpx.AsyncClient(timeout=TIMEOUT, follow_redirects=False) as client:
        try:
            result = await client.get(url, params={'cmd': cmd, **params})
            result.raise_for_status()
            payload = result.json()
        except (httpx.HTTPError, ValueError) as exc:
            log.error('SickChill request failed for command %s: %s', cmd, reason(exc))
            raise HTTPException(502, f'SickChill API request failed ({cmd})') from exc
    if payload.get('result') != 'success':
        raise HTTPException(502, f'SickChill {cmd}: {payload.get("message", "failed")}')
    return payload.get('data')

recovery = Recovery(sc, DRY_RUN or not ALLOW_EPISODE_CHANGES)

async def roots():
    response = await sc('sb.getrootdirs')
    if not isinstance(response, list):
        raise HTTPException(502, 'Unexpected root directory structure')
    return [{'id': index + 1, 'path': entry['location'], 'accessible': bool(entry.get('valid', 0)),
             'freeSpace': 0, 'unmappedFolders': []} for index, entry in enumerate(response) if entry.get('location')]

async def season_data(tvdb_id: int):
    result = await sc('show.seasons', tvdbid=tvdb_id)
    if not isinstance(result, dict):
        raise HTTPException(502, 'Unexpected SickChill season structure')
    return result

EPISODE_ID_MULTIPLIER = 10_000_000  # supports seasons 0..9999, episodes 0..999

def episode_id(tvdb_id: int, season: int, episode: int) -> int:
    # Stable, reversible IDs, including year-numbered seasons such as 2026.
    if not (tvdb_id >= 1 and 0 <= season < 10_000 and 0 <= episode < 1000):
        raise HTTPException(502, 'Unsupported TVDB, season or episode number')
    value = tvdb_id * EPISODE_ID_MULTIPLIER + season * 1000 + episode
    if value > 9_007_199_254_740_991:
        raise HTTPException(502, 'Episode ID exceeds JavaScript safe integer range')
    return value

def flatten_episodes(tvdb_id: int, seasons: dict):
    result = []
    for s_key, episodes in seasons.items():
        if not isinstance(episodes, dict) or not str(s_key).isdigit():
            continue
        season = int(s_key)
        for e_key, info in episodes.items():
            if not isinstance(info, dict) or not str(e_key).isdigit():
                continue
            number = int(e_key)
            state = str(info.get('status', '')).lower()
            # Virtual files for archived episodes are configurable; no disk verification.
            path = str(info.get('location') or '')
            size = int(info.get('file_size') or 0)
            has_file = bool(path and size > 0) or (ARCHIVED_AS_DOWNLOADED and state == 'archived')
            air_date = info.get('airdate')
            if not isinstance(air_date, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', air_date):
                air_date = None
            result.append({
                'id': episode_id(tvdb_id, season, number),
                'seriesId': tvdb_id, 'tvdbId': 0,
                'seasonNumber': season, 'episodeNumber': number,
                'title': info.get('name') or '', 'airDate': air_date,
                'hasFile': has_file, 'airDateUtc': air_date + 'T00:00:00Z' if air_date else None, 'episodeFileId': episode_id(tvdb_id, season, number) if has_file else 0,
                'monitored': state not in ('skipped', 'ignored'),
                'absoluteEpisodeNumber': 0,
            })
    return result

async def enrich_show(item):
    seasons_raw = await season_data(item['tvdbId'])
    episodes = flatten_episodes(item['tvdbId'], seasons_raw)
    seasons = sorted({e['seasonNumber'] for e in episodes})
    item['seasons'] = []
    for season in seasons:
        subset = [e for e in episodes if e['seasonNumber'] == season]
        total = len(subset)
        files = sum(e['hasFile'] for e in subset)
        item['seasons'].append({'seasonNumber': season,
                                'monitored': any(e['monitored'] for e in subset),
                                'statistics': {'episodeCount': total, 'totalEpisodeCount': total,
                                               'episodeFileCount': files, 'sizeOnDisk': 0,
                                               'percentOfEpisodes': round(files * 100 / total, 2) if total else 0}})
    item['statistics'] = {'seasonCount': len([n for n in seasons if n != 0]),
                          'episodeFileCount': sum(e['hasFile'] for e in episodes),
                          'episodeCount': len(episodes), 'totalEpisodeCount': len(episodes),
                          'sizeOnDisk': 0,
                          'percentOfEpisodes': round(100 * sum(e['hasFile'] for e in episodes) / len(episodes), 2) if episodes else 0}
    return item

async def shows_raw():
    result = await sc('shows')
    if not isinstance(result, dict):
        raise HTTPException(502, 'Unexpected shows structure')
    return result

def convert_show(key, show):
    tvdb = int(show.get('tvdbid') or show.get('indexerid') or key)
    name = show.get('show_name') or f'TVDB {tvdb}'
    status = 'ended' if str(show.get('status', '')).lower() == 'ended' else 'continuing'
    return {
        'id': tvdb, 'tvdbId': tvdb, 'title': name, 'sortTitle': name.lower(),
        'titleSlug': re.sub(r'[^a-z0-9]+', '-', name.lower()).strip('-'),
        'status': status, 'monitored': not bool(show.get('paused', 0)),
        'network': show.get('network') or '', 'qualityProfileId': 1,
        'rootFolderPath': DEFAULT_ROOT, 'path': DEFAULT_ROOT.rstrip('/') + '/' + name,
        'seasons': [], 'tags': [], 'seriesType': 'anime' if show.get('anime') else 'standard',
        'languageProfileId': 1, 'seasonFolder': True, 'monitorNewItems': 'all', 'images': [],
        'statistics': {'seasonCount': 0, 'episodeFileCount': 0, 'episodeCount': 0,
                       'totalEpisodeCount': 0, 'sizeOnDisk': 0, 'percentOfEpisodes': 0},
    }

@app.get('/health')
async def health():
    return {'status': 'running', 'version': BRIDGE_VERSION, 'writesEnabled': not DRY_RUN, 'archivedAsDownloaded': ARCHIVED_AS_DOWNLOADED, 'allowDeletions': ALLOW_DELETIONS, 'pendingSeasonJobs': len(_jobs)}

@app.get('/api/v3/system/status')
async def system_status():
    info = await sc('sb')
    return {'version': '4.0.0', 'urlBase': '', 'appName': 'Sonarr', 'instanceName': 'SickChill Bridge',
            'isDebug': False, 'isProduction': True, 'authentication': 'forms', 'startupPath': '/config',
            'sickchillApiVersion': info.get('api_version') if isinstance(info, dict) else None}

@app.get('/api/v3/qualityProfile')
@app.get('/api/v3/qualityprofile')
async def quality_profiles():
    # Presentation-only profile. Writing custom SickChill quality profiles is NOT implemented.
    return [{'id': 1, 'name': 'SickChill Existing Quality', 'upgradeAllowed': False, 'cutoff': 0, 'items': []}]

@app.get('/api/v3/rootFolder')
@app.get('/api/v3/rootfolder')
async def root_folders():
    return await roots()

@app.get('/api/v3/tag')
async def tags():
    return []

@app.get('/api/v3/languageProfile')
@app.get('/api/v3/languageprofile')
async def lang_profiles():
    return [{'id': 1, 'name': 'English', 'language': {'id': 1, 'name': 'English'}, 'languages': []}]

@app.get('/api/v3/series')
async def series(tvdbId: int | None = None):
    raw = await shows_raw()
    items = [convert_show(k, v) for k, v in raw.items() if isinstance(v, dict)]
    if tvdbId is not None:
        items = [item for item in items if item['tvdbId'] == tvdbId]
    # Seerr's library scan calls GET /series without tvdbId. It needs populated
    # seasons and statistics for every entry, not the empty placeholders.
    # Limit concurrent SickChill requests to avoid hammering its API.
    semaphore = asyncio.Semaphore(SERIES_SCAN_CONCURRENCY)
    async def enrich_limited(item):
        async with semaphore:
            return await enrich_show(item)
    enriched = await asyncio.gather(*(enrich_limited(item) for item in items), return_exceptions=True)
    successful = []
    failed = []
    for item, outcome in zip(items, enriched):
        if isinstance(outcome, BaseException):
            failed.append((item['tvdbId'], outcome))
        else:
            successful.append(outcome)
    if failed:
        for show_id, error in failed:
            if isinstance(error, HTTPException):
                reason = f'HTTP {error.status_code}: {error.detail}'
            else:
                reason = f'{type(error).__name__}: {str(error)[:200]}'
            log.warning('Skipping TVDB %s from this scan: %s', show_id, reason)
        log.warning('Partial SickChill scan: %d succeeded, %d skipped (SERIES_SCAN_STRICT=%s)',
                    len(successful), len(failed), SERIES_SCAN_STRICT)
        if SERIES_SCAN_STRICT or not successful:
            raise HTTPException(status_code=502, detail=f'Could not fetch seasons for {len(failed)} of {len(items)} shows; see bridge logs')
    log.info('Series scan returned %d shows with season/episode statistics (%d skipped)', len(successful), len(failed))
    return successful

@app.get('/api/v3/series/lookup')
async def lookup(term: str = ''):
    m = re.fullmatch(r'tvdb:(\d+)', term.strip(), flags=re.I)
    if m:
        tvdb_id = int(m.group(1))
        existing = await series(tvdb_id)
        if existing:
            return existing
        # SickChill 2024.3.1: name-based search can produce HTTP 500;
        # use the verified 'tvdbid' API parameter instead.
        raw = await sc('sb.searchtvdb', tvdbid=tvdb_id)
        results = raw.get('results', []) if isinstance(raw, dict) else []
        matches = []
        for result in results:
            if not isinstance(result, dict) or int(result.get('tvdbid') or 0) != tvdb_id:
                continue
            title = result.get('name') or f'TVDB {tvdb_id}'
            info = convert_show(str(tvdb_id), {
                'tvdbid': tvdb_id, 'show_name': title,
                'status': 'Continuing', 'network': '',
            })
            info['year'] = int(result['first_aired'][:4]) if re.match(r'^\d{4}-', str(result.get('first_aired') or '')) else 0
            info['firstAired'] = result.get('first_aired') or None
            info['monitored'] = False
            # A lookup hit is NOT an installed Sonarr series. Seerr checks
            # whether `id` is truthy to decide PUT (existing) vs POST (new).
            info['id'] = None
            # These numbered placeholders let Seerr preserve its actual season
            # selection in POST /series. We ONLY act on monitored seasons
            # from Seerr, then validate them against actual SickChill metadata.
            info['seasons'] = ([{'seasonNumber': n, 'monitored': False}
                                for n in range(1, LOOKUP_SEASON_MAX + 1)] +
                               [{'seasonNumber': n, 'monitored': False}
                                for n in range(LOOKUP_YEAR_START, LOOKUP_YEAR_END + 1)])
            log.info('TVDB lookup %s: supplying %d virtual season choices (not verified seasons)',
                     tvdb_id, len(info['seasons']))
            matches.append(info)
        return matches
    # Search by name only among existing shows; avoid broken SickChill name lookup.
    all_items = await series()
    matches = [item for item in all_items if term.casefold() in item['title'].casefold()][:50]
    return [await enrich_show(item) for item in matches]

@app.get('/api/v3/series/{series_id}')
async def series_by_id(series_id: int):
    matched = await series(series_id)
    if not matched:
        raise HTTPException(404, 'Series not found')
    return matched[0]

@app.get('/api/v3/episode')
async def sonarr_episodes(seriesId: int):
    raw = await shows_raw()
    if str(seriesId) not in raw and not any(int(show.get('tvdbid') or show.get('indexerid') or key) == seriesId for key, show in raw.items() if isinstance(show, dict)):
        return []
    return flatten_episodes(seriesId, await season_data(seriesId))

@app.get('/diagnostics/sickchill/show/{tvdb_id}/seasons')
async def show_seasons(tvdb_id: int):
    return {'tvdbId': tvdb_id, 'data': await sc('show.seasons', tvdbid=tvdb_id)}

@app.get('/diagnostics/sickchill/show/{tvdb_id}/seasonlist')
async def show_seasonlist(tvdb_id: int):
    return {'tvdbId': tvdb_id, 'data': await sc('show.seasonlist', tvdbid=tvdb_id)}

@app.get('/diagnostics/sickchill/show/{tvdb_id}')
async def show_detail(tvdb_id: int):
    return {'tvdbId': tvdb_id, 'data': await sc('show', tvdbid=tvdb_id)}

# These endpoints implement the subset exercised by Seerr's Sonarr client.
# Never blindly convert a season-wide request into a SickChill season-wide mutation.
def require_write(enabled: bool, action: str):
    if not enabled:
        raise HTTPException(403, f'{action} disabled by bridge configuration')
    if DRY_RUN:
        raise HTTPException(409, f'DRY_RUN=true; {action} blocked without changing SickChill')


def selected_seasons(body: dict) -> set[int]:
    return {int(x['seasonNumber']) for x in body.get('seasons', [])
            if isinstance(x, dict) and x.get('monitored') is True
            and str(x.get('seasonNumber', '')).isdigit()
            and (INCLUDE_SPECIALS or int(x['seasonNumber']) != 0)}

async def existing_show(tvdb: int):
    raw = await shows_raw()
    return next((v for k, v in raw.items() if isinstance(v, dict)
                 and int(v.get('tvdbid') or v.get('indexerid') or k) == tvdb), None)

async def mark_seasons(tvdb: int, requested: set[int]):
    if not requested:
        return {'changed': 0, 'skipped': 0}
    data = await season_data(tvdb)
    changed = skipped = 0
    missing = requested - {int(s) for s in data if str(s).isdigit()}
    if missing:
        raise HTTPException(409, f'Requested seasons not populated by SickChill: {sorted(missing)}')
    for season in sorted(requested):
        for ep, info in data.get(str(season), {}).items():
            if not str(ep).isdigit() or not isinstance(info, dict):
                continue
            status = str(info.get('status') or '').lower()
            if status == 'archived' and PRESERVE_ARCHIVED:
                skipped += 1
                continue
            if status in ('downloaded', 'archived') and PRESERVE_DOWNLOADED:
                skipped += 1
                continue
            if (info.get('location') or info.get('file_size')) and PRESERVE_DOWNLOADED:
                skipped += 1
                continue
            if status not in ('skipped', 'ignored', 'wanted', 'failed'):
                skipped += 1
                continue
            if status == 'wanted':
                continue
            # Verification before each mutation prevents accidentally overwriting files.
            await sc('episode.setstatus', indexerid=tvdb, season=season,
                     episode=int(ep), status='wanted', force=0)
            changed += 1
            log.info('Marked wanted tvdb=%s s=%s e=%s', tvdb, season, ep)
    return {'changed': changed, 'skipped': skipped}

async def wait_for_seasons(tvdb: int, wanted: set[int]):
    # Metadata fetch is asynchronous on the SickChill side.
    for attempt in range(max(1, ADD_WAIT_SECONDS // 3)):
        try:
            data = await season_data(tvdb)
            if not wanted or wanted.issubset({int(s) for s in data if str(s).isdigit()}):
                return
        except HTTPException:
            pass
        await asyncio.sleep(3)
    raise HTTPException(409, 'Show added but requested seasons not yet populated. Retry request after SickChill finishes metadata fetch.')

async def create_or_update_series(body: dict, *, allow_create: bool, tasks: BackgroundTasks):
    """Acknowledge after adding show; episode changes run after response."""
    if not isinstance(body, dict):
        raise HTTPException(422, 'Series payload must be a JSON object')
    tvdb = int(body.get('tvdbId') or body.get('id') or 0)
    if tvdb <= 0:
        raise HTTPException(422, 'tvdbId or id is required')
    wanted = selected_seasons(body)
    existing = await existing_show(tvdb)
    log.info('Series write tvdb=%s exists=%s method=%s requestedSeasons=%s',
             tvdb, bool(existing), 'update' if existing else 'create', sorted(wanted))
    if existing:
        require_write(ALLOW_EPISODE_CHANGES, 'Season monitoring')
        if wanted:
            await _enqueue_job(tvdb, wanted)
            tasks.add_task(_drain_jobs)
        return immediate_series_response(tvdb, body, existing), False
    if not allow_create:
        raise HTTPException(404, f'Series {tvdb} not found in SickChill')
    require_write(ALLOW_ADDITIONS, 'Show addition')
    require_write(ALLOW_EPISODE_CHANGES, 'Season monitoring')
    if not wanted:
        raise HTTPException(422, 'No monitored seasons supplied; cannot infer requested seasons')
    root = body.get('rootFolderPath') or DEFAULT_ROOT
    valid_roots = {r['path'] for r in await roots() if r['accessible']}
    if root not in valid_roots:
        raise HTTPException(422, 'Root folder is not a valid SickChill root directory')
    await sc('show.addnew', indexerid=tvdb, location=root,
             status=NEW_SHOW_STATUS, future_status=FUTURE_EPISODE_STATUS,
             season_folders=int(bool(body.get('seasonFolder', True))))
    log.info('Added show tvdb=%s root=%s', tvdb, root)
    await _enqueue_job(tvdb, wanted)
    tasks.add_task(_drain_jobs)
    return immediate_series_response(tvdb, body), True

@app.post('/api/v3/series')
async def add_series(request: Request, background_tasks: BackgroundTasks):
    body = await request.json()
    obj, created = await create_or_update_series(body, allow_create=True, tasks=background_tasks)
    return JSONResponse(status_code=201 if created else 200, content=obj)

@app.put('/api/v3/series')
async def update_series(request: Request, background_tasks: BackgroundTasks):
    body = await request.json()
    obj, _ = await create_or_update_series(body, allow_create=True, tasks=background_tasks)
    return obj

@app.put('/api/v3/series/{series_id}')
async def update_series_id(series_id: int, request: Request, background_tasks: BackgroundTasks):
    body = await request.json()
    body['id'] = series_id
    obj, _ = await create_or_update_series(body, allow_create=True, tasks=background_tasks)
    return obj

@app.put('/api/v3/episode/monitor')
async def monitor_episodes(request: Request):
    require_write(ALLOW_EPISODE_CHANGES, 'Episode monitoring')
    body = await request.json()
    ids = body.get('episodeIds', [])
    if not isinstance(ids, list) or len(ids) > 5000:
        raise HTTPException(422, 'Invalid episodeIds')
    if not body.get('monitored', True):
        raise HTTPException(403, 'Unmonitoring is deliberately unsupported')
    grouped = {}
    for eid in ids:
        try:
            eid = int(eid)
        except (TypeError, ValueError):
            raise HTTPException(422, 'Invalid episode ID')
        tvdb, rem = divmod(eid, EPISODE_ID_MULTIPLIER)
        season, ep = divmod(rem, 1000)
        if tvdb < 1 or ep < 1 or (season == 0 and not INCLUDE_SPECIALS):
            continue
        grouped.setdefault(tvdb, set()).add((season, ep))
    for tvdb, pairs in grouped.items():
        if not await existing_show(tvdb):
            raise HTTPException(404, f'Series {tvdb} not found')
        data = await season_data(tvdb)
        for season, ep in sorted(pairs):
            info = data.get(str(season), {}).get(str(ep))
            if not info:
                raise HTTPException(404, f'Episode S{season}E{ep} not found')
            state = str(info.get('status') or '').lower()
            if (PRESERVE_ARCHIVED and state == 'archived') or (PRESERVE_DOWNLOADED and
                (state in ('downloaded', 'archived') or info.get('location') or info.get('file_size'))):
                continue
            if state in ('skipped', 'ignored', 'failed'):
                await sc('episode.setstatus', indexerid=tvdb, season=season,
                         episode=ep, status='wanted', force=0)
                log.info('Monitored episode tvdb=%s s=%s e=%s', tvdb, season, ep)
    return {'episodeIds': ids, 'monitored': True}

# Recent completed command acknowledgements. These are intentionally non-persistent:
# Seerr can safely repeat a scan after the bridge restarts.
from collections import OrderedDict
from itertools import count
_command_counter = count(1)
_recent_commands = OrderedDict()

@app.get('/api/v3/queue')
async def sonarr_queue(page: int = 1, pageSize: int = 20, sortKey: str = 'timeleft',
                       sortDirection: str = 'ascending', includeEpisode: bool = False,
                       includeSeries: bool = False):
    page, pageSize = max(1, page), max(1, pageSize)
    rows = await downloads.records(sc, flatten_episodes, convert_show)
    if sortKey in ('title','size','sizeleft','timeleft','status','id'):
        rows.sort(key=lambda r: r.get(sortKey) or (0 if sortKey in ('size','sizeleft','id') else ''),
                  reverse=sortDirection.lower() == 'descending')
    records = rows[(page-1)*pageSize:page*pageSize]
    for row in records:
        if not includeEpisode:
            row.pop('episode')
        if not includeSeries:
            row.pop('series')
    return {'page': max(page, 1), 'pageSize': max(pageSize, 1),
            'sortKey': sortKey, 'sortDirection': sortDirection,
            'totalRecords': len(rows), 'records': records}

@app.get('/api/v3/queue/details')
async def sonarr_queue_details(seriesId: int | None = None, episodeIds: str | None = None):
    ids = set(episodeIds.split(',')) if episodeIds else None
    return [row for row in await downloads.records(sc, flatten_episodes, convert_show)
            if (seriesId is None or row['seriesId'] == seriesId)
            and (not ids or str(row['episodeId']) in ids)]

@app.get('/api/v3/queue/status')
async def sonarr_queue_status():
    count = len(await downloads.records(sc, flatten_episodes, convert_show))
    return {'totalCount': count, 'count': count, 'unknownCount': 0, 'errors': False,
            'warnings': False, 'unknownErrors': False, 'unknownWarnings': False}

@app.post('/api/v3/command')
async def sonarr_command(request: Request):
    body = await request.json()
    if not isinstance(body, dict):
        raise HTTPException(422, 'Sonarr command body must be a JSON object')
    name = str(body.get('name') or '')
    normalized = name.lower()
    series_id = body.get('seriesId')
    log.info('Sonarr command received: name=%s seriesId=%s', name, series_id)

    # Sonarr RefreshSeries / RescanSeries / RefreshMonitoredDownloads are maintenance
    # requests. For RefreshMonitoredDownloads we acknowledge without polling a download
    # client, because SickChill independently manages its download activity. Our series
    # list and episodes come directly from SickChill on every GET, so returning
    # a completed acknowledgement is both accurate and non-destructive. Do NOT
    # turn these into sb.dailysearch (which starts a global missing-item search).
    if normalized in ('refreshseries', 'rescanseries', 'refreshmonitoreddownloads'):
        status = 'completed'
    elif normalized in ('missingepisodesearch', 'seriessearch'):
        require_write(ALLOW_EPISODE_CHANGES, 'Search command')
        if SEARCH_ON_REQUEST:
            # This SickChill command triggers a GLOBAL search, not a single
            # series search. Only run it when explicitly configured.
            await sc('sb.dailysearch')
        status = 'completed'
    else:
        log.warning('Unsupported Sonarr command: %s', name)
        raise HTTPException(501, f'Unsupported Sonarr command: {name}')

    command_id = next(_command_counter)
    record = {'id': command_id, 'name': name, 'commandName': name,
              'status': status, 'message': 'Bridge command handled',
              'body': body, 'priority': 'normal', 'trigger': 'manual'}
    _recent_commands[command_id] = record
    if len(_recent_commands) > 100:
        _recent_commands.popitem(last=False)
    return record

@app.get('/api/v3/command/{command_id}')
async def sonarr_command_status(command_id: int):
    if command_id not in _recent_commands:
        raise HTTPException(404, 'Command not found')
    return _recent_commands[command_id]

@app.delete('/api/v3/series/{series_id}')
async def delete_series(series_id: int, deleteFiles: bool = False, addImportExclusion: bool = False):
    require_write(ALLOW_DELETIONS, 'Deletion')
    if deleteFiles and not ALLOW_FILE_DELETIONS:
        log.warning('Denied file deletion tvdb=%s', series_id)
        raise HTTPException(403, 'File deletion disabled by bridge configuration')
    # SickChill show.delete delete-files behavior has not been independently
    # verified against API v5. Do not risk deleting media implicitly.
    raise HTTPException(501, 'Deletion enabled but SickChill removal semantics must be verified before use')

@app.api_route('/api/v3/{rest:path}', methods=['POST', 'PUT', 'PATCH', 'DELETE'])
async def reject_writes(rest: str):
    raise HTTPException(501, 'Unsupported Sonarr write endpoint; no changes made')

@app.get('/api/v3/{rest:path}')
async def unsupported(rest: str):
    raise HTTPException(501, f'Endpoint not implemented: {rest}')
