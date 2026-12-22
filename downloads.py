"""Read-only downloader adapters and SickChill queue reconciliation."""
import asyncio
import logging
import os
import re
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from zoneinfo import ZoneInfo
from http import HTTPStatus

import httpx

log = logging.getLogger('sonarr-sickchill-bridge')


def enabled(key, default='false'):
    return os.getenv(key, default).lower().strip() in ('1', 'true', 'on', 'yes')


def normalize(name):
    name = re.sub(r'\.(nzb|torrent|mkv|mp4|avi)$', '', name.casefold())
    return re.sub(r'[\W_]+', ' ', name).strip()


def reason(exc):
    # Never log downloader response bodies, request URLs, cookies or credentials.
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        hint = {401: 'check credentials', 403: 'check credentials and access restrictions',
                404: 'check the base URL and port'}.get(code, '')
        if code == 403 and 'api key incorrect' in exc.response.text.lower():
            hint = 'incorrect API key'
        phrase = HTTPStatus(code).phrase if code in HTTPStatus._value2member_map_ else ''
        return f'HTTP {code} {phrase} {hint}'.strip()
    if isinstance(exc, PermissionError):
        return 'authentication rejected or credentials missing'
    if isinstance(exc, (TimeoutError, httpx.TimeoutException)):
        return 'connection timed out'
    if isinstance(exc, httpx.ConnectError):
        return 'connection failed (check DNS, port and TLS)'
    return type(exc).__name__


def snatch_time(value):
    # SickChill history has no UTC offset. Avoid guessing the server time zone.
    zone = os.getenv('SICKCHILL_TIMEZONE', '')
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None:
            if not zone:
                return None
            dt = dt.replace(tzinfo=ZoneInfo(zone), fold=1)
        return dt.timestamp()
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def progress(client, total, left, paused, queued, eta):
    if total <= 0 or left <= 0 or left > total:
        return None
    status = 'paused' if paused else 'queued' if queued else 'downloading'
    result = dict(downloadClient=client, protocol='usenet' if client == 'SABnzbd' else 'torrent',
                  size=total, sizeleft=left, status=status,
                  progress=round(100 * (total - left) / total, 2))
    if status == 'downloading' and 0 < eta < 8640000:
        hours, rem = divmod(eta, 3600)
        result.update(timeleft=f'{hours:02}:{rem//60:02}:{rem%60:02}',
                      estimatedCompletionTime=(datetime.now(timezone.utc) + timedelta(seconds=eta)).isoformat())
    return result


def sab_slot(slot, paused):
    state = slot['status'].lower()
    if state not in ('downloading', 'queued', 'paused', 'grabbing', 'fetching'):
        return None
    eta = 0
    match = re.fullmatch(r'(\d+):(\d+):(\d+)', str(slot.get('timeleft')))
    if match:
        h, m, s = map(int, match.groups())
        eta = h*3600 + m*60 + s
    return progress('SABnzbd', round(float(slot['mb'])*1048576),
                    round(float(slot['mbleft'])*1048576), paused or state == 'paused',
                    state != 'downloading', eta)


def torrent(item):
    state = item['state']
    if state not in ('downloading', 'forcedDL', 'stalledDL', 'queuedDL', 'stoppedDL', 'pausedDL'):
        return None
    return progress('qBittorrent', int(item['size']), int(item['amount_left']),
                    state in ('stoppedDL', 'pausedDL'), state in ('queuedDL', 'stalledDL'),
                    int(item.get('eta') or 0))


class Downloader:
    def __init__(self, prefix):
        self.prefix = prefix
        self.url = os.getenv(prefix+'_URL', '').rstrip('/')
        self.category = os.getenv(prefix+'_CATEGORY', '')
        self.verify = enabled(prefix+'_VERIFY_SSL', 'true')
        self.http = None
        self.until = 0
        self.items = []
        self.online = False
        self.failed = {}
        self.present = set()
        self.protected = set()
        self.completed = {}
        self.recovery_ready = False

    async def history(self):
        limit = max(1, int(os.getenv('DOWNLOAD_HISTORY_CHECK_LIMIT', '250')))
        response = await self.http.get(self.url+'/api', params=dict(
            mode='history', output='json', apikey=os.environ['SABNZBD_API_KEY'], limit=limit))
        rows = response.raise_for_status().json()['history']['slots']
        latest = {}
        for row in rows:
            if row.get('status') != 'Failed':
                for field in ('name', 'nzb_name'):
                    alias = normalize(row.get(field) or '')
                    if alias:
                        self.completed[alias] = max(int(row.get('completed') or 0), self.completed.get(alias, 0))
            if self.category and row.get('category', row.get('cat')) != self.category:
                continue
            stamp = int(row.get('completed') or 0)
            for field in ('name', 'nzb_name'):
                name = normalize(row.get(field) or '')
                if name and stamp and (name not in latest or stamp > latest[name][0]):
                    latest[name] = stamp, row.get('status') == 'Failed'
        return {name: stamp for name, (stamp, failed) in latest.items() if failed}

    async def fetch(self):
        if not self.url or httpx.URL(self.url).userinfo:
            raise ValueError('Invalid downloader URL')
        if self.http is None:
            self.http = httpx.AsyncClient(verify=self.verify, timeout=5, trust_env=False)
        sab = self.prefix == 'SABNZBD'
        if sab:
            key = os.getenv('SABNZBD_API_KEY')
            if not key:
                raise PermissionError()
            response = await self.http.get(self.url+'/api', params=dict(
                mode='queue', output='json', apikey=key, limit=1000))
            payload = response.raise_for_status().json()
            if 'queue' not in payload and 'api key' in str(payload.get('error')).lower():
                raise PermissionError()
            queue = payload['queue']
            rows = queue['slots']
            if len(rows) >= 1000 or int(queue.get('noofslots') or 0) > len(rows):
                self.recovery_ready = False
        else:
            base = self.url+'/api/v2/'
            headers = {'Referer': self.url+'/'}
            user = os.getenv('QBITTORRENT_USERNAME', '')
            password = os.getenv('QBITTORRENT_PASSWORD', '')
            if not self.http.cookies and (user or password):
                login = await self.http.post(base+'auth/login', headers=headers,
                                             data=dict(username=user, password=password))
                if login.raise_for_status().text.strip() != 'Ok.':
                    raise PermissionError()
            response = await self.http.get(base+'torrents/info', headers=headers,
                                           params={})
            if response.status_code in (401, 403):
                self.http.cookies.clear()
            rows = response.raise_for_status().json()
        if not isinstance(rows, list):
            raise ValueError('Unexpected downloader response')
        items = []
        for row in rows:
            try:
                # Never recover over a queued, paused, seeding or errored torrent.
                guard = normalize(row['filename' if sab else 'name'])
                if not guard:
                    self.recovery_ready = False
                self.protected.add(guard)
                if self.category and row.get('cat' if sab else 'category') != self.category:
                    continue
                name = normalize(row['filename' if sab else 'name'])
                if not name:
                    continue
                if not sab and row.get('state') in ('error', 'missingFiles'):
                    if enabled('CHECK_FAILED_DOWNLOADS', 'true'):
                        self.failed[name] = time.time()
                    continue
                if sab or row.get('amount_left', 0):
                    self.present.add(name)
                data = sab_slot(row, queue.get('paused') is True) if sab else torrent(row)
                if data and name:
                    items.append((name, data))
            except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
                self.recovery_ready = False
                continue
        return items

    async def read(self):
        if time.monotonic() >= self.until:
            self.recovery_ready = True
            self.completed = {}
            self.protected = set()
            self.failed = {}
            self.present = set()
            timeout = float(os.getenv('DOWNLOAD_CLIENT_TIMEOUT', '5'))
            deadline = time.monotonic() + timeout
            try:
                self.items = await asyncio.wait_for(self.fetch(), timeout)
                self.online = True
            except Exception as exc:
                log.warning('%s unavailable (%s), using SickChill status', self.prefix, reason(exc))
                self.items = []
                self.online = False
            if self.online and self.prefix == 'SABNZBD' and enabled('CHECK_FAILED_DOWNLOADS', 'true'):
                try:
                    self.failed = await asyncio.wait_for(self.history(), deadline - time.monotonic())
                except Exception as exc:
                    self.recovery_ready = False
                    log.warning('SABnzbd history unavailable (%s), keeping live queue', reason(exc))
            self.until = time.monotonic() + int(os.getenv('DOWNLOAD_CLIENT_CACHE_SECONDS', '15'))
        return self.items


class Queue:
    def __init__(self):
        self.active = enabled('ENABLE_DOWNLOAD_SYNC', 'true')
        self.clients = [Downloader(p) for p in ('SABNZBD', 'QBITTORRENT')
                        if self.active and enabled(p+'_ENABLED')]
        self.until = 0
        self.entries = []
        self.lock = asyncio.Lock()
        self.task = None
        self.summary = None
        self.first_seen = {}

    async def startup(self):
        if enabled('CHECK_DOWNLOADERS_ON_STARTUP', 'true'):
            await asyncio.gather(*(client.read() for client in self.clients))
            for client in self.clients:
                if client.online:
                    log.info('%s connected', client.prefix)

    async def close(self):
        if self.task and not self.task.done():
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
        for client in self.clients:
            if client.http:
                await client.http.aclose()

    async def reconcile(self, sc, flatten, convert):
        history = await sc('history', limit=max(1, int(os.getenv('DOWNLOAD_HISTORY_LIMIT', '250'))))
        latest = {}
        for row in history:
            try:
                key = (int(row.get('tvdbid') or row['indexerid']), int(row['season']), int(row['episode']))
                rank = (row['date'], not row['status'].lower().startswith('snatched'))
                if key not in latest or rank > latest[key][0]:
                    latest[key] = rank, row
            except (KeyError, ValueError, TypeError, AttributeError):
                continue
        candidates = defaultdict(dict)
        for (show, season, ep), (rank, row) in latest.items():
            if not rank[1]:
                candidates[show][season, ep] = row
        gate = asyncio.Semaphore(4)

        async def check(show, episodes):
            async with gate:
                try:
                    data = await sc('show.seasons', tvdbid=show)
                    result = []
                    for (s, e), row in episodes.items():
                        info = data.get(str(s), {}).get(str(e), {})
                        if not str(info.get('status', '')).lower().startswith('snatched'):
                            continue
                        episode = flatten(show, {str(s): {str(e): info}})[0]
                        eid = episode['id']
                        result.append(dict(_date=row.get('date'), id=eid, episodeId=eid, seriesId=show, episode=episode,
                                           series=convert(show, row), seasonNumber=s,
                                           title=row.get('resource') or '', downloadId=f'SC-{eid}',
                                           status='queued', trackedDownloadStatus='ok',
                                           trackedDownloadState='downloading', statusMessages=[],
                                           downloadClient='SickChill', protocol='unknown',
                                           size=None, sizeleft=None, timeleft=None, estimatedCompletionTime=None))
                    return result
                except Exception as exc:
                    log.warning('Queue verification failed tvdb=%s (%s)', show, type(exc).__name__)
                    return []
        groups = await asyncio.gather(*(check(k, v) for k, v in candidates.items()))
        return [entry for group in groups for entry in group]

    async def refresh(self, sc, flatten, convert):
        try:
            self.entries = await self.reconcile(sc, flatten, convert)
            ttl = int(os.getenv('DOWNLOAD_SYNC_CACHE_SECONDS', '60'))
        except Exception as exc:
            log.warning('History unavailable (%s)', type(exc).__name__)
            self.entries, ttl = [], 15
        self.until = time.monotonic() + ttl

    async def records(self, sc, flatten, convert):
        if not self.active:
            return []
        async with self.lock:
            if time.monotonic() >= self.until:
                if not self.task or self.task.done():
                    self.task = asyncio.create_task(self.refresh(sc, flatten, convert))
                await asyncio.wait([self.task], timeout=2)
            matches = defaultdict(list)
            if self.entries:
                for group in await asyncio.gather(*(c.read() for c in self.clients)):
                    for name, item in group:
                        matches[name].append(item)
            return self.filter_records(matches)

    def filter_records(self, matches):
        rows, seen = [], {}
        now = time.time()
        grace = max(0, float(os.getenv('SNATCHED_GRACE_PERIOD_MINUTES', '15'))) * 60
        healthy = bool(self.clients) and all(c.online for c in self.clients)
        active = failed = stale = 0
        for entry in self.entries:
            row = entry.copy()
            stamp = row.pop('_date')
            name = normalize(row['title'])
            key = (row['episodeId'], name, stamp)
            seen[key] = self.first_seen.get(key, now)
            when = snatch_time(stamp)
            found = matches[name]
            if found or any(name in client.present for client in self.clients):
                active += 1
                if len(found) == 1:
                    row.update(found[0])
            elif healthy:
                # A later retry under the same name supersedes an older failure.
                failure = max((c.failed.get(name, 0) for c in self.clients), default=0)
                if failure and (when is None or failure >= when):
                    failed += 1
                    if enabled('HIDE_FAILED_DOWNLOADS', 'true'):
                        continue
                elif now - (when if when is not None else seen[key]) >= grace:
                    stale += 1
                    if enabled('HIDE_STALE_SNATCHED', 'true'):
                        continue
            rows.append(row)
        self.first_seen = seen
        summary = (len(self.entries), active, failed, stale, len(rows))
        if summary != self.summary and enabled('DOWNLOAD_SYNC_LOG_CHANGES', 'true'):
            log.info('Download sync: %d snatched, %d active, %d failed, %d stale, %d returned', *summary)
        self.summary = summary
        return rows
