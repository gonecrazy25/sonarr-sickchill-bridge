"""Read-only downloader adapters and SickChill queue reconciliation."""
import asyncio
import logging
import os
import re
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import httpx

log = logging.getLogger('sonarr-sickchill-bridge')


def enabled(key, default='false'):
    return os.getenv(key, default).lower().strip() in ('1', 'true', 'on', 'yes')


def normalize(name):
    name = re.sub(r'\.(nzb|torrent|mkv|mp4|avi)$', '', name.casefold())
    return re.sub(r'[\W_]+', ' ', name).strip()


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

    async def fetch(self):
        if not self.url or httpx.URL(self.url).userinfo:
            raise ValueError('Invalid downloader URL')
        if self.http is None:
            self.http = httpx.AsyncClient(verify=self.verify, timeout=5, trust_env=False)
        sab = self.prefix == 'SABNZBD'
        if sab:
            key = os.environ['SABNZBD_API_KEY']
            if not key:
                raise ValueError('Missing API key')
            response = await self.http.get(self.url+'/api', params=dict(
                mode='queue', output='json', apikey=key, limit=1000))
            queue = response.raise_for_status().json()['queue']
            rows = queue['slots']
        else:
            base = self.url+'/api/v2/'
            headers = {'Referer': self.url+'/'}
            user = os.getenv('QBITTORRENT_USERNAME', '')
            password = os.getenv('QBITTORRENT_PASSWORD', '')
            if not self.http.cookies and (user or password):
                login = await self.http.post(base+'auth/login', headers=headers,
                                             data=dict(username=user, password=password))
                if login.raise_for_status().text.strip() != 'Ok.':
                    raise ValueError('Login failed')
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
                if self.category and row.get('cat' if sab else 'category') != self.category:
                    continue
                data = sab_slot(row, queue.get('paused') is True) if sab else torrent(row)
                name = normalize(row['filename' if sab else 'name'])
                if data and name:
                    items.append((name, data))
            except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
                continue
        return items

    async def read(self):
        if time.monotonic() >= self.until:
            try:
                self.items = await asyncio.wait_for(self.fetch(), float(os.getenv('DOWNLOAD_CLIENT_TIMEOUT', '5')))
            except Exception as exc:
                log.warning('%s unavailable (%s), using SickChill status', self.prefix, type(exc).__name__)
                self.items = []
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
                        result.append(dict(id=eid, episodeId=eid, seriesId=show, episode=episode,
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
            rows = []
            for entry in self.entries:
                found = matches[normalize(entry['title'])]
                rows.append({**entry, **found[0]} if len(found) == 1 else entry.copy())
            return rows
