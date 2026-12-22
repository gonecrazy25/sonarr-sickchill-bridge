"""Opt-in SickChill failed-release notifications. Never write to downloaders."""
import asyncio
from collections import Counter
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import tempfile
import time
from uuid import uuid4

from downloads import Downloader, enabled, normalize, reason, snatch_time

log = logging.getLogger('sonarr-sickchill-bridge')
TOKEN = re.compile(r'\bs(\d{1,4})e(\d{1,3})\b', re.I)


def episode_key(row):
    return int(row.get('tvdbid') or row['indexerid']), int(row['season']), int(row['episode'])


def identity(key):
    return f'{key[0]}:S{key[1]:02}E{key[2]:02}'


def record_successes(state, rows, now):
    """Keep the latest observed download per tracked episode across history rotation."""
    changed = False
    for row in rows:
        if row['status'].casefold() != 'downloaded':
            continue
        ident = identity(episode_key(row))
        if not state.get(ident):
            continue
        stamp = snatch_time(row['date'])
        if stamp and stamp <= now and stamp > state.get('_success', {}).get(ident, 0):
            state.setdefault('_success', {})[ident] = stamp
            changed = True
    return changed


def retry_block(state, ident, token, now, days, maximum, delay):
    attempts = state.get(ident, {})
    # Keep duplicate protection even when the budget replenishes.
    if token in attempts:
        return 'already_reported'
    cutoff = now - days * 86400
    if enabled('DOWNLOAD_RECOVERY_RESET_ON_SUCCESS', 'true'):
        cutoff = max(cutoff, state.get('_success', {}).get(ident, 0))
    if sum(t > cutoff for t in attempts.values()) >= maximum:
        return 'retry_limit'
    if now - max(attempts.values(), default=0) < delay:
        return 'cooldown'
    return None


def latest_events(rows):
    latest = {}
    for row in rows:
        key = episode_key(row)
        previous = latest.get(key)
        if previous is None or row['date'] > previous['date']:
            latest[key] = row
        elif row['date'] == previous['date'] and row != previous:
            latest[key] = dict(row, status='ambiguous')
    return latest


def single_release(key, row):
    if row['status'].casefold() != 'snatched' or key[1] <= 0 or key[2] <= 0:
        return False
    raw = row.get('resource', '')
    if not raw or len(raw) > 240 or re.search(r'[/\\|\x00-\x1f]', raw):
        return False
    name = normalize(raw)
    show = normalize(row.get('show_name') or '')
    tokens = list(TOKEN.finditer(name))
    if len(tokens) != 1 or not show:
        return False
    token = tokens[0]
    if name[:token.start()].strip() != show or tuple(map(int, token.groups())) != key[1:]:
        return False
    # Reject ranges and multi-episode releases, including S01E01-02.
    return not re.match(r' (?:e(?:p(?:isode)?)? ?)?\d{1,3}\b| (?:to|through|and) (?:e)?\d', name[token.end():])


def related(name, key, show):
    if not name.startswith(show + ' '):
        return False
    suffix = name[len(show):]
    season, episode = key[1:]
    # Also protect alternate versions, packs, and multi-episode jobs.
    if re.search(fr'\b0*{season}x0*{episode}\b', suffix):
        return True
    match = re.search(fr'\b(?:s|season )0*{season}(?:\b|e(\d+))', suffix)
    if not match:
        return False
    if not match[1] or int(match[1]) == episode:
        return True
    return bool(re.match(r'(?:e| (?:e|to |through )?)\d{1,3}\b', suffix[match.end():]))


class Recovery:
    def __init__(self, sc, dry_run):
        self.sc = sc
        self.confirmed = enabled('ENABLE_FAILED_DOWNLOAD_NOTIFY')
        self.stale = enabled('ENABLE_STALE_DOWNLOAD_RECOVERY')
        self.preview = dry_run or enabled('DOWNLOAD_RECOVERY_DRY_RUN', 'true')
        self.path = Path(os.getenv('DOWNLOAD_RECOVERY_STORE', '/config/download_recovery.json'))
        self.task = None
        self.clients = []

    def start(self):
        if not (self.confirmed or self.stale):
            return
        self.clients = [Downloader(p) for p in ('SABNZBD', 'QBITTORRENT') if enabled(p+'_ENABLED')]
        if not self.clients or snatch_time('2020-01-01 00:00:00') is None:
            log.warning('Recovery paused. Enable a downloader and set SICKCHILL_TIMEZONE.')
            return
        log.info('Recovery enabled confirmed=%s stale=%s dryRun=%s', self.confirmed, self.stale, self.preview)
        self.task = asyncio.create_task(self.run())

    async def close(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
        for client in self.clients:
            if client.http:
                await client.http.aclose()

    async def run(self):
        while True:
            try:
                await self.scan()
            except Exception as exc:
                log.warning('Recovery scan stopped (%s)', reason(exc))
            await asyncio.sleep(max(1, int(os.getenv('DOWNLOAD_RECOVERY_INTERVAL_MINUTES', '15'))) * 60)

    def save(self, state):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode='w', dir=self.path.parent, delete=False) as f:
            json.dump(state, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(f.name, self.path)

    async def history(self):
        return await self.sc('history', limit=int(os.getenv('DOWNLOAD_HISTORY_LIMIT','250')))

    async def refresh(self):
        for client in self.clients:
            client.until = 0
        await asyncio.gather(*(c.read() for c in self.clients))
        return bool(self.clients) and all(c.online and c.recovery_ready for c in self.clients)

    def classify(self, key, row, now):
        stamp = snatch_time(row['date'])
        if stamp is None or stamp > now:
            return 'invalid_time'
        name = normalize(row['resource'])
        show = normalize(row['show_name'])
        failure = 0
        for c in self.clients:
            if any(n == name or related(n, key, show) for n in c.protected):
                return 'client_present'
            if any(t >= stamp and (n == name or related(n, key, show)) for n,t in c.completed.items()):
                return 'completed'
            failure = max(failure, c.failed.get(name, 0))
        delay = max(0, int(os.getenv('FAILED_DOWNLOAD_RETRY_DELAY_MINUTES','30'))) * 60
        if failure >= stamp:
            if self.confirmed and now - failure >= delay:
                return 'failed'
            return 'failure_disabled' if not self.confirmed else 'failure_delay'
        if self.stale and now - stamp >= max(delay, int(os.getenv('STALE_DOWNLOAD_AGE_HOURS','24'))*3600):
            return 'stale'
        return 'stale_disabled' if not self.stale else 'stale_age'

    async def scan(self):
        if not enabled('CHECK_FAILED_DOWNLOADS', 'true'):
            log.warning('Recovery paused because CHECK_FAILED_DOWNLOADS is off')
            return
        if not await self.refresh():
            log.warning('Recovery paused because a downloader snapshot is incomplete')
            return
        state = json.loads(self.path.read_text()) if self.path.exists() else {}
        if not isinstance(state, dict):
            raise ValueError('Invalid recovery store')
        cap = max(0, int(os.getenv('DOWNLOAD_RECOVERY_MAX_PER_CYCLE','5')))
        maximum = max(0, int(os.getenv('DOWNLOAD_RECOVERY_MAX_RETRIES','25')))
        days = int(os.getenv('DOWNLOAD_RECOVERY_RETRY_WINDOW_DAYS', '7'))
        if days < 1:
            log.warning('Recovery paused. DOWNLOAD_RECOVERY_RETRY_WINDOW_DAYS must be positive')
            return
        delay = max(0, int(os.getenv('FAILED_DOWNLOAD_RETRY_DELAY_MINUTES','30'))) * 60
        history = await self.history()
        events = latest_events(history)
        if enabled('DOWNLOAD_RECOVERY_RESET_ON_SUCCESS', 'true'):
            if record_successes(state, history, time.time()) and not self.preview:
                self.save(state)
        skipped = Counter()
        shows = await self.sc('shows')
        sent = 0
        for key, row in sorted(events.items()):
            if not row['status'].casefold().startswith('snatched'):
                continue
            if sent >= cap:
                skipped['cycle_limit'] += 1
                continue
            tvdb, season, ep = key
            show = shows.get(str(tvdb))
            if not show or int(show.get('paused', 0)):
                skipped['paused_or_missing'] += 1
                continue
            if not single_release(key, row) or normalize(show['show_name']) != normalize(row['show_name']):
                skipped['release_mismatch'] += 1
                continue
            ident = identity(key)
            token = hashlib.sha256(normalize(row['resource']).encode()).hexdigest()
            block = retry_block(state, ident, token, time.time(), days, maximum, delay)
            if block:
                skipped[block] += 1
                continue
            kind = self.classify(key, row, time.time())
            if kind not in ('failed', 'stale'):
                skipped[kind] += 1
                continue
            if not self.preview:
                if not await self.refresh():
                    break
                if self.classify(key, row, time.time()) != kind or latest_events(await self.history()).get(key) != row:
                    skipped['changed'] += 1
                    continue
            data = await self.sc('show.seasons', tvdbid=tvdb)
            info = data.get(str(season), {}).get(str(ep), {})
            if (str(info.get('status')).lower() != 'snatched' or info.get('location')
                    or int(info.get('file_size') or 0) or
                    (info.get('release_name') and normalize(info['release_name']) != normalize(row['resource']))):
                skipped['episode_changed_or_file'] += 1
                continue
            sent += 1
            if self.preview:
                log.info('Recovery DRY RUN would report %s as failed (%s)', ident, kind)
                continue
            # Reserve before sending. A timeout may occur after SickChill accepts the job.
            state.setdefault(ident, {})[token] = time.time()
            self.save(state)
            try:
                # Never pass a real download directory to SickChill's delete-failed handler.
                await self.sc('postprocess', failed=1, delete=0, release_name=row['resource'],
                              path='/__bridge_missing__/'+uuid4().hex)
                log.info('SickChill accepted failure notification %s (%s)', ident, kind)
            except Exception as exc:
                log.warning('Unconfirmed notification %s (%s), reserved to avoid duplicates', ident, reason(exc))
                break
        log.info('Recovery scan finished dryRun=%s selected=%d maxRetries=%d windowDays=%d skipped=%s',
                 self.preview, sent, maximum, days,
                 ' '.join(f'{k}={v}' for k, v in sorted(skipped.items())) or 'none')
