# Sonarr–SickChill Bridge

A Sonarr-compatible API subset for connecting Seerr to SickChill API v5 with TheTVDB. Supports library scans, season requests, archived episodes, year-numbered seasons and optional download progress.

## Docker and Portainer

Use [compose.yaml](compose.yaml) as a stack template on a private network. Set SICKCHILL_URL to the base URL reachable from the container. Set SICKCHILL_API_KEY and a separate random SONARR_API_KEY using Portainer variables or a local .env file. Keep credentials out of Git. The example hostnames require shared Docker networking. Change DEFAULT_ROOT to a valid SickChill root.

Configure Seerr's Sonarr service with the bridge host, port 8989 and SONARR_API_KEY. Test connectivity and run a scan. DRY_RUN defaults to true. Set it to false and redeploy to allow requests. New shows start with missing episodes skipped, requested seasons become wanted and future episodes default to wanted. Archived episodes count as downloaded by default. Deletions default to disabled.

Enable SABNZBD_ENABLED and QBITTORRENT_ENABLED independently. Set each base URL without an API suffix, plus SABNZBD_API_KEY or QBITTORRENT_USERNAME and QBITTORRENT_PASSWORD. Leave categories blank or supply exact category names.

## Switch an existing local build to published images

Keep the stack name, network, environment and /config volume. Replace the build directive with the following image line.

    image: ghcr.io/gonecrazy25/sonarr-sickchill-bridge:latest

In Portainer, update the stack with image re-pulling enabled. Alternatively run these commands in the Compose directory.

    docker compose pull
    docker compose up -d

Check /health for the running version. The image runs as UID/GID 10001 and needs write access to /config.

## Publishing

GitHub Actions builds a Linux amd64 image and runs mock tests and a startup check. Pull requests only test. Successful pushes to main and manual runs on main publish latest, vVERSION and sha-FULLCOMMIT to GHCR. Bump BRIDGE_VERSION in app.py for releases. Rebuilding a version can move its tag. Use the published digest for an exact rollback. After the first publication the package owner should make the package public for anonymous pulls. Deployment remains manual.

Build locally with docker build -t bridge:local . and run the five test scripts individually in an isolated Python environment with requirements.txt installed. They use mock APIs.

## Verify a download

Run this on the Docker host during a real episode download. It prints no keys or release names.

```sh
docker exec -i sonarr-sickchill-bridge python - <<'PY'
import os, httpx
r = httpx.get('http://localhost:8989/api/v3/queue', params={'includeEpisode':'true','pageSize':250},
              headers={'X-Api-Key':os.environ['SONARR_API_KEY']}, timeout=10)
r.raise_for_status()
print('Total', r.json()['totalRecords'])
for item in r.json()['records']:
    ep = item['episode']
    print(item['seriesId'], ep['seasonNumber'], ep['episodeNumber'], item['downloadClient'],
          item['status'], item.get('progress','unknown'), item['size'], item['sizeleft'])
PY
```

Repeat after 15 seconds to compare byte counts, then after a SickChill refresh once imported. Seerr controls which fields appear. Unknown sizes are null. The bridge exposes Sonarr size and sizeleft in bytes plus progress from 0 to 100 when available.

## Limits and controls

- ENABLE_DOWNLOAD_SYNC defaults to true. False returns the old empty queue and skips all history and downloader checks. SABNZBD_ENABLED and QBITTORRENT_ENABLED each default to false. Disabled clients make no calls. Only login, queue and history reads are performed on download clients.
- Every 60 seconds on demand the bridge checks up to 250 combined history events, keeps the newest event per episode and verifies remaining Snatched candidates with show.seasons. Adjust DOWNLOAD_HISTORY_LIMIT or DOWNLOAD_SYNC_CACHE_SECONDS as needed. Older entries outside the window can be missed. Slow refreshes continue in the background after two seconds. Retry on the next poll. Confirmed imports can remain visible until refresh.
- Progress is cached for DOWNLOAD_CLIENT_CACHE_SECONDS (15). DOWNLOAD_CLIENT_TIMEOUT (5 seconds) applies per client in parallel. Keep this below Seerr's timeout with room for the two-second history wait. SABnzbd reads up to 1000 slots. qBittorrent excludes uploading and completed items. Ambiguous matches have unknown progress. See the failure and stale queue settings below. Category restrictions apply to queue and history matching.
- Release matching ignores punctuation, case and common extensions. If several current Snatched episodes share a pack resource, each shows the same whole-pack progress. The bridge never invents episode coverage. No download percentage is inferred from history alone.

## Failed downloads and startup checks (v0.7.1)

These settings affect display in Seerr only. The bridge never retries failed downloads during sync or edits SickChill or downloader records. SickChill can run a replacement search when its own failed download handling is enabled and it processes a failure. A failed entry in SABnzbd history alone does not initiate that search.

| Variable | Default | Behavior |
|---|---|---|
| CHECK_DOWNLOADERS_ON_STARTUP | true | Check enabled clients in parallel when download sync is on. A failed check logs a warning and the bridge stays up. |
| CHECK_FAILED_DOWNLOADS | true | Check SABnzbd history and qBittorrent error and missingFiles states. |
| DOWNLOAD_HISTORY_CHECK_LIMIT | 250 | Recent SABnzbd history records to examine, separate from SickChill DOWNLOAD_HISTORY_LIMIT. |
| HIDE_FAILED_DOWNLOADS | true | Exclude confirmed failed release matches from the queue. |
| HIDE_STALE_SNATCHED | true | Exclude unmatched snatches after the grace period when all enabled queues are reachable. |
| SNATCHED_GRACE_PERIOD_MINUTES | 15 | Minutes before an unmatched snatch becomes stale. Zero hides it immediately. |
| SICKCHILL_TIMEZONE | empty | Set to the IANA zone used for SickChill history, e.g. UTC or America/Denver. Without a known zone, naive dates use the first bridge observation for grace and failed releases match by name only. Restarting resets first observation. |
| DOWNLOAD_SYNC_LOG_CHANGES | true | Log summary counts when they change. |
| REQUEST_TIMEOUT | 30 | SickChill HTTP timeout in seconds. |
| JOB_STORE | /config/pending_jobs.json | Persistent season jobs file. |

An active queue match takes priority over a previous failure. A new release name is independent of an old failure. Configure the time zone to distinguish retries of the same name. When no clients are enabled or any client queue is unavailable, keep unmatched SickChill entries. History errors alone do not disable live progress. Stale is an inference, not proof of failure. Enable all relevant downloaders and check category filters. Disable HIDE_STALE_SNATCHED if another client handles some downloads. Disable both HIDE settings to retain the earlier queue behavior.

## Optional failed-release recovery (v0.7.2)

Off by default. This worker runs at startup and on a timer independently of Seerr and queue filtering. It examines all shows in the configured SickChill history window (DOWNLOAD_HISTORY_LIMIT, default 250 combined events). It cannot recover snatches outside that window. Use one bridge instance per store. Enable Use Failed Downloads in SickChill before snatching releases. Configure the actual SickChill history time zone in SICKCHILL_TIMEZONE and enable every downloader used for these shows. CHECK_FAILED_DOWNLOADS must be true.

| Setting | Default | Behavior |
|---|---|---|
| ENABLE_FAILED_DOWNLOAD_NOTIFY | false | Report matching failed SABnzbd releases after the delay. |
| ENABLE_STALE_DOWNLOAD_RECOVERY | false | Also treat missing, old Snatched releases as failed. This is an inference. |
| DOWNLOAD_RECOVERY_DRY_RUN | true | Preview only. Also enforced by DRY_RUN=true or ALLOW_EPISODE_CHANGES=false. |
| DOWNLOAD_RECOVERY_INTERVAL_MINUTES | 15 | Wait between scans. |
| STALE_DOWNLOAD_AGE_HOURS | 24 | Minimum age since the snatch for missing releases. Independent of queue display grace. |
| FAILED_DOWNLOAD_RETRY_DELAY_MINUTES | 30 | Minimum wait after a failure and between notifications per episode. |
| DOWNLOAD_RECOVERY_MAX_RETRIES | 25 | Maximum distinct release notifications per episode in the rolling window. |
| DOWNLOAD_RECOVERY_RETRY_WINDOW_DAYS | 7 | Rolling whole days of 24 hours each. Values below 1 pause recovery. |
| DOWNLOAD_RECOVERY_RESET_ON_SUCCESS | true | Start a fresh per-episode budget when SickChill history shows a later Downloaded event. |
| DOWNLOAD_RECOVERY_MAX_PER_CYCLE | 5 | Limit per scan, including preview. |
| DOWNLOAD_RECOVERY_STORE | /config/download_recovery.json | Persistent notification reservations. Keep separate from JOB_STORE. |

Start with preview enabled. Look for Recovery DRY RUN in the logs and verify TVDB IDs, season and episode numbers. Preview does not consume retries. Only disable preview after reviewing the selections. If an unconfigured downloader, deleted history or a renamed job makes stale detection unreliable, leave stale recovery off.

Recovery requires all enabled downloaders and SAB history to respond. It skips paused shows, specials, packs, nonstandard or ambiguous names, changed releases, episodes with files, active jobs and matching later completions. qBittorrent jobs including errored torrents block recovery while present. Only standard single-episode releases with matching show name and SxxEyy are eligible. Missing downloads cannot be proven failed.

Live recovery submits SickChill postprocess with failed=1, the release name and a unique nonexistent directory. No real download directory is passed. SickChill 2026.12.12 parses the release, uses its own snatch database for failure tracking and queues the replacement search. An accepted request does not guarantee the parser found the right release, that the failure was recorded or that a replacement exists. Verify SickChill logs. No direct Wanted changes, global searches or downloader writes are performed. All clients must be healthy and the search is controlled by SickChill, so there are no switches to bypass these checks or force a second search.

The worker reserves an episode and normalized release hash before sending. Timeouts and failed calls retain the reservation because the request might already have been accepted. Inspect SickChill before manually retrying. Keep the persistent volume through upgrades.

### Retry limits in v0.7.3

The existing store is read directly. Each notification stops counting exactly after the configured number of days. Success resets are based on SickChill Downloaded events seen within DOWNLOAD_HISTORY_LIMIT, including when a newer upgrade is already Snatched. Live scans persist the reset timestamp. Dry runs only simulate it. The same release stays blocked across window changes and successful imports. The cooldown still applies. Existing explicit limits in Portainer take precedence over defaults.

The queue hides missing downloads after SNATCHED_GRACE_PERIOD_MINUTES (15 minutes by default). Recovery uses STALE_DOWNLOAD_AGE_HOURS (24 hours) and FAILED_DOWNLOAD_RETRY_DELAY_MINUTES (30 minutes). Scan logs count skip reasons among latest Snatched history events. For example, stale_age means a missing entry is too recent for recovery, failure_delay means the failure is too recent and release_mismatch means the single-episode name check failed. These counts can differ from the live queue, which verifies current status before display.
