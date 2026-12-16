<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/aurralbrainz-on-dark.svg" />
    <img src="assets/aurralbrainz-on-light.svg" width="800" alt="AurralBrainz" />
  </picture>
</p>

AurralBrainz is the metadata server behind [Aurral](https://github.com/lklynet/aurral). Every Aurral install reads artist pages, album details, record labels, similar artists, top tracks, genres, fresh releases, and catalog search from it at `data.aurral.org`. That's why Aurral works out of the box with no API keys and without every install hitting MusicBrainz.

It's built from open [MetaBrainz](https://metabrainz.org) data: [MusicBrainz](https://musicbrainz.org) for the catalog, [ListenBrainz](https://listenbrainz.org) for popularity and similar artists, and the [Cover Art Archive](https://coverartarchive.org) for covers. A daily build turns that data into SQLite databases (`docs.sqlite` plus FTS5 indexes for artists, albums, tracks, and labels) and streams incremental deltas over SSH to a lightweight Node origin (`origin/`) behind Cloudflare CDN.

This repo is the whole thing. You can read how every document and index gets built, or run your own copy and point Aurral at it.

## What it serves

The origin server in `origin/server.ts` serves dictionary-compressed JSON documents from `docs.sqlite` and FTS5 search/catalog queries from `artists.sqlite`, `albums.sqlite`, `tracks.sqlite`, and `labels.sqlite` (all opened read-only in WAL mode):

| Path | Contents |
|---|---|
| `v1/artist/<mbid>` | Profile, albums (bootleg-only albums left out), appears-on (100), top tracks (20), similar artists (30) with their genres, listeners |
| `v1/album/<mbid>` | Release group with every release and track, per-track artist credits and popular flags, album listeners, and record labels |
| `v1/label/<mbid>` | Record label profile, redirects, and paginated release catalog (`limit`, `offset`, `type`, `sort`) |
| `v1/genre/<slug>` | Top 200 artists in the genre by tag fit and listeners |
| `v1/genres` | Genre index |
| `v1/playlists` | Genres, related genres and the current editorial playlist directory, including each edition's artwork and version |
| `v1/playlists/<id>/<slot>` | Ordered 30-track edition with recording, artist and release group IDs. The slot is the first character of the directory version. Check the returned version before use. |
| `v1/playlist-artists/<prefix>` | Playlist IDs and versions for each featured artist, grouped by the first two hex digits of their MBID |
| `v1/playlist-pools/<slug>` | Ranked artists with up to eight canonical tracks each, including recording and release group IDs, artwork and first release year |
| `v1/fresh-releases` | Albums, EPs and singles first released in the last 90 days or the next 90, newest first |
| `v1/pool-stats` | Listener-weighted ListenBrainz pool baselines: artist popularity buckets & percentiles, genre shares, and release-decade shares |
| `v1/search?q=` | Unified search across artists, albums, tracks, and labels |
| `v1/search/artist`, `/album`, `/track`, `/label` | Per-kind FTS5 search (track and album search accept `artist=` to filter) |
| `v1/shows?artist=`, `v1/shows?lat=&lon=` | Tour dates by artist MBID or regional candidates by whole-degree coordinates. Clients filter by distance locally. |
| `v1/ids?keys=` | Up to 100 keys per request: `isrc:<code>` returns the recording, its best-known album, and its artist; `deezer-album:<id>` returns the album and artist; `deezer-artist:<id>` returns the artist |
| `_meta/status.json` | Latest pipeline run status, MusicBrainz watermark, and catalog counts (`no-store`) |

Merged MBIDs resolve via alias/redirect tables so old IDs keep working. Non-Latin artist, album, and track names prefer MusicBrainz's English/Latin aliases for display while preserving native-script aliases and indexing both scripts for cross-script search. Listener counts keep one significant figure and lists sort deterministically so unchanged docs produce identical bytes and keep caches warm.

## How it builds

1. **Mirror.** A MusicBrainz database-only mirror from [musicbrainz-docker](https://github.com/metabrainz/musicbrainz-docker), replicated daily.
2. **Export.** `aurral_data/export.py` reads artists, release groups, and labels from the mirror as JSON lines (`all`, `since <ISO time>`, or IDs on stdin). Incremental exports also compare album classifications and label memberships with the mirror to catch corrections and removed links that timestamps alone can miss.
3. **ListenBrainz.** `listenbrainz/reduce_artists.py` and `reduce_tracks.py` reduce one full dump, then each daily incremental, to per-user artist, recording, and release counts. The builder also keeps 28 days of local recording activity for the weekly listener comparison. Listener identifiers never go to the origin.
4. **Similar artists.** `similarity/mb_features.sql` exports MusicBrainz relationships, `top_users.py` keeps each user's top 1,000 artists, and `similarity/build.py` scores candidates with the LightGBM model in `similarity/model` and writes `similar.parquet`.
5. **Build & publish.** `aurral_data/build.py` maintains a DuckDB store (`build.duckdb`), ingests exports, enriches artist photos/covers (`wikidata_images.py`, `catalog_artwork.py`), and streams changed documents as gzipped SQLite deltas to the origin (`origin/apply.ts`).
6. **Search, labels, and IDs.** `search_sync.py seed` builds the initial SQLite indexes (`artists.sqlite`, `albums.sqlite`, `tracks.sqlite`, `labels.sqlite`) from the queries in `search_index.py` and records a digest of every row, `search_sync.py sync` compares the day's digests with those in DuckDB and pushes only the changed rows to the origin, and `ids.py` syncs the ISRC/Deezer lookup table inside `tracks.sqlite`.

The genre step publishes editions before publishing their directory. Three rotating slots let readers finish a previous edition while bounding origin storage. Weekly playlists turn over on Friday UTC, current hits daily and seasonal selections monthly. Past year-end editions stay in the archive. Publication state lives in the existing `published.db` backup. The Now and Rising charts wait for two full, consecutive weeks of activity and stop publishing if the data goes stale. Release playlists use first release dates and work without that history.

`deploy/daily.sh` runs at 05:00 UTC via `aurral-data-daily.timer` (after MusicBrainz replication). `deploy/update.sh` fast-forwards the checkout to `origin/main` first, then `daily.sh` reduces new ListenBrainz incrementals, exports what changed since the last replication watermark, rebuilds, pushes deltas to the origin, backs up state files, and updates `_meta/status.json`. The first run each month refreshes popularity, and the first run each quarter also rebuilds similar artists (`deploy/monthly.sh`).

## Run your own

You need a build host (Debian/Ubuntu with Docker and an SSD for the MusicBrainz mirror + DuckDB build store; DuckDB steps use 5–7 GB RAM via `DUCKDB_MEMORY` and 4 threads via `DUCKDB_THREADS`) and an origin host with fast local NVMe running the `origin/` Node 24 container behind a reverse proxy/CDN.

The build scripts expect these locations (override via environment variables):

| Variable | Default | Holds |
|---|---|---|
| `REPO` | `/opt/aurral-data` | This checkout |
| `PY` | `/opt/aurral-data-venv/bin/python` | Python 3.11+ with the dependencies in `pyproject.toml` |
| `DATA_DIR` | `/srv/aurral-data` | Exports, ListenBrainz counts, credentials, state backups |
| `WORK` | `/var/lib/aurral-data` | DuckDB store (`build.duckdb`) and publish state (`published.db`, `search-state.duckdb`, `ids.duckdb`, `zdict.bin`). Keep on an SSD |
| `LAB` | `/srv/similarity-lab` | Similar-artist inputs |
| `MUSICBRAINZ_DSN` | `postgresql://musicbrainz:musicbrainz@127.0.0.1:5432/musicbrainz_db` | The MusicBrainz mirror |

The steps below assume these are set:

```sh
export REPO=/opt/aurral-data PY=/opt/aurral-data-venv/bin/python DATA_DIR=/srv/aurral-data WORK=/var/lib/aurral-data LAB=/srv/similarity-lab
```

### 1. Install on the build host

```sh
apt install libgomp1 postgresql-client
git clone https://github.com/lklynet/aurralbrainz.git $REPO
python3 -m venv /opt/aurral-data-venv
$PY -m pip install asyncpg duckdb lightgbm numpy pandas
mkdir -p $DATA_DIR $WORK $LAB
```

LightGBM needs `libgomp1`, and the quarterly similar-artist export needs `psql`. Credentials live in `DATA_DIR` as shell files of `KEY=value` lines:

- `.origin` (required): `ORIGIN_SSH=ubuntu@<origin-host>`, `ORIGIN_SSH_KEY=/root/.ssh/id_ed25519_aurral_origin`, `ORIGIN_CONTAINER=aurral-data`
- `.gotify` (optional alerts): `GOTIFY_URL`, `GOTIFY_TOKEN`

### 2. Start the MusicBrainz mirror

```sh
git clone https://github.com/metabrainz/musicbrainz-docker.git /opt/musicbrainz-docker
cd /opt/musicbrainz-docker
cp $REPO/mirror/*.yml local/compose/
admin/configure with alt-db-only-mirror
admin/configure add local/compose/memory-settings.yml local/compose/expose-db.yml
docker compose build
docker compose run --rm musicbrainz createdb.sh -fetch
admin/set-replication-token
admin/configure add replication-token replication-cron
docker compose up -d
```

### 3. Seed the build store

Download the latest full ListenBrainz spark dump (`listenbrainz-spark-dump-*-full.tar`) from [data.metabrainz.org](https://data.metabrainz.org/pub/musicbrainz/listenbrainz/fullexport/). Reduce it, mark the incrementals it already covers as done, and build similar artists:

```sh
$PY $REPO/aurral_data/listenbrainz/reduce_tracks.py $DATA_DIR/lb <full-dump>.tar
$PY $REPO/aurral_data/listenbrainz/reduce_artists.py $LAB/reduced <full-dump>.tar
mkdir -p $DATA_DIR/lb-incr
for dump in $(curl -fsS -A aurral-data https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/ | grep -oE 'listenbrainz-dump-[0-9]+-[0-9]+-[0-9]+-incremental' | sort -u); do
  touch $DATA_DIR/lb-incr/$dump.done
done
sh $REPO/deploy/monthly.sh
```

Then export the whole catalog from the mirror and load it into DuckDB (takes hours):

```sh
sh $REPO/deploy/seed.sh
```

### 4. Start the origin server

Run `sh $REPO/deploy/seed_origin.sh` to build the initial SQLite databases in `$DATA_DIR/origin-seed` (`docs.sqlite`, `artists.sqlite`, `albums.sqlite`, `tracks.sqlite`, `labels.sqlite`). Copy them to your origin host's local NVMe data directory, and run `origin/Dockerfile` (Node 24, `DATA_DIR=/data`, `PORT=8081`) behind Caddy or another reverse proxy + CDN.

### 5. Enable daily sync

Optionally set `TICKETMASTER_API_KEY` in the build host's protected `$DATA_DIR/.origin` file to refresh shows from the Ticketmaster Discovery Feed daily. Only the builder needs the key. The origin keeps the last successful snapshot for up to three days if a refresh fails.

```sh
cp $REPO/deploy/aurral-data-daily.* /etc/systemd/system/
systemctl enable --now aurral-data-daily.timer
```

### 6. Point Aurral at it

In Aurral, open Settings, search for **Metadata**, and enter your hostname in **Base URL** (or set `METADATA_BASE_URL`). See [Metadata and search](https://docs.aurral.org/integrations/metadata/).

## Safeguards and monitoring

- **Bulk guards.** The daily job allows 250,000 artist documents and aliases because a portrait can appear in many similar-artist lists. Other document stages allow 100,000 each. Set `UPLOAD_LIMIT` to override all document limits or `ARTIST_UPLOAD_LIMIT` to override just the artist stage. Each search index checks `SEARCH_LIMIT` (100,000 entities including deletions). ID sync checks `IDS_LIMIT` (200,000 keys including deletions). The monthly stats refresh raises the document and search defaults to 750,000 and 2,500,000. An oversized stage exits with code 3 before sending its first batch. Earlier stages can already be published.
- **Preview and retry.** Run `DRY_RUN=1 sh $REPO/deploy/daily.sh` to preview pending changes from the current build store. This skips ingestion, artwork and stats refreshes, publication, backups, status updates and watermark changes. After reviewing the counts, raise the relevant limit for that run or use `ALLOW_BULK=1` to bypass all three guards.
- **State backups.** `published.db`, `search-state.duckdb`, `ids.duckdb`, and `zdict.bin` in `WORK` track what the origin already has. Each successful run copies them to `$DATA_DIR/state-backup/`.
- **Retries.** The systemd unit restarts a failed run up to three times, five minutes apart. A held bulk limit (exit 3) does not restart.
- **Staleness watchdog.** `deploy/watch.sh` reads `_meta/status.json` and alerts via Gotify when the last good run is more than 30 hours old. Run it on a different host than the build server with `STATUS_URL`, `GOTIFY_URL`, and `GOTIFY_TOKEN` in `/etc/aurral-data-watch.env` and `aurral-data-watch.timer` enabled.

## Credits

The MusicBrainz SQL comes from the Lidarr metadata server by way of [blampe/hearring-aid](https://github.com/blampe/hearring-aid) and [statichum/brainzmash-hearring-aid](https://github.com/statichum/brainzmash-hearring-aid). The data comes from [MusicBrainz](https://musicbrainz.org) and [ListenBrainz](https://listenbrainz.org) under their licenses. If AurralBrainz is useful to you, consider [supporting MetaBrainz](https://metabrainz.org/donate).

Optional concert listings come from the Ticketmaster Discovery Feed. Each listing links to the original event page.

GPL-3.0, like the code it grew from.
