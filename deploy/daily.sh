#!/bin/sh
set -eu
DATA_DIR=${DATA_DIR:-/srv/aurral-data}
LAB=${LAB:-/srv/similarity-lab}
REPO=${REPO:-/opt/aurral-data}
PY=${PY:-/opt/aurral-data-venv/bin/python}
LB=https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental
export PYTHONFAULTHANDLER=1 DATA_DIR WORK=${WORK:-/var/lib/aurral-data}
set -a
[ -f "$DATA_DIR/.origin" ] && . "$DATA_DIR/.origin"
[ -f "$DATA_DIR/.gotify" ] && . "$DATA_DIR/.gotify"
set +a
cd "$DATA_DIR"
mkdir -p "$WORK" state exports lb-incr

START_TS=$(date -u +%s)
STEP="init"
on_exit() {
  rc=$?
  trap - EXIT
  [ "${DRY_RUN:-0}" != "1" ] || exit "$rc"
  if [ "$rc" -eq 0 ]; then
    "$PY" "$REPO/aurral_data/build.py" status ok "$START_TS"
  else
    "$PY" "$REPO/aurral_data/build.py" status error "$START_TS" "Step '$STEP' exited with code $rc" || true
  fi
  exit "$rc"
}
trap on_exit EXIT

prepare_build() {
  STEP="listenbrainz"
  listing=$(curl -fsS -A aurral-data "$LB/")
  dumps=$(printf '%s\n' "$listing" | grep -oE 'listenbrainz-dump-[0-9]+-[0-9]+-[0-9]+-incremental' | sort -u)
  [ -n "$dumps" ] || { echo 'No ListenBrainz incrementals found' >&2; exit 1; }
  for dump in $dumps; do
    [ -e "lb-incr/$dump.done" ] && continue
    tar="lb-incr/$(echo "$dump" | sed 's/listenbrainz-dump/listenbrainz-spark-dump/').tar"
    if [ ! -e "$tar" ]; then
      curl -fsS -A aurral-data -o "$tar.part" "$LB/$dump/$(basename "$tar")"
      mv "$tar.part" "$tar"
    fi
    "$PY" "$REPO/aurral_data/listenbrainz/reduce_tracks.py" "$DATA_DIR/lb" "$tar"
    "$PY" "$REPO/aurral_data/listenbrainz/reduce_artists.py" "$LAB/reduced" "$tar"
    rm -f "$tar"
    touch "lb-incr/$dump.done"
  done

  STEP="export"
  since=$(cat state/watermark)
  watermark=$("$PY" "$REPO/aurral_data/export.py" watermark)
  "$PY" "$REPO/aurral_data/export.py" artist since "$since" > exports/artists.jsonl
  "$PY" "$REPO/aurral_data/export.py" album since "$since" > exports/albums.jsonl
  "$PY" "$REPO/aurral_data/export.py" label since "$since" > exports/labels.jsonl
  STEP="ingest"
  "$PY" "$REPO/aurral_data/build.py" ingest exports/artists.jsonl exports/albums.jsonl exports/labels.jsonl
  STEP="wikidata_images"
  "$PY" "$REPO/aurral_data/wikidata_images.py"
  month=$(date -u +%Y-%m)
  month_num=$(date -u +%m | sed 's/^0//')
  quarter="$(date -u +%Y)-Q$(( (month_num - 1) / 3 + 1 ))"
  similar_ran=0
  if [ "$(cat state/similar-quarter 2>/dev/null)" != "$quarter" ]; then
    STEP="similarity"
    sh "$REPO/deploy/monthly.sh"
    similar_ran=1
  fi
  if [ "$(cat state/stats-month 2>/dev/null)" != "$month" ] || [ "$similar_ran" -eq 1 ]; then
    STEP="stats"
    "$PY" "$REPO/aurral_data/build.py" stats "$LAB"
    touch state/stats-publish-pending
    echo "$month" > state/stats-month
    if [ "$similar_ran" -eq 1 ]; then
      echo "$quarter" > state/similar-quarter
    fi
  fi
  STEP="catalog_artwork"
  "$PY" "$REPO/aurral_data/catalog_artwork.py" --limit "${ARTWORK_LOOKUP_LIMIT:-10000}" --max-seconds "${ARTWORK_LOOKUP_SECONDS:-1800}"
}

if [ "${DRY_RUN:-0}" != "1" ]; then
  if [ -z "${ORIGIN_SSH:-}${ORIGIN_LOCAL_DIR:-}" ]; then
    echo "Configure ORIGIN_SSH or ORIGIN_LOCAL_DIR before publishing" >&2
    exit 1
  fi
  prepare_build
fi
if [ -e state/stats-publish-pending ]; then
  export UPLOAD_LIMIT=${UPLOAD_LIMIT:-750000}
  export SEARCH_LIMIT=${SEARCH_LIMIT:-2500000}
fi
STEP="artists"
UPLOAD_LIMIT=${ARTIST_UPLOAD_LIMIT:-${UPLOAD_LIMIT:-250000}} "$PY" "$REPO/aurral_data/build.py" artists
STEP="genres"
"$PY" "$REPO/aurral_data/build.py" genres
STEP="fresh"
"$PY" "$REPO/aurral_data/build.py" fresh
STEP="pool_stats"
"$PY" "$REPO/aurral_data/build.py" pool-stats
STEP="albums"
"$PY" "$REPO/aurral_data/build.py" albums
STEP="search_sync"
"$PY" "$REPO/aurral_data/search_sync.py" sync all
STEP="ids"
"$PY" "$REPO/aurral_data/ids.py" sync
[ "${DRY_RUN:-0}" != "1" ] || exit 0

STEP="backup"
"$PY" "$REPO/aurral_data/build.py" backup
echo "$watermark" > state/watermark.next
mv state/watermark.next state/watermark
rm -f state/stats-publish-pending

if [ -n "${TICKETMASTER_API_KEY:-}" ]; then
  STEP="shows"
  "$PY" "$REPO/aurral_data/shows.py" || echo "Keeping the previous concert snapshot" >&2
fi
