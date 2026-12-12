#!/bin/sh
set -eu
DATA_DIR=${DATA_DIR:-/srv/aurral-data}
REPO=${REPO:-/opt/aurral-data}
PY=${PY:-/opt/aurral-data-venv/bin/python}
OUT_DIR=${1:-$DATA_DIR/origin-seed}
export PYTHONFAULTHANDLER=1 DATA_DIR WORK=${WORK:-/var/lib/aurral-data}
export ORIGIN_SEED_DB="$OUT_DIR/docs.sqlite"

mkdir -p "$OUT_DIR"
rm -f "$OUT_DIR/docs.sqlite" "$OUT_DIR/docs.sqlite-wal" "$OUT_DIR/docs.sqlite-shm"

START_TS=$(date -u +%s)
echo "Building origin seed in $OUT_DIR"

"$PY" "$REPO/aurral_data/build.py" artists
"$PY" "$REPO/aurral_data/build.py" genres
"$PY" "$REPO/aurral_data/build.py" fresh
"$PY" "$REPO/aurral_data/build.py" pool-stats
"$PY" "$REPO/aurral_data/build.py" albums
"$PY" "$REPO/aurral_data/build.py" status ok "$START_TS"

"$PY" -c "
import sqlite3, sys
db = sqlite3.connect(sys.argv[1])
db.execute('PRAGMA journal_mode=WAL')
db.execute('PRAGMA synchronous=NORMAL')
db.commit()
db.close()
" "$OUT_DIR/docs.sqlite"

"$PY" "$REPO/aurral_data/search_sync.py" seed "$OUT_DIR"
"$PY" "$REPO/aurral_data/ids.py" seed-sqlite "$OUT_DIR/tracks.sqlite"

ls -lh "$OUT_DIR"
echo "Origin seed complete in $OUT_DIR"
