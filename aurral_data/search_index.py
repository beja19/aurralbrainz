import json
import os
import re
import sqlite3
import sys
import time
import unicodedata
from pathlib import Path

import duckdb

from songs import songs

root = Path(os.environ.get("DATA_DIR", Path(__file__).resolve().parent))
work = Path(os.environ.get("WORK", root / "work"))
TRACK_MIN_LISTENERS = int(os.environ.get("TRACK_MIN_LISTENERS", "25"))
MAX_ALIASES = 20
MAX_GENRES = 8
NON_ALNUM_RE = re.compile(r"[^\w]+|_", re.UNICODE)
WORD_PUNCT_RE = re.compile(r"[^\w]|_", re.UNICODE)
LATIN_RE = re.compile(r"[A-Za-z\u00C0-\u024F\u1E00-\u1EFF]")
LATIN_RUN_RE = re.compile(r"[A-Za-z\u00C0-\u024F\u1E00-\u1EFF]+")
MAX_SEARCH_ALIASES = 6
MAX_FOLDED_LEN = 400


def log(message: str) -> None:
    print(time.strftime("%H:%M:%S"), message, flush=True)


def has_non_latin_letter(text: str) -> bool:
    return any(ch.isalpha() and not LATIN_RE.match(ch) for ch in text)


def cross_script_aliases(canonical: str, aliases: list[str] | None, limit: int = MAX_SEARCH_ALIASES) -> list[str]:
    cleaned = [a.strip() for a in (aliases or []) if isinstance(a, str) and a.strip()]
    if not cleaned:
        return []
    canonical_has_latin = bool(LATIN_RE.search(canonical or ""))
    if canonical_has_latin and not any(has_non_latin_letter(a) for a in cleaned):
        return []
    canonical_key = fold_key(canonical)
    opposite: list[str] = []
    same: list[str] = []
    seen: set[str] = set()
    for alias in cleaned:
        key = fold_key(alias)
        if not key or key == canonical_key or key in seen:
            continue
        seen.add(key)
        is_opposite = has_non_latin_letter(alias) if canonical_has_latin else bool(LATIN_RE.search(alias))
        (opposite if is_opposite else same).append(alias)
    return (opposite + same)[:limit]


def search_folded(
    primary_texts: tuple[str, ...],
    alias_groups: tuple[tuple[str, list[str] | None], ...],
) -> str:
    selected: list[str] = []
    for canonical, aliases in alias_groups:
        selected.extend(cross_script_aliases(canonical, aliases))
    base = folded_tokens(*primary_texts, *selected)
    parts: list[str] = [base] if base else []
    seen: set[str] = set(base.split()) if base else set()
    for alias in selected:
        low = alias.lower()
        if low not in seen:
            seen.add(low)
            parts.append(alias)
    return " ".join(parts)[:MAX_FOLDED_LEN]


def table_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    row = con.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = 'main' AND table_name = ?",
        [name],
    ).fetchone()
    return row is not None


def parse_json_aliases(raw) -> list[str]:
    if not raw:
        return []
    if isinstance(raw, list):
        return [a for a in raw if isinstance(a, str)]
    try:
        parsed = json.loads(raw)
        return [a for a in parsed if isinstance(a, str)] if isinstance(parsed, list) else []
    except ValueError:
        return []


def strip_diacritics(text: str) -> str:
    nfkc = unicodedata.normalize("NFKC", text).lower()
    return LATIN_RUN_RE.sub(
        lambda m: "".join(ch for ch in unicodedata.normalize("NFKD", m.group(0)) if unicodedata.category(ch) != "Mn"),
        nfkc,
    )


def fold_key(text: str) -> str:
    raw = (text or "").strip()
    if not raw:
        return ""
    folded = NON_ALNUM_RE.sub("", strip_diacritics(raw).replace("&", " and "))
    return folded or raw.lower()


def folded_tokens(*texts: str) -> str:
    extras: list[str] = []
    seen: set[str] = set()
    for text in texts:
        if not text:
            continue
        if any(ch.isspace() for ch in text) and has_non_latin_letter(text):
            joined = fold_key(text)
            if joined and joined not in seen:
                seen.add(joined)
                extras.append(joined)
        for token in text.split():
            if not WORD_PUNCT_RE.search(token):
                continue
            stripped = strip_diacritics(token)
            compact = NON_ALNUM_RE.sub("", stripped)
            if compact and compact not in seen:
                seen.add(compact)
                extras.append(compact)
            if "$" in stripped:
                dollar_s = NON_ALNUM_RE.sub("", stripped.replace("$", "s"))
                if dollar_s and dollar_s not in seen:
                    seen.add(dollar_s)
                    extras.append(dollar_s)
    return " ".join(extras)


def connect_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(work / "build.duckdb"), read_only=True)
    con.execute(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY', '6GB')}'")
    con.execute(f"SET threads={os.environ.get('DUCKDB_THREADS', '4')}")
    con.execute(f"SET temp_directory='{work / 'tmp'}'")
    con.execute("SET preserve_insertion_order=false")
    return con


def init_sqlite(path: Path, schema_sql: str) -> sqlite3.Connection:
    if path.exists():
        path.unlink()
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(str(path))
    db.execute("PRAGMA journal_mode=OFF")
    db.execute("PRAGMA synchronous=OFF")
    db.execute("PRAGMA temp_store=MEMORY")
    db.execute("PRAGMA cache_size=-131072")
    db.executescript(schema_sql)
    return db


ARTISTS_SCHEMA = """
CREATE TABLE artists (
    rowid INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    name_key TEXT NOT NULL,
    sort_name TEXT NOT NULL,
    type TEXT,
    disambiguation TEXT NOT NULL DEFAULT '',
    genres TEXT NOT NULL DEFAULT '[]',
    aliases TEXT NOT NULL DEFAULT '[]',
    folded TEXT NOT NULL DEFAULT '',
    image TEXT,
    listeners INTEGER NOT NULL DEFAULT 0
);
"""

ARTISTS_INDEXES = """
CREATE INDEX idx_artists_name_key ON artists(name_key, rowid);
CREATE VIRTUAL TABLE artists_fts USING fts5(
    name,
    aliases,
    folded,
    content='artists',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
INSERT INTO artists_fts(artists_fts) VALUES('rebuild');
CREATE TRIGGER artists_ai AFTER INSERT ON artists BEGIN
    INSERT INTO artists_fts(rowid, name, aliases, folded) VALUES (new.rowid, new.name, new.aliases, new.folded);
END;
CREATE TRIGGER artists_ad AFTER DELETE ON artists BEGIN
    INSERT INTO artists_fts(artists_fts, rowid, name, aliases, folded) VALUES ('delete', old.rowid, old.name, old.aliases, old.folded);
END;
CREATE TRIGGER artists_au AFTER UPDATE OF name, aliases, folded ON artists
WHEN old.name IS NOT new.name OR old.aliases IS NOT new.aliases OR old.folded IS NOT new.folded BEGIN
    INSERT INTO artists_fts(artists_fts, rowid, name, aliases, folded) VALUES ('delete', old.rowid, old.name, old.aliases, old.folded);
    INSERT INTO artists_fts(rowid, name, aliases, folded) VALUES (new.rowid, new.name, new.aliases, new.folded);
END;
"""

ALBUMS_SCHEMA = """
CREATE TABLE albums (
    rowid INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    title_key TEXT NOT NULL,
    artist_id TEXT,
    artist_name TEXT NOT NULL DEFAULT '',
    type TEXT NOT NULL DEFAULT 'Album',
    secondary_types TEXT NOT NULL DEFAULT '[]',
    release_date TEXT,
    cover TEXT,
    folded TEXT NOT NULL DEFAULT '',
    listeners INTEGER NOT NULL DEFAULT 0
);
"""

ALBUMS_INDEXES = """
CREATE INDEX idx_albums_title_key ON albums(title_key, rowid);
CREATE VIRTUAL TABLE albums_fts USING fts5(
    title,
    artist_name,
    folded,
    content='albums',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
INSERT INTO albums_fts(albums_fts) VALUES('rebuild');
CREATE TRIGGER albums_ai AFTER INSERT ON albums BEGIN
    INSERT INTO albums_fts(rowid, title, artist_name, folded) VALUES (new.rowid, new.title, new.artist_name, new.folded);
END;
CREATE TRIGGER albums_ad AFTER DELETE ON albums BEGIN
    INSERT INTO albums_fts(albums_fts, rowid, title, artist_name, folded) VALUES ('delete', old.rowid, old.title, old.artist_name, old.folded);
END;
CREATE TRIGGER albums_au AFTER UPDATE OF title, artist_name, folded ON albums
WHEN old.title IS NOT new.title OR old.artist_name IS NOT new.artist_name OR old.folded IS NOT new.folded BEGIN
    INSERT INTO albums_fts(albums_fts, rowid, title, artist_name, folded) VALUES ('delete', old.rowid, old.title, old.artist_name, old.folded);
    INSERT INTO albums_fts(rowid, title, artist_name, folded) VALUES (new.rowid, new.title, new.artist_name, new.folded);
END;
"""

TRACKS_SCHEMA = """
CREATE TABLE tracks (
    rowid INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    title_key TEXT NOT NULL,
    artist_id TEXT,
    artist_name TEXT NOT NULL DEFAULT '',
    album_id TEXT,
    album_title TEXT NOT NULL DEFAULT '',
    cover TEXT,
    duration_ms INTEGER,
    folded TEXT NOT NULL DEFAULT '',
    listeners INTEGER NOT NULL DEFAULT 0
);
"""

TRACKS_INDEXES = """
CREATE INDEX idx_tracks_title_key ON tracks(title_key, rowid);
CREATE VIRTUAL TABLE tracks_fts USING fts5(
    title,
    artist_name,
    folded,
    content='tracks',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
INSERT INTO tracks_fts(tracks_fts) VALUES('rebuild');
CREATE TRIGGER tracks_ai AFTER INSERT ON tracks BEGIN
    INSERT INTO tracks_fts(rowid, title, artist_name, folded) VALUES (new.rowid, new.title, new.artist_name, new.folded);
END;
CREATE TRIGGER tracks_ad AFTER DELETE ON tracks BEGIN
    INSERT INTO tracks_fts(tracks_fts, rowid, title, artist_name, folded) VALUES ('delete', old.rowid, old.title, old.artist_name, old.folded);
END;
CREATE TRIGGER tracks_au AFTER UPDATE OF title, artist_name, folded ON tracks
WHEN old.title IS NOT new.title OR old.artist_name IS NOT new.artist_name OR old.folded IS NOT new.folded BEGIN
    INSERT INTO tracks_fts(tracks_fts, rowid, title, artist_name, folded) VALUES ('delete', old.rowid, old.title, old.artist_name, old.folded);
    INSERT INTO tracks_fts(rowid, title, artist_name, folded) VALUES (new.rowid, new.title, new.artist_name, new.folded);
END;
"""

LABELS_SCHEMA = """
CREATE TABLE labels (
    rowid INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    name_key TEXT NOT NULL,
    type TEXT,
    country TEXT,
    disambiguation TEXT NOT NULL DEFAULT '',
    aliases TEXT NOT NULL DEFAULT '[]',
    links TEXT NOT NULL DEFAULT '[]',
    folded TEXT NOT NULL DEFAULT '',
    release_count INTEGER NOT NULL DEFAULT 0,
    listeners INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE label_redirects (
    old_id TEXT PRIMARY KEY,
    label_id TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE label_releases (
    label_id TEXT NOT NULL,
    album_id TEXT NOT NULL,
    catalog_number TEXT,
    title TEXT NOT NULL,
    artist_id TEXT,
    artist_name TEXT NOT NULL DEFAULT '',
    type TEXT NOT NULL DEFAULT 'Album',
    secondary_types TEXT NOT NULL DEFAULT '[]',
    release_date TEXT,
    cover TEXT,
    listeners INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (label_id, album_id)
) WITHOUT ROWID;
"""

LABELS_INDEXES = """
CREATE INDEX idx_labels_name_key ON labels(name_key, rowid);
CREATE INDEX idx_label_releases_order ON label_releases(label_id, release_date DESC, title ASC, album_id ASC);
CREATE INDEX idx_label_releases_type_order ON label_releases(label_id, type, release_date DESC, title ASC, album_id ASC);
CREATE INDEX idx_label_releases_album ON label_releases(album_id);
CREATE VIRTUAL TABLE labels_fts USING fts5(
    name,
    aliases,
    folded,
    content='labels',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);
INSERT INTO labels_fts(labels_fts) VALUES('rebuild');
CREATE TRIGGER labels_ai AFTER INSERT ON labels BEGIN
    INSERT INTO labels_fts(rowid, name, aliases, folded) VALUES (new.rowid, new.name, new.aliases, new.folded);
END;
CREATE TRIGGER labels_ad AFTER DELETE ON labels BEGIN
    INSERT INTO labels_fts(labels_fts, rowid, name, aliases, folded) VALUES ('delete', old.rowid, old.name, old.aliases, old.folded);
END;
CREATE TRIGGER labels_au AFTER UPDATE OF name, aliases, folded ON labels
WHEN old.name IS NOT new.name OR old.aliases IS NOT new.aliases OR old.folded IS NOT new.folded BEGIN
    INSERT INTO labels_fts(labels_fts, rowid, name, aliases, folded) VALUES ('delete', old.rowid, old.name, old.aliases, old.folded);
    INSERT INTO labels_fts(rowid, name, aliases, folded) VALUES (new.rowid, new.name, new.aliases, new.folded);
END;
"""


def build_artists_db(con: duckdb.DuckDBPyConnection, out_path: Path) -> int:
    log("search/artists: querying build.duckdb")
    db = init_sqlite(out_path, ARTISTS_SCHEMA)
    cursor = con.execute("""
        WITH dedup_core AS (
            SELECT DISTINCT ON (id) id, name, image, genres, doc FROM core
        ),
        dedup_stats AS (
            SELECT artist, max(listeners) AS listeners FROM artist_stats GROUP BY artist
        )
        SELECT
            c.id::VARCHAR,
            c.name,
            json_extract_string(c.doc, '$.sortName'),
            json_extract_string(c.doc, '$.type'),
            coalesce(json_extract_string(c.doc, '$.disambiguation'), ''),
            c.genres,
            json_extract(c.doc, '$.aliases'),
            c.image,
            coalesce(s.listeners, 0) AS listeners
        FROM dedup_core c
        LEFT JOIN dedup_stats s ON s.artist = c.id
        WHERE length(trim(coalesce(c.name, ''))) > 0
        ORDER BY listeners DESC, c.id ASC
    """)
    rowid = 0
    while rows := cursor.fetchmany(25_000):
        batch = []
        for mbid, name, sort_name, kind, disambig, genres, aliases_json, image, listeners in rows:
            rowid += 1
            raw_aliases = json.loads(aliases_json) if aliases_json else []
            name_lower = name.lower()
            aliases = [a for a in raw_aliases if a and a.lower() != name_lower][:MAX_ALIASES]
            genre_list = [g for g in (genres or []) if g][:MAX_GENRES]
            batch.append((
                rowid,
                mbid,
                name,
                fold_key(name),
                sort_name or name,
                kind,
                disambig,
                json.dumps(genre_list, separators=(",", ":"), ensure_ascii=False),
                json.dumps(aliases, separators=(",", ":"), ensure_ascii=False),
                folded_tokens(name, *aliases),
                image,
                int(listeners or 0),
            ))
        db.executemany(
            "INSERT INTO artists VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            batch,
        )
        db.commit()
        if rowid % 500_000 == 0:
            log(f"search/artists: inserted {rowid}")
    log(f"search/artists: building indexes & FTS5 ({rowid} rows)")
    db.executescript(ARTISTS_INDEXES)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.commit()
    db.close()
    log(f"search/artists: done ({out_path.stat().st_size / 1_048_576:.1f} MiB)")
    return rowid


def albums_query(con: duckdb.DuckDBPyConnection) -> str:
    has_aa = table_exists(con, "album_aliases")
    aa_select = "aa.aliases" if has_aa else "CAST(NULL AS VARCHAR[])"
    aa_join = "LEFT JOIN (SELECT DISTINCT ON (rg) rg, aliases FROM album_aliases) aa ON aa.rg = s.rg" if has_aa else ""
    return f"""
        WITH dedup_core AS (
            SELECT DISTINCT ON (id) id, name, json_extract(doc, '$.aliases') AS aliases FROM core
        ),
        dedup_summaries AS (
            SELECT DISTINCT ON (rg) rg, title, artistId, type, secondaryTypes, firstReleaseDate, cover, bootlegOnly
            FROM summaries
        ),
        dedup_stats AS (
            SELECT rg, max(listeners) AS listeners FROM album_stats GROUP BY rg
        )
        SELECT
            s.rg::VARCHAR,
            s.title,
            s.artistId::VARCHAR,
            coalesce(c.name, ''),
            coalesce(s.type, 'Album'),
            s.secondaryTypes,
            s.firstReleaseDate,
            s.cover,
            coalesce(st.listeners, 0) AS listeners,
            c.aliases,
            {aa_select}
        FROM dedup_summaries s
        LEFT JOIN dedup_core c ON c.id = s.artistId
        LEFT JOIN dedup_stats st ON st.rg = s.rg
        {aa_join}
        WHERE NOT s.bootlegOnly AND length(trim(coalesce(s.title, ''))) > 0
    """


def build_albums_db(con: duckdb.DuckDBPyConnection, out_path: Path) -> int:
    log("search/albums: querying build.duckdb")
    db = init_sqlite(out_path, ALBUMS_SCHEMA)
    cursor = con.execute(albums_query(con) + " ORDER BY listeners DESC, s.rg ASC")
    rowid = 0
    while rows := cursor.fetchmany(25_000):
        batch = []
        for rg, title, artist_id, artist_name, kind, sec_types, rel_date, cover, listeners, artist_aliases, title_aliases in rows:
            rowid += 1
            batch.append((
                rowid,
                rg,
                title,
                fold_key(title),
                artist_id,
                artist_name,
                kind,
                json.dumps(sec_types or [], separators=(",", ":"), ensure_ascii=False),
                rel_date,
                cover,
                search_folded(
                    (title, artist_name),
                    ((title, parse_json_aliases(title_aliases)), (artist_name, parse_json_aliases(artist_aliases))),
                ),
                int(listeners or 0),
            ))
        db.executemany(
            "INSERT INTO albums VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            batch,
        )
        db.commit()
        if rowid % 500_000 == 0:
            log(f"search/albums: inserted {rowid}")
    log(f"search/albums: building indexes & FTS5 ({rowid} rows)")
    db.executescript(ALBUMS_INDEXES)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.commit()
    db.close()
    log(f"search/albums: done ({out_path.stat().st_size / 1_048_576:.1f} MiB)")
    return rowid


def tracks_query(min_listeners: int, con: duckdb.DuckDBPyConnection | None = None) -> str:
    has_ra = con is not None and table_exists(con, "recording_aliases")
    ra_select = "ra.aliases" if has_ra else "CAST(NULL AS VARCHAR[])"
    ra_join = (
        "LEFT JOIN (SELECT DISTINCT ON (recording) recording, aliases FROM recording_aliases) ra ON ra.recording = t.recording"
        if has_ra
        else ""
    )
    return f"""
        WITH dedup_core AS (
            SELECT DISTINCT ON (id) id, name, json_extract(doc, '$.aliases') AS aliases FROM core
        )
        SELECT
            t.recording::VARCHAR,
            t.title,
            t.artist::VARCHAR,
            coalesce(c.name, ''),
            t.rg::VARCHAR,
            coalesce(s.title, ''),
            s.cover,
            t.durationMs,
            t.listeners,
            c.aliases,
            {ra_select}
        FROM ({songs(min_listeners <= 0)}) t
        JOIN summaries s ON s.rg = t.rg
        LEFT JOIN dedup_core c ON c.id = t.artist
        {ra_join}
        WHERE t.listeners >= {min_listeners}
        QUALIFY row_number() OVER (
            PARTITION BY t.recording ORDER BY t.listeners DESC, t.release_rank DESC, t.artist
        ) = 1
    """


def build_tracks_db(con: duckdb.DuckDBPyConnection, out_path: Path, min_listeners: int) -> int:
    log(f"search/tracks: querying build.duckdb (min_listeners={min_listeners})")
    db = init_sqlite(out_path, TRACKS_SCHEMA)
    cursor = con.execute(tracks_query(min_listeners, con) + " ORDER BY t.listeners DESC, t.recording ASC")
    rowid = 0
    while rows := cursor.fetchmany(25_000):
        batch = []
        for rec_id, title, artist_id, artist_name, album_id, album_title, cover, duration_ms, listeners, artist_aliases, rec_aliases in rows:
            rowid += 1
            batch.append((
                rowid,
                rec_id,
                title,
                fold_key(title),
                artist_id,
                artist_name,
                album_id,
                album_title,
                cover,
                int(duration_ms) if duration_ms is not None else None,
                search_folded(
                    (title, artist_name),
                    ((title, parse_json_aliases(rec_aliases)), (artist_name, parse_json_aliases(artist_aliases))),
                ),
                int(listeners or 0),
            ))
        db.executemany(
            "INSERT INTO tracks VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            batch,
        )
        db.commit()
        if rowid % 500_000 == 0:
            log(f"search/tracks: inserted {rowid}")
    log(f"search/tracks: building indexes & FTS5 ({rowid} rows)")
    db.executescript(TRACKS_INDEXES)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.commit()
    db.close()
    log(f"search/tracks: done ({out_path.stat().st_size / 1_048_576:.1f} MiB)")
    return rowid


def label_releases_query(filter_clause: str = "") -> str:
    return f"""
        WITH dedup_core AS (
            SELECT DISTINCT ON (id) id, name FROM core
        )
        SELECT
            lr.label::VARCHAR AS label_id,
            s.rg::VARCHAR AS album_id,
            lr.catalogNumber,
            s.title,
            s.artistId::VARCHAR AS artist_id,
            coalesce(c.name, '') AS artist_name,
            coalesce(s.type, 'Album') AS album_type,
            to_json(coalesce(s.secondaryTypes, []))::VARCHAR AS secondary_types,
            s.firstReleaseDate,
            s.cover,
            coalesce(st.listeners, 0) AS listeners
        FROM label_releases lr
        JOIN summaries s ON s.rg = lr.rg
        LEFT JOIN dedup_core c ON c.id = s.artistId
        LEFT JOIN album_stats st ON st.rg = s.rg
        WHERE NOT s.bootlegOnly {filter_clause}
        QUALIFY row_number() OVER (PARTITION BY lr.label, s.rg ORDER BY lr.catalogNumber NULLS LAST) = 1
    """


def label_releases(con, filter_clause: str = ""):
    cursor = con.execute(label_releases_query(filter_clause))
    while rows := cursor.fetchmany(25_000):
        yield from rows


def labels_query() -> str:
    return f"""
        WITH label_stats AS (
            SELECT label_id::UUID AS label,
                   count(*) AS release_count,
                   sum(listeners)::BIGINT AS listeners,
                   bit_xor(md5_number(to_json(r)))::VARCHAR AS releases_digest
            FROM ({label_releases_query()}) r
            GROUP BY label_id
        )
        SELECT
            l.id::VARCHAR,
            l.name,
            l.type,
            l.country,
            coalesce(l.disambiguation, ''),
            coalesce(l.aliases, []),
            coalesce(l.links, '[]'),
            coalesce(ls.release_count, 0) AS release_count,
            coalesce(ls.listeners, 0),
            coalesce(ls.releases_digest, '') AS releases_digest,
            coalesce(l.oldIds, [])
        FROM labels l
        LEFT JOIN label_stats ls ON ls.label = l.id
    """


def label_rows(con, order: str = ""):
    cursor = con.execute(labels_query() + order)
    while rows := cursor.fetchmany(25_000):
        for lid, name, ltype, country, disambig, aliases_raw, links_raw, release_count, listeners, digest, old_ids in rows:
            aliases = [a for a in aliases_raw if isinstance(a, str) and a.strip()][:MAX_ALIASES]
            yield (
                lid, name, fold_key(name), ltype, country, disambig,
                json.dumps(aliases, separators=(",", ":"), ensure_ascii=False), links_raw,
                search_folded((name,), ((name, aliases),)), release_count, listeners,
                digest, sorted(old.strip() for old in old_ids if old and old.strip() and old != lid),
            )


def build_labels_db(con: duckdb.DuckDBPyConnection, out_path: Path) -> int:
    if not table_exists(con, "labels"):
        log("search/labels: labels table not present in build.duckdb, skipping")
        return 0
    log("search/labels: querying build.duckdb")
    db = init_sqlite(out_path, LABELS_SCHEMA)
    redirects = []
    order = " ORDER BY coalesce(ls.listeners, 0) DESC, coalesce(ls.release_count, 0) DESC, l.id ASC"
    rowid = 0
    for rowid, row in enumerate(label_rows(con, order), 1):
        db.execute("INSERT INTO labels VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (rowid, *row[:-2]))
        redirects.extend((old, row[0]) for old in row[-1])
    db.executemany("INSERT OR REPLACE INTO label_redirects VALUES (?, ?)", redirects)
    rel_count = db.executemany(
        "INSERT OR REPLACE INTO label_releases VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", label_releases(con)
    ).rowcount
    db.commit()

    log(f"search/labels: building indexes & FTS5 ({rowid} labels, {rel_count} releases)")
    db.executescript(LABELS_INDEXES)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.commit()
    db.close()
    log(f"search/labels: done ({out_path.stat().st_size / 1_048_576:.1f} MiB)")
    return rowid


def main() -> None:
    out_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else (work / "search-db")
    target = sys.argv[2] if len(sys.argv) > 2 else "all"
    con = connect_duckdb()
    if target in ("all", "artists"):
        build_artists_db(con, out_dir / "artists.sqlite")
    if target in ("all", "albums"):
        build_albums_db(con, out_dir / "albums.sqlite")
    if target in ("all", "tracks"):
        build_tracks_db(con, out_dir / "tracks.sqlite", TRACK_MIN_LISTENERS)
    if target in ("all", "labels"):
        build_labels_db(con, out_dir / "labels.sqlite")
    con.close()


if __name__ == "__main__":
    main()
