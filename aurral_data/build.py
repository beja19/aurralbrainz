import asyncio
import hashlib
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, unquote

import duckdb

from genres import export as export_genres, genre_artists, genre_key
from origin_sync import (
    CODEC_PLAIN,
    compress_doc,
    load_zdict,
    open_seed_docs_db,
    origin_enabled,
    push_delta,
    write_docs_delta,
)
from songs import songs
from playlist_pools import genre_pools
from editorial import Catalog, genre_editions
from themes import calendar_editions, crossovers, holiday_songs
from timely import timely_editions

root = Path(os.environ.get("DATA_DIR", Path(__file__).resolve().parent))
work = Path(os.environ.get("WORK", root / "work"))
work.mkdir(exist_ok=True)
VERSION = "v1"
SIMILAR_LIMIT = 30
APPEARS_ON_LIMIT = 100
TOP_TRACKS_LIMIT = 20
POPULAR_TRACKS_MIN = 4
POPULAR_TRACKS_FLOOR = 100
POPULAR_TRACKS_MAX = 3
GENRE_ARTISTS_LIMIT = 200
POOL_LISTENER_BUCKETS = (
    (10, 50),
    (50, 200),
    (200, 1000),
    (1000, 5000),
    (5000, 25000),
    (25000, 100000),
    (100000, None),
)
POOL_PERCENTILES = (10, 25, 50, 75, 90, 95, 99)
POOL_GENRES_LIMIT = 150
FRESH_RELEASE_DAYS = 90
FRESH_RELEASE_TYPES = ("Album", "EP", "Single")
VARIOUS_ARTISTS = "89ad4ac3-39f7-470e-963a-56509c546377"
UPLOAD_LIMIT = int(os.environ.get("UPLOAD_LIMIT", "100000"))
UPLOAD_BATCH = 2000
ORIGIN_DELTA_BATCH = int(os.environ.get("ORIGIN_DELTA_BATCH", "50000"))
HELD_EXIT = 3
ARTIST_IMAGE_RANK = {"poster": 0, "artist": 1, "thumb": 2, "fanart": 3, "background": 4, "banner": 8, "logo": 9}
COVER_KINDS = {"front", "cover", "albumcover"}
PART_KINDS = {"back", "booklet", "medium", "tray", "spine", "disc", "logo"}
RANK_DIGITS = 2
SHOWN_DIGITS = 1
PARTITIONS = 32
IMAGE_ORIGINS = (
    ("https://tadb.brainzmash.cc/images/", "https://r2.theaudiodb.com/images/"),
    ("https://tadb.brainzmash.cc/deezer/images/", "https://cdn-images.dzcdn.net/images/"),
    ("https://imagecache.lidarr.audio/v1/caa/", "https://coverartarchive.org/release/"),
)
PROXY_HOSTS = ("brainzmash.cc", "lidarr.audio")
CAA_HOSTS = ("coverartarchive.org/release/", "imagecache.lidarr.audio/v1/caa/")
ENRICHMENT = Path(os.environ.get("ENRICHMENT", root / "enrichment.db"))


def log(message: str) -> None:
    print(time.strftime("%H:%M:%S"), message, flush=True)


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(work / "build.duckdb"))
    con.execute(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY', '5GB')}'")
    con.execute(f"SET threads={os.environ.get('DUCKDB_THREADS', '4')}")
    con.execute(f"SET temp_directory='{work / 'tmp'}'")
    con.execute("SET preserve_insertion_order=false")
    con.execute("""
        CREATE OR REPLACE TEMP MACRO significant(x, digits) AS CASE WHEN x < 10 ** digits THEN x
            ELSE (x // (10 ** (floor(log10(x)) - (digits - 1)))::BIGINT) * (10 ** (floor(log10(x)) - (digits - 1)))::BIGINT END
    """)
    con.execute(f"CREATE OR REPLACE TEMP MACRO ranked(x) AS significant(x, {RANK_DIGITS})")
    con.execute(f"""
        CREATE OR REPLACE TEMP MACRO shown(x) AS CASE
            WHEN coalesce(x, 0) < 10 THEN 0
            WHEN coalesce(x, 0) < 50 THEN 10
            WHEN coalesce(x, 0) < 100 THEN 50
            ELSE significant(coalesce(x, 0), {SHOWN_DIGITS})
        END
    """)
    return con


def is_caa(url: str) -> bool:
    return any(host in url for host in CAA_HOSTS)


class Enrichment:
    def __init__(self):
        self.db = sqlite3.connect(ENRICHMENT)
        self.db.execute("CREATE TABLE IF NOT EXISTS enrichment (mbid TEXT PRIMARY KEY, overview TEXT, images TEXT NOT NULL)")

    def apply(self, kind: str, entity: dict) -> dict:
        if kind == "label":
            return entity
        row = self.db.execute("SELECT overview, images FROM enrichment WHERE mbid = ?", (entity["id"],)).fetchone()
        if not row:
            return entity
        overview, saved = row[0], json.loads(row[1])
        entity["overview"] = entity.get("overview") or overview
        if kind == "artist":
            entity["images"] = entity.get("images") or saved
        else:
            caa = [image for image in entity.get("images") or [] if is_caa(image.get("Url") or "")]
            kinds = {image["CoverType"] for image in caa}
            entity["images"] = caa + [image for image in saved if image["CoverType"] not in kinds]
        return entity

    def seed(self, path: Path) -> int:
        rows = []
        for line in path.open():
            try:
                record = json.loads(line)
            except ValueError:
                continue
            entity = record["v"]
            saved = [image for image in entity.get("images") or [] if not is_caa(image.get("Url") or "")]
            if entity.get("overview") or saved:
                rows.append((entity["id"], entity.get("overview") or None, json.dumps(saved, ensure_ascii=False)))
            if len(rows) >= 10_000:
                self.db.executemany("INSERT OR REPLACE INTO enrichment VALUES (?, ?, ?)", rows)
                rows = []
        self.db.executemany("INSERT OR REPLACE INTO enrichment VALUES (?, ?, ?)", rows)
        self.db.commit()
        return self.db.execute("SELECT count(*) FROM enrichment").fetchone()[0]


def records(path: Path):
    enrichment = Enrichment()
    try:
        with path.open() as source:
            for line in source:
                record = json.loads(line)
                yield enrichment.apply(record["t"], record["v"])
    finally:
        enrichment.db.close()


def clean(value) -> str:
    return str(value or "").strip()


def clean_list(values) -> list[str]:
    return sorted({text for text in (clean(v) for v in values or []) if text})


def release_date(value) -> str | None:
    text = clean(value)
    return None if not text or text.startswith("0001-") else text


def rating(raw) -> dict | None:
    if not raw or raw.get("Value") is None:
        return None
    return {"count": raw.get("Count") or 0, "value": raw["Value"]}


WIKIMEDIA_FILEPATH_RE = re.compile(r"^https?://commons\.wikimedia\.org/wiki/Special:FilePath/([^?#]+)", re.IGNORECASE)
LATIN_RE = re.compile(r"[A-Za-z\u00C0-\u024F\u1E00-\u1EFF]")


def preferred_name(native: str, *candidates: str | None) -> tuple[str, list[str]]:
    base = clean(native)
    if not base or LATIN_RE.search(base):
        return base, []
    for candidate in candidates:
        text = clean(candidate)
        if text and LATIN_RE.search(text) and text != base:
            return text, [base]
    return base, []


def localize_credits(
    credits: list[dict],
    localized_by_id: dict[str, str],
    local_names: dict[str, str] | None = None,
) -> list[dict]:
    result: list[dict] = []
    for credit in credits:
        if not isinstance(credit, dict):
            result.append(credit)
            continue
        cid = clean(credit.get("id"))
        cname = clean(credit.get("name"))
        resolved, _ = preferred_name(
            cname,
            localized_by_id.get(cid),
            (local_names or {}).get(cid),
        )
        if resolved and resolved != cname:
            result.append({**credit, "name": resolved})
        else:
            result.append(credit)
    return result


def origin_url(url: str) -> str | None:
    wm = WIKIMEDIA_FILEPATH_RE.match(url)
    if wm:
        decoded = unquote(wm.group(1)).strip().replace(" ", "_")
        if decoded:
            canon = decoded[0].upper() + decoded[1:]
            digest = hashlib.md5(canon.encode("utf-8")).hexdigest()
            return f"https://upload.wikimedia.org/wikipedia/commons/{digest[0]}/{digest[:2]}/{quote(canon, safe='')}"
    for proxy, origin in IMAGE_ORIGINS:
        if url.startswith(proxy):
            return origin + url[len(proxy):]
    return None if any(host in url for host in PROXY_HOSTS) else url


def images(raw) -> list[dict]:
    items = ({"kind": clean(i.get("CoverType")) or "Cover", "url": origin_url(clean(i.get("Url")))} for i in raw or [])
    return sorted((item for item in items if item["url"]), key=lambda item: (item["kind"], item["url"]))


def links(raw) -> list[dict]:
    return sorted(({"type": clean(l.get("type")) or "external", "target": clean(l.get("target"))}
                   for l in raw or [] if clean(l.get("target"))), key=lambda l: (l["type"], l["target"]))


def artist_image_source_rank(url: str) -> int:
    if "dzcdn.net/" in url:
        return 0
    if "r2.theaudiodb.com/" in url:
        return 1
    if "wikimedia.org/" in url:
        return 2
    if "assets.fanart.tv/" in url:
        return 3
    return 4


def best_artist_image(items: list[dict]) -> str | None:
    ranked = sorted(
        enumerate(items),
        key=lambda p: (artist_image_source_rank(p[1]["url"]), ARTIST_IMAGE_RANK.get(p[1]["kind"].lower(), 5), p[0]),
    )
    return ranked[0][1]["url"] if ranked else None


def single_artist_images(url: str | None) -> list[dict]:
    return [{"kind": "Poster", "url": url}] if url else []


def album_cover_source_rank(url: str) -> int:
    if "dzcdn.net/" in url:
        return 0
    if "mzstatic.com/" in url:
        return 1
    if is_caa(url):
        return 3
    return 2


def album_cover(items: list[dict]) -> str | None:
    covers = [i for i in items if i["kind"].lower() not in PART_KINDS]
    if not covers:
        return None
    ranked = sorted(
        enumerate(covers),
        key=lambda p: (
            0 if p[1]["kind"].lower() in COVER_KINDS else 1,
            album_cover_source_rank(p[1]["url"]),
            p[0],
        ),
    )
    return ranked[0][1]["url"]


def bootleg_only(statuses: list[str]) -> bool:
    return bool(statuses) and all(status == "Bootleg" for status in statuses)


class Writer:
    def __init__(self, path: Path):
        self.file = path.open("w")

    def write(self, row: dict) -> None:
        self.file.write(json.dumps(row, separators=(",", ":"), ensure_ascii=False))
        self.file.write("\n")

    def close(self) -> None:
        self.file.close()


SCHEMAS = {
    "core": ("id", {"id": "UUID", "name": "VARCHAR", "image": "VARCHAR", "genres": "VARCHAR[]", "doc": "VARCHAR"}),
    "artist_albums": ("artist", {"artist": "UUID", "rg": "UUID"}),
    "summaries": ("rg", {"rg": "UUID", "title": "VARCHAR", "type": "VARCHAR", "secondaryTypes": "VARCHAR[]",
                         "releaseStatuses": "VARCHAR[]", "firstReleaseDate": "VARCHAR",
                         "rating": "STRUCT(count BIGINT, value DOUBLE)", "cover": "VARCHAR", "trackCount": "BIGINT",
                         "artistId": "UUID", "artistIds": "UUID[]", "bootlegOnly": "BOOLEAN"}),
    "releases": ("rg", {"release": "UUID", "rg": "UUID"}),
    "credits": ("rg", {"artist": "UUID", "rg": "UUID"}),
    "recordings": ("rg", {"recording": "UUID", "title": "VARCHAR", "rg": "UUID", "durationMs": "BIGINT",
                          "artist": "UUID", "official": "BOOLEAN"}),
    "album_aliases": ("rg", {"rg": "UUID", "aliases": "VARCHAR[]"}),
    "recording_aliases": ("recording", {"recording": "UUID", "aliases": "VARCHAR[]"}),
    "album_docs": ("rg", {"rg": "UUID", "doc": "VARCHAR", "aliases": "VARCHAR[]"}),
    "labels": ("id", {"id": "UUID", "name": "VARCHAR", "type": "VARCHAR", "country": "VARCHAR",
                      "disambiguation": "VARCHAR", "aliases": "VARCHAR[]", "oldIds": "VARCHAR[]", "links": "VARCHAR"}),
    "label_releases": ("label", {"label": "UUID", "rg": "UUID", "catalogNumber": "VARCHAR"}),
}
EXTRA_COLUMNS = {"album_docs": ', "listeners" BIGINT, "tracks_digest" VARCHAR, "dirty" BOOLEAN DEFAULT true'}
ARTIST_TABLES = ("core", "artist_albums")
LABEL_TABLES = ("labels", "label_releases")
PLACEHOLDER_ARTISTS = {
    "f731ccc4-e22a-43af-a747-64213329e088",
    "33cf029c-63b0-41a0-9855-be2a3665fb3b",
    "314e1c25-dde7-4e4d-b2f4-0a7b9f7c56dc",
    "eec63d3c-3b81-4ad4-b1e4-7c147d4d2b61",
    "9be7f096-97ec-4615-8957-8d40b5dcbc41",
    "125ec42a-7229-4250-afc5-e057484327fe",
    "89ad4ac3-39f7-470e-963a-56509c546377",
}
ALBUM_TABLES = ("summaries", "releases", "credits", "recordings", "album_aliases", "recording_aliases", "album_docs")


def canonical_release(releases: list[dict]) -> dict:
    official = [release for release in releases if clean(release.get("status")) == "Official"]
    return min(official or releases or [{}], key=lambda release: (
        release_date(release.get("releasedate")) or "9999", release.get("id") or ""))


def stage_artists(artists_file: Path, out: dict[str, Writer]) -> list[str]:
    merged: list[str] = []
    count = 0
    for artist in records(artists_file):
        artist_image = best_artist_image(images(artist.get("images")))
        resolved_name, extra_aliases = preferred_name(artist.get("artistname"), artist.get("englishname"))
        aliases = clean_list([*(artist.get("artistaliases") or []), *extra_aliases])
        core = {
            "id": artist["id"], "name": resolved_name,
            "sortName": clean(artist.get("sortname") or resolved_name),
            "type": clean(artist.get("type")) or None, "status": clean(artist.get("status")) or None,
            "disambiguation": clean(artist.get("disambiguation")), "overview": clean(artist.get("overview")),
            "genres": clean_list(artist.get("genres")), "aliases": aliases,
            "images": single_artist_images(artist_image), "links": links(artist.get("links")), "rating": rating(artist.get("rating")),
            "oldIds": clean_list(artist.get("oldids")),
        }
        merged.extend(core["oldIds"])
        out["core"].write({"id": artist["id"], "name": core["name"], "image": artist_image,
                           "genres": core["genres"], "doc": json.dumps(core, ensure_ascii=False)})
        for entry in [] if artist["id"] in PLACEHOLDER_ARTISTS else artist.get("Albums") or []:
            out["artist_albums"].write({"artist": artist["id"], "rg": entry["Id"]})
        count += 1
        if count % 500_000 == 0:
            log(f"ingest: {count} artists")
    log(f"ingest: {count} artists")
    return merged


def stage_albums(albums_file: Path, out: dict[str, Writer], names: dict[str, str]) -> list[str]:
    merged: list[str] = []
    recording_aliases_map: dict[str, set[str]] = {}
    count = 0
    for album in records(albums_file):
        statuses = sorted({clean(r.get("status")) for r in album.get("releases") or [] if clean(r.get("status"))})
        chosen = canonical_release(album.get("releases") or [])
        artist_ids = sorted(a["id"] for a in album.get("artists") or [])
        resolved_title, extra_title_aliases = preferred_name(album.get("title"), album.get("englishtitle"))
        title_aliases = clean_list([*(album.get("aliases") or []), *extra_title_aliases])
        if title_aliases and "album_aliases" in out:
            out["album_aliases"].write({"rg": album["id"], "aliases": title_aliases})
        out["summaries"].write({
            "rg": album["id"], "title": resolved_title, "type": clean(album.get("type")) or "Album",
            "secondaryTypes": clean_list(album.get("secondarytypes")), "releaseStatuses": statuses,
            "firstReleaseDate": release_date(album.get("releasedate")), "rating": rating(album.get("rating")),
            "cover": album_cover(images(album.get("images"))), "trackCount": chosen.get("track_count"),
            "artistId": clean(album.get("artistid")) or (artist_ids[0] if artist_ids else None),
            "artistIds": artist_ids, "bootlegOnly": bootleg_only(statuses),
        })
        credited: set[str] = set()
        seen_recordings: set[str] = set()
        canonical_first = sorted(album.get("releases") or [], key=lambda r: (
            clean(r.get("status")) != "Official", release_date(r.get("releasedate")) or "9999", r["id"]))
        for release in canonical_first:
            out["releases"].write({"release": release["id"], "rg": album["id"]})
            for track in release.get("tracks") or []:
                for credit in track.get("credits") or []:
                    credited.add(credit["id"])
                recording = clean(track.get("recordingid"))
                if not recording:
                    continue
                resolved_track, extra_track_aliases = preferred_name(
                    track.get("trackname"), track.get("englishname"), track.get("recordingname")
                )
                track_aliases = clean_list([
                    *(track.get("recordingaliases") or []),
                    *extra_track_aliases,
                    *([] if clean(track.get("recordingname")) == resolved_track else [track.get("recordingname")]),
                ])
                if track_aliases:
                    recording_aliases_map.setdefault(recording, set()).update(track_aliases)
                if recording not in seen_recordings:
                    seen_recordings.add(recording)
                    out["recordings"].write({
                        "recording": recording, "title": resolved_track, "rg": album["id"],
                        "durationMs": track.get("durationms"), "artist": clean(track.get("artistid")) or None,
                        "official": clean(release.get("status")) == "Official",
                    })
        for artist in sorted(credited):
            out["credits"].write({"artist": artist, "rg": album["id"]})
        aliases = clean_list(album.get("oldids"))
        merged.extend(aliases)
        out["album_docs"].write({"rg": album["id"], "doc": json.dumps(album_document(album, names), ensure_ascii=False),
                                 "aliases": aliases})
        count += 1
        if count % 500_000 == 0:
            log(f"ingest: {count} albums")
    if "recording_aliases" in out:
        for recording, alias_set in recording_aliases_map.items():
            out["recording_aliases"].write({"recording": recording, "aliases": sorted(alias_set)})
    log(f"ingest: {count} albums")
    return merged


def upsert(con: duckdb.DuckDBPyConnection, tables: tuple[str, ...], merged: list[str]) -> None:
    for name in tables:
        key, columns = SCHEMAS[name]
        spec = ", ".join(f'"{column}" {kind}' for column, kind in columns.items())
        con.execute(f"CREATE TABLE IF NOT EXISTS {name} ({spec}{EXTRA_COLUMNS.get(name, '')})")
        listed = "{" + ", ".join(f"'{column}': '{kind}'" for column, kind in columns.items()) + "}"
        con.execute(f"CREATE OR REPLACE TABLE staged AS SELECT * FROM read_json('{work / name}.jsonl', format='newline_delimited', columns={listed}, maximum_object_size=268435456)")
        if name == tables[0]:
            con.execute(f"CREATE OR REPLACE TEMP TABLE touched AS SELECT {key} AS id FROM staged UNION ALL SELECT unnest(?::UUID[])", [merged])
        if key == "recording":
            con.execute(f"DELETE FROM {name} WHERE recording IN (SELECT recording FROM staged)")
        else:
            con.execute(f"DELETE FROM {name} WHERE {key} IN (SELECT id FROM touched)")
        con.execute(f"INSERT INTO {name} BY NAME SELECT * FROM staged")
        con.execute("DROP TABLE staged")
        (work / f"{name}.jsonl").unlink()
        log(f"ingest: {name} has {con.execute(f'SELECT count(*) FROM {name}').fetchone()[0]} rows")


def stage_labels(labels_file: Path, out: dict[str, Writer]) -> list[str]:
    merged: list[str] = []
    count = 0
    for label in records(labels_file):
        resolved_name, extra_aliases = preferred_name(label.get("name"), label.get("englishname"))
        aliases = clean_list([*(label.get("aliases") or []), *extra_aliases])
        old_ids = clean_list(label.get("oldids"))
        merged.extend(old_ids)
        out["labels"].write({
            "id": label["id"],
            "name": resolved_name,
            "type": clean(label.get("type")) or None,
            "country": clean(label.get("country")) or None,
            "disambiguation": clean(label.get("disambiguation")),
            "aliases": aliases,
            "oldIds": old_ids,
            "links": json.dumps(links(label.get("links")), ensure_ascii=False),
        })
        seen_rgs: set[str] = set()
        for entry in label.get("releasegroups") or []:
            rg_id = clean(entry.get("id"))
            if not rg_id or rg_id in seen_rgs:
                continue
            seen_rgs.add(rg_id)
            out["label_releases"].write({
                "label": label["id"],
                "rg": rg_id,
                "catalogNumber": clean(entry.get("catalognumber")) or None,
            })
        count += 1
        if count % 100_000 == 0:
            log(f"ingest: {count} labels")
    log(f"ingest: {count} labels")
    return merged


def ingest_labels(labels_file: Path, con: duckdb.DuckDBPyConnection | None = None) -> None:
    owned = con is None
    conn = connect() if owned else con
    out = {name: Writer(work / f"{name}.jsonl") for name in LABEL_TABLES}
    merged = stage_labels(labels_file, out)
    for writer in out.values():
        writer.close()
    upsert(conn, LABEL_TABLES, merged)
    if owned:
        conn.close()


def ingest(artists_file: Path, albums_file: Path, labels_file: Path | None = None) -> None:
    con = connect()
    out = {name: Writer(work / f"{name}.jsonl") for name in ARTIST_TABLES}
    merged = stage_artists(artists_file, out)
    for writer in out.values():
        writer.close()
    upsert(con, ARTIST_TABLES, merged)
    names = dict(con.execute("SELECT id::VARCHAR, name FROM core").fetchall())
    out = {name: Writer(work / f"{name}.jsonl") for name in ALBUM_TABLES}
    merged = stage_albums(albums_file, out, names)
    for writer in out.values():
        writer.close()
    upsert(con, ALBUM_TABLES, merged)
    if labels_file is not None and labels_file.exists():
        ingest_labels(labels_file, con)
    con.close()


def changed_album_classifications(con: duckdb.DuckDBPyConnection, snapshot: Path) -> set[str]:
    return {rg for (rg,) in con.execute("""
        SELECT incoming.rg::VARCHAR
        FROM read_csv(?, auto_detect = false, header = false, delim = ',', columns = {
            'rg': 'UUID', 'type': 'VARCHAR', 'secondaryTypes': 'JSON', 'releaseStatuses': 'JSON'
        }) incoming
        LEFT JOIN summaries previous USING (rg)
        WHERE incoming.type IS DISTINCT FROM previous.type
           OR list_sort(incoming.secondaryTypes::VARCHAR[]) IS DISTINCT FROM previous.secondaryTypes
           OR list_sort(incoming.releaseStatuses::VARCHAR[]) IS DISTINCT FROM previous.releaseStatuses
    """, [str(snapshot)]).fetchall()}


def labels_missing_releases(con: duckdb.DuckDBPyConnection, snapshot: Path) -> set[str]:
    return {label for (label,) in con.execute("""
        SELECT DISTINCT previous.label::VARCHAR
        FROM label_releases previous
        ANTI JOIN read_csv(?, auto_detect = false, header = false, delim = ',',
                           columns = {'label': 'UUID', 'rg': 'UUID'}) incoming USING (label, rg)
    """, [str(snapshot)]).fetchall()}


def counted(con: duckdb.DuckDBPyConnection, table: str, key: str, source: str) -> None:
    parts = work / f"parts-{table}"
    shutil.rmtree(parts, ignore_errors=True)
    con.execute(f"""
        COPY (
            SELECT id, user_id, hash(id) % {PARTITIONS} AS part
            FROM (SELECT TRY_CAST(key AS UUID) AS id, user_id FROM ({source}))
            WHERE id IS NOT NULL
        ) TO '{parts}' (FORMAT parquet, PARTITION_BY (part))
    """)
    con.execute(f"CREATE OR REPLACE TABLE {table} ({key} UUID, listeners BIGINT)")
    for part in range(PARTITIONS):
        if (parts / f"part={part}").exists():
            con.execute(f"""
                INSERT INTO {table}
                SELECT id, ranked(count(DISTINCT user_id)::BIGINT)
                FROM read_parquet('{parts}/part={part}/*.parquet') GROUP BY id
            """)
    shutil.rmtree(parts)
    log(f"stats: {table} has {con.execute(f'SELECT count(*) FROM {table}').fetchone()[0]} rows")


def stats(lab: Path) -> None:
    con = connect()
    counted(con, "recording_stats", "recording",
            f"SELECT mbid AS key, user_id FROM read_parquet('{root / 'lb' / 'recording'}/*.parquet')")
    con.execute("SET disabled_optimizers='build_side_probe_side'")
    counted(con, "album_stats", "rg",
            f"SELECT r.rg AS key, l.user_id FROM read_parquet('{root / 'lb' / 'release'}/*.parquet') l "
            "JOIN releases r ON r.release = TRY_CAST(l.mbid AS UUID)")
    con.execute("RESET disabled_optimizers")
    counted(con, "artist_stats", "artist",
            f"SELECT mbid AS key, user_id FROM read_parquet('{lab / 'reduced' / 'user_artist'}/*.parquet')")
    con.execute(f"""
        CREATE OR REPLACE TABLE neighbours AS
        SELECT artist::UUID AS artist, rank, "similar"::UUID AS "similar", name, score
        FROM read_parquet('{root / 'similar.parquet'}') WHERE rank <= {SIMILAR_LIMIT}
    """)
    con.close()


ALBUM_FIELDS = """struct_pack(id := s.rg, title := s.title, type := s.type, secondaryTypes := s.secondaryTypes,
    releaseStatuses := s.releaseStatuses, firstReleaseDate := s.firstReleaseDate, rating := s.rating,
    cover := s.cover, trackCount := s.trackCount, listeners := shown(st.listeners))"""


def track_pieces(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(f"""
        CREATE OR REPLACE TABLE piece_tracks AS
        SELECT artist, to_json(list(track ORDER BY rank)) AS tracks FROM (
            SELECT artist, struct_pack(recordingId := recording, title := title, albumId := rg,
                       durationMs := durationMs, listeners := shown(listeners)) AS track,
                   row_number() OVER (PARTITION BY artist ORDER BY listeners DESC, recording) AS rank
            FROM ({songs()})
        ) WHERE rank <= {TOP_TRACKS_LIMIT} GROUP BY artist
    """)


def artist_pieces(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(f"""
        CREATE OR REPLACE TABLE piece_albums AS
        SELECT a.artist, to_json(list({ALBUM_FIELDS} ORDER BY s.firstReleaseDate DESC NULLS LAST, s.title, s.rg)) AS albums
        FROM artist_albums a JOIN summaries s ON s.rg = a.rg LEFT JOIN album_stats st ON st.rg = s.rg
        WHERE len(s.releaseStatuses) = 0
           OR NOT list_has_all(['Bootleg', 'Promotion', 'Pseudo-Release'], s.releaseStatuses)
        GROUP BY a.artist
    """)
    con.execute("CREATE OR REPLACE TABLE piece_appears (artist UUID, appears VARCHAR)")
    for bucket in "0123456789abcdef":
        con.execute(f"""
            INSERT INTO piece_appears
            SELECT artist, to_json(list(album ORDER BY rank)) AS appears FROM (
                SELECT c.artist, struct_pack(album := {ALBUM_FIELDS}, artistId := s.artistId,
                           artistName := coalesce(owner.name, '')) AS album,
                       row_number() OVER (PARTITION BY c.artist ORDER BY st.listeners DESC NULLS LAST, s.firstReleaseDate DESC NULLS LAST, s.rg) AS rank
                FROM (SELECT artist, rg FROM credits WHERE left(artist::VARCHAR, 1) = ?) c
                JOIN summaries s ON s.rg = c.rg LEFT JOIN album_stats st ON st.rg = s.rg
                LEFT JOIN core owner ON owner.id = s.artistId
                WHERE NOT s.bootlegOnly
                  AND NOT EXISTS (SELECT 1 FROM artist_albums own WHERE own.artist = c.artist AND own.rg = c.rg)
            ) WHERE rank <= {APPEARS_ON_LIMIT} GROUP BY artist
        """, [bucket])
    track_pieces(con)
    con.execute("""
        CREATE OR REPLACE TABLE piece_similar AS
        SELECT n.artist, to_json(list(struct_pack(id := n."similar", name := coalesce(c.name, n.name), score := round(n.score, 1), image := c.image, genres := coalesce(c.genres, [])) ORDER BY n.rank)) AS similar
        FROM neighbours n LEFT JOIN core c ON c.id = n."similar" GROUP BY n.artist
    """)
    log("artists: pieces built")


def check_limit(stage: str, changed: int, limit: int, bulk: bool) -> None:
    if bulk or changed <= limit:
        return
    message = (f"{stage}: {changed} changes exceed the limit of {limit}. Nothing sent for this stage. "
               "Review with DRY_RUN=1 or publish with ALLOW_BULK=1.")
    log(message)
    send_gotify("AurralBrainz publish held", message)
    raise SystemExit(HELD_EXIT)


class Publisher:
    def __init__(self, dry_run: bool):
        self.dry_run = dry_run
        seed = os.environ.get("ORIGIN_SEED_DB")
        if not dry_run and not seed and not origin_enabled():
            raise RuntimeError("Configure ORIGIN_SSH or ORIGIN_LOCAL_DIR before publishing")
        self.bulk = os.environ.get("ALLOW_BULK") == "1"
        self.state = sqlite3.connect(work / "published.db")
        self.state.execute("CREATE TABLE IF NOT EXISTS files (key TEXT PRIMARY KEY, hash TEXT NOT NULL)")
        self.zdict = None if dry_run else load_zdict(work, work / "build.duckdb")
        self.seed_db = open_seed_docs_db(Path(seed), self.zdict) if seed and not dry_run else None
        self.sample = Writer(work / "sample.jsonl") if dry_run else None
        self.docs: list[tuple[str, bytes, int, str]] = []
        self.aliases: list[tuple[str, str]] = []
        self.hashes: list[tuple[str, str]] = []
        self.changed = 0
        self.uploaded = 0
        self.deltas: list[tuple[Path, list[tuple[str, str]]]] = []
        (work / "tmp").mkdir(exist_ok=True)
        self.staging = tempfile.TemporaryDirectory(dir=work / "tmp")

    def add(self, path: str, document: dict, aliases: list[str] = ()) -> None:
        raw = json.dumps(document, separators=(",", ":"), ensure_ascii=False).encode()
        digest = hashlib.sha1(raw).hexdigest()
        canonical = f"{VERSION}/{path}"
        alias_keys = [f"{canonical.rsplit('/', 1)[0]}/{alias}" for alias in aliases if alias]
        for key in (canonical, *alias_keys):
            if self.seed_db is None:
                known = self.state.execute("SELECT hash FROM files WHERE key = ?", (key,)).fetchone()
                if known == (digest,):
                    continue
            self.changed += 1
            if self.dry_run:
                if self.changed <= 50:
                    self.sample.write({"key": key, "bytes": len(raw), "doc": document})
                continue
            if self.seed_db is None and not self.bulk and self.changed > UPLOAD_LIMIT:
                continue
            if key == canonical:
                body, codec = compress_doc(raw, self.zdict)
                self.docs.append((key, body, codec, digest))
            else:
                self.aliases.append((key, canonical))
            self.hashes.append((key, digest))
        if len(self.hashes) >= (UPLOAD_BATCH if self.seed_db is not None else ORIGIN_DELTA_BATCH):
            self.flush()

    def flush(self) -> None:
        if not self.hashes:
            return
        if self.seed_db is not None:
            self.seed_db.executemany("INSERT OR REPLACE INTO docs VALUES (?, ?, ?, ?)", self.docs)
            self.seed_db.executemany("INSERT OR REPLACE INTO aliases VALUES (?, ?)", self.aliases)
            self.seed_db.commit()
            self.record(self.hashes)
        else:
            path = Path(self.staging.name) / f"{len(self.deltas)}.sqlite"
            write_docs_delta(path, self.docs, self.aliases)
            if self.bulk:
                self.push(path, self.hashes)
            else:
                self.deltas.append((path, self.hashes))
        self.docs.clear()
        self.aliases.clear()
        self.hashes = []

    def record(self, hashes: list[tuple[str, str]]) -> None:
        if os.environ.get("SKIP_STATE_UPDATE") != "1":
            self.state.executemany("INSERT OR REPLACE INTO files VALUES (?, ?)", hashes)
            self.state.commit()
        self.uploaded += len(hashes)

    def push(self, path: Path, hashes: list[tuple[str, str]]) -> None:
        push_delta("docs", path)
        self.record(hashes)
        path.unlink()

    def finish(self, stage: str) -> None:
        try:
            if self.dry_run:
                log(f"{stage}: {self.changed} changes (dry run)")
                return
            if self.seed_db is None:
                check_limit(stage, self.changed, UPLOAD_LIMIT, self.bulk)
            self.flush()
            for path, hashes in self.deltas:
                self.push(path, hashes)
            if os.environ.get("SKIP_STATE_UPDATE") != "1":
                self.state.commit()
        finally:
            self.state.close()
            if self.seed_db is not None:
                self.seed_db.close()
            if self.sample is not None:
                self.sample.close()
            self.staging.cleanup()


def publish_artists(publisher: Publisher, only: set[str] | None) -> None:
    con = connect()
    if publisher.dry_run:
        con.begin()
    if not os.environ.get("SKIP_PIECES"):
        artist_pieces(con)
    count = 0
    start_bucket = os.environ.get("START_BUCKET", "0").lower()
    for bucket in "0123456789abcdef":
        if bucket < start_bucket:
            continue
        cursor = con.execute("""
            WITH c AS (SELECT id, image, doc FROM core WHERE left(id::VARCHAR, 1) = ?),
                 s AS (SELECT artist, listeners FROM artist_stats WHERE left(artist::VARCHAR, 1) = ?),
                 a AS (SELECT artist, albums FROM piece_albums WHERE left(artist::VARCHAR, 1) = ?),
                 p AS (SELECT artist, appears FROM piece_appears WHERE left(artist::VARCHAR, 1) = ?),
                 t AS (SELECT artist, tracks FROM piece_tracks WHERE left(artist::VARCHAR, 1) = ?),
                 n AS (SELECT artist, "similar" FROM piece_similar WHERE left(artist::VARCHAR, 1) = ?)
            SELECT c.id::VARCHAR, c.image, c.doc, shown(s.listeners), a.albums, p.appears, t.tracks, n."similar"
            FROM c LEFT JOIN s ON s.artist = c.id LEFT JOIN a ON a.artist = c.id
            LEFT JOIN p ON p.artist = c.id LEFT JOIN t ON t.artist = c.id LEFT JOIN n ON n.artist = c.id
        """, [bucket] * 6)
        while rows := cursor.fetchmany(5000):
            for mbid, image, doc, listeners, albums, appears, tracks, similar in rows:
                if only is not None and mbid not in only:
                    continue
                document = json.loads(doc)
                old_ids = document.pop("oldIds")
                appears_on = [{**entry["album"], "artistId": entry["artistId"], "artistName": entry["artistName"]}
                              for entry in json.loads(appears or "[]")]
                document.update(
                    images=single_artist_images(image),
                    listeners=listeners,
                    albums=json.loads(albums or "[]"),
                    appearsOn=appears_on,
                    topTracks=json.loads(tracks or "[]"),
                    similar=json.loads(similar or "[]"),
                )
                publisher.add(f"artist/{mbid}", document, old_ids)
                count += 1
            log(f"artists: {count} written, {publisher.changed} changed")
    con.close()
    publisher.finish("artists")
    log(f"artists: {publisher.uploaded} uploads")


def album_document(album: dict, names: dict[str, str]) -> dict:
    artists = []
    known_names_by_id: dict[str, set[str]] = {}
    for a in album.get("artists") or []:
        resolved_artist, extra_artist_aliases = preferred_name(a.get("artistname"), a.get("englishname"), names.get(a["id"]))
        artist_aliases = clean_list([*(a.get("artistaliases") or []), *extra_artist_aliases])
        artists.append({
            "id": a["id"], "name": resolved_artist,
            "sortName": clean(a.get("sortname") or resolved_artist),
            "aliases": artist_aliases, "disambiguation": clean(a.get("disambiguation")),
        })
        known_names_by_id[a["id"]] = {
            n.lower() for n in [resolved_artist, clean(a.get("artistname")), names.get(a["id"], ""), *artist_aliases] if n
        }
    primary = clean(album.get("artistid"))
    artists.sort(key=lambda a: (a["id"] != primary, a["name"].lower(), a["id"]))
    local = {a["id"]: a["name"] for a in artists}
    resolved_title, extra_title_aliases = preferred_name(album.get("title"), album.get("englishtitle"))
    album_aliases = clean_list([*(album.get("aliases") or []), *extra_title_aliases])
    album_images = images(album.get("images"))
    releases = []
    for release in sorted(album.get("releases") or [], key=lambda r: (release_date(r.get("releasedate")) or "9999", r["id"])):
        tracks = []
        for track in sorted(release.get("tracks") or [], key=lambda t: (t.get("mediumnumber") or 0, t.get("trackposition") or 0, t.get("id") or "")):
            resolved_track, extra_track_aliases = preferred_name(track.get("trackname"), track.get("englishname"), track.get("recordingname"))
            entry = {
                "id": clean(track.get("id")), "recordingId": clean(track.get("recordingid")),
                "oldRecordingIds": clean_list(track.get("oldrecordingids")), "title": resolved_track,
                "trackNumber": track.get("trackposition"), "trackPosition": track.get("trackposition"),
                "mediumNumber": track.get("mediumnumber"), "durationMs": track.get("durationms"),
                "artistId": clean(track.get("artistid")) or None,
            }
            if extra_track_aliases:
                entry["nativeTitle"] = extra_track_aliases[0]
            credits = localize_credits(track.get("credits") or [], names, local)
            artist_known = known_names_by_id.get(entry["artistId"] or "", set())
            credit_name = clean(credits[0].get("name")) if len(credits) == 1 else ""
            plain = (
                len(credits) == 1
                and credits[0]["id"] == entry["artistId"]
                and (credit_name == names.get(entry["artistId"], local.get(entry["artistId"])) or credit_name.lower() in artist_known)
            )
            if credits and not plain:
                entry["credits"] = credits
            tracks.append(entry)
        release_labels = []
        seen_release_labels: set[tuple[str, str]] = set()
        for entry in release.get("labels") or []:
            if not isinstance(entry, dict):
                continue
            lid = clean(entry.get("Id") or entry.get("id"))
            lname = clean(entry.get("Name") or entry.get("name"))
            cat = clean(entry.get("CatalogNumber") or entry.get("catalogNumber")) or None
            if not lid or not lname:
                continue
            dedup_key = (lid, cat or "")
            if dedup_key in seen_release_labels:
                continue
            seen_release_labels.add(dedup_key)
            item = {"id": lid, "name": lname}
            if cat:
                item["catalogNumber"] = cat
            release_labels.append(item)
        release_doc = {
            "id": release["id"], "title": clean(release.get("title")), "status": clean(release.get("status")) or None,
            "country": clean_list(release.get("country")), "label": clean_list(release.get("label")),
            "media": [{"format": clean(m.get("Format")), "name": clean(m.get("Name")), "position": m.get("Position")}
                      for m in release.get("media") or []],
            "trackCount": release.get("track_count"), "tracks": tracks,
            "releaseDate": release_date(release.get("releasedate")), "disambiguation": clean(release.get("disambiguation")),
        }
        if release_labels:
            release_doc["labels"] = release_labels
        releases.append(release_doc)
    return {
        "id": album["id"], "title": resolved_title,
        "artistId": clean(album.get("artistid")) or (artists[0]["id"] if artists else None), "artists": artists,
        "type": clean(album.get("type")) or "Album", "secondaryTypes": clean_list(album.get("secondarytypes")),
        "releaseDate": release_date(album.get("releasedate")), "genres": clean_list(album.get("genres")),
        "aliases": album_aliases, "overview": clean(album.get("overview")),
        "images": album_images, "cover": album_cover(album_images), "links": links(album.get("links")),
        "artworkLinks": clean_list(canonical_release(album.get("releases") or []).get("artworklinks")),
        "releases": releases, "rating": rating(album.get("rating")),
    }


def publish_albums(publisher: Publisher, only: set[str] | None) -> None:
    con = connect()
    if publisher.dry_run:
        con.begin()
    con.execute('ALTER TABLE album_docs ADD COLUMN IF NOT EXISTS "tracks_digest" VARCHAR')
    con.execute(f"""
        CREATE OR REPLACE TABLE piece_album_tracks AS
        WITH listened AS (
            SELECT r.rg, r.recording, st.listeners, max(st.listeners) OVER (PARTITION BY r.rg) AS top
            FROM recordings r JOIN recording_stats st ON st.recording = r.recording
            WHERE st.listeners * 2 >= {POPULAR_TRACKS_FLOOR}
        ), candidates AS (
            SELECT rg, recording, count(*) OVER (PARTITION BY rg ORDER BY listeners DESC) AS reach
            FROM listened WHERE top >= {POPULAR_TRACKS_FLOOR} AND listeners * 2 >= top
                AND rg IN (SELECT rg FROM recordings GROUP BY rg HAVING count(*) >= {POPULAR_TRACKS_MIN})
        )
        SELECT rg, list(recording::VARCHAR ORDER BY recording) AS tracks, md5(string_agg(recording::VARCHAR, ',' ORDER BY recording)) AS digest
        FROM candidates WHERE reach <= {POPULAR_TRACKS_MAX} GROUP BY rg
    """)
    full_publish = os.environ.get("FULL_PUBLISH") == "1" or publisher.seed_db is not None
    where_clause = "" if full_publish else "WHERE d.dirty OR shown(d.listeners) IS DISTINCT FROM shown(s.listeners) OR d.tracks_digest IS DISTINCT FROM t.digest"
    cursor = con.execute(f"""
        SELECT d.rg::VARCHAR, d.doc, d.aliases, shown(s.listeners), t.tracks
        FROM album_docs d LEFT JOIN album_stats s ON s.rg = d.rg LEFT JOIN piece_album_tracks t ON t.rg = d.rg
        {where_clause}
    """)
    done: list[tuple[str, int]] = []
    count = 0
    while rows := cursor.fetchmany(5000):
        for rg, doc, aliases, listeners, tracks in rows:
            if only is not None and rg not in only:
                continue
            document = json.loads(doc)
            document.pop("artworkLinks", None)
            document["listeners"] = listeners
            popular = set(tracks or ())
            for release in document["releases"]:
                for track in release["tracks"]:
                    if track["recordingId"] in popular:
                        track["popular"] = True
            publisher.add(f"album/{rg}", document, aliases)
            count += 1
            if publisher.seed_db is None and not publisher.dry_run:
                done.append((rg, listeners))
        log(f"albums: {count} written, {publisher.changed} changed")
    publisher.finish("albums")
    log(f"albums: {publisher.uploaded} uploads")
    if not publisher.dry_run and done:
        con.execute("CREATE OR REPLACE TEMP TABLE done (rg VARCHAR, listeners BIGINT)")
        con.executemany("INSERT INTO done VALUES (?, ?)", done)
        con.execute("""
            UPDATE album_docs SET listeners = done.listeners, tracks_digest = t.digest, dirty = false
            FROM done LEFT JOIN piece_album_tracks t ON t.rg::VARCHAR = done.rg
            WHERE album_docs.rg::VARCHAR = done.rg
        """)
    con.close()


def publish_genres(publisher: Publisher) -> None:
    counts_path, subgenres_path = asyncio.run(export_genres(work / "genres"))
    con = connect()
    rows = genre_artists(con, counts_path, subgenres_path, GENRE_ARTISTS_LIMIT)
    index = []
    ranked = {}
    for genre, artists in sorted(rows):
        key = genre_key(genre)
        if not key or key in ranked:
            continue
        members = json.loads(artists)
        ranked[key] = (genre, members)
        publisher.add(f"genre/{quote(key)}", {"name": genre, "artists": members})
        index.append({"key": key, "name": genre, "artists": len(members)})
    publisher.add("genres", {"genres": sorted(index, key=lambda g: g["name"].lower())})
    today = datetime.now(timezone.utc).date()
    pools = genre_pools(con, {
        key: (name, [a for a in members if a["id"] not in PLACEHOLDER_ARTISTS])
        for key, (name, members) in ranked.items()
    })
    for genre in pools.values():
        publisher.add(f"playlist-pools/{genre.key}", {"artists": genre.artists})
    images = {a["id"]: a["image"] for _, members in ranked.values() for a in members}
    catalog = Catalog(publisher, today, images)
    holidays = holiday_songs(con, today, PLACEHOLDER_ARTISTS) if pools else ()
    for selections in (
        genre_editions(pools, today),
        crossovers(pools, today),
        calendar_editions(pools, today, holidays),
        timely_editions(con, pools, root / "lb" / "recent", today, PLACEHOLDER_ARTISTS),
    ):
        for edition in selections:
            catalog.add(edition)
    catalog.finish(pools)
    kinds = Counter(entry["kind"] for entry in catalog.entries.values())
    breakdown = ", ".join(f"{count} {kind}" for kind, count in sorted(kinds.items()))
    log(f"playlists: {len(pools)} genres, {len(catalog.entries)} editions ({breakdown}), {len(catalog.members)} featured artists")
    con.close()
    publisher.finish("genres")
    log(f"genres: {len(index)} written, {publisher.uploaded} uploads")


def publish_fresh(publisher: Publisher) -> None:
    con = connect()
    rows = con.execute(f"""
        SELECT s.rg::VARCHAR, s.title, s.type, s.secondaryTypes, s.releaseStatuses, s.firstReleaseDate, s.cover,
               list_filter(s.artistIds, lambda id: id <> '{VARIOUS_ARTISTS}'::UUID)::VARCHAR[] AS artists, coalesce(c.name, '')
        FROM summaries s LEFT JOIN core c ON c.id = s.artistId
        WHERE NOT s.bootlegOnly AND s.type IN {FRESH_RELEASE_TYPES} AND length(s.firstReleaseDate) = 10
          AND s.firstReleaseDate BETWEEN (current_date - {FRESH_RELEASE_DAYS})::VARCHAR AND (current_date + {FRESH_RELEASE_DAYS})::VARCHAR
          AND len(artists) > 0
        ORDER BY s.firstReleaseDate DESC, s.rg
    """).fetchall()
    con.close()
    releases = [{"id": rg, "title": title, "type": kind, "secondaryTypes": secondary, "releaseStatuses": statuses, "releaseDate": date,
                 "cover": cover, "artistIds": artists, "artistName": name}
                for rg, title, kind, secondary, statuses, date, cover, artists, name in rows]
    publisher.add("fresh-releases", {"days": FRESH_RELEASE_DAYS, "releases": releases})
    publisher.finish("fresh")
    log(f"fresh: {len(releases)} releases, {publisher.uploaded} uploads")


def build_pool_stats(con: duckdb.DuckDBPyConnection) -> dict:
    artist_total, total_weight = con.execute(
        "SELECT count(*)::BIGINT, coalesce(sum(listeners), 0)::BIGINT FROM artist_stats WHERE listeners >= 10"
    ).fetchone()
    percentiles: list[dict] = []
    buckets: list[dict] = []
    if total_weight > 0:
        pct_values = ", ".join(f"({p})" for p in POOL_PERCENTILES)
        pct_rows = con.execute(f"""
            WITH ordered AS (
                SELECT listeners,
                       sum(listeners) OVER (ORDER BY listeners, artist) AS cum,
                       sum(listeners) OVER () AS total
                FROM artist_stats
                WHERE listeners >= 10
            )
            SELECT t.p, shown(min(ordered.listeners)) AS listeners
            FROM (VALUES {pct_values}) AS t(p)
            JOIN ordered ON ordered.cum * 100 >= ordered.total * t.p
            GROUP BY t.p
            ORDER BY t.p
        """).fetchall()
        percentiles = [{"p": int(p), "listeners": int(val)} for p, val in pct_rows]

        bucket_rows = dict(con.execute("""
            SELECT
                CASE
                    WHEN listeners < 50 THEN 0
                    WHEN listeners < 200 THEN 1
                    WHEN listeners < 1000 THEN 2
                    WHEN listeners < 5000 THEN 3
                    WHEN listeners < 25000 THEN 4
                    WHEN listeners < 100000 THEN 5
                    ELSE 6
                END AS idx,
                sum(listeners)::DOUBLE AS weight
            FROM artist_stats
            WHERE listeners >= 10
            GROUP BY idx
        """).fetchall())
        for idx, (low, high) in enumerate(POOL_LISTENER_BUCKETS):
            buckets.append({
                "min": low,
                "max": high,
                "share": round(float(bucket_rows.get(idx, 0.0)) / float(total_weight), 4),
            })

    median_listeners = next((row["listeners"] for row in percentiles if row["p"] == 50), 0)

    genre_rows = con.execute(f"""
        WITH tagged AS (
            SELECT st.listeners::DOUBLE / len(c.genres) AS weight, unnest(c.genres) AS genre
            FROM core c
            JOIN artist_stats st ON st.artist = c.id
            WHERE st.listeners >= 10 AND len(c.genres) > 0
        ),
        grouped AS (
            SELECT genre, sum(weight) AS weight
            FROM tagged
            GROUP BY genre
        ),
        total AS (
            SELECT sum(weight) AS total FROM grouped
        )
        SELECT g.genre, g.weight / t.total AS share
        FROM grouped g, total t
        WHERE t.total > 0
        ORDER BY share DESC, g.genre
    """).fetchall()
    merged_genres: dict[str, dict] = {}
    for name, share in genre_rows:
        key = genre_key(name)
        if not key:
            continue
        existing = merged_genres.get(key)
        if existing:
            existing["share"] += float(share)
        else:
            merged_genres[key] = {"key": key, "name": name, "share": float(share)}
    genres = [
        {"key": item["key"], "name": item["name"], "share": round(item["share"], 5)}
        for item in sorted(merged_genres.values(), key=lambda g: (-g["share"], g["key"]))[:POOL_GENRES_LIMIT]
        if round(item["share"], 5) > 0
    ]

    decade_rows = con.execute("""
        WITH dated AS (
            SELECT (TRY_CAST(left(s.firstReleaseDate, 4) AS INTEGER) // 10) * 10 AS decade,
                   st.listeners::DOUBLE AS weight
            FROM summaries s
            JOIN album_stats st ON st.rg = s.rg
            WHERE NOT s.bootlegOnly
              AND st.listeners >= 10
              AND length(s.firstReleaseDate) >= 4
              AND TRY_CAST(left(s.firstReleaseDate, 4) AS INTEGER) BETWEEN 1950 AND year(current_date)
        ),
        grouped AS (
            SELECT decade, sum(weight) AS weight
            FROM dated
            GROUP BY decade
        ),
        total AS (
            SELECT sum(weight) AS total FROM grouped
        )
        SELECT g.decade, round(g.weight / t.total, 4) AS share
        FROM grouped g, total t
        WHERE t.total > 0
        ORDER BY g.decade
    """).fetchall()
    decades = [{"decade": int(decade), "share": float(share)} for decade, share in decade_rows]

    return {
        "version": 1,
        "artists": {
            "total": int(artist_total),
            "medianListeners": int(median_listeners),
            "percentiles": percentiles,
            "buckets": buckets,
        },
        "genres": genres,
        "decades": decades,
    }


def publish_pool_stats(publisher: Publisher) -> None:
    con = connect()
    doc = build_pool_stats(con)
    con.close()
    publisher.add("pool-stats", doc)
    publisher.finish("pool-stats")
    log(f"pool-stats: {doc['artists']['total']} artists, {len(doc['genres'])} genres, {publisher.uploaded} uploads")


def backup_state() -> None:
    target = root / "state-backup"
    target.mkdir(exist_ok=True)
    for name in ("published.db", "search-state.duckdb", "ids.duckdb", "zdict.bin"):
        if not (work / name).exists():
            continue
        part = target / f"{name}.part"
        if name.endswith(".db"):
            source = sqlite3.connect(f"file:{work / name}?mode=ro", uri=True)
            copy = sqlite3.connect(part)
            source.backup(copy)
            copy.close()
            source.close()
        else:
            shutil.copyfile(work / name, part)
        part.replace(target / name)
        log(f"backup: {name} copied to {target}")


def normalize_wikimedia() -> None:
    db = Enrichment().db
    rows = db.execute("SELECT mbid, images FROM enrichment WHERE images LIKE '%Special:FilePath%'").fetchall()
    enrichment_updated = 0
    for mbid, raw_images in rows:
        items = json.loads(raw_images)
        changed = False
        for item in items:
            url = item.get("Url")
            if isinstance(url, str) and "Special:FilePath" in url:
                direct = origin_url(url)
                if direct and direct != url:
                    item["Url"] = direct
                    changed = True
        if changed:
            db.execute("UPDATE enrichment SET images = ? WHERE mbid = ?", (json.dumps(items, separators=(",", ":"), ensure_ascii=False), mbid))
            enrichment_updated += 1
    db.commit()
    db.close()
    log(f"normalize-wikimedia: updated {enrichment_updated} rows in enrichment.db")

    con = connect()
    core_rows = con.execute("SELECT id::VARCHAR, image, doc FROM core WHERE image LIKE '%Special:FilePath%' OR doc LIKE '%Special:FilePath%'").fetchall()
    batch: list[tuple[str | None, str, str]] = []
    for mbid, image, doc_text in core_rows:
        new_image = origin_url(image) if isinstance(image, str) and "Special:FilePath" in image else image
        doc = json.loads(doc_text)
        doc_changed = False
        for item in doc.get("images") or []:
            url = item.get("url")
            if isinstance(url, str) and "Special:FilePath" in url:
                direct = origin_url(url)
                if direct and direct != url:
                    item["url"] = direct
                    doc_changed = True
        if new_image != image or doc_changed:
            batch.append((new_image, json.dumps(doc, separators=(",", ":"), ensure_ascii=False), mbid))
    if batch:
        con.execute("CREATE OR REPLACE TEMP TABLE wm_fix (image VARCHAR, doc VARCHAR, id UUID)")
        con.executemany("INSERT INTO wm_fix VALUES (?, ?, ?::UUID)", batch)
        con.execute("UPDATE core SET image = wm_fix.image, doc = wm_fix.doc FROM wm_fix WHERE core.id = wm_fix.id")
    con.close()
    log(f"normalize-wikimedia: updated {len(batch)} rows in build.duckdb")


def collapse_artist_images() -> None:
    db = Enrichment().db
    saved_map: dict[str, list[dict]] = {}
    for mbid, raw_images in db.execute("SELECT mbid, images FROM enrichment WHERE images != '[]'").fetchall():
        parsed = images(json.loads(raw_images))
        if parsed:
            saved_map[mbid] = parsed
    db.close()

    con = connect()
    rows = con.execute("SELECT id::VARCHAR, image, doc FROM core WHERE image IS NOT NULL").fetchall()
    batch: list[tuple[str | None, str, str]] = []
    for mbid, current_image, doc_text in rows:
        doc = json.loads(doc_text)
        candidates = list(doc.get("images") or []) + saved_map.get(mbid, [])
        best = best_artist_image(candidates) or current_image
        collapsed = single_artist_images(best)
        if best != current_image or doc.get("images") != collapsed:
            doc["images"] = collapsed
            batch.append((best, json.dumps(doc, separators=(",", ":"), ensure_ascii=False), mbid))
    if batch:
        con.execute("CREATE OR REPLACE TEMP TABLE img_fix (image VARCHAR, doc VARCHAR, id UUID)")
        con.executemany("INSERT INTO img_fix VALUES (?, ?, ?::UUID)", batch)
        con.execute("UPDATE core SET image = img_fix.image, doc = img_fix.doc FROM img_fix WHERE core.id = img_fix.id")
    con.close()
    log(f"collapse-artist-images: updated {len(batch)} rows in build.duckdb")


def send_gotify(title: str, message: str, priority: int = 8) -> None:
    url = os.environ.get("GOTIFY_URL", "").rstrip("/")
    token = os.environ.get("GOTIFY_TOKEN", "")
    if not url or not token:
        return
    import urllib.request
    payload = json.dumps({"title": title, "message": message, "priority": priority}).encode()
    req = urllib.request.Request(
        f"{url}/message",
        data=payload,
        headers={"X-Gotify-Key": token, "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read()
    except Exception as exc:
        log(f"gotify: failed to send alert: {exc}")


def publish_status(state: str, started_at: int, error: str | None = None) -> None:
    import datetime
    if os.environ.get("DRY_RUN") == "1":
        return
    now = int(time.time())
    watermark_path = root / "state" / "watermark"
    watermark = watermark_path.read_text().strip() if watermark_path.exists() else None
    stats_month_path = root / "state" / "stats-month"
    stats_month = stats_month_path.read_text().strip() if stats_month_path.exists() else None

    counts: dict[str, int] | None = None
    try:
        con = duckdb.connect(str(work / "build.duckdb"), read_only=True)
        artists, artists_with_images = con.execute("SELECT count(*), count(image) FROM core").fetchone()
        albums, albums_with_covers = con.execute("SELECT count(*), count(cover) FROM summaries").fetchone()
        tracks = con.execute("SELECT count(*) FROM recordings").fetchone()[0]
        con.close()
        published_files = 0
        published_db = work / "published.db"
        if published_db.exists():
            sdb = sqlite3.connect(f"file:{published_db}?mode=ro", uri=True)
            published_files = sdb.execute("SELECT count(*) FROM files").fetchone()[0]
            sdb.close()
        counts = {
            "artists": int(artists),
            "artistsWithImages": int(artists_with_images),
            "albums": int(albums),
            "albumsWithCovers": int(albums_with_covers),
            "tracks": int(tracks),
            "publishedFiles": int(published_files),
        }
    except Exception as exc:
        log(f"status: skipped duckdb counts: {exc}")

    doc = {
        "status": state,
        "startedAt": started_at,
        "finishedAt": now,
        "durationSeconds": max(0, now - started_at),
        "error": error or None,
        "mbWatermark": watermark,
        "statsMonth": stats_month,
        "counts": counts,
    }
    payload = json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode()
    if os.environ.get("ORIGIN_SEED_DB"):
        seed_path = Path(os.environ["ORIGIN_SEED_DB"])
        zdict = load_zdict(work, work / "build.duckdb")
        sdb = open_seed_docs_db(seed_path, zdict)
        sdb.execute(
            "INSERT OR REPLACE INTO docs VALUES (?, ?, ?, ?)",
            ("_meta/status.json", payload, CODEC_PLAIN, hashlib.sha1(payload).hexdigest()),
        )
        sdb.commit()
        sdb.close()
        log(f"status: wrote _meta/status.json to {seed_path} ({state})")
    elif origin_enabled():
        delta_path = work / "tmp" / f"delta-status-{os.getpid()}.sqlite"
        delta_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            write_docs_delta(
                delta_path,
                [("_meta/status.json", payload, CODEC_PLAIN, hashlib.sha1(payload).hexdigest())],
                [],
            )
            push_delta("docs", delta_path)
            log(f"status: pushed _meta/status.json to origin ({state})")
        finally:
            if delta_path.exists():
                delta_path.unlink()
    if state != "ok":
        send_gotify(
            "AurralBrainz daily pipeline failed",
            f"Run failed after {doc['durationSeconds']}s.\nError: {error or 'unknown'}\nWatermark: {watermark or 'none'}",
            priority=8,
        )
    elif watermark:
        try:
            wm_dt = datetime.datetime.fromisoformat(watermark.replace("Z", "+00:00"))
            lag_hours = (datetime.datetime.now(datetime.timezone.utc) - wm_dt).total_seconds() / 3600
            if lag_hours > 48:
                send_gotify(
                    "AurralBrainz watermark stale",
                    f"MusicBrainz replication watermark is {lag_hours:.1f}h old ({watermark}). Check musicbrainz-docker replication on LXC 202.",
                    priority=6,
                )
        except ValueError:
            pass


if __name__ == "__main__":
    stage = sys.argv[1]
    only = set(Path(os.environ["ONLY"]).read_text().split()) if os.environ.get("ONLY") else None
    dry_run = os.environ.get("DRY_RUN") == "1"
    if stage == "enrich":
        for path in sys.argv[2:]:
            log(f"enrich: {path}: {Enrichment().seed(Path(path))} entries")
    elif stage == "ingest":
        ingest(Path(sys.argv[2]), Path(sys.argv[3]), Path(sys.argv[4]) if len(sys.argv) > 4 else None)
    elif stage == "ingest-labels":
        ingest_labels(Path(sys.argv[2]))
    elif stage == "stats":
        stats(Path(sys.argv[2]))
    elif stage == "artists":
        publish_artists(Publisher(dry_run), only)
    elif stage == "albums":
        publish_albums(Publisher(dry_run), only)
    elif stage == "genres":
        publish_genres(Publisher(dry_run))
    elif stage == "fresh":
        publish_fresh(Publisher(dry_run))
    elif stage == "pool-stats":
        publish_pool_stats(Publisher(dry_run))
    elif stage == "backup":
        backup_state()
    elif stage == "normalize-wikimedia":
        normalize_wikimedia()
    elif stage == "collapse-artist-images":
        collapse_artist_images()
    elif stage == "status":
        publish_status(
            sys.argv[2],
            int(sys.argv[3]) if len(sys.argv) > 3 else int(time.time()),
            sys.argv[4] if len(sys.argv) > 4 else None,
        )
