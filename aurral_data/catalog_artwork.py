import argparse
import asyncio
from contextlib import closing
from dataclasses import dataclass
import json
import os
import re
import time
import unicodedata
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import Request, urlopen

from build import Enrichment, connect, is_caa, log

APPLE_HOSTS = {"music.apple.com", "itunes.apple.com"}
DEEZER_HOSTS = {"deezer.com", "www.deezer.com"}
APPLE_IMAGE = re.compile(r"(https://is\d+(?:-ssl)?\.mzstatic\.com/image/thumb/[^?#]+/)100x100(bb\.[a-z]+)")
DEEZER_IMAGE = re.compile(r"https://[\w-]+\.dzcdn\.net/images/(?:artist|cover)/([0-9a-f]+)/[^/?#]+")
DEEZER_PLACEHOLDER_HASHES = {"d41d8cd98f00b204e9800998ecf8427e"}
DAY = 24 * 60 * 60
REQUEST_INTERVAL = 3.1
PROVIDER_INTERVAL = {"deezer": 0.25, "apple": 3.1}
USER_AGENT = "aurral-data/1.0 (https://data.aurral.org)"
DSN = os.environ.get("MUSICBRAINZ_DSN", "postgresql://musicbrainz:musicbrainz@127.0.0.1:5432/musicbrainz_db")
TRAILING_EDITION = re.compile(r"\s*[(\[][^()\[\]]*[)\]]\s*$")
NON_ALNUM = re.compile(r"[^a-z0-9]+")
GENERIC_ALBUM_TITLES = {
    "acoustic",
    "anthology",
    "b sides",
    "best of",
    "collection",
    "demo",
    "demos",
    "ep",
    "greatest hits",
    "live",
    "rarities",
    "remixes",
    "sessions",
    "singles",
    "unplugged",
    "untitled",
}


@dataclass(frozen=True)
class Source:
    kind: str
    provider: str
    identifier: str
    country: str = "us"

    @property
    def endpoint(self):
        if self.provider == "deezer":
            return f"https://api.deezer.com/{self.kind}/{self.identifier}"
        return "https://itunes.apple.com/lookup?" + urlencode({"id": self.identifier, "country": self.country})


def valid_deezer_image(url: object) -> str | None:
    if not isinstance(url, str):
        return None
    match = DEEZER_IMAGE.fullmatch(url)
    if not match or match[1].lower() in DEEZER_PLACEHOLDER_HASHES:
        return None
    return url


def pick_deezer_image(payload: dict, prefix: str) -> str | None:
    for size in ("xl", "big", "medium"):
        if url := valid_deezer_image(payload.get(f"{prefix}_{size}")):
            return url
    return None


def normalize_text(value: object) -> str:
    if not isinstance(value, str):
        return ""
    folded = unicodedata.normalize("NFKD", value)
    plain = "".join(ch for ch in folded if not unicodedata.combining(ch)).lower()
    return NON_ALNUM.sub(" ", plain).strip()


def strip_edition_suffix(value: str) -> str:
    prev = value.strip()
    while True:
        stripped = TRAILING_EDITION.sub("", prev).strip()
        if not stripped or stripped == prev:
            return prev
        prev = stripped


def titles_match(left: str, right: str) -> bool:
    norm_left = normalize_text(left)
    norm_right = normalize_text(right)
    if not norm_left or not norm_right:
        return False
    if norm_left == norm_right:
        return True
    base_left = normalize_text(strip_edition_suffix(left))
    base_right = normalize_text(strip_edition_suffix(right))
    return bool(base_left) and base_left == base_right


def is_distinctive_title(title: str, artist_name: str) -> bool:
    norm = normalize_text(strip_edition_suffix(title))
    return len(norm) >= 6 and norm not in GENERIC_ALBUM_TITLES and norm != normalize_text(artist_name)


def sources(kind: str, links: list[str]) -> list[Source]:
    matches = set()
    for link in links:
        try:
            url = urlsplit(link)
        except ValueError:
            continue
        if url.scheme not in {"http", "https"}:
            continue
        if url.hostname in DEEZER_HOSTS:
            match = re.fullmatch(rf"/(?:[a-z]{{2}}/)?{kind}/([0-9]+)/?", url.path)
            if match:
                matches.add(Source(kind, "deezer", match[1]))
        if kind == "album" and url.hostname in APPLE_HOSTS and "i" not in parse_qs(url.query):
            match = re.fullmatch(r"/(?:([a-z]{2})/)?album/(?:[^/]+/)?(?:id)?([0-9]+)/?", url.path)
            if match:
                matches.add(Source(kind, "apple", match[2], match[1] or "us"))
    return sorted(matches, key=lambda source: (source.provider != "deezer", source.identifier, source.country))


def document_sources(kind: str, doc: dict) -> list[Source]:
    matches = sources(kind, doc.get("artworkLinks") or [])
    if not matches:
        matches = sources(kind, [link["target"] for link in doc.get("links") or []])
    if kind == "artist":
        deezer = [match for match in matches if match.provider == "deezer"]
        if len(deezer) > 5:
            return []
        return sorted(deezer, key=lambda source: int(source.identifier))
    for provider in ("deezer", "apple"):
        if len({match.identifier for match in matches if match.provider == provider}) > 1:
            return []
    return matches


def artwork_url(source: Source, payload: dict) -> str | None:
    if source.provider == "deezer":
        if error := payload.get("error"):
            if error.get("code") in (100, 800):
                return None
            raise ValueError(f"Deezer API error {error.get('code')}")
        if str(payload.get("id")) != source.identifier:
            return None
        return pick_deezer_image(payload, "picture" if source.kind == "artist" else "cover")
    for item in payload["results"]:
        if item.get("wrapperType") == "collection" and str(item.get("collectionId")) == source.identifier:
            url = item.get("artworkUrl100", "")
            match = APPLE_IMAGE.fullmatch(url) if isinstance(url, str) else None
            return f"{match[1]}600x600{match[2]}" if match else None
    return None


def artwork_result(source: Source, payload: dict) -> tuple[str | None, int]:
    url = artwork_url(source, payload)
    fans = int(payload.get("nb_fan") or 0) if (source.provider == "deezer" and source.kind == "artist" and isinstance(payload, dict)) else 0
    return url, fans


def fetch_json(url: str, provider: str = "deezer") -> dict | None:
    request = Request(url)
    if provider == "apple":
        request.add_unredirected_header("User-Agent", USER_AGENT)
    for attempt in range(4):
        try:
            with urlopen(request, timeout=10) as response:
                payload = json.load(response)
            if provider == "deezer" and isinstance(payload, dict) and (error := payload.get("error")):
                code = error.get("code")
                if code in (100, 800):
                    return None
                if code == 4 and attempt < 3:
                    time.sleep(2.0 * (2**attempt))
                    continue
                raise ValueError(f"Deezer API error {code}")
            return payload if isinstance(payload, dict) else None
        except HTTPError as error:
            if error.code == 404:
                return None
            if error.code in (429, 500, 502, 503, 504) and attempt < 3:
                time.sleep(2.0 * (2**attempt))
                continue
            raise
        except (URLError, TimeoutError):
            if attempt < 3:
                time.sleep(2.0 * (2**attempt))
                continue
            raise
    return None


def fetch(source: Source) -> tuple[str | None, int]:
    payload = fetch_json(source.endpoint, source.provider)
    if payload is None:
        return None, 0
    return artwork_result(source, payload)


class MbIdentifierStore:
    def __init__(self, dsn: str = DSN):
        self.dsn = dsn
        self._disabled = False

    def _run(self, coro):
        if self._disabled:
            return {}
        try:
            return asyncio.run(coro)
        except Exception as error:
            self._disabled = True
            log(f"catalog artwork: Postgres identifier lookup disabled ({error})")
            return {}

    def barcodes_for_albums(self, rg_mbids: list[str]) -> dict[str, list[str]]:
        if not rg_mbids or self._disabled:
            return {}

        async def query():
            import asyncpg

            con = await asyncpg.connect(self.dsn, timeout=5, command_timeout=30)
            try:
                rows = await con.fetch(
                    """
                    SELECT rg.gid::text AS rg, r.barcode
                    FROM musicbrainz.release r
                    JOIN musicbrainz.release_group rg ON rg.id = r.release_group
                    LEFT JOIN musicbrainz.release_status rs ON rs.id = r.status
                    WHERE rg.gid = ANY($1::uuid[])
                      AND r.barcode IS NOT NULL
                      AND length(r.barcode) BETWEEN 8 AND 14
                      AND r.barcode ~ '^[0-9]+$'
                    ORDER BY (rs.name = 'Official') DESC NULLS LAST, r.id ASC
                    """,
                    rg_mbids,
                )
            finally:
                await con.close()
            out: dict[str, list[str]] = {}
            for row in rows:
                bucket = out.setdefault(row["rg"], [])
                if row["barcode"] not in bucket and len(bucket) < 2:
                    bucket.append(row["barcode"])
            return out

        return self._run(query())

    def isrcs_for_recordings(self, rec_mbids: list[str]) -> dict[str, list[str]]:
        if not rec_mbids or self._disabled:
            return {}

        async def query():
            import asyncpg

            con = await asyncpg.connect(self.dsn, timeout=5, command_timeout=30)
            try:
                rows = await con.fetch(
                    """
                    SELECT r.gid::text AS recording, upper(i.isrc) AS isrc
                    FROM musicbrainz.isrc i
                    JOIN musicbrainz.recording r ON r.id = i.recording
                    WHERE r.gid = ANY($1::uuid[])
                    ORDER BY i.id ASC
                    """,
                    rec_mbids,
                )
            finally:
                await con.close()
            out: dict[str, list[str]] = {}
            for row in rows:
                bucket = out.setdefault(row["recording"], [])
                if row["isrc"] not in bucket and len(bucket) < 2:
                    bucket.append(row["isrc"])
            return out

        return self._run(query())


def _table_columns(con, table: str) -> set[str]:
    try:
        return {row[0] for row in con.execute(f"DESCRIBE {table}").fetchall()}
    except Exception:
        return set()


def _artist_batch_context(con, mbids: list[str]) -> tuple[dict[str, list[tuple[str, str]]], dict[str, list[str]]]:
    albums: dict[str, list[tuple[str, str]]] = {}
    recordings: dict[str, list[str]] = {}
    if not mbids:
        return albums, recordings
    summary_cols = _table_columns(con, "summaries")
    if {"rg", "title", "artistId", "bootlegOnly"} <= summary_cols:
        has_stats = bool(_table_columns(con, "album_stats"))
        stats_join = "LEFT JOIN album_stats s USING (rg)" if has_stats else ""
        order = "ORDER BY s.listeners DESC NULLS LAST, u.rg" if has_stats else "ORDER BY u.rg"
        for artist_id, rg, title in con.execute(
            f"""
            SELECT u.artistId::VARCHAR, u.rg::VARCHAR, u.title
            FROM summaries u {stats_join}
            WHERE u.artistId IN (SELECT unnest(?::UUID[]))
              AND NOT u.bootlegOnly AND u.title IS NOT NULL
            {order}
            """,
            [mbids],
        ).fetchall():
            albums.setdefault(artist_id, []).append((rg, title))
    rec_cols = _table_columns(con, "recordings")
    if {"recording", "artist"} <= rec_cols:
        has_rec_stats = bool(_table_columns(con, "recording_stats"))
        stats_join = "LEFT JOIN recording_stats rs USING (recording)" if has_rec_stats else ""
        order = "ORDER BY max(rs.listeners) DESC NULLS LAST, r.recording" if has_rec_stats else "ORDER BY r.recording"
        for artist_id, rec_id in con.execute(
            f"""
            SELECT r.artist::VARCHAR, r.recording::VARCHAR
            FROM recordings r {stats_join}
            WHERE r.artist IN (SELECT unnest(?::UUID[]))
            GROUP BY r.artist, r.recording
            {order}
            """,
            [mbids],
        ).fetchall():
            bucket = recordings.setdefault(artist_id, [])
            if len(bucket) < 4:
                bucket.append(rec_id)
    return albums, recordings


def _album_batch_recordings(con, rgs: list[str]) -> dict[str, list[str]]:
    recordings: dict[str, list[str]] = {}
    if not rgs or not ({"recording", "rg"} <= _table_columns(con, "recordings")):
        return recordings
    has_rec_stats = bool(_table_columns(con, "recording_stats"))
    stats_join = "LEFT JOIN recording_stats rs USING (recording)" if has_rec_stats else ""
    order = "ORDER BY max(rs.listeners) DESC NULLS LAST, r.recording" if has_rec_stats else "ORDER BY r.recording"
    for rg, rec_id in con.execute(
        f"""
        SELECT r.rg::VARCHAR, r.recording::VARCHAR
        FROM recordings r {stats_join}
        WHERE r.rg IN (SELECT unnest(?::UUID[]))
        GROUP BY r.rg, r.recording
        {order}
        """,
        [rgs],
    ).fetchall():
        bucket = recordings.setdefault(rg, [])
        if len(bucket) < 4:
            bucket.append(rec_id)
    return recordings


def _fetch_docs(con, kind: str, mbids: list[str]) -> dict[str, dict]:
    if not mbids:
        return {}
    if kind == "artist":
        rows = con.execute(
            "SELECT id::VARCHAR, doc FROM core WHERE id IN (SELECT unnest(?::UUID[]))",
            [mbids],
        ).fetchall()
    else:
        rows = con.execute(
            "SELECT rg::VARCHAR, doc FROM album_docs WHERE rg IN (SELECT unnest(?::UUID[]))",
            [mbids],
        ).fetchall()
    return {mbid: json.loads(doc_text) for mbid, doc_text in rows}


def candidates(con, kind: str):
    if kind == "artist":
        return con.execute("""
            SELECT c.id::VARCHAR, c.image FROM core c
            LEFT JOIN artist_stats s ON s.artist = c.id
            WHERE (
              c.image IS NULL
              OR NOT contains(c.image, 'dzcdn.net/')
              OR contains(c.image, 'd41d8cd98f00b204e9800998ecf8427e')
              OR contains(c.image, '/artist//')
            )
              AND (s.listeners > 0 OR contains(c.doc, 'deezer.com/'))
            ORDER BY s.listeners DESC NULLS LAST, c.id
        """)
    return con.execute("""
        SELECT d.rg::VARCHAR, summaries.cover FROM album_docs d JOIN summaries USING (rg)
        LEFT JOIN album_stats s USING (rg)
        WHERE NOT summaries.bootlegOnly
          AND (
            (summaries.cover IS NULL AND (s.listeners > 0 OR contains(d.doc, 'deezer.com/') OR contains(d.doc, 'apple.com/')))
            OR (contains(summaries.cover, 'coverartarchive.org/') AND s.listeners > 0)
            OR contains(summaries.cover, 'd41d8cd98f00b204e9800998ecf8427e')
            OR contains(summaries.cover, '/cover//')
          )
        ORDER BY (
            summaries.cover IS NOT NULL
            AND NOT contains(summaries.cover, 'd41d8cd98f00b204e9800998ecf8427e')
            AND NOT contains(summaries.cover, '/cover//')
        ), s.listeners DESC NULLS LAST, d.rg
    """)


class _Budget:
    def __init__(self, limit: int, max_seconds: float, pause):
        self.limit = limit
        self.remaining = limit
        self.deadline = (time.monotonic() + max_seconds) if max_seconds > 0 else None
        self.pause = pause
        self.last_request: dict[str, float] = {}
        self.unavailable: set[str] = set()

    @property
    def exhausted(self) -> bool:
        if self.remaining <= 0:
            return True
        return self.deadline is not None and time.monotonic() >= self.deadline

    @property
    def used(self) -> int:
        return self.limit - self.remaining

    def pace(self, provider: str) -> None:
        interval = PROVIDER_INTERVAL.get(provider, REQUEST_INTERVAL)
        prev_ts = self.last_request.get(provider)
        if prev_ts is not None:
            wait = interval - (time.monotonic() - prev_ts)
            if wait > 0:
                self.pause(wait)
        self.last_request[provider] = time.monotonic()
        self.remaining -= 1


def _call_deezer(url: str, state: _Budget, json_lookup) -> dict | None:
    if "deezer" in state.unavailable or state.exhausted:
        return None
    state.pace("deezer")
    try:
        return json_lookup(url, "deezer")
    except (URLError, TimeoutError, ValueError, KeyError, TypeError, AttributeError) as error:
        state.unavailable.add("deezer")
        log(f"catalog artwork: deezer unavailable ({error})")
        return None


def _resolve_artist_by_upc(artist_name: str, barcodes: list[str], state: _Budget, json_lookup) -> str | None:
    wanted = normalize_text(artist_name)
    if not wanted:
        return None
    for barcode in barcodes[:2]:
        payload = _call_deezer(f"https://api.deezer.com/album/upc:{barcode}", state, json_lookup)
        if not payload:
            continue
        artist = payload.get("artist")
        if not isinstance(artist, dict) or normalize_text(artist.get("name")) != wanted:
            continue
        if url := pick_deezer_image(artist, "picture"):
            return url
    return None


def _resolve_artist_by_isrc(artist_name: str, isrcs: list[str], state: _Budget, json_lookup) -> str | None:
    wanted = normalize_text(artist_name)
    if not wanted:
        return None
    for isrc in isrcs[:2]:
        payload = _call_deezer(f"https://api.deezer.com/track/isrc:{isrc}", state, json_lookup)
        if not payload:
            continue
        artist = payload.get("artist")
        if not isinstance(artist, dict) or normalize_text(artist.get("name")) != wanted:
            continue
        if url := pick_deezer_image(artist, "picture"):
            return url
    return None


def _resolve_artist_by_search(artist_name: str, mb_album_titles: list[str], state: _Budget, json_lookup) -> str | None:
    wanted = normalize_text(artist_name)
    if not wanted or not mb_album_titles:
        return None
    query = urlencode({"q": f'artist:"{artist_name.replace(chr(34), "")}"', "limit": "5"})
    payload = _call_deezer(f"https://api.deezer.com/search/artist?{query}", state, json_lookup)
    if not payload or not isinstance(payload.get("data"), list):
        return None
    matched = [
        item for item in payload["data"]
        if isinstance(item, dict)
        and normalize_text(item.get("name")) == wanted
        and pick_deezer_image(item, "picture")
        and item.get("id")
    ]
    matched.sort(key=lambda item: int(item.get("nb_fan") or 0), reverse=True)
    for candidate in matched[:2]:
        albums_payload = _call_deezer(
            f"https://api.deezer.com/artist/{candidate['id']}/albums?limit=100",
            state,
            json_lookup,
        )
        if not albums_payload or not isinstance(albums_payload.get("data"), list):
            continue
        dz_titles = [
            item.get("title", "")
            for item in albums_payload["data"]
            if isinstance(item, dict) and isinstance(item.get("title"), str)
        ]
        hits = [
            mb_title for mb_title in mb_album_titles
            if any(titles_match(mb_title, dz_title) for dz_title in dz_titles)
        ]
        if len(hits) >= 2 or (len(hits) == 1 and len(mb_album_titles) == 1 and is_distinctive_title(hits[0], artist_name)):
            return pick_deezer_image(candidate, "picture")
    return None


def _resolve_album_by_upc(album_title: str, barcodes: list[str], state: _Budget, json_lookup) -> str | None:
    if not normalize_text(album_title):
        return None
    for barcode in barcodes[:2]:
        payload = _call_deezer(f"https://api.deezer.com/album/upc:{barcode}", state, json_lookup)
        if not payload or not titles_match(album_title, payload.get("title", "")):
            continue
        if url := pick_deezer_image(payload, "cover"):
            return url
    return None


def _resolve_album_by_isrc(album_title: str, isrcs: list[str], state: _Budget, json_lookup) -> str | None:
    if not normalize_text(album_title):
        return None
    for isrc in isrcs[:2]:
        payload = _call_deezer(f"https://api.deezer.com/track/isrc:{isrc}", state, json_lookup)
        if not payload:
            continue
        album = payload.get("album")
        if not isinstance(album, dict) or not titles_match(album_title, album.get("title", "")):
            continue
        if url := pick_deezer_image(album, "cover"):
            return url
    return None


def _resolve_from_links(kind: str, links: list[Source], state: _Budget, lookup, results: dict) -> tuple[str | None, int]:
    retry = 30 * DAY
    artist_hits: list[tuple[int, int, str]] = []
    for source in links:
        if source.provider in state.unavailable:
            retry = DAY
            continue
        if source not in results:
            if state.exhausted:
                return None, 0
            state.pace(source.provider)
            try:
                looked = lookup(source)
                results[source] = looked if isinstance(looked, tuple) else (looked, 0)
            except (URLError, TimeoutError, ValueError, KeyError, TypeError, AttributeError) as error:
                state.unavailable.add(source.provider)
                retry = DAY
                log(f"catalog artwork: {source.provider} unavailable ({error})")
                continue
        url, fans = results[source]
        if url:
            if kind == "artist" and len(links) > 1:
                artist_hits.append((fans, -int(source.identifier), url))
            else:
                return url, retry
    if artist_hits:
        artist_hits.sort(reverse=True)
        return artist_hits[0][2], retry
    return None, retry


def _save_enrichment(db, mbid: str, kind_label: str, saved_images: list[dict], url: str) -> None:
    updated = [img for img in saved_images if img.get("CoverType") != kind_label]
    updated.append({"CoverType": kind_label, "Url": url})
    db.execute(
        """
        INSERT INTO enrichment (mbid, overview, images) VALUES (?, NULL, ?)
        ON CONFLICT (mbid) DO UPDATE SET images = excluded.images
        """,
        (mbid, json.dumps(updated)),
    )
    db.execute("DELETE FROM catalog_artwork_checked WHERE mbid = ?", (mbid,))
    db.commit()


def collect(
    con,
    db,
    kind: str,
    budget: int,
    lookup=fetch,
    pause=time.sleep,
    *,
    json_lookup=None,
    identifiers: MbIdentifierStore | None = None,
    max_seconds: float = 0.0,
):
    updates = []
    results: dict[Source, tuple[str | None, int]] = {}
    state = _Budget(budget, max_seconds, pause)
    now = int(time.time())
    kind_label = "Artist" if kind == "artist" else "Front"
    cursor = candidates(con.cursor(), kind)
    while batch := cursor.fetchmany(100):
        reuse: list[tuple[str, str]] = []
        unchecked_meta: list[tuple[str, str | None, list[dict]]] = []
        exhausted_mid_batch = False
        for mbid, current_url in batch:
            saved = db.execute("SELECT images FROM enrichment WHERE mbid = ?", (mbid,)).fetchone()
            saved_images = json.loads(saved[0]) if saved else []
            if kind == "artist":
                existing = next(
                    (url for image in saved_images if (url := valid_deezer_image(image.get("Url")))),
                    None,
                )
            else:
                existing = next((image["Url"] for image in saved_images if image.get("CoverType") == kind_label), None)
                if existing and "dzcdn.net/" in existing and not valid_deezer_image(existing):
                    existing = None
                if existing and current_url and is_caa(current_url) and not valid_deezer_image(existing):
                    existing = None
            if existing:
                reuse.append((mbid, existing))
                continue
            if state.exhausted:
                exhausted_mid_batch = True
                break
            if db.execute("SELECT 1 FROM catalog_artwork_checked WHERE mbid = ? AND retry_at > ?", (mbid, now)).fetchone():
                continue
            unchecked_meta.append((mbid, current_url, saved_images))

        need_docs = [mbid for mbid, _ in reuse] + [mbid for mbid, _, _ in unchecked_meta]
        docs_by_id = _fetch_docs(con, kind, need_docs)
        for mbid, existing in reuse:
            if mbid in docs_by_id:
                updates.append((mbid, docs_by_id[mbid], existing))
        if exhausted_mid_batch:
            return updates, state.used

        unchecked = [
            (mbid, docs_by_id[mbid], current_url, saved_images)
            for mbid, current_url, saved_images in unchecked_meta
            if mbid in docs_by_id
        ]
        if not unchecked:
            continue

        batch_ids = [mbid for mbid, _, _, _ in unchecked]
        artist_albums: dict[str, list[tuple[str, str]]] = {}
        entity_recordings: dict[str, list[str]] = {}
        barcodes_by_rg: dict[str, list[str]] = {}
        isrcs_by_rec: dict[str, list[str]] = {}
        if json_lookup is not None:
            if kind == "artist":
                artist_albums, entity_recordings = _artist_batch_context(con, batch_ids)
                rg_ids = [rg for pairs in artist_albums.values() for rg, _ in pairs[:3]]
            else:
                entity_recordings = _album_batch_recordings(con, batch_ids)
                rg_ids = batch_ids
            if identifiers is not None:
                barcodes_by_rg = identifiers.barcodes_for_albums(rg_ids)
                rec_ids = [rec for recs in entity_recordings.values() for rec in recs[:4]]
                isrcs_by_rec = identifiers.isrcs_for_recordings(rec_ids)

        for mbid, doc, current_url, saved_images in unchecked:
            if state.exhausted:
                return updates, state.used
            links = document_sources(kind, doc)
            if kind == "album" and current_url and is_caa(current_url):
                links = [s for s in links if s.provider == "deezer"]
            chosen_url, retry = _resolve_from_links(kind, links, state, lookup, results) if links else (None, 30 * DAY)

            if chosen_url is None and json_lookup is not None and "deezer" not in state.unavailable and not state.exhausted:
                if kind == "artist":
                    artist_name = str(doc.get("name") or "")
                    pairs = artist_albums.get(mbid, [])
                    barcodes = [bc for rg, _ in pairs[:3] for bc in barcodes_by_rg.get(rg, [])]
                    isrcs = [isrc for rec in entity_recordings.get(mbid, []) for isrc in isrcs_by_rec.get(rec, [])]
                    chosen_url = (
                        _resolve_artist_by_upc(artist_name, barcodes, state, json_lookup)
                        or _resolve_artist_by_isrc(artist_name, isrcs, state, json_lookup)
                        or _resolve_artist_by_search(artist_name, [t for _, t in pairs], state, json_lookup)
                    )
                else:
                    album_title = str(doc.get("title") or "")
                    barcodes = barcodes_by_rg.get(mbid, [])
                    isrcs = [isrc for rec in entity_recordings.get(mbid, []) for isrc in isrcs_by_rec.get(rec, [])]
                    chosen_url = (
                        _resolve_album_by_upc(album_title, barcodes, state, json_lookup)
                        or _resolve_album_by_isrc(album_title, isrcs, state, json_lookup)
                    )
                if "deezer" in state.unavailable:
                    retry = DAY

            if chosen_url:
                _save_enrichment(db, mbid, kind_label, saved_images, chosen_url)
                updates.append((mbid, doc, chosen_url))
            elif retry > 0 and (links or json_lookup is not None):
                db.execute("INSERT OR REPLACE INTO catalog_artwork_checked VALUES (?, ?)", (mbid, now + retry))
                db.commit()

            all_providers = {"deezer"} if kind == "artist" else {"deezer", "apple"}
            if state.unavailable >= all_providers:
                return updates, state.used
    return updates, state.used


def apply(con, kind, updates):
    if not updates:
        return
    con.begin()
    try:
        for mbid, doc, url in updates:
            if kind == "artist":
                doc["images"] = [{"kind": "Poster", "url": url}]
                con.execute("UPDATE core SET image = ?, doc = ? WHERE id = ?", (url, json.dumps(doc), mbid))
            else:
                existing_images = [img for img in doc.get("images") or [] if img.get("kind") != "Front"]
                existing_images.append({"kind": "Front", "url": url})
                doc["images"] = existing_images
                doc["cover"] = url
                con.execute("UPDATE summaries SET cover = ? WHERE rg = ?", (url, mbid))
                con.execute("UPDATE album_docs SET doc = ?, dirty = true WHERE rg = ?", (json.dumps(doc), mbid))
        con.commit()
    except Exception:
        con.rollback()
        raise


def run(limit: int, kinds: tuple[str, ...] = ("artist", "album"), max_seconds: float = 0.0):
    with closing(Enrichment().db) as db, closing(connect()) as con:
        db.execute("CREATE TABLE IF NOT EXISTS catalog_artwork_checked (mbid TEXT PRIMARY KEY, retry_at INTEGER NOT NULL)")
        identifiers = MbIdentifierStore()
        per_kind_seconds = (max_seconds / len(kinds)) if max_seconds > 0 and kinds else 0.0
        for kind in kinds:
            updates, requested = collect(
                con,
                db,
                kind,
                limit,
                json_lookup=fetch_json,
                identifiers=identifiers,
                max_seconds=per_kind_seconds,
            )
            apply(con, kind, updates)
            log(f"catalog artwork: added {len(updates)} {kind} images from {requested} requests")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=50)
    parser.add_argument("--max-seconds", type=float, default=0.0)
    parser.add_argument("--kind", choices=("all", "artist", "album"), default="all")
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive")
    if args.max_seconds < 0:
        parser.error("--max-seconds must be non-negative")
    kinds = ("artist", "album") if args.kind == "all" else (args.kind,)
    run(args.limit, kinds, args.max_seconds)
