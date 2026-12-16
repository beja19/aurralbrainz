import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "aurral_data"))

import build
import ids
import search_index
import search_sync


class OriginSyncTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.origin = self.root / "origin"
        self.origin.mkdir()
        for module in (build, search_index, search_sync, ids):
            self.enterContext(mock.patch.object(module, "work", self.root))
        self.enterContext(mock.patch.object(build, "ENRICHMENT", self.root / "enrichment.db"))
        self.enterContext(mock.patch.dict(os.environ, ORIGIN_LOCAL_DIR=str(self.origin), ALLOW_BULK="0",
                                          ORIGIN_SEED_DB="", MIN_FREE_BYTES="0", SKIP_STATE_UPDATE="0"))
        self.notify = self.enterContext(mock.patch.object(build, "send_gotify"))

    def query(self, path, sql, params=()):
        db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            return db.execute(sql, params).fetchall()
        finally:
            db.close()

    def state(self, sql):
        with search_sync.connect() as con:
            return con.execute(sql).fetchall()

    def artists(self, names):
        with build.connect() as con:
            con.execute("CREATE OR REPLACE TABLE core (id UUID, name VARCHAR, image VARCHAR, genres VARCHAR[], doc VARCHAR)")
            con.execute("CREATE TABLE IF NOT EXISTS artist_stats (artist UUID, listeners BIGINT)")
            for artist, name in names.items():
                con.execute("INSERT INTO core VALUES (?, ?, NULL, [], '{}')", [artist, name])

    def test_search_guard_counts_deletes_and_replays_unacknowledged_updates(self):
        first, second, third = (str(UUID(int=i)) for i in range(1, 4))
        self.enterContext(mock.patch.object(search_sync, "SEARCH_LIMIT", 2))
        self.enterContext(mock.patch.object(search_sync, "CHUNK_ROWS", 2))
        self.artists({first: "Name", second: "Name", third: "Name"})
        search_sync.sync("artists", dry_run=True)
        self.notify.assert_not_called()
        with self.assertRaises(SystemExit) as held:
            search_sync.sync("artists")
        self.assertEqual(held.exception.code, 3)
        self.notify.assert_called_once()
        self.assertEqual(list((self.root / "tmp").iterdir()), [])
        path = self.origin / "artists.sqlite"
        self.assertFalse(path.exists())
        search_sync.sync("artists", bulk=True)
        self.assertEqual(self.query(path, "SELECT count(*) FROM artists"), [(3,)])
        with mock.patch.object(search_sync, "push_delta") as pushed:
            search_sync.sync("artists")
        pushed.assert_not_called()
        self.artists({})
        with self.assertRaises(SystemExit):
            search_sync.sync("artists")
        self.assertEqual(self.state("SELECT count(*) FROM state.main.artists"), [(3,)])
        self.state(f"DELETE FROM state.main.artists WHERE id = '{second}'")
        self.artists({second: "Renamed"})
        search_sync.sync("artists", bulk=True)
        self.assertEqual(self.query(path, "SELECT id FROM artists JOIN artists_fts f ON artists.rowid=f.rowid WHERE artists_fts MATCH 'renamed'"), [(second,)])
        self.assertEqual(self.query(path, "SELECT id FROM artists"), [(second,)])
        self.assertEqual(self.state("SELECT id FROM state.main.artists"), [(second,)])

    def test_track_sync_sends_what_changed_since_the_seed(self):
        artist, album, first, second = (str(UUID(int=i)) for i in range(1, 5))
        with build.connect() as con:
            con.execute("CREATE TABLE core (id UUID, name VARCHAR, doc VARCHAR)")
            con.execute("INSERT INTO core VALUES (?, 'Artist', '{}')", [artist])
            con.execute("CREATE TABLE summaries AS SELECT ?::UUID rg, 'Album' title, ?::UUID artistId, 'Album' AS type, []::VARCHAR[] secondaryTypes, NULL::VARCHAR cover, false bootlegOnly", [album, artist])
            con.execute("CREATE TABLE recordings (recording UUID, title VARCHAR, rg UUID, durationMs BIGINT, artist UUID, official BOOLEAN)")
            con.execute("CREATE TABLE recording_stats (recording UUID, listeners BIGINT)")
            for recording, title, listeners in ((first, "First", 800), (second, "Second", 900)):
                con.execute("INSERT INTO recordings VALUES (?, ?, ?, 1000, ?, true)", [recording, title, album, artist])
                con.execute("INSERT INTO recording_stats VALUES (?, ?)", [recording, listeners])
        path = self.origin / "tracks.sqlite"
        search_sync.seed("tracks", self.origin)
        self.assertEqual(self.query(path, "SELECT id, title, listeners FROM tracks ORDER BY rowid"),
                         [(second, "Second", 900), (first, "First", 800)])
        self.enterContext(mock.patch.object(search_sync, "SEARCH_LIMIT", 1))
        with mock.patch.object(search_sync, "push_delta") as pushed:
            search_sync.sync("tracks")
        pushed.assert_not_called()
        with build.connect() as con:
            con.execute("UPDATE recordings SET title = 'Renamed' WHERE recording = ?", [second])
        search_sync.sync("tracks")
        self.assertEqual(self.query(path, "SELECT id FROM tracks JOIN tracks_fts f ON tracks.rowid=f.rowid WHERE tracks_fts MATCH 'renamed'"), [(second,)])
        with build.connect() as con:
            con.execute("DELETE FROM recording_stats WHERE recording = ?", [first])
        search_sync.sync("tracks")
        self.assertEqual(self.query(path, "SELECT id FROM tracks"), [(second,)])
        with build.connect() as con:
            con.execute("UPDATE recordings SET title = 'Unsent' WHERE recording = ?", [second])
        search_sync.record_state("tracks")
        with mock.patch.object(search_sync, "push_delta") as pushed:
            search_sync.sync("tracks")
        pushed.assert_not_called()
        with mock.patch.dict(search_sync.SEARCH_FORMAT, {"tracks": 2}):
            search_sync.sync("tracks")
        self.assertEqual(self.query(path, "SELECT title FROM tracks"), [("Unsent",)])

    def album_store(self, artists, releases):
        # artists: {MBID: (name, aliases or None)}; releases: [(release group, title, artist MBID)]
        with build.connect() as con:
            con.execute("CREATE OR REPLACE TABLE core (id UUID, name VARCHAR, image VARCHAR, genres VARCHAR[], doc VARCHAR)")
            con.execute("CREATE OR REPLACE TABLE artist_stats (artist UUID, listeners BIGINT)")
            con.execute("CREATE OR REPLACE TABLE album_stats (rg UUID, listeners BIGINT)")
            con.execute("CREATE OR REPLACE TABLE summaries (rg UUID, title VARCHAR, artistId UUID, type VARCHAR, secondaryTypes VARCHAR[], firstReleaseDate VARCHAR, cover VARCHAR, bootlegOnly BOOLEAN)")
            for artist, (name, aliases) in artists.items():
                doc = json.dumps({"aliases": aliases}) if aliases is not None else "{}"
                con.execute("INSERT INTO core VALUES (?, ?, NULL, [], ?)", [artist, name, doc])
            for rg, title, artist in releases:
                con.execute("INSERT INTO summaries VALUES (?, ?, ?, 'Album', [], '2020-01-01', NULL, false)", [rg, title, artist])

    def test_album_sync_ignores_an_alias_edit_that_never_reaches_the_search_row(self):
        various, hits, oil, diesel = (str(UUID(int=i)) for i in range(1, 5))
        releases = [(hits, "Hits", various), (diesel, "Diesel and Dust", oil)]
        self.album_store({various: ("Various Artists", ["VA"]), oil: ("Midnight Oil", ["Midnight Oil Band"])}, releases)
        path = self.origin / "albums.sqlite"
        search_sync.seed("albums", self.origin)
        self.assertEqual(self.query(path, "SELECT count(*) FROM albums"), [(2,)])
        # Latin aliases on Latin-named artists: neither artist's row carries an alias, so neither changes.
        self.album_store({various: ("Various Artists", ["VA", "Various", "V.A."]),
                          oil: ("Midnight Oil", ["Midnight Oil Band", "Midnight Oil Band AU"])}, releases)
        with mock.patch.object(search_sync, "push_delta") as pushed:
            search_sync.sync("albums")
        pushed.assert_not_called()

    def test_album_sync_pushes_only_the_albums_of_an_artist_whose_effective_aliases_change(self):
        various, hits, oil, diesel = (str(UUID(int=i)) for i in range(1, 5))
        releases = [(hits, "Hits", various), (diesel, "Diesel and Dust", oil)]
        self.album_store({various: ("Various Artists", ["VA"]), oil: ("Midnight Oil", None)}, releases)
        path = self.origin / "albums.sqlite"
        search_sync.seed("albums", self.origin)
        self.album_store({various: ("Various Artists", ["VA", "\u4ed6"]), oil: ("Midnight Oil", None)}, releases)
        with mock.patch.object(search_sync, "push", wraps=search_sync.push) as push:
            search_sync.sync("albums")
            pushed = [row[0] for call in push.call_args_list for row in call.args[2]]
        self.assertEqual(pushed, [hits])
        self.assertEqual(self.query(path, "SELECT folded FROM albums WHERE id = ?", (hits,)), [("\u4ed6 VA",)])

    def test_album_sync_publishes_the_effective_aliases_of_a_mixed_script_artist(self):
        artist, album = str(UUID(int=1)), str(UUID(int=2))
        name = "Sigur R\u00f3s"
        raw = ["Sigur Ros", "\u30b7\u30ac\u30fc\u30fb\u30ed\u30b9", "sigur r\u00f3s", "J\u00f3nsi", "\u30b7\u30ac\u30fc\u30fb\u30ed\u30b9"]
        self.album_store({artist: (name, raw)}, [(album, "Takk\u2026", artist)])
        search_sync.seed("albums", self.origin)
        folded = self.query(self.origin / "albums.sqlite", "SELECT folded FROM albums WHERE id = ?", (album,))[0][0]
        expected = search_index.search_folded(("Takk\u2026", name), (("Takk\u2026", []),),
                                              search_index.credit_aliases(name, json.dumps(raw)))
        self.assertEqual(folded, expected)
        self.assertEqual(folded, "takk \u30b7\u30ac\u30fc\u30ed\u30b9 \u30b7\u30ac\u30fc\u30fb\u30ed\u30b9 J\u00f3nsi")

    def test_format_bump_sends_one_kind_again(self):
        artist, album = str(UUID(int=1)), str(UUID(int=2))
        self.album_store({artist: ("Midnight Oil", None)}, [(album, "Diesel and Dust", artist)])
        search_sync.seed("artists", self.origin)
        search_sync.seed("albums", self.origin)
        with mock.patch.object(search_sync, "push_delta") as pushed:
            search_sync.sync("artists")
            search_sync.sync("albums")
        pushed.assert_not_called()
        with mock.patch.dict(search_sync.SEARCH_FORMAT, {"albums": 3}), \
                mock.patch.object(search_sync, "push_delta") as pushed:
            search_sync.sync("artists")
            pushed.assert_not_called()
            search_sync.sync("albums")
            pushed.assert_called_once()

    def test_label_sync_tracks_the_whole_catalog_and_removal_of_last_release(self):
        label, album, artist = (str(UUID(int=i)) for i in range(1, 4))
        labels = self.root / "input.jsonl"
        def ingest(releases):
            labels.write_text(json.dumps({"t": "label", "v": {"id": label, "name": "Warp", "releasegroups": releases}}))
            build.ingest_labels(labels)

        with build.connect() as con:
            con.execute("CREATE TABLE core (id UUID, name VARCHAR)")
            con.execute("INSERT INTO core VALUES (?, 'First')", [artist])
            con.execute("CREATE TABLE album_stats (rg UUID, listeners BIGINT)")
            con.execute("CREATE TABLE summaries AS SELECT ?::UUID rg, 'Original' title, ?::UUID artistId, 'Album' AS type, []::VARCHAR[] secondaryTypes, NULL::VARCHAR firstReleaseDate, NULL::VARCHAR cover, false bootlegOnly", [album, artist])
        ingest([{"id": album}])
        with mock.patch.object(search_sync, "SEARCH_LIMIT", 0), self.assertRaises(SystemExit):
            search_sync.sync("labels")
        path = self.origin / "labels.sqlite"
        self.assertFalse(path.exists())
        search_sync.sync("labels", bulk=True)
        search_sync.seed("labels", self.root / "seed")
        self.assertEqual(self.query(self.root / "seed" / "labels.sqlite", "SELECT l.name, r.title FROM labels l JOIN label_releases r ON r.label_id = l.id"),
                         [("Warp", "Original")])
        with mock.patch.object(search_sync, "SEARCH_LIMIT", 0):
            search_sync.sync("labels")
        with build.connect() as con:
            con.execute("UPDATE summaries SET title='Corrected', type='EP'")
        search_sync.sync("labels")
        self.assertEqual(self.query(path, "SELECT title, type FROM label_releases"), [("Corrected", "EP")])
        with build.connect() as con:
            con.execute("UPDATE core SET name='Second'")
        search_sync.sync("labels")
        self.assertEqual(self.query(path, "SELECT artist_name FROM label_releases"), [("Second",)])
        snapshot = self.root / "pairs.csv"
        snapshot.write_text(f"{label},{album}\n")
        with build.connect() as con:
            self.assertEqual(build.labels_missing_releases(con, snapshot), set())
            snapshot.write_text(f"{label},{UUID(int=5)}\n")
            self.assertEqual(build.labels_missing_releases(con, snapshot), {label})
        ingest([])
        search_sync.sync("labels")
        self.assertEqual(self.query(path, "SELECT release_count FROM labels"), [(0,)])
        self.assertEqual(self.query(path, "SELECT * FROM label_releases"), [])

    def test_document_limit_holds_all_batches_including_aliases(self):
        self.enterContext(mock.patch.object(build, "UPLOAD_LIMIT", 2))
        self.enterContext(mock.patch.object(build, "ORIGIN_DELTA_BATCH", 1))
        with self.assertRaises(SystemExit) as held:
            publisher = build.Publisher(False)
            publisher.add("artist/a", {"id": "a"})
            publisher.add("artist/b", {"id": "b"}, ["old"])
            publisher.finish("artists")
        self.assertEqual(held.exception.code, 3)
        self.assertFalse((self.origin / "docs.sqlite").exists())
        self.assertEqual(self.query(self.root / "published.db", "SELECT key FROM files"), [])
        with mock.patch.dict(os.environ, ALLOW_BULK="1"):
            publisher = build.Publisher(False)
            publisher.add("artist/a", {"id": "a"})
            publisher.add("artist/b", {"id": "b"}, ["old"])
            publisher.finish("artists")
        self.assertEqual(self.query(self.origin / "docs.sqlite", "SELECT target FROM aliases"), [("v1/artist/b",)])
        self.assertEqual(self.query(self.root / "published.db", "SELECT count(*) FROM files"), [(3,)])

    def test_document_retry_sends_only_unacknowledged_batches(self):
        self.enterContext(mock.patch.object(build, "ORIGIN_DELTA_BATCH", 1))
        push = build.push_delta

        def interrupt(mode, path):
            if (self.origin / "docs.sqlite").exists():
                raise ConnectionError
            return push(mode, path)

        def publish():
            publisher = build.Publisher(False)
            for key in ("a", "b"):
                publisher.add(f"artist/{key}", {"id": key})
            publisher.finish("artists")
            return publisher.uploaded

        with mock.patch.object(build, "push_delta", interrupt), self.assertRaises(ConnectionError):
            publish()
        self.assertEqual(self.query(self.root / "published.db", "SELECT key FROM files"), [("v1/artist/a",)])
        self.assertEqual(publish(), 1)
        self.assertEqual(self.query(self.origin / "docs.sqlite", "SELECT count(*) FROM docs"), [(2,)])

    def test_id_guard_includes_removals_before_pushing_any_chunk(self):
        artist = str(UUID(int=1))
        with build.connect() as db:
            db.execute("CREATE TABLE core AS SELECT ?::UUID AS id", [artist])
            db.execute("CREATE TABLE summaries (rg UUID, type VARCHAR, secondaryTypes VARCHAR[], artistId UUID, bootlegOnly BOOLEAN)")
            db.execute("CREATE TABLE recordings (rg UUID, recording UUID, artist UUID, official BOOLEAN)")
            db.execute("CREATE TABLE recording_stats (recording UUID, listeners BIGINT)")
        with ids.connect() as db:
            db.execute("INSERT INTO sent VALUES ('old', NULL, NULL, uuid())")

        async def export(folder):
            for source in ids.SOURCES:
                (folder / f"{source}.csv").write_text(f"new,{artist}\n")

        with mock.patch.object(ids, "export", export), mock.patch.object(ids, "SEND_LIMIT", 1):
            ids.send(False, True)
            self.assertFalse((self.origin / "tracks.sqlite").exists())
            with self.assertRaises(SystemExit) as held:
                ids.send(False, False)
            self.assertEqual(held.exception.code, 3)
            self.assertFalse((self.origin / "tracks.sqlite").exists())
            ids.send(True, False)
        self.assertEqual(self.query(self.origin / "tracks.sqlite", "SELECT key FROM ids"), [("new",)])
        with ids.connect() as db:
            self.assertEqual(db.execute("SELECT key FROM sent").fetchall(), [("new",)])


class SearchRowTest(unittest.TestCase):
    # A search row's digest is of the query row it is made from. When these rows are meant to change, raise
    # that kind's version in search_sync.SEARCH_FORMAT along with them, so the origin gets every row of the
    # kind again. An album row's artist aliases are the artist's effective aliases, staged by
    # search_index.stage_artist_aliases.
    def test_query_rows_become_these_search_rows_at_these_formats(self):
        self.assertEqual(search_sync.SEARCH_FORMAT, {"artists": 1, "albums": 2, "tracks": 1, "labels": 1})
        sigur_ros = '["\u30b7\u30ac\u30fc\u30fb\u30ed\u30b9"]'
        cases = {
            "artists": (
                ("a1", "Sigur R\u00f3s", "Sigur R\u00f3s", "Group", "", ["post-rock", "", "ambient"],
                 '["Sigur Ros", "sigur r\u00f3s", "\u30b7\u30ac\u30fc\u30fb\u30ed\u30b9"]', None, 412),
                ("a1", "Sigur R\u00f3s", "sigurros", "Sigur R\u00f3s", "Group", "", '["post-rock","ambient"]',
                 '["Sigur Ros","\u30b7\u30ac\u30fc\u30fb\u30ed\u30b9"]', "\u30b7\u30ac\u30fc\u30ed\u30b9", None, 412)),
            "albums": (
                ("b1", "Takk\u2026", "a1", "Sigur R\u00f3s", "Album", [], "2005-09-12", None, 300, sigur_ros, ["Takk"]),
                ("b1", "Takk\u2026", "takk", "a1", "Sigur R\u00f3s", "Album", "[]", "2005-09-12", None,
                 "takk \u30b7\u30ac\u30fc\u30ed\u30b9 \u30b7\u30ac\u30fc\u30fb\u30ed\u30b9", 300)),
            "tracks": (
                ("c1", "Hopp\u00edpolla", "a1", "Sigur R\u00f3s", "b1", "Takk\u2026", "https://cover", 268000, 250, sigur_ros, None),
                ("c1", "Hopp\u00edpolla", "hoppipolla", "a1", "Sigur R\u00f3s", "b1", "Takk\u2026", "https://cover", 268000,
                 "\u30b7\u30ac\u30fc\u30ed\u30b9 \u30b7\u30ac\u30fc\u30fb\u30ed\u30b9", 250)),
            "labels": (
                ("d1", "A$AP Worldwide & Co.", "Production", "US", "", ["ASAP Worldwide", " "], "[]", 3, 90, "digest",
                 ["d0", " ", "d1", "c9"]),
                ("d1", "A$AP Worldwide & Co.", "aapworldwideandco", "Production", "US", "", '["ASAP Worldwide"]', "[]",
                 "aap asap co", 3, 90, ["c9", "d0"])),
        }
        for kind, (source, expected) in cases.items():
            with self.subTest(kind):
                self.assertEqual(len(source), len(search_index.KINDS[kind].columns))
                self.assertEqual(search_index.KINDS[kind].row(source), expected)

