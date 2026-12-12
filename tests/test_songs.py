import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import UUID

SCRATCH = tempfile.TemporaryDirectory()
os.environ["DATA_DIR"] = os.environ["WORK"] = SCRATCH.name
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "aurral_data"))

import build
import duckdb
import ids
import search_index
import search_sync

ARTIST = str(UUID(int=1))
ALBUMS = {
    "album": ("Album", []),
    "ep": ("EP", []),
    "single": ("Single", []),
    "broadcast": ("Broadcast", []),
    "compilation": ("Album", ["Compilation"]),
    "mix": ("Album", ["Compilation", "DJ-mix", "Mixtape/Street"]),
    "live": ("Album", ["Live"]),
    "soundtrack": ("Album", ["Soundtrack"]),
}
ALBUM_IDS = {name: str(UUID(int=100 + n)) for n, name in enumerate(ALBUMS)}
ALBUM_NAMES = {value: name for name, value in ALBUM_IDS.items()}
ABOVE_THE_LAW = [("edit", "Above the Law", 9000, "mix"), ("original", "Above the Law", 800, "ep")]

CASES = {
    "a DJ-mix edit gives way to the EP version": (ABOVE_THE_LAW, [("original", "ep", 9000)]),
    "a song only on compilations stays": ([("edit", "Dus Bahane", 900, "compilation")], [("edit", "compilation", 900)]),
    "a live version does not replace a compilation": (
        [("studio", "Song", 9000, "compilation"), ("live", "Song", 800, "live")], [("studio", "compilation", 9000)]),
    "a single does not replace a more popular soundtrack": (
        [("film", "Song", 9000, "soundtrack"), ("edit", "Song", 800, "single")], [("film", "soundtrack", 9000)]),
    "a more popular original is untouched": (
        [("original", "Song", 9000, "ep"), ("edit", "Song", 800, "mix")], [("original", "ep", 9000)]),
    "a recording on a compilation and an EP is an EP track": (
        [("one", "Song", 900, "compilation ep")], [("one", "ep", 900)]),
    "a recording on a compilation and a single is a single": (
        [("one", "Song", 900, "compilation single")], [("one", "single", 900)]),
    "a recording on a live album and an EP is an EP track": (
        [("one", "Song", 900, "live ep")], [("one", "ep", 900)]),
    "an unofficial EP does not make a compilation track the album version": (
        [("edit", "Song", 9000, "mix"), ("original", "Song", 800, "~ep compilation")], [("edit", "mix", 9000)]),
    "an album still beats an EP": ([("one", "Song", 900, "album ep")], [("one", "album", 900)]),
    "a broadcast does not beat a compilation": (
        [("one", "Song", 900, "compilation broadcast")], [("one", "compilation", 900)]),
    "an album version nobody played leaves the edit": (
        [("edit", "Song", 9000, "mix"), ("original", "Song", None, "album")], [("edit", "mix", 9000)]),
    "the most listened clean version wins": (
        [("edit", "Song", 9000, "mix"), ("b-side", "Song", 700, "single"), ("original", "Song", 800, "album"),
         ("live", "Song", 8000, "live")], [("original", "album", 9000)]),
    "a song keeps its place in the list": (
        [*ABOVE_THE_LAW, ("other", "Loud Noises", 5000, "ep")], [("original", "ep", 9000), ("other", "ep", 5000)]),
    "a clean version below the search floor still counts": (
        [("edit", "Song", 9000, "mix"), ("original", "Song", 1, "ep")], [("original", "ep", 9000)]),
    "spelling and punctuation do not split a song": (
        [("a", "Rock & Roll!", 900, "ep"), ("b", "rock and roll", 800, "single")], [("a", "ep", 900)]),
    "composed and decomposed accents are one song": (
        [("a", "Café", 900, "ep"), ("b", "Café", 800, "single")], [("a", "ep", 900)]),
    "an emoji does not split a song": (
        [("a", "Love ❤️", 900, "ep"), ("b", "Love", 800, "single")], [("a", "ep", 900)]),
    "a Japanese DJ-mix edit gives way to the EP version": (
        [("a", "夜に駆ける", 900, "mix"), ("b", "夜に駆ける", 800, "ep")], [("b", "ep", 900)]),
}

DIFFERENT_TITLES = {
    "Japanese": ("夜に駆ける", "群青"),
    "Japanese with a shared Latin word": ("夜に駆ける (Acoustic)", "群青 (Acoustic)"),
    "Cyrillic": ("Группа крови", "Звезда по имени Солнце"),
    "Korean": ("봄날", "작은 것들을 위한 시"),
    "Arabic": ("تملي معاك", "نور العين"),
    "Thai vowels": ("กา", "กี"),
    "Hindi vowels": ("की", "का"),
    "punctuation": ("...", "???"),
    "symbols": ("÷", "×"),
    "emoji": ("❤️", "☀️"),
}


def recording_ids(rows: list[tuple]) -> dict[str, str]:
    return {name: str(UUID(int=1000 + n)) for n, name in enumerate(row[0] for row in rows)}


def fill(con: duckdb.DuckDBPyConnection, rows: list[tuple]) -> None:
    for name in ("core", "summaries", "recordings"):
        spec = ", ".join(f'"{column}" {kind}' for column, kind in build.SCHEMAS[name][1].items())
        con.execute(f"CREATE OR REPLACE TABLE {name} ({spec})")
    con.execute("CREATE OR REPLACE TABLE recording_stats (recording UUID, listeners BIGINT)")
    con.execute("INSERT INTO core (id, name) VALUES (?, 'Bad Meets Evil')", [ARTIST])
    for name, (kind, secondary) in ALBUMS.items():
        con.execute("INSERT INTO summaries (rg, title, type, secondaryTypes, bootlegOnly) VALUES (?, ?, ?, ?, false)",
                    [ALBUM_IDS[name], name, kind, secondary])
    known = recording_ids(rows)
    for name, title, listeners, albums in rows:
        for album in albums.split():
            con.execute("INSERT INTO recordings VALUES (?, ?, ?, 200000, ?, ?)",
                        [known[name], title, ALBUM_IDS[album.lstrip("~")], ARTIST, not album.startswith("~")])
        if listeners is not None:
            con.execute("INSERT INTO recording_stats VALUES (?, ?)", [known[name], listeners])


class SongsTest(unittest.TestCase):
    def setUp(self):
        self.con = build.connect()
        self.addCleanup(self.con.close)

    def picks(self, rows: list[tuple]) -> dict[str, list[tuple]]:
        fill(self.con, rows)
        names = {value: name for name, value in recording_ids(rows).items()}
        build.track_pieces(self.con)
        (tracks,) = self.con.execute("SELECT tracks FROM piece_tracks").fetchone()
        path = Path(SCRATCH.name) / "tracks.sqlite"
        search_index.build_tracks_db(self.con, path, search_index.TRACK_MIN_LISTENERS)
        index = sqlite3.connect(path)
        indexed = index.execute("SELECT id, album_id, listeners FROM tracks ORDER BY rowid").fetchall()
        index.close()
        synced = [(row[0], row[5], row[10]) for row in search_sync.iter_duckdb_rows(self.con, "tracks")]
        artist_file = [(track["recordingId"], track["albumId"], track["listeners"]) for track in json.loads(tracks)]
        return {
            source: [(names[recording], ALBUM_NAMES[album], listeners) for recording, album, listeners in found]
            for source, found in (("artist file", artist_file), ("search index", indexed),
                                  ("search sync", sorted(synced, key=lambda row: -row[2])))
        }

    def test_picks(self):
        for label, (rows, expected) in CASES.items():
            for source, found in self.picks(rows).items():
                with self.subTest(label, source=source):
                    self.assertEqual(found, expected)

    def test_different_titles_stay_different_songs(self):
        for label, (first, second) in DIFFERENT_TITLES.items():
            rows = [("first", first, 900, "mix"), ("second", second, 800, "ep")]
            for source, found in self.picks(rows).items():
                with self.subTest(label, source=source):
                    self.assertEqual(found, [("first", "mix", 900), ("second", "ep", 800)])


class UnplayedTest(unittest.TestCase):
    def test_a_floor_of_zero_takes_songs_nobody_played(self):
        rows = [("played", "Rather Be", 900, "album"), ("unplayed", "The Shape of Punk to Come", None, "album")]
        names = {value: name for name, value in recording_ids(rows).items()}
        for floor, expected in ((1, ["played"]), (0, ["played", "unplayed"])):
            con = build.connect()
            self.addCleanup(con.close)
            fill(con, rows)
            path = Path(SCRATCH.name) / "unplayed.sqlite"
            search_index.build_tracks_db(con, path, floor)
            index = sqlite3.connect(path)
            indexed = sorted(names[row[0]] for row in index.execute("SELECT id FROM tracks"))
            listeners = dict(index.execute("SELECT id, listeners FROM tracks").fetchall())
            index.close()
            with mock.patch.object(search_sync, "TRACK_MIN_LISTENERS", floor):
                synced = sorted(names[row[0]] for row in search_sync.iter_duckdb_rows(con, "tracks"))
            with self.subTest(floor=floor):
                self.assertEqual(indexed, expected)
                self.assertEqual(synced, expected)
                if floor == 0:
                    self.assertEqual(listeners[recording_ids(rows)["unplayed"]], 0)
        con = build.connect()
        self.addCleanup(con.close)
        fill(con, rows)
        build.track_pieces(con)
        (tracks,) = con.execute("SELECT tracks FROM piece_tracks").fetchone()
        self.assertEqual([names[track["recordingId"]] for track in json.loads(tracks)], ["played"])


class IdsTest(unittest.TestCase):
    def test_search_and_isrc_agree_when_releases_credit_different_artists(self):
        rows = [
            ("one", "Song", 900, "compilation ep"),
            ("two", "Other", 900, "compilation"),
            ("three", "Third", 900, "ep single"),
        ]
        other = str(UUID(int=2))
        known = recording_ids(rows)
        expected = {
            known["one"]: (other, ALBUM_IDS["ep"]),
            known["two"]: (ARTIST, ALBUM_IDS["compilation"]),
            known["three"]: (ARTIST, ALBUM_IDS["single"]),
        }
        folder = Path(SCRATCH.name)
        (folder / "isrcs.csv").write_text("".join(f"isrc:{name},{recording}\n" for name, recording in known.items()))
        for source in ("deezer_albums", "deezer_artists"):
            (folder / f"{source}.csv").write_text(f"none,{UUID(int=0)}\n")
        with mock.patch.object(build, "work", folder), mock.patch.object(ids, "work", folder):
            con = build.connect()
            fill(con, rows)
            con.execute("INSERT INTO core (id, name) VALUES (?, 'Other artist')", [other])
            con.execute("UPDATE recordings SET artist = ? WHERE rg = ?", [other, ALBUM_IDS["ep"]])
            for order in ("ASC", "DESC"):
                con.execute(f"CREATE OR REPLACE TABLE recordings AS SELECT * FROM recordings ORDER BY rg {order}")
                found = {row[0]: (row[3], row[5]) for row in search_sync.iter_duckdb_rows(con, "tracks")}
                with self.subTest(order=order):
                    self.assertEqual(found, expected)
            con.close()
            con = ids.connect()
            self.addCleanup(con.close)
            ids.collect(con, folder)
        found = con.execute("SELECT key, artist::VARCHAR, album::VARCHAR FROM fresh WHERE recording IS NOT NULL").fetchall()
        self.assertEqual({key: (artist, album) for key, artist, album in found},
                         {f"isrc:{name}": expected[recording] for name, recording in known.items()})


if __name__ == "__main__":
    unittest.main()
