import csv
import json
import os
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
import genres


def artist_id(n: int) -> str:
    return str(UUID(int=n))


def seed(
    con: duckdb.DuckDBPyConnection,
    folder: Path,
    artists: list[tuple[int, str, int]],
    tag_counts: list[tuple[int, str, int]],
    subgenres: list[tuple[str, str]] = (),
) -> tuple[Path, Path]:
    spec = ", ".join(f'"{column}" {kind}' for column, kind in build.SCHEMAS["core"][1].items())
    con.execute(f"CREATE OR REPLACE TABLE core ({spec})")
    con.execute("CREATE OR REPLACE TABLE artist_stats (artist UUID, listeners BIGINT)")
    for n, name, listeners in artists:
        con.execute("INSERT INTO core (id, name, image) VALUES (?, ?, ?)", [artist_id(n), name, f"https://img/{n}.jpg"])
        if listeners is not None:
            con.execute("INSERT INTO artist_stats VALUES (?, ?)", [artist_id(n), listeners])
    counts_path = folder / "artist_genre_counts.csv"
    with counts_path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        for n, genre, count in tag_counts:
            writer.writerow([artist_id(n), genre, count])
    subgenres_path = folder / "genre_subgenres.csv"
    with subgenres_path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        for parent, child in subgenres:
            writer.writerow([parent, child])
    return counts_path, subgenres_path


class GenresTest(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(dir=SCRATCH.name))
        self.con = build.connect()
        self.addCleanup(self.con.close)

    def rank(self, artists, tag_counts, subgenres=(), limit=200) -> dict[str, list[str]]:
        counts_path, subgenres_path = seed(self.con, self.folder, artists, tag_counts, subgenres)
        rows = genres.genre_artists(self.con, counts_path, subgenres_path, limit)
        return {genre: [item["name"] for item in json.loads(members)] for genre, members in rows}

    def test_stray_tags_lose_to_primary_genre_artists(self):
        ranked = self.rank(
            artists=[
                (1, "Nirvana", 32_000),
                (2, "MGMT", 25_000),
                (3, "Rancid", 7_900),
                (4, "Dead Kennedys", 9_100),
            ],
            tag_counts=[
                (1, "Grunge", 69),
                (1, "Punk", 2),
                (2, "Indie Rock", 7),
                (2, "Punk", 1),
                (3, "Punk", 7),
                (3, "Ska Punk", 7),
                (4, "Hardcore Punk", 8),
                (4, "Punk", 5),
            ],
        )
        self.assertEqual(ranked["Punk"], ["Rancid", "Dead Kennedys", "MGMT", "Nirvana"])

    def test_direct_subgenre_lifts_tagged_parent_without_pulling_untagged_artists(self):
        ranked = self.rank(
            artists=[
                (1, "Green Day", 30_000),
                (2, "Ramones", 15_000),
                (3, "AFI", 10_000),
                (4, "NOFX", 7_800),
                (5, "Avril Lavigne", 22_000),
            ],
            tag_counts=[
                (1, "Punk Rock", 36),
                (1, "Punk", 7),
                (2, "Punk Rock", 25),
                (2, "Punk", 6),
                (3, "Punk", 7),
                (4, "Punk Rock", 11),
                (4, "Punk", 1),
                (5, "Pop Punk", 15),
            ],
            subgenres=[("Punk", "Punk Rock"), ("Punk Rock", "Pop Punk")],
        )
        self.assertEqual(ranked["Punk"], ["Green Day", "Ramones", "AFI", "NOFX"])
        self.assertNotIn("Avril Lavigne", ranked["Punk Rock"])
        self.assertNotIn("Avril Lavigne", ranked["Punk"])

    def test_many_sibling_subgenres_do_not_penalize_top_tag(self):
        ranked = self.rank(
            artists=[
                (1, "Kendrick Lamar", 28_000),
                (2, "J. Cole", 14_000),
            ],
            tag_counts=[
                (1, "Hip Hop", 18),
                (1, "West Coast Hip Hop", 18),
                (1, "Conscious Hip Hop", 17),
                (1, "Jazz Rap", 10),
                (2, "Hip Hop", 9),
            ],
        )
        self.assertEqual(ranked["Hip Hop"], ["Kendrick Lamar", "J. Cole"])

    def test_small_artist_gets_subgenre_credit_and_zero_listeners_break_by_affinity(self):
        ranked = self.rank(
            artists=[
                (1, "Local Punk", 0),
                (2, "Stray Band", 0),
                (3, "Small Subgenre", 100),
            ],
            tag_counts=[
                (1, "Punk", 4),
                (2, "Rock", 10),
                (2, "Punk", 1),
                (3, "Punk Rock", 3),
                (3, "Punk", 1),
            ],
            subgenres=[("Punk", "Punk Rock")],
        )
        self.assertEqual(ranked["Punk"], ["Small Subgenre", "Local Punk", "Stray Band"])

    def test_playlist_editions_require_distinct_artists_with_eligible_songs(self):
        paths = seed(
            self.con, self.folder,
            [(n, f"Artist {n}", 1000 - n) for n in range(1, 34)],
            [(n, "Jazz", 10) for n in range(1, 34)]
            + [(n, "Soul Jazz", 10) for n in range(1, 31)]
            + [(n, "Blues", 10) for n in range(2, 32)],
        )
        spec = ", ".join(f'"{column}" {kind}' for column, kind in build.SCHEMAS["summaries"][1].items())
        self.con.execute(f"CREATE OR REPLACE TABLE summaries ({spec})")
        self.con.execute("CREATE OR REPLACE TABLE piece_tracks (artist UUID, tracks JSON)")
        spec = ", ".join(f'"{column}" {kind}' for column, kind in build.SCHEMAS["recordings"][1].items())
        self.con.execute(f"CREATE OR REPLACE TABLE recordings ({spec})")
        self.con.execute("CREATE OR REPLACE TABLE recording_stats (recording UUID, listeners BIGINT)")
        self.con.execute("UPDATE core SET genres = ['Jazz']")
        for n, date, secondary, bootleg in [
            (1, "1962", [], False), (2, "1971-02-05", [], False), (3, "1960", ["Live"], False),
            (4, "1963", [], True), (5, "9999", [], False),
        ]:
            self.con.execute("""
                INSERT INTO summaries (rg, title, type, secondaryTypes, releaseStatuses, firstReleaseDate, bootlegOnly)
                VALUES (?, 'Record', 'Album', ?, ['Official'], ?, ?)
            """, [artist_id(n), secondary, date, bootleg])
        for n in range(1, 34):
            albums = [1, 2, 1] if n < 30 else [1] * 8 + [2, 1] if n == 30 else [n - 28]
            self.con.execute("INSERT INTO piece_tracks VALUES (?, ?)", [artist_id(n), json.dumps([
                {"recordingId": artist_id(n * 10 + i), "title": f"Track {i}", "albumId": artist_id(album),
                 "durationMs": 140000} for i, album in enumerate(albums)
            ])])
        self.con.close()

        async def fake_export(_folder: Path):
            return paths

        with mock.patch.object(build, "export_genres", fake_export):
            build.publish_genres(build.Publisher(dry_run=True))
        samples = {row["key"]: row["doc"] for row in
                   map(json.loads, (Path(SCRATCH.name) / "sample.jsonl").read_text().splitlines())}
        self.assertNotIn("v1/playlist-pools/blues", samples)
        index = samples["v1/playlists"]
        self.assertEqual(index["genres"][0], {"key": "jazz", "name": "Jazz", "artists": 30, "related": ["soul-jazz"]})
        editions = [entry for entry in index["playlists"] if entry["genres"] == ["jazz"]]
        self.assertEqual({e["id"] for e in editions}, {"essentials-jazz","deep-cuts-jazz","1970s-jazz","1960s-jazz"})
        self.assertEqual(len({e["image"] for e in editions}), 4)
        for edition in editions:
            doc = samples[f"v1/playlists/{edition['id']}/{edition['version'][0]}"]
            self.assertEqual(doc["version"], edition["version"])
            self.assertEqual(len({t["artistId"] for t in doc["tracks"]}), 30)
            self.assertEqual(len({t["recordingId"] for t in doc["tracks"]}), 30)
            self.assertIn(edition["image"], {f"https://img/{UUID(t['artistId']).int}.jpg" for t in doc["tracks"]})
            if decade := edition.get("decade"):
                self.assertTrue(all(decade <= t["year"] < decade + 10 for t in doc["tracks"]))
            for track in doc["tracks"]:
                artist = track["artistId"]
                self.assertEqual(samples["v1/playlist-artists/00"]["artists"][artist][edition["id"]], edition["version"])
        self.assertNotIn(artist_id(31), samples["v1/playlist-artists/00"]["artists"])
        artists = samples["v1/playlist-pools/jazz"]["artists"]
        self.assertEqual(len(artists), 30)
        self.assertEqual([t["title"] for t in artists[-1]["tracks"]],
                         [f"Track {n}" for n in [0, 1, 4, 5, 6, 7, 8, 9]])
        self.assertEqual(artists[0]["name"], "Artist 1")
        self.assertEqual(artists[0]["genres"], ["Jazz"])
        self.assertEqual([t["year"] for t in artists[0]["tracks"]], [1962, 1971, 1962])
        self.assertEqual(artists[0]["tracks"][1]["recordingId"], artist_id(11))

    def test_publish_genres_writes_ranked_genre_and_index(self):
        counts_path, subgenres_path = seed(
            self.con,
            self.folder,
            artists=[(1, "MGMT", 25_000), (2, "The Clash", 20_000)],
            tag_counts=[
                (1, "Indie Rock", 7),
                (1, "Punk", 1),
                (2, "Punk Rock", 24),
                (2, "Punk", 8),
            ],
            subgenres=[("Punk", "Punk Rock")],
        )
        self.con.close()

        async def fake_export(_folder: Path):
            return counts_path, subgenres_path

        publisher = build.Publisher(dry_run=True)
        with mock.patch.object(build, "export_genres", fake_export):
            build.publish_genres(publisher)
        publisher.sample.close()

        samples = {
            row["key"]: row["doc"]
            for row in (json.loads(line) for line in (Path(SCRATCH.name) / "sample.jsonl").read_text().splitlines())
        }
        self.assertEqual([a["name"] for a in samples["v1/genre/punk"]["artists"]], ["The Clash", "MGMT"])
        self.assertEqual(
            samples["v1/genres"]["genres"],
            [
                {"key": "indie-rock", "name": "Indie Rock", "artists": 1},
                {"key": "punk", "name": "Punk", "artists": 2},
                {"key": "punk-rock", "name": "Punk Rock", "artists": 1},
            ],
        )


if __name__ == "__main__":
    unittest.main()
