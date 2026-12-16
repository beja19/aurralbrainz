import sqlite3
import sys
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from uuid import UUID

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "aurral_data"))
from editorial import Catalog, Edition, rotate
from listenbrainz.recent import reduce_recent, weekly_audience
from playlist_pools import Genre
from themes import calendar_editions, crossovers
from timely import timely_editions

FRIDAY = date(2026, 12, 11)


def mbid(n: int) -> str:
    return str(UUID(int=n))


class TimelyTest(unittest.TestCase):
    def setUp(self):
        self.con = duckdb.connect()
        self.addCleanup(self.con.close)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.recent = self.root / "recent"
        self.recent.mkdir()

    def test_listener_windows_exclude_replays_incomplete_days_and_expired_data(self):
        self.con.execute("""
            COPY (
                SELECT DATE '2026-12-11' - d::INT AS listened_at, ? AS recording_mbid, u AS user_id
                FROM range(15) d(d), range(10) u(u), range(2)
                WHERE d <= 7 OR u < 5
            ) TO ? (FORMAT parquet)
        """, [mbid(1), str(self.root / "input.parquet")])
        reduced = self.recent / "one.parquet"
        reduce_recent(self.con, self.root / "input.parquet", reduced, FRIDAY)
        self.assertEqual(weekly_audience(self.con, self.recent, FRIDAY), FRIDAY - timedelta(days=1))
        self.assertEqual(self.con.execute("SELECT * FROM audience").fetchall(), [(UUID(int=1), 10, 5)])
        self.assertIsNone(weekly_audience(self.con, self.recent, FRIDAY + timedelta(days=6)))
        self.assertEqual(self.con.execute("SELECT * FROM audience").fetchall(), [])
        self.con.execute("COPY (SELECT * FROM read_parquet(?) WHERE day != DATE '2026-12-07') TO ? (FORMAT parquet)",
                         [str(reduced), str(self.recent / "gap.parquet")])
        reduced.unlink()
        self.assertIsNone(weekly_audience(self.con, self.recent, FRIDAY))
        self.assertEqual(self.con.execute("SELECT * FROM audience").fetchall(), [])

    def test_release_week_and_momentum_are_independent_of_artist_fame_and_reissues(self):
        con = self.con
        con.execute("CREATE MACRO mb(n) AS ('00000000-0000-0000-0000-' || lpad(to_hex(n), 12, '0'))::UUID")
        con.execute("""
            CREATE TABLE core AS SELECT mb(i) AS id, 'Artist ' || i AS name, ['Hard Rock'] AS genres,
                'https://image/' || i AS image FROM range(1, 98) t(i);
            CREATE TABLE artist_stats AS SELECT id AS artist, 500 AS listeners FROM core;
            CREATE TABLE recording_stats AS SELECT id AS recording, 10 AS listeners FROM core;
            CREATE TABLE recordings AS SELECT id AS recording, id AS rg, id AS artist,
                'Song' AS title, true AS official, 120000 AS durationMs FROM core;
            CREATE TABLE summaries AS SELECT mb(i) AS rg, 'Title' AS title, NULL::VARCHAR AS cover,
                'Single' AS type, false AS bootlegOnly, []::VARCHAR[] AS secondaryTypes,
                CASE WHEN i <= 30 OR i > 90 THEN '2026-12-11' ELSE '1999-01-01' END AS firstReleaseDate
                FROM range(1, 98) t(i);
            INSERT INTO recordings VALUES (mb(91), mb(31), mb(91), 'Old Song', true, 120000);
            UPDATE summaries SET firstReleaseDate = '2026-12-12' WHERE rg = mb(92);
            UPDATE summaries SET firstReleaseDate = '2026-12' WHERE rg = mb(93);
            UPDATE recordings SET official = false WHERE rg = mb(94);
            UPDATE summaries SET secondaryTypes = ['Live'] WHERE rg = mb(95);
            UPDATE recordings SET durationMs = 30000 WHERE rg = mb(96);
            UPDATE summaries SET firstReleaseDate = '2026-11-13' WHERE rg = mb(97);
            UPDATE artist_stats SET listeners = 100000 WHERE artist >= mb(91);
        """)
        pools = {"hard-rock": Genre("hard-rock", "Hard Rock", [], [], [], 1)}

        def charts():
            return {e.id: {t["artistId"] for t in e.tracks}
                    for e in timely_editions(con, pools, self.recent, FRIDAY + timedelta(days=3), set())}

        fresh = {mbid(i) for i in range(1, 31)}
        self.assertEqual(charts(), {"fresh-hard-rock": fresh, "chart-fresh": fresh})
        con.execute("""
            COPY (
                SELECT DATE '2026-12-11' - d::INT AS day, mb(i) AS recording, u AS user_id
                FROM range(15) d(d), range(12) u(u), range(31, 91) t(i)
                WHERE u < IF(i <= 60, IF(d <= 7, 12, 5), IF(d <= 7, 5, 1))
            ) TO ? (FORMAT parquet)
        """, [str(self.recent / "full.parquet")])
        picks = charts()
        self.assertEqual(picks["fresh-hard-rock"], fresh)
        self.assertEqual(picks["now-hard-rock"], {mbid(i) for i in range(31, 61)})
        self.assertEqual(picks["chart-rising"], {mbid(i) for i in range(61, 91)})
        self.assertEqual(picks["rising-hard-rock"], picks["chart-rising"])


def artist(n: int, year=2026, title="Song"):
    return {"id": mbid(n), "name": f"Artist {n}", "genres": ["Pop"], "tracks": [
        {"recordingId": mbid(1000 + n), "title": title, "listeners": n + 10, "year": year,
         "cover": None, "albumId": mbid(n), "albumTitle": "Album", "durationMs": 180000}
    ]}


def genre(key, artists, related=()):
    return Genre(key, key.title(), artists, [], list(related), 500)


class Writer:
    def __init__(self):
        self.state = sqlite3.connect(":memory:")
        self.dry_run = False
        self.docs = {}

    def add(self, path, doc):
        self.docs[path] = doc


class EditionTest(unittest.TestCase):
    def setUp(self):
        self.writer = Writer()
        self.addCleanup(self.writer.state.close)

    def publish(self, day, *editions):
        catalog = Catalog(self.writer, day, {})
        for edition in editions:
            catalog.add(edition)
        catalog.finish({})
        return catalog.entries

    def test_frozen_weekly_and_daily_editions_keep_exact_artist_links_and_reuse_only_three_slots(self):
        def mix(kind, start):
            songs = rotate([artist(i) for i in range(start, start + 30)], "pop", 0, kind)
            return Edition(kind, "Pop", kind, ["pop"], songs)

        friday = self.publish(FRIDAY, mix("now", 1), mix("fresh", 1))
        saturday = self.publish(FRIDAY + timedelta(days=1), mix("now", 2), mix("fresh", 2))
        self.assertEqual(friday["fresh"], saturday["fresh"])
        self.assertNotEqual(friday["now"]["version"], saturday["now"]["version"])
        self.assertEqual(self.writer.docs["playlist-artists/00"]["artists"][mbid(1)], {"fresh": friday["fresh"]["version"]})
        self.assertEqual(self.writer.docs["playlist-artists/00"]["artists"][mbid(31)], {"now": saturday["now"]["version"]})
        next_week = FRIDAY + timedelta(days=7)
        self.writer.dry_run = True
        preview = self.publish(next_week, mix("fresh", 3))
        self.writer.dry_run = False
        live = self.publish(next_week, mix("fresh", 4))
        self.assertNotEqual(preview["fresh"], live["fresh"])
        self.assertNotEqual(friday["fresh"], live["fresh"])
        for i in range(2, 6):
            self.publish(FRIDAY + timedelta(weeks=i), mix("fresh", 5 + i))
        self.assertEqual(sum(k.startswith("playlists/fresh/") for k in self.writer.docs), 3)

    def test_rotation_preserves_a_core_and_reaches_new_artists(self):
        artists = [artist(n) for n in range(200)]
        weeks = [{t["artistId"] for t in rotate(artists, "pop", week, "essentials")} for week in range(6)]
        self.assertTrue(all(len(w) == 30 for w in weeks))
        self.assertTrue(all(15 <= len(a & b) < 30 for a, b in zip(weeks, weeks[1:])))
        self.assertGreater(len(set.union(*weeks)), 45)
        for a in artists:
            a["tracks"] = [dict(a["tracks"][0], title=str(i)) for i in range(5)]
        for kind, titles in (("essentials", {"0", "1"}), ("deep-cuts", {"2", "3", "4"})):
            self.assertEqual({t["title"] for t in rotate(artists, "pop", 0, kind)}, titles)

    def test_three_genres_need_genuine_overlap_and_near_duplicate_blends_are_skipped(self):
        artists = [artist(n) for n in range(80)]
        pools = {
            "shoegaze": genre("shoegaze", artists[:40], ["indie-pop", "dream-pop", "pop"]),
            "dream-pop": genre("dream-pop", artists[20:60]),
            "indie-pop": genre("indie-pop", artists[:10] + artists[40:]),
            "pop": genre("pop", artists[:10] + artists[40:]),
        }
        blends = list(crossovers(pools, FRIDAY))
        self.assertEqual([e.name for e in blends], ["In a Haze"])
        self.assertEqual(len(blends[0].tracks), 30)
        for song in blends[0].tracks:
            self.assertGreaterEqual(sum(song["artistId"] in {a["id"] for a in pools[key].artists}
                                        for key in blends[0].genres), 2)

    def test_calendar_selects_by_recording_and_freezes_last_annual_edition(self):
        artists = [artist(i, 2026, f"Christmas Song {i}") for i in range(29)]
        artists += [artist(30), artist(31, title="Silent Night (Remastered)"), artist(32, title="Silent Night")]
        artists += [artist(40 + i, title=f"New Year's Eve {i}") for i in range(30)]
        artists += [artist(100 + i, 2001) for i in range(30)]
        pools = {"pop": genre("pop", artists)}
        november = list(calendar_editions(pools, date(2026, 11, 1)))
        self.assertNotIn("best-2026", [e.id for e in november])
        editions = list(calendar_editions(pools, FRIDAY))
        tracklists = {e.id: e.tracks for e in editions}
        self.assertEqual({t["title"] for t in tracklists["season-christmas"]},
                         {"Silent Night"} | {f"Christmas Song {i}" for i in range(29)})
        self.assertEqual({t["year"] for t in tracklists["era-y2k"]}, {2001})
        december = self.publish(FRIDAY, *editions)
        self.assertTrue(december["season-christmas"]["spotlight"])
        self.assertNotIn("spotlight", december["season-new-year"])
        self.assertTrue(december["best-2026"]["spotlight"])
        artists.append(artist(999, 2026, "New Year"))
        jan = date(2027, 1, 1)
        january = self.publish(jan, *calendar_editions(pools, jan))
        self.assertNotIn("spotlight", january["season-christmas"])
        self.assertTrue(january["season-new-year"]["spotlight"])
        self.assertEqual(december["best-2026"], january["best-2026"])
        later = self.publish(date(2029, 2, 1))
        self.assertNotIn("spotlight", later["best-2026"])
        self.assertEqual(december["best-2026"]["version"], later["best-2026"]["version"])
