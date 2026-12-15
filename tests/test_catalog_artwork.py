import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "aurral_data"))


def mbid(n: int) -> str:
    return str(UUID(int=n))


class FakeIdentifiers:
    def __init__(self, barcodes=None, isrcs=None):
        self._barcodes = barcodes or {}
        self._isrcs = isrcs or {}

    def barcodes_for_albums(self, rg_mbids):
        return {rg: self._barcodes[rg] for rg in rg_mbids if rg in self._barcodes}

    def isrcs_for_recordings(self, rec_mbids):
        return {rec: self._isrcs[rec] for rec in rec_mbids if rec in self._isrcs}


class CatalogArtworkResolverTest(unittest.TestCase):
    def setUp(self):
        import build
        import catalog_artwork as artwork

        self.build = build
        self.artwork = artwork
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        patcher = mock.patch.object(build, "work", Path(self.tmp.name))
        patcher.start()
        self.addCleanup(patcher.stop)

        self.con = build.connect()
        self.addCleanup(self.con.close)
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("CREATE TABLE enrichment (mbid TEXT PRIMARY KEY, overview TEXT, images TEXT NOT NULL)")
        self.db.execute("CREATE TABLE catalog_artwork_checked (mbid TEXT PRIMARY KEY, retry_at INTEGER NOT NULL)")
        self.con.execute("CREATE TABLE core (id UUID, image VARCHAR, doc VARCHAR)")
        self.con.execute("CREATE TABLE artist_stats (artist UUID, listeners BIGINT)")
        self.con.execute(
            "CREATE TABLE summaries (rg UUID, title VARCHAR, artistId UUID, cover VARCHAR, bootlegOnly BOOLEAN)"
        )
        self.con.execute("CREATE TABLE album_stats (rg UUID, listeners BIGINT)")
        self.con.execute("CREATE TABLE album_docs (rg UUID, doc VARCHAR, dirty BOOLEAN)")
        self.con.execute("CREATE TABLE recordings (recording UUID, rg UUID, artist UUID)")
        self.con.execute("CREATE TABLE recording_stats (recording UUID, listeners BIGINT)")

    def test_only_apple_receives_the_catalog_user_agent(self):
        with mock.patch.object(self.artwork, "urlopen") as fetch:
            fetch.return_value.__enter__.return_value.read.return_value = b"{}"
            self.artwork.fetch_json("https://api.deezer.com/artist/1")
            self.artwork.fetch_json("https://itunes.apple.com/lookup?id=2", "apple")
        deezer, apple = (call.args[0] for call in fetch.call_args_list)
        self.assertFalse(deezer.has_header("User-agent"))
        self.assertEqual(apple.get_header("User-agent"), self.artwork.USER_AGENT)

    def test_valid_deezer_image_rejects_empty_and_placeholder_hashes(self):
        good = "https://cdn-images.dzcdn.net/images/artist/11bb577914e43f2f81c9fc55b2d7000a/1000x1000-000000-80-0-0.jpg"
        empty = "https://cdn-images.dzcdn.net/images/artist//1000x1000-000000-80-0-0.jpg"
        blank = "https://cdn-images.dzcdn.net/images/artist/d41d8cd98f00b204e9800998ecf8427e/1000x1000-000000-80-0-0.jpg"
        self.assertEqual(self.artwork.valid_deezer_image(good), good)
        self.assertIsNone(self.artwork.valid_deezer_image(empty))
        self.assertIsNone(self.artwork.valid_deezer_image(blank))

    def test_deezer_id_mismatch_does_not_disable_provider_and_heals_placeholder(self):
        redirected = mbid(1)
        placeholder = mbid(2)
        blank = "https://cdn-images.dzcdn.net/images/artist/d41d8cd98f00b204e9800998ecf8427e/1000x1000-000000-80-0-0.jpg"
        good = "https://cdn-images.dzcdn.net/images/artist/aaaa1111/1000x1000-000000-80-0-0.jpg"

        self.con.execute(
            "INSERT INTO core VALUES (?, NULL, ?)",
            (redirected, json.dumps({"name": "Old Link", "links": [{"target": "https://www.deezer.com/artist/100"}]})),
        )
        self.con.execute("INSERT INTO artist_stats VALUES (?, 900)", (redirected,))
        self.con.execute(
            "INSERT INTO core VALUES (?, ?, ?)",
            (placeholder, blank, json.dumps({"name": "Placeholder Band", "links": [{"target": "https://www.deezer.com/artist/200"}]})),
        )
        self.con.execute("INSERT INTO artist_stats VALUES (?, 800)", (placeholder,))
        self.db.execute(
            "INSERT INTO enrichment VALUES (?, NULL, ?)",
            (placeholder, json.dumps([{"CoverType": "Artist", "Url": blank}])),
        )

        def lookup(source):
            if source.identifier == "100":
                return self.artwork.artwork_result(source, {"id": 999, "picture_xl": good})
            return self.artwork.artwork_result(source, {"id": 200, "picture_xl": good, "nb_fan": 500})

        updates, requested = self.artwork.collect(self.con, self.db, "artist", 10, lookup, lambda _: None)
        self.assertEqual(requested, 2)
        self.artwork.apply(self.con, "artist", updates)
        got = dict(self.con.execute("SELECT id::VARCHAR, image FROM core").fetchall())
        self.assertIsNone(got[redirected])
        self.assertEqual(got[placeholder], good)

    def test_artist_resolves_via_upc_and_isrc_with_name_verification(self):
        artist_upc = mbid(1)
        artist_isrc = mbid(2)
        rg1, rg2 = mbid(11), mbid(12)
        rec_wrong, rec_right = mbid(21), mbid(22)
        photo_upc = "https://cdn-images.dzcdn.net/images/artist/aaaa1111/1000x1000-000000-80-0-0.jpg"
        photo_isrc = "https://cdn-images.dzcdn.net/images/artist/bbbb2222/1000x1000-000000-80-0-0.jpg"
        photo_wrong = "https://cdn-images.dzcdn.net/images/artist/cccc3333/1000x1000-000000-80-0-0.jpg"

        self.con.execute("INSERT INTO core VALUES (?, NULL, ?)", (artist_upc, json.dumps({"name": "Like Roses", "links": []})))
        self.con.execute("INSERT INTO artist_stats VALUES (?, 700)", (artist_upc,))
        self.con.execute("INSERT INTO summaries VALUES (?, 'After It Ends', ?, NULL, false)", (rg1, artist_upc))

        self.con.execute("INSERT INTO core VALUES (?, NULL, ?)", (artist_isrc, json.dumps({"name": "Small Band", "links": []})))
        self.con.execute("INSERT INTO artist_stats VALUES (?, 300)", (artist_isrc,))
        self.con.execute("INSERT INTO summaries VALUES (?, 'Debut', ?, NULL, false)", (rg2, artist_isrc))
        self.con.execute("INSERT INTO recordings VALUES (?, ?, ?)", (rec_wrong, rg2, artist_isrc))
        self.con.execute("INSERT INTO recordings VALUES (?, ?, ?)", (rec_right, rg2, artist_isrc))
        self.con.execute("INSERT INTO recording_stats VALUES (?, 100)", (rec_wrong,))
        self.con.execute("INSERT INTO recording_stats VALUES (?, 50)", (rec_right,))

        responses = {
            "https://api.deezer.com/album/upc:012345678901": {
                "title": "After It Ends",
                "artist": {"name": "Like Roses", "picture_xl": photo_upc},
            },
            "https://api.deezer.com/track/isrc:USAAA1100001": {
                "artist": {"name": "Various Artists", "picture_xl": photo_wrong},
            },
            "https://api.deezer.com/track/isrc:USAAA1100002": {
                "artist": {"name": "Small Band", "picture_xl": photo_isrc},
            },
        }
        ids = FakeIdentifiers(
            barcodes={rg1: ["012345678901"]},
            isrcs={rec_wrong: ["USAAA1100001"], rec_right: ["USAAA1100002"]},
        )

        updates, _ = self.artwork.collect(
            self.con,
            self.db,
            "artist",
            20,
            pause=lambda _: None,
            json_lookup=lambda url, _p: responses.get(url),
            identifiers=ids,
        )
        self.artwork.apply(self.con, "artist", updates)
        got = dict(self.con.execute("SELECT id::VARCHAR, image FROM core").fetchall())
        self.assertEqual(got[artist_upc], photo_upc)
        self.assertEqual(got[artist_isrc], photo_isrc)

    def test_artist_search_requires_album_verification_and_rejects_homonyms(self):
        real_band = mbid(1)
        generic_band = mbid(2)
        real_photo = "https://cdn-images.dzcdn.net/images/artist/dddd4444/1000x1000-000000-80-0-0.jpg"
        wrong_photo = "https://cdn-images.dzcdn.net/images/artist/eeee5555/1000x1000-000000-80-0-0.jpg"

        self.con.execute("INSERT INTO core VALUES (?, NULL, ?)", (real_band, json.dumps({"name": "Like Roses", "links": []})))
        self.con.execute("INSERT INTO artist_stats VALUES (?, 700)", (real_band,))
        self.con.execute("INSERT INTO summaries VALUES (?, 'After It Ends', ?, NULL, false)", (mbid(11), real_band))
        self.con.execute("INSERT INTO summaries VALUES (?, 'Closure', ?, NULL, false)", (mbid(12), real_band))

        self.con.execute("INSERT INTO core VALUES (?, NULL, ?)", (generic_band, json.dumps({"name": "Echo", "links": []})))
        self.con.execute("INSERT INTO artist_stats VALUES (?, 500)", (generic_band,))
        self.con.execute("INSERT INTO summaries VALUES (?, 'Greatest Hits', ?, NULL, false)", (mbid(13), generic_band))

        def fake_json(url, _provider):
            if "search/artist" in url and "Like+Roses" in url:
                return {
                    "data": [
                        {"id": 999, "name": "Like Roses", "nb_fan": 5000, "picture_xl": wrong_photo},
                        {"id": 11686157, "name": "Like Roses", "nb_fan": 1220, "picture_xl": real_photo},
                    ]
                }
            if url.endswith("/artist/999/albums?limit=100"):
                return {"data": [{"title": "Unrelated Pop Album"}]}
            if url.endswith("/artist/11686157/albums?limit=100"):
                return {"data": [{"title": "After It Ends"}, {"title": "Closure (Deluxe)"}]}
            if "search/artist" in url and "Echo" in url:
                return {"data": [{"id": 555, "name": "Echo", "nb_fan": 9000, "picture_xl": wrong_photo}]}
            if url.endswith("/artist/555/albums?limit=100"):
                return {"data": [{"title": "Greatest Hits"}]}
            return None

        updates, _ = self.artwork.collect(
            self.con,
            self.db,
            "artist",
            20,
            pause=lambda _: None,
            json_lookup=fake_json,
            identifiers=FakeIdentifiers(),
        )
        self.artwork.apply(self.con, "artist", updates)
        got = dict(self.con.execute("SELECT id::VARCHAR, image FROM core").fetchall())
        self.assertEqual(got[real_band], real_photo)
        self.assertIsNone(got[generic_band])

    def test_album_upgrades_listened_caa_cover_to_deezer_and_survives_reingest(self):
        rg_caa = mbid(31)
        rg_missing = mbid(32)
        rec = mbid(41)
        caa_url = "https://coverartarchive.org/release/example/1-1200.jpg"
        dz_caa = "https://cdn-images.dzcdn.net/images/cover/1111aaaa/1000x1000-000000-80-0-0.jpg"
        dz_isrc = "https://cdn-images.dzcdn.net/images/cover/2222bbbb/1000x1000-000000-80-0-0.jpg"

        self.con.execute("INSERT INTO summaries VALUES (?, 'After It Ends', ?, ?, false)", (rg_caa, mbid(1), caa_url))
        self.con.execute("INSERT INTO album_stats VALUES (?, 500)", (rg_caa,))
        self.con.execute("INSERT INTO album_docs VALUES (?, ?, false)", (rg_caa, json.dumps({"title": "After It Ends", "images": [{"kind": "Cover", "url": caa_url}], "links": []})))

        self.con.execute("INSERT INTO summaries VALUES (?, 'Stuck', ?, NULL, false)", (rg_missing, mbid(1)))
        self.con.execute("INSERT INTO album_stats VALUES (?, 400)", (rg_missing,))
        self.con.execute("INSERT INTO album_docs VALUES (?, ?, false)", (rg_missing, json.dumps({"title": "Stuck", "images": [], "links": []})))
        self.con.execute("INSERT INTO recordings VALUES (?, ?, ?)", (rec, rg_missing, mbid(1)))
        self.con.execute("INSERT INTO recording_stats VALUES (?, 200)", (rec,))

        responses = {
            "https://api.deezer.com/album/upc:012345678901": {
                "title": "After It Ends (Deluxe)",
                "cover_xl": dz_caa,
            },
            "https://api.deezer.com/track/isrc:USBBB2200001": {
                "album": {"title": "Stuck", "cover_xl": dz_isrc},
            },
        }
        ids = FakeIdentifiers(
            barcodes={rg_caa: ["012345678901"]},
            isrcs={rec: ["USBBB2200001"]},
        )

        updates, _ = self.artwork.collect(
            self.con,
            self.db,
            "album",
            20,
            pause=lambda _: None,
            json_lookup=lambda url, _p: responses.get(url),
            identifiers=ids,
        )
        self.artwork.apply(self.con, "album", updates)

        covers = dict(self.con.execute("SELECT rg::VARCHAR, cover FROM summaries").fetchall())
        self.assertEqual(covers[rg_caa], dz_caa)
        self.assertEqual(covers[rg_missing], dz_isrc)

        with mock.patch.object(self.build.sqlite3, "connect", return_value=self.db):
            reingested = self.build.Enrichment().apply(
                "album",
                {"id": rg_caa, "images": [{"CoverType": "Cover", "Url": caa_url}]},
            )
        self.assertEqual(self.build.album_cover(self.build.images(reingested["images"])), dz_caa)

    def test_collect_iterates_past_first_batch_with_subqueries(self):
        photo = "https://cdn-images.dzcdn.net/images/artist/ffff9999/1000x1000-000000-80-0-0.jpg"
        for i in range(1, 106):
            aid = mbid(1000 + i)
            self.con.execute("INSERT INTO core VALUES (?, NULL, ?)", (aid, json.dumps({"name": f"Band {i}", "links": []})))
            self.con.execute("INSERT INTO artist_stats VALUES (?, ?)", (aid, 1000 - i))
            if i == 105:
                self.con.execute("INSERT INTO summaries VALUES (?, 'Unique Album', ?, NULL, false)", (mbid(2000 + i), aid))
            else:
                self.db.execute("INSERT INTO catalog_artwork_checked VALUES (?, ?)", (aid, 4_000_000_000))

        ids = FakeIdentifiers(barcodes={mbid(2105): ["012345678901"]})
        responses = {
            "https://api.deezer.com/album/upc:012345678901": {
                "title": "Unique Album",
                "artist": {"name": "Band 105", "picture_xl": photo},
            }
        }
        updates, requested = self.artwork.collect(
            self.con,
            self.db,
            "artist",
            10,
            pause=lambda _: None,
            json_lookup=lambda url, _p: responses.get(url),
            identifiers=ids,
        )
        self.assertEqual(requested, 1)
        self.assertEqual([(u[0], u[2]) for u in updates], [(mbid(1105), photo)])


if __name__ == "__main__":
    unittest.main()
