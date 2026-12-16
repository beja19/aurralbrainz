import csv
import gzip
import hashlib
import io
import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "aurral_data"))

import shows

MBID = "535a497a-2159-43e9-b1b0-aece0ec4de18"
OTHER = "a74b1b7f-71a5-4011-9441-d0b5e4122711"


class ConcertTest(unittest.TestCase):
    def test_country_snapshot_preserves_lineup_ids_and_distinct_performances(self):
        row = dict(
            EVENT_ID="opening", EVENT_NAME="Live", EVENT_STATUS="onsale",
            EVENT_START_LOCAL_DATE="2030-03-14", EVENT_START_LOCAL_TIME="17:00:00",
            EVENT_START_DATETIME="2030-03-14T21:00:00Z", CLASSIFICATION_SEGMENT="Music",
            EVENT_IMAGE_URL="", PRIMARY_EVENT_URL="https://example.test/event",
            VENUE_NAME="Arena", VENUE_CITY="Miami", VENUE_STATE_CODE="FL",
            VENUE_COUNTRY_CODE="US", VENUE_LATITUDE="25.7", VENUE_LONGITUDE="-80.2",
            ATTRACTION_NAME="Festival|Radiohead|Other|Unknown",
            ATTRACTION_CLASSIFICATION_SEGMENT="Arts|Music|Music|Music",
            ATTRACTION_EXTERNAL_LINKS=f"|musicbrainz_id={MBID};musicbrainz_url=link||",
        )
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=row.keys())
        writer.writeheader()
        rows = [
            row, dict(row, EVENT_ID="late", EVENT_NAME="Two Nights With Radiohead", EVENT_START_LOCAL_TIME="20:00:00"),
            dict(row, EVENT_ID="ticket", EVENT_NAME="Live 2-Day Ticket (3/14 & 3/15) Cannot Split By Day"),
            dict(row, EVENT_ID="bundle", EVENT_NAME="2-Day Bundle: Live"),
            dict(row, EVENT_ID="festival", EVENT_NAME="Live 3 Day Festival Pass GOLD"),
            dict(row, EVENT_ID="weekend", EVENT_NAME="Live - Weekend Tickets"),
            dict(row, EVENT_ID="only", EVENT_NAME="Live 2 Day GA Pass", EVENT_START_LOCAL_DATE="2030-04-01"),
            dict(row, EVENT_ID="pass", EVENT_NAME="Live 2-Day Pass"),
            dict(row, EVENT_ID="off", EVENT_STATUS="cancelled"),
            dict(row, EVENT_ID="past", EVENT_START_LOCAL_DATE="2030-01-01"),
        ]
        writer.writerows(rows)
        data = gzip.compress(buffer.getvalue().encode("utf-8-sig"))
        feed = dict(uri="https://s3.amazonaws.com/events.gz", num_events=len(rows),
                    compressed_md5_checksum=hashlib.md5(data, usedforsecurity=False).hexdigest())
        with patch.object(shows, "urlopen", return_value=io.BytesIO(data)):
            events = [shows.parse_show(item, date(2030, 2, 1)) for item in shows.country_rows(feed)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "shows.sqlite"
            shows.write_snapshot(path, filter(None, events), {"Radiohead": OTHER, "Other": OTHER})
            db = sqlite3.connect(path)
            records = [json.loads(body) for body, in db.execute("SELECT body FROM upserts")]
            db.close()
        self.assertEqual([record["id"] for record in records], ["opening", "late", "only"])
        self.assertEqual(records[0]["artists"], [{"name": "Radiohead", "mbid": MBID}, {"name": "Other", "mbid": OTHER}])
        with patch.object(shows, "urlopen", return_value=io.BytesIO(data[:-1])):
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                list(shows.country_rows(feed))
