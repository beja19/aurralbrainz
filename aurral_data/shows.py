import asyncio
import csv
import gzip
import hashlib
import io
import json
import os
import re
import sqlite3
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen

from origin_sync import push_delta

FEED = "https://app.ticketmaster.com/discovery-feed/v2/events"
MBID = re.compile(r"(?:^|;)musicbrainz_id=([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})(?:;|$)", re.I)
MULTI_DAY_TICKET = re.compile(
    r"\b(?:(?:multi|[2-9]|\d{2,}|two|three|four|five|six|seven)[ -]?(?:day|night)s?|weekend)\s+"
    r"(?:(?:festival|ga|gen adm|general admission)\s+)?(?:pass(?:es)?|tickets?|bundles?)\b",
    re.I,
)


def country_rows(feed):
    url = urlsplit(feed["uri"])
    if url.scheme != "https" or not (url.hostname or "").endswith(".amazonaws.com"):
        raise ValueError("Unexpected feed host")
    with urlopen(feed["uri"], timeout=120) as response:
        data = response.read()
    if hashlib.md5(data, usedforsecurity=False).hexdigest() != feed["compressed_md5_checksum"]:
        raise ValueError("Incomplete feed")
    csv.field_size_limit(16 * 1024 * 1024)
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
        rows = csv.DictReader(io.TextIOWrapper(stream, encoding="utf-8-sig", newline=""))
        count = 0
        for count, row in enumerate(rows, 1):
            yield row
        if count != int(feed["num_events"]):
            raise ValueError("Incorrect feed row count")


def performers(row):
    names = row["ATTRACTION_NAME"].split("|")
    segments = row["ATTRACTION_CLASSIFICATION_SEGMENT"].split("|")
    links = row["ATTRACTION_EXTERNAL_LINKS"].split("|")
    for index, name in enumerate(names):
        if not name.strip() or index >= len(segments) or segments[index] != "Music":
            continue
        match = MBID.search(links[index]) if index < len(links) else None
        yield {"name": name.strip(), "mbid": match[1].lower() if match else None}


def coordinate(value, limit):
    try:
        number = float(value)
        return number if abs(number) <= limit else None
    except ValueError:
        return None


def parse_show(row, today):
    if row["CLASSIFICATION_SEGMENT"] != "Music" or row["EVENT_STATUS"].lower() in {"cancelled", "canceled", "postponed"}:
        return None
    try:
        day = date.fromisoformat(row["EVENT_START_LOCAL_DATE"])
    except ValueError:
        return None
    if not today - timedelta(days=1) <= day <= today + timedelta(days=365):
        return None
    url = row["PRIMARY_EVENT_URL"]
    artists = list(performers(row))
    if not artists or not url.startswith(("https://", "http://")) or not row["EVENT_ID"]:
        return None
    return {
        "id": row["EVENT_ID"], "eventName": row["EVENT_NAME"], "url": url,
        "image": row["EVENT_IMAGE_URL"] or None, "date": day.isoformat(),
        "time": row["EVENT_START_LOCAL_TIME"] or None, "dateTime": row["EVENT_START_DATETIME"] or None,
        "venueName": row["VENUE_NAME"] or None, "city": row["VENUE_CITY"] or None,
        "region": row["VENUE_STATE_CODE"] or row["VENUE_COUNTRY_CODE"] or None,
        "latitude": coordinate(row["VENUE_LATITUDE"], 90),
        "longitude": coordinate(row["VENUE_LONGITUDE"], 180), "artists": artists,
    }


def download(key):
    with urlopen(FEED + "?" + urlencode({"apikey": key}), timeout=30) as response:
        countries = json.load(response)["countries"]
    today = datetime.now(timezone.utc).date()
    shows = {}
    for country in countries.values():
        for row in country_rows(country["CSV"]):
            show = parse_show(row, today)
            if show:
                shows[show["id"]] = show
    return shows.values()


async def resolve_names(names):
    import asyncpg
    from export import DSN

    connection = await asyncpg.connect(DSN)
    try:
        rows = await connection.fetch("""
            SELECT n.name, min(a.gid::text)
            FROM unnest($1::text[]) AS n(name)
            JOIN musicbrainz.artist a
              ON lower(musicbrainz.musicbrainz_unaccent(a.name)) = lower(musicbrainz.musicbrainz_unaccent(n.name))
            GROUP BY n.name HAVING count(*) = 1
        """, sorted(names))
        return dict(rows)
    finally:
        await connection.close()


def write_snapshot(path, shows, names):
    events = {}
    for show in shows:
        artists = {}
        for artist in show["artists"]:
            mbid = artist["mbid"] or names.get(artist["name"])
            if mbid:
                artists[mbid] = {"name": artist["name"], "mbid": mbid}
        if not artists:
            continue
        show["artists"] = list(artists.values())
        key = (show["venueName"] or show["id"], show["city"], show["date"], tuple(sorted(artists)))
        events.setdefault(key, []).append(show)

    db = sqlite3.connect(path)
    try:
        db.execute("CREATE TABLE upserts (body TEXT NOT NULL)")
        for group in events.values():
            singles = [show for show in group if not MULTI_DAY_TICKET.search(show["eventName"])]
            for show in singles or group:
                db.execute("INSERT INTO upserts VALUES (?)", (json.dumps(show, separators=(",", ":")),))
        if not db.total_changes:
            raise ValueError("Empty concert snapshot")
        db.commit()
    finally:
        db.close()


def main():
    shows = download(os.environ["TICKETMASTER_API_KEY"])
    missing = {a["name"] for show in shows for a in show["artists"] if not a["mbid"]}
    names = asyncio.run(resolve_names(missing))
    with tempfile.TemporaryDirectory(dir=os.environ["WORK"]) as tmp:
        path = Path(tmp) / "shows.sqlite"
        write_snapshot(path, shows, names)
        print(push_delta("shows", path))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        raise SystemExit(f"Concert refresh failed ({type(error).__name__})") from None
