import hashlib
import json
import math
import re
import sqlite3
from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Protocol

from playlist_pools import PLAYLIST_SIZE, Genre

ROTATION_WEEKS = 5


def fraction(key: str) -> float:
    return (int.from_bytes(hashlib.blake2s(key.encode(), digest_size=6).digest(), "big") + 1) / (2**48 + 1)


def friday(day: date) -> date:
    return day - timedelta(days=(day.weekday() - 4) % 7)


def credit(artist: dict, track: dict) -> dict:
    return {"artistId": artist["id"], "artistName": artist["name"], "genres": artist["genres"], **track}


def unique_tracks(ranked, *, distinct_titles: bool = False) -> list[dict]:
    artists, recordings, titles = set(), set(), set()
    result = []
    for track in ranked:
        if track["artistId"] in artists or track["recordingId"] in recordings:
            continue
        if distinct_titles:
            name = re.split(r"\s+(?:[(\[]|[-–] )", track["title"].strip(), maxsplit=1)[0]
            key = re.sub(r"[\W_]+", "", name.casefold())
            if key in titles:
                continue
            titles.add(key)
        artists.add(track["artistId"])
        recordings.add(track["recordingId"])
        result.append(track)
        if len(result) == PLAYLIST_SIZE:
            break
    return result


def rotate(artists: list[dict], key: str, week: int, kind: str | int, lead: str | None = None) -> list[dict]:
    ranked = []
    for rank, artist in enumerate(artists):
        tracks = artist["tracks"]
        if isinstance(kind, int):
            tracks = [t for t in tracks if t["year"] and kind <= t["year"] < kind + 10]
        elif kind == "deep-cuts":
            tracks = tracks[2:]
        elif kind == "essentials":
            tracks = tracks[:2]
        if not tracks:
            continue
        seed = f"{key}:{artist['id']}"
        offset = int(fraction(seed) * ROTATION_WEEKS)
        turn = f"{seed}:{(week + offset) // ROTATION_WEEKS}"
        score = -math.log(fraction(turn)) * (1 + rank / (60 if kind == "deep-cuts" else 12))
        track = tracks[int(fraction(turn + ":track") * len(tracks))]
        ranked.append((-1 if artist["id"] == lead else score, credit(artist, track)))
    ranked.sort(key=lambda pair: pair[0])
    chosen = unique_tracks(track for _, track in ranked)
    if chosen:
        chosen.insert(0, chosen.pop(int(fraction(f"{key}:opener:{week}") * min(6, len(chosen)))))
    return chosen


@dataclass
class Edition:
    id: str
    name: str
    kind: str
    genres: list[str]
    tracks: list[dict]
    image: str | None = None
    decade: int | None = None
    year: int | None = None
    season: str | None = None

    def summary(self) -> dict:
        data = {"id": self.id, "name": self.name, "kind": self.kind,
                "genres": self.genres, "image": self.image}
        if self.decade:
            data["decade"] = self.decade
        if self.year:
            data["year"] = self.year
        if self.season:
            data["season"] = self.season
        return data


def genre_editions(pools: dict[str, Genre], today: date) -> Iterator[Edition]:
    week = friday(today).toordinal() // 7
    for key, genre in pools.items():
        for item in genre.editions:
            kind = item["kind"]
            decade = kind if isinstance(kind, int) else None
            if decade:
                playlist_id = f"{decade}s-{key}"
                label = str(decade) if decade >= 2000 else str(decade)[2:]
                name = f"{label}s {genre.name}"
            else:
                playlist_id = f"{kind}-{key}"
                name = f"{genre.name} {'Essentials' if kind == 'essentials' else 'Deep Cuts'}"
            tracks = rotate(genre.artists, playlist_id, week, kind, item["artistId"])
            yield Edition(playlist_id, name, "decade" if decade else kind, [key], tracks,
                          item["image"], decade=decade)


def spotlight(summary: dict, today: date) -> bool:
    month_day = today.month * 100 + today.day
    if "year" in summary:
        return (today.month == 12 and summary["year"] == today.year
                or month_day <= 114 and summary["year"] == today.year - 1)
    return {
        "christmas": 1120 <= month_day <= 1226,
        "new-year": month_day >= 1227 or month_day <= 103,
        "valentines": 201 <= month_day <= 214,
        "halloween": 1001 <= month_day <= 1031,
        "summer": 601 <= month_day <= 831,
    }.get(summary.get("season"), False)


class CatalogWriter(Protocol):
    state: sqlite3.Connection
    dry_run: bool

    def add(self, path: str, document: dict) -> None: ...


def period(edition: Edition, day: date) -> str:
    if edition.year and edition.year < day.year:
        return "final"
    if edition.kind == "now":
        return day.isoformat()
    if edition.kind in ("blend", "era", "seasonal"):
        return day.strftime("%Y-%m")
    return friday(day).isoformat()


class Catalog:
    def __init__(self, publisher: CatalogWriter, today: date, images: dict[str, str | None]):
        self.images = images
        self.publisher = publisher
        self.today = today
        self.entries = {}
        self.members = defaultdict(dict)
        self.state = publisher.state
        self.saved = self.state.execute(
            "SELECT 1 FROM sqlite_master WHERE name = 'playlist_editions'"
        ).fetchone() is not None
        if not publisher.dry_run:
            self.state.execute("""
                CREATE TABLE IF NOT EXISTS playlist_editions (
                    id TEXT PRIMARY KEY, period TEXT NOT NULL, summary TEXT NOT NULL, tracks TEXT NOT NULL
                )
            """)

    def add(self, edition: Edition) -> None:
        if edition.id in self.entries:
            raise ValueError(f"Duplicate editorial playlist {edition.id}")
        window = period(edition, self.today)
        prior = self.state.execute(
            "SELECT period, summary, tracks FROM playlist_editions WHERE id = ?", (edition.id,)
        ).fetchone() if self.saved else None
        if prior and (prior[0] == window or window == "final"):
            self.publish(json.loads(prior[1]), json.loads(prior[2]))
            return
        if len(edition.tracks) != PLAYLIST_SIZE:
            return
        summary = edition.summary()
        if not summary["image"]:
            photos = [self.images[t["artistId"]] for t in edition.tracks if self.images.get(t["artistId"])]
            if photos:
                summary["image"] = photos[int(fraction(edition.id) * min(len(photos), 6))]
            else:
                summary["image"] = next((t["cover"] for t in edition.tracks if t["cover"]), None)
        tracks = json.dumps(edition.tracks, separators=(",", ":"), ensure_ascii=False)
        fingerprint = hashlib.sha256(tracks.encode()).hexdigest()[:16]
        version = json.loads(prior[1])["version"] if prior else ""
        if version[1:] != fingerprint:
            slot = (int(version[0]) + 1) % 3 if version else 0
            version = f"{slot}{fingerprint}"
        summary["version"] = version
        if not self.publisher.dry_run:
            self.state.execute(
                "INSERT OR REPLACE INTO playlist_editions VALUES (?, ?, ?, ?)",
                (edition.id, window, json.dumps(summary, ensure_ascii=False), tracks),
            )
        self.publish(summary, edition.tracks)

    def publish(self, summary: dict, tracks: list[dict]) -> None:
        key, version = summary["id"], summary["version"]
        self.publisher.add(f"playlists/{key}/{version[0]}", {"version": version, "tracks": tracks})
        if spotlight(summary, self.today):
            summary["spotlight"] = True
        self.entries[key] = summary
        for track in tracks:
            self.members[track["artistId"]][key] = version

    def finish(self, pools: dict[str, Genre]) -> None:
        if self.saved:
            for key, summary, tracks in self.state.execute(
                "SELECT id, summary, tracks FROM playlist_editions WHERE id LIKE 'best-%' ORDER BY id"
            ):
                if key not in self.entries and (stored := json.loads(summary))["year"] < self.today.year:
                    self.publish(stored, json.loads(tracks))
        shards = defaultdict(dict)
        for mbid, links in sorted(self.members.items()):
            shards[mbid[:2]][mbid] = dict(sorted(links.items()))
        for prefix, links in shards.items():
            self.publisher.add(f"playlist-artists/{prefix}", {"artists": links})
        self.publisher.add("playlists", {
            "genres": [g.summary() for g in pools.values()],
            "playlists": [self.entries[key] for key in sorted(self.entries)],
        })
