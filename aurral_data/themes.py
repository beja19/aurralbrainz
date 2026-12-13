import hashlib
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator
from datetime import date
from itertools import chain, combinations

import duckdb

from genres import genre_key

from editorial import Edition, credit, rotate, unique_tracks
from playlist_pools import Genre, PLAYLIST_SIZE

CROSSOVERS = {
    ("dream-pop", "shoegaze", "indie-pop"): "In a Haze",
    ("post-punk", "darkwave", "gothic-rock"): "After Dark",
    ("neo-soul", "jazz", "r-b"): "Slow Burn",
    ("synthpop", "new-wave", "electronic"): "Neon Nights",
    ("folk", "americana", "alt-country"): "Open Roads",
    ("pop-punk", "emo", "alternative-rock"): "The Emo Years",
    ("trip-hop", "downtempo", "electronic"): "Midnight Frequencies",
}

ERAS = (
    ("y2k", "Y2K Core", 1998, 2003, ("pop", "dance-pop", "teen-pop", "r-b")),
    ("britpop", "The Britpop Years", 1992, 1999, ("britpop",)),
    ("emo", "The Emo Revival", 2008, 2016, ("emo", "midwest-emo")),
    ("disco", "Disco Fever", 1975, 1982, ("disco", "funk")),
    ("grunge", "Grunge Breaks Through", 1989, 1996, ("grunge",)),
    ("hip-hop", "Golden Age Hip-Hop", 1986, 1995, ("hip-hop", "east-coast-hip-hop", "west-coast-hip-hop")),
)

HOLIDAYS = {
    "christmas": ("Christmas Classics", r"christmas|xmas|santa claus|jingle bells?|jingle bell rock|silent night|"
                  r"mistletoe|deck the halls|yuletide|feliz navidad|winter wonderland|o holy night|let it snow"),
    "new-year": ("New Year's Eve", r"new year(?:'s)?|auld lang syne|countdown to midnight"),
    "valentines": ("Love Songs", r"valentine|love you|falling in love|in love with|my love|you are the one"),
    "halloween": ("Halloween", r"halloween|trick or treat|monster mash|ghostbusters|werewolf|haunted house|witching hour"),
    "summer": ("Summer Days", r"summertime|summer|beach party|heat wave|endless sunshine"),
}
THEMES = {key: re.compile(rf"\b(?:{pattern})\b", re.I) for key, (_, pattern) in HOLIDAYS.items()}
BROAD_GENRES = ("pop", "rock", "jazz", "hip-hop", "electronic", "country", "metal", "r-b", "soul", "indie-rock")


def trio_candidates(pools: dict[str, Genre]):
    seen = set()
    for keys, name in CROSSOVERS.items():
        if all(key in pools for key in keys):
            seen.add(frozenset(keys))
            yield keys, name
    for key, genre in pools.items():
        for pair in combinations(genre.related, 2):
            keys = tuple(sorted((key, *pair)))
            if frozenset(keys) not in seen:
                seen.add(frozenset(keys))
                yield keys, None


def crossovers(pools: dict[str, Genre], today: date) -> Iterator[Edition]:
    members = {key: {a["id"]: a for a in pool.artists} for key, pool in pools.items()}
    per_genre = Counter()
    seen = defaultdict(list)
    for keys, name in trio_candidates(pools):
        if not name and any(per_genre[key] >= 3 for key in keys):
            continue
        groups = [members[key].keys() for key in keys]
        pairs = [a & b for a, b in combinations(groups, 2)]
        if min(map(len, pairs)) < 5:
            continue
        shared = set.union(*pairs)
        if len(shared) < PLAYLIST_SIZE:
            continue
        if any(len(shared & previous) / len(shared | previous) > .65 for key in keys for previous in seen[key]):
            continue
        if not name and any(len(shared & group) / len(shared | group) > .85 for group in groups):
            continue
        ordered = {}
        scores = Counter()
        for key in keys:
            for rank, (mbid, artist) in enumerate(members[key].items()):
                if mbid in shared:
                    ordered[mbid] = artist
                    scores[mbid] += 1 + 1 / (rank + 1)
        ranked = sorted(ordered.values(), key=lambda artist: (-scores[artist["id"]], artist["id"]))
        identity = "|".join(sorted(keys)).encode()
        slug = "blend-" + hashlib.blake2s(identity, digest_size=8).hexdigest()
        tracks = rotate(ranked, slug, today.year * 12 + today.month, "blend")
        if len(tracks) < PLAYLIST_SIZE:
            continue
        for key in keys:
            per_genre[key] += 1
            seen[key].append(shared)
        yield Edition(slug, name or " + ".join(pools[k].name for k in keys), "blend", list(keys), tracks)


def most_heard(songs: Iterable[dict], *, distinct_titles: bool = False) -> list[dict]:
    ranked = sorted(songs, key=lambda t: (-t["listeners"], t["recordingId"]))
    return unique_tracks(ranked, distinct_titles=distinct_titles)


def holiday_songs(con: duckdb.DuckDBPyConnection, today: date, excluded: set[str]) -> Iterator[dict]:
    cursor = con.execute("""
        WITH albums AS MATERIALIZED (
            SELECT rg, title, cover, try_cast(left(firstReleaseDate, 4) AS INTEGER) AS year
            FROM summaries
            WHERE firstReleaseDate <= ? AND NOT bootlegOnly AND type IN ('Album', 'EP', 'Single')
              AND len(secondaryTypes) = 0 AND regexp_matches(title, ?, 'i')
        ), songs AS MATERIALIZED (
            SELECT r.artist, r.recording, r.title, r.durationMs, s.rg, s.title AS album, s.cover, s.year
            FROM albums s JOIN recordings r ON r.rg = s.rg
            WHERE r.official AND (r.durationMs IS NULL OR r.durationMs >= 60000)
              AND r.artist NOT IN (SELECT unnest(?::UUID[])) AND length(trim(r.title)) > 0
        )
        SELECT struct_pack(
            artistId := artist::VARCHAR, artistName := c.name, genres := coalesce(c.genres, []),
            recordingId := recording::VARCHAR, title := title, durationMs := durationMs,
            albumId := rg::VARCHAR, albumTitle := album, cover := cover, year := year, listeners := shown(st.listeners)
        ) FROM songs JOIN recording_stats st USING (recording) JOIN core c ON c.id = artist
        WHERE st.listeners >= 10 AND length(trim(c.name)) > 0
        QUALIFY row_number() OVER (PARTITION BY recording ORDER BY year, rg) = 1
    """, [today.isoformat(), "|".join(pattern.pattern for pattern in THEMES.values()), sorted(excluded)])
    while batch := cursor.fetchmany(1000):
        for song, in batch:
            yield song


def calendar_editions(pools: dict[str, Genre], today: date, holidays: Iterable[dict] = ()) -> Iterator[Edition]:
    tags = defaultdict(set)
    artists = {}
    for key, genre in pools.items():
        for artist in genre.artists:
            tags[artist["id"]].add(key)
            tags[artist["id"]].update(genre_key(tag) for tag in artist["genres"])
            artists[artist["id"]] = artist
    years = defaultdict(list)
    themes = defaultdict(list)
    for artist in artists.values():
        for track in artist["tracks"]:
            if not track.get("listeners"):
                continue
            song = credit(artist, track)
            year = track["year"]
            if year and 1960 <= year <= today.year:
                years[year].append(song)
    for song in chain(holidays, chain.from_iterable(years.values())):
        for key, pattern in THEMES.items():
            if pattern.search(song["title"]):
                tags[song["artistId"]].update(genre_key(tag) for tag in song["genres"])
                themes[key].append(song)
    for year, entries in sorted(years.items(), reverse=True):
        if year == today.year and today.month < 12:
            continue
        for key in ("", *BROAD_GENRES):
            if key and (key not in pools or year < 1990):
                continue
            songs = most_heard(t for t in entries if not key or key in tags[t["artistId"]])
            if len(songs) == PLAYLIST_SIZE:
                name = f"{pools[key].name} {year}" if key else f"Best of {year}"
                slug = f"best-{year}" + (f"-{key}" if key else "")
                yield Edition(slug, name, "year", [key] if key else [], songs, year=year)
    for slug, name, start, end, keys in ERAS:
        genres = [key for key in keys if key in pools]
        songs = most_heard(t for year in range(start, end + 1) for t in years[year]
                           if tags[t["artistId"]].intersection(genres))
        if len(songs) == PLAYLIST_SIZE:
            yield Edition("era-" + slug, name, "era", genres, songs)
    for key, entries in sorted(themes.items()):
        seen = []
        for genre in ("", *BROAD_GENRES):
            if genre and genre not in pools:
                continue
            songs = [t for t in entries if not genre or genre in tags[t["artistId"]]]
            name = HOLIDAYS[key][0]
            if genre:
                name = (f"Christmas {pools[genre].name}" if key == "christmas"
                        else f"{pools[genre].name} {name}")
            slug = f"season-{key}" + (f"-{genre}" if genre else "")
            chosen = most_heard(songs, distinct_titles=True)
            ids = {song["recordingId"] for song in chosen}
            if len(chosen) == PLAYLIST_SIZE and all(len(ids & before) <= PLAYLIST_SIZE * .7 for before in seen):
                seen.append(ids)
                yield Edition(slug, name, "seasonal", [genre] if genre else [], chosen, season=key)
