from collections import defaultdict
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path

import duckdb

from editorial import Edition, friday, unique_tracks
from genres import genre_key
from listenbrainz.recent import weekly_audience
from playlist_pools import Genre, PLAYLIST_SIZE

CHARTS = {
    "fresh": ("Radar Weekly", "Fresh {}"),
    "now": ("Aurral Now", "{} Now"),
    "rising": ("Under the Radar", "Rising {}"),
}


def timely_editions(con: duckdb.DuckDBPyConnection, pools: dict[str, Genre], folder: Path,
                    today: date, excluded: set[str]) -> Iterator[Edition]:
    if not pools:
        return
    weekly_audience(con, folder, today)
    cutoff = friday(today)
    cursor = con.execute("""
        WITH candidates AS (
            SELECT r.recording FROM recordings r JOIN summaries s ON s.rg = r.rg
            WHERE s.firstReleaseDate BETWEEN $start AND $cutoff AND len(s.firstReleaseDate) = 10
              AND s.type IN ('Album', 'EP', 'Single') AND len(s.secondaryTypes) = 0 AND r.official
            UNION SELECT recording FROM audience
        ), originals AS (
            SELECT r.recording, r.artist, r.title, r.durationMs, s.rg, s.title AS album, s.cover,
                   s.firstReleaseDate AS released, s.type = 'Single' AS single
            FROM candidates JOIN recordings r USING (recording) JOIN summaries s ON s.rg = r.rg
            WHERE r.official AND NOT s.bootlegOnly AND s.firstReleaseDate <= $today
              AND length(trim(r.title)) > 0 AND length(trim(s.title)) > 0
              AND (r.durationMs IS NULL OR r.durationMs >= 60000)
              AND s.type IN ('Album', 'EP', 'Single') AND len(s.secondaryTypes) = 0
              AND r.artist NOT IN (SELECT unnest($excluded::UUID[]))
            QUALIFY row_number() OVER (PARTITION BY r.recording ORDER BY s.firstReleaseDate, r.rg) = 1
        ), stats AS (
            SELECT o.*, coalesce(w.current_week, 0) AS plays, coalesce(w.prior_week, 0) AS previous,
                   coalesce(a.listeners, 0) AS reach, coalesce(t.listeners, 0) AS listeners
            FROM originals o LEFT JOIN audience w USING (recording)
            LEFT JOIN artist_stats a USING (artist) LEFT JOIN recording_stats t USING (recording)
        ), scored AS (
            SELECT *, 'fresh' AS kind,
                   ((try_cast(released AS DATE) - $first_date) // 7) * 12
                   + ln(1 + plays) * 4 + ln(1 + listeners) + ln(1 + reach) + 2 * single::INT AS score
            FROM stats WHERE released BETWEEN $start AND $cutoff AND len(released) = 10
              AND try_cast(released AS DATE) IS NOT NULL AND (reach >= 30 OR listeners >= 5 OR plays >= 5)
            UNION ALL
            SELECT *, 'now' AS kind, plays + greatest(0, plays - previous) AS score
            FROM stats WHERE plays >= 5
            UNION ALL
            SELECT *, 'rising' AS kind, (plays - previous) / sqrt(previous + 5) AS score
            FROM stats WHERE plays >= 5 AND plays - previous >= 3 AND plays >= 1.25 * previous AND reach < 10000
        ), leads AS (
            SELECT * FROM scored
            QUALIFY row_number() OVER (PARTITION BY artist, kind ORDER BY score DESC, recording) = 1
        )
        SELECT kind, c.image, struct_pack(
            artistId := artist::VARCHAR, artistName := c.name, genres := coalesce(c.genres, []),
            recordingId := recording::VARCHAR, title := title, durationMs := durationMs,
            albumId := rg::VARCHAR, albumTitle := album, cover := cover, year := try_cast(left(released, 4) AS INT)
        )
        FROM leads JOIN core c ON c.id = artist WHERE length(trim(c.name)) > 0
        ORDER BY score DESC, recording
    """, {"start": (cutoff - timedelta(days=27)).isoformat(), "cutoff": cutoff.isoformat(),
          "today": today.isoformat(), "first_date": cutoff - timedelta(days=27), "excluded": sorted(excluded)})
    groups = defaultdict(list)
    images = {}
    while batch := cursor.fetchmany(1000):
        for kind, image, track in batch:
            keys = {genre_key(tag) for tag in track["genres"]} & pools.keys()
            limit = PLAYLIST_SIZE * len(CHARTS) if kind == "rising" else PLAYLIST_SIZE
            for key in ("", *keys):
                songs = groups[kind, key]
                if len(songs) < limit:
                    songs.append(track)
                    if image:
                        images[track["artistId"]] = image
    seen = defaultdict(list)
    for kind, (global_name, label) in CHARTS.items():
        for key in ("", *pools):
            ranked = groups.get((kind, key), [])
            if kind == "rising" and ranked:
                headliners = set().union(*seen[key])
                ranked.sort(key=lambda track: track["recordingId"] in headliners)
            songs = unique_tracks(ranked)
            if len(songs) < PLAYLIST_SIZE:
                continue
            ids = {song["recordingId"] for song in songs}
            if any(len(ids & previous) > PLAYLIST_SIZE * .7 for previous in seen[key]):
                continue
            seen[key].append(ids)
            name = label.format(pools[key].name) if key else global_name
            slug = f"{kind}-{key}" if key else f"chart-{kind}"
            image = next((images[t["artistId"]] for t in songs if t["artistId"] in images), None)
            yield Edition(slug, name, kind, [key] if key else [], songs, image)
