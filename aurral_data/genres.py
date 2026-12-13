import os
import re
import unicodedata
from pathlib import Path

import asyncpg
import duckdb

SQL = Path(__file__).resolve().parent / "sql"
DSN = os.environ.get("MUSICBRAINZ_DSN", "postgresql://musicbrainz:musicbrainz@127.0.0.1:5432/musicbrainz_db")
PRIOR_VOTES = 2.0
SUBGENRE_WEIGHT = 0.75
MIN_DIRECT_FOR_SUBGENRE = 2
SMALL_ARTIST_MAX_VOTES = 3


def genre_key(name: str) -> str:
    text = unicodedata.normalize("NFKD", name).lower()
    return re.sub(r"[^a-z0-9]+", "-", text).strip("-")


async def export(folder: Path) -> tuple[Path, Path]:
    folder.mkdir(parents=True, exist_ok=True)
    counts_path = folder / "artist_genre_counts.csv"
    subgenres_path = folder / "genre_subgenres.csv"
    connection = await asyncpg.connect(DSN, command_timeout=600)
    try:
        await connection.copy_from_query(
            (SQL / "artist_genre_counts.sql").read_text(),
            output=str(counts_path),
            format="csv",
        )
        await connection.copy_from_query(
            (SQL / "genre_subgenres.sql").read_text(),
            output=str(subgenres_path),
            format="csv",
        )
    finally:
        await connection.close()
    return counts_path, subgenres_path


def genre_artists(
    con: duckdb.DuckDBPyConnection,
    counts_path: Path,
    subgenres_path: Path,
    limit: int,
) -> list[tuple[str, str]]:
    return con.execute(
        f"""
        WITH counts AS (
            SELECT artist, genre, count::DOUBLE AS cnt
            FROM read_csv(
                ?,
                auto_detect=false,
                header=false,
                delim=',',
                quote='"',
                escape='"',
                columns={{'artist': 'UUID', 'genre': 'VARCHAR', 'count': 'BIGINT'}}
            )
            WHERE count > 0
        ),
        subgenres AS (
            SELECT parent, child
            FROM read_csv(
                ?,
                auto_detect=false,
                header=false,
                delim=',',
                quote='"',
                escape='"',
                columns={{'parent': 'VARCHAR', 'child': 'VARCHAR'}}
            )
        ),
        artist_max AS (
            SELECT artist, max(cnt) AS max_cnt
            FROM counts
            GROUP BY artist
        ),
        child_boost AS (
            SELECT c.artist, s.parent AS genre, max(c.cnt) AS child_cnt
            FROM counts c
            JOIN subgenres s ON s.child = c.genre
            GROUP BY c.artist, s.parent
        ),
        artists AS (
            SELECT DISTINCT ON (id) id, name, image FROM core
        ),
        listeners AS (
            SELECT artist, max(listeners) AS listeners FROM artist_stats GROUP BY artist
        ),
        scored AS (
            SELECT
                t.genre,
                a.id,
                a.name,
                a.image,
                coalesce(l.listeners, 0) AS listeners,
                CASE
                    WHEN t.cnt >= {MIN_DIRECT_FOR_SUBGENRE} OR m.max_cnt <= {SMALL_ARTIST_MAX_VOTES}
                        THEN greatest(t.cnt, {SUBGENRE_WEIGHT} * coalesce(b.child_cnt, 0.0))
                    ELSE t.cnt
                END / (m.max_cnt + {PRIOR_VOTES}) AS affinity
            FROM counts t
            JOIN artists a ON a.id = t.artist
            JOIN artist_max m ON m.artist = t.artist
            LEFT JOIN child_boost b ON b.artist = t.artist AND b.genre = t.genre
            LEFT JOIN listeners l ON l.artist = a.id
        )
        SELECT
            genre,
            to_json(list(struct_pack(id := id, name := name, image := image, listeners := shown(listeners)) ORDER BY rank))
        FROM (
            SELECT
                genre, id, name, image, listeners,
                row_number() OVER (
                    PARTITION BY genre
                    ORDER BY pow(affinity, 2.0) * listeners DESC, affinity DESC, listeners DESC, id
                ) AS rank
            FROM scored
        )
        WHERE rank <= ?
        GROUP BY genre
        """,
        [str(counts_path), str(subgenres_path), limit],
    ).fetchall()
