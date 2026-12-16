from datetime import date, timedelta
from pathlib import Path

import duckdb


def reduce_recent(con: duckdb.DuckDBPyConnection, source: Path, target: Path, today: date) -> None:
    temporary = target.with_suffix(".part")
    rows, = con.execute("""
        COPY (
            SELECT DISTINCT listened_at::DATE AS day, try_cast(recording_mbid AS UUID) AS recording, user_id
            FROM read_parquet(?)
            WHERE listened_at >= ? AND listened_at < ? AND recording IS NOT NULL AND user_id IS NOT NULL
        ) TO ? (FORMAT parquet)
    """, [str(source), today - timedelta(days=28), today + timedelta(days=1), str(temporary)]).fetchone()
    if rows:
        temporary.replace(target)
    else:
        temporary.unlink()


def weekly_audience(con: duckdb.DuckDBPyConnection, folder: Path, today: date) -> date | None:
    con.execute("CREATE OR REPLACE TEMP TABLE audience (recording UUID, current_week BIGINT, prior_week BIGINT)")
    if not any(folder.glob("*.parquet")):
        return None
    files = str(folder / "*.parquet")
    days = con.execute("""
        SELECT day, count(*) FROM read_parquet(?) WHERE day BETWEEN ? AND ?
        GROUP BY day ORDER BY day DESC
    """, [files, today - timedelta(days=20), today]).fetchall()
    if len(days) < 15:
        return None
    end = days[0][0]
    counts = [n for day, n in days if end - timedelta(days=14) <= day < end]
    if (today - end).days > 5 or len(counts) != 14 or min(counts) < max(counts) * .3:
        return None
    con.execute("""
        INSERT INTO audience
        SELECT recording, count(DISTINCT user_id) FILTER (WHERE day >= $boundary) AS current_week,
               count(DISTINCT user_id) FILTER (WHERE day < $boundary) AS prior_week
        FROM read_parquet($files)
        WHERE day >= $start AND day < $end_date
        GROUP BY recording HAVING current_week >= 5
    """, {"files": files, "start": end - timedelta(days=14), "boundary": end - timedelta(days=7), "end_date": end})
    return end - timedelta(days=1)
