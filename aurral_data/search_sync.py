import os
import sys
from contextlib import contextmanager
from pathlib import Path

import duckdb

from build import check_limit
from origin_sync import push_delta, write_labels_delta, write_search_delta
from search_index import KINDS, SCRATCH, init_sqlite, label_releases, log, table_exists

root = Path(os.environ.get("DATA_DIR", Path(__file__).resolve().parent))
work = Path(os.environ.get("WORK", root / "work"))
SEARCH_LIMIT = int(os.environ.get("SEARCH_LIMIT", "100000"))
CHUNK_ROWS = 100_000
# Part of every digest, per kind. The digest is of the query's row, so raise a kind's version when
# search_index.py changes how that kind's query row becomes a search row: every row of the kind is then sent
# again, and the other kinds are left alone.
SEARCH_FORMAT = {"artists": 1, "albums": 2, "tracks": 1, "labels": 1}


@contextmanager
def connect():
    with duckdb.connect() as con:
        con.execute(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY', '6GB')}'")
        con.execute(f"SET threads={os.environ.get('DUCKDB_THREADS', '4')}")
        con.execute(f"SET temp_directory='{work / 'tmp'}'")
        con.execute("SET preserve_insertion_order=false")
        # Attached first: a second run stops here, before it can touch the first one's scratch file.
        con.execute(f"ATTACH '{work / 'search-state.duckdb'}' AS state")
        scratch = work / "tmp" / "search-scratch.duckdb"
        leftovers = (scratch, scratch.with_name(scratch.name + ".wal"))
        try:
            scratch.parent.mkdir(parents=True, exist_ok=True)
            for path in leftovers:
                path.unlink(missing_ok=True)
            con.execute(f"ATTACH '{scratch}' AS scratch")
            con.execute(f"ATTACH '{work / 'build.duckdb'}' AS build (READ_ONLY)")
            for kind in KINDS:
                con.execute(f"CREATE TABLE IF NOT EXISTS state.main.{kind} (id VARCHAR, digest UHUGEINT)")
            con.execute("USE build")
            yield con
        finally:
            con.close()
            for path in leftovers:
                path.unlink(missing_ok=True)


def absent(con: duckdb.DuckDBPyConnection, kind: str) -> bool:
    if kind == "labels" and not table_exists(con, "labels"):
        log(f"search/{kind}: labels table not present in build.duckdb, skipping")
        return True
    return False


def digests(con: duckdb.DuckDBPyConnection, kind: str) -> str:
    # Every row of the kind with its digest, after staging what the kind's query reads.
    spec = KINDS[kind]
    if spec.stage:
        spec.stage(con)
    return f"""
        SELECT id, md5_number(to_json(q)::VARCHAR || '{SEARCH_FORMAT[kind]}') AS digest, q AS source
        FROM ({spec.query(con)}) AS q({", ".join(spec.columns)})
    """


def record(con: duckdb.DuckDBPyConnection, kind: str, relation: str) -> None:
    con.execute("BEGIN")
    con.execute(f"DELETE FROM state.main.{kind}")
    con.execute(f"INSERT INTO state.main.{kind} SELECT id, digest FROM {relation}")
    con.execute("COMMIT")


def push(con: duckdb.DuckDBPyConnection, kind: str, upserts: list[tuple], deleted: list[str]) -> None:
    fields = KINDS[kind].fields
    path = work / "tmp" / f"delta-search-{kind}-{os.getpid()}.sqlite"
    try:
        if kind == "labels":
            releases = ()
            if upserts:
                con.execute("CREATE OR REPLACE TEMP TABLE touched_labels AS SELECT unnest(?::UUID[]) AS label",
                            [[row[0] for row in upserts]])
                releases = label_releases(con, "AND lr.label IN (SELECT label FROM touched_labels)")
            redirects = [(old, row[0]) for row in upserts for old in row[-1]]
            write_labels_delta(path, fields, [row[:-1] for row in upserts], deleted, releases, redirects)
        else:
            write_search_delta(path, fields, upserts, deleted)
        push_delta(kind, path)
    finally:
        path.unlink(missing_ok=True)


def sync(kind: str, bulk: bool = False, dry_run: bool = False) -> None:
    spec = KINDS[kind]
    sent = f"state.main.{kind}"
    changed = f"SELECT id, digest, source FROM {SCRATCH}.fresh WHERE source IS NOT NULL"
    with connect() as con:
        if absent(con, kind):
            return
        # Every row's digest, and the row itself only where the origin does not have that digest.
        con.execute(f"""
            CREATE TABLE {SCRATCH}.fresh AS
            SELECT f.id, f.digest, CASE WHEN s.digest IS DISTINCT FROM f.digest THEN f.source END AS source
            FROM ({digests(con, kind)}) f
            LEFT JOIN {sent} s ON s.id = f.id
        """)
        con.execute(f"CREATE TABLE {SCRATCH}.removed AS SELECT id FROM {sent} ANTI JOIN {SCRATCH}.fresh USING (id)")
        upserts = con.execute(f"SELECT count(*) FROM ({changed})").fetchone()[0]
        deletes = con.execute(f"SELECT count(*) FROM {SCRATCH}.removed").fetchone()[0]
        log(f"sync/{kind}: {upserts} upserts, {deletes} deletes")
        if dry_run or not (upserts or deletes):
            return
        check_limit(f"sync/{kind}", upserts + deletes, SEARCH_LIMIT, bulk)
        rows = con.cursor().execute(f"SELECT unnest(source) FROM ({changed})")
        while batch := rows.fetchmany(CHUNK_ROWS):
            push(con, kind, [spec.row(row) for row in batch], [])
        rows = con.cursor().execute(f"SELECT id FROM {SCRATCH}.removed")
        while batch := rows.fetchmany(CHUNK_ROWS):
            push(con, kind, [], [entity_id for (entity_id,) in batch])
        # The state moves once the origin has everything: a run that stops part way sends it all again.
        con.execute("BEGIN")
        con.execute(f"DELETE FROM {sent} WHERE id IN (SELECT id FROM ({changed}) UNION ALL SELECT id FROM {SCRATCH}.removed)")
        con.execute(f"INSERT INTO {sent} SELECT id, digest FROM ({changed})")
        con.execute("COMMIT")
        log(f"sync/{kind}: pushed to origin")


def seed(kind: str, out_dir: Path) -> None:
    spec = KINDS[kind]
    path = out_dir / f"{kind}.sqlite"
    with connect() as con:
        if absent(con, kind):
            return
        log(f"search/{kind}: querying build.duckdb")
        con.execute(f"CREATE TABLE {SCRATCH}.fresh AS {digests(con, kind)}")
        db = init_sqlite(path, spec.schema)
        marks = ", ".join("?" for _ in range(len(spec.fields) + 1))
        rows = con.cursor().execute(f"SELECT unnest(source) FROM {SCRATCH}.fresh ORDER BY {spec.order}")
        count = 0
        redirects = []
        while batch := rows.fetchmany(25_000):
            found = [spec.row(row) for row in batch]
            db.executemany(f"INSERT INTO {kind} VALUES ({marks})",
                           [(count + n, *row[:len(spec.fields)]) for n, row in enumerate(found, 1)])
            db.commit()
            count += len(found)
            if kind == "labels":
                redirects.extend((old, row[0]) for row in found for old in row[-1])
            if count % 500_000 == 0:
                log(f"search/{kind}: inserted {count}")
        if kind == "labels":
            db.executemany("INSERT OR REPLACE INTO label_redirects VALUES (?, ?)", redirects)
            db.executemany("INSERT OR REPLACE INTO label_releases VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                           label_releases(con))
            db.commit()
        record(con, kind, f"{SCRATCH}.fresh")
    # DuckDB is closed first: SQLite sorts the indexes in memory, and the two together can outgrow the container.
    log(f"search/{kind}: building indexes & FTS5 ({count} rows)")
    db.executescript(spec.indexes)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.commit()
    db.close()
    log(f"search/{kind}: done ({path.stat().st_size / 1_048_576:.1f} MiB)")


def record_state(kind: str) -> None:
    with connect() as con:
        if absent(con, kind):
            return
        record(con, kind, f"({digests(con, kind)})")
        count = con.execute(f"SELECT count(*) FROM state.main.{kind}").fetchone()[0]
        log(f"record-state/{kind}: the origin has the build store's {count} rows")


def kinds(arg: str | None) -> list[str]:
    return list(KINDS) if arg in (None, "all") else [arg]


def main() -> None:
    cmd = sys.argv[1]
    args = sys.argv[2:]
    if cmd == "sync":
        bulk = os.environ.get("ALLOW_BULK") == "1"
        dry_run = os.environ.get("DRY_RUN") == "1"
        for kind in kinds(args[0] if args else None):
            sync(kind, bulk=bulk, dry_run=dry_run)
    elif cmd == "seed":
        for kind in kinds(args[1] if len(args) > 1 else None):
            seed(kind, Path(args[0]))
    elif cmd == "record-state":
        for kind in kinds(args[0] if args else None):
            record_state(kind)
    else:
        raise SystemExit(f"Unknown command: {cmd}")


if __name__ == "__main__":
    main()
