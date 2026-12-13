import os
import shutil
import sys
import tarfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from recent import reduce_recent

out_dir = Path(sys.argv[1])
source = Path(sys.argv[2])
tmp = out_dir / "tmp"
today = datetime.now(timezone.utc).date()
for sub in ("recording", "release", "recent", "tmp"):
    (out_dir / sub).mkdir(parents=True, exist_ok=True)

con = duckdb.connect()
con.execute(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY', '7GB')}'")
con.execute(f"SET threads={os.environ.get('DUCKDB_THREADS', '4')}")
con.execute(f"SET temp_directory='{tmp}'")


def reduce(file: Path, stem: str) -> None:
    reduce_recent(con, file, out_dir / "recent" / f"{stem}.parquet", today)
    for kind in ("recording", "release"):
        target = out_dir / kind / f"{stem}.parquet"
        if target.exists():
            continue
        con.execute(f"""
            COPY (
                SELECT {kind}_mbid AS mbid, user_id, count(*) AS n
                FROM read_parquet('{file}')
                WHERE {kind}_mbid IS NOT NULL
                GROUP BY ALL
            ) TO '{target}.part' (FORMAT parquet)
        """)
        Path(f"{target}.part").rename(target)


with tarfile.open(source, "r:") as archive:
    for member in archive:
        if not member.name.endswith(".parquet"):
            continue
        stem = f"{Path(member.name).parent.name}-{Path(member.name).stem}"
        if all((out_dir / kind / f"{stem}.parquet").exists() for kind in ("recording", "release")):
            continue
        extracted = tmp / f"{stem}.parquet"
        with archive.extractfile(member) as reader, extracted.open("wb") as writer:
            shutil.copyfileobj(reader, writer)
        reduce(extracted, stem)
        extracted.unlink()
        print(stem, flush=True)
cutoff = (datetime.now(timezone.utc) - timedelta(days=28)).timestamp()
for file in (out_dir / "recent").glob("*.parquet"):
    if file.stat().st_mtime < cutoff:
        file.unlink()
print("DONE", flush=True)
