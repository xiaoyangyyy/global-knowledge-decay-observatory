"""Verify the v1.0.0 release, then reconstruct a portable DuckDB."""
from pathlib import Path
import argparse
import hashlib
import re

import duckdb

ROOT = Path(__file__).resolve().parents[1]
ROWS = {"batches": 45, "census": 45, "urls": 129892154, "wiki_edges": 215851404}


def verify(directory):
    files = {}
    for line in (directory / "SHA256SUMS.txt").read_text(encoding="ascii").splitlines():
        digest, name = line.split("  ", 1)
        if not re.fullmatch(r"[a-z0-9_.-]+", name) or name in files:
            raise ValueError(f"Unexpected filename {name!r}")
        path = directory / name
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError(f"Checksum mismatch for {name}")
        files[name] = str(path)
    if not {"checks.zip", "seed.zip"}.issubset(files):
        raise ValueError("Incomplete asset manifest")
    return files


def restore(directory, target):
    tmp = target.with_name(target.name + ".building")
    if target.exists() or tmp.exists():
        raise FileExistsError("Choose a new output database path")
    files = verify(directory)
    with duckdb.connect(str(tmp), config={"threads": 1, "memory_limit": "256MB"}) as db:
        db.execute("SET preserve_insertion_order=false")
        db.execute((ROOT / "data/schema.sql").read_text(encoding="utf8"))
        for table, expected in ROWS.items():
            parts = [files[k] for k in sorted(files) if re.fullmatch(table+r"-\d+\.parquet", k)]
            if not parts:
                raise ValueError(f"Missing files for {table}")
            db.execute(f"INSERT INTO {table} SELECT * FROM read_parquet(?,hive_partitioning=false)", [parts])
            actual = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            if actual != expected:
                raise ValueError(f"{table} row count mismatch ({actual})")
            print(table, actual, flush=True)
        db.execute((ROOT / "data/eligible.sql").read_text(encoding="utf8"))
        if db.execute("SELECT count(*) FROM eligible_urls").fetchone()[0] != 100000000:
            raise ValueError("Candidate count mismatch")
        if db.execute("SELECT sum(positions) FROM batches").fetchone()[0] != 217854961:
            raise ValueError("Source position count mismatch")
        db.execute("CHECKPOINT")
    tmp.rename(target)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("target", type=Path)
    args = parser.parse_args()
    restore(args.directory, args.target)
