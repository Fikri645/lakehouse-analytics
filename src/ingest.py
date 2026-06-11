"""Bronze ingestion — download NYC TLC Yellow Taxi monthly Parquet.

Raw files land in ``lake/bronze/`` untouched (the bronze contract: keep the
source byte-for-byte; all cleaning happens later in Spark). Idempotent:
already-downloaded months are skipped.

Usage:
    python -m src.ingest                 # full year (config.YEAR)
    python -m src.ingest --months 01 02  # just January + February
"""
from __future__ import annotations

import argparse

import requests

from src import config


def download(url: str, dest, chunk=1 << 20) -> int:
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        total = 0
        with open(dest, "wb") as f:
            for part in r.iter_content(chunk_size=chunk):
                f.write(part)
                total += len(part)
    return total


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", nargs="*", default=config.MONTHS)
    ap.add_argument("--year", type=int, default=config.YEAR)
    args = ap.parse_args()

    # zone lookup (small dimension table)
    zone_dest = config.BRONZE_DIR / "taxi_zone_lookup.csv"
    if not zone_dest.exists():
        n = download(config.TLC_ZONE_LOOKUP, zone_dest)
        print(f"[ingest] zone lookup -> {zone_dest.name} ({n:,} B)")

    grand = 0
    for m in args.months:
        dest = config.BRONZE_DIR / f"yellow_{args.year}-{m}.parquet"
        if dest.exists():
            print(f"[ingest] skip {dest.name} (exists)")
            continue
        url = config.tlc_url(args.year, m)
        n = download(url, dest)
        grand += n
        print(f"[ingest] {dest.name}  {n / 1e6:.1f} MB")
    print(f"[ingest] done — {grand / 1e6:.1f} MB new across "
          f"{len(args.months)} months")


if __name__ == "__main__":
    main()
