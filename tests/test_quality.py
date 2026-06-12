"""The Silver quality contract, validated with DuckDB (no Spark needed).

``transform_silver.QUALITY_SQL`` is a portable boolean predicate — the same
text runs in Spark and in DuckDB — so we can assert on a tiny synthetic
fixture that exactly the bad rows are dropped.
"""
import duckdb
import pytest

from src.transform_silver import CANON, QUALITY_SQL

ROWS = [
    # (vendor, pickup, dropoff, dist, fare, total, passengers) -> keep?
    (1, "2023-01-01 10:00", "2023-01-01 10:20", 3.0, 12.0, 15.0, 1, True),
    (1, "2023-01-01 10:00", "2023-01-01 10:20", 3.0, -5.0, 15.0, 1, False),  # neg fare
    (1, "2023-01-01 10:00", "2023-01-01 10:20", 0.0, 12.0, 15.0, 1, False),  # zero dist
    (1, "2023-01-01 10:00", "2023-01-01 10:20", 3.0, 12.0, 0.0, 1, False),   # zero total
    (1, "2023-01-01 10:20", "2023-01-01 10:00", 3.0, 12.0, 15.0, 1, False),  # dropoff<pickup
    (1, "2022-12-31 23:00", "2022-12-31 23:20", 3.0, 12.0, 15.0, 1, False),  # not 2023
    (1, "2023-01-01 10:00", "2023-01-01 10:20", 3.0, 12.0, 15.0, 0, False),  # 0 passengers
]


@pytest.fixture
def con():
    c = duckdb.connect(":memory:")
    c.sql("""
        CREATE TABLE t (
            "VendorID" BIGINT, tpep_pickup_datetime TIMESTAMP,
            tpep_dropoff_datetime TIMESTAMP, trip_distance DOUBLE,
            fare_amount DOUBLE, total_amount DOUBLE, passenger_count BIGINT,
            keep BOOLEAN)
    """)
    c.executemany("INSERT INTO t VALUES (?,?,?,?,?,?,?,?)", ROWS)
    return c


def test_quality_predicate_keeps_only_good_rows(con):
    kept = con.sql(f"SELECT count(*) FROM t WHERE {QUALITY_SQL}").fetchone()[0]
    expected = sum(1 for r in ROWS if r[-1])
    assert kept == expected == 1


def test_each_bad_row_is_individually_dropped(con):
    good = con.sql(f"SELECT * FROM t WHERE {QUALITY_SQL} AND keep").fetchall()
    bad_passing = con.sql(
        f"SELECT count(*) FROM t WHERE {QUALITY_SQL} AND NOT keep").fetchone()[0]
    assert len(good) == 1          # the one good row survives
    assert bad_passing == 0        # no bad row sneaks through


def test_canon_schema_covers_model_features():
    # the columns the model needs must all be in the canonical cast map
    needed = {"VendorID", "tpep_pickup_datetime", "trip_distance",
              "fare_amount", "total_amount", "PULocationID", "payment_type"}
    assert needed <= set(CANON)
