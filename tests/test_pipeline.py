"""Правила чистки і допоміжні функції пайплайну."""
import math

from pyspark.sql import functions as F

RAW = ["ride_id", "rideable_type", "started_at", "ended_at", "start_station_name", "start_station_id",
       "end_station_name", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng", "member_casual"]


def _raw(spark, rows):
    df = spark.createDataFrame(rows, RAW)
    return df.withColumn("_source_file", F.lit("f.csv")).withColumn("source_month", F.lit("202606"))


def _row(ride_id="r1", start="2026-06-01 08:00:00.000", end="2026-06-01 08:10:00.000",
         s=("40.7580", "-73.9850"), e=("40.7484", "-73.9857"), sid="5303.06_"):
    return (ride_id, "Electric_Bike", start, end, "A", sid, "B", "6000.01", s[0], s[1], e[0], e[1], "Member")


def test_iso_dow(spark):
    from citibike.pipeline import iso_dow
    # 2026-06-01 понеділок, 2026-06-07 неділя
    r = spark.createDataFrame([("2026-06-01",), ("2026-06-07",)], ["d"]).select(iso_dow(F.to_date("d")).alias("x")).collect()
    assert [x.x for x in r] == [1, 7]


def test_haversine_matches_reference(spark):
    from citibike.pipeline import haversine_km
    lat1, lng1, lat2, lng2 = 40.7580, -73.9850, 40.7484, -73.9857
    got = spark.createDataFrame([(lat1, lng1, lat2, lng2)], ["a", "b", "c", "d"]).select(
        haversine_km(F.col("a"), F.col("b"), F.col("c"), F.col("d")).alias("km")).first().km
    p = math.pi / 180
    h = math.sin((lat2 - lat1) * p / 2) ** 2 + math.cos(lat1 * p) * math.cos(lat2 * p) * math.sin((lng2 - lng1) * p / 2) ** 2
    assert abs(got - 2 * 6371.0088 * math.asin(math.sqrt(h))) < 1e-6
    assert 1.0 < got < 1.2


def test_parse_bronze_types_and_cleaning(spark):
    from citibike.pipeline import parse_bronze
    r = parse_bronze(_raw(spark, [_row()])).first()
    assert r.rideable_type == "electric_bike" and r.member_casual == "member"
    assert r.start_station_id == "5303.06"          # хвостове '_' прибрано
    assert abs(r.duration_min - 10.0) < 1e-9
    assert r._dup_rank == 1


def test_dq_rules_each_reason(spark):
    from citibike.config import CLEANING
    from citibike.pipeline import add_dq_reason, parse_bronze
    rows = [
        _row("ok"),
        _row("dup"), _row("dup"),                                                   # дубль: друга копія відкидається
        _row("bad_ts", start="not a date"),
        _row("neg", start="2026-06-01 08:10:00.000", end="2026-06-01 08:00:00.000"),
        _row("short", end="2026-06-01 08:00:30.000"),
        _row("long", end="2026-06-01 12:00:00.000"),
        _row("no_end", e=(None, None)),
        _row("far", s=("41.5", "-73.9850")),
        _row("fast", e=("40.9000", "-73.7000"), end="2026-06-01 08:05:00.000"),
    ]
    got = {r.ride_id + ("#2" if r._dup_rank > 1 else ""): r.dq_reason
           for r in add_dq_reason(parse_bronze(_raw(spark, rows)), CLEANING).collect()}
    assert got["ok"] is None and got["dup"] is None
    assert got["dup#2"] == "duplicate_ride_id"
    assert got["bad_ts"] == "bad_timestamp"
    assert got["neg"] == "non_positive_duration"
    assert got["short"] == "too_short"
    assert got["long"] == "too_long"
    assert got["no_end"] == "missing_end_coords"
    assert got["far"] == "start_outside_bbox"
    assert got["fast"] == "implausible_speed"


def test_add_features_h3_and_round_trip(spark):
    from citibike.config import CLEANING
    from citibike.pipeline import add_dq_reason, add_features, parse_bronze
    df = add_dq_reason(parse_bronze(_raw(spark, [_row(e=("40.7580", "-73.9850"))])), CLEANING)
    r = add_features(df, CLEANING, [8, 9]).first()
    assert r.is_round_trip is True
    assert r.start_h3_r9 == r.end_h3_r9 and r.start_h3_r8 is not None
    assert r.start_hour == 8 and r.start_dow == 1 and r.is_weekend is False
