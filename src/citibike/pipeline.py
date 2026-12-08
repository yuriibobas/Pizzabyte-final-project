"""Пайплайн Bronze -> Silver -> Gold. Лише функції; запуск у scripts/run_pipeline.py.

Контракт Silver і Gold описано в docs/data_contract.md.
"""

import os
import time
from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from ._runtime import spark
from .config import *  # noqa: F401,F403  (назви таблиць, пороги, analysis_months)

RAW_COLUMNS = [
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_name", "start_station_id", "end_station_name", "end_station_id",
    "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
]


#
# ## Допоміжні функції


def list_months(csv_dir: str, months=None) -> list:
    """Повертає список місяців YYYYMM, що є в csv_dir (або перевіряє переданий список)."""
    available = sorted(d for d in os.listdir(csv_dir) if d.isdigit() and len(d) == 6)
    if months is None:
        return available
    missing = set(months) - set(available)
    if missing:
        raise ValueError(f"Немає розпакованих місяців: {sorted(missing)}. Доступні: {available}")
    return sorted(months)


def write_by_month(df: DataFrame, table: str, months: list, full_refresh: bool) -> None:
    """Пише Delta-таблицю. Інкрементально перезаписує лише оброблені місяці (replaceWhere по source_month),
    тому повторний запуск ідемпотентний, а додавання нового місяця не чіпає старі."""
    writer = df.write.format("delta")
    if full_refresh or not spark.catalog.tableExists(table):
        writer.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    else:
        cond = "source_month IN (" + ", ".join(f"'{m}'" for m in months) + ")"
        writer.mode("overwrite").option("replaceWhere", cond).saveAsTable(table)


def iso_dow(col):
    """День тижня 1=пн ... 7=нд (Spark dayofweek дає 1=нд)."""
    return ((F.dayofweek(col) + 5) % 7) + 1


def haversine_km(lat1, lng1, lat2, lng2):
    """Пряма відстань між двома точками на сфері, км."""
    r = 6371.0088
    dlat = F.radians(lat2 - lat1)
    dlng = F.radians(lng2 - lng1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlng / 2) ** 2
    return 2 * r * F.asin(F.least(F.sqrt(a), F.lit(1.0)))


def in_bbox(lat, lng, bbox: dict):
    return lat.between(bbox["lat_min"], bbox["lat_max"]) & lng.between(bbox["lng_min"], bbox["lng_max"])


class Timer:
    """Простий замір часу кроку, щоб у презентації показати, скільки йде обробка."""
    def __init__(self, name):
        self.name = name
    def __enter__(self):
        self.t0 = time.time()
        return self
    def __exit__(self, *exc):
        self.seconds = time.time() - self.t0
        print(f"[{self.name}] {self.seconds:.1f} с")


#
# ## Bronze: CSV як є, усе string + метадані походження


def read_raw(csv_dir: str, months: list) -> DataFrame:
    """Читає CSV по місяцях і об'єднує за назвами колонок (порядок колонок у файлах різних місяців може відрізнятись)."""
    parts = []
    for m in months:
        df = (
            spark.read.option("header", True).option("inferSchema", False)
            .csv(f"{csv_dir}/{m}/*.csv")
        )
        missing = set(RAW_COLUMNS) - set(df.columns)
        if missing:
            raise ValueError(f"{m}: у CSV немає колонок {sorted(missing)}")
        parts.append(
            df.select(*RAW_COLUMNS, F.col("_metadata.file_path").alias("_source_file"))
              .withColumn("source_month", F.lit(m))
        )
    return reduce(DataFrame.unionByName, parts).withColumn("_ingested_at", F.current_timestamp())


def build_bronze(months: list, full_refresh: bool = False) -> int:
    with Timer("bronze"):
        write_by_month(read_raw(CSV_DIR, months), T_BRONZE, months, full_refresh)
    n = spark.table(T_BRONZE).where(F.col("source_month").isin(months)).count()
    print(f"Bronze: {n:,} рядків за {len(months)} міс.")
    return n


#
# ## Silver: типи, правила чистки, ознаки часу, H3


def parse_bronze(df: DataFrame) -> DataFrame:
    """Приводить типи (ANSI-безпечно через try_*), нормалізує категорії, рахує тривалість, відстань, швидкість."""
    def clean_station_id(c):
        v = F.regexp_replace(F.trim(F.col(c)), r"[_\s]+$", "")   # приклад з даних: '5303.06_'
        return F.when(v == "", None).otherwise(v)

    df = (
        df.withColumn("ride_id", F.trim("ride_id"))
          .withColumn("rideable_type", F.lower(F.trim("rideable_type")))
          .withColumn("member_casual", F.lower(F.trim("member_casual")))
          .withColumn("started_at", F.expr("try_to_timestamp(started_at)"))
          .withColumn("ended_at", F.expr("try_to_timestamp(ended_at)"))
          .withColumn("start_lat", F.expr("try_cast(start_lat AS DOUBLE)"))
          .withColumn("start_lng", F.expr("try_cast(start_lng AS DOUBLE)"))
          .withColumn("end_lat", F.expr("try_cast(end_lat AS DOUBLE)"))
          .withColumn("end_lng", F.expr("try_cast(end_lng AS DOUBLE)"))
          .withColumn("start_station_id", clean_station_id("start_station_id"))
          .withColumn("end_station_id", clean_station_id("end_station_id"))
          .withColumn("start_station_name", F.trim("start_station_name"))
          .withColumn("end_station_name", F.trim("end_station_name"))
          .withColumn("duration_min", F.expr("timestampdiff(SECOND, started_at, ended_at)") / 60.0)
          .withColumn("distance_km", haversine_km(F.col("start_lat"), F.col("start_lng"), F.col("end_lat"), F.col("end_lng")))
          .withColumn("speed_kmh", F.expr("try_divide(distance_km, duration_min / 60.0)"))
    )
    # Дублікати ride_id не видаляємо мовчки, а нумеруємо: перша копія лишається, решта йде в rejected з причиною.
    # (Перевірка в 00_setup показала dup_ratio = 1.0, але це округлення до 3 знаків: ~500 дублів на 20 млн його не змінюють.)
    w = Window.partitionBy("ride_id").orderBy("_source_file", "started_at")
    return df.withColumn("_dup_rank", F.row_number().over(w))


def add_dq_reason(df: DataFrame, c: dict) -> DataFrame:
    """Перша причина, з якої рядок відкидається; null = рядок чистий. Порядок важливий."""
    reason = (
        F.when(F.col("ride_id").isNull() | (F.col("ride_id") == ""), "missing_ride_id")
         .when(F.col("_dup_rank") > 1, "duplicate_ride_id")
         .when(F.col("started_at").isNull() | F.col("ended_at").isNull(), "bad_timestamp")
         .when(F.col("duration_min") <= 0, "non_positive_duration")
         .when(F.col("duration_min") < c["min_duration_min"], "too_short")
         .when(F.col("duration_min") > c["max_duration_min"], "too_long")
         .when(F.col("start_lat").isNull() | F.col("start_lng").isNull(), "missing_start_coords")
         .when(F.col("end_lat").isNull() | F.col("end_lng").isNull(), "missing_end_coords")
         .when(~in_bbox(F.col("start_lat"), F.col("start_lng"), c["bbox"]), "start_outside_bbox")
         .when(~in_bbox(F.col("end_lat"), F.col("end_lng"), c["bbox"]), "end_outside_bbox")
         .when(F.col("speed_kmh") > c["max_speed_kmh"], "implausible_speed")
    )
    return df.withColumn("dq_reason", reason)


def add_features(df: DataFrame, c: dict, resolutions: list) -> DataFrame:
    """Ознаки часу, поїздка по колу і комірки H3 (лише для чистих рядків, щоб H3 не отримав невалідні координати)."""
    df = (
        df.withColumn("start_date", F.to_date("started_at"))
          .withColumn("start_month", F.date_format("started_at", "yyyyMM"))
          .withColumn("start_hour", F.hour("started_at"))
          .withColumn("start_dow", iso_dow(F.col("started_at")))
          .withColumn("is_weekend", iso_dow(F.col("started_at")) >= 6)
          .withColumn(
              "is_round_trip",
              F.coalesce(F.col("start_station_id") == F.col("end_station_id"), F.lit(False))
              | (F.col("distance_km") < c["round_trip_max_km"]),
          )
    )
    for res in resolutions:
        df = (
            df.withColumn(f"start_h3_r{res}", F.expr(f"h3_longlatash3(start_lng, start_lat, {res})"))
              .withColumn(f"end_h3_r{res}", F.expr(f"h3_longlatash3(end_lng, end_lat, {res})"))
        )
    return df


def silver_columns(resolutions: list) -> list:
    h3_cols = [f"{side}_h3_r{res}" for side in ("start", "end") for res in resolutions]
    return [
        "ride_id", "rideable_type", "member_casual",
        "started_at", "ended_at", "start_date", "start_month", "start_hour", "start_dow", "is_weekend",
        "duration_min", "distance_km", "speed_kmh", "is_round_trip",
        "start_station_id", "start_station_name", "end_station_id", "end_station_name",
        "start_lat", "start_lng", "end_lat", "end_lng",
        *h3_cols,
        "source_month", "_source_file", "_ingested_at",
    ]


REJECTED_COLUMNS = [
    "ride_id", "rideable_type", "member_casual", "started_at", "ended_at", "duration_min",
    "start_lat", "start_lng", "end_lat", "end_lng", "distance_km", "speed_kmh",
    "dq_reason", "source_month", "_source_file",
]


def build_silver(months: list, full_refresh: bool = False) -> None:
    bronze = spark.table(T_BRONZE).where(F.col("source_month").isin(months))
    checked = add_dq_reason(parse_bronze(bronze), CLEANING)

    with Timer("silver"):
        clean = add_features(checked.where(F.col("dq_reason").isNull()), CLEANING, H3_RESOLUTIONS)
        write_by_month(clean.select(*silver_columns(H3_RESOLUTIONS)), T_SILVER, months, full_refresh)

    with Timer("rejected"):
        rejected = checked.where(F.col("dq_reason").isNotNull()).select(*REJECTED_COLUMNS)
        write_by_month(rejected, T_REJECTED, months, full_refresh)


def build_dq_report(months: list) -> DataFrame:
    """Зведення: скільки рядків пройшло (ok) і скільки відкинуто з кожної причини, по місяцях."""
    ok = (
        spark.table(T_SILVER).where(F.col("source_month").isin(months))
        .groupBy("source_month").agg(F.count("*").alias("rows"))
        .withColumn("dq_reason", F.lit("ok"))
    )
    bad = (
        spark.table(T_REJECTED).where(F.col("source_month").isin(months))
        .groupBy("source_month", "dq_reason").agg(F.count("*").alias("rows"))
    )
    w = Window.partitionBy("source_month")
    report = (
        ok.select("source_month", "dq_reason", "rows").unionByName(bad)
        .withColumn("share_pct", F.round(100 * F.col("rows") / F.sum("rows").over(w), 3))
    )
    report.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_DQ)
    return spark.table(T_DQ).orderBy("source_month", F.desc("rows"))


#
# ## Gold: `gold_cell_hour`
# Одна строка = комірка H3 × година, де був хоча б один виїзд або приїзд (таблиця розріджена: нульові години не зберігаються).
# `net_flow = arrivals - departures`: > 0 велосипеди накопичуються, < 0 закінчуються.
# Для моделі потрібна щільна сітка (усі комірки × усі години з нулями); її будує ноутбук моделі.


def build_gold_cell_hour(res: int = GOLD_RES) -> None:
    silver = spark.table(T_SILVER)
    dep = (
        silver.groupBy(F.col(f"start_h3_r{res}").alias("h3_cell"), F.date_trunc("hour", "started_at").alias("hour_ts"))
        .agg(F.count("*").alias("departures"))
    )
    arr = (
        silver.groupBy(F.col(f"end_h3_r{res}").alias("h3_cell"), F.date_trunc("hour", "ended_at").alias("hour_ts"))
        .agg(F.count("*").alias("arrivals"))
    )
    with Timer("gold_cell_hour"):
        gold = (
            dep.join(arr, ["h3_cell", "hour_ts"], "full")
            .fillna(0, ["departures", "arrivals"])
            .withColumn("net_flow", F.col("arrivals") - F.col("departures"))
            .withColumn("date", F.to_date("hour_ts"))
            .withColumn("hour_of_day", F.hour("hour_ts"))
            .withColumn("dow", iso_dow(F.col("hour_ts")))
            .withColumn("is_weekend", iso_dow(F.col("hour_ts")) >= 6)
            .withColumn("h3_res", F.lit(res))
        )
        gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_GOLD_CELL_HOUR)


#
# ## Gold: `gold_cell_profile` і `gold_cell_rebalancing` (продуктові таблиці)
# `gold_cell_hour` відповідає на «що було в конкретну годину». Для планування перевезень потрібен **типовий день**:
# - `gold_cell_profile`: комірка × тип дня (`weekday`/`weekend`) × година → середні виїзди, приїзди, `avg_net_flow`
# і накопичений за день дисбаланс `cum_net_flow` (якщо з півночі ніхто не перевозить велосипеди).
# Середнє рахується на всі дні з даними цього типу, тобто години без поїздок враховуються як нуль.
# - `gold_cell_rebalancing`: комірка × тип дня → `morning_stock_needed` (скільки велосипедів має стояти в комірці
# на початок дня, щоб у типовий день вони не закінчились), `max_surplus` (скільки накопичується понад початковий запас),
# години піку дефіциту й надлишку, роль комірки (`gives` / `accumulates` / `balanced`).
#
# Обмеження: це середній день, а не найгірший; ми бачимо поїздки, а не попит, і не знаємо ємності станцій.


def build_gold_cell_profile() -> None:
    months = analysis_months()
    days = (
        spark.table(T_SILVER).where(F.col("start_month").isin(months)).select("start_date").distinct()
        .withColumn("day_type", F.when(iso_dow(F.col("start_date")) >= 6, "weekend").otherwise("weekday"))
        .groupBy("day_type").agg(F.count("*").alias("n_days"))
    )
    w = Window.partitionBy("h3_cell", "day_type").orderBy("hour_of_day").rowsBetween(Window.unboundedPreceding, 0)
    with Timer("gold_cell_profile"):
        profile = (
            spark.table(T_GOLD_CELL_HOUR)
            .where(F.date_format("date", "yyyyMM").isin(months))
            .withColumn("day_type", F.when(F.col("is_weekend"), "weekend").otherwise("weekday"))
            .groupBy("h3_cell", "h3_res", "day_type", "hour_of_day")
            .agg(F.sum("departures").alias("departures"), F.sum("arrivals").alias("arrivals"))
            .join(days, "day_type")
            .withColumn("avg_departures", F.col("departures") / F.col("n_days"))
            .withColumn("avg_arrivals", F.col("arrivals") / F.col("n_days"))
            .withColumn("avg_net_flow", F.col("avg_arrivals") - F.col("avg_departures"))
            .withColumn("cum_net_flow", F.sum("avg_net_flow").over(w))
            .select("h3_cell", "h3_res", "day_type", "hour_of_day", "n_days",
                    "avg_departures", "avg_arrivals", "avg_net_flow", "cum_net_flow")
        )
        profile.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_GOLD_CELL_PROFILE)


def build_gold_rebalancing(role_threshold: float = REBAL_ROLE_THRESHOLD) -> None:
    with Timer("gold_cell_rebalancing"):
        r = (
            spark.table(T_GOLD_CELL_PROFILE)
            .groupBy("h3_cell", "h3_res", "day_type")
            .agg(
                F.sum("avg_departures").alias("daily_departures"),
                F.sum("avg_arrivals").alias("daily_arrivals"),
                F.min("cum_net_flow").alias("min_cum_net_flow"),
                F.max("cum_net_flow").alias("max_cum_net_flow"),
                F.min_by("hour_of_day", "cum_net_flow").alias("deficit_peak_hour"),
                F.max_by("hour_of_day", "cum_net_flow").alias("surplus_peak_hour"),
            )
            .withColumn("daily_net_flow", F.col("daily_arrivals") - F.col("daily_departures"))
            .withColumn("morning_stock_needed", F.greatest(F.lit(0.0), -F.col("min_cum_net_flow")))
            .withColumn("max_surplus", F.greatest(F.lit(0.0), F.col("max_cum_net_flow")))
            .withColumn(
                "role",
                F.when(F.col("daily_net_flow") < -role_threshold, "gives")
                 .when(F.col("daily_net_flow") > role_threshold, "accumulates")
                 .otherwise("balanced"),
            )
        )
        r.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_GOLD_REBALANCING)


# ## Запуск усього пайплайну і перевірки цілісності

def run_integrity_checks(months: list, n_bronze: int) -> list:
    """Перевірки, без яких пайплайн не вважається успішним. Повертає список назв проваленних перевірок."""
    failures = []

    def check(name, ok, details=""):
        print(("OK   " if ok else "FAIL ") + name + (f" -> {details}" if details else ""))
        if not ok:
            failures.append(name)

    silver = spark.table(T_SILVER).where(F.col("source_month").isin(months))
    n_silver = silver.count()
    n_rejected = spark.table(T_REJECTED).where(F.col("source_month").isin(months)).count()
    check("bronze = silver + rejected", n_bronze == n_silver + n_rejected, f"{n_bronze:,} = {n_silver:,} + {n_rejected:,}")

    n_distinct = silver.select("ride_id").distinct().count()
    check("ride_id унікальний", n_distinct == n_silver, f"{n_distinct:,} / {n_silver:,}")

    key_cols = ["started_at", "ended_at", "start_lat", "start_lng", "end_lat", "end_lng",
                f"start_h3_r{GOLD_RES}", f"end_h3_r{GOLD_RES}"]
    nulls = silver.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in key_cols]).first().asDict()
    check("немає null у ключових колонках", all(v == 0 for v in nulls.values()), nulls)

    g = spark.table(T_GOLD_CELL_HOUR).agg(F.sum("departures").alias("d"), F.sum("arrivals").alias("a")).first()
    n_silver_all = spark.table(T_SILVER).count()
    check("gold: сума виїздів = silver", g.d == n_silver_all, f"{g.d:,} / {n_silver_all:,}")
    check("gold: сума приїздів = silver", g.a == n_silver_all, f"{g.a:,} / {n_silver_all:,}")

    period = analysis_months()
    prof = spark.table(T_GOLD_CELL_PROFILE).agg(F.sum(F.col("avg_departures") * F.col("n_days")).alias("d")).first().d
    gch = (spark.table(T_GOLD_CELL_HOUR).where(F.date_format("date", "yyyyMM").isin(period))
           .agg(F.sum("departures")).first()[0])
    check("gold_cell_profile узгоджений з gold_cell_hour", abs(prof - gch) < 1, f"{prof:,.0f} / {gch:,}")
    return failures


def run_pipeline(months=None, full_refresh: bool = None) -> None:
    """Bronze -> Silver -> Gold -> перевірки. Падає з AssertionError, якщо перевірка не пройшла (так Job бачить помилку)."""
    months = list_months(CSV_DIR, MONTHS if months is None else months)
    full_refresh = FULL_REFRESH if full_refresh is None else full_refresh
    print("Місяці:", months, "| full_refresh =", full_refresh)

    n_bronze = build_bronze(months, full_refresh=full_refresh)
    build_silver(months, full_refresh=full_refresh)
    build_dq_report(months).show(100, truncate=False)
    build_gold_cell_hour(GOLD_RES)
    build_gold_cell_profile()
    build_gold_rebalancing()

    failures = run_integrity_checks(months, n_bronze)
    if failures:
        raise AssertionError(f"Перевірки не пройшли: {failures}")
    print("Пайплайн завершено, усі перевірки пройдено.")
