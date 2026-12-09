"""H3 benchmark: точне зіставлення точок із полігонами (ST_Contains) проти join за H3 cell ID.

Точки - старти поїздок із silver_trips (відтворювана вибірка), полігони - 2020 NTA Нью-Йорка.
Еталон рахуємо через ST_Contains. Для H3 кожен полігон заповнюємо клітинками, центри яких лежать
у полігоні (h3_polyfillash3), і з'єднуємо точки з полігонами за ідентифікатором клітинки.
Кожен запит записує результат у Delta-таблицю, тож таймер зупиняється лише після матеріалізації.
"""
import json
import statistics
import time
import urllib.request
from pathlib import Path

from ._runtime import spark
from .config import BENCH, T_SILVER, tbl

T_POLY = tbl("bench_nta_polygons")
T_POINTS = tbl("bench_points")
T_POINTS_GEOM = tbl("bench_points_geom")
T_POINTS_H3 = tbl("bench_points_h3")
T_REF = tbl("bench_ref_contains")
T_RESULTS = tbl("bench_h3_results")


def t_map(res: int) -> str:
    return tbl(f"bench_h3_nta_map_r{res}")


def t_join(res: int) -> str:
    return tbl(f"bench_h3_join_r{res}")


def timed(sql: str, repeats: int = BENCH["repeats"]) -> float:
    """Виконує CREATE OR REPLACE TABLE ... AS SELECT кілька разів і повертає медіану часу в секундах."""
    times = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        spark.sql(sql)
        times.append(time.perf_counter() - t0)
    return round(statistics.median(times), 2)


# ---------- Підготовка даних ----------

def load_polygons(url: str = BENCH["nta_url"], path: str = BENCH["nta_path"]) -> int:
    """Завантажує GeoJSON з NTA у Volume (якщо його там ще немає) і пише таблицю полігонів."""
    p = Path(path)
    if not p.exists():
        p.parent.mkdir(parents=True, exist_ok=True)
        try:
            urllib.request.urlretrieve(url, p)
        except Exception as e:
            raise RuntimeError(
                f"Не вдалося завантажити полігони: {e}\n"
                f"Завантаж GeoJSON вручну з {url} і поклади файл у {path} через Catalog Explorer."
            )
    features = json.loads(p.read_text())["features"]
    rows = []
    for f in features:
        props = {k.lower(): v for k, v in f["properties"].items()}
        rows.append((props["nta2020"], props["ntaname"], props["boroname"], json.dumps(f["geometry"])))
    spark.createDataFrame(rows, "nta_code string, nta_name string, borough string, geojson string") \
        .createOrReplaceTempView("nta_raw")
    # Геометрію полігонів будуємо один раз і зберігаємо як GEOMETRY, щоб не парсити її в кожному запиті
    spark.sql(f"""
        CREATE OR REPLACE TABLE {T_POLY} AS
        SELECT nta_code, nta_name, borough, geojson, st_geomfromgeojson(geojson) AS geom
        FROM nta_raw
    """)
    return spark.table(T_POLY).count()


def build_points(per_mille: int = BENCH["sample_per_mille"]) -> dict:
    """Відтворювана вибірка стартів поїздок: pmod(xxhash64(ride_id), 1000) < per_mille."""
    spark.sql(f"""
        CREATE OR REPLACE TABLE {T_POINTS} AS
        SELECT ride_id, start_lng AS lng, start_lat AS lat, start_station_name AS station
        FROM {T_SILVER}
        WHERE pmod(xxhash64(ride_id), 1000) < {per_mille}
    """)
    r = spark.sql(f"""
        SELECT count(*) AS points, count(DISTINCT lng, lat) AS distinct_points,
               min(s.started_at) AS first_start, max(s.started_at) AS last_start
        FROM {T_POINTS} p JOIN {T_SILVER} s USING (ride_id)
    """).first()
    return {"sample_pct": per_mille / 10, **r.asDict()}


# ---------- Підготовка індексів (заміряємо окремо від join) ----------

def prep_reference() -> float:
    """Для точного методу: точки як GEOMETRY в тій самій системі координат (SRID 4326), що й полігони."""
    return timed(f"""
        CREATE OR REPLACE TABLE {T_POINTS_GEOM} AS
        SELECT ride_id, st_point(lng, lat, 4326) AS geom FROM {T_POINTS}
    """)


def prep_h3(resolutions=BENCH["resolutions"]) -> dict:
    """Для H3: клітинки точок (усі роздільності разом) і мапа клітинка -> NTA для кожної роздільності.
    Клітинку прив'язуємо до полігона, якщо її центр лежить у полігоні (h3_polyfillash3)."""
    cols = ", ".join(f"h3_longlatash3(lng, lat, {r}) AS h3_r{r}" for r in resolutions)
    out = {"points": timed(f"CREATE OR REPLACE TABLE {T_POINTS_H3} AS SELECT ride_id, {cols} FROM {T_POINTS}")}
    for r in resolutions:
        out[r] = timed(f"""
            CREATE OR REPLACE TABLE {t_map(r)} AS
            SELECT explode(h3_polyfillash3(geojson, {r})) AS h3_cell, nta_code FROM {T_POLY}
        """)
    return out


# ---------- Самі join ----------

def run_reference() -> float:
    """Еталон: кожна точка проти кожного полігона через ST_Contains. LEFT JOIN лишає точки без полігона."""
    return timed(f"""
        CREATE OR REPLACE TABLE {T_REF} AS
        SELECT p.ride_id, g.nta_code
        FROM {T_POINTS_GEOM} p
        LEFT JOIN {T_POLY} g ON st_contains(g.geom, p.geom)
    """)


def run_h3(res: int) -> float:
    """Звичайний equi-join за bigint-ідентифікатором клітинки."""
    return timed(f"""
        CREATE OR REPLACE TABLE {t_join(res)} AS
        SELECT p.ride_id, m.nta_code
        FROM {T_POINTS_H3} p
        LEFT JOIN {t_map(res)} m ON p.h3_r{res} = m.h3_cell
    """)


# ---------- Порівняння з еталоном ----------

def compare(table: str) -> dict:
    """Скільки точок метод зіставив так само, як ST_Contains, і де помилився."""
    r = spark.sql(f"""
        WITH ref AS (SELECT ride_id, count(nta_code) AS n, min(nta_code) AS nta FROM {T_REF} GROUP BY ride_id),
             m   AS (SELECT ride_id, count(nta_code) AS n, min(nta_code) AS nta FROM {table} GROUP BY ride_id)
        SELECT
            count(*)                                              AS points,
            count_if(ref.n = 1)                                   AS ref_matched,
            count_if(ref.n = 1 AND m.n = 1 AND ref.nta = m.nta)   AS agree,
            count_if(ref.n = 1 AND m.n = 1 AND ref.nta <> m.nta)  AS wrong_nta,
            count_if(ref.n >= 1 AND m.n = 0)                      AS missed,
            count_if(ref.n = 0 AND m.n >= 1)                      AS false_match,
            count_if(m.n = 0)                                     AS no_match,
            count_if(m.n > 1)                                     AS multi_match
        FROM ref JOIN m USING (ride_id)
    """).first().asDict()
    r["agree_pct"] = round(100 * r["agree"] / r["ref_matched"], 2) if r["ref_matched"] else None
    return r


def run_benchmark(resolutions=BENCH["resolutions"]) -> "pyspark.sql.DataFrame":
    """Повний експеримент. Повертає таблицю результатів і зберігає її в bench_h3_results."""
    rows = []

    prep_ref = prep_reference()
    join_ref = run_reference()
    rows.append({"method": "st_contains", "res": None, "prep_s": prep_ref, "join_s": join_ref, **compare(T_REF)})

    prep = prep_h3(resolutions)
    for r in resolutions:
        join_s = run_h3(r)
        # клітинки точок рахуються одразу для всіх роздільностей, тож час ділимо порівну
        prep_s = round(prep[r] + prep["points"] / len(resolutions), 2)
        rows.append({"method": "h3_centroid", "res": r, "prep_s": prep_s, "join_s": join_s, **compare(t_join(r))})

    df = spark.createDataFrame(rows).select(
        "method", "res", "prep_s", "join_s", "points", "ref_matched", "agree", "agree_pct",
        "wrong_nta", "missed", "false_match", "no_match", "multi_match")
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_RESULTS)
    return spark.table(T_RESULTS).orderBy("res")


# ---------- Помилки біля меж ----------

def boundary_errors(res: int, top_n: int = 10):
    """Розбіжності з еталоном для однієї роздільності: чи лежать вони в клітинках на межі полігонів
    і на яких станціях їх найбільше. Клітинка межова, якщо її покриття (h3_coverash3) зачіпає кілька NTA."""
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW border_cells AS
        SELECT h3_cell FROM (
            SELECT explode(h3_coverash3(geojson, {res})) AS h3_cell, nta_code FROM {T_POLY})
        GROUP BY h3_cell HAVING count(DISTINCT nta_code) > 1
    """)
    mismatches = spark.sql(f"""
        WITH ref AS (SELECT ride_id, min(nta_code) AS ref_nta FROM {T_REF} GROUP BY ride_id),
             m   AS (SELECT ride_id, min(nta_code) AS h3_nta FROM {t_join(res)} GROUP BY ride_id)
        SELECT p.ride_id, p.station, ph.h3_r{res} AS h3_cell, ref.ref_nta, m.h3_nta
        FROM ref JOIN m USING (ride_id)
        JOIN {T_POINTS} p USING (ride_id)
        JOIN {T_POINTS_H3} ph USING (ride_id)
        WHERE NOT (ref.ref_nta <=> m.h3_nta)
    """)
    mismatches.createOrReplaceTempView("mismatches")
    summary = spark.sql("""
        SELECT count(*) AS mismatches,
               count_if(b.h3_cell IS NOT NULL) AS in_border_cells,
               round(100 * count_if(b.h3_cell IS NOT NULL) / count(*), 1) AS border_pct,
               count(DISTINCT station) AS stations
        FROM mismatches LEFT JOIN border_cells b USING (h3_cell)
    """)
    top = spark.sql(f"""
        SELECT station, ref_nta, h3_nta, count(*) AS trips
        FROM mismatches GROUP BY station, ref_nta, h3_nta ORDER BY trips DESC LIMIT {top_n}
    """)
    return summary, top
