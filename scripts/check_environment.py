"""Перевірка середовища Databricks: H3 (SQL, PySpark, Python), ST_-функції, бібліотеки.
Запускаємо один раз на новому workspace; падає, якщо немає чогось критичного для пайплайну.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))  # пакет citibike з src/

from citibike._runtime import spark  # noqa: E402

CRITICAL = {"h3_sql", "st_functions"}


def main():
    results = {}

    def record(name, ok, details=""):
        results[name] = ok
        print(("OK   " if ok else "FAIL ") + name + (f" -> {details}" if details else ""))

    try:
        r = spark.sql("SELECT h3_h3tostring(h3_longlatash3(-73.985, 40.758, 9)) AS c, "
                      "size(h3_kring(h3_longlatash3(-73.985, 40.758, 9), 1)) AS k").first()
        record("h3_sql", r.k == 7, r.c)
        dbx_cell = r.c
    except Exception as e:
        record("h3_sql", False, e)
        dbx_cell = None

    try:
        import h3
        py_cell = h3.latlng_to_cell(40.758, -73.985, 9)
        record("h3_python_matches_sql", dbx_cell is None or py_cell == dbx_cell, f"py={py_cell}, sql={dbx_cell}")
    except Exception as e:
        record("h3_python_matches_sql", False, e)

    try:
        r = spark.sql("SELECT ST_Contains(ST_GeomFromText('POLYGON((-74 40.7,-73.9 40.7,-73.9 40.8,-74 40.8,-74 40.7))'),"
                      " ST_Point(-73.985, 40.758)) AS inside").first()
        record("st_functions", r.inside is True, r.inside)
    except Exception as e:
        record("st_functions", False, e)

    for lib in ["h3", "pydeck", "scipy", "matplotlib", "sklearn", "lightgbm"]:
        try:
            m = __import__(lib)
            record(f"lib_{lib}", True, getattr(m, "__version__", ""))
        except Exception as e:
            record(f"lib_{lib}", False, e)

    missing = [k for k in CRITICAL if not results.get(k)]
    if missing:
        raise SystemExit(f"Критичні перевірки не пройшли: {missing}")


if __name__ == "__main__":
    main()
