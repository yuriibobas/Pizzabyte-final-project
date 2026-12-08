"""Локальні тести на PySpark (без Databricks). H3-функції Databricks SQL емулюємо Python-бібліотекою h3."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


@pytest.fixture(scope="session")
def spark():
    import h3
    from pyspark.sql import SparkSession
    from pyspark.sql.types import LongType

    s = (SparkSession.builder.master("local[2]").appName("citibike-tests")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    s.udf.register("h3_longlatash3", lambda lng, lat, r: h3.str_to_int(h3.latlng_to_cell(lat, lng, r)), LongType())
    s.udf.register("h3_toparent", lambda c, r: h3.str_to_int(h3.cell_to_parent(h3.int_to_str(c), r)), LongType())
    yield s
    s.stop()
