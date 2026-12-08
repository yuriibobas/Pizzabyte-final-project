"""Ingestion: розпаковує місячні zip Citi Bike з Volume у csv/YYYYMM/ і перевіряє дублікати.

Zip-файли заливаються вручну в /Volumes/<catalog>/<schema>/raw/zips (Free Edition не дає тягнути дані з інтернету).
Архіви Citi Bike бувають із вкладеними zip і службовими файлами macOS, тому розпаковуємо рекурсивно.
"""
import io
import os
import shutil
import zipfile

from pyspark.sql import functions as F

from ._runtime import spark
from .config import CATALOG, CSV_DIR, SCHEMA, VOLUME, VOLUME_ROOT

ZIP_DIR = f"{VOLUME_ROOT}/zips"


def ensure_storage() -> None:
    """Створює схему, Volume і папки, якщо їх ще немає."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
    os.makedirs(ZIP_DIR, exist_ok=True)
    os.makedirs(CSV_DIR, exist_ok=True)


def extract_csvs(zip_path: str, out_dir: str) -> list:
    """Розпаковує всі CSV з архіву (включно з вкладеними zip) у плоску папку out_dir."""
    os.makedirs(out_dir, exist_ok=True)
    extracted = []

    def _walk(zf: zipfile.ZipFile, prefix: str = ""):
        for info in zf.infolist():
            name = info.filename
            base = os.path.basename(name)
            if info.is_dir() or name.startswith("__MACOSX") or base.startswith("._"):
                continue
            if name.lower().endswith(".zip"):
                with zf.open(info) as f, zipfile.ZipFile(io.BytesIO(f.read())) as inner:
                    _walk(inner, prefix + base.replace(".zip", "") + "__")
            elif name.lower().endswith(".csv"):
                target = os.path.join(out_dir, prefix + name.replace("/", "__"))
                with zf.open(info) as src, open(target, "wb") as dst:
                    shutil.copyfileobj(src, dst, 16 * 1024 * 1024)
                extracted.append(target)

    with zipfile.ZipFile(zip_path) as zf:
        _walk(zf)
    return extracted


def extract_all(zip_dir: str = ZIP_DIR, csv_dir: str = CSV_DIR) -> dict:
    """Розпаковує кожен YYYYMM-*.zip (без JC-, це Джерсі-Сіті) у csv/YYYYMM/. Уже розпаковані місяці пропускає."""
    result = {}
    for z in sorted(f for f in os.listdir(zip_dir) if f.lower().endswith(".zip") and not f.startswith("JC-")):
        month = z[:6]
        out_dir = f"{csv_dir}/{month}"
        if os.path.exists(out_dir) and os.listdir(out_dir):
            print(f"{month}: вже розпаковано, пропускаю")
            continue
        result[month] = len(extract_csvs(f"{zip_dir}/{z}", out_dir))
        print(f"{month}: розпаковано {result[month]} CSV")
    return result


def duplicate_report(csv_dir: str = CSV_DIR):
    """Рядки проти унікальних ride_id по місяцях. Різницю показуємо в штуках, а не лише відношенням:
    512 дублів на 20 млн рядків відношення з округленням до 1,000 не помітить."""
    return (
        spark.read.option("header", True).csv(f"{csv_dir}/*/*.csv")
        .withColumn("month", F.regexp_extract(F.col("_metadata.file_path"), r"/csv/(\d{6})/", 1))
        .groupBy("month")
        .agg(F.count("*").alias("rows_total"), F.countDistinct("ride_id").alias("ride_id_distinct"))
        .withColumn("duplicates", F.col("rows_total") - F.col("ride_id_distinct"))
        .orderBy("month")
    )
