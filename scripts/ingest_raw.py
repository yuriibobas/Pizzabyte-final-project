"""Крок 1 Job: створює схему і Volume, розпаковує zip-архіви місяців у csv/YYYYMM/ і показує дублікати ride_id.

Запуск: задача Databricks Job (Python script) або локально в Databricks Connect.
Передумова: zip-файли залиті в /Volumes/<catalog>/<schema>/raw/zips.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))  # пакет citibike з src/

from citibike.ingest import duplicate_report, ensure_storage, extract_all  # noqa: E402

if __name__ == "__main__":
    ensure_storage()
    extract_all()
    duplicate_report().show(50, truncate=False)
