"""Крок 2 Job: Bronze -> Silver -> Gold і перевірки цілісності. Падає, якщо перевірка не пройшла.

Параметри (необов'язкові, як аргументи задачі Job): --months 202605 202606  --full-refresh
"""
import argparse

import sys
from pathlib import Path

script_path = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.insert(0, str(Path(script_path).resolve().parents[1] / "src"))

from citibike.pipeline import run_pipeline  # noqa: E402

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", nargs="*", default=None, help="YYYYMM; за замовчуванням усі розпаковані місяці")
    ap.add_argument("--full-refresh", action="store_true", help="перезаписати таблиці повністю (зміна схеми)")
    args = ap.parse_args()
    run_pipeline(months=args.months or None, full_refresh=True if args.full_refresh else None)
