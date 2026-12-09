"""Конфіг проєкту: назви таблиць, шляхи, пороги чистки, параметри H3 і аналізу.
Щоб змінити правило чистки, період або роздільність, правимо лише цей файл."""
from ._runtime import spark

#




# ---- Unity Catalog ----
CATALOG = "workspace"
SCHEMA = "citibike"
VOLUME = "raw"

VOLUME_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
CSV_DIR = f"{VOLUME_ROOT}/csv"          # сюди scripts/ingest_raw.py розпаковує місяці: csv/YYYYMM/*.csv


def tbl(name: str) -> str:
    """Повна назва таблиці catalog.schema.name."""
    return f"{CATALOG}.{SCHEMA}.{name}"


T_BRONZE = tbl("bronze_trips")              # сирі рядки, усі колонки string
T_SILVER = tbl("silver_trips")              # чисті поїздки з типами, ознаками часу і H3 (контракт)
T_REJECTED = tbl("silver_trips_rejected")   # відкинуті рядки з причиною
T_DQ = tbl("silver_dq_report")              # звіт якості: скільки рядків і чому відкинуто
T_GOLD_CELL_HOUR = tbl("gold_cell_hour")    # виїзди, приїзди і дисбаланс на комірку H3 і годину
T_GOLD_CELL_PROFILE = tbl("gold_cell_profile")          # типовий день: середні виїзди/приїзди/дисбаланс на комірку × тип дня × годину
T_GOLD_REBALANCING = tbl("gold_cell_rebalancing")       # на комірку × тип дня: скільки велосипедів потрібно зранку, де накопичуються
T_GOLD_DEPARTURE_FORECAST = tbl("gold_departure_forecast")
T_GOLD_DEPARTURE_FORECAST_METRICS = tbl("gold_departure_forecast_metrics")

# Фіксований знімок даних для історичного тесту прогнозу; кінець не включається.
FORECAST_START = "2026-01-01"
FORECAST_END = "2026-07-01"
FORECAST_TEST_DAYS = 28

# ---- Які місяці обробляти ----
MONTHS = None          # None = усі папки csv/YYYYMM; або список, наприклад ["202605", "202606"]
FULL_REFRESH = False   # True = перезаписати таблиці повністю (потрібно, якщо змінилась схема)

# ---- Правила чистки (обґрунтування в звіті якості й аналітичному звіті) ----
CLEANING = {
    "min_duration_min": 1.0,     # Citi Bike уже прибирає поїздки до 60 с; перевіряємо, що їх справді немає
    "max_duration_min": 180.0,   # припущення: довші поїздки здебільшого забуті або не повернуті велосипеди; частку бачимо в звіті якості
    "max_speed_kmh": 45.0,       # пряма відстань / тривалість; вище цього фізично неправдоподібно навіть для e-bike
    "bbox": {                    # грубий прямокутник навколо NYC (з Джерсі-Сіті й Гобокеном); точки поза ним вважаємо помилками GPS
        "lat_min": 40.45, "lat_max": 40.95,
        "lng_min": -74.30, "lng_max": -73.65,
    },
    "round_trip_max_km": 0.05,   # старт і фініш ближче 50 м вважаємо поїздкою по колу
}

# ---- H3 ----
H3_RESOLUTIONS = [8, 9, 10]  # у Silver зберігаємо всі три для порівняння роздільностей
GOLD_RES = 9                 # основна роздільність для Gold (~0,105 км², сторона ~200 м)

# ---- Період аналізу ----
# Аналізуємо лише поїздки, що СТАРТУВАЛИ в завантажених місяцях. Приклад: у січневому файлі є поїздки,
# що стартували 31 грудня перед північчю; грудень ми не завантажували, тож цей «неповний день» відкидаємо.
def analysis_months() -> list:
    return sorted(r[0] for r in spark.table(T_SILVER).select("source_month").distinct().collect())

# ---- Перебалансування ----
PEAK_WINDOWS = {"ранковий пік": (7, 10), "вечірній пік": (16, 19)}   # години [початок, кінець)
REBAL_ROLE_THRESHOLD = 5.0   # |середній добовий дисбаланс| > 5 велосипедів: комірка «віддає» або «накопичує»

# ---- Вибір роздільності H3: правило рішення (пороги наші, обґрунтування в EDA) ----
# Перша версія мала критерій «розщеплення станцій», але Citi Bike подає координати станції, а не GPS,
# тож розщеплення = 0% на всіх роздільностях і критерій нічого не розрізняв. Замінили його на «агрегацію».
RES_CANDIDATES = [7, 8, 9, 10, 11]
RES_CRITERIA = {
    "max_edge_km": 0.40,              # операційний: одна зупинка вантажівки покриває комірку пішки (~5 хв)
    "min_stations_per_cell": 1.3,     # агрегація: комірка має об'єднувати станції, інакше H3 = просто станції
    "min_median_departures": 3,       # статистичний: медіана виїздів в активну комірко-годину, щоб сигнал не тонув у шумі
}

# ---- H3 benchmark: точний point-in-polygon проти join за H3 cell ID ----
BENCH = {
    # 2020 Neighborhood Tabulation Areas, NYC Open Data (DCP), 262 полігони
    "nta_url": "https://data.cityofnewyork.us/api/v3/views/9nt8-h7nd/query.geojson?accessType=DOWNLOAD",
    "nta_path": f"{VOLUME_ROOT}/polygons/nta2020.geojson",
    "sample_per_mille": 100,     # 100 з 1000 = 10% поїздок (1% теж запускали, див. висновок у ноутбуці); вибірка за xxhash64(ride_id), тому відтворювана
    "resolutions": [8, 9, 10],
    "repeats": 3,                # кожен запит запускаємо 3 рази і беремо медіану часу
}
