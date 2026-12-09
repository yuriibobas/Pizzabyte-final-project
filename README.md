# Bike Demand on a Hexagon Map: Geospatial Analytics with H3 in Databricks

**Команда PizzaByte:** Yurii Bobas, Oleksandr Stadnik, Oleh Hutsuliak · Big Data, фінальний проєкт, Track 1

[Презентація на Canva](https://canva.link/949py683zr6sybl)

Поїздки Citi Bike (Нью-Йорк, січень-червень 2026, ≈19,8 млн після чистки) прив'язуємо до шестикутної сітки
[H3](https://h3geo.org/) і відповідаємо на питання команди, яка перевозить велосипеди вантажівками:
**де і коли найбільше виїздів, звідки і куди їздять і де різниця між виїздами та приїздами вказує на можливу потребу в перебалансуванні**.
H3 зводить просторову аналітику до звичайних `GROUP BY` і `JOIN` за числовим ідентифікатором комірки.

## Архітектура

```mermaid
flowchart LR
    A[Citi Bike S3<br/>місячні zip] -->|вручну| B[UC Volume<br/>raw/zips]
    B -->|ingest_raw.py| C[raw/csv/YYYYMM]
    C -->|run_pipeline.py| D[(Bronze<br/>bronze_trips)]
    D --> E[(Silver<br/>silver_trips<br/>+ rejected, dq_report)]
    E --> F[(Gold<br/>gold_cell_hour)]
    F --> G[(Gold<br/>gold_cell_profile<br/>gold_cell_rebalancing)]
    E --> N1[notebooks/eda_temporal]
    F --> N1
    G --> N2[notebooks/eda_spatial_gold]
    E --> N2
    F --> M[notebooks/forecast_departures]
    M --> H[(Gold<br/>gold_departure_forecast<br/>gold_departure_forecast_metrics)]
```

- **Сховище:** Delta-таблиці в Unity Catalog (`workspace.citibike`), сирі файли в Volume. Bronze, Silver і rejected
  підтримують заміну вибраних місяців через `replaceWhere`. Зведення якості та Gold-агрегати перезаписуються.
- **Silver** зберігає кожну поїздку з типами, ознаками часу і комірками H3 res 8/9/10 (рахуємо один раз тут, далі лише `GROUP BY`).
- **Gold** містить погодинні потоки, типовий день, оцінки для перебалансування та результати історичного тесту прогнозу виїздів.
- Докладніше в [Technical architecture](docs/technical_architecture.md) і [контракті даних](docs/data_contract.md).

## Матеріали

- **Dashboard:** [Citi Bike: попит і перебалансування](https://dbc-6636093d-2727.cloud.databricks.com/dashboardsv3/01f1f4129feb1157b3307016fd3c3f9e/published?o=7474651620261756), як ним користуватись описано в [Data product guide](docs/data_product_guide.md)
- [Executive summary](docs/executive_summary.md), одна сторінка для керівника
- [Analysis report](docs/analysis_report.md), результати EDA, H3 benchmark і прогнозу
- [Technical architecture](docs/technical_architecture.md) і [контракт даних](docs/data_contract.md)

## Структура репозиторію

```
├── src/citibike/          пакет із усією логікою (імпортується ноутбуками і скриптами)
│   ├── config.py          таблиці, шляхи, пороги чистки, H3, критерії вибору роздільності
│   ├── _runtime.py        доступ до spark / display з модулів (ноутбук, Job, тести)
│   ├── ingest.py          розпакування zip у Volume, звіт дублікатів
│   ├── pipeline.py        Bronze -> Silver -> Gold, правила чистки, перевірки цілісності
│   ├── eda.py             часовий аналіз, тренд, сезонність, baseline-прогнози
│   ├── spatial.py         мапи (pydeck), дисбаланс, перебалансування, маршрути, вибір роздільності H3
│   ├── forecast.py        історичний тест прогнозу виїздів і порівняння з baseline
│   └── benchmark.py       H3 benchmark: ST_Contains проти join за клітинкою H3
├── scripts/               точки входу для Databricks Job
│   ├── check_environment.py   перевірка H3, ST_-функцій, бібліотек
│   ├── ingest_raw.py          крок 1 Job
│   └── run_pipeline.py        крок 2 Job (падає, якщо перевірка цілісності не пройшла)
├── notebooks/             ноутбуки Databricks (.ipynb)
│   ├── eda_temporal.ipynb       коли і хто їздить, тренд і сезонність
│   ├── eda_spatial_gold.ipynb   просторові потоки й дисбаланс, мапи Нью-Йорка
│   ├── forecast_departures.ipynb  навчання, оцінка і публікація прогнозів у Gold
│   └── h3_benchmark.ipynb         точний point-in-polygon проти H3 join на районах NYC
├── tests/                 pytest на локальному Spark (H3 емулюється бібліотекою h3)
├── dashboards/            експорт Databricks dashboard (.lvdash.json)
├── docs/                  документація (архітектура, контракт даних, звіти, гайд по dashboard)
├── databricks.yml         Job як Asset Bundle
├── requirements.txt       залежності поверх serverless-середовища Databricks
└── requirements-dev.txt   локальна розробка і тести
```

## Як запустити

**Середовище:** Databricks Free Edition (serverless). Репозиторій підключається як Git folder (Workspace → Create → Git folder).

1. **Дані.** У командному workspace шість архівів NYC за січень–червень 2026 вже є у
   `/Volumes/workspace/citibike/raw/zips`. У новому workspace створити схему `workspace.citibike` і Volume `raw`.
   Архіви `YYYYMM-citibike-tripdata.zip` без префікса `JC-` доступні в [архіві Citi Bike](https://s3.amazonaws.com/tripdata/index.html).
   Їх можна додати до папки `zips` через Catalog Explorer.
2. **Пайплайн.** Перевірений запуск створено через **Jobs & Pipelines → Create → Job**. У `citibike_pipeline`
   дві задачі типу **Python script** на **Serverless**, джерело **Workspace**, файли в тій самій Git folder.
   Перша задача `ingest` виконує [`scripts/ingest_raw.py`](scripts/ingest_raw.py).
   Друга задача `pipeline` залежить від `ingest` і виконує [`scripts/run_pipeline.py`](scripts/run_pipeline.py).
   **Run now** без аргументів обробляє всі розпаковані місяці. У перевіреному запуску це `202601`–`202606`
   з `full_refresh = False`. Для успіху обидві задачі мають завершитися зі статусом `Succeeded`, а лог
   `pipeline` має підтвердити проходження перевірок. Для перегляду [командного запуску від 9 грудня 2026](https://dbc-6636093d-2727.cloud.databricks.com/jobs/466838779008032/runs/34799117641468?o=7474651620261756&view=graph)
   потрібен доступ до workspace та Job. [`databricks.yml`](databricks.yml) містить альтернативний опис Job як bundle.
3. **Аналітика.** У Git folder відкрити [EDA часу](notebooks/eda_temporal.ipynb) і
   [просторовий EDA](notebooks/eda_spatial_gold.ipynb) на Serverless та виконати всі клітинки.
4. **Прогноз.** Після підготовки `gold_cell_hour` виконати всі клітинки
   [`forecast_departures.ipynb`](notebooks/forecast_departures.ipynb) на Serverless із доступним `scikit-learn`.
   Ноутбук публікує `workspace.citibike.gold_departure_forecast` і `workspace.citibike.gold_departure_forecast_metrics`.
   Повідомлення `FORECAST_READY` з'являється після запису й перевірки кількості рядків.
5. **H3 benchmark.** Виконати всі клітинки [`h3_benchmark.ipynb`](notebooks/h3_benchmark.ipynb) на Serverless.
   Ноутбук сам завантажує полігони районів у `/Volumes/workspace/citibike/raw/polygons/nta2020.geojson`.
   Якщо serverless не має доступу до інтернету, файл треба завантажити вручну за посиланням з помилки і покласти туди ж.
6. **Dashboard.** **Dashboards** → **Create dashboard** → **Import dashboard from file**, файл
   [`dashboards/citibike_rebalancing.lvdash.json`](dashboards/citibike_rebalancing.lvdash.json). Потрібні Gold-таблиці
   з кроків 2 і 4.

Параметри збору, чистки, H3 та періоду прогнозного тесту визначено в [`src/citibike/config.py`](src/citibike/config.py).

**Тести локально:** `pip install -r requirements-dev.txt && pytest -q` (потрібна Java для PySpark).

## Ключові результати

- **Чистка:** 19 921 305 сирих рядків, 19 834 457 у Silver (99,56%) і 86 848 відхилено. На межі квітня і травня
  знайдено 512 дублікатів `ride_id`. За 23 лютого 2026 дані не містять записів про виїзди.
- **Маятник:** зранку в частині житлових районів переважають виїзди (East Village, West Village, Hell's Kitchen),
  а в ділових (Мідтаун, Flatiron) — приїзди. Увечері напрямок потоку змінюється.
- **Внутрішньодобовий дисбаланс:** типовий день показує 1 585 із 1 641 комірок у категорії `balanced`.
  Модель типової доби оцінює сумарний мінімальний початковий запас у ≈8,8 тис. велосипедів.
  57% цієї оцінки припадає на топ-10% комірок.
- **Роздільність:** res 9 (≈0,1 км²) обрано за трьома явними критеріями; на res 10-11 комірка ≈ станція.
- **Прогноз:** 3–30 червня 2026, 1 550 клітинок × 672 години. MAE зменшився з **1,974** для baseline до **1,832**
  для моделі (−7,2%). RMSE зменшився з **4,318** до **3,761** (−12,9%). Метрики порівняно на тих самих
  1 041 600 рядках, включно з нульовими годинами.
- **H3 benchmark:** на 2 млн точок і 262 районах NYC join за клітинкою H3 ≈2 рази швидший за `ST_Contains`
  (2,3 с проти 4,8 с), і розрив росте з обсягом. Збіг з точним методом 88% на res 9 і 91% на res 10.
  Майже всі розбіжності біля меж районів, бо станції стоять на вулицях-межах.

## Обмеження

Ми бачимо поїздки, а не попит (коли велосипедів немає, поїздки не відбуваються); не знаємо ємності станцій і реальної
кількості велосипедів; Citi Bike уже перевозить велосипеди, тож дані містять наслідки їхнього перебалансування;
у моделі немає погодних ознак. Дані охоплюють лише пів року, тому оцінка не охоплює повного річного циклу.
Прогноз оцінено на історичних годинах із доступними попередніми фактичними підрахунками.
Один рік Citi Bike вміщається й на одній машині: наш аргумент це підхід, що масштабується, а не терабайти.

## Дані і ліцензія

Citi Bike System Data, <https://citibikenyc.com/system-data>, згідно з NYCBS Data Use Policy.
Полігони районів для H3 benchmark: [2020 Neighborhood Tabulation Areas](https://data.cityofnewyork.us/d/9nt8-h7nd),
NYC Department of City Planning, NYC Open Data.
Мапи: підкладка © CARTO, © OpenStreetMap contributors. Опис технологій: [H3](https://h3geo.org/docs/),
[Delta Lake](https://docs.delta.io/), [scikit-learn](https://scikit-learn.org/).

## Використання AI

Ми використовували AI-асистента **Claude (Anthropic)** як помічника з кодом і документацією:
- планування робіт і структури проєкту;
- написання коду пайплайну, аналізу, мап і тестів, а також виправлення помилок за повідомленнями з Databricks;
- формулювання висновків за числами, які ми отримали, запускаючи код у Databricks;
- чернетки документації (цей README, контракт даних);
- код H3 benchmark (`benchmark.py`, `h3_benchmark.ipynb`), перша версія dashboard у форматі `.lvdash.json`
  і чернетки executive summary, analysis report і гайду по dashboard.

**OpenAI Codex** допоміг спланувати роботи, реалізувати модель і ноутбук історичного тесту, перевірити їх
на синтетичних даних, проаналізувати вивід Databricks та підготувати технічну документацію.

Що робила команда: обирала тему, дані й питання, запускала весь код у Databricks, перевіряла результати і висновки,
приймала рішення (період, пороги, критерії вибору роздільності). Benchmark запускали в Databricks
і вирішили повторити його на вибірці 10%, коли на 1% різниця у швидкості виявилась незначною. Dashboard налаштували
й опублікували для команди. Числа в документах походять із запусків на даних Citi Bike.
Помилки, які AI-код допустив і які ми виявили перевірками (наприклад, мовчазне видалення дублікатів
і поїздки з 31 грудня в січневому файлі), описані в аналізі.
