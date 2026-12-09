# Контракт даних

Опис таблиць у `workspace.citibike` (Unity Catalog, Delta). Контракт = на що можуть покладатися аналітика, дашборд і модель; зміни обговорюються з командою.


## Bronze: `bronze_trips`
Сирі рядки CSV як є: 13 колонок Citi Bike (усі `string`) + `_source_file`, `source_month`, `_ingested_at`.
Інкрементальний перезапис по `source_month` (`replaceWhere`).


## Silver: `workspace.citibike.silver_trips`
Одна строка = одна поїздка, що пройшла всі правила чистки. `ride_id` унікальний.
Час у даних Citi Bike локальний (Нью-Йорк), без часового поясу; ми його не конвертуємо.

| Колонка | Тип | Зміст |
|---|---|---|
| `ride_id` | string | ідентифікатор поїздки, унікальний |
| `rideable_type` | string | `classic_bike` / `electric_bike` (нижній регістр) |
| `member_casual` | string | `member` (підписник) / `casual` (разовий) |
| `started_at`, `ended_at` | timestamp | початок і кінець, локальний час NYC |
| `start_date` | date | дата старту |
| `start_month` | string | `YYYYMM` за датою старту |
| `start_hour` | int | година старту 0-23 |
| `start_dow` | int | день тижня 1=пн ... 7=нд |
| `is_weekend` | boolean | субота або неділя |
| `duration_min` | double | тривалість, хв |
| `distance_km` | double | пряма відстань старт-фініш (haversine), не маршрут |
| `speed_kmh` | double | `distance_km` / год |
| `is_round_trip` | boolean | та сама станція або фініш ближче 50 м |
| `start_station_id/name`, `end_station_id/name` | string | можуть бути null; хвостові `_` і пробіли прибрані |
| `start_lat`, `start_lng`, `end_lat`, `end_lng` | double | координати |
| `start_h3_r8/r9/r10`, `end_h3_r8/r9/r10` | bigint | комірки H3 трьох роздільностей |
| `source_month` | string | з якої папки `csv/YYYYMM` прийшов рядок (ключ для інкрементального перезапису) |
| `_source_file`, `_ingested_at` | string, timestamp | походження рядка |

Відкинуті рядки лежать у `silver_trips_rejected` з колонкою `dq_reason`, зведення в `silver_dq_report`.


## Відкинуті рядки: `silver_trips_rejected` і `silver_dq_report`
`silver_trips_rejected`: рядки, що не пройшли чистку, з колонкою `dq_reason` (перша причина, що спрацювала, у такому порядку):

| `dq_reason` | Правило (пороги в `src/citibike/config.py`) |
|---|---|
| `missing_ride_id` | порожній `ride_id` |
| `duplicate_ride_id` | повтор `ride_id` (перша копія лишається в Silver) |
| `bad_timestamp` | час не парситься |
| `non_positive_duration` | тривалість ≤ 0 |
| `too_short` / `too_long` | тривалість < 1 хв або > 180 хв |
| `missing_start_coords` / `missing_end_coords` | немає координат |
| `start_outside_bbox` / `end_outside_bbox` | точка поза прямокутником NYC |
| `implausible_speed` | пряма відстань / тривалість > 45 км/год |

`silver_dq_report`: `source_month`, `dq_reason` (`ok` для пройдених), `rows`, `share_pct`.
Інваріант, який перевіряє пайплайн: Bronze = Silver + rejected.

## Gold

### `gold_cell_hour`
Одна строка = комірка H3 res 9 × година, де був хоча б один виїзд або приїзд (розріджена таблиця).

| Колонка | Тип | Зміст |
|---|---|---|
| `h3_cell` | bigint | комірка H3 |
| `hour_ts` | timestamp | початок години (локальний час NYC) |
| `departures`, `arrivals` | bigint | виїзди (за `started_at`) і приїзди (за `ended_at`) |
| `net_flow` | bigint | `arrivals − departures`: > 0 переважають приїзди, < 0 переважають виїзди |
| `date`, `hour_of_day`, `dow`, `is_weekend` | | календарні ознаки (`dow`: 1=пн … 7=нд) |
| `h3_res` | int | роздільність |

### `gold_cell_profile`
Типовий день: комірка × `day_type` (`weekday`/`weekend`) × `hour_of_day`.
`avg_departures`, `avg_arrivals`, `avg_net_flow` = суми, поділені на `n_days` (кількість днів цього типу з даними),
тобто години без поїздок враховані як нуль. `cum_net_flow` = накопичений з 0:00 дисбаланс.

### `gold_cell_rebalancing`
Комірка × `day_type`:

| Колонка | Зміст |
|---|---|
| `daily_departures`, `daily_arrivals`, `daily_net_flow` | середні за типовий день |
| `morning_stock_needed` | скільки велосипедів має бути в комірці на початок дня, щоб у типовий день вони не закінчились без перевезень (`max(0, −min cum_net_flow)`) |
| `max_surplus` | скільки накопичується понад початковий запас (`max(0, max cum_net_flow)`) |
| `deficit_peak_hour`, `surplus_peak_hour` | години, коли дефіцит / надлишок найбільші |
| `role` | `gives` / `accumulates` / `balanced` за `daily_net_flow` і порогом `REBAL_ROLE_THRESHOLD` (5) |

Обмеження: середній, а не найгірший день; поїздки, а не попит; ємність станцій невідома.

### `gold_departure_forecast`

Один рядок на клітинку **H3 res 9** і локальну годину історичного тесту.
Ключ — `(h3_cell, hour_ts)`. Джерело — `gold_cell_hour`, дата й година беруться з його календарних колонок.

| Колонка | Тип | Зміст |
|---|---|---|
| `h3_cell` | bigint | Клітинка H3 res 9, для якої є зареєстровані виїзди до початку тесту |
| `hour_ts` | timestamp_ntz | Початок цільової години за місцевим часом Нью-Йорка |
| `actual_departures` | int | Фактична кількість виїздів, включно з нулем у спостережувану годину |
| `predicted_departures` | double | Очікувана кількість виїздів за моделлю. Значення невід'ємне, може бути дробовим |
| `baseline_departures` | double | Середнє для тієї самої клітинки й локальної години за чотири попередні тижні |

Модель навчено на даних до початку тесту. Для цільової години ознаки використовують лише факти завершених годин.
Дні без записів про виїзди по всій мережі, зокрема 23 лютого 2026, та години, яких немає в місцевому календарі,
вважаються пропущеними. Години без факту або повного набору чотирьох тижневих лагів і клітинки, що вперше
з'явились у тесті, не входять до порівняння.

### `gold_departure_forecast_metrics`

Один рядок на метод для останнього історичного тесту. Методи — `hist_gradient_boosting` і
`mean_same_hour_previous_4_weeks`. Метрики обох методів обчислено на тих самих рядках
`gold_departure_forecast`.

| Колонка | Тип | Зміст |
|---|---|---|
| `method` | string | Ідентифікатор методу |
| `test_start`, `test_end_exclusive` | date | Межі тесту за календарем Нью-Йорка. Початок включно, кінець виключно |
| `cells`, `scored_hours` | int | Кількість клітинок і годин, що ввійшли до оцінки |
| `test_rows`, `active_test_rows` | bigint | Кількість усіх оцінених клітинок-годин і підмножини з фактичними виїздами понад нуль |
| `mae` | double | Середня абсолютна помилка у виїздах на клітинку за годину |
| `rmse` | double | Корінь із середнього квадрата помилки, у тих самих одиницях |
| `mae_active` | double | MAE на рядках із фактичними виїздами понад нуль. Може бути `null`, якщо таких рядків немає |

Обидві таблиці — Delta в `workspace.citibike`. Їх повністю замінює
[`forecast_departures.ipynb`](../notebooks/forecast_departures.ipynb) під час нового прогону.
