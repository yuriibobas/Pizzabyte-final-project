"""Часовий EDA: функції для notebooks/eda_temporal. Кожна малює графік і показує таблицю через display()."""
#
# Лише функції. Кожна функція агрегує дані в Spark, малює один графік (підписи українською) і показує під ним
# таблицю з тими самими числами. Висновки пишемо в markdown ноутбука `05_eda_temporal`, а не в output.
#
# Джерела даних:
# - `silver_trips` для питань про окремі поїздки (тривалість, тип користувача, розподіли);
# - `gold_cell_hour` для часових рядів попиту, на яких будується прогноз (автокореляція, baseline-и).
#
#
# Статистичні методи: нормалізація на кількість днів, ковзне середнє, мультиплікативна декомпозиція
# (тренд × тижнева сезонність × залишок), лог-лінійна регресія тренду з 95% ДІ, автокореляція,
# майже точні квантилі (`percentile_approx`), бутстреп-ДІ, тест Манна-Вітні з розміром ефекту,
# наївні прогнози (baseline) з MAE/RMSE.


import datetime as dt

import matplotlib as mpl
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap
from pyspark.sql import Window
from pyspark.sql import functions as F
from scipy import stats

from ._runtime import display, displayHTML, spark
from .config import *  # noqa: F401,F403

# ---- Палітра: фіксований порядок категорій, однаковий в усіх графіках ----
C_BLUE = "#257de0"      # слот 1: будні / підписник / класичний / факт
C_ORANGE = "#f47230"    # слот 2: вихідні / разовий / електро / прогноз
C_AQUA = "#00b894"      # слот 3
C_MUTED = "#9c9c9c"     # фонові марки
C_TEXT = "#191919"
C_TEXT2 = "#666666"
C_GRID = "#e6e6e6"
SEQ_STEPS = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
SEQ_CMAP = LinearSegmentedColormap.from_list("seq_blue", SEQ_STEPS)

DOW_UA = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Нд"]
MONTH_UA = {1: "Січ", 2: "Лют", 3: "Бер", 4: "Кві", 5: "Тра", 6: "Чер",
            7: "Лип", 8: "Сер", 9: "Вер", 10: "Жов", 11: "Лис", 12: "Гру"}
GROUP_LABELS = {
    "member_casual": {"member": "Підписник", "casual": "Разовий"},
    "rideable_type": {"classic_bike": "Класичний", "electric_bike": "Електро"},
}
GROUP_COLORS = {"member": C_BLUE, "casual": C_ORANGE, "classic_bike": C_BLUE, "electric_bike": C_ORANGE}

SAMPLE_PER_GROUP = 50_000   # розмір вибірки на групу для бутстрепу і тесту Манна-Вітні
N_BOOT = 500
SEED = 42

RESULTS = {}   # таблиці всіх розділів: RESULTS['hourly_profile'] тощо (для звіту і слайдів)

mpl.rcParams.update({
    "figure.figsize": (10, 4.5), "figure.dpi": 110,
    "font.size": 10, "axes.titlesize": 13, "axes.titleweight": "bold", "axes.titlelocation": "left",
    "axes.edgecolor": C_GRID, "axes.labelcolor": C_TEXT2, "xtick.color": C_TEXT2, "ytick.color": C_TEXT2,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "axes.grid.axis": "y", "grid.color": C_GRID, "grid.linewidth": 0.8,
    "lines.linewidth": 2, "legend.frameon": False, "axes.axisbelow": True,
})


#
# ## Допоміжні


_PERIOD = {}

def period_months() -> list:
    if "months" not in _PERIOD:
        _PERIOD["months"] = analysis_months()
    return _PERIOD["months"]


def silver():
    """Silver у межах періоду аналізу (лише поїздки, що стартували в завантажених місяцях)."""
    return spark.table(T_SILVER).where(F.col("start_month").isin(period_months()))


def gold_hour():
    return spark.table(T_GOLD_CELL_HOUR).where(F.date_format("date", "yyyyMM").isin(period_months()))


def fmt_int(x) -> str:
    """19834457 -> '19 834 457' (українська розрядка)."""
    return f"{int(round(x)):,}".replace(",", " ")


def finish(ax, title: str, subtitle: str = None, fig=None):
    ax.set_title(title, pad=22 if subtitle else 8)
    if subtitle:
        ax.text(0, 1.02, subtitle, transform=ax.transAxes, fontsize=9, color=C_TEXT2, va="bottom")
    plt.tight_layout()
    plt.show()


def month_axis(ax):
    ax.xaxis.set_major_locator(mdates.MonthLocator())
    ax.xaxis.set_major_formatter(mpl.ticker.FuncFormatter(lambda x, _: MONTH_UA[mdates.num2date(x).month]))


def boot_ci(x, stat=np.median, n_boot=N_BOOT, seed=SEED, alpha=0.05):
    """Перцентильний бутстреп-ДІ для статистики однієї вибірки."""
    x = np.asarray(x)
    rng = np.random.default_rng(seed)
    vals = np.array([stat(x[rng.integers(0, len(x), len(x))]) for _ in range(n_boot)])
    return np.quantile(vals, [alpha / 2, 1 - alpha / 2])


def boot_ci_diff(a, b, stat=np.median, n_boot=N_BOOT, seed=SEED, alpha=0.05):
    """Бутстреп-ДІ різниці stat(a) - stat(b)."""
    a, b = np.asarray(a), np.asarray(b)
    rng = np.random.default_rng(seed)
    vals = np.array([
        stat(a[rng.integers(0, len(a), len(a))]) - stat(b[rng.integers(0, len(b), len(b))])
        for _ in range(n_boot)
    ])
    return np.quantile(vals, [alpha / 2, 1 - alpha / 2])


def sample_column(col_filter, value_col: str, n: int = SAMPLE_PER_GROUP):
    """Випадкова вибірка ~n значень value_col для рядків, що задовольняють фільтр."""
    df = silver().where(col_filter)
    total = df.count()
    frac = min(1.0, n * 1.2 / max(total, 1))
    return df.sample(False, frac, seed=SEED).select(value_col).limit(n).toPandas()[value_col].to_numpy()


def daily_series() -> pd.Series:
    """Кількість поїздок за кожну календарну дату періоду (дні без поїздок = 0, а не пропуск)."""
    d = silver().groupBy("start_date").count().toPandas()
    d["start_date"] = pd.to_datetime(d["start_date"])
    s = d.set_index("start_date")["count"].sort_index()
    months = period_months()
    start = pd.Timestamp(f"{months[0][:4]}-{months[0][4:]}-01")
    end = pd.Timestamp(f"{months[-1][:4]}-{months[-1][4:]}-01") + pd.offsets.MonthEnd(0)
    return s.reindex(pd.date_range(start, end, freq="D"), fill_value=0)


#
# ## 0. Загальна картина і повнота даних


def overview():
    s = silver()
    r = s.agg(
        F.count("*").alias("trips"),
        F.min("start_date").alias("first_day"), F.max("start_date").alias("last_day"),
        F.countDistinct("start_date").alias("days_with_trips"),
        F.countDistinct("start_station_id").alias("stations"),
        F.countDistinct(f"start_h3_r{GOLD_RES}").alias(f"h3_cells_r{GOLD_RES}"),
    ).first()
    pdf = pd.DataFrame([r.asDict()])
    pdf["calendar_days"] = len(daily_series())
    pdf["trips_per_day"] = (pdf["trips"] / pdf["days_with_trips"]).round(0)
    pdf["excluded_outside_period"] = spark.table(T_SILVER).count() - r.trips
    display(pdf)
    RESULTS["overview"] = pdf   # не повертаємо, щоб Databricks не дублював таблицю в output


def missing_days():
    """Календарні дні періоду без жодної поїздки: або система не працювала, або в даних пропуск."""
    d = daily_series()
    gaps = d[d == 0]
    pdf = pd.DataFrame({"дата": gaps.index.date, "день_тижня": [DOW_UA[x.dayofweek] for x in gaps.index]})
    display(pdf if len(pdf) else pd.DataFrame({"результат": ["Пропущених днів немає"]}))
    RESULTS["missing_days"] = pdf   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 1. Години доби: будні проти вихідних


def hourly_profile():
    s = silver()
    n_days = s.select("start_date", "is_weekend").distinct().groupBy("is_weekend").count().toPandas()
    n_days = dict(zip(n_days["is_weekend"], n_days["count"]))
    by = s.groupBy("is_weekend", "start_hour").count().toPandas()
    by["avg_per_day"] = by.apply(lambda r: r["count"] / n_days[r["is_weekend"]], axis=1)
    pv = by.pivot(index="start_hour", columns="is_weekend", values="avg_per_day").sort_index()
    pv.columns = ["Будні" if not c else "Вихідні" for c in pv.columns]

    fig, ax = plt.subplots()
    ax.plot(pv.index, pv["Будні"], color=C_BLUE, label="Будні")
    ax.plot(pv.index, pv["Вихідні"], color=C_ORANGE, label="Вихідні")
    ax.set_xticks(range(0, 24, 2))
    ax.set_xlabel("Година старту")
    ax.set_ylabel("Поїздок за годину (середнє за день)")
    ax.legend(loc="upper left")
    finish(ax, "Коли їздять: будні проти вихідних",
           f"Середня кількість стартів за годину; будніх днів {n_days[False]}, вихідних {n_days[True]}")

    table = pv.round(0).astype(int).reset_index().rename(columns={"start_hour": "година"})
    display(table)
    RESULTS["hourly_profile"] = table   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 2. Теплова карта: день тижня × година


def dow_hour_heatmap():
    s = silver()
    n_dow = s.select("start_date", "start_dow").distinct().groupBy("start_dow").count().toPandas()
    n_dow = dict(zip(n_dow["start_dow"], n_dow["count"]))
    by = s.groupBy("start_dow", "start_hour").count().toPandas()
    by["avg_per_day"] = by.apply(lambda r: r["count"] / n_dow[r["start_dow"]], axis=1)
    pv = by.pivot(index="start_dow", columns="start_hour", values="avg_per_day").sort_index().fillna(0)

    fig, ax = plt.subplots(figsize=(11, 3.8))
    im = ax.imshow(pv.values, aspect="auto", cmap=SEQ_CMAP)
    ax.set_yticks(range(7))
    ax.set_yticklabels([DOW_UA[d - 1] for d in pv.index])
    ax.set_xticks(range(0, 24, 2))
    ax.set_xlabel("Година старту")
    ax.grid(False)
    cb = fig.colorbar(im, ax=ax, pad=0.01)
    cb.set_label("Поїздок за годину (середнє)", color=C_TEXT2)
    cb.outline.set_visible(False)
    finish(ax, "Тиждень за годинами", "Середня кількість стартів за годину для кожного дня тижня")

    table = pv.round(0).astype(int)
    table.index = [DOW_UA[d - 1] for d in table.index]
    display(table.reset_index().rename(columns={"index": "день"}))
    RESULTS["dow_hour_heatmap"] = table   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 3. Динаміка по днях і місяцях


def daily_trend():
    daily = daily_series()
    roll = daily.rolling(7, center=True).mean()

    fig, ax = plt.subplots()
    ax.plot(daily.index, daily.values, color=C_MUTED, linewidth=1, label="За день")
    ax.plot(roll.index, roll.values, color=C_BLUE, label="Ковзне середнє, 7 днів")
    month_axis(ax)
    ax.set_ylabel("Поїздок за день")
    ax.set_ylim(bottom=0)
    ax.legend(loc="upper left")
    finish(ax, "Кількість поїздок по днях",
           "Сіра лінія: кожен день; синя: ковзне середнє за 7 днів (згладжує різницю будні/вихідні)")

    monthly = daily.groupby(daily.index.month).agg(["sum", "count", "mean", "min", "max"])
    monthly.columns = ["поїздок", "календарних_днів", "у_середньому_за_день", "мінімум_за_день", "максимум_за_день"]
    monthly["відносно_першого_місяця"] = (monthly["у_середньому_за_день"] / monthly["у_середньому_за_день"].iloc[0]).round(2)
    monthly.index = [MONTH_UA[m] for m in monthly.index]
    monthly["у_середньому_за_день"] = monthly["у_середньому_за_день"].round(0).astype(int)
    display(monthly.reset_index().rename(columns={"index": "місяць"}))
    top = pd.DataFrame({
        "тип": ["найменше"] * 5 + ["найбільше"] * 5,
        "дата": list(daily.nsmallest(5).index.date) + list(daily.nlargest(5).index.date),
        "поїздок": list(daily.nsmallest(5).values) + list(daily.nlargest(5).values),
    })
    display(top)
    RESULTS["daily_trend"] = monthly   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 4. Порівняння груп: підписник/разовий, класичний/електро


def compare_groups(col: str):
    """Частка, медіанна тривалість і відстань по групах + бутстреп-ДІ медіани і тест Манна-Вітні."""
    labels = GROUP_LABELS[col]
    s = silver()
    summ = (
        s.groupBy(col).agg(
            F.count("*").alias("trips"),
            F.percentile_approx("duration_min", 0.5, 10000).alias("median_duration_min"),
            F.percentile_approx("distance_km", 0.5, 10000).alias("median_distance_km"),
            F.avg(F.col("is_weekend").cast("int")).alias("weekend_share"),
            F.avg(F.col("is_round_trip").cast("int")).alias("round_trip_share"),
        ).toPandas()
    )
    summ = summ[summ[col].isin(labels)].set_index(col).loc[list(labels)]   # фіксований порядок груп
    summ["share_pct"] = (100 * summ["trips"] / summ["trips"].sum()).round(1)

    samples = {g: sample_column(F.col(col) == g, "duration_min") for g in labels}
    ci = {g: boot_ci(samples[g]) for g in labels}

    fig, ax = plt.subplots(figsize=(7, 3.6))
    names = [labels[g] for g in labels]
    med = [summ.loc[g, "median_duration_min"] for g in labels]
    err = np.array([[med[i] - ci[g][0], ci[g][1] - med[i]] for i, g in enumerate(labels)]).T.clip(min=0)
    ax.barh(names, med, color=[GROUP_COLORS[g] for g in labels], height=0.5,
            xerr=err, error_kw={"ecolor": C_TEXT, "capsize": 4, "linewidth": 1})
    for i, g in enumerate(labels):
        ax.text(ci[g][1] + 0.2, i, f"{med[i]:.1f} хв", va="center", ha="left", color=C_TEXT, fontsize=10)
    ax.set_xlim(0, max(ci[g][1] for g in labels) * 1.2)
    ax.set_xlabel("Медіанна тривалість поїздки, хв")
    ax.grid(axis="x"); ax.grid(axis="y", visible=False)
    ax.invert_yaxis()
    finish(ax, f"Тривалість поїздки: {' проти '.join(names).lower()}",
           f"Медіана по всіх поїздках; вуса: 95% бутстреп-ДІ на вибірці {fmt_int(SAMPLE_PER_GROUP)} поїздок на групу")

    table = summ.copy()
    table.index = names
    table["median_duration_ci95"] = [f"[{ci[g][0]:.2f}; {ci[g][1]:.2f}]" for g in labels]
    table["weekend_share"] = (100 * table["weekend_share"]).round(1)
    table["round_trip_share"] = (100 * table["round_trip_share"]).round(2)
    table = table.rename(columns={"weekend_share": "weekend_share_pct", "round_trip_share": "round_trip_share_pct"})
    display(table.reset_index().rename(columns={"index": "група"}))

    # Статистика порівняння: різниця медіан з ДІ, тест Манна-Вітні і розмір ефекту
    g1, g2 = list(labels)
    a, b = samples[g2], samples[g1]
    u, p = stats.mannwhitneyu(a, b, alternative="two-sided")
    d_lo, d_hi = boot_ci_diff(a, b)
    test = pd.DataFrame([{
        "порівняння": f"{labels[g2]} − {labels[g1]}",
        "різниця_медіан_хв": round(summ.loc[g2, "median_duration_min"] - summ.loc[g1, "median_duration_min"], 2),
        "ДІ95_різниці": f"[{d_lo:.2f}; {d_hi:.2f}]",
        "p_Манна_Вітні": "< 0.001" if p < 0.001 else round(p, 3),
        "P(поїздка групи 2 довша)": round(u / (len(a) * len(b)), 3),
        "вибірка_на_групу": len(a),
    }])
    display(test)
    RESULTS[f"compare_groups_{col}"] = table, test   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 5. Структура по місяцях


def monthly_shares():
    by = (
        silver().groupBy("start_month").agg(
            F.count("*").alias("trips"),
            F.avg((F.col("rideable_type") == "electric_bike").cast("int")).alias("ebike_share"),
            F.avg((F.col("member_casual") == "casual").cast("int")).alias("casual_share"),
        ).orderBy("start_month").toPandas()
    )
    by["month"] = by["start_month"].str[-2:].astype(int).map(MONTH_UA)
    by["ebike_share_pct"] = (100 * by["ebike_share"]).round(1)
    by["casual_share_pct"] = (100 * by["casual_share"]).round(1)

    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot(by["month"], by["ebike_share_pct"], color=C_BLUE, marker="o", markersize=7, label="Частка електровелосипедів")
    ax.plot(by["month"], by["casual_share_pct"], color=C_ORANGE, marker="o", markersize=7, label="Частка разових поїздок")
    for col in ("ebike_share_pct", "casual_share_pct"):
        last = by.iloc[-1]
        ax.annotate(f"{last[col]:.0f}%", (len(by) - 1, last[col]), xytext=(8, 0), textcoords="offset points",
                    va="center", color=C_TEXT, fontsize=10)
    ax.set_ylim(0, 100)
    ax.set_ylabel("% поїздок за місяць")
    ax.legend(loc="center left")
    finish(ax, "Структура поїздок по місяцях", "Обидві лінії у відсотках від усіх поїздок місяця")

    table = by[["month", "trips", "ebike_share_pct", "casual_share_pct"]].rename(columns={"month": "місяць"})
    display(table)
    RESULTS["monthly_shares"] = table   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 6. Розподіл тривалості


def duration_distribution(max_min: int = 60):
    s = silver()
    pct = (
        s.groupBy("member_casual").agg(
            *[F.percentile_approx("duration_min", q, 10000).alias(f"p{int(q * 100)}") for q in (0.05, 0.25, 0.5, 0.75, 0.95, 0.99)],
            F.avg((F.col("duration_min") > max_min).cast("int")).alias("share_over"),
        ).toPandas().set_index("member_casual").loc[["member", "casual"]]
    )
    hist = (
        s.withColumn("bucket", F.least(F.floor("duration_min"), F.lit(max_min)).cast("int"))
        .groupBy("member_casual", "bucket").count().toPandas()
    )
    hist["share"] = hist["count"] / hist.groupby("member_casual")["count"].transform("sum")

    fig, ax = plt.subplots()
    for g, color in (("member", C_BLUE), ("casual", C_ORANGE)):
        h = hist[(hist["member_casual"] == g) & (hist["bucket"] < max_min)].sort_values("bucket")
        ax.plot(h["bucket"], 100 * h["share"], color=color, label=GROUP_LABELS["member_casual"][g])
    ax.set_xlabel("Тривалість поїздки, хв (кошики по 1 хв)")
    ax.set_ylabel("% поїздок групи")
    ax.set_xlim(0, max_min)
    ax.legend(loc="upper right")
    finish(ax, "Розподіл тривалості поїздок",
           f"Розподіл тривалості до {max_min} хв; довші поїздки показано в таблиці (share_over_pct)")

    table = pct.copy()
    table.index = [GROUP_LABELS["member_casual"][g] for g in table.index]
    table["share_over_pct"] = (100 * table.pop("share_over")).round(2)
    display(table.round(1).reset_index().rename(columns={"index": "група"}))
    RESULTS["duration_distribution"] = table   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 7. Будні проти вихідних з урахуванням сезону


def weekday_vs_weekend_by_month():
    """Середня кількість поїздок за день у будні й вихідні всередині кожного місяця,
    щоб сезонний ріст не змішувався з ефектом дня тижня. ДІ: бутстреп по днях."""
    d = daily_series()
    daily = pd.DataFrame({"count": d.values, "month": d.index.strftime("%Y%m"), "is_weekend": d.index.dayofweek >= 5})
    daily = daily[daily["count"] > 0]   # дні без жодної поїздки (див. missing_days) не змішуємо зі звичайними
    rows = []
    for (m, wk), grp in daily.groupby(["month", "is_weekend"]):
        lo, hi = boot_ci(grp["count"].to_numpy(), stat=np.mean, n_boot=2000)
        rows.append({"start_month": m, "is_weekend": wk, "days": len(grp), "mean": grp["count"].mean(), "ci_lo": lo, "ci_hi": hi})
    res = pd.DataFrame(rows).sort_values(["start_month", "is_weekend"])
    months = sorted(res["start_month"].unique())

    fig, ax = plt.subplots()
    x = np.arange(len(months))
    width = 0.38
    for i, (wk, color, name) in enumerate(((False, C_BLUE, "Будні"), (True, C_ORANGE, "Вихідні"))):
        r = res[res["is_weekend"] == wk].set_index("start_month").reindex(months)
        ax.bar(x + (i - 0.5) * (width + 0.02), r["mean"], width=width, color=color, label=name,
               yerr=[r["mean"] - r["ci_lo"], r["ci_hi"] - r["mean"]],
               error_kw={"ecolor": C_TEXT, "capsize": 3, "linewidth": 1})
    ax.set_xticks(x)
    ax.set_xticklabels([MONTH_UA[int(m[-2:])] for m in months])
    ax.set_ylabel("Поїздок за день (середнє)")
    ax.legend(loc="upper left")
    finish(ax, "Будні проти вихідних у межах кожного місяця",
           "Середня кількість поїздок за день; вуса: 95% бутстреп-ДІ по днях (у місяці лише 8-10 вихідних, тому ДІ широкі)")

    wide = res.pivot(index="start_month", columns="is_weekend", values="mean")
    table = res.assign(
        місяць=res["start_month"].str[-2:].astype(int).map(MONTH_UA),
        тип_дня=res["is_weekend"].map({False: "будні", True: "вихідні"}),
    )[["місяць", "тип_дня", "days", "mean", "ci_lo", "ci_hi"]].round(0)
    display(table)
    ratio = pd.DataFrame({
        "місяць": [MONTH_UA[int(m[-2:])] for m in wide.index],
        "вихідні / будні": (wide[True] / wide[False]).round(2).values,
    })
    display(ratio)
    RESULTS["weekday_vs_weekend_by_month"] = table, ratio   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 8. Тренд і сезонність для прогнозної моделі


def weekly_trend():
    """Лог-лінійний тренд по тижневих сумах (лише повні тижні пн-нд): темп росту за тиждень з 95% ДІ."""
    d = daily_series()
    wk = d.resample("W-SUN").agg(["sum", "count"])
    wk = wk[wk["count"] == 7]["sum"]
    t = np.arange(len(wk))
    fit = stats.linregress(t, np.log(wk.values))
    tcrit = stats.t.ppf(0.975, len(wk) - 2)
    g = np.exp(fit.slope) - 1
    g_lo, g_hi = np.exp(fit.slope - tcrit * fit.stderr) - 1, np.exp(fit.slope + tcrit * fit.stderr) - 1

    fig, ax = plt.subplots()
    ax.plot(wk.index, wk.values, color=C_BLUE, marker="o", markersize=5, label="Поїздок за тиждень")
    ax.plot(wk.index, np.exp(fit.intercept + fit.slope * t), color=C_ORANGE, linestyle="--", label="Лог-лінійний тренд")
    month_axis(ax)
    ax.set_ylim(bottom=0)
    ax.set_ylabel("Поїздок за тиждень")
    ax.legend(loc="upper left")
    finish(ax, "Тренд по тижнях", f"Повних тижнів: {len(wk)}; пунктир: експоненційний тренд, підігнаний на логарифмі")

    table = pd.DataFrame([{
        "тижнів": len(wk),
        "ріст_за_тиждень_pct": round(100 * g, 2),
        "ДІ95_pct": f"[{100 * g_lo:.2f}; {100 * g_hi:.2f}]",
        "R2_на_логарифмі": round(fit.rvalue ** 2, 3),
        "перший_тиждень": fmt_int(wk.iloc[0]),
        "останній_тиждень": fmt_int(wk.iloc[-1]),
    }])
    display(table)
    RESULTS["weekly_trend"] = table   # не повертаємо, щоб Databricks не дублював таблицю в output


def seasonal_decomposition():
    """Мультиплікативна декомпозиція денного ряду: тренд (центроване ковзне середнє за 7 днів)
    × тижневий індекс (середнє відношення факт/тренд для дня тижня) × залишок."""
    d = daily_series()
    d = d[d > 0]   # дні без поїздок не мають сенсу ділити на тренд
    trend = d.rolling(7, center=True).mean()
    ratio = (d / trend).dropna()
    dow_index = ratio.groupby(ratio.index.dayofweek).mean()
    dow_index = dow_index / dow_index.mean()   # нормуємо, щоб середній індекс = 1
    seasonal = pd.Series(dow_index.reindex(d.index.dayofweek).values, index=d.index)
    resid = (d / (trend * seasonal)).dropna()

    fig, axes = plt.subplots(2, 1, figsize=(10, 6), sharex=True)
    axes[0].plot(d.index, d.values, color=C_MUTED, linewidth=1, label="Факт")
    axes[0].plot(trend.index, trend.values, color=C_BLUE, label="Тренд (ковзне середнє, 7 днів)")
    axes[0].set_ylabel("Поїздок за день")
    axes[0].legend(loc="upper left")
    axes[0].set_title("Декомпозиція: тренд і залишок після тренду та тижневої сезонності", pad=8)
    axes[1].plot(resid.index, resid.values, color=C_BLUE, linewidth=1)
    axes[1].axhline(1, color=C_TEXT2, linewidth=0.8)
    axes[1].set_ylabel("Залишок (факт / модель)")
    month_axis(axes[1])
    plt.tight_layout()
    plt.show()

    fig, ax = plt.subplots(figsize=(7, 3.4))
    vals = dow_index.reindex(range(7)).values
    ax.bar(DOW_UA, vals - 1, bottom=1, color=[C_BLUE] * 5 + [C_ORANGE] * 2, width=0.6)
    ax.axhline(1, color=C_TEXT2, linewidth=0.8)
    for i, v in enumerate(vals):
        ax.text(i, v + (0.01 if v >= 1 else -0.01), f"{v:.2f}", ha="center", va="bottom" if v >= 1 else "top", color=C_TEXT)
    ax.set_ylabel("Факт / тренд (1 = середній день)")
    finish(ax, "Тижневий індекс", "Синій: будні, помаранчевий: вихідні; 1,10 = на 10% більше поїздок, ніж дає тренд")

    idx_table = pd.DataFrame({"день": DOW_UA, "тижневий_індекс": dow_index.reindex(range(7)).round(3).values})
    display(idx_table)
    res_table = pd.DataFrame([{
        "std_залишку_pct": round(100 * resid.std(), 1),
        "днів_із_відхиленням_понад_30pct": int((abs(resid - 1) > 0.30).sum()),
        "днів_у_залишку": len(resid),
    }])
    display(res_table)
    outliers = resid[abs(resid - 1) > 0.30].sort_values()
    display(pd.DataFrame({"дата": outliers.index.date, "день": [DOW_UA[x.dayofweek] for x in outliers.index],
                          "факт_до_моделі": outliers.round(2).values,
                          "поїздок": d.reindex(outliers.index).values}))
    RESULTS["seasonal_decomposition"] = idx_table, res_table   # не повертаємо, щоб Databricks не дублював таблицю в output


def hourly_autocorrelation(max_lag_hours: int = 24 * 15):
    """Автокореляція погодинного ряду виїздів по всьому місту (з gold_cell_hour).
    Піки на 24 і 168 год обґрунтовують ознаки моделі «та сама година вчора / тиждень тому»."""
    h = gold_hour().groupBy("hour_ts").agg(F.sum("departures").alias("departures")).toPandas()
    h = h.set_index(pd.to_datetime(h["hour_ts"]))["departures"].sort_index()
    h = h.reindex(pd.date_range(h.index.min(), h.index.max(), freq="h"), fill_value=0)
    x = h.values.astype(float) - h.values.mean()
    denom = (x ** 2).sum()
    lags = np.arange(1, max_lag_hours + 1)
    acf = np.array([(x[:-k] * x[k:]).sum() / denom for k in lags])

    fig, ax = plt.subplots()
    ax.plot(lags, acf, color=C_BLUE, linewidth=1.5)
    for k in (24, 168):
        ax.plot(k, acf[k - 1], "o", color=C_ORANGE, markersize=8)
        ax.annotate(f"{k} год: {acf[k - 1]:.2f}", (k, acf[k - 1]), xytext=(6, 6), textcoords="offset points", color=C_TEXT)
    ax.axhline(0, color=C_TEXT2, linewidth=0.8)
    ax.set_xticks(range(0, max_lag_hours + 1, 24))
    ax.set_xlabel("Зсув, годин")
    ax.set_ylabel("Автокореляція")
    finish(ax, "Автокореляція погодинних виїздів по місту",
           "Джерело: gold_cell_hour; високі піки = ряд повторюється з цим періодом")
    table = pd.DataFrame({"зсув_год": [1, 2, 24, 48, 168, 336], "автокореляція": [round(acf[k - 1], 3) for k in (1, 2, 24, 48, 168, 336)]})
    display(table)
    RESULTS["hourly_autocorrelation"] = table   # не повертаємо, щоб Databricks не дублював таблицю в output


def baseline_benchmarks(test_days: int = 28, example_weeks: int = 1):
    """Наївні прогнози виїздів на комірку × годину (gold_cell_hour, щільна сітка з нулями) на останніх test_days днях.
    Це планка, яку має перевершити модель."""
    g = gold_hour().select("h3_cell", "hour_ts", "departures")
    end = gold_hour().agg(F.max("hour_ts")).first()[0] + dt.timedelta(hours=1)
    test_start = end - dt.timedelta(days=test_days)
    hist_start = test_start - dt.timedelta(days=28)
    g = g.where((F.col("hour_ts") >= F.lit(hist_start)) & (F.col("hour_ts") < F.lit(end)))
    cells = g.select("h3_cell").distinct()
    hours = spark.sql(
        f"SELECT explode(sequence(timestamp'{hist_start:%Y-%m-%d %H:%M:%S}', "
        f"timestamp'{end - dt.timedelta(hours=1):%Y-%m-%d %H:%M:%S}', interval 1 hour)) AS hour_ts"
    )
    dense = cells.crossJoin(hours).join(g, ["h3_cell", "hour_ts"], "left").fillna(0, ["departures"])
    w = Window.partitionBy("h3_cell").orderBy("hour_ts")
    dense = (
        dense.withColumn("lag_24h", F.lag("departures", 24).over(w))
             .withColumn("lag_168h", F.lag("departures", 168).over(w))
             .withColumn("mean_4w_same_hour",
                         (F.lag("departures", 168).over(w) + F.lag("departures", 336).over(w)
                          + F.lag("departures", 504).over(w) + F.lag("departures", 672).over(w)) / 4)
    )
    test = dense.where(F.col("hour_ts") >= F.lit(test_start))
    preds = {"нуль": F.lit(0.0), "та сама година вчора": F.col("lag_24h"),
             "та сама година тиждень тому": F.col("lag_168h"), "середнє тієї ж години за 4 тижні": F.col("mean_4w_same_hour")}
    rows = []
    for name, p in preds.items():
        r = test.agg(
            F.avg(F.abs(F.col("departures") - p)).alias("MAE"),
            F.sqrt(F.avg((F.col("departures") - p) ** 2)).alias("RMSE"),
            F.avg(F.when(F.col("departures") > 0, F.abs(F.col("departures") - p))).alias("MAE_active"),
        ).first()
        rows.append({"baseline": name, "MAE": r.MAE, "RMSE": r.RMSE, "MAE_години_з_виїздами": r.MAE_active})
    table = pd.DataFrame(rows).round(3)

    fig, ax = plt.subplots(figsize=(8, 3.6))
    colors = [C_MUTED, C_BLUE, C_BLUE, C_BLUE]
    ax.barh(table["baseline"], table["MAE"], color=colors, height=0.5)
    for i, v in enumerate(table["MAE"]):
        ax.text(v, i, f"  {v:.2f}", va="center", color=C_TEXT)
    ax.invert_yaxis()
    ax.grid(axis="x"); ax.grid(axis="y", visible=False)
    ax.set_xlabel("MAE, виїздів на комірку за годину (менше = краще)")
    finish(ax, "Наївні прогнози: планка для моделі",
           f"Останні {test_days} днів, комірки H3 res {GOLD_RES} × години, включно з годинами без поїздок")
    display(table)

    # Приклад: найзавантаженіша комірка, факт проти «тиждень тому» за останній тиждень
    top_cell = test.groupBy("h3_cell").agg(F.sum("departures").alias("s")).orderBy(F.desc("s")).first().h3_cell
    ex = (test.where((F.col("h3_cell") == top_cell) & (F.col("hour_ts") >= F.lit(end - dt.timedelta(days=7 * example_weeks))))
          .select("hour_ts", "departures", "lag_168h").orderBy("hour_ts").toPandas())
    fig, ax = plt.subplots()
    ax.plot(pd.to_datetime(ex["hour_ts"]), ex["departures"], color=C_BLUE, label="Факт")
    ax.plot(pd.to_datetime(ex["hour_ts"]), ex["lag_168h"], color=C_ORANGE, linewidth=1.5, label="Прогноз «тиждень тому»")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%d.%m"))
    ax.set_ylabel("Виїздів за годину")
    ax.legend(loc="upper left")
    finish(ax, "Приклад: найзавантаженіша комірка, останній тиждень", f"Комірка {top_cell:x}")
    RESULTS["baseline_benchmarks"] = table   # не повертаємо, щоб Databricks не дублював таблицю в output
