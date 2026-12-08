"""Просторовий аналіз і Gold-аналітика: функції для notebooks/eda_spatial_gold."""
#
#
# Розподіл ролей шарів:
# - **Gold** (`gold_cell_profile`, `gold_cell_rebalancing`) відповідає на операційні питання: де і коли бракує
# велосипедів, скільки їх потрібно зранку, коли працювати вантажівкам. Ці ж таблиці читатимуть дашборд і модель.
# - **Silver** потрібен там, де Gold за побудовою не має деталей: маршрути між комірками (Gold не зберігає пари
# старт-фініш), назви станцій для підписів, вибір роздільності (Gold порахований лише на res 9).
#
# Мапи: pydeck (`H3HexagonLayer`, `ArcLayer`) з підкладкою CARTO; підкладку завантажує браузер, тому потрібен інтернет.


import html as _html
import time

import h3
import pydeck as pdk

from ._runtime import display, displayHTML, spark
from .config import *  # noqa: F401,F403
from .eda import *  # noqa: F401,F403  (палітра, finish, silver, fmt_int, RESULTS, np, pd, plt, F, Window)
from .eda import RESULTS

MAP_VIEW = pdk.ViewState(latitude=40.735, longitude=-73.975, zoom=11.2, pitch=0)
C_RED = "#ec4647"        # дефіцит (діверґентна шкала: червоний ← сірий → синій)
C_NEUTRAL = "#efefef"


#
# ## Допоміжні: комірки, підписи, кольори, рендер мапи


def to_hex(cell) -> str:
    """BIGINT-комірка H3 -> рядок, який розуміють pydeck і бібліотека h3."""
    return f"{int(cell):x}"


def cell_center(cell):
    lat, lng = h3.cell_to_latlng(to_hex(cell))
    return lat, lng


_LABELS = {}

def cell_labels(res: int = GOLD_RES) -> dict:
    """Підпис комірки = найчастіша стартова станція в ній (щоб у таблицях були назви, а не числа)."""
    if res not in _LABELS:
        col = f"start_h3_r{res}" if res in H3_RESOLUTIONS else None
        cell = F.col(col) if col else F.expr(f"h3_toparent(start_h3_r{min(H3_RESOLUTIONS)}, {res})")
        w = Window.partitionBy("cell").orderBy(F.desc("n"))
        pdf = (
            silver().where(F.col("start_station_name").isNotNull())
            .groupBy(cell.alias("cell"), "start_station_name").agg(F.count("*").alias("n"))
            .withColumn("rk", F.row_number().over(w)).where("rk = 1")
            .select("cell", "start_station_name").toPandas()
        )
        _LABELS[res] = dict(zip(pdf["cell"], pdf["start_station_name"]))
    return _LABELS[res]


def label(cell, res: int = GOLD_RES) -> str:
    return cell_labels(res).get(cell, "(без станції)")


def _rgb(h):
    return [int(h[i:i + 2], 16) for i in (1, 3, 5)]


def seq_colors(values, log=True, alpha=210):
    """Послідовна шкала (одна синя гама, світле -> темне) за квантилями, щоб викиди не «з'їли» шкалу."""
    v = np.log1p(np.asarray(values, dtype=float)) if log else np.asarray(values, dtype=float)
    lo, hi = np.quantile(v, 0.02), np.quantile(v, 0.98)
    t = np.clip((v - lo) / max(hi - lo, 1e-9), 0, 1)
    steps = np.array([_rgb(c) for c in SEQ_STEPS])
    idx = np.round(t * (len(steps) - 1)).astype(int)
    return [list(steps[i]) + [alpha] for i in idx]


def div_colors(values, alpha=220):
    """Діверґентна шкала: від'ємне (дефіцит) червоне, додатне (надлишок) синє, нуль сірий; межа = 98-й перцентиль |v|."""
    v = np.asarray(values, dtype=float)
    m = max(np.quantile(np.abs(v), 0.98), 1e-9)
    t = np.clip(v / m, -1, 1)
    mid, pos, neg = np.array(_rgb(C_NEUTRAL)), np.array(_rgb(C_BLUE)), np.array(_rgb(C_RED))
    out = []
    for x in t:
        c = mid + (pos - mid) * x if x >= 0 else mid + (neg - mid) * (-x)
        out.append([int(round(k)) for k in c] + [alpha])
    return out, m


def class_colors(values, bins, alpha=210):
    """Класи з явними межами (bins), кожен клас свій крок синьої гами. На відміну від неперервної шкали,
    кольори не «злипаються», коли більшість комірок мають великі значення, а легенду легко прочитати."""
    v = np.asarray(values, dtype=float)
    idx = np.clip(np.digitize(v, bins[1:-1], right=False), 0, len(bins) - 2)
    steps = SEQ_STEPS[-(len(bins) - 1):] if len(bins) - 1 <= len(SEQ_STEPS) else SEQ_STEPS
    colors = [_rgb(steps[i]) + [alpha] for i in idx]
    counts = np.bincount(idx, minlength=len(bins) - 1)
    stops = []
    for i in range(len(bins) - 1):
        lo, hi = bins[i], bins[i + 1]
        txt = f"{lo:g} і більше" if np.isinf(hi) else f"{lo:g}–{hi:g}"
        stops.append((steps[i], f"{txt} · комірок: {counts[i]}"))
    return colors, stops


DEMAND_BINS = [0, 10, 25, 50, 100, 200, 400, np.inf]   # виїздів за типовий день
NEED_BINS = [0, 2, 5, 10, 20, 40, 80, np.inf]          # велосипедів на початок дня


def legend_html(title: str, stops: list, note: str = "") -> str:
    """Проста легенда поверх мапи: stops = [(колір, підпис), ...]."""
    items = "".join(
        f"<div style='display:flex;align-items:center;gap:6px;margin:2px 0'>"
        f"<span style='width:14px;height:14px;border-radius:3px;background:{c};display:inline-block'></span>{t}</div>"
        for c, t in stops
    )
    return (f"<div style='position:absolute;top:12px;left:12px;z-index:10;background:rgba(255,255,255,0.92);"
            f"padding:8px 10px;border-radius:6px;font:12px sans-serif;color:{C_TEXT};max-width:260px'>"
            f"<b>{title}</b>{items}<div style='color:{C_TEXT2};margin-top:4px'>{note}</div></div>")


def render_map(layers, legend: str, tooltip: str, height: int = 600):
    """Кожна мапа в окремому iframe: HTML pydeck оголошує глобальну `const container`,
    і без ізоляції друга мапа в тому ж документі падає з 'Identifier container has already been declared'."""
    deck = pdk.Deck(layers=layers, initial_view_state=MAP_VIEW, map_provider="carto", map_style="light",
                    tooltip={"html": tooltip, "style": {"fontSize": "12px"}})
    page = deck.to_html(as_string=True).replace("<body>", "<body>" + legend, 1)
    displayHTML(f'<iframe srcdoc="{_html.escape(page, quote=True)}" '
                f'style="width:100%;height:{height}px;border:0"></iframe>')


def hex_layer(pdf, fill_col="fill"):
    return pdk.Layer("H3HexagonLayer", pdf, get_hexagon="hex", get_fill_color=fill_col,
                     pickable=True, stroked=True, get_line_color=[255, 255, 255, 120], line_width_min_pixels=0.5,
                     extruded=False)


def profile(day_type: str = "weekday"):
    return spark.table(T_GOLD_CELL_PROFILE).where(F.col("day_type") == day_type)


def rebalancing(day_type: str = "weekday"):
    return spark.table(T_GOLD_REBALANCING).where(F.col("day_type") == day_type)


#
# ## 1. Мапа попиту (Gold)


def map_demand(day_type: str = "weekday", top_n: int = 15):
    pdf = (profile(day_type).groupBy("h3_cell").agg(F.sum("avg_departures").alias("daily_departures"))
           .toPandas().sort_values("daily_departures", ascending=False))
    pdf["hex"] = pdf["h3_cell"].map(to_hex)
    pdf["fill"], stops = class_colors(pdf["daily_departures"], DEMAND_BINS)
    pdf["label"] = pdf["h3_cell"].map(label)
    pdf["value"] = pdf["daily_departures"].round(0).astype(int).astype(str)
    leg = legend_html(
        f"Виїздів за типовий {'будній' if day_type == 'weekday' else 'вихідний'} день",
        stops,
        f"Комірки H3 res {GOLD_RES} (~0,1 км²). Джерело: gold_cell_profile",
    )
    render_map([hex_layer(pdf)], leg, "<b>{label}</b><br/>виїздів/день: {value}")

    total = pdf["daily_departures"].sum()
    pdf["cum_share_pct"] = (100 * pdf["daily_departures"].cumsum() / total).round(1)
    table = pdf.head(top_n)[["label", "daily_departures", "cum_share_pct"]].copy()
    table["daily_departures"] = table["daily_departures"].round(0).astype(int)
    display(table.rename(columns={"label": "комірка (найчастіша станція)", "daily_departures": "виїздів_за_день",
                                  "cum_share_pct": "накопичена_частка_міста_pct"}))
    conc = pd.DataFrame([{
        "активних_комірок": len(pdf),
        "частка_виїздів_у_топ_10pct_комірок": round(100 * pdf.head(max(1, len(pdf) // 10))["daily_departures"].sum() / total, 1),
        "частка_виїздів_у_топ_20pct_комірок": round(100 * pdf.head(max(1, len(pdf) // 5))["daily_departures"].sum() / total, 1),
    }])
    display(conc)
    RESULTS["map_demand"] = table, conc   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 2. Дисбаланс у піки (Gold): звідки забирати, куди везти


def map_peak_imbalance(window: str = "ранковий пік", day_type: str = "weekday", top_n: int = 10):
    h0, h1 = PEAK_WINDOWS[window]
    pdf = (profile(day_type).where((F.col("hour_of_day") >= h0) & (F.col("hour_of_day") < h1))
           .groupBy("h3_cell").agg(F.sum("avg_net_flow").alias("net_flow"),
                                   F.sum("avg_departures").alias("departures"),
                                   F.sum("avg_arrivals").alias("arrivals"))
           .toPandas())
    pdf["hex"] = pdf["h3_cell"].map(to_hex)
    pdf["fill"], m = div_colors(pdf["net_flow"])
    pdf["label"] = pdf["h3_cell"].map(label)
    pdf["value"] = pdf["net_flow"].round(1).astype(str)
    leg = legend_html(
        f"Дисбаланс, {window} {h0}:00-{h1}:00",
        [(C_RED, f"бракує (≈−{m:.0f} і більше)"), (C_NEUTRAL, "баланс"), (C_BLUE, f"накопичується (≈+{m:.0f} і більше)")],
        "Приїзди мінус виїзди за вікно, типовий будній день. Джерело: gold_cell_profile",
    )
    render_map([hex_layer(pdf)], leg, "<b>{label}</b><br/>приїзди − виїзди: {value}")

    cols = ["label", "departures", "arrivals", "net_flow"]
    deficit = pdf.nsmallest(top_n, "net_flow")[cols].round(1).assign(дія="ПРИВЕЗТИ сюди")
    surplus = pdf.nlargest(top_n, "net_flow")[cols].round(1).assign(дія="ЗАБРАТИ звідси")
    table = pd.concat([deficit, surplus]).rename(columns={"label": "комірка (найчастіша станція)",
                                                          "departures": "виїздів", "arrivals": "приїздів",
                                                          "net_flow": "приїзди_мінус_виїзди"})
    display(table)
    RESULTS[f"map_peak_imbalance_{window}"] = table   # не повертаємо, щоб Databricks не дублював таблицю в output


def imbalance_by_hour(day_type: str = "weekday"):
    """Коли вантажівки потрібні найбільше: сумарний модуль дисбалансу по всіх комірках за кожну годину."""
    pdf = (profile(day_type).groupBy("hour_of_day").agg(
        F.sum(F.abs("avg_net_flow")).alias("abs_imbalance"),
        F.sum("avg_departures").alias("departures"),
    ).orderBy("hour_of_day").toPandas())

    fig, ax = plt.subplots()
    ax.bar(pdf["hour_of_day"], pdf["abs_imbalance"], color=C_BLUE, width=0.8)
    for h0, h1 in PEAK_WINDOWS.values():
        ax.axvspan(h0 - 0.5, h1 - 0.5, color=C_ORANGE, alpha=0.12, linewidth=0)
    ax.set_xticks(range(0, 24, 2))
    ax.set_xlabel("Година")
    ax.set_ylabel("Σ |приїзди − виїзди| по комірках")
    finish(ax, "Коли місто розбалансовується найбільше",
           "Типовий будній день; помаранчеві смуги: вікна піків з конфігу. Джерело: gold_cell_profile")
    display(pdf.round(0))
    RESULTS["imbalance_by_hour"] = pdf   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 3. Потреба в перебалансуванні (Gold)


def rebalancing_need(day_type: str = "weekday", top_n: int = 15):
    pdf = rebalancing(day_type).toPandas()
    pdf["label"] = pdf["h3_cell"].map(label)

    # Мапа: скільки велосипедів має стояти в комірці на початок дня
    m = pdf[pdf["morning_stock_needed"] > 0].copy()
    m["hex"] = m["h3_cell"].map(to_hex)
    m["fill"], stops = class_colors(m["morning_stock_needed"], NEED_BINS)
    m["value"] = m["morning_stock_needed"].round(0).astype(int).astype(str)
    leg = legend_html("Потрібний запас на початок дня, велосипедів",
                      stops,
                      "Скільки велосипедів має бути в комірці зранку, щоб у типовий будній день вони не закінчились "
                      "без перевезень. Джерело: gold_cell_rebalancing")
    render_map([hex_layer(m)], leg, "<b>{label}</b><br/>потрібно зранку: {value}")

    # Парето: яка частка сумарної потреби припадає на топ комірок
    s = pdf.sort_values("morning_stock_needed", ascending=False)
    cum = 100 * s["morning_stock_needed"].cumsum() / s["morning_stock_needed"].sum()
    share_cells = 100 * np.arange(1, len(s) + 1) / len(s)
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.plot(share_cells, cum.values, color=C_BLUE)
    for q in (10, 20):
        y = cum.values[int(len(s) * q / 100) - 1]
        ax.plot(q, y, "o", color=C_ORANGE, markersize=8)
        ax.annotate(f"топ {q}% комірок: {y:.0f}%", (q, y), xytext=(8, -14), textcoords="offset points", color=C_TEXT)
    ax.set_xlabel("% комірок (від найбільшої потреби)")
    ax.set_ylabel("% сумарної потреби в запасі")
    ax.set_xlim(0, 100); ax.set_ylim(0, 101)
    finish(ax, "Наскільки зосереджена потреба в запасі", "Крива Парето для morning_stock_needed, будні")

    table = s.head(top_n)[["label", "daily_departures", "daily_arrivals", "daily_net_flow",
                           "morning_stock_needed", "deficit_peak_hour", "max_surplus", "surplus_peak_hour", "role"]].round(1)
    display(table.rename(columns={"label": "комірка (найчастіша станція)"}))
    roles = (pdf.groupby("role").agg(комірок=("h3_cell", "count"), добовий_дисбаланс=("daily_net_flow", "sum"))
             .round(0).reset_index())
    display(roles)
    summary = pd.DataFrame([{
        "сумарний_ранковий_запас": round(pdf["morning_stock_needed"].sum()),
        "сумарний_пік_надлишку": round(pdf["max_surplus"].sum()),
        "комірок_з_потребою_понад_20": int((pdf["morning_stock_needed"] > 20).sum()),
        "частка_потреби_у_топ_10pct_pct": round(cum.values[max(0, len(s) // 10 - 1)], 1),
    }])
    display(summary)
    RESULTS["rebalancing_need"] = table, summary   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 4. Маршрути між районами (Silver: Gold не зберігає пари старт-фініш)


def top_routes(res: int = 8, top_n: int = 40, weekday_only: bool = True):
    s = silver()
    if weekday_only:
        s = s.where(~F.col("is_weekend"))
    n_days = s.select("start_date").distinct().count()
    od = (s.groupBy(F.col(f"start_h3_r{res}").alias("src"), F.col(f"end_h3_r{res}").alias("dst"))
          .agg(F.count("*").alias("trips")))
    totals = od.agg(F.sum("trips").alias("all"),
                    F.sum(F.when(F.col("src") == F.col("dst"), F.col("trips"))).alias("same")).first()
    pdf = od.where(F.col("src") != F.col("dst")).orderBy(F.desc("trips")).limit(top_n).toPandas()
    pdf["per_day"] = (pdf["trips"] / n_days).round(1)
    for side in ("src", "dst"):
        c = pdf[side].map(cell_center)
        pdf[f"{side}_lat"], pdf[f"{side}_lng"] = c.map(lambda x: x[0]), c.map(lambda x: x[1])
        pdf[f"{side}_label"] = pdf[side].map(lambda x: label(x, res))
    pdf["w"] = 1 + 9 * (pdf["trips"] - pdf["trips"].min()) / max(pdf["trips"].max() - pdf["trips"].min(), 1)

    arcs = pdk.Layer("ArcLayer", pdf, get_source_position=["src_lng", "src_lat"], get_target_position=["dst_lng", "dst_lat"],
                     get_source_color=_rgb(C_BLUE) + [220], get_target_color=_rgb(C_ORANGE) + [220],
                     get_width="w", pickable=True)
    leg = legend_html(f"Топ-{top_n} маршрутів між комірками res {res}",
                      [(C_BLUE, "звідки (початок дуги)"), (C_ORANGE, "куди (кінець дуги)")],
                      f"Товщина = кількість поїздок; {'лише будні' if weekday_only else 'усі дні'}. Джерело: silver_trips")
    render_map([arcs], leg, "<b>{src_label}</b> → <b>{dst_label}</b><br/>поїздок/день: {per_day}")

    table = pdf.head(15)[["src_label", "dst_label", "trips", "per_day"]].rename(
        columns={"src_label": "звідки", "dst_label": "куди", "trips": "поїздок_за_період", "per_day": "поїздок_за_день"})
    display(table)
    display(pd.DataFrame([{"res": res, "частка_поїздок_у_межах_однієї_комірки_pct": round(100 * totals.same / totals.all, 1),
                           "середня_сторона_комірки_км": round(h3.average_hexagon_edge_length(res, unit="km"), 2)}]))
    RESULTS["top_routes"] = table   # не повертаємо, щоб Databricks не дублював таблицю в output


#
# ## 5. Вибір роздільності H3


def _cell_expr(res: int):
    if res in H3_RESOLUTIONS:
        return F.col(f"start_h3_r{res}")
    if res < min(H3_RESOLUTIONS):
        return F.expr(f"h3_toparent(start_h3_r{min(H3_RESOLUTIONS)}, {res})")
    return F.expr(f"h3_longlatash3(start_lng, start_lat, {res})")


def resolution_sweep(resolutions=None, criteria=None):
    """Для кожної роздільності рахує метрики трьох критеріїв з конфігу і показує, яка проходить усі.
    Правило вибору: найдрібніша роздільність, що проходить усі критерії."""
    resolutions = resolutions or RES_CANDIDATES
    criteria = criteria or RES_CRITERIA
    base = silver().select("started_at", "start_lng", "start_lat", "start_station_id",
                           *[f"start_h3_r{r}" for r in H3_RESOLUTIONS])
    n_hours = base.select(F.date_trunc("hour", "started_at")).distinct().count()
    rows = []
    for res in resolutions:
        df = base.withColumn("cell", _cell_expr(res))
        t0 = time.time()
        ch = df.groupBy("cell", F.date_trunc("hour", "started_at").alias("h")).agg(F.count("*").alias("n"))
        agg = ch.agg(F.countDistinct("cell").alias("cells"), F.count("*").alias("nonzero"),
                     F.percentile_approx("n", 0.5).alias("median_n")).first()
        secs = time.time() - t0
        st = (df.where(F.col("start_station_id").isNotNull())
              .agg(F.countDistinct("start_station_id").alias("stations"), F.countDistinct("cell").alias("cells")).first())
        rows.append({
            "res": res,
            "сторона_км": round(h3.average_hexagon_edge_length(res, unit="km"), 3),
            "площа_км2": round(h3.average_hexagon_area(res, unit="km^2"), 4),
            "активних_комірок": agg.cells,
            "станцій_на_комірку": round(st.stations / st.cells, 2),
            "медіана_виїздів_в_активну_годину": agg.median_n,
            "порожніх_комірко_годин_pct": round(100 * (1 - agg.nonzero / (agg.cells * n_hours)), 1),
            "group_by_секунд": round(secs, 1),
        })
    t = pd.DataFrame(rows)
    t["✓ операційний"] = t["сторона_км"] <= criteria["max_edge_km"]
    t["✓ агрегація"] = t["станцій_на_комірку"] >= criteria["min_stations_per_cell"]
    t["✓ статистичний"] = t["медіана_виїздів_в_активну_годину"] >= criteria["min_median_departures"]
    checks = ["✓ операційний", "✓ агрегація", "✓ статистичний"]
    t["усі_критерії"] = t[checks].all(axis=1)

    fig, axes = plt.subplots(1, 3, figsize=(13, 3.8))
    panels = [("сторона_км", "Сторона комірки, км", criteria["max_edge_km"], "≤", "✓ операційний"),
              ("станцій_на_комірку", "Станцій на комірку", criteria["min_stations_per_cell"], "≥", "✓ агрегація"),
              ("медіана_виїздів_в_активну_годину", "Медіана виїздів в активну годину", criteria["min_median_departures"], "≥", "✓ статистичний")]
    for ax, (col, ttl, thr, sign, ok_col) in zip(axes, panels):
        ax.bar(t["res"].astype(str), t[col], color=[C_BLUE if o else C_MUTED for o in t[ok_col]], width=0.6)
        ax.axhline(thr, color=C_ORANGE, linestyle="--", linewidth=1.5)
        ax.text(len(t) - 0.5, thr, f" поріг {sign} {thr}", color=C_TEXT, va="bottom", ha="right", fontsize=9)
        ax.set_title(ttl, fontsize=11, pad=6)
        ax.set_xlabel("Роздільність H3")
    fig.suptitle("Вибір роздільності: синій стовпчик = критерій виконано", x=0.01, ha="left", fontweight="bold")
    plt.tight_layout()
    plt.show()

    display(t)
    passing = t[t["усі_критерії"]]
    if len(passing):
        chosen, rule = int(passing["res"].max()), "найдрібніша роздільність, що проходить усі три критерії"
    else:
        # Запасне правило: операційний критерій обов'язковий; серед таких беремо ту, що пройшла найбільше критеріїв,
        # а серед рівних найгрубішу.
        t["критеріїв_пройдено"] = t[checks].sum(axis=1)
        pool = t[t["✓ операційний"]] if t["✓ операційний"].any() else t
        best = pool[pool["критеріїв_пройдено"] == pool["критеріїв_пройдено"].max()]
        chosen = int(best["res"].min())
        rule = "жодна не пройшла всі: серед тих, що пройшли операційний, та, що пройшла найбільше (серед рівних найгрубіша)"
    choice = pd.DataFrame([{"обрана_роздільність": chosen, "правило": rule,
                            "кандидати_що_пройшли_всі": ", ".join(map(str, passing["res"])) or "жодна"}])
    display(choice)
    RESULTS["resolution_sweep"] = t, choice   # не повертаємо, щоб Databricks не дублював таблицю в output
