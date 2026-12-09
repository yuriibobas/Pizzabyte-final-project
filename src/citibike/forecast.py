"""One-hour-ahead backtest of observed Citi Bike departures by H3 cell."""

from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


BASELINE_LAGS = (168, 336, 504, 672)
MODEL_NAME = "hist_gradient_boosting"
BASELINE_NAME = "mean_same_hour_previous_4_weeks"
PREDICTION_SCHEMA = (
    "h3_cell BIGINT, hour_ts TIMESTAMP_NTZ, actual_departures INT, "
    "predicted_departures DOUBLE, baseline_departures DOUBLE"
)
METRIC_SCHEMA = (
    "method STRING, test_start DATE, test_end_exclusive DATE, "
    "cells INT, scored_hours INT, test_rows BIGINT, active_test_rows BIGINT, "
    "mae DOUBLE, rmse DOUBLE, mae_active DOUBLE"
)


@dataclass
class BacktestResult:
    predictions: pd.DataFrame
    metrics: pd.DataFrame
    missing_days: tuple[str, ...]
    train_rows: int
    unscored_test_hours: int
    test_only_cells: int
    test_only_departures: int


def read_departures(
    spark: "SparkSession", source: str, start: str, end: str, resolution: int
) -> pd.DataFrame:
    """Read sparse positive counts using the source's local calendar columns."""
    from pyspark.sql import functions as F

    return (
        spark.table(source)
        .where(
            (F.col("h3_res") == resolution)
            & (F.col("date") >= F.lit(start).cast("date"))
            & (F.col("date") < F.lit(end).cast("date"))
            & (F.col("departures") > 0)
        )
        .select(
            "h3_cell",
            (24 * F.datediff("date", F.lit(start).cast("date")) + F.col("hour_of_day"))
            .alias("hour_index"),
            "departures",
        )
        .toPandas()
    )


def _features(
    counts: np.ndarray,
    hours: pd.DatetimeIndex,
    cell_indices: np.ndarray,
    hour_indices: np.ndarray,
) -> np.ndarray:
    """Read historical counts, preserving missing observations as NaN."""
    baseline = sum(counts[cell_indices, hour_indices - lag] for lag in BASELINE_LAGS) / 4
    return np.column_stack(
        (
            hours.hour.to_numpy()[hour_indices],
            hours.dayofweek.to_numpy()[hour_indices],
            counts[cell_indices, hour_indices - 1],
            counts[cell_indices, hour_indices - 24],
            counts[cell_indices, hour_indices - 168],
            baseline,
        )
    ).astype(np.float32)


def backtest_departures(
    sparse: pd.DataFrame,
    start: str,
    end: str,
    *,
    test_days: int = 28,
    max_train_rows: int = 500_000,
) -> BacktestResult:
    """Fit on pre-test targets and score each test hour using earlier actuals."""
    from sklearn.ensemble import HistGradientBoostingRegressor
    from threadpoolctl import threadpool_limits

    first = pd.Timestamp(start)
    stop = pd.Timestamp(end)
    if (
        first.tz is not None
        or stop.tz is not None
        or first != first.normalize()
        or stop != stop.normalize()
        or test_days <= 0
        or max_train_rows <= 0
    ):
        raise ValueError("Use local calendar dates and positive test/training sizes.")
    hours = pd.date_range(first, stop, freq="h", inclusive="left")
    test_index = len(hours) - test_days * 24
    if test_index <= max(BASELINE_LAGS):
        raise ValueError("The training period must include more than four weeks.")
    if sparse.empty:
        raise ValueError("No departures in the selected date range and H3 resolution.")
    if sparse[["h3_cell", "hour_index", "departures"]].isna().any().any():
        raise ValueError("Gold departure keys and counts must be non-null.")
    if sparse.duplicated(["h3_cell", "hour_index"]).any():
        raise ValueError("Gold contains duplicate H3 cell/hour keys.")

    indices = sparse["hour_index"].to_numpy(dtype=np.int64)
    departures = sparse["departures"].to_numpy(dtype=np.int32)
    if np.any((indices < 0) | (indices >= len(hours))) or np.any(departures <= 0):
        raise ValueError("Expected positive departures within the selected hourly range.")

    # Local wall-clock hours keep 24h/168h lags aligned to the same local hour.
    # A day with no citywide departures has no evidence of observation.
    day_with_data = np.bincount(indices // 24, minlength=len(hours) // 24) > 0
    exists = ~hours.tz_localize(
        "America/New_York", ambiguous=True, nonexistent="NaT"
    ).isna()
    observed = np.repeat(day_with_data, 24) & exists
    missing_days = tuple(hours[::24][~day_with_data].strftime("%Y-%m-%d"))

    cell_ids = sparse["h3_cell"].to_numpy(dtype=np.int64)
    cells = np.unique(cell_ids[(indices < test_index) & observed[indices]])
    if len(cells) == 0:
        raise ValueError("No active H3 cells in training.")
    known = np.isin(cell_ids, cells)
    test_only = ~known & (indices >= test_index)
    counts = np.zeros((len(cells), len(hours)), dtype=np.float32)
    counts[np.searchsorted(cells, cell_ids[known]), indices[known]] = departures[known]
    counts[:, ~observed] = np.nan

    # Common comparison population: actual target and all four weekly lags exist.
    eligible = np.flatnonzero(observed)
    eligible = eligible[eligible >= max(BASELINE_LAGS)]
    for lag in BASELINE_LAGS:
        eligible = eligible[observed[eligible - lag]]
    train_hours = eligible[eligible < test_index]
    test_hours = eligible[eligible >= test_index]
    if not len(train_hours) or not len(test_hours):
        raise ValueError("No comparable train/test hours with four observed weekly lags.")

    train_size = len(cells) * len(train_hours)
    sample_size = min(train_size, max_train_rows)
    random = np.random.default_rng(42)
    sample = random.choice(train_size, size=sample_size, replace=False)
    train_cells, train_slots = np.divmod(sample, len(train_hours))
    train_times = train_hours[train_slots]
    train_y = counts[train_cells, train_times]
    if not np.any(train_y > 0):
        raise ValueError("No positive departure counts in the training sample.")
    train_x = _features(counts, hours, train_cells, train_times)

    test_cells = np.repeat(np.arange(len(cells)), len(test_hours))
    test_times = np.tile(test_hours, len(cells))
    test_x = _features(counts, hours, test_cells, test_times)
    actual = counts[test_cells, test_times].astype(np.int32)
    baseline = test_x[:, -1].astype(np.float64)
    model = HistGradientBoostingRegressor(
        loss="poisson", max_iter=120, max_leaf_nodes=31,
        early_stopping=False, random_state=42,
    )
    with threadpool_limits(limits=4):
        model.fit(train_x, train_y)
        predicted = model.predict(test_x)
    if not np.isfinite(predicted).all() or np.any(predicted < 0):
        raise ValueError("The model returned invalid departure counts.")

    predictions = pd.DataFrame(
        {
            "h3_cell": cells[test_cells],
            "hour_ts": hours[test_times],
            "actual_departures": actual,
            "predicted_departures": predicted,
            "baseline_departures": baseline,
        }
    )
    active = actual > 0
    metric_rows = []
    for name, estimate in ((MODEL_NAME, predicted), (BASELINE_NAME, baseline)):
        error = estimate - actual
        metric_rows.append(
            {
                "method": name,
                "test_start": hours[test_index].date(),
                "test_end_exclusive": stop.date(),
                "cells": len(cells),
                "scored_hours": len(test_hours),
                "test_rows": len(actual),
                "active_test_rows": int(active.sum()),
                "mae": float(np.abs(error).mean()),
                "rmse": float(np.sqrt(np.square(error).mean())),
                "mae_active": float(np.abs(error[active]).mean()) if active.any() else None,
            }
        )
    return BacktestResult(
        predictions=predictions,
        metrics=pd.DataFrame(metric_rows),
        missing_days=missing_days,
        train_rows=sample_size,
        unscored_test_hours=test_days * 24 - len(test_hours),
        test_only_cells=int(np.unique(cell_ids[test_only]).size),
        test_only_departures=int(departures[test_only].sum()),
    )


def prediction_frame(spark: "SparkSession", result: BacktestResult) -> "DataFrame":
    return spark.createDataFrame(result.predictions, schema=PREDICTION_SCHEMA)


def metric_frame(spark: "SparkSession", result: BacktestResult) -> "DataFrame":
    return spark.createDataFrame(
        list(result.metrics.itertuples(index=False, name=None)), schema=METRIC_SCHEMA
    )
