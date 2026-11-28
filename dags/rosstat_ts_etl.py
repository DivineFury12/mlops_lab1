"""DAG: временные ряды Росстата (roschart.ru) -> Postgres (БД `ts`) + аналитика.

extract (raw wide + config) → dedup/clean → long
→ 5 аналитических тасок параллельно:
скользящие средние, разложение, ADF, ACF, прогноз (автоселектор SES/Holt/HW).

Схема БД `ts` — Alembic (baseline в migrations/alembic/versions); применяется:
- вручную: `uv run airflow dags trigger ts_migrations` (BashOperator);
- автоматически: таской `ensure_schema` ETL-дага (in-process, no-op при актуальной схеме).
Подключение `ts_etl_conn_id` — из env `AIRFLOW_CONN_TS_ETL_CONN_ID` в compose.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Hashable
import math
from typing import TypedDict, cast

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable, dag, task
from sqlalchemy import Table, select

from dags.ts_etl.analytics import (
    SEASONAL_BY_FREQ,
    ForecastConfig,
    acf_series,
    decompose_series,
    forecast_series,
    rolling_means,
    select_model,
    stationarity_adf,
    wide_to_long,
)
from dags.ts_etl.client import RosstatClient
from dags.ts_etl.db import (
    acf_values,
    decomposition,
    forecasts,
    raw_datasets,
    replace_rows,
    series_config,
    series_long,
    stationarity,
    upsert_raw_dataset,
    upsert_series_config,
)
from dags.ts_etl.db import (
    rolling_means as t_rolling_means,
)

logger = logging.getLogger(__name__)

CONN_ID = "ts_etl_conn_id"
ROLLING_WINDOWS = (3, 6, 12)


class ExtractMeta(TypedDict):
    """Метаданные датасета, проходящие между тасками DAG."""

    ds_id: str
    freq: str | None
    title: str | None


def _engine():
    return PostgresHook(CONN_ID).get_sqlalchemy_engine()


@task(task_id="extract_dataset")
def extract_dataset(ds_id: str) -> ExtractMeta:
    """1) GET /api/dataset/{ds_id}; 2) upsert raw_datasets + series_config."""
    client = RosstatClient(api_key=Variable.get("rosstat_api_key", default=None))
    try:
        ds = client.dataset(ds_id)
    except Exception:
        logger.exception("Не удалось получить датасет «%s» из roschart.ru", ds_id)
        raise
    n_points = sum(sum(v is not None for v in s["values"]) for s in ds["series"])  # pyright: ignore[reportGeneralTypeIssues]
    with _engine().begin() as con:
        upsert_raw_dataset(con, ds)
        upsert_series_config(
            con,
            series_id=ds_id,
            title=str(ds.get("title", "Empty")),
            unit=ds.get("unit"),  # pyright: ignore[reportArgumentType]
            freq=ds.get("freq"),  # pyright: ignore[reportArgumentType]
            source_url=ds.get("source_url"),  # pyright: ignore[reportArgumentType]
            n_points=n_points,
        )
    logger.info(
        "Датасет %s: series=%s periods=%s", ds_id, ds["n_series"], ds["n_periods"]
    )
    return {
        "ds_id": ds_id,
        "freq": str(ds.get("freq")),
        "title": str(ds.get("title", "Empty")),
    }


@task(task_id="dedup_clean_to_long")
def dedup_clean_to_long(meta: ExtractMeta) -> int:
    """Свежий payload из raw_datasets → wide_to_long (dedup + NaN) → series_long."""
    ds_id = meta["ds_id"]
    with _engine().connect() as con:
        raw = cast(
            "dict[str, object]",
            con.execute(
                select(raw_datasets.c.payload).where(raw_datasets.c.ds_id == ds_id)
            ).scalar_one(),
        )
    df = wide_to_long(raw)
    rows: list[dict[str, object]] = [
        {
            "ds_id": rec["ds_id"],
            "series_label": rec["series_label"],
            "period": rec["period"],
            "period_order": rec["period_order"],
            "value": rec["value"],
        }
        for rec in df.assign(ds_id=ds_id)[
            ["ds_id", "series_label", "period", "period_order", "value"]
        ].to_dict("records")
    ]
    with _engine().begin() as con:
        _ = replace_rows(con, series_long, ds_id, rows)
    logger.info("series_long: %s строк (ds_id=%s)", len(rows), ds_id)
    return len(rows)


def _series_frames(ds_id: str) -> pd.DataFrame:
    """series_long по ds_id -> [series_label, period, period_order, value]."""
    with _engine().connect() as con:
        rows = con.execute(
            select(
                series_long.c.series_label,
                series_long.c.period,
                series_long.c.period_order,
                series_long.c.value,
            )
            .where(series_long.c.ds_id == ds_id)
            .order_by(series_long.c.series_label, series_long.c.period_order)
        ).all()
    return pd.DataFrame(
        rows, columns=["series_label", "period", "period_order", "value"]
    )


def _frames_by_series(df: pd.DataFrame) -> list[tuple[str, pd.DataFrame]]:
    """Группы по series_label; ряды короче 2 точек пропускаются с warning."""
    out: list[tuple[str, pd.DataFrame]] = []
    for label, g in df.groupby("series_label"):
        if len(g) < 2:
            logger.warning("Ряд «%s» короче 2 точек — пропускаем", label)
            continue
        out.append((str(label), g.sort_values("period_order")))
    return out


def _per_series(
    meta: ExtractMeta, table: Table, build: Callable[..., list[dict[str, object]]]
) -> int:
    """Читает series_long, применяет build(ds_id, label, g) -> list[dict] к каждому ряду,
    переписывает таблицу по ds_id (DELETE + INSERT в одной транзакции)."""
    ds_id = meta["ds_id"]
    rows: list[dict[str, object]] = []
    for label, g in _frames_by_series(_series_frames(ds_id)):
        rows.extend(build(ds_id, label, g))
    with _engine().begin() as con:
        _ = replace_rows(con, table, ds_id, rows)
    logger.info("%s: %s строк (ds_id=%s)", table.name, len(rows), ds_id)
    return len(rows)


@task(task_id="compute_rolling")
def compute_rolling(meta: ExtractMeta) -> int:
    def build(ds_id: str, label: str, g: pd.DataFrame) -> list[dict[str, object]]:
        rm = rolling_means(g, windows=ROLLING_WINDOWS)
        return [
            {
                "ds_id": ds_id,
                "series_label": label,
                "period_order": int(cast("float", rec["period_order"])),
                "window": int(cast("float", rec["window"])),
                "value": float(cast("float", rec["value"])),
            }
            for rec in rm.to_dict("records")
        ]

    return _per_series(meta, t_rolling_means, build)


@task(task_id="decompose_series")
def decompose_series_task(meta: ExtractMeta) -> int:
    freq = meta["freq"]
    if not isinstance(freq, str):
        raise TypeError("freq in ExtractMeta is none")
    sp = SEASONAL_BY_FREQ.get(freq)

    def build(ds_id: str, label: str, g: pd.DataFrame) -> list[dict[str, object]]:
        values = g.set_index("period_order")["value"]
        comps = decompose_series(values, seasonal_period=sp)
        out: list[dict[str, object]] = []
        for comp, s in comps.items():
            items = cast("dict[Hashable, float]", s.to_dict())
            for order, v in items.items():
                if pd.notna(v):
                    out.append(
                        {
                            "ds_id": ds_id,
                            "series_label": label,
                            "period_order": int(cast("int", order)),
                            "component": comp,
                            "value": float(cast("float", v)),
                        }
                    )
        return out

    return _per_series(meta, decomposition, build)


@task(task_id="compute_stationarity")
def compute_stationarity(meta: ExtractMeta) -> int:
    def build(ds_id: str, label: str, g: pd.DataFrame) -> list[dict[str, object]]:
        r = stationarity_adf(g.set_index("period_order")["value"])
        row: dict[str, object] = {"ds_id": ds_id, "series_label": label, **r}
        return [row]

    return _per_series(meta, stationarity, build)


@task(task_id="compute_acf")
def compute_acf(meta: ExtractMeta) -> int:
    def build(ds_id: str, label: str, g: pd.DataFrame) -> list[dict[str, object]]:
        df = acf_series(g.set_index("period_order")["value"])
        return [
            {
                "ds_id": ds_id,
                "series_label": label,
                "lag": int(cast("float", rec["lag"])),
                "acf": float(cast("float", rec["acf"])),
                "ci_lower": float(cast("float", rec["ci_lower"])),
                "ci_upper": float(cast("float", rec["ci_upper"])),
            }
            for rec in df.to_dict("records")
        ]

    return _per_series(meta, acf_values, build)


def _clean_for_json(obj: object) -> object:
    """Рекурсивно заменяет NaN/inf на None — Postgres JSON их не принимает."""
    if isinstance(obj, dict):
        return {k: _clean_for_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_clean_for_json(v) for v in obj]
    if isinstance(obj, float) and not math.isfinite(obj):
        return None
    return obj


@task(task_id="forecast_series")
def forecast_series_task(
    meta: ExtractMeta, context: dict[str, object] | None = None
) -> int:
    """Прогноз по каждому ряду. horizon: run_conf > series_config > 12.
    model: series_config.model; 'auto' → analytics.select_model."""
    ds_id = meta["ds_id"]
    run_conf = cast("dict[str, int]", (context or {}).get("run_conf") or {})
    freq = meta["freq"]
    if not isinstance(freq, str):
        raise TypeError("freq in ExtractMeta is none")
    sp = SEASONAL_BY_FREQ.get(freq)
    with _engine().connect() as con:
        cfg_row = (
            con.execute(select(series_config).where(series_config.c.series_id == ds_id))
            .mappings()
            .first()
        )
    rows: list[dict[str, object]] = []
    for label, g in _frames_by_series(_series_frames(ds_id)):
        values = g.set_index("period_order")["value"]
        model_used = (
            cfg_row["model"]
            if cfg_row and cfg_row["model"] != "auto"
            else select_model(values, sp)
        )
        cfg: ForecastConfig = {
            "model": model_used,
            "trend": cfg_row["trend"] if cfg_row else None,
            "seasonal": cfg_row["seasonal"] if cfg_row else None,
            "alpha": (
                float(cast("float", cfg_row["alpha"]))
                if cfg_row and cfg_row["alpha"] is not None
                else None
            ),
            "seasonal_period": sp,
        }
        horizon = int(
            run_conf.get("horizon") or (cfg_row["horizon"] if cfg_row else None) or 12
        )
        fc, params = forecast_series(values, cfg, horizon)
        for rec in fc.to_dict("records"):
            rows.append(
                {
                    "ds_id": ds_id,
                    "series_label": label,
                    "model": model_used,
                    "model_used": model_used,
                    "horizon": horizon,
                    "step": int(cast("float", rec["step"])),
                    "value": float(cast("float", rec["value"])),
                    "params": _clean_for_json(params),
                }
            )
        logger.info("%s: model=%s horizon=%s", label, model_used, horizon)
    with _engine().begin() as con:
        _ = replace_rows(con, forecasts, ds_id, rows)
    logger.info("forecasts: %s строк (ds_id=%s)", len(rows), ds_id)
    return len(rows)


@dag(
    dag_id="rosstat_ts_etl",
    schedule=None,
    start_date=pd.Timestamp("2026-01-01").to_pydatetime(),
    catchup=False,
    tags=["lab", "rosstat"],
    default_args={"retries": 2},
)
def rosstat_ts_etl(
    ds_id: str = "inv-if-1995-2025-investicii-v-osnovnoy-kapital-v-rossiyskoy",
) -> None:
    meta = extract_dataset(ds_id=ds_id)
    meta = cast(ExtractMeta, cast(object, meta))
    t_dedup = dedup_clean_to_long(meta)
    t_rolling = compute_rolling(meta)
    t_decompose = decompose_series_task(meta)
    t_stationarity = compute_stationarity(meta)
    t_acf = compute_acf(meta)
    t_forecast = forecast_series_task(meta)
    _ = t_dedup >> [t_rolling, t_decompose, t_stationarity, t_acf, t_forecast]


rosstat_ts_etl_dag = rosstat_ts_etl()
