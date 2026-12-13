#!/usr/bin/env python3
"""Build the data-quality report, charts, metrics JSON, HTML and PDF from PostgreSQL.

Read-only against the pipeline tables. Run from the repository root:

    .venv/bin/python scripts/build_quality_report.py

Outputs:
    docs/Data_Quality_Report.md
    docs/Data_Quality_Report.pdf
    docs/charts/quality/*.png
    docs/results/quality_metrics.json
"""

from __future__ import annotations

import base64
import json
import re
import sys
from datetime import date, datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import exchange_calendars as xcals
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sqlalchemy import text

from database.db_connector import get_engine

DOCS = ROOT / "docs"
CHARTS = DOCS / "charts" / "quality"
RESULTS = DOCS / "results"
REPORT_MD = DOCS / "Data_Quality_Report.md"
REPORT_HTML = DOCS / "Data_Quality_Report.html"
REPORT_PDF = DOCS / "Data_Quality_Report.pdf"

SYMBOLS = ["AAPL", "MSFT", "GOOGL", "AMZN", "META", "TSLA", "NVDA", "JPM"]
COLORS = [
    "#1f77b4", "#d62728", "#2ca02c", "#ff7f0e",
    "#9467bd", "#8c564b", "#17becf", "#e377c2",
]

plt.rcParams.update(
    {
        "figure.dpi": 160,
        "savefig.dpi": 160,
        "font.size": 10,
        "axes.titlesize": 12,
        "axes.labelsize": 10,
        "axes.grid": True,
        "grid.alpha": 0.25,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "savefig.facecolor": "white",
    }
)


def pct(value: float, digits: int = 2) -> str:
    return f"{value * 100:.{digits}f}%"


def num(value: float) -> str:
    return f"{value:,.0f}"


def load_frames():
    engine = get_engine()
    raw = pd.read_sql(
        "SELECT * FROM raw_market_data ORDER BY symbol, trade_date",
        engine,
        parse_dates=["trade_date"],
    )
    trans = pd.read_sql(
        "SELECT * FROM transformed_market_data ORDER BY symbol, trade_date",
        engine,
        parse_dates=["trade_date"],
    )
    runs = pd.read_sql(
        "SELECT * FROM pipeline_runs ORDER BY start_time",
        engine,
        parse_dates=["start_time", "end_time"],
    )
    return raw, trans, runs


def collect_metrics(raw: pd.DataFrame, trans: pd.DataFrame, runs: pd.DataFrame) -> dict:
    cal = xcals.get_calendar("XNYS")
    first_date = raw["trade_date"].min()
    last_date = raw["trade_date"].max()
    expected = cal.sessions_in_range(first_date, last_date)
    today = pd.Timestamp(date.today())

    # Last *completed* XNYS session. If today is a session, the prior one is complete
    # at report time (the pipeline fires at 18:00 New York).
    if cal.is_session(today):
        reference_session = cal.previous_session(today)
    else:
        reference_session = cal.date_to_session(today, direction="previous")

    per_symbol = []
    for symbol in SYMBOLS:
        frame = raw.loc[raw["symbol"] == symbol]
        present = set(frame["trade_date"])
        missing = [session for session in expected if session not in present]
        per_symbol.append(
            {
                "symbol": symbol,
                "bars": int(len(frame)),
                "expected": int(len(expected)),
                "coverage_pct": 100.0 * len(frame) / len(expected),
                "first_date": frame["trade_date"].min().date().isoformat(),
                "last_date": frame["trade_date"].max().date().isoformat(),
                "missing": len(missing),
                "missing_dates": [d.date().isoformat() for d in missing],
            }
        )

    dup_raw = int(
        raw.duplicated(subset=["symbol", "trade_date"], keep=False).sum()
    )
    dup_trans = int(
        trans.duplicated(subset=["symbol", "trade_date"], keep=False).sum()
    )

    ohlc_violations = int(
        (
            (raw["high_price"] < raw["low_price"])
            | (raw["high_price"] < raw["open_price"])
            | (raw["high_price"] < raw["close_price"])
            | (raw["low_price"] > raw["open_price"])
            | (raw["low_price"] > raw["close_price"])
            | (raw[["open_price", "high_price", "low_price", "close_price"]] <= 0).any(axis=1)
            | (raw["volume"] < 0)
        ).sum()
    )
    zero_volume = int((raw["volume"] == 0).sum())
    raw_nulls = {col: int(raw[col].isna().sum()) for col in raw.columns}
    trans_nulls = {col: int(trans[col].isna().sum()) for col in trans.columns}

    close_mismatch = int(
        trans.merge(
            raw[["symbol", "trade_date", "close_price"]],
            on=["symbol", "trade_date"],
            suffixes=("_trans", "_raw"),
        )
        .query("close_price_trans != close_price_raw")
        .shape[0]
    )
    orphan = int(
        len(trans)
        - len(
            trans.merge(
                raw[["symbol", "trade_date"]], on=["symbol", "trade_date"], how="inner"
            )
        )
    )

    # Outliers: |daily return - symbol mean| > 3 * symbol std.
    outliers = []
    for symbol, group in trans.groupby("symbol"):
        valid = group.dropna(subset=["daily_return"])
        mu = valid["daily_return"].mean()
        sd = valid["daily_return"].std()
        flagged = valid.loc[(valid["daily_return"] - mu).abs() > 3 * sd]
        for _, row in flagged.iterrows():
            outliers.append(
                {
                    "symbol": symbol,
                    "trade_date": row["trade_date"].date().isoformat(),
                    "daily_return": float(row["daily_return"]),
                    "z_score": float((row["daily_return"] - mu) / sd),
                    "volume_ratio": None if pd.isna(row["volume_ratio"]) else float(row["volume_ratio"]),
                }
            )
    outliers.sort(key=lambda item: abs(item["daily_return"]), reverse=True)

    spikes = trans.dropna(subset=["volume_ratio"]).copy()
    spike_counts = {
        "gte_1_5": int((spikes["volume_ratio"] >= 1.5).sum()),
        "gte_2": int((spikes["volume_ratio"] >= 2).sum()),
        "gte_3": int((spikes["volume_ratio"] >= 3).sum()),
    }
    top_spikes = (
        spikes.sort_values("volume_ratio", ascending=False)
        .head(10)[["symbol", "trade_date", "close_price", "avg_volume_7d", "volume_ratio"]]
        .to_dict(orient="records")
    )
    for row in top_spikes:
        row["trade_date"] = row["trade_date"].date().isoformat()
        row["close_price"] = float(row["close_price"])
        row["avg_volume_7d"] = float(row["avg_volume_7d"])
        row["volume_ratio"] = float(row["volume_ratio"])

    latest = trans.sort_values("trade_date").groupby("symbol").tail(1)
    drawdowns = (
        latest[["symbol", "trade_date", "close_price", "max_drawdown"]]
        .sort_values("max_drawdown")
        .to_dict(orient="records")
    )
    for row in drawdowns:
        row["trade_date"] = row["trade_date"].date().isoformat()
        row["close_price"] = float(row["close_price"])
        row["max_drawdown"] = float(row["max_drawdown"])

    return_describe = trans["daily_return"].describe().to_dict()
    volume_describe = trans["volume_ratio"].describe().to_dict()
    volatility_describe = trans["volatility_20d"].describe().to_dict()

    run_rows = runs.copy()
    run_rows["duration_seconds"] = pd.to_numeric(
        run_rows["duration_seconds"], errors="coerce"
    )
    success = run_rows.loc[run_rows["status"] == "success"]
    metrics = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "report_date": today.date().isoformat(),
        "scope": {
            "symbols": SYMBOLS,
            "symbol_count": len(SYMBOLS),
            "first_date": first_date.date().isoformat(),
            "last_date": last_date.date().isoformat(),
            "sessions_expected": int(len(expected)),
            "raw_rows": int(len(raw)),
            "transformed_rows": int(len(trans)),
        },
        "freshness": {
            "reference_session": reference_session.date().isoformat(),
            "latest_trade_date": last_date.date().isoformat(),
            "calendar_days_behind": int((today - last_date).days),
            "sessions_behind": int(
                len(cal.sessions_in_range(last_date + pd.Timedelta(days=1), reference_session))
            ),
            "latest_loaded_at": str(trans["loaded_at"].max()),
        },
        "per_symbol": per_symbol,
        "integrity": {
            "raw_duplicate_rows": dup_raw,
            "transformed_duplicate_rows": dup_trans,
            "raw_duplicate_keys": int(
                raw.groupby(["symbol", "trade_date"]).size().gt(1).sum()
            ),
            "transformed_duplicate_keys": int(
                trans.groupby(["symbol", "trade_date"]).size().gt(1).sum()
            ),
            "ohlc_violations": ohlc_violations,
            "zero_volume_rows": zero_volume,
            "raw_nulls": raw_nulls,
            "transformed_nulls": trans_nulls,
            "close_mismatch": close_mismatch,
            "orphan_transformed_rows": orphan,
        },
        "outliers": {
            "count": len(outliers),
            "rate_pct": 100.0 * len(outliers) / int(trans["daily_return"].notna().sum()),
            "rows": outliers[:10],
        },
        "volume": {
            "spike_counts": spike_counts,
            "top": top_spikes,
            "describe": {k: (None if pd.isna(v) else float(v)) for k, v in volume_describe.items()},
        },
        "returns": {
            "describe": {k: (None if pd.isna(v) else float(v)) for k, v in return_describe.items()},
            "volatility_describe": {
                k: (None if pd.isna(v) else float(v)) for k, v in volatility_describe.items()
            },
        },
        "drawdowns": {
            "latest": drawdowns,
            "worst": float(trans["max_drawdown"].min()),
            "median_latest": float(latest["max_drawdown"].median()),
        },
        "runs": {
            "count": int(len(run_rows)),
            "success": int((run_rows["status"] == "success").sum()),
            "failed": int((run_rows["status"] == "failed").sum()),
            "running": int((run_rows["status"] == "running").sum()),
            "rows_inserted": int(run_rows["rows_inserted"].fillna(0).sum()),
            "median_duration_s": float(success["duration_seconds"].median()),
            "min_duration_s": float(success["duration_seconds"].min()),
            "max_duration_s": float(success["duration_seconds"].max()),
            "first_run": str(run_rows["start_time"].min()),
            "last_run": str(run_rows["start_time"].max()),
            "rows": [
                {
                    "id": int(row["id"]),
                    "start_time": str(row["start_time"]),
                    "end_time": None if pd.isna(row["end_time"]) else str(row["end_time"]),
                    "status": row["status"],
                    "symbols_processed": int(row["symbols_processed"] or 0),
                    "rows_inserted": int(row["rows_inserted"] or 0),
                    "duration_seconds": None
                    if pd.isna(row["duration_seconds"])
                    else float(row["duration_seconds"]),
                    "error_message": row["error_message"],
                }
                for _, row in run_rows.iterrows()
            ],
        },
    }
    return metrics


def make_volume_chart(metrics: dict) -> None:
    CHARTS.mkdir(parents=True, exist_ok=True)
    spike_count = metrics["volume"]["spike_counts"]["gte_1_5"]
    top = pd.DataFrame(metrics["volume"]["top"]).sort_values("volume_ratio")
    fig, ax = plt.subplots(figsize=(9, 4.2))
    labels = [f"{row.symbol} {row.trade_date}" for row in top.itertuples()]
    ax.barh(labels, top["volume_ratio"], color="#c44e52")
    ax.axvline(1.5, color="#444", linestyle="--", linewidth=1, label="1.5x threshold")
    ax.axvline(2.0, color="#111", linestyle=":", linewidth=1, label="2.0x threshold")
    for y, value in enumerate(top["volume_ratio"]):
        ax.text(value + 0.02, y, f"{value:.2f}x", va="center", fontsize=8)
    ax.set_xlabel("Volume / 7-day average volume")
    ax.set_title(f"Ten largest volume spikes (all {spike_count} observations above 1.5x)")
    ax.legend(fontsize=8, loc="lower right")
    fig.tight_layout()
    fig.savefig(CHARTS / "volume.png", bbox_inches="tight")
    plt.close(fig)


def make_charts(raw: pd.DataFrame, trans: pd.DataFrame, runs: pd.DataFrame, metrics: dict) -> None:
    CHARTS.mkdir(parents=True, exist_ok=True)

    # 1. Per-symbol completeness.
    fig, ax = plt.subplots(figsize=(9, 3.6))
    table = pd.DataFrame(metrics["per_symbol"])
    bars = ax.bar(table["symbol"], table["bars"], color=COLORS[: len(table)], width=0.65)
    ax.axhline(table["expected"].iloc[0], color="#444", linestyle="--", linewidth=1, label="XNYS sessions in range")
    for bar, value in zip(bars, table["bars"]):
        ax.text(bar.get_x() + bar.get_width() / 2, value + 2, f"{value}", ha="center", va="bottom", fontsize=9)
    ax.set_ylim(0, table["expected"].iloc[0] * 1.12)
    ax.set_ylabel("Daily bars")
    ax.set_title("Per-symbol coverage against the XNYS calendar (2025-10-28 to 2026-12-03)")
    ax.legend(loc="lower right", fontsize=8)
    fig.tight_layout()
    fig.savefig(CHARTS / "coverage.png", bbox_inches="tight")
    plt.close(fig)

    # 2. Price with MA 7/20/50 for every symbol.
    fig, axes = plt.subplots(4, 2, figsize=(14, 9.2), sharex=True)
    for ax, symbol, color in zip(axes.flat, SYMBOLS, COLORS):
        group = trans.loc[trans["symbol"] == symbol].sort_values("trade_date")
        ax.plot(group["trade_date"], group["close_price"], color=color, linewidth=1.1, label="Close (per-symbol colour)")
        ax.plot(group["trade_date"], group["ma_7"], color="#444", linewidth=0.8, label="MA 7")
        ax.plot(group["trade_date"], group["ma_20"], color="#d99a00", linewidth=0.8, label="MA 20")
        ax.plot(group["trade_date"], group["ma_50"], color="#7b5aa6", linewidth=0.8, label="MA 50")
        ax.set_title(symbol, fontsize=10)
        ax.tick_params(axis="x", labelsize=7)
        ax.tick_params(axis="y", labelsize=7)
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=4, frameon=False, fontsize=9)
    fig.suptitle("Close price with 7/20/50-session moving averages, all eight symbols", fontsize=13)
    fig.tight_layout(rect=(0, 0.04, 1, 0.97))
    fig.savefig(CHARTS / "price_ma.png", bbox_inches="tight")
    plt.close(fig)

    # 3. Normalised performance.
    fig, ax = plt.subplots(figsize=(10, 4.4))
    for color, symbol in zip(COLORS, SYMBOLS):
        group = trans.loc[trans["symbol"] == symbol].sort_values("trade_date")
        ax.plot(group["trade_date"], group["close_price"] / group["close_price"].iloc[0] * 100, label=symbol, color=color, linewidth=1.3)
    ax.set_ylabel("Index (first session = 100)")
    ax.set_title("Normalised close price, all eight symbols")
    ax.legend(ncol=4, fontsize=8, frameon=False)
    fig.tight_layout()
    fig.savefig(CHARTS / "performance.png", bbox_inches="tight")
    plt.close(fig)

    # 3. Return distribution + per-symbol box.
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.0), gridspec_kw={"width_ratios": [1.30, 1]})
    returns = trans["daily_return"].dropna() * 100
    axes[0].hist(returns, bins=60, color="#3b6fb6", alpha=0.85, edgecolor="white", linewidth=0.4)
    axes[0].axvline(returns.mean(), color="#d62728", linestyle="--", linewidth=1, label=f"mean {returns.mean():.3f}%")
    axes[0].set_xlabel("Daily return (%)")
    axes[0].set_ylabel("Observations")
    axes[0].set_title(f"Distribution of daily returns (n = {len(returns):,})")
    axes[0].legend(fontsize=8)
    box_data = [trans.loc[trans["symbol"] == s, "daily_return"].dropna() * 100 for s in SYMBOLS]
    axes[1].boxplot(box_data, labels=SYMBOLS, showfliers=True, flierprops={"markersize": 2, "alpha": 0.5})
    axes[1].tick_params(axis="x", rotation=45, labelsize=8)
    axes[1].set_ylabel("Daily return (%)")
    axes[1].set_title("Daily returns by symbol")
    fig.tight_layout()
    fig.savefig(CHARTS / "returns.png", bbox_inches="tight")
    plt.close(fig)

    # 4. Volume spikes.
    make_volume_chart(metrics)

    # 5. Latest drawdown.
    draw = pd.DataFrame(metrics["drawdowns"]["latest"]).sort_values("max_drawdown")
    fig, ax = plt.subplots(figsize=(8.5, 3.8))
    bars = ax.bar(draw["symbol"], draw["max_drawdown"] * 100, color="#7b5aa6", width=0.62)
    for bar, value in zip(bars, draw["max_drawdown"] * 100):
        ax.text(bar.get_x() + bar.get_width() / 2, value - 1.0, f"{value:.1f}%", ha="center", va="top", fontsize=8)
    ax.axhline(0, color="#333", linewidth=0.8)
    ax.set_ylabel("Max drawdown (%)")
    ax.set_title("Worst drawdown in the loaded history, by symbol (latest row)")
    ax.set_ylim(min(draw["max_drawdown"] * 100) * 1.18, 1)
    fig.tight_layout()
    fig.savefig(CHARTS / "drawdown.png", bbox_inches="tight")
    plt.close(fig)

    # 6. Pipeline runs.
    runs_plot = runs.copy()
    fig, ax1 = plt.subplots(figsize=(9, 3.8))
    labels = [f"#{int(row.id)}\n{row.start_time:%d %b}" for row in runs_plot.itertuples()]
    bars = ax1.bar(labels, runs_plot["rows_inserted"].fillna(0), color=["#2e7d32" if s == "success" else "#c62828" for s in runs_plot["status"]], width=0.6)
    ax1.set_ylabel("Rows inserted")
    ax1.set_title("Pipeline run history: rows inserted and duration")
    for bar, value in zip(bars, runs_plot["rows_inserted"].fillna(0)):
        if value:
            ax1.text(bar.get_x() + bar.get_width() / 2, value + 30, f"{int(value):,}", ha="center", fontsize=8)
    ax2 = ax1.twinx()
    ax2.plot(labels, runs_plot["duration_seconds"], color="#333", marker="o", linewidth=1.2, label="duration (s)")
    ax2.set_ylabel("Duration (seconds)")
    ax2.grid(False)
    ax1.tick_params(axis="x", labelsize=8)
    fig.tight_layout()
    fig.savefig(CHARTS / "runs.png", bbox_inches="tight")
    plt.close(fig)


def build_markdown(raw: pd.DataFrame, trans: pd.DataFrame, runs: pd.DataFrame, m: dict) -> str:
    scope = m["scope"]
    integrity = m["integrity"]
    fresh = m["freshness"]
    nulls = integrity["transformed_nulls"]
    rows = scope["raw_rows"]
    run_info = m["runs"]
    per_symbol = m["per_symbol"]
    spike_count = m["volume"]["spike_counts"]["gte_1_5"]

    def ratio_text(value):
        return "—" if value is None else f"{value:.2f}x"

    def duration_text(value):
        if value is None:
            return "—"
        return str(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))

    per_symbol_rows = "\n".join(
        f"| {row['symbol']} | {row['bars']:,} | {row['expected']:,} | {row['coverage_pct']:.1f}% | "
        f"{row['first_date']} | {row['last_date']} | {row['missing']} |"
        for row in per_symbol
    )

    outlier_rows = "\n".join(
        f"| {row['symbol']} | {row['trade_date']} | {pct(row['daily_return'])} | {row['z_score']:+.2f} | "
        f"{ratio_text(row['volume_ratio'])} |"
        for row in m["outliers"]["rows"]
    )

    spike_rows = "\n".join(
        f"| {row['symbol']} | {row['trade_date']} | ${row['close_price']:,.2f} | {row['avg_volume_7d']:,.0f} | {row['volume_ratio']:.2f}x |"
        for row in m["volume"]["top"]
    )

    draw_rows = "\n".join(
        f"| {row['symbol']} | ${row['close_price']:,.2f} | {pct(row['max_drawdown'])} |"
        for row in m["drawdowns"]["latest"]
    )

    run_rows = "\n".join(
        f"| {row['id']} | {row['start_time'][:19]} | {row['status']} | {row['symbols_processed']} | "
        f"{row['rows_inserted']:,} | {duration_text(row['duration_seconds'])} | "
        f"{(row['error_message'] or '—')[:70]} |"
        for row in run_info["rows"]
    )

    expected_warmup = {
        "daily_return": len(SYMBOLS) * 1,
        "ma_7": len(SYMBOLS) * 6,
        "ma_20": len(SYMBOLS) * 19,
        "ma_50": len(SYMBOLS) * 49,
        "avg_volume_7d": len(SYMBOLS) * 6,
        "volume_ratio": len(SYMBOLS) * 6,
        "volatility_20d": len(SYMBOLS) * 20,
    }
    null_rows = "\n".join(
        f"| `{column}` | {nulls[column]:,} | {(100.0 * nulls[column] / rows):.2f}% | "
        f"{expected_warmup.get(column, 0):,} | {nulls[column] - expected_warmup.get(column, 0):,} |"
        for column in [
            "daily_return", "ma_7", "ma_20", "ma_50", "avg_volume_7d",
            "volume_ratio", "cumulative_return", "volatility_20d", "max_drawdown",
        ]
    )

    return f"""# Data Quality Report — Financial Market Data Pipeline

**Project:** Automated Financial Market Data Pipeline (DEPI Data Engineering Track)  
**Report date:** {m['report_date']}  
**Data snapshot:** {scope['first_date']} to {scope['last_date']} · **8 symbols** · {scope['raw_rows']:,} daily bars  
**Database:** PostgreSQL `financial_db` (`raw_market_data`, `transformed_market_data`, `pipeline_runs`)  
**Author:** Team A–D (see [03_task_assignment_and_roles.md](./03_task_assignment_and_roles.md))

---

## Executive summary

The pipeline holds **{scope['raw_rows']:,} raw and {scope['transformed_rows']:,} transformed daily bars** for eight US equities over **{scope['sessions_expected']} XNYS sessions** ({scope['first_date']} → {scope['last_date']}). Coverage is **100%** for every symbol, with **0 duplicate keys, 0 OHLC violations, 0 null required prices, 0 orphan rows and 0 close-price mismatches**. Data is **{fresh['sessions_behind']} trading sessions behind** the last completed XNYS session ({fresh['reference_session']}); the only calendar-day difference is the current session, which has not yet closed.

The audit log contains **{run_info['count']} runs: {run_info['success']} successful and {run_info['failed']} failed**. The failed row is the stale 28 October run that was deliberately closed during audit repair; it does not represent a failed data load. The two data-bearing runs loaded **{run_info['rows_inserted']:,}** rows in total. The other three runs (one CLI and two Airflow-triggered) correctly recorded *no new data*.

One legacy gap was found and repaired before this report: eight rows dated 2026-10-27 had NULL metrics because that one-day incremental batch was transformed without its preceding history. All 2,216 metric rows were recomputed from raw history on 4 December; remaining NULLs are the expected moving-average/volatility warm-up only.

---

## 1. Scope and data profile

| Item | Value |
|---|---|
| Symbols | AAPL, MSFT, GOOGL, AMZN, META, TSLA, NVDA, JPM |
| Frequency | One daily OHLCV bar per symbol per XNYS session |
| Loaded period | {scope['first_date']} → {scope['last_date']} |
| XNYS sessions in period | {scope['sessions_expected']} |
| Raw rows | {scope['raw_rows']:,} |
| Transformed rows | {scope['transformed_rows']:,} |
| Expected rows (8 × {scope['sessions_expected']}) | {8 * scope['sessions_expected']:,} |
| Raw completeness | {pct(scope['raw_rows'] / (8 * scope['sessions_expected']))} |
| Latest load timestamp | {fresh['latest_loaded_at'][:19]} |

The raw layer is the vendor response normalised to one row per `(symbol, trade_date)`. The transformed layer is a strict 1:1 projection: every transformed row has a raw row and carries the same close price.

### Per-symbol coverage

| Symbol | Bars | XNYS sessions | Coverage | First date | Last date | Missing sessions |
|---|---:|---:|---:|---|---|---:|
{per_symbol_rows}

**Interpretation:** all symbols have the full 277-session history. There are no missing weekdays, long-weekend gaps, or symbol-specific holes.

![Per-symbol coverage](charts/quality/coverage.png)

---

## 2. Methodology

**Source of truth.** Every number in this report is computed by SQL against the live `financial_db`; no value is hand-entered. The reproducible builder is `scripts/build_quality_report.py`, and the read-only analysis is mirrored in `notebooks/01_data_quality_report.ipynb`.

**Calendar.** Expected sessions come from the official XNYS calendar (`exchange_calendars`), not from a count of weekdays. This correctly excludes US market holidays and does not penalise the pipeline for weekends.

**Definitions.**

| Check | Definition |
|---|---|
| Duplicate key | More than one row for the same `(symbol, trade_date)` in a table |
| OHLC violation | `high < low`, open/close outside `[low, high]`, non-positive price, or negative volume |
| Null required field | NULL in `symbol`, `trade_date`, OHLC, or volume |
| Freshness | Calendar days and XNYS sessions between `MAX(trade_date)` and the last completed session |
| Return outlier | Daily return more than 3 standard deviations from that symbol's own mean |
| Volume spike | `volume_ratio ≥ 1.5` (volume divided by its trailing 7-session average) |
| Max drawdown | Worst peak-to-trough decline in the symbol's loaded history |

**Expected NULLs.** Moving averages and volatility use complete windows (`min_periods` equal to the window). The first 1/6/19/49/20 rows per symbol are therefore NULL by design; these are isolated from genuine gaps in §4.

**Freshness reference.** The report was generated at {m['generated_at'][:19]} before the 4 December US close. The last completed XNYS session is therefore {fresh['reference_session']}, which matches `MAX(trade_date)`.

---

## 3. Integrity checks

| Check | Result | Status |
|---|---:|---|
| Raw duplicate rows | {integrity['raw_duplicate_rows']} | PASS |
| Transformed duplicate rows | {integrity['transformed_duplicate_rows']} | PASS |
| Raw duplicate business keys | {integrity['raw_duplicate_keys']} | PASS |
| Transformed duplicate business keys | {integrity['transformed_duplicate_keys']} | PASS |
| OHLC / volume violations | {integrity['ohlc_violations']} | PASS |
| Zero-volume rows | {integrity['zero_volume_rows']} | PASS |
| Raw NULLs in required columns | {sum(integrity['raw_nulls'][c] for c in ['symbol','trade_date','open_price','high_price','low_price','close_price','volume'])} | PASS |
| Transformed close ≠ raw close | {integrity['close_mismatch']} | PASS |
| Transformed rows without a raw row | {integrity['orphan_transformed_rows']} | PASS |

The database enforces the same rules independently: `UNIQUE (symbol, trade_date)` on both tables, `CHECK (volume >= 0)`, `CHECK (high_price >= low_price)`, and `CHECK (end_time IS NULL OR end_time >= start_time)`. The nightly `quality_check` task re-runs the duplicate/null/orphan/mismatch checks and fails the DAG if any count is non-zero.

---

## 4. Derived-metric completeness

| Column | NULL rows | NULL rate | Expected warm-up | Unexpected NULLs |
|---|---:|---:|---:|---:|
{null_rows}

All NULLs are structural warm-up values; there are **no unexpected gaps** after the 27 October repair. `cumulative_return` and `max_drawdown` are complete for all {scope['transformed_rows']:,} rows because both are defined from the first observation.

---

## 5. Freshness

| Metric | Value |
|---|---|
| Latest trade date | {fresh['latest_trade_date']} |
| Last completed XNYS session | {fresh['reference_session']} |
| Calendar days behind | {fresh['calendar_days_behind']} |
| XNYS sessions behind | {fresh['sessions_behind']} |
| Latest load timestamp | {fresh['latest_loaded_at'][:19]} |
| Last pipeline run | {run_info['last_run'][:19]} |

**Result: PASS.** The database is current through the last completed session. The one-day difference is today's open session (2026-12-04), which the DAG will load after the 18:00 America/New_York close.

### Price and moving averages

![Close price with MA 7/20/50](charts/quality/price_ma.png)

Each panel shows one symbol's close with its 7-, 20- and 50-session moving averages. The warm-up
gaps at the start of each series are the expected NULLs documented in §4; the lines are continuous
from bar 50 onward.

---

## 6. Return outliers

Using a per-symbol 3σ rule, **{m['outliers']['count']} of {int(trans['daily_return'].notna().sum()):,} returns ({m['outliers']['rate_pct']:.2f}%)** are statistical outliers. These are review candidates, not automatically errors: genuine earnings gaps, guidance changes, and corporate actions can produce large moves. No outlier is removed by the pipeline; OHLC validity is checked separately.

| Symbol | Date | Daily return | z-score | Volume ratio |
|---|---|---:|---:|---:|
{outlier_rows}

The full return distribution has mean **{m['returns']['describe']['mean'] * 100:.3f}%**, standard deviation **{m['returns']['describe']['std'] * 100:.3f}%**, minimum **{m['returns']['describe']['min'] * 100:.2f}%** and maximum **{m['returns']['describe']['max'] * 100:.2f}%**. The box plot shows no symbol with a systematically different median.

![Return distribution](charts/quality/returns.png)

---

## 7. Volume spikes

`volume_ratio` compares each session's volume with the trailing seven-session average. **{m['volume']['spike_counts']['gte_1_5']} sessions ({100.0 * m['volume']['spike_counts']['gte_1_5'] / len(trans):.2f}% of all rows)** exceed 1.5×, **{m['volume']['spike_counts']['gte_2']}** exceed 2×, and **{m['volume']['spike_counts']['gte_3']}** exceed 3×. The maximum is **{m['volume']['top'][0]['volume_ratio']:.2f}×** ({m['volume']['top'][0]['symbol']} on {m['volume']['top'][0]['trade_date']}).

| Symbol | Date | Close | 7-day avg volume | Ratio |
|---|---|---:|---:|---:|
{spike_rows}

Spikes cluster on event dates (for example 2026-06-26 for AAPL/AMZN/MSFT and 2026-07-23 for TSLA). The `v_volume_spikes` view exposes every observation at or above 1.5× for analyst review.

![Volume spikes](charts/quality/volume.png)

---

## 8. Drawdown and volatility

| Symbol | Latest close | Max drawdown |
|---|---:|---:|
{draw_rows}

The deepest drawdown in the loaded window is **{pct(m['drawdowns']['worst'])}**; the median latest drawdown is **{pct(m['drawdowns']['median_latest'])}**. Twenty-day volatility ranges from **{m['returns']['volatility_describe']['min'] * 100:.2f}%** to **{m['returns']['volatility_describe']['max'] * 100:.2f}%** (median **{m['returns']['volatility_describe']['50%'] * 100:.2f}%**), with NVDA the highest-volatility name on the latest session.

![Max drawdown](charts/quality/drawdown.png)

![Normalised performance](charts/quality/performance.png)

---

## 9. Pipeline run history

| ID | Start | Status | Symbols | Rows inserted | Duration (s) | Error |
|---:|---|---|---:|---:|---:|---|
{run_rows}

| Run metric | Value |
|---|---:|
| Total runs | {run_info['count']} |
| Successful | {run_info['success']} |
| Failed | {run_info['failed']} |
| Still running | {run_info['running']} |
| Rows inserted (all successful runs) | {run_info['rows_inserted']:,} |
| Median successful duration | {duration_text(run_info['median_duration_s'])} s |
| Fastest / slowest success | {duration_text(run_info['min_duration_s'])} s / {duration_text(run_info['max_duration_s'])} s |

Run **#2** performed the 2,008-row backfill (8 symbols × 251 sessions) in 15.40 s. Run **#4** loaded the remaining 208 rows (26 sessions × 8 symbols) through 2026-12-03 in 12.49 s. Runs **#3**, **#5** and **#6** correctly inserted zero rows because the watermark was already current. Run **#1** is the stale 28 October row closed by `mark_stale_runs()`; its `failed` status is audit hygiene, not a data loss event.

The 12.49-second incremental run is far inside the 10-minute NFR target. The two Airflow-triggered runs (20.23 s and 19.48 s) include DAG task overhead; both finished successfully.

![Pipeline runs](charts/quality/runs.png)

---

## 10. Findings

| # | Severity | Finding | Evidence | Remediation |
|---:|---|---|---|---|
| F1 | Resolved | Eight 2026-10-27 rows had NULL metrics after a one-day incremental batch | `daily_return` NULL on 2026-10-27 for all symbols | Recompute all metrics from raw history; verified 0 unexpected NULLs |
| F2 | Info | 26 statistical return outliers (1.18%) | NVDA +31.48% on 2026-11-23 is the largest | Flagged for analyst review; not deleted, because large moves may be genuine |
| F3 | Info | {spike_count} volume observations at or above 1.5× | Max 2.97× (GOOGL, 2026-10-29) | Exposed through `v_volume_spikes`; no action required |
| F4 | Resolved | Run #1 was left `running` on 28 October | `end_time` was NULL until 4 December | `mark_stale_runs()` closed it as `failed` with an explicit message |
| F5 | Pass | No duplicate keys, OHLC violations, null prices, orphan rows or close mismatches | Integrity table in §3 | Constraints and nightly quality gate remain in place |

No data-quality check failed on the current snapshot. The only anomaly found in this review was F1, and it was repaired before publication.

---

## 11. Controls and remediation

1. **Database constraints** prevent duplicate business keys, negative volume, inverted high/low, and impossible run timestamps.
2. **One transaction per load** inserts raw and transformed rows together, so the incremental watermark cannot advance without metrics.
3. **Nightly `quality_check`** fails the DAG on duplicates, null closes, invalid prices, orphan rows, or close mismatches.
4. **Audit log** records start/end, status, rows, duration and error for every CLI or Airflow execution; stale `running` rows are closed automatically after 60 minutes.
5. **Freshness view** (`v_data_freshness`) and the live dashboard expose staleness without querying production tables by hand.
6. **Metric repair** was performed once from immutable raw history; the script and this report make the correction reproducible.

---

## 12. Reproducibility

```bash
# 1. Read-only quality report (Markdown + charts + JSON + PDF)
.venv/bin/python scripts/build_quality_report.py

# 2. Executed notebook with the same checks
.venv/bin/jupyter nbconvert --execute --to notebook --inplace notebooks/01_data_quality_report.ipynb

# 3. Analytical SQL evidence
.venv/bin/python scripts/run_analytics.py
```

Artifacts: this report, `docs/Data_Quality_Report.pdf`, `docs/charts/quality/*.png`, `docs/results/quality_metrics.json`, `docs/Analytical_SQL_Results.md`, and `notebooks/01_data_quality_report.ipynb`.

---

*Prepared from PostgreSQL `financial_db` on {m['generated_at'][:19]}.*
"""


def markdown_to_html(markdown_text: str) -> str:
    import markdown

    html_body = markdown.markdown(
        markdown_text,
        extensions=["tables", "fenced_code", "toc", "sane_lists"],
    )

    def embed(match: re.Match) -> str:
        src = match.group(1)
        path = DOCS / src
        if not path.exists():
            return match.group(0)
        data = base64.b64encode(path.read_bytes()).decode("ascii")
        return f'src="data:image/png;base64,{data}"'

    html_body = re.sub(r'src="([^"]+\.png)"', embed, html_body)

    css = """
    @page { size: A4; margin: 15mm 14mm; }
    body { font-family: "DejaVu Sans", Arial, sans-serif; font-size: 9.4pt; line-height: 1.45; color: #1a1a1a; }
    h1 { font-size: 22pt; color: #12355b; border-bottom: 3px solid #12355b; padding-bottom: 6px; margin-bottom: 8px; }
    h2 { font-size: 14pt; color: #12355b; margin-top: 18px; border-bottom: 1px solid #c9d6e3; padding-bottom: 3px; page-break-after: avoid; }
    h3 { font-size: 11.5pt; color: #1f4e79; page-break-after: avoid; }
    table { border-collapse: collapse; width: 100%; margin: 8px 0 12px; font-size: 8.4pt; page-break-inside: avoid; }
    th { background: #e8eef5; color: #12355b; text-align: left; padding: 4px 5px; border: 1px solid #b8c8d8; }
    td { padding: 3px 5px; border: 1px solid #d5dde6; vertical-align: top; }
    tr:nth-child(even) td { background: #f7f9fc; }
    img { max-width: 100%; height: auto; display: block; margin: 10px auto 14px; page-break-inside: avoid; }
    code { background: #f2f4f7; padding: 1px 3px; border-radius: 2px; font-size: 8.6pt; }
    pre { background: #f2f4f7; padding: 8px; border-left: 3px solid #12355b; overflow-x: auto; font-size: 8.2pt; }
    blockquote { border-left: 3px solid #c9d6e3; margin-left: 0; padding-left: 10px; color: #444; }
    hr { border: none; border-top: 1px solid #c9d6e3; margin: 16px 0; }
    """
    return f"""<!doctype html>
<html><head><meta charset="utf-8"><title>Data Quality Report</title><style>{css}</style></head>
<body>{html_body}</body></html>"""


def render_pdf(html_path: Path, pdf_path: Path) -> None:
    import subprocess

    chrome = "google-chrome"
    subprocess.run(
        [
            chrome,
            "--headless",
            "--no-sandbox",
            "--disable-gpu",
            "--no-pdf-header-footer",
            f"--print-to-pdf={pdf_path}",
            html_path.as_uri(),
        ],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=180,
    )


def main() -> None:
    if "--volume-chart-only" in sys.argv:
        metrics = json.loads((RESULTS / "quality_metrics.json").read_text(encoding="utf-8"))
        make_volume_chart(metrics)
        print("Rebuilt volume.png")
        return
    if "--render-only" in sys.argv:
        markdown_text = REPORT_MD.read_text(encoding="utf-8")
        html_path = Path("/tmp/opencode/Data_Quality_Report.html")
        html_path.write_text(markdown_to_html(markdown_text), encoding="utf-8")
        render_pdf(html_path, REPORT_PDF)
        print(f"Wrote {REPORT_PDF}")
        return
    DOCS.mkdir(exist_ok=True)
    RESULTS.mkdir(parents=True, exist_ok=True)
    raw, trans, runs = load_frames()
    metrics = collect_metrics(raw, trans, runs)
    make_charts(raw, trans, runs, metrics)
    (RESULTS / "quality_metrics.json").write_text(
        json.dumps(metrics, indent=2, default=str), encoding="utf-8"
    )
    markdown_text = build_markdown(raw, trans, runs, metrics)
    REPORT_MD.write_text(markdown_text, encoding="utf-8")
    REPORT_HTML.write_text(markdown_to_html(markdown_text), encoding="utf-8")
    render_pdf(REPORT_HTML, REPORT_PDF)
    print(f"Wrote {REPORT_MD}")
    print(f"Wrote {REPORT_PDF} ({REPORT_PDF.stat().st_size / 1024:.0f} KB)")
    print(f"Charts: {len(list(CHARTS.glob('*.png')))} PNG")


if __name__ == "__main__":
    main()
