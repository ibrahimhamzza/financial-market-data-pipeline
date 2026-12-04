#!/usr/bin/env python3
"""Generate notebooks/01_data_quality_report.ipynb (executed separately)."""

from __future__ import annotations

from pathlib import Path

import nbformat as nbf

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "notebooks" / "01_data_quality_report.ipynb"

nb = nbf.v4.new_notebook()
cells = []


def md(text: str) -> None:
    cells.append(nbf.v4.new_markdown_cell(text.strip()))


def code(text: str) -> None:
    cells.append(nbf.v4.new_code_cell(text.strip()))


md(
    """
# 01 — Data Quality Report (read-only)

**Project:** Automated Financial Market Data Pipeline · **Database:** PostgreSQL `financial_db`  
**Snapshot:** 2025-10-28 → 2026-12-03 · 8 symbols · 2,216 daily bars

This notebook reproduces the evidence in [`docs/Data_Quality_Report.md`](../docs/Data_Quality_Report.md).
It opens the database in a **read-only transaction** and only runs `SELECT` statements. Nothing here
writes to the pipeline tables or changes the incremental watermark.
"""
)

code(
    """
import os
import sys
from pathlib import Path

# nbconvert starts the kernel in notebooks/; make the project root importable.
ROOT = Path.cwd()
if ROOT.name == "notebooks":
    ROOT = ROOT.parent
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))

import exchange_calendars as xcals
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sqlalchemy import text

from database.db_connector import get_engine

pd.set_option("display.max_columns", 40)
pd.set_option("display.width", 160)
plt.rcParams.update({"figure.dpi": 120, "axes.grid": True, "grid.alpha": 0.25,
                     "axes.spines.top": False, "axes.spines.right": False})

engine = get_engine()

def q(sql: str, params: dict | None = None) -> pd.DataFrame:
    \"\"\"Run one SELECT inside a read-only transaction.\"\"\"
    with engine.connect() as conn:
        conn.execute(text("SET TRANSACTION READ ONLY"))
        return pd.read_sql(text(sql), conn, params=params)

print("Connected read-only to financial_db")
"""
)

md("## 1. Scope and snapshot")
code(
    """
scope = q(\"\"\"
    SELECT COUNT(*) AS raw_rows,
           COUNT(DISTINCT symbol) AS symbols,
           MIN(trade_date) AS first_date,
           MAX(trade_date) AS last_date
    FROM raw_market_data
\"\"\")
display(scope)

transformed_rows = q("SELECT COUNT(*) AS n FROM transformed_market_data").iloc[0, 0]
print(f"Transformed rows: {transformed_rows:,}")
"""
)

md("## 2. Per-symbol coverage against the XNYS calendar")
code(
    """
raw = q("SELECT * FROM raw_market_data ORDER BY symbol, trade_date")
trans = q("SELECT * FROM transformed_market_data ORDER BY symbol, trade_date")
runs = q("SELECT * FROM pipeline_runs ORDER BY start_time")

raw["trade_date"] = pd.to_datetime(raw["trade_date"])
trans["trade_date"] = pd.to_datetime(trans["trade_date"])

cal = xcals.get_calendar("XNYS")
sessions = cal.sessions_in_range(raw["trade_date"].min(), raw["trade_date"].max())

coverage = (
    raw.groupby("symbol")
       .agg(bars=("trade_date", "size"), first=("trade_date", "min"), last=("trade_date", "max"))
       .reindex(sorted(raw["symbol"].unique()))
)
coverage["expected"] = len(sessions)
coverage["coverage_pct"] = (coverage["bars"] / coverage["expected"] * 100).round(1)
coverage["missing"] = coverage["expected"] - coverage["bars"]
print(f"XNYS sessions in range: {len(sessions)}")
display(coverage)
print("Total raw rows:", len(raw), "| Total transformed rows:", len(trans))
"""
)

md("## 3. Integrity checks")
code(
    """
def scalar(sql: str):
    return q(sql).iloc[0, 0]

checks = pd.DataFrame(
    [
        ("raw duplicate rows", scalar(\"\"\"
            SELECT COUNT(*) FROM (
                SELECT symbol, trade_date FROM raw_market_data
                GROUP BY 1,2 HAVING COUNT(*) > 1) d\"\"\")),
        ("transformed duplicate rows", scalar(\"\"\"
            SELECT COUNT(*) FROM (
                SELECT symbol, trade_date FROM transformed_market_data
                GROUP BY 1,2 HAVING COUNT(*) > 1) d\"\"\")),
        ("OHLC / volume violations", scalar(\"\"\"
            SELECT COUNT(*) FROM raw_market_data
            WHERE high_price < low_price OR high_price < open_price OR high_price < close_price
               OR low_price > open_price OR low_price > close_price
               OR open_price <= 0 OR high_price <= 0 OR low_price <= 0 OR close_price <= 0
               OR volume < 0\"\"\")),
        ("null required prices", scalar(\"\"\"
            SELECT COUNT(*) FROM raw_market_data
            WHERE symbol IS NULL OR trade_date IS NULL OR open_price IS NULL
               OR high_price IS NULL OR low_price IS NULL OR close_price IS NULL OR volume IS NULL\"\"\")),
        ("transformed rows without raw row", scalar(\"\"\"
            SELECT COUNT(*) FROM transformed_market_data t
            LEFT JOIN raw_market_data r USING (symbol, trade_date)
            WHERE r.id IS NULL\"\"\")),
        ("close mismatch raw vs transformed", scalar(\"\"\"
            SELECT COUNT(*) FROM transformed_market_data t
            JOIN raw_market_data r USING (symbol, trade_date)
            WHERE t.close_price <> r.close_price\"\"\")),
    ],
    columns=["check", "value"],
)
checks["status"] = np.where(checks["value"] == 0, "PASS", "FAIL")
display(checks)
"""
)

md("## 4. Derived-metric completeness (warm-up vs unexpected NULLs)")
code(
    """
metric_cols = ["daily_return", "ma_7", "ma_20", "ma_50", "avg_volume_7d",
               "volume_ratio", "cumulative_return", "volatility_20d", "max_drawdown"]
expected_warmup = {"daily_return": 1, "ma_7": 6, "ma_20": 19, "ma_50": 49,
                   "avg_volume_7d": 6, "volume_ratio": 6, "volatility_20d": 20}

nulls = trans[metric_cols].isna().sum().rename("null_rows").to_frame()
nulls["null_pct"] = (nulls["null_rows"] / len(trans) * 100).round(2)
nulls["expected_warmup"] = [expected_warmup.get(c, 0) * trans["symbol"].nunique() for c in nulls.index]
nulls["unexpected"] = nulls["null_rows"] - nulls["expected_warmup"]
display(nulls)
"""
)

md("## 5. Freshness versus the last completed XNYS session")
code(
    """
today = pd.Timestamp.today().normalize()
reference = cal.previous_session(today) if cal.is_session(today) else cal.date_to_session(today, direction="previous")
latest = raw["trade_date"].max()
behind_sessions = len(cal.sessions_in_range(latest + pd.Timedelta(days=1), reference))
print(f"Latest trade date:        {latest.date()}")
print(f"Last completed session:   {reference.date()}")
print(f"Calendar days behind:     {(today - latest).days}")
print(f"Trading sessions behind:  {behind_sessions}")
print(f"Latest load timestamp:    {trans['loaded_at'].max()}")
print("Freshness:", "PASS" if behind_sessions == 0 else "FAIL")
"""
)

md("## 6. Return outliers (per-symbol 3σ rule)")
code(
    """
outlier_frames = []
summary = []
for symbol, group in trans.groupby("symbol"):
    valid = group.dropna(subset=["daily_return"])
    mu, sd = valid["daily_return"].mean(), valid["daily_return"].std()
    flagged = valid.loc[(valid["daily_return"] - mu).abs() > 3 * sd].copy()
    flagged["z_score"] = (flagged["daily_return"] - mu) / sd
    outlier_frames.append(flagged)
    summary.append((symbol, round(mu * 100, 3), round(sd * 100, 3), len(flagged)))

outliers = pd.concat(outlier_frames).sort_values("daily_return", key=lambda s: s.abs(), ascending=False)
print(f"{len(outliers)} outliers out of {trans['daily_return'].notna().sum():,} non-null returns")
display(pd.DataFrame(summary, columns=["symbol", "mean_%", "std_%", "outliers"]))
display(outliers[["symbol", "trade_date", "close_price", "daily_return", "z_score", "volume_ratio"]].head(10))
"""
)

md("## 7. Volume spikes and drawdown")
code(
    """
spikes = trans.dropna(subset=["volume_ratio"])
print("volume_ratio >= 1.5:", int((spikes["volume_ratio"] >= 1.5).sum()))
print("volume_ratio >= 2.0:", int((spikes["volume_ratio"] >= 2.0).sum()))
print("volume_ratio >= 3.0:", int((spikes["volume_ratio"] >= 3.0).sum()))
display(spikes.nlargest(10, "volume_ratio")[["symbol", "trade_date", "close_price", "avg_volume_7d", "volume_ratio"]])

latest = trans.sort_values("trade_date").groupby("symbol").tail(1)
display(latest[["symbol", "trade_date", "close_price", "max_drawdown", "volatility_20d"]]
        .sort_values("max_drawdown").reset_index(drop=True))
"""
)

md("## 8. Pipeline run history")
code(
    """
display(runs[["id", "start_time", "end_time", "status", "symbols_processed",
              "rows_inserted", "duration_seconds", "error_message"]])
print("Runs:", len(runs), "| success:", int((runs.status == "success").sum()),
      "| failed:", int((runs.status == "failed").sum()),
      "| rows inserted:", int(runs.rows_inserted.fillna(0).sum()))
"""
)

md("## 9. Charts")
code(
    """
fig, axes = plt.subplots(4, 2, figsize=(13, 8.5), sharex=True)
for ax, symbol in zip(axes.flat, sorted(trans["symbol"].unique())):
    group = trans.loc[trans["symbol"] == symbol].sort_values("trade_date")
    ax.plot(group["trade_date"], group["close_price"], linewidth=1.0, label="Close")
    ax.plot(group["trade_date"], group["ma_7"], linewidth=0.8, label="MA 7")
    ax.plot(group["trade_date"], group["ma_20"], linewidth=0.8, label="MA 20")
    ax.plot(group["trade_date"], group["ma_50"], linewidth=0.8, label="MA 50")
    ax.set_title(symbol, fontsize=9)
    ax.tick_params(labelsize=7)
handles, labels = axes.flat[0].get_legend_handles_labels()
fig.legend(handles, labels, loc="lower center", ncol=4, frameon=False, fontsize=8)
fig.suptitle("Close price with 7/20/50-session moving averages")
fig.tight_layout(rect=(0, 0.04, 1, 0.97))
plt.show()
"""
)

code(
    """
fig, ax = plt.subplots(figsize=(10, 4.2))
for symbol, group in trans.groupby("symbol"):
    group = group.sort_values("trade_date")
    ax.plot(group["trade_date"], group["close_price"] / group["close_price"].iloc[0] * 100, label=symbol, linewidth=1.2)
ax.set_title("Normalised close price (first session = 100)")
ax.set_ylabel("Index")
ax.legend(ncol=4, fontsize=8, frameon=False)
plt.tight_layout()
plt.show()
"""
)

code(
    """
fig, axes = plt.subplots(1, 2, figsize=(11, 3.8))
returns_pct = trans["daily_return"].dropna() * 100
axes[0].hist(returns_pct, bins=60, color="#3b6fb6", edgecolor="white", linewidth=0.4)
axes[0].axvline(returns_pct.mean(), color="#d62728", ls="--", label=f"mean {returns_pct.mean():.3f}%")
axes[0].set_title("Daily return distribution")
axes[0].set_xlabel("Daily return (%)")
axes[0].set_ylabel("Observations")
axes[0].legend(fontsize=8)
axes[1].boxplot([trans.loc[trans.symbol == s, "daily_return"].dropna() * 100 for s in sorted(trans.symbol.unique())],
                labels=sorted(trans.symbol.unique()))
axes[1].set_title("Daily returns by symbol")
axes[1].set_ylabel("Daily return (%)")
axes[1].tick_params(axis="x", rotation=45)
plt.tight_layout()
plt.show()
"""
)

code(
    """
top = trans.nlargest(10, "volume_ratio").sort_values("volume_ratio")
fig, ax = plt.subplots(figsize=(9, 3.8))
ax.barh([f"{r.symbol} {r.trade_date.date()}" for r in top.itertuples()], top["volume_ratio"], color="#c44e52")
ax.axvline(1.5, color="#444", ls="--", label="1.5x")
ax.axvline(2.0, color="#111", ls=":", label="2.0x")
ax.set_xlabel("Volume / 7-day average volume")
ax.set_title("Ten largest volume spikes")
ax.legend(fontsize=8)
plt.tight_layout()
plt.show()
"""
)

code(
    """
fig, ax = plt.subplots(figsize=(9, 3.6))
labels = [f"#{int(r.id)}\\n{r.start_time:%d %b}" for r in runs.itertuples()]
colors = ["#2e7d32" if s == "success" else "#c62828" for s in runs["status"]]
ax.bar(labels, runs["rows_inserted"].fillna(0), color=colors)
ax.set_ylabel("Rows inserted")
ax.set_title("Pipeline run history")
ax.tick_params(axis="x", labelsize=8)
plt.tight_layout()
plt.show()
"""
)

md(
    """
## 10. Findings

- **Coverage is 100%** for all eight symbols: 277 XNYS sessions each, 2,216 bars total.
- **Integrity passes:** 0 duplicate keys, 0 OHLC/volume violations, 0 null required prices,
  0 orphan transformed rows, 0 close mismatches.
- **All remaining metric NULLs are warm-up:** 8 daily returns, 48 7-day windows, 152 20-day
  windows, 392 50-day windows, 160 volatility rows. **0 unexpected NULLs.**
- **Freshness passes:** 0 XNYS sessions behind 2026-12-03.
- **26 statistical outliers** (1.18% of non-null returns) are flagged for review, not deleted.
- **140 volume observations ≥ 1.5×**, 34 ≥ 2×, 0 ≥ 3×.
- **6 pipeline runs:** 5 success, 1 stale run closed as failed. The two data-bearing runs loaded
  2,216 rows; no-new-data runs correctly inserted 0.

The one legacy metric gap (2026-10-27, eight rows) was repaired by recomputing all metrics from
raw history on 4 December 2026. Full methodology and remediation are in
[`docs/Data_Quality_Report.md`](../docs/Data_Quality_Report.md).
"""
)

nb["cells"] = cells
nb["metadata"] = {
    "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
    "language_info": {"name": "python", "version": "3.10"},
}
OUT.parent.mkdir(parents=True, exist_ok=True)
nbf.write(nb, OUT)
print(f"Wrote {OUT} with {len(cells)} cells")
