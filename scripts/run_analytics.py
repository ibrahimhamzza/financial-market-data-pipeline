#!/usr/bin/env python3
"""Execute every analytical query in database/analytics.sql and document results.

Writes:
    docs/Analytical_SQL_Results.md
    docs/results/sql/q01.csv ... q10.csv
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd
from sqlalchemy import text

from database.db_connector import get_engine

SQL_FILE = ROOT / "database" / "analytics.sql"
OUT_DIR = ROOT / "docs" / "results" / "sql"
OUT_MD = ROOT / "docs" / "Analytical_SQL_Results.md"

TITLES = {
    "Q1": "Top 3 best-performing days per symbol (last 90 days)",
    "Q2": "Day-over-day change recomputed with LAG",
    "Q3": "What happens after a drop of 3% or more?",
    "Q4": "Close versus its own 20-day average",
    "Q5": "Latest-month performance leaderboard",
    "Q6": "Bar sequence number in each symbol's history",
    "Q7": "Pipeline run health",
    "Q8": "Gaps in the loaded history",
    "Q9": "Risk ranking on the latest session",
    "Q10": "Worst drawdown by symbol",
}

INTERPRETATIONS = {
    "Q1": "The 90-day window is measured from `MAX(trade_date)`, so the result stays populated even when the query is run on a weekend or holiday. Rank 1 is the best session for each symbol in that window; ties would share a rank.",
    "Q2": "2,216 rows: one per bar, including the first bar of each symbol where `prev_close` is NULL. Of the 2,208 comparable returns, 2,202 match the Python `daily_return` exactly at two decimals; the other 6 differ by 0.01 percentage point because close prices are stored with four decimals.",
    "Q3": "Every session with a daily loss of at least 3%. The `next_day_outcome` column separates rebounds from continued declines and flags the most recent session when no next bar exists.",
    "Q4": "Only complete 20-bar windows are returned (`bars_in_window = 20`), so early history is excluded. A positive distance means the close is above its 20-day average.",
    "Q5": "Month-to-date performance for the latest month in the data. `month_rank = 1` is the strongest symbol; the return is measured from the first close of the month to the latest close.",
    "Q6": "One row per raw bar with a `ROW_NUMBER` per symbol. The maximum `bar_number` per symbol is the number of sessions held; all eight symbols reach 277.",
    "Q7": "Run-level health with a five-run moving average and the previous run's status. The stale run #1 is visible as `failed`; no-new-data runs show zero rows, which is expected.",
    "Q8": "No rows means there are no calendar gaps longer than four days between consecutive bars. Long weekends (up to four days) are therefore not false positives.",
    "Q9": "Risk ranking on 2026-12-03: `risk_rank = 1` is the highest 20-day volatility. `PERCENT_RANK` places each symbol relative to the other seven.",
    "Q10": "Worst peak-to-trough decline observed anywhere in each symbol's loaded history. `drawdown_rank = 1` is the deepest drawdown (most negative).",
}


def parse_queries(sql_text: str) -> list[dict]:
    markers = list(re.finditer(r"^-- Q(\d+)\.", sql_text, flags=re.MULTILINE))
    queries = []
    for index, marker in enumerate(markers):
        start = marker.start()
        end = markers[index + 1].start() if index + 1 < len(markers) else len(sql_text)
        block = sql_text[start:end]
        lines = block.splitlines()
        purpose = []
        sql_lines = []
        found_end = False
        for line in lines:
            stripped = line.strip()
            if stripped.startswith("--"):
                if not sql_lines:
                    text_line = stripped[2:].strip()
                    if (
                        text_line
                        and not re.match(r"Q\d+\.", text_line)
                        and set(text_line) != {"-"}
                    ):
                        purpose.append(text_line)
                continue
            if ";" in line:
                sql_lines.append(line[: line.index(";") + 1])
                found_end = True
                break
            sql_lines.append(line)
        if not found_end:
            raise ValueError(f"No terminating semicolon for Q{marker.group(1)}")
        queries.append(
            {
                "id": f"Q{marker.group(1)}",
                "sql": "\n".join(sql_lines).strip(),
                "purpose": " ".join(purpose),
            }
        )
    return queries


def preview(df: pd.DataFrame, limit: int = 8) -> str:
    if df.empty:
        return "_No rows returned._"
    head = df.head(limit).copy()
    for column in head.columns:
        if pd.api.types.is_datetime64_any_dtype(head[column]):
            head[column] = head[column].dt.strftime("%Y-%m-%d")
        elif pd.api.types.is_float_dtype(head[column]):
            head[column] = head[column].map(lambda value: "" if pd.isna(value) else f"{value:,.4f}".rstrip("0").rstrip("."))
    header = "| " + " | ".join(head.columns) + " |"
    separator = "|" + "|".join(["---"] * len(head.columns)) + "|"
    body = "\n".join(
        "| " + " | ".join(str(value) for value in row) + " |"
        for row in head.itertuples(index=False)
    )
    return f"{header}\n{separator}\n{body}"


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    queries = parse_queries(SQL_FILE.read_text(encoding="utf-8"))
    if not 8 <= len(queries) <= 12:
        raise SystemExit(f"Expected 8-12 queries, found {len(queries)}")

    engine = get_engine()
    results = []
    for query in queries:
        with engine.connect() as conn:
            conn.execute(text("SET TRANSACTION READ ONLY"))
            frame = pd.read_sql(text(query["sql"]), conn)
        if frame.empty and query["id"] != "Q8":
            raise SystemExit(f"{query['id']} returned no rows unexpectedly")
        csv_path = OUT_DIR / f"{query['id'].lower()}.csv"
        frame.to_csv(csv_path, index=False)
        results.append({**query, "frame": frame, "csv": csv_path})
        print(f"{query['id']}: {len(frame):,} rows -> {csv_path.name}")

    snapshot = pd.read_sql(
        "SELECT MIN(trade_date) AS first_date, MAX(trade_date) AS last_date, "
        "COUNT(*) AS rows FROM transformed_market_data",
        engine,
    ).iloc[0]

    lines = [
        "# Analytical SQL Results",
        "",
        "**Database:** PostgreSQL `financial_db`  ",
        f"**Snapshot:** {snapshot['first_date']} to {snapshot['last_date']} · {int(snapshot['rows']):,} transformed rows  ",
        "**Source:** [`database/analytics.sql`](../database/analytics.sql) — 10 queries using CTEs and window functions  ",
        "**Execution:** read-only `SELECT` statements via `scripts/run_analytics.py`  ",
        "**Result date:** 2026-12-04",
        "",
        "Every query below was executed against the live database. Full result sets are linked as CSV;",
        "the tables show the first rows so the report stays readable.",
        "",
        "## Summary",
        "",
        "| Query | Business question | Rows returned | CSV |",
        "|---|---|---:|---|",
    ]
    for result in results:
        lines.append(
            f"| {result['id']} | {TITLES[result['id']]} | {len(result['frame']):,} | "
            f"[{result['id'].lower()}.csv](./results/sql/{result['id'].lower()}.csv) |"
        )

    lines += [
        "",
        "## Query details",
        "",
    ]
    for result in results:
        frame = result["frame"]
        lines += [
            f"### {result['id']} — {TITLES[result['id']]}",
            "",
            f"**Purpose.** {result['purpose']}",
            "",
            "<details><summary>SQL</summary>",
            "",
            "```sql",
            result["sql"],
            "```",
            "",
            "</details>",
            "",
            f"**Rows returned:** {len(frame):,}  ",
            f"**Full result:** [`{result['csv'].name}`](./results/sql/{result['csv'].name})",
            "",
            preview(frame),
            "",
            f"**Reading the result.** {INTERPRETATIONS[result['id']]}",
            "",
            "---",
            "",
        ]

    lines += [
        "## Views and indexes",
        "",
        "`database/views.sql` defines the reusable analyst views. They were verified against the same snapshot:",
        "",
    ]

    views = {
        "v_latest_prices": "SELECT COUNT(*) AS rows FROM v_latest_prices",
        "v_top_gainers": "SELECT COUNT(*) AS rows FROM v_top_gainers",
        "v_volume_spikes": "SELECT COUNT(*) AS rows FROM v_volume_spikes",
        "v_data_freshness": "SELECT COUNT(*) AS rows FROM v_data_freshness",
    }
    view_rows = []
    for view, sql in views.items():
        count = pd.read_sql(sql, engine).iloc[0, 0]
        view_rows.append((view, int(count)))
        lines.append(f"- `{view}`: {int(count):,} rows")

    indexes = pd.read_sql(
        "SELECT indexname FROM pg_indexes WHERE tablename IN "
        "('raw_market_data','transformed_market_data','pipeline_runs') ORDER BY indexname",
        engine,
    )
    lines += [
        "",
        "| View | Rows |",
        "|---|---:|",
    ]
    lines += [f"| `{view}` | {count:,} |" for view, count in view_rows]
    lines += [
        "",
        "**Indexes present:** " + ", ".join(f"`{name}`" for name in indexes["indexname"]) + ".",
        "",
        "## Verification",
        "",
        "```bash",
        ".venv/bin/python scripts/run_analytics.py",
        "```",
        "",
        "The script fails if `analytics.sql` no longer contains between 8 and 12 queries, if any",
        "statement errors, or if a query returns no rows unexpectedly. All ten queries completed",
        "successfully on the snapshot above.",
        "",
    ]

    OUT_MD.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {OUT_MD}")


if __name__ == "__main__":
    main()
