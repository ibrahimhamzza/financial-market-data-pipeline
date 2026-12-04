# Demo Video Script — Automated Financial Market Data Pipeline

**Target:** 2:30–3:30 · 1920 × 1080 · English narration (edge-tts `en-US-AndrewNeural`)  
**Public app:** https://ibrahimhamzza.github.io/financial-market-data-pipeline/  
**Repository:** https://github.com/ibrahimhamzza/financial-market-data-pipeline

The narration below is synthesized per scene, so the picture stays in sync with the voice.
Numbers are the verified 4 December 2026 PostgreSQL snapshot.

| # | Scene | Visual | Target |
|---|---|---|---|
| 1 | Title | Branded title card | 0:00–0:16 |
| 2 | Problem | Final deck slide 2 (problem / solution / unique value) | 0:16–0:35 |
| 3 | Architecture | Five gated tasks + Airflow + PostgreSQL diagram | 0:35–1:00 |
| 4 | Airflow run | Real DAG graph and successful run screenshots | 1:00–1:28 |
| 5 | Public dashboard tour | Published GitHub Pages snapshot: symbols, ranges, charts, quality, runs | 1:28–2:10 |
| 6 | Data quality | Verified quality and test metrics | 2:10–2:35 |
| 7 | GitHub and docs | Repository README and deliverables | 2:35–2:52 |
| 8 | Close | Final deck slide 10 with public URL and video link | 2:52–3:10 |

## Narration

### 1. Title

This is the Automated Financial Market Data Pipeline, our DEPI data engineering graduation
project. Eight US equities, one scheduled ETL flow, and a verified PostgreSQL warehouse. The
public dashboard is live on GitHub Pages.

### 2. Problem

Market data arrives messy. Vendor payloads mix types, repeat bars, and miss values. Manual
downloads are slow, and nobody can prove which load produced a number. We built one scheduled
path that turns that raw JSON into validated OHLCV and derived metrics.

### 3. Architecture

The flow has five gated tasks. Extract pulls each symbol, validate checks the payload, transform
computes returns and moving averages, load upserts into PostgreSQL, and quality check blocks bad
data. Airflow runs it every weekday at six PM New York time, with three retries and a full audit
row per run.

### 4. Airflow run

Here is a real Airflow run. All five tasks are green: extract, validate, transform, load, and
quality check. The backfill loaded two thousand and eight bars; the next incremental run added
two hundred and eight. Re-runs insert zero rows because every key is unique and every write is an
upsert. The run log records status, rows, duration, and errors.

### 5. Public dashboard tour

The public page is a static interactive snapshot generated from PostgreSQL, so it needs no server
and no hosting account. It shows eight symbols, twenty-two hundred and sixteen bars, and the
latest session. Choose a symbol, then a range: one month, six months, or all. The price chart,
volume, and daily return redraw from the exported JSON. The quality panel shows zero duplicates,
zero invalid prices, and zero orphans; the run panel shows the audit history. The full SSE app
still runs on localhost and is documented in the repository.

### 6. Data quality

Quality is enforced, not claimed. Two thousand two hundred and sixteen raw bars equal two thousand
two hundred and sixteen transformed bars. Two hundred and seventy-seven XNYS sessions, one hundred
percent coverage, zero duplicate keys, zero OHLC violations, zero close mismatches. The test suite
finishes with one hundred and forty-seven passed, zero failed, zero skipped.

### 7. GitHub and docs

Everything is reproducible from GitHub: code, schema, Airflow DAG, ten analytical SQL queries, the
executed notebook, the quality report, the deployment guide, and the final ten-slide deck.

### 8. Close

The public dashboard and the demo video are linked in the README and the deck. Thank you from the
DEPI data engineering team.
