# Project Diagrams

Canonical, version-controlled Mermaid sources for the system analysis and design. The
implementation (`pipeline.py`, `ingestion/`, `transform/`, `database/`, and
`dags/financial_pipeline_dag.py`) is the source of truth; the diagrams explain it.

**Rendered exports:** [`exports/`](./exports/) — every diagram is available as SVG and PNG.
The architecture, ERD, and dashboard wireframe were regenerated on **4 December 2026** with
`minlag/mermaid-cli`, normalized to **2400 px wide**, and checked for legibility.

## Sources

| Diagram | Mermaid source | Embedded in | Exports |
|---------|----------------|-------------|---------|
| System architecture | [`system-architecture.mmd`](./system-architecture.mmd) | §2 of [`../08_system_analysis_and_design.md`](../08_system_analysis_and_design.md) | SVG, PNG (2400 px) |
| DFD level 0 (context) | [`dfd-level-0.mmd`](./dfd-level-0.mmd) | §4 | SVG, PNG |
| DFD level 1 | [`dfd-level-1.mmd`](./dfd-level-1.mmd) | §4 | SVG, PNG |
| Sequence — incremental weekday run | [`sequence-diagram.mmd`](./sequence-diagram.mmd) | §5 | SVG, PNG |
| Activity — extraction and pipeline flow | [`activity-diagram.mmd`](./activity-diagram.mmd) | §6 | SVG, PNG |
| Component / function view | [`component-diagram.mmd`](./component-diagram.mmd) | §9 | SVG, PNG |
| State — `pipeline_runs.status` | [`state-diagram.mmd`](./state-diagram.mmd) | §7 | SVG, PNG |
| ERD | [`erd.mmd`](./erd.mmd) | §10 | SVG, PNG (2400 px) |
| Live dashboard wireframe | [`live-dashboard-wireframe.mmd`](./live-dashboard-wireframe.mmd) | [`../10_live_dashboard.md`](../10_live_dashboard.md) | SVG, PNG (2400 px) |

The standalone exports are the submission artifacts. The Mermaid blocks inside
[`docs/08_system_analysis_and_design.md`](../08_system_analysis_and_design.md) are explanatory
copies focused on task-level detail; when a diagram changes, update the standalone `.mmd` and
re-export it.

## Diagram conventions

- **Persistent PostgreSQL tables** (`raw_market_data`, `transformed_market_data`,
  `pipeline_runs`) use cylinder nodes and a green style.
- **Intermediate batch files** (`raw_data/*.json`, `_staging.csv`, `_metrics.csv`) use
  file/subroutine nodes and a yellow style. They are not database tables.
- `pipeline.extract_task()` owns `_staging.csv` creation/removal and the `NO_NEW_DATA`
  sentinel. `extractor.run_extraction()` only returns a DataFrame or raises
  `ExtractionError`.
- `database/loader.py` owns both the data helpers (`load_raw`, `load_transformed`,
  `fetch_raw_for_symbols`, `load_to_db`) and the pipeline audit helpers
  (`start_pipeline_run`, `finish_pipeline_run`).
- The Airflow DAG calls the five task callables directly. `extract_task()` opens the
  `pipeline_runs` row through the XCom-backed audit helpers, `quality_check_task()` closes it
  as `success`, and the failure/retry callbacks close failed attempts. The CLI
  `run_pipeline()` uses the same helpers.

## Regenerating exports

Exports live in [`exports/`](./exports/). The architecture, ERD, and dashboard wireframe are
rendered at high resolution, normalized to exactly 2400 px wide, and the other diagrams use the
sizes configured in the script.

Using Docker (no local Node.js install required):

```bash
./export.sh
```

Using the Mermaid CLI directly:

```bash
mmdc -i system-architecture.mmd -o exports/system-architecture.svg
mmdc -i system-architecture.mmd -o exports/system-architecture.png -b white --size 2400
```

Set `MERMAID_IMAGE` to override the container image (default:
`minlag/mermaid-cli:latest`).
