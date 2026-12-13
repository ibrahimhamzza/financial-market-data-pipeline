# Project Documentation

All documents required by the **DEPI Project Documentation Guidelines**, plus the S1 evidence pack.
Everything in this folder is version-controlled with the project.

| DEPI item | File | Status |
|---|---|---|
| Project description | [00_project_description.md](./00_project_description.md) | Complete |
| Project planning & management | [01_project_proposal.md](./01_project_proposal.md) · [02_project_plan.md](./02_project_plan.md) · [03_task_assignment_and_roles.md](./03_task_assignment_and_roles.md) · [04_risk_assessment.md](./04_risk_assessment.md) · [05_kpis.md](./05_kpis.md) | Complete |
| Literature review | [06_literature_review.md](./06_literature_review.md) | Complete |
| Requirements gathering | [07_requirements_gathering.md](./07_requirements_gathering.md) | Complete |
| System analysis & design | [08_system_analysis_and_design.md](./08_system_analysis_and_design.md) · [09_api_research.md](./09_api_research.md) | Complete |
| Implementation | `pipeline.py`, `ingestion/`, `transform/`, `database/`, `dags/` | Complete |
| Testing & QA | [13_testing_and_qa.md](./13_testing_and_qa.md) | Complete — 147 passed |
| User manual | [14_user_manual.md](./14_user_manual.md) | Complete |
| Deployment | [15_deployment.md](./15_deployment.md) | Complete |
| Data-quality report | [Data_Quality_Report.md](./Data_Quality_Report.md) · [PDF](./Data_Quality_Report.pdf) | Complete — real DB numbers |
| Analytical SQL results | [Analytical_SQL_Results.md](./Analytical_SQL_Results.md) · [CSV results](./results/sql/) | Complete — 10 queries executed |
| Executed notebook | [`../notebooks/01_data_quality_report.ipynb`](../notebooks/01_data_quality_report.ipynb) | Complete — outputs embedded |
| Live dashboard | [10_live_dashboard.md](./10_live_dashboard.md) | Complete |
| Concept traceability | [11_concept_vs_code_gaps.md](./11_concept_vs_code_gaps.md) | Complete |
| Diagrams | [diagrams/README.md](./diagrams/README.md) | Complete — SVG + PNG exports |
| Final submission | [Submission_Checklist.md](./Submission_Checklist.md) | Complete — DEPI portal upload pending |

## Data snapshot

The evidence pack describes PostgreSQL `financial_db` as verified on **4 December 2026**:
2,216 raw and 2,216 transformed bars for eight symbols, 2025-10-28 → 2026-12-03, 277 XNYS
sessions, 100% per-symbol coverage, zero duplicate keys, zero OHLC violations, and zero
unexpected NULL metrics. See the [Data Quality Report](./Data_Quality_Report.md) for the full
methodology, charts, findings, and remediation.

## Screenshots

Real Airflow 2.8.1 and live-dashboard captures are in [`screenshots/`](./screenshots/):
`airflow_dag_list.png`, `airflow_grid.png`, `airflow_graph.png`, `airflow_run_success.png`,
`airflow_task_logs.png`, `live_dashboard.png`, `live_dashboard_dark.png`,
`live_dashboard_mobile.png`.

## Final delivery package (v1.0.0)

Delivery links are listed below; verify each URL before submission:

| Deliverable | Link |
|---|---|
| Public interactive application | <https://ibrahimhamzza.github.io/financial-market-data-pipeline/> |
| Demo video (6:25, MP4) | <https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/demo.mp4> |
| Project infographic (PPTX/PDF/PNG) | [PPTX](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Infographic.pptx) · [PDF](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Infographic.pdf) · [PNG](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Infographic.png) |
| Final release (ZIP, deck, PDFs, diagrams) | <https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/tag/v1.0.0> |
| Submission checklist | [Submission_Checklist.md](./Submission_Checklist.md) |

The only remaining action is the manual upload to the DEPI portal, tracked in the checklist.
