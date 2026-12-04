# DEPI Final Submission Checklist

**Project:** Automated Financial Market Data Pipeline  
**Program:** Digital Egypt Pioneers Initiative (DEPI) — Data Engineering Track  
**Release:** v1.0.0 · 4 December 2026  
**Repository:** <https://github.com/ibrahimhamzza/financial-market-data-pipeline>  
**Live application:** <https://ibrahimhamzza.github.io/financial-market-data-pipeline/>

---

## 1. Team

| Role | Name | Student ID |
|---|---|---|
| Team leader — Infrastructure & Airflow | Ibrahim Sayed Muhammed | 21118171 |
| API & Data Ingestion | Ali Khaled Fawzy Mansour | 21060005 |
| Database & SQL Analytics | Bavly Osam Geedy Arean | 21076897 |
| QA, Visualization & Documentation | Emmanuel George Samy Riad | 21171868 |

---

## 2. Required deliverables

All files are staged in `submission/` and published on the **v1.0.0** GitHub release.
The demo video stays on the **demo-v1** release, as planned.

| # | Deliverable | Local file | Public URL | Status |
|---:|---|---|---|---|
| 1 | Project Description | `submission/Project_Description.pdf` | [Project_Description.pdf](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Project_Description.pdf) | **Ready** |
| 2 | Final Presentation (PPTX) | `submission/DEPI_Financial_Pipeline_Final.pptx` | [PPTX](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Final.pptx) | **Ready** — 10 slides |
| 3 | Final Presentation (PDF) | `submission/DEPI_Financial_Pipeline_Final.pdf` | [PDF](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Final.pdf) | **Ready** — 10 pages |
| 4 | Source Code ZIP | `submission/Financial_Market_Data_Pipeline_Source.zip` | [Source ZIP](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Financial_Market_Data_Pipeline_Source.zip) | **Ready** — integrity checked |
| 5 | Live Application URL | — | <https://ibrahimhamzza.github.io/financial-market-data-pipeline/> | **Live** — HTTP 200, interactive |
| 6 | Project Documentation | `submission/Project_Documentation.pdf` | [Project_Documentation.pdf](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Project_Documentation.pdf) | **Ready** — cover + TOC |
| 7 | Video Demo | `submission/financial_pipeline_demo.mp4` | [demo-v1](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/tag/demo-v1) | **Ready** — 2:44, 1920×1080, audio |
| 8 | GitHub repository | — | <https://github.com/ibrahimhamzza/financial-market-data-pipeline> | **Ready** — tag `v1.0.0` |
| 9 | Data Quality Report | `submission/Data_Quality_Report.pdf` | [Data_Quality_Report.pdf](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Data_Quality_Report.pdf) | **Ready** |
| 10 | ERD | `submission/ERD.png` | [ERD.png](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/ERD.png) | **Ready** |
| 11 | System architecture | `submission/system-architecture.png` | [system-architecture.png](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/system-architecture.png) | **Ready** |
| 12 | Submission checklist | `submission/Submission_Checklist.md` | [docs/Submission_Checklist.md](https://github.com/ibrahimhamzza/financial-market-data-pipeline/blob/main/docs/Submission_Checklist.md) | **Ready** |
| 13 | Portal copy-paste fields | `submission/portal_fields.md` | local staging file | **Ready** |

---

## 3. Both submission places

| Submission place | Destination | Status |
|---|---|---|
| **Place 1 — DEPI portal** | Official DEPI graduation-project submission form (manual upload by the team leader) | **Pending — manual step** |
| **Place 2 — GitHub release** | <https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/tag/v1.0.0> | **Published and verified** |

The local `submission/` folder is the staging area for the portal upload. It is gitignored so the
public repository stays clean; every artifact in it also exists in the v1.0.0 release.

---

## 4. Verification snapshot

| Check | Result |
|---|---|
| Test suite | **147 passed, 0 failed, 0 skipped** |
| Public application | **HTTP 200**, symbol/range controls and charts interactive |
| Video | **2:44**, 1920×1080, H.264 + AAC audio, asset HTTP 200 |
| Presentation | **10 slides**; PDF **10 pages**; slide 6 states **PostgreSQL 14.24** |
| Source ZIP | Opens cleanly, `README.md` at root, no `.env` or secrets |
| Release assets | All v1.0.0 asset URLs return **HTTP 200** |
| Repository | `main` clean; tag `v1.0.0` points to the final commit |
| Secrets | `.env` ignored; no credentials tracked or packaged |

---

## 5. Final sign-off

- [x] Project Description prepared
- [x] Final Presentation prepared (PPTX + PDF)
- [x] Source Code ZIP prepared and verified
- [x] Live Application published
- [x] Project Documentation prepared
- [x] Video Demo published
- [x] GitHub repository finalized and tagged `v1.0.0`
- [x] GitHub release published with all required assets
- [ ] **Upload the complete package to the DEPI portal**
- [ ] **Submit to the DEPI portal and save the confirmation**

**Team leader:** Ibrahim Sayed Muhammed — 21118171  
**Submission date:** 4 December 2026
