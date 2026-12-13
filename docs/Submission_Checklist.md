# DEPI Final Submission Checklist

**Project:** Automated Financial Market Data Pipeline
**Program:** Digital Egypt Pioneers Initiative (DEPI) — Data Engineering Track
**Target release:** v1.0.0
**Data snapshot:** 4 December 2026
**Submission date:** 15 December 2026
**Repository:** https://github.com/ibrahimhamzza/financial-market-data-pipeline
**Public dashboard (snapshot):** https://ibrahimhamzza.github.io/financial-market-data-pipeline/
**Local live app:** `python -m live.server` → http://127.0.0.1:8050 (not public)

> Status as of 13 December 2026. READY = local file verified. PENDING = publication pending.
> TO VERIFY = post-release check. MANUAL = portal step.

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

| # | Deliverable | Local file | Public URL | Status |
|---:|---|---|---|---|
| 1 | Project Description | `submission/Project_Description.pdf` | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Project_Description.pdf | READY local · PENDING release |
| 2 | Final Presentation (PPTX) | `submission/DEPI_Financial_Pipeline_Final.pptx` | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Final.pptx | READY local — 14 slides · PENDING release |
| 3 | Final Presentation (PDF) | `submission/DEPI_Financial_Pipeline_Final.pdf` | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Final.pdf | READY local — 14 pages · PENDING release |
| 4 | Source Code ZIP | `submission/Financial_Market_Data_Pipeline_Source.zip` | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Financial_Market_Data_Pipeline_Source.zip | READY local — rebuilt from final commit · PENDING release |
| 5 | Public dashboard (snapshot) | `docs/app/` | https://ibrahimhamzza.github.io/financial-market-data-pipeline/ | READY local · TO VERIFY HTTP 200 |
| 6 | Project Documentation | `submission/Project_Documentation.pdf` | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Project_Documentation.pdf | READY local — 97 pages · PENDING release |
| 7 | Video Demo | `demo/demo.mp4` (stage to `submission/demo.mp4`) | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/demo.mp4 | LOCAL READY — 6:25, 1920×1080, HEVC hvc1 + AAC · TO VERIFY 2–4 min brief |
| 8 | GitHub repository | — | https://github.com/ibrahimhamzza/financial-market-data-pipeline | PENDING — final commit/tag v1.0.0 |
| 9 | Data Quality Report | `submission/Data_Quality_Report.pdf` | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Data_Quality_Report.pdf | READY local — 10 pages, 141 volume spikes · PENDING release |
| 10 | ERD | `submission/ERD.png` | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/ERD.png | READY local · PENDING release |
| 11 | System architecture | `submission/system-architecture.png` | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/system-architecture.png | READY local · PENDING release |
| 12 | Project Infographic (PPTX + PDF + PNG) | `submission/DEPI_Financial_Pipeline_Infographic.pptx` · `.pdf` · `.png` | [PPTX](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Infographic.pptx) · [PDF](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Infographic.pdf) · [PNG](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Infographic.png) | READY local — 1 slide · one-page PDF · 2560×1440 PNG · PENDING release |
| 13 | Submission checklist | `submission/Submission_Checklist.md` | `docs/Submission_Checklist.md` | READY local |
| 14 | Portal fields | `submission/portal_fields.md` | local staging | READY local · MANUAL |

---

## 3. Both submission places

| Submission place | Destination | Status |
|---|---|---|
| DEPI portal | Official form URL not provided | MANUAL — team leader |
| GitHub release | https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/tag/v1.0.0 | PENDING — publication |
| Public dashboard | https://ibrahimhamzza.github.io/financial-market-data-pipeline/ | Static snapshot; local SSE app not public |

---

## 4. Verification snapshot

| Check | Result |
|---|---|
| Test suite | 147 passed, 0 failed, 0 skipped (recorded 4 Dec 2026) |
| Data | 8 symbols · 2,216 raw / 2,216 transformed · 277 XNYS sessions · 100% coverage · 0 duplicates/OHLC/orphans |
| Quality report | 10 pages · 141 volume spikes |
| Presentation | 14 slides / 14 pages |
| Infographic | 1 slide · 2560×1440 PNG · one-page PDF |
| Project documentation | 97 pages |
| Video | 6:25, 1920×1080, HEVC hvc1 + AAC · 2–4 min brief open |
| Public dashboard | Static snapshot; HTTP 200 TO VERIFY |
| Release | PENDING |

---

## 5. Compliance notes

- Video: current cut 6:25; official project brief says 2–4 minutes. Mentor confirmation or a 4-minute cut is pending. Do not claim compliance until resolved.
- Public dashboard: the GitHub Pages URL is a static snapshot. The full SSE app runs locally at 127.0.0.1:8050 and is not publicly hosted.
- Release assets: not yet published; PENDING/TO VERIFY statuses are intentional.
- The docs/deck use "live dashboard" for the local SSE app; the public page is always called a snapshot.

---

## 6. Final sign-off

- [x] Project Description prepared
- [x] Final Presentation prepared (14 slides + PDF)
- [x] Project Infographic prepared (1 slide + PDF + 2560×1440 PNG)
- [x] Source ZIP rebuilt from final commit
- [x] Public dashboard snapshot available (HTTP check pending)
- [x] Project Documentation prepared (97 pages)
- [ ] Video compliance confirmed (2–4 min / mentor approval)
- [ ] GitHub repository finalized and tagged v1.0.0
- [ ] GitHub release published with all assets
- [ ] Portal package uploaded
- [ ] Portal submission completed and confirmation saved

**Submission date:** 15 December 2026
