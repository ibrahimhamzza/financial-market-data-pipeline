# DEPI Final Presentation

**Deliverable:** `DEPI_Financial_Pipeline_Final.pptx` + `DEPI_Financial_Pipeline_Final.pdf`

- 14 content slides, 16:9 (13.333 × 7.5 in).
- Official DEPI palette: `#047954`, `#0FAB7D`, `#336EA8`, `#D7B119`.
- Footer date `04 DEC 2026` and slide numbers on every slide.
- PNG renders of every slide at 1920 × 1080 are in `renders/`; `renders/contact-sheet.png` is the full-deck overview.

**Mentor/Supervisor:** Eng. Abdallah Mahmoud.

## Slide order

1. Cover
2. Opening Hook
3. Outline / Agenda
4. Project Idea — Problem / Solution / Value
5. Project Wireframe / User Journey
6. End Users + Features
7. Data Structure
8. Programming Languages + Frameworks
9. Public Dashboard
10. Public Snapshot + Test
11. Key Findings + Results
12. Deliverables
13. Project Team + Roles
14. Thank You

## Verified evidence used

- 2,216 raw bars = 2,216 transformed bars; 8 symbols; 2025-10-28 → 2026-12-03; 277 XNYS sessions.
- 0 duplicate keys, 0 OHLC violations, 0 orphans, 0 close mismatches.
- 147 tests passed, 0 failed, 0 skipped (`pytest 7.4.3`, 13.34 s).
- Runs: #2 backfill 2,008 rows (15.40 s); #4 incremental 208 rows (12.49 s); #3/#5/#6 idempotent re-runs inserted 0.
- 6 audit rows: 5 successful runs plus the stale 28 Oct run closed during audit repair; 0 sessions behind.
- Team names, student IDs and roles match `docs/03_task_assignment_and_roles.md`.

## S4 delivery status

- **Public dashboard:** <https://ibrahimhamzza.github.io/financial-market-data-pipeline/> — verified
  HTTP 200 in Chrome on 4 December 2026. It is a static interactive snapshot on GitHub Pages, not
  an SSE server; the page says **Snapshot**.
- **Full SSE app:** `python -m live.server` → <http://127.0.0.1:8050>. It stays local and is
  documented in the README and `docs/15_deployment.md`; the public page does not claim SSE.
- **Demo video:** <https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/demo.mp4>
  — 1080p narration, 6:25, included in the `v1.0.0` release.
- **Deck links:** the verified public URL is on slides 1, 10 and 14; the video link is on slide 14.
  Slides 1 and 9 say “snapshot”, and the dashboard captures are from the public page.
- **PostgreSQL version:** the verified runtime is 14.24 and slide 8 says 14.24. No PostgreSQL
  upgrade was requested or performed.

## Archive

The previous 18-slide deck is preserved outside this package at:

`archive/Automated Financial Market Data Pipeline — DEPI Final Presentation (18 slides).pptx`
