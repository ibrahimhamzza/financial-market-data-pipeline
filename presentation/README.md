# DEPI Final Presentation

**Deliverable:** `DEPI_Financial_Pipeline_Final.pptx` + `DEPI_Financial_Pipeline_Final.pdf`

- 10 content slides, 16:9 (13.333 × 7.5 in).
- Official DEPI palette: `#047954`, `#0FAB7D`, `#336EA8`, `#D7B119`.
- Footer date `12/04/26` and slide numbers on every slide.
- PNG renders of every slide at 1920 × 1080 are in `renders/`; `renders/contact-sheet.png` is the full-deck overview.

## Slide order

1. Cover
2. Project Idea
3. Project Wireframe
4. End Users + Features
5. Data Structure
6. Programming Languages + Frameworks
7. Live Application + Test
8. Deliverables
9. Project Team + Roles
10. Thank You

## Verified evidence used

- 2,216 raw bars = 2,216 transformed bars; 8 symbols; 2025-10-28 → 2026-12-03; 277 XNYS sessions.
- 0 duplicate keys, 0 OHLC violations, 0 orphans, 0 close mismatches.
- 147 tests passed, 0 failed, 0 skipped (`pytest 7.4.3`, 13.34 s).
- Runs: #2 backfill 2,008 rows (15.40 s); #4 incremental 208 rows (12.49 s); #3/#5/#6 idempotent re-runs inserted 0.
- Team names, student IDs and roles match `docs/03_task_assignment_and_roles.md`.

## S4 delivery status

- **Public dashboard:** <https://ibrahimhamzza.github.io/financial-market-data-pipeline/> — verified
  HTTP 200 in Chrome on 4 December 2026. It is a static interactive snapshot on GitHub Pages, not
  an SSE server; the page says **Snapshot**.
- **Full SSE app:** `python -m live.server` → <http://127.0.0.1:8050>. It stays local and is
  documented in the README and `docs/15_deployment.md`; the public page does not claim SSE.
- **Demo video:** <https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/tag/demo-v1>
  — 1080p narration, published as the `demo-v1` prerelease.
- **Deck links:** the verified public URL is on slides 1, 7 and 10; the video link is on slide 10.
  Slides 1 and 7 say “interactive snapshot”, and the dashboard captures are from the public page.
- **PostgreSQL version:** the verified runtime is 14.24 and slide 6 says 14.24. No PostgreSQL
  upgrade was requested or performed.

## Archive

The previous 18-slide deck is preserved outside this package at:

`archive/Automated Financial Market Data Pipeline — DEPI Final Presentation (18 slides).pptx`
