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

## Open items before submission

1. **Public live URL is not deployed.** `https://ibrahimhamzza.github.io/financial-market-data-pipeline/` returns HTTP 404. The deck shows it on slides 1, 7 and 10 with an explicit verification note. Deploy the app (Flask + SSE needs a Python host, not GitHub Pages) and update/remove the caveat, or remove the URL.
2. **Demo video URL is not in the deck.** `README.md` reserves an S5 slot for it; add it to slide 10 if the submission requires a video link.
3. **PostgreSQL version.** The deck states the verified runtime, PostgreSQL 14.24, not the requested 16. If the host is upgraded to 16, update slide 6 and the slide notes.

## Archive

The previous 18-slide deck is preserved outside this package at:

`archive/Automated Financial Market Data Pipeline — DEPI Final Presentation (18 slides).pptx`
