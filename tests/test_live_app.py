"""Bonus feature: live dashboard (``live/``).

* Unit tests (no database, no network): JSON conversion, input validation, the
  Server-Sent Events change detector, quality caching, and the real HTTP server
  driven against a fake query layer on an ephemeral localhost port.
* Integration tests: need PostgreSQL (same rules as tests/test_db_hardening.py:
  throw-away schema, skipped automatically when the database is unreachable).
"""

from __future__ import annotations

import json
import os
import threading
import urllib.error
import urllib.request
import uuid
from datetime import date, datetime
from decimal import Decimal

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from live import queries
from live.server import BadRequest, LiveDashboard, NotFound, create_server


# ------------------------------------------------------------------ fakes
class FakeQueries:
    """Stands in for the ``live.queries`` module."""

    def __init__(self):
        self.token = "v1"
        self.fail_version = False
        self.quality_calls = 0
        self.quality_status = "passed"

    def data_version(self):
        if self.fail_version:
            raise ConnectionError("could not connect to server")
        return {"token": self.token, "transformed_rows": 16, "last_trade_date": "2026-11-19"}

    def latest_prices(self):
        return [{"symbol": "AAPL", "trade_date": "2026-11-19", "close_price": 349.21, "daily_return": 0.01}]

    def freshness(self):
        return [{"symbol": "AAPL", "first_date": "2025-11-20", "last_date": "2026-11-19",
                 "bars_loaded": 251, "days_behind": 1}]

    def latest_movers(self):
        return [{"symbol": "AAPL", "trade_date": "2026-11-19", "close_price": 349.21,
                 "daily_return": 0.01, "gainer_rank": 1}]

    def volume_spikes(self, limit=8):
        return []

    def recent_runs(self, limit=15):
        return [{"id": 3, "status": "success", "rows_inserted": 8, "duration_seconds": 7.3}][:limit]

    def symbol_series(self, symbol, days=180):
        if symbol != "AAPL":
            return []
        return [{"trade_date": "2026-11-19", "close_price": 349.21, "volume": 40795500}]

    def quality_snapshot(self):
        self.quality_calls += 1
        if self.quality_status == "unavailable":
            return {"status": "unavailable", "checks": None, "detail": "db down"}
        return {"status": "passed", "checks": {"raw_rows": 1}, "detail": None}


# ------------------------------------------------------------------ unit tests
def test_jsonable_converts_database_types():
    assert queries.jsonable(Decimal("1.2500")) == 1.25
    assert queries.jsonable(Decimal("NaN")) is None
    assert queries.jsonable(float("nan")) is None
    assert queries.jsonable(date(2026, 11, 19)) == "2026-11-19"
    assert queries.jsonable(datetime(2026, 11, 19, 18, 0)) == "2026-11-19T18:00:00"
    assert queries.jsonable(None) is None and queries.jsonable(7) == 7
    json.dumps([queries.jsonable(v) for v in (Decimal("3.1"), date.today())])  # must not raise


def test_overview_bundles_every_panel():
    app = LiveDashboard(queries=FakeQueries())
    data = app.overview()
    assert set(data) >= {"version", "latest", "freshness", "movers", "volume_spikes", "runs", "quality"}
    assert data["quality"]["status"] == "passed"
    json.dumps(data)  # the whole payload is JSON-safe


@pytest.mark.parametrize("bad", ["", "aapl;drop", "TOO_LONG_SYMBOL", "../etc", "A B"])
def test_series_rejects_invalid_symbols_before_any_query(bad):
    fake = FakeQueries()
    fake.symbol_series = lambda *a, **k: pytest.fail("query must not run for invalid input")
    with pytest.raises(BadRequest):
        LiveDashboard(queries=fake).series(bad, 30)


def test_series_accepts_real_ticker_shapes_and_404s_unknown():
    app = LiveDashboard(queries=FakeQueries())
    assert app.series("aapl", 30)["symbol"] == "AAPL"  # normalized to upper case
    with pytest.raises(NotFound):
        app.series("BRK.B", 30)


def test_quality_checks_run_once_per_data_version():
    fake = FakeQueries()
    app = LiveDashboard(queries=fake)
    app.overview()
    app.overview()
    assert fake.quality_calls == 1  # same token -> cached
    fake.token = "v2"
    app.overview()
    assert fake.quality_calls == 2  # new data -> re-checked


def test_unavailable_quality_is_not_cached():
    fake = FakeQueries()
    fake.quality_status = "unavailable"
    app = LiveDashboard(queries=fake)
    app.overview()
    app.overview()
    assert fake.quality_calls == 2


def _collect(app, ticks, mutate=None):
    """Run the SSE generator for ``ticks`` polls; ``mutate(tick)`` changes the fake DB."""
    count = {"n": 0}

    def sleep(_s):
        count["n"] += 1
        if mutate:
            mutate(count["n"])

    app._sleep = sleep
    frames = []
    for frame in app.events(should_stop=lambda: count["n"] >= ticks):
        frames.append(frame)
    return frames


def test_events_push_an_update_only_when_the_data_changes():
    fake = FakeQueries()
    app = LiveDashboard(queries=fake, poll_seconds=1, heartbeat_seconds=1e9)

    def mutate(tick):
        if tick == 3:
            fake.token = "v2"  # a pipeline run finished

    frames = _collect(app, ticks=6, mutate=mutate)
    updates = [f for f in frames if f.startswith("event: update")]
    assert len(updates) == 2  # initial state + the one change, not one per poll
    assert '"token": "v2"' in updates[1]
    assert frames[0].startswith("retry: ")


def test_events_report_database_down_once_and_recover():
    fake = FakeQueries()
    app = LiveDashboard(queries=fake, poll_seconds=1, heartbeat_seconds=1e9)

    def mutate(tick):
        fake.fail_version = tick in (1, 2, 3)

    frames = _collect(app, ticks=5, mutate=mutate)
    status = [f for f in frames if f.startswith("event: status")]
    assert len(status) == 2
    assert '"database": "down"' in status[0] and '"database": "up"' in status[1]


def test_events_send_keepalive_comments():
    fake = FakeQueries()
    times = iter(range(0, 1000, 10))
    app = LiveDashboard(queries=fake, poll_seconds=1, heartbeat_seconds=15, clock=lambda: next(times))
    frames = _collect(app, ticks=4)
    assert any(f == ": keepalive\n\n" for f in frames)


# ------------------------------------------------------------------ HTTP server (real sockets, localhost)
@pytest.fixture()
def live_url():
    fake = FakeQueries()
    server = create_server("127.0.0.1", 0, LiveDashboard(queries=fake, poll_seconds=0.05))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}", fake
    server.shutdown()
    server.server_close()


def _get(url):
    try:
        with urllib.request.urlopen(url, timeout=5) as res:
            return res.status, res.headers, res.read()
    except urllib.error.HTTPError as err:
        return err.code, err.headers, err.read()


def test_http_serves_page_and_api(live_url):
    base, _ = live_url
    status, headers, body = _get(base + "/")
    assert status == 200 and b"Financial Market Data Pipeline" in body
    assert headers["Content-Type"].startswith("text/html")
    status, _, body = _get(base + "/api/overview")
    assert status == 200 and json.loads(body)["version"]["token"] == "v1"
    status, _, body = _get(base + "/api/series?symbol=AAPL&days=30")
    assert status == 200 and json.loads(body)["rows"][0]["close_price"] == 349.21


def test_http_validates_parameters_and_blocks_path_traversal(live_url):
    base, _ = live_url
    assert _get(base + "/api/series?symbol=AAPL&days=abc")[0] == 400
    assert _get(base + "/api/series?symbol=AAPL&days=99999")[0] == 400
    assert _get(base + "/api/series?symbol=ZZZZ")[0] == 404
    assert _get(base + "/static/../../.env")[0] == 404
    assert _get(base + "/static/secret.txt")[0] == 404
    assert _get(base + "/nope")[0] == 404


def test_http_returns_503_json_when_the_database_is_down(live_url):
    base, fake = live_url
    fake.fail_version = True
    status, _, body = _get(base + "/api/overview")
    assert status == 503 and json.loads(body)["error"] == "database unavailable"
    assert _get(base + "/healthz")[0] == 503


class UndefinedColumn(Exception):
    """Same class name and SQLSTATE as psycopg2.errors.UndefinedColumn."""

    pgcode = "42703"


def test_schema_errors_are_told_apart_from_an_outage():
    from live.server import describe_db_error

    wrapped = RuntimeError("(psycopg2.errors.UndefinedColumn) column \"end_time\" does not exist")
    wrapped.orig = UndefinedColumn('column "end_time" does not exist')
    body = describe_db_error(wrapped)
    assert body["reason"] == "schema" and "database.init_db" in body["hint"]
    assert describe_db_error(ConnectionError("refused"))["reason"] == "down"


def test_http_reports_an_old_schema_with_the_fix(live_url):
    base, fake = live_url

    def old_schema():
        exc = RuntimeError("column end_time does not exist")
        exc.orig = UndefinedColumn("column end_time does not exist")
        raise exc

    fake.data_version = old_schema
    status, _, body = _get(base + "/api/overview")
    payload = json.loads(body)
    assert status == 503 and payload["reason"] == "schema"
    assert "python -m database.init_db" in payload["hint"]


def test_http_event_stream_delivers_the_first_update(live_url):
    base, _ = live_url
    with urllib.request.urlopen(base + "/api/events", timeout=5) as res:
        assert res.headers["Content-Type"].startswith("text/event-stream")
        lines = [res.readline().decode() for _ in range(4)]
    assert lines[0].startswith("retry:")
    assert "event: update" in "".join(lines)


# ------------------------------------------------------------------ integration tests (PostgreSQL)
@pytest.fixture()
def pg():
    from config.settings import database_url
    from database.init_db import init_db

    url = os.getenv("TEST_DATABASE_URL") or database_url()
    schema = f"t_{uuid.uuid4().hex[:8]}"
    try:
        admin = create_engine(url, future=True)
        with admin.begin() as conn:
            conn.execute(text(f"CREATE SCHEMA {schema}"))
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"PostgreSQL not available: {exc}")
    engine = create_engine(url, future=True, connect_args={"options": f"-csearch_path={schema}"})
    init_db(engine)
    yield engine
    engine.dispose()
    with admin.begin() as conn:
        conn.execute(text(f"DROP SCHEMA {schema} CASCADE"))
    admin.dispose()


def _bars(symbol="AAA", n=70, start="2026-06-01", seed=1) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    close = 100 * np.cumprod(1 + rng.normal(0, 0.01, n))
    return pd.DataFrame(
        {
            "symbol": symbol,
            "trade_date": pd.bdate_range(start, periods=n),
            "open_price": close,
            "high_price": close * 1.01,
            "low_price": close * 0.99,
            "close_price": close,
            "volume": rng.integers(1_000_000, 2_000_000, n),
        }
    )


def test_queries_read_what_the_pipeline_loaded(pg):
    from database import loader
    from transform.staged_metrics import compute_metrics_for_staging

    empty = queries.data_version(engine=pg)
    assert empty["transformed_rows"] == 0

    raw = pd.concat([_bars("AAA", 70, seed=1), _bars("BBB", 70, seed=2)])
    loader.load_batch(raw, compute_metrics_for_staging(raw, None), engine=pg)
    loader.finish_pipeline_run(loader.start_pipeline_run(engine=pg), "success", 2, 140, 1.5, engine=pg)

    version = queries.data_version(engine=pg)
    assert version["transformed_rows"] == 140 and version["last_run_status"] == "success"
    assert version["token"] != empty["token"]

    series = queries.symbol_series("aaa", days=3650, engine=pg)
    assert len(series) == 70 and series[0]["volume"] is not None  # raw columns joined in
    assert series[-1]["ma_50"] is not None and series[0]["ma_50"] is None  # NULL, not NaN
    assert series[-1]["max_drawdown"] is not None  # persisted metric is exposed
    json.dumps(series)

    latest = queries.latest_prices(engine=pg)
    assert [r["symbol"] for r in latest] == ["AAA", "BBB"]
    assert all(r["max_drawdown"] is not None for r in latest)
    assert len(queries.latest_movers(engine=pg)) == 2
    assert queries.recent_runs(5, engine=pg)[0]["rows_inserted"] == 140
    assert {r["symbol"] for r in queries.freshness(engine=pg)} == {"AAA", "BBB"}
    queries.volume_spikes(engine=pg)  # runs without error

    short = queries.symbol_series("AAA", days=14, engine=pg)
    assert 0 < len(short) < 70


def test_queries_never_write(pg):
    """The dashboard must not change the database it observes."""
    before = queries.data_version(engine=pg)["token"]
    queries.latest_prices(engine=pg)
    queries.freshness(engine=pg)
    queries.symbol_series("AAA", engine=pg)
    queries.recent_runs(engine=pg)
    assert queries.data_version(engine=pg)["token"] == before
