"""Live dashboard server: JSON API + Server-Sent Events + a static single-page UI.

    python -m live.server                       # http://127.0.0.1:8050
    python -m live.server --port 9000 --poll 2

Why the standard library (``http.server``) and not Flask/Streamlit/Dash?
    requirements.txt is pinned around Apache Airflow 2.8.1 (SQLAlchemy 1.4, pandas 2.1.4).
    A new web framework would bring its own pins and could break that environment, so
    the app adds ZERO dependencies: stdlib HTTP server, the project's own SQLAlchemy
    engine, and hand-written SVG charts in the browser (no CDN, works offline).

How "live" works
    One background loop per open browser tab (``/api/events``) polls
    ``queries.data_version()`` every ``LIVE_POLL_SECONDS``. When the fingerprint changes
    (a run started, a run finished, new bars were loaded) it sends an ``update`` event and
    the page refetches. If PostgreSQL goes away it sends a ``status`` event, keeps
    retrying, and recovers on its own when the database is back.

Safety
    Read-only (SELECT only, see ``live/queries.py``); binds to 127.0.0.1 by default;
    every query parameter is validated and passed as a bound parameter.

Configuration (environment or CLI flags): LIVE_HOST, LIVE_PORT, LIVE_POLL_SECONDS.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType
from typing import Any, Callable, Iterator, Optional
from urllib.parse import parse_qs, urlparse

from utils.logger import get_logger

logger = get_logger("live.server")

STATIC_DIR = Path(__file__).resolve().parent / "static"
STATIC_FILES = {
    "index.html": "text/html; charset=utf-8",
    "dashboard.css": "text/css; charset=utf-8",
    "dashboard.js": "application/javascript; charset=utf-8",
}

# Same width as the VARCHAR(10) symbol column; letters, digits and the separators
# real tickers use (BRK.B, BF-B). Anything else is rejected before touching SQL.
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,9}$")

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8050  # Airflow's webserver already uses 8080
DEFAULT_POLL_SECONDS = 5.0
HEARTBEAT_SECONDS = 15.0


class BadRequest(ValueError):
    """Invalid query-string parameter (HTTP 400)."""


class NotFound(LookupError):
    """Unknown symbol or route (HTTP 404)."""


def _env_number(name: str, default: float, cast: Callable[[str], Any]) -> Any:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        value = cast(raw)
    except ValueError:
        raise ValueError(f"{name} must be a number (got {raw!r})") from None
    if value <= 0:
        raise ValueError(f"{name} must be greater than 0 (got {value})")
    return value


def _int_param(params: dict, name: str, default: int, low: int, high: int) -> int:
    raw = params.get(name, [None])[0]
    if raw in (None, ""):
        return default
    try:
        value = int(raw)
    except ValueError:
        raise BadRequest(f"{name} must be an integer") from None
    if not low <= value <= high:
        raise BadRequest(f"{name} must be between {low} and {high}")
    return value


def _short(exc: BaseException, limit: int = 200) -> str:
    message = str(exc).strip()
    return (message.splitlines()[0] if message else type(exc).__name__)[:limit]


# PostgreSQL SQLSTATE codes for "column/table does not exist": the database answers,
# but its schema predates database/migrations (e.g. pipeline_runs still has run_date).
_SCHEMA_SQLSTATES = {"42703", "42P01"}
SCHEMA_HINT = "Run `python -m database.init_db` to apply database/migrations (idempotent, safe to re-run)."


def is_schema_error(exc: BaseException) -> bool:
    """True when PostgreSQL is reachable but a table/column the app reads is missing."""
    for err in (exc, getattr(exc, "orig", None), exc.__cause__):
        if err is None:
            continue
        if getattr(err, "pgcode", None) in _SCHEMA_SQLSTATES:
            return True
        if type(err).__name__ in {"UndefinedColumn", "UndefinedTable"}:
            return True
    return False


def describe_db_error(exc: BaseException) -> dict:
    """JSON body for a failed database call: tells 'down' apart from 'schema out of date'."""
    if is_schema_error(exc):
        return {"error": "database schema out of date", "reason": "schema",
                "detail": _short(exc), "hint": SCHEMA_HINT}
    return {"error": "database unavailable", "reason": "down", "detail": _short(exc)}


# --------------------------------------------------------------------------- application
class LiveDashboard:
    """Everything the HTTP layer serves, independent of HTTP so it can be unit-tested.

    ``queries`` is any object exposing the functions of ``live.queries`` (the module
    itself in production, a fake in tests).
    """

    def __init__(
        self,
        queries: Optional[ModuleType | Any] = None,
        poll_seconds: float = DEFAULT_POLL_SECONDS,
        heartbeat_seconds: float = HEARTBEAT_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if queries is None:
            from live import queries as default_queries

            queries = default_queries
        self.queries = queries
        self.poll_seconds = poll_seconds
        self.heartbeat_seconds = heartbeat_seconds
        self._sleep = sleep
        self._clock = clock
        # Quality checks scan both tables; run them once per data version, not per request.
        self._quality_lock = threading.Lock()
        self._quality_cache: tuple[Optional[str], Optional[dict]] = (None, None)

    # ---- JSON endpoints -------------------------------------------------------------
    def version(self) -> dict:
        return self.queries.data_version()

    def overview(self) -> dict:
        version = self.queries.data_version()
        return {
            "version": version,
            "latest": self.queries.latest_prices(),
            "freshness": self.queries.freshness(),
            "movers": self.queries.latest_movers(),
            "volume_spikes": self.queries.volume_spikes(),
            "runs": self.queries.recent_runs(),
            "quality": self._quality_for(version["token"]),
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }

    def series(self, symbol: str, days: int) -> dict:
        symbol = (symbol or "").upper().strip()
        if not SYMBOL_RE.match(symbol):
            raise BadRequest("symbol must be 1-10 characters: letters, digits, '.' or '-'")
        rows = self.queries.symbol_series(symbol, days)
        if not rows:
            raise NotFound(f"No data loaded for {symbol}")
        return {"symbol": symbol, "days": days, "rows": rows}

    def runs(self, limit: int) -> dict:
        return {"runs": self.queries.recent_runs(limit)}

    def _quality_for(self, token: str) -> dict:
        with self._quality_lock:
            cached_token, cached = self._quality_cache
            if cached is not None and cached_token == token:
                return cached
            result = self.queries.quality_snapshot()
            # Never cache "unavailable": retry on the next refresh instead.
            if result.get("status") != "unavailable":
                self._quality_cache = (token, result)
            return result

    # ---- Server-Sent Events -----------------------------------------------------------
    def events(
        self,
        last_token: Optional[str] = None,
        should_stop: Callable[[], bool] = lambda: False,
    ) -> Iterator[str]:
        """Yield SSE frames forever (until ``should_stop``).

        * ``event: update``  - the data version changed (first frame = current version)
        * ``event: status``  - database went down / came back
        * ``: keepalive``    - comment line every HEARTBEAT_SECONDS so proxies keep the
                               connection open and the browser can detect a dead server
        """
        db_ok: Optional[bool] = None
        last_sent = self._clock()
        yield f"retry: {int(self.poll_seconds * 1000)}\n\n"
        while not should_stop():
            try:
                version = self.queries.data_version()
            except Exception as exc:  # noqa: BLE001 — database unreachable
                if db_ok is not False:
                    db_ok = False
                    problem = describe_db_error(exc)
                    logger.warning("Live dashboard: %s (%s)", problem["error"], problem["detail"])
                    yield _sse("status", {"database": "down", **problem})
                    last_sent = self._clock()
            else:
                if db_ok is False:
                    logger.info("Live dashboard: database reachable again")
                    yield _sse("status", {"database": "up"})
                    last_sent = self._clock()
                db_ok = True
                if version["token"] != last_token:
                    last_token = version["token"]
                    yield _sse("update", version)
                    last_sent = self._clock()
            if self._clock() - last_sent >= self.heartbeat_seconds:
                yield ": keepalive\n\n"
                last_sent = self._clock()
            self._sleep(self.poll_seconds)


def _sse(event: str, payload: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(payload, default=str)}\n\n"


# --------------------------------------------------------------------------- HTTP layer
def make_handler(app: LiveDashboard) -> type[BaseHTTPRequestHandler]:
    """Build a request handler class bound to one LiveDashboard instance."""

    class LiveRequestHandler(BaseHTTPRequestHandler):
        server_version = "FinancialPipelineLive/1.0"
        protocol_version = "HTTP/1.1"

        # Route table: path -> method name
        routes = {
            "/": "_index",
            "/index.html": "_index",
            "/healthz": "_healthz",
            "/api/version": "_api_version",
            "/api/overview": "_api_overview",
            "/api/series": "_api_series",
            "/api/runs": "_api_runs",
            "/api/events": "_api_events",
        }

        def do_GET(self) -> None:  # noqa: N802 (http.server naming)
            url = urlparse(self.path)
            params = parse_qs(url.query)
            if url.path.startswith("/static/"):
                self._static(url.path[len("/static/"):])
                return
            name = self.routes.get(url.path)
            if name is None:
                self._json(HTTPStatus.NOT_FOUND, {"error": "not found"})
                return
            try:
                getattr(self, name)(params)
            except BadRequest as exc:
                self._json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except NotFound as exc:
                self._json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
            except (BrokenPipeError, ConnectionResetError):
                pass  # browser closed the tab mid-response
            except Exception as exc:  # noqa: BLE001 — PostgreSQL down or schema out of date
                body = describe_db_error(exc)
                logger.warning("Live dashboard %s failed: %s", url.path, body["detail"])
                self._json(HTTPStatus.SERVICE_UNAVAILABLE, body)

        # ---- routes ----------------------------------------------------------------
        def _index(self, _params: dict) -> None:
            self._static("index.html")

        def _healthz(self, _params: dict) -> None:
            version = app.version()
            self._json(HTTPStatus.OK, {"status": "ok", "database": "up", "token": version["token"]})

        def _api_version(self, _params: dict) -> None:
            self._json(HTTPStatus.OK, app.version())

        def _api_overview(self, _params: dict) -> None:
            self._json(HTTPStatus.OK, app.overview())

        def _api_series(self, params: dict) -> None:
            days = _int_param(params, "days", 180, 1, 3650)
            symbol = params.get("symbol", [""])[0]
            self._json(HTTPStatus.OK, app.series(symbol, days))

        def _api_runs(self, params: dict) -> None:
            limit = _int_param(params, "limit", 15, 1, 200)
            self._json(HTTPStatus.OK, app.runs(limit))

        def _api_events(self, _params: dict) -> None:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            self.close_connection = True
            stopping = self.server.stopping  # type: ignore[attr-defined]
            try:
                for frame in app.events(should_stop=stopping.is_set):
                    self.wfile.write(frame.encode("utf-8"))
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                pass  # tab closed: end this stream quietly

        # ---- responses ---------------------------------------------------------------
        def _static(self, name: str) -> None:
            content_type = STATIC_FILES.get(name)  # whitelist: no path traversal possible
            if content_type is None:
                self._json(HTTPStatus.NOT_FOUND, {"error": "not found"})
                return
            body = (STATIC_DIR / name).read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, status: HTTPStatus, payload: Any) -> None:
            body = json.dumps(payload, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt: str, *args: Any) -> None:
            # Keep request lines out of logs/pipeline.log (the dashboard polls constantly).
            logger.debug("%s - %s", self.address_string(), fmt % args)

    return LiveRequestHandler


class LiveServer(ThreadingHTTPServer):
    """ThreadingHTTPServer that also tells open SSE streams to stop on shutdown."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], app: LiveDashboard) -> None:
        self.stopping = threading.Event()
        super().__init__(address, make_handler(app))

    def shutdown(self) -> None:
        self.stopping.set()
        super().shutdown()


def create_server(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    app: Optional[LiveDashboard] = None,
) -> LiveServer:
    return LiveServer((host, port), app or LiveDashboard())


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Live dashboard for the financial market data pipeline")
    parser.add_argument("--host", default=os.getenv("LIVE_HOST", DEFAULT_HOST))
    parser.add_argument("--port", type=int, default=_env_number("LIVE_PORT", DEFAULT_PORT, int))
    parser.add_argument(
        "--poll",
        type=float,
        default=_env_number("LIVE_POLL_SECONDS", DEFAULT_POLL_SECONDS, float),
        help="seconds between database change checks (default 5)",
    )
    args = parser.parse_args(argv)
    if args.poll <= 0:
        parser.error("--poll must be greater than 0")

    server = create_server(args.host, args.port, LiveDashboard(poll_seconds=args.poll))
    url = f"http://{args.host}:{args.port}/"
    logger.info("Live dashboard on %s (poll every %.1fs, read-only)", url, args.poll)
    print(f"Live dashboard running at {url}  (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
