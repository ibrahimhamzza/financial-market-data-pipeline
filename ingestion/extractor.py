
"""Extract daily OHLCV data for configured symbols."""

from __future__ import annotations

from typing import Iterable, Optional

import pandas as pd

from config.settings import SYMBOLS
from ingestion.api_client import APIClientError, fetch_daily
from ingestion.incremental import resolve_start_dates
import ingestion.market_calendar as market_calendar
from utils.logger import get_logger


logger = get_logger("extractor")


class ExtractionError(Exception):
    """Raised when one or more symbol extractions fail."""

    def __init__(
        self,
        message: str,
        errors: dict[str, str],
        symbols_ok: list[str],
    ) -> None:
        super().__init__(message)
        self.errors = errors
        self.symbols_ok = symbols_ok


def _empty_result(
    symbols_checked: list[str],
    errors: Optional[dict[str, str]] = None,
) -> pd.DataFrame:
    """Create a consistent empty extraction result."""

    result = pd.DataFrame(
        columns=[
            "symbol",
            "trade_date",
            "open_price",
            "high_price",
            "low_price",
            "close_price",
            "volume",
        ]
    )

    result.attrs["no_new_data"] = True
    result.attrs["symbols_checked"] = symbols_checked
    result.attrs["symbols_ok"] = []
    result.attrs["errors"] = errors or {}

    return result


def run_extraction(
    symbols: Optional[Iterable[str]] = None,
    incremental: bool = True,
    start: Optional[str] = None,
    end: Optional[str] = None,
    source: Optional[str] = None,
) -> pd.DataFrame:
    """Fetch OHLCV data and raise ExtractionError on provider failures."""

    tickers = [s.upper() for s in (symbols or SYMBOLS)]

    frames: list[pd.DataFrame] = []
    errors: dict[str, str] = {}
    symbols_ok: list[str] = []

    # Resolve every symbol's start date with ONE query. A database error is NOT
    # swallowed: silently falling back to "full history" would re-download every
    # symbol (burning the Alpha Vantage quota) and then fail at load time anyway.
    plan: Optional[dict[str, Optional[str]]] = None
    if incremental and start is None:
        try:
            plan = resolve_start_dates(tickers)
        except Exception as exc:
            raise RuntimeError(
                "Cannot read incremental watermarks from the database "
                f"({exc}). Is PostgreSQL up and the schema applied "
                "(python -m database.init_db)?"
            ) from exc

    for symbol in tickers:

        if plan is not None:
            if symbol not in plan:
                logger.info("Skipping %s: already up to date", symbol)
                continue
            symbol_start = plan[symbol]
        else:
            symbol_start = start

        # A missing start date means full-history extraction.
        # Do not apply the calendar gate in that case.
        if symbol_start is not None:
            try:
                has_session = market_calendar.has_expected_session(
                    start=symbol_start,
                    end=end,
                )

                if not has_session:
                    logger.info(
                        "Skipping %s: no expected market session",
                        symbol,
                    )
                    continue

            except Exception as exc:
                logger.warning(
                    "Calendar check failed for %s (%s); proceeding with fetch",
                    symbol,
                    exc,
                )

        # Fetch provider data.
        try:
            frame = fetch_daily(
                symbol,
                start=symbol_start,
                end=end,
                source=source,
            )

            if frame.empty:
                logger.info("No new rows for %s", symbol)
                continue

            frames.append(frame)
            symbols_ok.append(symbol)

            logger.info(
                "Extracted %s rows for %s",
                len(frame),
                symbol,
            )

        except Exception as exc:  # noqa: BLE001 — any provider/parse error is a symbol failure
            errors[symbol] = str(exc)

            logger.error(
                "Extraction failed for %s: %s",
                symbol,
                exc,
            )

    # Never silently return partial data after provider failures.
    if errors:
        raise ExtractionError(
            message="Extraction failed for one or more symbols",
            errors=errors,
            symbols_ok=sorted(symbols_ok),
        )

    # No provider failures, but nothing new to extract.
    if not frames:
        return _empty_result(tickers)

    combined = pd.concat(frames, ignore_index=True)

    combined.attrs["no_new_data"] = False
    combined.attrs["symbols_checked"] = tickers
    combined.attrs["symbols_ok"] = sorted(symbols_ok)
    combined.attrs["errors"] = {}

    return combined
