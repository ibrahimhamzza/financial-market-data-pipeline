"""Create / migrate every PostgreSQL object the pipeline needs.

    python -m database.init_db        # uses the DB_* values from .env

Order: migrations/*.sql  ->  schema.sql  ->  views.sql
Migrations go first so an OLD database is upgraded before schema.sql creates the
indexes that depend on the new columns. Every file is idempotent, so this is safe
on a fresh database, on an existing one, and after pulling new work.
"""

from __future__ import annotations

from pathlib import Path
from typing import Optional

from sqlalchemy.engine import Engine

from database.db_connector import get_engine
from utils.logger import get_logger

logger = get_logger("init_db")

SQL_DIR = Path(__file__).resolve().parent


def sql_files() -> list[Path]:
    return [
        *sorted((SQL_DIR / "migrations").glob("*.sql")),
        SQL_DIR / "schema.sql",
        SQL_DIR / "views.sql",
    ]


def init_db(engine: Optional[Engine] = None) -> list[str]:
    """Apply all SQL files in one transaction; returns the file names applied."""
    engine = engine or get_engine()
    applied: list[str] = []
    with engine.begin() as conn:
        for path in sql_files():
            conn.exec_driver_sql(path.read_text(encoding="utf-8"))
            applied.append(path.name)
            logger.info("Applied %s", path.name)
    return applied


if __name__ == "__main__":
    print("Applied:", ", ".join(init_db()))
