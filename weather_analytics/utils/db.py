"""Database connection utilities."""

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Generator

from config.config import DB_PATH
from utils.logger import get_logger

logger = get_logger(__name__)


def get_connection() -> sqlite3.Connection:
    """Open and return a SQLite connection with foreign-key enforcement enabled."""
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.row_factory = sqlite3.Row
    return conn


@contextmanager
def managed_connection() -> Generator[sqlite3.Connection, None, None]:
    """Context manager that commits on success and rolls back on error."""
    conn = get_connection()
    try:
        yield conn
        conn.commit()
    except Exception as exc:
        conn.rollback()
        logger.error("Database transaction rolled back due to: %s", exc)
        raise
    finally:
        conn.close()


def execute_script(sql: str) -> None:
    """Execute a multi-statement SQL script (DDL)."""
    with managed_connection() as conn:
        conn.executescript(sql)
        logger.info("SQL script executed successfully.")
