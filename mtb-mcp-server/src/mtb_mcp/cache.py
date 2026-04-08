"""
SQLite-backed cache for rootsandrain.com and tissottiming.com page fetches.

Cache strategy:
  - Past seasons (year < current year): cache forever — race results never change
  - Current season / unknown date: cache for RECENT_TTL seconds (24h default)
  - Raw HTML is stored so we can re-parse if our scraper logic changes

Tables:
  page_cache    — raw HTML responses keyed by URL
  result_cache  — parsed JSON results keyed by (source, entity_type, entity_id)
"""

import json
import sqlite3
import time
from pathlib import Path
from typing import Optional

# Default DB path; can be overridden via env var MTB_CACHE_DB
DEFAULT_DB_PATH = Path.home() / ".cache" / "mtb-mcp" / "cache.db"

# TTL for current-season data (24 hours)
RECENT_TTL = 86_400

# Year we treat as "current" — anything strictly before this is cached forever
import datetime
CURRENT_YEAR = datetime.datetime.now().year


def _get_db_path() -> Path:
    import os
    path = Path(os.environ.get("MTB_CACHE_DB", DEFAULT_DB_PATH))
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(str(_get_db_path()))
    conn.row_factory = sqlite3.Row
    _ensure_schema(conn)
    return conn


def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS page_cache (
            url         TEXT PRIMARY KEY,
            html        TEXT NOT NULL,
            fetched_at  REAL NOT NULL,
            -- NULL means unknown; integer year extracted from URL/content
            data_year   INTEGER
        );

        CREATE TABLE IF NOT EXISTS result_cache (
            -- source: "rootsandrain" | "tissottiming"
            source      TEXT NOT NULL,
            -- entity_type: "rider_results" | "event_results" | "event_list"
            entity_type TEXT NOT NULL,
            -- entity_id: rider_id, event_id, or "uci_dh_YEAR"
            entity_id   TEXT NOT NULL,
            year_filter INTEGER,
            data        TEXT NOT NULL,  -- JSON
            fetched_at  REAL NOT NULL,
            data_year   INTEGER,
            PRIMARY KEY (source, entity_type, entity_id, year_filter)
        );
    """)
    conn.commit()


def _is_stale(fetched_at: float, data_year: Optional[int]) -> bool:
    """Return True if the cached entry should be refetched."""
    if data_year is not None and data_year < CURRENT_YEAR:
        # Historical data — never stale
        return False
    # Current season or unknown: use 24h TTL
    return (time.time() - fetched_at) > RECENT_TTL


# ---------------------------------------------------------------------------
# Page (HTML) cache
# ---------------------------------------------------------------------------

def get_cached_page(url: str) -> Optional[str]:
    """Return cached HTML for a URL if it exists and is not stale."""
    with get_connection() as conn:
        row = conn.execute(
            "SELECT html, fetched_at, data_year FROM page_cache WHERE url = ?",
            (url,),
        ).fetchone()

    if row is None:
        return None
    if _is_stale(row["fetched_at"], row["data_year"]):
        return None
    return row["html"]


def store_page(url: str, html: str, data_year: Optional[int] = None) -> None:
    """Store an HTML page in the cache."""
    with get_connection() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO page_cache (url, html, fetched_at, data_year)
            VALUES (?, ?, ?, ?)
            """,
            (url, html, time.time(), data_year),
        )
        conn.commit()


# ---------------------------------------------------------------------------
# Parsed result cache
# ---------------------------------------------------------------------------

def get_cached_results(
    source: str,
    entity_type: str,
    entity_id: str,
    year_filter: Optional[int] = None,
) -> Optional[list | dict]:
    """Return parsed results from cache if not stale."""
    key_year = year_filter  # use None as the SQL value when not filtering
    with get_connection() as conn:
        row = conn.execute(
            """
            SELECT data, fetched_at, data_year
            FROM result_cache
            WHERE source = ? AND entity_type = ? AND entity_id = ?
              AND (year_filter IS ? OR year_filter = ?)
            """,
            (source, entity_type, entity_id, key_year, key_year),
        ).fetchone()

    if row is None:
        return None
    if _is_stale(row["fetched_at"], row["data_year"]):
        return None
    return json.loads(row["data"])


def store_results(
    source: str,
    entity_type: str,
    entity_id: str,
    data: list | dict,
    year_filter: Optional[int] = None,
    data_year: Optional[int] = None,
) -> None:
    """Persist parsed results to cache."""
    with get_connection() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO result_cache
                (source, entity_type, entity_id, year_filter, data, fetched_at, data_year)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                source,
                entity_type,
                entity_id,
                year_filter,
                json.dumps(data),
                time.time(),
                data_year,
            ),
        )
        conn.commit()


# ---------------------------------------------------------------------------
# Cache management
# ---------------------------------------------------------------------------

def get_cache_stats() -> dict:
    """Return stats about what's currently cached."""
    with get_connection() as conn:
        page_count = conn.execute("SELECT COUNT(*) FROM page_cache").fetchone()[0]
        result_count = conn.execute("SELECT COUNT(*) FROM result_cache").fetchone()[0]
        page_size_kb = conn.execute(
            "SELECT COALESCE(SUM(LENGTH(html)), 0) / 1024 FROM page_cache"
        ).fetchone()[0]
        oldest_page = conn.execute(
            "SELECT MIN(fetched_at) FROM page_cache"
        ).fetchone()[0]
        result_breakdown = conn.execute(
            "SELECT entity_type, COUNT(*) as n FROM result_cache GROUP BY entity_type"
        ).fetchall()

    return {
        "db_path": str(_get_db_path()),
        "cached_pages": page_count,
        "cached_result_sets": result_count,
        "page_html_size_kb": round(float(page_size_kb), 1),
        "oldest_cached_page": (
            time.strftime("%Y-%m-%d", time.localtime(oldest_page))
            if oldest_page
            else None
        ),
        "results_by_type": {row["entity_type"]: row["n"] for row in result_breakdown},
    }


def invalidate_current_season() -> int:
    """Delete all cached entries for the current season so they get refetched."""
    with get_connection() as conn:
        page_deleted = conn.execute(
            "DELETE FROM page_cache WHERE data_year = ? OR data_year IS NULL",
            (CURRENT_YEAR,),
        ).rowcount
        result_deleted = conn.execute(
            "DELETE FROM result_cache WHERE data_year = ? OR data_year IS NULL",
            (CURRENT_YEAR,),
        ).rowcount
        conn.commit()
    return page_deleted + result_deleted


def invalidate_url(url: str) -> bool:
    """Force re-fetch a specific URL next time it's requested."""
    with get_connection() as conn:
        n = conn.execute("DELETE FROM page_cache WHERE url = ?", (url,)).rowcount
        conn.commit()
    return n > 0


def clear_all_cache() -> None:
    """Wipe the entire cache (use sparingly)."""
    with get_connection() as conn:
        conn.executescript("DELETE FROM page_cache; DELETE FROM result_cache;")
        conn.commit()
