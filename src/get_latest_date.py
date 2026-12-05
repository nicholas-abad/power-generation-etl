"""Query the latest data timestamp per source from the Neon database.

Usage:
    python src/get_latest_date.py <source> [--lookback-days N]

Outputs an ISO date string (YYYY-MM-DD) to stdout, or "1970-01-01" if no data exists.
Used by GitHub Actions to compute incremental extraction start dates.
--lookback-days moves the date back N days, so a run re-fetches days an earlier
run stored before the source had published them in full (loaders upsert).
"""

import argparse
import os
import sys
from datetime import date, timedelta

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

# Source → (table_name, timestamp_expression)
SOURCE_CONFIG = {
    "eia": ("eia_generation_data", "MAX(TO_TIMESTAMP(timestamp_ms / 1000))::date"),
    "entsoe": (
        "entsoe_generation_data",
        "MAX(TO_TIMESTAMP(timestamp_ms / 1000))::date",
    ),
    "npp": ("npp_generation", "MAX(TO_TIMESTAMP(timestamp_ms / 1000))::date"),
    "ons": ("ons_generation_data", "MAX(TO_TIMESTAMP(timestamp_ms / 1000))::date"),
    # Two grids (NEM, WEM) share the table: start from the grid that is
    # furthest behind, so one grid failing a week cannot leave a hole that the
    # other grid's newer rows would hide.
    "oe": (
        (
            "(SELECT MAX(TO_TIMESTAMP(timestamp_ms / 1000))::date AS latest_day "
            "FROM oe_facility_generation_data GROUP BY network_code) per_network"
        ),
        "MIN(latest_day)",
    ),
    # Australia per unit (migration 022), per grid as "oe". Empty until its
    # backfill: the weekly job's guard fails rather than extract from 1970.
    "oe_all_fuels": (
        (
            "(SELECT MAX(TO_TIMESTAMP(timestamp_ms / 1000))::date AS latest_day "
            "FROM oe_unit_generation_all_fuels GROUP BY network_code) per_network"
        ),
        "MIN(latest_day)",
    ),
    "occto": ("occto_generation_data", "MAX(TO_TIMESTAMP(timestamp_ms / 1000))::date"),
    "chile": ("chile_generation_data", "MAX(TO_TIMESTAMP(timestamp_ms / 1000))::date"),
    # Empty until its backfill: the weekly job's guard fails on an empty table
    # rather than extracting from FALLBACK_DATE.
    "chile_all_fuels": (
        "chile_generation_all_fuels",
        "MAX(TO_TIMESTAMP(timestamp_ms / 1000))::date",
    ),
}

FALLBACK_DATE = "1970-01-01"


class LatestDateQueryError(RuntimeError):
    """The latest-date query failed (DB unreachable, auth, timeout, ...).

    Distinct from an empty table: callers must NOT treat this as "no data"
    or a transient outage triggers a from-scratch re-extraction window.
    """


def get_connection_url() -> str:
    user = os.environ["POSTGRES_USER"]
    password = os.environ["POSTGRES_PASSWORD"]
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "power_generation")
    sslmode = os.environ.get("POSTGRES_SSLMODE", "")
    url = f"postgresql://{user}:{password}@{host}:{port}/{db}"
    if sslmode:
        url += f"?sslmode={sslmode}"
    return url


def with_lookback(latest: str, days: int) -> str:
    """``latest`` moved back ``days`` days; the empty-table fallback stays as is."""
    if days < 0:
        raise ValueError(f"lookback days must be >= 0, got {days}")
    if latest == FALLBACK_DATE:
        return latest
    return (date.fromisoformat(latest) - timedelta(days=days)).isoformat()


def get_latest_date(source: str) -> str:
    if source not in SOURCE_CONFIG:
        print(
            f"Unknown source: {source}. Valid: {', '.join(SOURCE_CONFIG.keys())}",
            file=sys.stderr,
        )
        sys.exit(1)

    table, expr = SOURCE_CONFIG[source]
    engine = create_engine(get_connection_url())

    try:
        with engine.connect() as conn:
            result = conn.execute(text(f"SELECT {expr} AS latest FROM {table}"))
            row = result.fetchone()
    except Exception as e:
        raise LatestDateQueryError(f"could not query {table}: {e}") from e

    if row and row[0]:
        return str(row[0])
    # Successful query, genuinely empty table — only here is the epoch
    # fallback correct.
    return FALLBACK_DATE


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Latest stored date for a source.")
    parser.add_argument("source")
    parser.add_argument("--lookback-days", type=int, default=0)
    args = parser.parse_args()
    if args.lookback_days < 0:
        parser.error("--lookback-days must be >= 0")

    try:
        latest = get_latest_date(args.source)
    except LatestDateQueryError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(2)
    print(with_lookback(latest, args.lookback_days))
