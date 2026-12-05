"""Refresh all materialized views after data loads.

Usage:
    python src/refresh_views.py [--source <source>]

Without --source, refreshes ALL materialized views.
With --source, refreshes only views for that source.
"""

import os
import sys
import time

from dotenv import load_dotenv
from loguru import logger
from sqlalchemy import create_engine, text

import fuel_groups


# Source → list of materialized views to refresh.
# `mv_<source>_row_counts` powers the dashboard's /data-quality coverage matrix.
# Since migration 005 every source the dashboard shows has a plant-month view,
# so its read-only role never reads a raw generation table. Climate TRACE has no
# row-count view on purpose: /data-quality tracks metered sources only.
# The per-fuel aggregate views (mv_<source>_monthly) were dropped by
# migration 006; the dashboard reads only *_plant_monthly and *_row_counts.
SOURCE_VIEWS = {
    "eia": ["mv_eia_unit_monthly", "mv_eia_row_counts"],
    "entsoe": [
        "mv_entsoe_plant_monthly",
        "mv_entsoe_unit_monthly",
        "mv_entsoe_row_counts",
        "mv_entsoe_plant_daily",  # migration 024
    ],
    "ons": [
        "mv_ons_plant_monthly",
        "mv_ons_row_counts",
        "mv_ons_individual_plant_monthly",  # migration 017; ETL-only for now
        "mv_ons_plant_daily",  # migration 024
    ],
    "npp": [
        "mv_npp_plant_monthly",
        "mv_npp_unit_monthly",
        "mv_npp_row_counts",
        "mv_npp_unit_daily",  # migration 024
    ],
    "oe": [
        "mv_oe_plant_monthly",
        "mv_oe_row_counts",
        "mv_oe_plant_daily",
    ],  # daily: 024
    "occto": [
        "mv_occto_plant_monthly",
        "mv_occto_unit_monthly",
        "mv_occto_row_counts",
        "mv_occto_unit_daily",  # migration 025
    ],
    "chile": [
        "mv_chile_plant_monthly",
        "mv_chile_row_counts",
        "mv_chile_fuel_group_monthly",  # migration 026
        "mv_chile_plant_daily",  # migration 024
    ],
    "climatetrace": ["mv_climatetrace_coal_monthly"],
}

ALL_VIEWS = [v for views in SOURCE_VIEWS.values() for v in views]
# Created by a migration that may not be applied yet. Skipped while the
# migration is not in ingestion.schema_migrations; once it is, a missing view is
# an error (a dropped view must not be silently skipped).
MIGRATION_VIEWS = {
    "mv_entsoe_unit_monthly": "018",
    "mv_entsoe_plant_daily": "024",
    "mv_ons_plant_daily": "024",
    "mv_chile_plant_daily": "024",
    "mv_npp_unit_daily": "024",
    "mv_oe_plant_daily": "024",
    "mv_occto_unit_daily": "025",
    "mv_chile_fuel_group_monthly": "026",
    "mv_oe_unit_daily": "027",
}
# Views grouped by config/fuel-groups.json: the groups are synced from the
# file, and an unmapped source label fails, before the view is refreshed.
FUEL_GROUP_VIEWS = {"mv_chile_fuel_group_monthly": "CHILE"}
LEDGER = "ingestion.schema_migrations"
DAILY_WORK_MEM = "256MB"


def migration_view_action(recorded: bool, exists: bool) -> str:
    """'refresh', 'skip' (migration not applied) or 'fail' (applied, view missing)."""
    if exists:
        return "refresh"
    return "fail" if recorded else "skip"


def migration_view_state(view: str, scalar) -> str:
    """migration_view_action for ``view``, asking the database through
    ``scalar(sql, value)``, which runs a one-value query with one parameter
    written ``%s`` and returns its result. A database without the ledger table
    counts as "not recorded"."""
    version = MIGRATION_VIEWS[view]
    exists = scalar("SELECT to_regclass(%s) IS NOT NULL", f"public.{view}")
    recorded = bool(scalar("SELECT to_regclass(%s) IS NOT NULL", LEDGER)) and bool(
        scalar(f"SELECT EXISTS (SELECT 1 FROM {LEDGER} WHERE version = %s)", version)
    )
    action = migration_view_action(recorded, exists)
    if action == "fail":
        raise RuntimeError(f"migration {version} is recorded but {view} does not exist")
    return action


def sqlalchemy_scalar(conn):
    """``scalar`` for migration_view_state over a SQLAlchemy connection."""
    return lambda sql, value: conn.execute(
        text(sql.replace("%s", ":p")), {"p": value}
    ).scalar()


def psycopg2_scalar(cursor):
    """``scalar`` for migration_view_state over a psycopg2 cursor."""

    def scalar(sql, value):
        cursor.execute(sql, (value,))
        return cursor.fetchone()[0]

    return scalar


def installed_migration_views(cursor, views: list[str]) -> list[str]:
    """The views of ``views`` to refresh now, for the psycopg2 rebuild tools."""
    scalar = psycopg2_scalar(cursor)
    return [v for v in views if migration_view_state(v, scalar) == "refresh"]


# Views that exist only where their migration has been applied (staging
# pilots). Refreshed only on request (`--source <name>`), never by the
# default all-views refresh the weekly job runs, so a database without the
# migration still refreshes cleanly.
STAGING_VIEWS = {
    "chile_all_fuels": ["mv_chile_all_fuels_plant_monthly"],  # migration 019
    "oe_all_fuels": [
        "mv_oe_all_fuels_unit_monthly",  # migration 022
        "mv_oe_unit_daily",  # migration 027
    ],
}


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


def refresh_views(views: list[str]) -> bool:
    engine = create_engine(get_connection_url())
    success = True

    for view in views:
        start = time.time()
        logger.info(f"Refreshing {view}...")
        try:
            with engine.connect() as conn:
                if view in MIGRATION_VIEWS and (
                    migration_view_state(view, sqlalchemy_scalar(conn)) == "skip"
                ):
                    logger.warning(
                        f"Skipping {view}: migration {MIGRATION_VIEWS[view]} not applied"
                    )
                    continue
                # The view queries bucket by date_trunc('month',
                # to_timestamp(...)), which follows the session TimeZone.
                # Pin UTC so a refresh from any client bucket-matches the
                # cluster default (GMT) the views were built under.
                conn.execute(text("SET TIME ZONE 'UTC'"))
                if view in FUEL_GROUP_VIEWS:
                    fuel_groups.sync(conn)
                    unknown = fuel_groups.unmapped(conn, FUEL_GROUP_VIEWS[view])
                    if unknown:
                        raise RuntimeError(
                            f"{FUEL_GROUP_VIEWS[view]} fuel labels missing from "
                            f"config/fuel-groups.json: {unknown}"
                        )
                if view.endswith("_daily"):
                    # Day-grain views aggregate the raw tables (ENTSO-E ~56M rows);
                    # production's default 4 MB work_mem spills them to disk.
                    conn.execute(text(f"SET work_mem = '{DAILY_WORK_MEM}'"))
                conn.execute(text(f"REFRESH MATERIALIZED VIEW CONCURRENTLY {view}"))
                conn.commit()
            elapsed = time.time() - start
            logger.success(f"Refreshed {view} in {elapsed:.1f}s")
        except Exception as e:
            logger.error(f"Failed to refresh {view}: {e}")
            success = False

    return success


if __name__ == "__main__":
    load_dotenv()
    source = None
    if "--source" in sys.argv:
        idx = sys.argv.index("--source")
        if idx + 1 < len(sys.argv):
            source = sys.argv[idx + 1]

    known = {**SOURCE_VIEWS, **STAGING_VIEWS}
    if source:
        if source not in known:
            logger.error(f"Unknown source: {source}. Valid: {', '.join(known)}")
            sys.exit(1)
        views = known[source]
        logger.info(f"Refreshing views for {source}: {views}")
    else:
        views = ALL_VIEWS
        logger.info(f"Refreshing all {len(views)} materialized views")

    ok = refresh_views(views)
    sys.exit(0 if ok else 1)
