-- Migration 028: let the tracker read each plant's coal capacity per year.
--
-- plant-data's scripts/fetch_gem.py writes public.gem_plant_capacity_yearly
-- (gem_location_id, year, capacity_mw, coal_units) next to gem_units: the coal
-- (GCPT) capacity running at a plant in each year since 2018, so a past month's
-- capacity factor divides by the units running then, not by today's
-- (tracker #59: Satpura read 190% in January 2019 on today's 500 MW; 1,330 MW
-- ran then). Like the other gem_* tables it is swapped by plant-data with its
-- grants kept, so this migration only grants it and records itself; the
-- surface check expects the table once 028 is recorded.
--
-- Deploy order: after `fetch_gem.py --plant-capacity-only` (or a full fetch)
-- has created the table.
--
-- Usage: psql "$DIRECT_DATABASE_URL" -v ON_ERROR_STOP=1 \
--          -f schema/migrations/028_gem_plant_capacity_yearly.sql
--
-- Rollback: schema/migrations/rollback/028_gem_plant_capacity_yearly.sql.

\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF to_regclass('public.gem_plant_capacity_yearly') IS NULL THEN
        RAISE EXCEPTION 'gem_plant_capacity_yearly missing: run plant-data scripts/fetch_gem.py --plant-capacity-only first';
    END IF;
    IF (SELECT count(DISTINCT gem_location_id) FROM public.gem_plant_capacity_yearly) < 2000 THEN
        RAISE EXCEPTION 'gem_plant_capacity_yearly looks incomplete (expected over 2,000 coal plants)';
    END IF;
END $$;

GRANT SELECT ON public.gem_plant_capacity_yearly TO dashboard_ro;

INSERT INTO ingestion.schema_migrations (version, notes) VALUES
    ('028', 'gem_plant_capacity_yearly (written by plant-data fetch_gem.py): coal capacity running per GEM plant and year; readable by dashboard_ro')
ON CONFLICT (version) DO NOTHING;

\ir ../checks/dashboard_ro_surface.sql

COMMIT;
