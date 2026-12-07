-- Check: the dashboard's read-only role can SELECT exactly the intended
-- relations and nothing else. THE canonical list of what the dashboard may
-- read lives here — migrations that add or remove a view edit this file.
--
-- Read-only and safe to run any time (no BEGIN, no DDL, no password). Fails
-- with a non-zero exit under ON_ERROR_STOP if the surface has drifted; skips
-- with a NOTICE if the role does not exist yet (so the weekly workflow can
-- carry this check before migration 004 is applied).
--
-- Run by:
--   * migration 004 (via \ir) right after it grants,
--   * the weekly workflow (job check-dashboard-ro-surface) after every load
--     and after the plant_crosswalk rebuild — the rebuild swaps the table
--     via DROP + RENAME, which is exactly how a grant silently disappears.
--
-- Usage:
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f schema/checks/dashboard_ro_surface.sql

DO $$
DECLARE
  expected TEXT[] := ARRAY[
    -- reference tables maintained by data/plant-data (swapped via DROP + RENAME,
    -- so they cannot be wrapped in views; ~4 MB total)
    'public.plant_crosswalk', 'public.eia_generator_info', 'public.gcpt_coal_metadata',
    -- India's GEM identity at unit grain (plant-data; view re-created on each swap)
    'public.npp_unit_gem_map', 'public.npp_gem_unit_monthly',
    -- every other source's units placed at GEM, one shape (plant-data unit_gem_map;
    -- view re-created on each swap; US rows first)
    'public.unit_gem_map', 'public.gem_unit_monthly',
    -- plant-month materialized views
    'public.mv_entsoe_plant_monthly', 'public.mv_npp_plant_monthly',
    'public.mv_npp_unit_monthly', 'public.mv_occto_unit_monthly',
    'public.mv_ons_plant_monthly', 'public.mv_occto_plant_monthly',
    'public.mv_chile_plant_monthly',
    'public.mv_eia_unit_monthly', 'public.mv_oe_plant_monthly',       -- 005
    'public.mv_climatetrace_coal_monthly',                              -- 005
    -- GEM reference tables (007): GEM's API mirrored by plant-data's fetch_gem.py
    'public.gem_locations', 'public.gem_units',
    'public.gem_unit_status_snapshots', 'public.gem_external_ids',
    -- Climate TRACE's published CT -> GEM links (016), loaded by plant-data
    'public.ct_gem_crosswalk',
    -- row-count views behind /data-quality
    'public.mv_eia_row_counts', 'public.mv_entsoe_row_counts', 'public.mv_npp_row_counts',
    'public.mv_ons_row_counts', 'public.mv_oe_row_counts', 'public.mv_occto_row_counts',
    'public.mv_chile_row_counts'];
  readable  TEXT[];
  writable  TEXT[];
  missing   TEXT[];
  extra     TEXT[];
  absent    TEXT[];
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dashboard_ro') THEN
    RAISE NOTICE 'dashboard_ro does not exist — migration 004 not applied yet; nothing to check';
    RETURN;
  END IF;

  -- Daily and weekly generation (024, 025, 027): expected once the ledger records the
  -- migration. GEM-unit daily views are not expected yet: nothing creates them;
  -- the change that adds them adds them here too.
  IF to_regclass('ingestion.schema_migrations') IS NOT NULL THEN
    IF EXISTS (SELECT 1 FROM ingestion.schema_migrations WHERE version = '024') THEN
      expected := expected || ARRAY[
        'public.mv_entsoe_plant_daily', 'public.mv_ons_plant_daily', 'public.mv_chile_plant_daily',
        'public.mv_npp_unit_daily', 'public.mv_oe_plant_daily',
        'public.entsoe_plant_weekly', 'public.ons_plant_weekly', 'public.chile_plant_weekly',
        'public.npp_unit_weekly', 'public.oe_plant_weekly'];
    END IF;
    IF EXISTS (SELECT 1 FROM ingestion.schema_migrations WHERE version = '025') THEN
      expected := expected || ARRAY['public.mv_occto_unit_daily', 'public.occto_unit_weekly'];
    END IF;
    -- Chile per fuel group (026): every fuel at the coal plants, grouped.
    IF EXISTS (SELECT 1 FROM ingestion.schema_migrations WHERE version = '026') THEN
      expected := expected || ARRAY['public.mv_chile_fuel_group_monthly'];
    END IF;
    -- Australia per unit (027, needs 022): keyed like unit_gem_map.
    IF EXISTS (SELECT 1 FROM ingestion.schema_migrations WHERE version = '027') THEN
      expected := expected || ARRAY['public.mv_oe_unit_daily', 'public.oe_unit_weekly'];
    END IF;
    -- Coal capacity per GEM plant and year (028), written by plant-data's fetch_gem.py.
    IF EXISTS (SELECT 1 FROM ingestion.schema_migrations WHERE version = '028') THEN
      expected := expected || ARRAY['public.gem_plant_capacity_yearly'];
    END IF;
  END IF;

  -- 006: the dashboard role must not see INTO the ingestion schema at all.
  IF to_regnamespace('ingestion') IS NOT NULL
     AND has_schema_privilege('dashboard_ro', 'ingestion', 'USAGE') THEN
    RAISE EXCEPTION 'dashboard_ro has USAGE on the ingestion schema';
  END IF;

  -- Every relation kind has_table_privilege understands, in every non-system
  -- schema: a grant hiding in another schema or on a sequence must show up.
  SELECT array_agg(n.nspname || '.' || c.relname ORDER BY 1)
    INTO readable
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relkind IN ('r', 'm', 'v', 'p', 'f', 'S')
    AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
    AND n.nspname NOT LIKE 'pg_temp%'
    AND has_table_privilege('dashboard_ro', c.oid, 'SELECT');

  SELECT array_agg(n.nspname || '.' || c.relname ORDER BY 1)
    INTO writable
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relkind IN ('r', 'm', 'v', 'p', 'f', 'S')
    AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
    AND n.nspname NOT LIKE 'pg_temp%'
    AND has_table_privilege('dashboard_ro', c.oid,
          'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER');

  SELECT array_agg(e) INTO missing FROM unnest(expected) e WHERE NOT e = ANY(COALESCE(readable, '{}'));
  SELECT array_agg(r) INTO extra   FROM unnest(COALESCE(readable, '{}')) r WHERE NOT r = ANY(expected);

  IF missing IS NOT NULL THEN
    -- Distinguish "the relation is gone / was never created" (a migration not
    -- applied, or a DROP) from "it exists but the grant is gone".
    SELECT array_agg(m) INTO absent FROM unnest(missing) m WHERE to_regclass(m) IS NULL;
    IF absent IS NOT NULL THEN
      RAISE EXCEPTION 'expected relations do not exist (migration not applied, or dropped?): %', absent;
    END IF;
    RAISE EXCEPTION 'dashboard_ro CANNOT read (grant lost — a DROP/recreate or a missing GRANT?): %', missing;
  END IF;
  IF extra IS NOT NULL THEN
    RAISE EXCEPTION 'dashboard_ro can read relations outside the intended surface: %', extra;
  END IF;
  IF writable IS NOT NULL THEN
    RAISE EXCEPTION 'dashboard_ro has write privileges on: %', writable;
  END IF;
  RAISE NOTICE 'dashboard_ro surface OK: SELECT on exactly % relations, no writes', array_length(expected, 1);
END $$;
