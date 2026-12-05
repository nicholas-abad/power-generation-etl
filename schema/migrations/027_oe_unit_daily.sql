-- Migration 027: daily and weekly coal generation for Australia per unit.
--
-- Adds public.mv_oe_unit_daily and public.oe_unit_weekly
-- (schema/daily_generation_oe_units.sql), readable by dashboard_ro, keyed like
-- unit_gem_map's Open Electricity rows (facility_name, unit_code) so the tracker
-- can show daily and weekly figures for Australian plants it places unit by unit
-- (tracker issue #46). Nothing existing changes.
--
-- Requires migration 022 (ingestion.oe_unit_generation_all_fuels) and refuses to
-- run without it.
--
-- Usage: psql "$DIRECT_DATABASE_URL" -v ON_ERROR_STOP=1 \
--          -f schema/migrations/027_oe_unit_daily.sql
--
-- Rollback: schema/migrations/rollback/027_oe_unit_daily.sql.

\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL TIME ZONE 'UTC';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM ingestion.schema_migrations WHERE version = '022') THEN
        RAISE EXCEPTION 'migration 027 needs migration 022 (ingestion.oe_unit_generation_all_fuels)';
    END IF;
END $$;

\ir ../daily_generation_oe_units.sql

ALTER MATERIALIZED VIEW public.mv_oe_unit_daily OWNER TO etl_writer;
ALTER VIEW public.oe_unit_weekly OWNER TO etl_writer;
GRANT SELECT ON public.mv_oe_unit_daily, public.oe_unit_weekly TO dashboard_ro;

INSERT INTO ingestion.schema_migrations (version, notes) VALUES
    ('027', 'Daily (materialized) and weekly (plain) coal generation per Open Electricity unit, keyed like unit_gem_map; needs 022; readable by dashboard_ro')
ON CONFLICT (version) DO NOTHING;

COMMIT;
