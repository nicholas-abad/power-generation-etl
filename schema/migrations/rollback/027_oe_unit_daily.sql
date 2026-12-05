-- Rollback for migration 027. No CASCADE.
\set ON_ERROR_STOP on
BEGIN;
DROP VIEW IF EXISTS public.oe_unit_weekly;
DROP MATERIALIZED VIEW IF EXISTS public.mv_oe_unit_daily;
DELETE FROM ingestion.schema_migrations WHERE version = '027';
COMMIT;
