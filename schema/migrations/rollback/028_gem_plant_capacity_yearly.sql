-- Rollback for migration 028. The table itself belongs to plant-data's
-- fetch_gem.py and stays; only the tracker's read access and the record go.
\set ON_ERROR_STOP on
BEGIN;
REVOKE SELECT ON public.gem_plant_capacity_yearly FROM dashboard_ro;
DELETE FROM ingestion.schema_migrations WHERE version = '028';
COMMIT;
