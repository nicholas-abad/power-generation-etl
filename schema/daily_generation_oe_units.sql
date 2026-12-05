-- Daily and weekly coal generation for Australia per unit (migration 027).
--
-- Where migration 022 is applied, the tracker places Australian plants through
-- unit_gem_map, unit by unit (plant_key = facility_name, unit_key = unit_code,
-- e.g. Bayswater / BW01), reading gem_unit_monthly's Open Electricity branch
-- over mv_oe_all_fuels_unit_monthly. mv_oe_plant_daily (024) has one row per
-- facility and fueltech, so it cannot be matched to that map; this view has the
-- map's keys.
--
-- Same rows as gem_unit_monthly's coal months: injection only, coal fueltechs.
-- The source rows are daily energy per unit stamped at network-local midnight,
-- so a day is the network-local date (as mv_oe_plant_daily and the monthly
-- view's local months). Open Electricity does not say whether a day is
-- complete, so completeness is always unknown.
--
-- Example: one row of ingestion.oe_unit_generation_all_fuels, Bayswater BW01,
-- injection, coal_black, stamped 2025-03-04 00:00 AEST with 12,345 MWh, becomes
-- (day 2025-03-04, facility_name 'Bayswater', unit_code 'BW01', 12,345 MWh).

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_oe_unit_daily AS
SELECT
    (TO_TIMESTAMP(timestamp_ms / 1000.0) AT TIME ZONE
        CASE network_code WHEN 'WEM' THEN 'Australia/Perth' ELSE 'Australia/Brisbane' END
    )::date AS day,
    network_code,
    facility_name,
    unit_code,
    MAX(fueltech) AS fueltech,
    SUM(energy_mwh) AS generation_mwh,
    COUNT(*) AS observation_count,
    1440 AS covered_minutes,
    'unknown'::text AS completeness
FROM ingestion.oe_unit_generation_all_fuels
WHERE direction = 'injection' AND fueltech IN ('coal_black', 'coal_brown')
GROUP BY 1, 2, 3, 4;

-- One row per unit and day: a unit stored under two facility names would make
-- two rows and fail the index (and the refresh) instead of splitting the unit.
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_oe_unit_daily
ON mv_oe_unit_daily (network_code, unit_code, day);
CREATE INDEX IF NOT EXISTS ix_mv_oe_unit_daily_day ON mv_oe_unit_daily (day);
CREATE INDEX IF NOT EXISTS ix_mv_oe_unit_daily_facility ON mv_oe_unit_daily (facility_name);

CREATE OR REPLACE VIEW oe_unit_weekly AS
SELECT DATE_TRUNC('week', day)::date AS week_start, network_code, facility_name, unit_code,
       MAX(fueltech) AS fueltech,
       SUM(generation_mwh) AS generation_mwh,
       COUNT(*) AS days_reported,
       COUNT(*) FILTER (WHERE completeness = 'complete') AS days_complete,
       LEAST(7, (SELECT MAX(day) FROM mv_oe_unit_daily) - DATE_TRUNC('week', day)::date + 1) AS days_in_period,
       COUNT(*) FILTER (WHERE completeness = 'complete') = 7 AS is_complete
FROM mv_oe_unit_daily
GROUP BY 1, 2, 3, 4;
