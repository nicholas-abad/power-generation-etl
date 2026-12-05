-- Daily and weekly coal generation for Australia per unit (migration 027).
--
-- Where migration 022 is applied, the tracker places Australian plants through
-- unit_gem_map, unit by unit (unit_key = unit_code, e.g. BW01 at Bayswater),
-- reading gem_unit_monthly's Open Electricity branch over
-- mv_oe_all_fuels_unit_monthly, which joins on the unit code alone.
-- mv_oe_plant_daily (024) has one row per facility and fueltech, so it cannot
-- be matched to that map; this view has the unit code.
--
-- Same rows as the monthly view's coal months, so the days add up to them:
-- injection only, and a unit-month is coal when the monthly view would label it
-- coal (MAX(fueltech) over the month's injection rows, as gem_unit_monthly
-- reads it); every day of such a unit-month is kept, whatever its own label (as
-- the Japanese daily view does). The source rows are daily energy per unit
-- stamped at network-local midnight, so days and months are network-local (as
-- mv_oe_plant_daily and the monthly view). Open Electricity does not say whether
-- a day is complete, so completeness is always unknown.
--
-- One facility_name per unit, from its newest named row: the loader revises the
-- name only for the window it reloads, so after a rename older days would keep
-- the old name and split the unit into two rows per week and two display names.
--
-- Example: Bayswater BW01, injection, coal_black, stamped 2025-03-04 00:00 AEST
-- with 12,345 MWh, becomes (day 2025-03-04, facility_name 'Bayswater',
-- unit_code 'BW01', 12,345 MWh).

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_oe_unit_daily AS
WITH injection AS (
    SELECT
        (TO_TIMESTAMP(timestamp_ms / 1000.0) AT TIME ZONE
            CASE network_code WHEN 'WEM' THEN 'Australia/Perth' ELSE 'Australia/Brisbane' END
        )::date AS day,
        network_code, unit_code, fueltech, energy_mwh
    FROM ingestion.oe_unit_generation_all_fuels
    WHERE direction = 'injection'
),
coal_unit_months AS (
    SELECT network_code, unit_code, DATE_TRUNC('month', day)::date AS month
    FROM injection
    GROUP BY 1, 2, 3
    HAVING MAX(fueltech) IN ('coal_black', 'coal_brown')
),
unit_names AS (
    SELECT DISTINCT ON (network_code, unit_code) network_code, unit_code, facility_name
    FROM ingestion.oe_unit_generation_all_fuels
    WHERE facility_name IS NOT NULL
    ORDER BY network_code, unit_code, timestamp_ms DESC
)
SELECT
    i.day,
    i.network_code,
    n.facility_name,
    i.unit_code,
    MAX(i.fueltech) AS fueltech,
    SUM(i.energy_mwh) AS generation_mwh,
    COUNT(*) AS observation_count,
    1440 AS covered_minutes,
    'unknown'::text AS completeness
FROM injection i
JOIN coal_unit_months c
  ON c.network_code = i.network_code
 AND c.unit_code = i.unit_code
 AND c.month = DATE_TRUNC('month', i.day)::date
LEFT JOIN unit_names n
  ON n.network_code = i.network_code
 AND n.unit_code = i.unit_code
GROUP BY i.day, i.network_code, i.unit_code, n.facility_name;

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
