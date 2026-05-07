/*
  mart_neighborhood_pulse
  ───────────────────────
  One row per (h3_cell, week) summarising activity across all four data domains.
  Shannon entropy of complaint-type distribution is used as a diversity signal.
*/

WITH

-- ── 311 Complaints ───────────────────────────────────────────────────────────
complaint_weekly AS (
    SELECT
        h3_cell,
        DATE_TRUNC('week', created_date)::DATE                      AS week,
        complaint_type_category,
        COUNT(*)                                                    AS type_count,
        ANY_VALUE(borough)                                          AS borough,
        ANY_VALUE(city)                                             AS city
    FROM {{ ref('stg_311_complaints') }}
    WHERE h3_cell IS NOT NULL AND created_date IS NOT NULL
    GROUP BY h3_cell, DATE_TRUNC('week', created_date)::DATE, complaint_type_category
),

complaint_totals AS (
    SELECT
        h3_cell,
        week,
        SUM(type_count)                                             AS complaint_count,
        ANY_VALUE(borough)                                          AS borough,
        ANY_VALUE(city)                                             AS city
    FROM complaint_weekly
    GROUP BY h3_cell, week
),

-- Shannon entropy H = -SUM( p * ln(p) ) over complaint-type distribution
complaint_entropy AS (
    SELECT
        cw.h3_cell,
        cw.week,
        ct.complaint_count,
        ct.borough,
        ct.city,
        -SUM(
            (cw.type_count::DOUBLE / ct.complaint_count)
            * LN(cw.type_count::DOUBLE / ct.complaint_count)
        )                                                           AS complaint_diversity_score
    FROM complaint_weekly   cw
    JOIN complaint_totals   ct
      ON cw.h3_cell = ct.h3_cell AND cw.week = ct.week
    GROUP BY cw.h3_cell, cw.week, ct.complaint_count, ct.borough, ct.city
),

-- ── Building Permits ─────────────────────────────────────────────────────────
permit_weekly AS (
    SELECT
        h3_cell,
        DATE_TRUNC('week', filing_date)::DATE                       AS week,
        COUNT(*) FILTER (WHERE job_type = 'New Building')           AS new_permit_count,
        AVG(estimated_job_costs)                                    AS avg_permit_cost
    FROM {{ ref('stg_permits') }}
    WHERE h3_cell IS NOT NULL AND filing_date IS NOT NULL
    GROUP BY h3_cell, DATE_TRUNC('week', filing_date)::DATE
),

-- ── Restaurant Inspections ────────────────────────────────────────────────────
inspection_weekly AS (
    SELECT
        h3_cell,
        DATE_TRUNC('week', inspection_date)::DATE                   AS week,
        AVG(score)                                                  AS avg_inspection_score
    FROM {{ ref('stg_inspections') }}
    WHERE h3_cell IS NOT NULL AND inspection_date IS NOT NULL
    GROUP BY h3_cell, DATE_TRUNC('week', inspection_date)::DATE
),

-- ── Transit (no weekly cadence — join on h3_cell only) ────────────────────────
transit AS (
    SELECT
        h3_cell,
        transit_coverage_score
    FROM {{ ref('stg_transit') }}
),

-- ── Union of all active (h3_cell, week) pairs ─────────────────────────────────
all_cells AS (
    SELECT h3_cell, week FROM complaint_entropy
    UNION
    SELECT h3_cell, week FROM permit_weekly
    UNION
    SELECT h3_cell, week FROM inspection_weekly
)

-- ── Final join ────────────────────────────────────────────────────────────────
SELECT
    a.h3_cell,
    a.week,

    COALESCE(c.complaint_count,        0)                           AS complaint_count,
    c.complaint_diversity_score,

    p.avg_permit_cost,
    COALESCE(p.new_permit_count,       0)                           AS new_permit_count,

    i.avg_inspection_score,

    t.transit_coverage_score                                        AS avg_transit_coverage,

    COALESCE(c.city,    i_city.city)                                AS city,
    COALESCE(c.borough, i_city.borough)                             AS borough

FROM all_cells                                                      a
LEFT JOIN complaint_entropy                                         c
       ON a.h3_cell = c.h3_cell AND a.week = c.week
LEFT JOIN permit_weekly                                             p
       ON a.h3_cell = p.h3_cell AND a.week = p.week
LEFT JOIN inspection_weekly                                         i
       ON a.h3_cell = i.h3_cell AND a.week = i.week
LEFT JOIN transit                                                   t
       ON a.h3_cell = t.h3_cell
-- Fallback city/borough from inspections staging when complaints are absent
LEFT JOIN (
    SELECT DISTINCT h3_cell, ANY_VALUE(city) AS city, ANY_VALUE(borough) AS borough
    FROM {{ ref('stg_inspections') }}
    GROUP BY h3_cell
)                                                                   i_city
       ON a.h3_cell = i_city.h3_cell
