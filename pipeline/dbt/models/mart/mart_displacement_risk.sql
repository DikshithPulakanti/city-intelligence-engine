/*
  mart_displacement_risk
  ──────────────────────
  Computes a composite displacement-risk score per (h3_cell, week) as a
  weighted sum of four normalised indicators.

  Weights (sum to 1.0):
    0.35  new_permit_count       — construction pressure
    0.25  avg_permit_cost        — investment intensity
    0.25  (1 - avg_inspection)   — neighbourhood decline signal (inverted)
    0.15  complaint_count        — resident stress signal

  Normalisation: min-max across the entire dataset (not per-week).
  Final score is clamped to [0.0, 1.0].
*/

WITH base AS (
    SELECT
        h3_cell,
        week,
        city,
        borough,
        COALESCE(new_permit_count,    0)                            AS new_permit_count,
        COALESCE(avg_permit_cost,     0)                            AS avg_permit_cost,
        COALESCE(avg_inspection_score, 0)                           AS avg_inspection_score,
        COALESCE(complaint_count,     0)                            AS complaint_count
    FROM {{ ref('mart_neighborhood_pulse') }}
),

-- Global min/max for each indicator (computed once over the full dataset)
global_stats AS (
    SELECT
        MIN(new_permit_count)       AS min_permit_cnt,
        MAX(new_permit_count)       AS max_permit_cnt,
        MIN(avg_permit_cost)        AS min_permit_cost,
        MAX(avg_permit_cost)        AS max_permit_cost,
        MIN(avg_inspection_score)   AS min_inspection,
        MAX(avg_inspection_score)   AS max_inspection,
        MIN(complaint_count)        AS min_complaint_cnt,
        MAX(complaint_count)        AS max_complaint_cnt
    FROM base
),

normalised AS (
    SELECT
        b.h3_cell,
        b.week,
        b.city,
        b.borough,

        -- Normalise each indicator; guard against zero-range (all values equal)
        (b.new_permit_count - g.min_permit_cnt)
            / NULLIF(g.max_permit_cnt    - g.min_permit_cnt, 0)     AS n_permit_count,

        (b.avg_permit_cost  - g.min_permit_cost)
            / NULLIF(g.max_permit_cost   - g.min_permit_cost, 0)    AS n_permit_cost,

        (b.avg_inspection_score - g.min_inspection)
            / NULLIF(g.max_inspection    - g.min_inspection, 0)     AS n_inspection,

        (b.complaint_count  - g.min_complaint_cnt)
            / NULLIF(g.max_complaint_cnt - g.min_complaint_cnt, 0)  AS n_complaint_count

    FROM base b
    CROSS JOIN global_stats g
),

scored AS (
    SELECT
        h3_cell,
        week,
        city,
        borough,

        -- Weighted composite; null-safe via COALESCE on each normalised term
        GREATEST(0.0, LEAST(1.0,
              0.35 * COALESCE(n_permit_count,         0.0)
            + 0.25 * COALESCE(n_permit_cost,          0.0)
            + 0.25 * (1.0 - COALESCE(n_inspection,   0.0))
            + 0.15 * COALESCE(n_complaint_count,      0.0)
        ))                                                          AS displacement_risk_score

    FROM normalised
)

SELECT * FROM scored
