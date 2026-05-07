/*
  stg_inspections
  ───────────────
  Casts score and inspection_date, and computes a 90-day rolling average
  score per restaurant location (camis) ordered by inspection date.
*/

WITH casted AS (
    SELECT
        camis,
        dba,
        boro                                                        AS borough,
        cuisine_description,
        TRY_CAST(inspection_date AS TIMESTAMP)                      AS inspection_date,
        action,
        violation_code,
        TRY_CAST(score AS INTEGER)                                  AS score,
        grade,
        TRY_CAST(latitude  AS DOUBLE)                               AS latitude,
        TRY_CAST(longitude AS DOUBLE)                               AS longitude,
        city,
        h3_cell,
        ingestion_timestamp

    FROM {{ source('raw', 'restaurant_inspections') }}
    WHERE camis IS NOT NULL
      AND inspection_date IS NOT NULL
),

with_rolling AS (
    SELECT
        *,
        AVG(score) OVER (
            PARTITION BY camis
            ORDER BY inspection_date
            ROWS BETWEEN 89 PRECEDING AND CURRENT ROW
        )                                                           AS rolling_90d_avg_score

    FROM casted
)

SELECT * FROM with_rolling
