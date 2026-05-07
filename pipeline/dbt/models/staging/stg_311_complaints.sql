/*
  stg_311_complaints
  ──────────────────
  Deduplicates raw 311 complaints (keep latest ingestion per unique_key),
  standardises complaint_type into 5 broad categories, and casts date/geo fields.
*/

WITH deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY unique_key
            ORDER BY ingestion_timestamp DESC
        ) AS _row_num
    FROM {{ source('raw', 'complaints_311') }}
    WHERE unique_key IS NOT NULL
),

cleaned AS (
    SELECT
        unique_key,
        TRY_CAST(created_date AS TIMESTAMP)                         AS created_date,

        CASE
            WHEN UPPER(complaint_type) IN (
                     'HEAT/HOT WATER', 'PLUMBING', 'PAINT/PLASTER', 'DOOR/WINDOW'
                 )                              THEN 'Housing'
            WHEN complaint_type IN (
                     'Noise - Residential', 'Noise - Commercial',
                     'Noise - Street/Sidewalk'
                 )                              THEN 'Noise'
            WHEN UPPER(complaint_type) IN (
                     'UNSANITARY CONDITION', 'DIRTY CONDITIONS', 'RODENT'
                 )                              THEN 'Sanitation'
            WHEN complaint_type IN (
                     'Street Light Condition', 'Pothole', 'Street Condition'
                 )                              THEN 'Street'
            ELSE                                     'Other'
        END                                                         AS complaint_type_category,

        complaint_type                                              AS complaint_type_raw,
        descriptor,
        incident_zip,
        TRY_CAST(latitude  AS DOUBLE)                               AS latitude,
        TRY_CAST(longitude AS DOUBLE)                               AS longitude,
        h3_cell,
        UPPER(borough)                                              AS borough,
        status,
        city,
        ingestion_timestamp

    FROM deduplicated
    WHERE _row_num = 1
)

SELECT * FROM cleaned
