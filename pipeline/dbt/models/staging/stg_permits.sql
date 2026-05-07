/*
  stg_permits
  ───────────
  Normalises job_type codes, parses estimated_job_costs to DOUBLE,
  and casts filing_date.
*/

WITH cleaned AS (
    SELECT
        job_filing_number,
        TRY_CAST(filing_date AS TIMESTAMP)                          AS filing_date,

        CASE job_type
            WHEN 'NB' THEN 'New Building'
            WHEN 'A1' THEN 'Major Alteration'
            WHEN 'DM' THEN 'Demolition'
            ELSE            job_type
        END                                                         AS job_type,

        work_type,
        UPPER(borough)                                              AS borough,
        TRY_CAST(latitude  AS DOUBLE)                               AS latitude,
        TRY_CAST(longitude AS DOUBLE)                               AS longitude,

        -- Strip dollar sign, commas and trailing spaces; null if unparseable
        TRY_CAST(
            REGEXP_REPLACE(
                REGEXP_REPLACE(estimated_job_costs, '[$,]', '', 'g'),
                '\s+', '', 'g'
            ) AS DOUBLE
        )                                                           AS estimated_job_costs,

        city,
        h3_cell,
        ingestion_timestamp

    FROM {{ source('raw', 'building_permits') }}
    WHERE job_filing_number IS NOT NULL
)

SELECT * FROM cleaned
