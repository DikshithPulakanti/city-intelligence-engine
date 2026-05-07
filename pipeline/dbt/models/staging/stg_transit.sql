/*
  stg_transit
  ───────────
  Aggregates transit stops to the H3-cell level.
  Unnests the route_ids JSON array to count distinct routes per cell,
  then computes a 0-1 normalised transit coverage score.
*/

WITH stops AS (
    SELECT
        stop_id,
        h3_cell,
        city,
        ingestion_timestamp,
        -- route_ids is stored as a JSON array string, e.g. '["A","C","E"]'
        CASE
            WHEN route_ids IS NOT NULL AND TRIM(route_ids) NOT IN ('', '[]', 'null')
            THEN from_json(route_ids, '["VARCHAR"]')
            ELSE []::VARCHAR[]
        END                                                         AS route_ids_arr

    FROM {{ source('raw', 'transit_stops') }}
    WHERE h3_cell IS NOT NULL
),

unnested AS (
    SELECT
        s.h3_cell,
        s.stop_id,
        s.city,
        s.ingestion_timestamp,
        TRIM(route_id)                                              AS route_id
    FROM stops s,
         UNNEST(s.route_ids_arr) AS t(route_id)
    WHERE TRIM(route_id) <> ''
),

per_cell AS (
    SELECT
        h3_cell,
        COUNT(DISTINCT stop_id)                                     AS stop_count,
        COUNT(DISTINCT route_id)                                    AS route_count,
        ANY_VALUE(city)                                             AS city,
        MAX(ingestion_timestamp)                                    AS ingestion_timestamp

    FROM unnested
    GROUP BY h3_cell
),

with_coverage AS (
    SELECT
        *,
        route_count::DOUBLE
            / NULLIF(MAX(route_count) OVER (), 0)                   AS transit_coverage_score

    FROM per_cell
)

SELECT * FROM with_coverage
