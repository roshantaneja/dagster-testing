{{ config(materialized='table') }}

SELECT
    filename_stem,
    source_path,
    TRIM(content)         AS content,
    LENGTH(TRIM(content)) AS char_count,
    ingested_at
FROM {{ source('raw', 'documents') }}
