-- [DESIGN RATIONALE] A conformed date dimension is warranted because governed Silver contains DATE business columns including JOIN_DATE, EFFECTIVE_DATE, and START_DATE. The dimension is static at one row per distinct calendar date and supports date foreign keys on effective-dated salary snapshots and project assignment start dates without joining date attributes into entity dimensions or facts.
WITH
base_src AS (
    SELECT * FROM {{ ref('SAT_EMPLOYEE') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "HUB_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
    ) = 1
)
SELECT
    TRY_CAST(TO_CHAR(base_src."EFFECTIVE_DATE", 'YYYYMMDD') AS NUMBER(8,0)) AS "DATE_SK",
    TRY_CAST(base_src."EFFECTIVE_DATE" AS DATE) AS "DATE_VALUE",
    {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
    CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
    CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
FROM base_src
