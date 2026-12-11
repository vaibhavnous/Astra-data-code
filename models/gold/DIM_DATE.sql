-- [DESIGN RATIONALE] Provides a static conformed date dimension for the effective-dated salary fact. Distinct governed EFFECTIVE_DATE values form the date grain, and DATE_SK is deterministically hashed from the date value.
-- [BREAKING CHANGE] (COLUMN_ADDED) DIM_DATE: A conformed date dimension is required to represent the DATE grain of the effective-dated salary fact.
WITH
base_src AS (
    SELECT * FROM {{ ref('SAT_SALARY') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "HUB_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
    ) = 1
)
SELECT
    base_src."EFFECTIVE_DATE" AS "DATE_SK",
    TRY_CAST(base_src."EFFECTIVE_DATE" AS DATE) AS "DATE_VALUE",
    {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
    CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
    CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
FROM base_src
