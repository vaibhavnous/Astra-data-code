-- [DESIGN RATIONALE] Conformed static date dimension is introduced because FACT_EMPLOYEE_SALARY is effective-dated. The dimension is keyed by the governed EFFECTIVE_DATE business date from Silver and can be reused by date-based facts without putting DATE columns directly into fact grain definitions.
WITH
base_src AS (
    SELECT * FROM {{ ref('SAT_SALARY') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "HUB_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
    ) = 1
)
SELECT
    TRY_CAST(TO_CHAR(base_src."EFFECTIVE_DATE", 'YYYYMMDD') AS NUMBER) AS "DATE_SK",
    TRY_CAST(base_src."EFFECTIVE_DATE" AS DATE) AS "DATE_VALUE",
    {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
    CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
    CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
FROM base_src
