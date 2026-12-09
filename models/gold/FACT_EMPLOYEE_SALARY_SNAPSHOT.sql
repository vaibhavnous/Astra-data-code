-- [DESIGN RATIONALE] Salary is modeled as an effective-dated employee salary snapshot fact driven by SAT_SALARY, the Silver measurement satellite. BASIC_SALARY and BONUS are semi-additive because they are balances/effective-dated amounts and should not be summed across time without a defined snapshot rule. The employee-department link is traversed to expose the conformed department foreign key directly on the salary fact, and EFFECTIVE_DATE_SK links to the conformed DIM_DATE.
-- Astra incremental fact: merge by declared grain
WITH fact_source AS (
    WITH
    base_src AS (
        SELECT * FROM {{ ref('SAT_SALARY') }}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY "HUB_HK", "EFFECTIVE_DATE", "CURRENCY" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
        ) = 1
    ),
    src_1 AS (
        SELECT * FROM {{ ref('HUB_EMPLOYEE') }}
    ),
    src_2 AS (
        SELECT * FROM {{ ref('LINK_EMPLOYEE_DEPARTMENT') }}
    )
    SELECT
        base_src."HUB_HK" AS "EMPLOYEE_HK",
        src_2."DEPARTMENT_HUB_HK" AS "DEPARTMENT_HK",
        TRY_CAST(TO_CHAR(base_src."EFFECTIVE_DATE", 'YYYYMMDD') AS NUMBER(8,0)) AS "EFFECTIVE_DATE_SK",
        TRY_CAST(src_1."ENO" AS NUMBER(38,0)) AS "ENO",
        TRY_CAST(base_src."EFFECTIVE_DATE" AS DATE) AS "EFFECTIVE_DATE",
        base_src."CURRENCY" AS "CURRENCY",
        TRY_CAST(base_src."BASIC_SALARY" AS NUMBER(18,2)) AS "BASIC_SALARY",
        TRY_CAST(base_src."BONUS" AS NUMBER(18,2)) AS "BONUS",
        {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
        CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM base_src
    LEFT JOIN src_1 ON base_src."HUB_HK" = src_1."HUB_HK"
    LEFT JOIN src_2 ON base_src."HUB_HK" = src_2."EMPLOYEE_HUB_HK"
)
{% if astra_is_incremental() %}
SELECT
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."DEPARTMENT_HK" AS "DEPARTMENT_HK",
    source_row."EFFECTIVE_DATE_SK" AS "EFFECTIVE_DATE_SK",
    source_row."ENO" AS "ENO",
    source_row."EFFECTIVE_DATE" AS "EFFECTIVE_DATE",
    source_row."CURRENCY" AS "CURRENCY",
    source_row."BASIC_SALARY" AS "BASIC_SALARY",
    source_row."BONUS" AS "BONUS",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    COALESCE(target_row."created_by", source_row."created_by") AS "created_by",
    source_row."modified_by" AS "modified_by",
    COALESCE(target_row."created_date", source_row."created_date") AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
LEFT JOIN {{ this }} AS target_row ON target_row."EMPLOYEE_HK" = source_row."EMPLOYEE_HK" AND target_row."DEPARTMENT_HK" = source_row."DEPARTMENT_HK" AND target_row."EFFECTIVE_DATE_SK" = source_row."EFFECTIVE_DATE_SK" AND target_row."EFFECTIVE_DATE" = source_row."EFFECTIVE_DATE" AND target_row."CURRENCY" = source_row."CURRENCY"
WHERE target_row."EMPLOYEE_HK" IS NULL
    OR source_row."ENO" IS DISTINCT FROM target_row."ENO"
    OR source_row."BASIC_SALARY" IS DISTINCT FROM target_row."BASIC_SALARY"
    OR source_row."BONUS" IS DISTINCT FROM target_row."BONUS"
{% else %}
SELECT
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."DEPARTMENT_HK" AS "DEPARTMENT_HK",
    source_row."EFFECTIVE_DATE_SK" AS "EFFECTIVE_DATE_SK",
    source_row."ENO" AS "ENO",
    source_row."EFFECTIVE_DATE" AS "EFFECTIVE_DATE",
    source_row."CURRENCY" AS "CURRENCY",
    source_row."BASIC_SALARY" AS "BASIC_SALARY",
    source_row."BONUS" AS "BONUS",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    source_row."created_by" AS "created_by",
    source_row."modified_by" AS "modified_by",
    source_row."created_date" AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
{% endif %}
