-- Astra incremental fact: merge by declared grain
WITH fact_source AS (
    WITH
    anchor AS (SELECT * FROM {{ ref('LINK_EMPLOYEE_SALARY') }}),
    sat_1 AS (
        SELECT * FROM {{ ref('SAT_LINK_EMPLOYEE_SALARY') }}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY "LINK_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
        ) = 1
    )
    SELECT
        anchor."LINK_HK" AS "LINK_HK",
        anchor."SALARY_HUB_HK" AS "SALARY_HUB_HK",
        anchor."EMPLOYEE_HUB_HK" AS "EMPLOYEE_HUB_HK",
        anchor."LDTS" AS "LDTS",
        anchor."RSRC" AS "RSRC",
        sat_1."BASIC_SALARY" AS "BASIC_SALARY",
        sat_1."BONUS" AS "BONUS",
        {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
        CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM anchor
    LEFT JOIN sat_1 ON anchor."LINK_HK" = sat_1."LINK_HK"
)
{% if astra_is_incremental() %}
SELECT
    source_row."LINK_HK" AS "LINK_HK",
    source_row."SALARY_HUB_HK" AS "SALARY_HUB_HK",
    source_row."EMPLOYEE_HUB_HK" AS "EMPLOYEE_HUB_HK",
    source_row."LDTS" AS "LDTS",
    source_row."RSRC" AS "RSRC",
    source_row."BASIC_SALARY" AS "BASIC_SALARY",
    source_row."BONUS" AS "BONUS",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    COALESCE(target_row."created_by", source_row."created_by") AS "created_by",
    source_row."modified_by" AS "modified_by",
    COALESCE(target_row."created_date", source_row."created_date") AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
LEFT JOIN {{ this }} AS target_row ON target_row."LINK_HK" = source_row."LINK_HK"
WHERE target_row."LINK_HK" IS NULL
    OR source_row."SALARY_HUB_HK" IS DISTINCT FROM target_row."SALARY_HUB_HK"
    OR source_row."EMPLOYEE_HUB_HK" IS DISTINCT FROM target_row."EMPLOYEE_HUB_HK"
    OR source_row."LDTS" IS DISTINCT FROM target_row."LDTS"
    OR source_row."RSRC" IS DISTINCT FROM target_row."RSRC"
    OR source_row."BASIC_SALARY" IS DISTINCT FROM target_row."BASIC_SALARY"
    OR source_row."BONUS" IS DISTINCT FROM target_row."BONUS"
{% else %}
SELECT
    source_row."LINK_HK" AS "LINK_HK",
    source_row."SALARY_HUB_HK" AS "SALARY_HUB_HK",
    source_row."EMPLOYEE_HUB_HK" AS "EMPLOYEE_HUB_HK",
    source_row."LDTS" AS "LDTS",
    source_row."RSRC" AS "RSRC",
    source_row."BASIC_SALARY" AS "BASIC_SALARY",
    source_row."BONUS" AS "BONUS",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    source_row."created_by" AS "created_by",
    source_row."modified_by" AS "modified_by",
    source_row."created_date" AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
{% endif %}
