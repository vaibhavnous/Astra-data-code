-- [DESIGN RATIONALE] Preserves the employee-to-department relationship at LINK_HK grain with direct foreign keys to both conformed dimensions. Manager name describes the relationship and remains on this fact.
-- Astra incremental fact: merge by declared grain
WITH fact_source AS (
    WITH
    base_src AS (
        SELECT * FROM {{ ref('LINK_EMPLOYEE_DEPARTMENT') }}
    ),
    src_1 AS (
        SELECT * FROM {{ ref('SAT_LINK_EMPLOYEE_DEPARTMENT') }}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY "LINK_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
        ) = 1
    )
    SELECT
        base_src."LINK_HK" AS "EMPLOYEE_DEPARTMENT_LINK_HK",
        base_src."EMPLOYEE_HUB_HK" AS "EMPLOYEE_HK",
        base_src."DEPARTMENT_HUB_HK" AS "DEPARTMENT_HK",
        src_1."MANAGER_NAME" AS "MANAGER_NAME",
        TRY_CAST(base_src."LINK_HK" AS NUMBER(1,0)) AS "RELATIONSHIP_ACTIVE_FLAG",
        {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
        CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM base_src
    LEFT JOIN src_1 ON base_src."LINK_HK" = src_1."LINK_HK"
)
{% if astra_is_incremental() %}
SELECT
    source_row."EMPLOYEE_DEPARTMENT_LINK_HK" AS "EMPLOYEE_DEPARTMENT_LINK_HK",
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."DEPARTMENT_HK" AS "DEPARTMENT_HK",
    source_row."MANAGER_NAME" AS "MANAGER_NAME",
    source_row."RELATIONSHIP_ACTIVE_FLAG" AS "RELATIONSHIP_ACTIVE_FLAG",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    COALESCE(target_row."created_by", source_row."created_by") AS "created_by",
    source_row."modified_by" AS "modified_by",
    COALESCE(target_row."created_date", source_row."created_date") AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
LEFT JOIN {{ this }} AS target_row ON target_row."EMPLOYEE_DEPARTMENT_LINK_HK" = source_row."EMPLOYEE_DEPARTMENT_LINK_HK"
WHERE target_row."EMPLOYEE_DEPARTMENT_LINK_HK" IS NULL
    OR source_row."EMPLOYEE_HK" IS DISTINCT FROM target_row."EMPLOYEE_HK"
    OR source_row."DEPARTMENT_HK" IS DISTINCT FROM target_row."DEPARTMENT_HK"
    OR source_row."MANAGER_NAME" IS DISTINCT FROM target_row."MANAGER_NAME"
    OR source_row."RELATIONSHIP_ACTIVE_FLAG" IS DISTINCT FROM target_row."RELATIONSHIP_ACTIVE_FLAG"
{% else %}
SELECT
    source_row."EMPLOYEE_DEPARTMENT_LINK_HK" AS "EMPLOYEE_DEPARTMENT_LINK_HK",
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."DEPARTMENT_HK" AS "DEPARTMENT_HK",
    source_row."MANAGER_NAME" AS "MANAGER_NAME",
    source_row."RELATIONSHIP_ACTIVE_FLAG" AS "RELATIONSHIP_ACTIVE_FLAG",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    source_row."created_by" AS "created_by",
    source_row."modified_by" AS "modified_by",
    source_row."created_date" AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
{% endif %}
