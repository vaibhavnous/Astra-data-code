-- [DESIGN RATIONALE] Preserves each employee-to-project assignment at LINK_HK grain with direct foreign keys to employee and project dimensions. Project role and start date are relationship-level attributes.
-- Astra incremental fact: merge by declared grain
WITH fact_source AS (
    WITH
    base_src AS (
        SELECT * FROM {{ ref('LINK_EMPLOYEE_PROJECT') }}
    ),
    src_1 AS (
        SELECT * FROM {{ ref('SAT_LINK_EMPLOYEE_PROJECT') }}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY "LINK_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
        ) = 1
    )
    SELECT
        base_src."LINK_HK" AS "EMPLOYEE_PROJECT_LINK_HK",
        base_src."EMPLOYEE_HUB_HK" AS "EMPLOYEE_HK",
        base_src."PROJECT_HUB_HK" AS "PROJECT_HK",
        src_1."PROJECT_ROLE" AS "PROJECT_ROLE",
        TRY_CAST(src_1."START_DATE" AS DATE) AS "START_DATE",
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
    source_row."EMPLOYEE_PROJECT_LINK_HK" AS "EMPLOYEE_PROJECT_LINK_HK",
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."PROJECT_HK" AS "PROJECT_HK",
    source_row."PROJECT_ROLE" AS "PROJECT_ROLE",
    source_row."START_DATE" AS "START_DATE",
    source_row."RELATIONSHIP_ACTIVE_FLAG" AS "RELATIONSHIP_ACTIVE_FLAG",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    COALESCE(target_row."created_by", source_row."created_by") AS "created_by",
    source_row."modified_by" AS "modified_by",
    COALESCE(target_row."created_date", source_row."created_date") AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
LEFT JOIN {{ this }} AS target_row ON target_row."EMPLOYEE_PROJECT_LINK_HK" = source_row."EMPLOYEE_PROJECT_LINK_HK"
WHERE target_row."EMPLOYEE_PROJECT_LINK_HK" IS NULL
    OR source_row."EMPLOYEE_HK" IS DISTINCT FROM target_row."EMPLOYEE_HK"
    OR source_row."PROJECT_HK" IS DISTINCT FROM target_row."PROJECT_HK"
    OR source_row."PROJECT_ROLE" IS DISTINCT FROM target_row."PROJECT_ROLE"
    OR source_row."START_DATE" IS DISTINCT FROM target_row."START_DATE"
    OR source_row."RELATIONSHIP_ACTIVE_FLAG" IS DISTINCT FROM target_row."RELATIONSHIP_ACTIVE_FLAG"
{% else %}
SELECT
    source_row."EMPLOYEE_PROJECT_LINK_HK" AS "EMPLOYEE_PROJECT_LINK_HK",
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."PROJECT_HK" AS "PROJECT_HK",
    source_row."PROJECT_ROLE" AS "PROJECT_ROLE",
    source_row."START_DATE" AS "START_DATE",
    source_row."RELATIONSHIP_ACTIVE_FLAG" AS "RELATIONSHIP_ACTIVE_FLAG",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    source_row."created_by" AS "created_by",
    source_row."modified_by" AS "modified_by",
    source_row."created_date" AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
{% endif %}
