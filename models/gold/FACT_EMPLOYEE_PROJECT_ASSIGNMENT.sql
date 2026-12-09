-- [DESIGN RATIONALE] Employee-project assignment is a many-to-many relationship process and is modeled as an assignment fact. Project role and start date are relationship payload attributes, so they remain on this fact rather than being added to DIM_EMPLOYEE or DIM_PROJECT. START_DATE_SK links the project assignment start date to DIM_DATE, and an explicit assignment active flag measure satisfies fact measure semantics without aggregating link rows.
-- Astra incremental fact: merge by declared grain
WITH fact_source AS (
    WITH
    base_src AS (
        SELECT * FROM {{ ref('LINK_EMPLOYEE_PROJECT') }}
    ),
    src_1 AS (
        SELECT * FROM {{ ref('SAT_LINK_EMPLOYEE_PROJECT') }}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY "LINK_HK", "START_DATE" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
        ) = 1
    ),
    src_2 AS (
        SELECT * FROM {{ ref('HUB_PROJECT') }}
    )
    SELECT
        base_src."LINK_HK" AS "EMPLOYEE_PROJECT_LINK_HK",
        base_src."EMPLOYEE_HUB_HK" AS "EMPLOYEE_HK",
        base_src."PROJECT_HUB_HK" AS "PROJECT_HK",
        TRY_CAST(TO_CHAR(src_1."START_DATE", 'YYYYMMDD') AS NUMBER(8,0)) AS "START_DATE_SK",
        TRY_CAST(src_2."PROJECT_ID" AS NUMBER(38,0)) AS "PROJECT_ID",
        src_1."PROJECT_ROLE" AS "PROJECT_ROLE",
        TRY_CAST(src_1."START_DATE" AS DATE) AS "START_DATE",
        TRY_CAST(base_src."LINK_HK" AS NUMBER(1,0)) AS "ASSIGNMENT_ACTIVE_FLAG",
        {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
        CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM base_src
    LEFT JOIN src_1 ON base_src."LINK_HK" = src_1."LINK_HK"
    LEFT JOIN src_2 ON base_src."PROJECT_HUB_HK" = src_2."HUB_HK"
)
{% if astra_is_incremental() %}
SELECT
    source_row."EMPLOYEE_PROJECT_LINK_HK" AS "EMPLOYEE_PROJECT_LINK_HK",
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."PROJECT_HK" AS "PROJECT_HK",
    source_row."START_DATE_SK" AS "START_DATE_SK",
    source_row."PROJECT_ID" AS "PROJECT_ID",
    source_row."PROJECT_ROLE" AS "PROJECT_ROLE",
    source_row."START_DATE" AS "START_DATE",
    source_row."ASSIGNMENT_ACTIVE_FLAG" AS "ASSIGNMENT_ACTIVE_FLAG",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    COALESCE(target_row."created_by", source_row."created_by") AS "created_by",
    source_row."modified_by" AS "modified_by",
    COALESCE(target_row."created_date", source_row."created_date") AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
LEFT JOIN {{ this }} AS target_row ON target_row."EMPLOYEE_HK" = source_row."EMPLOYEE_HK" AND target_row."PROJECT_HK" = source_row."PROJECT_HK" AND target_row."START_DATE_SK" = source_row."START_DATE_SK" AND target_row."START_DATE" = source_row."START_DATE"
WHERE target_row."EMPLOYEE_HK" IS NULL
    OR source_row."EMPLOYEE_PROJECT_LINK_HK" IS DISTINCT FROM target_row."EMPLOYEE_PROJECT_LINK_HK"
    OR source_row."PROJECT_ID" IS DISTINCT FROM target_row."PROJECT_ID"
    OR source_row."PROJECT_ROLE" IS DISTINCT FROM target_row."PROJECT_ROLE"
    OR source_row."ASSIGNMENT_ACTIVE_FLAG" IS DISTINCT FROM target_row."ASSIGNMENT_ACTIVE_FLAG"
{% else %}
SELECT
    source_row."EMPLOYEE_PROJECT_LINK_HK" AS "EMPLOYEE_PROJECT_LINK_HK",
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."PROJECT_HK" AS "PROJECT_HK",
    source_row."START_DATE_SK" AS "START_DATE_SK",
    source_row."PROJECT_ID" AS "PROJECT_ID",
    source_row."PROJECT_ROLE" AS "PROJECT_ROLE",
    source_row."START_DATE" AS "START_DATE",
    source_row."ASSIGNMENT_ACTIVE_FLAG" AS "ASSIGNMENT_ACTIVE_FLAG",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    source_row."created_by" AS "created_by",
    source_row."modified_by" AS "modified_by",
    source_row."created_date" AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
{% endif %}
