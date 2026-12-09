-- [DESIGN RATIONALE] Employee-to-project is a many-to-many relationship with payload attributes project role and start date. It is modeled as a relationship fact with employee, project, and conformed start-date foreign keys to preserve both dimension integrity and assignment-level detail. The event flag is a non-additive relationship-presence measure and is not pre-aggregated.
-- [BREAKING CHANGE] (COLUMN_ADDED) FACT_EMPLOYEE_PROJECT_ASSIGNMENT.START_DATE_SK: Added conformed date foreign key for the governed Silver project assignment START_DATE business column.
-- Astra incremental fact: merge by declared grain
WITH fact_source AS (
    WITH
    base_src AS (
        SELECT * FROM {{ ref('SAT_LINK_EMPLOYEE_PROJECT') }}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY "LINK_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
        ) = 1
    ),
    src_1 AS (
        SELECT * FROM {{ ref('LINK_EMPLOYEE_PROJECT') }}
    ),
    src_2 AS (
        SELECT * FROM {{ ref('HUB_EMPLOYEE') }}
    ),
    src_3 AS (
        SELECT * FROM {{ ref('HUB_PROJECT') }}
    )
    SELECT
        base_src."LINK_HK" AS "EMPLOYEE_PROJECT_LINK_HK",
        src_1."EMPLOYEE_HUB_HK" AS "EMPLOYEE_HK",
        src_1."PROJECT_HUB_HK" AS "PROJECT_HK",
        TRY_CAST(TO_CHAR(base_src."START_DATE", 'YYYYMMDD') AS NUMBER(8,0)) AS "START_DATE_SK",
        TRY_CAST(src_2."ENO" AS NUMBER(38,0)) AS "ENO",
        TRY_CAST(src_3."PROJECT_ID" AS NUMBER(38,0)) AS "PROJECT_ID",
        base_src."PROJECT_ROLE" AS "PROJECT_ROLE",
        TRY_CAST(base_src."START_DATE" AS DATE) AS "START_DATE",
        TRY_CAST(src_1."LINK_HK" AS NUMBER(1,0)) AS "ASSIGNMENT_EVENT_FLAG",
        {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
        CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM base_src
    LEFT JOIN src_1 ON base_src."LINK_HK" = src_1."LINK_HK"
    LEFT JOIN src_2 ON src_1."EMPLOYEE_HUB_HK" = src_2."HUB_HK"
    LEFT JOIN src_3 ON src_1."PROJECT_HUB_HK" = src_3."HUB_HK"
)
{% if astra_is_incremental() %}
SELECT
    source_row."EMPLOYEE_PROJECT_LINK_HK" AS "EMPLOYEE_PROJECT_LINK_HK",
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."PROJECT_HK" AS "PROJECT_HK",
    source_row."START_DATE_SK" AS "START_DATE_SK",
    source_row."ENO" AS "ENO",
    source_row."PROJECT_ID" AS "PROJECT_ID",
    source_row."PROJECT_ROLE" AS "PROJECT_ROLE",
    source_row."START_DATE" AS "START_DATE",
    source_row."ASSIGNMENT_EVENT_FLAG" AS "ASSIGNMENT_EVENT_FLAG",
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
    OR source_row."START_DATE_SK" IS DISTINCT FROM target_row."START_DATE_SK"
    OR source_row."ENO" IS DISTINCT FROM target_row."ENO"
    OR source_row."PROJECT_ID" IS DISTINCT FROM target_row."PROJECT_ID"
    OR source_row."PROJECT_ROLE" IS DISTINCT FROM target_row."PROJECT_ROLE"
    OR source_row."START_DATE" IS DISTINCT FROM target_row."START_DATE"
    OR source_row."ASSIGNMENT_EVENT_FLAG" IS DISTINCT FROM target_row."ASSIGNMENT_EVENT_FLAG"
{% else %}
SELECT
    source_row."EMPLOYEE_PROJECT_LINK_HK" AS "EMPLOYEE_PROJECT_LINK_HK",
    source_row."EMPLOYEE_HK" AS "EMPLOYEE_HK",
    source_row."PROJECT_HK" AS "PROJECT_HK",
    source_row."START_DATE_SK" AS "START_DATE_SK",
    source_row."ENO" AS "ENO",
    source_row."PROJECT_ID" AS "PROJECT_ID",
    source_row."PROJECT_ROLE" AS "PROJECT_ROLE",
    source_row."START_DATE" AS "START_DATE",
    source_row."ASSIGNMENT_EVENT_FLAG" AS "ASSIGNMENT_EVENT_FLAG",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    source_row."created_by" AS "created_by",
    source_row."modified_by" AS "modified_by",
    source_row."created_date" AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
{% endif %}
