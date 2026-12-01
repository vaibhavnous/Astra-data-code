-- Astra incremental fact: merge by declared grain
WITH fact_source AS (
    WITH
    anchor AS (SELECT * FROM {{ ref('LINK_PROJECT_REF_EMPLOYEE_PROJECT') }})
    SELECT
        anchor."LINK_HK" AS "LINK_HK",
        anchor."EMPLOYEE_PROJECT_HUB_HK" AS "EMPLOYEE_PROJECT_HUB_HK",
        anchor."PROJECT_REF_HUB_HK" AS "PROJECT_REF_HUB_HK",
        anchor."LDTS" AS "LDTS",
        anchor."RSRC" AS "RSRC",
        {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
        CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM anchor
)
{% if astra_is_incremental() %}
SELECT
    source_row."LINK_HK" AS "LINK_HK",
    source_row."EMPLOYEE_PROJECT_HUB_HK" AS "EMPLOYEE_PROJECT_HUB_HK",
    source_row."PROJECT_REF_HUB_HK" AS "PROJECT_REF_HUB_HK",
    source_row."LDTS" AS "LDTS",
    source_row."RSRC" AS "RSRC",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    COALESCE(target_row."created_by", source_row."created_by") AS "created_by",
    source_row."modified_by" AS "modified_by",
    COALESCE(target_row."created_date", source_row."created_date") AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
LEFT JOIN {{ this }} AS target_row ON target_row."LINK_HK" = source_row."LINK_HK"
WHERE target_row."LINK_HK" IS NULL
    OR source_row."EMPLOYEE_PROJECT_HUB_HK" IS DISTINCT FROM target_row."EMPLOYEE_PROJECT_HUB_HK"
    OR source_row."PROJECT_REF_HUB_HK" IS DISTINCT FROM target_row."PROJECT_REF_HUB_HK"
    OR source_row."LDTS" IS DISTINCT FROM target_row."LDTS"
    OR source_row."RSRC" IS DISTINCT FROM target_row."RSRC"
{% else %}
SELECT
    source_row."LINK_HK" AS "LINK_HK",
    source_row."EMPLOYEE_PROJECT_HUB_HK" AS "EMPLOYEE_PROJECT_HUB_HK",
    source_row."PROJECT_REF_HUB_HK" AS "PROJECT_REF_HUB_HK",
    source_row."LDTS" AS "LDTS",
    source_row."RSRC" AS "RSRC",
    source_row."astra_source_sync_watermark" AS "astra_source_sync_watermark",
    source_row."created_by" AS "created_by",
    source_row."modified_by" AS "modified_by",
    source_row."created_date" AS "created_date",
    source_row."modified_date" AS "modified_date"
FROM fact_source AS source_row
{% endif %}
