WITH normalized AS (
    SELECT
            CAST("ENO" AS NUMBER(38,0)) AS "ENO",
            CAST("DEPARTMENT_ID" AS NUMBER(38,0)) AS "DEPARTMENT_ID",
            NULLIF(TRIM(CAST("DEPARTMENT_NAME" AS VARCHAR(134217728))), '') AS "DEPARTMENT_NAME",
            NULLIF(TRIM(CAST("MANAGER_NAME" AS VARCHAR(134217728))), '') AS "MANAGER_NAME",
            NULLIF(TRIM(CAST("LOCATION" AS VARCHAR(134217728))), '') AS "LOCATION",
            CAST("SOURCE_SYNCED_AT" AS TIMESTAMP_NTZ) AS "SOURCE_SYNCED_AT",
            TO_TIMESTAMP_NTZ('{{ env_var("DBT_ATHENA_DV_LOAD_TIMESTAMP") }}') AS "LDTS",
            'BRONZE.DEPARTMENT' AS "RSRC"
        FROM {{ source('bronze_bronze', 'DEPARTMENT') }}
        WHERE {{ astra_incremental_source_predicate('BRONZE.DEPARTMENT') }}
),
keyed AS (
    SELECT
        {{ astra_dv_hash(['DEPARTMENT_ID']) }} AS "DEPARTMENT_HUB_HK",
        {{ astra_dv_hash(['DEPARTMENT_ID']) }} AS "DEPARTMENT_REF_HUB_HK",
        "LDTS",
        "RSRC"
    FROM normalized
    WHERE "DEPARTMENT_ID" IS NOT NULL AND "DEPARTMENT_ID" IS NOT NULL
), source_rows AS (
    SELECT
        {{ astra_dv_hash(['DEPARTMENT_HUB_HK', 'DEPARTMENT_REF_HUB_HK']) }} AS "LINK_HK",
        "DEPARTMENT_HUB_HK",
        "DEPARTMENT_REF_HUB_HK",
        "LDTS",
        "RSRC"
    FROM keyed
    WHERE "DEPARTMENT_HUB_HK" IS NOT NULL AND "DEPARTMENT_REF_HUB_HK" IS NOT NULL
), deduplicated AS (
    SELECT
        "LINK_HK", "DEPARTMENT_HUB_HK", "DEPARTMENT_REF_HUB_HK", "LDTS", "RSRC"
    FROM source_rows
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "LINK_HK"
        ORDER BY "LDTS", "RSRC"
    ) = 1
)
SELECT
    "LINK_HK", "DEPARTMENT_HUB_HK", "DEPARTMENT_REF_HUB_HK", "LDTS", "RSRC"
FROM deduplicated AS source_row
{% if astra_is_incremental() %}
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} AS existing
    WHERE existing."LINK_HK" = source_row."LINK_HK"
)
{% endif %}
