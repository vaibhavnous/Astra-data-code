WITH normalized AS (
    SELECT
            CAST("DEPARTMENT_ID" AS NUMBER(38,0)) AS "DEPARTMENT_ID",
            NULLIF(TRIM(CAST("DEPARTMENT_TITLE" AS VARCHAR(134217728))), '') AS "DEPARTMENT_TITLE",
            NULLIF(TRIM(CAST("COST_CENTER" AS VARCHAR(134217728))), '') AS "COST_CENTER",
            CAST("SOURCE_SYNCED_AT" AS TIMESTAMP_NTZ) AS "SOURCE_SYNCED_AT",
            TO_TIMESTAMP_NTZ('{{ env_var("DBT_ATHENA_DV_LOAD_TIMESTAMP") }}') AS "LDTS",
            'BRONZE.DEPARTMENT_REF' AS "RSRC"
        FROM {{ source('bronze_bronze', 'DEPARTMENT_REF') }}
        WHERE {{ astra_incremental_source_predicate('BRONZE.DEPARTMENT_REF') }}
),
source_rows AS (
    SELECT
        {{ astra_dv_hash(['DEPARTMENT_ID']) }} AS "HUB_HK",
        "DEPARTMENT_ID",
        "LDTS",
        "RSRC"
    FROM normalized
    WHERE "DEPARTMENT_ID" IS NOT NULL
), deduplicated AS (
    SELECT
        "HUB_HK",
        "DEPARTMENT_ID",
        "LDTS",
        "RSRC"
    FROM source_rows
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "HUB_HK"
        ORDER BY "LDTS", "RSRC"
    ) = 1
)
SELECT
    "HUB_HK",
        "DEPARTMENT_ID",
        "LDTS",
        "RSRC"
FROM deduplicated AS source_row
{% if astra_is_incremental() %}
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} AS existing
    WHERE existing."HUB_HK" = source_row."HUB_HK"
)
{% endif %}
