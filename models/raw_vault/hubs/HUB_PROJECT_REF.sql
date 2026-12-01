WITH normalized AS (
    SELECT
            CAST("PROJECT_ID" AS NUMBER(38,0)) AS "PROJECT_ID",
            NULLIF(TRIM(CAST("PROJECT_STATUS" AS VARCHAR(134217728))), '') AS "PROJECT_STATUS",
            CAST("SOURCE_SYNCED_AT" AS TIMESTAMP_NTZ) AS "SOURCE_SYNCED_AT",
            TO_TIMESTAMP_NTZ('{{ env_var("DBT_ATHENA_DV_LOAD_TIMESTAMP") }}') AS "LDTS",
            'BRONZE.PROJECT_REF' AS "RSRC"
        FROM {{ source('bronze_bronze', 'PROJECT_REF') }}
        WHERE {{ astra_incremental_source_predicate('BRONZE.PROJECT_REF') }}
),
source_rows AS (
    SELECT
        {{ astra_dv_hash(['PROJECT_ID']) }} AS "HUB_HK",
        "PROJECT_ID",
        "LDTS",
        "RSRC"
    FROM normalized
    WHERE "PROJECT_ID" IS NOT NULL
), deduplicated AS (
    SELECT
        "HUB_HK",
        "PROJECT_ID",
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
        "PROJECT_ID",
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
