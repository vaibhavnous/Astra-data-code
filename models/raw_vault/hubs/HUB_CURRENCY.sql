WITH normalized AS (
    SELECT
            UPPER(NULLIF(TRIM(CAST("CURRENCY_CODE" AS VARCHAR(134217728))), '')) AS "CURRENCY_CODE",
            NULLIF(TRIM(CAST("CURRENCY_NAME" AS VARCHAR(134217728))), '') AS "CURRENCY_NAME",
            TO_TIMESTAMP_NTZ('{{ env_var("DBT_ATHENA_DV_LOAD_TIMESTAMP") }}') AS "LDTS",
            'BRONZE.CURRENCY_REF' AS "RSRC"
        FROM {{ source('bronze_bronze', 'CURRENCY_REF') }}
        WHERE {{ astra_incremental_source_predicate('BRONZE.CURRENCY_REF') }}
),
source_rows AS (
    SELECT
        {{ astra_dv_hash(['CURRENCY_CODE']) }} AS "HUB_HK",
        "CURRENCY_CODE",
        "LDTS",
        "RSRC"
    FROM normalized
    WHERE "CURRENCY_CODE" IS NOT NULL
), deduplicated AS (
    SELECT
        "HUB_HK",
        "CURRENCY_CODE",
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
        "CURRENCY_CODE",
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
