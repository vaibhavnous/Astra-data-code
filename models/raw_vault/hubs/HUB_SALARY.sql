WITH normalized AS (
    SELECT
            CAST("ENO" AS NUMBER(38,0)) AS "ENO",
            CAST("BASIC_SALARY" AS NUMBER(18,2)) AS "BASIC_SALARY",
            CAST("BONUS" AS NUMBER(18,2)) AS "BONUS",
            NULLIF(TRIM(CAST("CURRENCY" AS VARCHAR(134217728))), '') AS "CURRENCY",
            CAST("EFFECTIVE_DATE" AS DATE) AS "EFFECTIVE_DATE",
            CAST("SOURCE_SYNCED_AT" AS TIMESTAMP_NTZ) AS "SOURCE_SYNCED_AT",
            TO_TIMESTAMP_NTZ('{{ env_var("DBT_ATHENA_DV_LOAD_TIMESTAMP") }}') AS "LDTS",
            'BRONZE.SALARY' AS "RSRC"
        FROM {{ source('bronze_bronze', 'SALARY') }}
        WHERE {{ astra_incremental_source_predicate('BRONZE.SALARY') }}
),
source_rows AS (
    SELECT
        {{ astra_dv_hash(['ENO']) }} AS "HUB_HK",
        "ENO",
        "LDTS",
        "RSRC"
    FROM normalized
    WHERE "ENO" IS NOT NULL
), deduplicated AS (
    SELECT
        "HUB_HK",
        "ENO",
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
        "ENO",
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
