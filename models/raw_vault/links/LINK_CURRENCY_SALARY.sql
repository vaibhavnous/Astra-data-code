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
keyed AS (
    SELECT
        {{ astra_dv_hash(['ENO']) }} AS "SALARY_HUB_HK",
        {{ astra_dv_hash(['CURRENCY']) }} AS "CURRENCY_HUB_HK",
        "LDTS",
        "RSRC"
    FROM normalized
    WHERE "ENO" IS NOT NULL AND "CURRENCY" IS NOT NULL
), source_rows AS (
    SELECT
        {{ astra_dv_hash(['SALARY_HUB_HK', 'CURRENCY_HUB_HK']) }} AS "LINK_HK",
        "SALARY_HUB_HK",
        "CURRENCY_HUB_HK",
        "LDTS",
        "RSRC"
    FROM keyed
    WHERE "SALARY_HUB_HK" IS NOT NULL AND "CURRENCY_HUB_HK" IS NOT NULL
), deduplicated AS (
    SELECT
        "LINK_HK", "SALARY_HUB_HK", "CURRENCY_HUB_HK", "LDTS", "RSRC"
    FROM source_rows
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "LINK_HK"
        ORDER BY "LDTS", "RSRC"
    ) = 1
)
SELECT
    "LINK_HK", "SALARY_HUB_HK", "CURRENCY_HUB_HK", "LDTS", "RSRC"
FROM deduplicated AS source_row
{% if astra_is_incremental() %}
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} AS existing
    WHERE existing."LINK_HK" = source_row."LINK_HK"
)
{% endif %}
