WITH normalized AS (
    SELECT
            CAST("ENO" AS NUMBER(38,0)) AS "ENO",
            CAST("TEAM_ID" AS NUMBER(38,0)) AS "TEAM_ID",
            CAST("SOURCE_SYNCED_AT" AS TIMESTAMP_NTZ) AS "SOURCE_SYNCED_AT",
            TO_TIMESTAMP_NTZ('{{ env_var("DBT_ATHENA_DV_LOAD_TIMESTAMP") }}') AS "LDTS",
            'BRONZE.EMPLOYEE_TEAM' AS "RSRC"
        FROM {{ source('bronze_bronze', 'EMPLOYEE_TEAM') }}
        WHERE {{ astra_incremental_source_predicate('BRONZE.EMPLOYEE_TEAM') }}
),
source_rows AS (
    SELECT
        {{ astra_dv_hash(['TEAM_ID']) }} AS "HUB_HK",
        "TEAM_ID",
        "LDTS",
        "RSRC"
    FROM normalized
    WHERE "TEAM_ID" IS NOT NULL
), deduplicated AS (
    SELECT
        "HUB_HK",
        "TEAM_ID",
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
        "TEAM_ID",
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
