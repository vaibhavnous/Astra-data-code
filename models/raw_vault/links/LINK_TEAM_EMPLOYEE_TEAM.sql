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
keyed AS (
    SELECT
        {{ astra_dv_hash(['TEAM_ID']) }} AS "EMPLOYEE_TEAM_HUB_HK",
        {{ astra_dv_hash(['TEAM_ID']) }} AS "TEAM_HUB_HK",
        "LDTS",
        "RSRC"
    FROM normalized
    WHERE "TEAM_ID" IS NOT NULL AND "TEAM_ID" IS NOT NULL
), source_rows AS (
    SELECT
        {{ astra_dv_hash(['EMPLOYEE_TEAM_HUB_HK', 'TEAM_HUB_HK']) }} AS "LINK_HK",
        "EMPLOYEE_TEAM_HUB_HK",
        "TEAM_HUB_HK",
        "LDTS",
        "RSRC"
    FROM keyed
    WHERE "EMPLOYEE_TEAM_HUB_HK" IS NOT NULL AND "TEAM_HUB_HK" IS NOT NULL
), deduplicated AS (
    SELECT
        "LINK_HK", "EMPLOYEE_TEAM_HUB_HK", "TEAM_HUB_HK", "LDTS", "RSRC"
    FROM source_rows
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "LINK_HK"
        ORDER BY "LDTS", "RSRC"
    ) = 1
)
SELECT
    "LINK_HK", "EMPLOYEE_TEAM_HUB_HK", "TEAM_HUB_HK", "LDTS", "RSRC"
FROM deduplicated AS source_row
{% if astra_is_incremental() %}
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} AS existing
    WHERE existing."LINK_HK" = source_row."LINK_HK"
)
{% endif %}
