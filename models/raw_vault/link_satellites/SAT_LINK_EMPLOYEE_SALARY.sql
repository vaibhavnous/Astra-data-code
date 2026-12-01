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
        {{ astra_dv_hash(['ENO']) }} AS "EMPLOYEE_HUB_HK",
        "BASIC_SALARY", "BONUS", "LDTS", "RSRC"
    FROM normalized
    WHERE "ENO" IS NOT NULL AND "ENO" IS NOT NULL
), hashed AS (
    SELECT
        {{ astra_dv_hash(['SALARY_HUB_HK', 'EMPLOYEE_HUB_HK']) }} AS "LINK_HK",
        {{ astra_dv_hash(['BASIC_SALARY', 'BONUS']) }} AS "HASHDIFF",
        "BASIC_SALARY", "BONUS", "LDTS", "RSRC"
    FROM keyed
), deduplicated AS (
    SELECT
        "LINK_HK",
        "HASHDIFF",
        "BASIC_SALARY",
        "BONUS",
        "LDTS",
        "RSRC"
    FROM hashed
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "LINK_HK", "LDTS"
        ORDER BY "HASHDIFF", "RSRC"
    ) = 1
), new_rows AS (
    SELECT
        "LINK_HK",
        "HASHDIFF",
        "BASIC_SALARY",
        "BONUS",
        "LDTS",
        "RSRC"
    FROM deduplicated AS source_row
    {% if astra_is_incremental() %}
    WHERE NOT EXISTS (
        SELECT 1
        FROM {{ this }} AS existing
        WHERE existing."LINK_HK" = source_row."LINK_HK"
          AND existing."LDTS" = source_row."LDTS"
    )
    {% endif %}
), sequenced AS (
    SELECT
        "LINK_HK",
        "HASHDIFF",
        "BASIC_SALARY",
        "BONUS",
        "LDTS",
        "RSRC",
        LAG("HASHDIFF") OVER (
            PARTITION BY "LINK_HK"
            ORDER BY "LDTS", "HASHDIFF"
        ) AS "PREVIOUS_HASHDIFF"
    FROM new_rows
)
{% if astra_is_incremental() %},
target_latest AS (
    SELECT
        "LINK_HK",
        "HASHDIFF"
    FROM {{ this }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "LINK_HK"
        ORDER BY "LDTS" DESC, "HASHDIFF" DESC
    ) = 1
)
{% endif %}
SELECT
    source_row."LINK_HK", source_row."HASHDIFF", source_row."BASIC_SALARY", source_row."BONUS", source_row."LDTS", source_row."RSRC"
FROM sequenced AS source_row
{% if astra_is_incremental() %}
LEFT JOIN target_latest AS target_row
    ON target_row."LINK_HK" = source_row."LINK_HK"
{% endif %}
WHERE (
    source_row."PREVIOUS_HASHDIFF" IS NULL
    OR source_row."PREVIOUS_HASHDIFF" <> source_row."HASHDIFF"
)
{% if astra_is_incremental() %}
  AND (
      source_row."PREVIOUS_HASHDIFF" IS NOT NULL
      OR target_row."LINK_HK" IS NULL
      OR target_row."HASHDIFF" <> source_row."HASHDIFF"
  )
{% endif %}
