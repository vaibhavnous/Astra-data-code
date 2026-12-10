-- [DESIGN RATIONALE] Employee is a conformed enterprise entity with one row per employee business key and historical descriptive versions from employee and address satellites. Address attributes are modeled here because SAT_ADDRESS is keyed by the same employee hub and does not introduce a link-table one-to-many relationship.
WITH source_snapshot AS (
    WITH
    base_src AS (
        SELECT * FROM {{ ref('HUB_EMPLOYEE') }}
    ),
    src_1 AS (
        SELECT * FROM {{ ref('SAT_EMPLOYEE') }}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY "HUB_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
        ) = 1
    ),
    src_2 AS (
        SELECT * FROM {{ ref('SAT_ADDRESS') }}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY "HUB_HK" ORDER BY "LDTS" DESC, "HASHDIFF" DESC
        ) = 1
    )
    SELECT
        base_src."HUB_HK" AS "EMPLOYEE_HK",
        TRY_CAST(base_src."ENO" AS NUMBER) AS "ENO",
        src_1."ENAME" AS "ENAME",
        src_1."EMAIL" AS "EMAIL",
        TRY_CAST(src_1."JOIN_DATE" AS DATE) AS "JOIN_DATE",
        src_2."ADDRESS_LINE" AS "ADDRESS_LINE",
        src_2."CITY" AS "CITY",
        src_2."STATE_PROVINCE" AS "STATE_PROVINCE",
        src_2."COUNTRY" AS "COUNTRY"
    FROM base_src
    LEFT JOIN src_1 ON base_src."HUB_HK" = src_1."HUB_HK"
    LEFT JOIN src_2 ON base_src."HUB_HK" = src_2."HUB_HK"
), source_hashed AS (
    SELECT
        "EMPLOYEE_HK",
        "ENO",
        "ENAME",
        "EMAIL",
        "JOIN_DATE",
        "ADDRESS_LINE",
        "CITY",
        "STATE_PROVINCE",
        "COUNTRY",
        CAST(SHA2(
        CONCAT_WS(
            '||',
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."EMPLOYEE_HK" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."ENO" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."ENAME" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."EMAIL" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."JOIN_DATE" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."ADDRESS_LINE" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."CITY" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."STATE_PROVINCE" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."COUNTRY" AS VARCHAR))), ''), '^^')
        ),
        256
    ) AS VARCHAR(128)) AS "astra_record_hash"
    FROM source_snapshot AS source_row
    WHERE "ENO" IS NOT NULL
      AND {{ astra_incremental_impact_predicate("DIM_EMPLOYEE", ["ENO"], 'source_row') }}
), source_deduplicated AS (
    SELECT
        "EMPLOYEE_HK",
        "ENO",
        "ENAME",
        "EMAIL",
        "JOIN_DATE",
        "ADDRESS_LINE",
        "CITY",
        "STATE_PROVINCE",
        "COUNTRY",
        "astra_record_hash"
    FROM source_hashed
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "ENO"
        ORDER BY "astra_record_hash" DESC
    ) = 1
), source_versions AS (
    SELECT
        source_row."EMPLOYEE_HK",
        source_row."ENO",
        source_row."ENAME",
        source_row."EMAIL",
        source_row."JOIN_DATE",
        source_row."ADDRESS_LINE",
        source_row."CITY",
        source_row."STATE_PROVINCE",
        source_row."COUNTRY",
        CAST(SHA2(
        CONCAT_WS(
            '||',
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."ENO" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(source_row."astra_record_hash" AS VARCHAR))), ''), '^^'),
            COALESCE(NULLIF(UPPER(TRIM(CAST(CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS VARCHAR))), ''), '^^')
        ),
        256
    ) AS VARCHAR(128)) AS "astra_scd2_key",
        source_row."astra_record_hash",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "astra_valid_from",
        CAST(NULL AS TIMESTAMP_NTZ) AS "astra_valid_to",
        TRUE AS "astra_is_current",
        {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
        CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM source_deduplicated AS source_row
)
{% if astra_is_incremental() %}, current_target AS (
    SELECT *
    FROM {{ this }}
    WHERE "astra_is_current" = TRUE
), expired_versions AS (
    SELECT
        target_row."EMPLOYEE_HK",
        target_row."ENO",
        target_row."ENAME",
        target_row."EMAIL",
        target_row."JOIN_DATE",
        target_row."ADDRESS_LINE",
        target_row."CITY",
        target_row."STATE_PROVINCE",
        target_row."COUNTRY",
        target_row."astra_scd2_key",
        target_row."astra_record_hash",
        target_row."astra_valid_from",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "astra_valid_to",
        FALSE AS "astra_is_current",
        target_row."astra_source_sync_watermark",
        target_row."created_by",
        CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
        target_row."created_date",
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
    FROM current_target AS target_row
    INNER JOIN source_deduplicated AS source_row
        ON target_row."ENO" = source_row."ENO"
    WHERE target_row."astra_record_hash" <> source_row."astra_record_hash"
), new_versions AS (
    SELECT source_version.*
    FROM source_versions AS source_version
    LEFT JOIN current_target AS target_row
        ON target_row."ENO" = source_version."ENO"
    WHERE target_row."astra_scd2_key" IS NULL
       OR target_row."astra_record_hash" <> source_version."astra_record_hash"
)
SELECT
    "EMPLOYEE_HK",
    "ENO",
    "ENAME",
    "EMAIL",
    "JOIN_DATE",
    "ADDRESS_LINE",
    "CITY",
    "STATE_PROVINCE",
    "COUNTRY",
    "astra_scd2_key",
    "astra_record_hash",
    "astra_valid_from",
    "astra_valid_to",
    "astra_is_current",
    "astra_source_sync_watermark",
    "created_by",
    "modified_by",
    "created_date",
    "modified_date"
FROM expired_versions
UNION ALL
SELECT
    "EMPLOYEE_HK",
    "ENO",
    "ENAME",
    "EMAIL",
    "JOIN_DATE",
    "ADDRESS_LINE",
    "CITY",
    "STATE_PROVINCE",
    "COUNTRY",
    "astra_scd2_key",
    "astra_record_hash",
    "astra_valid_from",
    "astra_valid_to",
    "astra_is_current",
    "astra_source_sync_watermark",
    "created_by",
    "modified_by",
    "created_date",
    "modified_date"
FROM new_versions
{% else %}
SELECT
    "EMPLOYEE_HK",
    "ENO",
    "ENAME",
    "EMAIL",
    "JOIN_DATE",
    "ADDRESS_LINE",
    "CITY",
    "STATE_PROVINCE",
    "COUNTRY",
    "astra_scd2_key",
    "astra_record_hash",
    "astra_valid_from",
    "astra_valid_to",
    "astra_is_current",
    "astra_source_sync_watermark",
    "created_by",
    "modified_by",
    "created_date",
    "modified_date"
FROM source_versions
{% endif %}
