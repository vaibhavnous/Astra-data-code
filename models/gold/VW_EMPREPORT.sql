SELECT
    "ENO",
    "ENAME",
    "CITY",
    "COUNTRY",
    "DEPARTMENT_NAME",
    "MANAGER_NAME",
    "BASIC_SALARY",
    "CURRENCY",
    "PROJECT_NAME",
    "PROJECT_ROLE",
    "astra_source_sync_watermark"
FROM {{ ref('FACT_EMPREPORT') }}
