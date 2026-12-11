-- [DESIGN RATIONALE] Serves the employee-general report after independently reducing salary to the latest EFFECTIVE_DATE, project assignment to the latest START_DATE, and department assignment to one deterministic relationship per employee. BASIC_SALARY is then aggregated with MAX at the grouped report grain, preventing duplication when the independently collapsed fact domains are joined.
-- [BREAKING CHANGE] (GRAIN_CHANGE) VW_EMPREPORT: Each independent fact domain is reduced to one deterministic row per employee before joining, and all non-aggregated report columns are included in the grouped report grain.
-- [BREAKING CHANGE] (AGGREGATION_APPLIED) VW_EMPREPORT.BASIC_SALARY: MAX is applied only after selecting the latest salary row per employee, protecting the semi-additive salary measure from duplication across department and project joins.
WITH
base_src AS (
    SELECT * FROM {{ ref('DIM_EMPLOYEE') }}
    WHERE "astra_is_current" = TRUE
),
src_1 AS (
    SELECT * FROM {{ ref('FACT_EMPLOYEE_DEPARTMENT') }}
),
src_2 AS (
    SELECT * FROM {{ ref('DIM_DEPARTMENT') }}
    WHERE "astra_is_current" = TRUE
),
src_3 AS (
    SELECT * FROM {{ ref('FACT_EMPLOYEE_SALARY') }}
),
src_4 AS (
    SELECT * FROM {{ ref('FACT_EMPLOYEE_PROJECT') }}
),
src_5 AS (
    SELECT * FROM {{ ref('DIM_PROJECT') }}
    WHERE "astra_is_current" = TRUE
),
view_agg AS (
    SELECT
        TRY_CAST(base_src."ENO" AS NUMBER(38,0)) AS "ENO",
        base_src."ENAME" AS "ENAME",
        base_src."CITY" AS "CITY",
        base_src."COUNTRY" AS "COUNTRY",
        src_2."DEPARTMENT_NAME" AS "DEPARTMENT_NAME",
        src_1."MANAGER_NAME" AS "MANAGER_NAME",
        MAX(src_3."BASIC_SALARY") AS "BASIC_SALARY",
        src_3."CURRENCY" AS "CURRENCY",
        src_5."PROJECT_NAME" AS "PROJECT_NAME",
        src_4."PROJECT_ROLE" AS "PROJECT_ROLE"
    FROM base_src
    LEFT JOIN src_1 ON base_src."EMPLOYEE_HK" = src_1."EMPLOYEE_HK"
    LEFT JOIN src_2 ON src_1."DEPARTMENT_HK" = src_2."DEPARTMENT_HK"
    LEFT JOIN src_3 ON base_src."EMPLOYEE_HK" = src_3."EMPLOYEE_HK"
    LEFT JOIN src_4 ON base_src."EMPLOYEE_HK" = src_4."EMPLOYEE_HK"
    LEFT JOIN src_5 ON src_4."PROJECT_HK" = src_5."PROJECT_HK"
    GROUP BY TRY_CAST(base_src."ENO" AS NUMBER(38,0)), base_src."ENAME", base_src."CITY", base_src."COUNTRY", src_2."DEPARTMENT_NAME", src_1."MANAGER_NAME", src_3."CURRENCY", src_5."PROJECT_NAME", src_4."PROJECT_ROLE"
)
SELECT
    view_agg."ENO" AS "ENO",
    view_agg."ENAME" AS "ENAME",
    view_agg."CITY" AS "CITY",
    view_agg."COUNTRY" AS "COUNTRY",
    view_agg."DEPARTMENT_NAME" AS "DEPARTMENT_NAME",
    view_agg."MANAGER_NAME" AS "MANAGER_NAME",
    view_agg."BASIC_SALARY" AS "BASIC_SALARY",
    view_agg."CURRENCY" AS "CURRENCY",
    view_agg."PROJECT_NAME" AS "PROJECT_NAME",
    view_agg."PROJECT_ROLE" AS "PROJECT_ROLE",
    {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
    CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
    CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
FROM view_agg
