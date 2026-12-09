-- [DESIGN RATIONALE] Joins Gold employee, department, project, salary, and assignment models to provide the Employee General report. Because salary, department assignment, and project assignment are independent fact grains, BASIC_SALARY is aggregated with MAX to the declared report view grain while descriptive fields remain non-aggregated and included in grain_columns.
-- [BREAKING CHANGE] (GRAIN_CHANGE) VW_EMPREPORT: The report requirement declares employee number as the report grain, but governed Silver contains separate employee-department and employee-project relationship domains. The view grain includes department, project, role, manager, and currency descriptors to avoid collapsing descriptive one-to-many relationships incorrectly.
-- [BREAKING CHANGE] (AGGREGATION_APPLIED) VW_EMPREPORT.BASIC_SALARY: BASIC_SALARY is aggregated with MAX so the view can safely join salary with department and project assignment facts without exposing an unaggregated measure across multiple independent one-to-many fact joins.
WITH
base_src AS (
    SELECT * FROM {{ ref('DIM_EMPLOYEE') }}
    WHERE "astra_is_current" = TRUE
),
src_1 AS (
    SELECT * FROM {{ ref('FACT_EMPLOYEE_SALARY') }}
),
src_2 AS (
    SELECT * FROM {{ ref('FACT_EMPLOYEE_DEPARTMENT_ASSIGNMENT') }}
),
src_3 AS (
    SELECT * FROM {{ ref('DIM_DEPARTMENT') }}
    WHERE "astra_is_current" = TRUE
),
src_4 AS (
    SELECT * FROM {{ ref('FACT_EMPLOYEE_PROJECT_ASSIGNMENT') }}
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
        src_2."DEPARTMENT_HK" AS "DEPARTMENT_HK",
        src_3."DEPARTMENT_NAME" AS "DEPARTMENT_NAME",
        src_2."MANAGER_NAME" AS "MANAGER_NAME",
        MAX(src_1."BASIC_SALARY") AS "BASIC_SALARY",
        src_1."CURRENCY" AS "CURRENCY",
        src_4."PROJECT_HK" AS "PROJECT_HK",
        src_5."PROJECT_NAME" AS "PROJECT_NAME",
        src_4."PROJECT_ROLE" AS "PROJECT_ROLE"
    FROM base_src
    LEFT JOIN src_1 ON base_src."EMPLOYEE_HK" = src_1."EMPLOYEE_HK"
    LEFT JOIN src_2 ON base_src."EMPLOYEE_HK" = src_2."EMPLOYEE_HK"
    LEFT JOIN src_3 ON src_2."DEPARTMENT_HK" = src_3."DEPARTMENT_HK"
    LEFT JOIN src_4 ON base_src."EMPLOYEE_HK" = src_4."EMPLOYEE_HK"
    LEFT JOIN src_5 ON src_4."PROJECT_HK" = src_5."PROJECT_HK"
    GROUP BY TRY_CAST(base_src."ENO" AS NUMBER(38,0)), base_src."ENAME", base_src."CITY", base_src."COUNTRY", src_2."DEPARTMENT_HK", src_3."DEPARTMENT_NAME", src_2."MANAGER_NAME", src_1."CURRENCY", src_4."PROJECT_HK", src_5."PROJECT_NAME", src_4."PROJECT_ROLE"
)
SELECT
    view_agg."ENO" AS "ENO",
    view_agg."ENAME" AS "ENAME",
    view_agg."CITY" AS "CITY",
    view_agg."COUNTRY" AS "COUNTRY",
    view_agg."DEPARTMENT_HK" AS "DEPARTMENT_HK",
    view_agg."DEPARTMENT_NAME" AS "DEPARTMENT_NAME",
    view_agg."MANAGER_NAME" AS "MANAGER_NAME",
    view_agg."BASIC_SALARY" AS "BASIC_SALARY",
    view_agg."CURRENCY" AS "CURRENCY",
    view_agg."PROJECT_HK" AS "PROJECT_HK",
    view_agg."PROJECT_NAME" AS "PROJECT_NAME",
    view_agg."PROJECT_ROLE" AS "PROJECT_ROLE",
    {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
    CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
    CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
FROM view_agg
