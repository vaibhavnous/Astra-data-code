-- [DESIGN RATIONALE] Provides the requested Employee - General report by joining Gold dimensions and facts. Because salary history and project assignments are independent one-to-many processes from employee, BASIC_SALARY is collapsed with MAX at the displayed report grain to avoid Cartesian fan-out while descriptive project and department attributes remain unaggregated grain columns.
-- [BREAKING CHANGE] (GRAIN_CHANGE) VW_EMPREPORT: EmpReport requested employee-only grain, but project fields are sourced from an employee-project relationship and salary is effective-dated. The view uses employee, department, currency, and project detail grain rather than forcing a fan-out-prone employee-only flat row.
-- [BREAKING CHANGE] (AGGREGATION_APPLIED) BASIC_SALARY: BASIC_SALARY is semi-additive and comes from an effective-dated salary fact. MAX is applied at the report grain to prevent duplicated salary values when joined with department and project relationship facts.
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
        base_src."EMPLOYEE_HK" AS "EMPLOYEE_HK",
        TRY_CAST(base_src."ENO" AS NUMBER) AS "ENO",
        base_src."ENAME" AS "ENAME",
        base_src."CITY" AS "CITY",
        base_src."COUNTRY" AS "COUNTRY",
        src_1."DEPARTMENT_HK" AS "DEPARTMENT_HK",
        src_2."DEPARTMENT_NAME" AS "DEPARTMENT_NAME",
        src_1."MANAGER_NAME" AS "MANAGER_NAME",
        MAX(src_3."BASIC_SALARY") AS "BASIC_SALARY",
        src_3."CURRENCY" AS "CURRENCY",
        src_4."PROJECT_HK" AS "PROJECT_HK",
        src_5."PROJECT_NAME" AS "PROJECT_NAME",
        src_4."PROJECT_ROLE" AS "PROJECT_ROLE"
    FROM base_src
    LEFT JOIN src_1 ON base_src."EMPLOYEE_HK" = src_1."EMPLOYEE_HK"
    LEFT JOIN src_2 ON src_1."DEPARTMENT_HK" = src_2."DEPARTMENT_HK"
    LEFT JOIN src_3 ON base_src."EMPLOYEE_HK" = src_3."EMPLOYEE_HK"
    LEFT JOIN src_4 ON base_src."EMPLOYEE_HK" = src_4."EMPLOYEE_HK"
    LEFT JOIN src_5 ON src_4."PROJECT_HK" = src_5."PROJECT_HK"
    GROUP BY base_src."EMPLOYEE_HK", TRY_CAST(base_src."ENO" AS NUMBER), base_src."ENAME", base_src."CITY", base_src."COUNTRY", src_1."DEPARTMENT_HK", src_2."DEPARTMENT_NAME", src_1."MANAGER_NAME", src_3."CURRENCY", src_4."PROJECT_HK", src_5."PROJECT_NAME", src_4."PROJECT_ROLE"
)
SELECT
    view_agg."EMPLOYEE_HK" AS "EMPLOYEE_HK",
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
