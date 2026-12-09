-- [DESIGN RATIONALE] Report view joins conformed Gold dimensions and facts for the Employee General report. Because project assignments and salary snapshots can both be multi-row per employee, the view avoids aggregating descriptive attributes and records a grain change from employee-only to employee, project, and currency reporting context while applying MAX only to the semi-additive numeric salary measure.
-- [BREAKING CHANGE] (GRAIN_CHANGE) VW_EMPREPORT: The requested report grain is employee-only, but project name and project role are multi-valued through FACT_EMPLOYEE_PROJECT_ASSIGNMENT and salary is effective-dated through FACT_EMPLOYEE_SALARY_SNAPSHOT. The view grain is expanded to include project and currency descriptive context to avoid invalid aggregation of descriptive attributes.
-- [BREAKING CHANGE] (AGGREGATION_APPLIED) VW_EMPREPORT.BASIC_SALARY: MAX is applied only to BASIC_SALARY, a semi-additive numeric salary measure, to collapse salary snapshot rows within the report grouping without aggregating descriptive columns.
WITH
base_src AS (
    SELECT * FROM {{ ref('DIM_EMPLOYEE') }}
    WHERE "astra_is_current" = TRUE
),
src_1 AS (
    SELECT * FROM {{ ref('FACT_EMPLOYEE_DEPARTMENT_ASSIGNMENT') }}
),
src_2 AS (
    SELECT * FROM {{ ref('DIM_DEPARTMENT') }}
    WHERE "astra_is_current" = TRUE
),
src_3 AS (
    SELECT * FROM {{ ref('FACT_EMPLOYEE_SALARY_SNAPSHOT') }}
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
        src_2."DEPARTMENT_NAME" AS "DEPARTMENT_NAME",
        src_1."MANAGER_NAME" AS "MANAGER_NAME",
        MAX(src_3."BASIC_SALARY") AS "BASIC_SALARY",
        src_3."CURRENCY" AS "CURRENCY",
        TRY_CAST(src_4."PROJECT_ID" AS NUMBER(38,0)) AS "PROJECT_ID",
        src_5."PROJECT_NAME" AS "PROJECT_NAME",
        src_4."PROJECT_ROLE" AS "PROJECT_ROLE"
    FROM base_src
    LEFT JOIN src_1 ON base_src."EMPLOYEE_HK" = src_1."EMPLOYEE_HK"
    LEFT JOIN src_2 ON src_1."DEPARTMENT_HK" = src_2."DEPARTMENT_HK"
    LEFT JOIN src_3 ON base_src."EMPLOYEE_HK" = src_3."EMPLOYEE_HK"
    LEFT JOIN src_4 ON base_src."EMPLOYEE_HK" = src_4."EMPLOYEE_HK"
    LEFT JOIN src_5 ON src_4."PROJECT_HK" = src_5."PROJECT_HK"
    GROUP BY TRY_CAST(base_src."ENO" AS NUMBER(38,0)), base_src."ENAME", base_src."CITY", base_src."COUNTRY", src_2."DEPARTMENT_NAME", src_1."MANAGER_NAME", src_3."CURRENCY", TRY_CAST(src_4."PROJECT_ID" AS NUMBER(38,0)), src_5."PROJECT_NAME", src_4."PROJECT_ROLE"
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
    view_agg."PROJECT_ID" AS "PROJECT_ID",
    view_agg."PROJECT_NAME" AS "PROJECT_NAME",
    view_agg."PROJECT_ROLE" AS "PROJECT_ROLE",
    {{ astra_source_sync_watermark() }} AS "astra_source_sync_watermark",
    CAST('ASTRA_DATA' AS VARCHAR) AS "created_by",
    CAST('ASTRA_DATA' AS VARCHAR) AS "modified_by",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "created_date",
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS "modified_date"
FROM view_agg
