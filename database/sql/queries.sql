/* =========================================================
   Chicago Integrated Data Analysis
   Weather + Traffic Crashes + Crimes
   =========================================================

   This file demonstrates SQL-based analysis performed
   directly on PostgreSQL tables created by the ETL pipelines.

   Tables used:
   - crashes_daily
   - crimes_daily
   - weather_clean (daily level, MongoDB-exported CSV imported conceptually)
   =========================================================
*/

------------------------------------------------------------
-- 1. Daily traffic crashes overview
------------------------------------------------------------
SELECT
    crash_date,
    crash_total,
    injuries_total,
    injuries_fatal
FROM crashes_daily
ORDER BY crash_date;


------------------------------------------------------------
-- 2. Daily crimes overview
------------------------------------------------------------
SELECT
    crime_date,
    total_crimes,
    arrests,
    domestic_cases
FROM crimes_daily
ORDER BY crime_date;


------------------------------------------------------------
-- 3. Days with highest crash counts
------------------------------------------------------------
SELECT
    crash_date,
    crash_total
FROM crashes_daily
ORDER BY crash_total DESC
LIMIT 10;


------------------------------------------------------------
-- 4. Days with highest crime counts
------------------------------------------------------------
SELECT
    crime_date,
    total_crimes
FROM crimes_daily
ORDER BY total_crimes DESC
LIMIT 10;


------------------------------------------------------------
-- 5. Join crashes and crimes by date
------------------------------------------------------------
SELECT
    c.crash_date AS date,
    c.crash_total,
    cr.total_crimes,
    c.injuries_total,
    c.injuries_fatal
FROM crashes_daily c
JOIN crimes_daily cr
    ON c.crash_date = cr.crime_date
ORDER BY date;


------------------------------------------------------------
-- 6. Crash severity vs crime volume
------------------------------------------------------------
SELECT
    c.crash_date,
    c.crash_total,
    c.injuries_fatal,
    cr.total_crimes
FROM crashes_daily c
JOIN crimes_daily cr
    ON c.crash_date = cr.crime_date
WHERE c.injuries_fatal > 0
ORDER BY c.injuries_fatal DESC;


------------------------------------------------------------
-- 7. Monthly aggregation of crashes
------------------------------------------------------------
SELECT
    DATE_TRUNC('month', crash_date) AS month,
    SUM(crash_total) AS monthly_crashes,
    SUM(injuries_total) AS monthly_injuries
FROM crashes_daily
GROUP BY month
ORDER BY month;


------------------------------------------------------------
-- 8. Monthly aggregation of crimes
------------------------------------------------------------
SELECT
    DATE_TRUNC('month', crime_date) AS month,
    SUM(total_crimes) AS monthly_crimes,
    SUM(arrests) AS total_arrests
FROM crimes_daily
GROUP BY month
ORDER BY month;


------------------------------------------------------------
-- 9. Arrest rate trend over time
------------------------------------------------------------
SELECT
    crime_date,
    ROUND(
        CASE
            WHEN total_crimes > 0
            THEN arrests::NUMERIC / total_crimes
            ELSE 0
        END,
        4
    ) AS arrest_rate
FROM crimes_daily
ORDER BY crime_date;


------------------------------------------------------------
-- 10. Example analytical question:
-- Do days with many crashes also have many crimes?
------------------------------------------------------------
SELECT
    CASE
        WHEN c.crash_total >= 100 THEN 'High Crash Day'
        ELSE 'Normal Crash Day'
    END AS crash_level,
    ROUND(AVG(cr.total_crimes), 2) AS avg_crimes
FROM crashes_daily c
JOIN crimes_daily cr
    ON c.crash_date = cr.crime_date
GROUP BY crash_level;
