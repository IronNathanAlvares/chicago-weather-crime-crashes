/* =========================================================
   Chicago Integrated Data Analysis - Table Schema
   =========================================================

   This file documents the PostgreSQL schema created by
   the ETL pipelines. Tables are created automatically
   via Python (ensure_tables() functions), but this file
   serves as a reference for the schema design.

   Raw tables (all TEXT columns):
   - crashes_raw
   - crimes_raw

   Clean tables (typed, deduplicated):
   - crashes_clean
   - crimes_clean

   Aggregated daily tables (summaries):
   - crashes_daily
   - crimes_daily

   =========================================================
*/

-- =========================================================
-- RAW TABLES (Schema-on-read: all columns as TEXT)
-- =========================================================

-- Raw crashes data imported directly from CSV
-- No type conversion or cleaning
CREATE TABLE IF NOT EXISTS crashes_raw (
    CRASH_RECORD_ID TEXT,
    CRASH_DATE TEXT,
    POSTED_SPEED_LIMIT TEXT,
    WEATHER_CONDITION TEXT,
    LIGHTING_CONDITION TEXT,
    FIRST_CRASH_TYPE TEXT,
    CRASH_TYPE TEXT,
    NUM_UNITS TEXT,
    INJURIES_TOTAL TEXT,
    INJURIES_FATAL TEXT,
    CRASH_HOUR TEXT,
    CRASH_DAY_OF_WEEK TEXT,
    LATITUDE TEXT,
    LONGITUDE TEXT
);

-- Raw crimes data imported directly from CSV
-- No type conversion or cleaning
CREATE TABLE IF NOT EXISTS crimes_raw (
    id TEXT,
    case_number TEXT,
    date TEXT,
    primary_type TEXT,
    description TEXT,
    arrest TEXT,
    domestic TEXT,
    ward TEXT,
    community_area TEXT,
    latitude TEXT,
    longitude TEXT,
    year TEXT
);


-- =========================================================
-- CLEAN TABLES (Typed, deduplicated, with constraints)
-- =========================================================

-- Cleaned crashes with proper types
-- Primary key: crash_record_id (unique per crash record)
-- Indexes on: crash_date, most_severe_injury for fast filtering
CREATE TABLE IF NOT EXISTS crashes_clean (
    crash_record_id TEXT PRIMARY KEY,
    crash_date DATE,
    crash_datetime TIMESTAMP,
    posted_speed_limit INTEGER,
    weather_condition TEXT,
    lighting_condition TEXT,
    crash_type TEXT,
    num_units BIGINT,                  -- Wide type to prevent overflow
    injuries_total BIGINT,
    injuries_fatal BIGINT,
    crash_hour SMALLINT,
    crash_day_of_week SMALLINT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_crashes_clean_date ON crashes_clean(crash_date);

-- Cleaned crimes with proper types
-- Primary key: id (unique per crime record)
-- Indexes on: crime_date, primary_type for fast filtering
CREATE TABLE IF NOT EXISTS crimes_clean (
    id TEXT PRIMARY KEY,
    crime_datetime TIMESTAMP,
    crime_date DATE,
    primary_type TEXT,
    description TEXT,
    arrest BOOLEAN,
    domestic BOOLEAN,
    ward SMALLINT,
    community_area SMALLINT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    year SMALLINT
);

CREATE INDEX IF NOT EXISTS idx_crimes_clean_date ON crimes_clean(crime_date);
CREATE INDEX IF NOT EXISTS idx_crimes_clean_type ON crimes_clean(primary_type);


-- =========================================================
-- DAILY AGGREGATED TABLES (Summaries per date)
-- =========================================================

-- Daily crash statistics
-- Primary key: crash_date (one row per day)
-- Aggregates: total crashes, injuries by severity
CREATE TABLE IF NOT EXISTS crashes_daily (
    crash_date DATE PRIMARY KEY,
    crash_total BIGINT,
    injuries_total BIGINT,
    injuries_fatal BIGINT
);

CREATE INDEX IF NOT EXISTS idx_crashes_daily_date ON crashes_daily(crash_date);

-- Daily crime statistics
-- Primary key: crime_date (one row per day)
-- Aggregates: total crimes, arrests, domestic cases
CREATE TABLE IF NOT EXISTS crimes_daily (
    crime_date DATE PRIMARY KEY,
    total_crimes BIGINT,
    arrests BIGINT,
    domestic_cases BIGINT
);

CREATE INDEX IF NOT EXISTS idx_crimes_daily_date ON crimes_daily(crime_date);


-- =========================================================
-- NOTES
-- =========================================================

/*
Schema Design Rationale:
========================

1. RAW TABLES (crashes_raw, crimes_raw)
   - All columns as TEXT: preserves data fidelity during import
   - No constraints: allows flexible CSV loading
   - Truncated before each ETL run: deterministic reloads
   - Purpose: intermediate staging layer

2. CLEAN TABLES (crashes_clean, crimes_clean)
   - Typed columns: INT, BIGINT, DOUBLE PRECISION, BOOLEAN
   - Primary keys: prevent duplicates
   - Indexes on date & type: fast analytical queries
   - Purpose: deduplicated, typed data for analysis

3. DAILY TABLES (crashes_daily, crimes_daily)
   - One row per date: daily aggregates
   - Counts & sums: total crashes/crimes, injuries, arrests
   - Primary key on date: no duplicates
   - Purpose: time-series analysis, trend visualization

Wide Types (BIGINT vs INT):
- BIGINT used for injury/crime counts to prevent overflow
- Chicago has ~700k crashes + ~300k crimes over multi-year period
- INT max = 2.1B (safe), but BIGINT ensures future growth

Indexes:
- crash_date, crime_date: for time-range queries
- primary_type: for crime type filtering
- Indexes created after cleaning to speed analytical queries
*/
