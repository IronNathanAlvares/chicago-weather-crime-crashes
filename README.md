# Chicago Weather, Crime, and Crashes Analysis
## Team2_Code - Modular ETL Pipeline with Dagster Orchestration

This project implements a complete data engineering pipeline analyzing correlations between Chicago weather conditions and public safety incidents (crimes and traffic crashes). The architecture follows modern software engineering practices with modular components, automated orchestration using Dagster, and comprehensive data quality checks across 6 Jupyter notebooks.

---

## Project Architecture

### Modular Design

The project follows a clean separation of concerns with distinct modules for each pipeline stage:

```
Team2_Code/
├── README.md                    # This file
├── requirements.txt             # Python dependencies (140+ packages including Dagster, nbformat)
│
├── data/                        # Data storage (gitignored, create locally)
│   ├── raw/                     # Raw CSV files go here
│   ├── processed/              # Generated clean CSV outputs
│   └── sample/                 # Sample data for testing
│
├── database/                   # Database documentation
│   ├── sql/
│   │   ├── create_tables.sql  # PostgreSQL schema (auto-created by code)
│   │   └── queries.sql        # Example analytical queries (147 lines)
│   └── nosql/
│       └── mongo_notes.md     # MongoDB design rationale
│
├── environment/                # Environment configuration
│   ├── docker-compose.yml     # PostgreSQL + pgAdmin Docker setup
│   ├── example.env            # Template for all credentials (DB + app)
│   └── environment_notes.md   # Python 3.10, dagster-env
│
├── src/                       # Core pipeline code (modular Python)
│   ├── utils/
│   │   └── config.py          # Centralized configuration
│   ├── ingestion/            # Stage 1: Load raw data
│   │   ├── ingest_crimes.py
│   │   ├── ingest_crashes.py
│   │   └── ingest_weather.py
│   ├── preprocessing/        # Stage 2: Clean and aggregate
│   │   ├── clean_crimes.py
│   │   ├── clean_crashes.py
│   │   ├── clean_weather.py
│   │   └── merge_data.py
│   ├── storage/              # Database helpers
│   │   ├── store_sql.py     # PostgreSQL connection
│   │   └── store_nosql.py   # MongoDB connection
│   └── analysis/             # Stage 3: Export for analysis
│       ├── export_crimes.py
│       ├── export_crashes.py
│       └── export_weather.py
│
├── orchestration/            # Dagster pipeline orchestration
│   └── dagster/
│       ├── definitions.py    # Dagster assets definition
│       ├── workspace.yaml    # Dagster workspace config
│       ├── assets/          # Individual pipeline assets
│       │   ├── crimes_assets.py
│       │   ├── crashes_assets.py
│       │   └── weather_assets.py
│       └── config/
│           ├── local.yaml   # Local environment config
│           └── prod.yaml    # Production config
│
├── notebooks/               # Jupyter analysis notebooks (6 stages)
│   ├── 00_quick_daily_eda.ipynb      # Quick EDA with Plotly interactives
│   ├── 01_data_overview.ipynb
│   ├── 02_data_quality_checks.ipynb
│   ├── 03_univariate_analysis.ipynb
│   ├── 04_bivariate_correlation.ipynb  # + Plotly scatter/heatmaps
│   ├── 05_time_series_analysis.ipynb   # + Plotly time series
│   └── 06_summary_insights.ipynb
│
├── streamlit_web_app/      # Interactive web dashboard
│   ├── app.py             # Main Streamlit application
│   ├── requirements.txt   # Streamlit-specific dependencies
│   ├── README.md         # Dashboard documentation
│   └── .streamlit/
│       └── config.toml   # Theme configuration
│
└── results/                # Generated outputs
    ├── figures/            # Static visualization PNGs
    ├── interactive_figures/ # Interactive Plotly HTML plots
    └── outputs/           # Analysis CSVs
        ├── summary_statistics.csv
        └── monthly_summary.csv
```

### Key Design Decisions

1. **Modular Code Structure**: Each module (ingestion, preprocessing, storage, analysis) can run independently or be orchestrated
2. **Centralized Configuration**: `src/utils/config.py` manages all paths, database credentials, and settings via environment variables
3. **Deterministic Pipelines**: All stages use TRUNCATE before reload for reproducibility
4. **Chunked Processing**: Cleaning and transformation stages process data in 50k-row chunks to minimize memory footprint (safe for millions of records)
5. **Proper Resource Management**: Cursor management via `with` context managers to prevent connection leaks
6. **Dagster Orchestration**: Optional workflow automation with dependency tracking and monitoring
7. **Database Separation**: PostgreSQL for structured data (crimes/crashes), MongoDB for semi-structured JSON (weather)
8. **Schema Types**: Wide numeric types (BIGINT, DOUBLE PRECISION) to prevent overflow; proper indexes for time-series queries
9. **Interactive Visualizations**: Plotly-based interactive plots in notebooks 04-05 with HTML exports; Streamlit web dashboard for exploration
10. **Dual Output Formats**: Static PNGs for reports, interactive HTML for web viewing and exploration

---

## Dagster Pipeline Architecture

The project uses **Dagster 1.8.8** as an optional orchestration layer that automates the ETL pipeline with dependency tracking, monitoring, and scheduling capabilities.

### Pipeline Flow Diagram

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         DATA INGESTION STAGE                            │
│                                                                         │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐        │
│  │  Raw Crimes  │      │ Raw Crashes  │      │ Raw Weather  │        │
│  │     CSV      │      │     CSV      │      │   API JSON   │        │
│  └──────┬───────┘      └──────┬───────┘      └──────┬───────┘        │
│         │                     │                     │                 │
│         ▼                     ▼                     ▼                 │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐        │
│  │crimes_raw    │      │crashes_raw   │      │weather_raw   │        │
│  │(PostgreSQL)  │      │(PostgreSQL)  │      │(MongoDB)     │        │
│  └──────┬───────┘      └──────┬───────┘      └──────┬───────┘        │
└─────────┼──────────────────────┼──────────────────────┼───────────────┘
          │                      │                      │
          │                      │                      │
┌─────────┼──────────────────────┼──────────────────────┼───────────────┐
│         │        DATA CLEANING & AGGREGATION STAGE    │               │
│         ▼                      ▼                      ▼               │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐        │
│  │crimes_clean  │      │crashes_clean │      │weather_clean │        │
│  │(PostgreSQL)  │      │(PostgreSQL)  │      │(MongoDB)     │        │
│  └──────┬───────┘      └──────┬───────┘      └──────┬───────┘        │
│         │                     │                     │                 │
│         ▼                     ▼                     ▼                 │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐        │
│  │crimes_daily  │      │crashes_daily │      │weather_daily │        │
│  │(PostgreSQL)  │      │(PostgreSQL)  │      │(MongoDB)     │        │
│  └──────┬───────┘      └──────┬───────┘      └──────┬───────┘        │
└─────────┼──────────────────────┼──────────────────────┼───────────────┘
          │                      │                      │
          └──────────────┬───────┴──────────────────────┘
                         │
┌────────────────────────┼──────────────────────────────────────────────┐
│                        │      MERGE & EXPORT STAGE                    │
│                        ▼                                              │
│                 ┌──────────────┐                                      │
│                 │ merged_data  │                                      │
│                 │    (CSV)     │                                      │
│                 └──────┬───────┘                                      │
│                        │                                              │
│          ┌─────────────┼─────────────┐                               │
│          ▼             ▼             ▼                               │
│   ┌────────────┐ ┌────────────┐ ┌────────────┐                      │
│   │  Crimes    │ │  Crashes   │ │  Weather   │                      │
│   │  Export    │ │  Export    │ │  Export    │                      │
│   │   (CSV)    │ │   (CSV)    │ │   (CSV)    │                      │
│   └────────────┘ └────────────┘ └────────────┘                      │
└──────────────────────────────────────────────────────────────────────┘
                         │
                         │
┌────────────────────────┼──────────────────────────────────────────────┐
│                        │         ANALYSIS STAGE                       │
│                        ▼                                              │
│         ┌──────────────────────────────────┐                         │
│         │   Jupyter Notebooks (00-06)      │                         │
│         │   + Plotly Interactive Plots     │                         │
│         └──────────────────────────────────┘                         │
│                        │                                              │
│                        ▼                                              │
│         ┌──────────────────────────────────┐                         │
│         │    Streamlit Web Dashboard       │                         │
│         │  (Interactive Exploration UI)    │                         │
│         └──────────────────────────────────┘                         │
└───────────────────────────────────────────────────────────────────────┘
```

### Dagster Asset Structure

The Dagster pipeline is organized into **Software-Defined Assets** that represent data artifacts and their dependencies:

#### Asset Groups
1. **Crimes Pipeline** (`crimes_assets.py`)
   - `crimes_raw_asset` → Loads CSV to PostgreSQL
   - `crimes_clean_asset` → Cleans and validates data
   - `crimes_daily_asset` → Aggregates to daily counts
   - `crimes_export_asset` → Exports to CSV

2. **Crashes Pipeline** (`crashes_assets.py`)
   - `crashes_raw_asset` → Loads CSV to PostgreSQL
   - `crashes_clean_asset` → Cleans and validates data
   - `crashes_daily_asset` → Aggregates to daily counts with injury metrics
   - `crashes_export_asset` → Exports to CSV

3. **Weather Pipeline** (`weather_assets.py`)
   - `weather_raw_asset` → Fetches JSON from Chicago API to MongoDB
   - `weather_clean_asset` → Cleans hourly records
   - `weather_daily_asset` → Aggregates to daily weather summaries
   - `weather_export_asset` → Exports to CSV

4. **Merge Asset** (`definitions.py`)
   - `merged_data_asset` → Joins all three datasets on date

### Dagster Features Used

- **Asset Dependencies**: Automatic execution ordering based on upstream/downstream relationships
- **Asset Materialization**: Each asset produces a concrete data artifact (table or file)
- **Execution Isolation**: Each asset runs in its own context with proper error handling
- **Monitoring Dashboard**: Real-time execution tracking via Dagster UI on port 3000
- **Incremental Updates**: Can re-materialize individual assets without full pipeline re-run
- **Logging & Metadata**: Each asset logs row counts, execution time, and data quality metrics
- **Configuration Management**: Environment-specific configs in `config/local.yaml` and `config/prod.yaml`

### Why Dagster?

Traditional ETL scripts run sequentially without visibility. Dagster provides:
1. **Dependency Graph Visualization**: See the entire pipeline flow in the UI
2. **Selective Re-execution**: Re-run only failed or updated assets
3. **Asset Lineage**: Track data transformations from source to analysis
4. **Backfill Support**: Re-process historical data with date partitions
5. **Monitoring & Alerts**: Track pipeline health and execution metrics
6. **Production Deployment**: Dagster Cloud integration for scheduled runs

---

## Prerequisites

Before running the project, make sure you have these installed:

1. **Python 3.10** (required—install from python.org or Windows Store)
2. **Docker Desktop** (for PostgreSQL container)
3. **MongoDB Community Server 8.2+** (standalone installation)
4. **PowerShell** (Windows) or Bash (Linux/Mac)

### Check Python Version

Verify you have Python 3.10 installed:
```powershell
python --version
```

If you have multiple Python versions, use the launcher to specify 3.10:
```powershell
py -3.10 --version
```

### Key Dagster Versions

- dagster==1.8.8
- dagster-webserver==1.8.8
- pendulum==3.0.0 (required by Dagster ≥1.8)

---

## Part 1: Database Setup

### Step 1.1: Start PostgreSQL (Docker)

PostgreSQL stores crime and crash data. The project includes a Docker Compose configuration in the `environment/` folder.

1. Navigate to the environment folder:
   ```powershell
   cd environment
   ```

2. Start the containers (PostgreSQL + pgAdmin):
   ```powershell
   docker-compose up -d
   ```

   This starts:
   - PostgreSQL 15 on port 5432 (uses credentials from `example.env`)
   - pgAdmin web interface on port 5050 (http://localhost:5050)

3. Verify containers are running:
   ```powershell
   docker ps
   ```
   You should see `chicago_postgres` and `chicago_pgadmin` containers running.

4. **Database credentials** (defined in `environment/example.env`):
   - Host: `localhost`
   - Port: `5432`
   - User: `postgres`
   - Password: `postgres`
   - Database: `chicago_project`

5. **(Optional) Access pgAdmin** at http://localhost:5050
   - Email: `admin@example.com`
   - Password: `admin`

### Step 1.2: Start MongoDB (Standalone)

MongoDB stores raw weather data from the Chicago API.

1. **If MongoDB is not installed**, download from:
   https://www.mongodb.com/try/download/community

2. **Start MongoDB** (Windows):
   - MongoDB typically starts automatically as a Windows service after installation
   - Check if running: Open Services (`services.msc`) and look for "MongoDB"
   - Or start manually from command line:
     ```powershell
     mongod --dbpath "C:\data\db"
     ```

3. **Start MongoDB** (Mac/Linux):
   ```bash
   brew services start mongodb-community  # Mac with Homebrew
   sudo systemctl start mongod            # Linux
   ```

4. **Verify MongoDB is running**:
   ```powershell
   mongosh "mongodb://127.0.0.1:27017"
   ```
   You should see a connection message and the `mongosh>` prompt.
   Type `exit` to leave the shell.

5. **MongoDB credentials** (default, no authentication):
   - URI: `mongodb://127.0.0.1:27017`
   - Database: `chicago_project`
   - Collections: `weather_raw`, `weather_clean` (created automatically by pipeline)

---

## Part 2: Python Environment Setup

### Step 2.1: Create Environment Configuration

1. Copy the environment template:
   ```powershell
   cd Team2_Code
   cp environment\example.env .env
   ```

2. Edit `.env` to match your database credentials (defaults should work):
   ```
   # MongoDB configuration
   MONGODB_URI=mongodb://127.0.0.1:27017
   MONGO_DB_NAME=chicago_project
   
   # PostgreSQL configuration
   PGHOST=localhost
   PGPORT=5432
   PGUSER=postgres
   PGPASSWORD=postgres
   PGDATABASE=chicago_project
   ```

   **Note**: All environment variable names match those used in `src/utils/config.py` for consistency. The `docker-compose.yml` in the `environment/` folder uses these same credentials from `example.env` to initialize PostgreSQL, ensuring reproducibility across development environments.

### Step 2.2: Create Python Virtual Environment

The project uses a **Python 3.10 virtual environment** (venv) with 140+ dependencies installed from `requirements.txt`.

Create the virtual environment:
```powershell
py -3.10 -m venv dag_env
```

This creates a `dag_env/` folder with an isolated Python 3.10 environment for this project.

### Step 2.3: Activate Virtual Environment

Activate the virtual environment:

**Windows (PowerShell)**:
```powershell
.\dag_env\Scripts\Activate.ps1
```

**Windows (Command Prompt)**:
```cmd
dag_env\Scripts\activate.bat
```

**Mac/Linux**:
```bash
source dag_env/bin/activate
```

You should see `(dag_env)` appear in your terminal prompt.

### Step 2.4: Install Dependencies

Install all required packages from requirements.txt:

```powershell
pip install --upgrade pip
pip install -r requirements.txt
```

This installs 140+ packages including Dagster, Pandas, psycopg2 (PostgreSQL), PyMongo, Jupyter, nbformat, Plotly, and Streamlit.

### Step 2.5: Verify Installation

Check that key packages are installed:
```powershell
pip list | Select-String -Pattern 'dagster|pandas|psycopg2|pymongo'
```

Expected packages:
- dagster==1.8.8
- dagster-webserver==1.8.8
- pandas==2.2.3
- psycopg2-binary==2.9.11
- PyMongo==4.7.2
- grpcio==1.56.2, watchdog==5.0.2 (Dagster runtime deps)
- matplotlib==3.9.2, seaborn==0.13.2, scipy==1.15.3 (for notebooks)
- pendulum==3.0.0 (for Dagster ≥1.8)

**All packages are compatible with Python 3.10.**

---

## Part 3: Running the Pipelines

You have three options for running the pipelines: manual module execution, Dagster UI, or full orchestration.

### Option 1: Manual Module Execution

Run each module independently to process data stage by stage.

#### Step 3.1: Ingest Raw Data

**Crimes** (loads CSV to PostgreSQL crimes_raw):
```powershell
python -m src.ingestion.ingest_crimes
```

**Crashes** (loads CSV to PostgreSQL crashes_raw):
```powershell
python -m src.ingestion.ingest_crashes
```

**Weather** (fetches JSON from API, saves to MongoDB weather_raw):
```powershell
python -m src.ingestion.ingest_weather
```

#### Step 3.2: Clean and Aggregate

**Crimes** (cleans to crimes_clean, aggregates to crimes_daily):
```powershell
python -m src.preprocessing.clean_crimes
```

**Crashes** (cleans to crashes_clean, aggregates to crashes_daily):
```powershell
python -m src.preprocessing.clean_crashes
```

**Weather** (cleans hourly data, aggregates to daily, saves to MongoDB weather_clean):
```powershell
python -m src.preprocessing.clean_weather
```

#### Step 3.3: Merge Data

Merge all three datasets on date:
```powershell
python -m src.preprocessing.merge_data
```

Creates `data/processed/merged_data.csv` with combined crime, crash, and weather data.

#### Step 3.4: Export for Analysis

**Crimes**:
```powershell
python -m src.analysis.export_crimes
```

**Crashes**:
```powershell
python -m src.analysis.export_crashes
```

**Weather**:
```powershell
python -m src.analysis.export_weather
```

### Option 2: Dagster UI (Interactive) **[RECOMMENDED]**

Run pipelines through Dagster's web interface with visual monitoring, dependency graphs, and real-time logs.

1. Start Dagster development server (from project root after activating venv):
   ```powershell
   dagster dev -w orchestration\dagster\workspace.yaml
   ```

2. Open browser to `http://localhost:3000`

3. Navigate to **Assets** tab to see the complete pipeline dependency graph

4. Materialize assets individually or in groups:
   - Click on an asset (e.g., `crimes_raw_asset`)
   - Click **Materialize** button
   - Watch real-time execution logs and progress
   - Dagster automatically materializes upstream dependencies first
 via CLI:

**Materialize all assets** (entire pipeline):
```powershell
cd orchestration\dagster
dagster asset materialize --select '*'
```

**Materialize specific asset group**:
```powershell
dagster asset materialize --select 'crimes_pipeline/*'
dagster asset materialize --select 'weather_pipeline/*'
```

**Materialize single asset and its dependencies**:
```powershell
dagster asset materialize --select '+merged_data_asset'  # Runs all upstream assets
dagster asset materialize --select 'crimes_daily_asset+'  # Runs asset and downstream
```

**Check asset status**:
```powershell
dagster asset list  # Show all available assets
```

This approach provides automated dependency resolution—Dagster ensures upstream assets are materialized before downstream ones
6. **Features**:
   - Visual dependency graph showing data lineage
   - Real-time execution logs per asset
   - Asset metadata (row counts, execution time, timestamps)
   - Selective re-runs (only materialize what changed)
   - Historical run tracking and error debugging
   - Backfill support for date-partitioned assets

### Option 3: Full Orchestration (Command Line)

Run all pipelines with dependencies managed by Dagster:
```powershell
cd orchestration\dagster
dagster asset materialize --select '*'
```

This runs all three pipelines in the correct order.

---

## Part 4: Running Jupyter Notebooks

The project includes **7 analysis notebooks** that provide comprehensive exploratory data analysis, statistical insights, and interactive visualizations. Notebooks 00, 04, and 05 include **Plotly interactive plots** that are saved as standalone HTML files.

### Step 4.1: Start Jupyter

```powershell
cd notebooks
jupyter notebook
```

### Step 4.2: Run Notebooks in Order

#### 00_quick_daily_eda.ipynb ⚡ **[START HERE]**
**Purpose**: Quick exploratory data analysis on daily aggregated data  
**Outputs**: 9 interactive Plotly visualizations + static matplotlib plots  
**Key Visualizations**:
- Daily temperature trends with 30-day rolling average
- Rainfall distribution histogram
- Temperature by month boxplot (seasonal patterns)
- 30-day rolling average of total crimes
- Total crimes by day of week
- Crimes distribution histogram
- 7-day rolling average of total crashes
- Injuries by severity (line chart and stacked bar chart)

**Interactive Features**: All plots saved as HTML to `results/interactive_figures/` with hover tooltips, zoom, and pan capabilities.

---

#### 01_data_overview.ipynb
**Purpose**: Load and inspect processed datasets (crimes, crashes, weather)  
**Key Tasks**:
- Load merged_data.csv and individual clean datasets
- Display data types, shapes, and sample rows
- Identify column names and data structure
- Check date ranges and coverage

---

#### 02_data_quality_checks.ipynb
**Purpose**: Comprehensive data quality validation  
**Key Checks**:
- Missing values analysis (nulls, NaNs)
- Duplicate detection across all datasets
- Data integrity validation (date consistency, numeric ranges)
- Outlier detection and flagging

---

#### 03_univariate_analysis.ipynb
**Purpose**: Analyze distributions of individual variables  
**Key Analysis**:
- Histograms and density plots for all numeric variables
- Summary statistics (mean, median, std, quartiles)
- Boxplots for outlier visualization
- Frequency distributions for categorical variables

---

#### 04_bivariate_correlation.ipynb 📊 **[INTERACTIVE]**
**Purpose**: Explore relationships between weather and safety metrics  
**Outputs**: 8 interactive Plotly scatter plots and heatmaps + static versions  
**Key Visualizations**:
- Total crashes vs. temperature (scatter with OLS trendline)
- Total crashes vs. total rain (scatter with hover data)
- Total crimes vs. temperature (scatter)
- Temperature bins analysis (mean crashes and crimes by temp range)
- Full correlation heatmap (all numeric variables)
- Weather-safety subset heatmap (focus on key relationships)
- Top 10 strongest correlations (bar chart)

**Interactive Features**: Hover to see exact values, zoom into regions of interest, pan across data, export as PNG.

---

#### 05_time_series_analysis.ipynb 📈 **[INTERACTIVE]**
**Purpose**: Analyze temporal trends and seasonal patterns  
**Outputs**: 3 interactive Plotly time series plots + static versions  
**Key Visualizations**:
- Daily counts (crashes + crimes) over entire period
- 7-day rolling average (smoothed trends)
- Monthly mean aggregation (long-term patterns)

**Interactive Features**: Unified hover mode (compare multiple series simultaneously), date range selection, trend identification.

---

#### 06_summary_insights.ipynb
**Purpose**: Generate final summary statistics and export analysis results  
**Key Outputs**:
- Summary statistics CSV (`results/outputs/summary_statistics.csv`)
- Monthly summary CSV (`results/outputs/monthly_summary.csv`)
- Key findings and insights markdown report
- Final visualization exports

---

### Output Directories

All notebooks save outputs to structured directories:

- **`results/figures/`**: Static PNG visualizations (matplotlib/seaborn) for reports and presentations
- **`results/interactive_figures/`**: Interactive HTML plots (Plotly) for web viewing and exploration
  - `00_quick_daily_eda_*.html` (9 files)
  - `04_bivariate_correlation_*.html` (8 files)
  - `05_time_series_analysis_*.html` (3 files)
- **`results/outputs/`**: CSV exports of summary statistics and aggregated results

### Recommended Workflow

1. **Quick Start**: Run notebook 00 first for immediate insights (5 minutes)
2. **Deep Dive**: Run notebooks 01-06 sequentially for comprehensive analysis (30-45 minutes total)
3. **Interactive Exploration**: Open HTML files in browser for interactive data exploration
4. **Web Dashboard**: Launch Streamlit app (Part 5) for no-code interactive analysis

---

## Part 5: Running the Streamlit Web Dashboard

The project includes an interactive web dashboard built with Streamlit for exploring the data without running notebooks.

### Step 5.1: Navigate to Streamlit App

```powershell
cd streamlit_web_app
```

### Step 5.2: Install Streamlit Dependencies (if needed)

The main `requirements.txt` includes Streamlit, but if running separately:
```powershell
pip install -r requirements.txt
```

### Step 5.3: Run the Dashboard

**Option A: Using virtual environment** (recommended):
```powershell
python -m streamlit run app.py
```

**Option B: If multiple Python processes occupy port 8501**, stop them first:
```powershell
# Find and kill all Python processes
Get-Process | Where-Object {$_.ProcessName -like "*python*"} | Stop-Process -Force

# Then start Streamlit on a different port
python -m streamlit run app.py --server.port 8502
```

The dashboard will open in your browser at `http://localhost:8501` (or `http://localhost:8502` if using the alternative port)

### Dashboard Features

1. **Overview Page**: Dataset statistics, sample data, and summary metrics
2. **Time Series Analysis**: Interactive plots with date range filtering and adjustable rolling windows
3. **Correlation Analysis**: Dynamic scatter plots, correlation heatmaps with hover details
4. **Interactive Exploration**: Custom visualizations with variable selection and data filtering

All visualizations are interactive with hover tooltips, zoom, and pan. No code execution required—just point and click.

---

## Part 6: Verification

### Verify PostgreSQL Data

Connect to PostgreSQL and check row counts:
```powershell
docker exec -it chicago_postgres psql -U postgres -d chicago_project
```

```sql
SELECT 'crimes_raw' AS table_name, COUNT(*) AS row_count FROM crimes_raw
UNION ALL
SELECT 'crimes_clean', COUNT(*) FROM crimes_clean
UNION ALL
SELECT 'crimes_daily', COUNT(*) FROM crimes_daily
UNION ALL
SELECT 'crashes_raw', COUNT(*) FROM crashes_raw
UNION ALL
SELECT 'crashes_clean', COUNT(*) FROM crashes_clean
UNION ALL
SELECT 'crashes_daily', COUNT(*) FROM crashes_daily;
```

Expected results (approximate):
- `crimes_raw`: 8.5 million rows
- `crimes_clean`: 8.5 million rows
- `crimes_daily`: 9,000 rows (2001-2025 dates)
- `crashes_raw`: 1 million rows
- `crashes_clean`: 1 million rows
- `crashes_daily`: 4,500 rows

### Verify MongoDB Data

Check weather collections:
```powershell
mongosh "mongodb://127.0.0.1:27017/chicago_project"
```

```javascript
db.weather_raw.countDocuments()    // Expected: ~196,720 hourly records
db.weather_clean.countDocuments()  // Expected: ~3,501 daily records
exit
```

### Verify CSV Exports

Check that processed files exist:
```powershell
ls data\processed\
```

Expected files:
- `clean_crime.csv`
- `clean_crime_daily.csv`
- `clean_crashes.csv`
- `clean_crashes_daily.csv`
- `clean_weather_hourly.csv`
- `clean_weather_daily.csv`
- `merged_data.csv`

### Verify Analysis Outputs

Check results folder:
```powershell
ls results\figures\
ls results\interactive_figures\
ls results\outputs\
```

Expected:
- Multiple PNG files in `figures/` (correlation heatmaps, time series plots, distributions)
- Multiple HTML files in `interactive_figures/` (Plotly interactive versions from notebooks 00, 04, 05)
- `summary_statistics.csv` and `monthly_summary.csv` in `outputs/`

---

## Troubleshooting

### Issue: DLL load failed / "The filename or extension is too long" (Windows)
**Cause**: Windows MAX_PATH limit (260 characters) exceeded due to deep folder nesting in virtual environment paths.

**Solutions** (choose one):

**Option 1 - Move project to shorter path (Recommended)**:
```powershell
# Move project to root or shorter location
Move-Item "C:\Users\...\Team2_Code" "C:\Projects\Team2_Code"
cd C:\Projects\Team2_Code
# Recreate virtual environment
py -3.10 -m venv dag_env
.\dag_env\Scripts\Activate.ps1
pip install -r requirements.txt
```

**Option 2 - Enable Windows long path support**:
1. Open Registry Editor (Win+R → `regedit`)
2. Navigate to: `HKEY_LOCAL_MACHINE\SYSTEM\CurrentControlSet\Control\FileSystem`
3. Set `LongPathsEnabled` to `1` (DWORD 32-bit)
4. Restart computer
5. Recreate virtual environment after restart

**Option 3 - Use external virtual environment**:
```powershell
# Create venv at shorter path
py -3.10 -m venv C:\venvs\team2
C:\venvs\team2\Scripts\Activate.ps1
cd "path\to\Team2_Code"
pip install -r requirements.txt
```

**Note**: If you encounter this error with statsmodels, plotly, or streamlit imports, it indicates the full path to DLL files in `dag_env\lib\site-packages\` exceeds Windows limits. Moving to a shorter path is the quickest solution.

### Issue: PostgreSQL container won't start
**Solution**: Check if port 5432 is already in use:
```powershell
netstat -ano | findstr :5432
```
If occupied, stop the conflicting service or change the port in docker-compose.yml.

### Issue: MongoDB connection refused
**Solution**: Verify MongoDB service is running:
```powershell
Get-Service | Where-Object {$_.Name -like "*mongo*"}
```
If not running, start it: `net start MongoDB`

### Issue: Python module import errors
**Solution**: Ensure the virtual environment is activated and run from project root:
```powershell
.\dag_env\Scripts\Activate.ps1  # Activate venv
cd Team2_Code  # Must be in project root
python -m src.ingestion.ingest_crimes
```

If activation fails, check PowerShell execution policy:
```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
```

### Issue: Dagster web UI won't load
**Solution**: Check if port 3000 is available and dagster-webserver is installed:
```powershell
pip install dagster-webserver
```

### Issue: PostgreSQL connection refused (ingestion/clean pipelines)
**Solution**: Ensure PostgreSQL is running and credentials match `.env`:
```powershell
docker ps  # expect chicago_postgres
psql -h localhost -p 5432 -U postgres -d chicago_project -c "SELECT 1;"
```
If it fails, start the container (`docker-compose up -d`) or update `.env` host/port/user/password.

### Issue: CSV files not found
**Solution**: Place raw data files in `data/raw/` directory:
- `Crimes_-_2001_to_Present.csv`
- `Traffic_Crashes_-_Crashes.csv`

### Issue: Out of memory during processing
**Solution**: Cleaning stages now use 50k-row chunking by default (memory-safe for 700k+ crash records and 8.5M+ crimes). If still experiencing issues, adjust ingest chunk size in `src/utils/config.py`:
```python
CSV_CHUNK_SIZE = 50000  # Ingest chunk size
```
Preprocessing stages automatically use 50k chunks internally (in `src/preprocessing/clean_*.py`).

### Issue: "psycopg2.InterfaceError: cursor already closed"
**Solution**: This error occurred when reusing cursors across multiple database operations. Fixed by using context managers for proper cursor lifecycle:
```python
# Correct pattern (used in all preprocessing stages):
with conn.cursor() as cur:  # Fresh cursor per chunk
    execute_values(cur, insert_sql, records, page_size=10000)
conn.commit()  # Commit outside cursor context
```
All preprocessing stages now use this pattern and should not raise cursor errors.

---

## Expected Runtime

  - **Dagster 1.8.8** provides optional automation layer with:
    - Visual dependency graphs and data lineage tracking
    - Asset-based architecture (12 assets across 3 pipelines + 1 merge asset)
    - Real-time execution monitoring via web UI (port 3000)
    - Selective re-materialization (only run changed assets)
    - Production deployment support via Dagster Cloud
  - **Alternative**: Manual module execution via `python -m src.ingestion.ingest_crimes` etc.
- **Crimes ingestion**: 5-10 minutes
- **Crimes preprocessing**: 3-5 minutes
- **Crashes ingestion**: 2-3 minutes
- **Crashes preprocessing**: 1-2 minutes
- **Weather ingestion**: 1-2 minutes
- **Weather preprocessing**: 1 minute
- **Merge**: 30 seconds
- **Total**: 15-25 minutes for complete pipeline

### Notebook Execution Status

All 7 analysis notebooks have been executed successfully with Plotly interactive visualizations:

- **00_quick_daily_eda.ipynb**: ✅ Executed (19 cells) - 9 interactive Plotly plots generated
- **01_data_overview.ipynb**: ✅ Executed - Dataset inspection and structure validation
- **02_data_quality_checks.ipynb**: ✅ Executed - Data quality metrics and validation
- **03_univariate_analysis.ipynb**: ✅ Executed - Distribution analysis for all variables
- **04_bivariate_correlation.ipynb**: ✅ Executed (17 cells) - 8 interactive Plotly correlation plots + statistical testing
- **05_time_series_analysis.ipynb**: ✅ Executed (9 cells) - 3 interactive Plotly time-series plots + trend analysis
- **06_summary_insights.ipynb**: ✅ Executed - Final statistics export and summary generation

All generated interactive HTML files are saved in `results/interactive_figures/` for standalone viewing and exploration.
  - **Dagster 1.8.8** provides optional automation layer with:
    - Visual dependency graphs and data lineage tracking
    - Asset-based architecture (12 assets across 3 pipelines + 1 merge asset)
    - Real-time execution monitoring via web UI (port 3000)
    - Selective re-materialization (only run changed assets)
    - Production deployment support via Dagster Cloud
  - **Alternative**: Manual module execution via `python -m src.ingestion.ingest_crimes` etc.
- **Crimes ingestion**: 5-10 minutes
- **Crimes preprocessing**: 3-5 minutes
- **Crashes ingestion**: 2-3 minutes
- **Crashes preprocessing**: 1-2 minutes
- **Weather ingestion**: 1-2 minutes
- **Weather preprocessing**: 1 minute
- **Merge**: 30 seconds
- **Total**: 15-25 minutes for complete pipeline

---

## Additional Notes

- **Environment**: Python 3.10 virtual environment (venv) with 140+ packages from requirements.txt
- **Reproducibility**: All pipelines use deterministic reloading (TRUNCATE before insert)
- **Database Schema**: Raw tables use TEXT columns for flexibility; clean tables have proper types with BIGINT for large counts, DOUBLE PRECISION for coordinates
- **Data Aggregation**: Daily aggregations provide time-series ready datasets for analysis and visualization
- **Storage Separation**: PostgreSQL for structured data (crimes/crashes), MongoDB for semi-structured JSON (weather)
- **Orchestration**: Dagster 1.8.8 provides optional automation layer with monitoring and dependency tracking
- **Memory Efficiency**: Chunked processing (50k rows per iteration) prevents memory overflow on large datasets (700k+ crashes, 8.5M+ crimes)
- **Analysis**: 7 Jupyter notebooks (00-06) for exploratory analysis and insights, with Plotly interactives in notebooks 00, 04, 05
- **Web Dashboard**: Streamlit app provides no-code interactive exploration with dynamic filtering and visualizations
- **Visualization Formats**: Dual output—static PNGs for reports, interactive HTML/Streamlit for web exploration
- **Documentation**: See `database/sql/create_tables.sql` for schema reference, `database/sql/queries.sql` for analytical examples, and `database/nosql/mongo_notes.md` for MongoDB design (collections, indexes, aggregation examples)

---

**Last Updated**: December 16, 2025  
**Project**: CA2 - Programming for Artificial Intelligence (Singh)  
**Architecture**: Modular ETL with Dagster 1.8.8 Orchestration + Streamlit Dashboard  
**Environment**: Python 3.10 venv with 160+ packages (includes Streamlit, Plotly, statsmodels)  
**Key Optimizations**: Chunked processing (50k rows), context-managed cursors, BIGINT schema, indexed daily tables  
**Visualization**: Static PNGs + Interactive Plotly HTML + Streamlit web dashboard  
**Tested On**: Windows with PowerShell (Mac/Linux commands also provided)  
**Pipeline Status**: Full execution verified (ingestion → chunked cleaning → aggregation → merge → export → interactive viz)
