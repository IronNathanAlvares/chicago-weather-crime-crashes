# MongoDB Usage Notes

## Why MongoDB?

MongoDB was used to store semi-structured and high-volume raw data,
specifically weather data retrieved from a public API.

The weather dataset arrives in JSON format with nested structures,
which makes MongoDB a suitable choice compared to a relational database.

---

## How MongoDB is used in this project

- Raw weather data is ingested directly into MongoDB collections.
- MongoDB acts as a persistent raw data storage layer.
- Data cleaning, aggregation, and feature engineering are performed
  in Python using Pandas after loading data from MongoDB.

---

## Design Decision

MongoDB is intentionally used only for raw data storage.
All analytical transformations are kept deterministic and reproducible
within the Python pipeline.

This separation ensures:
- Clear raw vs processed data boundaries
- Reproducibility
- Simpler integration with downstream analytics

---

## MongoDB Collections Schema

### `weather_raw` Collection

**Purpose**: Store raw daily weather observations from API

**Document Structure**:
```json
{
  "_id": ObjectId,
  "date": "2024-01-15",
  "temp_high": 45.2,
  "temp_low": 32.1,
  "temp_avg": 38.65,
  "precipitation": 0.25,
  "wind_speed": 12.5,
  "humidity": 65,
  "pressure": 1013.25,
  "cloud_cover": 50,
  "conditions": "Partly Cloudy",
  "sunrise": "07:15",
  "sunset": "17:45",
  "source": "weather_api",
  "ingested_at": ISODate("2024-01-15T12:00:00Z")
}
```

**Field Types**:
| Field | Type | Notes |
|-------|------|-------|
| `_id` | ObjectId | Auto-generated unique ID |
| `date` | String (YYYY-MM-DD) | Used for joins with SQL tables |
| `temp_high` | Double | Temperature in °F |
| `temp_low` | Double | Temperature in °F |
| `temp_avg` | Double | Calculated average |
| `precipitation` | Double | Inches |
| `wind_speed` | Double | Miles per hour |
| `humidity` | Integer | Percentage (0-100) |
| `pressure` | Double | Millibars |
| `cloud_cover` | Integer | Percentage (0-100) |
| `conditions` | String | Free-text weather description |
| `sunrise` | String | HH:MM format |
| `sunset` | String | HH:MM format |
| `source` | String | Data source identifier |
| `ingested_at` | ISODate | Timestamp when inserted |

**Indexes**:
```javascript
// Index on date for fast filtering
db.weather_raw.createIndex({ "date": 1 });

// Compound index for date + condition queries
db.weather_raw.createIndex({ "date": 1, "conditions": 1 });

// Index on ingestion timestamp for data lineage
db.weather_raw.createIndex({ "ingested_at": 1 });
```

---

## Example MongoDB Queries

### 1. Find weather for a specific date
```javascript
db.weather_raw.findOne({ "date": "2024-01-15" })
```

### 2. Find days with precipitation > 0.5 inches
```javascript
db.weather_raw.find({ "precipitation": { $gt: 0.5 } })
```

### 3. Find all "Rainy" days
```javascript
db.weather_raw.find({ "conditions": /Rainy/ })
```

### 4. Aggregation: Average temperature per month
```javascript
db.weather_raw.aggregate([
  {
    $project: {
      year_month: { $substr: ["$date", 0, 7] },
      temp_avg: 1
    }
  },
  {
    $group: {
      _id: "$year_month",
      avg_temp: { $avg: "$temp_avg" },
      count: { $sum: 1 }
    }
  },
  { $sort: { "_id": 1 } }
])
```

### 5. Find coldest days (top 10)
```javascript
db.weather_raw.find().sort({ "temp_low": 1 }).limit(10)
```

### 6. Export to CSV (via Python/Pandas)
```python
# See src/ingestion/ingest_weather.py for example
from pymongo import MongoClient
import pandas as pd

client = MongoClient('mongodb://localhost:27017')
db = client['chicago_project']
weather_raw = db['weather_raw']

df = pd.DataFrame(list(weather_raw.find()))
df.to_csv('weather_export.csv', index=False)
```

---

## Schema Design Notes

**Why this structure?**
- **Flat document**: Avoids deep nesting for simple weather metrics
- **Date field**: Matches PostgreSQL crash/crime tables for easy joins in Python
- **ISO timestamps**: MongoDB native support for time-based operations
- **Flexible growth**: Easy to add new fields (wind_gust, UV index, etc.)

**Data Flow**:
```
Weather API → MongoDB (raw) → Python/Pandas (clean) → PostgreSQL (optional) → Notebooks (analysis)
```

**Handling Missing Data**:
- Null values are stored as `null` in MongoDB
- Python cleaning (`src/preprocessing/`) handles null → imputation or exclusion

---

## MongoDB vs PostgreSQL in this Project

| Aspect | MongoDB | PostgreSQL |
|--------|---------|------------|
| **Purpose** | Raw weather (semi-structured) | Crashes & crimes (fully typed) |
| **Schema** | Flexible documents | Strict tables |
| **Queries** | Aggregation pipeline, Pandas | SQL, custom Python |
| **Indexes** | On date, conditions | On crash_date, crime_date |
| **Joins** | In Python via Pandas | Via SQL JOINs |
