# Weather & Urban Safety Dashboard

Interactive Streamlit dashboard for exploring relationships between weather conditions and urban safety incidents.

## Features

- **Overview**: Dataset statistics and sample data
- **Time Series Analysis**: Interactive plots with date range filtering and rolling averages
- **Correlation Analysis**: Scatter plots and correlation heatmaps
- **Interactive Exploration**: Custom visualizations and data filtering

## Installation

```bash
pip install -r requirements.txt
```

## Running the App

From the `streamlit_web_app` directory:

```bash
streamlit run app.py
```

The app will open in your default browser at `http://localhost:8501`

## Data Requirements

The app expects the merged dataset at:
```
../data/processed/merged_data.csv
```

Ensure you've run the data processing pipeline before launching the dashboard.

## Usage

1. Use the sidebar to navigate between different analysis pages
2. Apply filters and adjust parameters to customize visualizations
3. Hover over plots for detailed information
4. Download data and charts as needed

## Structure

```
streamlit_web_app/
├── app.py              # Main Streamlit application
├── requirements.txt    # Python dependencies
└── README.md          # This file
```

## Future Enhancements

- Add forecasting capabilities
- Include statistical test results
- Export report generation
- Multi-page architecture with separate modules
- Custom styling and themes
