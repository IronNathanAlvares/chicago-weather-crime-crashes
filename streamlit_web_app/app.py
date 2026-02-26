"""
Streamlit Web App for Weather & Urban Safety Analysis
======================================================
Interactive dashboard for exploring relationships between weather conditions
and urban safety incidents (crashes and crimes).
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from pathlib import Path

# Page configuration
st.set_page_config(
    page_title="Weather & Urban Safety Dashboard",
    page_icon="🌦️",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Title and description
st.title("🌦️ Weather & Urban Safety Analysis Dashboard")
st.markdown("""
This dashboard explores the relationships between weather conditions and urban safety incidents 
(traffic crashes and crimes) using data from Chicago spanning 2015-2025.
""")

# Sidebar navigation
st.sidebar.title("Navigation")
page = st.sidebar.radio(
    "Select a page:",
    ["Overview", "Time Series Analysis", "Correlation Analysis", "Interactive Exploration"]
)

# Data loading
@st.cache_data
def load_data():
    """Load the merged dataset from processed data."""
    data_path = Path("../data/processed/merged_data.csv")
    try:
        df = pd.read_csv(data_path)
        df['date'] = pd.to_datetime(df['date'], errors='coerce')
        # Convert date to string for Arrow serialization compatibility
        df['date_str'] = df['date'].dt.strftime('%Y-%m-%d')
        return df
    except FileNotFoundError:
        st.error(f"Data file not found: {data_path}")
        return None
    except Exception as e:
        st.error(f"Error loading data: {e}")
        return None

df = load_data()

if df is None:
    st.stop()

# Page content
if page == "Overview":
    st.header("📊 Dataset Overview")
    
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Total Records", f"{len(df):,}")
    with col2:
        st.metric("Date Range", f"{df['date'].min().year} - {df['date'].max().year}")
    with col3:
        st.metric("Avg Daily Crashes", f"{df['crash_total'].mean():.1f}")
    with col4:
        st.metric("Avg Daily Crimes", f"{df['total_crimes'].mean():.1f}")
    
    st.subheader("Sample Data")
    # Display without date column to avoid Arrow serialization issues
    display_cols = [col for col in df.columns if col != 'date']
    st.dataframe(df[display_cols].head(10), width='stretch')
    
    st.subheader("Dataset Statistics")
    st.dataframe(df[display_cols].describe(), width='stretch')

elif page == "Time Series Analysis":
    st.header("📈 Time Series Analysis")
    
    # Date range filter
    st.sidebar.subheader("Filters")
    min_date = df['date'].min().date()
    max_date = df['date'].max().date()
    date_range = st.sidebar.date_input(
        "Select date range:",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date
    )
    
    if len(date_range) == 2:
        mask = (df['date'].dt.date >= date_range[0]) & (df['date'].dt.date <= date_range[1])
        filtered_df = df[mask]
        
        # Daily counts
        st.subheader("Daily Counts")
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=filtered_df['date'], 
            y=filtered_df['crash_total'],
            mode='lines',
            name='Crashes',
            line=dict(color='#1f77b4')
        ))
        fig.add_trace(go.Scatter(
            x=filtered_df['date'],
            y=filtered_df['total_crimes'],
            mode='lines',
            name='Crimes',
            line=dict(color='#ff7f0e')
        ))
        fig.update_layout(
            title="Daily Crashes and Crimes",
            xaxis_title="Date",
            yaxis_title="Count",
            hovermode='x unified',
            height=500
        )
        st.plotly_chart(fig, width='stretch')
        
        # Rolling average
        st.subheader("7-Day Rolling Average")
        window = st.slider("Select rolling window (days):", 3, 30, 7)
        roll = filtered_df.set_index('date')[['crash_total', 'total_crimes']].rolling(window=window).mean().reset_index()
        
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=roll['date'],
            y=roll['crash_total'],
            mode='lines',
            name=f'Crashes ({window}-day avg)',
            line=dict(color='#1f77b4', width=2)
        ))
        fig.add_trace(go.Scatter(
            x=roll['date'],
            y=roll['total_crimes'],
            mode='lines',
            name=f'Crimes ({window}-day avg)',
            line=dict(color='#ff7f0e', width=2)
        ))
        fig.update_layout(
            title=f"{window}-Day Rolling Average",
            xaxis_title="Date",
            yaxis_title="Count",
            hovermode='x unified',
            height=500
        )
        st.plotly_chart(fig, width='stretch')

elif page == "Correlation Analysis":
    st.header("🔗 Correlation Analysis")
    
    weather_cols = ["avg_temp", "avg_humidity", "avg_wind", "total_rain"]
    safety_cols = ["crash_total", "injuries_total", "total_crimes"]
    
    # Scatter plots
    st.subheader("Weather vs Safety Incidents")
    col1, col2 = st.columns(2)
    
    with col1:
        weather_var = st.selectbox("Select weather variable:", weather_cols)
    with col2:
        safety_var = st.selectbox("Select safety variable:", safety_cols)
    
    fig = px.scatter(
        df,
        x=weather_var,
        y=safety_var,
        opacity=0.4,
        trendline="ols",
        title=f"{safety_var} vs {weather_var}"
    )
    fig.update_layout(height=500)
    st.plotly_chart(fig, width='stretch')
    
    # Correlation matrix
    st.subheader("Correlation Matrix")
    corr_data = df[weather_cols + safety_cols].corr()
    
    fig = go.Figure(data=go.Heatmap(
        z=corr_data.values,
        x=corr_data.columns,
        y=corr_data.index,
        colorscale="RdBu_r",
        zmid=0,
        text=corr_data.values,
        texttemplate='%{text:.2f}',
        textfont={"size": 10},
        colorbar=dict(title="Correlation")
    ))
    fig.update_layout(
        title="Weather & Safety Correlation Matrix",
        height=600
    )
    st.plotly_chart(fig, width='stretch')

elif page == "Interactive Exploration":
    st.header("🔍 Interactive Exploration")
    
    st.subheader("Custom Visualizations")
    
    # Variable selection
    all_numeric_cols = df.select_dtypes(include=['float64', 'int64']).columns.tolist()
    
    col1, col2 = st.columns(2)
    with col1:
        x_var = st.selectbox("X-axis variable:", all_numeric_cols, index=0)
    with col2:
        y_var = st.selectbox("Y-axis variable:", all_numeric_cols, index=1 if len(all_numeric_cols) > 1 else 0)
    
    plot_type = st.radio("Plot type:", ["Scatter", "Line", "Box"])
    
    if plot_type == "Scatter":
        fig = px.scatter(df, x=x_var, y=y_var, opacity=0.5)
    elif plot_type == "Line":
        fig = px.line(df.sort_values('date'), x='date', y=y_var)
    else:  # Box
        fig = px.box(df, y=y_var)
    
    fig.update_layout(height=500)
    st.plotly_chart(fig, width='stretch')
    
    # Data table with filters
    st.subheader("Filtered Data Table")
    
    if st.checkbox("Show filters"):
        available_cols = [col for col in df.columns if col != 'date']
        default_cols = available_cols[:7] if len(available_cols) >= 7 else available_cols
        cols_to_filter = st.multiselect("Select columns to display:", available_cols, default=default_cols)
        n_rows = st.slider("Number of rows to display:", 10, 100, 20)
        st.dataframe(df[cols_to_filter].head(n_rows), width='stretch')

# Footer
st.sidebar.markdown("---")
st.sidebar.info("""
**About this dashboard:**  
Analyzing weather impacts on urban safety in Chicago (2015-2025).  
Data sources: Chicago Data Portal
""")
