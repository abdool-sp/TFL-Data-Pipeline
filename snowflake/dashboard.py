import os
from pathlib import Path

import altair as alt
import pandas as pd
import snowflake.connector
import streamlit as st
from dotenv import load_dotenv


env_path = Path(__file__).resolve().parent.parent / '.env'
load_dotenv(dotenv_path=env_path)

REFRESH_INTERVAL = "30s"
DAY_ORDER = [
    'Daily', 'Monday to Friday', 'Monday to Thursday', 'Monday', 'Tuesday', 'Wednesday',
    'Thursday', 'Friday', 'Saturday', 'Sunday'
]

st.set_page_config(
    page_title="TfL Transport Dashboard",
    page_icon="🚌",
    layout="wide",
)


@st.cache_resource(validate=lambda con: con.is_valid())
def create_connection():
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        private_key_file=os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema=os.getenv("SNOWFLAKE_SCHEMA"),
        role=os.getenv("SNOWFLAKE_ROLE"),
        session_parameters={
            'QUERY_TAG': 'TflOpenDATADashboard',
        }
    )


def run_query(query):
    with create_connection().cursor() as cur:
        cur.execute(query)
        return pd.DataFrame(cur.fetchall(), columns=[desc[0].lower() for desc in cur.description])


def to_london_time(column):
    return pd.to_datetime(column, utc=True).dt.tz_convert("Europe/London")


def show_busiest_stops(df, count_column):
    chart = alt.Chart(df).mark_bar().encode(
        x=alt.X(f'{count_column}:Q', title='Arrivals'),
        y=alt.Y('stop_name:N', sort='-x', title=None, axis=alt.Axis(labelLimit=300)),
        tooltip=['stop_name', 'stop_point_id', count_column]
    ).properties(height=400)
    st.altair_chart(chart, use_container_width=True)


@st.fragment(run_every=REFRESH_INTERVAL)
def show_next_arrivals():
    st.subheader("🚏 Next Arrivals (Live)")
    df = run_query("SELECT * FROM next_arrivals;")
    if df.empty:
        st.info("No upcoming arrivals found.")
        return
    df['expected_arrival'] = to_london_time(df['expected_arrival'])
    st.dataframe(
        df[['stop_name', 'line_id', 'destination_name', 'expected_arrival']],
        use_container_width=True,
        hide_index=True,
        column_config={
            'stop_name': 'Stop',
            'line_id': 'Line',
            'destination_name': 'Destination',
            'expected_arrival': st.column_config.DatetimeColumn('Expected', format='HH:mm:ss'),
        }
    )


@st.fragment(run_every=REFRESH_INTERVAL)
def show_disruptions():
    st.subheader("⚠️ Active Disruptions")
    df = run_query("SELECT * FROM active_disruptions;")
    if df.empty:
        st.info("No active disruptions.")
        return
    df['last_updated'] = to_london_time(df['last_updated'])
    st.dataframe(
        df,
        use_container_width=True,
        hide_index=True,
        column_config={
            'line_id': 'Line',
            'category': 'Category',
            'description': st.column_config.TextColumn('Description', width='large'),
            'is_planned': 'Planned',
            'last_updated': st.column_config.DatetimeColumn('Last updated', format='DD MMM YYYY HH:mm'),
        }
    )


def show_busiest_days():
    st.subheader("📅 Busiest Service Days")
    df = run_query("SELECT * FROM busiest_service_days;")
    if df.empty:
        st.info("No service day data available.")
        return
    chart = alt.Chart(df).mark_bar().encode(
        x=alt.X('day_of_week:N', sort=DAY_ORDER, title=None, axis=alt.Axis(labelAngle=0, labelLimit=200)),
        y=alt.Y('scheduled_services:Q', title='Scheduled departures per day, all stops'),
        color=alt.Color('line_id:N', title='Line'),
        tooltip=['line_id', 'day_of_week', 'scheduled_services']
    ).properties(height=400)
    st.altair_chart(chart, use_container_width=True)


@st.fragment(run_every=REFRESH_INTERVAL)
def show_busiest_stops_1hour():
    st.subheader("🕐 Busiest Stops (Past 1 Hour)")
    df = run_query("SELECT * FROM busiest_stops_1hour;")
    if df.empty:
        st.info("No arrival data from the past hour.")
        return
    show_busiest_stops(df, 'arrivals_count')


def show_busiest_stops_7days():
    st.subheader("📈 Busiest Stops (Past 7 Days)")
    df = run_query("SELECT * FROM busiest_stops_7days;")
    if df.empty:
        st.info("No arrival data for the past 7 days.")
        return
    show_busiest_stops(df, 'total_arrivals_7d')


def show_service_performance():
    st.subheader("⏱️ Service Performance")
    df = run_query("SELECT * FROM service_performance;")
    if df.empty:
        st.info("No full hours of normal service collected yet. Bank holidays are not included.")
        return
    st.caption("Excess wait is how much longer passengers wait on average than the timetable implies.")

    lines = df.groupby('line_id')
    for column, (line_id, line_df) in zip(st.columns(len(lines)), lines):
        hourly = line_df.groupby('service_hour', as_index=False)[['scheduled_gap', 'actual_gap']].mean()
        hourly = hourly.rename(columns={'scheduled_gap': 'Scheduled', 'actual_gap': 'Actual'})
        chart = alt.Chart(hourly.melt('service_hour', var_name='type', value_name='gap')).mark_line(point=True).encode(
            x=alt.X('service_hour:O', title='Hour of day', axis=alt.Axis(labelAngle=0)),
            y=alt.Y('gap:Q', title='Average gap (minutes)'),
            color=alt.Color('type:N', title=None, sort=['Scheduled', 'Actual']),
            tooltip=['type', 'service_hour', alt.Tooltip('gap:Q', format='.1f')]
        ).properties(height=300)
        with column:
            st.metric(f"{line_id.title()}: average excess wait", f"{line_df['excess_wait'].mean():.1f} min")
            st.altair_chart(chart, use_container_width=True)

    st.markdown("**Worst hours**")
    st.dataframe(
        df.sort_values('excess_wait', ascending=False).head(10),
        use_container_width=True,
        hide_index=True,
        column_config={
            'service_date': 'Date',
            'service_hour': 'Hour',
            'line_id': 'Line',
            'stop_name': 'Stop',
            'direction': 'Direction',
            'scheduled_services': 'Scheduled',
            'actual_services': 'Actual',
            'scheduled_gap': st.column_config.NumberColumn('Scheduled gap', format='%.1f'),
            'actual_gap': st.column_config.NumberColumn('Actual gap', format='%.1f'),
            'longest_gap': st.column_config.NumberColumn('Longest gap', format='%.1f'),
            'excess_wait': st.column_config.NumberColumn('Excess wait', format='%.1f'),
        }
    )


st.title("🚇 Transport for London - Live & Historical Insights")

tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
    "Next Arrivals", "Disruptions", "Service Performance", "Busiest Days", "Busiest Stops (1hr)", "Busiest Stops (7d)"
])

with tab1:
    show_next_arrivals()

with tab2:
    show_disruptions()

with tab3:
    show_service_performance()

with tab4:
    show_busiest_days()

with tab5:
    show_busiest_stops_1hour()

with tab6:
    show_busiest_stops_7days()
