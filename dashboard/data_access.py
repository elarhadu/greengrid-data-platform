"""Read the approved GreenGrid Gold tables using Databricks OAuth."""
import os
from pathlib import Path
import pandas as pd
from databricks import sql
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(ROOT_DIR / '.env')
DAILY_TABLE = 'greengrid.gold.renewable_performance_daily'
CAPACITY_TABLE = 'greengrid.gold.project_capacity_summary'
ALLOWED_TABLES = {DAILY_TABLE, CAPACITY_TABLE}
DAILY_NUMERIC = [
    'expected_periods', 'observed_generation_periods', 'available_price_periods',
    'available_weather_periods', 'valued_generation_periods',
    'observed_generation_mwh', 'priced_generation_mwh',
    'indicative_market_value_gbp', 'benchmark_capture_price_gbp_mwh',
    'average_market_price_gbp_mwh', 'average_temperature_c',
    'average_wind_speed_ms', 'average_radiation_wm2', 'average_cloud_cover_pct',
    'generation_coverage_pct', 'price_coverage_pct', 'weather_coverage_pct',
    'valuation_coverage_pct',
]
CAPACITY_NUMERIC = ['project_count', 'projects_with_valid_capacity',
                    'projects_without_valid_capacity', 'known_capacity_mw']


def get_connection():
    return sql.connect(
        server_hostname=os.environ['DATABRICKS_SERVER_HOSTNAME'],
        http_path=os.environ['DATABRICKS_HTTP_PATH'],
        auth_type='databricks-oauth',
    )


def read_table(connection, table_name: str) -> pd.DataFrame:
    if table_name not in ALLOWED_TABLES:
        raise ValueError(f'Table is not approved: {table_name}')
    with connection.cursor() as cursor:
        cursor.execute(f'SELECT * FROM {table_name}')
        description = cursor.description
        if description is None:
            raise RuntimeError('Query returned no column metadata.')
        return pd.DataFrame.from_records(cursor.fetchall(), columns=[c[0] for c in description])


def load_gold_tables() -> tuple[pd.DataFrame, pd.DataFrame]:
    with get_connection() as connection:
        daily = read_table(connection, DAILY_TABLE)
        capacity = read_table(connection, CAPACITY_TABLE)
    daily['settlement_date'] = pd.to_datetime(daily['settlement_date'], errors='raise')
    for column in DAILY_NUMERIC:
        daily[column] = pd.to_numeric(daily[column], errors='raise')
    for column in CAPACITY_NUMERIC:
        capacity[column] = pd.to_numeric(capacity[column], errors='raise')
    return daily, capacity
