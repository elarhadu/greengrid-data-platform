"""Pure analytical helpers, separate from Streamlit and SQL connectivity."""
import math
import pandas as pd

TECH_COLOURS = {
    'Solar Photovoltaics': '#E9B6D9',
    'Wind Onshore': '#BCE88E',
    'Wind Offshore': '#96D9E6',
}
COVERAGE_FIELDS = {
    'Generation': 'observed_generation_periods',
    'Market prices': 'available_price_periods',
    'Weather': 'available_weather_periods',
    'Valuation': 'valued_generation_periods',
}
VALUE_COLUMNS = ['observed_generation_mwh', 'priced_generation_mwh', 'indicative_market_value_gbp']


def format_metric(value, prefix='', suffix='', decimals=2):
    if pd.isna(value) or not math.isfinite(float(value)):
        return 'N/A'
    return f'{prefix}{value:,.{decimals}f}{suffix}'


def percentage(numerator, denominator):
    return float(numerator / denominator * 100) if denominator > 0 else float('nan')


def summary(frame: pd.DataFrame) -> dict:
    generation = frame['observed_generation_mwh'].sum(min_count=1)
    priced = frame['priced_generation_mwh'].sum(min_count=1)
    value = frame['indicative_market_value_gbp'].sum(min_count=1)
    capture = value / priced if pd.notna(priced) and priced > 0 else float('nan')
    expected = frame['expected_periods'].sum()
    return dict(generation=generation, priced_generation=priced, value=value,
                capture=capture, expected=expected,
                generation_coverage=percentage(frame['observed_generation_periods'].sum(), expected))


def monthly_performance(frame: pd.DataFrame, frequency='Monthly') -> pd.DataFrame:
    freq = {'Daily': 'D', 'Weekly': 'W-SUN', 'Monthly': 'M'}[frequency]
    out = frame.assign(period=frame['settlement_date'].dt.to_period(freq).dt.start_time)
    out = out.groupby(['period', 'technology'], as_index=False)[VALUE_COLUMNS].sum(min_count=1)
    out['generation_gwh'] = out['observed_generation_mwh'] / 1000
    out['market_value_million'] = out['indicative_market_value_gbp'] / 1_000_000
    out['capture_price'] = out['indicative_market_value_gbp'] / out['priced_generation_mwh'].where(out['priced_generation_mwh'] > 0)
    return out.sort_values(['period', 'technology'])


def quality_summary(frame: pd.DataFrame) -> pd.DataFrame:
    expected = frame['expected_periods'].sum()
    return pd.DataFrame([
        {'Dataset': name, 'Expected': expected, 'Available': frame[field].sum(),
         'Missing': expected - frame[field].sum(), 'Coverage (%)': percentage(frame[field].sum(), expected)}
        for name, field in COVERAGE_FIELDS.items()
    ])


def market_reference(frame: pd.DataFrame) -> pd.DataFrame:
    # The same market benchmark is repeated on each technology row in Gold.
    # Take one record per date, never sum the repeated market prices.
    return frame[['settlement_date', 'average_market_price_gbp_mwh', 'available_price_periods']].drop_duplicates('settlement_date').sort_values('settlement_date')
