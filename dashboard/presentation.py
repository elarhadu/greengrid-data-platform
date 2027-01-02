"""Prepare validated Gold analytics for the custom GreenGrid frontend."""
from pathlib import Path
import base64
import json

import pandas as pd
if __package__:
    from .metrics import format_metric, summary, monthly_performance, quality_summary, market_reference
else:
    from metrics import format_metric, summary, monthly_performance, quality_summary, market_reference

PAGES = ['Overview', 'Generation', 'Market', 'Assets', 'Data quality']
TECH_COLOURS = {'Solar Photovoltaics':'#AFA0D8','Wind Offshore':'#92D5E4','Wind Onshore':'#B5E778'}
BASE = Path(__file__).resolve().parent


def records(frame):
    return json.loads(frame.to_json(orient='records', date_format='iso'))


def uri(name):
    p = BASE / 'assets' / name
    return 'data:image/webp;base64,' + base64.b64encode(p.read_bytes()).decode('ascii') if p.exists() else ''


def weather_snapshot(frame):
    weather = frame[frame['available_weather_periods']>0]
    if weather.empty:
        return dict(date='Unavailable', temperature='N/A', label='No weather observations', radiation='N/A', cloud_cover='N/A', cloud_label='Representative sites', wind='N/A', wind_label='Wind speed')
    latest = weather['settlement_date'].max()
    rows = weather[weather['settlement_date']==latest].set_index('technology')
    tech = next((t for t in ['Solar Photovoltaics','Wind Onshore','Wind Offshore'] if t in rows.index), rows.index[0])
    wind = next((t for t in ['Wind Onshore','Wind Offshore'] if t in rows.index), tech)
    labels = {'Solar Photovoltaics':'Solar sites','Wind Onshore':'Onshore sites','Wind Offshore':'Offshore sites'}
    return dict(date=latest.strftime('%d %b %Y'),
                temperature=format_metric(rows.loc[tech,'average_temperature_c'],suffix='°C',decimals=1),
                label=labels.get(tech,str(tech))+' · representative temperature',
                cloud_cover=format_metric(rows.loc[tech,'average_cloud_cover_pct'],suffix='%',decimals=1),
                cloud_label=labels.get(tech,str(tech)),
                radiation=format_metric(rows.loc['Solar Photovoltaics','average_radiation_wm2'],suffix=' W/m²',decimals=1) if 'Solar Photovoltaics' in rows.index else 'N/A',
                wind=format_metric(rows.loc[wind,'average_wind_speed_ms'],suffix=' m/s',decimals=1) if wind else 'N/A',
                wind_label=labels.get(wind,'Wind sites')+' · wind speed')


def period_comparisons(frame, frequency):
    freq={'Daily':'D','Weekly':'W-SUN','Monthly':'M'}[frequency]
    data=frame.assign(period=frame['settlement_date'].dt.to_period(freq).dt.start_time)
    totals=data.groupby('period',as_index=False)['observed_generation_mwh'].sum(min_count=1).sort_values('period')
    # Reindex on the calendar so missing intermediate intervals cannot be bridged.
    if totals.empty:
        return []
    calendar=pd.date_range(totals['period'].min(),totals['period'].max(),freq={'Daily':'D','Weekly':'W-MON','Monthly':'MS'}[frequency])
    totals=totals.set_index('period').reindex(calendar).rename_axis('period').reset_index()
    totals['generation_gwh']=totals['observed_generation_mwh']/1000
    totals['previous_gwh']=totals['generation_gwh'].shift(1)
    totals['change_gwh']=totals['generation_gwh']-totals['previous_gwh']
    totals['period']=totals['period'].dt.strftime('%Y-%m-%d')
    return records(totals[['period','generation_gwh','previous_gwh','change_gwh']].iloc[1:])


def period_generation_analysis(frame, frequency, start, end):
    """Aggregate observed energy over the selected local settlement dates.

    The denominator is the number of selected calendar days, not the number
    of rows, technologies, or days with observations. Missing energy stays
    missing, and comparisons never skip missing intervening intervals.
    """
    freq = {'Daily': 'D', 'Weekly': 'W-SUN', 'Monthly': 'M'}[frequency]
    dates = pd.date_range(start, end, freq='D')
    if dates.empty:
        return []
    calendar = pd.DataFrame({'date': dates, 'period': dates.to_period(freq).start_time})
    periods = calendar.groupby('period').agg(
        selected_start=('date', 'min'),
        selected_end=('date', 'max'),
        calendar_days=('date', 'size'),
    )
    selected = frame.loc[frame['settlement_date'].between(dates[0], dates[-1])].copy()
    selected['period'] = selected['settlement_date'].dt.to_period(freq).dt.start_time
    observed = selected.groupby('period')['observed_generation_mwh'].sum(min_count=1)
    periods['generation_gwh'] = observed.reindex(periods.index) / 1000
    periods['previous_gwh'] = periods['generation_gwh'].shift(1)
    periods['change_gwh'] = periods['generation_gwh'] - periods['previous_gwh']
    periods['avg_daily_gwh'] = periods['generation_gwh'] / periods['calendar_days']
    periods['previous_avg_daily_gwh'] = periods['avg_daily_gwh'].shift(1)
    periods['avg_daily_change_gwh'] = (
        periods['avg_daily_gwh'] - periods['previous_avg_daily_gwh']
    )
    periods = periods.reset_index()
    for column in ['period', 'selected_start', 'selected_end']:
        periods[column] = periods[column].dt.strftime('%Y-%m-%d')
    return records(periods)


def build_payload(daily,capacity,state):
    min_date=daily['settlement_date'].min().date().isoformat();max_date=daily['settlement_date'].max().date().isoformat()
    techs=sorted(daily['technology'].dropna().unique().tolist())
    start=state.get('start') or min_date;end=state.get('end') or max_date
    start=max(min_date,min(start,max_date));end=max(start,min(end,max_date))
    selected=[t for t in state.get('technologies',techs) if t in techs] or techs
    page=state.get('page','Overview');page=page if page in PAGES else 'Overview'
    available_status=sorted(capacity['development_status'].dropna().unique().tolist())
    available_asset_tech=sorted(capacity['technology'].dropna().unique().tolist())
    selected_status=[s for s in state.get('statuses',['Operational'] if 'Operational' in available_status else available_status) if s in available_status]
    selected_asset_tech=[t for t in state.get('asset_technologies',[t for t in techs if t in available_asset_tech] or available_asset_tech) if t in available_asset_tech]
    d=dict(page=page,pages=PAGES,range=dict(start=start,end=end,min=min_date,max=max_date),technologies=techs,selected=selected,
           statuses=available_status,selected_statuses=selected_status,asset_technologies=available_asset_tech,selected_asset_technologies=selected_asset_tech,colours=TECH_COLOURS,
           images=dict(weather=uri('weather-sky.webp'),performance=uri('performance-card.webp'),sun=uri('sun-icon.webp'),cloud=uri('cloud-icon.webp'),wind=uri('wind-icon.webp')))
    if page=='Assets':
        f=capacity.loc[capacity['development_status'].isin(selected_status)&capacity['technology'].isin(selected_asset_tech)].copy()
        d['asset_summary']={'projects':format_metric(f['project_count'].sum(),decimals=0),'capacity':format_metric(f['known_capacity_mw'].sum(min_count=1)/1000,suffix=' GW'),'missing':format_metric(f['projects_without_valid_capacity'].sum(),decimals=0)}
        d['asset_country']=records(f.groupby('country',as_index=False)['known_capacity_mw'].sum(min_count=1).sort_values('known_capacity_mw',ascending=False))
        d['asset_types']=records(f.groupby('technology',as_index=False)['known_capacity_mw'].sum(min_count=1).sort_values('known_capacity_mw',ascending=False).head(12))
        d['asset_rows']=records(f[['technology','country','development_status','project_count','known_capacity_mw','projects_without_valid_capacity']])
        return d
    f=daily.loc[daily['settlement_date'].between(pd.Timestamp(start),pd.Timestamp(end))&daily['technology'].isin(selected)].sort_values(['settlement_date','technology']).copy()
    d['empty']=f.empty
    if f.empty:return d
    stats=summary(f);quality=quality_summary(f)
    d['summary']={
        'generation':format_metric(stats['generation']/1e6,suffix=' TWh'),
        'value':format_metric(stats['value']/1e9,prefix='£',suffix='bn'),
        'capture':format_metric(stats['capture'],prefix='£',suffix='/MWh'),
        'priced':format_metric(stats['priced_generation']/1e6,suffix=' TWh'),
        'coverage':format_metric(stats['generation_coverage'],suffix='%'),
    }
    d['weather']=weather_snapshot(f)
    mix=f.groupby('technology',as_index=False)['observed_generation_mwh'].sum(min_count=1).dropna();mix=mix[mix['observed_generation_mwh']>0]
    d['mix']=records(mix);d['quality']=records(quality)
    d['periods']={}
    for frequency in ['Daily','Weekly','Monthly']:
        agg=monthly_performance(f,frequency);agg['period']=agg['period'].dt.strftime('%Y-%m-%d')
        d['periods'][frequency]=records(agg)
    d['changes']={frequency:period_comparisons(f,frequency) for frequency in ['Daily','Weekly','Monthly']}
    d['generation_analysis'] = {
        frequency: period_generation_analysis(f, frequency, start, end)
        for frequency in ['Daily', 'Weekly', 'Monthly']
    }
    d['benchmark']=records(market_reference(f))
    export_cols=['settlement_date','technology','expected_periods','observed_generation_periods','available_price_periods','available_weather_periods','valued_generation_periods','observed_generation_mwh','priced_generation_mwh','indicative_market_value_gbp','benchmark_capture_price_gbp_mwh','average_market_price_gbp_mwh','average_temperature_c','average_wind_speed_ms','average_radiation_wm2','average_cloud_cover_pct','generation_coverage_pct','price_coverage_pct','weather_coverage_pct','valuation_coverage_pct']
    d['daily']=records(f[export_cols]);return d
