"""Tests of the custom dashboard's business-data presentation, no warehouse required."""
import unittest
import pandas as pd
from dashboard.presentation import period_comparisons, weather_snapshot, build_payload


class PresentationTests(unittest.TestCase):
    def fixture(self):
        rows=[]
        for date,amount in [('2025-01-01',2000),('2025-02-01',3000),('2025-03-01',1000),('2025-04-01',None)]:
            rows.append({'settlement_date':pd.Timestamp(date),'technology':'Wind Onshore',
                'observed_generation_mwh':amount,'priced_generation_mwh':amount,
                'indicative_market_value_gbp':amount*80 if amount is not None else None,
                'expected_periods':48,'observed_generation_periods':48 if amount is not None else 0,
                'available_price_periods':48,'available_weather_periods':48 if date!='2025-04-01' else 0,
                'valued_generation_periods':48 if amount is not None else 0,
                'average_temperature_c':9.2,'average_wind_speed_ms':12,'average_radiation_wm2':20,'average_cloud_cover_pct':55,
                'average_market_price_gbp_mwh':80,'benchmark_capture_price_gbp_mwh':80 if amount is not None else None,
                'generation_coverage_pct':100 if amount is not None else 0,'price_coverage_pct':100,'weather_coverage_pct':100 if date!='2025-04-01' else 0,'valuation_coverage_pct':100 if amount is not None else 0})
        return pd.DataFrame(rows)

    def test_diverging_comparison_is_actual_change(self):
        rows=period_comparisons(self.fixture(),'Monthly')
        self.assertEqual([r['change_gwh'] for r in rows],[1.0,-2.0,None])
        self.assertEqual(rows[0]['previous_gwh'],2.0)

    def test_missing_calendar_intervals_not_bridged(self):
        frame=self.fixture().iloc[[0,2]]
        rows=period_comparisons(frame,'Monthly')
        self.assertEqual([r['change_gwh'] for r in rows],[None,None])

    def test_weather_uses_latest_observed_date(self):
        w=weather_snapshot(self.fixture())
        self.assertEqual(w['date'],'01 Mar 2025')
        self.assertEqual(w['wind'],'12.0 m/s')
        self.assertEqual(w['radiation'],'N/A')
        self.assertEqual(w['cloud_cover'],'55.0%')
        self.assertEqual(w['cloud_label'],'Onshore sites')

    def test_solar_only_weather_has_representative_wind(self):
        frame=self.fixture().assign(technology="Solar Photovoltaics")
        w=weather_snapshot(frame)
        self.assertEqual(w["wind"],"12.0 m/s")
        self.assertEqual(w["wind_label"],"Solar sites · wind speed")
        self.assertEqual(w["cloud_cover"],"55.0%")

    def test_payload_uses_actual_selected_data(self):
        cap=pd.DataFrame([{'technology':'Wind Onshore','country':'England','development_status':'Operational','project_count':2,'projects_with_valid_capacity':2,'projects_without_valid_capacity':0,'known_capacity_mw':10}])
        data=build_payload(self.fixture(),cap,{'page':'Overview','start':'2025-02-01','end':'2025-03-01'})
        self.assertEqual(len(data['daily']),2)
        self.assertEqual(data['summary']['capture'],'£80.00/MWh')
        self.assertEqual(data['changes']['Monthly'][0]['change_gwh'],-2.0)
        self.assertEqual(build_payload(self.fixture(),cap,{'page':'Assets'})['asset_summary']['projects'],'2')

if __name__=='__main__':unittest.main()
