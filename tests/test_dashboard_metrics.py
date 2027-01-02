"""Small unit tests of dashboard calculations; no Databricks connection required."""
import unittest
import pandas as pd
from dashboard.metrics import summary, monthly_performance, market_reference, quality_summary


class DashboardMetricsTests(unittest.TestCase):
    def setUp(self):
        self.data = pd.DataFrame([
            ['2025-01-01', 'Wind Onshore', 48, 48, 47, 48, 47, 100, 80, 4000, 50],
            ['2025-01-01', 'Solar Photovoltaics', 48, 48, 47, 48, 47, 50, 20, -100, 50],
            ['2025-01-02', 'Solar Photovoltaics', 48, 0, 48, 0, 0, None, None, None, 60],
        ], columns=['settlement_date', 'technology', 'expected_periods', 'observed_generation_periods', 'available_price_periods', 'available_weather_periods', 'valued_generation_periods', 'observed_generation_mwh', 'priced_generation_mwh', 'indicative_market_value_gbp', 'average_market_price_gbp_mwh'])
        self.data['settlement_date'] = pd.to_datetime(self.data['settlement_date'])

    def test_weighted_capture_price(self):
        result = summary(self.data)
        self.assertEqual(result['generation'], 150)
        self.assertEqual(result['value'], 3900)
        self.assertEqual(result['capture'], 39)

    def test_missing_generation_is_not_zero(self):
        missing = summary(self.data.iloc[[2]])
        self.assertTrue(pd.isna(missing['generation']))
        self.assertTrue(pd.isna(missing['value']))
        self.assertTrue(pd.isna(missing['capture']))

    def test_monthly_negative_price_retained(self):
        monthly = monthly_performance(self.data)
        solar = monthly.loc[monthly['technology'] == 'Solar Photovoltaics'].iloc[0]
        self.assertEqual(solar['capture_price'], -5)
        self.assertEqual(solar['generation_gwh'], .05)

    def test_market_prices_not_duplicated(self):
        ref = market_reference(self.data)
        self.assertEqual(len(ref), 2)
        self.assertEqual(list(ref['average_market_price_gbp_mwh']), [50, 60])

    def test_coverage(self):
        coverage = quality_summary(self.data).set_index('Dataset')
        self.assertEqual(coverage.loc['Generation', 'Expected'], 144)
        self.assertEqual(coverage.loc['Generation', 'Missing'], 48)
        self.assertAlmostEqual(coverage.loc['Generation', 'Coverage (%)'], 100 * 96 / 144)


if __name__ == '__main__':
    unittest.main()
