import unittest
from datetime import datetime
from zoneinfo import ZoneInfo
from backend.simple_home import clean, signal, trend_scenarios

class SimpleHomeTests(unittest.TestCase):
    def test_exchange_date_and_duplicate_rows(self):
        tz=ZoneInfo("Europe/Madrid")
        t=int(datetime(2026,12,2,tzinfo=tz).timestamp())
        currency, source, rows=clean([(t,100,"EUR","Yahoo Daily"),(t,101,"EUR","Yahoo Daily"),(t,999,"EUR","Intraday")],tz)
        self.assertEqual((currency,source,rows),("EUR","Yahoo Daily",[(t,101.0)]))

    def test_short_history_and_large_drop_are_not_signals(self):
        self.assertIsNone(signal([100]*20))
        self.assertIsNone(signal([100]*100+[85]))

    def test_positive_history_with_no_pullback_is_not_signal(self):
        self.assertIsNone(signal([100+i*.2 for i in range(100)]))

    def test_repeated_recoveries_are_counted(self):
        prices=[100.0]*35
        for _ in range(15):
            prices.extend([98.0,99.0,100.0,100.0,100.0,100.0,100.0])
        prices.append(98.0)
        result=signal(prices)
        self.assertIsNotNone(result)
        self.assertGreaterEqual(result["samples"],10)
        self.assertEqual(result["historical_rate"],100)

    def test_trend_scenarios_have_explicit_horizons_and_returns(self):
        result=trend_scenarios([100*1.001**i for i in range(61)])
        self.assertEqual([x["sessions"] for x in result],[1,5])
        self.assertAlmostEqual(result[0]["change"],.1,places=4)
        self.assertAlmostEqual(result[1]["change"],.501,places=3)
        self.assertEqual([x["samples"] for x in result],[60,12])
        self.assertTrue(all(x["low"]<=x["change"]<=x["high"] for x in result))

    def test_trend_can_show_losses(self):
        result=trend_scenarios([100*.999**i for i in range(61)])
        self.assertTrue(all(x["change"]<0 for x in result))
        self.assertTrue(all(x["worst"]<0 for x in result))

    def test_trend_rejects_short_or_discontinuous_history(self):
        self.assertEqual(trend_scenarios([100]*40),[])
        self.assertEqual(trend_scenarios([100]*60+[50]),[])
        self.assertEqual(trend_scenarios([100]*60+[0]),[])

if __name__=="__main__":
    unittest.main()
