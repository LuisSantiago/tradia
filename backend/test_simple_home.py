import unittest
from datetime import datetime
from zoneinfo import ZoneInfo
from backend.simple_home import clean, signal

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

if __name__=="__main__":
    unittest.main()
