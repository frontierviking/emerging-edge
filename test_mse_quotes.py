import unittest
from datetime import date
from unittest.mock import patch
import fetchers as f
import market_calendar as mc


class MSEQuoteTests(unittest.TestCase):
    def test_old_and_new_formats_and_identity(self):
        stock = {'ticker':'KHAN','exchange':'MSE','currency':'MNT',
                 'price_url':'https://open.mse.mn/securities/563'}
        for delta in ['3.00', '3.00₮', '+3.00₮']:
            with patch.object(f, '_fetch_page_text', return_value=f'KHAN 2,090.00₮ {delta} (0.14%)'):
                self.assertEqual(f._fetch_price_scrape(stock, {}), (2090, 0.14, 'MNT'))
        with patch.object(f, '_fetch_page_text', return_value='QPAY 514.47₮ -1.00₮ (-0.19%)'):
            self.assertIsNone(f._fetch_price_scrape(stock, {}))

    def test_republic_day(self):
        self.assertTrue(mc.is_holiday('MSE', date(2026,11,26)))
        self.assertFalse(mc.is_holiday('MSE', date(2026,11,27)))
