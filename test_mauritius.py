import unittest
from unittest.mock import patch, Mock
from datetime import datetime
from zoneinfo import ZoneInfo
import mauritius as m
import fetchers

class MauritiusTests(unittest.TestCase):
    def test_identity_no_preference_or_ambiguous_match(self):
        with patch.object(m,'securities',return_value={'MCBG.N0000','MCBG.P0000','LAVA.I0000'}):
            self.assertEqual(m.security_id({'ticker':'MCBG'}),'MCBG.N0000')
            self.assertEqual(m.security_id({'ticker':'LAVA'}),'LAVA.I0000')
        with patch.object(m,'securities',return_value={'MCBG.P0000'}):
            self.assertIsNone(m.security_id({'ticker':'MCBG'}))

    def test_invalid_prices_currency_dates(self):
        day=datetime.now(ZoneInfo('Indian/Mauritius')).strftime('%m/%d/%Y')
        rows=[{'xValue':day,'yValue':v,'currency':c} for v,c in [('448','MUR'),('nan','MUR'),('-1','MUR'),('99','USD')]]
        rows.append({'xValue':'12/31/2099','yValue':'5','currency':'MUR'})
        parsed=m.parse_history(rows,'MUR')
        self.assertEqual(len(parsed),1)
        self.assertEqual(parsed[0][1],448)

    def test_signed_move_and_no_relabeling(self):
        with patch.object(m,'history',return_value=([('2026-12-04',448,'MUR'),('2026-12-07',446,'MUR')],'source')):
            self.assertEqual(m.quote({}), (446,-0.45,'MUR','2026-12-07','source'))
        db=Mock();db.get_latest_price.return_value={'snapshot_at':'2026-12-08'}
        with patch.object(m,'quote',return_value=(446,-0.45,'MUR','2026-12-07','source')):
            self.assertFalse(fetchers.fetch_prices({'ticker':'MCBG','exchange':'SEM'},db,{}))
            db.insert_price.assert_not_called()
        with patch.object(m,'quote',return_value=None):
            self.assertFalse(fetchers.fetch_prices({'ticker':'MCBG','exchange':'SEM'},db,{}))
            db.insert_price.assert_not_called()

if __name__=='__main__':unittest.main()
