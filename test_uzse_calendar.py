import json
import subprocess
import unittest
from datetime import date, datetime
import dashboard
import fetchers
import market_calendar as mc

class UzbekistanCalendarTests(unittest.TestCase):
    def test_holiday_and_transferred_sessions(self):
        for day, expected in [(8, False), (9, True), (12, True), (13, False), (31, False)]:
            self.assertEqual(fetchers.market_is_open('UZSE', datetime(2026, 12, day, 7)), expected)
        self.assertEqual(mc.holiday_name('UZSE', date(2026,12,8)), 'Constitution Day')
        self.assertTrue(mc.is_holiday('UZSE', date(2027,12,8)))
        self.assertFalse(mc.is_extra_trading_day('UZSE', date(2027,12,12)))

    def test_browser_status_matches_server(self):
        js = dashboard.JS
        start = js.index('const EXCHANGE_HOURS')
        end = js.index('// Update exchange status displays.')
        script = '''const document={readyState:'loading',addEventListener:()=>{}};
const RealDate=Date; let instant;
global.Date=class extends RealDate {constructor(...a){super(...(a.length?a:[instant]));}};
''' + js[start:end] + '''
for (const [day, open] of [[8,false],[9,true],[12,true],[13,false],[31,false]]) {
 instant = '2026-12-'+String(day).padStart(2,'0')+'T07:00:00Z';
 const status=getExchangeStatus('Uzbekistan');
 if(status.isOpen!==open) throw Error(JSON.stringify({day,status}));
 if(day===8 && status.label!=='CLOSED · Constitution Day') throw Error(status.label);
}
'''
        subprocess.run(['node','-e',script], check=True, capture_output=True)

if __name__ == '__main__': unittest.main()
