import json
import unittest
import urllib.error
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock
import fetchers as f


class RecoveryTests(unittest.TestCase):
    def test_moniq_401_uses_public_session(self):
        now = datetime.now(timezone.utc)
        payload = {'data':{'bars':[{'time':now.timestamp()*1000,'close':111}]}}
        with patch('urllib.request.urlopen', side_effect=urllib.error.HTTPError('url',401,'Unauthorized',{},None)), \
             patch.object(f,'_moniq_public_session_bars',return_value=payload) as session:
            self.assertEqual(f._backfill_moniq({'ticker':'HMKB','exchange':'UZSE'}),
                             [(now.date().isoformat(),111,'UZS')])
            session.assert_called_once()

    def test_uae_symbol_currency_and_date(self):
        now = datetime.now(timezone.utc)
        def response(symbol='ADX:ETISALAT',ccy='AED',stamp=None):
            r=MagicMock()
            r.__enter__.return_value.read.return_value=json.dumps({'data':[
                {'s':symbol,'d':[24.24,-0.08,ccy,stamp or now.timestamp()]}]}).encode()
            return r
        stock={'ticker':'EAND','exchange':'ADX'}
        with patch('urllib.request.urlopen',return_value=response()) as req:
            self.assertEqual(f._fetch_price_uae(stock)[:3],(24.24,-0.08,'AED'))
            self.assertIn('ADX:ETISALAT',req.call_args.args[0].data.decode())
        for r in [response(symbol='ADX:OTHER'),response(ccy='USD'),response(stamp=1),response(stamp=99999999999)]:
            with patch('urllib.request.urlopen',return_value=r):
                self.assertIsNone(f._fetch_price_uae(stock))
