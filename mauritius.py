"""Dated public MCB Capital Markets chart feed (also used by its website)."""
import json
import logging
import math
import re
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

BASE = 'https://mcbcapitalmarkets.mu'
LISTING = BASE + '/services/brokerage-investments/market-listing'
_lock = threading.Lock()
_cache = {}

def _get(url, timeout=8):
    req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return response.read().decode('utf-8')

def securities():
    # One shared directory lookup, including failure cooldown; no per-stock retry storm.
    if not _lock.acquire(timeout=9):
        return set()
    try:
        ts, codes = _cache.get('directory', (0, set()))
        # Failed lookups expire after 30s, not 300s: an empty directory
        # means no Mauritius stock can resolve at all.
        if time.monotonic() - ts < (300 if codes else 30):
            return codes
        try:
            codes = set(re.findall(r'<tr\s+id="([A-Z0-9]+\.[A-Z][0-9]+)"', _get(LISTING)))
        except Exception as exc:
            logging.getLogger(__name__).warning('MCB directory unavailable: %s', exc)
            codes = set()
        _cache['directory'] = (time.monotonic(), codes)
        return codes
    finally:
        _lock.release()

def security_id(stock):
    ticker = str(stock.get('ticker', '')).upper()
    codes = securities()
    if ticker in codes:
        return ticker
    # Ordinary official-board and DEM shares only. Never guess a preference class.
    matches = codes.intersection({ticker + '.N0000', ticker + '.I0000'})
    return next(iter(matches)) if len(matches) == 1 else None

def parse_history(payload, currency, days=365):
    today = datetime.now(ZoneInfo('Indian/Mauritius')).date()
    cutoff = today - timedelta(days=days)
    rows = {}
    if not isinstance(payload, list):
        return []
    for item in payload:
        try:
            day = datetime.strptime(item['xValue'], '%m/%d/%Y').date()
            price = float(item['yValue'])
            ccy = item['currency'].upper()
            if not (cutoff <= day <= today and math.isfinite(price) and price > 0):
                continue
            if ccy != currency.upper():
                continue
            rows[day.isoformat()] = (day.isoformat(), price, ccy)
        except (KeyError, TypeError, ValueError, AttributeError):
            continue
    return sorted(rows.values())

def history(stock, days=365):
    code = security_id(stock)
    if not code:
        return [], None
    url = BASE + '/webapi/mcb/ShareData?' + urllib.parse.urlencode({'SecurityID': code})
    ts, payload = _cache.get(code, (0, []))
    # A success is good for five minutes; a failure only for thirty
    # seconds. Caching an empty payload as long as a real one meant a
    # single timeout blanked that stock for every refresh in the next
    # five minutes, and it kept the previous day's price.
    if time.monotonic() - ts >= (300 if payload else 30):
        payload = []
        # The feed hangs intermittently (most of the board timed out on the
        # 8 Dec evening refresh). Retry once with a fresh cache-buster and
        # a longer read budget before giving up.
        for attempt, budget in ((1, 8), (2, 20)):
            try:
                # Match the website's jQuery cache:false request; cached API
                # URLs can hang at the upstream cache while fresh URLs
                # respond promptly.
                payload = json.loads(_get(url + '&_=' + str(int(time.time() * 1000)),
                                          timeout=budget))
                break
            except Exception as exc:
                logging.getLogger(__name__).warning(
                    'MCB history unavailable for %s (attempt %d): %s', code, attempt, exc)
        _cache[code] = (time.monotonic(), payload)
    return parse_history(payload, stock.get('currency') or 'MUR', days), url

def quote(stock):
    rows, url = history(stock, days=30)
    if len(rows) < 2:
        return None
    day, price, ccy = rows[-1]
    change = round((price / rows[-2][1] - 1) * 100, 2)
    return price, change, ccy, day, url
