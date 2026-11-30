"""Asset-aware snapshot validation. No provider fallback may silently rewrite raw history."""
import json, math, re
from pathlib import Path

REQUIRED_INDEXES = ('sh000001', 'sz399001', 'sz399006', 'sh000688', 'bj899050')
PERIODS = r'(day|week|month|m60|m30|m15|m5|m1)'
SERIES_NAME = re.compile(r'(?P<symbol>(?:sh|sz|bj)\d{6,8}|nf_[A-Z]{1,3}\d{1,4}|op_[A-Z]+_[A-Za-z0-9-]+)\.' + PERIODS + r'\.json\.gz$')

def asset_class(symbol):
    if re.fullmatch(r'sh000\d{3}|sz399\d{3}|bj899\d{3}', symbol): return 'index'
    if re.fullmatch(r'nf_[A-Z]{1,3}0', symbol): return 'future-continuous'
    if re.fullmatch(r'nf_[A-Z]{1,3}\d{3,4}', symbol): return 'future'
    if re.fullmatch(r'op_[A-Z]+_[A-Za-z0-9-]+|(?:sh|sz)\d{8}', symbol): return 'option'
    if re.fullmatch(r'sh5\d{5}|sz1\d{5}', symbol): return 'fund'
    if re.fullmatch(r'(sh|sz|bj)\d{6}', symbol): return 'equity'
    raise ValueError('unsupported instrument: ' + symbol)

def valid_bar(b):
    return all(isinstance(b.get(k), (int,float)) and not isinstance(b[k], bool) and math.isfinite(b[k]) for k in ('open','high','low','close')) and b['low'] <= min(b['open'],b['close']) <= max(b['open'],b['close']) <= b['high']

def instrument_for(symbol, exchange=None):
    kind = asset_class(symbol)
    result = dict(symbol=symbol, assetClass=kind)
    if exchange: result['exchange'] = exchange
    elif symbol.startswith(('sh','sz','bj')): result['exchange'] = {'sh':'SSE','sz':'SZSE','bj':'BSE'}[symbol[:2]]
    if kind == 'future-continuous': result['rollMethod'] = 'unadjusted'
    return result

def validate_series(name, data):
    m = SERIES_NAME.fullmatch(name)
    if not m: raise ValueError('invalid series filename: ' + name)
    symbol = m['symbol']; kind = asset_class(symbol); basis = data.get('adjustment', {})
    if data.get('symbol',symbol) != symbol or data.get('tf',m[2]) != m[2]: raise ValueError('series identity mismatch: '+name)
    inst = data.get('instrument')
    if basis.get('schema', 0) >= 3 or kind in ('option','future'):
        if not inst: raise ValueError('instrument metadata required: '+name)
    if inst:
        if inst.get('symbol') != symbol or inst.get('assetClass') != kind: raise ValueError('instrument metadata mismatch: '+name)
        if kind in ('option','future','future-continuous') and not inst.get('exchange'): raise ValueError('exchange required: '+name)
        if kind == 'future-continuous' and inst.get('rollMethod') not in ('unadjusted','back-adjusted','forward-adjusted'): raise ValueError('roll method required: '+name)
        if kind in ('option','future') and not re.fullmatch(r'\d{4}-\d{2}-\d{2}',inst.get('expiry','')): raise ValueError('expiry required: '+name)
        if kind == 'option' and (not inst.get('underlying') or inst.get('optionType') not in ('call','put') or not isinstance(inst.get('strike'),(int,float)) or not math.isfinite(inst['strike']) or inst['strike'] <= 0 or not inst.get('contractAdjustment')): raise ValueError('option identity incomplete: '+name)
    if basis.get('status') == 'quarantined': return
    mode = 'qfq' if kind in ('equity','fund') else 'raw'
    if basis.get('schema') not in (2,3) or basis.get('mode') != mode or not basis.get('source'): raise ValueError('unverified price basis: '+name)
    if kind == 'future-continuous' and inst and inst['rollMethod'] != 'unadjusted': raise ValueError('adjusted continuous series require a separate series identifier: '+name)
    bars = data.get('bars',[])
    declared = basis['source'] + '-' + basis['mode']
    if any(b.get('priceSource',declared) != declared for b in bars): raise ValueError('mixed row price source: '+name)
    if not bars: raise ValueError('empty series: '+name)
    last = ''
    for b in bars:
        if b.get('priceSource') and b['priceSource'] != basis['source']+'-'+basis['mode']: raise ValueError('mixed per-bar provenance: '+name)
        if not valid_bar(b) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}(?: \d{2}:\d{2}(?::\d{2})?)?',b.get('date','')) or b['date'] <= last: raise ValueError('invalid OHLC/date order: '+name)
        for k in ('volume','openInterest'):
            if k in b and (not isinstance(b[k],(int,float)) or not math.isfinite(b[k]) or b[k] < 0): raise ValueError('invalid '+k+': '+name)
        if 'settlement' in b and (not isinstance(b['settlement'],(int,float)) or not math.isfinite(b['settlement'])): raise ValueError('invalid settlement: '+name)
        last = b['date']
    # Screenshot/reference regression; an observed wrong source must never become the new baseline.
    if symbol == 'sh000688' and m[2] == 'day':
        for b in bars:
            if b['date'] == '2024-02-05' and abs(b['low'] - 635.74) > .011: raise ValueError('sh000688 2024-02-05 reference low mismatch')


def coverage_report(entries):
    assets = {}; required = set(REQUIRED_INDEXES)
    for name,data in entries:
        m = SERIES_NAME.fullmatch(name)
        if not m: continue
        kind = asset_class(m['symbol']); item = assets.setdefault(kind,dict(files=0,quarantined=0,series=[]))
        item['files'] += 1
        quarantined = data.get('adjustment',{}).get('status') == 'quarantined'
        if quarantined: item['quarantined'] += 1
        if not quarantined and name == m['symbol']+'.day.json.gz': required.discard(m['symbol'])
        bars = data.get('bars',[])
        item['series'].append(dict(name=name, first=bars[0]['date'] if bars else None,last=bars[-1]['date'] if bars else None, bars=len(bars), source=data.get('adjustment',{}).get('source'), timestampBasis=data.get('timestampBasis')))
    return dict(schema=3, assets=assets, missingRequiredIndexes=sorted(required), optionsCollector='not-configured')
