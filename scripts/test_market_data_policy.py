import copy,gzip,io,json,struct,tempfile,unittest,zipfile
from pathlib import Path
from unittest.mock import patch
import market_data_policy as policy
import tdxlday, kline_snapshot as snapshot

def series(symbol='sh000688',date='2024-02-05',low=635.74):
    kind=policy.asset_class(symbol)
    return dict(symbol=symbol,tf='day',adjustment=dict(schema=3,source='tdx',mode='raw' if kind not in ('equity','fund') else 'qfq'),instrument=policy.instrument_for(symbol,'SHFE' if symbol.startswith('nf_') else None),bars=[dict(date=date,open=675,high=687.62,low=low,close=676.79,volume=100,amount=1000)])

class PolicyTests(unittest.TestCase):
    def test_assets_do_not_confuse_exchange_or_contract_type(self):
        self.assertEqual(policy.asset_class('sh000688'),'index')
        self.assertEqual(policy.asset_class('sz000688'),'equity')
        self.assertEqual(policy.asset_class('nf_RB0'),'future-continuous')
        self.assertEqual(policy.asset_class('nf_RB2612'),'future')
        self.assertEqual(policy.asset_class('op_SSE_10000001'),'option')
    def test_reference_low_and_price_basis(self):
        policy.validate_series('sh000688.day.json.gz',series())
        with self.assertRaisesRegex(ValueError,'reference low'): policy.validate_series('sh000688.day.json.gz',series(low=641.34))
        bad=series();bad['adjustment']['mode']='qfq'
        with self.assertRaisesRegex(ValueError,'price basis'):policy.validate_series('sh000688.day.json.gz',bad)
    def test_option_metadata_and_continuous_price_identity(self):
        option=series('op_SSE_10000001');option['instrument']['exchange']='SSE'
        with self.assertRaisesRegex(ValueError,'expiry'):policy.validate_series('op_SSE_10000001.day.json.gz',option)
        option['instrument'].update(expiry='2026-12-23',underlying='sh510050',optionType='call',strike=3,contractAdjustment='standard')
        policy.validate_series('op_SSE_10000001.day.json.gz',option)
        future=series('nf_RB0');future['instrument']['rollMethod']='back-adjusted'
        with self.assertRaisesRegex(ValueError,'separate series'):policy.validate_series('nf_RB0.day.json.gz',future)
    def test_ohlc_dates_and_streamed_coverage(self):
        bad=series();bad['bars']*=2
        with self.assertRaisesRegex(ValueError,'order'): policy.validate_series('sh000688.day.json.gz',bad)
        entries=((symbol+'.day.json.gz',series(symbol)) for symbol in policy.REQUIRED_INDEXES)
        report=policy.coverage_report(entries)
        self.assertEqual(report['missingRequiredIndexes'],[])
        self.assertEqual(report['optionsCollector'],'not-configured')
    def test_index_parser_keeps_exchange_identity_and_true_low(self):
        record=tdxlday.DAY_STRUCT.pack(20240205,67540,68762,63574,67679,1000.0,100,0)
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'sh.zip'
            with zipfile.ZipFile(path,'w') as z:
                z.writestr('sh000688.day',record)
                z.writestr('sz000688.day',record)
            rows=tdxlday.parse_lday_zip(path,'sh',symbols={'sh000688'})
            self.assertEqual(set(rows),{'sh000688'})
            self.assertEqual(rows['sh000688'][0]['low'],635.74)
    def test_missing_index_blocks_publication(self):
        with tempfile.TemporaryDirectory() as d, patch.object(snapshot,'CACHE',Path(d)),patch.object(snapshot,'ROOT',Path(d)):
            data=series('sh600000')
            Path(d,'sh600000.day.json.gz').write_bytes(gzip.compress(json.dumps(data).encode()))
            with self.assertRaisesRegex(RuntimeError,'required index'):snapshot.pack_snapshot(Path(d)/'test.ksnap')
            self.assertFalse(Path(d,'test.ksnap').exists())

if __name__=='__main__': unittest.main()

