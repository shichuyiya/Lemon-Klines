import copy,gzip,io,json,struct,tempfile,unittest,zipfile
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import patch
import market_data_policy as policy
import tdxlday, kline_snapshot as snapshot

def series(symbol='sh000688',date='2024-02-05',low=635.74):
    kind=policy.asset_class(symbol)
    return dict(symbol=symbol,tf='day',adjustment=dict(schema=3,source='tdx',mode='raw' if kind not in ('equity','fund') else 'qfq'),instrument=policy.instrument_for(symbol,'SHFE' if symbol.startswith('nf_') else None),bars=[dict(date=date,open=675,high=687.62,low=low,close=676.79,volume=100,amount=1000)])

class PolicyTests(unittest.TestCase):
    def test_snapshot_header_reads_past_old_watchdog_limit(self):
        quality = {"marketDate":"2026-12-03","padding":"x" * (2 * 1024 * 1024)}
        header = json.dumps({"quality":quality,"files":[]}).encode()
        raw = snapshot.SNAPSHOT_MAGIC + struct.pack("<I",len(header)) + header
        self.assertEqual(snapshot.read_snapshot_header(io.BytesIO(raw))["quality"],quality)
        with self.assertRaisesRegex(RuntimeError,"truncated snapshot header"):
            snapshot.read_snapshot_header(io.BytesIO(raw[:-1]))
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/"release.ksnap"
            path.write_bytes(raw)
            with self.assertRaisesRegex(RuntimeError,"No validated"):
                snapshot.ensure_publish_ready(path,0,snapshot.date(2026,12,3))
            with self.assertRaisesRegex(RuntimeError,"expected 2026-12-04"):
                snapshot.ensure_publish_ready(path,1,snapshot.date(2026,12,4))
            snapshot.ensure_publish_ready(path,1,snapshot.date(2026,12,3))

    def test_close_publish_requires_coverage_and_fresh_indexes(self):
        trade = "2026-12-03"
        def quality(ready, expected, index_last=trade):
            return {
                "marketDate": trade,
                "closedDaily": {"tradeDate": trade, "ready": ready, "expected": expected},
                "coverage": {"assets": {"index": {"series": [
                    {"name": f"{symbol}.day.json.gz", "last": index_last}
                    for symbol in policy.REQUIRED_INDEXES
                ]}}},
            }
        def snapshot_file(directory, value):
            header = json.dumps({"quality": value, "files": []}).encode()
            path = Path(directory) / "release.ksnap"
            path.write_bytes(snapshot.SNAPSHOT_MAGIC + struct.pack("<I", len(header)) + header)
            return path
        with tempfile.TemporaryDirectory() as d:
            path = snapshot_file(d, quality(980, 1000))
            snapshot.ensure_publish_ready(path, 1, snapshot.date(2026, 12, 3), True, 0.98)
            path = snapshot_file(d, quality(900, 1000))
            with self.assertRaisesRegex(RuntimeError, "coverage 900/1000"):
                snapshot.ensure_publish_ready(path, 1, snapshot.date(2026, 12, 3), True, 0.98)
            path = snapshot_file(d, quality(1000, 1000, "2026-12-02"))
            with self.assertRaisesRegex(RuntimeError, "required index sh000001 daily is stale"):
                snapshot.ensure_publish_ready(path, 1, snapshot.date(2026, 12, 3), True, 0.98)
            path = snapshot_file(d, quality(1000, 1000))
            snapshot.ensure_publish_ready(path, 0, snapshot.date(2026, 12, 3), True, 0.98, allow_no_changes=True)

    def test_restore_keeps_verified_recovery_and_checks_before_writing(self):
        name = "sh000688.day.json.gz"
        clean = series()
        clean["updatedAt"] = 100
        bad = dict(clean, adjustment={"schema":2,"source":"legacy","mode":"unknown","status":"quarantined"}, updatedAt=200)
        body = gzip.compress(json.dumps(bad).encode())
        def pack(names):
            header = json.dumps({"files":[{"name":n,"size":len(body)} for n in names]}).encode()
            return snapshot.SNAPSHOT_MAGIC + struct.pack("<I",len(header)) + header + body * len(names)
        with tempfile.TemporaryDirectory() as d, patch.object(snapshot,"CACHE",Path(d)):
            target = Path(d)/name
            original = gzip.compress(json.dumps(clean).encode())
            target.write_bytes(original)
            self.assertEqual(snapshot.unpack_snapshot(pack([name])),1)
            self.assertEqual(target.read_bytes(),original)
            for invalid in (pack([name,name]), pack([name]) + b"x"):
                with self.assertRaises(RuntimeError):
                    snapshot.unpack_snapshot(invalid)
                self.assertEqual(target.read_bytes(),original)

    def test_tencent_raw_daily_cannot_establish_qfq_basis(self):
        symbol = 'sz000938'
        rows = [['2026-12-02', '10', '11', '12', '9', '100']]
        response = {'data': {symbol: {'day': rows}}}
        with patch.object(snapshot,'http_json',return_value=response):
            with self.assertRaisesRegex(ValueError,'raw prices without qfqday'):
                snapshot.fetch_tencent_adjusted(symbol,'day',640)
        repair = snapshot.repair_adjustment
        with patch.object(repair.subprocess,'run',return_value=SimpleNamespace(stdout=json.dumps(response))):
            with self.assertRaisesRegex(ValueError,'raw prices without qfqday'):
                repair.tencent_full(symbol)
        response['data'][symbol]['qfqday'] = rows
        with patch.object(snapshot,'http_json',return_value=response) as feed:
            self.assertEqual(snapshot.fetch_tencent_adjusted(symbol,'day',640)[0]['priceSource'],'tencent-qfq')
            self.assertIn('newfqkline/get', feed.call_args[0][0])

    def test_m30_schedule_refreshes_watched_series_and_rotates_repair_attempts(self):
        symbols = ["sz000001", "sz000002", "sz000003", "sz000938", "sz300059"]
        good = {"bars": [{"date": "2026-12-03 15:00"}], "adjustment": {"source": "tencent", "mode": "qfq"}}
        with patch.object(snapshot, "load_cache_meta", side_effect=lambda symbol, tf: good if symbol in {"sz000003", "sz000938", "sz300059"} else {}):
            scheduled = snapshot.schedule_m30(symbols, {"sz000938", "sz300059"}, 2, {"sz000001": 10})
        self.assertEqual(scheduled, ["sz000938", "sz300059", "sz000002", "sz000003"])

    def test_bad_tdx_index_does_not_block_other_indexes(self):
        bad = {"date": "2026-12-16", "open": 10, "high": 11, "low": 12, "close": 10, "amount": 0, "volume": 0}
        bad_old = dict(bad, date="2026-12-15")
        good = {"date": "2026-12-16", "open": 10, "high": 11, "low": 9, "close": 10, "amount": 0, "volume": 0}
        def histories(market, wanted):
            return ({'sh000001': [bad], 'sh000688': [bad_old, good]} if market == 'sh' else {})
        with tempfile.TemporaryDirectory() as d, patch.object(snapshot, 'CACHE', Path(d)), \
             patch.object(snapshot, 'load_cache_meta', return_value={}), \
             patch.object(snapshot.tdxlday, 'fetch_index_histories', side_effect=histories):
            changed = snapshot.ingest_tdx_daily(d)
            self.assertEqual(changed, 1)
            self.assertTrue((Path(d) / 'sh000688.day.json.gz').exists())
            self.assertFalse((Path(d) / 'sh000001.day.json.gz').exists())
            saved = json.loads(gzip.decompress((Path(d) / 'sh000688.day.json.gz').read_bytes()))
            self.assertEqual([b["date"] for b in saved["bars"]], ["2026-12-16"])

    def test_m30_rechecks_stale_adjusted_daily_reference_before_verifying(self):
        symbol = "sz000938"
        raw = [["20261208"+time.replace(":",""),10,11,12,9,100] for time in snapshot.M30_CLOSES]
        response = {"data": {symbol: {"m30": raw}}}
        basis = {"schema":3,"source":"tencent","mode":"qfq","method":"provider-qfq"}
        datum = {"date":"2026-12-08","open":10,"high":12,"low":9,"close":11,"priceSource":"tencent-qfq"}
        stale = {"adjustment":basis, "bars":[dict(datum,date="2026-12-03")]}
        with (
            patch.object(snapshot, "load_cache_meta", return_value=stale),
            patch.object(snapshot, "http_json", return_value=response) as feed,
            patch.object(snapshot, "fetch_tencent_adjusted", return_value=[datum]) as refresh,
            patch.object(snapshot.time, "sleep"),
        ):
            result = snapshot.fetch(symbol,"m30",482)
        self.assertEqual(result[-1]["date"],"2026-12-08 15:00")
        self.assertEqual(result[-1]["priceSource"],"tencent-qfq")
        self.assertTrue(feed.call_args[0][0].startswith("https://ifzq.gtimg.cn/"))
        refresh.assert_called_once_with(symbol,"day",snapshot.PERIODS["day"][1])

    def test_m30_repair_only_rotates_quarantined_and_missing_equities(self):
        symbols = ["sh510300", "sh000001", "sz000938", "sz300059", "sz000002", "sz000651"]
        watched = {"sh510300", "sz000938"}
        checked = {"bars": [{"date": "2026-12-10 15:00"}], "adjustment": {"mode": "qfq"}}
        isolated = {**checked, "adjustment": {"mode": "unknown", "status": "quarantined"}}
        meta = {"sz000938": isolated, "sz000002": isolated, "sz000651": checked}
        with patch.object(snapshot, "load_cache_meta", side_effect=lambda s, _: meta.get(s, {})):
            attempts = {"sz000938": 50}
            self.assertEqual(snapshot.schedule_m30(symbols, watched, 2, attempts, repair_only=True), ["sz000002", "sz300059"])
            self.assertEqual(snapshot.schedule_m30(symbols, watched, 4, attempts, repair_only=True), ["sz000002", "sz300059", "sz000938"])
            self.assertEqual(snapshot.schedule_m30(symbols, watched, 0, attempts, repair_only=True), [])
        with patch.object(snapshot, "load_cache_meta", return_value=checked):
            self.assertEqual(snapshot.schedule_m30(symbols, watched, 1600, {}, repair_only=True), [])

    def test_sina_fund_factors_apply_cash_only_windows(self):
        symbol = "sh510300"
        table = {
            "total":3,
            "data":[
                {"d":"2026-01-19","f":"1","s":"1","u":"0"},
                {"d":"2025-06-18","f":"1","s":"1","u":"0.123"},
                {"d":"2024-01-01","f":"1","s":"1","u":"0"},
            ],
        }
        snapshot.sina_fund_factors.cache_clear()
        try:
            with patch.object(snapshot,"sina_response",return_value=f"var {symbol}qfq="+json.dumps(table)):
                days, factors = snapshot.sina_fund_factors(symbol)
                self.assertEqual(days, ("2025-06-18", "2026-01-19"))
                self.assertEqual(factors, ((1, snapshot.Decimal("0.123")), (1, 0)))
            data = json.dumps([
                {"day":"2026-01-16","open":"4.500","close":"4.500","high":"4.510","low":"4.490","volume":"100"},
                {"day":"2026-01-19","open":"4.360","close":"4.365","high":"4.380","low":"4.350","volume":"200"},
            ])
            with patch.object(snapshot,"sina_response",return_value=f"var _b=({data});"):
                bars = snapshot.fetch_sina_fund(symbol,"day",2)
                self.assertEqual([bar["close"] for bar in bars],[4.377,4.365])
                self.assertEqual([bar["volume"] for bar in bars],[100,200])
            snapshot.sina_fund_factors.cache_clear()
            table["data"][0]["s"]="1.2"
            with patch.object(snapshot,"sina_response",return_value=f"var {symbol}qfq="+json.dumps(table)):
                with self.assertRaisesRegex(ValueError,"no verified"):
                    snapshot.sina_fund_factors(symbol)
        finally:
            snapshot.sina_fund_factors.cache_clear()

    def test_restore_prefers_confirmed_close_to_same_day_intraday_write(self):
        name = "sh588710.day.json.gz"
        series_day = "2026-12-10"
        bar = {"date": series_day, "open": 1, "close": 1, "high": 1, "low": 1,
               "volume": 100, "priceSource": "sina-qfq"}
        def snapshot_file(at):
            return gzip.compress(json.dumps({
                "bars": [bar], "collectedAt": at, "updatedAt": 0,
                "adjustment": {"schema": 2, "source": "sina", "mode": "qfq"},
            }).encode())
        def pack(body):
            header = json.dumps({"files": [{"name": name, "size": len(body)}]}).encode()
            return snapshot.SNAPSHOT_MAGIC + struct.pack("<I", len(header)) + header + body
        intraday = snapshot_file(snapshot.datetime.fromisoformat(series_day+"T13:00:00+08:00").timestamp()*1000)
        closed = snapshot_file(snapshot.datetime.fromisoformat(series_day+"T16:00:00+08:00").timestamp()*1000)
        with tempfile.TemporaryDirectory() as folder, patch.object(snapshot, "CACHE", Path(folder)):
            target = Path(folder)/name
            target.write_bytes(closed)
            snapshot.unpack_snapshot(pack(intraday))
            self.assertEqual(target.read_bytes(), closed)
            target.write_bytes(intraday)
            snapshot.unpack_snapshot(pack(closed))
            self.assertEqual(target.read_bytes(), closed)

    def test_invalid_old_futures_daily_row_does_not_discard_fresh_sessions(self):
        valid = {"d": "2026-12-10", "o": "11", "h": "12", "l": "10", "c": "11", "v": "100"}
        invalid = dict(valid, d="2006-07-04", o="9")
        wrapped = ("var t=(" + json.dumps([invalid, valid]) + ");").encode()
        futures = snapshot.futures_daily
        with patch.object(futures.urllib.request, "urlopen", side_effect=lambda *args, **kwargs: io.BytesIO(wrapped)):
            bars, rejected = futures.fetch_kline("A0", "day", 1)
        self.assertEqual(rejected, ["2006-07-04"])
        self.assertEqual([bar["date"] for bar in bars], ["2026-12-10"])
        self.assertEqual(bars[0]["priceSource"], "sina-raw")

    def test_futures_period_failure_keeps_other_updates_publishable(self):
        symbol = "nf_JM0"
        row = {"date": "2026-12-10 15:00", "open": 10, "close": 10, "high": 10, "low": 10,
               "volume": 100, "priceSource": "sina-raw"}
        def fetch(_, period):
            if period == "day":
                raise RuntimeError("day unavailable")
            return ([row] if period == "m30" else []), []
        with tempfile.TemporaryDirectory() as folder, \
             patch.object(snapshot, "CACHE", Path(folder)), \
             patch.object(snapshot, "load_futures_universe", return_value=[{"symbol": symbol, "name": "焦煤", "exchange": "DCE"}]), \
             patch.object(snapshot.futures_daily, "fetch_kline", side_effect=fetch), \
             patch.object(snapshot.time, "sleep"):
            deadline = snapshot.time.monotonic() + 1
            self.assertEqual(snapshot.ingest_futures(deadline), (1, 0, 1))
            self.assertEqual(snapshot.load_cache_bars(symbol, "m30"), [row])
            self.assertEqual(snapshot.ingest_futures(deadline), (1, 0, 0))

    def test_coverage_lists_only_history_dates_still_missing_from_active_series(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for symbol in ("sh588710", "sh510300"):
                row = {"date": "2026-12-09", "open": 1, "close": 1, "high": 1, "low": 1,
                       "volume": 100, "priceSource": "sina-qfq"}
                active = [row]
                archived = [dict(row, date="2026-12-08"), row]
                if symbol == "sh588710":
                    active = archived
                payload = {"symbol": symbol, "tf": "day", "bars": active,
                           "adjustment": {"schema": 2, "source": "sina", "mode": "qfq"},
                           "quarantinedHistory": {"bars": archived}}
                (root / f"{symbol}.day.json.gz").write_bytes(gzip.compress(json.dumps(payload).encode()))
            out = root / "test.ksnap"
            with patch.object(snapshot, "CACHE", root), patch.object(snapshot, "ROOT", root), \
                 patch.object(policy, "REQUIRED_INDEXES", ()):
                snapshot.pack_snapshot(out)
            with out.open("rb") as stream:
                quality = snapshot.read_snapshot_header(stream)["quality"]
            self.assertEqual(quality["partialDailyHistoryFiles"], ["sh510300.day.json.gz"])

    def test_sina_fund_split_restores_prior_daily_prices(self):
        symbol = "sh588710"
        table = {"total": 2, "data": [
            {"d": "2026-08-17", "f": "1", "s": "1", "u": "0"},
            {"d": "1900-01-01", "f": "1", "s": "3", "u": "0"},
        ]}
        rows = [
            {"day": "2025-06-04", "open": "0.999", "close": "1.001", "high": "1.004", "low": "0.987", "volume": "100"},
            {"day": "2026-08-17", "open": "1.053", "close": "1.114", "high": "1.114", "low": "1.040", "volume": "200"},
        ]
        snapshot.sina_fund_factors.cache_clear()
        try:
            responses = [f"var {symbol}qfq=" + json.dumps(table), f"var _b=({json.dumps(rows)});"]
            with patch.object(snapshot, "sina_response", side_effect=responses):
                bars = snapshot.fetch_sina_fund(symbol, "day", 2)
            self.assertEqual([bar["date"] for bar in bars], ["2025-06-04", "2026-08-17"])
            self.assertEqual([bar["close"] for bar in bars], [0.334, 1.114])
            self.assertEqual([bar["volume"] for bar in bars], [100, 200])
            self.assertTrue(all(bar["priceSource"] == "sina-qfq" for bar in bars))
        finally:
            snapshot.sina_fund_factors.cache_clear()

    def test_fund_m30_replacement_requires_complete_old_timestamps(self):
        symbol = "sh510300"
        def bar(day, source): return dict(date=f"{day} 15:00", priceSource=source)
        old = [bar("2026-12-04","eastmoney-qfq"),bar("2026-12-07","eastmoney-qfq")]
        fresh = [dict(row,priceSource="sina-qfq") for row in old] + [bar("2026-12-08","sina-qfq")]
        original = {"bars":old,"adjustment":{"mode":"qfq","source":"eastmoney"}}
        with patch.object(snapshot,"load_cache_bars",return_value=old), patch.object(snapshot,"load_cache_meta",return_value=original):
            with self.assertRaisesRegex(ValueError,"禁止混合"):
                snapshot.merge_bars(symbol,"m30",fresh[1:])
            self.assertEqual(snapshot.merge_bars(symbol,"m30",fresh),fresh)
            self.assertEqual(snapshot.QUARANTINED_HISTORY.pop((symbol,"m30")),original)
            old[0].update(open=4,close=4,high=4,low=4,volume=0)
            self.assertEqual(snapshot.merge_bars(symbol,"m30",fresh[1:]),fresh[1:])
            self.assertEqual(snapshot.QUARANTINED_HISTORY.pop((symbol,"m30")),original)
            old[0].update(high=4.001,close=4.001,amount=0)
            self.assertEqual(snapshot.merge_bars(symbol,"m30",fresh[1:]),fresh[1:])
            self.assertEqual(snapshot.QUARANTINED_HISTORY.pop((symbol,"m30")),original)
            old[0]["amount"]=1
            with self.assertRaisesRegex(ValueError,"禁止混合"):
                snapshot.merge_bars(symbol,"m30",fresh[1:])

    def test_delayed_close_targets_latest_completed_weekday(self):
        cases = {
            "2026-12-11T08:11:00+08:00": "2026-12-10",
            "2026-12-11T15:11:00+08:00": "2026-12-10",
            "2026-12-11T15:12:00+08:00": "2026-12-11",
            "2026-12-12T08:30:00+08:00": "2026-12-11",
            "2026-12-14T12:05:00+08:00": "2026-12-11",
            "2026-12-14T15:12:00+08:00": "2026-12-14",
        }
        for start, close in cases.items():
            with self.subTest(start=start):
                self.assertEqual(snapshot.latest_weekday_close(snapshot.datetime.fromisoformat(start)).isoformat(), close)

    def test_overnight_restore_does_not_turn_intraday_sample_into_settled_bar(self):
        series = {"bars": [{"date": "2026-12-10"}, {"date": "2026-12-11"}]}
        def sampled(at):
            return dict(series, collectedAt=snapshot.datetime.fromisoformat(at).timestamp()*1000)
        self.assertEqual(snapshot.closed_day_for_series(sampled("2026-12-11T11:30:00+08:00"), "2026-12-14"), "2026-12-10")
        self.assertEqual(snapshot.closed_day_for_series(sampled("2026-12-12T08:30:00+08:00"), "2026-12-14"), "2026-12-11")

    def test_market_date_reports_closed_daily_coverage_not_intraday_max(self):
        trade = "2026-12-09"
        inf = {"bars":[{"date":"2026-12-08"},{"date":trade}]}
        def captured(at):
            return int(snapshot.datetime.fromisoformat(trade+"T"+at+"+08:00").timestamp()*1000)
        earlier = snapshot.closed_day_for_series(dict(inf,collectedAt=captured("14:59:00")),trade)
        closed = snapshot.closed_day_for_series(dict(inf,collectedAt=captured("15:12:01")),trade)
        self.assertEqual(earlier,"2026-12-08")
        self.assertEqual(closed,trade)
        coverage = snapshot.closed_daily_coverage({"sh510300":earlier,"sz000938":closed},{"sh510300","sz000938","sz300059"})
        self.assertEqual(coverage,{"tradeDate":trade,"ready":1,"expected":3})

    def test_m30_same_date_stale_day_close_is_retried(self):
        symbol = "sz000938"
        raw = [["20261208"+time.replace(":",""),10,11,12,9,100] for time in snapshot.M30_CLOSES]
        response = {"data": {symbol: {"m30":raw}}}
        basis = {"schema":3,"source":"tencent","mode":"qfq","method":"provider-qfq"}
        datum = {"date":"2026-12-08","open":10,"high":12,"low":9,"close":11,"priceSource":"tencent-qfq"}
        stale = {"adjustment":basis,"bars":[dict(datum,close=10.5)]}
        with (
            patch.object(snapshot,"load_cache_meta",return_value=stale),
            patch.object(snapshot,"http_json",return_value=response),
            patch.object(snapshot,"fetch_tencent_adjusted",return_value=[datum]) as refresh,
            patch.object(snapshot.time,"sleep"),
        ):
            result=snapshot.fetch(symbol,"m30",482)
        self.assertEqual(result[-1]["date"],"2026-12-08 15:00")
        refresh.assert_called_once_with(symbol,"day",snapshot.PERIODS["day"][1])

    def test_m30_intraday_uses_only_completed_slots_with_matching_qfq_basis(self):
        prior, today = "2026-12-08", "2026-12-09"
        day = dict(date=today,open=10,high=12,low=9,close=11,priceSource="tencent-qfq")
        daily = [dict(day,date=prior),day]
        closed = [dict(day,date=f"{prior} 15:00")]
        bars = [dict(day,date=f"{today} {t}",priceSource="tencent-raw") for t in snapshot.M30_CLOSES[:3]]
        quote = [""] * 35
        for i, value in {3:"11",5:"10",30:"20261209103651",33:"12",34:"9"}.items():
            quote[i] = value
        minute_quote = quote.copy()
        minute_quote[3] = "10.8"
        verified = snapshot.verify_tencent_intraday_m30(bars,daily,closed,minute_quote,quote)
        self.assertEqual([b["date"] for b in verified],[f"{today} 10:00",f"{today} 10:30"])
        self.assertTrue(all(b["priceSource"]=="tencent-qfq" for b in verified))
        self.assertEqual(snapshot.verify_tencent_intraday_m30(bars[1:],daily,closed,minute_quote,quote),[])
        self.assertEqual(snapshot.verify_tencent_intraday_m30(bars,daily,[],minute_quote,quote),[])
        quote[5] = "9"
        self.assertEqual(snapshot.verify_tencent_intraday_m30(bars,daily,closed,minute_quote,quote),[])

    def test_m30_does_not_use_old_unverified_tencent_daily_label(self):
        symbol = 'sz000938'
        raw = ['202612021000',10,11,12,9,100]
        response = {'data': {symbol: {'m30': [raw]}}}
        old_day = {'bars':[{'date':'2026-12-02'}], 'adjustment':{'source':'tencent','mode':'qfq'}}
        with patch.object(snapshot,'REQUEST_DELAY',0), patch.object(snapshot.time,'sleep'), \
             patch.object(snapshot.repair_adjustment,'request',side_effect=ConnectionError), \
             patch.object(snapshot,'load_cache_meta',return_value=old_day), \
             patch.object(snapshot,'http_json',return_value=response), \
             patch.object(snapshot,'fetch_tencent_adjusted',side_effect=ValueError('no qfqday')) as reference:
            with self.assertRaisesRegex(ValueError,'no qfqday'):
                snapshot.fetch(symbol,'m30',482)
            reference.assert_called_once_with(symbol,'day',snapshot.PERIODS['day'][1])

    def test_repair_keeps_direct_minute_provider_independent_of_daily_provider(self):
        symbol = 'sz000938'
        daily = [dict(date='2026-12-02',open=10,close=11,high=12,low=9,volume=100,priceSource='tencent-qfq')]
        old_minutes = [dict(daily[0],date='2026-12-01 15:00',priceSource='tencent-raw')]
        fresh_minutes = [dict(daily[0],date='2026-12-02 15:00',priceSource='eastmoney-qfq')]
        quarantine = {'bars':old_minutes,'adjustment':{'schema':2,'source':'tencent','mode':'raw','status':'quarantined'}}
        repair = snapshot.repair_adjustment
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)
            backup = path/'backup'
            backup.mkdir()
            m30 = path/f'{symbol}.m30.json.gz'
            m30.write_bytes(gzip.compress(json.dumps(quarantine).encode()))
            with patch.object(repair,'full_daily',return_value=daily), \
                 patch.object(repair,'raw_daily',return_value=[]), \
                 patch.object(repair,'request',return_value=fresh_minutes):
                repair.repair_symbol(symbol,path,backup)
            repaired = repair.read(m30)
        self.assertEqual(repaired['adjustment']['source'],'eastmoney')
        self.assertEqual(repaired['adjustment']['historyStatus'],'partial')
        self.assertEqual(repaired['bars'],fresh_minutes)
        self.assertEqual(repaired['quarantinedHistory'],quarantine)

    def test_tencent_minutes_only_use_contiguous_completed_qfq_sessions(self):
        days = ["2026-11-30", "2026-12-01", "2026-12-02", "2026-12-03"]
        raw = [
            dict(date=f"{day} {time}",open=10,close=11,high=11.5,low=9.5,priceSource="tencent-raw")
            for day in days for time in snapshot.M30_CLOSES
        ]
        raw.pop()  # Last session is still in progress.
        daily = [
            dict(date=day,open=10,close=11,high=12,low=9,priceSource="tencent-qfq")
            for day in days
        ]
        daily[0].update(open=5,close=6,high=7,low=4)
        verified = snapshot.verify_tencent_m30(raw,daily)
        self.assertEqual(len(verified),16)
        self.assertEqual(verified[0]["date"],"2026-12-01 10:00")
        self.assertEqual(verified[-1]["date"],"2026-12-02 15:00")
        self.assertTrue(all(b["priceSource"] == "tencent-qfq" for b in verified))
        self.assertEqual(raw[8]["priceSource"],"tencent-raw")
        self.assertEqual(snapshot.verify_tencent_m30(raw[:8],daily),[])
        self.assertEqual(len(snapshot.verify_tencent_m30(raw[:10] + raw[11:],daily)),8)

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
