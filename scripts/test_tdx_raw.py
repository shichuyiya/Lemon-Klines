from datetime import date
from io import BytesIO
import struct
import unittest
from zipfile import ZipFile

import tdx_raw as raw
import tdx_session as session


class RawCloseTests(unittest.TestCase):
    def test_factor_date_after_halt_and_rights(self):
        rows = [dict(date="2026-12-10", close=12),
                dict(date="2026-12-14", close=10, referenceClose=8),
                dict(date="2026-12-15", close=4, referenceClose=5)]
        actions = [["2026-12-11", 1, 10, 5, 3, 2], ["2026-12-15", 11, 0, 0, 2, 0]]
        self.assertEqual(raw.factor_steps(rows, actions, .01),
                         ([["2026-12-14", 8/12], ["2026-12-15", .5]], None))
        self.assertEqual(rows[0]["close"], 12)

    def test_unknown_restructuring_is_a_boundary(self):
        rows = [dict(date="2026-12-10", close=12), dict(date="2026-12-14", close=10)]
        self.assertEqual(raw.factor_steps(rows, [["2026-12-11", 15, 0, 0, 1, 0]], .01),
                         ([], "2026-12-14"))

    def test_missing_or_wrong_event_rejected(self):
        rows = [dict(date="2026-12-10", close=12), dict(date="2026-12-14", close=10, referenceClose=10)]
        for events in ([], [["2026-12-14", 1, 1, 0, 0, 0]]):
            with self.assertRaises(ValueError):
                raw.factor_steps(rows, events, .01)

    def test_only_trades_with_matching_prices_can_settle(self):
        buf = BytesIO()
        with ZipFile(buf, "w") as z:
            z.writestr("sh588710.day", raw.DAY_STRUCT.pack(20261216, 831, 868, 830, 840, 100, 50, 0))
            quote = dict(date="2026-12-16", open=.831, high=.868, low=.83, close=.84,
                         amount=100, volume=50, referenceClose=.843)
            args = z, "sh588710.day", "sh588710", quote["date"]
            data = raw.series(*args, {quote["date"]: quote}, [])
            self.assertEqual(data["day"][0][4], .84)
            with self.assertRaises(ValueError):
                raw.series(*args, {}, [])
            with self.assertRaises(ValueError):
                raw.series(*args, {quote["date"]: dict(quote, close=.85)}, [])

    def test_large_volume_lot_encoding(self):
        with ZipFile(BytesIO(), "w") as z:
            row = raw.DAY_STRUCT.pack(20261210, 800, 900, 800, 850, 6.2e9, 74506995, 0xc364004e)
            z.writestr("sh588710.day", row)
            bars = raw.read_history(z, "sh588710.day", "2026-12-10", 1000)
            self.assertEqual(bars[0]["volume"], 7450699578)

    def test_daily_zip_includes_new_equities_and_excludes_zero_volume(self):
        buf = BytesIO()
        with ZipFile(buf, "w") as z:
            for market, index in session.REFERENCE_INDEX.items():
                codes, quotes = bytearray(450), bytearray(1536)
                for i, code in enumerate([index, "688123", "688456"]):
                    codes[i*150:i*150+6] = code.encode()
                    struct.pack_into("<H", codes, i*150+32, 2-i)
                    offset = (2-i)*512
                    struct.pack_into("<5d", quotes, offset+4, 10, 11, 12, 9, 11)
                    struct.pack_into("<Q", quotes, offset+56, 0 if i == 2 else i+1)
                z.writestr(market+"261216.cod", codes)
                z.writestr(market+"261216.md1", quotes)
        roster = set()
        rows = session.session_quotes(buf.getvalue(), date(2026, 12, 16), set(),
                                      include_a_shares=raw.A_SHARE, roster=roster)
        self.assertEqual(roster, {"sh688123", "sh688456"})
        self.assertEqual(set(rows), {"sh688123"})
        self.assertEqual(rows["sh688123"]["volume"], 2)
