import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import struct
import unittest
from unittest.mock import patch

import tdx_m5 as m


class MinuteTests(unittest.TestCase):
    def setUp(self):
        self.day = '2026-12-16'
        self.ref = [self.day, 10, 11, 9, 10, 48000, 480000]
        self.rows = [(self.day+' '+t,10,11,9,10,1000,10000) for t in m.TIMES]

    def test_session(self):
        self.assertEqual(m.TIMES[23:25], ['11:30', '13:05'])
        self.assertEqual(len(m.verified(self.rows,self.ref,'tdx')),1536)
        for rows in [self.rows[:-1], self.rows[:1]+self.rows[:-1], self.rows[::-1]]:
            with self.assertRaises(ValueError):
                m.verified(rows,self.ref,'tdx')
        for i in range(1,7):
            ref = self.ref.copy()
            ref[i] *= 2
            with self.assertRaises(ValueError):
                m.verified(self.rows,ref,'tdx')

    def test_no_mixed_days(self):
        with patch.object(m,'from_tdx',return_value=self.rows[:-1]), patch.object(m,'backup',return_value=self.rows):
            _,valid,errors = m.collect('sh600519',{self.day:self.ref},0)
            self.assertFalse(errors)
            self.assertEqual(valid[self.day][0], 'sina')

    def test_plan(self):
        days = ['2026-12-10','2026-12-11','2026-12-14','2026-12-15','2026-12-16']
        names = ['m5-20261211-20261214-55-1.lm5']
        self.assertEqual(m.plan(days,names,False),days[-2:])
        names.append('m5-20261215-20261216-56-1.lm5')
        self.assertEqual(m.plan(days,names,False),[])
        self.assertEqual(m.plan(days,names,True),days[:1])

    def test_pack(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)/'pack.lm5'
            data = m.verified(self.rows,self.ref,'tdx')
            m.pack(path,[self.day],{'sh600519':{self.day:('tdx',data)}},[1])
            days, records = m.restore_pack(path)
            self.assertEqual(days,[self.day])
            self.assertEqual(records["sh600519"][self.day],("tdx", data))
            with gzip.open(path,'rb') as f:
                self.assertEqual(f.read(7),m.PACK)
                header = json.loads(f.read(struct.unpack('<I',f.read(4))[0]))
                self.assertEqual(header['entries'],[['sh600519',[[0,'tdx']]]])
                self.assertEqual(f.read(),data)


class RepairTests(unittest.TestCase):
    def test_select_latest_rotate_and_skip_complete(self):
        from m5_repair import select
        days = ['20261214','20261215','20261216']
        def asset(i,rev):
            return {'name':f'm5-{days[i]}-{days[i]}-{rev}-1.lm5','createdAt':str(rev)}
        a,b,c = [asset(i,2) for i in range(3)]
        assets = [asset(2,1),asset(0,1),b,c,a]
        self.assertEqual(select(assets, days, {}, 2), [c,b])
        state = {c['name'][:20]:dict(at=1), b['name'][:20]:dict(at=2,complete=b['name'])}
        self.assertEqual(select(assets, days, state, 2), [a,c])
        self.assertEqual(select(assets, days[1:], state, 2), [c])
        self.assertEqual(select(assets+[asset(1,3)], days[1:], state, 2), [c,asset(1,3)])

    def test_delayed_open(self):
        day = '2026-12-16'
        ref = [day,10,11,9,10,36000,360000]
        rows = [(day+' '+t,8,8,8,8,0,0) for t in m.TIMES[:12]]
        rows.extend((day+' '+t,10,11,9,10,1000,10000) for t in m.TIMES[12:])
        blob = m.verified(rows,ref,'tdx')
        self.assertEqual(m.ROW.unpack_from(blob,0)[0],8000)
        self.assertEqual(len(blob),48*32)
        rows[0] = (rows[0][0],8,8,8,8,0,10)
        with self.assertRaises(ValueError):
            m.verified(rows,ref,'tdx')

    def test_full_one_minute_fallback_only_on_price_conflict(self):
        day = '2026-12-16'
        fine = [(day+' '+t,10,11,9,10,100,1000) for t in m.MINUTES]
        fine[0] = (fine[0][0],8,8,8,8,0,0)
        ref = [day,10,11,9,10,23900,239000]
        coarse = m.aggregate_one_minute(fine,day)
        self.assertEqual([r[0][-5:] for r in coarse],m.TIMES)
        self.assertEqual(coarse[0][1:],(10,11,9,10,400,4000))
        coarse[0] = (coarse[0][0],8,11,8,10,400,4000)
        with patch.object(m,'from_tdx',side_effect=[coarse,coarse,fine]) as feed, patch.object(m,'backup') as backup:
            _,valid,errors = m.collect('bj920177',{day:ref},2,distances={day:2})
            self.assertFalse(errors)
            self.assertIn(day,valid)
            feed.assert_called_with('bj920177',450,800,category=8)
            backup.assert_not_called()
        for rows in [fine[1:],fine[:120]+fine[119:239],fine[::-1]]:
            with self.assertRaises(ValueError):
                m.aggregate_one_minute(rows,day)
        with patch.object(m,'from_tdx',side_effect=ConnectionError) as feed:
            _,valid,errors = m.collect('bj920177',{day:ref},21)
            self.assertFalse(valid)
            self.assertEqual(feed.call_count,2)

    def test_rebuild_requests_gaps_only_and_noop_preserves_pack(self):
        import contextlib, io
        day = '2026-12-16'
        ref = [day,10,11,9,10,48000,480000]
        rows = [(day+' '+t,10,11,9,10,1000,10000) for t in m.TIMES]
        member = ('tdx',m.verified(rows,ref,'tdx'))
        recent = {f'sh{600000+i}':[ref] for i in range(4000)}
        before = {s:{day:member} for s in recent if s!='sh600519'}
        recent['sh000001'] = [ref]
        with TemporaryDirectory() as tmp, contextlib.chdir(tmp), contextlib.redirect_stdout(io.StringIO()):
            old = Path('m5-20261216-20261216-1-1.lm5')
            m.pack(old,[day],before,[4000])
            with patch.object(m,'from_tdx',return_value=rows) as fetch:
                report=m.build(None,[],False,2,repair=old,recent=recent)
                fetch.assert_called_once_with('sh600519',0,192)
                self.assertEqual(report[day]['ready'],4000)
                new=Path('m5-20261216-20261216.lm5')
                self.assertEqual(m.restore_pack(new)[1]['sh600000'],before['sh600000'])
                new.replace(old)
                m.build(None,[],False,2,repair=old,recent=recent)
                self.assertFalse(new.exists())
                self.assertEqual(fetch.call_count,1)
