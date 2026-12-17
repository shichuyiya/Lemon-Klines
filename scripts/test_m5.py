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
