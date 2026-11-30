#!/usr/bin/env python3
"""通达信官网日线包底座 + 前复权计算（全历史、零限流、一次到位）。

数据源: https://www.tdx.com.cn/products/data/data/vipdoc/{sh,sz,bj}lday.zip
- .day 二进制 32 字节/条: date(YYYYMMDD) open*100 high*100 low*100 close*100
  amount(元,float) volume(股) 保留字段
- 不复权原始价。前复权 = 原始价 × 累计复权因子，因子链由分红事件推导。

复权因子来源（方案A）: 腾讯 fqkline qfq 接口的除权日 K 线自带分红 dict:
  {"nd":"2023","fh_sh":"1.4"(每股派息,元), "sg_sh":"0"(送股比例), "peigu":"0",
   "peigu_price":"0", "cqr":"2024-06-19"(除权日), ...}
除权日r的因子 = (收盘r-1 - 派息 + 配股价×配股比例) / ((1+送股比例+配股比例) × 收盘r-1)
对每个除权日，r 之前的所有历史价格 × 该因子（标准前复权链式累积）。

-volume 口径: 官网"股"、腾讯 m30 "手"×100——本模块输出保持"股"，m30 合并层已有换算。
"""
from __future__ import annotations

import json
import re
import struct
import time
import urllib.request
import zipfile
from pathlib import Path

TDX_BASE = "https://www.tdx.com.cn/products/data/data/vipdoc"
DAY_STRUCT = struct.Struct("<IIIIIfII")
DAY_SIZE = DAY_STRUCT.size  # 32
# 保留沪深 A 股/B 股 + ETF/LOF；过滤债券回购、可转债、4-5 位残余代码
_KEEP_PREFIX = (
    "600", "601", "603", "605", "688", "689", "900",          # 沪 A/B
    "000", "001", "002", "003", "300", "301", "302", "200",   # 深 A/B
    "510", "511", "512", "513", "515", "516", "517", "518", "560", "561",
    "562", "563", "588", "589", "501", "502", "506", "159",   # 沪深 ETF/LOF
)


def keep(code: str) -> bool:
    return len(code) == 6 and code.isdigit() and code.startswith(_KEEP_PREFIX)


def download_zip(market: str, dest: Path, timeout: int = 600, retries: int = 3) -> Path:
    """下载 {market}lday.zip（sh/sz/bj）。已存在且校验通过则跳过。

    下载中断/CDN 异常会产生截断或 HTML 伪装文件（>1MB 但不是 zip，
    实测 Actions runner 上出现过），必须用 is_zipfile 校验——
    残缺 zip 缺 central directory，is_zipfile 返回 False。
    校验失败自动重下，重试耗尽抛 RuntimeError 由调用方回退。"""
    dest.parent.mkdir(parents=True, exist_ok=True)
    url = f"{TDX_BASE}/{market}lday.zip"
    last: Exception | None = None
    for attempt in range(1, retries + 1):
        if dest.exists() and dest.stat().st_size > (1 << 20) and zipfile.is_zipfile(dest):
            return dest
        if dest.exists():  # 残留的截断/损坏文件，删掉重下
            try: dest.unlink()
            except OSError: pass
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=timeout) as res, dest.open("wb") as f:
                while True:
                    chunk = res.read(1 << 20)
                    if not chunk: break
                    f.write(chunk)
            if zipfile.is_zipfile(dest):
                return dest
            last = zipfile.BadZipFile(
                f"{market}lday.zip downloaded but invalid (size={dest.stat().st_size})")
        except (urllib.error.URLError, TimeoutError, OSError, zipfile.BadZipFile) as exc:
            last = exc
        print(f"tdx {market}lday.zip attempt {attempt}/{retries} failed: {last}", flush=True)
        time.sleep(10 * attempt)
    raise RuntimeError(f"{market}lday.zip download failed after {retries} attempts: {last}")


def parse_lday_zip(zip_path: Path, market: str, symbols: set[str] | None = None) -> dict[str, list[dict]]:
    """解包 zip 内全部 .day → {symbol: [bar,...]}，bar 按日期升序，不复权。
    symbol 市场前缀取 .day 文件名自带前缀（官网包内文件名即 shXXXXXX.day）。"""
    out: dict[str, list[dict]] = {}
    with zipfile.ZipFile(zip_path) as zf:
        for name in zf.namelist():
            m = re.fullmatch(r"(sh|sz|bj)(\d{6})\.day", Path(name).name)
            if not m: continue
            market_real, code = m.group(1), m.group(2)
            if market_real != market: continue
            if symbols is not None:
                if market_real + code not in symbols: continue
            elif not keep(code): continue
            raw = zf.read(name)
            if len(raw) % DAY_SIZE: raise ValueError('truncated TDX day file: '+name)
            n = len(raw) // DAY_SIZE
            if n <= 0: continue
            bars = []
            for i in range(n):
                d, o, h, l, c, amt, vol, _rsv = DAY_STRUCT.unpack_from(raw, i * DAY_SIZE)
                if not 19900101 <= d <= 29991231: continue
                bars.append({
                    "date": f"{d // 10000}-{d // 100 % 100:02d}-{d % 100:02d}",
                    "open": o / 100,
                    "high": h / 100,
                    "low": l / 100,
                    "close": c / 100,
                    "amount": amt,
                    "volume": vol,
                })
            if bars:
                bars.sort(key=lambda b: b["date"])
                out[market_real + code] = bars
    return out


# ---------- 复权 ----------

def qfq_events_from_rows(rows: list) -> dict[str, dict]:
    """腾讯 fqkline 行里的分红 dict → {除权日: 事件}。rows 为原始 p 列表（备用口径）。"""
    events: dict[str, dict] = {}
    for p in rows or []:
        if not isinstance(p, list) or len(p) < 7 or not isinstance(p[6], dict):
            continue
        ev = p[6]
        cqr = ev.get("cqr") or ""
        if not cqr: continue
        try:
            fh = float(ev.get("fh_sh") or 0)      # 每股派息（元，税前）
            sg = float(ev.get("sg_sh") or 0)      # 送股比例
            pg = float(ev.get("peigu") or 0)      # 配股比例
            pgp = float(ev.get("peigu_price") or 0)
        except (TypeError, ValueError):
            continue
        if sg >= 1: sg = sg / 10.0  # 部分数据按"每10股"填
        if pg >= 1: pg = pg / 10.0
        events[cqr] = {"fh": fh, "sg": sg, "pg": pg, "pgp": pgp}
    return events


def anchor_ratio(raw_bars: list[dict], qfq_bars: list[dict]) -> tuple[float, str]:
    """用腾讯 qfq 与官网原始价的重叠区算锚定比值：
    ratio = qfq昨收 / 原始昨收（取重叠区最早一日，即最近一次除权前的基准）。
    返回 (ratio, 该日日期)。无除权时 ratio=1（qfq==原始）。"""
    qfq_map = {b["date"]: b["close"] for b in qfq_bars}
    for b in raw_bars:
        q = qfq_map.get(b["date"])
        if q and b["close"] > 0:
            return q / b["close"], b["date"]
    return 1.0, ""


def apply_anchor_qfq(raw_bars: list[dict], qfq_bars: list[dict]) -> list[dict]:
    """Deprecated: a single anchor cannot adjust multiple historical corporate actions."""
    raise ValueError("单锚点复权已禁用：请完整重拉前复权历史，或使用完整除权事件链")

# Indices occupy a few KB inside a ~200MB daily ZIP. Read only its directory and
# requested members; never download or extract the full market to repair five indices.
def fetch_index_histories(market: str, symbols: set[str]) -> dict[str, list[dict]]:
    import io
    from urllib.parse import urlparse
    url = f'{TDX_BASE}/{market}lday.zip'
    class RangeFile(io.RawIOBase):
        def __init__(self):
            self.pos = 0
            req = urllib.request.Request(url,method='HEAD',headers={'User-Agent':'Mozilla/5.0'})
            with urllib.request.urlopen(req,timeout=30) as res:
                self.size = int(res.headers['Content-Length'])
                self.etag = res.headers.get('ETag')
        def seekable(self): return True
        def readable(self): return True
        def tell(self): return self.pos
        def seek(self,offset,whence=0):
            self.pos = offset if whence == 0 else self.pos + offset if whence == 1 else self.size + offset
            if self.pos < 0: raise ValueError('negative ZIP seek')
            return self.pos
        def read(self,n=-1):
            n = min(self.size-self.pos, n if n >= 0 else self.size-self.pos)
            if n <= 0: return b''
            if n > 8*1024*1024: raise ValueError('index ZIP range unexpectedly large')
            headers={'User-Agent':'Mozilla/5.0','Range':f'bytes={self.pos}-{self.pos+n-1}'}
            if self.etag: headers['If-Match']=self.etag
            req=urllib.request.Request(url,headers=headers)
            with urllib.request.urlopen(req,timeout=30) as res:
                expected=f'bytes {self.pos}-{self.pos+n-1}/{self.size}'
                if res.status != 206 or res.headers.get('Content-Range') != expected: raise ValueError('TDX server did not honor ZIP range')
                data=res.read(n+1)
                if len(data) != n: raise ValueError('truncated ZIP range')
            self.pos += n
            return data
    remote = RangeFile()
    # Reuse the same binary parser and CRC verification as the full-package path.
    selected = io.BytesIO()
    with zipfile.ZipFile(remote) as source, zipfile.ZipFile(selected,'w',zipfile.ZIP_DEFLATED) as target:
        for info in source.infolist():
            symbol = Path(info.filename).stem
            if symbol in symbols and info.filename.endswith('.day'):
                target.writestr(symbol+'.day',source.read(info))
    selected.seek(0)
    return parse_lday_zip(selected,market,symbols=symbols)
