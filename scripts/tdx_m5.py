"""Verified 5-minute deltas. Only complete exchange sessions can enter a pack."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import argparse
from datetime import date
import gzip
import hashlib
import json
import math
from pathlib import Path
import re
import struct
import threading
import time
import urllib.request

from tdx_raw import MAGIC, encode, policy

TIMES = [f"{v//60:02}:{v%60:02}" for t in (570, 780) for v in range(t+5, t+121, 5)]
MINUTES = [f"{v//60:02}:{v%60:02}" for t in (570, 780) for v in range(t+1, t+121)]
MARKETS = {"sz": 0, "sh": 1, "bj": 2}
ROW = struct.Struct("<IIIIQd")
LC5 = struct.Struct("<HHfffffII")
PACK = b"LM5V01\n"
ASSET = re.compile(r"m5-(\d{8})-(\d{8})-\d+-\d+\.lm5")
LOCAL = threading.local()


def verified(rows, ref, source):
    """Use absolute end times. Missing bars are never padded across lunch or halts."""
    if len(rows) != 48 or any(r[0] != ref[0] + " " + t for r, t in zip(rows, TIMES)):
        raise ValueError("incomplete or misaligned session")
    for _, o, h, l, c, v, a in rows:
        if not (0 < l <= min(o, c) <= max(o, c) <= h < 4000000 and 0 <= v < 2**53
                and math.isfinite(a) and a >= 0):
            raise ValueError("invalid intraday quote")
    # TDX carries the last price through a delayed open. Keep all 48 original
    # slots, but a flat, zero-turnover prefix contains no opening trade.
    first = 0
    if source in ("tdx", "lc5"):
        for _, o, h, l, c, v, a in rows:
            if v or a or not o == h == l == c == rows[0][1]:
                break
            first += 1
    trades = rows[first:]
    if not trades:
        raise ValueError("no trades")
    prices = trades[0][1], max(r[2] for r in trades), min(r[3] for r in trades), trades[-1][4]
    if any(round(x*1000) != round(y*1000) for x, y in zip(prices, ref[1:5])):
        raise ValueError("OHLC disagrees with TDX close")
    # TDX terminal minute volumes are rounded to lots. Some feeds count shares.
    volume = sum(r[5] for r in rows)
    scale = min((1, 100), key=lambda k: abs(volume*k-ref[5]))
    if not volume or abs(volume*scale-ref[5]) > max(100, ref[5]*.005):
        raise ValueError("volume disagrees with TDX close")
    if source != "tencent" and abs(sum(r[6] for r in rows)-ref[6]) > max(10, ref[6]*.005):
        raise ValueError("turnover disagrees with TDX close")
    return b"".join(ROW.pack(*(round(p*1000) for p in r[1:5]), round(r[5]*scale), r[6]) for r in rows)


def lc5_rows(path):
    for stamp, mins, o, h, l, c, a, v, _ in LC5.iter_unpack(path.read_bytes()):
        d = date(2004+stamp//2048, stamp%2048//100, stamp%2048%100)
        yield (f"{d} {mins//60:02}:{mins%60:02}", o, h, l, c, v, a)


def connect():
    from tdxdata import TdxClient
    from tdxdata.frame import RESP_MARK, TYPE_KLINE
    from tdxdata.pool2 import load_servers

    class MinuteClient(TdxClient):
        # The generic client waits for a socket timeout on every request. K-line
        # replies have an explicit byte count, so read exactly one full frame.
        def _req(self, payload, secs=3.0):
            def receive(n):
                result = bytearray()
                while len(result) < n:
                    chunk = self.sock.recv(n-len(result))
                    if not chunk:
                        raise ConnectionError("short TDX response")
                    result.extend(chunk)
                return bytes(result)
            self.sock.sendall(payload)
            head = receive(16)
            kind, size = struct.unpack_from("<HH", head, 10)
            if not head.startswith(RESP_MARK) or kind != TYPE_KLINE:
                raise ValueError("unexpected TDX response")
            return head + receive(size)

    servers = load_servers()
    idx = getattr(LOCAL, "next_host", int(threading.current_thread().name.split("_")[-1])
                  if "_" in threading.current_thread().name else 1)
    LOCAL.next_host = idx+1
    client = MinuteClient(servers[idx % len(servers)])
    try:
        client.connect()
        LOCAL.client = client
        return client
    except Exception:
        client.close()
        raise


def from_tdx(symbol, start, count, category=0):
    if time.monotonic() < getattr(LOCAL, "resume", 0):
        raise ConnectionError("TDX cooling down")
    try:
        client = getattr(LOCAL, "client", None) or connect()
    except Exception:
        LOCAL.connect_failures = getattr(LOCAL, "connect_failures", 0) + 1
        if LOCAL.connect_failures >= 2:
            LOCAL.resume = time.monotonic() + 120
        raise
    LOCAL.connect_failures = 0
    try:
        time.sleep(.12)
        bars = client.bars(category, symbol[2:], start, count, market=MARKETS[symbol[:2]])
        if not bars:
            raise ValueError("empty TDX response")
        return [(b["datetime"], b["open"], b["high"], b["low"], b["close"],
                 b["vol"], b["amount"]) for b in bars]
    except Exception:
        client.close()
        LOCAL.client = None
        raise


def backup(symbol, source):
    if source == "sina":
        url = ("https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
               f"?symbol={symbol}&scale=5&ma=no&datalen=1023")
    else:
        url = f"https://ifzq.gtimg.cn/appstock/app/kline/mkline?param={symbol},m5,,,800"
    time.sleep(.3)
    with urllib.request.urlopen(url, timeout=7) as response:
        data = json.loads(response.read(1_000_000))
    if source == "sina":
        return [(b["day"][:16], *(float(b[k]) for k in ("open","high","low","close","volume","amount")))
                for b in data or []]
    return [(f"{d[:4]}-{d[4:6]}-{d[6:8]} {d[8:10]}:{d[10:12]}",
             float(o), float(h), float(l), float(c), float(v), 0.)
            for d,o,c,h,l,v,*_ in data["data"][symbol]["m5"]]


def aggregate_one_minute(rows, day):
    """Require the whole session. Empty opening minutes must not set a traded OHLC."""
    if len(rows) != 240 or any(r[0] != day + " " + t for r, t in zip(rows, MINUTES)):
        raise ValueError("incomplete or misaligned one-minute session")
    for _, o, h, l, c, v, a in rows:
        if not (0 < l <= min(o,c) <= max(o,c) <= h < 4000000 and 0 <= v < 2**53
                and math.isfinite(a) and a >= 0 and (v or a or o == l == h == c)):
            raise ValueError("invalid one-minute record")
    result = []
    for i in range(0, 240, 5):
        group = rows[i:i+5]
        active = [r for r in group if r[5] or r[6]]
        if not active and any(r[1] != group[0][1] for r in group):
            raise ValueError("price moved without trades")
        ticks = active or group
        result.append((group[-1][0], ticks[0][1], max(r[2] for r in ticks),
                       min(r[3] for r in ticks), ticks[-1][4],
                       sum(r[5] for r in ticks), sum(r[6] for r in ticks)))
    return result


def collect(symbol, refs, offset, local=None, window=1, distances=None):
    valid, errors = {}, {}
    def try_source(source, fetch):
        needed = refs.keys() - valid.keys()
        if not needed:
            return
        batches = defaultdict(list)
        try:
            for row in fetch():
                if row[0][:10] in needed:
                    batches[row[0][:10]].append(row)
        except Exception as exc:
            for d in needed:
                errors[d] = (errors.get(d, "") + " " + source + ": " + type(exc).__name__).strip()
            return
        for d in needed:
            try:
                valid[d] = (source, verified(batches[d], refs[d], source))
            except ValueError as exc:
                errors[d] = (errors.get(d, "") + " " + source + ": " + str(exc)).strip()

    if local:
        path = local / symbol[:2] / "fzline" / (symbol+".lc5")
        if path.is_file():
            try_source("lc5", lambda: lc5_rows(path))
    start = max(0, offset*48-48)
    for attempt in range(2):
        if len(valid) == len(refs):
            break
        try_source("tdx", lambda: from_tdx(symbol, start, 800 if offset or window>1 else 192))
        if attempt == 0 and start and len(valid) < len(refs):
            start = max(0, start-96)
    # A stale first minute can contaminate the entire 09:35 candle. Only
    # request a finer feed for a real OHLC conflict, never on a network outage.
    conflicts = [d for d in refs if d not in valid and "tdx: OHLC" in errors.get(d, "")]
    while conflicts:
        day = max(conflicts)
        distance = (distances or {}).get(day, offset)
        try:
            fine = from_tdx(symbol, max(0, 240*distance-30), 800, category=8)
        except Exception as exc:
            for d in conflicts:
                errors[d] += " m1: " + type(exc).__name__
            break
        for d in conflicts.copy():
            rows = [r for r in fine if r[0][:10] == d]
            if d != day and len(rows) != 240:
                continue
            conflicts.remove(d)
            try:
                blob = verified(aggregate_one_minute(rows, d), refs[d], "tdx")
                valid[d] = ("tdx", blob)
            except ValueError as exc:
                errors[d] += " m1: " + str(exc)
    if offset < 20:
        for source in ("sina", "tencent"):
            try_source(source, lambda: backup(symbol, source))
    return symbol, valid, {d:errors.get(d, "missing") for d in refs.keys()-valid.keys()}


def raw_series(path):
    with path.open('rb') as f:
        if f.read(len(MAGIC)) != MAGIC:
            raise ValueError("Invalid raw archive")
        header = json.loads(f.read(struct.unpack("<I", f.read(4))[0]))
        for sym, size, digest in header["files"]:
            compressed = f.read(size)
            if hashlib.sha256(compressed).hexdigest() != digest:
                raise ValueError("Invalid raw member " + sym)
            data = json.loads(gzip.decompress(compressed))
            if data["symbol"] != sym or data["tradeDate"] != header["tradeDate"]:
                raise ValueError("Invalid daily identity")
            yield sym, data["day"]
        if f.read(1):
            raise ValueError("Unexpected raw data")


def plan(days, names, history):
    """Fill gaps before extending the rolling 150-session window."""
    covered = set()
    for name in names:
        m = ASSET.fullmatch(name)
        if m:
            covered.update(d for d in days if m[1] <= d.replace("-", "") <= m[2])
    missing = []
    for day in reversed(days):
        if day in covered:
            if missing or not history:
                break
            continue
        missing.append(day)
        if len(missing) == 12:
            break
    return missing[::-1]


def pack(path, days, sessions, counts):
    # Each complete member is 48 contiguous bars. Session times are implicit
    # after validation and cannot drift or cross the midday break.
    entries = []
    with path.open("wb") as f, gzip.GzipFile(fileobj=f, mode="wb", compresslevel=3, mtime=0) as out:
        for sym in sorted(sessions):
            records = [[i, sessions[sym][day][0]] for i, day in enumerate(days) if day in sessions[sym]]
            if records:
                entries.append([sym, records])
        header = encode(dict(days=days, expected=counts, entries=entries, rowBytes=ROW.size))
        out.write(PACK + struct.pack("<I", len(header)) + header)
        for sym, records in entries:
            for i, _ in records:
                out.write(sessions[sym][days[i]][1])


def restore_pack(path):
    with gzip.open(path, "rb") as f:
        if f.read(7) != PACK:
            raise ValueError("Unsupported minute pack")
        size, = struct.unpack("<I", f.read(4))
        if not 0 < size <= 4*1024*1024:
            raise ValueError("Invalid minute header")
        head = json.loads(f.read(size))
        if head.get("rowBytes") != ROW.size or not 1 <= len(head["days"]) <= 12:
            raise ValueError("Invalid minute layout")
        sessions = defaultdict(dict)
        for symbol, slots in head['entries']:
            if not re.fullmatch(r"(sh|sz|bj)\d{6}",symbol) or symbol in sessions or not slots:
                raise ValueError("Invalid minute member")
            for i, origin in slots:
                if origin not in ("tdx", "lc5", "sina", "tencent") or not 0 <= i < len(head["days"]):
                    raise ValueError("Invalid minute slot")
                day = head['days'][i]
                blob = f.read(48 * ROW.size)
                if len(blob) != 48 * ROW.size or day in sessions[symbol]:
                    raise ValueError("Damaged minute archive")
                sessions[symbol][day] = (origin, blob)
        if f.read(1):
            raise ValueError("Unexpected trailing minute data")
    return head["days"], sessions


def build(path, names, history, workers, vipdoc=None, repair=None, recent=None):
    calendar = recent["sh000001"] if recent is not None else next(
        rows for s,rows in raw_series(path) if s == 'sh000001')
    days = [row[0] for row in calendar[-150:]]
    target = [] if recent is not None else plan(days, names, history)
    sessions = defaultdict(dict)
    if not target and repair:
        target, sessions = restore_pack(repair)
        baseline = [row[0] for row in calendar[-162:]]
        if not 1 <= len(target) <= 12 or target != [d for d in baseline if target[0] <= d <= target[-1]]:
            raise ValueError("Invalid or discontinuous repair window")
        if recent is not None and repair.name[:20] != "m5-"+target[0].replace("-", "")+"-"+target[-1].replace("-", ""):
            raise ValueError("Repair name disagrees with header")
        if target[-1] not in days:
            raise ValueError("Retry window outside the daily baseline")
    if not target:
        print("No uncovered minute sessions in this lane")
        return
    offset = len(days)-1-days.index(target[-1])
    selected = set(target)
    jobs = {}
    distances = {}
    for sym, rows in (recent.items() if recent is not None else raw_series(path)):
        if policy.asset_class(sym) not in ("equity", "fund"):
            continue
        refs = {r[0]:r for r in rows[-162:] if r[0] in selected and r[5] > 0}
        if refs:
            jobs[sym] = refs
            distances[sym] = {r[0]:i for i,r in enumerate(reversed(rows[-162:])) if r[0] in refs}
    if len(jobs) < 4000:
        raise ValueError("Unusually small daily universe")
    expected = [sum(d in r for r in jobs.values()) for d in target]
    report = {d:dict(expected=n, ready=0, sources={}, failed={}) for d,n in zip(target, expected)}
    print(f"Fetching {target[0]} through {target[-1]}, {len(jobs)} symbols, offset={offset}",flush=True)
    prior_count = sum(len(slots) for slots in sessions.values())
    pending = {s:{d:r for d,r in refs.items() if d not in sessions[s]} for s,refs in jobs.items()}
    if any(set(slots)-jobs.get(s,{}).keys() for s,slots in sessions.items()):
        raise ValueError("Old pack no longer matches the daily universe")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        def task(s):
            if not pending[s]:
                return s, {}, {}
            return collect(s, pending[s], min(distances[s][d] for d in pending[s]),
                           vipdoc, len(target), distances[s])
        for i,(symbol, valid, errors) in enumerate(pool.map(task, sorted(jobs)), 1):
            sessions[symbol].update(valid)
            for day,(source, _) in sessions[symbol].items():
                report[day]['ready'] += 1
                sources = report[day]['sources']
                sources[source] = sources.get(source, 0)+1
            for day, reason in errors.items():
                report[day]['failed'][symbol] = reason
            if i%250 == 0:
                print(i,report[target[-1]]['sources'], flush=True)
    if recent is None:
        Path("m5-quality.json").write_bytes(encode(report))
    for day,r in report.items():
        print(day,r['ready'],r['expected'],r['sources'],flush=True)
    if any(r["ready"] < .95 * r["expected"] for r in report.values()):
        raise ValueError("Minute input degraded. Keep the previous archive and retry.")
    if sum(r["ready"] for r in report.values()) <= prior_count:
        print("Previous pack retained: no additional verified sessions")
        return report
    output = Path(f"m5-{target[0].replace('-', '')}-{target[-1].replace('-', '')}.lm5")
    tmp = output.with_suffix(".tmp")
    pack(tmp, target, sessions, expected)
    tmp.replace(output)
    return report


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("raw",type=Path)
    cli.add_argument("--published",type=Path,required=True)
    cli.add_argument("--repair",type=Path)
    cli.add_argument("--history",action="store_true")
    cli.add_argument("--workers",type=int,default=6,choices=range(1,9))
    cli.add_argument("--vipdoc",type=Path)
    args = cli.parse_args()
    build(args.raw, args.published.read_text().splitlines(), args.history, args.workers, args.vipdoc, args.repair)
