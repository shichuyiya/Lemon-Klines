"""Build an independent, unadjusted close archive for Lemon Light (no qfq bars)."""

from bisect import bisect_left
from collections import defaultdict
import argparse
import gzip
import hashlib
import json
import shutil
from datetime import date, timedelta
import math
from pathlib import Path
import re
import struct
import subprocess
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import market_data_policy as policy
import tdx_session
from tdxlday import DAY_STRUCT


HISTORY_URL = "https://data.tdx.com.cn/vipdoc/hsjday.zip"
ACTIONS_URL = "https://www.tdx.com.cn/products/data/data/dbf/gbbq.zip"
METHOD = "tdx-event-ratio-v1"
PRICE_FIELDS = ("open", "high", "low", "close")
MARKETS = {0: "sz", 1: "sh", 2: "bj"}
REFERENCE_INDEX = "sh000001"


def download_zip(url: str, path: Path, max_bytes: int, timeout: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pending = path.with_suffix(".download")
    try:
        subprocess.run(
            ["curl", "--fail", "--silent", "--show-error", "--location", "--retry", "2",
             "--max-time", str(timeout), "--max-filesize", str(max_bytes),
             "--output", str(pending), url],
            check=True, timeout=timeout + 30,
        )
        with ZipFile(pending):
            pass
        pending.replace(path)
    finally:
        pending.unlink(missing_ok=True)


def compact_date(value: int) -> str:
    digits = str(value)
    return f"{digits[:4]}-{digits[4:6]}-{digits[6:]}"


def file_members(archive: ZipFile) -> dict[str, str]:
    members = {}
    for member in archive.namelist():
        basename = member.replace("\\", "/").rsplit("/", 1)[-1]
        if re.fullmatch(r"(sh|sz|bj)\d{6}\.day", basename):
            symbol = basename[:-4]
            if symbol in members:
                raise ValueError(f"Duplicate TDX history for {symbol}")
            members[symbol] = member
    return members


def read_history(archive: ZipFile, member: str, cutoff: str, price_divisor: int,
                 omitted: list[str] | None = None) -> list[dict]:
    bars = []
    last = ""
    for stamp, opening, high, low, close, amount, volume, flags in DAY_STRUCT.iter_unpack(archive.read(member)):
        session = compact_date(stamp)
        date.fromisoformat(session)
        if session <= last:
            raise ValueError(f"Unordered TDX history in {member}")
        last = session
        if session > cutoff:
            break
        # When volume outgrows uint32 TDX stores lots and the odd shares separately.
        if flags >> 16 == 0xC364:
            remainder = flags & 0xFFFF
            if remainder >= 100:
                raise ValueError(f"Invalid TDX volume remainder in {member} on {session}")
            volume = volume*100 + remainder
        if not volume and opening == high == low == close and amount == 0:
            continue
        if not 0 < low <= min(opening, close) <= max(opening, close) <= high or not math.isfinite(amount) or amount < 0:
            if omitted is not None:
                omitted.append(session)
                continue
            raise ValueError(f"Invalid TDX history in {member} for {session}")
        bars.append({
            "date": session, "open": opening / price_divisor, "high": high / price_divisor,
            "low": low / price_divisor, "close": close / price_divisor,
            "amount": amount, "volume": volume,
        })
    return bars


def load_events(path: Path, trade_date: date, universe: set[str]) -> dict:
    from pytdx.reader.gbbq_reader import GbbqReader

    with ZipFile(path) as archive, TemporaryDirectory() as directory:
        info = archive.getinfo("gbbq")
        updated = date(*info.date_time[:3])
        if updated < trade_date or (updated == trade_date and info.date_time[3] < 15):
            raise ValueError(f"TDX corporate-action archive is dated {updated}; expected the {trade_date} close")
        if not 4 <= info.file_size <= 16 * 1024 * 1024:
            raise ValueError("Invalid TDX corporate-action archive size")
        payload = archive.read(info)
        count = struct.unpack_from("<I", payload)[0]
        if not count or len(payload) != 4 + 29 * count:
            raise ValueError("TDX corporate-action record count does not match the archive")
        target = Path(directory) / "gbbq"
        target.write_bytes(payload)
        decoded = GbbqReader().get_df(str(target))
    if len(decoded) != count:
        raise ValueError("Incomplete TDX event data")
    by_symbol = defaultdict(list)
    for market, code, stamp, kind, cash, price, shares, rights in decoded.itertuples(index=False, name=None):
        symbol = MARKETS.get(market, "") + code
        if symbol not in universe or kind not in (1, 11, 12, 13, 14, 15):
            continue
        day = date.fromisoformat(compact_date(stamp))
        if day > trade_date:
            continue
        row = [day.isoformat(), kind, cash, price, shares, rights]
        if not all(math.isfinite(n) for n in row[2:]):
            raise ValueError(f"Invalid TDX action for {symbol}")
        if row not in by_symbol[symbol]:
            by_symbol[symbol].append(row)
    if not by_symbol:
        raise ValueError("No corporate actions decoded")
    return {symbol: sorted(events) for symbol, events in by_symbol.items()}


A_SHARE = re.compile(r"sh(?:60[0135]|68[89])\d{3}|sz(?:00[0123]|30[012])\d{3}|bj92\d{4}")
MAGIC = b"LTDX01\n"


def factor_steps(bars, events, tick, index=False):
    """Sparse change ratios take effect on the first traded day on/after ex-date.

    Unknown restructuring prices delimit the verified segment. Keep the earlier
    raw rows, but never project adjusted prices across an unverified boundary.
    """
    if index:
        return [], None
    days = [bar["date"] for bar in bars]
    changes = defaultdict(list)
    for event in events:
        i = bisect_left(days, event[0])
        if 0 < i < len(days):
            changes[i].append(event)
    steps = []
    boundary = None
    for i in range(1, len(days)):
        previous = bars[i - 1]["close"]
        observed = bars[i].get("referenceClose")
        entries = changes.get(i, ())
        if not entries:
            if observed is not None and abs(previous - observed) > 1e-6:
                raise ValueError(f"{days[i]} reference changed without a verified event")
            continue
        value = previous
        for _, kind, cash, price, shares, rights in entries:
            if kind == 1 and 10 + shares + rights > 0:
                value = (10 * value - cash + price * rights) / (10 + shares + rights)
            elif kind == 11 and shares > 0:
                value /= shares
            else:
                value = None
                break
        if value is None:
            boundary = days[i]
            continue
        if observed is not None and abs(observed - value) > tick + 1e-6:
            raise ValueError(f"{days[i]} ex-price does not match the exchange reference")
        if not math.isfinite(value) or value <= 0 or (observed is not None and observed <= 0):
            raise ValueError(f"Invalid reference price on {days[i]}")
        # Retain theoretical precision for ordinary events as daily ZIPs roll off.
        steps.append([days[i], value / previous])
    return steps, boundary


def series(archive, member, symbol, target, quotes, events):
    kind = policy.asset_class(symbol)
    index = kind == "index"
    divisor = 1000 if kind == "fund" else 100
    omitted = []
    raw = read_history(archive, member, target, divisor, omitted if index else None) if member else []
    history = {bar["date"]: bar for bar in raw}
    for session, quote in quotes.items():
        old = history.get(session)
        if old and any(abs(old[field] - quote[field]) > (0.011 if index else 1e-6) for field in PRICE_FIELDS):
            raise ValueError(f"TDX history and settlement differ on {session}")
        if not (index and old):
            history[session] = quote
    bars = [history[day] for day in sorted(history)]
    if not bars or (bars[-1]["date"] == target) != (target in quotes):
        raise ValueError("Missing or contradictory settlement")
    steps, boundary = factor_steps(bars, events, 1 / divisor, index)
    return dict(symbol=symbol, tradeDate=target, source="tdx-raw", method=METHOD,
                events=events, steps=steps, verifiedFrom=boundary, omitted=omitted,
                day=[[b[k] for k in ("date", "open", "high", "low", "close", "volume", "amount")] for b in bars])


def encode(value):
    return json.dumps(value, allow_nan=False, separators=(",", ":")).encode()


def build(directory, trade_date, configured, output):
    directory.mkdir(parents=True, exist_ok=True)
    target = trade_date.isoformat()
    history = directory / "hsjday.zip"
    actions = directory / f"gbbq-{trade_date:%Y%m%d}.zip"
    if not history.exists():
        download_zip(HISTORY_URL, history, 800_000_000, 600)
    if not actions.exists():
        download_zip(ACTIONS_URL, actions, 24_000_000, 90)
    with ZipFile(history) as archive, TemporaryDirectory(dir=directory) as temp:
        members = file_members(archive)
        reference = read_history(archive, members[REFERENCE_INDEX], target, 100, [])
        last = date.fromisoformat(reference[-1]["date"])
        if (trade_date - last).days > 10:
            raise ValueError(f"Stale TDX history {last}, refresh hsjday.zip")
        sessions = {date.fromisoformat(b["date"]) for b in reference[-5:]} | {trade_date}
        day = last + timedelta(days=1)
        while day < trade_date:
            if day.weekday() < 5:
                sessions.add(day)
            day += timedelta(days=1)
        universe = set(configured) | set(policy.REQUIRED_INDEXES)
        roster = set()
        quotes = defaultdict(dict)
        for day in sorted(sessions):
            path = directory / f"{day:%Y%m%d}.zip"
            if not path.exists():
                download_zip(tdx_session.ARCHIVE_URL.format(day=day.strftime("%Y%m%d")), path,
                             tdx_session.ARCHIVE_LIMIT, 60)
            rows = tdx_session.session_quotes(path.read_bytes(), day, universe, include_a_shares=A_SHARE,
                                              roster=roster if day == trade_date else None)
            if day == trade_date:
                universe.update(roster)
            for symbol, quote in rows.items():
                quotes[symbol][quote["date"]] = quote
        events = load_events(actions, trade_date, universe)
        traded = {s for s in universe if target in quotes.get(s, {})}
        if not set(policy.REQUIRED_INDEXES) <= traded or len(traded) < len(universe) * .9:
            raise ValueError(f"Suspicious settlement roster {len(traded)}/{len(universe)}")
        report = dict(tradeDate=target, expected=len(traded), ready=0, noTrade=sorted(universe - traded),
                      partial={}, failed={}, omitted={})
        # The daily code table includes securities with no history and zero turnover.
        report["withoutHistory"] = sorted(universe - members.keys() - quotes.keys())
        files = []
        body = Path(temp) / "body"
        with body.open("wb") as out:
            for symbol in sorted(universe - set(report["withoutHistory"])):
                try:
                    data = series(archive, members.get(symbol), symbol, target, quotes[symbol], events.get(symbol, []))
                except ValueError as exc:
                    report["failed"][symbol] = str(exc)
                    continue
                if data["verifiedFrom"]:
                    report["partial"][symbol] = data["verifiedFrom"]
                if data["omitted"]:
                    report["omitted"][symbol] = data["omitted"]
                blob = gzip.compress(encode(data), compresslevel=2, mtime=0)
                files.append([symbol, len(blob), hashlib.sha256(blob).hexdigest()])
                out.write(blob)
                report["ready"] += int(symbol in traded)
        output.with_suffix(".json").write_bytes(encode(report))
        if report["failed"] or report["ready"] != len(traded):
            raise ValueError(f"Incomplete TDX close: {len(report['failed'])} failures: {list(report['failed'].items())[:5]}")
        header = encode(dict(tradeDate=target, files=files, ready=len(traded), method=METHOD))
        pending = output.with_suffix(".tmp")
        with pending.open("wb") as out, body.open("rb") as stream:
            out.write(MAGIC + struct.pack("<I", len(header)) + header)
            shutil.copyfileobj(stream, out)
        pending.replace(output)
        print(f"TDX {target}: {len(traded)}/{len(traded)} traded, {len(files)} total, "
              f"{len(report['partial'])} with limited adjustment history", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--directory", type=Path, default=Path(".tdx-raw"))
    parser.add_argument("--config", type=Path, default=Path(__file__).parent)
    args = parser.parse_args()
    universe = set(json.loads((args.config / "universe.json").read_text())["symbols"])
    universe.update(s.strip() for s in (args.config / "symbols.txt").read_text().splitlines()
                    if re.fullmatch(r"(sh|sz|bj)\d{6}", s.strip()))
    build(args.directory, args.date, universe, Path(f"tdx-raw-{args.date:%Y%m%d}.ksnap"))


if __name__ == "__main__":
    main()
