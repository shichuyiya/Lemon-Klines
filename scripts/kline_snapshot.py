#!/usr/bin/env python3
"""Build and publish Lemon Light K-line snapshots (Tencent data source).

History: the original script pulled daily/weekly klines from Eastmoney.  Eastmoney
progressively blocked GitHub Actions runner IP ranges (clist pages first, then
stock/kline endpoints -- curl exit 52 empty replies), so three consecutive runs
failed or hit the 6-hour job timeout.  This version switches to Tencent's
web.ifzq.gtimg.cn kline API (same family as the app's own quote service, tolerant
of datacenter IPs) and reads the symbol universe from scripts/universe.json
generated locally, so Actions never requests a listing endpoint at all.

Weekly bars are derived locally from daily bars (identical semantics, halves the
request count).  m30 coverage is self-healing: each run restores the previous
snapshot and only fetches m30 files that are missing, plus a daily quota of the
oldest files for refresh -- the snapshot itself is the progress tracker (no
cursors to carry across runs).  Day and m30 jobs are interleaved so neither
queue is starved, and a 5.5h deadline guard guarantees the snapshot is always
packed and published; whatever is left unfinished heals on the next run.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import random
import re
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from bisect import bisect_right
from decimal import Decimal, ROUND_HALF_UP
from functools import lru_cache
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import repair_adjustment  # 完整同源前复权历史；禁止单锚点缩放原始历史
import market_data_policy as policy
import tdxlday
import futures_daily  # 新浪期货主连品种 K 线（day 全历史 + m30）

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / ".kline-cache"
UNIVERSE_FILE = ROOT / "scripts" / "universe.json"
FUTURES_UNIVERSE_FILE = ROOT / "scripts" / "futures_universe.json"
SYMBOLS_FILE = ROOT / "scripts" / "symbols.txt"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Lemon-Light-kline-backfill/1.1"
PERIODS = {"day": (101, 1023), "week": (102, 260), "month": (103, 1023), "m30": (30, 2000)}
# 死线守卫锚点：进程启动时刻（模块加载即起表）。GitHub 单 job 6h 硬超时从 job
# 启动算起，快照恢复/tdx 下载灌底座（CDN 慢时 50 分钟+）都吃预算——若在队列
# 开跑才起表，死线会被推过硬超时，快照来不及打包发布（实测连续 3 轮 6h 强杀）。
PROCESS_STARTED = time.monotonic()
# 腾讯 mkline 服务器端深度上限实测 482 根（约 3 个月），count 再大也只返回 482；
# 更早的历史接口拿不到，靠 merge_m30_bars 把新拉取与快照旧文件增量合并来只增不减。
M30_DEPTH = 482
REQUEST_DELAY = 0.35
REQUEST_TIMEOUT = 12
REQUEST_RETRIES = 2
# 腾讯限流是分钟级窗口（实测 curl exit 22 成簇出现、每小时约 35%）：
# 单请求 5 次退避重试最长 8s 撑不过去，必须让所有 worker 全局冷却一起等。
COOLDOWN_LOCK = threading.Lock()
COOLDOWN_UNTIL = 0.0
QUARANTINED_HISTORY: dict[tuple[str,str], dict] = {}
TENCENT_APP_BASES = (
    "https://web.ifzq.gtimg.cn/appstock/app",
    "https://ifzq.gtimg.cn/appstock/app",
    "https://proxy.finance.qq.com/ifzqgtimg/appstock/app",
)
FRESH_ONLY = False
MIN_CLOSED_COVERAGE = 0.98
ALLOW_NO_CHANGES = False
SNAPSHOT_MAGIC = b"LKSNAP1"
SNAPSHOT_ASSET = re.compile(r"kline-snapshot-\d{8}\.ksnap")
MAX_HEADER_BYTES = 32 * 1024 * 1024
# 股票: sh/sz/bj+6位数字；期货主连: nf_+品种缩写+0（如 nf_RB0，见 futures_universe.json），
# 分钟级周期 m1/m5/m15/m60 与 m30 同构（新浪 getFewMinLine，单请求 1023 根）
SAFE_SNAPSHOT_NAME = re.compile(r"^(?:sh|sz|bj)\d{6}\.(?:day|week|month|m30|m60|m15|m5|m1)\.json\.gz$|^_universe\.json$|^_futures_universe\.json$|^nf_[A-Z]{1,3}0\.(?:day|week|month|m30|m60|m15|m5|m1)\.json\.gz$")
# 日线/周线翻页单页上限：qfq 接口实测 count>640 无效（c=1023 只回 641 根），
# end+count 可向历史翻页——全历史回填靠多页拼接。
FQ_PAGE_COUNT = 640


def http_json(url: str, retries: int = REQUEST_RETRIES) -> dict:
    """Fetch a Tencent market endpoint with host rotation + backoff + global cooldown.

    Relative paths under /appstock/app are expanded over the three official
    Tencent hosts.  ``newfqkline/get`` replaced the WAF-blocked
    ``fqkline/get`` path; rotating hosts spreads normal request load and lets a
    single unhealthy edge fail over without restarting the whole run.
    """
    global COOLDOWN_UNTIL
    last: Exception | None = None
    parsed = urllib.parse.urlsplit(url)
    app_prefix = "/appstock/app/"
    if parsed.path.startswith(app_prefix):
        relative = parsed.path[len(app_prefix):]
        requests = [f"{base}/{relative}?{parsed.query}" for base in TENCENT_APP_BASES]
    else:
        requests = [url]
    attempts = max(retries, len(requests))
    start = random.randrange(len(requests))
    for attempt in range(attempts):
        request_url = requests[(start + attempt) % len(requests)]
        try:
            curl = subprocess.run([
                "curl", "--ipv4", "--fail-with-body", "--silent", "--show-error", "--location",
                "--connect-timeout", "15", "--max-time", str(REQUEST_TIMEOUT),
                "-A", UA, "-e", "https://gu.qq.com/", "-w", "\n%{http_code}", request_url,
            ], capture_output=True, text=True, check=True)
            if not curl.stdout.strip():
                # 限流期腾讯可能返回 200 但空 body（等价于东财 exit 52）——视为失败进入重试
                raise RuntimeError("empty body")
            body, _, code = curl.stdout.rpartition("\n")
            if not body.strip():  # 理论不可达：http_code 一定另起一行
                raise RuntimeError("empty body")
            if not code.strip().startswith("2"):
                raise RuntimeError(f"HTTP {code.strip()}")
            text = body
            # ifzq.gtimg.cn 裸域会带 JSONP 前缀（var xxx=...;），web. 域返回纯 JSON。
            text = re.sub(r"^[^=]+=", "", text, count=1).rstrip().rstrip(";")
            return json.loads(text)
        except (FileNotFoundError, subprocess.CalledProcessError, json.JSONDecodeError, RuntimeError) as exc:
            last = exc
            if isinstance(exc, FileNotFoundError):
                try:
                    req = urllib.request.Request(request_url, headers={"User-Agent": UA, "Referer": "https://gu.qq.com/"})
                    with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT) as res:
                        return json.loads(res.read().decode("utf-8"))
                except (TimeoutError, urllib.error.URLError, json.JSONDecodeError) as fallback_exc:
                    last = fallback_exc
            output = (getattr(exc, "stdout", None) or "").rstrip()
            if output.endswith("\n429"):
                with COOLDOWN_LOCK:
                    COOLDOWN_UNTIL = max(COOLDOWN_UNTIL, time.monotonic() + 30.0)
        if attempt + 1 < attempts:
            time.sleep(min(30, 2 ** attempt) + random.random())
    raise RuntimeError(f"tencent request failed after {attempts} attempts: {last}")


def probe_tencent_kline() -> None:
    """Fail in seconds, before restoring a snapshot, if the daily endpoint is dead."""
    url = "https://web.ifzq.gtimg.cn/appstock/app/newfqkline/get?param=sh600000,day,,,5,qfq"
    payload = http_json(url, retries=2)
    node = (payload.get("data") or {}).get("sh600000") or {}
    rows = node.get("qfqday")
    if not isinstance(rows, list) or len(rows) < 2:
        raise RuntimeError("Tencent newfqkline health probe returned no qfqday rows")


def symbols_from_file() -> list[str]:
    if not SYMBOLS_FILE.exists():
        return []
    out = []
    for line in SYMBOLS_FILE.read_text(encoding="utf-8").splitlines():
        s = line.strip().lower()
        if re.fullmatch(r"(?:sh|sz|bj)\d{6}", s):
            out.append(s)
    return sorted(set(out) | set(policy.REQUIRED_INDEXES))


def universe_from_file() -> list[str]:
    """读取本地生成的 scripts/universe.json（家宽生成后提交，Actions 不再请求列表接口）。"""
    try:
        data = json.loads(UNIVERSE_FILE.read_text(encoding="utf-8"))
        values = data.get("symbols") if isinstance(data, dict) else data
        return sorted({s for s in values if isinstance(s, str) and re.fullmatch(r"(?:sh|sz|bj)\d{6}", s)} | set(policy.REQUIRED_INDEXES))
    except (OSError, ValueError, TypeError):
        return []


def save_universe(symbols: list[str]) -> None:
    CACHE.mkdir(parents=True, exist_ok=True)
    (CACHE / "_universe.json").write_text(json.dumps(symbols, separators=(",", ":")), encoding="utf-8")


def fetch_primary(symbol: str, period: str, limit: int) -> list[dict]:
    if policy.asset_class(symbol) == "index":
        if period == "day":
            if FRESH_ONLY:
                # Index close is raw by contract.  One latest-window request is
                # enough for the close path; full replay stays in maintenance.
                rows = repair_adjustment.tencent_page(symbol, "day", adjusted=False, limit=limit)
                out = []
                for p in rows:
                    if len(p) < 6: continue
                    try:
                        out.append({"date": p[0], "open": float(p[1]), "close": float(p[2]),
                                    "high": float(p[3]), "low": float(p[4]), "volume": float(p[5]),
                                    "amount": 0.0, "priceSource": "tencent-raw"})
                    except (ValueError, IndexError):
                        continue
                if not out:
                    raise ValueError("Tencent returned no index raw prices")
                return out
            return repair_adjustment.raw_daily(symbol)
        return repair_adjustment.request(symbol,period,fqt=0,limit=limit)
    if period == "day":
        if not FRESH_ONLY:
            try:return repair_adjustment.request(symbol,limit=1000)
            except Exception:pass
    # 等待全局冷却结束（限流窗口期间所有 worker 同步暂停）+ 常规请求间隔
    while True:
        with COOLDOWN_LOCK:
            wait = COOLDOWN_UNTIL - time.monotonic()
        if wait <= 0: break
        time.sleep(wait)
    time.sleep(max(0.0, REQUEST_DELAY) + random.random() * 0.2)
    if period != "m30":
        return fetch_tencent_adjusted(symbol, period, limit)
    active = load_cache_meta(symbol, "m30").get("adjustment", {})
    if (active.get("source"), active.get("mode"), active.get("status")) != ("tencent", "qfq", None):
        try:
            return repair_adjustment.request(symbol, "m30", limit=limit)
        except Exception:
            pass
    # The bare Tencent host serves mkline; the web host is preferred for qfq daily history.
    url = f"https://ifzq.gtimg.cn/appstock/app/kline/mkline?param={symbol},m30,,,{limit}"
    data = http_json(url).get("data")
    node = (data.get(symbol) or {}) if isinstance(data, dict) else {}
    rows = node.get("m30") or []
    out = []
    for p in rows:
        if len(p) < 6: continue
        try:
            out.append({"date": f"{p[0][:4]}-{p[0][4:6]}-{p[0][6:8]} {p[0][8:10]}:{p[0][10:12]}",
                        "open": float(p[1]), "close": float(p[2]), "high": float(p[3]),
                        "low": float(p[4]), "volume": float(p[5]), "amount": 0.0, "priceSource": "tencent-raw"})
        except (ValueError, IndexError):
            continue
    if not out:
        raise ValueError("Tencent returned no m30 prices")
    daily = load_cache_meta(symbol, "day")
    basis = daily.get("adjustment", {})
    reference = daily.get("bars", []) if trusted_tencent_daily(basis) else []
    quote = (node.get("qt") or {}).get(symbol)
    live_day, live_time = minute_quote_time(quote)
    newest_day = out[-1]["date"][:10]
    open_session = live_day == newest_day and live_time < "15:00"
    closed_rows = [bar for bar in out if bar["date"][:10] < live_day] if open_session else out
    last_closed = max((bar["date"][:10] for bar in closed_rows if bar["date"].endswith(" 15:00")), default="")
    intraday = open_session and live_time >= "10:00"
    verified = verify_tencent_m30(closed_rows, reference)
    reference_quote = None
    if intraday or not verified or verified[-1]["date"][:10] < last_closed:
        try:
            if intraday:
                reference, reference_quote = fetch_tencent_adjusted_quote(symbol, "day", PERIODS["day"][1])
            else:
                reference = fetch_tencent_adjusted(symbol, "day", PERIODS["day"][1])
            verified = verify_tencent_m30(closed_rows, reference)
        except Exception:
            if not verified:
                raise
    if intraday and reference_quote:
        verified += verify_tencent_intraday_m30(out, reference, verified, quote, reference_quote)
    if not verified:
        raise ValueError("No contiguous Tencent m30 sessions agree with qfq daily prices")
    return verified



def fetch(symbol: str, period: str, limit: int) -> list[dict]:
    if policy.asset_class(symbol) != "fund" or period not in ("day", "m30"):
        return fetch_primary(symbol, period, limit)
    existing = load_cache_meta(symbol, period)
    if existing.get("adjustment", {}).get("source") == "sina":
        try:
            return fetch_sina_fund(symbol, period, limit)
        except (ValueError, OSError, subprocess.SubprocessError):
            return fetch_primary(symbol, period, limit)
    try:
        bars = fetch_primary(symbol, period, limit)
    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError):
        return fetch_sina_fund(symbol, period, limit)
    prior = existing.get("bars", [])
    if prior and (bars[-1]["date"] <= prior[-1]["date"] or (
        period == "m30" and bars[0]["priceSource"] != prior[0].get("priceSource")
        and not {bar["date"] for bar in prior} <= {bar["date"] for bar in bars}
    )):
        try:
            fallback = fetch_sina_fund(symbol, period, limit)
            if fallback[-1]["date"] >= bars[-1]["date"]:
                return fallback
        except (ValueError, OSError, RuntimeError, subprocess.SubprocessError):
            pass
    return bars


def sina_response(url: str) -> str:
    completed = subprocess.run(
        ["curl", "-fsSL", "--connect-timeout", "6", "--max-time", "12",
         "-A", UA, "-e", "https://finance.sina.com.cn/", url],
        capture_output=True, text=True, timeout=15, check=True,
    )
    return completed.stdout


@lru_cache(maxsize=256)
def sina_fund_factors(symbol: str) -> tuple[tuple[str, ...], tuple[tuple[Decimal, Decimal], ...]]:
    text = sina_response(f"https://finance.sina.com.cn/realstock/company/{symbol}/qfq.js")
    name = f"var {symbol}qfq="
    if not text.startswith(name):
        raise ValueError("Sina did not return this fund's qfq factors")
    payload, _ = json.JSONDecoder().raw_decode(text[len(name):].lstrip())
    entries = payload.get("data")
    if not isinstance(entries, list) or not entries or payload.get("total") != len(entries):
        raise ValueError("missing Sina fund qfq factors")
    stages = {}
    for row in entries:
        d = date.fromisoformat(row["d"]).isoformat()
        if d in stages:
            raise ValueError("duplicate Sina factor date")
        stages[d] = tuple(Decimal(row[k]) for k in ("f", "s", "u"))
    days, factors = [], []
    regime = None
    # Walk backward from today's unadjusted basis. Cash-only and split-only
    # chains are supported, but mixed corporate actions need a separate check.
    for d, (factor, scale, offset) in sorted(stages.items(), reverse=True):
        if factor != 1 or not scale.is_finite() or scale <= 0 or not offset.is_finite() or offset < 0:
            break
        if not factors and (scale != 1 or offset != 0):
            break
        if scale != 1 and offset != 0:
            break
        stage_regime = "split" if scale != 1 else "cash" if offset != 0 else None
        if regime and stage_regime and stage_regime != regime:
            break
        regime = regime or stage_regime
        if factors and offset < factors[-1][1]:
            break
        days.append(d)
        factors.append((scale, offset))
    if not factors:
        raise ValueError("Sina fund has no verified qfq window")
    return tuple(reversed(days)), tuple(reversed(factors))

def fetch_sina_fund(symbol: str, period: str, limit: int) -> list[dict]:
    days, factors = sina_fund_factors(symbol)
    scale = {"day": 240, "m30": 30}[period]
    params = urllib.parse.urlencode({"symbol": symbol, "scale": scale, "ma": "no", "datalen": min(limit, 1023)})
    text = sina_response("https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_b=/CN_MarketDataService.getKLineData?" + params)
    match = re.search(r"\bvar _b\s*=\s*\(", text)
    if not match:
        raise ValueError("Sina fund K-line response is missing")
    data, _ = json.JSONDecoder().raw_decode(text[match.end():].lstrip())
    now = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y-%m-%d %H:%M")
    bars = []
    for row in data:
        t = row["day"][:10 if period == "day" else 16]
        stage = bisect_right(days, t[:10]) - 1
        if stage < 0 or (period == "m30" and (t > now or t[11:] not in M30_CLOSES)):
            continue
        scale, offset = factors[stage]
        prices = {}
        for key in ("open", "high", "low", "close"):
            raw = Decimal(row[key])
            adjusted = raw - offset if scale == 1 else (raw / scale).quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)
            prices[key] = float(adjusted)
        bars.append(dict(date=t, **prices, volume=float(row["volume"]), amount=float(row.get("amount", 0)),
                         priceSource="sina-qfq"))
    if not bars or not all(policy.valid_bar(bar) for bar in bars):
        raise ValueError("no usable ETF prices within the verified unchanged adjustment window")
    policy.validate_series(f"{symbol}.{period}.json.gz",
                           {"bars": bars, "adjustment": {"schema": 2, "source": "sina", "mode": "qfq"}})
    return bars

def fetch_tencent_adjusted(symbol: str, period: str, limit: int) -> list[dict]:
    return fetch_tencent_adjusted_quote(symbol, period, limit)[0]


def fetch_tencent_adjusted_quote(symbol: str, period: str, limit: int) -> tuple[list[dict], list | None]:
    url = f"https://web.ifzq.gtimg.cn/appstock/app/newfqkline/get?param={symbol},{period},,,{limit},qfq"
    data = http_json(url).get("data")
    node = (data.get(symbol) or {}) if isinstance(data, dict) else {}
    rows = repair_adjustment.tencent_history_rows(node, period, adjusted=True)
    out = []
    for p in rows:
        if len(p) < 6: continue
        try:
            # 腾讯 qfq 接口在除权除息日的 K 线末尾会追加分红说明 dict（如
            # {"nd":"2023","fh_sh":"1.4","cqr":"2024-06-19",...}），amount 位
            # 可能是 dict 而非字符串——取值前先判断类型，只认纯数字字符串。
            amount = 0.0
            if len(p) > 6 and isinstance(p[6], (str, int, float)):
                try: amount = float(p[6])
                except ValueError: amount = 0.0
            out.append({"date": p[0], "open": float(p[1]), "close": float(p[2]), "high": float(p[3]),
                        "low": float(p[4]), "volume": float(p[5]), "amount": amount, "priceSource": "tencent-qfq"})
        except (ValueError, IndexError):
            continue
    if not out:
        raise ValueError(f"Tencent returned no {period} qfq prices")
    return out, (node.get("qt") or {}).get(symbol)


M30_CLOSES = ("10:00", "10:30", "11:00", "11:30", "13:30", "14:00", "14:30", "15:00")


def trusted_tencent_daily(basis: dict) -> bool:
    return (basis.get("source"), basis.get("mode"), basis.get("method")) == ("tencent", "qfq", "provider-qfq") and basis.get("status") != "quarantined"


def verify_tencent_m30(raw: list[dict], daily: list[dict]) -> list[dict]:
    by_day: dict[str, list[dict]] = {}
    if not daily:
        return []
    for bar in raw:
        day = bar["date"][:10]
        if day <= daily[-1]["date"]:
            by_day.setdefault(day, []).append(bar)
    if not by_day:
        return []
    latest = max(by_day)
    if tuple(bar["date"][11:] for bar in by_day[latest]) != M30_CLOSES:
        # The last day's candle can still be forming. Only use completed sessions.
        del by_day[latest]
    if not by_day:
        return []
    first, last = min(by_day), max(by_day)
    reference = [b for b in daily if first <= b["date"] <= last]
    if not reference or reference[-1]["date"] != last:
        return []
    sessions = []
    for day in reversed(reference):
        bars = by_day.get(day["date"], [])
        if tuple(bar["date"][11:] for bar in bars) != M30_CLOSES:
            break
        if not policy.valid_bar(day) or day.get("priceSource", "tencent-qfq") != "tencent-qfq" or any(
            bar["priceSource"] != "tencent-raw" or not policy.valid_bar(bar) for bar in bars
        ):
            break
        observed = repair_adjustment.day_ohlc(bars)
        # The feeds can exclude auction trades from intraday extremes. Verify
        # both session anchors and the daily price bounds without rescaling.
        tol = .0011
        if not (
            abs(observed["open"] - day["open"]) <= tol
            and abs(observed["close"] - day["close"]) <= tol
            and observed["low"] >= day["low"] - tol
            and observed["high"] <= day["high"] + tol
            and (abs(day["open"] - day["close"]) > tol or repair_adjustment.matches(observed, day, tol))
        ):
            break
        sessions.append(bars)
    return [{**bar, "priceSource": "tencent-qfq"} for bars in reversed(sessions) for bar in bars]



def minute_quote_time(quote) -> tuple[str, str]:
    stamp = quote[30] if isinstance(quote, list) and len(quote) > 34 else ""
    if not isinstance(stamp, str) or not re.fullmatch(r"\d{14}", stamp):
        return "", ""
    return f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}", f"{stamp[8:10]}:{stamp[10:12]}"


def verify_tencent_intraday_m30(raw: list[dict], daily: list[dict], closed: list[dict],
                                minute_quote, daily_quote) -> list[dict]:
    """Use closed slots present as of both samples; verify qfq against its own raw quote."""
    day, minute_time = minute_quote_time(minute_quote)
    daily_day, daily_time = minute_quote_time(daily_quote)
    as_of = min(minute_time, daily_time)
    if not day or day != daily_day or not ("10:00" <= as_of < "15:00") or len(daily) < 2 or not closed:
        return []
    reference = daily[-1]
    if reference["date"] != day or closed[-1]["date"] != daily[-2]["date"] + " 15:00":
        return []
    if reference.get("priceSource") != "tencent-qfq" or not policy.valid_bar(reference):
        return []
    try:
        raw_quote = {k: float(daily_quote[i]) for k, i in (("open", 5), ("close", 3), ("high", 33), ("low", 34))}
    except (TypeError, ValueError):
        return []
    tol = .0011
    if not policy.valid_bar(raw_quote) or not repair_adjustment.matches(raw_quote, reference, tol):
        return []
    bars = [bar for bar in raw if bar["date"][:10] == day and bar["date"][11:] <= as_of]
    if not bars or tuple(bar["date"][11:] for bar in bars) != tuple(t for t in M30_CLOSES if t <= as_of):
        return []
    if abs(bars[0]["open"] - reference["open"]) > tol or any(
        bar.get("priceSource") != "tencent-raw" or not policy.valid_bar(bar)
        or bar["low"] < reference["low"] - tol or bar["high"] > reference["high"] + tol
        for bar in bars
    ):
        return []
    return [{**bar, "priceSource": "tencent-qfq"} for bar in bars]

def save_cache(symbol: str, period: str, bars: list[dict], **extra) -> bool:
    CACHE.mkdir(parents=True, exist_ok=True)
    payload = {"symbol": symbol, "tf": period, "bars": bars, "updatedAt": int(time.time() * 1000)}
    sources = {b.get("priceSource") for b in bars}
    if len(sources) == 1 and None not in sources:
        source = next(iter(sources))
        payload["adjustment"] = {"schema": 2, "source": source.rsplit("-", 1)[0], "mode": "qfq" if source.endswith("-qfq") else "raw", "method": "full-history" if period == "day" else "verified-source"}
        if not source.endswith("-qfq"):
            payload["adjustment"]["status"]="quarantined"
    elif period in ("week", "month") and bars:
        day_meta = load_cache_meta(symbol, "day").get("adjustment")
        if day_meta:
            payload["adjustment"] = day_meta
    if sources == {"sina-qfq"} and policy.asset_class(symbol) == "fund":
        payload["adjustment"]["method"] = "sina-fund-factors"
    if sources == {"tencent-qfq"}:
        if period == "day":
            payload["adjustment"]["method"] = "provider-qfq"
        elif period == "m30":
            payload["adjustment"]["method"] = "daily-validated-minute-sessions"

    previous = load_cache_meta(symbol,period)
    quarantine = QUARANTINED_HISTORY.pop((symbol,period), None)
    archived = quarantine or previous.get("quarantinedHistory")
    if archived:
        payload["quarantinedHistory"] = archived
        if "adjustment" in payload:payload["adjustment"]["historyStatus"]="full" if extra.get("backfilled") else "partial"
    kind = policy.asset_class(symbol)
    if kind == 'index' and period in ('week','month') and payload['bars'] and not payload['bars'][0].get('priceSource'):
        day_basis = load_cache_meta(symbol,'day').get('adjustment',{})
        payload['bars'] = [{**b,'priceSource':day_basis.get('source','unknown')+'-raw'} for b in payload['bars']]
    exchange = next((x.get('exchange') for x in load_futures_universe() if x.get('symbol') == symbol), None) if symbol.startswith('nf_') else None
    payload['instrument'] = policy.instrument_for(symbol, exchange)
    if symbol.startswith('nf_'):
        payload['adjustment'] = dict(schema=3,source='sina',mode='raw')
        payload['volumeUnit'] = 'lots'
        payload['timestampBasis'] = 'provider-calendar' if period.startswith('m') and period != 'month' else 'provider-trading-date'
        payload['bars'] = [{**b,'priceSource':'sina-raw'} for b in payload['bars']]
    elif kind == 'index':
        sources = {b.get('priceSource') for b in payload['bars']}
        if len(sources) != 1 or None in sources or not next(iter(sources)).endswith('-raw'):
            raise ValueError('index requires one raw source')
        payload['adjustment'] = dict(schema=3,source=next(iter(sources))[:-4],mode='raw')
        if payload['adjustment']['source'] == 'tdx': payload['volumeUnit'] = 'lots'
    else:
        if payload.get('adjustment'): payload['adjustment']['schema'] = 3
    payload.update(extra)
    if payload.get('adjustment',{}).get('source'):
        source = payload['adjustment']['source'] + '-' + payload['adjustment']['mode']
        payload['bars'] = [{**b,'priceSource':b.get('priceSource',source)} for b in payload['bars']]
    policy.validate_series(f'{symbol}.{period}.json.gz',payload)
    target = CACHE / f"{symbol}.{period}.json.gz"
    temp = target.with_suffix(".tmp")
    temp.write_bytes(gzip.compress(json.dumps(payload,separators=(",", ":")).encode()))
    temp.replace(target)
    return any(previous.get(key) != payload.get(key) for key in ("bars", "adjustment", "backfilled"))


def load_cache_bars(symbol: str, period: str) -> list[dict]:
    try:
        with gzip.open(CACHE / f"{symbol}.{period}.json.gz", "rt", encoding="utf-8") as fh:
            return json.load(fh).get("bars") or []
    except (OSError, ValueError):
        return []


def load_cache_meta(symbol: str, period: str) -> dict:
    try:
        with gzip.open(CACHE / f"{symbol}.{period}.json.gz", "rt", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {}



def is_non_trading_placeholder(bar: dict) -> bool:
    if bar.get("volume") != 0 or not policy.valid_bar(bar):
        return False
    amount = bar.get("amount")
    return amount == 0 or (amount is None and bar["open"] == bar["high"] == bar["low"] == bar["close"])

def merge_bars(symbol: str, period: str, fresh: list[dict]) -> list[dict]:
    """增量合并：m30 接口只回约 482 根、day/week 回最近约 640 根，直接覆盖都会
    滚动丢历史。旧文件 + 新拉取按 date 去重（新值优先），按时间排序后整体保留。"""
    if not fresh: return load_cache_bars(symbol, period)
    old = load_cache_bars(symbol, period)
    if old and fresh[-1]["date"] < old[-1]["date"]:
        raise ValueError("incoming history ends before the current cache")
    if old and load_cache_meta(symbol,period).get('adjustment',{}).get('status') == 'quarantined':
        QUARANTINED_HISTORY[(symbol,period)] = load_cache_meta(symbol,period)
        return fresh
    if old and (policy.asset_class(symbol) == 'index' or symbol.startswith('nf_')):
        previous = {b['date']: b for b in old}
        old_sources = {b.get('priceSource') for b in old}
        if old_sources != {b.get('priceSource') for b in fresh} or None in old_sources:
            raise ValueError('raw history provider changed; explicit rebuild required')
        for b in fresh:
            before = previous.get(b['date'])
            if before and b['date'] != old[-1]['date'] and not repair_adjustment.matches(before,b,.011):
                raise ValueError('raw historical OHLC changed; existing history retained')
        previous.update({b['date']:b for b in fresh})
        return [previous[d] for d in sorted(previous)]
    if period == "day":
        dates = {b["date"] for b in fresh}
        if not old or all(b["date"] in dates for b in old):return fresh
        previous = {b["date"]: b for b in old}
        source = {b.get("priceSource") for b in fresh}
        old_source = {b.get("priceSource") for b in old}
        overlaps = [b for b in fresh if b["date"] in previous and b["date"] != old[-1]["date"]]
        old_meta = load_cache_meta(symbol,period)
        if (policy.asset_class(symbol) == "fund" and source != old_source
                and fresh[-1]["date"] == old[-1]["date"]
                and repair_adjustment.matches(old[-1], fresh[-1], .00051)):
            raise ValueError("same fund date and prices; keep the longer daily history")
        can_merge = source != {"tencent-qfq"} or trusted_tencent_daily(old_meta.get("adjustment", {}))
        if can_merge and source == old_source and None not in source and len(source)==1 and overlaps and all(repair_adjustment.matches(previous[b["date"]], b, .0011) for b in overlaps):
            previous.update({b["date"]: b for b in fresh})
            return [previous[k] for k in sorted(previous)]
        # Keep the original history recoverable, but publish fresh verified screening data now.
        QUARANTINED_HISTORY[(symbol,period)] = old_meta
        print(f"{symbol}: fresh daily window published; older basis queued for full repair",flush=True)
        return fresh
    if not old:return fresh
    fresh_dates = {b["date"] for b in fresh}
    old_source = {b.get("priceSource") for b in old}
    new_source = {b.get("priceSource") for b in fresh}
    if old_source != new_source or None in old_source or len(old_source) != 1:
        if (period == "m30" and policy.asset_class(symbol) == "fund"
                and new_source in ({"sina-qfq"}, {"tencent-qfq"}, {"eastmoney-qfq"})
                and fresh[-1]["date"] > old[-1]["date"]
                and all(bar["date"] in fresh_dates or is_non_trading_placeholder(bar) for bar in old)):
            QUARANTINED_HISTORY[(symbol, period)] = load_cache_meta(symbol, period)
            return fresh
        raise ValueError("分钟历史来源或复权口径未验证，保留隔离文件，禁止混合拼接")
    if all(b["date"] in fresh_dates for b in old):return fresh
    by_date = {b["date"]: b for b in old}
    if not fresh_dates.intersection(by_date):
        raise ValueError("分钟历史没有重叠日期，无法验证复权基准")
    for b in fresh:
        previous = by_date.get(b["date"])
        if previous and b["date"] != old[-1]["date"] and not repair_adjustment.matches(previous, b, .0011):
            raise ValueError("分钟历史复权基准改变，必须重新验证历史")
        by_date[b["date"]] = b
    return [by_date[k] for k in sorted(by_date)]


# 兼容旧名
merge_m30_bars = lambda symbol, fresh: merge_bars(symbol, "m30", fresh)


def is_etf_symbol(symbol: str) -> bool:
    """ETF/LOF 识别：沪 5 开头（51x/56x/58x/50x）、深 15 开头。
    这些品种走纯腾讯 qfq 路径（全序列折算），不进官网包底座（原始价口径）。"""
    code = symbol[2:]
    return symbol.startswith("sh") and code[:1] == "5" or symbol.startswith("sz") and code[:2] == "15"


def dayback(symbol: str) -> tuple[list[dict], bool]:
    """全历史回填：从快照已有最早日线的前一天起，用 end+count 向历史翻页，
    直到服务器返回尽头（页不足或空）。返回 (合并后全部日线, 是否触底)。"""
    return (repair_adjustment.raw_daily(symbol) if policy.asset_class(symbol) == 'index' else repair_adjustment.full_daily(symbol)), True


def derive_week_bars(day_bars: list[dict]) -> list[dict]:
    """由日线聚合周线（同东财/腾讯口径：周内最后交易日为日期、首日开、末日收、极值高低、量额求和）。"""
    grouped: dict[tuple[int, int], list[dict]] = {}
    for b in day_bars:
        y, m, d = b["date"].split("-")
        iso = date(int(y), int(m), int(d)).isocalendar()
        grouped.setdefault((iso[0], iso[1]), []).append(b)
    out: list[dict] = []
    for key in sorted(grouped):
        days = grouped[key]
        out.append({
            "date": days[-1]["date"],
            "open": days[0]["open"],
            "close": days[-1]["close"],
            "high": max(x["high"] for x in days),
            "low": min(x["low"] for x in days),
            "volume": sum(x["volume"] for x in days),
            "amount": sum(x.get("amount", 0.0) for x in days),
            **{k:days[-1][k] for k in ("settlement","openInterest") if k in days[-1]},
        })
    return out


def derive_month_bars(day_bars: list[dict]) -> list[dict]:
    """由日线聚合月线（口径同周线：月末交易日为日期、首日开、末日收、极值高低、量额求和）。"""
    grouped: dict[str, list[dict]] = {}
    for b in day_bars:
        grouped.setdefault(b["date"][:7], []).append(b)
    out: list[dict] = []
    for key in sorted(grouped):
        days = grouped[key]
        out.append({
            "date": days[-1]["date"],
            "open": days[0]["open"],
            "close": days[-1]["close"],
            "high": max(x["high"] for x in days),
            "low": min(x["low"] for x in days),
            "volume": sum(x["volume"] for x in days),
            "amount": sum(x.get("amount", 0.0) for x in days),
            **{k:days[-1][k] for k in ("settlement","openInterest") if k in days[-1]},
        })
    return out



MARKET_TZ = ZoneInfo("Asia/Shanghai")
DAILY_SETTLED_AFTER = "15:12"


def latest_weekday_close(now: datetime) -> date:
    local = now.astimezone(MARKET_TZ)
    result = local.date()
    if local.strftime("%H:%M") < DAILY_SETTLED_AFTER:
        result -= timedelta(days=1)
    while result.weekday() >= 5:
        result -= timedelta(days=1)
    return result


def closed_day_for_series(data: dict, today: str) -> str:
    bars = data.get("bars") or []
    if not bars:
        return ""
    latest = bars[-1]["date"]
    fetched = data.get("collectedAt", data.get("updatedAt", 0))
    if latest <= today and fetched:
        captured = datetime.fromtimestamp(fetched / 1000, MARKET_TZ).strftime("%Y-%m-%d %H:%M")
        if captured >= f"{latest} {DAILY_SETTLED_AFTER}":
            return latest
    # The last bar can be an intraday sample even several days later.
    return next((bar["date"] for bar in reversed(bars) if bar["date"] < min(today, latest)), "")

def closed_daily_coverage(sessions: dict[str, str], universe: set[str]) -> dict:
    market_day = max(sessions.values(), default="")
    eligible = universe | sessions.keys()
    done = {name for name, day in sessions.items() if day and day == market_day}
    return {"tradeDate": market_day, "ready": len(done), "expected": len(eligible)}

def pack_snapshot(out: Path) -> str:
    names = sorted(p.name for p in CACHE.iterdir() if p.name.endswith(".json.gz") or p.name in ("_universe.json", "_futures_universe.json"))
    if not names: raise RuntimeError("no cache files produced")
    # 期货清单必须随期货K线一并发布，否则消费端无法显示品种中文名。
    futures_files = [n for n in names if re.fullmatch(r"nf_[A-Z]{1,3}0\.(?:day|week|month|m30)\.json\.gz", n)]
    if futures_files:
        manifest = CACHE / "_futures_universe.json"
        if "_futures_universe.json" not in names or not manifest.is_file():
            raise RuntimeError("期货K线存在但 _futures_universe.json 缺失，拒绝发布不完整快照")
        try:
            universe = json.loads(manifest.read_text(encoding="utf-8"))
            symbols = {str(x.get("symbol", "")) for x in universe if isinstance(x, dict)}
        except (OSError, ValueError, TypeError) as exc:
            raise RuntimeError(f"期货清单无法解析：{exc}") from exc
        file_symbols = {n.split(".", 1)[0] for n in futures_files}
        unknown = file_symbols - symbols
        missing = symbols - file_symbols
        if unknown or missing:
            raise RuntimeError(f"期货清单与K线文件不一致：清单外={sorted(unknown)[:5]}，无K线={sorted(missing)[:5]}")
    def checked_entries():
        for n in names:
            if policy.SERIES_NAME.fullmatch(n):
                data = json.loads(gzip.decompress((CACHE/n).read_bytes()))
                policy.validate_series(n,data)
                yield n,data
    coverage = policy.coverage_report(checked_entries())
    if coverage['missingRequiredIndexes']:
        (ROOT/'snapshot-quality.json').write_text(json.dumps(coverage,ensure_ascii=False,indent=2))
        raise RuntimeError('required index history missing; prior release retained: '+','.join(coverage['missingRequiredIndexes']))
    files = [{"name": n, "size": (CACHE / n).stat().st_size} for n in names]
    generated = datetime.now(MARKET_TZ).strftime("%Y-%m-%d")
    daily, quarantined, partial = [], [], []
    closed_sessions = {}
    for n in names:
        if re.match(r"^(sh|sz|bj)\d{6}\.", n):
            d = json.loads(gzip.decompress((CACHE / n).read_bytes()))
            basis = d.get("adjustment", {})
            if basis.get("status") == "quarantined":
                quarantined.append(n)
                continue
            if n.endswith(".day.json.gz") and d.get("bars") and basis.get("mode") == "qfq":
                daily.append((n, d["bars"][-1]["date"]))
                closed_sessions[n.split(".")[0]] = closed_day_for_series(d, generated)
                archive = d.get("quarantinedHistory") or {}
                active_dates = {bar["date"] for bar in d["bars"]}
                if any(bar["date"] not in active_dates for bar in archive.get("bars", [])):
                    partial.append(n)
    market_date = max((d for _, d in daily), default="")
    universe = {s for s in universe_from_file() if policy.asset_class(s) in ("equity", "fund")}
    quality = {"marketDate": market_date, "dailyFiles": len(daily),
               "dailyOnLatestAvailableDate": sum(d == market_date for _, d in daily),
               "staleDailyFiles": [n for n, d in daily if d < market_date],
               "closedDaily": closed_daily_coverage(closed_sessions, universe),
               "quarantinedFiles": quarantined, "partialDailyHistoryFiles": partial}
    quality["coverage"] = coverage
    (ROOT/"snapshot-quality.json").write_text(json.dumps(quality,ensure_ascii=False,indent=2))
    header = json.dumps({"date": generated, "files": files, "quality":quality}, separators=(",", ":")).encode()
    with out.open("wb") as f:
        f.write(SNAPSHOT_MAGIC + struct.pack("<I", len(header)) + header)
        for item in files: f.write((CACHE / item["name"]).read_bytes())
    return hashlib.sha256(out.read_bytes()).hexdigest()


def read_snapshot_header(stream):
    prefix = stream.read(len(SNAPSHOT_MAGIC) + 4)
    if len(prefix) != len(SNAPSHOT_MAGIC) + 4 or not prefix.startswith(SNAPSHOT_MAGIC):
        raise RuntimeError("invalid snapshot magic")
    header_len = struct.unpack_from("<I", prefix, len(SNAPSHOT_MAGIC))[0]
    if not 0 < header_len <= MAX_HEADER_BYTES:
        raise RuntimeError("invalid snapshot header length")
    encoded = stream.read(header_len)
    if len(encoded) != header_len:
        raise RuntimeError("truncated snapshot header")
    header = json.loads(encoded)
    if not isinstance(header, dict) or not isinstance(header.get("files"), list):
        raise RuntimeError("invalid snapshot file list")
    return header


def unpack_snapshot(raw: bytes) -> int:
    """Validate the complete snapshot and preserve verified Actions recovery data."""
    from io import BytesIO
    stream = BytesIO(raw)
    header = read_snapshot_header(stream)
    pos = stream.tell()
    entries = {}
    for item in header["files"]:
        if not isinstance(item, dict):
            raise RuntimeError("invalid snapshot file entry")
        name, size = item.get("name"), item.get("size")
        if not isinstance(name, str) or not (SAFE_SNAPSHOT_NAME.fullmatch(name) or policy.SERIES_NAME.fullmatch(name)):
            raise RuntimeError(f"invalid snapshot filename: {name!r}")
        if name in entries:
            raise RuntimeError(f"duplicate snapshot file: {name}")
        if type(size) is not int or size <= 0 or pos + size > len(raw):
            raise RuntimeError(f"invalid snapshot file size: {name}")
        incoming = memoryview(raw)[pos:pos + size]
        if policy.SERIES_NAME.fullmatch(name):
            payload = json.loads(gzip.decompress(incoming))
            if not isinstance(payload, dict) or not payload.get("bars"):
                raise RuntimeError(f"empty snapshot series: {name}")
            if payload.get("adjustment", {}).get("schema") in (2, 3):
                policy.validate_series(name, payload)
        elif not isinstance(json.loads(incoming.tobytes()), list):
            raise RuntimeError(f"invalid universe manifest: {name}")
        entries[name] = (pos, size)
        pos += size
    if pos != len(raw):
        raise RuntimeError("snapshot has trailing bytes")

    CACHE.mkdir(parents=True, exist_ok=True)
    for name, (pos, size) in entries.items():
        incoming = memoryview(raw)[pos:pos + size]
        if policy.SERIES_NAME.fullmatch(name):
            symbol, period, *_ = name.split(".")
            existing = load_cache_meta(symbol, period)
            if existing:
                new = json.loads(gzip.decompress(incoming))
                basis = existing.get("adjustment", {})
                incoming_basis = new.get("adjustment", {})
                try:
                    policy.validate_series(name, existing)
                    previous_bars = existing["bars"]
                    old_verified = bool(previous_bars) and basis.get("status") != "quarantined"
                    new_unverified = incoming_basis.get("status") == "quarantined" or incoming_basis.get("schema") not in (2, 3)
                    previous_end, incoming_end = previous_bars[-1]["date"], new["bars"][-1]["date"]
                    newer_series = period in ("day", "m30") and previous_end > incoming_end
                    if old_verified and (new_unverified or newer_series):
                        continue
                    if old_verified:
                        if period == "day" and previous_end == incoming_end and policy.asset_class(symbol) in ("equity", "fund"):
                            old_settled = closed_day_for_series(existing, previous_end) == previous_end
                            new_settled = closed_day_for_series(new, incoming_end) == incoming_end
                            if old_settled and not new_settled:
                                continue
                            if new_settled and not old_settled:
                                old_verified = False  # Ignore write order when the Release has the confirmed close.
                        if (old_verified and previous_end >= incoming_end
                                and existing.get("updatedAt", 0) >= new.get("updatedAt", 0)):
                            continue
                except (ValueError, KeyError, TypeError):
                    pass
        target = CACHE / name
        temp = target.with_suffix(".restore.tmp")
        temp.write_bytes(incoming)
        temp.replace(target)
    return len(entries)


def gh(method: str, url: str, token: str, body: bytes | None = None, content_type: str = "application/json", retries: int = 5):
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json", "User-Agent": UA}
    if body is not None: headers["Content-Type"] = content_type
    last_body = b""
    for attempt in range(retries):
        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=90) as res: return res.status, res.read()
        except urllib.error.HTTPError as e:
            last_body = e.read()
            if e.code not in (408, 425, 429, 500, 502, 503, 504): return e.code, last_body
        except (TimeoutError, urllib.error.URLError) as e:
            last_body = str(e).encode()
        if attempt + 1 < retries:
            time.sleep(min(30, 2 ** attempt) + (attempt * 0.17))
    return 599, last_body


def restore_latest_snapshot(repo: str, token: str) -> int:
    """Restore the newest release asset before a clean Actions run."""
    base = f"https://api.github.com/repos/{repo}"
    status, raw = gh("GET", f"{base}/releases/tags/kline-snapshot", token)
    if status == 404: return 0
    if status != 200: raise RuntimeError(f"read release for restore failed: HTTP {status} {raw[:300]!r}")
    release = json.loads(raw)
    assets = [a for a in release.get("assets", []) if SNAPSHOT_ASSET.fullmatch(a.get("name", ""))]
    if not assets: return 0
    asset = max(assets, key=lambda a: a["name"])
    req = urllib.request.Request(asset["url"], headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/octet-stream",
        "User-Agent": UA,
    })
    try:
        with urllib.request.urlopen(req, timeout=180) as response:
            count = unpack_snapshot(response.read())
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as exc:
        raise RuntimeError(f"download snapshot failed: {exc}") from exc
    print(f"restored {asset.get('name')} ({count} files)", flush=True)
    return count


def close_quality_problems(quality: dict, required_trade_date: date | None = None,
                           min_coverage: float = MIN_CLOSED_COVERAGE,
                           require_index_fresh: bool = True) -> list[str]:
    """Explain why a snapshot is not a fresh, sufficiently covered close."""
    problems = []
    closed = quality.get("closedDaily") or {}
    trade_date = closed.get("tradeDate")
    if not trade_date:
        return ["snapshot has no verified closed daily trade date"]
    target = required_trade_date or date.fromisoformat(trade_date)
    if trade_date < target.isoformat():
        problems.append(f"latest verified close is {trade_date}; expected {target}")
    expected = int(closed.get("expected") or 0)
    ready = int(closed.get("ready") or 0)
    if expected <= 0:
        problems.append("closed daily coverage has no expected universe")
    elif ready / expected < min_coverage:
        problems.append(
            f"closed daily coverage {ready}/{expected} ({ready / expected:.1%}) "
            f"below {min_coverage:.1%}"
        )
    index_series = (((quality.get("coverage") or {}).get("assets") or {})
                    .get("index") or {}).get("series") or []
    index_days = {item.get("name", "").split(".")[0]: item.get("last") for item in index_series
                  if item.get("name", "").endswith(".day.json.gz")}
    for symbol in policy.REQUIRED_INDEXES:
        last = index_days.get(symbol) or ""
        if not last:
            problems.append(f"required index {symbol} has no verified daily series")
        elif require_index_fresh and last < target.isoformat():
            problems.append(f"required index {symbol} daily is stale: {last} < {target}")
    return problems


def ensure_publish_ready(snapshot: Path, changed_series: int, required_trade_date: date | None,
                         require_closed: bool = False, min_coverage: float = MIN_CLOSED_COVERAGE,
                         allow_no_changes: bool = False, require_index_fresh: bool = True) -> str | None:
    if not changed_series and not allow_no_changes:
        raise RuntimeError("No validated market series improved; prior Release retained")
    if not required_trade_date and not require_closed:
        return None
    with snapshot.open("rb") as stream:
        quality = read_snapshot_header(stream).get("quality", {})
    market_date = quality.get("closedDaily", {}).get("tradeDate") if require_closed else quality.get("marketDate")
    if not market_date or (required_trade_date and date.fromisoformat(market_date) < required_trade_date):
        raise RuntimeError(f"Latest verified daily data is {market_date}; expected {required_trade_date}; prior Release retained")
    if require_closed:
        problems = close_quality_problems(quality, required_trade_date, min_coverage, require_index_fresh)
        if problems:
            raise RuntimeError("; ".join(problems) + "; prior Release retained")
    return market_date if require_closed else None


def publish(snapshot: Path, repo: str, token: str, keep: int, closed_trade_date: str | None = None) -> None:
    base = f"https://api.github.com/repos/{repo}"
    status, raw = gh("GET", f"{base}/releases/tags/kline-snapshot", token)
    if status == 200: release = json.loads(raw)
    elif status == 404:
        status, raw = gh("POST", f"{base}/releases", token, json.dumps({"tag_name": "kline-snapshot", "name": "K 线快照", "prerelease": True}).encode())
        if status != 201: raise RuntimeError(f"create release failed: HTTP {status} {raw[:300]!r}")
        release = json.loads(raw)
    else: raise RuntimeError(f"read release failed: HTTP {status} {raw[:300]!r}")
    label = closed_trade_date.replace("-", "") if closed_trade_date else datetime.now(timezone.utc).strftime("%Y%m%d")
    name = f"kline-snapshot-{label}.ksnap"
    previous = next((a for a in release.get("assets", []) if a.get("name") == name), None)
    staging_name = f"{name}.upload-{time.time_ns()}"
    upload = f"https://uploads.github.com/repos/{repo}/releases/{release['id']}/assets?name={urllib.parse.quote(staging_name)}"
    status, raw = gh("POST", upload, token, snapshot.read_bytes(), "application/octet-stream")
    if status != 201: raise RuntimeError(f"upload failed; previous snapshot retained: HTTP {status}")
    staged = json.loads(raw)
    if staged.get("size") != snapshot.stat().st_size:
        raise RuntimeError("uploaded snapshot size mismatch; previous snapshot retained")
    if previous:
        backup_name = f"{name}.previous-{time.time_ns()}"
        status, raw = gh("PATCH", f"{base}/releases/assets/{previous['id']}", token, json.dumps({"name": backup_name}).encode())
        if status != 200: raise RuntimeError("cannot stage previous snapshot; original retained")
    status, raw = gh("PATCH", f"{base}/releases/assets/{staged['id']}", token, json.dumps({"name": name}).encode())
    if status != 200:
        if previous:
            rollback, _ = gh("PATCH", f"{base}/releases/assets/{previous['id']}", token, json.dumps({"name": name}).encode())
            if rollback != 200:
                raise RuntimeError(f"promotion and rollback failed; original asset {previous['id']} retained as {backup_name}")
        raise RuntimeError("snapshot promotion failed; previous snapshot restored")
    if previous: gh("DELETE", f"{base}/releases/assets/{previous['id']}", token)
    status, raw = gh("GET", f"{base}/releases/tags/kline-snapshot", token)
    if status == 200:
        assets = sorted((a for a in json.loads(raw).get("assets", []) if re.fullmatch(r"kline-snapshot-\d{8}\.ksnap", a.get("name", ""))), key=lambda a: a["name"], reverse=True)
        for old in assets[max(1, keep):]: gh("DELETE", f"{base}/releases/assets/{old['id']}", token)



def ingest_tdx_daily(cache_dir: str):
    """Restore raw index histories only. Stock qfq still requires a complete verified factor chain."""
    directory = Path(cache_dir)
    imported = []
    changed = 0
    for market in ('sh','sz','bj'):
        wanted = {s for s in policy.REQUIRED_INDEXES if s.startswith(market)}
        try:
            path = directory/f'{market}lday.zip'
            histories = tdxlday.parse_lday_zip(path,market,symbols=wanted) if path.exists() else tdxlday.fetch_index_histories(market,wanted)
        except Exception as exc:
            print(f'TDX {market} index baseline unavailable: {exc}; keep previous verified history',flush=True)
            continue
        for symbol in sorted(wanted):
            try:
                raw_bars = histories.get(symbol,[])
                bars = [{**b,'priceSource':'tdx-raw'} for b in raw_bars if policy.valid_bar(b)]
                dropped = len(raw_bars) - len(bars)
                if dropped:
                    print(f'TDX index {symbol}: dropped {dropped} invalid historical rows',flush=True)
                if not bars: continue
                candidate = dict(symbol=symbol,tf='day',bars=bars,instrument=policy.instrument_for(symbol),adjustment=dict(schema=3,source='tdx',mode='raw'))
                policy.validate_series(symbol+'.day.json.gz',candidate)
                existing = load_cache_meta(symbol,'day')
                if existing.get('bars') and bars[-1]['date'] < existing['bars'][-1]['date']:
                    raise ValueError('TDX package is older than active history; refuse rollback')
                # Explicit authoritative rebuild: keep replaced history recoverable.
                if existing and existing.get('bars') != bars: QUARANTINED_HISTORY[(symbol,'day')] = existing
                changed += int(existing.get('bars') != bars)
                save_cache(symbol,'day',bars,backfilled=True)
                save_cache(symbol,'week',derive_week_bars(bars))
                save_cache(symbol,'month',derive_month_bars(bars))
                imported.append(symbol)
            except Exception as exc:
                print(f'TDX index {symbol} unavailable: {exc}; keep previous verified history',flush=True)
    print(f"TDX index baseline: {len(imported)} series imported, {changed} changed", flush=True)
    return changed


def load_futures_universe() -> list[dict]:
    """读取期货主连品种清单 [{symbol, name, exchange}]；缺失/损坏返回空。"""
    try:
        data = json.loads(FUTURES_UNIVERSE_FILE.read_text(encoding="utf-8"))
        return [x for x in data if isinstance(x, dict) and isinstance(x.get("symbol"), str)]
    except (OSError, ValueError, TypeError):
        return []


def ingest_futures(deadline: float) -> tuple[int, int, int]:
    """Refresh each futures period independently and count verified changes."""
    universe = load_futures_universe()
    if not universe:
        print("futures universe missing/empty; skip", flush=True)
        return 0, 0, 0
    (CACHE / "_futures_universe.json").write_text(
        json.dumps(universe, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    ok, failed, changed = 0, 0, 0
    periods = ("day", "m1", "m5", "m15", "m30", "m60")
    for u in universe:
        if time.monotonic() >= deadline:
            print(f"futures deadline reached; remaining {len(universe) - ok - failed} varieties next run", flush=True)
            break
        symbol = u["symbol"]
        counts = {}
        for period in periods:
            if time.monotonic() >= deadline:
                break
            try:
                bars, rejected = futures_daily.fetch_kline(symbol[3:], period)
                if not bars:
                    continue
                merged = merge_bars(symbol, period, bars)
                if period == "day":
                    dates = {bar["date"] for bar in merged}
                    changed += int(save_cache(symbol, period, merged, backfilled=all(d in dates for d in rejected)))
                    changed += int(save_cache(symbol, "week", derive_week_bars(merged)))
                    changed += int(save_cache(symbol, "month", derive_month_bars(merged)))
                else:
                    changed += int(save_cache(symbol, period, merged))
                counts[period] = len(merged)
            except (ValueError, OSError, RuntimeError) as exc:
                print(f"[futures] {symbol} {period} FAILED: {exc}", flush=True)
        if counts:
            ok += 1
            sizes = " ".join(f"{period}={counts.get(period, 0)}" for period in periods)
            print(f"[futures] {symbol} {u['name']} {sizes}", flush=True)
        else:
            failed += 1
            print(f"[futures] {symbol} {u['name']} FAILED all periods", flush=True)
        time.sleep(REQUEST_DELAY + random.random() * 0.2)
    return ok, failed, changed


def schedule_m30(universe: list[str], watched: set[str], quota: int, attempts: dict,
                 repair_only: bool = False) -> list[str]:
    """Schedule normal upkeep or prioritize only missing and isolated equities."""
    watched_jobs = [] if repair_only else [symbol for symbol in universe if symbol in watched]
    if quota <= 0:
        return watched_jobs
    repair, healthy = [], []
    for symbol in universe:
        if repair_only:
            if policy.asset_class(symbol) != "equity":
                continue
        elif symbol in watched:
            continue
        meta = load_cache_meta(symbol, "m30")
        basis = meta.get("adjustment", {})
        verified = bool(meta.get("bars")) and basis.get("status") != "quarantined" and basis.get("mode") in ("raw", "qfq")
        target = healthy if verified else repair
        target.append((attempts.get(symbol, 0), meta.get("updatedAt", 0), symbol))
    repair.sort()
    if repair_only:
        return [r[2] for r in repair[:quota]]
    healthy.sort()
    repair_quota = min(len(repair), quota - min(len(healthy), max(1, quota // 4)))
    return watched_jobs + [r[2] for r in repair[:repair_quota] + healthy[:quota - repair_quota]]

universe_set: set[str] = set()  # ingest_tdx_daily 引用，main() 里赋值


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--all-a-shares", action="store_true", help="使用 scripts/universe.json 全量（默认）")
    ap.add_argument("--all-m30", action="store_true", help="将全体 A 股 30 分钟数据按批次拉取")
    ap.add_argument("--repair-m30-only", action="store_true", help="仅轮换修复缺失或隔离的普通股票30分钟线")
    ap.add_argument("--batch-index", type=int, default=0, help="30 分钟批次编号，从 0 开始")
    ap.add_argument("--batch-size", type=int, default=100, help="每个 30 分钟批次的股票数")
    ap.add_argument("--m30-refresh", type=int, default=200,
                    help="自愈模式下每天额外刷新的 m30 文件数（按 updatedAt 最旧优先，0 关闭）")
    ap.add_argument("--backfill-days", type=int, default=0,
                    help="历史回填模式：为 N 只最早日线仍不全的股票向上市首日翻页补齐（0 关闭）")
    ap.add_argument("--skip-daily-weekly", action="store_true", help="批量补分钟线时跳过日线/周线")
    ap.add_argument("--skip-day", action="store_true", help="跳过日线/周线刷新和 TDX 指数灌入（可与期货/分钟线组合）")
    ap.add_argument("--skip-m30", action="store_true", help="不刷新任何 30 分钟线（收盘快链路专用）")
    ap.add_argument("--skip-futures", action="store_true", help="保留快照中的期货缓存，优先发布收盘日线与分钟线")
    ap.add_argument("--fresh-only", action="store_true",
                    help="收盘快链路：日线直接用腾讯新端点拉最新窗口，不先请求东财全历史")
    ap.add_argument("--allow-no-changes", action="store_true",
                    help="备用/盘中班次没有新增数据时正常退出，不把无变化当成失败")
    ap.add_argument("--min-close-coverage", type=float, default=MIN_CLOSED_COVERAGE,
                    help="收盘发布门槛：closedDaily.ready/expected 的最低比例")
    ap.add_argument("--allow-stale-indexes", action="store_true",
                    help="收盘快链路允许指数沿用上一交易日（TDX 官网包约 17:30 后才更新，维护任务再补齐）")
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--delay", type=float, default=0.6, help="每个行情请求前的秒数间隔")
    ap.add_argument("--keep", type=int, default=7)
    ap.add_argument("--require-market-date", type=date.fromisoformat,
                    help="Require verified daily data on or after this trade date before publishing")
    ap.add_argument("--max-hours", type=float, default=5.5,
                    help="进程级死线（小时，从进程启动算起）：到点放弃剩余任务并照常发布快照")
    ap.add_argument("--tdx-cache-dir", type=str, default="",
                    help="tdx 官网日线包缓存目录（Actions cache 复用，免每班重下）")
    ap.add_argument("--tdx-index-only", action="store_true",
                    help="只从 TDX 官网包更新必备指数（收盘后 TDX 更新较晚，单独补）")
    ap.add_argument("--require-closed-market-date", action="store_true",
                    help="Validate the requested trading date against settled daily bars")
    args = ap.parse_args()
    if args.skip_daily_weekly:
        # 兼容旧调用：跳过日线的班次也不应顺带刷新期货。
        args.skip_day = True
        args.skip_futures = True
    if args.repair_m30_only:
        if args.all_m30 or args.backfill_days:
            ap.error("--repair-m30-only cannot be combined with --all-m30 or daily backfill")
        args.all_a_shares = args.skip_daily_weekly = True
        args.skip_day = args.skip_futures = True
    if args.skip_m30 and args.all_m30:
        ap.error("--skip-m30 cannot be combined with --all-m30")
    if args.tdx_index_only:
        if not args.tdx_cache_dir:
            ap.error("--tdx-index-only requires --tdx-cache-dir")
        args.skip_day = args.skip_m30 = args.skip_futures = True
        args.backfill_days = 0
    global REQUEST_DELAY, FRESH_ONLY, ALLOW_NO_CHANGES
    REQUEST_DELAY = max(0.0, args.delay)
    FRESH_ONLY = bool(args.fresh_only)
    ALLOW_NO_CHANGES = bool(args.allow_no_changes)
    if args.batch_index < 0 or args.batch_size <= 0:
        raise RuntimeError("batch-index 必须 >= 0，batch-size 必须 > 0")
    if args.fresh_only:
        probe_tencent_kline()
    token, repo = os.environ.get("GITHUB_TOKEN", ""), os.environ.get("SNAPSHOT_REPO", "")
    restored = 0
    if token and repo:
        restored = restore_latest_snapshot(repo, token)
        if args.repair_m30_only and not restored:
            raise RuntimeError("分钟线补数需要已有共享快照，跳过发布")
    watched = symbols_from_file()
    funds = {symbol for symbol in universe_from_file() if policy.asset_class(symbol) == "fund"}
    funds.update(path.name.split(".")[0] for path in CACHE.glob("*.m30.json.gz")
                 if policy.SERIES_NAME.fullmatch(path.name) and policy.asset_class(path.name.split(".")[0]) == "fund")
    watched_set = set(watched) | funds
    if args.all_a_shares or args.all_m30:
        universe = universe_from_file()
        if not universe:
            raise RuntimeError("scripts/universe.json 缺失或为空——本地运行 .verify/pull-universe.cjs 生成后提交")
        save_universe(universe)
    else:
        universe = sorted(watched_set)
    if not universe: raise RuntimeError("no symbols; add symbols to scripts/symbols.txt or use --all-a-shares")
    universe_set.clear()
    universe_set.update(universe)
    # Legacy snapshot bars have no trustworthy source/basis; quarantine until rebuilt.
    for path in CACHE.glob("*.json.gz"):
        if not re.match(r"^(sh|sz|bj)\d{6}\.", path.name):
            continue
        data = json.loads(gzip.decompress(path.read_bytes()))
        if data.get("adjustment", {}).get("schema") not in (2,3):
            data["adjustment"] = {"schema": 2, "source": "legacy", "mode": "unknown", "status": "quarantined"}
            data["updatedAt"] = 0
            path.write_bytes(gzip.compress(json.dumps(data, separators=(",", ":")).encode()))
    for path in CACHE.glob('nf_*.json.gz'):
        data = json.loads(gzip.decompress(path.read_bytes()))
        if not data.get('adjustment'):
            data['adjustment'] = dict(schema=2,source='legacy',mode='raw',status='quarantined')
            path.write_bytes(gzip.compress(json.dumps(data,separators=(',',':')).encode()))
    # 数据完整性策略：day/week/month/m30 全部增量合并（历史只增不减）。
    # week 由合并后的全历史日线聚合（口径统一、零请求）；month 由日线按自然月聚合，
    # 两者都随每次 day 刷新自动更新，无需单独请求。
    # m30 自愈补缺：快照本身就是进度——恢复后缺哪个文件补哪个，另外按 updatedAt
    # 最旧优先刷新配额。dayback 模式则为存量日线向上市首日翻页回填。
    # 快照文件即进度，无需游标/cache 跨运行透传。
    improved = 0
    if args.tdx_cache_dir:
        improved += ingest_tdx_daily(args.tdx_cache_dir)
    day_jobs: list[tuple[str, str, int]] = []
    m30_jobs: list[tuple[str, str, int]] = []
    backfill_jobs: list[str] = []
    if not args.skip_day:
        # 缺失优先：快照里没有 day 文件的排最前（死线截断时优先补齐缺口），
        # 其余按 universe 顺序每天刷新（更新最新 K 线 + 复权因子）
        day_existing = {p.name.split(".")[0] for p in CACHE.glob("*.day.json.gz")}
        day_missing = [s for s in universe if s not in day_existing]
        day_order = sorted(universe, key=lambda s: (s not in watched_set, load_cache_meta(s,"day").get("updatedAt",0)))
        day_jobs = [(s, "day", PERIODS["day"][1]) for s in day_order
                    if not (FRESH_ONLY and policy.asset_class(s) == "index")
                    if load_cache_meta(s,'day').get('adjustment',{}).get('source') != 'tdx' or policy.asset_class(s) != 'index']
        if day_missing:
            print(f"day first-pass: {len(day_missing)} missing pushed to front", flush=True)
    if args.backfill_days > 0 and restored:
        # 选股：优先回填最早日线离今天最远的股票（老股先回填）。
        # 已触底（backfilled=true）的跳过；没有 day 文件的靠日常 day 任务先建档。
        # ETF/LOF 优先级置顶：官网包底座不覆盖 ETF（原始价口径弃用），
        # 全历史必须靠 qfq 翻页回填（dayback），62 只 ETF 每只 1-2 页即可触底。
        scored: list[tuple[str, str]] = []
        for s in universe:
            meta = load_cache_meta(s, "day")
            bars = meta.get("bars") or []
            if not bars or meta.get("backfilled"):
                continue
            key = ("0", s) if is_etf_symbol(s) else ("1", bars[0]["date"] + s)
            scored.append((key, s))  # ETF key 最小 → 排最前
        scored.sort()
        backfill_jobs = [s for _, s in scored[:max(args.backfill_days, len([1 for k, _ in scored if k[0] == "0"]))]]
        etf_pending = len([1 for k, _ in scored if k[0] == "0"])
        print(f"day backfill: {len(backfill_jobs)} stocks (ETF 优先 {min(etf_pending, len(backfill_jobs))} 只), "
              f"pending total {len(scored)}", flush=True)
    attempt_path = CACHE / "_m30-refresh-attempts.json"
    try:
        minute_attempts = json.loads(attempt_path.read_text())
    except (OSError, ValueError):
        minute_attempts = {}
    if not args.skip_m30:
        if args.all_m30:
            start = args.batch_index * args.batch_size
            m30_batch = universe[start:start + args.batch_size]
            if not m30_batch:
                raise RuntimeError(f"batch-index {args.batch_index} 超出范围（共 {len(universe)} 只股票）")
            print(f"m30 batch {args.batch_index}: {start}-{start + len(m30_batch) - 1} / {len(universe)}", flush=True)
            m30_jobs = [(s, "m30", PERIODS["m30"][1]) for s in m30_batch]
        else:
            quota = args.m30_refresh if restored or args.repair_m30_only else 0
            candidates = schedule_m30(universe, watched_set, quota, minute_attempts, repair_only=args.repair_m30_only)
            m30_jobs = [(s, "m30", PERIODS["m30"][1]) for s in candidates]
            print(f"m30 scheduled {len(candidates)} symbols including watched series", flush=True)
    # Directly refresh the watched minute series, then interleave the wider pool.
    watched_minutes = [job for job in m30_jobs if job[0] in watched_set]
    background_minutes = [job for job in m30_jobs if job[0] not in watched_set]
    watched_days = [job for job in day_jobs if job[0] in watched_set]
    other_days = [job for job in day_jobs if job[0] not in watched_set]
    jobs = watched_days + watched_minutes
    for i, job in enumerate(other_days, 1):
        jobs.append(job)
        if i % 20 == 0 and i // 20 <= len(background_minutes):
            jobs.append(background_minutes[i // 20 - 1])
    jobs += background_minutes[len(other_days) // 20:] + [(s, "backfill", 0) for s in backfill_jobs]
    if not jobs:
        if args.repair_m30_only:
            print("No missing or quarantined equity m30 series scheduled; prior Release retained", flush=True)
            return 0
        if not args.tdx_index_only:
            raise RuntimeError("没有待执行任务")
    workers = max(1, min(args.workers, 4))
    # 死线守卫：从进程启动时刻起算（PROCESS_STARTED，模块加载即起表），
    # 覆盖快照恢复/tdx 下载灌底座等前置阶段的耗时。到点放弃剩余任务
    # （缺口靠快照合并 + 下轮运行自然补齐），保证走到打包发布那一步。
    # --max-hours 应显式小于 GitHub timeout-minutes 留出发布余量。
    deadline = PROCESS_STARTED + min(args.max_hours,4.0) * 3600
    repair_adjustment.DEADLINE = deadline

    def run_job(s: str, kind: str, _lim: int):
        if time.monotonic() >= deadline:raise TimeoutError('snapshot collection budget reached')
        bars, complete = dayback(s) if kind == "backfill" else (fetch(s, kind, _lim), True)
        return bars, complete, int(time.time() * 1000)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(run_job, s, k, lim): (s, k) for s, k, lim in jobs}
        failures = []
        aborted = 0
        for i, fut in enumerate(as_completed(futures), 1):
            s, k = futures[fut]
            if time.monotonic() > deadline:
                aborted = len(futures) - i + 1
                break
            if k == "m30":
                minute_attempts[s] = int(time.time())
            try:
                bars, complete, collected_at = fut.result()
            except Exception as exc:
                failures.append(f"{s} {k}: {exc}")
                print(f"[{i}/{len(futures)}] FAILED {s} {k}: {exc}", flush=True)
                continue
            if not bars:
                failures.append(f"{s} {k}: empty response")
                continue
            try:
                target = "day" if k == "backfill" else k
                bars = merge_bars(s, target, bars)
                options = {"backfilled": complete} if k == "backfill" else {}
                if target == "day":
                    options["collectedAt"] = collected_at
                    previous = load_cache_meta(s, "day")
                    archive = previous.get("quarantinedHistory") or QUARANTINED_HISTORY.get((s, "day")) or {}
                    dates = {bar["date"] for bar in bars}
                    missing_history = any(
                        bar["date"] not in dates
                        for series in (previous, archive) for bar in series.get("bars", [])
                    )
                    if k == "backfill":
                        options["backfilled"] = complete and not missing_history
                    elif missing_history or "backfilled" in previous or archive.get("backfilled"):
                        options["backfilled"] = bool(previous.get("backfilled") or archive.get("backfilled")) and not missing_history
                changed = save_cache(s, target, bars, **options)
                if target == "day":
                    week_changed = save_cache(s, "week", derive_week_bars(bars))
                    month_changed = save_cache(s, "month", derive_month_bars(bars))
                    changed = changed or week_changed or month_changed
                improved += int(changed)
            except ValueError as exc:
                failures.append(f"{s} {k}: {exc}")
                print(f"[{i}/{len(futures)}] REJECTED {s} {k}: {exc}", flush=True)
                continue
            print(f"[{i}/{len(futures)}] {s} {k} {len(bars)}", flush=True)
        if aborted:
            for f in futures:
                f.cancel()
            print(f"deadline reached; aborted {aborted}/{len(futures)} remaining requests (will catch up next run)", flush=True)
    CACHE.mkdir(parents=True, exist_ok=True)
    attempt_temp = attempt_path.with_suffix(".tmp")
    attempt_temp.write_text(json.dumps(minute_attempts, separators=(",", ":")))
    attempt_temp.replace(attempt_path)
    if failures:
        print(f"completed with {len(failures)}/{len(jobs)} failed requests", file=sys.stderr)
    if not args.skip_futures and time.monotonic() < deadline:
        fok, ffail, fchanged = ingest_futures(deadline)
        improved += fchanged
        print(f"futures ingested: {fok}, failed: {ffail}, changed series: {fchanged}", flush=True)
    if args.repair_m30_only and not improved:
        print("No equity m30 series passed repair this round; attempts saved and prior Release retained", flush=True)
        return 0
    out = ROOT / "kline-snapshot.ksnap"
    digest = pack_snapshot(out)
    print(f"snapshot={out} sha256={digest} bytes={out.stat().st_size} changed_series={improved}")
    if token and repo:
        if not improved and ALLOW_NO_CHANGES and failures:
            raise RuntimeError(
                f"No validated market series improved and {len(failures)} requests failed; prior Release retained")
        close_date = ensure_publish_ready(
            out, improved, args.require_market_date, args.require_closed_market_date or args.repair_m30_only,
            args.min_close_coverage, ALLOW_NO_CHANGES, not args.allow_stale_indexes
        )
        if improved:
            publish(out, repo, token, args.keep, close_date)
        else:
            print("No validated market series improved; prior Release retained", flush=True)
    else:
        print("GITHUB_TOKEN/SNAPSHOT_REPO not set; snapshot built locally only")
    return 0


if __name__ == "__main__":
    try: raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise
