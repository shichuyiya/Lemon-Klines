"""Read the traded-symbol roster from a TongdaXin daily settlement archive."""

from datetime import date
from io import BytesIO
import math
import re
import struct
from zipfile import ZipFile


ARCHIVE_URL = "https://www.tdx.com.cn/products/data/data/g4day/{day}.zip"
ARCHIVE_LIMIT = 16 * 1024 * 1024
PRICE_FIELDS = struct.Struct("<5d")
REFERENCE_INDEX = {"sh": "000001", "sz": "399001", "bj": "899050"}


def session_quotes(raw: bytes, trade_date: date, universe: set[str], *, include_a_shares=None, roster=None) -> dict[str, dict]:
    traded = {}
    suffix = trade_date.strftime("%y%m%d")
    with ZipFile(BytesIO(raw)) as archive:
        for market, reference_code in REFERENCE_INDEX.items():
            prefix = market + suffix
            codes = archive.read(prefix + ".cod")
            quotes = archive.read(prefix + ".md1")
            count = len(codes) // 150
            if not count or len(codes) != count * 150 or len(quotes) != count * 512:
                raise ValueError(f"TDX {market} code table and quote blocks do not match")
            seen_codes, seen_rows = set(), set()
            reference_valid = False
            for offset in range(0, len(codes), 150):
                code = codes[offset:offset + 6].decode("ascii")
                row = struct.unpack_from("<H", codes, offset + 32)[0]
                if not re.fullmatch(r"[0-9]{6}", code) or code in seen_codes or row in seen_rows or row >= count:
                    raise ValueError(f"Invalid TDX {market} code or row: {code!r}, {row}")
                seen_codes.add(code)
                seen_rows.add(row)
                symbol = market + code
                wanted = symbol in universe or (include_a_shares and include_a_shares.fullmatch(symbol))
                if not wanted and code != reference_code:
                    continue
                if wanted and roster is not None:
                    roster.add(symbol)
                quote_offset = row * 512
                previous, opening, high, low, close = PRICE_FIELDS.unpack_from(quotes, quote_offset + 4)
                volume = struct.unpack_from("<Q", quotes, quote_offset + 56)[0]
                if not all(math.isfinite(price) for price in (previous, opening, high, low, close)):
                    raise ValueError(f"Invalid TDX settlement prices for {symbol}")
                if not volume:
                    continue
                if not 0 < low <= min(opening, close) <= max(opening, close) <= high:
                    raise ValueError(f"Invalid TDX settlement OHLC for {symbol}")
                if code == reference_code:
                    reference_valid = True
                if wanted:
                    amount = struct.unpack_from("<d", quotes, quote_offset + 72)[0]
                    if not math.isfinite(amount) or amount < 0:
                        raise ValueError(f"Invalid TDX turnover for {symbol}")
                    traded[symbol] = {
                        "date": trade_date.isoformat(), "open": opening, "high": high,
                        "low": low, "close": close, "volume": volume, "amount": amount,
                        "referenceClose": previous,
                    }
            if not reference_valid:
                raise ValueError(f"Missing traded reference index in TDX {market} settlement archive")
    if not traded:
        raise ValueError("TDX settlement archive contained no traded symbols in the snapshot universe")
    return traded
