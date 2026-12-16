#!/usr/bin/env python3
"""Exit 0 only when the latest Release snapshot is a fresh, covered close.

Used by scheduled backup runs to become a no-op after the first successful
close, and by operators to explain why a snapshot is not acceptable yet.
Exit code 10 means "not fresh"; unexpected API/IO failures exit non-zero too.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import kline_snapshot as snapshot


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", default=os.environ.get("SNAPSHOT_REPO") or os.environ.get("GITHUB_REPOSITORY", ""))
    parser.add_argument("--token", default=os.environ.get("GITHUB_TOKEN", ""))
    parser.add_argument("--min-coverage", type=float, default=snapshot.MIN_CLOSED_COVERAGE)
    parser.add_argument("--expected-date", type=snapshot.date.fromisoformat, default=None)
    parser.add_argument("--allow-stale-indexes", action="store_true",
                        help="忽略指数日线是否已到目标日（收盘班次指数由次级维护任务补齐）")
    args = parser.parse_args()
    if not args.repo or not args.token:
        raise RuntimeError("repo/token required (SNAPSHOT_REPO/GITHUB_REPOSITORY and GITHUB_TOKEN)")

    expected = args.expected_date or snapshot.latest_weekday_close(datetime.now(timezone.utc))
    headers = {
        "Authorization": f"Bearer {args.token}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "lemon-snapshot-status",
    }

    def get_json(url: str) -> dict:
        request = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.loads(response.read())

    release = get_json(f"https://api.github.com/repos/{args.repo}/releases/tags/kline-snapshot")
    assets = sorted(
        (asset for asset in release.get("assets", []) if snapshot.SNAPSHOT_ASSET.fullmatch(asset.get("name", ""))),
        key=lambda asset: asset["name"],
        reverse=True,
    )
    result = {"expected": expected.isoformat(), "fresh": False, "asset": None, "closedDaily": None, "problems": []}
    if not assets:
        result["problems"] = ["release has no .ksnap assets"]
    else:
        latest = assets[0]
        result["asset"] = latest["name"]
        match = re.fullmatch(r"kline-snapshot-(\d{8})\.ksnap", latest["name"])
        if match:
            result["assetDate"] = datetime.strptime(match.group(1), "%Y%m%d").date().isoformat()
        request = urllib.request.Request(latest["url"], headers={
            **headers,
            "Accept": "application/octet-stream",
            "Range": f"bytes=0-{snapshot.MAX_HEADER_BYTES + 10}",
        })
        with urllib.request.urlopen(request, timeout=60) as response:
            quality = snapshot.read_snapshot_header(response).get("quality", {})
        result["closedDaily"] = quality.get("closedDaily")
        result["problems"] = snapshot.close_quality_problems(
            quality, expected, args.min_coverage, not args.allow_stale_indexes
        )
        result["fresh"] = not result["problems"]

    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    return 0 if result["fresh"] else 10


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"snapshot status error: {exc}", file=sys.stderr)
        raise SystemExit(2)
