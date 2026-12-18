"""Rotate through published packs. The release itself is the durable gap ledger."""
from pathlib import Path
import hashlib
import json
import subprocess
import time
import traceback

import tdx_m5 as m


def select(assets, days, state, budget=25):
    """One current version per interval. Revisit the least recently checked first."""
    newest = {}
    for asset in assets:
        name = asset["name"]
        match = m.ASSET.fullmatch(name)
        if not match or match[2] < days[0] or match[2] > days[-1]:
            continue
        key = name[:20]
        if key not in newest or asset["createdAt"] > newest[key]["createdAt"]:
            newest[key] = asset
    selected = []
    # New ranges get checked promptly. A bad file or a permanent gap cannot
    # block the rest of the rotation. A missing Actions cache only resets order.
    for key in sorted(newest, key=lambda k: (state.get(k, {}).get("at", 0), -int(k[12:20]))):
        asset = newest[key]
        last = state.get(key, {})
        if last.get("complete") == asset["name"]:
            continue
        cost = sum(key[3:11] <= d <= key[12:20] for d in days)
        if not cost or cost > 12 or cost > budget:
            continue
        selected.append(asset)
        budget -= cost
        if not budget:
            break
    return selected


def download(asset):
    path = Path("previous") / asset["name"]
    path.parent.mkdir(exist_ok=True)
    subprocess.run(["gh", "release", "download", "kline-snapshot", "-p", asset["name"],
                    "-O", str(path)], check=True, timeout=180)
    if path.stat().st_size != asset["size"]:
        raise ValueError("incomplete download")
    if asset.get("digest") and "sha256:"+hashlib.sha256(path.read_bytes()).hexdigest() != asset["digest"]:
        raise ValueError("minute pack digest mismatch")
    return path


def sweep(raw, assets, state_file):
    calendar = next(rows for s,rows in m.raw_series(raw) if s == "sh000001")
    days = [row[0].replace("-", "") for row in calendar[-150:]]
    state = json.loads(state_file.read_text()) if state_file.exists() else {}
    state = {k:v for k,v in state.items() if k[12:20] >= days[0]}
    targets = select(assets, days, state)
    if not targets:
        print("No pending published intervals")
        return
    # Decode the raw archive once even if many one-day packs need repair.
    recent = {s:rows[-162:] for s,rows in m.raw_series(raw)}
    failed, quality = [], {}
    state_file.parent.mkdir(exist_ok=True)
    for asset in targets:
        name = asset["name"]
        key = name[:20]
        state[key] = {"at": time.time()}
        try:
            print("Rechecking", name, flush=True)
            prior = download(asset)
            report = m.build(raw, [], False, 4, repair=prior, recent=recent)
            quality.update(report)
            if not Path(key+".lm5").exists() and all(not r["failed"] for r in report.values()):
                state[key]["complete"] = name
        except Exception:
            traceback.print_exc()
            failed.append(name)
        finally:
            state_file.write_bytes(m.encode(state))
    Path("m5-quality.json").write_bytes(m.encode(quality))
    if failed:
        raise RuntimeError("Could not check: " + ", ".join(failed))


if __name__ == "__main__":
    sweep(Path("base.ksnap"), json.loads(Path("assets.json").read_text())["assets"],
          Path(".minute-state/checked.json"))
