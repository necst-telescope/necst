#!/usr/bin/env python3
"""Viewer の API を見張り、期待どおりかを判定する（標準ライブラリだけで動く）。"""
import argparse
import json
import sys
import time
import urllib.request

p = argparse.ArgumentParser()
p.add_argument("--url", default="http://127.0.0.1:8094")
p.add_argument("--session", help="調べる記録の名前（省略時は表示中のもの）")
p.add_argument("--type", help="期待する観測の種類（OTF など）")
p.add_argument("--flag", help="期待する終わり方（done / abort）")
p.add_argument("--sync", help="期待する同期状態（live / stale / disconnected など）")
p.add_argument("--interval", type=float, help="期待するスペクトルの更新間隔 [秒]")
p.add_argument("--timeout", type=float, default=120.0)
a = p.parse_args()


def get(path):
    q = f"?session={a.session}" if a.session else ""
    with urllib.request.urlopen(a.url + path + q, timeout=5) as r:
        return json.load(r)


ends, last, results = [], {}, {}
limit = time.time() + a.timeout
while time.time() < limit:
    try:
        s = get("/api/state")
        for x in get("/api/spectra").get("products", [])[:1]:
            end = x["meta"].get("current_unit_stop_unix")
            if end and (not ends or end != ends[-1]):
                ends.append(end)
    except (OSError, ValueError) as exc:
        last = {"error": str(exc)}
        time.sleep(1.0)
        continue
    prod = s.get("producer_status") or {}
    flags = s.get("flags") or {}
    last = {
        "session": s.get("session_id"),
        "type": prod.get("observation_type"),
        "flags": flags,
        "sync": s["data_source"].get("sync_state"),
        "records": prod.get("records_processed"),
        "backlog": prod.get("backlog_records"),
        "error": prod.get("last_error"),
    }
    gaps = [round(b - c, 1) for c, b in zip(ends, ends[1:])]
    results = {}
    if a.session:
        results["session"] = last["session"] == a.session
    if a.type:
        results["type"] = last["type"] == a.type
    if a.flag:
        results["flag"] = a.flag in flags
    if a.sync:
        results["sync"] = last["sync"] == a.sync
    if a.interval:
        results["interval"] = any(abs(g - a.interval) <= 1.0 for g in gaps)
    if results and all(results.values()):
        break
    time.sleep(0.5)

print(json.dumps({"last": last, "ends": ends, "results": results}, ensure_ascii=False))
ok = bool(results) and all(results.values())
print("PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
