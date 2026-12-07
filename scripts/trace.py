"""Reconstructs the path of one request across all components from structured logs.

usage: python scripts/trace.py <correlationId> [--since 1h]
"""
from __future__ import annotations

import argparse
import json
import subprocess

SHOW = ("outcome", "status", "method", "path", "durationMs", "durationS", "attempt", "redelivered", "messageType", "routingKey",
        "deliveryId", "orderId", "errorCode", "error", "priceSource", "upstream", "retryInMs", "toState")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("correlation_id")
    ap.add_argument("--since", default="1h")
    args = ap.parse_args()
    out = subprocess.run(["docker", "compose", "logs", "--no-log-prefix", "--since", args.since],
                         capture_output=True, text=True, timeout=60).stdout
    events = []
    for line in out.splitlines():
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue
        if e.get("correlationId") == args.correlation_id:
            events.append(e)
    if not events:
        print(f"no log line with correlationId={args.correlation_id} in the last {args.since}")
        raise SystemExit(1)
    events.sort(key=lambda e: e.get("ts", ""))
    components = sorted({e.get("component", "?") for e in events})
    print(f"correlationId={args.correlation_id}: {len(events)} events across {len(components)} components: "
          f"{', '.join(components)}\n")
    for e in events:
        details = " ".join(f"{k}={e[k]}" for k in SHOW if k in e and e[k] not in (None, ""))
        print(f"{e.get('ts', '?')[11:23]}  {e.get('component', '?'):<24} {e.get('level', ''):<8} "
              f"{e.get('event', ''):<28} {details}")


if __name__ == "__main__":
    main()
