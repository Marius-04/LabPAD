"""Closed-loop load generator: N concurrent virtual users for D seconds against the public API.
Mix: 80% POST /v1/orders (1 random SKU out of 5000, so the catalog cache is often cold), 20% GET /v1/orders/{id}.

Reports p50/p95/p99/max latency per operation, throughput, status codes and price source (cache/origin/stale).

usage: python scripts/loadtest.py --label baseline --duration 20 --concurrency 40 [--out report.json]
"""
from __future__ import annotations

import argparse
import asyncio
import json
import random
import statistics
import time
import uuid
from collections import Counter, defaultdict

import httpx


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    values = sorted(values)
    k = max(0, min(len(values) - 1, int(round(p / 100 * len(values) + 0.5)) - 1))
    return values[k]


async def run(base_url: str, duration: float, concurrency: int, label: str) -> dict:
    latencies: dict[str, list[float]] = defaultdict(list)
    statuses: dict[str, Counter] = defaultdict(Counter)
    sources: Counter = Counter()
    created: list[str] = []
    stop_at = time.monotonic() + duration
    limits = httpx.Limits(max_connections=concurrency * 2, max_keepalive_connections=concurrency)

    async with httpx.AsyncClient(base_url=base_url, timeout=30, limits=limits) as client:
        async def user(uid: int):
            rng = random.Random(uid)
            while time.monotonic() < stop_at:
                if created and rng.random() < 0.2:
                    op, started = "GET /v1/orders/{id}", time.perf_counter()
                    try:
                        r = await client.get(f"/v1/orders/{rng.choice(created)}",
                                             headers={"X-Correlation-ID": f"load-{label}-{uuid.uuid4().hex[:8]}"})
                        code = str(r.status_code)
                    except httpx.HTTPError as exc:
                        code = type(exc).__name__
                else:
                    op, started = "POST /v1/orders", time.perf_counter()
                    sku = f"SKU-{rng.randint(1, 5000):05d}"
                    try:
                        r = await client.post("/v1/orders", json={"customerId": f"load-{uid}",
                                                                  "items": [{"sku": sku, "quantity": 1}]},
                                              headers={"Idempotency-Key": f"load-{uuid.uuid4()}",
                                                       "X-Correlation-ID": f"load-{label}-{uuid.uuid4().hex[:8]}"})
                        code = str(r.status_code)
                        if r.status_code == 201:
                            created.append(r.json()["orderId"])
                            sources[r.headers.get("X-Price-Source", "?")] += 1
                    except httpx.HTTPError as exc:
                        code = type(exc).__name__
                latencies[op].append((time.perf_counter() - started) * 1000)
                statuses[op][code] += 1

        t0 = time.monotonic()
        await asyncio.gather(*(user(i) for i in range(concurrency)))
        elapsed = time.monotonic() - t0

    report = {"label": label, "durationS": round(elapsed, 1), "concurrency": concurrency, "operations": {}}
    for op, values in latencies.items():
        ok = statuses[op].get("200", 0) + statuses[op].get("201", 0)
        report["operations"][op] = {
            "requests": len(values), "rps": round(len(values) / elapsed, 1),
            "successRate": round(ok / len(values), 3),
            "p50": round(pct(values, 50), 1), "p95": round(pct(values, 95), 1), "p99": round(pct(values, 99), 1),
            "max": round(max(values), 1), "mean": round(statistics.fmean(values), 1),
            "status": dict(statuses[op]),
        }
    report["priceSource"] = dict(sources)
    return report


def markdown_row(r: dict, op: str = "POST /v1/orders") -> str:
    o = r["operations"].get(op)
    if not o:
        return f"| {r['label']} | – |"
    st = ", ".join(f"{k}:{v}" for k, v in sorted(o["status"].items()))
    return (f"| {r['label']} | {o['requests']} | {o['rps']} | {o['p50']} | {o['p95']} | {o['p99']} | {o['max']} "
            f"| {o['successRate']:.1%} | {st} |")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8000")
    ap.add_argument("--duration", type=float, default=20)
    ap.add_argument("--concurrency", type=int, default=40)
    ap.add_argument("--label", default="run")
    ap.add_argument("--out")
    args = ap.parse_args()
    report = asyncio.run(run(args.url, args.duration, args.concurrency, args.label))
    print(json.dumps(report, indent=2))
    if args.out:
        with open(args.out, "a") as f:
            f.write(json.dumps(report) + "\n")


if __name__ == "__main__":
    main()
