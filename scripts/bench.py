"""基础压测：批量摄入、单并发/多并发检索、聚合与副本读。

用法::

    python scripts/bench.py --base-url http://127.0.0.1:8080 --docs 20000

注意：先 ``export VENARI_RATE_PER_SEC=100000`` 之类的令牌桶上限，否则会被自身限流打成 429。
"""

from __future__ import annotations

import argparse
import random
import statistics
import time
import urllib.error
import urllib.request
import json
from concurrent.futures import ThreadPoolExecutor

WORDS = ["分布式", "索引", "段", "合并", "副本", "分片", "超时", "限流", "快照", "聚合",
         "相关", "排序", "词典", "前缀", "墓碑", "一致", "延迟", "吞吐", "日志", "缓存"]
CATS = ["storage", "relevance", "distributed", "stability", "analysis", "query"]


def request(base: str, token: str, path: str, method: str = "GET", body=None):
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(base + path, data=data, method=method)
    req.add_header("Authorization", f"Bearer {token}")
    if data:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def percentile(values, pct):
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((pct / 100) * (len(ordered) - 1))))
    return ordered[idx]


def make_doc(i: int) -> dict:
    rnd = random.Random(i)
    title = "".join(rnd.choice(WORDS) for _ in range(4)) + f" 文档{i}"
    if i % 137 == 0:
        title += " 罕见词"
    body = "。".join("".join(rnd.choice(WORDS) for _ in range(8)) for _ in range(6))
    return {
        "title": title,
        "summary": "".join(rnd.choice(WORDS) for _ in range(6)),
        "body": body,
        "category": rnd.choice(CATS),
        "author": f"author-{rnd.randint(1, 40)}",
        "tags": rnd.choice(WORDS),
        "published_at": f"2026-{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d}",
        "views": rnd.randint(1, 5000),
        "rating": round(rnd.uniform(1, 5), 2),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--token", default="")
    parser.add_argument("--index", default="bench")
    parser.add_argument("--docs", type=int, default=20000)
    parser.add_argument("--batch", type=int, default=200)
    args = parser.parse_args()

    token = args.token
    if not token:
        token = open("data/admin.token", encoding="utf-8").read().strip()

    try:
        request(args.base_url, token, "/healthz")
    except urllib.error.URLError as exc:
        print(f"服务不可达: {exc}")
        return 1

    mapping = {"fields": {
        "title": {"type": "text", "boost": 2.5},
        "summary": {"type": "text", "boost": 1.2},
        "body": {"type": "text"},
        "category": {"type": "keyword"},
        "author": {"type": "keyword"},
        "tags": {"type": "keyword"},
        "published_at": {"type": "date"},
        "views": {"type": "int"},
        "rating": {"type": "float"},
    }, "default_fields": ["title", "summary", "body"]}

    status, _ = request(args.base_url, token, "/v1/indices", "POST",
                        {"name": args.index, "mapping": mapping,
                         "settings": {"shards": 3, "replicas": 1}})
    print(f"创建索引 {args.index}: {status}")

    started = time.perf_counter()
    sent = 0
    for offset in range(0, args.docs, args.batch):
        items = [{"id": f"doc-{i}", "fields": make_doc(i)}
                 for i in range(offset, min(offset + args.batch, args.docs))]
        request(args.base_url, token, f"/v1/indices/{args.index}/docs/_bulk", "POST",
                {"items": items})
        sent += len(items)
    elapsed = time.perf_counter() - started
    print(f"摄入 {sent} 文档，用时 {elapsed:.2f}s，吞吐 {sent / elapsed:,.0f} docs/s")

    started = time.perf_counter()
    request(args.base_url, token, f"/v1/indices/{args.index}/refresh", "POST")
    print(f"刷新 {time.perf_counter() - started:.2f}s")
    request(args.base_url, token, f"/v1/indices/{args.index}/merge", "POST", {"force": True})

    queries = [
        ("selective", {"query": {"match": {"title": "罕见词"}}, "size": 10}),
        ("match", {"query": {"match": {"title": "索引"}}, "size": 10}),
        ("filter", {"query": {"bool": {"must": [{"match": {"body": "副本"}}],
                                       "filter": [{"range": {"views": {"gte": 2000}}}]}},
                    "size": 10}),
        ("aggs", {"query": {"match": {"body": "分片"}}, "size": 0,
                  "aggs": {"c": {"terms": {"field": "category"}},
                           "v": {"stats": {"field": "views"}}}}),
    ]
    for name, body in queries:
        latencies = []
        errors = 0
        total_hits = 0
        server_ms = []
        for _ in range(60):
            tick = time.perf_counter()
            try:
                _, payload = request(args.base_url, token,
                                     f"/v1/indices/{args.index}/search", "POST", body)
                total_hits = payload.get("total", 0)
                server_ms.append(payload.get("took_ms", 0.0))
            except Exception:
                errors += 1
            latencies.append((time.perf_counter() - tick) * 1000)
        print(f"[{name:>9}] 命中 {total_hits:>6} · 端到端 p50 {statistics.median(latencies):5.1f}ms "
              f"p99 {percentile(latencies, 99):6.1f}ms · 引擎侧 p50 "
              f"{statistics.median(server_ms) if server_ms else 0:5.2f}ms · 错误 {errors}")

    body = {"query": {"match": {"body": "分布式"}}, "size": 10}
    for concurrency in (4, 8, 16):
        def one():
            tick = time.perf_counter()
            request(args.base_url, token, f"/v1/indices/{args.index}/search", "POST", body)
            return (time.perf_counter() - tick) * 1000

        tick = time.perf_counter()
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            results = list(pool.map(lambda _: one(), range(concurrency * 10)))
        total = time.perf_counter() - tick
        rps = len(results) / total
        print(f"并发 {concurrency:>2}: {rps:6.0f} req/s p50 {statistics.median(results):.1f}ms "
              f"p99 {percentile(results, 99):.1f}ms")

    body = {"query": {"match": {"title": "索引"}}, "size": 10, "preference": "replica"}
    latencies = []
    for _ in range(40):
        tick = time.perf_counter()
        request(args.base_url, token, f"/v1/indices/{args.index}/search", "POST", body)
        latencies.append((time.perf_counter() - tick) * 1000)
    print(f"[replica] p50 {statistics.median(latencies):.1f}ms "
          f"p99 {percentile(latencies, 99):.1f}ms")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
