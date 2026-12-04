"""故障与并发演练：对运行中的服务执行 14 组断言。

用法::

    python scripts/scenarios.py --base-url http://127.0.0.1:8080

每组演练都刻意制造一种"会出事"的条件（版本冲突、副本停摆、快照损坏、深分页、
合并期删除、权限越界……），并断言系统给出明确且安全的结果。
"""

from __future__ import annotations

import argparse
import json
import time
import urllib.error
import urllib.request

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, ok, detail))
    print(("PASS " if ok else "FAIL ") + name + (f"  [{detail}]" if detail and not ok else ""))


class Client:
    def __init__(self, base: str, token: str) -> None:
        self.base = base.rstrip("/")
        self.token = token

    def raw(self, method: str, path: str, body=None, token: str | None = None):
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(self.base + path, data=data, method=method)
        req.add_header("Authorization", f"Bearer {token or self.token}")
        if data:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            payload = exc.read().decode("utf-8")
            try:
                return exc.code, json.loads(payload)
            except json.JSONDecodeError:
                return exc.code, {"raw": payload}

    def get(self, path: str, **kw):
        return self.raw("GET", path, **kw)

    def post(self, path: str, body=None, **kw):
        return self.raw("POST", path, body if body is not None else {}, **kw)

    def put(self, path: str, body=None, **kw):
        return self.raw("PUT", path, body if body is not None else {}, **kw)

    def delete(self, path: str, **kw):
        return self.raw("DELETE", path, **kw)


MAPPING = {"fields": {
    "title": {"type": "text", "boost": 2.5},
    "body": {"type": "text"},
    "category": {"type": "keyword"},
    "views": {"type": "int"},
    "published_at": {"type": "date"},
}, "default_fields": ["title", "body"]}


def search(client: Client, index: str, body: dict, token: str | None = None):
    return client.post(f"/v1/indices/{index}/search", body, token=token)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--token", default="")
    parser.add_argument("--keep", action="store_true", help="保留演练索引便于排查")
    args = parser.parse_args()
    token = args.token or open("data/admin.token", encoding="utf-8").read().strip()
    client = Client(args.base_url, token)

    status, _ = client.get("/healthz")
    check("服务健康检查", status == 200, f"status={status}")

    index = f"drill-{int(time.time())}"
    status, _ = client.post("/v1/indices", {"name": index, "mapping": MAPPING,
                                            "settings": {"shards": 2, "replicas": 1}})
    check("创建演练索引", status == 200, f"status={status}")

    # 1 近实时：写入后未刷新不可见
    client.put(f"/v1/indices/{index}/docs/d1", {"fields": {
        "title": "分布式索引的段式存储", "body": "段不可变，删除打墓碑",
        "category": "storage", "views": 10, "published_at": "2026-01-02"}})
    status, body = search(client, index, {"query": {"match": {"title": "索引"}}})
    check("未刷新文档不可检索", status == 200 and body["total"] == 0, f"total={body.get('total')}")
    client.post(f"/v1/indices/{index}/refresh")
    status, body = search(client, index, {"query": {"match": {"title": "索引"}}})
    check("刷新后可检索", body["total"] == 1, f"total={body.get('total')}")

    # 2 版本冲突是幂等边界
    status, body = client.put(f"/v1/indices/{index}/docs/d1",
                              {"fields": {"title": "覆盖"}, "version": 1})
    check("外部版本重放被拒绝", status == 409 and body["error"]["details"]["current_version"] == 1,
          f"status={status}")

    # 3 批量部分失败不影响其余条目
    status, body = client.post(f"/v1/indices/{index}/docs/_bulk", {
        "items": [
            {"id": "d2", "fields": {"title": "分片与副本", "category": "distributed", "views": 30}},
            {"id": "d3", "fields": {"title": "快照恢复", "category": "reliability", "views": 20}},
            {"id": "d4", "fields": {"nope": 1}},
            {"id": "d1", "fields": {"title": "重复版本"}, "version": 1},
        ]}, token=token)
    codes = [item["status"] for item in body["items"]]
    check("批量逐条返回状态", status == 200 and codes == [200, 200, 400, 409], str(codes))

    # 4 权限隔离
    status, key = client.post("/v1/keys", {"label": "drill-reader", "scopes": ["search:read"]})
    reader = key["key"]
    status_write, _ = client.put(f"/v1/indices/{index}/docs/rogue",
                                 {"fields": {"title": "越权写入"}}, token=reader)
    status_read, _ = search(client, index, {"query": {"match_all": {}}}, token=reader)
    check("只读密钥不能写入", status_write == 403, f"status={status_write}")
    check("只读密钥可以检索", status_read == 200, f"status={status_read}")
    client.delete(f"/v1/keys/{key['key_id']}")
    status_revoked, _ = search(client, index, {"query": {"match_all": {}}}, token=reader)
    check("吊销后令牌立即失效", status_revoked == 401, f"status={status_revoked}")

    # 5 深分页与超宽查询被拒
    status, _ = search(client, index, {"query": {"match_all": {}}, "from": 9999, "size": 100})
    check("深分页被拒绝", status == 400, f"status={status}")
    wide = [{"term": {"category": f"c{i}"}} for i in range(300)]
    status, _ = search(client, index, {"query": {"bool": {"should": wide}}})
    check("超宽布尔查询被拒绝", status == 400, f"status={status}")

    # 6 副本暂停 → 延迟上升 → 读到陈旧 → 恢复追平
    client.post(f"/v1/indices/{index}/replicas/pause")
    for i in range(5):
        client.put(f"/v1/indices/{index}/docs/lag{i}", {"fields": {
            "title": f"副本落后文档{i}", "category": "lag", "views": i}})
    client.post(f"/v1/indices/{index}/refresh")
    time.sleep(1.2)
    status, stats = client.get(f"/v1/indices/{index}/stats")
    lags = [rep["lag"] for shard in stats["shards"] for rep in shard["replicas"]]
    check("副本暂停后延迟上升", max(lags) >= 1, f"lags={lags}")
    _, primary = search(client, index, {"query": {"term": {"category": "lag"}}})
    _, replica = search(client, index, {"query": {"term": {"category": "lag"}},
                                        "preference": "replica"})
    check("副本读到陈旧数据", replica["total"] < primary["total"],
          f"replica={replica['total']} primary={primary['total']} shards={replica['_shards']}")
    client.post(f"/v1/indices/{index}/replicas/resume")
    for _ in range(20):
        time.sleep(0.3)
        _, stats = client.get(f"/v1/indices/{index}/stats")
        if max(rep["lag"] for shard in stats["shards"] for rep in shard["replicas"]) == 0:
            break
    _, replica = search(client, index, {"query": {"term": {"category": "lag"}},
                                        "preference": "replica"})
    check("副本恢复后追平", replica["total"] == primary["total"],
          f"replica={replica['total']} primary={primary['total']}")

    # 7 删除 + 合并：墓碑不复活
    _, before = search(client, index, {"query": {"match_all": {}}, "size": 1})
    status, _ = client.delete(f"/v1/indices/{index}/docs/d2")
    check("删除文档成功", status == 200, f"status={status}")
    status, _ = client.delete(f"/v1/indices/{index}/docs/d2")
    check("重复删除返回 404", status == 404, f"status={status}")
    status, merged = client.post(f"/v1/indices/{index}/merge", {"force": True})
    _, after = search(client, index, {"query": {"term": {"category": "distributed"}}})
    _, total = search(client, index, {"query": {"match_all": {}}, "size": 1})
    check("合并后墓碑文档未复活", after["total"] == 0 and total["total"] == before["total"] - 1,
          f"distributed={after['total']} total={total['total']} before={before['total']}")
    check("合并确实回收了段", merged["removed_segments"] >= 1,
          f"removed={merged['removed_segments']}")

    # 8 快照 → 追加写入 → 恢复回滚
    status, snap = client.post(f"/v1/indices/{index}/snapshots")
    check("创建快照", status == 200 and snap["docs"] > 0, f"status={status}")
    client.put(f"/v1/indices/{index}/docs/after-snap", {"fields": {
        "title": "快照之后写入", "category": "post"}}, )
    client.post(f"/v1/indices/{index}/refresh")
    _, post_write = search(client, index, {"query": {"term": {"category": "post"}}})
    status, restored = client.post(
        f"/v1/indices/{index}/snapshots/{snap['snap_id']}/restore")
    _, after_restore = search(client, index, {"query": {"term": {"category": "post"}}})
    check("快照恢复回滚后续写入",
          status == 200 and post_write["total"] == 1 and after_restore["total"] == 0,
          f"status={status} pre={post_write['total']} post={after_restore['total']}")

    # 9 快照损坏必须拒绝恢复
    import pathlib
    manifest = json.loads((pathlib.Path(snap["path"]) / "manifest.json").read_text("utf-8"))
    segment = next(seg for shard in manifest["shards"] for seg in shard["segments"])
    target = pathlib.Path(snap["path"]) / segment["file"]
    original = target.read_bytes()
    target.write_bytes(original[:-16] + b"\x00" * 16)
    status, body = client.post(f"/v1/indices/{index}/snapshots/{snap['snap_id']}/restore")
    check("损坏快照被拒绝恢复",
          status == 400 and body["error"]["code"] == "snapshot_corrupt", f"status={status}")
    status, verified = client.get(f"/v1/indices/{index}/snapshots/{snap['snap_id']}/verify")
    check("校验接口同样报错", status == 400, f"status={status}")
    target.write_bytes(original)

    # 10 审计链
    status, audit = client.post("/v1/audit/verify")
    check("审计哈希链完整", status == 200 and audit["ok"] and audit["entries"] > 5,
          f"entries={audit.get('entries')}")

    # 11 查询预算参数被截断而不是报错
    status, body = search(client, index, {"query": {"match_all": {}}, "timeout_ms": 999999})
    check("超长超时参数被截断", status == 200 and body["took_ms"] >= 0, f"status={status}")

    # 12 分片副本数量与文档数一致
    _, stats = client.get(f"/v1/indices/{index}/stats")
    _, total = search(client, index, {"query": {"match_all": {}}, "size": 1})
    check("统计文档数与命中数一致", stats["docs"] == total["total"],
          f"stats={stats['docs']} search={total['total']}")

    # 13 副本读完备后结果与主一致
    _, primary_all = search(client, index, {"query": {"match_all": {}}, "size": 50})
    _, replica_all = search(client, index, {"query": {"match_all": {}}, "size": 50,
                                            "preference": "replica"})
    primary_ids = sorted(h["_id"] for h in primary_all["hits"])
    replica_ids = sorted(h["_id"] for h in replica_all["hits"])
    check("主副本结果集一致", primary_ids == replica_ids,
          f"primary={primary_all['total']} replica={replica_all['total']} "
          f"stats={stats['docs']} diff={set(primary_ids) ^ set(replica_ids)}")

    # 14 删除索引
    if args.keep:
        print(f"已保留演练索引 {index}")
    else:
        status, _ = client.delete(f"/v1/indices/{index}")
        status_after, _ = client.get(f"/v1/indices/{index}/stats")
        check("删除索引后不可访问", status == 200 and status_after == 404, f"status={status_after}")

    failed = [name for name, ok, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} 项演练通过")
    if failed:
        print("失败项：" + ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
