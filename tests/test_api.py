from __future__ import annotations

from fastapi.testclient import TestClient

from venari.api import create_app
from venari.config import Settings
from venari.security import TokenBucket

from .conftest import MAPPING


def create(http, name="api-docs", settings=None):
    return http.post("/v1/indices", json={
        "name": name, "mapping": MAPPING, "settings": settings or {"shards": 2, "replicas": 1}})


def test_健康检查(client):
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_缺少令牌返回401(client):
    response = client.get("/v1/indices", headers={"Authorization": ""})
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


def test_错误令牌返回401(client):
    response = client.get("/v1/indices", headers={"Authorization": "Bearer wrong"})
    assert response.status_code == 401


def test_whoami返回密钥作用域(client):
    payload = client.get("/v1/whoami").json()
    assert payload["principal"]["label"] == "bootstrap-admin"
    assert "index:admin" in payload["principal"]["scopes"]


def test_创建索引与重复冲突(client):
    response = create(client)
    assert response.status_code == 200
    assert response.json()["settings"]["shards"] == 2
    assert create(client).status_code == 409


def test_非法mapping返回400(client):
    response = client.post("/v1/indices", json={"name": "bad", "mapping": {"fields": {}}})
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "bad_request"


def test_写入与检索闭环(client):
    create(client)
    put = client.put("/v1/indices/api-docs/docs/d1", json={
        "fields": {"title": "分布式索引", "body": "段式存储", "category": "storage",
                   "views": 12}})
    assert put.status_code == 200
    assert put.json()["version"] == 1
    client.post("/v1/indices/api-docs/refresh")
    result = client.post("/v1/indices/api-docs/search",
                         json={"query": {"match": {"title": "索引"}}}).json()
    assert result["total"] == 1
    assert result["hits"][0]["_id"] == "d1"
    got = client.get("/v1/indices/api-docs/docs/d1").json()
    assert got["fields"]["title"] == "分布式索引"


def test_版本冲突返回409(client):
    create(client)
    client.put("/v1/indices/api-docs/docs/d1", json={"fields": {"title": "一"}})
    conflict = client.put("/v1/indices/api-docs/docs/d1",
                          json={"fields": {"title": "二"}, "version": 1})
    assert conflict.status_code == 409
    assert conflict.json()["error"]["details"]["current_version"] == 1


def test_删除文档后404(client):
    create(client)
    client.put("/v1/indices/api-docs/docs/d1", json={"fields": {"title": "一"}}, params={"refresh": True})
    assert client.delete("/v1/indices/api-docs/docs/d1").status_code == 200
    assert client.get("/v1/indices/api-docs/docs/d1").status_code == 404


def test_bulk接口逐条返回状态(client):
    create(client)
    response = client.post("/v1/indices/api-docs/docs/_bulk", params={"refresh": True}, json={
        "items": [
            {"id": "b1", "fields": {"title": "批量一", "category": "bulk"}},
            {"id": "b2", "fields": {"title": "批量二", "category": "bulk"}},
            {"id": "b3", "fields": {"bogus": 1}},
        ]})
    payload = response.json()
    assert payload["items_total"] == 3 and payload["errors"] == 1
    assert payload["items"][2]["status"] == 400
    result = client.post("/v1/indices/api-docs/search",
                         json={"query": {"term": {"category": "bulk"}}}).json()
    assert result["total"] == 2


def test_检索参数非法返回400(client):
    create(client)
    response = client.post("/v1/indices/api-docs/search", json={"size": 9999})
    assert response.status_code == 400
    response = client.post("/v1/indices/api-docs/search",
                           json={"query": {"match": {"unknown": "x"}}})
    assert response.status_code == 400


def test_未知索引返回404(client):
    assert client.get("/v1/indices/nope/stats").status_code == 404


def test_统计与合并接口(client):
    create(client)
    for i in range(4):
        client.put(f"/v1/indices/api-docs/docs/d{i}",
                   json={"fields": {"title": f"文档{i}", "category": "x"}})
        client.post("/v1/indices/api-docs/refresh")
    stats = client.get("/v1/indices/api-docs/stats").json()
    assert stats["docs"] == 4
    merged = client.post("/v1/indices/api-docs/merge", json={"force": True}).json()
    assert merged["removed_segments"] >= 2
    assert client.get("/v1/indices/api-docs/stats").json()["docs"] == 4


def test_快照创建校验与恢复(client):
    create(client)
    client.post("/v1/indices/api-docs/docs/_bulk", params={"refresh": True}, json={
        "items": [{"id": f"snap{i}", "fields": {"title": f"快照文档{i}", "category": "snap"}}
                  for i in range(3)]})
    snapshot = client.post("/v1/indices/api-docs/snapshots").json()
    assert snapshot["docs"] == 3
    listed = client.get("/v1/indices/api-docs/snapshots").json()["items"]
    assert listed and listed[0]["snap_id"] == snapshot["snap_id"]
    verify = client.get(f"/v1/indices/api-docs/snapshots/{snapshot['snap_id']}/verify").json()
    assert verify["ok"] is True

    client.put("/v1/indices/api-docs/docs/snap9", json={"fields": {"title": "快照之后"}},
               params={"refresh": True})
    restored = client.post(f"/v1/indices/api-docs/snapshots/{snapshot['snap_id']}/restore").json()
    assert restored["restored_shards"] == 2
    assert restored["replicas_rebuilt"] == 2
    assert restored["replicas_rebuilt"] == 2
    result = client.post("/v1/indices/api-docs/search",
                         json={"query": {"term": {"category": "snap"}}}).json()
    assert result["total"] == 3
    assert client.get("/v1/indices/api-docs/docs/snap9").status_code == 404


def test_快照数据损坏时拒绝恢复(client, settings):
    create(client)
    client.put("/v1/indices/api-docs/docs/x1", json={"fields": {"title": "损坏测试"}},
               params={"refresh": True})
    snapshot = client.post("/v1/indices/api-docs/snapshots").json()
    import json
    import pathlib
    manifest = pathlib.Path(snapshot["path"]) / "manifest.json"
    data = json.loads(manifest.read_text(encoding="utf-8"))
    segment = next(seg for shard in data["shards"] for seg in shard["segments"])
    target = pathlib.Path(snapshot["path"]) / segment["file"]
    target.write_bytes(b"corrupted")
    response = client.post(f"/v1/indices/api-docs/snapshots/{snapshot['snap_id']}/restore")
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "snapshot_corrupt"


def test_副本控制接口(client):
    create(client)
    paused = client.post("/v1/indices/api-docs/replicas/pause", json={}).json()
    assert paused["shards"] and paused["action"] == "pause"
    stats = client.get("/v1/indices/api-docs/stats").json()
    assert all(replica["paused"] for shard in stats["shards"] for replica in shard["replicas"])
    resumed = client.post("/v1/indices/api-docs/replicas/resume", json={}).json()
    assert resumed["action"] == "resume"
    assert client.post("/v1/indices/api-docs/replicas/explode", json={}).status_code == 404


def test_审计链可校验(client):
    create(client)
    listing = client.get("/v1/audit").json()["items"]
    assert listing and listing[0]["action"] == "index.create"
    verify = client.post("/v1/audit/verify").json()
    assert verify["ok"] is True and verify["entries"] >= 1


def test_密钥创建与吊销(client):
    created = client.post("/v1/keys", json={"label": "reader",
                                            "scopes": ["search:read"]}).json()
    reader = created["key"]
    assert client.get("/v1/indices", headers={"Authorization": f"Bearer {reader}"}).status_code == 200
    forbidden = client.post("/v1/indices", headers={"Authorization": f"Bearer {reader}"},
                            json={"name": "nope", "mapping": MAPPING})
    assert forbidden.status_code == 403
    assert client.delete(f"/v1/keys/{created['key_id']}").status_code == 200
    assert client.get("/v1/indices",
                      headers={"Authorization": f"Bearer {reader}"}).status_code == 401


def test_指标端点输出prometheus文本(client):
    create(client)
    client.get("/v1/indices")
    text = client.get("/metrics").text
    assert "venari_http_requests_total" in text
    assert "venari_http_duration_milliseconds" in text


def test_控制台可访问(client):
    response = client.get("/")
    assert response.status_code == 200
    assert "Venari" in response.text


def test_删除索引后列表为空(client):
    create(client)
    assert client.delete("/v1/indices/api-docs").status_code == 200
    assert client.get("/v1/indices").json()["items"] == []
    assert client.get("/v1/indices/api-docs").status_code == 404


def test_限流返回429(settings):
    limited = Settings(**{**settings.__dict__, "rate_per_sec": 0.001, "rate_burst": 3})
    app = create_app(limited)
    with TestClient(app) as http:
        token = (limited.data_dir / "admin.token").read_text(encoding="utf-8").strip()
        headers = {"Authorization": f"Bearer {token}"}
        codes = [http.get("/v1/indices", headers=headers).status_code for _ in range(6)]
    assert 429 in codes
    assert codes.count(200) == 3


def test_令牌桶补充(monkeypatch):
    bucket = TokenBucket(rate=10, burst=2)
    assert bucket.allow("k") and bucket.allow("k")
    assert not bucket.allow("k")
    monkeypatch.setattr("venari.security.time.monotonic", lambda: 1e9)
    assert bucket.allow("k")
