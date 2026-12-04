# API 参考

- Base URL：`http://127.0.0.1:8080`
- 认证：`Authorization: Bearer <token>`（首次启动令牌写入 `data/admin.token`）
- 内容类型：`application/json; charset=utf-8`
- 时间单位：毫秒（字段名带 `_ms`）

## 通用错误格式

```json
{"error": {"code": "version_conflict", "message": "版本冲突：目标版本不大于当前版本",
           "details": {"current_version": 3, "doc_id": "a-001"}}}
```

| HTTP | code | 场景 |
| --- | --- | --- |
| 400 | `bad_request` | DSL/mapping/参数非法、体积超限 |
| 401 | `unauthorized` | 缺少或无效令牌、令牌已吊销 |
| 403 | `forbidden` | 作用域不足 |
| 404 | `not_found` | 索引/文档/快照不存在 |
| 408 | `query_timeout` | 内部单分片超时（对外通常仍是 200 + `timed_out`） |
| 409 | `conflict` / `version_conflict` | 索引重名 / 外部版本不够大 |
| 429 | `rate_limited` | 令牌桶耗尽，`details.retry_after_s` |
| 500 | `internal_error` | 未预期异常（会写入 `last_error` 与指标） |

响应头 `X-Venari-Took-Ms` 为本次请求在服务端的处理耗时。

---

## 1. 健康与指标

### GET /healthz

```json
{"status": "ok", "indices": 1, "uptime_s": 12.4, "last_error": null}
```

### GET /metrics

Prometheus 文本格式（counter/gauge/histogram）。

---

## 2. 身份

### GET /v1/whoami

返回当前密钥、索引概览、段缓存命中。

### POST /v1/keys

```json
{"label": "reader", "scopes": ["search:read"]}
```

```json
{"key": "vn_ab12cd34_xxx", "key_id": "ab12cd34", "label": "reader",
 "scopes": ["search:read"], "notice": "密钥只返回一次，请立即保存"}
```

### GET /v1/keys · DELETE /v1/keys/{key_id}

列出（不含明文）/ 吊销。吊销后该令牌立即 401。

---

## 3. 索引

### POST /v1/indices

```json
{
  "name": "articles",
  "settings": {"shards": 3, "replicas": 1, "refresh_interval_ms": 1000},
  "mapping": {
    "fields": {
      "title": {"type": "text", "analyzer": "standard", "boost": 2.5},
      "summary": {"type": "text", "boost": 1.2},
      "body": {"type": "text"},
      "category": {"type": "keyword"},
      "tags": {"type": "keyword"},
      "published_at": {"type": "date"},
      "views": {"type": "int"},
      "rating": {"type": "float"},
      "active": {"type": "bool"}
    },
    "default_fields": ["title", "summary", "body"],
    "strict": true
  }
}
```

- `name`：`^[a-z][a-z0-9_-]{1,39}$`
- `shards`：1–8，`replicas`：0–2，`refresh_interval_ms`：100–60000
- 字段类型：`text`（analyzer: standard|keyword|whitespace）、`keyword`、`int`、`float`、
  `bool`、`date`（ISO 字符串或 epoch 秒，内部统一存 `YYYY-MM-DDTHH:MM:SS`）
- `strict=true` 时文档出现未定义字段直接 400

### GET /v1/indices · GET /v1/indices/{name} · DELETE /v1/indices/{name}

删除是两阶段：标记 `state=deleted` → 清理段清单元数据 → 段文件进回收队列。

### GET /v1/indices/{name}/stats

```json
{
  "index": "articles", "docs": 20, "segments": 3, "memtable_docs": 0, "tombstones": 0,
  "settings": {"shards": 3, "replicas": 1, "refresh_interval_ms": 1000},
  "shards": [{"shard": "shard-0", "docs": 7, "segments": 1, "memtable_docs": 0,
              "tombstones": 0, "last_seq": 7, "checkpoint_seq": 7, "applied_seq": 7,
              "replicas": [{"shard": "shard-0.r1", "docs": 7, "lag": 0, "paused": false}]}],
  "cache": {"segments": 3, "hits": 120, "misses": 3}
}
```

---

## 4. 文档

### PUT /v1/indices/{name}/docs/{doc_id}?refresh=false

```json
{"fields": {"title": "倒排索引", "body": "…", "category": "存储引擎", "views": 100},
 "version": 7}
```

```json
{"_id": "a-001", "result": "created", "version": 7, "seq": 12, "deleted_before": false}
```

- `version` 可省略（自动 +1）；显式提供时必须严格大于当前版本，否则 409。
- `refresh=true` 写入后立即落段，便于读己之写。

### DELETE /v1/indices/{name}/docs/{doc_id}?version=&refresh=

```json
{"_id": "a-001", "result": "deleted", "version": 8, "seq": 13}
```

文档不存在 → 404；bulk 中的删除对不存在文档返回 `not_found` 且不计错误。

### GET /v1/indices/{name}/docs/{doc_id}

只能读取**已刷新**的文档；未刷新返回 404（`details.doc_id`）。

### POST /v1/indices/{name}/docs/_bulk?refresh=false

```json
{"items": [
  {"id": "a-001", "fields": {"title": "…"}},
  {"delete": {"id": "a-002"}},
  {"id": "a-003", "fields": {"title": "…"}, "version": 3}
]}
```

```json
{"took_ms": 3.2, "items_total": 3, "errors": 1,
 "items": [{"id": "a-001", "result": "created", "version": 1, "seq": 9, "status": 200},
           {"id": "a-002", "result": "deleted", "version": 4, "seq": 10, "status": 200},
           {"id": "a-003", "status": 409, "error": {"code": "version_conflict", "message": "…"}}]}
```

限制：单次 ≤ 1000 条；整体一个事务，逐条状态返回。

### POST /v1/indices/{name}/refresh

```json
{"flushed_segments": 3}
```

---

## 5. 检索

### POST /v1/indices/{name}/search

顶层参数：

| 参数 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `query` | object | `match_all` | 查询树 |
| `from` | int | 0 | 偏移 |
| `size` | int | 10 | 返回条数，≤ 200 |
| `sort` | array | `[{"_score":"desc"}]` | 最多 4 个；字段必须可排序 |
| `aggs` | object | - | `terms`（keyword）/`stats`（数值/日期） |
| `highlight` | object | - | `fields`、`pre_tag`、`post_tag`、`fragment_size`、`max_fragments` |
| `timeout_ms` | int | 500 | 查询预算，≤ 5000 |
| `explain` | bool | false | 返回逐词打分 |
| `preference` | string | primary | `primary` / `replica` |

查询节点：

| 节点 | 写法 | 说明 |
| --- | --- | --- |
| `match_all` | `{"match_all": {}}` | 全部匹配，得分 0 |
| `match` | `{"match": {"title": "索引"}}` 或 `{"match": {"title": {"query": "索引 合并", "operator": "and"}}}` | 分词后 OR/AND 求和 |
| `match_phrase` | `{"match_phrase": {"body": {"query": "段式 存储", "slop": 1}}}` | 位置相邻匹配 |
| `term` | `{"term": {"category": "storage"}}` | 精确词项（大小写不敏感） |
| `terms` | `{"terms": {"category": ["a", "b"]}}` | 多值精确，≤ 128 |
| `prefix` | `{"prefix": {"title": "索"}}` | 词项前缀（单字查询兜底、自动补全） |
| `range` | `{"range": {"views": {"gte": 10, "lt": 100}}}` | 数值/日期/字符串 |
| `exists` | `{"exists": {"field": "views"}}` | 字段存在 |
| `bool` | `must` / `should` / `must_not` / `filter` / `minimum_should_match`（整数或 `"60%"`） | 组合 |

约束：嵌套深度 ≤ 8，子句总数 ≤ 256，`from + size ≤ 10000`。

示例：

```json
{
  "query": {"bool": {
    "must": [{"match": {"title": "索引"}}],
    "filter": [{"range": {"views": {"gte": 100}}}],
    "should": [{"term": {"category": "存储引擎"}}],
    "must_not": [{"term": {"category": "稳定性"}}]
  }},
  "sort": [{"views": "desc"}],
  "highlight": {"fields": ["title", "body"]},
  "aggs": {"cat": {"terms": {"field": "category", "size": 5}},
           "v": {"stats": {"field": "views"}}},
  "explain": false,
  "timeout_ms": 200,
  "size": 5
}
```

响应：

```json
{
  "took_ms": 1.87,
  "timed_out": false,
  "total": 2,
  "hits": [
    {"_id": "a-001", "_score": 4.263354, "_version": 1, "_shard": "shard-1",
     "fields": {"title": "倒排索引的段式存储", "views": 1820},
     "highlight": {"title": ["倒排<em>索引</em>的段式存储"]}}
  ],
  "aggs": {
    "cat": {"buckets": [{"key": "存储引擎", "count": 2}], "other": 0},
    "v": {"count": 2, "min": 780.0, "max": 1820.0, "avg": 1300.0, "sum": 2600.0}
  },
  "_shards": {"total": 3, "successful": 3, "failed": [], "degraded": [], "n_docs": 20}
}
```

- `timed_out=true` 时仍是 200，`_shards.failed` 列出超时分片，`total` 为已完成分片之和。
- `_shards.degraded` 非空表示副本延迟超阈值、该分片已读主分片。

### POST /v1/indices/{name}/explain?doc_id=a-001

请求体与 `search` 相同，返回该文档的逐叶子打分明细：

```json
{"_id": "a-001", "_shard": "shard-1", "score": 4.26,
 "details": [{"clause": "query.must[0]", "type": "match", "field": "title",
              "term": "索引", "tf": 1, "df": 4, "idf": 0.74, "score": 4.26}]}
```

---

## 6. 运维

### POST /v1/indices/{name}/merge

```json
{"max_segments": 12, "force": false}
```

```json
{"merged_segments": 3, "removed_segments": 7, "took_ms": 412.5}
```

### 快照

- `POST /v1/indices/{name}/snapshots` → `{snap_id, docs, checksum, path, shards}`
- `GET /v1/indices/{name}/snapshots` → 列表
- `GET /v1/indices/{name}/snapshots/{id}/verify` → `{ok, shards, segments, docs}`；损坏返回 400 `snapshot_corrupt`
- `POST /v1/indices/{name}/snapshots/{id}/restore` → `{snap_id, restored_shards, replicas_rebuilt}`

### 副本控制

- `POST /v1/indices/{name}/replicas/pause`（可选 `{"shard": "shard-0.r1"}`）
- `POST /v1/indices/{name}/replicas/resume`

```json
{"action": "pause", "shards": ["shard-0.r1", "shard-1.r1"]}
```

### 审计

- `GET /v1/audit?limit=50&offset=0`
- `POST /v1/audit/verify` → `{"ok": true, "entries": 42, "head": "…"}`，
  被删改时返回 `{"ok": false, "broken_at": seq, "reason": "hash_mismatch"}`

---

## 7. 控制台深链

```
/?token=<TOKEN>&index=articles&q=索引
```

`token` 会写入 `localStorage`；`index` 选中索引；`q` 自动执行一次检索。
页面还提供写入/删除文档、刷新、合并、快照、恢复、副本暂停/恢复等按钮。
