# Venari · 分布式全文检索服务

> 段式倒排索引 + BM25 相关性 + 分片/副本 + 快照恢复，单进程可跑、可演练、可观测。
> 名字取自拉丁语 *venari*（搜寻）。

Venari 是一个面向中小规模站内检索/文档检索的**可运行检索系统**，不是封装某个检索库的
CRUD 外壳：倒排索引、段文件格式、合并策略、分片路由、复制日志、快照校验、查询预算
全部在本仓库内实现，只有 FastAPI 与 SQLite 是外部依赖。

![控制台](docs/console.png)

---

## 1. 它解决什么问题

真实业务里的检索需求通常长这样：

- 有 10 万级以内的文档，需要**中文可搜、相关性可解释**；
- 需要**分面统计**（按分类/作者聚合）、**高亮**、**排序**、**分页**，而不是只返回一堆 ID；
- 需要**可运维**：能看到段数量、副本延迟、慢查询，能合并段、能备份、能回滚；
- 不想为此引入一整套分布式检索集群，也不想被托管服务绑定。

Venari 把这些问题收敛到「一个进程 + 一个数据目录」：写入先进复制日志再进内存缓冲，
刷新后落入不可变段；查询走「全局统计 → 分片打分 → 归并」，并提供快照与故障演练脚本。

---

## 2. 架构分层

```
┌──────────────────────────────────────────────────────────────────────┐
│ 接入层  FastAPI                                                     │
│   Bearer 令牌（sha256 摘要）· 作用域 · 令牌桶限流 · 审计哈希链        │
│   /search /explain /docs/_bulk /merge /snapshots /metrics /健康检查   │
├──────────────────────────────────────────────────────────────────────┤
│ 协调层  query.py                                                    │
│   DSL 解析/校验 → 选分片（主/副本，按延迟降级）→ 全局 df/N           │
│   → 各分片打分 → 全局归并 top-k → 高亮 / 聚合 / explain / 超时降级     │
├──────────────────────────────────────────────────────────────────────┤
│ 索引层  engine.py / segment.py                                      │
│   IndexEngine ──┬── Shard(primary)  ── memtable → flush → Segment    │
│                 └── Shard(replica)  ← 复制日志按位点重放             │
│   分层合并 · 墓碑过滤 · 段缓存(LRU) · 延迟批量回收段文件               │
├──────────────────────────────────────────────────────────────────────┤
│ 存储层                                                              │
│   段文件  data/segments/<index>/<shard>/<seg_id>.seg.gz（gzip JSON）  │
│   元数据  SQLite：indices/segments/tombstones/docs/replog/shards/    │
│           snapshots/apikeys/audit                                   │
└──────────────────────────────────────────────────────────────────────┘
```

分层原则：**接口层不持有状态**，所有一致性语义（版本比较、位点推进、墓碑、快照校验）
都在索引层完成；协调层只做"把一次查询拆开再拼回去"，因此可以独立单测。

---

## 3. 关键设计取舍

### 3.1 段不可变 + 墓碑，而不是原地更新

写入先进内存缓冲（memtable），刷新时整体落成一个**不可变段**；文档更新/删除只在
墓碑表里记「某段第 N 篇作废」，合并时才真正丢弃。

- 收益：读路径无锁并发，写路径只追加；崩溃后最多丢未刷新缓冲，靠复制日志重放补回。
- 代价：删除会暂时占空间；段数量膨胀后查询要打开更多文件，必须配合合并。

### 3.2 近实时而不是强一致

写入成功后文档**尚未可检索**，直到刷新（手动 `/refresh` 或后台按间隔/阈值自动刷新）。
这与主流检索引擎的语义一致，也避免"每次写入都刷段"带来的写放大。接口返回 `seq`，
需要读己之写的调用方显式刷新。

### 3.3 全局 IDF 的两阶段打分

BM25 的 IDF 依赖文档频率。如果每个分片各自算 IDF，同一个词在不同分片权重不同，
跨分片归并 top-k 会系统性失真。Venari 先收集所有选中段的 df 与文档数，算出全局统计量，
再让各分片用统一权重打分。

### 3.4 分片承接容量，副本承接读吞吐

文档按 `blake2b(doc_id) % shards` 路由到主分片；主分片把每次写操作追加到复制日志，
副本按 `seq` 位点拉取重放，`lag = primary.last_seq - replica.applied_seq` 是可观测指标。

`preference=replica` 时读副本；若某副本延迟超过阈值（默认 10000 条），该分片**自动降级到主分片**
并在响应里列出 `degraded` 分片——宁可多读一次主分片，也不静默返回过期数据。

### 3.5 快照只含主分片，恢复时重建副本

早期版本把副本也打进快照，结果把"副本当时恰好落后"这个瞬时状态固化进了备份，
恢复后主副永久漂移（详见 `docs/architecture.md` 的踩坑记录）。现在快照只保存主分片段，
恢复时用主分片段重建副本，主副一致且快照体积减半。

### 3.6 版本号做乐观并发，顺带拿到幂等

写入可携带外部 `version`，服务端只接受严格递增版本，冲突返回 `409` 与 `current_version`。
重放同一个版本会得到冲突而不是重复写入——这正好是消息重复投递的幂等边界。

### 3.7 查询预算与部分结果

`timeout_ms` 是**查询预算**：扫描循环里周期检查截止时间，超时后保留已完成分片的结果，
响应里 `timed_out=true` 并列出失败分片。检索是扇出型请求，返回部分结果比整体 500 更有用。

### 3.8 段文件延迟批量回收

合并/恢复一次可能产生几十个待删文件，同步 `unlink` 会造成磁盘元数据尖刺。删除请求进入
回收队列，由后台每轮最多回收 24 个文件（`Runtime.reap_deletes`）。

---

## 4. 模块一览

| 文件 | 职责 |
| --- | --- |
| `src/venari/api.py` | HTTP 路由、鉴权依赖、错误映射、静态控制台 |
| `src/venari/engine.py` | `Runtime`/`IndexEngine`/`Shard`：写入、刷新、合并、检索编排、副本同步 |
| `src/venari/segment.py` | 段构建/序列化/加载、段缓存、多段合并（含版本去重与墓碑丢弃） |
| `src/venari/query.py` | DSL 解析与校验、BM25 求值、布尔组合、聚合、高亮词提取、explain |
| `src/venari/text.py` | 分析器（ASCII 分词 + 中文 bigram + keyword/whitespace）、高亮切片 |
| `src/venari/models.py` | mapping 校验、文档字段强转（int/float/bool/date） |
| `src/venari/snapshot.py` | 快照创建/校验/恢复、副本重建 |
| `src/venari/security.py` | 密钥摘要、作用域、令牌桶 |
| `src/venari/audit.py` | 审计哈希链（可验证是否被删改） |
| `src/venari/db.py` | SQLite 连接复用、单写锁、schema |
| `src/venari/metrics.py` | Prometheus 文本输出（计数器/直方图/ gauge） |
| `src/venari/cli.py` | `serve` / `seed` / `stats` |
| `src/venari/static/index.html` | 单页控制台（检索、分面、写入、合并、快照、副本状态） |
| `scripts/bench.py` | 批量摄入 + 延迟/吞吐压测 |
| `scripts/scenarios.py` | 27 项故障与并发演练 |

---

## 5. 数据模型

| 表 | 作用 |
| --- | --- |
| `indices` | 索引定义（mapping、settings、状态） |
| `segments` | 段清单（seg_id、所属分片、文档数、体积、层号） |
| `tombstones` | 墓碑（seg_id + doc_num） |
| `docs` | 文档当前版本与删除标记（做乐观并发与幂等） |
| `replog` | 复制日志 / 预写日志（op、doc_id、version、payload、seq） |
| `shards` | 每分片位点（last/checkpoint/applied）与副本暂停标记 |
| `snapshots` | 快照元信息与 manifest 校验和 |
| `apikeys` | 密钥摘要、作用域、吊销状态 |
| `audit` | 审计哈希链（prev_hash + hash） |

段文件格式（gzip JSON）：

```json
{
  "format": 1, "seg_id": "…", "index": "articles", "shard": "shard-0", "level": 0,
  "doc_count": 3,
  "fields": {"title": {"type": "text", "analyzer": "standard", "boost": 2.5}},
  "docs": [{"id": "a-001", "v": 2, "f": {"title": "倒排索引的段式存储"}}],
  "postings": {"title": {"索引": [[0, 1, [3]]]}},
  "docvalues": {"views": [1820]},
  "field_len": {"title": [6]}
}
```

`postings` 里 `[doc_num, tf, positions]`，`positions` 支撑短语查询与高亮。

---

## 6. API

所有 `/v1` 接口需要 `Authorization: Bearer <token>`，首次启动把 admin 令牌写到
`data/admin.token`。作用域：`search:read`、`docs:write`、`index:admin`、`stats:read`。

| 方法 | 路径 | 作用域 | 说明 |
| --- | --- | --- | --- |
| GET | `/healthz` | - | 健康检查 |
| GET | `/metrics` | - | Prometheus 文本 |
| GET | `/v1/whoami` | 任意 | 当前密钥、索引列表、缓存统计 |
| POST | `/v1/indices` | index:admin | 创建索引（mapping + shards/replicas/refresh） |
| GET | `/v1/indices` | search:read | 索引列表 |
| GET | `/v1/indices/{name}` | search:read | 索引定义 |
| DELETE | `/v1/indices/{name}` | index:admin | 删除索引与数据 |
| GET | `/v1/indices/{name}/stats` | stats:read | 分片/副本/段/墓碑/缓存 |
| PUT | `/v1/indices/{name}/docs/{id}?refresh=` | docs:write | 写入/更新（可带 version） |
| DELETE | `/v1/indices/{name}/docs/{id}` | docs:write | 删除（墓碑） |
| GET | `/v1/indices/{name}/docs/{id}` | search:read | 读取已刷新文档 |
| POST | `/v1/indices/{name}/docs/_bulk` | docs:write | 批量写入/删除，逐条返回状态 |
| POST | `/v1/indices/{name}/refresh` | docs:write | 强制刷新可见 |
| POST | `/v1/indices/{name}/search` | search:read | 检索 |
| POST | `/v1/indices/{name}/explain?doc_id=` | search:read | 逐词打分解释 |
| POST | `/v1/indices/{name}/merge` | index:admin | 合并段（`force=true` 合到 1 段） |
| POST/GET | `/v1/indices/{name}/snapshots` | index:admin / stats:read | 创建 / 列出快照 |
| GET | `/v1/indices/{name}/snapshots/{id}/verify` | stats:read | 校验快照完整性 |
| POST | `/v1/indices/{name}/snapshots/{id}/restore` | index:admin | 恢复并重建副本 |
| POST | `/v1/indices/{name}/replicas/{pause|resume}` | index:admin | 暂停/恢复副本追赶 |
| POST | `/v1/keys`、GET `/v1/keys`、DELETE `/v1/keys/{id}` | index:admin | 密钥管理 |
| GET | `/v1/audit`、POST `/v1/audit/verify` | stats:read | 审计链读取与校验 |

创建索引：

```bash
curl -s -X POST localhost:8080/v1/indices \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"articles","settings":{"shards":3,"replicas":1},
       "mapping":{"fields":{
         "title":{"type":"text","boost":2.5},
         "body":{"type":"text"},
         "category":{"type":"keyword"},
         "views":{"type":"int"},
         "published_at":{"type":"date"}},
        "default_fields":["title","body"]}}'
```

检索（含高亮、分面、排序、超时预算）：

```bash
curl -s -X POST localhost:8080/v1/indices/articles/search \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{
  "query": {"bool": {
    "must": [{"match": {"title": {"query": "索引 合并", "operator": "or"}}}],
    "filter": [{"range": {"views": {"gte": 100}}}],
    "should": [{"term": {"category": "存储引擎"}}],
    "must_not": [{"term": {"category": "稳定性"}}]
  }},
  "sort": [{"views": "desc"}],
  "from": 0, "size": 10,
  "highlight": {"fields": ["title", "body"]},
  "aggs": {"cat": {"terms": {"field": "category", "size": 5}},
           "v": {"stats": {"field": "views"}}},
  "timeout_ms": 200,
  "preference": "replica"
}'
```

响应片段：

```json
{
  "took_ms": 2.13, "timed_out": false, "total": 2,
  "hits": [{"_id": "a-001", "_score": 4.26, "_version": 1, "_shard": "shard-1",
            "fields": {"title": "倒排索引的段式存储", "...": "..."},
            "highlight": {"title": ["倒排<em>索引</em>的段式存储"]}}],
  "aggs": {"cat": {"buckets": [{"key": "存储引擎", "count": 2}], "other": 0}},
  "_shards": {"total": 3, "successful": 3, "failed": [], "degraded": [], "n_docs": 20}
}
```

支持的查询节点：`match_all`、`match`（可带 `operator`）、`match_phrase`（`slop`）、
`term`、`terms`、`prefix`、`range`（gte/gt/lte/lt）、`exists`、`bool`
（must/should/must_not/filter/minimum_should_match）。完整参数与错误码见 `docs/api.md`。

---

## 7. 运行

```bash
# 1. 安装
python -m venv .venv
.venv/Scripts/python -m pip install --proxy "" -e ".[dev]"   # Windows
# .venv/bin/python -m pip install -e ".[dev]"                # Linux/macOS

# 2. 写入 20 篇中文演示语料（自动创建 articles 索引，3 分片 1 副本）
.venv/Scripts/python -m venari --data data seed

# 3. 启动（后台线程负责刷新/合并/副本追赶/文件回收）
.venv/Scripts/python -m venari --data data serve --host 127.0.0.1 --port 8080

# 4. 控制台
#    http://127.0.0.1:8080/?token=$(cat data/admin.token)&index=articles&q=索引
```

容器：

```bash
docker compose up -d --build     # 数据卷挂到 ./data，令牌见 data/admin.token
```

> 说明：开发机未安装 Docker，**容器构建路径未实测**；`Dockerfile` 按非 root 用户、
> `VOLUME /data`、`HEALTHCHECK` 规范编写，与本地 `python -m venari serve` 使用同一入口。

Makefile 快捷方式：`make install / test / lint / seed / run / bench / scenarios`。

常用环境变量：`VENARI_DATA`、`VENARI_MEMTABLE_DOCS`、`VENARI_REFRESH_INTERVAL_MS`、
`VENARI_AUTO_MERGE`、`VENARI_DEFAULT_TIMEOUT_MS`、`VENARI_RATE_PER_SEC`、
`VENARI_RATE_BURST`、`VENARI_MAX_REPLICA_LAG`、`VENARI_BOOTSTRAP_KEY`。

---

## 8. 验证结果

### 8.1 测试（141 个，pytest）

```bash
.venv/Scripts/python -m pytest tests
# 141 passed in 5.6s
```

覆盖：分析器/高亮偏移、mapping 校验、DSL 解析与错误码、段构建与合并（墓碑、版本去重、
postings 重映射）、写入语义（版本冲突、bulk 部分失败、未刷新不可见）、检索（权重排序、
全局 IDF、短语 slop、前缀、范围、exists、bool 组合、排序缺失值、聚合截断、explain）、
副本（滞后、暂停陈旧读、恢复追平、延迟降级）、快照（校验、损坏拒绝、恢复回滚）、
API（鉴权/作用域/限流/审计链/指标/控制台）。

### 8.2 故障与并发演练（`scripts/scenarios.py`）

```
27/27 项演练通过
```

包括：未刷新不可检索、外部版本重放拒绝、bulk 逐条状态、只读密钥越权拒绝与吊销即失效、
深分页拒绝、超宽布尔拒绝、副本暂停后延迟上升/读到陈旧/恢复追平、删除后合并不复活、
快照恢复回滚后续写入、损坏快照拒绝恢复、审计链完整、统计与命中数一致、主副本结果集一致。

### 8.3 压测（Windows 单进程，2 万文档，3 分片 + 1 副本）

| 查询 | 命中 | 引擎侧 p50 | 说明 |
| --- | --- | --- | --- |
| `match title=罕见词` | 146 | **0.42 ms** | 高选择性，命中少 |
| `match title=索引` | 3 766 | **2.96 ms** | 中等选择性 |
| `bool must + range filter` | 10 887 | **11.85 ms** | 全量过滤 + 打分 |
| `match body=分片` + 双层聚合 | 18 318 | **17.36 ms** | 全量扫描 + 分面/统计 |

- 摄入：`bulk` 每请求 200 条，2 万文档约 **2 000–3 300 docs/s**（单进程）。
- 刷新 2 万文档：约 6–8 s（构建倒排 + gzip 落盘）。
- 并发：单进程 GIL 下同一查询（1.8 万命中）饱和约 **55 req/s**，8 并发时 p50 131 ms；
  提升方向是减少全量打分（WAND/块跳过）或把分片拆到多进程，而不是加线程。

复现：`make bench`（先 `make run`），或 `python scripts/bench.py --docs 20000`。

---

## 9. 已知限制（刻意的取舍）

1. **单进程**：分片/副本都在同一进程内，是"逻辑分片 + 逻辑副本"，用于验证路由、位点、
   滞后与降级语义，不做跨机 RPC。要做多机只需把 `Shard` 换成远程调用，协调层不用改。
2. **段格式是 gzip JSON**：便于排查与跨版本兼容，牺牲了随机访问；生产规模应换成
   block-compressed postings + skip list，接口（`term_df`/`postings`/`docvalues`）不变。
3. **无同义词/停用词表编辑**：中文走 bigram，单字查询需用 `prefix` 兜底。
4. **mapping 不可原地变更**：字段类型变更需要新建索引重建（README 的演进说明里给了路径）。
5. **令牌桶在进程内**：多实例部署需换成 Redis 原子脚本；密钥摘要与作用域设计可直接复用。
6. **副本读不做强一致校验**：只按 `lag` 阈值降级；需要读己之写时用 `preference=primary`。

---

## 10. 目录结构

```
venari/
├── src/venari/          # 引擎、查询、段、快照、安全、审计、API、CLI、控制台
├── tests/               # 141 个单元/集成测试
├── scripts/             # bench.py（压测）、scenarios.py（27 项演练）
├── docs/                # architecture.md（深入设计）、api.md（接口与错误码）、console.png
├── Dockerfile / docker-compose.yml / Makefile
└── pyproject.toml
```

设计细节与故障复盘见 [`docs/architecture.md`](docs/architecture.md)，接口清单见
[`docs/api.md`](docs/api.md)。

## License

MIT
