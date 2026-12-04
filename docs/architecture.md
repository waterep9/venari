# 架构说明

本文记录 Venari 的内部结构、关键不变量、并发模型，以及开发过程中真实踩到的坑。
读者假定已经读过 README 的架构分层。

---

## 1. 目标与非目标

**目标**

- 单进程可运行、无外部中间件依赖，能在一台开发机上完整演示写入→刷新→检索→合并→备份→恢复。
- 把检索系统的核心机制（倒排、BM25、段、墓碑、分片、副本、快照）做成可读、可测试的代码。
- 任何"会出事"的路径都有明确的安全行为：超时给部分结果、副本落后给降级、快照损坏拒绝恢复。

**非目标**

- 不做跨机 RPC 与真正的分布式协调（Raft 选主、跨节点复制）。
- 不追求亿级文档的查询性能；当前实现是"全量打分 + 归并"，没有 WAND/块跳过。

---

## 2. 写入路径

```
client ──PUT /docs/{id}──▶ API(鉴权/docs:write)
                              │
                              ▼
                   IndexEngine.index_document
                     ① mapping.normalize_doc   字段强转与体积校验
                     ② shard = hash(doc_id) % shards
                     ③ 加锁：engine.lock → shard.lock → db.write()
                        ├─ SELECT docs.version          乐观并发检查
                        ├─ shard.apply_index()          写 memtable + 给旧副本打墓碑
                        ├─ INSERT replog(seq)           预写日志（持久化边界）
                        └─ UPSERT docs(version, deleted)
                     ④ 返回 {result, version, seq}
```

不变量：

1. **复制日志是持久化边界**。进程崩溃时，memtable 里未落段的内容可以丢，但 `replog`
   已经提交的条目必须在重启后重放回来。
2. **同一 doc_id 在任一分片内最多有一份"活"的内容**：更新时给所有含该 id 的段打墓碑，
   新内容进 memtable，因此不会出现新旧版本同时被检索到。
3. **`docs.version` 单调递增**。外部版本必须严格大于当前版本，否则 409。

### 2.1 为什么 bulk 是单事务

早期 `bulk` 逐条调用 `index_document`，每条一次 `COMMIT`。SQLite 在 WAL 下每条提交都要
fsync，2 万文档耗时 17 s。改成"一个事务 + 每条一个 `SAVEPOINT`"后：

- 单个 `COMMIT`，写放大从 O(n) 次 fsync 降到 1 次；
- 单条失败只回滚到该条的保存点，返回值仍是逐条状态（`200/400/409`）；
- 多分片批量写入按分片名排序加锁，避免与刷盘线程形成锁环。

2 万文档（200/批）实测约 2 000–3 300 docs/s。

### 2.2 刷新与可见性

```
memtable ≥ VENARI_MEMTABLE_DOCS   或   距上次写入 ≥ refresh_interval
        │
        ▼
Shard.flush():  memtable → build_segment → gzip 落盘 → INSERT segments
                → 更新 shards.checkpoint_seq = applied_seq
                → 清空 memtable（查询立即可见新段）
```

`checkpoint_seq` 与 `applied_seq` 的区别很关键：前者是"已经进段的位点"，后者是"已经应用到
内存的位点"。重启时从 `max(applied_seq, checkpoint_seq)` 之后重放，既不会重复应用，也不会漏。

---

## 3. 读路径

```
POST /search
  │ ① parse_search_request：DSL 校验（字段类型、子句数、boost、分页窗口、聚合字段）
  │ ② _select_shards：primary 或 replica（按 lag 阈值降级，返回 degraded 列表）
  │ ③ 每分片 snapshot()：锁内拷贝段列表 + 墓碑冻结集合
  │ ④ gather_df：对查询涉及的 (field, term) 汇总所有段的 df，N = 各段活文档数之和
  │ ⑤ 每分片 evaluate()：用全局 idf 打分，过滤墓碑，取前 from+size
  │ ⑥ 全局归并（heap）→ 切片 → 高亮 / explain / 聚合合并
  ▼
{ took_ms, timed_out, total, hits, aggs, _shards }
```

### 3.1 BM25

对每个词项：

```
idf = ln(1 + (N - df + 0.5) / (df + 0.5))
score = boost_field * boost_clause * idf * tf*(k1+1) / (tf + k1*(1 - b + b*dl/avgdl))
k1 = 1.2, b = 0.75
```

实现上把与文档无关的因子提到循环外（`weight = boost*idf*(k1+1)`），热路径只做一次乘法与
一次除法——这是把单次查询从 ~35 ms 压到 ~25 ms 的主要手段。

### 3.2 为什么必须全局统计

设分片 A 只有 100 篇文档、"缓存"出现 5 次；分片 B 有 10 000 篇、"缓存"出现 800 次。
若各自算 idf，A 中该词权重远高于 B，跨分片合并时 A 的短文档会不合理地压过 B 的相关文档。
全局 df 让同一词项在所有分片权重一致，归并才有意义。

### 3.3 排序与分页

- 默认按 `_score` 倒序，用元组 `(-score, doc_id)` 建大小为 `from+size` 的堆，避免为每个命中
  构造对象；`doc_id` 作为 tie-break 保证结果稳定可复现。
- 自定义排序走比较器（`_comparator`），缺失值一律排在最后，无论升降序。
- `from + size` 上限默认 10 000，防止深分页把内存打爆。

### 3.4 聚合

聚合在分片内累计（`TermsState` / `StatsState`），协调层按 key 合并计数后取前 N。
只传桶不传文档，网络/内存开销可控；但桶基数过高必须截断，否则合并阶段成为瓶颈
（`other` 字段报告被截断的桶数）。

### 3.5 高亮

分析器返回 token 的 `(term, position, start, end)`；高亮先用同一分析器找出命中 token 的字符区间，
合并重叠区间，再按区间切片并包裹标签。**必须先做 Unicode NFKC 归一化再切片**，否则偏移量
对应的是归一化文本，切原文会错位——这是开发中修掉的一个真实缺陷。

---

## 4. 段与合并

### 4.1 段文件

```
data/segments/<index>/<shard>/<seg_id>.seg.gz
  { format, seg_id, shard, level, doc_count, fields, docs, postings, docvalues, field_len }
```

- `docs[i] = {id, v, f}`，`i` 即 doc_num。
- `postings[field][term] = [[doc_num, tf, positions], ...]`
- `docvalues[field][doc_num] = value|null`，与 doc_num 严格对齐（缺值写 `null`，
  这是早期版本的一个 bug：漏字段导致整列错位）。
- 解析结果进 `SegmentCache`（LRU 96），查询热路径不重复解压。

### 4.2 合并策略

分层（tiered）：段按 `level` 分组，同层达到 `merge_min_segments`（默认 3）就合并成 `level+1`，
单次最多合并 `merge_max_segments`（默认 12）个。`force=true` 则把所有段合成一个。

合并时必须同时做三件事，缺一不可：

1. 丢弃墓碑文档；
2. 同一 `doc_id` 只保留版本最高的一份（旧版本可能还躺在别的段里）；
3. 把 postings / docvalues / field_len 的 doc_num 重映射到新段下标。

> 踩坑：最初把"该 doc_id 在所有段中的出现"都映射到同一个新下标，导致同一文档在合并后
> 出现两条 posting、`df` 翻倍、分数虚高。正确做法是**只映射被选中的那一份**，其余丢弃。

### 4.3 文件回收

合并会产出待删文件。同步 `unlink` 在合并 20 个段时会造成元数据尖刺，也容易被外部清理守卫
拦截；因此删除请求进入 `Runtime.schedule_delete` 队列，后台每轮最多回收 24 个文件。

---

## 5. 分片与副本

### 5.1 路由

`blake2b(doc_id, digest_size=8) % shards`。稳定、无状态、跨进程一致；测试里验证了
300 个 id 在 3 分片上的分布与幂等性。

### 5.2 复制

```
primary:  replog(seq++) ──────────────┐
replica:  applied_seq ──拉取 seq>applied_seq──▶ memtable → flush → 自己的段
```

- 副本有独立的段文件与墓碑（seg_id 不同），因此副本查询与主分片走同一套代码。
- `lag = primary.last_seq - replica.applied_seq` 暴露在 `/stats` 与 Prometheus。
- 暂停副本（`/replicas/pause`）只停止追赶，**不影响读选择**：读侧只看 lag 是否超阈值，
  否则"暂停副本"就等价于"摘除副本读流量"，演练里就观测不到陈旧读了。

### 5.3 降级

`preference=replica` 时逐个检查副本，`lag <= VENARI_MAX_REPLICA_LAG` 才使用，
否则该分片读主分片并在 `_shards.degraded` 中列出。宁可多读一次主分片，也不静默返回过期数据。

### 5.4 重启恢复

启动时按 `max(applied_seq, checkpoint_seq)` 之后重放 `replog`。重放**不是简单覆盖 memtable**：
同一 doc_id 的旧版本可能已在段里，必须同时打墓碑，否则重启后旧版本会复活。

---

## 6. 快照与恢复

### 6.1 内容

只包含**主分片**的段文件 + 墓碑 + 位点：

```json
{"format": 2, "snap_id": "...", "primary_only": true,
 "shards": [{"shard": "shard-0", "segments": [{"seg_id": "...", "file": "shard-0/xxx.seg.gz",
             "sha256": "...", "doc_count": 12, "level": 1}],
             "tombstones": {"seg": [3, 7]}, "checkpoint_seq": 42, "last_seq": 57,
             "live_docs": 10}],
 "docs": 10}
```

`checksum` = manifest 的 sha256，另存 `snapshots` 表。

### 6.2 恢复流程

1. 全量校验（manifest 校验和 → 每个段文件 sha256），任何一块不符直接 400 `snapshot_corrupt`。
2. 逐主分片：清空现有段（文件进回收队列）→ 复制快照文件 → 重建段清单与墓碑。
3. 删除该分片在快照之后的 `replog` 条目，重置 `last_seq/checkpoint_seq/applied_seq`：
   位点回退后若残留日志，会撞唯一键，或者把已回滚的写入又重放回来。
4. 用主分片段重建副本（新 seg_id，墓碑一并复制）。
5. 重建 `docs` 版本表（从段内容推导每个 doc_id 的最高版本）。

### 6.3 踩坑记录：副本不能进快照

最初快照把副本也一起拷贝。问题在于副本可能恰好落后：快照把"主分片有 3 篇、副本有 4 篇
（其中 1 篇已被删除但副本还没重放删除）"这种瞬时状态固化进了备份。恢复后主副永久漂移，
表现为"主分片 4 条命中、副本 7 条命中"。

修复不是"恢复后修复副本"，而是**从设计上不让副本进快照**：副本是派生数据，
恢复时用主分片重建，天然一致，快照体积还减半。

---

## 7. 并发与锁

锁顺序（全局唯一）：

```
engine.lock  →  shard.lock  →  db.write_lock(SQLite BEGIN IMMEDIATE)
```

- 写路径：`engine.lock` → 目标 `shard.lock` → 事务。
- 刷盘：`shard.lock` → 事务；不持 `engine.lock`，因此可与其它分片的写入并行。
- 合并：`shard.lock` → 事务。
- 副本追赶：`replica.lock` → 事务。
- bulk：`engine.lock` → 多个 `shard.lock`（按 key 排序）→ 一个事务。

> 踩坑：早期写路径是 `engine.lock → 事务 → shard.lock`，而刷盘是 `shard.lock → 事务`，
> 形成经典锁环，压力下会死锁。修正顺序后所有路径统一为"先分片后数据库"。

读路径不加 `engine.lock`：`Shard.snapshot()` 在分片锁内拷贝段列表与墓碑集合（`frozenset`），
之后完全无锁扫描。这让查询与写入、合并可以并发进行。

---

## 8. 查询预算与降级

- `timeout_ms` 被截断到 `VENARI_MAX_TIMEOUT_MS`；`EvalContext.check()` 在布尔求值与段循环里
  周期检查，超时抛 `QueryTimeout`。
- 协调层捕获后把该分片计入 `_shards.failed`，继续处理其它分片，最终 `timed_out=true`，
  HTTP 仍是 200。调用方可据此降级展示或放宽条件重试。
- 单分片异常（损坏、意外错误）同样只影响该分片，不拖垮整次查询。

---

## 9. 安全模型

- 密钥只在创建时返回一次，库里存 `sha256` 摘要；泄露元数据库也无法重放。
- 四个作用域：`search:read` / `docs:write` / `index:admin` / `stats:read`，端点显式声明。
- 令牌桶按密钥维度限流，拒绝时返回 `retry_after_s`。
- 审计链：`hash = sha256(prev_hash + canonical(entry))`，`/v1/audit/verify` 可发现删改。
- 请求体积：单文档 ≤ 2 MiB、单字段 ≤ 200 000 字符、bulk ≤ 1000 条、子句 ≤ 256、
  `from+size` ≤ 10 000、聚合 ≤ 16 个、高亮标签 ≤ 32 字符。

---

## 10. 可观测性

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `venari_http_requests_total` | counter | 请求总数 |
| `venari_http_duration_milliseconds` | histogram | 请求耗时（含中间件） |
| `venari_search_total` / `_timeout_total` | counter | 查询数 / 超时数 |
| `venari_search_duration_milliseconds` | histogram | 引擎侧查询耗时 |
| `venari_docs_indexed_total` / `_deleted_total` / `_flushed_total` | counter | 写入与落段 |
| `venari_segments_created_total` / `_merges_total` | counter | 段生命周期 |
| `venari_replica_entries_total` | counter | 副本重放条数 |
| `venari_snapshots_created_total` / `_restored_total` | counter | 快照 |
| `venari_segment_missing_total` | counter | 段文件丢失（启动巡检） |
| `venari_merge_failures_total` / `venari_maintenance_errors_total` | counter | 后台异常 |

`/stats` 额外给出每分片的 `segments / docs / memtable_docs / tombstones / last_seq /
checkpoint_seq / applied_seq`，以及副本的 `lag / paused`、段缓存的 `hits/misses`。

---

## 11. 故障模式速查

| 症状 | 可能原因 | 检测 | 处置 |
| --- | --- | --- | --- |
| 写入成功但搜不到 | 未刷新（NRT 语义） | `stats.memtable_docs > 0` | `POST /refresh` 或等待自动刷新 |
| 写入 409 | 外部版本不大于当前版本 | 响应 `current_version` | 用更大版本或省略 version |
| 读副本数据偏旧 | 副本 lag 大 | `/stats` 的 `lag`、`degraded` | 等追赶；或 `preference=primary` |
| 查询变慢、段数暴涨 | 高频刷新/小批量写入 | `stats.segments` | `POST /merge`，或调大 memtable |
| 命中数比预期多 | 旧版本未打墓碑 / 副本未应用删除 | 主副本 `docs` 对比 | 触发合并；检查 replog |
| 恢复报 `snapshot_corrupt` | 段文件被篡改/截断 | `/snapshots/{id}/verify` | 换快照，勿强行恢复 |
| 合并报 500 且服务退出 | 一次性删除文件过多被外部守卫拦截 | 进程退出日志 | 已改为延迟批量回收 |
| 429 | 令牌桶耗尽 | `retry_after_s` | 退避重试或提升配额 |

---

## 12. 性能分析与后续优化

实测（2 万文档、3 分片、单进程）：引擎侧 p50 从 0.42 ms（146 命中）到 17.4 ms（1.8 万命中 + 聚合），
基本是 `命中数 × 每文档打分成本`。每文档约 0.9–1.0 µs，符合纯 Python 字典操作的开销。

单进程吞吐约 55 req/s（1.8 万命中的查询），瓶颈是 GIL 下的 CPU，而非磁盘或 HTTP：

- `evaluate` 与 `_score_postings` 占了 65% 的剖析时间；
- 堆归并、聚合、hits 构造合计不到 10%；
- HTTP 层（鉴权 + 序列化）约 2–3 ms/请求。

优化路径按收益排序：

1. **WAND / 块级跳过**：只对有希望进 top-k 的文档打分，把全量扫描降为选择性扫描。
2. **内存友好的 posting 布局**：`array('i')` 平铺替代 list-of-list，减少对象开销与 GC 压力。
3. **分片多进程**：把 `Shard` 抽成接口，协调层走本地 RPC，可线性扩展 CPU。
4. **向量化补充召回**：在倒排之外挂一层向量检索，做混合排序（当前不在范围内）。

---

## 13. 演进路线

- v0.2：mapping 变更（别名 + 双写迁移）、`_analyze` 调试接口、同义词/停用词热更新。
- v0.3：段格式 v2（block postings + skip list）、WAND。
- v0.4：分片远程化（gRPC）+ 主分片故障切换（租约/心跳）。
- v0.5：混合检索（BM25 + 向量召回 + 学习排序接口）。
