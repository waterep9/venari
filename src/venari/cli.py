"""命令行入口：serve / seed / stats。"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from .engine import Runtime
from .config import Settings

ARTICLES = [
    {
        "id": "a-001",
        "fields": {
            "title": "倒排索引的段式存储设计",
            "summary": "把索引切成不可变段，用后台合并替代原地更新",
            "body": "倒排索引一旦支持随机更新，写入放大与锁竞争就会失控。段式存储把每次刷新产出的小索引固定下来，"
                    "查询时并行扫描多个段并在归并阶段统一打分，后台再把小段合并成大段。这样写路径只需要追加，"
                    "读路径用不可变性换取无锁并发。代价是删除只能打墓碑，直到合并时才真正回收空间。",
            "category": "存储引擎",
            "author": "林澈",
            "published_at": "2026-03-02",
            "views": 1820,
            "rating": 4.7,
            "tags": "倒排索引",
        },
    },
    {
        "id": "a-002",
        "fields": {
            "title": "BM25 打分与全局统计量",
            "summary": "为什么分布式检索必须在分片之间共享 IDF",
            "body": "BM25 的核心是词频饱和与文档长度归一，再乘上逆文档频率。如果每个分片各自计算 IDF，"
                    "同一个词在不同分片的权重就不同，跨分片归并 top-k 会出现明显偏差。正确做法是先做一轮"
                    "统计收集，把各段 df 与文档总数汇总成全局统计量，再让每个分片用统一权重打分。",
            "category": "相关性",
            "author": "周予",
            "published_at": "2026-03-11",
            "views": 960,
            "rating": 4.5,
            "tags": "打分",
        },
    },
    {
        "id": "a-003",
        "fields": {
            "title": "中文检索为什么常用二元切分",
            "summary": "无词典依赖的 bigram 方案及其代价",
            "body": "词典分词依赖领域词表，离线部署时维护成本高。二元切分把连续汉字两两成词，"
                    "查询与索引使用同一分析器，短语相邻性依然成立，召回也足够稳定。"
                    "代价是单字查询无法命中正文，需要前缀查询兜底，同时词项数量膨胀约一倍。",
            "category": "文本分析",
            "author": "林澈",
            "published_at": "2026-02-18",
            "views": 2310,
            "rating": 4.8,
            "tags": "分词",
        },
    },
    {
        "id": "a-004",
        "fields": {
            "title": "分片与副本：写入一致性怎么保证",
            "summary": "主分片承接写入，副本按复制日志追赶",
            "body": "分片解决容量与并行度，副本解决可用性与读吞吐。写入只落到主分片，主分片把操作追加到复制日志，"
                    "副本按位点拉取并重放。副本落后时读请求要么降级到主分片，要么带着延迟提示返回，"
                    "绝不能悄悄返回过期数据。位点、检查点与墓碑三者必须一起持久化，否则重启会复活已删除文档。",
            "category": "分布式",
            "author": "程野",
            "published_at": "2026-01-29",
            "views": 3120,
            "rating": 4.9,
            "tags": "复制",
        },
    },
    {
        "id": "a-005",
        "fields": {
            "title": "近实时检索的刷新语义",
            "summary": "写入到可检索之间的那段窗口该如何暴露",
            "body": "搜索引擎通常不是写即可见。文档先进入内存缓冲，刷新后才生成段并对查询可见。"
                    "把这段窗口显式暴露给调用方，比假装强一致更诚实：写入接口返回位点，"
                    "需要立刻可见的调用方主动触发刷新，其余场景交给周期刷新合并吞吐。",
            "category": "存储引擎",
            "author": "周予",
            "published_at": "2026-04-06",
            "views": 780,
            "rating": 4.3,
            "tags": "刷新",
        },
    },
    {
        "id": "a-006",
        "fields": {
            "title": "查询超时与部分结果",
            "summary": "预算耗尽时返回部分命中，而不是整页失败",
            "body": "检索是扇出型请求，任何一个分片变慢都会拖垮整体延迟。给查询设定时间预算，"
                    "在扫描循环里周期检查截止时间，超时后保留已完成分片的结果并在响应里标记 timed_out，"
                    "比直接返回 500 更有用。调用方可以据此降级展示或放宽条件重试。",
            "category": "稳定性",
            "author": "程野",
            "published_at": "2026-04-21",
            "views": 1430,
            "rating": 4.6,
            "tags": "超时",
        },
    },
    {
        "id": "a-007",
        "fields": {
            "title": "聚合与分面：从命中集合到统计视图",
            "summary": "terms 聚合在分片间如何合并",
            "body": "分面统计需要遍历全部命中而不是当前页。每个分片先在本地累计桶计数，"
                    "协调节点再按 key 合并计数并取前 N。因为只传桶而不是文档，网络开销可控；"
                    "但桶的基数过高时要做截断，否则合并阶段会成为新的瓶颈。",
            "category": "查询能力",
            "author": "苏晚",
            "published_at": "2026-05-09",
            "views": 654,
            "rating": 4.2,
            "tags": "聚合",
        },
    },
    {
        "id": "a-008",
        "fields": {
            "title": "高亮片段的偏移量陷阱",
            "summary": "归一化文本后再切片，否则高亮会错位",
            "body": "高亮依赖分析器给出的字符偏移。如果分析前做了 Unicode 归一化，偏移量对应的是归一化后的文本，"
                    "再用它去切原始字符串就会出现错位甚至越界。正确做法是让分析器与切片使用同一份文本，"
                    "并在片段拼接时按合并后的区间一次性替换。",
            "category": "文本分析",
            "author": "苏晚",
            "published_at": "2026-05-27",
            "views": 512,
            "rating": 4.1,
            "tags": "高亮",
        },
    },
    {
        "id": "a-009",
        "fields": {
            "title": "快照恢复：先校验再覆盖",
            "summary": "文件级备份必须带校验和",
            "body": "快照最容易出问题的地方不是备份，而是恢复。半份数据恢复出来的索引能启动、能查询，"
                    "却静默丢文档。因此每个段文件记录 sha256，manifest 再整体校验一次，"
                    "任何一个块不匹配就拒绝恢复。恢复后重置复制位点，避免副本重放旧日志把数据改回去。",
            "category": "可靠性",
            "author": "程野",
            "published_at": "2026-06-14",
            "views": 890,
            "rating": 4.4,
            "tags": "快照",
        },
    },
    {
        "id": "a-010",
        "fields": {
            "title": "段合并策略：分层还是按大小",
            "summary": "分层合并用写放大换查询稳定性",
            "body": "段数量越多，单次查询要打开的段就越多，尾延迟越差。分层合并把大小相近的段归到一层，"
                    "同层达到阈值就合并升层，写放大是对数级的。强制合并可以把段数压到 1，"
                    "适合索引冻结或大批量导入之后执行。",
            "category": "存储引擎",
            "author": "林澈",
            "published_at": "2026-07-01",
            "views": 1120,
            "rating": 4.5,
            "tags": "合并",
        },
    },
    {
        "id": "a-011",
        "fields": {
            "title": "乐观并发：用版本号替代分布式锁",
            "summary": "外部版本号让写入既可重试又可幂等",
            "body": "文档写入携带版本号，服务端只接受严格递增的版本，冲突直接返回当前版本。"
                    "调用方据此重试或放弃，服务端不需要维护锁。重放同一个版本会得到冲突而不是重复写入，"
                    "天然具备幂等性，也避免了消息重复投递造成的重复计数。",
            "category": "分布式",
            "author": "周予",
            "published_at": "2026-07-19",
            "views": 1670,
            "rating": 4.6,
            "tags": "并发",
        },
    },
    {
        "id": "a-012",
        "fields": {
            "title": "检索服务的限流与配额",
            "summary": "按密钥做令牌桶，按索引做容量边界",
            "body": "检索是读多写少的场景，限流重点在查询侧。按密钥维度做令牌桶，"
                    "让单个调用方打不满整个集群；按索引维度限制分页窗口与子句数量，"
                    "防止深分页与超宽布尔查询造成长尾。限流拒绝要返回可重试时间，而不是笼统的 429。",
            "category": "稳定性",
            "author": "苏晚",
            "published_at": "2026-08-05",
            "views": 1340,
            "rating": 4.3,
            "tags": "限流",
        },
    },
    {
        "id": "a-013",
        "fields": {
            "title": "中文短语查询的相邻性判定",
            "summary": "用位置列表做贪心匹配，slop 控制允许间隔",
            "body": "短语查询先取各词项的位置列表，再按顺序贪心寻找递增位置，允许 slop 个间隔。"
                    "二元切分下四字短语会展开成三个词项，只要位置连续即可判定命中。"
                    "slop 越大召回越高，但误匹配也越多，通常只在小范围内放开。",
            "category": "查询能力",
            "author": "林澈",
            "published_at": "2026-08-22",
            "views": 730,
            "rating": 4.0,
            "tags": "短语",
        },
    },
    {
        "id": "a-014",
        "fields": {
            "title": "索引 schema 演进的两条路",
            "summary": "重建索引还是双写迁移",
            "body": "字段类型变更无法原地完成。要么新建索引双写一段时间再切换别名，要么离线重建后整体替换。"
                    "前者对在线服务友好但需要处理双写期间的一致性，后者简单但要求可接受一段时间的读旧数据。"
                    "无论哪条路，都要先把别名与路由层做好，否则切换会变成停机操作。",
            "category": "演进",
            "author": "程野",
            "published_at": "2026-09-10",
            "views": 980,
            "rating": 4.4,
            "tags": "schema",
        },
    },
    {
        "id": "a-015",
        "fields": {
            "title": "把检索指标接进 Prometheus",
            "summary": "延迟直方图比平均值更能说明问题",
            "body": "平均值会掩盖长尾。检索延迟要按分位数观察，直方图分桶覆盖 1ms 到 5s，"
                    "同时记录超时次数、段数量、副本延迟与合并失败次数。副本延迟是复制健康的先行指标，"
                    "它先劣化，随后才是读请求的陈旧数据投诉。",
            "category": "可观测性",
            "author": "苏晚",
            "published_at": "2026-09-28",
            "views": 1180,
            "rating": 4.5,
            "tags": "指标",
        },
    },
    {
        "id": "a-016",
        "fields": {
            "title": "为什么删除文档要打墓碑",
            "summary": "不可变段无法原地删，只能延迟回收",
            "body": "段一旦写成就不可变，删除只能记录「这个段里的第 N 篇文档已删除」。"
                    "查询时过滤墓碑，合并时丢弃被标记的文档并真正释放空间。"
                    "墓碑表必须与段清单一起持久化，否则重启后已删除文档会重新出现。",
            "category": "存储引擎",
            "author": "周予",
            "published_at": "2026-10-12",
            "views": 845,
            "rating": 4.2,
            "tags": "删除",
        },
    },
    {
        "id": "a-017",
        "fields": {
            "title": "相关性调优：字段权重与短语加成",
            "summary": "标题命中应当显著高于正文命中",
            "body": "字段权重是最直接的调优手段，标题给 2 到 3 倍权重通常就能显著改善排序。"
                    "短语命中再加成，可以压制那些词都出现但顺序散乱的文档。"
                    "调优必须有评测集，否则只是把一批查询修好、把另一批弄坏。",
            "category": "相关性",
            "author": "林澈",
            "published_at": "2026-10-30",
            "views": 1520,
            "rating": 4.7,
            "tags": "调优",
        },
    },
    {
        "id": "a-018",
        "fields": {
            "title": "副本读的取舍：吞吐换新鲜度",
            "summary": "把延迟暴露给调用方，而不是隐藏",
            "body": "副本读能线性扩展查询吞吐，但会读到落后的数据。把副本延迟作为响应字段返回，"
                    "让调用方自己决定是否接受；当延迟超过阈值时自动降级到主分片，"
                    "并在响应里标注降级分片。隐藏延迟等于把不确定性留给用户。",
            "category": "分布式",
            "author": "程野",
            "published_at": "2026-11-08",
            "views": 1010,
            "rating": 4.4,
            "tags": "副本",
        },
    },
    {
        "id": "a-019",
        "fields": {
            "title": "索引冻结与只读模式",
            "summary": "冷数据强制合并后转只读，省内存也稳延迟",
            "body": "历史索引不再写入时，可以强制合并成单段并转只读，查询只需打开一个段，"
                    "段缓存命中率也会提高。只读模式同时关掉刷新与合并的后台任务，"
                    "避免无意义的 CPU 消耗。代价是无法再接受写入，需要显式解冻。",
            "category": "运维",
            "author": "苏晚",
            "published_at": "2026-11-21",
            "views": 640,
            "rating": 4.1,
            "tags": "只读",
        },
    },
    {
        "id": "a-020",
        "fields": {
            "title": "从查询日志反推索引设计",
            "summary": "真实查询分布决定了字段与分片的选择",
            "body": "索引设计不该拍脑袋。把查询日志按字段使用频率、过滤条件、排序字段统计一遍，"
                    "能看出哪些字段需要 docvalues、哪些字段该合并、哪些查询根本用不上索引。"
                    "持续观察慢查询，比一次性压测更接近真实负载。",
            "category": "运维",
            "author": "周予",
            "published_at": "2026-11-30",
            "views": 720,
            "rating": 4.3,
            "tags": "运维",
        },
    },
]


def seed(runtime: Runtime, index_name: str = "articles") -> dict:
    if index_name in runtime.engines:
        engine = runtime.get(index_name)
    else:
        mapping = {
            "fields": {
                "title": {"type": "text", "analyzer": "standard", "boost": 2.5},
                "summary": {"type": "text", "analyzer": "standard", "boost": 1.2},
                "body": {"type": "text", "analyzer": "standard"},
                "category": {"type": "keyword"},
                "author": {"type": "keyword"},
                "tags": {"type": "keyword"},
                "published_at": {"type": "date"},
                "views": {"type": "int"},
                "rating": {"type": "float"},
            },
            "default_fields": ["title", "summary", "body"],
        }
        engine = runtime.create_index(index_name, mapping, {"shards": 3, "replicas": 1})
    items = [{"id": doc["id"], "fields": doc["fields"]} for doc in ARTICLES]
    engine.bulk(items, refresh=False)
    engine.refresh()
    return {"index": index_name, "docs": len(items)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="venari", description="Venari 分布式检索服务")
    parser.add_argument("--data", default=os.environ.get("VENARI_DATA", "data"))
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="启动 HTTP 服务")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8080)
    serve.add_argument("--reload", action="store_true")

    seed_cmd = sub.add_parser("seed", help="写入演示语料")
    seed_cmd.add_argument("--index", default="articles")

    sub.add_parser("stats", help="打印索引统计")

    args = parser.parse_args(argv)
    import dataclasses
    settings = dataclasses.replace(Settings.from_env(), data_dir=Path(args.data))

    if args.command == "serve":
        import uvicorn
        os.environ["VENARI_DATA"] = str(args.data)
        uvicorn.run("venari.api:create_app", factory=True, host=args.host, port=args.port,
                    reload=args.reload, log_level="info")
        return 0

    runtime = Runtime(settings)
    runtime.bootstrap()
    if args.command == "seed":
        settings.data_dir.mkdir(parents=True, exist_ok=True)
        result = seed(runtime, args.index)
        print(json.dumps(result, ensure_ascii=False))
        return 0

    if args.command == "stats":
        runtime.bootstrap()
        for name in sorted(runtime.engines):
            engine = runtime.engines[name]
            stats = engine.stats()
            print(json.dumps({"index": name, "docs": stats["docs"],
                              "segments": stats["segments"],
                              "shards": len(stats["shards"])}, ensure_ascii=False))
        return 0
    return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
