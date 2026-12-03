#!/usr/bin/env python3
"""dldb 现状表模型复现脚本（供 Doris 建库分析使用）。

基于 wt-data-platform-sdk **master** 分支整理（2026-12），自包含：
只依赖 dldb + pyarrow，不依赖 wt-sdk 包。内联了全部 schema / 分区 / 索引定义，
与 master 代码中的以下文件一一对应：
  - wt_sdk/core/schemas.py                (landing / serving)
  - wt_sdk/core/evaluation_env_schema.py  (env)
  - wt_sdk/trajectory_stats/schemas.py    (session_metrics / category_stats)

== 现状存储布局（仅供参考，本脚本把所有表建到 --db-uri 指定的同一个 DB）==
  wt_landing                     GPFS 热层目录（本地路径，无 storage_options）
  wt_env_config                  GPFS 独立目录（env 专用 DB）
  wt_serving                     S3: s3://wt-data-platform
  wt_session_trajectory_metrics  S3: 与 serving 同 DB
  wt_category_trajectory_stats   S3: 与 serving 同 DB

== dldb 表模型与 Doris 对照时的要点 ==
  1. HASH 分区：dldb 把一张逻辑表拆成 N=128 个物理 bucket（每个 bucket 一张
     独立 Lance 表），写入方按 stable_hash(分区列) % 128 路由。Doris 侧对应
     DISTRIBUTED BY HASH(...) BUCKETS n，但 hash 路由由 Doris 自动完成。
  2. 索引：dldb 的标量索引是**按物理 bucket、在数据写入后**创建的（每日维护
     脚本补齐缺失索引并追平未索引行）。空表没有任何 bucket，因此本脚本建表后
     仅对"已物化 bucket"建索引（新表通常跳过，属预期行为）。Doris 侧排序键/
     前缀索引随写入自动维护，无此概念。
  3. upsert match keys：dldb upsert 按 match keys 合并（后写覆盖先写），
     insert_missing=False 时只更新已存在行、未提供列不变、不插入新行。
     Doris 侧对应 Unique Key MoW（部分列更新注意不存在 key 的行为差异：
     Doris 默认对不存在 key 插入新行，与我们 insert_missing=False 的
     "丢弃不插入"语义不同，需要单独确认）。
  4. large_string 列均为不透明 JSON 字符串（SDK 不做结构化校验），Doris 侧
     可映射为 STRING 或 JSON 类型；其中 messages/response 等可达 MB 级。

== 逐表 Doris 建表映射建议 ==
  upsert_keys 即 Doris UNIQUE KEY 列；Doris 中 UNIQUE KEY 列同时是排序键
  （前缀索引按最左前缀生效，列顺序即下方声明顺序），分桶由 Doris 自动路由。

  wt_landing
    UNIQUE KEY(job_id, id)
    DISTRIBUTED BY HASH(sub_job_id)   -- 现状对应；可选优化：HASH(job_id, session_id)
                                      -- 联合 hash 摊开单 job 热写（推荐压测对比）
  wt_serving
    UNIQUE KEY(job_id, id)
    DISTRIBUTED BY HASH(job_id)       -- 现状对应；联合 hash 同上可选
  wt_env_config
    UNIQUE KEY(env_id)
    DISTRIBUTED BY HASH(job_id)
    注意：排序键最左列为 env_id，按 job_id 的查询用不上前缀索引，
    需评估是否为 job_id 建 BloomFilter/调整模型。
  wt_session_trajectory_metrics
    UNIQUE KEY(job_id, session_id)
    DISTRIBUTED BY HASH(job_id)
  wt_category_trajectory_stats
    UNIQUE KEY(dataset, harness, model, task_type, level)
    现状无分区；Doris 表必须分桶，可按 UNIQUE KEY 列 hash、小桶数即可。

用法：
  # 只打印五张表的完整模型（schema/分区/索引/upsert keys），不连库：
  python create_tables.py --dry-run

  # 在指定 DB 中建表（本地路径或 s3://...）：
  python create_tables.py --db-uri /tmp/dldb-model-repro
  python create_tables.py --db-uri s3://your-bucket/model-repro

  # 只建部分表：
  python create_tables.py --db-uri ... --tables wt_landing wt_serving

S3 连接通过环境变量配置（本地路径不需要）：
  AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
  WT_SDK_S3_ENDPOINT（或 AWS_ENDPOINT_URL_S3 / AWS_ENDPOINT_URL）
"""

import argparse
import os
import sys
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

import pyarrow as pa

# ==============================================================================
# Schema 定义
# ==============================================================================

# 大 JSON payload 列统一使用 large_string（64-bit offset，无 2GiB 单列上限）
JSON_STRING_TYPE = pa.large_string()

# SERVING_SCHEMA = LANDING_SCHEMA
_BASE_FIELDS = [
    # --- 基础标识 ---
    pa.field('dataset_type', pa.string(), nullable=False),
    pa.field('dt', pa.string(), nullable=False),
    pa.field('id', pa.string(), nullable=False),
    pa.field('session_id', pa.string(), nullable=True),
    pa.field('created_at', pa.int64(), nullable=False),
    pa.field('source_updated_at', pa.int64(), nullable=False),
    pa.field('serving_updated_at', pa.int64(), nullable=True),

    # --- RL 核心 ---
    pa.field('step_id', pa.int32()),
    pa.field('is_terminal', pa.bool_()),
    pa.field('env_id', pa.string(), nullable=True),
    # job_id = 完整任务 id（用户可见）；sub_job_id = 应用层写分片 id。
    # 非拆分任务 sub_job_id = job_id；拆分任务为 "{job_id}#{random suffix}"，
    # 各 worker 写不同 sub_job_id，落到不同 HASH bucket，避免写冲突。
    pa.field('job_id', pa.string(), nullable=True),
    pa.field('sub_job_id', pa.string(), nullable=True),
    pa.field('is_truncated', pa.bool_(), nullable=True),

    # --- 评分 ---
    pa.field('step_reward', pa.float32()),
    pa.field('reward', pa.float32()),

    # --- Payload（不透明 JSON 字符串，messages/response 可达 MB 级）---
    pa.field('messages', JSON_STRING_TYPE),
    pa.field('response', JSON_STRING_TYPE),
    pa.field('chosen_trace', JSON_STRING_TYPE),
    pa.field('rejected_trace', JSON_STRING_TYPE),

    # --- 答案与文本 ---
    pa.field('ground_truth_answer', pa.string()),
    pa.field('reference_answer', pa.string()),
    pa.field('search_text', pa.string()),  # ETL 聚合全文，包含匹配查询（LIKE '%kw%'）

    # --- Meta ---
    pa.field('agent_model', pa.string()),
    pa.field('env_name', pa.string()),
    pa.field('is_session_completed', pa.bool_()),
    pa.field('is_trainable', pa.bool_()),
    pa.field('meta_json', JSON_STRING_TYPE),
    pa.field('tags', pa.list_(pa.string())),

    # --- 资产清单（ingest 阶段生成的大对象清单）---
    pa.field('blob_manifest', pa.list_(pa.string())),

    # --- 2026.10 schema evolution v2 新增（全部 nullable）---
    pa.field('gateway_metrics', JSON_STRING_TYPE),  # 网关侧指标（耗时/token 等）
    pa.field('job_name', pa.string(), nullable=True),  # 展示名（job_id 不可变，改名走这里）
    pa.field('eval', JSON_STRING_TYPE),
    pa.field('dataset', JSON_STRING_TYPE),
    pa.field('role', pa.string(), nullable=True),
    pa.field('harness', pa.string(), nullable=True),
    pa.field('training_results', JSON_STRING_TYPE),  # 仅 serving 写入
    pa.field('analysis', JSON_STRING_TYPE),          # 仅 serving 写入
    pa.field('weight_version', pa.int64(), nullable=True),
    pa.field('group_id', pa.string(), nullable=True),  # 一次 rollout 分组
    pa.field('tokens_info', JSON_STRING_TYPE),
]

LANDING_SCHEMA = pa.schema(_BASE_FIELDS)
SERVING_SCHEMA = LANDING_SCHEMA  # 与 landing 完全相同

# env 配置表（一行一个环境；id 为应用层分配的自增 id：全表读 max(id)+1）
EVALUATION_ENV_SCHEMA = pa.schema([
    pa.field('id', pa.int64(), nullable=False),
    pa.field('env_id', pa.string(), nullable=False),   # 环境 UUID，upsert match key
    pa.field('job_id', pa.string(), nullable=False),
    pa.field('group_id', pa.string(), nullable=True),
    pa.field('finished', pa.bool_(), nullable=False),
    pa.field('env_name', pa.string(), nullable=False),
    pa.field('env_params', pa.string(), nullable=True),   # JSON 字符串
    pa.field('image', pa.string(), nullable=True),
    pa.field('created_at', pa.int64(), nullable=False),
    pa.field('sub_job_ids', pa.string(), nullable=True),  # JSON 字符串数组，拆分任务的写分片列表
    pa.field('description', pa.string(), nullable=True),
    pa.field('primary_category', pa.string(), nullable=True),
    pa.field('secondary_category', pa.string(), nullable=True),
    pa.field('env_meta_data', pa.string(), nullable=True),
    pa.field('is_successed', pa.bool_(), nullable=True),
])

# trajectory stats 两张表：指标名固定三个，每个指标展开为多列
_METRIC_NAMES = ("total_tokens", "total_steps", "tool_calls")

# session 级轨迹指标：一行 = (job_id, session_id)，由 serving 表聚合而来
SESSION_TRAJECTORY_METRICS_SCHEMA = pa.schema(
    [
        pa.field("job_id", pa.string(), nullable=False),
        pa.field("session_id", pa.string(), nullable=False),
        pa.field("classification_status", pa.string(), nullable=False),
        pa.field("dataset", pa.string(), nullable=True),
        pa.field("harness", pa.string(), nullable=True),
        pa.field("model", pa.string(), nullable=True),
        pa.field("task_type", pa.string(), nullable=True),
        pa.field("level", pa.string(), nullable=False),
        *[
            f
            for metric in _METRIC_NAMES
            for f in (
                pa.field(metric, pa.int64(), nullable=True),
                pa.field(f"{metric}_status", pa.string(), nullable=False),
                pa.field(f"{metric}_reason", pa.string(), nullable=True),
            )
        ],
        pa.field("updated_at_ms", pa.int64(), nullable=False),
    ]
)

# category 级聚合统计：一行 = 五元组维度组合，无分区（SimpleTable）
CATEGORY_TRAJECTORY_STATS_SCHEMA = pa.schema(
    [
        pa.field("dataset", pa.string(), nullable=False),
        pa.field("harness", pa.string(), nullable=False),
        pa.field("model", pa.string(), nullable=False),
        pa.field("task_type", pa.string(), nullable=False),
        pa.field("level", pa.string(), nullable=False),
        pa.field("delivered_session_count", pa.int64(), nullable=False),
        *[
            f
            for metric in _METRIC_NAMES
            for f in (
                pa.field(f"{metric}_mean", pa.float64(), nullable=True),
                pa.field(f"{metric}_median", pa.float64(), nullable=True),
                pa.field(f"{metric}_max", pa.int64(), nullable=True),
                pa.field(f"{metric}_min", pa.int64(), nullable=True),
                pa.field(f"{metric}_valid_session_count", pa.int64(), nullable=False),
                pa.field(f"{metric}_missing_session_count", pa.int64(), nullable=False),
                pa.field(f"{metric}_coverage", pa.float64(), nullable=False),
            )
        ],
        pa.field("updated_at_ms", pa.int64(), nullable=False),
    ]
)

# ==============================================================================
# 五张表的完整现状描述：分区 / 索引 / upsert match keys
# ==============================================================================


@dataclass
class TableSpec:
    name: str
    schema: pa.Schema
    purpose: str
    upsert_keys: Tuple[str, ...]
    partition_column: Optional[str] = None   # None = 非分区表（SimpleTable）
    partition_type: Optional[str] = None     # "HASH"
    partitions: Optional[int] = None         # HASH bucket 数
    indexes: List[Tuple[str, str]] = field(default_factory=list)  # (列, 索引类型)


TABLE_SPECS: List[TableSpec] = [
    TableSpec(
        name="wt_landing",
        schema=LANDING_SCHEMA,
        purpose="在线热数据表：多 worker 高频写入（批量 add / 全行 upsert / "
                "部分列 reward patch / 按条件 update/delete），ETL 增量扫描来源",
        upsert_keys=("job_id", "id"),
        partition_column="sub_job_id",
        partition_type="HASH",
        partitions=128,
        indexes=[
            ("id", "BTREE"),
            ("job_id", "BTREE"),        # 分区分桶键是 sub_job_id，job_id 仍需索引做精确过滤
            ("sub_job_id", "BTREE"),
            ("session_id", "BTREE"),
            ("created_at", "BTREE"),
            ("source_updated_at", "BTREE"),
            ("is_terminal", "BITMAP"),
            ("is_trainable", "BITMAP"),
            ("is_session_completed", "BITMAP"),
            ("group_id", "BTREE"),
            ("role", "BITMAP"),
            ("harness", "BITMAP"),
            ("weight_version", "BTREE"),
        ],
    ),
    TableSpec(
        name="wt_serving",
        schema=SERVING_SCHEMA,
        purpose="ETL 交付表（用户可见）：ETL 批量 upsert 写入，下游训练/分析/"
                "导出读取；字段与 landing 完全一致",
        upsert_keys=("job_id", "id"),
        partition_column="job_id",
        partition_type="HASH",
        partitions=128,
        indexes=[
            ("id", "BTREE"),
            ("job_id", "BTREE"),
            ("session_id", "BTREE"),
            ("created_at", "BTREE"),
            ("source_updated_at", "BTREE"),
            ("serving_updated_at", "BTREE"),
            ("dataset_type", "BITMAP"),
            ("is_terminal", "BITMAP"),
            ("is_trainable", "BITMAP"),
            ("is_session_completed", "BITMAP"),
            ("step_reward", "BTREE"),
            ("reward", "BTREE"),
            ("agent_model", "BTREE"),
            ("env_name", "BTREE"),
            ("tags", "LABEL_LIST"),     # list<string> 列的标签索引
            ("group_id", "BTREE"),
            ("role", "BITMAP"),
            ("harness", "BITMAP"),
            ("weight_version", "BTREE"),
        ],
    ),
    TableSpec(
        name="wt_env_config",
        schema=EVALUATION_ENV_SCHEMA,
        purpose="任务环境配置表：环境注册/查询（运行时高频，带应用层缓存）/"
                "完成标记更新/job 级联删除；id 为应用层自增（max(id)+1）",
        upsert_keys=("env_id",),
        partition_column="job_id",
        partition_type="HASH",
        partitions=128,
        # master 现状：env 表 6 个索引列统一 BTREE
        # （scripts/ops/maintain_env_config_indexes.py 中 INDEX_TYPE = "BTREE"）
        indexes=[
            ("env_name", "BTREE"),
            ("env_id", "BTREE"),
            ("job_id", "BTREE"),
            ("group_id", "BTREE"),
            ("finished", "BTREE"),
            ("is_successed", "BTREE"),
        ],
    ),
    TableSpec(
        name="wt_session_trajectory_metrics",
        schema=SESSION_TRAJECTORY_METRICS_SCHEMA,
        purpose="session 级轨迹指标表：由 serving 聚合生成，一行 = (job_id, session_id)，"
                "每指标含 value/status/reason 三列",
        upsert_keys=("job_id", "session_id"),
        partition_column="job_id",
        partition_type="HASH",
        partitions=128,
        indexes=[
            ("job_id", "BTREE"),
            ("session_id", "BTREE"),
        ],
    ),
    TableSpec(
        name="wt_category_trajectory_stats",
        schema=CATEGORY_TRAJECTORY_STATS_SCHEMA,
        purpose="category 级聚合统计表：由 session 指标再聚合，一行 = 五元组维度组合；"
                "非分区表（SimpleTable），现状无标量索引配置",
        upsert_keys=("dataset", "harness", "model", "task_type", "level"),
        partition_column=None,
        partition_type=None,
        partitions=None,
        indexes=[],
    ),
]

# ==============================================================================
# 建表逻辑
# ==============================================================================


def _storage_options_for(db_uri: str) -> Optional[dict]:
    """S3 URI 时从环境变量构造 storage_options；本地路径返回 None。"""
    if "://" not in db_uri:
        return None
    endpoint = (
        os.getenv("WT_SDK_S3_ENDPOINT")
        or os.getenv("AWS_ENDPOINT_URL_S3")
        or os.getenv("AWS_ENDPOINT_URL")
    )
    options = {
        "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID", ""),
        "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
        "allow_http": os.getenv("WT_SDK_S3_ALLOW_HTTP", "true"),
    }
    if endpoint:
        options["aws_endpoint"] = endpoint
    return options


def _print_spec(spec: TableSpec) -> None:
    print("=" * 78)
    print(f"表: {spec.name}")
    print(f"用途: {spec.purpose}")
    if spec.partition_column:
        print(
            f"分区: HASH({spec.partition_column}) x {spec.partitions} bucket"
            "（dldb 中每 bucket 为一张物理 Lance 表）"
        )
    else:
        print("分区: 无（SimpleTable，单表）")
    print(f"upsert match keys: {spec.upsert_keys}")
    print(f"Doris 映射: UNIQUE KEY{spec.upsert_keys}（同时是排序键，最左前缀生效）")
    print(f"字段数: {len(spec.schema)}")
    for f in spec.schema:
        nullable = "NULL" if f.nullable else "NOT NULL"
        print(f"    {f.name:<40} {str(f.type):<16} {nullable}")
    if spec.indexes:
        print(f"标量索引（{len(spec.indexes)} 个，按物理 bucket 在数据写入后创建）:")
        for column, index_type in spec.indexes:
            print(f"    {column:<40} {index_type}")
    else:
        print("标量索引: 无")
    print()


def _create_one(session, spec: TableSpec) -> None:
    create_kwargs = {}
    if spec.partition_column:
        create_kwargs = {
            "partition_column": spec.partition_column,
            "partition_type": spec.partition_type,
            "partitions": spec.partitions,
        }

    if session.table_exists(spec.name):
        print(f"[skip] {spec.name}: 已存在，校验 schema ...")
        actual = session.get_schema(spec.name)
        if actual != spec.schema:
            raise ValueError(f"{spec.name}: 已存在表的 schema 与定义不一致")
    else:
        session.create_table(spec.name, spec.schema, **create_kwargs)
        print(f"[ok] {spec.name}: 已创建")

    # dldb 现状：HASH 分区表的索引按"已物化 bucket"创建（空表无 bucket，跳过）。
    if not spec.indexes:
        return
    buckets: List[Optional[int]] = [None]
    if spec.partition_column:
        buckets = session._get_table(spec.name).list_partitions()
        if not buckets:
            print(
                f"      {spec.name}: 暂无物化 bucket，索引待数据写入后创建"
                "（生产由每日 maintain 脚本按 bucket 补齐）"
            )
            return
    for bucket in buckets:
        for column, index_type in spec.indexes:
            kwargs = {"index_type": index_type}
            if bucket is not None:
                kwargs["partition"] = bucket
            try:
                session.create_scalar_index(spec.name, column, **kwargs)
            except Exception as exc:  # 索引已存在等情况不阻断整体流程
                print(f"      [warn] {spec.name} {column}@{bucket}: {exc}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db-uri", help="目标 dldb DB（本地路径或 s3://...）；五张表均建在此 DB")
    parser.add_argument("--tables", nargs="*", help="只处理指定表（默认全部五张）")
    parser.add_argument("--dry-run", action="store_true", help="只打印表模型，不连接不建表")
    args = parser.parse_args()

    specs = TABLE_SPECS
    if args.tables:
        selected = set(args.tables)
        specs = [s for s in TABLE_SPECS if s.name in selected]
        unknown = selected - {s.name for s in specs}
        if unknown:
            print(f"未知表名: {sorted(unknown)}", file=sys.stderr)
            return 2

    print(f"共 {len(specs)} 张表\n")
    for spec in specs:
        _print_spec(spec)

    if args.dry_run:
        print("[dry-run] 未连接数据库，未做任何变更。")
        return 0
    if not args.db_uri:
        print("错误: 非 dry-run 模式必须提供 --db-uri", file=sys.stderr)
        return 2

    import dldb

    connect_kwargs = {}
    storage_options = _storage_options_for(args.db_uri)
    if storage_options is not None:
        connect_kwargs["storage_options"] = storage_options
    print(f"连接 {args.db_uri} ...")
    session = dldb.connect(args.db_uri, **connect_kwargs)
    try:
        for spec in specs:
            _create_one(session, spec)
    finally:
        session.shutdown()
    print("\n完成。索引如跳过属预期：写入数据物化 bucket 后需按 bucket 补建。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
