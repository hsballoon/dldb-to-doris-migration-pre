# wt-sdk dldb 接口使用清单

> 面向 Doris 替换 dldb 的评估。本文只列出 **dldb 层**实际被调用的接口及参数，不涉及 wt-sdk / SAfactory 内部实现。

## 0. 总览

所有调用通过 `dldb.connect(db_uri, storage_options=...)` 建立 session，随后以 `session.<接口>` 调用。目前主要卡点在高频热读热写场景。

## 1. 在线读写涉及的接口

### 1.1 数据表写入

| dldb 接口 | 关键参数 |
|-|-|
| `session.add(table, df)` | df 为全行 pandas DataFrame |
| `session.upsert(table, columns=["job_id","id"], datas=df)` | match key = (job_id, id)；insert_missing 默认 True |
| `session.upsert(table, columns=["job_id","id"], datas=df, partition=<bucket>, insert_missing=False)` | 稀疏行：只含 match 列 + reward/is_terminal 等少数字段 |
| `session.update(table, where_sql, updates_dict, partition=<bucket 或 None>)` | where 为 SQL 条件（如 `job_id='...' AND id IN (...)`） |
| `session.delete(table, where_sql)` 或 `session.delete(table, where_sql, partition=<bucket>)` | where 为 SQL 条件 |

### 1.2 数据表读取

统一为 `session.filter(...)` 一个接口，三种调用形态：

```python
session.filter(
    table_name,
    query=<SQL where>,          # 空串会被拒绝，调用方用 "id IS NOT NULL" 代替
    limit=<int 或 None>,
    columns=<列投影列表>,
    offset=<int 或 None>,
    partitions=<bucket 列表或 None>,
    order_by=<列名>,
    ascending=<bool>,
    checkout_latest=<bool>,      # True=读前刷新到最新版本；False=快照读
)
```

| 调用形态 | 参数特征 |
|-|-|
| 通用查询 | 任意 where（job_id/session_id/id/step_id 等组合）+ columns + limit + checkout_latest |
| 游标分页拉取 | where 含 `dataset_type='...' AND created_at > <cursor>`，`order_by="created_at", ascending=True, limit=10000` |
| 取最新游标 | `order_by="created_at", ascending=False, limit=1` |

### 1.3 配置表读写

| dldb 接口 | 关键参数 |
|-|-|
| `session.upsert(env_table, ["env_id"], df)` | match key = env_id |
| `session.filter(env_table, query=..., columns=..., limit=..., order_by="id", ascending=True, offset=..., checkout_latest=True, partitions=<按 job_id 剪枝>)` | where 按 env_id 或 job_id/env_name/finished 等 |
| `session.update(env_table, where_sql, values_dict)` | where 按 env_id；可更新字段：env_name/env_params/image/group_id/finished |
| `session.delete(env_table, where_sql)` | where 按 env_id |

## 2. ETL模块读写涉及的接口

### 2.1 ETL模块读涉及的接口

| dldb 接口 | 关键参数说明 |
|-|-|
| 表对象 `list_partitions()` | 枚举已物化的 HASH bucket，增量扫描入口 |
| `session.filter(table, query=<时间窗口+id游标 或 job_id+session_id IN (...)>, columns=<列投影>, order_by="id", ascending=True, limit=page_size, partition=<bucket>, checkout_latest=<首页 True，翻页 False>)` | 数据表读：where 为 `source_updated_at` 时间窗口 + `id > '<cursor>'` 游标做增量发现，或按 job_id + session_id 加载全量行；首页 True、翻页 False，保证一次运行内跨页同一快照 |
| `session.filter(table, query=..., limit=1 或 None, checkout_latest=True)` | 配置表/状态表读：where 按 id 或 status；任务发现用 id 窗口（`id > n AND id <= n+batch`）扫描，刻意不用 order_by/limit |
| `session.table_exists(table)` / `session.get_schema(table)` | 状态表初始化校验（schema 严格相等检查） |
| `session.list_indices(table)` | 状态表已有索引盘点 |

### 2.2 ETL模块写涉及的接口

| dldb 接口 | 关键参数说明 |
|-|-|
| `session.upsert(table, columns=match_keys, datas=df)` | 交付表 match key = (job_id,id)，全行覆盖/插入，每批默认 100 行；状态表 match key = id，保存水位与任务状态（每次状态流转一次 upsert） |
| `session.update(table, where_sql, updates_dict, partition=<bucket 或 None>)` | 回写数据表：where 为 `job_id='...' AND id IN (...)`；自动刷新 `source_updated_at` 触发下一轮增量 |
| `session.create_table(table, pa_schema)` | 状态表初始化：仅表名 + Arrow schema，无分区参数 |
| `session.create_scalar_index(table, column, index_type=...)` | 状态表索引：BTREE / BITMAP |
| `session.delete(table, "id = '<id>'")` | 状态表测试清理 |

---

## 3. 运维系统读写涉及的接口

### 3.1 定期维护（每日cron，核心写路径保障）

| dldb 接口 | 关键参数 |
|-|-|
| `session.optimize(table, partition=<bucket>, cleanup_older_than=timedelta(hours=24))` | 三合一：compact_files + optimize_indices + cleanup_old_versions |
| `session.cleanup_old_versions(table, partition=<bucket>, cleanup_older_than=timedelta(hours=24), delete_unverified=False)` | 只清旧版本，不做 compact |
| `session.list_indices(table, partition=<bucket>)` | — |
| `session.create_scalar_index(table, column, partition=<bucket>, index_type="BTREE")` | 索引名 `{column}_idx` |
| `session.list_index_coverage(table, partition=<bucket>)` | 返回 num_indexed_rows / num_unindexed_rows 等 |
| `session.partition_status(table, partition=<bucket>)` | 返回 version / materialized / stats.num_rows / stats.fragment_stats.num_fragments / coverage |

### 3.2 建表 / 删表 / 数据迁移

| dldb 接口 | 关键参数 |
|-|-|
| `session.create_table(name, pa_schema, partition_column=<列名>, partition_type="HASH", partitions=128)` | — |
| `session.create_table(name, pa_schema, partition_column="dt", partition_type="VALUE")` | — |
| `session.drop_table(name)` / `session.drop_table(name, partition=<value>)` | — |
| `session.add(table, df, partition=<bucket>)` | — |
| `session.filter(table, query=..., limit=batch_size, offset=offset, partitions=[bucket])` | limit+offset 分页 |
| `session.count_rows(table)` / `session.count_rows(table, partition)` | **无 filter 参数**；过滤计数靠 filter 后取 len |

### 3.3 数据清理与修复

- 按条件删除：`query_data`（filter 预检计数）→ `session.delete`（landing/serving/env 的 job 级、条件级清理）
- 按条件修复：`session.update`（landing/serving 行级 patch）
- job_id 改名迁移：`export_data_batches` 分页读出 → `session.add` / `session.upsert` 写入新表 → `session.delete` 删旧数据
- `export_data_batches` 底层：逐 bucket `filter(columns=["id"], order_by="id", checkout_latest=True)` 建全量 id 清单（本地 sqlite 去重校验），再按 id 批次 filter 取全列数据

### 3.4 只读巡检

| dldb 接口 |
|-|
| `session.list_tables()` / `session.table_exists(table)` / `session.get_schema(table)` |
| `session.schema_table.get(table)` |
| `session._get_table(table).list_partitions()` |
| `session.filter(...)` / `session.count_rows(...)` |

### 3.5 绕过 dldb 的直连（仅两处，均为只读）

- `lancedb.connect(db_uri, storage_options=...).list_tables()`：枚举**物理表**（每个 bucket 一张 `.lance` 表），用于 table_manager 运维
- `session._get_table(table).table.stats()`：直读底层 Lance 表 fragment 统计（env 表健康巡检）

## 4. dldb 接口汇总（去重）

| 类别 | 接口 |
|-|-|
| 连接 | `dldb.connect(db_uri, storage_options=...[, model, heartbeat_interval_s])`（后两个为运维观测参数）、`session.shutdown()` |
| DDL | `create_table(name, pa_schema[, partition_column, partition_type=HASH/VALUE, partitions=N])`、`drop_table(name[, partition])`、`table_exists`、`list_tables`、`get_schema` |
| 写入 | `add(table, df[, partition])`、`upsert(table, columns=match_keys, datas=df[, partition][, insert_missing])`、`update(table, where, values_dict[, partition])`、`delete(table, where[, partition])` |
| 查询 | `filter(table, query, limit, offset, columns, order_by, ascending, checkout_latest[, partition(s)][, partition_cond])` → pandas DataFrame（`partition_cond` 仅历史 VALUE 分区迁移脚本使用）、`count_rows(table[, partition])` |
| 索引 | `list_indices`、`create_scalar_index(table, column[, partition], index_type=BTREE/BITMAP)`、`list_index_coverage` |
| 维护 | `optimize(table[, partition], cleanup_older_than)`（compact+索引+cleanup 三合一）、`cleanup_old_versions(table[, partition], cleanup_older_than, delete_unverified)`、`partition_status(table, partition)` |
| 元数据/工具 | `schema_table.get(table)`、表对象 `list_partitions()`、`dldb.utils.stable_hash`（bucket 路由） |

> 备注：历史一次性迁移脚本还用到 dldb 内部接口（`open_table_by_partition_type`、`session.tables` 直接 pinning），已执行完毕，无需 Doris 提供等价物；另有两处绕过 dldb 的只读直连（`lancedb.list_tables()`、底层 Lance `stats()`），见 3.5 节。

## 5. 替换时需要保留的关键语义

1. **upsert**：按 match columns（landing/serving 为 `(job_id,id)`，env 为 `env_id`，ETL 状态表为 `id`）合并；`insert_missing=False` 时为**部分列更新**：只更新已存在行、未提供的列保持不变、不插入新行。
2. **checkout_latest**：True = 读前刷新到最新版本（强一致读）；False = 快照读。ETL 依赖「首页 True + 翻页 False」实现一次运行内的跨页一致快照。
3. **HASH bucket 剪枝**：调用方自行计算 `stable_hash(job_id) % 128` 并传 partition(s)；Doris 侧可映射为分桶/分区裁剪，无需保留 hash 函数本身。
4. **filter 行为**：空 where 被拒绝（调用方以 `"id IS NOT NULL"` 兜底）；返回 pandas DataFrame；`count_rows` 不支持 where。
5. **HASH 分区表上 order_by/limit 为 per-bucket 语义**，跨 bucket 无全局排序——ETL 任务发现逻辑依赖对此的规避（id 窗口扫描）。若 Doris 提供全局排序，该约束自然消失。
6. **update**：按 SQL where 批量更新指定列；landing 的 update 会联动刷新 `source_updated_at`（ETL 增量水位依赖此字段）。
7. **维护语义**：碎片 compact、旧版本清理（保留 24h 窗口、`delete_unverified=False` 保护写入中文件）、索引覆盖率/fragment/version 健康指标——Doris 侧对应 compaction 与元信息监控，接口形态可不同，但运维动作需要等价物。
8. **env 表自增 id 为应用层实现**（全表读 max(id)+1），无数据库侧自增约束依赖。

## 6. optimize 定期维护说明

### 6.1 optimize 定期维护现状

我们跑 optimize 的首要目的**不是查询加速，而是防止写入路径随时间退化**。

Lance/dldb 的存储结构与 Doris 类似，但有个关键差异：**没有自动后台 compaction**。每次写入（add/upsert/update/delete）都会在对应 bucket 里产生一个新的小数据文件（fragment）和一个新的表版本（version/manifest）。我们的场景是高频热写，由此产生两本账：

1. **fragment 账**：热 bucket 里小文件越积越多（生产实测单 bucket 几百到几千个）。upsert 语义需要读取合并 bucket 内已有数据，fragment 越多，**写入本身越慢**——我们观察到过写入延迟随运行时间持续爬升，根因就是这个。
2. **version 账**：每次写提交一个新版本，旧版本 manifest 不会自动删（单 bucket 可积到几万个）。每次打开表都要在 S3 上 LIST `_versions/` 目录，版本越多 LIST 越慢，还会触发 S3 网关限流，进一步拖慢所有读写。

因此我们的每日定时任务（cron）对热 bucket 做三件事（`optimize` = compact + cleanup + 索引更新）：

- **compact**：小 fragment 合并成大文件 → 维持写入和扫描性能；
- **cleanup_old_versions**：删除 24h 前的旧版本 → 控制 S3 LIST 深度；
- **索引增量更新**：BTREE 标量索引，加速 job_id / id 等值查询（这一项确实与查询有关，但不是主要目的）。

另外还有一个 **cleanup-only 模式**，在数据持续写入期间也可以安全运行，只清版本不做 compact。

配套健康监控：按 bucket 监控 fragment 数 / version 数 / 未索引行比例，超过阈值（如 fragment > 200、version > 3000）触发对该 bucket 的维护。

### 6.2 需要 Doris 供应商回答的问题

1. 在我们的写入模式（多 worker 高频批量 upsert + 按条件 update，单批百行级）下，Doris 的 cumulative compaction 能否自动跟上？会不会出现版本堆积导致写入被拒（-235 too many versions）？需要调哪些参数还是开箱即用？
2. 旧 rowset / 过期版本的回收是否全自动？有没有需要我们定时触发的维护动作？
3. 我们现在的健康监控指标是 bucket 的 fragment 数 / version 数 / 未索引行比例，Doris 里对应的监控指标是什么（rowset 数、compaction score？），告警阈值建议怎么设？
4. 我们的查询主要是按 job_id / id / session_id 的等值过滤 + 按 id 或 created_at 排序翻页，Doris Unique Key 模型下这些查询走什么索引（主键/前缀索引）？还需要手动建 BloomFilter 或倒排索引吗？

**结论预期**：如果 Doris 的 compaction 和版本回收全自动且扛得住我们的写入速率，这个每日维护任务就可以退役，我们只需要等价的监控告警——这也是需要供应商确认的核心。
