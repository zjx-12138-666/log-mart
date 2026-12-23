# LogMart 架构与指标口径

## 1. 数据链路

内容平台 Nginx/应用访问日志以 JSON Lines 写入 ODS，按业务日期和小时分区。Spark 读取原始文本后使用显式 Schema 解析，避免生产环境中 Schema 漂移造成字段类型误判。

```mermaid
flowchart LR
  A[应用/Nginx JSONL] --> B[ODS 原始日志<br/>dt/hour 分区]
  B --> C{Spark 校验}
  C -->|失败| Q[Quarantine 隔离区<br/>原始行 + 拒绝原因]
  C -->|通过| D[ROW_NUMBER 去重<br/>request_id + 最新 ingest_time]
  D --> E[DWD 明细宽表<br/>Broadcast 关联文章维表]
  E --> F[DWS 小时流量/文章/渠道/地域]
  F --> G[ADS 热文榜/流量总览/延迟预警]
  G --> H[(Hive 外部表)]
  G --> I[(HBase 热点查询)]
  G --> J[(SQLite 本地复现)]
```

## 2. 分层职责

- **ODS**：原始 JSONL，不修改业务内容，便于重放和审计。
- **DWD**：合法且去重的请求级明细；补充 `dt/hour/is_error` 和文章标题、分类、作者等维度。
- **DWS**：按小时、文章、渠道、地域形成可复用聚合，避免每个报表重复扫描明细。
- **ADS**：直接服务热文榜、流量总览、延迟预警和点查接口。
- **Quarantine**： malformed JSON、主键缺失、时间非法、未来事件、非法动作、非法状态码和负延迟。隔离记录保留原始行与组合拒绝原因。

## 3. 清洗顺序

严格采用 `validate -> quarantine -> deduplicate -> join`。先在合法候选集内按 `request_id` 分组，以 `ingest_time DESC, event_time DESC` 排序并保留第一条，再使用 `broadcast(articles)` 左连接唯一文章维表。这样可避免重复日志放大 PV，也能保留迟到的较新记录。

## 4. 核心指标

- PV：请求记录数；UV：`countDistinct(user_id)`；会话数：`countDistinct(session_id)`。
- P95 延迟：`percentile_approx(latency_ms, 0.95, 1000)`，属于近似分位数。
- 错误率：`status >= 500` 的记录数 / PV × 100%。
- 互动率：like/share/comment 请求数 / PV × 100%。
- 热文分：`PV + 3×likes + 5×shares + 8×comments`，按日降序取 Top 50。该分值用于演示可解释的榜单规则，不代表真实推荐模型。

## 5. 存储与查询

Parquet + Zstd 作为列式明细和聚合存储；Hive 外部表只登记元数据，不移动文件。写入前使用 `repartition(write_tasks, 分区列...)` 控制输出任务与小文件数量，Local 默认 1，集群脚本默认 32，需随数据量重新压测。HBase 行键为 `dt#article_id`，列族 `d` 保存标题/分类，`m` 保存 PV/UV/热文分/排名。SQLite 与 HBase 使用相同结果契约，便于无集群环境复现，但 SQLite 不等同于 HBase，也不用于宣称分布式性能。

## 6. 集群边界

仓库提供 HDFS/HBase XML、Spark YARN 参数、Hive DDL、HBase Shell 与 Airflow DAG。Local 实测仅验证 Spark 逻辑、文件布局、指标口径和 SQLite 服务适配；集群吞吐、容错与高可用需要在真实集群上重新验证。
