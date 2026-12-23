# LogMart · 内容平台海量日志离线数仓与热点分析

![CI](https://github.com/zjx-12138-666/log-mart/actions/workflows/ci.yml/badge.svg)
![Spark](https://img.shields.io/badge/Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Hadoop](https://img.shields.io/badge/HDFS-Hive-HBase-66CCFF?logo=apachehadoop&logoColor=black)
![Python](https://img.shields.io/badge/Python-3.10--3.12-3776AB?logo=python&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

面向大数据开发岗位的**可复现个人开源项目**：从 JSON 访问日志开始，完成 ODS → DWD → DWS → ADS 离线数仓、数据质量隔离、Spark 去重与维度关联、Hive 分区查询、HBase 热点结果服务及 Airflow 日调度。不是只写 SQL 的演示，也不依赖前端大屏包装。

> Local 模式可真实运行并验证计算逻辑；HDFS/Hive/HBase 集群配置单独提供。性能数字均为单机实测，不冒充分布式集群结果。

## 项目效果图

![LogMart 数仓架构、实测指标与热文榜效果图](docs/images/logmart-effect.png)

> 效果图为基于真实 Local 实测数据绘制的项目可视化，不是分布式集群截图。

## 技术栈

**PySpark 3.5 / Hadoop HDFS / Hive / HBase / Parquet + Zstd / Airflow / SQLite / pytest**

## 架构

```mermaid
flowchart LR
  A[JSONL 访问日志<br/>模拟器/真实 Nginx] --> B[ODS<br/>dt/hour 原始分区]
  B --> C{Spark Schema 校验}
  C -->|异常| Q[Quarantine<br/>原始行 + 拒绝原因]
  C -->|合法| D[ROW_NUMBER<br/>request_id 去重]
  D --> E[DWD Parquet<br/>Broadcast 文章维表]
  E --> F[DWS<br/>小时/文章/渠道/地域]
  F --> G[ADS<br/>热文榜/流量总览/延迟预警]
  G --> H[Hive 外部表]
  G --> I[HBase 点查]
  G --> J[SQLite 本地查询]
```

## 为什么适合大数据专业

- **完整离线链路**：原始日志、明细宽表、主题汇总、应用指标、服务查询五层可独立检查。
- **真实工程问题**：迟到日志、重复请求、坏 JSON、Schema 显式化、动态分区覆盖、维表广播、Shuffle 调优。
- **可验证指标**：测试用固定小样本核对 PV、热文分、去重保留顺序和清洗规则，不只看作业是否跑完。
- **集群可迁移**：同一 Spark 作业支持本地路径与 `hdfs://`，附 Hive/HBase DDL、YARN 参数和 Airflow DAG。

## 快速开始

要求 Python 3.10–3.12、JDK 11/17。

```bash
python3 -m venv .venv
source .venv/bin/activate             # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 生成日志并完成 ODS -> DWD -> DWS -> ADS -> SQLite
PYTHONPATH=src python scripts/bootstrap.py --events 100000 --days 7 --seed 42 --end-date 2026-12-22

# 运行自动化测试
pytest -q

# 真实性能实验（复用已生成的数据）
PYTHONPATH=src python scripts/benchmark.py --skip-etl
```

查询本地热文榜：

```bash
PYTHONPATH=src python -m logmart.query --date 2026-12-22 --limit 10
```

Windows PowerShell 可使用 `$env:PYTHONPATH="src"`，生成器与 Spark 作业本身均支持跨平台路径。

Local 默认 `LOGMART_WRITE_TASKS=1`，通过 `repartition(write_tasks, dt, hour)` 控制小文件；`scripts/cluster_submit.sh` 默认 32，可用 `LOGMART_WRITE_TASKS` 按数据量调整。该参数限制输出任务数，不应在生产环境盲目固定为 1。

## 数据分层

| 层级 | 数据集 | 关键设计 |
|---|---|---|
| ODS | `ods/access_log` | JSONL，`dt/hour` 分区，原始数据可重放 |
| Quarantine | `quarantine/access_log` | 坏 JSON、非法状态/时间/动作、缺失主键，保留拒绝原因 |
| DWD | `dwd/access_log_enriched` | `ROW_NUMBER` 去重，Broadcast 文章维表，Parquet + Zstd |
| DWS | 小时流量、文章、渠道、地域 | 预聚合 PV/UV/会话/互动/延迟，降低重复明细扫描 |
| ADS | 热文榜、流量总览、延迟预警 | 热文分排序、P95 延迟、5xx 错误率、峰值小时 |
| Serving | HBase 或 SQLite | `dt#article_id` 结果契约，支持热点文章点查 |

热文分为 `PV + 3×点赞 + 5×分享 + 8×评论`，采用可解释规则，每日取 Top 50。

## 本机实测

> 测试范围：**单机 Spark `local[2]`，非分布式集群**；完整原始数据见 `docs/benchmark.json`。

| 指标 | 实测结果 |
|---|---:|
| 原始日志 / 有效 DWD | **100,000 / 99,227** |
| 清洗通过率 / 日期分区 | **99.227% / 7** |
| Spark 全链路耗时 / 吞吐 | **98.252s / 1,017.8 行/s** |
| Parquet 相对 JSON 体积 / DWD 文件数 | **13.05% / 162** |
| 同日聚合：JSON → Parquet P50 | **496.223ms → 497.094ms（1.00×，基本持平）** |
| Shuffle 200 → 16 分区 P50 | **1,731.756ms → 342.129ms（5.06×）** |
| ADS 本地点查 P50 / P95 | **5.017ms / 6.809ms** |

扫描对比让两种格式直接读取同一个 `dt=2026-12-22` 分区路径，范围一致；数据分别是原始 ODS JSON 与清洗、维表扩展后的 DWD Parquet，并非同 Schema 的严格格式实验。Shuffle 对照临时关闭 AQE，以隔离静态分区数对小任务调度的影响；日常作业仍默认开启 AQE。

## 集群运行

仓库包含：

- `deploy/hadoop/`、`deploy/hbase-site.xml`：HDFS/HBase 配置模板；
- `deploy/spark/spark-defaults.conf`：YARN、AQE、动态资源和 Kryo 参数；
- `sql/hive_ddl.sql`：外部表与分区修复；`sql/hbase_schema.txt`：表与行键设计；
- `scripts/hdfs_put.sh`、`scripts/cluster_submit.sh`：数据上传与 YARN 提交；
- `dags/logmart_daily_dag.py`：每日调度、重试与 Hive 分区修复。

详细步骤和边界见 [运行手册](docs/runbook.md)、[架构与指标口径](docs/architecture.md)。HBase 需要额外安装 `requirements-cluster.txt` 和 Thrift 服务；SQLite 仅用于本地复现。

## 项目结构

```text
log-mart/
├── src/logmart/
│   ├── generator.py          # 可复现日志与维表生成器
│   ├── pipeline.py           # 清洗、去重、维表关联、DWS/ADS
│   ├── spark.py              # SparkSession 与 AQE/分区参数
│   ├── schemas.py            # 显式 JSON/维表 Schema
│   └── storage/              # HBase / SQLite 服务适配
├── scripts/                  # 一键运行、集群提交、性能实测
├── sql/                      # Hive 与 HBase DDL、示例查询
├── dags/                     # Airflow 日调度
├── deploy/                   # Hadoop/Spark/HBase 配置
├── tests/                    # 精确口径、按日重跑与端到端 Spark 测试
├── examples/                 # 50 行样例日志与配套文章维表
└── docs/                     # 架构、运行手册、基准与简历材料
```

## 诚实边界

本项目使用可复现模拟日志，不含真实公司数据，不声称生产上线。Local 实测用于验证 Spark 计算逻辑、Parquet 布局和单机性能；HDFS/Hive/HBase 的分布式吞吐、容错与高可用需要在真实集群重新测试。简历与面试表述建议见 [docs/resume.md](docs/resume.md)。

## License

MIT
