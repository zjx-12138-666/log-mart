# 运行手册

## Local 一键复现

要求 Python 3.10–3.12、JDK 11 或 17，无需 Hadoop 集群。

```bash
python3 -m venv .venv
source .venv/bin/activate              # Windows: .venv\Scripts\activate
pip install -r requirements.txt
PYTHONPATH=src python scripts/bootstrap.py --events 100000 --days 7 --seed 42 --end-date 2026-12-22
PYTHONPATH=src python scripts/benchmark.py --skip-etl
```

查询热文榜：

```bash
PYTHONPATH=src python -m logmart.query --date 2026-12-22 --limit 10
```

## 已有 Hadoop 集群

1. 将 `deploy/hadoop/`、`deploy/hbase-site.xml` 中的 namenode、ZooKeeper 地址改成集群地址。
2. 在本地生成数据后执行 `scripts/hdfs_put.sh /user/logmart` 上传 ODS 与维表。
3. 修改 Hive DDL 的 `base_path`，用 Beeline 执行 `sql/hive_ddl.sql`。
4. 在 `hbase shell` 中执行 `sql/hbase_schema.txt` 并启动 Thrift。
5. 安装 `requirements-cluster.txt`，设置 `HBASE_THRIFT_HOST` 后运行 `scripts/cluster_submit.sh YYYY-MM-DD`。脚本默认 `LOGMART_WRITE_TASKS=32`，可按单日数据量与 Executor 核数调整，避免大量小文件或单任务过大。

Local 生成器只写本地文件；HDFS 上传由 `hdfs dfs -put` 明确完成。`LOGMART_DATA_DIR` 可设置为 `hdfs:///user/logmart`，Spark 作业中的路径拼接和 JSON 审计写入同时支持 HDFS URI。

## Airflow

将项目放到调度节点的 `/opt/log-mart`，或设置 `LOGMART_HOME`。把 `dags/logmart_daily_dag.py` 放进 Airflow DAG 目录，配置 `LOGMART_DATA_DIR`、`LOGMART_SPARK_MASTER`、`HIVE_JDBC_URL`。DAG 每天 01:25 执行，失败重试两次，随后修复 Hive 分区元数据。

## 故障排查

- **Java gateway 启动失败**：确认 `JAVA_HOME` 指向 JDK 根目录，而非 `bin`。
- **worker 找不到 logmart**：本地运行必须设置 `PYTHONPATH=src`；`scripts/cluster_submit.sh` 已自动将 `src/logmart` 打包为 `--py-files` 分发，不要绕过该脚本后省略依赖分发。
- **Hive 查询无数据**：先执行 `MSCK REPAIR TABLE`，再检查外部表 LOCATION 与 Spark 输出路径。
- **HBase 连接失败**：本项目使用 Thrift 9090，而非直接连接 ZooKeeper 2181。
- **重复记录增加**：确认去重键为 `request_id`，且维表 `article_id` 唯一；不要先关联再计数。
