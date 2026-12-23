"""Airflow 2.x DAG. Set LOGMART_HOME and LOGMART_DATA_DIR in the scheduler environment."""
from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator

HOME = os.getenv("LOGMART_HOME", "/opt/log-mart")

with DAG(
    dag_id="logmart_daily_offline_warehouse",
    description="ODS JSON -> Spark DWD/DWS/ADS -> HBase hotspot serving",
    schedule="25 1 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["spark", "hdfs", "hive", "hbase"],
) as dag:
    run_batch = BashOperator(
        task_id="spark_daily_batch",
        bash_command=f"cd {HOME} && scripts/cluster_submit.sh {{{{ ds }}}}",
        env={"LOGMART_DATA_DIR": os.getenv("LOGMART_DATA_DIR", "hdfs:///user/logmart"), "LOGMART_SPARK_MASTER": os.getenv("LOGMART_SPARK_MASTER", "yarn")},
    )

    repair_hive = BashOperator(
        task_id="repair_hive_partitions",
        bash_command=f"cd {HOME} && beeline -u \"$HIVE_JDBC_URL\" -f sql/hive_ddl.sql",
    )

    run_batch >> repair_hive
