from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    "prepare_statsbomb_batch_lake",
    default_args={
        "owner": "airflow",
        "depends_on_past": False,
        "start_date": datetime(2025, 1, 1),
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Load raw StatsBomb data into the persistent Parquet lake",
    catchup=False,
    schedule_interval="@once",
    is_paused_upon_creation=False,
) as dag:
    prepare_batch_lake = BashOperator(
        task_id="prepare_batch_lake",
        bash_command=(
            "attempt=0; "
            "until python -c 'import socket; "
            "socket.create_connection((\"spark-master\", 7077), timeout=2).close()' "
            ">/dev/null 2>&1; do "
            "attempt=$((attempt + 1)); "
            'if [ "$attempt" -ge 120 ]; then '
            'echo "Spark master did not become available in time." >&2; exit 1; '
            "fi; "
            "sleep 5; "
            "done; "
            "spark-submit --master spark://spark-master:7077 "
            "--conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 "
            "/home/scripts/prepare_batch_lake.py"
        ),
        env={
            "JAVA_HOME": "/opt/java-8",
            "SPARK_HOME": "/usr/local/spark",
            "PATH": "/usr/local/spark/bin:/usr/bin:/usr/local/bin:$PATH",
            "PYSPARK_PYTHON": "/usr/local/bin/python",
            "PYSPARK_DRIVER_PYTHON": "/usr/local/bin/python",
            "CORE_CONF_fs_defaultFS": "hdfs://namenode:9000",
        },
    )
