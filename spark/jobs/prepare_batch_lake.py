import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import input_file_name, regexp_extract

import batch_lake
import flatten_utils


RAW_BASE = "hdfs://namenode:9000/raw/statsbomb"
RAW_READY_PATH = f"{RAW_BASE}/_RAW_READY"
READY_PATH = "hdfs://namenode:9000/transformed/statsbomb/_READY"
RAW_READY_TIMEOUT_SECONDS = 1800
RAW_READY_CHECK_INTERVAL_SECONDS = 10

spark = SparkSession.builder.appName("Prepare StatsBomb batch data").getOrCreate()

try:
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    ready_path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(READY_PATH)
    filesystem = ready_path.getFileSystem(hadoop_conf)
    raw_ready_path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(
        RAW_READY_PATH
    )

    if filesystem.exists(ready_path):
        print("Transformed StatsBomb data already exists; skipping preparation.")
    else:
        deadline = time.monotonic() + RAW_READY_TIMEOUT_SECONDS
        while not filesystem.exists(raw_ready_path):
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    "Raw StatsBomb data was not loaded into HDFS before timeout."
                )
            print("Waiting for raw StatsBomb data to finish loading into HDFS...")
            time.sleep(RAW_READY_CHECK_INTERVAL_SECONDS)

        events = spark.read.json(
            f"{RAW_BASE}/events/*.json", multiLine=True
        ).withColumn(
            "match_id", regexp_extract(input_file_name(), r"(\d+)\.json$", 1)
        )
        matches = spark.read.json(
            f"{RAW_BASE}/matches/*/*.json", multiLine=True
        )
        competitions = spark.read.json(
            f"{RAW_BASE}/competitions.json", multiLine=True
        )

        flatten_utils.events_with_match_id(events).write.mode("overwrite").parquet(
            batch_lake.EVENTS_PATH
        )
        flatten_utils.flatten_matches(matches).write.mode("overwrite").parquet(
            batch_lake.MATCHES_PATH
        )
        flatten_utils.flatten_competitions(competitions).write.mode(
            "overwrite"
        ).parquet(batch_lake.COMPETITIONS_PATH)

        filesystem.create(ready_path).close()
        print("Transformed StatsBomb data is ready in HDFS.")
finally:
    spark.stop()
