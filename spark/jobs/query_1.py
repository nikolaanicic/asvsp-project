# -*- coding: utf-8 -*-
import os

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import col, avg
import batch_lake

MONGO_URI = os.environ['MONGO_URI']
MONGO_DATABASE = "statsbomb"
MONGO_COLLECTION = "pass_completion_running_avg"

spark = SparkSession.builder \
    .appName("StatsBomb Query 1 - Pass Completion Running Average") \
    .config("spark.mongodb.connection.uri", MONGO_URI) \
    .config("spark.mongodb.database", MONGO_DATABASE) \
    .config("spark.mongodb.collection", MONGO_COLLECTION) \
    .getOrCreate()

batch_lake.read_events(spark).createOrReplaceTempView("events")
batch_lake.read_matches(spark).createOrReplaceTempView("matches")

# Compute per‑match completion
pass_per_match = spark.sql("""
    SELECT match_id, team_name, 
           COUNT(*) as total_passes,
           SUM(CASE WHEN pass.outcome.name IS NULL THEN 1 ELSE 0 END) as successful_passes,
           SUM(CASE WHEN pass.outcome.name IS NULL THEN 1 ELSE 0 END) / COUNT(*) as completion_rate
    FROM events
    WHERE event_type_name = 'Pass'
    GROUP BY match_id, team_name
""")

# Add match date
pass_with_date = pass_per_match.join(
    matches_flat.select("match_id", "match_date"), on="match_id"
)

# Window for running average over last 5 matches
window_spec = Window.partitionBy("team_name").orderBy("match_date").rowsBetween(-4, 0)
result = pass_with_date.withColumn(
    "running_avg_completion", avg("completion_rate").over(window_spec)
).select("team_name", "match_date", "completion_rate", "running_avg_completion")

result.write.format("mongodb") \
    .mode("overwrite") \
    .option("spark.mongodb.connection.uri", MONGO_URI) \
    .option("spark.mongodb.database", MONGO_DATABASE) \
    .option("spark.mongodb.collection", MONGO_COLLECTION) \
    .save()

spark.stop()