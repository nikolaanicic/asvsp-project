# -*- coding: utf-8 -*-
import os

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import avg
import batch_lake


MONGO_URI = os.environ['MONGO_URI']
MONGO_DATABASE = "statsbomb"
MONGO_COLLECTION = "counterpress_rolling_avg"


spark = SparkSession.builder \
    .appName("StatsBomb Query 6 - Counterpress Rolling Average") \
    .config("spark.mongodb.connection.uri", MONGO_URI) \
    .config("spark.mongodb.database", MONGO_DATABASE) \
    .config("spark.mongodb.collection", MONGO_COLLECTION) \
    .getOrCreate()

batch_lake.read_events(spark).createOrReplaceTempView("events")
batch_lake.read_matches(spark).createOrReplaceTempView("matches")

counterpress_per_match = spark.sql("""
    SELECT 
        m.match_id,
        m.match_date,
        e.team_name,
        COUNT(*) as counterpress_events
    FROM events e
    JOIN matches m ON e.match_id = m.match_id
    WHERE e.counterpress = true
    GROUP BY m.match_id, m.match_date, e.team_name
""")

window_roll = Window.partitionBy("team_name").orderBy("match_date").rowsBetween(-4, 0)
result = counterpress_per_match.withColumn(
    "rolling_avg_counterpress", avg("counterpress_events").over(window_roll)
).select("team_name", "match_date", "counterpress_events", "rolling_avg_counterpress")

result.write.format("mongodb") \
    .mode("overwrite") \
    .option("spark.mongodb.connection.uri", MONGO_URI) \
    .option("spark.mongodb.database", MONGO_DATABASE) \
    .option("spark.mongodb.collection", MONGO_COLLECTION) \
    .save()

spark.stop()