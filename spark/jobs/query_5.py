# -*- coding: utf-8 -*-
import os

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import col, percent_rank
import batch_lake

MONGO_URI = os.environ['MONGO_URI']
MONGO_DATABASE = "statsbomb"
MONGO_COLLECTION = "position_conversion_percentile"


spark = SparkSession.builder \
    .appName("StatsBomb Query 5 - Position Conversion Percentile") \
    .config("spark.mongodb.connection.uri", MONGO_URI) \
    .config("spark.mongodb.database", MONGO_DATABASE) \
    .config("spark.mongodb.collection", MONGO_COLLECTION) \
    .getOrCreate()

batch_lake.read_events(spark).createOrReplaceTempView("events")
batch_lake.read_matches(spark).createOrReplaceTempView("matches")
batch_lake.read_competitions(spark).createOrReplaceTempView("competitions")

conversion = spark.sql("""
    SELECT 
        c.competition_name as league,
        e.position_name,
        COUNT(*) as shots,
        SUM(CASE WHEN e.shot.outcome.name = 'Goal' THEN 1 ELSE 0 END) as goals,
        SUM(CASE WHEN e.shot.outcome.name = 'Goal' THEN 1 ELSE 0 END) / COUNT(*) as conversion_rate
    FROM events e
    JOIN matches m ON e.match_id = m.match_id
    JOIN competitions c ON m.competition_id = c.competition_id AND m.season_id = c.season_id
    WHERE e.event_type_name = 'Shot' AND e.position_name IS NOT NULL
    GROUP BY c.competition_name, e.position_name
""")

window_percent = Window.partitionBy("league").orderBy(col("conversion_rate").desc())
result = conversion.withColumn(
    "percentile_rank", percent_rank().over(window_percent)
).select("league", "position_name", "shots", "goals", "conversion_rate", "percentile_rank")

result.write.format("mongodb") \
    .mode("overwrite") \
    .option("spark.mongodb.connection.uri", MONGO_URI) \
    .option("spark.mongodb.database", MONGO_DATABASE) \
    .option("spark.mongodb.collection", MONGO_COLLECTION) \
    .save()

spark.stop()