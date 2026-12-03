# -*- coding: utf-8 -*-
import os

from pyspark.sql import SparkSession
import batch_lake


MONGO_URI = os.environ['MONGO_URI']
MONGO_DATABASE = "statsbomb"
MONGO_COLLECTION = "avg_xg_per_player"

spark = SparkSession.builder \
    .appName("StatsBomb Query 2 - Average xG per Player") \
    .config("spark.mongodb.connection.uri", MONGO_URI) \
    .config("spark.mongodb.database", MONGO_DATABASE) \
    .config("spark.mongodb.collection", MONGO_COLLECTION) \
    .getOrCreate()

batch_lake.read_events(spark).createOrReplaceTempView("events")
batch_lake.read_matches(spark).createOrReplaceTempView("matches")
batch_lake.read_competitions(spark).createOrReplaceTempView("competitions")

result = spark.sql("""
    SELECT player_name, competition_name, avg_xg,
           DENSE_RANK() OVER (PARTITION BY competition_name ORDER BY avg_xg DESC) as rank_in_comp
    FROM (
        SELECT e.player_name, c.competition_name, AVG(e.shot.statsbomb_xg) as avg_xg
        FROM events e
        JOIN matches m ON e.match_id = m.match_id
        JOIN competitions c ON m.competition_id = c.competition_id AND m.season_id = c.season_id
        WHERE e.event_type_name = 'Shot' AND e.shot.statsbomb_xg IS NOT NULL
        GROUP BY e.player_name, c.competition_name
    ) t
""")

result.write.format("mongodb") \
    .mode("overwrite") \
    .option("spark.mongodb.connection.uri", MONGO_URI) \
    .option("spark.mongodb.database", MONGO_DATABASE) \
    .option("spark.mongodb.collection", MONGO_COLLECTION) \
    .save()

spark.stop()