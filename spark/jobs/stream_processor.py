import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    from_json,
    max as spark_max,
    sum as spark_sum,
    when,
    window,
)
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pymongo import MongoClient


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "football-events")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "statsbomb_live")
CHECKPOINT_ROOT = os.getenv(
    "CHECKPOINT_ROOT", "hdfs://namenode:9000/stream-checkpoints"
)
HIGH_SCORING_GOAL_THRESHOLD = int(
    os.getenv("HIGH_SCORING_GOAL_THRESHOLD", "3")
)
CHECKPOINT_QUERIES = (
    "team-activity",
    "scoreboard",
    "high-scoring-alerts",
    "shot-conversion",
    "team-momentum",
    "player-contribution",
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("match_id", StringType(), False),
        StructField("event_time", TimestampType(), False),
        StructField("game_minute", IntegerType(), False),
        StructField("event_type", StringType(), False),
        StructField("team", StringType(), False),
        StructField("opponent", StringType(), False),
        StructField("home_team", StringType(), False),
        StructField("away_team", StringType(), False),
        StructField("score_home", IntegerType(), False),
        StructField("score_away", IntegerType(), False),
        StructField("player", StringType(), False),
        StructField("successful", BooleanType(), True),
    ]
)

spark = (
    SparkSession.builder.appName("Simulated football live analytics")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.streaming.stopGracefullyOnShutdown", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

checkpoint_path = spark._jvm.org.apache.hadoop.fs.Path
checkpoint_root = CHECKPOINT_ROOT.rstrip("/")
checkpoint_fs = checkpoint_path(CHECKPOINT_ROOT).getFileSystem(
    spark._jsc.hadoopConfiguration()
)
for checkpoint_name in CHECKPOINT_QUERIES:
    path = checkpoint_path(f"{checkpoint_root}/{checkpoint_name}")
    if not checkpoint_fs.mkdirs(path) and not checkpoint_fs.exists(path):
        raise RuntimeError(f"Unable to create streaming checkpoint: {path}")

mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
mongo_client.admin.command("ping")
database = mongo_client[MONGO_DATABASE]


def write_activity(batch_df, _batch_id):
    for row in batch_df.collect():
        document = row.asDict(recursive=True)
        event_window = document.pop("window")
        document["window_start"] = event_window["start"]
        document["window_end"] = event_window["end"]
        document["_id"] = (
            f"{document['match_id']}:{document['team']}:"
            f"{document['window_start'].isoformat()}"
        )
        database.live_team_activity.replace_one(
            {"_id": document["_id"]}, document, upsert=True
        )


def write_scoreboard(batch_df, _batch_id):
    for row in batch_df.collect():
        document = row.asDict(recursive=True)
        document["_id"] = document.pop("match_id")
        database.live_scoreboard.replace_one(
            {"_id": document["_id"]}, document, upsert=True
        )


def write_alerts(batch_df, _batch_id):
    for row in batch_df.filter(
        col("goal_count") >= HIGH_SCORING_GOAL_THRESHOLD
    ).collect():
        document = row.asDict(recursive=True)
        event_window = document.pop("window")
        document["window_start"] = event_window["start"]
        document["window_end"] = event_window["end"]
        document["_id"] = (
            f"{document['match_id']}:{document['team']}:"
            f"{document['window_start'].isoformat()}"
        )
        database.live_high_scoring_alerts.replace_one(
            {"_id": document["_id"]}, document, upsert=True
        )


def write_windowed_metrics(batch_df, collection_name, dimensions):
    for row in batch_df.collect():
        document = row.asDict(recursive=True)
        event_window = document.pop("window")
        document["window_start"] = event_window["start"]
        document["window_end"] = event_window["end"]
        identity = [document[field] for field in dimensions]
        identity.append(document["window_start"].isoformat())
        document["_id"] = ":".join(str(value) for value in identity)
        database[collection_name].replace_one(
            {"_id": document["_id"]}, document, upsert=True
        )


def write_shot_conversion(batch_df, _batch_id):
    write_windowed_metrics(
        batch_df, "live_shot_conversion", ("match_id", "team")
    )


def write_team_momentum(batch_df, _batch_id):
    write_windowed_metrics(
        batch_df, "live_team_momentum", ("match_id", "team")
    )


def write_player_contribution(batch_df, _batch_id):
    write_windowed_metrics(
        batch_df,
        "live_player_contribution",
        ("match_id", "team", "player"),
    )


kafka_events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

events = (
    kafka_events.select(
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("event")
    )
    .select("event.*")
    .filter(col("event_id").isNotNull() & col("event_time").isNotNull())
)

team_activity = (
    events.withWatermark("event_time", "30 seconds")
    .groupBy(
        window(col("event_time"), "10 seconds", "5 seconds"),
        col("match_id"),
        col("team"),
    )
    .agg(
        count("*").alias("event_count"),
        spark_sum(when(col("event_type") == "shot", 1).otherwise(0)).alias(
            "shots"
        ),
        spark_sum(when(col("event_type") == "goal", 1).otherwise(0)).alias(
            "goals"
        ),
        spark_sum(
            when(
                (col("event_type") == "pass") & col("successful"),
                1,
            ).otherwise(0)
        ).alias("successful_passes"),
    )
)

scoreboard = events.groupBy(
    col("match_id"), col("home_team"), col("away_team")
).agg(
    spark_max("score_home").alias("score_home"),
    spark_max("score_away").alias("score_away"),
    spark_max("game_minute").alias("game_minute"),
    spark_max("event_time").alias("last_event_time"),
)

high_scoring = (
    events.filter(col("event_type") == "goal")
    .withWatermark("event_time", "2 minutes")
    .groupBy(
        window(col("event_time"), "1 minute", "15 seconds"),
        col("match_id"),
        col("team"),
        col("opponent"),
    )
    .agg(count("*").alias("goal_count"))
)

shot_conversion = (
    events.withWatermark("event_time", "2 minutes")
    .groupBy(
        window(col("event_time"), "2 minutes", "30 seconds"),
        col("match_id"),
        col("team"),
    )
    .agg(
        spark_sum(when(col("event_type") == "shot", 1).otherwise(0)).alias(
            "shots"
        ),
        spark_sum(when(col("event_type") == "goal", 1).otherwise(0)).alias(
            "goals"
        ),
    )
    .withColumn("attempts", col("shots") + col("goals"))
    .withColumn(
        "conversion_rate",
        when(
            col("attempts") > 0,
            col("goals").cast("double") / col("attempts"),
        ).otherwise(0.0),
    )
)

team_momentum = (
    events.withWatermark("event_time", "1 minute")
    .groupBy(
        window(col("event_time"), "30 seconds", "10 seconds"),
        col("match_id"),
        col("team"),
        col("opponent"),
    )
    .agg(
        spark_sum(
            when(col("event_type") == "goal", 5.0)
            .when(col("event_type") == "shot", 2.0)
            .when(col("event_type") == "corner", 1.0)
            .when(
                (col("event_type") == "pass") & (col("successful") == True),
                0.1,
            )
            .when(
                (col("event_type") == "tackle") & (col("successful") == True),
                0.25,
            )
            .otherwise(0.0)
        ).alias("momentum_score"),
        spark_sum(when(col("event_type") == "goal", 1).otherwise(0)).alias(
            "goals"
        ),
        spark_sum(when(col("event_type") == "shot", 1).otherwise(0)).alias(
            "shots"
        ),
        spark_sum(
            when(
                (col("event_type") == "pass") & (col("successful") == True),
                1,
            ).otherwise(0)
        ).alias("successful_passes"),
    )
)

player_contribution = (
    events.withWatermark("event_time", "2 minutes")
    .groupBy(
        window(col("event_time"), "2 minutes", "30 seconds"),
        col("match_id"),
        col("team"),
        col("player"),
    )
    .agg(
        count("*").alias("event_count"),
        spark_sum(when(col("event_type") == "pass", 1).otherwise(0)).alias(
            "passes"
        ),
        spark_sum(
            when(
                (col("event_type") == "pass") & (col("successful") == True),
                1,
            ).otherwise(0)
        ).alias("successful_passes"),
        spark_sum(when(col("event_type") == "shot", 1).otherwise(0)).alias(
            "shots"
        ),
        spark_sum(when(col("event_type") == "goal", 1).otherwise(0)).alias(
            "goals"
        ),
        spark_sum(
            when(
                (col("event_type") == "tackle") & (col("successful") == True),
                1,
            ).otherwise(0)
        ).alias("successful_tackles"),
    )
    .withColumn(
        "pass_completion_rate",
        when(
            col("passes") > 0,
            col("successful_passes").cast("double") / col("passes"),
        ).otherwise(0.0),
    )
    .withColumn(
        "contribution_score",
        col("goals") * 5
        + col("shots") * 1.5
        + col("successful_passes") * 0.2
        + col("successful_tackles") * 0.5,
    )
)

queries = []
try:
    queries.append(
        team_activity.writeStream.queryName("live-team-activity")
        .outputMode("update")
        .option(
            "checkpointLocation",
            f"{checkpoint_root}/team-activity",
        )
        .foreachBatch(write_activity)
        .start()
    )
    queries.append(
        scoreboard.writeStream.queryName("live-scoreboard")
        .outputMode("complete")
        .option("checkpointLocation", f"{checkpoint_root}/scoreboard")
        .foreachBatch(write_scoreboard)
        .start()
    )
    queries.append(
        high_scoring.writeStream.queryName("live-high-scoring-alerts")
        .outputMode("update")
        .option(
            "checkpointLocation",
            f"{checkpoint_root}/high-scoring-alerts",
        )
        .foreachBatch(write_alerts)
        .start()
    )
    queries.append(
        shot_conversion.writeStream.queryName("live-shot-conversion")
        .outputMode("update")
        .option(
            "checkpointLocation",
            f"{checkpoint_root}/shot-conversion",
        )
        .foreachBatch(write_shot_conversion)
        .start()
    )
    queries.append(
        team_momentum.writeStream.queryName("live-team-momentum")
        .outputMode("update")
        .option(
            "checkpointLocation",
            f"{checkpoint_root}/team-momentum",
        )
        .foreachBatch(write_team_momentum)
        .start()
    )
    queries.append(
        player_contribution.writeStream.queryName("live-player-contribution")
        .outputMode("update")
        .option(
            "checkpointLocation",
            f"{checkpoint_root}/player-contribution",
        )
        .foreachBatch(write_player_contribution)
        .start()
    )
    spark.streams.awaitAnyTermination()
finally:
    for query in queries:
        if query.isActive:
            query.stop()
    mongo_client.close()
    spark.stop()
