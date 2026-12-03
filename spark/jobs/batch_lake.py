EVENTS_PATH = "hdfs://namenode:9000/transformed/statsbomb/events"
MATCHES_PATH = "hdfs://namenode:9000/transformed/statsbomb/matches"
COMPETITIONS_PATH = "hdfs://namenode:9000/transformed/statsbomb/competitions"


def read_events(spark):
    return spark.read.parquet(EVENTS_PATH)


def read_matches(spark):
    return spark.read.parquet(MATCHES_PATH)


def read_competitions(spark):
    return spark.read.parquet(COMPETITIONS_PATH)
