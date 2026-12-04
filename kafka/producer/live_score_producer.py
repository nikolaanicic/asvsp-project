import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "football-events")
EVENT_INTERVAL_MS = int(os.getenv("EVENT_INTERVAL_MS", "500"))
GAME_MINUTES_PER_SECOND = float(os.getenv("GAME_MINUTES_PER_SECOND", "1"))

TEAMS = {
    "Northbridge FC": ("A. Morgan", "J. Clarke", "D. Lewis", "M. Patel", "S. Bennett"),
    "Riverside United": ("L. Turner", "R. Hughes", "C. Walker", "T. Evans", "P. Collins"),
}
EVENT_WEIGHTS = (
    ("pass", 42),
    ("shot", 17),
    ("goal", 3),
    ("tackle", 14),
    ("foul", 8),
    ("corner", 6),
    ("save", 10),
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def build_event(match_id, home_team, away_team, scores, game_minute):
    team = random.choice((home_team, away_team))
    opponent = away_team if team == home_team else home_team
    event_type = random.choices(
        [event[0] for event in EVENT_WEIGHTS],
        weights=[event[1] for event in EVENT_WEIGHTS],
        k=1,
    )[0]
    if event_type == "goal":
        scores[team] += 1

    return {
        "event_id": str(uuid.uuid4()),
        "match_id": match_id,
        "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "game_minute": min(game_minute, 90),
        "event_type": event_type,
        "team": team,
        "opponent": opponent,
        "home_team": home_team,
        "away_team": away_team,
        "score_home": scores[home_team],
        "score_away": scores[away_team],
        "player": random.choice(TEAMS[team]),
        "successful": random.choice((True, True, True, False))
        if event_type in ("pass", "tackle")
        else None,
    }


def create_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                acks="all",
                retries=10,
                max_block_ms=10000,
                api_version_auto_timeout_ms=5000,
            )
            logger.info("Connected to Kafka at %s", BOOTSTRAP_SERVERS)
            return producer
        except NoBrokersAvailable:
            logger.info("Waiting for Kafka at %s", BOOTSTRAP_SERVERS)
            time.sleep(2)


def main():
    if EVENT_INTERVAL_MS <= 0 or GAME_MINUTES_PER_SECOND <= 0:
        raise ValueError("Event interval and game speed must both be positive.")

    producer = create_producer()
    home_team, away_team = tuple(TEAMS)
    match_number = 1
    match_started = time.monotonic()
    scores = {home_team: 0, away_team: 0}
    next_event_at = time.monotonic()
    interval_seconds = EVENT_INTERVAL_MS / 1000.0

    logger.info(
        "Simulating %s vs %s; emitting one event every %d ms",
        home_team,
        away_team,
        EVENT_INTERVAL_MS,
    )
    try:
        while True:
            elapsed = time.monotonic() - match_started
            game_minute = int(elapsed * GAME_MINUTES_PER_SECOND)
            if game_minute >= 90:
                match_number += 1
                match_started = time.monotonic()
                scores = {home_team: 0, away_team: 0}
                game_minute = 0

            event = build_event(
                f"friendly-{match_number:03d}",
                home_team,
                away_team,
                scores,
                game_minute,
            )
            producer.send(TOPIC, key=event["match_id"], value=event).get(timeout=10)
            logger.info(
                "match=%s minute=%02d event=%s team=%s score=%d-%d",
                event["match_id"],
                event["game_minute"],
                event["event_type"],
                event["team"],
                event["score_home"],
                event["score_away"],
            )

            next_event_at += interval_seconds
            time.sleep(max(0, next_event_at - time.monotonic()))
    except KeyboardInterrupt:
        logger.info("Stopping simulated match producer.")
    except KafkaError:
        logger.exception("Kafka producer failed.")
        raise
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    main()