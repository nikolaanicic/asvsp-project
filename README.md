# Big Data Football Analytics

**Course:** Architectures and Systems for Big Data  
**Student:** Nikola Anicic
**Project Domain:** Football (soccer) match and event analysis.

## 📌 Project Overview

This project implements a complete big data pipeline for analysing football data. It combines:

- **Batch dataset:** [StatsBomb Open Data](https://github.com/statsbomb/open-data) – detailed event data for >300 MB of matches.
- **Streaming dataset:** A simulated live football match, with events produced on a configurable millisecond cadence and published to Kafka.

The data lake is organised into three zones on HDFS:
- **Raw:** Original JSON files as ingested.
- **Transformed:** Flattened Parquet files prepared once and reused by every batch query.
- **Curated:** Results of analytical queries stored in MongoDB for fast access.

Batch processing (10 complex queries using window functions) reads persistent transformed Parquet data instead of parsing raw JSON on every run. Apache Spark Structured Streaming consumes simulated match events from Kafka and writes live scores, rolling activity, and high-scoring alerts to MongoDB. Airflow orchestrates the batch jobs. Results are available through Mongo Express and Metabase.

## 🏛️ Architecture

**Components:**
- **HDFS** – Hadoop Distributed File System (data lake).
- **Apache Spark** – batch and stream processing.
- **Apache Kafka** – ingestion of simulated live match events.
- **MongoDB** – storage of curated results.
- **Apache Airflow** – workflow orchestration.
- **Hue** – exploration of HDFS/Hive data.
- **Metabase** – dashboards and visualisation.
- **Docker** – containerisation of all services.

## 📊 Batch Analysis – 10 Queries (with window functions)

| # | Question | Window function used |
|---|----------|----------------------|
| 1 | Top 10 goalscorers of all time | ROW_NUMBER() |
| 2 | Pass completion % per team per match (with running average) | AVG() OVER (PARTITION BY team ORDER BY match_date) |
| 3 | Average xG per shot by player, and rank within competition | DENSE_RANK() OVER (PARTITION BY competition ORDER BY avg_xg DESC) |
| 4 | Players with most dribbles – show previous season's count as comparison | LAG() OVER (PARTITION BY player ORDER BY season) |
| 5 | Most frequent assist combinations (passer → scorer) – count over last 10 matches | SUM() OVER (PARTITION BY passer, scorer ORDER BY match_date ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) |
| 6 | Shots and conversion rate by position – percentile rank within league | PERCENT_RANK() OVER (PARTITION BY league ORDER BY conversion_rate) |
| 7 | Counter‑press events leading to turnovers – rolling 5‑match average | AVG() OVER (PARTITION BY team ORDER BY match_date ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) |
| 8 | Average possession duration per team – difference from league average | AVG(possession_duration) OVER () – to compute league avg then subtract |
| 9 | Cross completion rates by team – rank by season | RANK() OVER (PARTITION BY season ORDER BY cross_completion DESC) |
|10 | Goals per season per competition – year‑over‑year growth | LAG(goals) OVER (PARTITION BY competition ORDER BY season) |

*All queries are implemented in `spark/jobs/batch_processor.py`.*

## ⚡ Stream Processing – Live Queries

The `kafka-producer` container simulates a match and emits events to the `football-events` topic every 500 ms by default. Game time advances at one simulated minute per real second. Configure `EVENT_INTERVAL_MS` and `GAME_MINUTES_PER_SECOND` in Compose to change the pace.

The always-on `stream-processor` container runs Spark Structured Streaming and writes these live queries into the `statsbomb_live` MongoDB database:

1. **Live scoreboard:** Current home/away score and simulated match minute.
2. **Team activity:** Event, shot, goal, and successful-pass counts in overlapping 10-second windows, advancing every 5 seconds.
3. **High-scoring alerts:** Teams scoring at least three goals in a one-minute window, evaluated every 15 seconds.
4. **Shot conversion:** Team goals divided by shots plus goals in overlapping two-minute windows, advancing every 30 seconds.
5. **Team momentum:** A weighted activity score in overlapping 30-second windows, advancing every 10 seconds. Goals, shots, corners, successful passes, and successful tackles contribute; weights are an indicative proxy, not a calibrated football metric.
6. **Player contribution:** Rolling two-minute counts of events, passes, successful passes, shots, goals, and successful tackles per player, plus pass completion rate and a weighted contribution score.

View results in Mongo Express at `http://localhost:8083`, under `statsbomb_live` collections `live_scoreboard`, `live_team_activity`, `live_high_scoring_alerts`, `live_shot_conversion`, `live_team_momentum`, and `live_player_contribution`. Stream processing code is in `spark/jobs/stream_processor.py`.

## 🚀 How to Run

### Prerequisites
- Docker and Docker Compose installed.

### Steps

1. Clone this repository.
2. Ensure the StatsBomb JSON files are in `data/data/` (`events/`, `matches/`, `lineups/`, and `competitions.json`), then start the stack:
   ```bash
   docker compose up --build
   ```
   Compose starts the services and builds the Airflow image if needed. The `statsbomb-loader` service uploads the source data to HDFS once. Airflow then automatically prepares the Parquet datasets under `/transformed/statsbomb`; this initial preparation can take a while. Wait for the `prepare_statsbomb_batch_lake` DAG to succeed in Airflow at `http://localhost:8282` before triggering any batch query DAGs.

   Live-event simulation and processing start automatically with Compose. Check their logs with `docker compose logs -f kafka-producer stream-processor`; the Spark UI is at `http://localhost:8080`.

   The loader checks the HDFS file counts against the local datasets before uploading and skips files that are already present; readiness markers let both stages skip repeat work. To reload changed source files, remove `/raw/statsbomb/_RAW_READY` and `/transformed/statsbomb/_READY` in HDFS, restart the `statsbomb-loader` service, and trigger the preparation DAG again in Airflow.
