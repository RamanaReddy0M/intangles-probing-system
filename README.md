# Intangles Probing System

A vehicle telemetry ingestion and quality probing backend that classifies device events into REALTIME, GOOD, or BAD lanes using Kafka, Redis, and PostgreSQL.

## Demo

https://github.com/user-attachments/assets/demo.mp4

## Prerequisites

- Java 17
- Maven 3.8+
- Docker & Docker Compose

## Setup

```bash
# Start infrastructure (Kafka, Zookeeper, Kafka UI, Redis, PostgreSQL)
make setup

# Run the application
make run
```

The app starts on **http://localhost:8080**.

## Services (via Docker Compose)

| Service   | Port  |
|-----------|-------|
| Kafka     | 9092  |
| Kafka UI  | 8090  |
| Redis     | 6379  |
| PostgreSQL| 5432  |
| Zookeeper | 2181  |

## API Endpoints

### Event Ingestion
- `POST /api/v1/events/ingest` — ingest a single telemetry event
- `POST /api/v1/events/ingest/batch` — ingest a list of events
- `GET /api/v1/events/health` — Kafka connection status and topic list

### Demo Data
- `GET /api/v1/demo/preview` — preview generated demo events without publishing
- `POST /api/v1/demo/generate` — generate and publish demo events to Kafka

### Probing Results
- `GET /api/v1/probing/events?deviceId=1&lane=GOOD` — list qualified events (both filters optional)
- `GET /api/v1/probing/results?deviceId=1` — events for a specific device
- `GET /api/v1/probing/summary` — lane counts and per-device breakdown

## Makefile Targets

```
make setup       # docker-up + resolve Maven dependencies
make run         # start Spring Boot app
make compile     # compile only
make docker-up   # start Docker containers
make docker-down # stop Docker containers
make clean       # clean build artifacts
make redis-flush # flush all Redis keys (reset device state)
make db-reset    # truncate qualified_events table and reset sequence
```
