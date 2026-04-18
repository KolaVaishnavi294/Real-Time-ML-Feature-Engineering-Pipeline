# Real-Time ML Feature Engineering Pipeline

A robust, real-time feature engineering pipeline orchestrating Apache Kafka, Apache Flink, and a simple observability dashboard. Built for computing ML features with sub-minute latencies and structured to handle late data gracefully.

## Architecture
- **Zookeeper & Kafka**: Manages `user-events`, `content-metadata` (compacted), and `feature-store` (compacted).
- **Data Producer**: Python script simulating normal and deliberately late (>35s) user interaction events in accelerated time.
- **Apache Flink**: Streams event logs, handles missing ordering with a 30-second Out-of-Orderness Watermark Strategy, performs tumbling/sliding aggregations, and natively upserts to the feature store.
- **Dashboard**: A Flask web application consuming the `feature-store` directly. Exposes a live UI with entity lookups and global metrics (Freshness, Watermark Lag, Late Drops).

## Setup Instructions

1. Ensure Docker and Docker Compose are installed.
2. Verify you have created an `.env` file based on `.env.example`:
    ```bash
    cp .env.example .env
    ```
3. Boot up the entire pipeline:
    ```bash
    docker-compose up --build -d
    ```

**Note**: The startup orchestrates multiple healthchecks. The Producer and Dashboard will wait until Kafka successfully initializes its topics. Flink job submission will wait until Job/Task Managers are ready.

## Component Verification
- **Flink Dashboard**: `http://localhost:8081` view the feature job's topology and backpressure.
- **Observability Dashboard**: `http://localhost:8501` to view global features, lag, and view specific entities (try `user_10` or `content_5`).

## Stop Services
```bash
docker-compose down -v
```
