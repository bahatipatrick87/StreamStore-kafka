# StreamStore

Minimal Kafka playground consisting of an order producer (`producer.py`) and tracker (`tracker.py`).  
Both scripts can run directly on your machine or inside Docker containers.

## Prerequisites

- Python 3.10+
- Docker Desktop (for container-based runs)
- `confluent-kafka` dependency (installed automatically via `pip install -r requirements.txt`)

## Local workflow

1. Start Kafka via Docker (single-node KRaft broker):
   ```bash
   docker compose up -d kafka
   ```
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
3. Run the consumer to observe events:
   ```bash
   export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
   python tracker.py
   ```
4. In a second shell, send an order event:
   ```bash
   python producer.py --user alice --item pasta --quantity 2
   ```

## Full Docker workflow

The provided `Dockerfile` packages both scripts. The compose file defines
three services: Kafka, a one-shot producer, and a long-running tracker.

```bash
docker compose up --build
```

Logs from the `tracker` service will show received orders once the `producer`
finishes publishing.

To send new events while containers are running:

```bash
docker compose run --rm producer python producer.py --item salad
```

## Configuration

| Variable                  | Default        | Description                         |
|---------------------------|----------------|-------------------------------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka connection string             |
| `KAFKA_TOPIC`             | `orders`       | Topic shared by producer/consumer   |
| `KAFKA_GROUP_ID`          | `order-tracker`| Consumer group identifier           |

You can pass these variables either via your shell environment (local run) or
through `docker compose` overrides.

