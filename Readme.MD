# Taxi Streaming Platform — Architecture & Scaling Document

## 1. What's here (local demo)

```
docker-compose.yml     3-broker Kafka (KRaft), postgres, kafka-exporter,
                        Prometheus, Grafana
schema.sql              raw_events + window_metrics tables (postgres hypertable)
producer.py              reads NYC taxi parquet/csv, streams to Kafka at 10-50 events/s
consumer.py              consumes, windows, writes to DB, exposes Prometheus metrics
prometheus/prometheus.yml  scrape config: consumer app + kafka-exporter + self
requirements.txt         Python dependencies
```

### Running it

```bash
docker compose up -d
# wait for kafka-topic-init to report the topic description, then:
pip install -r requirements.txt --break-system-packages

python producer.py --file yellow_tripdata_2023-01.parquet --rate 25 &
python consumer.py
```

- Kafka brokers: `localhost:9092`, `:9093`, `:9094`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000` (admin/admin) — point it at the Prometheus
  datasource and build panels on `taxi_consumer_lag`, `taxi_window_trips`,
  `taxi_events_processed_total`, and `kafka_*` metrics from kafka-exporter.
- postgres: `localhost:5432`, db `taxi`, user/pass `postgres`/`postgres`.

### Design decisions made for the local environment (documented per the
assessment's guidance to state assumptions rather than block on them)

- **KRaft mode, no Zookeeper** — fewer moving parts for a 3-node local cluster.
- **Replication factor 3** on the topic, matching 3 brokers. On a
  resource-constrained machine, drop to a single broker + replication
  factor 1 and say so explicitly in the demo.
- **kafka-exporter over JMX** — simpler to wire up locally; production would
  likely use both (JMX for broker internals, kafka-exporter/Burrow for lag).
- **Event-time windowing with a 60s watermark** — the producer intentionally
  emits ~2% of events "late" to make out-of-order handling demonstrable
  rather than theoretical.

---

## 2. Production architecture: scaling to 50,000 events/sec

The local setup above tops out well below 50k/s — a single-partition
consumer instance, one small Postgres node, and a 3-broker cluster sized for
a laptop. Getting to 50k/s sustained on a cloud provider means scaling each
tier independently, since they don't bottleneck at the same point.

### 2.1 Ingestion — Kafka

- **Managed cluster**: Amazon MSK, Confluent Cloud, or equivalent, rather
  than self-managed brokers — offloads broker patching, ZK/KRaft quorum
  management, and rebalancing.
- **Partition count**: 50k events/sec needs to be split across enough
  partitions that no single partition (and therefore no single consumer)
  becomes the bottleneck. A reasonable starting point is 50-100 partitions
  on `taxi-trips-stream`, sized so each partition carries roughly
  500-1,000 events/sec — comfortably within what one consumer thread can
  process, with headroom.
- **Producer side**: multiple producer instances (one per data source /
  region), using `acks=all` with `linger.ms` batching and compression
  (`lz4` or `zstd`) to keep broker-side write amplification down at this
  volume.
- **Broker sizing**: at minimum a 3-broker cluster (matching replication
  factor 3) sized on network throughput and disk IOPS, not just CPU — at
  50k events/sec with reasonably-sized JSON payloads, sustained network
  throughput is usually the first thing to size for.

### 2.2 Stream processing

- Native `kafka-python` single-process consumption (what this repo uses
  locally) does not scale to 50k/s — move to one of:
  - **PySpark Structured Streaming** on a small cluster (e.g. EMR/Databricks),
    reading Kafka as a streaming source, with watermarking and
    `groupBy(window(...))` doing natively what `consumer.py` does by hand.
  - **A consumer group with N instances** (N ≈ partition count / target
    per-consumer throughput), each running the same logic as `consumer.py`,
    horizontally scaled via Kubernetes HPA on consumer lag.
- Either way, **consumer group parallelism must match partition count** —
  more consumer instances than partitions just sit idle.
- **Windowing state**: the in-memory `deque`-based window in `consumer.py`
  works for a single process; at scale, window state should live in a
  distributed store (Spark's own state store, or Flink's keyed state) so a
  consumer restart doesn't lose the in-flight window.

### 2.3 Storage / OLAP

- Single-node postgres is fine for a demo; at 50k writes/sec sustained,
  move to:
  - **ClickHouse cluster** (sharded + replicated) — well suited to this
    workload: high-throughput append-only inserts, columnar storage for the
    analytical queries (peak hours, revenue by payment type), and native
    support for materialized views doing continuous aggregation instead of
    the manual upsert logic in `flush_batch()`.
  - If staying on Postgres-family: postgres's multi-node (distributed
    hypertables) or a sharding layer such as Citus, plus moving from
    row-by-row upserts to `COPY`-based bulk loads.
- **Write path**: batch inserts (this repo already batches; at scale the
  batch size/interval should be tuned per sink — larger batches reduce
  per-write overhead but increase end-to-end latency and the amount of
  reprocessing on a consumer crash).

### 2.4 Observability

- **Consumer lag** is the single most important signal at this scale — an
  aggregate lag dashboard per consumer group, alerting when lag grows
  faster than it drains.
- **Cluster health**: broker under-replicated-partition count, controller
  election frequency, request/response latency percentiles.
- **Pipeline throughput**: events/sec in vs. events/sec written, to catch
  silent drops between Kafka and the sink.
- At 50k events/sec, Prometheus scrape intervals and cardinality need care
  — avoid per-event labels (e.g. don't label metrics by `event_id`), keep
  label sets bounded (partition number, consumer group, sink table).

### 2.5 Backpressure & failure handling

- **Backpressure**: if the sink (ClickHouse/Postgres) slows down, the
  consumer should widen its batch/flush interval and let Kafka retain the
  backlog (Kafka is the buffer) rather than crashing or dropping data —
  this is why `flush_batch()` returns success/failure and only commits
  offsets on success, rather than committing unconditionally.
- **Out-of-order / late data**: a fixed watermark (as used locally) is a
  reasonable default; at true production scale with multiple producers and
  network variance, a dynamic watermark (e.g. Flink's, or Spark's
  `withWatermark`) that adapts to observed lateness is more robust than a
  hardcoded grace period.
- **Exactly-once vs at-least-once**: this design is at-least-once (dedup via
  `ON CONFLICT DO NOTHING` on `event_id`). True exactly-once would need
  Kafka transactions coordinated with the sink write, which adds
  meaningful complexity/latency — worth calling out as a deliberate
  trade-off rather than an oversight if asked in a demo.

### 2.6 Summary of the scaling path

| Component        | Local (this repo)          | Production (50k/s)                          |
|-------------------|-----------------------------|-----------------------------------------------|
| Kafka             | 3 brokers, 6 partitions     | Managed cluster, 50-100+ partitions           |
| Stream processing | 1 Python consumer process   | Spark Structured Streaming / N-way consumer group |
| Storage           | postgres, single node    | ClickHouse cluster (sharded+replicated)       |
| Windowing state   | In-memory deque             | Distributed state store (Spark/Flink)         |
| Write path        | Batched upsert, ~200/batch  | Bulk/COPY loads, tuned batch size             |
| Observability     | Prometheus + Grafana, 1 node| Same stack, scaled + alerting on lag/URPs     |# taxi_streaming
