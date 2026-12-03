# graff

Telemetry but Graff?

## Kafka telemetry → FalkorDBLite demo

A [marimo](https://marimo.io) notebook that consumes network-flow telemetry from
Kafka with `confluent-kafka` and loads it as a link graph into an embedded
FalkorDB via `falkordblite`. Kafka is mocked by default; the notebook explains
every step inline.

## Run it

Needs Python 3.10+ on Linux or macOS (falkordblite ships the `redis-server` +
FalkorDB module binaries in the wheel; there's no Windows build, use WSL).

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt

marimo edit telemetry_to_falkor.py     # interactive, editable
# or
marimo run telemetry_to_falkor.py      # read-only app view
# or headless, as a plain script
python telemetry_to_falkor.py
```

The graph is persisted to `data/telemetry.db` next to the notebook.

## Against real Kafka

```bash
export KAFKA_BOOTSTRAP=broker1:9092
marimo edit telemetry_to_falkor.py
```

Add SASL/SSL keys to `KAFKA_CONF` in the config cell if your cluster needs
them. `to_link()` is the only function that knows the message shape. See
section 10 of the notebook for the rest of the changes.

## What's in the notebook

1. Config (topic, group, batch size)
2. Seeded mock flow generator, with ~1% deliberately malformed records
3. `MockConsumer`: same `subscribe/poll/commit/close` surface as `confluent_kafka.Consumer`,
   returning real `KafkaError` objects for partition EOF
4. Consumer factory (mock vs real via `KAFKA_BOOTSTRAP`)
5. Embedded FalkorDB start-up
6. Message → link transform + dead-letter handling
7. Batched `UNWIND … MERGE` upsert, with per-batch pre-aggregation
8. Poll / batch / write / commit loop (at-least-once)
9. Queries: busiest links, fan-out (scan detection), multi-hop paths, Mermaid diagram,
   free-form read-only Cypher box
10. Checklist for moving to a real cluster

## Graph model

```
(:Host {name, ip, zone})
  -[:CONNECTS {port, proto, count, bytes, first_seen, last_seen}]->
(:Host)
```

One edge per `(src, dst, port, proto)`; repeated flows increment counters
rather than adding edges.
