import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium", app_title="Kafka telemetry -> FalkorDBLite")


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Kafka telemetry → FalkorDBLite link graph

    This notebook reads network-flow telemetry from a Kafka topic with the
    **confluent-kafka** client, turns every flow record into a *link*
    (`source host → destination host on port X`) and upserts those links into an
    **embedded FalkorDB** graph via **falkordblite**. Then it queries the graph.

    Kafka is **mocked** here: `MockConsumer` implements the same methods the
    pipeline calls on a real `confluent_kafka.Consumer` (`subscribe`, `poll`,
    `commit`, `close`) and returns objects shaped like real `Message`s, including
    real `KafkaError` objects. Set `KAFKA_BOOTSTRAP` in the environment and the
    exact same pipeline code runs against a real cluster.

    ## What happens, in order

    | Step | Cell | What it does |
    |---|---|---|
    | 1 | Config | Topic, group id, batch size, how much fake data to generate |
    | 2 | Mock data | Builds a small fake network and generates flow events, incl. a few bad ones |
    | 3 | MockConsumer | A stand-in for `confluent_kafka.Consumer` |
    | 4 | Consumer factory | Real consumer if `KAFKA_BOOTSTRAP` is set, mock otherwise |
    | 5 | FalkorDBLite | Starts an embedded Redis + FalkorDB process, backed by a local file |
    | 6 | Transform | Kafka message bytes → validated link row (or a dead-letter entry) |
    | 7 | Writer | Batch of link rows → one `UNWIND … MERGE` Cypher query |
    | 8 | Consume loop | poll → transform → batch → write → commit |
    | 9+ | Queries | Top talkers, fan-out detection, paths, a diagram, and a free-form Cypher box |
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.mermaid(
        """
        flowchart LR
            G[Mock flow generator] -->|JSON bytes| K[(Kafka topic<br/>net.flows)]
            K -->|poll| C[Consumer<br/>mock or confluent]
            C --> T[transform<br/>validate + flatten]
            T -->|bad msg| D[dead-letter list]
            T -->|link rows| B[batch + pre-aggregate]
            B -->|UNWIND MERGE| F[(FalkorDBLite<br/>graph: net_links)]
            B -->|after write ok| CM[commit offsets]
            F --> Q[Cypher queries]
        """
    )
    return


@app.cell
def _():
    import json
    import os
    import random
    import time
    import zlib
    from collections import defaultdict
    from dataclasses import dataclass, field
    from pathlib import Path

    import marimo as mo
    from confluent_kafka import Consumer, KafkaError, TopicPartition
    from redislite.falkordb_client import FalkorDB

    return (
        Consumer,
        FalkorDB,
        KafkaError,
        Path,
        TopicPartition,
        dataclass,
        defaultdict,
        field,
        json,
        mo,
        os,
        random,
        time,
        zlib,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. Config

    Two knobs are interactive. Moving either re-runs everything downstream
    (marimo is reactive: cells re-run when a variable they read changes), so the
    graph is rebuilt from scratch each time.

    - **Events to generate** – size of the fake topic. Ignored with real Kafka.
    - **Batch size** – how many messages are collected before one write to
      FalkorDB and one offset commit. Bigger = fewer round trips, but more
      messages to re-process if the process dies mid-batch.
    """)
    return


@app.cell
def _(mo):
    n_events = mo.ui.slider(500, 20000, step=500, value=5000, label="Events to generate", debounce=True)
    batch_size = mo.ui.slider(50, 2000, step=50, value=500, label="Batch size", debounce=True)
    mo.vstack([n_events, batch_size])
    return batch_size, n_events


@app.cell
def _(os):
    TOPIC = "net.flows"
    GRAPH_NAME = "net_links"
    PARTITIONS = 3  # mock only; a real topic has whatever it was created with

    # Standard librdkafka config. Every key here is valid for a real Consumer.
    # enable.auto.commit=False -> we commit manually, only after FalkorDB accepted the batch.
    # enable.partition.eof=True -> the consumer tells us when it reaches the end of a partition,
    #                              which lets this demo stop once the topic is drained.
    KAFKA_CONF = {
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "mock://"),
        "group.id": "falkor-link-loader",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    }
    USE_MOCK = "KAFKA_BOOTSTRAP" not in os.environ
    return GRAPH_NAME, KAFKA_CONF, PARTITIONS, TOPIC, USE_MOCK


@app.cell(hide_code=True)
def _(KAFKA_CONF, TOPIC, USE_MOCK, mo):
    mo.callout(
        mo.md(
            f"Kafka mode: **{'MOCK' if USE_MOCK else 'REAL'}** · "
            f"bootstrap `{KAFKA_CONF['bootstrap.servers']}` · topic `{TOPIC}` · "
            f"group `{KAFKA_CONF['group.id']}`"
        ),
        kind="info" if USE_MOCK else "success",
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. Mock telemetry

    A small fake network, grouped into zones:

    ```
    internet clients ─443─► lb-01 ─8080─► web-01..03 ─8443─► app-01..02 ─5432─► db-01
                                                                         └─6379─► cache-01
    jump-01  ─22─► every server            (admin traffic)
    wks-13   ─22/445/3389/5432─► lots of things   (a compromised workstation scanning sideways)
    ```

    Each event is a JSON flow record, the sort of thing a NetFlow/IPFIX collector,
    Zeek, or a cloud VPC flow-log shipper would put on Kafka:

    ```json
    {"ts": 1764720000123,
     "src": {"host": "web-02", "ip": "10.1.1.12", "zone": "web"},
     "dst": {"host": "app-01", "ip": "10.2.1.21", "zone": "app"},
     "dst_port": 8443, "proto": "tcp", "bytes": 5120}
    ```

    About 1% of events are deliberately broken (truncated JSON, missing fields,
    non-numeric port) so the dead-letter path gets exercised.

    The generator uses a fixed seed, so you get the same data every run.
    """)
    return


@app.cell
def _(json, random):
    HOSTS = {
        # name: (ip, zone)
        **{f"ext-{i}": (f"203.0.113.{10 + i}", "internet") for i in range(1, 6)},
        "lb-01": ("10.0.0.5", "dmz"),
        **{f"web-0{i}": (f"10.1.1.1{i}", "web") for i in range(1, 4)},
        **{f"app-0{i}": (f"10.2.1.2{i}", "app") for i in range(1, 3)},
        "db-01": ("10.3.1.31", "data"),
        "cache-01": ("10.3.1.32", "data"),
        "jump-01": ("10.9.0.2", "mgmt"),
        "wks-13": ("10.50.4.13", "corp"),
    }

    def _ep(name):
        ip, zone = HOSTS[name]
        return {"host": name, "ip": ip, "zone": zone}

    def generate_flows(n, seed=42, start_ms=1_764_720_000_000):
        """Return a list of (key_bytes, value_bytes) tuples, i.e. raw Kafka records."""
        rng = random.Random(seed)
        webs = [h for h in HOSTS if h.startswith("web-")]
        apps = [h for h in HOSTS if h.startswith("app-")]
        exts = [h for h in HOSTS if h.startswith("ext-")]
        servers = [h for h, (_, z) in HOSTS.items() if z in ("dmz", "web", "app", "data")]

        # (weight, function returning (src, dst, port, bytes))
        patterns = [
            (30, lambda: (rng.choice(exts), "lb-01", 443, rng.randint(500, 20_000))),
            (25, lambda: ("lb-01", rng.choice(webs), 8080, rng.randint(500, 20_000))),
            (20, lambda: (rng.choice(webs), rng.choice(apps), 8443, rng.randint(200, 8_000))),
            (10, lambda: (rng.choice(apps), "db-01", 5432, rng.randint(100, 50_000))),
            (8, lambda: (rng.choice(apps), "cache-01", 6379, rng.randint(50, 2_000))),
            (2, lambda: ("jump-01", rng.choice(servers), 22, rng.randint(1_000, 100_000))),
            (5, lambda: ("wks-13", rng.choice(servers), rng.choice([22, 445, 3389, 5432]), rng.randint(40, 120))),
        ]
        weights = [w for w, _ in patterns]
        makers = [f for _, f in patterns]

        records = []
        ts = start_ms
        for _ in range(n):
            ts += rng.randint(1, 250)
            src, dst, port, nbytes = rng.choices(makers, weights)[0]()
            event = {"ts": ts, "src": _ep(src), "dst": _ep(dst), "dst_port": port, "proto": "tcp", "bytes": nbytes}
            value = json.dumps(event).encode()

            roll = rng.random()
            if roll < 0.004:
                value = value[: len(value) // 2]                       # truncated JSON
            elif roll < 0.007:
                event.pop("dst"); value = json.dumps(event).encode()   # missing field
            elif roll < 0.010:
                event["dst_port"] = "https"; value = json.dumps(event).encode()  # wrong type

            records.append((src.encode(), value))
        return records

    return HOSTS, generate_flows


@app.cell
def _(generate_flows, mo, n_events):
    raw_records = generate_flows(n_events.value)
    mo.md(f"Generated **{len(raw_records):,}** raw records. First one:\n\n```\nkey   = {raw_records[0][0]!r}\nvalue = {raw_records[0][1].decode()}\n```")
    return (raw_records,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. The mock consumer

    The real `confluent_kafka.Consumer` is a C extension wrapping librdkafka, so
    you can't subclass it or create `Message` objects yourself. Instead the mock
    copies its **interface**:

    | Real API | Mock behaviour |
    |---|---|
    | `Consumer(conf)` | Accepts the same dict; reads `group.id`, `enable.partition.eof` |
    | `subscribe([topic])` | Records the topic |
    | `poll(timeout)` | Returns one message, round-robin across partitions; `None` when nothing left (exactly like a real empty poll) |
    | `msg.error()` | `None` for data; a **real** `KafkaError(_PARTITION_EOF)` once per partition at the end |
    | `msg.key()/value()/topic()/partition()/offset()/timestamp()` | Same return types as the real thing |
    | `commit(asynchronous=False)` | Stores *next offset to read* per partition, the same convention Kafka uses |
    | `close()` | Marks closed |

    Records are spread over partitions by `crc32(key) % partitions` (not Python's `hash()`, which is randomised per process for bytes, so partitions would change every run), so all flows
    from one source host land in the same partition, in order, which is what
    Kafka's default partitioner does with keyed messages.
    """)
    return


@app.cell
def _(KafkaError, TopicPartition, dataclass, defaultdict, zlib):
    @dataclass
    class MockMessage:
        _topic: str
        _partition: int
        _offset: int
        _key: bytes | None
        _value: bytes | None
        _ts: int = 0
        _error: KafkaError | None = None

        def topic(self): return self._topic
        def partition(self): return self._partition
        def offset(self): return self._offset
        def key(self): return self._key
        def value(self): return self._value
        def error(self): return self._error
        def timestamp(self): return (1, self._ts)  # (TIMESTAMP_CREATE_TIME, ms)

    class MockConsumer:
        """Drop-in stand-in for confluent_kafka.Consumer, backed by an in-memory list."""

        def __init__(self, conf, records, topic, partitions=3):
            self.conf = conf
            self._eof_enabled = bool(conf.get("enable.partition.eof", False))
            self._topic = topic
            self._parts = defaultdict(list)
            for key, value in records:
                self._parts[zlib.crc32(key or b"") % partitions].append((key, value))
            self._partitions = sorted(self._parts)
            self._pos = {p: 0 for p in self._partitions}       # next offset to hand out
            self._eof_sent = set()
            self._rr = 0                                       # round-robin cursor
            self.committed_offsets = {}                        # partition -> next offset
            self.subscribed = []
            self.closed = False

        def subscribe(self, topics, **_):
            if self._topic not in topics:
                raise ValueError(f"mock only serves topic {self._topic!r}")
            self.subscribed = list(topics)

        def poll(self, timeout=None):
            if not self.subscribed or self.closed:
                raise RuntimeError("poll() before subscribe() or after close()")
            for _ in range(len(self._partitions)):
                p = self._partitions[self._rr % len(self._partitions)]
                self._rr += 1
                off = self._pos[p]
                if off < len(self._parts[p]):
                    key, value = self._parts[p][off]
                    self._pos[p] += 1
                    return MockMessage(self._topic, p, off, key, value)
                if self._eof_enabled and p not in self._eof_sent:
                    self._eof_sent.add(p)
                    return MockMessage(self._topic, p, off, None, None,
                                       _error=KafkaError(KafkaError._PARTITION_EOF))
            return None  # nothing available within "timeout"

        def commit(self, message=None, offsets=None, asynchronous=True):
            if offsets:
                for tp in offsets:
                    self.committed_offsets[tp.partition] = tp.offset
            elif message is not None:
                self.committed_offsets[message.partition()] = message.offset() + 1
            else:
                # commit "current position" for every partition, like the real no-arg commit
                self.committed_offsets.update(self._pos)
            return [TopicPartition(self._topic, p, o) for p, o in self.committed_offsets.items()]

        def assignment(self):
            return [TopicPartition(self._topic, p) for p in self._partitions]

        def close(self):
            self.closed = True

    return (MockConsumer,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. Consumer factory

    The one place the pipeline decides mock vs real. Everything after this cell
    only calls methods that exist on both. With real Kafka you'd normally also
    pass `on_assign`/`on_revoke` callbacks to `subscribe()` to flush the current
    batch on a rebalance; the demo skips that because the mock never rebalances.
    """)
    return


@app.cell
def _(Consumer, KAFKA_CONF, MockConsumer, PARTITIONS, TOPIC, USE_MOCK, raw_records):
    def make_consumer():
        if USE_MOCK:
            return MockConsumer(KAFKA_CONF, raw_records, TOPIC, partitions=PARTITIONS)
        return Consumer(KAFKA_CONF)

    return (make_consumer,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. Start FalkorDBLite

    `FalkorDB(path)` from `redislite.falkordb_client` (the package is installed
    as `falkordblite` but imports as `redislite`):

    1. Spawns a private `redis-server` child process with the FalkorDB module
       loaded. No Docker, no separate install.
    2. Talks to it over a **unix socket** in a temp dir (no TCP port opened).
    3. Persists the dataset to the file you give it (`data/telemetry.db` here),
       so the graph survives restarting the notebook.
    4. Shuts the server down when the object is closed / garbage collected.

    The returned object is the normal `falkordb` Python client, so
    `select_graph()`, `query()`, `ro_query()` work exactly as they would against
    a FalkorDB server. Moving to a server later means swapping this one line
    for `falkordb.FalkorDB(host=..., port=...)`.

    This cell has no reactive inputs, so it runs once per session and the same
    server is reused when you move the sliders.
    """)
    return


@app.cell
def _(FalkorDB, Path, mo):
    DATA_DIR = Path(mo.notebook_dir() or ".") / "data"
    DATA_DIR.mkdir(exist_ok=True)
    db = FalkorDB(str(DATA_DIR / "telemetry.db"))
    mo.md(f"FalkorDBLite running (redis-server pid `{db.client.pid}`). Socket: `{db.client.socket_file}` · file: `{DATA_DIR / 'telemetry.db'}`")
    return (db,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 6. Graph model and transform

    ```
    (:Host {name, ip, zone}) -[:CONNECTS {port, proto, count, bytes, first_seen, last_seen}]-> (:Host)
    ```

    - **One node per host**, identified by `name`.
    - **One edge per (src, dst, port, proto)**. Repeat flows don't add edges,
      they bump `count` and `bytes` and widen the `first_seen`/`last_seen` window.
      That's the key decision: the graph stores *links*, not individual events.
      100k flows between the same two boxes on 443 is still one edge.

    `to_link()` turns a Kafka message into a flat dict, or raises `ValueError`
    with a reason. The loop catches that and puts the message in a dead-letter
    list with its partition/offset so you can find it again. In production that
    list would be a produce to a `net.flows.dlq` topic.
    """)
    return


@app.cell
def _(json):
    def to_link(msg):
        try:
            ev = json.loads(msg.value())
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise ValueError(f"bad json: {exc.msg if hasattr(exc, 'msg') else exc}") from None
        try:
            src, dst = ev["src"], ev["dst"]
            row = {
                "src": str(src["host"]), "src_ip": str(src["ip"]), "src_zone": str(src["zone"]),
                "dst": str(dst["host"]), "dst_ip": str(dst["ip"]), "dst_zone": str(dst["zone"]),
                "port": int(ev["dst_port"]),
                "proto": str(ev.get("proto", "tcp")),
                "bytes": int(ev.get("bytes", 0)),
                "ts": int(ev["ts"]),
            }
        except KeyError as exc:
            raise ValueError(f"missing field {exc}") from None
        except (TypeError, ValueError) as exc:
            raise ValueError(f"bad type: {exc}") from None
        return row

    return (to_link,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 7. Writing a batch to FalkorDB

    Two steps:

    **a) Pre-aggregate in Python.** Within a batch, the same link shows up many
    times (500 messages here typically collapse to ~40 distinct links). Summing
    them first means the Cypher query has fewer rows to `MERGE`. The result is
    identical either way, it's only fewer rows to match.

    **b) One `UNWIND` query per batch.** The whole batch is passed as a single
    parameter `$rows` (a list of maps). `UNWIND` turns it into rows inside the
    database, so it's one round trip per batch instead of one per link.
    Parameters also mean no string-building Cypher, so no injection and the
    query plan is cached.

    ```cypher
    UNWIND $rows AS r
    MERGE (s:Host {name: r.src})              -- find-or-create source node
      SET s.ip = r.src_ip, s.zone = r.src_zone
    MERGE (d:Host {name: r.dst})              -- find-or-create destination node
      SET d.ip = r.dst_ip, d.zone = r.dst_zone
    MERGE (s)-[e:CONNECTS {port: r.port, proto: r.proto}]->(d)
      ON CREATE SET e.count = r.count, e.bytes = r.bytes,
                    e.first_seen = r.first_seen, e.last_seen = r.last_seen
      ON MATCH  SET e.count = e.count + r.count, e.bytes = e.bytes + r.bytes,
                    e.first_seen = CASE WHEN r.first_seen < e.first_seen THEN r.first_seen ELSE e.first_seen END,
                    e.last_seen  = CASE WHEN r.last_seen  > e.last_seen  THEN r.last_seen  ELSE e.last_seen  END
    ```

    Nodes are merged **separately** from the edge on purpose. A single
    `MERGE (s:Host {...})-[:CONNECTS]->(d:Host {...})` would create *new* host
    nodes whenever that whole pattern didn't exist yet, giving duplicate hosts.

    The `(:Host {name})` index makes each node `MERGE` an index lookup rather than
    a label scan. Create it before loading.
    """)
    return


@app.cell
def _(defaultdict):
    UPSERT_LINKS = """
    UNWIND $rows AS r
    MERGE (s:Host {name: r.src})
      SET s.ip = r.src_ip, s.zone = r.src_zone
    MERGE (d:Host {name: r.dst})
      SET d.ip = r.dst_ip, d.zone = r.dst_zone
    MERGE (s)-[e:CONNECTS {port: r.port, proto: r.proto}]->(d)
      ON CREATE SET e.count = r.count, e.bytes = r.bytes,
                    e.first_seen = r.first_seen, e.last_seen = r.last_seen
      ON MATCH  SET e.count = e.count + r.count, e.bytes = e.bytes + r.bytes,
                    e.first_seen = CASE WHEN r.first_seen < e.first_seen THEN r.first_seen ELSE e.first_seen END,
                    e.last_seen  = CASE WHEN r.last_seen  > e.last_seen  THEN r.last_seen  ELSE e.last_seen  END
    """

    def aggregate(rows):
        """Collapse link rows with the same (src, dst, port, proto) into one row."""
        agg = {}
        for r in rows:
            k = (r["src"], r["dst"], r["port"], r["proto"])
            a = agg.get(k)
            if a is None:
                agg[k] = {**{f: r[f] for f in ("src", "src_ip", "src_zone", "dst", "dst_ip", "dst_zone", "port", "proto")},
                          "count": 1, "bytes": r["bytes"], "first_seen": r["ts"], "last_seen": r["ts"]}
            else:
                a["count"] += 1
                a["bytes"] += r["bytes"]
                a["first_seen"] = min(a["first_seen"], r["ts"])
                a["last_seen"] = max(a["last_seen"], r["ts"])
        return list(agg.values())

    def write_batch(graph, rows):
        links = aggregate(rows)
        res = graph.query(UPSERT_LINKS, {"rows": links})
        return len(links), res

    return (write_batch,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 8. The consume loop

    ```
    loop:
        msg = consumer.poll(1.0)
        None                 -> idle poll; stop after N in a row (demo only, a real service keeps going)
        msg.error() == EOF   -> that partition is drained; stop when all are
        msg.error() other    -> log it, skip
        else                 -> to_link(msg) -> batch, or -> dead letters
        batch full?          -> write_batch(); THEN consumer.commit()
    on exit: flush the last partial batch, commit, close
    ```

    **Delivery guarantee: at-least-once.** Offsets are committed only after
    FalkorDB accepted the batch. If the process dies between the write and the
    commit, that batch is re-read on restart and its `count`/`bytes` get added
    twice. Edges and nodes are never duplicated (MERGE), but the counters can be
    inflated. If exact counts matter, store the last applied offset per
    partition in the graph and skip anything at or below it on replay.

    Before loading, the cell drops any existing `net_links` graph so re-running
    is repeatable, then creates the index.
    """)
    return


@app.cell
def _(GRAPH_NAME, KafkaError, TOPIC, batch_size, db, make_consumer, time, to_link, write_batch):
    def run_pipeline(max_idle_polls=5):
        if GRAPH_NAME in db.list_graphs():
            db.select_graph(GRAPH_NAME).delete()
        graph = db.select_graph(GRAPH_NAME)
        graph.query("CREATE INDEX FOR (h:Host) ON (h.name)")

        consumer = make_consumer()
        consumer.subscribe([TOPIC])

        stats = {"consumed": 0, "written_rows": 0, "batches": 0, "nodes_created": 0,
                 "edges_created": 0, "dead_letters": 0, "kafka_errors": 0}
        dead_letters, batch, last_msgs = [], [], {}
        eof_partitions, idle = set(), 0
        t0 = time.perf_counter()

        def flush():
            if not batch:
                return
            n_links, res = write_batch(graph, batch)
            stats["batches"] += 1
            stats["written_rows"] += n_links
            stats["nodes_created"] += int(res.nodes_created)
            stats["edges_created"] += int(res.relationships_created)
            consumer.commit(asynchronous=False)   # only after the write succeeded
            batch.clear()

        try:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    idle += 1
                    if idle >= max_idle_polls:
                        break
                    continue
                idle = 0

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        eof_partitions.add(msg.partition())
                        assigned = {tp.partition for tp in consumer.assignment()}
                        if assigned and eof_partitions >= assigned:
                            break
                    else:
                        stats["kafka_errors"] += 1
                    continue

                stats["consumed"] += 1
                last_msgs[msg.partition()] = msg.offset()
                try:
                    batch.append(to_link(msg))
                except ValueError as exc:
                    stats["dead_letters"] += 1
                    dead_letters.append({"partition": msg.partition(), "offset": msg.offset(),
                                         "reason": str(exc), "value": (msg.value() or b"")[:120].decode(errors="replace")})

                if len(batch) >= batch_size.value:
                    flush()
            flush()
        finally:
            committed = dict(getattr(consumer, "committed_offsets", {}))
            consumer.close()

        stats["seconds"] = round(time.perf_counter() - t0, 3)
        return graph, stats, dead_letters, committed

    graph, stats, dead_letters, committed = run_pipeline()
    return committed, dead_letters, graph, stats


@app.cell(hide_code=True)
def _(committed, dead_letters, mo, stats):
    mo.vstack([
        mo.md("### Load results"),
        mo.hstack([
            mo.stat(f"{stats['consumed']:,}", label="messages consumed"),
            mo.stat(f"{stats['batches']}", label="batches written"),
            mo.stat(f"{stats['nodes_created']}", label="hosts created"),
            mo.stat(f"{stats['edges_created']}", label="links created"),
            mo.stat(f"{stats['dead_letters']}", label="dead letters"),
            mo.stat(f"{stats['seconds']} s", label="wall time"),
        ], justify="start", wrap=True),
        mo.md(f"`{stats['consumed']:,}` messages became `{stats['written_rows']:,}` aggregated rows "
              f"across all batches, which collapsed to `{stats['edges_created']}` distinct edges in the graph."),
        mo.md(f"**Committed offsets** (next offset to read, per partition): `{committed}`"),
        mo.md("**Dead letters** (first 10):"),
        mo.ui.table(dead_letters[:10], selection=None) if dead_letters else mo.md("_none_"),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 9. Querying the graph

    `graph.ro_query()` sends `GRAPH.RO_QUERY`, which FalkorDB guarantees won't
    write. Use it for reads. `result.header` gives column names and
    `result.result_set` gives rows as lists; the helper below zips them into
    dicts for `mo.ui.table`.
    """)
    return


@app.cell
def _(graph):
    def q(cypher, params=None):
        res = graph.ro_query(cypher, params or {})
        cols = [h[1] for h in res.header]
        return [dict(zip(cols, row)) for row in res.result_set]

    return (q,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 9a. Busiest links

    Plain aggregate: which edges carry the most flows. Expect the
    internet → `lb-01` → `web` → `app` → `db` chain at the top.
    """)
    return


@app.cell
def _(mo, q):
    mo.ui.table(q("""
        MATCH (s:Host)-[e:CONNECTS]->(d:Host)
        RETURN s.name AS src, d.name AS dst, e.port AS port, e.count AS flows, e.bytes AS bytes
        ORDER BY flows DESC LIMIT 15
    """), selection=None)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 9b. Fan-out: who talks to the most distinct hosts and ports?

    This is where a graph earns its keep. A normal tier talks to a few peers on
    one port. Something touching many hosts across many ports with tiny byte
    counts looks like a scan. `wks-13` should stand out; `jump-01` also has high
    fan-out but on one port with real byte volumes, which is what an admin box
    looks like.

    `sum()` in FalkorDB returns a float, hence the `toInteger()`.
    """)
    return


@app.cell
def _(mo, q):
    mo.ui.table(q("""
        MATCH (s:Host)-[e:CONNECTS]->(d:Host)
        WITH s, count(DISTINCT d) AS peers, collect(DISTINCT e.port) AS ports,
             toInteger(sum(e.count)) AS flows, toInteger(sum(e.bytes)) AS bytes
        RETURN s.name AS src, s.zone AS zone, peers, size(ports) AS n_ports, ports,
               flows, bytes / flows AS avg_bytes_per_flow
        ORDER BY peers DESC, n_ports DESC
    """), selection=None)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 9c. Paths into the data tier

    Variable-length match `-[:CONNECTS*1..4]->` walks up to four hops. This asks:
    *which routes reach `db-01`, starting from anything outside the server
    zones?* Expect the legit internet chain, plus `jump-01` and `wks-13` with a
    direct hop.

    `DISTINCT` matters: there's one edge per *port*, so `wks-13` hitting
    `db-01` on 22, 445 and 5432 is three paths over the same hosts without it.

    Pick a target below and the query re-runs.
    """)
    return


@app.cell
def _(HOSTS, mo):
    target = mo.ui.dropdown(options=sorted(HOSTS), value="db-01", label="Target host")
    target
    return (target,)


@app.cell
def _(mo, q, target):
    _paths = q("""
        MATCH p = (s:Host)-[:CONNECTS*1..4]->(t:Host {name: $target})
        WHERE s.zone IN ['internet', 'corp', 'mgmt']
        RETURN DISTINCT [n IN nodes(p) | n.name] AS hops, length(p) AS len
        ORDER BY len, hops
    """, {"target": target.value})
    mo.vstack([
        mo.md(f"**{len(_paths)}** distinct host paths into `{target.value}`"),
        mo.ui.table([{"len": p["len"], "path": " → ".join(p["hops"])} for p in _paths], selection=None, page_size=15),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 9d. The whole graph as a diagram

    Pulls every host→host pair (ports merged into the label) and renders it with
    Mermaid, grouped by zone. Fine for a demo-sized graph; for thousands of
    nodes you'd point a proper graph viewer at FalkorDB instead (FalkorDB's
    browser UI works against a server, not the embedded one).

    Admin and scan traffic is hidden by default so the app chain is readable;
    flip the switch to see it.
    """)
    return


@app.cell
def _(mo):
    show_side = mo.ui.switch(value=False, label="Include jump-01 / wks-13 edges (busy diagram)")
    show_side
    return (show_side,)


@app.cell
def _(mo, q, show_side):
    def _id(name):
        return name.replace("-", "_")

    _nodes = q("MATCH (h:Host) RETURN h.name AS name, h.zone AS zone ORDER BY zone, name")
    _edges = q("""
        MATCH (s:Host)-[e:CONNECTS]->(d:Host)
        RETURN s.name AS src, d.name AS dst, collect(DISTINCT e.port) AS ports, sum(e.count) AS flows
    """)

    _by_zone = {}
    for _n in _nodes:
        _by_zone.setdefault(_n["zone"], []).append(_n["name"])

    _lines = ["flowchart LR"]
    for _zone, _names in _by_zone.items():
        _lines.append(f"  subgraph {_zone}")
        _lines += [f'    {_id(n)}["{n}"]' for n in _names]
        _lines.append("  end")
    for _e in _edges:
        if not show_side.value and _e["src"] in ("jump-01", "wks-13"):
            continue
        _ports = ",".join(str(p) for p in sorted(_e["ports"]))
        _style = "-.->" if _e["src"] == "wks-13" else "-->"
        _lines.append(f'  {_id(_e["src"])} {_style}|"{_ports}"| {_id(_e["dst"])}')

    mo.mermaid("\n".join(_lines))
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 9e. Try your own Cypher

    Read-only (`ro_query`), so you can't break the graph from here. Some to try:

    ```cypher
    MATCH (h:Host {zone:'data'})<-[e:CONNECTS]-(s) RETURN s.name, h.name, e.port, e.count
    MATCH (s)-[e:CONNECTS]->(d) WHERE s.zone = d.zone RETURN s.name, d.name, e.port
    MATCH (h:Host) WHERE NOT (h)-[:CONNECTS]->() RETURN h.name, h.zone
    ```
    """)
    return


@app.cell
def _(mo):
    cypher_box = mo.ui.code_editor(
        value="MATCH (s:Host)-[e:CONNECTS]->(d:Host {name: 'db-01'})\nRETURN s.name AS src, e.port AS port, e.count AS flows\nORDER BY flows DESC",
        language="sql",
        label="Cypher",
    )
    cypher_box
    return (cypher_box,)


@app.cell
def _(cypher_box, mo, q):
    try:
        _rows = q(cypher_box.value)
        _out = mo.ui.table(_rows, selection=None) if _rows else mo.md("_no rows_")
    except Exception as _exc:
        _out = mo.callout(mo.md(f"`{type(_exc).__name__}`: {_exc}"), kind="danger")
    _out
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 10. Going from mock to real

    1. `export KAFKA_BOOTSTRAP=broker1:9092,broker2:9092` before starting marimo.
       Add any auth to `KAFKA_CONF` (`security.protocol`, `sasl.mechanism`,
       `sasl.username`, `sasl.password`, `ssl.ca.location`).
    2. Make sure the producer's JSON matches what `to_link()` expects, or edit
       `to_link()`. It's the only cell that knows the message shape.
    3. Drop the "stop on idle / stop on EOF" logic and set
       `enable.partition.eof` to `False` for a long-running loader. Run it as a
       script (`python telemetry_to_falkor.py`) or lift `run_pipeline` into a service.
    4. Add `on_assign`/`on_revoke` callbacks to `subscribe()` that `flush()`
       before partitions move to another consumer.
    5. Dead letters: produce them to a DLQ topic with `confluent_kafka.Producer`
       instead of keeping a list.
    6. If the graph outgrows one process, change the `FalkorDB(...)` line to the
       server client; the queries don't change.
    """)
    return


if __name__ == "__main__":
    app.run()
