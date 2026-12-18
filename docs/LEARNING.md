# Learning Notes: Stock Stream Engine

My notes from building this project: concepts, decisions, and interview Q&A, written in simple words so I can revise them quickly.

## Index
1. [Project Architecture](#1-project-architecture)
2. [Folder Structure](#2-folder-structure)
3. [Git & GitHub](#3-git--github)
4. [Docker: Client and Daemon](#4-docker-client-and-daemon)
5. [Docker: Images and Containers](#5-docker-images-and-containers)
6. [Docker Compose](#6-docker-compose)
7. [Docker: Ports](#7-docker-ports)
8. [Docker: Volumes](#8-docker-volumes)
9. [Pinned Image Versions](#9-pinned-image-versions)
10. [Kafka: KRaft vs ZooKeeper](#10-kafka-kraft-vs-zookeeper)
11. [Kafka: Listeners in Docker](#11-kafka-listeners-in-docker)
12. [Docker: Disk Space and "read-only file system"](#12-docker-disk-space-and-read-only-file-system)
13. [Image Sizes, StarRocks FE/BE, and Anonymous Volumes](#13-image-sizes-starrocks-febe-and-anonymous-volumes)
14. [How the Real Stock Market Works (NSE)](#14-how-the-real-stock-market-works-nse)
15. [Tick Simulator Design and Decisions](#15-tick-simulator-design-and-decisions)
16. [Missing Ticks, Gaps, and Heartbeats](#16-missing-ticks-gaps-and-heartbeats)
17. [Python Virtual Environments and requirements.txt](#17-python-virtual-environments-and-requirementstxt)
18. [Kafka Topics, Offsets and Partitions](#18-kafka-topics-offsets-and-partitions)
19. [Brokers, Replicas, Leaders and ISR](#19-brokers-replicas-leaders-and-isr)
20. [Bash Scripting Basics (create-topics.sh)](#20-bash-scripting-basics-create-topicssh)
21. [Docker Day-to-Day: Restart, Recreate, Prune, Common Errors](#21-docker-day-to-day-restart-recreate-prune-common-errors)
22. [Kafka Glossary (All Terms in One Place)](#22-kafka-glossary-all-terms-in-one-place)
23. [Weighted Random Selection (Symbol Weights)](#23-weighted-random-selection-symbol-weights)
24. [Tick vs Weight, and Simulator vs Real Market](#24-tick-vs-weight-and-simulator-vs-real-market)
25. [How Prices Move: Order Book, Spread, Demand and Supply](#25-how-prices-move-order-book-spread-demand-and-supply)
26. [generator.py Part 1: Dataclass, Rounding, Random Walk](#26-generatorpy-part-1-dataclass-rounding-random-walk)
27. [generator.py Flow Charts and Variables](#27-generatorpy-flow-charts-and-variables)

---

## 1. Project Architecture
**Learned on:** 2026-11-26 · **Phase:** Setup

### Concept
The system takes a fast stream of stock price updates ("ticks"), works out stats from them in real time, and serves the results through an API.

```
Tick Simulator ─┐
NSE replay ─────┼──→ Kafka ──→ Spark Streaming ──→ StarRocks
Binance feed ───┘                                     │
                                                      ↓
                          Redis (latest price) ←──→ FastAPI ──→ Clients
```

| Part | Job, in one line |
|---|---|
| Kafka | A durable waiting line, so no ticks get lost |
| Spark Structured Streaming | Does the math: candles, VWAP, moving averages, spikes |
| StarRocks | Analytics database that answers queries fast |
| Redis | In-memory cache that holds the latest price per symbol |
| FastAPI | Python web server: REST endpoints plus WebSocket live push |

### Decision we made
The goal is a **data platform**, not price prediction. No ML and no "trading profits" claims.
**Rejected:** adding ML prediction, because it pulls attention away from the systems story.

### Interview Q&A
**Q: Walk me through your project's architecture.**
A: Ticks go into Kafka, partitioned by symbol. Spark Structured Streaming turns them into 1-min and 5-min candles and writes them to StarRocks. Redis keeps the latest price. FastAPI serves queries and pushes live updates over WebSocket.

**Q: Why put Kafka in the middle instead of writing straight to the database?**
A: Kafka separates the producers from the consumers. If processing slows down, ticks wait safely in Kafka instead of being lost, and I can replay them later.

---

## 2. Folder Structure
**Learned on:** 2026-11-26 · **Phase:** Setup

### Concept
Each folder holds one part of the system. This is called **separation of concerns**.

```
stock-stream-engine/
├── simulator/    # creates fake ticks
├── streaming/    # Spark jobs
├── api/          # FastAPI backend
├── infra/        # Docker / Kubernetes files
├── benchmarks/   # load tests + measured numbers
└── docs/         # design decisions, these notes
```

### Interview Q&A
**Q: How did you organize your codebase?**
A: By component, matching the architecture. Each folder can be developed, tested and deployed on its own.

---

## 3. Git & GitHub
**Learned on:** 2026-11-26 · **Phase:** Setup

### Concept
- **Git** tracks changes to your code **on your computer**.
- **GitHub** is a website that stores a copy of your git repo **online**.
- **`origin`** is the default nickname git gives that online copy.

```
Your Mac (git) ──git push──→ GitHub (origin/main)
```

### Example
```bash
git init                      # make this folder a git repo
git add .                     # stage all changes
git commit -m "message"       # save a snapshot
gh repo create NAME --public --source=. --push   # create the GitHub repo and upload
git push                      # upload later commits
```

### Decision we made
Make small commits after each mini-step, because the project is self-paced and the git history shows where I left off.

### Interview Q&A
**Q: Git vs. GitHub?**
A: Git is the version control tool. GitHub is a hosting service for git repos, with collaboration features like pull requests.

**Q: What is `origin`?**
A: The default name for the remote repository that your local repo was cloned from or pushes to.

---

## 4. Docker: Client and Daemon
**Learned on:** 2026-11-27 · **Phase:** Setup

### Concept
Docker has two parts:
- the **client**, which is the `docker` command you type
- the **daemon** (engine), a background program that actually runs containers

```
docker command (client) ──socket──→ Docker daemon (server) ──→ containers
```

### Example (a real error I hit)
```
failed to connect to the docker API at unix:///.../docker.sock ...
```
**Meaning:** The client was installed, but the daemon wasn't running.
**Fix:** Start Docker Desktop with `open -a Docker`.

### Interview Q&A
**Q: Give an example of client–server architecture.**
A: Docker. The CLI client sends requests through a Unix socket to the Docker daemon, which manages the containers.

---

## 5. Docker: Images and Containers
**Learned on:** 2026-11-27 · **Phase:** Setup

### Concept
| Term | Meaning | Comparison |
|---|---|---|
| Image | Read-only template: the app plus everything it needs | A recipe |
| Container | A running copy of an image | A dish cooked from the recipe |

One image can run as many containers.

```
Docker Hub ──pull──→ Image (apache/kafka:3.9.0) ──run──→ Container "kafka"
```

### Interview Q&A
**Q: Image vs. container?**
A: An image is a read-only template. A container is a running copy of that image, with its own writable layer.

**Q: Container vs. virtual machine?**
A: Containers share the host's OS kernel, so they're lightweight and start in seconds. A VM runs a whole separate OS, so it's heavier and slower to start.

---

## 6. Docker Compose
**Learned on:** 2026-11-27 · **Phase:** Setup

### Concept
Compose lets you list all your services in one YAML file and start them with one command. It also creates a **private network**, where containers reach each other **by service name** (for example `kafka:29092`).

```
docker-compose.yml ──→ docker compose up -d ──→ kafka + starrocks + redis
```

### Commands
| Command | What it does |
|---|---|
| `docker compose up -d` | Start everything in the background |
| `docker compose ps` | Show running containers |
| `docker compose logs -f kafka` | Watch live logs |
| `docker compose stop` | Pause containers; containers and data stay |
| `docker compose down` | Delete containers; volumes stay |
| `docker compose down -v` | Delete containers **and** volumes ⚠️ data gone |
| `docker exec -it redis redis-cli` | Run a tool inside a running container |

### Decision we made
Put `docker-compose.yml` at the **repo root**, so `docker compose up` works from the main folder (one-command setup).
**Rejected:** putting it in `infra/`, because then you'd have to use `-f infra/docker-compose.yml` every time.

### Interview Q&A
**Q: How do containers talk to each other in Compose?**
A: Compose puts them on a shared network, and each service name works as a hostname.

---

## 7. Docker: Ports
**Learned on:** 2026-11-27 · **Phase:** Setup

### Concept
`"9092:9092"` means `MAC_PORT:CONTAINER_PORT`. Without it, the container runs but your Mac can't reach it.

```
localhost:9092 on your Mac ──→ port 9092 inside the container
```

### Example
`"7000:9092"` means you'd connect on `localhost:7000`, and the app inside still listens on 9092.

### Interview Q&A
**Q: What does `-p 8080:80` mean?**
A: Traffic sent to port 8080 on the host goes to port 80 inside the container.

---

## 8. Docker: Volumes
**Learned on:** 2026-11-27 · **Phase:** Setup

### Concept
A container's own files are deleted along with the container. A **volume** is storage managed by Docker that survives when the container is deleted.

```
No volume:   docker compose down → data GONE
With volume: docker compose down → data kept ✓
```

### Example
```yaml
volumes:
  - kafka-data:/var/lib/kafka/data   # VOLUME_NAME:PATH_INSIDE_CONTAINER
```

### Decision we made
Use named volumes for Kafka, StarRocks (metadata and data) and Redis.
**Rejected:** no volumes, because every restart would wipe the data.

### Interview Q&A
**Q: What happens to a container's data when it's removed?**
A: It's lost, unless it's stored in a volume or a bind mount.

**Q: Named volume vs. bind mount?**
A: Docker manages a named volume. A bind mount maps a specific folder on the host into the container, which is useful for live-editing code.

---

## 9. Pinned Image Versions
**Learned on:** 2026-11-27 · **Phase:** Setup

### Concept
Use `redis:7.4`, not `redis:latest`. `latest` changes over time and can break the project without warning. Fixed versions give the same result every time. This is called **reproducibility**.

### Decision we made
Pinned versions: `apache/kafka:3.9.0`, `starrocks/allin1-ubuntu:3.3.5`, `redis:7.4`.
**Rejected:** `:latest`.

### Interview Q&A
**Q: Why avoid the `latest` tag in production?**
A: It isn't reproducible. The same file could pull a different version tomorrow and break things.

---

## 10. Kafka: KRaft vs ZooKeeper
**Learned on:** 2026-11-27 · **Phase:** Setup

### Concept
Older Kafka versions needed a separate service, **ZooKeeper**, to manage cluster metadata. Newer Kafka uses **KRaft** mode, where Kafka manages its own metadata.

```
Old: Kafka ──needs──→ ZooKeeper   (2 systems to run)
New: Kafka (KRaft)                (1 system)
```

### Decision we made
Use KRaft (`KAFKA_PROCESS_ROLES: broker,controller`).
**Rejected:** ZooKeeper, because it's one more container to run and it's deprecated in newer Kafka versions.

### Interview Q&A
**Q: Why KRaft instead of ZooKeeper?**
A: There are fewer moving parts, it's simpler to run, and metadata handling scales better. ZooKeeper support is removed in Kafka 4.0.

---

## 11. Kafka: Listeners in Docker
**Learned on:** 2026-11-27 · **Phase:** Setup

### Concept
`localhost` means "this machine", and inside a container it means **the container itself**, not your Mac. So Kafka gives out a different address depending on who's connecting.

```
Python app on Mac ──→ localhost:9092 ──┐
                                       ├──→ Kafka
Spark in Docker ────→ kafka:29092 ─────┘
```

- `KAFKA_LISTENERS` sets the addresses Kafka **listens on**.
- `KAFKA_ADVERTISED_LISTENERS` sets the addresses Kafka **tells clients to use**.

### Interview Q&A
**Q: The Kafka client connects but then fails with a "connection refused" or unknown host error. Why?**
A: The client connects, gets the *advertised* address, and then uses it. If that address isn't reachable from the client (for example `kafka:29092` used from the host machine), it fails. The fix is to set up separate listeners for internal and external clients.

---

## 12. Docker: Disk Space and "read-only file system"
**Learned on:** 2026-11-29 · **Phase:** 1 (Ingestion setup)

### Concept
On a Mac, Docker Desktop runs inside a hidden Linux **virtual machine** that has its **own virtual disk**, with a size limit. Images are stored on that disk, not directly on your Mac's disk.

```
Your Mac's disk
   └── Docker VM disk (size limit)
         ├── images (kafka, redis, starrocks)
         ├── containers
         └── volumes
```

When the disk fills up, Docker may switch it to **read-only** to protect the data. After that, every write fails, even Docker's own `meta.db`.

### Example (a real error I hit)
```
failed to extract layer ... starrocks ...: read-only file system
write .../io.containerd.metadata.v1.bolt/meta.db: read-only file system
```
**Cause:** Not enough disk space while unpacking the large StarRocks image.
**Fix:** Freed up space on the Mac, then ran `docker compose up -d` again, and it worked.

### Useful commands
| Command | What it shows |
|---|---|
| `df -h ~` | Free space on your Mac |
| `docker system df` | Space used by images, containers and volumes |
| `docker images` | Downloaded images (DISK USAGE = unpacked size, CONTENT SIZE = compressed download) |
| `docker system prune` | Removes unused containers, networks and images ⚠️ |

### Key lesson
The **unpacked** size of an image is much bigger than its download size. Kafka was 218 MB to download and 634 MB on disk. Plan for 2–3 times the download size.

### Interview Q&A
**Q: A Docker build or pull fails with "no space left" or "read-only file system". How do you debug it?**
A: Check the host disk with `df -h` and Docker's usage with `docker system df`. Free space with `docker system prune`, or raise Docker Desktop's disk limit, then restart Docker.

**Q: Why are image layers compressed when downloaded?**
A: It makes downloads faster and saves bandwidth. Docker unpacks the layers into its storage driver (overlayfs) when you pull.

---

## 13. Image Sizes, StarRocks FE/BE, and Anonymous Volumes
**Learned on:** 2026-11-29 · **Phase:** 1 (Ingestion setup)

### Concept 1: Download size vs. disk size
`docker images` shows two sizes:
- **CONTENT SIZE** is the compressed download.
- **DISK USAGE** is the size after unpacking. This is the one that fills your disk.

Measured on my machine:
| Image | Download | On disk | Ratio |
|---|---|---|---|
| apache/kafka:3.9.0 | 218 MB | 634 MB | ~2.9× |
| redis:7.4 | 45.9 MB | 192 MB | ~4.2× |
| starrocks/allin1-ubuntu:3.3.5 | 3.51 GB | 8.45 GB | ~2.4× |

The `U` in the EXTRA column means **in use**: a container is using the image, so it can't be deleted.

### Concept 2: Why StarRocks is so big, and FE vs. BE
The all-in-one image packs everything into one container:
```
starrocks/allin1-ubuntu (~8.45 GB)
├── Ubuntu base OS
├── Java (JDK)
├── FE (Frontend): plans queries, stores metadata (Java)
├── BE (Backend):  stores data, runs queries (C++)
└── Connectors: Hive, Kudu, Iceberg, Hudi, JDBC...
```

Production keeps FE and BE separate, so each can be scaled on its own:
```
Local (me):   [ FE + BE in one container ]
Production:   [FE][FE][FE] ──→ [BE][BE][BE][BE]
              (3 for high availability)  (add more as data grows)
```

### Concept 3: Named vs. anonymous volumes
I defined 4 named volumes, but `docker volume ls` showed **6**:
```
037d19580456...   ← anonymous (random name)
84cbf50b6473...   ← anonymous (random name)
stock-stream-engine_kafka-data      ← named (mine)
stock-stream-engine_redis-data
stock-stream-engine_starrocks-be
stock-stream-engine_starrocks-fe
```
An image's Dockerfile can declare `VOLUME /some/path`. If you don't mount a named volume at that path, Docker creates an **anonymous** one automatically.
Likely source: the `apache/kafka` image declares extra VOLUME paths (such as `/etc/kafka/secrets` and `/mnt/shared/config`) besides the data folder I mounted. You can check with `docker inspect kafka --format '{{json .Mounts}}'`.

Also note that Compose adds the **project name** as a prefix: `kafka-data` becomes `stock-stream-engine_kafka-data`.

### Decision we made
Use the all-in-one StarRocks image for local development.
**Rejected:** separate FE and BE containers, because that's more setup and more RAM for no benefit on one laptop.

### Interview Q&A
**Q: Why separate StarRocks FE and BE in production?**
A: To scale them independently. Adding BE nodes increases storage and query power, while 3 FE nodes give high availability for metadata.

**Q: Named vs. anonymous volumes?**
A: You name a named volume and can easily reuse it. Docker creates an anonymous volume automatically when a Dockerfile has a `VOLUME` line. Anonymous volumes pile up quietly, so clean them with `docker volume prune`.

**Q: Why is an image's disk size bigger than its download size?**
A: Layers are downloaded compressed (gzip) and unpacked into the storage driver (overlayfs) on disk.

---

## 14. How the Real Stock Market Works (NSE)
**Learned on:** 2026-11-30 · **Phase:** 1 (Simulator design)

### Concept
Every **trade** on the exchange is one **tick**, and it's broadcast to everyone (brokers, charting apps, algo traders).
```
You (Zerodha app) → Broker → NSE order book → match buyer + seller → TRADE → tick broadcast
```

**Order book:** NSE's list of buy orders (bids) and sell orders (asks). A trade happens when a buyer and a seller agree on a price.
```
RELIANCE order book (example)
 BUY (bids)            SELL (asks)
 ₹1,420.00 × 500       ₹1,420.10 × 300   ← lowest seller
 ₹1,419.95 × 1,200     ₹1,420.15 × 800
```

### Real-market facts that shape our design
| Fact | Detail | How it affects the design |
|---|---|---|
| Trading hours | Pre-open 9:00–9:08, open 9:15, close 15:30 IST | Market-hours mode (later) |
| U-shaped volume | Busy at the open and close, quiet around lunch | Volume pattern (later) |
| Tick size | Prices move in steps, usually ₹0.05 for NIFTY stocks | Round prices to ₹0.05 |
| Skew | RELIANCE, HDFCBANK, ICICIBANK get far more trades | Symbol weights; partition skew |
| News spikes | Results day or Budget day: volume ×5–10 | Volume spike detector |
| Price bands | Max daily move (F&O stocks have dynamic bands) | ±10% daily band |
| LTP | Last Traded Price stays the same until the next trade | Redis "latest price" |

### Trading terms
- **Candle (OHLC):** Open, High, Low and Close prices for a time window (for example 1 minute).
  INFY ticks 1520.40, 1521.00, 1519.80, 1520.55 → O 1520.40 · H 1521.00 · L 1519.80 · C 1520.55
- **VWAP:** the average price weighted by volume.
  100 @ ₹1,520 + 900 @ ₹1,530 → simple average ₹1,525, **VWAP ₹1,529**. Institutions compare their buy price against VWAP.
- **Moving average:** the average close of the last N candles, used to spot the trend.

### Data sources
- **NSE Bhavcopy:** an end-of-day file with one OHLC row per stock per day. It has no ticks, but it gives real starting prices.
- **Binance WebSocket:** real live crypto ticks, around the clock and free.

### Interview Q&A
**Q: What is VWAP and why does it matter?**
A: VWAP is the volume-weighted average price. It shows where most shares actually traded. Institutions use it as a benchmark for how well they executed a trade.

**Q: Why model real exchange rules in a simulator?**
A: It shows domain understanding. Rules like the ₹0.05 tick size, skew toward heavy stocks, and late or duplicate ticks like real broker feeds make the tests realistic.

---

## 15. Tick Simulator Design and Decisions
**Learned on:** 2026-11-30 · **Phase:** 1 (Simulator design)

### Concept
The simulator pretends to be an exchange: it makes up trades for many stocks and sends them into Kafka at a controlled rate.
```
--options ──→ Stock list + weights
                    │
                    ▼
              Pick a stock (weighted) ──→ Random walk, rounded to ₹0.05 ──→ Build tick
                                                                              │
                                                                              ▼
                                         Chaos (late 1%, dup 0.5%) ──→ Kafka "ticks" (key = symbol)
                                                                              │
                                                                              ▼
                                                                  Print ticks/sec + summary
```

### Tick format
```json
{"tick_id": "INFY-000042", "symbol": "INFY", "price": 1520.55, "volume": 300,
 "exchange_ts": 1764423660123, "ingest_ts": 1764423660125}
```
- `exchange_ts` = **event time** (when the trade happened)
- `ingest_ts` = **processing time** (when we sent it)

### Random walk
`new_price = old_price × (1 + small random % change)`, then rounded to ₹0.05 and kept inside the ±10% band.
We use a % change rather than a fixed ₹ amount, because ₹1 is a big move for a ₹50 stock but tiny for a ₹3,000 one.

### Decisions made
| # | Decision | Rejected | Why |
|---|---|---|---|
| 1 | `confluent-kafka` | `kafka-python` | Built on the C library librdkafka, so much faster |
| 2 | JSON first | Avro/Protobuf now | Readable while debugging; binary formats become a benchmark later |
| 3 | `tick_id = SYMBOL-sequence` | Random UUID | The same tick resent keeps the same ID, so duplicates are easy to spot; gaps show missing ticks |
| 4 | 12 partitions, created by a script | Auto-create | Auto-create gives only 1 partition, so no parallelism |
| 5 | Python `venv` | Global install | Keeps project packages separate from other projects |
| 6 | NIFTY 50 symbols + fake `SYM0001…` | Fake symbols only | Real names add realism; fake ones allow 500+ symbols for load tests |
| 7 | ₹0.05 tick size | Unrounded floats | Matches real NSE prices |
| 8 | Symbol weights | Equal traffic | Real skew (RELIANCE ≫ quiet stocks) |
| 9 | ±10% daily band | No limit | Keeps prices sensible |
| 10 | Fixed random seed | Truly random | The same input every run makes benchmarks fair |
| 11 | `generator.py` kept separate from `producer.py` | One file | Price logic can be tested without Kafka |

### Feature list
**Version 1 (1–22):** NIFTY 50 + fake symbols, weights, random walk, ₹0.05 tick, ±10% band, random volume, tick fields, `SYMBOL-seq` IDs, late ticks, duplicates, key = symbol, batching, delivery check, CLI options (`--symbols --rate --duration --late-pct --dup-pct --seed`), ticks/sec every second, final summary, clean Ctrl+C stop.
**Later (23–30):** market hours + U-shaped volume, news events, hot-symbol mode, Bhavcopy prices, Avro/Protobuf, multiple processes, unit tests, heartbeats.

### Interview Q&A
**Q: Event time vs. processing time?**
A: Event time is when something happened; processing time is when the system saw it. Late data makes the two differ.

**Q: How does Kafka guarantee ordering?**
A: Only within a partition. Keying by symbol keeps all of one stock's ticks in order.

**Q: How do you choose the number of partitions?**
A: The partition count is the maximum number of parallel consumers. More partitions give more parallelism but add overhead (files, memory, rebalancing time).

**Q: Why build a simulator instead of using real data?**
A: Control. You can create load, late data, duplicates and skew on demand. Real data adds realism but can't do that reliably.

---

## 16. Missing Ticks, Gaps, and Heartbeats
**Learned on:** 2026-11-30 · **Phase:** 1 (Simulator design)

### Concept
No trade means **no tick**. Quiet stocks naturally have gaps, and the **LTP** (last traded price) stays the same until the next trade.

In our simulator, gaps happen on their own because stocks are picked by weight:
```
Rate 1,000/sec: RELIANCE (8%) ~80/sec · ITC (0.5%) ~5/sec · SYM0450 (0.01%) ~0.1/sec
```

### Open decision (Phase 2): candles for minutes with no ticks
| Option | What it does |
|---|---|
| A) No candle | The row doesn't exist (gap), like charting tools such as TradingView |
| B) Flat candle | O = H = L = C = last close, volume 0 (forward-fill) |
Leaning toward **A**, with gaps filled in the API only if a chart needs them.
Note: with gaps, a "20-candle moving average" covers more real time for quiet stocks.

### No tick vs. broken feed
5 minutes with no ticks could be a **quiet stock** (fine) or a **broken feed** (prices are **stale**).
Real systems send **heartbeats**, small "I'm alive" messages, even when there are no trades. This is planned as Later feature #30.

### Interview Q&A
**Q: How do you handle missing data in a time series?**
A: Either skip the gaps or forward-fill them, and explain the trade-off (storage and simplicity vs. a regular time grid). Also tell "no data" apart from "broken source" using heartbeats and staleness alerts.

---

## 17. Python Virtual Environments and requirements.txt
**Learned on:** 2026-11-30 · **Phase:** 1 (Python setup)

### Concept
A **virtual environment (venv)** is a private folder of Python packages for one project, so different projects can't break each other's package versions.
```
Global Python 3.14
  ├── stock-stream-engine/.venv → confluent-kafka 2.16.2
  └── other-project/.venv       → its own packages
```

### Example
```bash
python3 -m venv .venv                           # create the venv (once)
source .venv/bin/activate                       # turn it on (each new terminal)
pip install -r simulator/requirements.txt       # install pinned packages
deactivate                                      # turn it off
```
You can tell the venv is active when your prompt shows `(.venv)`.
`.venv/` is in `.gitignore`: we commit `requirements.txt` (the list), not the packages themselves.

### Decision we made
- The venv lives at the **repo root** (`.venv`), shared by simulator, streaming and api for now.
- Pin exact versions in `simulator/requirements.txt` (`confluent-kafka==2.16.2`).
**Rejected:** a global `pip install`, which mixes versions across projects; and unpinned versions, which aren't reproducible (same idea as the Docker `:latest` lesson).

### Interview Q&A
**Q: Why use virtual environments?**
A: To isolate dependencies per project, avoid version conflicts, and make setup reproducible with a pinned requirements file.

**Q: Why not commit the venv folder?**
A: It's large and machine-specific. You commit `requirements.txt`, and anyone can rebuild the venv from it.

---

## 18. Kafka Topics, Offsets and Partitions
**Learned on:** 2026-12-05 · **Phase:** 1 (Kafka topic setup)

### Concept
A **topic** is a named channel in Kafka for one kind of message, like a labelled folder.
```
Simulator (producer) ──writes──→ topic "ticks" ──read by──→ Spark (consumer)
                                                ──read by──→ StarRocks writer (consumer)
```
Producers and consumers don't know about each other. They only know the topic name.

**Messages are not deleted when read.** They're kept for a retention period (7 days by default), so many consumers can read the same data and replay it after a crash.

**Offset:** the position number of each message within a partition.
```
[0] INFY 1520.40 → [1] TCS 3101.05 → [2] INFY 1520.55 → ...
                                           ↑ consumer remembers "read up to offset 2"
```

**Partitions:** the lanes inside a topic. They give parallelism, and ordering is guaranteed **only within one partition**, so we key by symbol.

### Real-life example
NSE trades are needed by Zerodha's charts, its alerts and its risk system. One topic lets all three read the same trades independently, each at its own speed.

### Decision we made
Create the topic `ticks` ourselves with `infra/create-topics.sh` (12 partitions, `--if-not-exists`).
**Rejected:** auto-create, which gives only 1 partition.

### Interview Q&A
**Q: Kafka topic vs. a traditional queue?**
A: In a queue, a message is gone once it's consumed. In a Kafka topic, it stays for a retention period, so multiple consumers (consumer groups) can read it and replay it from any offset.

**Q: What is an offset?**
A: A message's position number within a partition. Consumers save their offset so they can resume where they stopped.

---

## 19. Brokers, Replicas, Leaders and ISR
**Learned on:** 2026-12-08 · **Phase:** 1 (Kafka topic setup)

### Concept (notebook example)
| Term | Simple meaning |
|---|---|
| **Broker** | One computer running Kafka |
| **Partition** | One notebook inside the topic (we have 12) |
| **Replica** | A photocopy of a notebook on another broker (a backup) |
| **Replication factor** | How many copies exist (ours: 1, production: 3) |
| **Leader** | The main copy: all writes go here first, others copy from it |
| **ISR** (In-Sync Replicas) | Copies that have every message the leader has |
| **ELR** (Eligible Leader Replicas) | Newer safety list of copies allowed to become leader; empty with 1 broker |

```
Simulator ──tick──→ Leader (Broker 1) 📓
                          │ copies
                          ├──→ Broker 2 📓  (in sync ✓)
                          └──→ Broker 3 📓  (behind ✗, not in ISR)
```
If the leader dies, a new leader is picked **only from the ISR**, so no data is lost.

### My real output
```
Topic: ticks  PartitionCount: 12  ReplicationFactor: 1
  Partition: 0  Leader: 1  Replicas: 1  Isr: 1
  ... (0 to 11)
```
In plain words: each notebook lives on Broker 1, which is the main writer, and there's 1 copy and it's up to date.

Production (3 brokers) would show: `Leader: 1  Replicas: 1,2,3  Isr: 1,2,3`

### Decision we made
Replication factor **1**, because it's a single-broker laptop setup.
**Rejected for now:** 3 replicas, which would need 3 brokers and more RAM. Production should use 3.

### Interview Q&A
**Q: What happens when a Kafka broker dies?**
A: For each partition it was leading, an ISR replica (an up-to-date copy) becomes the new leader, so no confirmed data is lost.

**Q: What is ISR?**
A: The set of replicas fully caught up with the leader. With `acks=all`, a write is confirmed only when every ISR replica has it.

**Q: Why is replication factor 3 common in production?**
A: The cluster survives 1 broker failure and still has 2 copies, which balances safety against storage cost.

---

## 20. Bash Scripting Basics (create-topics.sh)
**Learned on:** 2026-12-08 · **Phase:** 1 (Kafka topic setup)

### Concept
| Piece | Meaning | Why |
|---|---|---|
| `#!/usr/bin/env bash` | Shebang: run this file with bash | Behaves the same on every machine |
| `set -e` | Stop at the first failed command | Don't print "Done" after a failure |
| `set -u` | Stop on undefined variables | Catches typos in variable names |
| `set -o pipefail` | A failure inside a pipe counts as a failure | Errors aren't hidden by pipes |
| `NAME=value` | Set a variable (**no spaces around `=`**) | Change a setting in one place |
| `"$NAME"` | Use a variable, quoted | Values with spaces don't break the command |
| `\` at the end of a line | The command continues on the next line (**nothing after it**) | Readable long commands |
| `docker exec kafka ...` | Run a command inside a container | Kafka's tools are already in there |
| `chmod +x file` | Give execute permission | Otherwise "permission denied" |
| `./file` | Run the file in this folder | The shell doesn't search the current folder by default |

### Example (a real bug I made)
```bash
PARTITION=12                       # typo: missing "S"
echo "... $PARTITIONS partitions"  # uses PARTITIONS
```
With `set -u`, the script stops with: `PARTITIONS: unbound variable`.
Without `set -u`, `$PARTITIONS` would quietly be empty and cause a confusing Kafka error.
**Fix:** `PARTITIONS=12`.

### Idempotency
`--create --if-not-exists` makes the script safe to run many times: the same result, no error.

### Interview Q&A
**Q: What does `set -euo pipefail` do?**
A: It makes a bash script fail fast: on any command error, on undefined variables, and on failures inside pipes.

**Q: What does idempotent mean?**
A: Running an operation once or many times gives the same result, so it's safe to retry.

---

## 21. Docker Day-to-Day: Restart, Recreate, Prune, Common Errors
**Learned on:** 2026-12-08 · **Phase:** 1 (Setup)

### Coming back after a break
```
open -a Docker              # 1. start the Docker engine (wait ~30 sec for the whale icon)
docker compose up -d        # 2. start the containers again
docker compose ps           # 3. check that all of them show "Up"
source .venv/bin/activate   # 4. turn on the Python venv
```
Tip: Docker Desktop → Settings → General → "Start Docker Desktop when you sign in" skips step 1.

### Started vs. Recreated
```
Container kafka  Started     → the SAME old container was restarted
Container redis  Recreate    → the old container was deleted and a NEW one made
```
Compose recreates a container when it thinks the settings no longer match `docker-compose.yml` (for example after a Docker update).
The `CREATED` column in `docker compose ps` shows it: kafka "5 days ago" (reused) vs. redis "39 seconds ago" (new).
**Data is safe** either way, because it lives in volumes, not in the container.

### `docker compose ps` vs `docker ps`
| Command | Shows |
|---|---|
| `docker compose ps` | Only this project's containers (from `docker-compose.yml`) |
| `docker ps` | All running containers on the machine |

### `docker volume prune`
```
Removes: anonymous volumes NOT used by any container
Keeps:   volumes used by containers, and named volumes (unless you add -a)
```
| Command | Effect |
|---|---|
| `docker volume prune` | Asks y/N. The `!` shell in Claude can't answer, so it does nothing |
| `docker volume prune -f` | Skips the question |
| `docker volume prune -a` | ⚠️ Also deletes **named** volumes that aren't in use, so data can be lost if containers are stopped |

### Common errors I hit
| Error | Cause | Fix |
|---|---|---|
| `failed to connect to the docker API ... docker.sock` | Docker engine not running | `open -a Docker` |
| `unknown shorthand flag: 'd' in -d` | Typo: `docker compse` | `docker compose` (Docker didn't recognise "compse", so it read `-d` as its own option) |
| `command not found: docke` | Typo | `docker` |

### Interview Q&A
**Q: How do you clean up Docker disk space safely?**
A: Check usage with `docker system df`, then use `docker image/container/volume prune`. Be careful with volumes, because that's where data lives, and never use `prune -a` on volumes without checking.

**Q: When does Docker Compose recreate a container?**
A: When the container's configuration (image, environment, ports, volumes) differs from the Compose file. Otherwise it reuses the existing container.

---

## 22. Kafka Glossary (All Terms in One Place)
**Learned on:** 2026-12-08 · **Phase:** 1 (Kafka topic setup)
Quick revision sheet. Details are in #10, #11, #18 and #19.

### The big picture
```
Producer (simulator)
   │  sends tick with key = "INFY"
   ▼
Topic "ticks" ──→ hash("INFY") % 12 = partition 3
   │
   ├── Partition 0  [0][1][2]...        ← offsets
   ├── Partition 3  [0][1][2][3]...     ← all INFY ticks, in order
   └── Partition 11 ...
   │
   ▼  (each partition lives on a broker; leader + replicas)
Consumer group "spark-candles"   → each consumer reads some partitions
Consumer group "starrocks-raw"   → reads the SAME data independently
```

### All terms
| Term | Simple meaning | Example in our project |
|---|---|---|
| **Broker** | One Kafka server | Our 1 container `kafka` = broker 1 |
| **Cluster** | A group of brokers working together | Ours is a cluster of 1 |
| **KRaft** | Kafka manages its own metadata (no ZooKeeper) | `KAFKA_PROCESS_ROLES: broker,controller` |
| **Controller** | The broker that manages cluster metadata (who leads what) | Our broker 1 is also the controller |
| **Topic** | A named channel for one kind of message | `ticks` |
| **Partition** | A lane inside a topic; ordered and parallel | 12 partitions (0–11) |
| **Offset** | A message's position number in a partition | "Spark has read partition 3 up to offset 520" |
| **Key** | A value used to choose the partition | `symbol` (e.g. `"INFY"`) |
| **Partitioner** | `hash(key) % partition count` picks the partition | The same key always goes to the same partition, so it stays in order |
| **Producer** | An app that writes messages | Our simulator |
| **Consumer** | An app that reads messages | Spark, the StarRocks writer |
| **Consumer group** | Consumers sharing the work; each partition goes to one consumer in the group | 3 Spark workers share 12 partitions (4 each) |
| **Retention** | How long messages are kept (default 7 days) | We can replay old ticks |
| **Replica** | A copy of a partition on another broker | Ours: only 1 (no backup) |
| **Replication factor** | How many copies exist | Ours 1, production 3 |
| **Leader** | The main copy; all reads and writes go here | `Leader: 1` |
| **ISR** | In-Sync Replicas: copies fully caught up | `Isr: 1` |
| **ELR** | Eligible Leader Replicas: safe backups for a new leader | Empty (only 1 broker) |
| **acks** | How many copies must confirm a write | `acks=all` = every ISR copy confirms (safest) |
| **Bootstrap server** | The first address a client connects to, to find the cluster | `localhost:9092` |
| **Listener** | An address/port Kafka listens on | `localhost:9092` (Mac), `kafka:29092` (Docker) |

### Consumer group example
```
Topic "ticks" (12 partitions)

Group "spark-candles":   Consumer A → P0–P3   Consumer B → P4–P7   Consumer C → P8–P11
Group "starrocks-raw":   Consumer X → P0–P11  (reads everything, separately)
```
- More consumers than partitions? The extra ones sit idle. **Partition count = maximum parallelism.**
- Two different groups each get **all** the data. That's how many systems can read the same ticks.

### Reading the `--describe` output
```
Topic: ticks  TopicId: BQNys...  PartitionCount: 12  ReplicationFactor: 1  Configs:
  Topic: ticks  Partition: 0  Leader: 1  Replicas: 1  Isr: 1  Elr:   LastKnownElr:
```
| Field | Meaning |
|---|---|
| TopicId | Kafka's internal unique ID for the topic |
| PartitionCount | Number of partitions (12) |
| ReplicationFactor | Copies per partition (1) |
| Configs | Custom settings; empty means defaults |
| Partition | Partition number |
| Leader | The broker that is the main writer |
| Replicas | The brokers holding copies |
| Isr | The up-to-date copies |
| Elr / LastKnownElr | Safe-leader backup lists (newer Kafka feature) |

### Idempotency proof (my real result)
```
1st run: "Created topic ticks."   TopicId: BQNysQIDQI20N6sxUpsHkg
2nd run: (no "Created" line)      TopicId: BQNysQIDQI20N6sxUpsHkg  ← same ID = same topic kept
```

### Interview Q&A
**Q: How does Kafka decide which partition a message goes to?**
A: If there's a key, it takes `hash(key) % number of partitions`, so the same key always lands in the same partition and stays in order. Without a key, messages are spread across partitions.

**Q: What is a consumer group?**
A: A set of consumers sharing a topic's partitions. Each partition is read by exactly one consumer in the group. Different groups each read all the data independently.

**Q: What if you add more consumers than partitions?**
A: The extra consumers sit idle. The partition count caps parallelism within a group.

**Q: What does increasing partitions later break?**
A: `hash(key) % N` changes, so a key can move to a different partition, and ordering for that key across the change isn't guaranteed. That's why you choose the partition count carefully up front.

---

## 23. Weighted Random Selection (Symbol Weights)
**Learned on:** 2026-12-12 · **Phase:** 1 (Simulator code)

### Concept: a lottery with tickets
Each stock gets as many "tickets" as its weight. For every tick, pick one ticket at random (and put it back).
```
Bag of 70 tickets: RELIANCE 10 · HDFCBANK 9 · ... · ITC 4 · ... · ASIANPAINT 1
Pick → "RELIANCE" → make a RELIANCE tick → repeat 1,000×/sec
```

### The math
```
Chance       = weight ÷ total weight
Ticks/sec    = chance × total rate

Total weight = 70, rate = 1,000/sec
RELIANCE   10/70 = 14%  → ~143/sec
ITC         4/70 = 5.7% →  ~57/sec
ASIANPAINT  1/70 = 1.4% →  ~14/sec
```
"~" because it's random: about 143 on average, not exactly 143 every second (like coin flips).

### Why
- Real markets are uneven: RELIANCE trades far more than quiet stocks.
- It creates realistic **partition skew** (the hot partition gets more work) and natural **gaps** for quiet stocks (#16).

### In Python
```python
stock = rng.choices(stocks, weights=[s.weight for s in stocks])[0]
```

### Interview Q&A
**Q: How would you simulate realistic traffic for a load test?**
A: Use weighted random selection so a few hot keys get most of the load, like real traffic. Even traffic hides skew problems.

---

## 24. Tick vs Weight, and Simulator vs Real Market
**Learned on:** 2026-12-13 · **Phase:** 1 (Simulator code)

### Concept
- **Tick** = one message saying "a trade just happened" (symbol, price, volume, time). One trade = one tick; no trade = no tick.
- **Weight** = a setting **we invented** for the simulator: how often a stock gets a tick compared to the others. It's **not** a real market concept.

### Same result, different reason
```
Real life:   many buyers & sellers → orders match → tick
             (busy stocks have more participants → more matches → more ticks)

Simulator:   lottery bag (weights) → pick a stock → tick
             (busy stocks have more tickets → picked more → more ticks)
```

### Why some stocks are busier in real life
| Reason | Example |
|---|---|
| Large company | RELIANCE, HDFCBANK |
| Big weight in the NIFTY index | Index funds trade them daily |
| In F&O | Hedging and arbitrage add trades |
| News | INFY results day: ×5–10 |
| Time of day | Busy at the open and close, quiet at lunch |

### Limitations of our simulator (V1)
| Real life | Our simulator |
|---|---|
| Busyness changes during the day and with news | Fixed weights (later features #23, #24) |
| Stocks move together (whole market falls) | Each stock moves on its own |
| Prices come from the order book | Random walk |
| Big price move → bigger volume | Random volume |
Fine for our goal: testing the **pipeline** needs a realistic traffic shape (skew, gaps, late and duplicate ticks), not realistic price prediction.

### Interview Q&A
**Q: How realistic is your simulator?**
A: It models skew (weighted symbols), the ₹0.05 tick size, a daily price band, and late and duplicate ticks. It doesn't model stocks moving together or an order book. That's fine, because the goal is pipeline testing, not price prediction.

---

## 25. How Prices Move: Order Book, Spread, Demand and Supply
**Learned on:** 2026-12-13 · **Phase:** 1 (Simulator code)

### Ticks are event-driven
A tick is sent **only when a trade happens**, not on a timer. Trades come in bursts with gaps.
```
10:15:01.003 INFY 1520.40 · 10:15:01.004 INFY 1520.45 · (2 sec nothing) · 10:15:03.871 INFY 1520.40
```
(Broker apps often bundle updates into snapshots; the exchange sends one message per trade.)

### Price = the last trade price
```
INFY order book
  BUYERS                     SELLERS
  ₹1,520.00 × 400            ₹1,520.10 × 300   ← cheapest seller
  ₹1,519.95 × 600            ₹1,520.15 × 800
```
- **Spread** = the gap between the highest buyer and the cheapest seller (₹0.10 here).
- **Market order** = "trade right now at any price".

**Eager buyer** (market buy 500): takes 300 @ 1520.10, then 200 @ 1520.15 → price **⬆️**
**Eager seller** (market sell 1,000): sells 400 @ 1520.00, then 600 @ 1519.95 → price **⬇️**

```
More eager buyers  → use up the sellers → price climbs ⬆️
More eager sellers → use up the buyers  → price falls ⬇️
```

### What makes people eager
Good results → buying ⬆️ · RBI rate hike → banks sold ⬇️ · big FII selling ⬇️ · quiet day → small random wiggles

### Our simulator
No real order book. The **random walk** copies the quiet-day pattern:
`new_price = price × (1 + tiny random %)` → small wiggles up and down.

### Interview Q&A
**Q: What moves a stock's price?**
A: Order flow. Aggressive buyers consume the sell side of the order book and push the price up; aggressive sellers do the opposite.

**Q: What is the bid-ask spread?**
A: The gap between the highest buy price (bid) and the lowest sell price (ask). Busy stocks like RELIANCE have tight spreads; quiet stocks have wider ones.

---

## 26. generator.py Part 1: Dataclass, Rounding, Random Walk
**Learned on:** 2026-12-18 · **Phase:** 1 (Simulator code)

### Python concepts used
| Concept | Example | Meaning |
|---|---|---|
| `@dataclass` | `@dataclass class Stock:` | Auto-creates `__init__`, `__repr__` and `__eq__` for data classes |
| Decorator (`@...`) | `@dataclass` | Adds behaviour to the class or function below it |
| Type hints | `symbol: str`, `-> float` | Tell readers and editors the expected types |
| Default fields last | `seq: int = 0` after `weight` | Fields with defaults must come after fields without |
| `__post_init__` | sets `ref_price = price` | Runs automatically right after a dataclass object is created |
| Constants in CAPS | `TICK_SIZE = 0.05` | Values that shouldn't change; all rules in one place |
| Slicing | `NIFTY_STOCKS[:n]` | First n items (no error if n > length) |
| Unpacking | `for symbol, price, weight in ...` | Split a tuple into variables |
| f-string padding | `f"SYM{i:04d}"` | 1 → `SYM0001` |
| Own RNG with seed | `random.Random(42)` | Same "random" numbers every run, for fair benchmarks |
| `__init__.py` | empty file in `simulator/` | Makes the folder a package, so `from simulator.generator import ...` works |

### Rounding to ₹0.05, and floating-point error
```python
steps = round(price / 0.05)      # 1520.0731 / 0.05 = 30401.46 → 30401
round(steps * 0.05, 2)           # 30401 × 0.05 = 1520.05
```
Why the extra `round(..., 2)`: `30402 * 0.05 = 1520.1000000000001`, because 0.05 can't be stored exactly in binary.

### Random walk
```python
change_pct = rng.uniform(-0.001, 0.001)        # -0.1% ... +0.1%
new_price  = price * (1 + change_pct)          # % move, same for ₹400 or ₹15,000 stocks
new_price  = max(low, min(high, new_price))    # clamp into the ±10% band
price      = round_to_tick(new_price)          # valid ₹0.05 step
```
My real output (INFY from 1500, seed 42, 10 ticks):
`[1500.4, 1498.95, 1498.3, 1497.45, 1498.15, 1498.7, 1499.9, 1498.65, 1498.4, 1497.0]`
Small steps, all multiples of ₹0.05 ✓

### Bugs I made (and what they would cause)
| Bug | Error it would cause |
|---|---|
| Forgot `@dataclass` | `TypeError: Stock() takes no arguments` |
| Forgot `return stocks` | The function returns `None` → `'NoneType' object is not subscriptable` |
| Typo `rount_to_tick` | `NameError: name 'round_to_tick' is not defined` |

### Interview Q&A
**Q: Why not use float for money?**
A: Floating-point error (`0.1 + 0.2 = 0.30000000000000004`). Real systems use `Decimal`, or store paise as integers. In databases, use the `DECIMAL` type.

**Q: What is a random walk?**
A: Each value = previous value + a small random step. A geometric random walk multiplies by (1 + random %), so the price stays positive and moves proportionally.

**Q: Why use a seeded RNG in a simulator?**
A: Reproducibility. The same input on every run makes benchmarks comparable and bugs repeatable.

---

## 27. generator.py Flow Charts and Variables
**Learned on:** 2026-12-18 · **Phase:** 1 (Simulator code)
A visual map of `simulator/generator.py`: how the functions connect, what each one does inside, and what every variable means.

### A. Big picture: how the functions connect
```
                 (once, at startup)
main.py ──→ build_stocks(num_symbols, rng) ──→ list[Stock]
                                                   │
                 weights = [s.weight for s in stocks]   (built once)
                                                   │
        ┌──────────────── (repeat for every tick) ─┘
        ▼
  pick_stock(stocks, weights, rng) ──→ one Stock (e.g. RELIANCE)
        │
        ▼
  make_tick(stock, rng)
        │   ├── stock.seq += 1
        │   ├── next_price(stock, rng)
        │   │       └── round_to_tick(new_price)
        │   ├── pick volume (VOLUME_SIZES / VOLUME_WEIGHTS)
        │   └── timestamps (now_ms)
        ▼
     tick (dict)
        │
        ▼
  apply_chaos(tick, rng, late_pct, dup_pct) ──→ [tick] or [tick, copy]
        │
        ▼
  producer.py ──→ Kafka topic "ticks" (key = symbol)
```

### B. Each function, step by step

**1) `build_stocks(num_symbols, rng) → list[Stock]`** (runs once)
```
start: stocks = []
   │
   ├─→ for each (symbol, price, weight) in NIFTY_STOCKS[:num_symbols]
   │        └─→ stocks.append(Stock(...))          # real NIFTY stocks
   │
   ├─→ fake_needed = num_symbols - len(stocks)
   │
   ├─→ for i in 1..fake_needed
   │        ├─→ price = whole-rupee random 100..3000
   │        └─→ stocks.append(Stock("SYM0001", price, 0.5))   # fake stocks
   │
   └─→ return stocks
```
Example: `build_stocks(17)` → 15 NIFTY + SYM0001, SYM0002

**2) `Stock.__post_init__()`** (runs automatically when a Stock is created)
```
Stock(...) created
   │
   ▼
ref_price == 0.0 ? ──yes──→ ref_price = price
   │ no
   ▼
 keep ref_price
```

**3) `pick_stock(stocks, weights, rng) → Stock`** (every tick)
```
stocks + weights ──→ rng.choices(..., k=1) ──→ [Stock] ──[0]──→ Stock
                     (lottery: higher weight = more tickets)
```

**4) `next_price(stock, rng) → float`** (every tick)
```
stock.price (e.g. 1500.00)
   │
   ▼
change_pct = random -0.1% .. +0.1%
   │
   ▼
new_price = price × (1 + change_pct)                  e.g. 1500.62
   │
   ▼
clamp: low = ref×0.90, high = ref×1.10
new_price = max(low, min(high, new_price))           stays in 1350..1650
   │
   ▼
round_to_tick(new_price)                              e.g. 1500.60
   │
   ▼
stock.price = result  ──→ return result
```

**5) `round_to_tick(price) → float`**
```
1520.0731 ──÷ 0.05──→ 30401.46 ──round──→ 30401 ──× 0.05──→ 1520.05 ──round(,2)──→ 1520.05
```

**6) `make_tick(stock, rng) → dict`** (every tick)
```
stock
  │
  ├─→ stock.seq += 1                     → 42
  ├─→ price  = next_price(stock, rng)    → 1520.55
  ├─→ volume = weighted pick of sizes    → 100
  ├─→ now_ms = time.time_ns() // 1e6     → 1766040000123
  │
  ▼
{ tick_id: "INFY-000042", symbol, price, volume, exchange_ts: now_ms, ingest_ts: now_ms }
```

**7) `apply_chaos(tick, rng, late_pct, dup_pct) → list[dict]`** (every tick)
```
tick
  │
  ▼
rng.random() < late_pct/100 ? ──yes──→ exchange_ts -= random 1000..30000 ms   (late tick)
  │ no / after
  ▼
rng.random() < dup_pct/100 ? ──yes──→ return [tick, dict(tick)]   (duplicate, same tick_id)
  │ no
  ▼
return [tick]
```

### C. Variables

**Constants (top of file)**
| Name | Value | Meaning |
|---|---|---|
| `TICK_SIZE` | 0.05 | Prices move in ₹0.05 steps |
| `MAX_MOVE_PCT` | 0.001 | Max move per tick (0.1%) |
| `BAND_PCT` | 0.10 | Price stays within ±10% of `ref_price` |
| `VOLUME_SIZES` | [1, 10, 50, 100, 500, 1000, 5000] | Possible trade sizes (shares) |
| `VOLUME_WEIGHTS` | [30, 25, 20, 12, 8, 4, 1] | How common each size is (small = common) |
| `LATE_MIN_MS` / `LATE_MAX_MS` | 1,000 / 30,000 | How late a late tick is (1–30 sec) |
| `NIFTY_STOCKS` | list of (symbol, price, weight) | Real stocks with rough starting prices |

**`Stock` fields**
| Field | Example | Changes? | Meaning |
|---|---|---|---|
| `symbol` | "INFY" | No | Stock name |
| `price` | 1520.55 | Every tick | Current price |
| `weight` | 6 | No | How busy (lottery tickets) |
| `seq` | 42 | Every tick | Trade counter, used in `tick_id` |
| `ref_price` | 1500.0 | No | Start price; base for the ±10% band |

**Function inputs and local variables**
| Function | Variable | Meaning |
|---|---|---|
| (many) | `rng` | Our seeded random generator (`random.Random(seed)`) |
| `build_stocks` | `num_symbols` | How many stocks to create |
| `build_stocks` | `stocks` | The list being built |
| `build_stocks` | `fake_needed` | How many fake SYM stocks to add |
| `pick_stock` | `weights` | Weight list, built once outside, for speed |
| `next_price` | `change_pct` | Random % move for this tick |
| `next_price` | `new_price` | Price before clamping and rounding |
| `next_price` | `low`, `high` | Band limits |
| `round_to_tick` | `steps` | Number of ₹0.05 steps |
| `make_tick` | `volume` | Shares in this trade |
| `make_tick` | `now_ms` | Current time in milliseconds |
| `apply_chaos` | `late_pct`, `dup_pct` | % of ticks to make late or duplicated |
| `apply_chaos` | `delay_ms` | How far back to move `exchange_ts` |

### D. The tick (output)
| Key | Example | Meaning |
|---|---|---|
| `tick_id` | "INFY-000042" | `symbol` + `seq`; the same ID for a duplicate |
| `symbol` | "INFY" | Stock; also the Kafka key |
| `price` | 1520.55 | Trade price (₹0.05 step) |
| `volume` | 100 | Shares traded |
| `exchange_ts` | 1766040000123 | When the trade happened (event time, ms) |
| `ingest_ts` | 1766040000123 | When we sent it (processing time, ms) |
A late tick has `exchange_ts < ingest_ts`.
