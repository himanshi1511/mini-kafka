# mini-kafka

A minimal Kafka-inspired message broker written in Go. It exposes a simple HTTP/JSON API for producing and consuming messages across partitioned topics, with full disk persistence, consumer group offset tracking, long-poll support, time-based retention, and a built-in browser UI — all with zero external dependencies.

---

## Features

- **Topics & Partitions** — create topics with any number of partitions
- **Produce** — append messages to a specific topic partition; returns the assigned offset
- **Consume** — read a message by exact offset; supports **long-polling** (waits up to 30 s for a message to arrive)
- **Consumer Group Offsets** — commit and fetch offsets per `group:topic:partition`, persisted across restarts
- **Disk Persistence** — messages, offsets, and topic metadata are all stored in append-only binary log files
- **Time-based Retention** — expired messages are evicted automatically; retention window is configurable at startup (default: 24 h)
- **Crash Recovery** — on startup the broker replays all log files to restore full in-memory state
- **Web UI** — built-in browser interface served at `/ui`
- **Graceful Shutdown** — handles `SIGINT`/`SIGTERM`, drains in-flight requests, and flushes all open files

---

## Project Structure

```
mini-kafka/
├── cmd/
│   └── broker/
│       └── main.go          # entry point — wires broker + HTTP server
├── internal/
│   ├── api/
│   │   ├── handler.go       # HTTP route handlers
│   │   └── ui.html          # embedded web UI
│   ├── broker/
│   │   ├── broker.go        # Broker — owns topics, groups, retention loop
│   │   ├── topic.go         # Topic — holds N partitions
│   │   ├── partition.go     # Partition — append, read, long-poll, expire
│   │   └── group.go         # groupManager — consumer group offset tracking
│   └── storage/
│       ├── store.go         # append-only binary log (message payloads)
│       ├── offsetlog.go     # append-only log for consumer group offsets
│       └── metastore.go     # append-only log for topic metadata
├── data/                    # runtime data directory (auto-created)
└── go.mod
```

---

## Getting Started

**Requirements:** Go 1.21+

```bash
git clone https://github.com/your-username/mini-kafka
cd mini-kafka
go run ./cmd/broker
```

The broker starts on **`:9092`** and creates a `data/` directory for all persistent files.

```
2026/07/05 10:00:00 broker listening on :9092
```

Open `http://localhost:9092/ui` in your browser for the web UI.

---

## API Reference

All request and response bodies are JSON. All endpoints return `Content-Type: application/json` except `/health`.

### Health

```
GET /health
```

Returns `200 OK` with body `ok`.

---

### Topics

#### Create Topic

```
POST /topics
```

| Field | Type | Description |
|-------|------|-------------|
| `name` | string | Topic name (required) |
| `partitions` | int | Number of partitions (default: 1) |

```bash
curl -X POST http://localhost:9092/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"orders","partitions":3}'
```

**Response `201 Created`**
```json
{"name":"orders","partitions":3}
```

**Response `409 Conflict`** — topic already exists.

---

#### List Topics

```
GET /topics
```

```bash
curl http://localhost:9092/topics
```

**Response `200 OK`**
```json
{"topics":["orders","products"]}
```

---

### Producer

#### Produce a Message

```
POST /produce
```

| Field | Type | Description |
|-------|------|-------------|
| `topic` | string | Target topic name |
| `partition` | int | Target partition index (0-based) |
| `message` | string | Message payload |

```bash
curl -X POST http://localhost:9092/produce \
  -H 'Content-Type: application/json' \
  -d '{"topic":"orders","partition":0,"message":"order-123"}'
```

**Response `200 OK`**
```json
{"offset":0,"partition":0,"topic":"orders"}
```

The returned `offset` is used by consumers to read this exact message.

---

### Consumer

#### Consume a Message

```
GET /consume?topic=<topic>&partition=<n>&offset=<n>[&wait=true]
```

| Query Param | Type | Description |
|-------------|------|-------------|
| `topic` | string | Topic name |
| `partition` | int | Partition index |
| `offset` | uint64 | Offset to read |
| `wait` | bool | If `true`, long-polls up to 30 s for the message to appear |

```bash
# Immediate read
curl "http://localhost:9092/consume?topic=orders&partition=0&offset=0"

# Long-poll — blocks until the message arrives or 30 s elapses
curl "http://localhost:9092/consume?topic=orders&partition=0&offset=5&wait=true"
```

**Response `200 OK`**
```json
{"message":"order-123","offset":0,"partition":0,"topic":"orders"}
```

**Response `404 Not Found`** — offset does not exist (or expired).

---

### Consumer Group Offsets

Consumer groups allow multiple independent consumers to track their own read position on the same topic without interfering with each other.

#### Get Committed Offset

```
GET /offset?group=<group>&topic=<topic>&partition=<n>
```

Returns the last committed offset for the group. If the group has never committed, returns `0`.

```bash
curl "http://localhost:9092/offset?group=my-service&topic=orders&partition=0"
```

**Response `200 OK`**
```json
{"group":"my-service","offset":0,"partition":0,"topic":"orders"}
```

---

#### Commit Offset

```
POST /offset
```

| Field | Type | Description |
|-------|------|-------------|
| `group` | string | Consumer group name |
| `topic` | string | Topic name |
| `partition` | int | Partition index |
| `offset` | uint64 | Offset to commit |

```bash
curl -X POST http://localhost:9092/offset \
  -H 'Content-Type: application/json' \
  -d '{"group":"my-service","topic":"orders","partition":0,"offset":5}'
```

**Response `200 OK`**
```json
{"group":"my-service","offset":5,"partition":0,"topic":"orders"}
```

---

## Storage Format

All data is stored in the `data/` directory as append-only binary log files. No external database is required.

### Message Log (`<topic>-<partition>.log`)

Each partition is a separate file. Records are written sequentially:

```
┌─────────────┬──────────────────────┬──────────────────┐
│ length (4B) │ unix-nano ts (8B)    │ payload (N bytes) │
└─────────────┴──────────────────────┴──────────────────┘
```

On startup, the broker reads every record to rebuild the in-memory partition state, including computing `baseOffset` and `nextOffset`.

### Offset Log (`offsets.log`)

Stores consumer group offset commits. Last write wins per key on replay.

```
┌──────────────┬───────────────────────────┬──────────────┐
│ key_len (2B) │ key bytes ("grp:topic:p") │ offset (8B)  │
└──────────────┴───────────────────────────┴──────────────┘
```

### Topic Metadata (`topics.log`)

Stores topic creation events, replayed on startup to recreate all topics.

```
┌───────────────┬────────────────┬──────────────────┐
│ name_len (2B) │ name bytes     │ partitions (4B)  │
└───────────────┴────────────────┴──────────────────┘
```

---

## Retention

The broker runs a background goroutine that ticks every **30 seconds** and evicts records older than the configured retention window. The default is **24 hours**.

To change the retention window, edit `cmd/broker/main.go`:

```go
b, err := broker.New("data", 6*time.Hour) // e.g. 6-hour retention
```

Evicted messages are removed from memory only; log files are not compacted (append-only). Consumers that try to read an expired offset will receive `404 Not Found`.

---

## Concurrency Model

- Each `Partition` is protected by a `sync.Mutex`.
- Long-poll consumers (`wait=true`) use `sync.Cond` to sleep without spinning and wake up immediately when a new message is appended.
- The `Broker` uses a `sync.RWMutex` so multiple readers (list topics, produce, consume) can proceed concurrently; topic creation holds the write lock only for the duration of the map mutation.
- The `groupManager` and `MetaStore` are individually mutex-protected.

---

## Example Workflow

```bash
# 1. Create a topic with 2 partitions
curl -X POST http://localhost:9092/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"events","partitions":2}'

# 2. Produce messages
curl -X POST http://localhost:9092/produce \
  -H 'Content-Type: application/json' \
  -d '{"topic":"events","partition":0,"message":"user-signed-up"}'

curl -X POST http://localhost:9092/produce \
  -H 'Content-Type: application/json' \
  -d '{"topic":"events","partition":1,"message":"order-placed"}'

# 3. Consume from offset 0
curl "http://localhost:9092/consume?topic=events&partition=0&offset=0"

# 4. Commit the offset for your consumer group
curl -X POST http://localhost:9092/offset \
  -H 'Content-Type: application/json' \
  -d '{"group":"analytics","topic":"events","partition":0,"offset":1}'

# 5. Resume from where you left off
curl "http://localhost:9092/offset?group=analytics&topic=events&partition=0"
```
