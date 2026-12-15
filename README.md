# Replicated Log

Learning project for a distributed systems course: one master and two secondaries replicating an append-only message log over HTTP.

- **Iteration 1** (done): blocking replication. The master answered a POST only after every secondary had acked.
- **Iteration 2** (in progress): tunable write concern `w` and total order on every node. See [ROADMAP-ITERATION-2.md](ROADMAP-ITERATION-2.md) and the design decisions in [docs/iteration-2-design.md](docs/iteration-2-design.md).

## API

### `POST /messages` (master)

```json
{ "message": "hello", "w": 2 }
```

| Field | Required | Meaning |
|---|---|---|
| `message` | yes | The text to append. |
| `w` | no | Write concern: how many nodes, **master included**, must hold the message before the response. An integer from `1` to `n + 1`, where `n` is the number of secondaries; with the Docker setup that is `1`, `2` or `3`. |

> **Changed in Iteration 2: a missing `w` means `w = 1`.** The master appends the message, answers at once and replicates to the secondaries in the background. An Iteration 1 client that sends no `w` therefore no longer waits until every secondary has the message. Send `"w": 3` for the old "replicated everywhere" behaviour.

Whatever `w` is, the message is sent to **every** secondary; `w` only decides how many acks the master waits for before answering.

| Status | When | Body |
|---|---|---|
| `201 Created` | `w` nodes hold the message | the stored message: `{"id":1,"text":"hello","timestamp":...}` |
| `400 Bad Request` | invalid body, or an invalid `w`: not an integer literal (`2.5`, `3.0`, `"2"`, `null` are rejected) or outside `1..n+1` | plain-text reason; nothing is stored |
| `502 Bad Gateway` | too many secondaries failed for `w` to be reached | plain-text reason. The write is **not rolled back**: the message may already be on the master and some secondaries. Retrying can create a duplicate. |

### `GET /messages` (master and secondaries)

Returns the node's messages as a JSON array, in id order. A secondary only lists an unbroken prefix of the master's log: it may lag behind, but it never shows message 4 before message 3. A message that arrived early waits, hidden, until the gap before it is filled.

### `POST /replicate` (secondaries, internal)

Called by the master. The secondary waits its replication delay, stores the message, then answers `200`, which is the ack. An ack means "stored", not "listed": a stored message can still be hidden behind a gap.

## Running with Docker Compose

```bash
docker compose up --build
```

This starts three nodes:

| Service | Node id | Host port | Replication delay |
|---|---|---|---|
| `master` | `master` | 8080 | n/a |
| `secondary1` | `secondary1` | 8081 | none |
| `secondary2` | `secondary2` | 8082 | random 5–10 s per message |

## Trying it out

```bash
# w=1 (or no w): answered at once
time curl -s -X POST localhost:8080/messages -H 'Content-Type: application/json' \
  -d '{"message":"m1","w":1}'

# w=2: answered as soon as secondary1 has it, also at once
time curl -s -X POST localhost:8080/messages -H 'Content-Type: application/json' \
  -d '{"message":"m2","w":2}'

# w=3: waits for secondary2, 5-10 s
time curl -s -X POST localhost:8080/messages -H 'Content-Type: application/json' \
  -d '{"message":"m3","w":3}'

# Invalid w: 400, nothing stored
curl -s -i -X POST localhost:8080/messages -H 'Content-Type: application/json' \
  -d '{"message":"x","w":4}'

# Compare the logs. secondary2 may lag behind, but always shows a prefix of the master's log
curl -s localhost:8080/messages   # master
curl -s localhost:8081/messages   # secondary1
curl -s localhost:8082/messages   # secondary2
```

To see messages arrive out of order and get held back, send a few `w=1` writes quickly and watch secondary2:

```bash
docker compose logs -f secondary2   # look for "buffered id=..., waiting for id=..."
```

In PowerShell 5.1, `curl` is an alias for `Invoke-WebRequest`. Use `curl.exe` for the examples above (and `Measure-Command { ... }` instead of `time`), or `Invoke-RestMethod`.

## Configuration

Configuration is read from environment variables (`System.getenv()`), not `-D` flags.

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `PORT` | both | `8080` | HTTP port to listen on. |
| `NODE_ID` | both | `master` / `secondary` | Logical name of this node, used in logs and by the transport. |
| `SECONDARY_URLS` | master | `secondary1=http://localhost:8081` | Comma-separated `name=url` pairs. An entry without a name (`http://localhost:8082`) is named `secondary<N>` by its position. Names must be unique. The number of entries is `n`, which bounds `w`. |
| `REPLICATION_DELAY_MIN_MS`, `REPLICATION_DELAY_MAX_MS` | secondary | not set | A random delay in this range for **each** message, waited **before** the message is stored. Must be set together, `0 ≤ min ≤ max`. |
| `REPLICATION_DELAY_MS` | secondary | `5000` | A fixed delay (the Iteration 1 variable), used when the range variables are not set. Setting both kinds is an error. `0` means a fast secondary. |

Notes:
- A secondary's `NODE_ID` should match the name the master gives it in `SECONDARY_URLS`. This only affects how the logs read.
- The delay happens **before** storing (changed in Iteration 2): during the delay the secondary really doesn't have the message, so `GET` doesn't show it yet.
- Keep the maximum delay below the master's 60 s request timeout to a secondary, or a slow secondary counts as failed.

## Running locally (no Docker)

Requires JDK 25+ and Maven.

Bash:

```bash
mvn -q package

PORT=8081 NODE_ID=secondary1 REPLICATION_DELAY_MS=0 java -jar secondary/target/secondary-all.jar &
PORT=8082 NODE_ID=secondary2 REPLICATION_DELAY_MIN_MS=5000 REPLICATION_DELAY_MAX_MS=10000 \
  java -jar secondary/target/secondary-all.jar &
PORT=8080 NODE_ID=master \
  SECONDARY_URLS="secondary1=http://localhost:8081,secondary2=http://localhost:8082" \
  java -jar master/target/master-all.jar &
```

PowerShell (one terminal per service; `$env:` values stay set for the rest of that terminal session):

```powershell
$env:PORT="8081"; $env:NODE_ID="secondary1"; $env:REPLICATION_DELAY_MS="0"; java -jar secondary/target/secondary-all.jar
$env:PORT="8082"; $env:NODE_ID="secondary2"; $env:REPLICATION_DELAY_MIN_MS="5000"; $env:REPLICATION_DELAY_MAX_MS="10000"; java -jar secondary/target/secondary-all.jar
$env:PORT="8080"; $env:NODE_ID="master"; $env:SECONDARY_URLS="secondary1=http://localhost:8081,secondary2=http://localhost:8082"; java -jar master/target/master-all.jar
```

## Tests

```bash
mvn -q verify
```

- `common`: `Message` JSON and id validation; parsing `PORT`, `SECONDARY_URLS`, the write concern `w` and the delay variables.
- `master`:
  - `ReplicationCoordinator`: waits for exactly `w − 1` acks, fails early when `w` becomes impossible;
  - `MasterNode`: id order under concurrent writes, `w` validation;
  - `MasterApplication` over HTTP, with fake secondaries: `w` parsing, 201 / 400 / 502 / 405.
- `secondary`:
  - `SecondaryNode`: total order (hold-back buffer, duplicates), delay before storing, per-message delays;
  - the HTTP adapter: delay, 400 for invalid bodies, 503 when a message could not be stored.
- `harness`: the whole cluster in one JVM over an in-process transport (`MockedTransport`) with link delays, jitter and `reorderMessages`:
  - write concern, total order under concurrent writes, deterministic reordering;
  - `AcceptanceTest`: the course's acceptance scenario (Msg1–Msg4 with a slow secondary), repeated 10 times. It takes about 20 s.
