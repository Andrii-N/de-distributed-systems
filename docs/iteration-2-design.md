# Iteration 2 design notes

Decisions made before coding (Roadmap Iteration 2, Milestone 1). Later milestones build on these, so change them here first if they change.

## 1. Client request: `POST /messages`

```json
{ "message": "hello", "w": 2 }
```

| Field | Required | Meaning |
|---|---|---|
| `message` | yes | The text to append. Validated as in Iteration 1. |
| `w` | no | Write concern: how many nodes, **master included**, must hold the message before the client gets a response. |

### Default when `w` is missing: `w = 1`

If the body has no `w` field, the master treats the request as `w = 1`. It appends locally, answers the client immediately, and replicates to all secondaries in the background.

Why:
- It matches the spec's harness example, where `masterNode.appendMsg("m1")` is called without a write concern.
- It avoids the Milestone 7 trap. With `reorderMessages` holding m1 until m2 arrives, a default that waits for a secondary ack (`w ≥ 2`) would deadlock a single-threaded test. With `w = 1`, `appendMsg("m1")` returns, `appendMsg("m2")` runs, and the transport releases both.

Consequence to be aware of: an Iteration 1 client that never sends `w` used to get "replicated everywhere" semantics. It now gets the weakest guarantee: the response comes before any secondary has the message. This change is deliberate, and the README should say so.

### Validation of `w`

With `n` configured secondaries (from `SECONDARY_URLS`), the only valid values are **integers `1 ≤ w ≤ n + 1`**. With the current Docker setup (`n = 2`), that is `1`, `2` or `3`.

| Input | Result |
|---|---|
| `w` absent | treated as `1` |
| `1` … `n + 1` | accepted |
| `0`, negative, `> n + 1` | `400 Bad Request` |
| not an integer literal: `2.5`, `3.0`, `3e0`, `"2"`, `true`, `null`, an object | `400 Bad Request` (strict: `3.0` is rejected although its value is integral) |

Notes:
- An explicit `"w": null` is **rejected**, not treated as missing. "Absent" and "present but empty" are different inputs, and accepting `null` usually hides a client bug.
- Gotcha: a JSON library will happily convert `2.5` to an `int` by truncating it to `2`. Check that the number is integral before converting.
- Validate in two places: the HTTP layer (to answer 400) and `MasterNode.appendMsg` (so the harness, which bypasses HTTP, can't pass an invalid `w` either).

## 2. Response

| Outcome | Status | Body |
|---|---|---|
| Message stored on `w` nodes | `201 Created` | The stored message, same shape as Iteration 1: `{"id": 1, "text": "hello", "timestamp": 1730...}` |
| Invalid body or invalid `w` | `400 Bad Request` | Plain-text reason |
| `w − 1` secondary acks became impossible | `502 Bad Gateway` | Plain-text reason |

The response **does not echo `w`** and **does not report how many acks were received**. The client knows the `w` it sent, and a `201` already means "at least `w` nodes hold it". Reporting the exact count would also be misleading, because more acks keep arriving after the response. Ack counts and timings are reported **in the master's logs only** (Milestone 10).

## 3. Ordering key: `id` becomes a number

`Message.id` changes from `String` to a numeric sequence number (`long`). There is no separate `seq` field: the id *is* the position in the log.

```json
{ "id": 1, "text": "hello", "timestamp": 1730000000000 }
```

Properties the master guarantees:
- **Starts at 1** and increases by exactly 1 per accepted message.
- **No gaps:** every id that is assigned is also appended. If something can fail between assigning and appending, the id must not be consumed. Otherwise every secondary waits forever for a message that was never sent (see section 4).
- **Assigned only by the master.** Secondaries never invent ids; they use them to order (`next expected = last visible + 1`) and to deduplicate (Milestone 6).
- **Timestamps are informational only.** Never order by `timestamp`: wall clocks can jump backwards, and two messages can share a millisecond.

What this touches (to do in code):
- `Message`: field type, constructor, `equals`/`hashCode`, and `fromJson` (an id that is not an integer is invalid).
- The master no longer converts the id to a string when creating a message.
- Existing tests that build `new Message("1", ...)`.
- **Test first:** update `MessageTest`'s JSON round-trip test to the numeric id before changing `Message`.

## 4. Why `AtomicLong.getAndIncrement()` alone does not keep the master's list in order

Assigning an id and appending the message are **two separate operations**. Each one is thread-safe on its own:

- `AtomicLong.getAndIncrement()` guarantees every caller gets a **unique** number, with no duplicates and none skipped.
- `MessageStore.append` (a `synchronizedList`) guarantees concurrent appends don't corrupt the list.

Neither guarantees anything about **what happens between the two calls**. Two request threads run truly in parallel on different cores, and a thread can also be paused by the scheduler at any instruction:

```
Thread A (POST "x")                    Thread B (POST "y")
----------------------------------     ----------------------------------
id = nextId.getAndIncrement()  -> 5
        ... paused / slow ...          id = nextId.getAndIncrement()  -> 6
                                       messages.append(#6 "y")
messages.append(#5 "x")

Master list:  [..., #4, #6, #5]
```

Every id is unique and none is missing, so the `AtomicLong` did its job. But the list is no longer in id order. This kind of bug is called a **compound action**: two individually atomic steps whose combination is not atomic.

Why this breaks the replicated log:
1. **Master and secondaries disagree.** Secondaries order by id (Milestone 6), so they list `#5, #6` while the master lists `#6, #5`. That violates total order, and the *master* is the node that is wrong.
2. **The master can show a gap.** Between B's append and A's append, `GET /messages` on the master returns `#6` while `#5` doesn't exist yet. Secondaries are designed never to do this.

The fix (Milestone 4): make **"assign id + append to the master log"** a single critical section, so no other thread can append between the two steps. Replication and waiting for acks stay **outside** the lock. Otherwise you are back to the Iteration 1 problem where a slow `w = 3` write blocks a `w = 1` write.

Iteration 1 never showed this bug, because the whole `appendAndReplicate` method was `synchronized`. The lock was too large, but it happened to cover both steps.

### Done in Milestone 4

**What is locked.** `MasterNode.appendMsg` holds a private `appendLock` object only while it assigns the id, takes the timestamp and appends to the master's log. Logging and `replicateToAll` run after the lock is released.

- **A private lock object, not `this`:** no outside code can synchronize on it and join the locking by accident.
- **`synchronized`, not `ReentrantLock`:** nothing here needs `tryLock`, timeouts or fairness.
- **`nextId` is now a plain `long`, not an `AtomicLong`:** it is only read and written while holding the lock, so the lock already makes "increment + append" atomic.
- **Reads don't take the lock:** `listMsgs()` relies on `MessageStore.snapshot()`, which locks the store itself.

**Measured in the harness** (`ConcurrentWritesTest`, link delay on `master → secondary2`):

| Scenario | Before (whole method `synchronized`) | After (lock around id + append only) |
|---|---|---|
| 10 concurrent writes, 300 ms link delay | 3156 ms, about 10 × D: fully serialized | 443–629 ms over 10 runs, about 1.5–2 × D |
| Second write started while the first one is replicating, 1 s link delay | the second write waited for the first write's replication | both finished in 1010–1028 ms, about 1 × D |

**Measured in Docker** (the Milestone 0 experiment: POST A, then POST B about 200 ms later; `secondary2` delay D = 5 s):

| | Before | After |
|---|---|---|
| POST B duration | about 2 × D − g | _fill in from your 4.7 run_ |

**The price: secondaries lose the order.** With replication outside the lock, concurrent writes are sent to each secondary at the same time, and nothing orders them on arrival. `TotalOrderTest` (20 concurrent writes, 0–200 ms jitter on both links, seed `551600401753100`) showed the master still in order, while both secondaries listed messages in arrival order:

```
master     = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20]
secondary1 = [11, 14, 16, 17, 20, 8, 12, 5, 6, 1, 18, 19, 4, 2, 13, 9, 3, 7, 15, 10]
secondary2 = [16, 12, 10, 11, 7, 8, 14, 19, 6, 4, 1, 5, 15, 9, 13, 2, 20, 18, 17, 3]
```

The test is `@Disabled` until Milestone 6, when secondaries order messages by id (a hold-back buffer). Removing `@Disabled` is how Milestone 6 is verified.

## 5. Node identity: logical names

Every node is addressed by a **logical name**, not by its URL. The transport (`Transport.send(from, to, message)`) and the logs use these names.

| Node | Name comes from | Docker value | Default (local run) |
|---|---|---|---|
| master | `NODE_ID` | `master` | `master` |
| each secondary, its own name | `NODE_ID` | `secondary1`, `secondary2` | `secondary` |
| the master's view of the secondaries | `SECONDARY_URLS` as `name=url` pairs | `secondary1=http://secondary1:8080,secondary2=http://secondary2:8080` | `secondary1=http://localhost:8081` |

Rules:
- A `SECONDARY_URLS` entry without a name (`http://localhost:8082`) is named `secondary<N>` by its 1-based position. That keeps the Iteration 1 format working.
- Names must be unique, and an entry with an empty name or URL is rejected at startup.
- Configuration order is preserved, so dispatch and log order are predictable.
- A secondary's own `NODE_ID` should match the name the master uses for it. Nothing enforces this yet; it only affects how the logs read.

Why names instead of URLs: they read better in logs, they match the Docker service names, and the harness (Milestone 3) has no URLs at all, only node objects registered under names.

## 6. A failed replication leaves the message on the master

`MasterNode.appendMsg` appends the message to the master's log **before** replicating it. If replication then fails, the client gets `502`, but the message stays in the master's log, and on any secondaries that did ack. A client that retries creates a duplicate with a new id. This has been true since Iteration 1 and is documented by `MasterNodeTest.failedReplicationThrowsButKeepsMessageInMasterLog`.

The question was whether a `502` means "the write did not happen" or "the write may have happened". **Resolved in Milestone 5: it means "may have happened", with no rollback.** See section 7, decision (d).

## 7. Write concern semantics (Milestone 5)

`appendMsg(text, w)` returns once the master **plus `w − 1` secondaries** hold the message. The master's own append counts as the first copy, so the coordinator waits for `w − 1` secondary acks. `w` only changes **how many acks the write waits for**: every write is always dispatched to **all** secondaries, and the ones not waited for finish in the background.

### (a) A missing `w` means `w = 1`

`appendMsg(text)` without a write concern is `appendMsg(text, 1)`: master only, with replication in the background. This is the same rule as for the HTTP request in section 1, for the same reasons (the spec's harness calls `appendMsg("m1")`, and it avoids the Milestone 7 deadlock).

Consequence: every existing caller of `appendMsg(text)` silently changes meaning. Each caller therefore states its `w` explicitly wherever its meaning depends on waiting for replicas. That applies to tests too: a test must never rely on a default it doesn't mention.

### (b) The HTTP master keeps waiting for all secondaries until Milestone 9

Until Milestone 9 parses `w` from the request body, `MasterApplication` calls `appendMsg(text, n + 1)` explicitly, where `n` is the number of secondaries. Docker therefore behaves exactly as in Iteration 1: a POST returns only after every secondary has acked. The visible HTTP change (`w` in the request, the `w = 1` default for clients) happens in one place, in Milestone 9.

### (c) Failure is detected early

The coordinator counts failures as well as acks. With `n` secondaries and `k = w − 1` required acks, at most `n − k` sends may fail. As soon as more than `n − k` have failed, the required acks are impossible, and the write fails at once with `ReplicationException` (HTTP `502` from Milestone 9). It doesn't wait for the remaining sends.

Examples with `n = 2`:

| `w` | Acks needed | Fails when | One secondary down |
|---|---|---|---|
| 1 | 0 | never: nothing to wait for | succeeds |
| 2 | 1 | both secondaries have failed | succeeds via the other one |
| 3 | 2 | any secondary has failed | fails immediately |

A secondary that is **slow but alive** is still waited for. Today the only limit is `HttpTransport`'s request timeout (60 s). Timeouts, retries and failure detection (heartbeats) are Iteration 3 work.

### (d) No rollback: a failed write "may have happened"

When a write fails, nothing is undone. The message stays in the master's log, and on every secondary that acked before the failure was detected; sends still in flight continue in the background and may succeed later. A `502` therefore means **"the write may or may not have happened"**, not "the write did not happen".

Why no rollback:
- **Rollback is itself a distributed operation:** "delete message N" must reach every node that has it, and can fail or arrive out of order like any other message. It needs its own protocol (for example two-phase commit), which is far beyond this iteration.
- **A lost-and-reused id would break ordering:** if the master removed message N, it would either leave a gap that secondaries wait for forever (Milestone 6), or reuse N for a different message, so nodes would disagree about what N is.
- **Real systems make the same choice:** with a failed write concern, MongoDB and similar stores report the error but keep the write on the nodes that have it.

Consequence for clients: retrying after a `502` can create a **duplicate** (the same text under a new id). Making retries safe needs client-supplied idempotency keys or deduplication on the master. That is out of scope here, but a likely follow-up question.

### Done in Milestone 5

**Where it lives.** `ReplicationCoordinator.replicate(message, requiredAcks)` dispatches to every secondary and completes its own `CompletableFuture` once `requiredAcks` acks have arrived, or once more than `n − requiredAcks` sends have failed. Acks and failures are counted in per-call `AtomicInteger`s. `MasterNode.appendMsg(text, w)` validates `1 ≤ w ≤ n + 1` before assigning an id and calls `replicate(message, w − 1)` outside the lock.

**What the master log shows** (a `w = 2` write, `secondary2` behind a 1 s link delay, from `WriteConcernTest`):

```
id=1 w=2 dispatching to [secondary1, secondary2], waiting for 1 ack(s)
id=1 ack 1/1 from secondary1 (+114ms)
id=1 has 1 required ack(s), responding after 135ms
id=1 background ack from secondary2 (+1137ms, 1020ms after the write was answered)
```

and a write that became impossible (`w = 3`, `secondary2` down):

```
id=1 w=3 dispatching to [secondary1, secondary2], waiting for 2 ack(s)
id=1 secondary2 failed (+34ms): ...ReplicationException: Node secondary2 failed to receive message id=1
id=1 write failed after 41ms: Message id=1: 2 ack(s) impossible, 1 of 2 secondaries failed
id=1 background ack from secondary1 (+1014ms, 973ms after the write was answered)
```

**Self-check answers** (Roadmap Iteration 2, questions 1 and 10):

1. *With `w = 1`, does the message still reach every secondary?* Yes. `replicate` calls `transport.send` for every secondary before it decides how long to wait, and never cancels those futures. With `requiredAcks = 0` it simply returns right after dispatching. Each send has a `whenComplete` callback, so a failure that happens after the response is still logged (`failed (+Xms, Yms after the write was answered)`); it can no longer change the client's answer.
10. *Valid `w` values and their latency:* `w` is an integer from 1 to `n + 1`. With the secondaries' replication delays sorted as d₁ ≤ d₂ ≤ … ≤ dₙ, a write with concern `w` takes about **d₍w−1₎**, the (w−1)-th fastest secondary: `w = 1` takes only the master's local append, and `w = n + 1` takes the slowest secondary (dₙ), which is Iteration 1's blocking behaviour. With the Docker setup (`secondary1` 0 s, `secondary2` 5 s): `w = 1` and `w = 2` answer almost immediately, `w = 3` takes about 5 s.

## 8. Total order on the secondaries (Milestone 6)

Since Milestone 4, messages can reach a secondary out of order (`TotalOrderTest`). A secondary therefore keeps out-of-order arrivals in a hold-back buffer and **lists only the unbroken prefix** `1, 2, …, k` of the master's log: never `#4` without `#3`, never a duplicate. A secondary may lag behind the master, but what it shows is always a prefix of what the master shows.

### Decision: a secondary acks on receipt, not when the message becomes visible

A secondary acknowledges a message as soon as it has **stored** it, whether the message is immediately visible or waiting in the buffer behind a gap. The ack means "I have it", not "I list it".

What this means for write concern:
- A write concern counts secondaries that **received** the message. `w = 3` returning means every secondary has stored it.
- It does **not** mean every secondary's `GET /messages` shows it yet. If an earlier message is still on its way to that secondary, the new one stays hidden until the gap fills. Reads can lag behind acks.
- This matches the spec's acceptance check, where `S2: [Msg1, (Msg2), (Msg3)]` marks messages that may not be listed yet.

Why not ack when visible:
- **Head-of-line blocking:** one missing message would hold back the acks of every later message on that secondary, so a single slow delivery would slow down unrelated writes.
- **Deadlock risk:** the receive call would have to block until the gap fills. A transport that delivers a later message first and then the earlier one *on the same thread* (as `reorderMessages` might, Milestone 7) would never deliver the earlier one, because its thread is stuck waiting for it.
- **No natural end to the wait:** if a message never arrives, the blocked receive never returns without extra timeout logic.
- **Simpler and honest:** "stored" is exactly what the secondary can promise at that moment.

Duplicates are acked too (HTTP `200`), even though they change nothing. From Iteration 3, a master that retries after a lost ack needs that `200` to stop retrying; an error response would make it retry forever.

### Structure: visible, pending, `nextExpected`

`SecondaryNode` keeps three pieces of state:

| State | Type | Meaning |
|---|---|---|
| visible | `MessageStore` (a list) | the unbroken prefix `1 … nextExpected − 1`; what `GET /messages` returns |
| pending | `TreeMap<Long, Message>` | stored, but hidden behind a gap; sorted by id |
| `nextExpected` | `long`, starts at 1 | the id the visible prefix is waiting for |

A receive runs three steps:
1. **Duplicate check.** `id < nextExpected` (already visible) or `pending` already has the id: return `DUPLICATE`, keep the first copy.
2. **Buffer.** Put the message into `pending`.
3. **Drain.** While `pending` holds `nextExpected`, move it to visible and increment `nextExpected`. If anything moved, the outcome is `APPLIED`, otherwise `BUFFERED`.

One arrival can release many messages: in `2, 3, 1`, the first two are `BUFFERED` and `1` makes `1, 2, 3` visible at once.

The secondary log shows each outcome (from `SecondaryNodeTest`; duplicates only appear once something resends, from Milestone 7's harness or Iteration 3's retries):

```
secondary1 buffered id=2, waiting for id=1 (pending [2])
secondary1 buffered id=3, waiting for id=1 (pending [2, 3])
secondary1 applied id=1 (visible up to 3)
secondary1 ignored duplicate id=2
```

### Why one lock covers all three

The steps are a **compound action**, the same problem as on the master in section 4. Each step reads what the previous one wrote: the duplicate check reads `nextExpected` and `pending`, and the drain changes both. Thread-safe pieces (a synchronized list, a `ConcurrentSkipListMap`, an `AtomicLong`) make each single call safe, but not the sequence. Two interleavings that break it without the lock:
- Two copies of id 5 both pass the duplicate check before either is stored, and id 5 becomes visible twice.
- Thread A drains up to 4 and is about to move 5; thread B stores 5 and drains it too. 5 is appended twice, or `nextExpected` skips an id.

So one private lock guards visible, pending and `nextExpected` together. The critical section is short (a map lookup and a few appends). The simulated replication delay and the log line run **outside** it, so a slow ack never blocks other arrivals or readers. `listMsgs()` takes no lock: visible only grows, under the lock, and `MessageStore.snapshot()` copies it atomically, so a reader always gets a prefix.

**How the tests prove it:**
- `SecondaryNodeTest` drives the node directly: gaps, filling a gap, duplicates of visible and pending messages, and 200 shuffled ids from 20 threads.
- `TotalOrderTest` runs the cluster: concurrent writes with jitter end with the same order on every node, and `secondaryNeverShowsAGapWhileWritesArrive` samples the secondaries *while* messages arrive, so a node that shows gaps temporarily fails too.
- Mutations (drain only the arrival, skip the duplicate check, no lock, list pending messages too) were each caught; the "no lock" one only by the concurrency test, as a race.

### Known limitation: a master restart is not detected

`nextExpected` and the master's id counter live in memory. If the **master restarts while the secondaries keep running**, the master starts again at id 1, and every secondary already has `nextExpected > 1`. Each new message therefore hits the duplicate check: it is **silently dropped, yet acked with `200`**. The master reports success, and the new messages never appear on any secondary.

Restarting the whole stack (`docker compose down && up`) is fine, because all nodes start empty.

## 9. Deterministic reordering in the harness (Milestone 7)

`MockedTransport.reorderMessages(from, to, count)` makes one link hold its next `count` messages and then deliver them in a different order. It exists so a test can force out-of-order arrival *on purpose* and show the hold-back buffer from section 8 doing its job, without depending on random jitter.

Example: `reorderMessages(MASTER_ID, "secondary1", 2)`, then `appendMsg("m1")` and `appendMsg("m2")`. `secondary1` receives m2 first, buffers it, then receives m1 and shows `m1, m2`.

### Decisions

| Question | Decision | Why |
|---|---|---|
| API shape | `reorderMessages(String from, String to, int count)` | Logical node ids, like `setDelay`. The spec passes node objects, but the transport only knows names (section 5). |
| Which order | **Reversed**: the batch `m1, m2, m3` is delivered as `m3, m2, m1` | Deterministic and easy to assert on; no seed involved. A seeded shuffle adds nothing for the spec's `count = 2`. |
| One-shot or permanent | **One-shot** | After `count` messages are released, the link goes back to normal delivery. This matches the spec's example, and later messages in the same test behave predictably. |
| `count < 2` | `IllegalArgumentException` | Holding a single message reorders nothing; it would only add a hidden wait. |
| A second call while a batch on the same link is still filling | `IllegalStateException` | Two overlapping batches on one link have no clear meaning. Batches on *different* links are independent. |
| Unknown node | Same as `send`: the message's future fails with `ReplicationException` at send time | One rule for unknown targets across the transport. |
| Fewer than `count` messages ever arrive | **No flush timer.** The test must send at least `count` messages to that link. | A timer would bring timing back into a method whose point is determinism. A test that forgets a message hangs visibly (and hits its `@Timeout`) instead of passing by accident. |
| Held messages at `close()` | Their futures fail with `ReplicationException("Transport is closed")` | No caller is left waiting forever after teardown; this matches how `send` behaves after `close()`. |
| How the batch is released | **One task** delivers the whole batch in reverse order, one message after another, completing each message's future right after its own delivery | Separate async deliveries would race each other, and "reversed" would no longer be guaranteed. Completing each future individually keeps acks per message, as on a normal link. |
| Link delay on release | One delay is picked for the link (as in `send`), then the batch is delivered | `setDelay` stays meaningful on a reordered link, and the delay never splits the batch. |
| A node fails during the release | Only that message's future fails; the rest of the batch is still delivered | Same as the transport contract: one failed delivery doesn't affect others. |
| What `deliveries()` records | The actual delivery order, so a reordered batch appears reversed | Tests assert the reorder really happened; without that, a passing ordering test proves nothing. |
| Thread safety | Holding a message and checking "is the batch full?" happen under one lock; the release runs outside it | `send` is called concurrently by the coordinator. Adding and checking is a compound action (sections 4 and 8); delivering under the lock would block every other send. |

### Consequence for tests: which write concern can be issued from one thread

While a batch is filling, a held message is not acked by that secondary. A test that issues its appends **one after another on one thread** only works if the first `appendMsg` can return without the held secondary's ack:
- `w = 1` (the default, section 1) waits for no secondary, so the spec's example works single-threaded.
- `w = 2` with two secondaries can be satisfied by the secondary whose link is *not* reordered.
- `w = 3` needs the held secondary's ack for m1, but m2 is only sent after `appendMsg("m1")` returns: a **deadlock**. Such a test must issue its appends from separate threads.

Ack on receipt (section 8) is what keeps the release itself safe: the release thread delivers m2, which is buffered and acked at once, then delivers m1. With ack on visible, m2's receive would block waiting for m1, which can only come next *on that same thread*.

### Done in Milestone 7

**Where it lives.** `MockedTransport.reorderMessages` registers a `Batch` for the link in a map guarded by one private lock. `send` on that link adds the message and its not-yet-completed future to the batch. The send that fills it removes the batch (one-shot) and submits **one** release task, outside the lock, which delivers the held messages reversed through the normal `deliver(...)` path and completes each future after its own delivery. `close()` fails the futures of batches that are still filling.

**The spec's example** (`ReorderTest`, single-threaded, default `w = 1`). Both writes are answered before secondary1 has anything. Then the batch is released, secondary1 buffers m2 and applies both when m1 arrives:

```
master -> secondary1: holding the next 2 messages to deliver them reversed
id=1 w=1 dispatching to [secondary1, secondary2], waiting for 0 ack(s)
master -> secondary1: holding id=1 (1/2 for reorder)
id=1 has 0 required ack(s), responding after 0ms
id=2 w=1 dispatching to [secondary1, secondary2], waiting for 0 ack(s)
master -> secondary1: holding id=2 (2/2 for reorder)
id=2 has 0 required ack(s), responding after 0ms
master -> secondary1: releasing reordered batch [2, 1]
master -> secondary1: delivering message id=2 (link delay 0ms)
secondary1 buffered id=2, waiting for id=1 (pending [2])
master -> secondary1: delivering message id=1 (link delay 0ms)
secondary1 applied id=1 (visible up to 2)
```

(secondary2's lines are left out; its link isn't reordered.)

**The trap, traced** (`writeThatNeedsTheHeldSecondaryWaitsForTheBatch`). `appendMsg("m1", 3)` runs on a background thread and needs both secondaries. secondary2 acks at once, secondary1 holds m1:

```
id=1 w=3 dispatching to [secondary1, secondary2], waiting for 2 ack(s)
master -> secondary1: holding id=1 (1/2 for reorder)
id=1 ack 1/2 from secondary2 (+23ms)
                                                   <- the write is stuck here: the test checks it after 300 ms
id=2 w=1 dispatching to [secondary1, secondary2], waiting for 0 ack(s)    <- the test thread sends m2
master -> secondary1: holding id=2 (2/2 for reorder)
master -> secondary1: releasing reordered batch [2, 1]
secondary1 buffered id=2, waiting for id=1 (pending [2])
id=2 background ack from secondary1 (+11ms, 11ms after the write was answered)
secondary1 applied id=1 (visible up to 2)
id=1 ack 2/2 from secondary1 (+271ms)
id=1 has 2 required ack(s), responding after 272ms
```

Had the test thread called `appendMsg("m1", 3)` itself, it would wait at the marked line forever: the only thing that releases m1 is m2, and m2 can't be sent until that call returns. `w = 1` waits for nobody, and `w = 2` is answered by secondary2, so both return. Only `w = 3` needs the held secondary.

The trace also shows why **ack on receipt** matters for the release: m2 is buffered *and acked* before m1 is delivered on the same thread. With ack on visible, m2's receive would block on that thread waiting for m1, which can only come after it.

**How the tests prove it:**
- `MockedTransportTest` (14 reorder tests): holding, reverse order for 2 and 3, one-shot, independent links, link delay, a failing delivery inside a batch, `close()`, the rejections, and concurrent senders filling one batch.
- `ReorderTest` (3 tests): the spec's example on a full cluster, `w = 2` answered by the unheld secondary, and `w = 3` waiting for the batch.

**Mutations** (each applied, run, reverted):

| Mutation | Caught by |
|---|---|
| Release in arrival order instead of reversed | 7 `MockedTransportTest` ordering tests, every run |
| No lock around hold / "batch full?" | `concurrentSendsFillTheBatchExactlyOnce`, 3 of 3 runs (a race, so not guaranteed) |
| Release as separate async deliveries, one per message | Every run, but a different set of tests each time: the order becomes luck, which is exactly why the release is one task |
| Secondary ordering off (Milestone 6 reverted to arrival-order append) | All 3 `ReorderTest` tests: `secondary1 ... lists [m2, m1]` |

## 10. The acceptance scenario in the harness (Milestone 8)

The spec's acceptance scenario as one automated test: M + S1 (no delay) + S2 (delay 5–10 s). Msg1 `w=1`, Msg2 `w=2`, Msg3 `w=3` waits for S2, Msg4 `w=1` must not be blocked by Msg3, S2 shows `[Msg1, (Msg2), (Msg3)]` and never Msg4 without Msg3, and in the end every node is equal.

### Two kinds of delay: link and node

The system has two ways to make a secondary slow. They are not the same thing:

| | Link delay | Node delay (`replicationDelayMs`) |
|---|---|---|
| Configured by | `MockedTransport.setDelay(from, to, …)` | `SecondaryNode` constructor; `REPLICATION_DELAY_MS` in Docker |
| Exists in | the harness only | both; it is the **only** delay in Docker, where `HttpTransport` sends at once |
| Runs | **before** delivery: the message waits in the transport | **after** storing until Milestone 9, **before** storing since (section 11); in both cases before `receiveMessage` returns |
| What the secondary lists during the delay | nothing: it doesn't have the message yet | the message (or it is pending behind a gap): it is already stored |
| What it models | a slow network | a slow node: it has the message but is slow to confirm |

Timeline of Msg3 (`w = 3`) with a 1 s delay on S2:
- **Link delay:** S1 acks at once; Msg3 waits in the transport for 1 s, during which S2 doesn't list it; then S2 stores and acks, and `appendMsg` returns. This matches the spec's `(Msg3)`: "may not be there yet".
- **Node delay after storing:** S2 stores Msg3 at once and lists it; it sleeps 1 s before acking; then `appendMsg` returns. The write still waits, but S2 shows Msg3 the whole time, so the situation in the spec never happens.

Both delays add up (ack time = link + node), and a node delay also accumulates inside a reorder batch, because the release delivers the batch sequentially on one thread (section 9).

**Neither is Iteration 1 leftovers.** The link delay simulates S2's slowness in the harness. The node delay simulates it in Docker. Milestone 9 moves the node's sleep **before** storing and makes it a per-message random range, so that afterwards both delays mean the same thing: S2 doesn't have the message until its delay is over.

### Decisions

| Question | Decision | Why |
|---|---|---|
| Where S2's delay comes from | A **link** delay on `master → secondary2`; every node's own delay stays 0 (as `Cluster` builds them) | Only a delay before delivery makes S2 really lack Msg3 while the write waits (above). One delay keeps the timing easy to reason about. |
| Fixed delay or jitter | Jitter, **1000–1500 ms** | The spec's "5–10 s" varies per message. With jitter Msg4 can overtake Msg3 on S2's link, so the prefix check meets real reordering. Scaled down so 10 repetitions stay around 20 s. |
| What "returns quickly" means | Under **500 ms**, half of S2's minimum delay; one constant | Far enough from 1000 ms that a busy machine doesn't fail it, close enough that "waited for S2" can't pass by accident. |
| What "still waiting" means | Msg3's write is not done at a moment when S1 provably lists Msg3 (`awaitUntil`) and S2's delay hasn't passed | "Not done after X ms" alone could just mean slow. Anchored on S1, it means "waiting for S2". |
| Ids of Msg3 and Msg4 | Before Msg4, `awaitUntil` the master holds 3 messages | Msg3 is appended on another thread; without this Msg4 could take id 3, and the rest of the test would check a different scenario. |
| One test or several | **One scenario method**, steps marked in comments, plus helpers | Each step depends on the state the previous one left; splitting would rebuild that state in every test. |
| "Never Msg4 without Msg3" | An invariant sampled during the **whole** scenario (a background watcher, shared with `TotalOrderTest`), plus the single prefix check at step 5 | One sample at one instant proves little; a node that shows a gap briefly must fail too (section 8). |
| Seed | Random per repetition, printed in every failure message; one fixed-seed variant | A failure must be replayable, as in `TotalOrderTest`. |
| Making "Msg4 overtakes Msg3" certain | An extra variant with `reorderMessages(master, secondary2, 2)` just before Msg3 | Jitter makes the overtake happen only about half the time. Msg3's write is on a background thread and Msg4 is sent from the test thread, so the batch fills without the deadlock from section 9. |
| Stability | `@RepeatedTest(10)`, class-level `@Timeout` with `SEPARATE_THREAD` | The milestone's "Done when"; the timeout keeps a regression from hanging the build. |

### Consequences for the assertions

- **S1 after Msg4 needs `awaitUntil`.** Msg4 is `w = 1`, so `appendMsg` returns before S1 has it. Only the master can be asserted directly.
- **S2 after Msg3 returns needs `awaitUntil` too.** With ack on receipt (section 8), Msg3's `w = 3` OK means S2 *stored* Msg3, not that it lists it: if jitter delays Msg2 on S2's link, Msg3 is stored but hidden behind the gap. Reads can lag behind acks.
- **Time only the `appendMsg` call**, never an `awaitUntil` around it.
- **Assert on texts** (`Msg1`…`Msg4`), not only ids, so a wrong id assignment shows up.

### Done in Milestone 8

**Where it lives.** `AcceptanceTest` (harness) runs one scenario method, `runScenario(msg4OvertakesMsg3)`, in three variants: `@RepeatedTest(10)` with a random seed, one with the fixed seed 42, and `@RepeatedTest(5)` where `reorderMessages(master, secondary2, 2)` makes Msg4 overtake Msg3 for certain. Shared helpers: `PrefixInvariant` (a background watcher, also used by `TotalOrderTest`), `Timed` (times exactly one call) and `Messages` (`ids`, `texts`, `prefix`).

**Spec step → assertion:**

| Spec | Assertion |
|---|---|
| Msg1 `w=1` returns quickly | `Timed` `appendMsg("Msg1", 1)` < 500 ms |
| Msg2 `w=2` returns after S1 | `appendMsg("Msg2", 2)` < 500 ms (S1 has no delay) |
| Msg3 `w=3` waits for S2 | on a background thread; once the master holds 3 messages and S1 lists Msg3 (and less than S2's minimum delay has passed), the write is **not done** |
| Msg4 `w=1` is not blocked by Msg3 | `appendMsg("Msg4", 1)` < 500 ms, and Msg3 is **still not done** afterwards |
| S2 shows `[Msg1, (Msg2), (Msg3)]` | S2's texts equal the first k of `[Msg1…Msg4]` and don't contain Msg4 |
| M and S1 show `[Msg1…Msg4]` | master asserted directly (texts and ids `[1..4]`); S1 with `awaitUntil` (Msg4 was `w=1`) |
| Eventual consistency | Msg3 returns after ≥ 1000 ms; `awaitUntil` S2 equals the master |
| Never Msg4 without Msg3 | `PrefixInvariant` on S1 and S2 for the whole scenario; `assertNoViolation()` at the end |

**A run, seed 42.** The fixed-seed run happens to show both "consequences for the assertions" above at once: jitter alone lets Msg4 overtake Msg3 on S2's link, and Msg3's `w = 3` OK arrives while S2 still *hides* Msg3 behind the missing Msg2 (ack on receipt):

```
=== step 3: Msg3, w=3, on another thread
id=3 w=3 dispatching to [secondary1, secondary2], waiting for 2 ack(s)
id=3 ack 1/2 from secondary1 (+3ms)
=== step 4: Msg4, w=1, while Msg3 is in flight
id=4 w=1 dispatching to [secondary1, secondary2], waiting for 0 ack(s)
id=4 has 0 required ack(s), responding after 0ms
...
master -> secondary2: delivering message id=1 (link delay 1235ms)
secondary2 applied id=1 (visible up to 1)
master -> secondary2: delivering message id=4 (link delay 1253ms)
secondary2 buffered id=4, waiting for id=2 (pending [4])
master -> secondary2: delivering message id=3 (link delay 1410ms)
secondary2 buffered id=3, waiting for id=2 (pending [3, 4])
id=3 ack 2/2 from secondary2 (+1414ms)
id=3 has 2 required ack(s), responding after 1414ms      <- w=3 answered, S2 still lists only [Msg1]
master -> secondary2: delivering message id=2 (link delay 1430ms)
secondary2 applied id=2 (visible up to 4)
=== done: Msg1 12ms, Msg2 2ms, Msg3 1418ms, Msg4 1ms; seed=42
```

**The overtaking variant**, where the order is forced instead of left to jitter:

```
=== step 3: Msg3, w=3, on another thread
master -> secondary2: holding id=3 (1/2 for reorder)
=== step 4: Msg4, w=1, while Msg3 is in flight
master -> secondary2: holding id=4 (2/2 for reorder)
...
master -> secondary2: releasing reordered batch [4, 3]
secondary2 buffered id=4, waiting for id=3 (pending [4])
secondary2 applied id=3 (visible up to 4)
id=3 has 2 required ack(s), responding after 1499ms
```

Its delivery check is "Msg4 before Msg3 in S2's deliveries", not "the last two are `[4, 3]`": Msg1 and Msg2 have their own jitter and can arrive after the batch (seen: `[2, 4, 3, 1]`).

**Timings** (16 scenario runs per pass): Msg1 0–23 ms, Msg2 1–7 ms, Msg4 0–6 ms, Msg3 1038–1500 ms (S2's jitter).

**JVM warm-up.** Without a warm-up, Msg1 of the *first* repetition took 308 and 416 ms, close to the 500 ms limit: the first write in a fresh JVM pays for class loading, the first virtual threads and logging setup. A `@BeforeAll` write on a throwaway cluster brought it to 13–23 ms. Timing asserts should measure the system, not JVM startup.

**Stability.** The full harness suite ran 3 times in a row with `-Dsurefire.rerunFailingTestsCount=0`: 92 tests, 0 failures each time, about 42 s per run, of which `AcceptanceTest` takes about 23 s (16 scenarios of roughly 1.2–1.5 s each).

**Mutations** (each applied, run against all 16 scenario runs, reverted):

| Mutation | Failed | Where |
|---|---|---|
| Milestone 4 reverted: `replicate` inside the append lock | 16/16 | step 4, "Msg4 must not be blocked by Msg3" (took ≈ S2's delay); the overtaking variant **deadlocks** and hits the 20 s timeout |
| The coordinator waits for all secondaries (ignores `w`) | 16/16 | step 1, "Msg1 (w=1) should return within 500ms" |
| The coordinator waits for none | 16/16 | step 3, "Msg3 (w=3) must still wait for S2" |
| Milestone 6 off: secondary appends in arrival order | 16/16 | step 7 convergence, reported with its cause: "PREFIX INVARIANT BROKEN EARLIER: secondary2 showed [4]" |
| `listMsgs()` also shows pending messages | 15/16 | the prefix watcher, e.g. "secondary2 showed [1, 2, 4]" |

Three findings from the mutations:
- **The old lock deadlocks with the reorder.** Msg3 (`w=3`) holds the append lock while waiting for S2; S2's link holds Msg3 until Msg4 arrives; Msg4 can't be appended without the lock. This is the trap from section 9 rebuilt by a lock, one more argument for Milestone 4's narrow critical section, and why the class has a `SEPARATE_THREAD` timeout.
- **A failure should name its cause.** Under the Milestone 6 mutation the scenario first failed with "S2 should end equal to the master", while the cause was a gap the watcher had seen seconds earlier. `PrefixInvariant.violation()` returns the first violation without stopping the watcher, and every failure message of `AcceptanceTest` now ends with it.
- **Sampling has a window.** In the overtaking variant the gap lasts only as long as one delivery on the release thread (microseconds: Msg3 follows Msg4 on the same thread), so the watcher, sampling every 50 µs, missed it once in five runs. In the random variant gaps last hundreds of milliseconds and it was caught 10/10. The class as a whole always catches it; a single short-gap run is not a proof.

## 11. The HTTP layer and the secondary delay (Milestone 9)

Milestone 9 makes the real services behave like the harness: the master's `POST /messages` honours `w` (ending 7(b)), a delayed secondary really lacks a message during its delay, and the delay varies per message, so the Docker run exercises the hold-back buffer from section 8 too.

### Decisions

| Question | Decision | Why |
|---|---|---|
| Where `w` is parsed | A pure function `HttpSupport.parseWriteConcern(JsonObject body, int max)`, unit-tested on its own. `MasterNode.appendMsg` keeps its own range check. | Section 1's rules (absent → 1, `null` rejected, `2.5` rejected instead of truncated, range `1..n+1`) are easy to test without a server. Two checks, as section 1 asks: HTTP answers 400, the node protects the harness. |
| HTTP error mapping | invalid body or `w` → `400`; `IllegalArgumentException` from `appendMsg` → `400`; `ReplicationException` → `502`; anything else → `500` | Section 2's table, plus a safety net: if the HTTP check and the node's check ever disagree, the client still gets 400, not 500. A rejected request stores nothing (the node validates before assigning an id). |
| Testing the master over HTTP | `MasterApplication.start(port)` returns the `HttpServer`, as `SecondaryApplication` does; `main` only wires. Tests use a `MasterNode` over a lambda `Transport` (fast, slow, failing). | The HTTP mapping gets tested without running secondaries, the same seam the harness uses. |
| Where the secondary's delay runs | **Before** storing (still outside the lock) | The same meaning as the harness's link delay (section 10): the secondary doesn't have the message until its delay is over, so `GET` during the delay doesn't show it and the master's wait is real. This reverses Iteration 1's "GET mid-delay includes the message", which only existed to make the delay visible. |
| Delay configuration | `REPLICATION_DELAY_MIN_MS` / `REPLICATION_DELAY_MAX_MS`, a uniform random delay per message. The old `REPLICATION_DELAY_MS` still works and sets both. `min > max` or a negative value fails at startup. | The spec's "5–10 s" is per message. Random per-message delays let messages reach a secondary out of order in Docker, not only in the harness. Keeping the old variable keeps old compose files working. |
| Randomness inside the node | The node takes a delay source (a `LongSupplier`); constructors `(id, fixedMs)` and `(id, minMs, maxMs)` build one | Tests can inject a fixed or scripted sequence. `Cluster`'s `new SecondaryNode(id, 0)` stays as it is. |
| Delay vs the master's client timeout | The maximum delay must stay below `SecondaryClient`'s request timeout (60 s) | Otherwise a slow but healthy secondary turns into a failed ack and, for a `w` that needs it, a `502`. |
| Concurrency on the secondary | `/replicate` keeps running on the cached thread pool (`server.setExecutor(Executors.newCachedThreadPool())`) | Each request sleeps on its own thread. With a single-threaded executor, Msg4 would queue behind Msg3's 5–10 s sleep: acks would be serialized, and the secondary could never receive out of order, so Docker would never exercise section 8. |
| The two adapter bugs left from Milestone 2 | Fixed in this milestone: a non-object JSON body on `/replicate` gets `400` (not `503`); a delay interrupted before storing gets an error response (`503`) instead of none | With the sleep before storing, an interrupted delay means the message was **never stored**. The master must see a failure, not a hanging request that only its 60 s timeout ends. |

### Consequences to expect in Docker

- **Writes:** `w = 1` and `w = 2` answer immediately (secondary1 has no delay), and `w = 3` answers after secondary2's delay for *that* message, 5–10 s.
- **Reads can lag behind acks** (section 8). Example:
  - Msg1 draws a 9 s delay on secondary2, and Msg3 draws 5 s.
  - secondary2 stores Msg3 first and buffers it (`buffered id=3, waiting for id=1`).
  - Msg3's `w = 3` is answered after about 5 s, yet `GET` on secondary2 still hides Msg3 until Msg1 arrives.
- **A `w = 3` with secondary2 stopped** returns `502` as soon as the send to secondary2 fails (7(c)), and nothing is rolled back (7(d)). How long that send takes to fail depends on the network; in Docker it was about 4 s (see "Done in Milestone 9").

### Done in Milestone 9

**Where it lives.**
- **Master:** `MasterApplication.handlePost` parses the body, reads `w` with `HttpSupport.parseWriteConcern` (strict: an integer literal in `1..n+1`), calls `appendMsg(text, w)` and maps errors to 400 / 502 / 500. `start(port)` serves it, and `MasterApplicationTest` tests it over HTTP with fake secondaries.
- **Secondary:** `SecondaryNode.receiveMessage` sleeps, *then* stores, then returns (the ack). The delay is drawn per message from a `DelayRange` (`REPLICATION_DELAY_MIN_MS` / `MAX_MS`, or the old fixed `REPLICATION_DELAY_MS`). `SecondaryApplication` answers 400 for a non-object body and 503 when a receive fails, because then nothing was stored.

**The Docker run** (`docker compose up`, secondary1 0 s, secondary2 5–10 s per message, timed with `curl -w '%{http_code} %{time_total}'`):

| Request | Result | Time |
|---|---|---|
| `{"message":"x","w":4}` | `400` "Field w must be between 1 and 3, got: 4" | 0.13 s |
| `{"message":"x","w":2.5}` | `400` "Field w must be an integer literal between 1 and 3, got: 2.5" | 0.01 s |
| `{"message":"x","w":"2"}` | `400` "Field w must be a JSON number, got: \"2\"" | 0.01 s |
| `GET :8080/messages` after the three | `[]`: rejected requests store nothing | |
| `{"message":"m1"}` (no `w`) | `201`, id 1 | 0.11 s |
| `{"message":"m2","w":2}` | `201`, id 2 (secondary1 acks) | 0.24 s |
| `{"message":"m3","w":3}` | `201`, id 3, after secondary2's delay | **7.42 s** |
| `{"message":"m4","w":3}` in the background, then at once `{"message":"m5","w":1}` | m5: `201` while m4 was still waiting; m4: `201` | m5 **0.01 s**, m4 6.75 s |
| 5 concurrent `w=1` writes (m6–m10) | all `201` | 0.008–0.03 s each |
| `{"message":"m11","w":3}` with secondary2 stopped | `502` "Message id=11: 2 ack(s) impossible, 1 of 2 secondaries failed" | 4.02 s |
| `{"message":"m12","w":2}` with secondary2 stopped | `201`: secondary1 is enough | 0.02 s |
| `GET :8080/messages` | m1…m12, **m11 included**: a 502 is not rolled back (7(d)) | |

**Lists right after m5 was answered (m4 still waiting):**
```
master:     m1 m2 m3 m4 m5
secondary1: m1 m2 m3 m4 m5
secondary2: m1 m2 m3          <- a prefix: m4 and m5 are still in their delays
```
2 s after the burst, secondary2 listed `m1…m5` while the others had `m1…m10`. 12 s after it, all three listed `m1…m10`.

**secondary2's log: out-of-order arrival in the real system.** Per-message delays let later messages finish their delay first, and the hold-back buffer (section 8) restores the order:
```
secondary2 buffered id=2, waiting for id=1 (pending [2])
secondary2 applied id=1 (visible up to 2)
secondary2 applied id=3 (visible up to 3)
secondary2 buffered id=5, waiting for id=4 (pending [5])
secondary2 applied id=4 (visible up to 5)
secondary2 applied id=6 (visible up to 6)
secondary2 buffered id=10, waiting for id=7 (pending [10])
secondary2 applied id=7 (visible up to 7)
secondary2 buffered id=9, waiting for id=8 (pending [9, 10])
secondary2 applied id=8 (visible up to 10)
```
Four of ten messages arrived before a predecessor. One arrival released several messages twice (`id=1` released 1–2, `id=8` released 8–10). No `GET` ever showed a gap.

**Two findings:**
- **"Detected early" depends on how the send fails.** With secondary2 stopped, Docker removes its name from the network's DNS, and the master's HTTP client fails with `ConnectException` ← `UnresolvedAddressException` only after the lookup times out, about 4 s. The coordinator still fails the write the moment that one send fails (7(c)) and doesn't wait for the other acks, but the send itself took 4 s to fail. A refused connection (the host is there, the port is closed) fails in milliseconds. Neither is a timeout of ours; the 60 s request timeout in `SecondaryClient` never came into play.
- **A stopped secondary doesn't catch up when it's started again.** A restarted secondary2 starts empty with `nextExpected = 1`, but nothing resends the messages it missed. Every new message would wait in its buffer forever, and its `GET` would stay `[]`. It is the same family as the master-restart limitation in section 8, and catching up (retries or a sync on start) is Iteration 3 territory. The run therefore ended with `docker compose down`.

## 12. Logging (Milestone 10)

The goal: the three containers' logs alone explain the semi-synchronous timeline, without a debugger or extra requests.

### What each node logs (INFO)

| Node | Line | Meaning |
|---|---|---|
| master | `POST /messages received, w=3` | a valid request; invalid ones log `POST /messages -> 400 after 2ms: <reason>` |
| master | `Appended message id=3 to master log (w=3), replicating to secondaries` | the id (sequence) is assigned |
| master | `id=3 w=3 dispatching to [secondary1, secondary2], waiting for 2 ack(s)` | the coordinator starts, with how many acks it needs |
| master | `id=3 dispatching to secondary2 (http://…/replicate)` | one HTTP send per secondary |
| master | `id=3 ack 1/2 from secondary1 (+22ms)` | a required ack, with the running count `k/(w−1)` |
| master | `id=3 has 2 required ack(s), responding after 5262ms` / `POST /messages id=3 w=3 -> 201 after 5263ms` | the client is answered |
| master | `id=1 background ack from secondary2 (+5559ms, 5559ms after the write was answered)` | an ack that arrived **after** the response |
| master | `id=11 secondary2 failed (+3996ms): … not delivered to secondary2: ConnectException <- UnresolvedAddressException` | a failed send with its root cause, once (WARN); then `POST /messages w=3 -> 502 after …ms: …` |
| secondary | `secondary2 received id=4, storing in 7462ms` | arrival, with the delay **actually drawn** for this message |
| secondary | `secondary2 buffered id=3, waiting for id=2 (pending [3])` | stored but hidden behind a gap |
| secondary | `secondary2 applied id=2..3` | became visible; a range when one arrival released buffered successors |
| secondary | `secondary2 ignored duplicate id=2` | already visible or pending |
| secondary | `secondary2 acked id=3 (BUFFERED)` | the HTTP 200, with what the receive did |
| secondary | `secondary2 POST /replicate -> 400: <reason>` | an invalid replication body (WARN: only the master calls this, so it means a bug) |

Changed in this milestone:
- **Secondary:** the arrival line with the drawn delay is new (before, nothing was logged until after the delay, and the delay only at DEBUG). `applied` shows the released range instead of "visible up to". The ack line names the node and the outcome. `GET` requests moved to DEBUG.
- **Master:** every POST ends with one line giving status and total time. A 502 is one WARN line instead of a stack trace. `SecondaryClient` no longer logs errors at all, because the coordinator logs each failure once; instead, its exception message carries the root-cause chain, so `UnresolvedAddressException` appears in the log line (in Milestone 9 it was buried in a stack trace). Its "received ack" line moved to DEBUG, since the coordinator logs every ack with timing.

Excerpts from earlier sections (`applied id=1 (visible up to 2)`) show the format before this milestone.

### The spec scenario, from the logs alone

Docker, secondary1 0 s, secondary2 5–10 s per message. Msg1 `w=1`, Msg2 `w=2`, Msg3 `w=3` in the background, Msg4 `w=1` 0.5 s later. curl measured 0.17 s, 0.16 s, **5.28 s** and **0.02 s**. All three containers' logs merged and sorted by timestamp (lines within the same millisecond may appear swapped):

```
42.652 MasterApplication:      POST /messages received, w=3
42.652 ReplicationCoordinator: id=3 w=3 dispatching to [secondary1, secondary2], waiting for 2 ack(s)
42.666 SecondaryNode:          secondary2 received id=3, storing in 5241ms
42.674 ReplicationCoordinator: id=3 ack 1/2 from secondary1 (+22ms)                <- Msg3 now waits for secondary2
43.213 MasterApplication:      POST /messages received, w=1
43.213 MasterNode:             Appended message id=4 to master log (w=1), replicating to secondaries
43.214 MasterApplication:      POST /messages id=4 w=1 -> 201 after 1ms             <- Msg4 answered while Msg3 waits
43.226 SecondaryNode:          secondary2 received id=4, storing in 7462ms
47.630 SecondaryNode:          secondary2 applied id=1
47.907 SecondaryNode:          secondary2 buffered id=3, waiting for id=2 (pending [3])   <- Msg3 overtook Msg2
47.910 SecondaryApplication:   secondary2 acked id=3 (BUFFERED)
47.913 ReplicationCoordinator: id=3 ack 2/2 from secondary2 (+5261ms)
47.914 MasterApplication:      POST /messages id=3 w=3 -> 201 after 5263ms          <- answered; secondary2 still lists only Msg1
48.521 SecondaryNode:          secondary2 applied id=2..3
48.524 ReplicationCoordinator: id=2 background ack from secondary2 (+6213ms, 6058ms after the write was answered)
50.688 SecondaryNode:          secondary2 applied id=4
50.694 ReplicationCoordinator: id=4 background ack from secondary2 (+7481ms, 7481ms after the write was answered)
```

Msg2 drew a 6136 ms delay on secondary2 and Msg3 only 5241 ms, so Msg3 was stored first and buffered. Msg3's `w = 3` was answered at 47.914 with secondary2 still listing only `[Msg1]`: the "reads can lag behind acks" consequence of ack on receipt (section 8), visible in a real run. 0.6 s later `applied id=2..3` closed the gap. At the end all three nodes listed `Msg1 Msg2 Msg3 Msg4`.

## 13. The manual acceptance run in Docker (Milestone 11)

The spec's acceptance scenario against the real services, as a script that can be rerun and that **checks its own result**: M + S1 (no delay) + S2 (5–10 s per message), Msg1 `w=1`, Msg2 `w=2`, Msg3 `w=3` waits, Msg4 `w=1` is answered meanwhile, S2 shows a prefix, then every node converges.

### Decisions

| Question | Decision | Why |
|---|---|---|
| Which shell | **Git Bash only**: `scripts/acceptance.sh`. No PowerShell version. | Git Bash ships a real `curl`, `date` with milliseconds and `&`/`wait`; PowerShell 5.1 would need `curl.exe` quoting workarounds and a second background mechanism. Run it from Git Bash on Windows (`bash scripts/acceptance.sh`). |
| Print or check | **Check.** Every expectation prints `PASS` or `FAIL` with the measured value; the script exits `1` if anything failed, `0` otherwise | A line like `PASS Msg4 answered in 0.02s while Msg3 was still waiting` is proof by itself; raw timings need someone to interpret them. The exit code makes the run usable as a gate. |
| Who starts Docker | Not the script. It **requires a fresh stack**: if the master's log is not empty, it stops and prints `docker compose down && docker compose up -d --build` | Ids must start at 1 for "Msg1…Msg4" to mean anything. A script that runs `down` itself could tear down a stack someone is looking at. |
| Readiness | Before step 1, poll `GET /messages` on ports 8080, 8081 and 8082 until all answer, for up to 30 s | Right after `up` the JVMs need a few seconds; without this the first POST fails on a cold start. |
| Timestamps | Every step line starts with `date +%T.%3N` (`HH:MM:SS.mmm`) | The output itself shows Msg4 completing between Msg3's start and end. |
| Msg3 in the background | `post Msg3 &`, its output into a temp file, its PID kept; `wait $pid` at the end | The spec's "Msg3 waits" while "Msg4 OK" needs two requests in flight. |
| Msg3 before Msg4 | After starting Msg3, **poll until the master holds 3 messages**, then send Msg4 | The same trap as section 10: without it Msg4 could take id 3, and the rest of the run would check a different scenario. |
| "Still waiting" | When Msg4's response has arrived, Msg3's request is still running (`kill -0 $pid` succeeds, its result file is empty) | Anchored on the actual process, not on a guessed time. |
| Thresholds | "quick": under **1 s**; Msg3: **at least 5 s** (S2's minimum delay) and `201` | Docker on Windows adds more jitter than the harness; 1 s is still 5× below S2's minimum delay, so "waited for S2" can't pass as quick. |
| S2 right after Msg4 | Must be a **strict prefix** of `Msg1…Msg4` and must not contain Msg4. Master is asserted directly; S1 is polled for up to 1 s (Msg4 was `w=1`) | The spec's `S2: [Msg1, (Msg2), (Msg3)]`. Polling S1 is the same "w=1 returns before S1 has it" consequence as in section 10. |
| Convergence | About 10 s after Msg3 returns (more than S2's maximum delay), all three lists must be equal to `Msg1 Msg2 Msg3 Msg4`; polled up to 15 s rather than one fixed sleep | Eventual consistency; polling keeps a slow run from failing for no reason. |
| JSON without `jq` | Message texts extracted with `grep -o '"text":"[^"]*"'` | Git Bash has no `jq` by default; the texts are all the checks need. |
| Line endings | `.gitattributes` gets `*.sh text eol=lf` | With `core.autocrlf=true`, a CRLF checkout breaks bash with `$'\r': command not found`. |
| Git Bash path rewriting | The script passes no arguments starting with `/`; URLs like `localhost:8080/messages` are safe. If one is ever needed, prefix the command with `MSYS_NO_PATHCONV=1` | MSYS rewrites `/foo` arguments to native programs into `C:/Program Files/Git/foo`, the gotcha from Iteration 1. |
| Evidence | At the end, `docker compose logs --no-log-prefix` is saved to `acceptance-<date>-<time>.log` in the repo root, git-ignored (`acceptance-*.log`) | Milestone 12 asks to keep the output; the logs show the same timeline from the nodes' side (section 12). |
| Proving it can fail | Two negative runs: rerun without a fresh stack (the precondition stops it), and run with `secondary2` stopped (Msg3 → 502, so "Msg3 waits" and convergence print `FAIL`, exit `1`) | A script that only ever prints `PASS` proves nothing. |

### Proving the script can fail

Three negative runs (11.4), each must end with a non-zero exit code and say why:

| Run | Output | Exit |
|---|---|---|
| Rerun on the stack a passing run just used | `The master's log is not empty: [Msg1 Msg2 Msg3 Msg4]. Ids must start at 1. Start fresh: docker compose down && docker compose up -d --build` | `2` |
| Fresh stack, `secondary2` stopped before the run | after 30 s: `Nodes are not reachable. Start the stack: …`; readiness requires all three nodes | `2` |
| Fresh stack, `secondary2` **killed right after readiness** (when `Step 1` is printed) | 8 checks `PASS`, then `FAIL Msg3 -> 502 in 42653ms (expected 201, at least 5000ms)` and `FAIL all three nodes list [Msg1 Msg2 Msg3 Msg4]` (secondary2 `[]`), `ACCEPTANCE FAILED: 2 of 10 checks failed` | `1` |

The third run is the meaningful one: the stack passed the preconditions, so the scenario's own checks had to catch the dead secondary. Note what still passed, correctly: Msg1/Msg2/Msg4 (they don't need secondary2), "Msg3 was still waiting" (it was, for 42 s), and secondary2 `[]` at step 5 (an empty list is a valid prefix). Only the two checks that need secondary2 failed.

**Three ways to fail in one run.** The master's log (saved by the script) shows a different cause for each message to secondary2, readable thanks to the root-cause chain added in section 12:

| Message | secondary2 at send time | Failed after | Cause |
|---|---|---|---|
| id=1 | still in its delay when killed | 700 ms | `IOException (HTTP/1.1 header parser received no bytes)`: the connection died mid-request |
| id=2 | being killed | 13 ms | `ConnectException <- ClosedChannelException` |
| id=3 | gone | **42.6 s** | `ConnectException <- UnresolvedAddressException`: the name lookup failed, slowly |

**"Doesn't hang" is only as good as the slowest failure.** In Milestone 9 a stopped secondary2 failed in about 4 s; here, after `kill`, the lookup took 42.6 s. Both are the network (Docker's DNS and the host's resolver), not our code, and both ended below `SecondaryClient`'s 60 s request timeout, so the client got its 502. But nothing in the master bounds the lookup itself. A connect timeout on the `HttpClient` (`HttpClient.newBuilder().connectTimeout(...)`) would cap it; together with retries and failure detection (heartbeats), that is Iteration 3 material and worth one line in Milestone 12's "stop S2" check.

### Done in Milestone 11

**The run.** A fresh `docker compose down && docker compose up -d --build`, then `bash scripts/acceptance.sh`: **10 of 10 checks passed, exit code 0.**

**Each line of the spec, and the script line that proves it:**

| Spec | Script output |
|---|---|
| Start M + S1 + S2, S2 with a delay | `Waiting for master, secondary1 and secondary2 to answer` → ready after 1.9 s; secondary2 runs with 5–10 s per message |
| send (Msg1, W=1) – Ok | `PASS Msg1 -> 201 in 180ms (expected 201 under 1000ms)` |
| send (Msg2, W=2) – Ok | `PASS Msg2 -> 201 in 44ms (expected 201 under 1000ms)` |
| send (Msg3, W=3) – Wait | `Step 3: send Msg3, w=3, in the background` … `PASS Msg3 -> 201 in 7695ms (expected 201, at least 5000ms)` |
| send (Msg4, W=1) – Ok, while Msg3 waits | `PASS Msg4 -> 201 in 20ms` and `PASS Msg3 was still waiting when Msg4 was answered` |
| check messages on S2 – `[Msg1, (Msg2), (Msg3)]` | `PASS secondary2 lists [] (expected a strict prefix of [Msg1 Msg2 Msg3], no Msg4)`; the lists printed right after already show `secondary2: [Msg1]` |
| M and S1 – all four | `PASS master lists [Msg1 Msg2 Msg3 Msg4]`, `PASS secondary1 lists [Msg1 Msg2 Msg3 Msg4]` |
| eventually S2 = M | `PASS all three nodes list [Msg1 Msg2 Msg3 Msg4]`, 1.2 s after Msg3 was answered |

**Transcript (abridged):**
```
16:22:26.339 Step 3: send Msg3, w=3, in the background (expected: waits for secondary2)
16:22:26.979 PASS Msg3 appended on the master as id 3
16:22:27.102 Step 4: send Msg4, w=1, while Msg3 is waiting (expected: OK quickly)
16:22:28.774 PASS Msg4 -> 201 in 20ms (expected 201 under 1000ms)
16:22:28.870 PASS Msg3 was still waiting when Msg4 was answered
16:22:29.622 PASS secondary2 lists [] (expected a strict prefix of [Msg1 Msg2 Msg3], no Msg4)
             master:     [Msg1 Msg2 Msg3 Msg4]
             secondary1: [Msg1 Msg2 Msg3 Msg4]
             secondary2: [Msg1]
16:22:34.395 Msg3 answered
16:22:35.315 PASS Msg3 -> 201 in 7695ms (expected 201, at least 5000ms)
16:22:36.621 PASS all three nodes list [Msg1 Msg2 Msg3 Msg4]
16:22:38.667 ACCEPTANCE PASSED: 10 checks
```
The step 5 snapshot was taken at once (`[]`); the lists printed under it came a moment later, by which time secondary2 had applied Msg1. S2 lagging and then catching up, in one screen.

**The same run from the nodes' side** (the log file the script saved; containers log in UTC, so 14:22 here is 16:22 above):
```
14:22:24.666 secondary2 received id=1, storing in 5360ms
14:22:25.385 secondary2 received id=2, storing in 5183ms
14:22:26.627 id=3 ack 1/2 from secondary1 (+11ms)
14:22:26.634 secondary2 received id=3, storing in 7628ms
14:22:27.263 POST /messages id=4 w=1 -> 201 after 3ms             <- Msg4 answered, Msg3 waiting
14:22:27.279 secondary2 received id=4, storing in 6649ms
14:22:30.029 secondary2 applied id=1
14:22:30.570 secondary2 applied id=2
14:22:33.930 secondary2 buffered id=4, waiting for id=3 (pending [4])   <- Msg4 overtook Msg3
14:22:34.264 secondary2 applied id=3..4
14:22:34.273 POST /messages id=3 w=3 -> 201 after 7659ms
```
Msg3 drew 7628 ms on secondary2 and Msg4, sent 0.6 s later, only 6649 ms, so Msg4 arrived first. secondary2 held it back until Msg3 came in and then released both: the spec's "never Msg4 without Msg3", in the real system and by chance alone.

The script also passed earlier the same day on the previous images (10/10: Msg1 134 ms, Msg2 34 ms, Msg4 7 ms, Msg3 7266 ms), and failed as designed in the three negative runs above.

## 14. Final verification (Milestone 12)

The roadmap's closing checklist, run once more against the **final code**, with the evidence kept for the submission.

### Decisions

| Question | Decision | Why |
|---|---|---|
| Fresh or reused evidence | **Everything is rerun** on the commit being verified. Earlier sections are linked for depth, not counted as proof | A result from Milestone 9 says nothing about code changed in Milestones 10–11 (logging, the delay moving before the store). |
| Which commit | The commit is written at the top of each result. If code changes during Milestone 12 (only a logging fix from 12.8 is allowed), the affected checks are rerun | Evidence that names its commit can be checked later. |
| Where the record lives | This section: one row per checklist item, with how it was checked, a short excerpt and the result | The design doc already holds every decision; the checklist belongs next to them. |
| Raw output | Full outputs (Maven logs, curl transcripts, `docker compose logs`) go to `verification-*.log` in the repo root, **git-ignored** like `acceptance-*.log`. Only excerpts are committed | Full logs are thousands of lines and differ on every run; the excerpt is what someone reviewing actually reads. |
| What "pass" means | Each check states what is expected **before** it runs (numbers or exact output), and a result that differs is a fail, even when it "looks fine" | The same rule as the acceptance script (section 13): proof is a match against an expectation, not an impression. |
| Flaky results | A single unexplained failure, in any repeat, stops the milestone until it is explained. Rerunning until it passes doesn't count | "Repeatable" is part of item 8. |
| Order | Build and harness first (12.2, 12.3, no Docker); then one Docker session: fresh stack → acceptance script → latencies and invalid `w` → stress → stop S2 last, because it breaks S2 | The acceptance script needs an empty master, and the stop-S2 check leaves the stack unusable. |

### Checklist

| # | Item | How | Result |
|---|---|---|---|
| 1 | `w=1`, `w=2`, `w=3` latencies match "master only", "fastest secondary", "slowest secondary" | 12.5: 3 timed curl samples of each on the Docker stack | **PASS**: `w=1` 8–19 ms, `w=2` 24–32 ms, `w=3` = S2's draw + 14–25 ms |
| 2 | Msg4 (`w=1`) completes while Msg3 (`w=3`) is still blocked | 12.4: `scripts/acceptance.sh` on a fresh stack | **PASS**: Msg4 201 in 11 ms while Msg3 waited 7.2 s |
| 3 | S2 temporarily shows a strict prefix, never gaps or out of order, then converges | 12.4 | Docker run: **PASS** (S2 `[]` → all four, 3 messages held back behind id 1); the load variant was skipped with 12.6 |
| 4 | The `reorderMessages` test passes, and fails without the ordering logic | 12.3: harness run plus one mutation of `SecondaryNode` | **PASS**: green on the real code; the mutation fails 47 tests in 6 classes, including all 3 `ReorderTest` tests |
| 5 | Invalid `w` gives 400 | 12.5: curl with each invalid value; the master's list length unchanged afterwards | **PASS**: 12 invalid values → 400, master count unchanged; missing `w` → 201 (default `w=1`) |
| 6 | 50 parallel `w=1` posts: all three nodes eventually list identical sequences | — | **Skipped**: out of scope by decision; see "12.6: skipped" below |
| 7 | Stop S2: `w=2` works, `w=3` fails with 502 and doesn't hang; what Iteration 3 changes | 12.7 | **PASS**, with limits: stopped S2 → `w=2` 201 in 28 ms, `w=3` 502 in 3.5 s; paused S2 → `w=3` 502 only at the 60 s request timeout; a restarted S2 acks but never shows anything |
| 8 | `mvn test` green and repeatable; logs tell the full story | 12.2: three clean builds; 12.8: log review | builds: **PASS** (3 of 3 green, 208 tests each); logs: **PASS** after two small logging fixes (12.8) |

### 12.2: build and tests

**Setup.** Commit `77c3625`, OpenJDK 25.0.4.1, Maven 3.9.16. `mvn clean verify` three times in a row from Git Bash; raw logs in `verification-mvn-run-{1,2,3}.log`.

**Expected:** every run green, with the same test count as before Milestone 11 (39 / 52 / 25 / 92), and no test that fails in one run and passes in another.

| Run | common | master | secondary | harness | Total | Wall time | Result |
|---|---|---|---|---|---|---|---|
| 1 | 39 | 52 | 25 | 92 | 208 | 60 s | `BUILD SUCCESS` |
| 2 | 39 | 52 | 25 | 92 | 208 | 60 s | `BUILD SUCCESS` |
| 3 | 39 | 52 | 25 | 92 | 208 | 59 s | `BUILD SUCCESS` |

0 failures, 0 errors, 0 skipped in every run. The 208 include the repeated tests: `AcceptanceTest` alone runs 16 times per build (10 with a fresh random seed, 1 with the fixed seed 42, 5 with Msg4 forced to overtake Msg3), so the acceptance scenario ran 48 times in total.

**Where the time goes** (run 1; the other runs are within 1 s):

| Module or class | Time |
|---|---|
| harness module | 39.3 s |
| `AcceptanceTest` (16 runs) | 22.9 s |
| `WriteConcernTest` | 4.1 s |
| `TotalOrderTest` (18) | 3.8 s |
| master module | 8.2 s |
| secondary module | 6.3 s |
| common module | 4.1 s |

`AcceptanceTest` dominates because each run waits through S2's real delay; module times varied by less than 1 s between runs, so nothing is creeping (no growing timeouts, no tests sliding toward their `@Timeout`).

**Result: the build half of item 8 passes.** The "logs tell the full story" half is checked in 12.8.

### 12.3: the reorder tests fail without the ordering logic

**Passes:** 12.2 already ran every `reorderMessages` test green three times (`ReorderTest` 3, `MockedTransportTest` 28, `AcceptanceTest` 16, `TotalOrderTest` 18 per build).

**Mutation.** In `SecondaryNode.store`, everything after the duplicate check was replaced by "append on arrival":

```java
/* MUTATION 12.3: no hold-back, every new id is visible on arrival; pending only remembers ids for dedup */
pending.put(id, message);
messages.append(message);
return new Receipt(ReceiveOutcome.APPLIED, nextExpected, List.of());
```

Only the **ordering** is removed. Deduplication still works (a repeated id is still `DUPLICATE`), so a failure can only come from the order, not from a lost or doubled message. That is the Iteration 1 behaviour: show whatever arrived, in arrival order.

**Expected:** every test that delivers out of order and then checks a node's list fails, and nothing else.

**Result** (`mvn clean verify -Dmaven.test.failure.ignore=true`, raw log `verification-mutation-hold-back.log`): **47 of 208 tests failed**, every one with an assertion about order, none with an error or a hang.

| Class | Failed | How it failed (first message) |
|---|---|---|
| `ReorderTest` | **3 of 3** | `secondary1 should list m1, m2 but lists [m2, m1] (not true within 5000ms)` |
| `MockedTransportTest` | 1 of 28 | `fullBatchIsDeliveredInReverseOrder`: the transport still reversed the batch (`[2, 1]` delivered, that assertion passed), but the node listed `[m2, m1]` |
| `TotalOrderTest` | 18 of 18 | `secondary1 must list messages in the master's order; seed=42, master=[1..20], secondary1=[3, 17, 10, 19, 13, 2, …]`; the gap check: `secondary2 showed [9] at sample 3, expected [1..1]` |
| `AcceptanceTest` | 16 of 16 | the fixed seed: `S2 should end equal to the master; … S2=[Msg1, Msg4, Msg3, Msg2]; PREFIX INVARIANT BROKEN EARLIER: secondary2 showed [1, 4] at sample 841, expected [1..2]`; every overtaking run: `secondary2 showed [1, 2, 4, 3]` |
| `ClusterTest` | 1 of 3 | `severalMessagesAreListedInTheSameOrderOnEveryNode`: `secondary1=[2, 1, 3]` |
| `SecondaryNodeTest` | 8 of 19 | the Milestone 6 unit tests: `expected: <[BUFFERED, BUFFERED]> but was: <[APPLIED, APPLIED]>`, `expected: <[1, 2, 3]> but was: <[2, 3, 1]>` |

`common` and `master` stayed green (39 and 52): neither depends on the secondary's ordering, as expected.

What the failures show:

- **The `reorderMessages` tests are not green by luck.** All three `ReorderTest` tests and the transport test fail on the exact symptom they guard against, `[m2, m1]`. The transport part of `fullBatchIsDeliveredInReverseOrder` (the batch really arrived as `[2, 1]`) kept passing: the transport works, only the node's ordering is missing.
- **`PrefixInvariant` catches the problem before the end state does.** In every `AcceptanceTest` run the message names both: the wrong final list, and the earlier sample where S2 first showed a gap (`[1, 4]`, `[3]`, `[1, 2, 4]`). A run that happened to converge in order would still fail on the sample.
- **Random runs are enough without forcing.** All 10 random-seed acceptance runs failed, not only the 5 forced overtaking ones: with 4 messages and jittered links, S2 almost never received them in order.
- **The time went up, not the hangs.** `AcceptanceTest` took 100.7 s instead of 22.9 s: each run waits its 5 s for convergence before failing. No `@Timeout` fired.
- The diagnostic `(pending [1, 2, 3, 4])` in these messages is an artefact of the mutation (it never removes from `pending`), not a real state.

**Reverted** with `git checkout` on the file. `git diff --quiet HEAD -- secondary/src` confirmed it matches the commit, and one more `mvn clean verify` was green: 39 / 52 / 25 / 92, `BUILD SUCCESS`, 61 s (`verification-mutation-reverted.log`).

**Result: item 4 passes.** This repeats one row of the Milestone 8 mutation table (section 10, "M6 off") on the final code, with every test class counted, not only `AcceptanceTest`.

### 12.4: the acceptance script on a fresh stack

**Setup.** Commit `7505cb4` (only docs changed since 12.2, so this is the same code), Docker 29.7.2. `docker compose down && docker compose up -d --build` (exit 0, `verification-docker-build.log`), then at once `bash scripts/acceptance.sh`.

**Expected:** the same 10 checks as section 13 pass and the script exits `0`.

**Result: 10 of 10 `PASS`, exit `0`** (`verification-acceptance.log`, container logs in `acceptance-20261219-165210.log`):

```
16:52:00.272 PASS Msg1 -> 201 in 74ms (expected 201 under 1000ms)
16:52:00.876 PASS Msg2 -> 201 in 49ms (expected 201 under 1000ms)
16:52:01.265 PASS Msg3 appended on the master as id 3
16:52:02.296 PASS Msg4 -> 201 in 11ms (expected 201 under 1000ms)
16:52:02.348 PASS Msg3 was still waiting when Msg4 was answered
16:52:02.447 PASS master lists [Msg1 Msg2 Msg3 Msg4] (expected [Msg1 Msg2 Msg3 Msg4])
16:52:02.826 PASS secondary1 lists [Msg1 Msg2 Msg3 Msg4]
16:52:02.871 PASS secondary2 lists [] (expected a strict prefix of [Msg1 Msg2 Msg3], no Msg4)
16:52:08.921 PASS Msg3 -> 201 in 7248ms (expected 201, at least 5000ms)
16:52:09.622 PASS all three nodes list [Msg1 Msg2 Msg3 Msg4]
16:52:11.066 ACCEPTANCE PASSED: 10 checks
```

- **Item 2:** Msg4 was answered in 11 ms, and at that moment Msg3's request was still running (it ended 6.6 s later).
- **Item 3:** S2 listed `[]`, a valid strict prefix, then all four, the same as the master.

**From the nodes' side** (UTC, so 14:52 is 16:52 above):

```
14:51:59.731 POST /messages id=1 w=1 -> 201 after 53ms
14:51:59.982 secondary2 received id=1, storing in 8499ms        <- the longest draw of the four
14:52:00.402 secondary2 received id=2, storing in 7136ms
14:52:00.411 POST /messages id=2 w=2 -> 201 after 32ms
14:52:01.051 secondary2 received id=3, storing in 7210ms
14:52:01.054 id=3 ack 1/2 from secondary1 (+18ms)
14:52:01.385 POST /messages id=4 w=1 -> 201 after 1ms
14:52:01.399 secondary2 received id=4, storing in 5375ms
14:52:06.773 secondary2 buffered id=4, waiting for id=1 (pending [4])
14:52:07.537 secondary2 buffered id=2, waiting for id=1 (pending [2, 4])
14:52:08.259 secondary2 buffered id=3, waiting for id=1 (pending [2, 3, 4])
14:52:08.265 id=3 ack 2/2 from secondary2 (+7231ms)
14:52:08.267 POST /messages id=3 w=3 -> 201 after 7235ms
14:52:08.479 secondary2 applied id=1..4
```

A harder run than the one in section 13. Msg1 drew the longest delay (8.5 s), so **every** later message arrived before it: S2 held back 4, then 2, then 3, all "waiting for id=1", while its `GET` stayed `[]`. When id 1 was stored, all four became visible at once (`applied id=1..4`). There was never a moment with a gap or a wrong order, only an empty list, then the whole list.

It also shows, for the first time in Docker, **what an ack means** (section 8, ack on receipt). Msg3's `w=3` was answered at 08.267 on S2's ack for id 3, but id 3 was only **buffered** there: S2's `GET` showed nothing until 08.479, 212 ms later. The client got "written to all three nodes" while one of them did not show it yet. That is the decision we made: the ack says "stored, will become visible once its predecessors are", not "visible now". With acks on visibility, Msg3's ack would have waited for id 1, here only 0.2 s longer, but in general as long as the slowest earlier message.

**Result: item 2 passes; item 3 passes in Docker** (12.6 repeats it under load).

### 12.5: latency per `w`, and invalid `w`

**Setup.** The same stack right after 12.4 (master holding Msg1…Msg4). One Git Bash script, kept out of the repo: 3 sequential POSTs each of `w=1`, `w=2`, `w=3`, timed with curl's `%{time_total}`; then 12 invalid values; then one POST without `w`. Raw output in `verification-w-latency-invalid.log`, the matching container logs in `verification-w-latency-container.log`.

**A false start, kept for honesty.** The first run sent `{"text": …}` instead of `{"message": …}`. Every request, valid `w` or not, came back `400 Missing required field: message`, and nothing was appended (count stayed 4). It proved nothing about `w`, so it doesn't count; its output is in `verification-w-latency-invalid-wrong-field.log`. It is a reminder of why each check states its expected result first: "all 400" looked fine for the invalid values, and only the valid ones exposed it.

#### Item 1: latencies

**Expected:** `w=1` = the master alone, a few ms; `w=2` = the fastest secondary, S1 with no delay, tens of ms; `w=3` = the slowest secondary, S2, at least 5000 ms and close to the delay S2 drew for that message.

| Sample | `w=1` | `w=2` | `w=3` | S2's draw for that `w=3` message |
|---|---|---|---|---|
| 1 | 12 ms | 29 ms | 5171 ms | 5090 ms |
| 2 | 8 ms | 32 ms | 8101 ms | 8075 ms |
| 3 | 19 ms | 24 ms | 8705 ms | 8682 ms |

Measured by curl (client side, including Docker Desktop's port forwarding). The master's own log gives the server side, and shows **what each `w` waited for**:

```
14:54:15.247 POST /messages id=7 w=1 -> 201 after 2ms                  <- master only
14:54:15.266 secondary2 received id=7, storing in 7119ms                 (replication still goes on)
14:54:15.714 id=9 ack 1/1 from secondary1 (+18ms)
14:54:15.716 POST /messages id=9 w=2 -> 201 after 21ms                 <- S1's ack
14:54:21.555 secondary2 received id=12, storing in 8075ms
14:54:21.562 id=12 ack 1/2 from secondary1 (+15ms)
14:54:29.637 id=12 ack 2/2 from secondary2 (+8089ms)
14:54:29.638 POST /messages id=12 w=3 -> 201 after 8092ms              <- S2's ack
```

- **`w=1` is the master alone:** 1–4 ms on the server. The message is still sent to both secondaries (id 7 reached S2 19 ms after the answer); `w` only decides how long the client waits, not who receives.
- **`w=2` is the fastest secondary:** the answer comes 1–2 ms after S1's ack (+12 to +18 ms). S2's 6–10 s delays for ids 8–10 did not touch it.
- **`w=3` is the slowest secondary:** each answer is **S2's own draw plus 14–25 ms** (5090 → 5114, 8075 → 8092, 8682 → 8690 server side). The latency of `w=3` is not "about 7.5 s", it is exactly that message's delay on the slowest node.
- Sending the samples one after another kept each `w=3` independent: S2 had already stored everything earlier, so no message waited behind another (compare 12.4, where id 3 was only buffered when acked).

All three nodes listed ids 1–14 afterwards.

#### Item 5: invalid `w`

**Expected:** 400 for every value below, with a message naming the problem, and the master's count unchanged.

| `w` | Status | Message |
|---|---|---|
| `0` | 400 | `Field w must be between 1 and 3, got: 0` |
| `4` (n+2) | 400 | `Field w must be between 1 and 3, got: 4` |
| `-1` | 400 | `Field w must be between 1 and 3, got: -1` |
| `2.5` | 400 | `Field w must be an integer literal between 1 and 3, got: 2.5` |
| `3.0` | 400 | `… integer literal …, got: 3.0` |
| `3e0` | 400 | `… integer literal …, got: 3e0` |
| `"2"` | 400 | `Field w must be a JSON number, got: "2"` |
| `true` | 400 | `… JSON number, got: true` |
| `null` | 400 | `… JSON number, got: null` |
| `4294967298` | 400 | `Field w must be an integer between 1 and 3, got: 4294967298` (not wrapped to 2) |
| `[]` | 400 | `… JSON number, got: []` |
| `{}` | 400 | `… JSON number, got: {}` |

Master count before 13, **after 13**; no message with the text `INVALID` on the master. Validation happens before an id is taken, so a rejected request takes no id and leaves no message behind (`MasterApplication.handlePost` parses `w` before `appendMsg`).

**Missing `w` → `201`** (id 14, logged as `w=1`). That is our decision from section 1, the default `w=1`, not a gap in the checklist: the roadmap item asks for 400 on a missing `w` only "if you chose to reject".

**Result: items 1 and 5 pass.**

### 12.6: skipped

The Docker stress check (50 parallel `w=1` POSTs, then identical lists on all three nodes) was **left out of scope by decision**, and item 6 is not claimed as verified in Docker.

What covers the same property, in the harness only: `TotalOrderTest` sends 20 concurrent writes (30 in `secondaryNeverShowsAGapWhileWritesArrive`) through jittered links and checks that every node ends with the master's order and never shows a gap meanwhile; it was green in all three builds of 12.2 and failed completely without the hold-back buffer in 12.3. That is the same logic with fewer messages and no real HTTP, so it is supporting evidence, not a substitute for the Docker run.

### 12.7: secondary2 down

**Setup.** The same stack after 12.5 (ids 1–14 on all three nodes). Three ways for S2 to be "down", one after another, each with posts from Git Bash timed by curl. Raw output in `verification-stop-s2-phase-{a,b,c}.log`, all container logs in `verification-stop-s2-container.log`. The stack was taken down afterwards.

#### Phase A: S2 stopped (`docker compose stop secondary2`)

**Expected:** `w=1` and `w=2` → 201 quickly (S1 alone is enough); `w=3` → 502 within seconds (Milestone 9 saw about 4 s), not a hang.

```
17:00:40.139 A-w1       w=1 -> 201 in 65ms
17:00:40.438 A-w2       w=2 -> 201 in 28ms
17:00:44.152 A-w3       w=3 -> 502 in 3518ms  Replication failed: Message id=17: 2 ack(s) impossible, 1 of 2 secondaries failed
17:00:44.411 A-w3-again w=3 -> 502 in 31ms
```

The master's log:

```
15:00:40.558 id=17 ack 1/2 from secondary1 (+15ms)
15:00:44.039 WARN id=17 secondary2 failed (+3496ms): … ConnectException <- ConnectException <- UnresolvedAddressException
15:00:44.040 WARN id=16 secondary2 failed (+3772ms), 3757ms after the write was answered: …
15:00:44.040 WARN id=15 secondary2 failed (+4056ms), 4055ms after the write was answered: …
15:00:44.048 WARN POST /messages w=3 -> 502 after 3506ms
15:00:44.245 WARN id=18 secondary2 failed (+6ms): … UnresolvedAddressException
15:00:44.246 WARN POST /messages w=3 -> 502 after 7ms
15:00:44.250 id=18 background ack from secondary1 (+11ms, 4ms after the write was answered)
```

- **As required:** `w=2` works without S2; `w=3` fails with 502 and does not hang.
- **One lookup, three failures.** Ids 15, 16 and 17 were sent to S2 at different times but all failed at 44.039: they waited on the same name lookup for `secondary2`, which Docker's DNS refused after about 4 s.
- **The second failure is fast.** id 18 failed in 6 ms: the JVM caches failed lookups for 10 s (`networkaddress.cache.negative.ttl`). So "how long until a 502" depends on whether someone asked recently, not on our code.
- **Fail early works.** id 18 was answered 502 before S1 had even acked (`4ms after the write was answered`): once S2 failed, two acks were impossible, so the coordinator did not wait for S1.
- **502 means "may have happened".** ids 17 and 18 got a 502 but stayed on the master and S1 (both listed 1–18): no rollback (section 6).

#### Phase B: S2 restarted (`docker compose start secondary2`)

**Expected (and the real point):** S2 comes back **empty**, since its log lives in memory. The master doesn't know and simply sends the next ids.

```
17:01:02.663 secondary2 answers
17:01:03.152 :8082                                   <- empty; master and S1 hold 1–18
17:01:03.479 B-w1 w=1 -> 201 in 5ms                    (id 19)
17:01:13.202 B-w3 w=3 -> 201 in 9556ms                 (id 20)
17:01:27.415 :8082                                   <- still empty, 14 s after the last delay ended
```

S2's log:

```
15:01:01.989 Secondary secondary2 listening on port 8080 (replication delay 5000..10000ms)
15:01:09.978 secondary2 buffered id=19, waiting for id=1 (pending [19])
15:01:09.983 secondary2 acked id=19 (BUFFERED)
15:01:13.078 secondary2 buffered id=20, waiting for id=1 (pending [19, 20])
15:01:13.080 secondary2 acked id=20 (BUFFERED)
```

**`w=3` returned 201, yet S2 will never show the message.** The hold-back buffer did its job: S2 refuses to show 19 and 20 without 1–18, so it never lists a gap. But ids 1–18 will never be sent again, so S2 waits forever, and because the ack means "received" (section 8), it still counts toward `w=3`. Total order holds, since `[]` is a valid prefix. Liveness does not: S2 is stuck.

That is the clearest case for Iteration 3 in this run. Neither `w` nor the hold-back buffer can repair a node that missed messages; that takes **catch-up** (S2 asks for, or is sent, what it is missing).

#### Phase C: S2 paused (`docker compose pause secondary2`)

A paused container is frozen, but its network stack still accepts connections: a slow or hung node, not a dead one.

**Expected:** `w=1`/`w=2` → 201; `w=3` → 502, but only when `SecondaryClient`'s 60 s request timeout expires.

```
17:01:46.210 C-w1 w=1 -> 201 in 21ms
17:01:46.485 C-w2 w=2 -> 201 in 47ms
17:02:46.719 C-w3 w=3 -> 502 in 60022ms  Replication failed: Message id=23: 2 ack(s) impossible, 1 of 2 secondaries failed
17:02:50.447 docker compose unpause secondary2
```

```
15:02:46.604 WARN id=23 secondary2 failed (+60005ms): … HttpTimeoutException (request timed out)
15:02:46.605 WARN POST /messages w=3 -> 502 after 60009ms
15:02:51.027 secondary2 received id=23, storing in 9207ms        <- after the unpause
15:03:00.235 secondary2 buffered id=23, waiting for id=1 (pending [19, 20, 21, 22, 23])
15:03:00.238 secondary2 acked id=23 (BUFFERED)
```

- **"Doesn't hang" holds only because of the request timeout.** With nothing answering, the 502 came after exactly 60 s. Without `.timeout(REQUEST_TIMEOUT)` in `SecondaryClient` this write would never have returned.
- **The client was told "failed", and S2 stored it anyway.** The request was already in S2's socket; after the unpause, S2 read it, stored id 23 and acked to a connection the master had given up on. A 502 is "may have happened" in both directions: on the master (phase A) and on the slow secondary.

#### What Iteration 3 would change

| Observed here | Cause | Iteration 3 |
|---|---|---|
| A restarted S2 is stuck behind ids it will never get, and acks writes it will never show | Each message is sent once; a missed message is lost for that node | **Retries** until each secondary has acked each message, so the gap gets filled. That depends on the Milestone 6 **deduplication**, because a retry of a message that already arrived must be ignored. A restarted node additionally needs **catch-up** of everything before the first id it gets. |
| `w=3` took 3.5 s, 6 ms or 60 s to fail, depending on DNS, its cache and whether the node is hung | The only failure detector is a request failing or timing out | **Heartbeats**: the master knows S2 is down before a write needs it, and can answer `w=3` at once (or refuse it) instead of finding out per request. A `connectTimeout` would at least cap the slow lookups. |
| Writes keep being accepted no matter how many secondaries are down (`w=1` waits for no ack, so it would succeed even with both secondaries gone; not run here) | Each write decides alone, by its own `w` | **Quorum**: without a majority of the nodes reachable, the master stops accepting writes (read-only) instead of building a log that only it holds. |

**Result: item 7 passes as written:** with S2 down, `w=2` works and `w=3` fails with 502 without hanging. It passes only within the request timeout, and phase B shows what the checklist doesn't ask: a node that comes back is not caught up by anything in Iteration 2.

### 12.8: do the logs tell the full story?

**Method.** For each Docker run of 12.4–12.7, reconstruct what happened **from the container logs alone**, without the script output or curl timings, and compare with what the client saw. Anything the client saw that the logs can't explain is a gap.

| Scenario (logs) | Can the logs alone tell it? | The lines that do it |
|---|---|---|
| 12.4 acceptance (`acceptance-20261219-165210.log`) | Yes: who got what when, the delay each message drew, three messages held back behind id 1, `w=3` answered on a buffered ack | `received id=N, storing in Dms`, `buffered … waiting for id=1 (pending …)`, `applied id=1..4`, `ack 2/2 from secondary2`, `-> 201 after` |
| 12.5 latencies | Yes, and more exactly than curl: the server time of each `w` and the ack it waited for | `ack 1/1 from secondary1 (+18ms)` then `-> 201 after 21ms` |
| 12.5 invalid `w` | Yes, each reason, **but not as a status**: `POST /messages rejected: <reason>`, unlike the `-> 201` and `-> 502` lines. Even the false start shows up: 22 × `rejected: Missing required field: message` | **Gap 1**, fixed below |
| 12.7 A, S2 stopped | Yes, including the cause chain and the shared lookup (three WARNs at the same millisecond) | `secondary2 failed (+3496ms): … UnresolvedAddressException`, `-> 502 after 3506ms` |
| 12.7 B, S2 restarted | Yes: a second `listening on port` line (the restart), then every new id `waiting for id=1` with a growing `pending` list, yet `acked (BUFFERED)` | the stuck node is readable, but only by someone who looks: nothing says "stuck" |
| 12.7 C, S2 paused | Mostly: `HttpTimeoutException (request timed out)` after 60 s on the master; after the unpause, S2 logs `received id=23` … `acked id=23 (BUFFERED)` | **Limit 3**, below |

**Gap 1: a rejected request had no status in its log line.** Every other outcome of `POST /messages` has the shape `-> <status> after <ms>`, so `grep -- '->'` lists every answer, except the 400s. **Fixed** (logging only) in `MasterApplication`:

```
POST /messages -> 400 after 2ms: Field w must be between 1 and 3, got: 0
POST /messages w=4 -> 400 after 1ms, rejected by the node: …      (the safety net, if the two checks ever disagree)
```

**Gap 2: a secondary did not log its own 400.** An invalid `/replicate` body was answered without a line. **Fixed** in `SecondaryApplication`, at WARN, because only the master calls this endpoint: an invalid body there means a bug or a stranger, never a user typo.

```
WARN secondary1 POST /replicate -> 400: Missing required field: id
```

**Limit 3: `acked id=23` on S2 although the master never got the ack.** In phase C the master had given up on the request 4 s earlier. S2 wrote its 200 into a connection the master had closed, and that write usually succeeds (the reset comes back only afterwards), so S2 cannot know. The line means "S2 sent its ack", not "the master received it". **Not fixable in the log:** only the master's side tells the truth, and it does (`secondary2 failed … HttpTimeoutException`). To see the whole story, read both nodes, as the roadmap's "When you get stuck" says.

**Seen and left as is:**
- **No "stuck" warning** for a node that waits on an id that will never come (12.7 B). The lines are there (`waiting for id=1`, `pending` growing); detecting it is Iteration 3's job (catch-up, heartbeats).
- **Timestamps are UTC** in the containers and local time in the script (2 hours apart); noted in sections 13 and 14 where both appear.
- `MasterNode` shows as `c.d.replicatedlog.master.MasterNode`, the others as `c.d.r.…`: logback shortens the logger name only as much as needed to fit. Cosmetic.

**After the fix.** `mvn -q clean verify`: green, 208 tests, 0 failures (`verification-mvn-after-log-fix.log`). The new lines appear in the test output: 17 × `POST /messages -> 400 after`, 7 × `POST /replicate -> 400` at WARN, and no `rejected:` any more. The design doc's log reference (section 12) is updated. The Docker runs of 12.4–12.7 were made **before** this fix; it changes only the text of these two lines, so they were not repeated.

**Result: the logs half of item 8 passes**: every run of this milestone can be reconstructed from the logs, given both sides of each call.
