# Market Digital Twin — System Reference

> Living technical reference for the Market Digital Twin + Intelligent Execution Engine.
> Use this when you are lost on the current system workflow, terminology, or design decisions.
> Update it as the project evolves.

## 1. Project Goal

The long-term goal is to build a data-driven **market digital twin** that can:

1. reconstruct real electronic market state,
2. replay historical market behavior deterministically,
3. simulate counterfactual market evolution under alternative actions,
4. model how execution decisions affect market state,
5. compare classical and learned execution policies.

The key distinction from a normal backtester is:

- **Backtester:** What would a strategy have done on the historical path that actually occurred?
- **Digital twin:** How might the market evolve differently if our actions, latency, liquidity, or other conditions were different?

The current work is **V0: Market Mechanics + Replay**.

---

## 2. Current V0 Objective

V0 is building a trustworthy foundation for later simulation and ML.

Current goals:

- ingest real exchange depth data,
- reconstruct a local limit order book,
- synchronize a REST snapshot with live WebSocket updates,
- detect missing data / sequence gaps,
- record market events,
- replay recorded events deterministically,
- test the reconstruction pipeline.

Serious predictive ML is intentionally not the focus yet.

---

## 3. Current Data Source

Current market:

- Binance USDⓈ-M Futures
- Symbol: BTCUSDT

Two sources are used together:

### REST depth snapshot

The REST snapshot gives a **full picture of the order book at a particular point in time**.

It contains:

- bids: price → quantity
- asks: price → quantity

It also provides a `lastUpdateId`.

### WebSocket depth stream

The WebSocket sends **changes to the order book over time**.

It does not replace the snapshot because receiving changes alone does not tell us the complete state that existed before we connected.

Mental model:

```text
REST snapshot = starting picture
WebSocket events = edits to that picture
```

---

## 4. Why the WebSocket Opens Before the Snapshot

The market continues changing while the REST snapshot is being requested.

If we did:

```text
fetch snapshot
→ open WebSocket
```

updates occurring between those two operations could be lost.

Instead:

```text
open WebSocket
→ start buffering updates
→ fetch snapshot
```

Now changes occurring while the snapshot is being fetched are preserved in the buffer.

---

## 5. The Buffer

The buffer is a temporary collection of WebSocket depth events received during synchronization.

Its purpose is to prevent a gap between:

- the market state represented by the REST snapshot, and
- the point where normal live WebSocket processing begins.

The buffer is temporary. Once synchronization succeeds, the buffered events are applied and normal live processing takes ownership of the WebSocket.

---

## 6. Snapshot `lastUpdateId`

The snapshot's `lastUpdateId` tells us how far the snapshot already reflects the exchange's depth-update sequence.

Conceptually:

```text
lastUpdateId = 100
```

means the snapshot already represents updates through update ID 100.

Therefore, the next update needed to continue the sequence is:

```text
101
```

This is what allows us to align the snapshot with the buffered WebSocket stream.

---

## 7. WebSocket Update IDs

Important fields in a depth event:

### `U`

The **first update ID** covered by the event.

### `u`

The **final update ID** covered by the event.

An event with:

```text
U = 98
u = 103
```

covers an update range that includes IDs 98 through 103.

### `pu`

The final update ID of the **previous WebSocket event**.

During live processing, `pu` helps verify that no event was missed.

---

## 8. Stale Events and the Filtered Buffer

Some events were received through the WebSocket before the snapshot was returned, but may already be represented by the snapshot.

If:

```text
event["u"] <= lastUpdateId
```

then that event ends at or before the state already covered by the snapshot.

It is stale for reconstruction and can be discarded.

The **filtered buffer** is:

> the buffered WebSocket events remaining after events already covered by the snapshot have been removed.

Flow:

```text
raw buffer
→ remove stale events
→ filtered buffer
```

---

## 9. The Bridge Event

After filtering, the system must prove that the buffered stream actually connects to the snapshot without a missing gap.

The bridge condition is:

```text
U <= lastUpdateId + 1 <= u
```

Example:

```text
lastUpdateId = 100
next needed update = 101

event:
U = 98
u = 103
```

Check:

```text
98 <= 101 <= 103
```

This is true, so the event contains the first update needed after the snapshot.

That event is the **bridge event**.

Invalid example:

```text
lastUpdateId = 100

event:
U = 104
u = 110
```

Update 101 is not inside that range, so we cannot safely connect the snapshot to the stream.

---

## 10. Applying Relevant Buffered Events

Finding the bridge is not enough.

Suppose the buffer contains:

```text
bridge:      98–103
next event: 104–110
next event: 111–118
```

The system applies the bridge event **and every newer buffered event after it in order**.

This advances the local order book from the snapshot state through all market changes already received.

The system then stores:

```text
previous_u = relevant_events[-1]["u"]
```

If the newest processed event ended at update 118:

```text
previous_u = 118
```

This means the local book has successfully processed the stream through that point.

---

## 11. Why the Buffer Task Is Cancelled

During synchronization, a background task reads from the WebSocket and stores events in the buffer.

Once a valid bridge has been found, the buffering phase is complete.

The buffer task must stop before the normal live loop begins.

Otherwise two different coroutines would try to read from the same WebSocket:

```text
buffer_events()       → websocket.recv()
live processing loop → websocket.recv()
```

They could compete for incoming messages.

Correct ownership transition:

```text
buffer task owns WebSocket
→ bridge found
→ stop buffer task
→ process buffered events
→ live loop owns WebSocket
```

Cancelling the task does **not** delete the events already stored in the buffer.

---

## 12. Live Sequence Validation

After the buffered events have been processed, normal live processing begins.

`previous_u` stores the final update ID of the last successfully processed event.

For each new live event:

```text
event["pu"] == previous_u
```

should be true.

Example:

```text
previous_u = 118
new event pu = 118
```

The sequence is continuous.

If the values do not match, a sequence gap may have occurred and the local order book can no longer be assumed trustworthy.

The current implementation detects this condition. More complete automatic resynchronization is still future V0 work.

---

## 13. Current Synchronization Workflow

```text
1. Open WebSocket
2. Start background buffering
3. Fetch REST snapshot
4. Populate local OrderBook from snapshot
5. Read snapshot lastUpdateId
6. Wait for a buffered event that can bridge the snapshot to the stream
7. Use a timeout / bounded retry instead of waiting forever
8. Stop the background buffering task
9. Remove buffered events already covered by the snapshot
10. Find the bridge event
11. Apply the bridge and all newer buffered events in order
12. Save the final processed update ID as previous_u
13. Enter normal live WebSocket processing
14. Check pu against previous_u for every event
15. Apply valid depth updates to the local OrderBook
```

---

## 14. Local Order Book

The current `OrderBook` is an **aggregated price-level book**.

It stores:

```text
bids: price → quantity
asks: price → quantity
```

Rules:

- highest bid = best bid
- lowest ask = best ask
- spread = best ask - best bid
- positive quantity updates/replaces a price level
- zero quantity removes a price level

The current model does **not** yet represent individual orders or queue position.

---

## 15. Current Limitations

Important current limitations:

- sequence-gap detection does not yet perform full automatic resynchronization,
- retries during initial synchronization are bounded waiting, not a complete fresh-snapshot resync,
- market events are not yet fully recorded for deterministic replay,
- replay infrastructure is not yet complete,
- prices and quantities currently use floats,
- the order book is aggregated rather than queue-level,
- more integration and failure-mode tests are still needed.

---

## 16. V0 Roadmap From Here

Remaining major V0 work:

1. strengthen reconnect / resynchronization behavior,
2. record raw market events,
3. define a replayable event format,
4. build deterministic historical replay,
5. add replay/reconstruction integration tests,
6. add basic market statistics,
7. clean architecture and documentation,
8. complete V0 review.

---

## 17. Quick Glossary

**Snapshot**  
A full order-book state obtained through REST.

**WebSocket event**  
A live message describing changes to the order book.

**Buffer**  
Temporary storage for WebSocket events received while synchronization is happening.

**Filtered buffer**  
Buffered events after removing events already covered by the snapshot.

**`lastUpdateId`**  
The latest depth-update sequence point represented by the snapshot.

**`U`**  
First update ID covered by a WebSocket event.

**`u`**  
Final update ID covered by a WebSocket event.

**`pu`**  
Final update ID of the previous WebSocket event.

**Bridge event**  
The first usable event whose update range contains the next update required after the snapshot.

**Sequence gap**  
A discontinuity indicating that one or more market updates may have been missed.

**Synchronization**  
Establishing a trustworthy continuous transition from snapshot state into live market updates.

**Deterministic replay**  
Re-running recorded market events in the same order so that reconstructed market state is reproducible.

---

## 18. When You Are Lost

Ask these questions in order:

1. What market state do I currently know?
2. Where did that state come from: snapshot, buffer, or live stream?
3. What update ID has the system processed through?
4. What update ID must come next?
5. Am I applying something already included in the snapshot?
6. Is there evidence of a sequence gap?
7. Which coroutine currently owns reading from the WebSocket?
8. Can I reproduce this behavior with a small deterministic test?
