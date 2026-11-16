# Market Twin

A market digital twin and execution engine, built in stages. **This is V0**: it reconstructs a local order book from real exchange data, records it, and replays it deterministically.

- **Exchange:** Binance USDⓈ-M Futures
- **Symbol:** `BTCUSDT`
- **Stream:** `btcusdt@depth` (diff depth) plus the REST depth snapshot

The book is an **aggregated price-level book** (price → total quantity). It does not model individual orders or queue position.

## Run

```bash
pip install -e .
pip install websockets aiohttp pytest pytest-asyncio

# live: sync, record to recordings/<session>/, print stats every 50 events
python -m market_twin.market_data

# replay a recording offline
python -m market_twin.replay recordings/<session_dir>

# tests (no network needed)
pytest
```

## How synchronization works

1. Open the WebSocket and start buffering and recording events.
2. Fetch the REST snapshot (`lastUpdateId`).
3. Drop stale events (`u < lastUpdateId`). They are already reflected in the snapshot.
4. Find the bridge event (`U <= lastUpdateId <= u`), apply it, then apply the rest of the buffer.
5. Go live. Every event after the bridge must satisfy `pu == previous u`.

If continuity breaks, the book can no longer be trusted. The session ends and a new one starts from step 1 with a new snapshot and a new recording directory. Dropped connections reconnect with exponential backoff (1s doubling to 60s, reset after a healthy session).

Each session's `metadata.json` records a `status`:

| status | meaning |
|---|---|
| `synchronized` | in sync, or still running |
| `sequence_gap` | `pu != previous u`; resynced |
| `sync_failed` | no bridge appeared within the wait |
| `bridge_not_found` | bridge wait succeeded but the bridge vanished (should not happen) |
| `disconnected` | connection error; reconnected |

## Recordings and replay

Each session directory contains:

- `snapshot.json`: the raw REST snapshot
- `events.jsonl`: every raw WebSocket event, including stale ones, one per line
- `metadata.json`: including `bridge_u`, the `u` of the bridge event

Replay loads the snapshot and streams the events. It skips everything before the event whose `u == bridge_u`, then applies events with the same continuity check as live mode. It raises `ValueError` on a sequence gap or if the bridge is missing. The same recording always produces the same book.

## Market statistics

On `OrderBook`:

- best bid and best ask
- spread
- mid-price
- top-of-book imbalance: `(bid_qty - ask_qty) / (bid_qty + ask_qty)`
- `bid_depth(n)` and `ask_depth(n)`: total quantity over the best `n` levels

A statistic returns `None` when it can't be computed (for example, mid-price with an empty side). Depth of an empty side is `0`.

## Known limitations

- **Float prices and quantities.** Real output shows `spread=0.09999999999854481`. This must change (`Decimal` or integer ticks) before anything compares prices exactly, for example an execution simulator.
- **Aggregated book only.** There is no queue position and no individual orders.
- **Metadata is rewritten on every event.** This is simple but inefficient; it has not been benchmarked.
- **One snapshot per recording.** A resync therefore starts a new recording directory, and a long run produces several sessions.
- **Old recordings.** Recordings made before `bridge_u` was added (`cb69938`) cannot be replayed.
- **No timestamps of our own.** Local receive times aren't recorded, so there are no latency or event-rate statistics yet.
- **Disconnect during the bridge wait.** If the socket dies at that point, the session is marked `sync_failed` rather than `disconnected`. It still reconnects.
- **Test coverage of the live loop.** The live loop is tested through a fake WebSocket. Real exchange behavior was checked only with short manual runs.
