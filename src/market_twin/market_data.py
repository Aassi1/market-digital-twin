import asyncio
import time
import websockets
import websockets.exceptions
import json
import aiohttp

from market_twin.orderbook import OrderBook
from market_twin.recorder import (
    append_event,
    initial_creation,
    dict_to_json,
    save_metadata,
    create_metadata
)


WEBSOCKET_URL = "wss://fstream.binance.com/ws/btcusdt@depth"

# Errors that mean "the connection is gone, reconnect"
CONNECTION_ERRORS = (
    websockets.exceptions.WebSocketException,
    aiohttp.ClientError,
    asyncio.TimeoutError,
    OSError,
)

MAX_BACKOFF_SECONDS = 60
STATS_EVERY_N_EVENTS = 50


class SequenceGapError(Exception):
    pass


async def fetch_snapshot():
    URL = "https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=1000"

    async with aiohttp.ClientSession() as session:
        async with session.get(URL) as response:
            data = await response.json()

    return data


async def buffer_events(websocket, buffer, session_dir, metadata):
    while True:
        message = await websocket.recv()
        data = json.loads(message)

        append_event(
            session_dir,
            data,
            metadata
        )

        buffer.append(data)


async def wait_for_bridge(buffer, last_update_id):
    while True:
        filtered_buffer = filter_stale_events(
            buffer,
            last_update_id
        )

        bridge_index = find_bridge_index(
            filtered_buffer,
            last_update_id
        )

        if bridge_index is not None:
            return bridge_index

        await asyncio.sleep(0.01)


def populate_orderbook(snapshot) -> OrderBook:
    book = OrderBook()

    for price, quantity in snapshot["bids"]:
        price = float(price)
        quantity = float(quantity)

        book.update_bid(
            price,
            quantity
        )

    for price, quantity in snapshot["asks"]:
        price = float(price)
        quantity = float(quantity)

        book.update_ask(
            price,
            quantity
        )

    return book


def filter_stale_events(buffer, last_update_id) -> list:
    filtered_buffer = []

    for event in buffer:
        if event["u"] >= last_update_id:
            filtered_buffer.append(event)

    return filtered_buffer


def find_bridge_index(filtered_buffer, last_update_id):
    bridge_index = None

    for i, event in enumerate(filtered_buffer):
        if event["U"] <= last_update_id <= event["u"]:
            bridge_index = i
            break

    return bridge_index


def apply_depth_event(book, event):
    for price, quantity in event["b"]:
        price = float(price)
        quantity = float(quantity)

        book.update_bid(
            price,
            quantity
        )

    for price, quantity in event["a"]:
        price = float(price)
        quantity = float(quantity)

        book.update_ask(
            price,
            quantity
        )


def apply_live_event(book, event, previous_u):
    # Continuity check: every event after the bridge must continue
    # exactly where the previous one ended.
    if event["pu"] != previous_u:
        raise SequenceGapError(
            f"Sequence gap: expected pu={previous_u}, got pu={event['pu']}"
        )

    apply_depth_event(book, event)

    return event["u"]


def sync_from_buffer(book, filtered_buffer, bridge_index):
    # The bridge is applied without a pu check: its pu points to an
    # event from before the snapshot, which we never applied.
    bridge = filtered_buffer[bridge_index]
    apply_depth_event(book, bridge)
    previous_u = bridge["u"]

    # Buffered events after the bridge get the same check as live events.
    for event in filtered_buffer[bridge_index + 1:]:
        previous_u = apply_live_event(book, event, previous_u)

    return previous_u


def print_stats(book):
    print(
        f"bid={book.best_bid()} ask={book.best_ask()} "
        f"spread={book.spread()} mid={book.mid_price()} "
        f"imbalance={book.imbalance()} "
        f"depth5 bid={book.bid_depth(5)} ask={book.ask_depth(5)}"
    )


async def stop_task(task):
    task.cancel()

    try:
        await task
    except asyncio.CancelledError:
        pass


def end_session(session_dir, metadata, status):
    metadata["status"] = status

    save_metadata(
        session_dir,
        metadata
    )

    return status


async def run_session(websocket, get_snapshot=fetch_snapshot, bridge_timeout=2):
    """
    One synchronized session: record, snapshot, bridge, live updates.

    Returns a status string when the book can no longer be trusted
    ("sync_failed", "bridge_not_found", "sequence_gap").
    Connection errors propagate to the caller.

    Every session gets its own recording directory, so each recording
    has exactly one snapshot and replay stays simple.
    """

    # Create recording session
    session_dir = initial_creation(
        source="binance",
        symbol="btcusdt"
    )

    # Create session metadata
    metadata = create_metadata(
        source="binance",
        symbol="btcusdt",
        market_type="futures",
        stream_type="depth"
    )

    save_metadata(
        session_dir,
        metadata
    )

    buffer = []

    # Start collecting + recording WebSocket events
    buffer_task = asyncio.create_task(
        buffer_events(
            websocket,
            buffer,
            session_dir,
            metadata
        )
    )

    try:
        # Fetch and save REST snapshot
        snapshot = await get_snapshot()

        dict_to_json(
            session_dir,
            snapshot
        )

        metadata["snapshot_last_update_id"] = snapshot["lastUpdateId"]

        save_metadata(
            session_dir,
            metadata
        )

        # Build initial local order book
        book = populate_orderbook(snapshot)

        last_update_id = snapshot["lastUpdateId"]

        max_retries = 3
        bridge_ready = False

        # Wait for snapshot ↔ WebSocket bridge
        for attempt in range(max_retries):
            try:
                await asyncio.wait_for(
                    wait_for_bridge(
                        buffer,
                        last_update_id
                    ),
                    timeout=bridge_timeout
                )

                bridge_ready = True
                break

            except asyncio.TimeoutError:
                print(
                    f"Bridge wait timed out. "
                    f"Attempt {attempt + 1}/{max_retries}"
                )

    except CONNECTION_ERRORS:
        await stop_task(buffer_task)
        end_session(session_dir, metadata, "disconnected")
        raise

    # Stop temporary buffering
    await stop_task(buffer_task)

    if not bridge_ready:
        print("Failed to synchronize after retries.")
        return end_session(session_dir, metadata, "sync_failed")

    # Remove stale events
    filtered_buffer = filter_stale_events(
        buffer,
        last_update_id
    )

    # Find synchronization bridge
    bridge_index = find_bridge_index(
        filtered_buffer,
        last_update_id
    )

    if bridge_index is None:
        print("Could not find a bridge event.")
        return end_session(session_dir, metadata, "bridge_not_found")

    metadata["bridge_index"] = bridge_index
    metadata["bridge_u"] = filtered_buffer[bridge_index]["u"]
    metadata["status"] = "synchronized"
    save_metadata(
        session_dir,
        metadata
    )

    try:
        # Bring snapshot forward using buffered events
        previous_u = sync_from_buffer(
            book,
            filtered_buffer,
            bridge_index
        )

        print("Synchronized book")
        print_stats(book)

        # Normal live processing
        events_since_print = 0

        while True:
            message = await websocket.recv()
            event = json.loads(message)

            append_event(
                session_dir,
                event,
                metadata
            )

            previous_u = apply_live_event(
                book,
                event,
                previous_u
            )

            events_since_print += 1

            if events_since_print >= STATS_EVERY_N_EVENTS:
                print_stats(book)
                events_since_print = 0

    except SequenceGapError as error:
        print(error)
        return end_session(session_dir, metadata, "sequence_gap")

    except CONNECTION_ERRORS:
        end_session(session_dir, metadata, "disconnected")
        raise


async def listen_to_market():
    backoff = 1

    # Each pass: connect → sync → live, until something breaks the book
    # or the connection. Then start over from a fresh snapshot.
    while True:
        started = time.monotonic()

        try:
            async with websockets.connect(WEBSOCKET_URL) as websocket:
                status = await run_session(websocket)

            print(f"Session ended: {status}. Resynchronizing.")

        except CONNECTION_ERRORS as error:
            print(f"Connection problem: {error!r}")

        # A session that ran for a while was healthy, so the next
        # failure starts the backoff over instead of growing it.
        if time.monotonic() - started > MAX_BACKOFF_SECONDS:
            backoff = 1

        print(f"Reconnecting in {backoff}s")
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)


if __name__ == "__main__":
    asyncio.run(
        listen_to_market()
    )


# Synchronization flow (one session):
#
# 1. Open WebSocket
# 2. Create recording session
# 3. Buffer + record incoming events
# 4. Fetch REST snapshot
# 5. Save snapshot
# 6. Read snapshot.lastUpdateId
# 7. Remove stale buffered events
# 8. Find bridge between snapshot and WebSocket
# 9. Apply bridge, then remaining buffered events (pu-checked)
# 10. Transition into live processing
# 11. Validate pu == previous_u
# 12. Record + apply live events
#
# On a sequence gap, failed sync, or dropped connection the session ends
# and listen_to_market() starts a new one from step 1 (new recording
# directory, new snapshot), with exponential backoff between attempts.
#
# U  = first update ID in event
# u  = final update ID in event
# pu = previous event's final update ID
