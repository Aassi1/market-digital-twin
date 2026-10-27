import asyncio
import websockets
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


async def listen_to_market():
    URL = "wss://fstream.binance.com/ws/btcusdt@depth"

    async with websockets.connect(URL) as websocket:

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

        # Fetch and save REST snapshot
        snapshot = await fetch_snapshot()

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
                    timeout=2
                )

                bridge_ready = True
                break

            except asyncio.TimeoutError:
                print(
                    f"Bridge wait timed out. "
                    f"Attempt {attempt + 1}/{max_retries}"
                )

        if not bridge_ready:
            print("Failed to synchronize after retries.")

            buffer_task.cancel()

            try:
                await buffer_task
            except asyncio.CancelledError:
                pass

            metadata["status"] = "sync_failed"

            save_metadata(
                session_dir,
                metadata
            )

            return

        # Stop temporary buffering
        buffer_task.cancel()

        try:
            await buffer_task
        except asyncio.CancelledError:
            pass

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

        if bridge_index is not None:

            metadata["bridge_index"] = bridge_index
            metadata["bridge_u"] = filtered_buffer[bridge_index]["u"]
            metadata["status"] = "synchronized"
            save_metadata(
                session_dir,
                metadata
            )

            relevant_events = filtered_buffer[
                bridge_index:
            ]

            # Bring snapshot forward using buffered events
            for event in relevant_events:
                apply_depth_event(
                    book,
                    event
                )

            previous_u = relevant_events[-1]["u"]

            print("Synchronized book")
            print("Best bid:", book.best_bid())
            print("Best ask:", book.best_ask())
            print("Spread:", book.spread())

            # Normal live processing
            while True:
                message = await websocket.recv()
                event = json.loads(message)

                append_event(
                    session_dir,
                    event,
                    metadata
                )

                if event["pu"] != previous_u:
                    print("Sequence gap detected")

                    metadata["status"] = "sequence_gap"

                    save_metadata(
                        session_dir,
                        metadata
                    )

                    break

                apply_depth_event(
                    book,
                    event
                )

                previous_u = event["u"]

                print("\nLIVE")
                print("Best bid:", book.best_bid())
                print("Best ask:", book.best_ask())
                print("Spread:", book.spread())

        else:
            print("Could not find a bridge event.")

            metadata["status"] = "bridge_not_found"

            save_metadata(
                session_dir,
                metadata
            )


if __name__ == "__main__":
    asyncio.run(
        listen_to_market()
    )


# Synchronization flow:
#
# 1. Open WebSocket
# 2. Create recording session
# 3. Buffer + record incoming events
# 4. Fetch REST snapshot
# 5. Save snapshot
# 6. Read snapshot.lastUpdateId
# 7. Remove stale buffered events
# 8. Find bridge between snapshot and WebSocket
# 9. Apply relevant buffered events
# 10. Transition into live processing
# 11. Validate pu == previous_u
# 12. Record + apply live events
#
# U  = first update ID in event
# u  = final update ID in event
# pu = previous event's final update ID