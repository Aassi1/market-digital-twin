import asyncio
import websockets
import json
import aiohttp
from market_twin.orderbook import OrderBook

async def fetch_snapshot():
    URL = "https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=1000"
    async with aiohttp.ClientSession() as session: 
        async with session.get(URL) as response:
            data = await response.json()

        return data

async def buffer_events(websocket, buffer):
    while True:
        message = await websocket.recv()
        data = json.loads(message)
        buffer.append(data)

# No need for async as its not waiting for anything, async is used when a function
# needs to await for something
def populate_orderbook(snapshot) -> OrderBook:

    book = OrderBook()

    for price, quantity in snapshot["bids"]:
        price = float(price)
        quantity = float(quantity)
        book.update_bid(price, quantity)

    for price, quantity in snapshot["asks"]:
        price = float(price)
        quantity = float(quantity)
        book.update_ask(price, quantity)

    return book

def filter_stale_events(buffer, last_update_id ) -> list:
    filtered_buffer = []
    for event in buffer:
        if event["u"] > last_update_id:
            filtered_buffer.append(event)

    return filtered_buffer

def find_bridge_index(filtered_buffer, last_udpate_id) :
    bridge_index = None

    for i, event in enumerate(filtered_buffer):
        if event["U"] <=last_udpate_id + 1 <= event["u"]:
            bridge_index = i
            break

    return bridge_index

def apply_depth_event(book, event):
    for price, quantity in event["b"]:
        price = float(price)
        quantity = float(quantity)
        book.update_bid(price, quantity)

    for price, quantity in event["a"]:
        price = float(price)
        quantity = float(quantity)
        book.update_ask(price, quantity)

async def listen_to_market():
    URL = "wss://fstream.binance.com/ws/btcusdt@depth"

    async with websockets.connect(URL) as websocket:
        buffer = []

        buffer_task = asyncio.create_task(
            buffer_events(websocket, buffer)
        )

        snapshot = await fetch_snapshot()

        book = populate_orderbook(snapshot)

        # TEMPORARY: give websocket events time to accumulate
        await asyncio.sleep(1)

        # STOP the buffering task before we start reading
        # from the websocket ourselves
        buffer_task.cancel()

        try:
            await buffer_task
        except asyncio.CancelledError:
            pass

        last_update_id = snapshot["lastUpdateId"]

        filtered_buffer = filter_stale_events(buffer, last_update_id)

        bridge_index = find_bridge_index(filtered_buffer, last_update_id)

        if bridge_index is not None:
            relevant_events = filtered_buffer[bridge_index:]

            # Apply buffered events
            for event in relevant_events:
                apply_depth_event(book, event)

            # Save where our synchronized stream currently ends
            previous_u = relevant_events[-1]["u"]

            # NOW transition into normal live processing

            print("ENTERING LIVE LOOP")
            while True:
                message = await websocket.recv()
                event = json.loads(message)

                # Make sure we haven't missed an event
                if event["pu"] != previous_u:
                    print("Sequence gap detected")
                    break

                apply_depth_event(book, event)

                previous_u = event["u"]

                print("\nLIVE")
                print("Best bid:", book.best_bid())
                print("Best ask:", book.best_ask())
                print("Spread:", book.spread())

        else:
            print("Could not find a bridge event.")

        print("Snapshot ID:", last_update_id)
        print("Buffered events:", len(buffer))
        print("Relevant buffered events:", len(filtered_buffer))
        print("Bridge index:", bridge_index)

        print("\nSynchronized book:")
        print("Best bid:", book.best_bid())
        print("Best ask:", book.best_ask())
        print("Spread:", book.spread())


if __name__ == "__main__":
    asyncio.run(listen_to_market())

    # print("Snapshot ID:", snapshot["lastUpdateId"])
    # print("Bid levels:", len(snapshot["bids"]))
    # print("Ask levels:", len(snapshot["asks"]))

# 1. open WebSocket
# 2. temporarily buffer incoming events
# 3. fetch REST snapshot
# 4. read snapshot.lastUpdateId
# 5. discard buffered events that are already older than snapshot
# 6. find the first event that bridges from snapshot into live updates
# 7. apply subsequent events in order
# 8. verify continuity as we go

# U  = first update ID in this event
# u  = final update ID in this event
# pu = previous event's final update ID