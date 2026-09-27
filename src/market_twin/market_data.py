import asyncio
import websockets
import json
import aiohttp
from orderbook import OrderBook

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

async def listen_to_market():
    URL = "wss://fstream.binance.com/ws/btcusdt@depth"

    async with websockets.connect(URL) as websocket:
        buffer = []

        buffer_task = asyncio.create_task(
            buffer_events(websocket, buffer)
        )

        snapshot = await fetch_snapshot()

        book = OrderBook()

        # Load REST snapshot into the book
        for price, quantity in snapshot["bids"]:
            price = float(price)
            quantity = float(quantity)
            book.update_bid(price, quantity)

        for price, quantity in snapshot["asks"]:
            price = float(price)
            quantity = float(quantity)
            book.update_ask(price, quantity)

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
        filtered_buffer = []

        # Remove events already covered by the snapshot
        for event in buffer:
            if event["u"] > last_update_id:
                filtered_buffer.append(event)

        bridge_index = None

        # Find the event that bridges snapshot -> live stream
        for i, event in enumerate(filtered_buffer):
            if event["U"] <= last_update_id + 1 <= event["u"]:
                bridge_index = i
                break

        if bridge_index is not None:
            relevant_events = filtered_buffer[bridge_index:]

            # Apply buffered events
            for event in relevant_events:
                for price, quantity in event["b"]:
                    price = float(price)
                    quantity = float(quantity)
                    book.update_bid(price, quantity)

                for price, quantity in event["a"]:
                    price = float(price)
                    quantity = float(quantity)
                    book.update_ask(price, quantity)

            # Save where our synchronized stream currently ends
            previous_u = relevant_events[-1]["u"]

            print("Snapshot ID:", last_update_id)
            print("Buffered events:", len(buffer))
            print("Relevant buffered events:", len(filtered_buffer))
            print("Bridge index:", bridge_index)

            print("\nSynchronized book:")
            print("Best bid:", book.best_bid())
            print("Best ask:", book.best_ask())
            print("Spread:", book.spread())

            # NOW transition into normal live processing
            while True:
                message = await websocket.recv()
                event = json.loads(message)

                # Make sure we haven't missed an event
                if event["pu"] != previous_u:
                    print("Sequence gap detected")
                    break

                for price, quantity in event["b"]:
                    price = float(price)
                    quantity = float(quantity)
                    book.update_bid(price, quantity)

                for price, quantity in event["a"]:
                    price = float(price)
                    quantity = float(quantity)
                    book.update_ask(price, quantity)

                previous_u = event["u"]

                print("\nLIVE")
                print("Best bid:", book.best_bid())
                print("Best ask:", book.best_ask())
                print("Spread:", book.spread())

        else:
            print("Could not find a bridge event.")

    # async with websockets.connect(URL) as websocket : 
    #     book = OrderBook()
    #     previous_u = None

    #     while True:
    #         message = await websocket.recv()

    #         data = json.loads(message)

    #         if previous_u is not None:
    #             if data["pu"] != previous_u:
    #                 print("Sequence gap detected")

    #         previous_u = data["u"]


            # print("Bids: " ,data["b"])
            # print("Asks: ", data["a"])

            # print("Best bid : ", book.best_bid())
            # print("Best ask : ", book.best_ask())
            # print("Spread : ", book.spread())


            # first update ID in this websocket event
            # print("U: ", data["U"])
            # # final update ID contained in this event
            # print("u: ", data["u"])
            # # final update ID for previous event
            # print("pu: ", data["pu"])
        

# if __name__ == "__main__":
    # asyncio.run(listen_to_market())
    # asyncio.run(fetch_snapshot())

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
