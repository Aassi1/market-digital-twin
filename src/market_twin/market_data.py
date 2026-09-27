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

        await asyncio.sleep(1)

        last_update_id = snapshot["lastUpdateId"]
        filtered_buffer = []
        bridge_index = None

        for event in buffer:
            if event["u"] > last_update_id:
                filtered_buffer.append(event)

        print("Snapshot ID:", last_update_id)
        print("Buffered events:", len(buffer))
        print("Relevant buffered events:", len(filtered_buffer))

        buffer_task.cancel()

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

    #         for price,quantity in data["b"]:
    #             price = float(price)
    #             quantity = float(quantity)
    #             book.update_bid (price, quantity)

    #         for price, quantity in data["a"]:
    #             price = float(price)
    #             quantity = float(quantity)
    #             book.update_ask(price, quantity)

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
