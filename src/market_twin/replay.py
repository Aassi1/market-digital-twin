import json
from pathlib import Path
from market_twin.market_data import populate_orderbook, apply_depth_event

def load_snapshot(session_dir):
    snapshot_path = Path(session_dir) / "snapshot.json"

    with open(snapshot_path, "r") as file:
        snapshot = json.load(file)

    return snapshot


def load_metadata(session_dir):
    metadata_path = Path(session_dir) / "metadata.json"

    with open (metadata_path, "r") as file:
        metadata = json.load(file)

    return metadata

def load_events(session_dir):
    events_path = Path(session_dir) / "events.jsonl"

    with open(events_path, "r") as file:
        for line in file:
            event = json.loads(line)
            yield event

def replay_session(session_dir):
    snapshot = load_snapshot(session_dir)
    book = populate_orderbook(snapshot)

    metadata = load_metadata(session_dir)
    bridge_u = metadata["bridge_u"]

    previous_u = None
    found_bridge = False

    for event in load_events(session_dir):
        if not found_bridge:
            if event["u"] == bridge_u:
                found_bridge = True
            else:
                continue
        if previous_u is None : 
            apply_depth_event(book, event)
            previous_u = event["u"]
            continue

        if event["pu"] != previous_u:
            raise ValueError("Sequence gap detected during replay")

        apply_depth_event(book, event)
        previous_u = event["u"]

    if not found_bridge:
        raise ValueError("Bridge event not found in events")

    return book


if __name__ == "__main__":
    import sys

    if len(sys.argv) != 2:
        print("usage: python -m market_twin.replay <session_dir>")
        sys.exit(1)

    book = replay_session(sys.argv[1])

    print("Replay complete")
    print("Best bid:", book.best_bid())
    print("Best ask:", book.best_ask())
    print("Spread:", book.spread())
    print("Mid price:", book.mid_price())
    print("Imbalance:", book.imbalance())
    print("Depth (5 levels): bid", book.bid_depth(5), "ask", book.ask_depth(5))
