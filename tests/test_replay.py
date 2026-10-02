import json

from market_twin.replay import replay_session


def test_replay_is_deterministic(tmp_path):
    # -------------------------
    # 1. Create fake snapshot
    # -------------------------
    snapshot = {
        "lastUpdateId": 100,
        "bids": [["100.00", "5"]],
        "asks": [["100.05", "3"]],
    }

    snapshot_path = tmp_path / "snapshot.json"

    with open(snapshot_path, "w") as file:
        json.dump(snapshot, file)

    # -------------------------
    # 2. Create fake metadata
    # -------------------------
    metadata = {
        "bridge_index": 0
    }

    metadata_path = tmp_path / "metadata.json"

    with open(metadata_path, "w") as file:
        json.dump(metadata, file)

    # -------------------------
    # 3. Create fake events
    # -------------------------
    events = [
        {
            "U": 101,
            "u": 105,
            "pu": 100,
            "b": [["100.00", "7"]],
            "a": []
        },
        {
            "U": 106,
            "u": 110,
            "pu": 105,
            "b": [],
            "a": [
                ["100.05", "0"],
                ["100.04", "2"]
            ]
        }
    ]

    events_path = tmp_path / "events.jsonl"

    with open(events_path, "w") as file:
        for event in events:
            file.write(json.dumps(event))
            file.write("\n")

    # -------------------------
    # 4. Replay twice
    # -------------------------
    book_1 = replay_session(tmp_path)
    book_2 = replay_session(tmp_path)

    # -------------------------
    # 5. Compare final states
    # -------------------------
    assert book_1.bids == book_2.bids
    assert book_1.asks == book_2.asks
    assert book_1.bids[100.00] == 7
    assert book_1.best_ask() == 100.04