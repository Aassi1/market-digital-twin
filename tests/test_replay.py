import json
import pytest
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
        "bridge_index": 0,
        "bridge_u" : 105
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

def test_replay_raises_on_sequence_gap(tmp_path):
    snapshot = {
            "lastUpdateId": 100,
            "bids": [["100.5", "3"]],
            "asks": [["100.05", "3"]],
        }

    snapshot_path = tmp_path / "snapshot.json"

    with open(snapshot_path, "w") as file:
        json.dump(snapshot, file)

    # -------------------------
    # 2. Create fake metadata
    # -------------------------
    metadata = {
        "bridge_index": 0,
        "bridge_u" : 104
    }

    metadata_path = tmp_path / "metadata.json"

    with open(metadata_path, "w") as file:
        json.dump(metadata, file)

    # -------------------------
    # 3. Create fake events
    # -------------------------
    events = [
        {"U": 80,  "u": 90,  "pu": 79,  "b": [["100.5", "7"]], "a": []},  # line 0: stale
        {"U": 91,  "u": 95,  "pu": 90,  "b": [],               "a": []},  # line 1: stale
        {"U": 96,  "u": 99,  "pu": 95,  "b": [],               "a": []},  # line 2: stale
        {"U": 100, "u": 104, "pu": 99,  "b": [["101.0", "4"]],               "a": []},  # line 3: bridge
        {"U": 105, "u": 110, "pu": 107, "b": [],               "a": []},  # line 4: after bridge
    ]

    events_path = tmp_path / "events.jsonl"

    with open(events_path, "w") as file:
        for event in events:
            file.write(json.dumps(event))
            file.write("\n")

    # -------------------------
    # 4. Replay twice
    # -------------------------
    with pytest.raises(ValueError, match = "Sequence gap"): 
        replay_session(tmp_path)



def test_replay_skips_stale_events(tmp_path):
    snapshot = {
            "lastUpdateId": 100,
            "bids": [["100.5", "3"]],
            "asks": [["100.05", "3"]],
        }

    snapshot_path = tmp_path / "snapshot.json"

    with open(snapshot_path, "w") as file:
        json.dump(snapshot, file)

    # -------------------------
    # 2. Create fake metadata
    # -------------------------
    metadata = {
        "bridge_index": 0,
        "bridge_u" : 104
    }

    metadata_path = tmp_path / "metadata.json"

    with open(metadata_path, "w") as file:
        json.dump(metadata, file)

    # -------------------------
    # 3. Create fake events
    # -------------------------
    events = [
        {"U": 80,  "u": 90,  "pu": 79,  "b": [["100.5", "7"]], "a": []},  # line 0: stale
        {"U": 91,  "u": 95,  "pu": 90,  "b": [],               "a": []},  # line 1: stale
        {"U": 96,  "u": 99,  "pu": 95,  "b": [],               "a": []},  # line 2: stale
        {"U": 100, "u": 104, "pu": 99,  "b": [["101.0", "4"]],               "a": []},  # line 3: bridge
        {"U": 105, "u": 110, "pu": 104, "b": [],               "a": []},  # line 4: after bridge
    ]

    events_path = tmp_path / "events.jsonl"

    with open(events_path, "w") as file:
        for event in events:
            file.write(json.dumps(event))
            file.write("\n")

    # -------------------------
    # 4. Replay twice
    # -------------------------
    book = replay_session(tmp_path)

    # -------------------------
    # 5. Compare final states
    # -------------------------
    assert book.bids[100.5] == 3
    assert book.bids[101.0] == 4


def test_replay_raises_when_bridge_not_found(tmp_path):
    snapshot = {
            "lastUpdateId": 100,
            "bids": [["100.5", "3"]],
            "asks": [["100.05", "3"]],
        }

    snapshot_path = tmp_path / "snapshot.json"

    with open(snapshot_path, "w") as file:
        json.dump(snapshot, file)

    # -------------------------
    # 2. Create fake metadata
    # -------------------------
    metadata = {
        "bridge_index": 0,
        "bridge_u" : 999
    }

    metadata_path = tmp_path / "metadata.json"

    with open(metadata_path, "w") as file:
        json.dump(metadata, file)

    # -------------------------
    # 3. Create fake events
    # -------------------------
    events = [
        {"U": 80,  "u": 90,  "pu": 79,  "b": [["100.5", "7"]], "a": []},  # line 0: stale
        {"U": 91,  "u": 95,  "pu": 90,  "b": [],               "a": []},  # line 1: stale
        {"U": 96,  "u": 99,  "pu": 95,  "b": [],               "a": []},  # line 2: stale
        {"U": 100, "u": 104, "pu": 99,  "b": [["101.0", "4"]],               "a": []},  # line 3: bridge
        {"U": 105, "u": 110, "pu": 104, "b": [],               "a": []},  # line 4: after bridge
    ]

    events_path = tmp_path / "events.jsonl"

    with open(events_path, "w") as file:
        for event in events:
            file.write(json.dumps(event))
            file.write("\n")

    # -------------------------
    # 4. Replay twice
    # -------------------------
    with pytest.raises(ValueError, match = "Bridge event not found in events"): 
        replay_session(tmp_path)
