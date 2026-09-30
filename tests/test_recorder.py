import json

from market_twin.recorder import (
    initial_creation,
    dict_to_json,
    append_event,
    create_metadata,
    save_metadata,
)


def test_recorder_workflow(tmp_path, monkeypatch):
    # Keep test-created recordings inside pytest's temporary directory
    monkeypatch.chdir(tmp_path)

    session_dir = initial_creation(
        source="binance",
        symbol="btcusdt"
    )

    assert session_dir.exists()
    assert session_dir.is_dir()

    # ----- Snapshot -----

    snapshot = {
        "lastUpdateId": 100,
        "bids": [["100.00", "5"]],
        "asks": [["100.05", "3"]],
    }

    snapshot_path = dict_to_json(
        session_dir,
        snapshot
    )

    assert snapshot_path.exists()

    with open(snapshot_path, "r") as file:
        saved_snapshot = json.load(file)

    assert saved_snapshot == snapshot

    # ----- Metadata -----

    metadata = create_metadata(
        source="binance",
        symbol="btcusdt",
        market_type="futures",
        stream_type="depth"
    )

    metadata["snapshot_last_update_id"] = snapshot["lastUpdateId"]

    metadata_path = save_metadata(
        session_dir,
        metadata
    )

    assert metadata_path.exists()

    # ----- Events -----

    event_1 = {
        "U": 101,
        "u": 105,
        "pu": 100,
        "b": [["100.00", "4"]],
        "a": []
    }

    event_2 = {
        "U": 106,
        "u": 110,
        "pu": 105,
        "b": [],
        "a": [["100.05", "0"]]
    }

    append_event(
        session_dir,
        event_1,
        metadata
    )

    append_event(
        session_dir,
        event_2,
        metadata
    )

    events_path = session_dir / "events.jsonl"

    assert events_path.exists()

    with open(events_path, "r") as file:
        lines = file.readlines()

    assert len(lines) == 2

    saved_event_1 = json.loads(lines[0])
    saved_event_2 = json.loads(lines[1])

    assert saved_event_1 == event_1
    assert saved_event_2 == event_2

    assert metadata["event_count"] == 2