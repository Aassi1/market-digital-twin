from market_twin.market_data import (
    populate_orderbook, 
    filter_stale_events, 
    find_bridge_index, 
    apply_depth_event,
    wait_for_bridge,
    apply_live_event,
    sync_from_buffer,
    run_session,
    SequenceGapError
)
from market_twin.orderbook import OrderBook
import asyncio
import json
import pytest

def test_populate_oderbook():
    snapshot = {
        "bids": [
            ["100.00", "2"],
            ["99.99", "3"]
        ],
        "asks": [
            ["100.01", "4"],
            ["100.02", "5"]
        ]
    }
    book = populate_orderbook(snapshot)

    assert book.best_ask() == 100.01
    assert book.best_bid() == 100.00
    assert book.bids[100.00] == 2.0


def test_filter_stale_events():
    last_update_id = 100

    buffer = [
        {"u": 95},
        {"u": 100},
        {"u": 103},
        {"u": 110},
    ]

    filtered_buffer = filter_stale_events(
        buffer,
        last_update_id
    )

    assert filtered_buffer == [
        {"u": 100},
        {"u": 103},
        {"u": 110},
    ]

def test_find_bridge_index():
    filtered_buffer = [
        {"U": 90, "u": 99},
        {"U": 98, "u": 103},
        {"U": 104, "u": 110},
    ]

    last_update_id = 100

    bridge_index = find_bridge_index(filtered_buffer, last_update_id)
    assert bridge_index == 1


def test_apply_depth_event():

    event = {
        "b": [
            ["100.00", "5"],
            ["99.99", "2"]
        ],
        "a": [
            ["100.01", "4"],
            ["100.02", "3"]
        ]
    }
    book = OrderBook()
    apply_depth_event(book, event)

    assert book.best_bid() == 100.00
    assert book.best_ask() == 100.01
    assert len(book.bids) == 2
    assert len(book.asks) == 2
    assert book.bids[100.00] == 5.0
    assert book.asks[100.01] == 4.0

def test_apply_depth_event_removes_zero_quantity():
    book = OrderBook()

    book.bids = {
        100.00 : 5.0
    }

    event = {
        "b": [
            ["100.00", "0"]
        ],
        "a": []
    }

    apply_depth_event(book, event)

    assert book.bids == {}
    
@pytest.mark.asyncio
async def test_waiting_for_bridge():
    buffer = [
        {
            "U": 90,
            "u": 99,
            "b": [],
            "a": [],
        },
        {
            "U": 104,
            "u": 110,
            "b": [["99.99", "2"]],
            "a": [["100.04", "3"]],
        },
    ]

    last_update_id = 100

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(
            wait_for_bridge(
                buffer,
                last_update_id
            ),
            timeout=0.05
        )


def test_reconstruct_book_from_snapshot_and_buffer():
    snapshot = {
        "lastUpdateId": 100,
        "bids": [["100.00", "5"]],
        "asks": [["100.05", "4"]],
    }

    buffer = [
        {"U": 90, "u": 99, "b": [], "a": []},
        {
            "U": 98,
            "u": 103,
            "b": [["100.00", "7"]],
            "a": [["100.05", "0"]],
        },
        {
            "U": 104,
            "u": 110,
            "b": [["99.99", "2"]],
            "a": [["100.04", "3"]],
        },
    ]

    book = populate_orderbook(snapshot)

    last_update_id = snapshot["lastUpdateId"]    

    filtered_buffer = filter_stale_events(buffer, last_update_id)

    bridge_index = find_bridge_index(filtered_buffer, last_update_id)

    relevant_events = filtered_buffer[bridge_index:]

    for event in relevant_events:
        apply_depth_event(book, event)

    assert book.best_bid() == 100.00
    assert book.best_ask() == 100.04
    assert book.bids[100.00] == 7

def test_apply_live_event_raises_on_sequence_gap():
    book = OrderBook()

    event = {"U": 111, "u": 115, "pu": 112, "b": [], "a": []}

    with pytest.raises(SequenceGapError):
        apply_live_event(book, event, previous_u=110)


def test_apply_live_event_returns_new_previous_u():
    book = OrderBook()

    event = {"U": 111, "u": 115, "pu": 110, "b": [["100.00", "3"]], "a": []}

    previous_u = apply_live_event(book, event, previous_u=110)

    assert previous_u == 115
    assert book.bids[100.00] == 3.0


def test_sync_from_buffer_raises_on_gap_inside_buffer():
    book = OrderBook()

    filtered_buffer = [
        {"U": 98, "u": 103, "pu": 97, "b": [], "a": []},    # bridge
        {"U": 104, "u": 110, "pu": 103, "b": [], "a": []},
        {"U": 115, "u": 120, "pu": 114, "b": [], "a": []},  # 111-114 missing
    ]

    with pytest.raises(SequenceGapError):
        sync_from_buffer(book, filtered_buffer, bridge_index=0)


class FakeWebSocket:
    """Hands out prepared events, then waits forever like a quiet stream."""

    def __init__(self, events):
        self.messages = [json.dumps(event) for event in events]

    async def recv(self):
        if self.messages:
            return self.messages.pop(0)

        await asyncio.Event().wait()


def read_session(recordings_dir):
    session_dir = next(recordings_dir.iterdir())

    with open(session_dir / "metadata.json") as file:
        metadata = json.load(file)

    with open(session_dir / "events.jsonl") as file:
        event_count = len(file.readlines())

    return metadata, event_count


@pytest.mark.asyncio
async def test_run_session_records_bridge_u_and_stops_on_gap(tmp_path, monkeypatch):
    # recorder writes to ./recordings, so run inside tmp_path
    monkeypatch.chdir(tmp_path)

    snapshot = {
        "lastUpdateId": 100,
        "bids": [["100.00", "5"]],
        "asks": [["100.05", "4"]],
    }

    events = [
        {"U": 90, "u": 99, "pu": 89, "b": [], "a": []},     # stale
        {"U": 98, "u": 103, "pu": 99, "b": [], "a": []},    # bridge
        {"U": 104, "u": 110, "pu": 103, "b": [], "a": []},
        {"U": 115, "u": 120, "pu": 114, "b": [], "a": []},  # gap
    ]

    async def fake_snapshot():
        return snapshot

    status = await asyncio.wait_for(
        run_session(FakeWebSocket(events), get_snapshot=fake_snapshot),
        timeout=5
    )

    metadata, event_count = read_session(tmp_path / "recordings")

    assert status == "sequence_gap"
    assert metadata["status"] == "sequence_gap"
    assert metadata["bridge_u"] == 103
    assert event_count == 4  # raw events recorded, including stale + gap


@pytest.mark.asyncio
async def test_run_session_reports_sync_failed(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    snapshot = {"lastUpdateId": 100, "bids": [], "asks": []}

    # Stream starts after the snapshot: there is a hole between them
    events = [
        {"U": 105, "u": 110, "pu": 104, "b": [], "a": []},
    ]

    async def fake_snapshot():
        return snapshot

    # U > lastUpdateId, so this event is never a bridge: every bridge
    # wait times out and the session gives up instead of guessing.
    status = await asyncio.wait_for(
        run_session(
            FakeWebSocket(events),
            get_snapshot=fake_snapshot,
            bridge_timeout=0.05
        ),
        timeout=5
    )

    metadata, _ = read_session(tmp_path / "recordings")

    assert status == "sync_failed"
    assert metadata["status"] == "sync_failed"
