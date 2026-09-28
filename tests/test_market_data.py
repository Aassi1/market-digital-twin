from market_twin.market_data import populate_orderbook, filter_stale_events, find_bridge_index, apply_depth_event
from market_twin.orderbook import OrderBook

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

    filtered_buffer = filter_stale_events(buffer, last_update_id)

    assert filtered_buffer == [
            {"u": 103},
            {"u": 110}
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
