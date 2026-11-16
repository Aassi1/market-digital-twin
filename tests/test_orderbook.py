from market_twin.orderbook import OrderBook
import pytest

def test_best_bid():
    book = OrderBook()

    book.bids = {
        100.00 : 2,
        99.99 : 3,
        99.98 : 4
    }

    assert book.best_bid() == 100.00

def test_best_ask():
    book = OrderBook()

    book.asks = {
        100.01: 2,
        100.02: 3,
        100.03: 5
    }

    assert book.best_ask() == 100.01

def test_spread():
    book = OrderBook()

    book.bids = {
        100.00 : 2,
        99.99 : 3,
        99.98 : 4
    }

    book.asks = {
        100.01: 2,
        100.02: 3,
        100.03: 5
    }

    assert book.spread() == pytest.approx(0.01)

def test_spread_when_one_is_None():
    book = OrderBook()

    book.asks = {
        100.01: 2,
        100.02: 3,
        100.03: 5
    }

    assert book.spread() is None
    
def test_update_bid():
    book = OrderBook()

    book.update_bid(100.00, 5)

    assert book.bids == {100.00: 5}

def test_update_bid_replaces_existing_quantity():
    book = OrderBook()

    book.bids = {
        100.00 : 5
    }

    book.update_bid(100.00, 8)

    assert book.bids[100.00] == 8

def test_update_bid_remove_when_quantity_zero():
    book = OrderBook()

    book.bids = {
        100.00 : 5
    }

    book.update_bid(100.00, 0)

    assert book.bids == {}

def test_update_ask():
    book = OrderBook()

    book.update_ask(100.01, 4)

    assert book.asks == {100.01: 4}


def test_update_ask_replaces_existing_quantity():
    book = OrderBook()

    book.asks = {
        100.02: 3
    }

    book.update_ask(100.02,4)

    assert book.asks[100.02] == 4


def test_update_ask_remove_when_quantity_is_zero():
    book = OrderBook()

    book.asks = {
        100.02 : 3
    }

    book.update_ask(100.02, 0)

    assert book.asks == {}

def test_best_bid_empty_book():
    book = OrderBook()

    assert book.best_bid() is None


def test_best_ask_empty_book():
    book = OrderBook()

    assert book.best_ask() is None

def test_mid_price():
    book = OrderBook()

    book.bids = {
        100.00 : 2,
    }

    book.asks = {
        100.01: 2,
    }

    assert book.mid_price() == pytest.approx(100.005)

def test_mid_price_no_bids():
    book = OrderBook()

    book.asks = {
        100.01: 2,
    }

    assert book.mid_price() is None


def test_mid_price_no_asks():
    book = OrderBook()

    book.bids = {
        100.02 : 3
    }

    assert book.mid_price() is None

def test_imbalance_pos():
    book = OrderBook()

    book.bids = {
        100.00 : 9
    }
    book.asks = {
        100.01 : 3
    }

    assert book.imbalance() == 0.5

def test_imbalance_neg():
    book = OrderBook()

    book.bids = {
        100.00 : 3
    }
    book.asks = {
        100.01 : 9
    }

    assert book.imbalance() == -0.5

def test_imbalance_neut():
    book = OrderBook()

    book.bids = {
        100.00 : 3
    }
    book.asks = {
        100.01 : 3
    }

    assert book.imbalance() == 0

def test_imbalance_no_bids():
    book = OrderBook()

    book.asks = {
        100.01 : 9
    }

    assert book.imbalance() is None
    
def test_imbalance_no_asks():
    book = OrderBook()

    book.bids = {
        100.00 : 9
    }

    assert book.imbalance() is None

def test_bid_depth_sums_highest_levels():
    book = OrderBook()

    book.bids = {
        100.00 : 2,
        99.99 : 5,
        99.98 : 4,
        99.95 : 10
    }

    assert book.bid_depth(3) == 11

def test_ask_depth_sums_lowest_levels():
    book = OrderBook()

    book.asks = {
        100.01 : 2,
        100.02 : 5,
        100.03 : 4,
        100.05 : 10
    }

    assert book.ask_depth(3) == 11

def test_depth_with_fewer_levels_than_requested():
    book = OrderBook()

    book.bids = {
        100.00 : 2,
        99.99 : 5
    }

    assert book.bid_depth(5) == 7

def test_depth_of_empty_side_is_zero():
    book = OrderBook()

    assert book.bid_depth(3) == 0
    assert book.ask_depth(3) == 0
