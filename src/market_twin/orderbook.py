class OrderBook():
    def __init__(self):
        self.bids = {}
        self.asks = {}

    def best_bid(self) :
        if not self.bids:
            return None
        return max(self.bids)


    def best_ask(self) : 
        if not self.asks:
            return None
        return min(self.asks)


    def spread(self) : 
        best_bid = self.best_bid()
        best_ask = self.best_ask()

        if best_bid is None or best_ask is None:
            return None

        return best_ask - best_bid

    def update_bid (self, price, quantity):
        if quantity > 0 : 
            self.bids[price] = quantity

        elif quantity == 0 and price in self.bids: 
            self.bids.pop(price)


    def update_ask(self, price, quantity):
        if quantity > 0 : 
            self.asks[price] = quantity

        elif quantity == 0 and price in self.asks:
            self.asks.pop(price)

    def mid_price(self) : 
        best_bid = self.best_bid()
        best_ask = self.best_ask()

        if best_bid is None or best_ask is None:
            return None
        
        mid_price_value = (best_bid + best_ask) / 2

        return mid_price_value

    def imbalance(self):
        best_bid = self.best_bid()
        best_ask = self.best_ask()

        if best_bid is None or best_ask is None:
            return None

        imbalance = (self.bids[best_bid] - self.asks[best_ask]) / (self.bids[best_bid] + self.asks[best_ask])

        return imbalance

    def bid_depth(self, levels):
        top_prices = sorted(self.bids, reverse=True)[:levels]

        return sum(self.bids[price] for price in top_prices)

    def ask_depth(self, levels):
        top_prices = sorted(self.asks)[:levels]

        return sum(self.asks[price] for price in top_prices)

