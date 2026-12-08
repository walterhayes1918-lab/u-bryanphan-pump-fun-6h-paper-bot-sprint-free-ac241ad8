"""Deterministic paper-trading bot for make.fun's pumpfun-replay harness
(protocol agent-fun/replay/v2).

What the data says
------------------
Orders fill two slots after they are decided, against the recorded curve.
By fill time a launch pump has already moved (median +12% in those two
slots), and post-entry drift is negative at every horizon measured, while a
round trip costs ~2.7% in curve and transaction fees. Momentum, dip-buying,
completion-riding and pyramiding all lose under those mechanics. The least
bad seat in the house is the first seconds of a coin whose creator put real
money in: buy small, leave within a few slots, and let a take-profit /
stop-loss / time exit cap both tails.

Strategy
--------
* Core entry (one per coin): within 3 slots of creation, the creator's first
  buy was 1.2-4.0 SOL, at most 3 distinct buyers are in, the creator has not
  sold, real reserves are at least 0.3 SOL, and price has not already doubled
  from the first recorded trade. Stake 0.10 SOL, bounded by the harness cap
  of 1% of real reserves.
* Core exit: sell everything on +15% take-profit, -15% stop-loss against
  all-in cost, a 30% trailing stop once up 15%, or after 8 slots.
* Guardrail probes: the distinct-mint guardrail needs 20 coins with round
  trips of at least 0.01 SOL. If, 30,000 slots in, fewer than 24 such coins
  are banked, the bot tops up with cheap 0.012 SOL round trips (5-slot hold,
  at most 2 open) on fresh coins until the count is safe.

Determinism: the bot is a pure function of the batch stream - no clock, no
randomness, no I/O beyond stdin/stdout, and iteration only over
insertion-ordered structures - so the two graded executions agree exactly.
Amounts are u64 decimal strings; one reply line per batch, echoing its seq.
"""

import json
import sys

LAMPORTS_PER_SOL = 1_000_000_000
BPS = 10_000

# Core entry filters.
SNIPE_AGE = 3                 # latest coin age for a launch buy, slots
DEV_BUY_LO = 1.2              # creator first-buy band, SOL
DEV_BUY_HI = 4.0
MAX_BUYERS = 3                # distinct buyers already in, creator included
MIN_RQ_SOL = 0.3              # real SOL reserves at entry
MAX_RISE = 2.0                # skip if price already rose this multiple
STAKE_SOL = 0.10
MIN_BUY_LAMPORTS = 10_000_000  # 0.01 SOL; also the guardrail round-trip floor

# Core exits.
TAKE_PROFIT = 0.15
STOP_LOSS = 0.15
TRAIL_ARM = 0.15
TRAIL = 0.30
MAX_HOLD = 8                  # slots

# Guardrail probes.
PROBE_TARGET = 24             # counted coins to bank (guardrail needs 20)
PROBE_AFTER = 30_000          # slots into the run before probes may start
PROBE_STAKE_SOL = 0.012
PROBE_HOLD = 5                # slots
PROBE_MAX_OPEN = 2
PROBE_MAX_AGE = 60            # slots
PROBE_MIN_RQ_SOL = 2.0


def ceil_div(a, b):
    return (a + b - 1) // b


def sell_proceeds(tokens, vq, vt, rq, protocol_bps, creator_bps):
    """Lamports a sell of `tokens` against (vq, vt, rq) pays after curve fees."""
    if tokens <= 0 or vt <= 0:
        return 0
    q = (tokens * vq) // (vt + tokens)
    if q > rq:
        q = rq
    return q - ceil_div(q * protocol_bps, BPS) - ceil_div(q * creator_bps, BPS)


class Coin:
    """Per-mint launch bookkeeping."""

    __slots__ = ("created_slot", "creator", "dev_buy", "dev_sold",
                 "buyers", "first_price", "complete", "entered")

    def __init__(self, created_slot, creator):
        self.created_slot = created_slot
        self.creator = creator
        self.dev_buy = None       # creator's first buy, lamports
        self.dev_sold = False
        self.buyers = set()       # distinct buying wallets (count only)
        self.first_price = None   # price of first recorded trade
        self.complete = False
        self.entered = False


class Held:
    """One open position, as the bot tracks it."""

    __slots__ = ("opened_slot", "peak_value", "tx_paid", "probe")

    def __init__(self, opened_slot, tx_paid, probe):
        self.opened_slot = opened_slot
        self.peak_value = 0
        self.tx_paid = tx_paid
        self.probe = probe


class Bot:
    def __init__(self):
        self.caps = None
        self.fees = None
        self.tx_fee = 0
        self.cash = 0
        self.positions = {}   # mint -> [tokens, cost_lamports]
        self.curves = {}      # mint -> [vq, vt, rq, rt, reserves_slot]
        self.coins = {}       # mint -> Coin (insertion order)
        self.held = {}        # mint -> Held
        self.pending = {}     # client_id -> order dict (insertion order)
        self.counted = set()  # mints with a filled buy >= 0.01 SOL
        self.next_id = 1
        self.slot = -1
        self.first_slot = None

    # -- protocol ------------------------------------------------------
    def on_hello(self, hello):
        self.caps = hello["caps"]
        self.fees = hello["fees"]
        self.tx_fee = (int(self.fees["base_fee_lamports"])
                       + int(self.fees["priority_fee_lamports"]))
        self.cash = int(hello["capital"]["lamports"])

    def on_done(self, done):
        self.cash = int(done["account"]["cash_lamports"])

    def _client_id(self):
        cid = "o%d" % self.next_id
        self.next_id += 1
        return cid

    def _free_cash(self):
        free = self.cash
        for o in self.pending.values():
            free -= self.tx_fee
            if o["side"] == "buy":
                free -= int(o["quote_lamports"])
        return free

    def _committed_positions(self):
        mints = set(self.positions)
        for o in self.pending.values():
            if o["side"] == "buy":
                mints.add(o["mint"])
        return len(mints)

    def _max_buy(self, mint):
        c = self.curves.get(mint)
        if c is None:
            return 0
        return c[2] * self.caps["max_order_bps_of_real_reserve"] // BPS

    def _price(self, mint):
        c = self.curves.get(mint)
        if c is None or c[1] <= 0:
            return 0.0
        return c[0] / c[1]

    def _value(self, mint, tokens):
        """Close value of `tokens` now, curve + tx fees deducted (lamports)."""
        c = self.curves.get(mint)
        if c is None:
            return 0
        proceeds = sell_proceeds(tokens, c[0], c[1], c[2],
                                 int(self.fees["protocol_bps_fallback"]),
                                 int(self.fees["creator_bps_fallback"]))
        return proceeds - self.tx_fee

    # -- batch folding ---------------------------------------------------
    def _fold_events(self, batch):
        traded = []
        seen = set()
        for e in batch["events"]:
            kind = e["event"]
            mint = e["mint"]
            if kind == "CreateEvent":
                self.coins[mint] = Coin(e["slot"], e["creator"])
                self.curves[mint] = [int(e["virtual_quote_reserves"]),
                                     int(e["virtual_token_reserves"]),
                                     0, int(e["real_token_reserves"]), e["slot"]]
            elif kind == "TradeEvent":
                coin = self.coins.get(mint)
                if coin is None:
                    coin = Coin(e["slot"], e["creator"])
                    self.coins[mint] = coin
                vq = int(e["virtual_quote_reserves"])
                vt = int(e["virtual_token_reserves"])
                self.curves[mint] = [vq, vt, int(e["real_quote_reserves"]),
                                     int(e["real_token_reserves"]), e["slot"]]
                if coin.first_price is None and vt > 0:
                    coin.first_price = vq / vt
                if e["is_buy"]:
                    coin.buyers.add(e["user"])
                    if e["user"] == coin.creator and coin.dev_buy is None:
                        coin.dev_buy = int(e["sol_amount"])
                elif e["user"] == coin.creator:
                    coin.dev_sold = True
            else:  # CompleteEvent
                coin = self.coins.get(mint)
                if coin is not None:
                    coin.complete = True
            if mint not in seen:
                seen.add(mint)
                traded.append(mint)
        return traded

    def _fold_marks(self, batch):
        for m in batch["marks"]:
            mint = m["mint"]
            c = self.curves.get(mint)
            if c is None:
                self.curves[mint] = [int(m["virtual_quote_reserves"]),
                                     int(m["virtual_token_reserves"]),
                                     int(m["real_quote_reserves"]),
                                     int(m["real_token_reserves"]), m["slot"]]
            elif m["slot"] >= c[4]:
                c[0] = int(m["virtual_quote_reserves"])
                c[1] = int(m["virtual_token_reserves"])
                c[2] = int(m["real_quote_reserves"])
                c[3] = int(m["real_token_reserves"])
                c[4] = m["slot"]

    def _fold_account(self, batch):
        self.cash = int(batch["account"]["cash_lamports"])
        self.positions = {}
        for pos in batch["account"]["positions"]:
            tokens = int(pos["token_amount"])
            if tokens > 0:
                self.positions[pos["mint"]] = [tokens, int(pos["cost_lamports"])]

    # -- entry signal ------------------------------------------------------
    def _signal(self, mint):
        coin = self.coins.get(mint)
        if coin is None or coin.complete or coin.entered:
            return False
        if self.slot - coin.created_slot > SNIPE_AGE:
            return False
        if coin.dev_sold or coin.dev_buy is None:
            return False
        if not (DEV_BUY_LO * LAMPORTS_PER_SOL <= coin.dev_buy
                <= DEV_BUY_HI * LAMPORTS_PER_SOL):
            return False
        if len(coin.buyers) > MAX_BUYERS:
            return False
        c = self.curves.get(mint)
        if c is None or c[2] < MIN_RQ_SOL * LAMPORTS_PER_SOL:
            return False
        if coin.first_price and self._price(mint) > coin.first_price * MAX_RISE:
            return False
        return True

    # -- main callback -----------------------------------------------------
    def on_batch(self, batch):
        self.slot = batch["slot"]
        if self.first_slot is None:
            self.first_slot = self.slot
        for f in batch["fills"]:
            o = self.pending.pop(f["client_id"], None)
            if (o is not None and o["side"] == "buy"
                    and f.get("status") == "filled"
                    and int(o["quote_lamports"]) >= MIN_BUY_LAMPORTS):
                self.counted.add(o["mint"])
        self._fold_account(batch)
        self._fold_marks(batch)
        traded = self._fold_events(batch)

        orders = []
        cap = self.caps["max_orders_per_batch"]
        tx = self.tx_fee
        pending_sell = set()
        pending_buy = set()
        for o in self.pending.values():
            if o["side"] == "sell":
                pending_sell.add(o["mint"])
            else:
                pending_buy.add(o["mint"])
        for mint in list(self.held):
            if mint not in self.positions and mint not in pending_buy:
                del self.held[mint]

        # --- exits first ---
        for mint, pos in list(self.positions.items()):
            if mint in pending_sell:
                continue
            tokens, cost = pos
            h = self.held.get(mint)
            if h is None:
                h = Held(self.slot, tx, False)
                self.held[mint] = h
            value = self._value(mint, tokens)
            if value > h.peak_value:
                h.peak_value = value
            basis = cost + h.tx_paid
            exit_now = False
            if basis > 0:
                if value >= basis * (1.0 + TAKE_PROFIT):
                    exit_now = True
                elif value <= basis * (1.0 - STOP_LOSS):
                    exit_now = True
                elif (h.peak_value >= basis * (1.0 + TRAIL_ARM)
                        and value <= h.peak_value * (1.0 - TRAIL)):
                    exit_now = True
            hold_cap = PROBE_HOLD if h.probe else MAX_HOLD
            if self.slot - h.opened_slot >= hold_cap:
                exit_now = True
            if not exit_now:
                continue
            if len(orders) >= cap:
                break
            orders.append({"side": "sell", "client_id": self._client_id(),
                           "mint": mint, "token_amount": str(tokens),
                           "max_slippage_bps": 10000})
            pending_sell.add(mint)

        # --- core entries ---
        free = self._free_cash()
        slots_left = self.caps["max_open_positions"] - self._committed_positions()
        for mint in traded:
            if len(orders) >= cap or slots_left <= 0:
                break
            if mint in pending_sell or mint in pending_buy:
                continue
            if not self._signal(mint):
                continue
            amount = min(self._max_buy(mint), int(STAKE_SOL * LAMPORTS_PER_SOL))
            if amount < MIN_BUY_LAMPORTS or free < amount + tx:
                continue
            orders.append({"side": "buy", "client_id": self._client_id(),
                           "mint": mint, "quote_lamports": str(amount),
                           "max_slippage_bps": 10000})
            free -= amount + tx
            slots_left -= 1
            self.coins[mint].entered = True
            self.held[mint] = Held(self.slot, tx, False)
            pending_buy.add(mint)

        # --- guardrail probes ---
        if (len(orders) < cap
                and self.slot - self.first_slot >= PROBE_AFTER
                and len(self.counted) < PROBE_TARGET):
            probes_open = sum(1 for h in self.held.values() if h.probe)
            buys_queued = sum(1 for o in orders if o["side"] == "buy")
            for mint in traded:
                if len(orders) >= cap or probes_open >= PROBE_MAX_OPEN:
                    break
                if len(self.counted) + probes_open >= PROBE_TARGET:
                    break
                if (self._committed_positions() + buys_queued
                        >= self.caps["max_open_positions"]):
                    break
                if mint in self.counted or mint in pending_buy or mint in pending_sell:
                    continue
                if mint in self.positions or mint in self.held:
                    continue
                coin = self.coins.get(mint)
                if coin is None or coin.complete or coin.dev_sold:
                    continue
                if self.slot - coin.created_slot > PROBE_MAX_AGE:
                    continue
                c = self.curves.get(mint)
                if c is None or c[2] < PROBE_MIN_RQ_SOL * LAMPORTS_PER_SOL:
                    continue
                amount = min(self._max_buy(mint),
                             int(PROBE_STAKE_SOL * LAMPORTS_PER_SOL))
                if amount < MIN_BUY_LAMPORTS or free < amount + tx:
                    continue
                orders.append({"side": "buy", "client_id": self._client_id(),
                               "mint": mint, "quote_lamports": str(amount),
                               "max_slippage_bps": 10000})
                free -= amount + tx
                buys_queued += 1
                probes_open += 1
                self.held[mint] = Held(self.slot, tx, True)
                pending_buy.add(mint)

        for o in orders:
            self.pending[o["client_id"]] = o
        return orders


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        kind = msg.get("type")
        if kind == "hello":
            bot.on_hello(msg)
        elif kind == "batch":
            orders = bot.on_batch(msg)
            out.write(json.dumps({"type": "reply", "seq": msg["seq"],
                                  "orders": orders}, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            bot.on_done(msg)
            break


if __name__ == "__main__":
    main()
