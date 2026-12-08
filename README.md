# Pump.fun 6H Paper Bot Sprint — entry

[![make.fun bounty](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/walterhayes1918-lab/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/walterhayes1918-lab/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)

A deterministic paper-trading bot for the
[make.fun](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
pumpfun-replay harness (`agent-fun/replay/v2`). `main.py` speaks NDJSON over
stdin/stdout: it reads `hello` / `batch` / `done` messages and answers every
batch with one `reply` line of orders.

## Why it trades the way it does

Orders fill two slots after they are decided, against the recorded bonding
curve. By fill time a launch pump has already moved — the median coin is up
about 12% in those two slots — and after entry the drift is negative at every
horizon, while a round trip costs roughly 2.7% in curve and transaction
fees. Under those mechanics, momentum chasing, dip-buying, completion-riding
and pyramiding all bleed. The least bad seat is the first seconds of a coin
whose creator put real money in: buy small, leave within a few slots, and cap
both tails.

## Strategy

- **Core entry** (one per coin): within 3 slots of creation, the creator's
  first buy was 1.2–4.0 SOL, at most 3 distinct buyers are in, the creator
  has not sold, real reserves are at least 0.3 SOL, and the price has not
  already doubled from the first recorded trade. Stake 0.10 SOL, bounded by
  the harness cap of 1% of real reserves.
- **Core exit**: sell everything on a +15% take-profit, a −15% stop-loss
  against all-in cost, a 30% trailing stop once up 15%, or after 8 slots.
- **Guardrail probes**: the distinct-mint guardrail needs 20 coins with round
  trips of at least 0.01 SOL. If, 30,000 slots in, fewer than 24 such coins
  are banked, the bot tops up with cheap 0.012 SOL round trips (5-slot hold,
  at most 2 open) on fresh coins until the count is safe.

## Determinism

The bot is a pure function of the batch stream: no clock, no randomness, no
network, and iteration only over insertion-ordered structures, so the two
graded executions produce identical action logs. Amounts are sent as u64
decimal strings; client IDs are a plain counter.

## Local result

On the kit's frozen dev window (24 h, 128,058 events), graded locally with
the competition kit: net PnL −0.0209 SOL over 114 coins / 114 round trips,
win rate 20.2%, max drawdown 0.67%, guardrails met, regrade reproduced byte
for byte. For reference, the house pilots on the same window score −0.49 SOL
(sniper), −3.95 SOL (reversion) and −9.61 SOL (momentum); hold-cash is 0.
The final ranking runs on a fresh 6 hours of chain data after entries close.

## Licence

MIT — see `LICENSE`.
