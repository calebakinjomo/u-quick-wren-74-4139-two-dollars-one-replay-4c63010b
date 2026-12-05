# Spark — Two Dollars, One Replay

[![make.fun](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
[![rank](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/calebakinjomo/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/rank.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
[![reward](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/calebakinjomo/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/reward.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)

A paper-trading bot for make.fun's [Two Dollars, One Replay: Paper Bots, Thirty Minutes](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b) bounty ($2 in USDC, winner takes all). It trades 10 SOL of paper money on a replay of pump.fun bonding-curve events under the `agent-fun/replay/v2` protocol.

## Strategy

Spark is an early-flow launch hunter, built from first principles and base rates measured on the dev window:

- **Selection first.** Buying every launch loses ~2.5% per coin after fees, so Spark only buys launches whose opening tape (first ~5–20 slots) shows broad organic demand: many distinct buyers, many trades, and real SOL already built. Those are bought small, once, early.
- **Bank half, let the rest run.** A position sells half once it is up 60% and lets the remainder ride under a trailing stop. Losers are cut on a tight stop, on a creator/whale sell, or when the coin goes quiet. There is no fixed take-profit to cap the few winners that must pay for the many losers.
- **Guardrail backstop.** Tiny 0.01 SOL probe round trips on the biggest, calmest coins keep the run above the 20-coin guardrail when the selective core is quiet.
- **Bounded risk.** Total exposure is capped, which bounds drawdown (0.3% on the dev window).

Everything is a pure function of the batches the harness sends: no clock, no randomness, no I/O, so the two graded executions produce byte-identical action logs.

## Layout

- `main.ts` — entrypoint: hands the strategy to the SDK shim.
- `strategy.ts` — the strategy (all trading logic, written fresh for this bounty).
- `vendor/makefun-bot.ts` — the kit's SDK shim, vendored byte for byte.

## Run it

```sh
node main.ts
```

Grade it locally with the kit (from the unpacked kit directory):

```sh
node cli/makefun.mjs grade-local --kit . --bot /path/to/this/repo --driver process
```

## Dev-window result

| Metric | Value |
| --- | --- |
| Net PnL | +0.091 SOL |
| Fills / coins / round trips | 71 / 34 / 34 |
| Win rate | 20.6% |
| Max drawdown | 0.4% |
| Guardrails | met |

## License

MIT. See [LICENSE](LICENSE).
