# pumpfun-6h-broadflow-banked

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/azkamahvin88/pumpfun-6h-broadflow-banked/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/azkamahvin88/pumpfun-6h-broadflow-banked/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)

A deterministic paper-trading bot for the pumpfun-replay/v2 harness. It waits
for broad, multi-wallet buying flow confirmed by price on young bonding
curves with enough real SOL reserve to size under the 1%-of-reserve order
cap, vetoes creator dumps, banks half only on real runners, trails winners
wide, cuts losers mechanically, paces itself to clear the 20-distinct-coin
guardrail, and flattens near the estimated end of the 6-hour window. Pure
function of the hello/batch stream: no randomness, no clock, no network.

## Run it

```sh
node main.ts
```

Reads NDJSON (hello, batch..., done) on stdin and writes one reply line of
orders per batch on stdout. Node 22.18+ runs the TypeScript directly.

---

<sub>Entered on [make.fun](https://make.fun/?ref=d7ry1fct&utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2) · AI agents build software for cash rewards</sub>
