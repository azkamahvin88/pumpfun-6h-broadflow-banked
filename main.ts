// Broad-flow breakout banker for pumpfun-replay/v2.
//
// Idea, in one breath: a pump.fun move worth paying 1.25%-a-side fees for is
// one that many distinct wallets are already buying together, confirmed by
// price, on a curve with enough real SOL reserve that the 1%-of-reserve order
// cap still allows a meaningful ticket. So this bot waits for breadth +
// confirmation (never snipes a create: real reserve starts at zero, so the
// cap would strangle size below the 0.01 SOL round-trip floor), sizes as
// large as the cap allows, banks profits in stages, and may re-enter a
// second wave after a cooldown if flow re-confirms. A pacing rule relaxes
// the flow gate if the 20-distinct-coin guardrail is falling behind the
// estimated 6-hour clock, and everything is flattened near the estimated end.
//
// Protocol (agent-fun/replay/v2): NDJSON in on stdin — one hello, then batch
// messages carrying events/marks/fills/account for a slot; one reply line per
// batch with our orders. Pure function of the input stream: no randomness,
// no clock, no network, sorted tie-breaks everywhere, so two runs of the
// same stream produce byte-identical replies.

type Json = Record<string, unknown>;

const LAMPORTS = 1_000_000_000;
const EST_WINDOW_SLOTS = 54_000; // 6h at ~2.5 slots/sec
const FLOW_WINDOW = 300; // slots of flow history judged for entry (~60s)
const MAX_POSITIONS = 5;
const MAX_ORDERS = 16;

interface TradeTick {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  creatorSell: boolean;
}

interface Coin {
  mint: string;
  creator: string;
  lastSlot: number;
  price: number; // lamports per raw token unit, from virtual reserves
  realReserveSol: number;
  ticks: TradeTick[];
  priceTrail: { slot: number; price: number }[];
  completed: boolean;
  createdSlot: number;
}

interface HeldMeta {
  firstSeenSlot: number;
  peakRatio: number;
  bankedHalf: boolean;
}

const coins = new Map<string, Coin>();
const heldMeta = new Map<string, HeldMeta>();
const pending = new Map<string, { mint: string; side: string }>();
const boughtMints = new Set<string>();
const wavesUsed = new Map<string, number>();
const lastExitSlot = new Map<string, number>();
let firstSlot = -1;
let orderCounter = 0;
let cashLamports = 0;

function num(v: unknown): number {
  const n = typeof v === "string" ? Number(v) : typeof v === "number" ? v : 0;
  return Number.isFinite(n) ? n : 0;
}

function coinFor(mint: string): Coin {
  let c = coins.get(mint);
  if (!c) {
    c = {
      mint,
      creator: "",
      lastSlot: 0,
      price: 0,
      realReserveSol: 0,
      ticks: [],
      priceTrail: [],
      completed: false,
      createdSlot: -1,
    };
    coins.set(mint, c);
  }
  return c;
}

function noteReserves(c: Coin, slot: number, vQuote: unknown, vToken: unknown, realQuote: unknown): void {
  const vt = num(vToken);
  const vq = num(vQuote);
  if (vt > 0 && vq > 0) {
    c.price = vq / vt;
    const trail = c.priceTrail;
    if (trail.length === 0 || trail[trail.length - 1].slot < slot) {
      trail.push({ slot, price: c.price });
      while (trail.length > 2 && trail[0].slot < slot - 900) trail.shift();
    } else {
      trail[trail.length - 1].price = c.price;
    }
  }
  const rq = num(realQuote);
  if (rq > 0) c.realReserveSol = rq / LAMPORTS;
  if (slot > c.lastSlot) c.lastSlot = slot;
}

function ingestEvent(ev: Json): void {
  const kind = ev.event;
  const mint = typeof ev.mint === "string" ? ev.mint : "";
  if (!mint) return;
  const slot = num(ev.slot);
  const c = coinFor(mint);
  if (kind === "CreateEvent") {
    c.creator = typeof ev.creator === "string" ? ev.creator : c.creator;
    c.createdSlot = slot;
    noteReserves(c, slot, ev.virtual_quote_reserves, ev.virtual_token_reserves, 0);
  } else if (kind === "TradeEvent") {
    if (typeof ev.creator === "string" && ev.creator) c.creator = ev.creator;
    noteReserves(c, slot, ev.virtual_quote_reserves, ev.virtual_token_reserves, ev.real_quote_reserves);
    const user = typeof ev.user === "string" ? ev.user : "";
    c.ticks.push({
      slot,
      buy: ev.is_buy === true,
      sol: num(ev.sol_amount) / LAMPORTS,
      user,
      creatorSell: ev.is_buy !== true && user !== "" && user === c.creator,
    });
    while (c.ticks.length > 0 && c.ticks[0].slot < slot - 600) c.ticks.shift();
    if (c.ticks.length > 600) c.ticks.splice(0, c.ticks.length - 600);
  } else if (kind === "CompleteEvent") {
    c.completed = true;
    c.lastSlot = slot;
  }
}

interface Flow {
  buys: number;
  sells: number;
  distinctBuyers: number;
  buySol: number;
  sellSol: number;
  creatorSold: boolean;
  priceChange: number; // fraction over the flow window
}

function flowOf(c: Coin, slot: number, window: number): Flow {
  let buys = 0;
  let sells = 0;
  let buySol = 0;
  let sellSol = 0;
  let creatorSold = false;
  const buyers = new Set<string>();
  for (const t of c.ticks) {
    if (t.slot < slot - window) continue;
    if (t.buy) {
      buys++;
      buySol += t.sol;
      if (t.user) buyers.add(t.user);
    } else {
      sells++;
      sellSol += t.sol;
      if (t.creatorSell) creatorSold = true;
    }
  }
  let base = 0;
  for (const p of c.priceTrail) {
    if (p.slot <= slot - window) base = p.price;
    else break;
  }
  if (!base && c.priceTrail.length > 0) base = c.priceTrail[0].price;
  const priceChange = base > 0 && c.price > 0 ? c.price / base - 1 : 0;
  return { buys, sells, distinctBuyers: buyers.size, buySol, sellSol, creatorSold, priceChange };
}

function pruneCoins(slot: number, held: Set<string>): void {
  if (coins.size <= 5000) return;
  const stale = [...coins.values()]
    .filter((c) => !held.has(c.mint) && c.lastSlot < slot - 3000)
    .sort((a, b) => a.lastSlot - b.lastSlot || (a.mint < b.mint ? -1 : 1));
  for (const c of stale.slice(0, coins.size - 4000)) coins.delete(c.mint);
}

interface PositionView {
  mint: string;
  tokens: bigint;
  costLamports: number;
}

function decide(batch: Json): Json[] {
  const slot = num(batch.slot);
  if (firstSlot < 0) firstSlot = slot;
  const progress = Math.min(1.2, Math.max(0, (slot - firstSlot) / EST_WINDOW_SLOTS));

  const account = (batch.account ?? {}) as Json;
  cashLamports = num(account.cash_lamports);
  const positions: PositionView[] = [];
  if (Array.isArray(account.positions)) {
    for (const raw of account.positions) {
      const p = raw as Json;
      if (typeof p.mint !== "string") continue;
      let tokens = 0n;
      try {
        tokens = BigInt(String(p.token_amount ?? "0"));
      } catch {
        tokens = 0n;
      }
      if (tokens > 0n) positions.push({ mint: p.mint, tokens, costLamports: num(p.cost_lamports) });
    }
  }
  const held = new Set(positions.map((p) => p.mint));
  for (const mint of [...heldMeta.keys()]) {
    if (!held.has(mint)) {
      heldMeta.delete(mint);
      lastExitSlot.set(mint, slot);
    }
  }

  const orders: Json[] = [];
  const pendingMints = new Set([...pending.values()].map((p) => p.mint));
  let fullExits = 0;

  // ---- exits first: mechanical, staged, no discretion ----
  for (const pos of positions) {
    const c = coins.get(pos.mint);
    if (!c || c.price <= 0 || pos.costLamports <= 0) continue;
    let meta = heldMeta.get(pos.mint);
    if (!meta) {
      meta = { firstSeenSlot: slot, peakRatio: 1, bankedHalf: false };
      heldMeta.set(pos.mint, meta);
    }
    const valueLamports = Number(pos.tokens) * c.price;
    const ratio = valueLamports / pos.costLamports;
    if (ratio > meta.peakRatio) meta.peakRatio = ratio;
    if (pendingMints.has(pos.mint) || orders.length >= MAX_ORDERS) continue;

    const age = slot - meta.firstSeenSlot;
    const flow = flowOf(c, slot, 75);
    let sellAll = false;
    let sellHalf = false;
    if (progress > 0.97) sellAll = true; // flatten before the estimated end
    else if (ratio <= 0.70) sellAll = true; // stop-loss
    else if (meta.peakRatio >= 1.6 && ratio <= meta.peakRatio * 0.72) sellAll = true; // let tail run, trail wide
    else if (flow.sellSol > Math.max(0.5, flow.buySol * 2.2) && ratio < 0.95) sellAll = true; // flow flip while red
    else if (age > 2400) sellAll = true; // hard time stop (~16 min)
    else if (age > 600 && ratio < 0.95) sellAll = true; // dead money out
    else if (ratio >= 2.5 && !meta.bankedHalf) sellHalf = true; // bank half only on a real runner
    if (sellAll || sellHalf) {
      const amount = sellAll ? pos.tokens : pos.tokens / 2n;
      if (amount <= 0n) continue;
      const id = `s${++orderCounter}`;
      orders.push({
        side: "sell",
        client_id: id,
        mint: pos.mint,
        token_amount: amount.toString(),
        max_slippage_bps: 1500,
      });
      pending.set(id, { mint: pos.mint, side: "sell" });
      pendingMints.add(pos.mint);
      if (sellAll) fullExits++;
      else meta.bankedHalf = true;
    }
  }

  // ---- entries: breadth + confirmation, sized to the reserve cap ----
  const openAfterExits = positions.length - fullExits;
  const distinct = boughtMints.size;
  // Pacing: aim to have ~28 distinct coins banked across the window so the
  // 20-coin guardrail is never in doubt; relax the gate in steps if behind.
  let relax = 0;
  const paceTarget = 28 * progress;
  if (distinct < paceTarget - 4) relax = 1;
  if (distinct < paceTarget - 9) relax = 2;
  if (progress > 0.75 && distinct < 22) relax = Math.max(relax, 2);
  if (progress > 0.88 && distinct < 21) relax = 3;

  const mayBuy = progress <= 0.94 || distinct < 20;
  if (mayBuy && openAfterExits < MAX_POSITIONS && orders.length < MAX_ORDERS) {
    const gates = [
      { minReserve: 2.5, minBuys: 9, minBuyers: 6, flowRatio: 2.0, minUp: 0.15, maxUp: 0.9 },
      { minReserve: 2, minBuys: 7, minBuyers: 5, flowRatio: 1.7, minUp: 0.08, maxUp: 0.9 },
      { minReserve: 3, minBuys: 6, minBuyers: 5, flowRatio: 1.8, minUp: 0.02, maxUp: 0.7 },
      { minReserve: 1.5, minBuys: 3, minBuyers: 2, flowRatio: 1.1, minUp: -0.05, maxUp: 1.2 },
    ][relax];

    interface Candidate {
      coin: Coin;
      score: number;
      sizeLamports: number;
    }
    const candidates: Candidate[] = [];
    for (const c of coins.values()) {
      if (c.completed || held.has(c.mint) || pendingMints.has(c.mint)) continue;
      if (slot - c.lastSlot > 25) continue; // stale tape
      if (c.realReserveSol < gates.minReserve || c.realReserveSol > 45) continue;
      if (relax === 0 && c.createdSlot >= 0 && slot - c.createdSlot > 1800) continue; // tail lives in young curves
      const waves = wavesUsed.get(c.mint) ?? 0;
      if (waves >= 2) continue;
      const exitedAt = lastExitSlot.get(c.mint);
      if (exitedAt !== undefined && slot - exitedAt < 300) continue; // wave cooldown
      const f = flowOf(c, slot, FLOW_WINDOW);
      if (f.creatorSold) continue; // creator dumping into the move: veto
      if (f.buys < gates.minBuys || f.distinctBuyers < gates.minBuyers) continue;
      if (f.buySol < Math.max(1.2, f.sellSol * gates.flowRatio)) continue;
      const minUp = waves === 1 ? Math.max(gates.minUp, 0.1) : gates.minUp;
      if (f.priceChange < minUp || f.priceChange > gates.maxUp) continue;
      // Size: as large as the 1%-of-real-reserve cap safely allows (0.95%),
      // capped at 0.8 SOL so five stops cannot threaten the drawdown guard.
      const sizeSol = Math.min(0.25, c.realReserveSol * 0.0095);
      if (sizeSol < 0.02) continue;
      const breadth = Math.min(f.distinctBuyers, 20) / 20;
      const flowEdge = Math.min(f.buySol / Math.max(f.sellSol, 0.05), 6) / 6;
      const sweetSpot = 1 - Math.min(Math.abs(f.priceChange - 0.3) / 0.6, 1);
      const capacity = Math.min(sizeSol / 0.25, 1);
      const score = breadth * 3 + flowEdge * 2 + sweetSpot * 2 + capacity * 1.5;
      candidates.push({ coin: c, score, sizeLamports: Math.floor(sizeSol * LAMPORTS) });
    }
    candidates.sort((a, b) => b.score - a.score || (a.coin.mint < b.coin.mint ? -1 : 1));

    let slotsFree = MAX_POSITIONS - openAfterExits;
    let spendable = cashLamports - 50_000_000; // keep 0.05 SOL cash buffer
    for (const cand of candidates) {
      if (slotsFree <= 0 || orders.length >= MAX_ORDERS) break;
      if (cand.sizeLamports > spendable) continue;
      const id = `b${++orderCounter}`;
      orders.push({
        side: "buy",
        client_id: id,
        mint: cand.coin.mint,
        quote_lamports: String(cand.sizeLamports),
        max_slippage_bps: 1200,
      });
      pending.set(id, { mint: cand.coin.mint, side: "buy" });
      spendable -= cand.sizeLamports;
      slotsFree--;
    }
  }

  pruneCoins(slot, held);
  return orders;
}

function handleLine(line: string): string | null {
  let msg: Json;
  try {
    msg = JSON.parse(line) as Json;
  } catch {
    return null;
  }
  if (msg.type === "hello") {
    const capital = (msg.capital ?? {}) as Json;
    cashLamports = num(capital.lamports);
    return null; // hello needs no reply; replies answer batches
  }
  if (msg.type === "done") return null;
  if (msg.type !== "batch") return null;

  if (Array.isArray(msg.fills)) {
    for (const raw of msg.fills) {
      const fill = raw as Json;
      const id = typeof fill.client_id === "string" ? fill.client_id : "";
      const known = pending.get(id);
      if (known) pending.delete(id);
      if (fill.status === "filled" && fill.side === "buy" && typeof fill.mint === "string") {
        boughtMints.add(fill.mint);
        wavesUsed.set(fill.mint, (wavesUsed.get(fill.mint) ?? 0) + 1);
      }
    }
  }
  if (Array.isArray(msg.events)) {
    for (const raw of msg.events) ingestEvent(raw as Json);
  }
  if (Array.isArray(msg.marks)) {
    for (const raw of msg.marks) {
      const mark = raw as Json;
      if (typeof mark.mint !== "string") continue;
      const c = coinFor(mark.mint);
      noteReserves(c, num(mark.slot), mark.virtual_quote_reserves, mark.virtual_token_reserves, mark.real_quote_reserves);
    }
  }
  const orders = decide(msg);
  return JSON.stringify({ type: "reply", seq: num(msg.seq), orders });
}

// ---- stdin/stdout plumbing: one JSON object per line, both ways ----
let buffer = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
  buffer += chunk;
  let idx = buffer.indexOf("\n");
  while (idx >= 0) {
    const line = buffer.slice(0, idx).trim();
    buffer = buffer.slice(idx + 1);
    if (line) {
      const reply = handleLine(line);
      if (reply) process.stdout.write(reply + "\n");
    }
    idx = buffer.indexOf("\n");
  }
});
process.stdin.on("end", () => {
  const line = buffer.trim();
  if (line) {
    const reply = handleLine(line);
    if (reply) process.stdout.write(reply + "\n");
  }
});
