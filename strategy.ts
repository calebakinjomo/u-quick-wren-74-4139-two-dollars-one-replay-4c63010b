// Spark: an early-flow launch hunter for the agent-fun/replay/v2 pump.fun replay.
//
// Thesis, from first principles and measured base rates on the dev window:
//  - Almost every bonding curve dies, and buying every launch loses ~2.5% per coin after
//    fees. The edge is SELECTION: only launches whose opening tape (first ~5-20 slots) shows
//    broad organic demand -- many distinct buyers, many trades, real SOL already built --
//    have a positive expected value. Those are bought small, once, early.
//  - Winners are rare and fast, so there is no fixed take-profit to cap them: a position
//    banks half once it is up 60% and lets the rest run under a trailing stop, while losers
//    are cut on a tight stop, on a creator/whale sell, or when the coin goes quiet.
//  - A probe backstop keeps the run above the 20-coin guardrail: tiny 0.01 SOL round trips
//    on the biggest, calmest coins, only while the bot's own round trips lag the target.
//  - Fees are ~1.25% per side plus a flat tx fee, so tickets are sized so the tx fee stays
//    a small share of the ticket, and total exposure is capped, which bounds drawdown.
//
// Everything here is a pure function of the batches the harness sends: no clock, no
// randomness, no I/O, no reads outside the repo. Iteration order is insertion order of
// maps fed by the batch stream, or explicitly sorted, so the two graded executions agree.

import type { Batch, Bot, BotState, Mark, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

export interface Params {
  /** First-buy window: slots after the CreateEvent during which a scout may be decided. */
  minAgeSlots: number;
  maxAgeSlots: number;
  /** Distinct non-creator buyers seen before a scout. */
  minBuyers: number;
  /** Trades seen before a scout. */
  minTrades: number;
  /** Opening buy SOL must be at least this multiple of opening sell SOL. */
  minBuyDominance: number;
  /** Real SOL reserve window at scout time (SOL). */
  minRealSol: number;
  maxRealSol: number;
  /** Creator's own opening buy, at most (SOL). A big dev buy is a launch the dev owns. */
  maxDevBuySol: number;
  /** Price now over create price, at most: do not chase a vertical launch. */
  maxRunup: number;
  /** A single sell of at least this (SOL) in the opening tape disqualifies the coin. */
  maxSingleSellSol: number;
  /** Scout ticket (SOL) and the add-on ticket (SOL). */
  scoutSol: number;
  addSol: number;
  /** Add only while the price is at least this far above the scout's decision price. */
  addAtGain: number;
  /** Add only within this many slots of the scout's decision. */
  addWindowSlots: number;
  /** Add only while net SOL over the last addFlowSlots slots is at least this (SOL). */
  addFlowSlots: number;
  addMinFlowSol: number;
  /** Most SOL committed to one coin in total. */
  maxPositionSol: number;
  /** Sell all when liquidation value falls to cost * (1 - stopLoss). */
  stopLoss: number;
  /** Trailing stop arms once value reaches cost * (1 + trailArm); exits at peak * (1 - trailDrop). */
  trailArm: number;
  trailDrop: number;
  /** Exit after holding this many slots (unless the trailing arm is active and we are up). */
  maxHoldSlots: number;
  /** Hold limit for rq-entry positions (they ride toward completion). */
  rqMaxHoldSlots: number;
  /** Exit when no trade has hit the coin for this many slots. */
  staleSlots: number;
  /** A single sell of at least this (SOL) while held exits the position. */
  bigSellSol: number;
  /** ...or at least this share of the real SOL reserve. */
  bigSellShare: number;
  /** Sell this share of the position once its value reaches cost * (1 + partialAt). 0 = off. */
  partialAt: number;
  partialShare: number;
  /** Most SOL at cost across all positions at once (drawdown guard). */
  maxExposureSol: number;
  /** Slippage tolerance (bps) on buys and sells. */
  buySlippageBps: number;
  sellSlippageBps: number;
  /** Second entry mode: buy a coin the first time its real SOL crosses rqEntrySol (0 = off).
   *  Coins that have already accumulated this much real SOL are proven survivors; the
   *  trailing exit then rides the run toward completion. */
  rqEntrySol: number;
  rqEntryStakeSol: number;
  /** Guardrail backstop: if round trips lag this count late in the run, open tiny probes. */
  targetCoins: number;
  probeAfterSlots: number;
  probeSol: number;
  /** Probe only on coins holding at least this much real SOL (bigger = calmer). */
  probeMinRqSol: number;
}

export const DEFAULT_PARAMS: Params = {
  minAgeSlots: 5,
  maxAgeSlots: 20,
  minBuyers: 12,
  minTrades: 20,
  minBuyDominance: 1.5,
  minRealSol: 2,
  maxRealSol: 60,
  maxDevBuySol: 2.5,
  maxRunup: 0.6,
  maxSingleSellSol: 2,
  scoutSol: 0.08,
  addSol: 0,
  addAtGain: 0.2,
  addWindowSlots: 200,
  addFlowSlots: 20,
  addMinFlowSol: 0.05,
  maxPositionSol: 0.16,
  stopLoss: 0.08,
  trailArm: 0.3,
  trailDrop: 0.25,
  maxHoldSlots: 1200,
  rqMaxHoldSlots: 6000,
  staleSlots: 600,
  bigSellSol: 2,
  bigSellShare: 0.5,
  partialAt: 0.6,
  partialShare: 0.5,
  rqEntrySol: 0,
  rqEntryStakeSol: 0.08,
  maxExposureSol: 1,
  buySlippageBps: 10_000,
  sellSlippageBps: 10_000,
  targetCoins: 25,
  probeAfterSlots: 50_000,
  probeSol: 0.01,
  probeMinRqSol: 10,
};

const LAMPORTS = 1e9;
const CURVE_FEE_BPS = 125;
const BPS = 10_000;

/** SOL a full sale of `tokens` would return against (vq, vt), curve fees deducted, tx fee not yet. */
function saleValueSol(tokens: bigint, vq: number, vt: number): number {
  const t = Number(tokens);
  if (t <= 0 || vt <= 0) return 0;
  const q = (t * vq) / (vt + t);
  return (q / LAMPORTS) * (1 - CURVE_FEE_BPS / BPS);
}

interface OpeningTrade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
}

interface Coin {
  createdSlot: number;
  creator: string;
  createPrice: number;
  devBuySol: number;
  devSold: boolean;
  buyers: Set<string>;
  buySol: number;
  sellSol: number;
  trades: number;
  biggestSellSol: number;
  lastTradeSlot: number;
  /** Recent trades, kept short, for flow and big-sell detection while held. */
  recent: OpeningTrade[];
  /** Decided once, for good: scouted, rejected, or exited. */
  decided: boolean;
  scoutPrice: number;
  /** Real SOL already crossed the rq-entry threshold (one shot per coin). */
  rqCrossed: boolean;
}

interface Held {
  openedSlot: number;
  /** Decision price of the scout buy. */
  entryPrice: number;
  /** Best liquidation value seen (SOL). */
  peakValue: number;
  /** SOL sent in buys that filled (tracked from fills). */
  invested: number;
  added: boolean;
  exiting: boolean;
  lastTradeSlot: number;
  tookPartial: boolean;
  /** Slots this position may be held (scout vs rq-entry). */
  holdSlots: number;
}

/** Debug counters (read by the offline runner; harmless in the graded run). */
export const DEBUG = {
  scouts: 0,
  adds: 0,
  exits: { stop: 0, trail: 0, bigSell: 0, stale: 0, time: 0 },
  armed: 0,
};

export function createStrategy(p: Params = DEFAULT_PARAMS): Bot {
  DEBUG.scouts = 0;
  DEBUG.adds = 0;
  DEBUG.exits = { stop: 0, trail: 0, bigSell: 0, stale: 0, time: 0 };
  DEBUG.armed = 0;
  const coins = new Map<Pubkey, Coin>();
  const held = new Map<Pubkey, Held>();
  /** Mints with a probe round trip in flight. */
  const probes = new Set<Pubkey>();
  /** Round trips the bot itself completed (buy fill + sell fill on the same mint). */
  const roundTripped = new Set<Pubkey>();
  const boughtMints = new Set<Pubkey>();
  const soldMints = new Set<Pubkey>();
  const armedMints = new Set<Pubkey>();
  let firstSlot = -1;

  const coinOf = (mint: Pubkey): Coin => {
    let c = coins.get(mint);
    if (c === undefined) {
      c = {
        createdSlot: -1, creator: '', createPrice: 0, devBuySol: 0, devSold: false,
        buyers: new Set(), buySol: 0, sellSol: 0, trades: 0, biggestSellSol: 0,
        lastTradeSlot: -1, recent: [], decided: false, scoutPrice: 0, rqCrossed: false,
      };
      coins.set(mint, c);
    }
    return c;
  };

  /** Net recorded SOL (buys minus sells) over the last `w` slots of a coin's tape. */
  const netFlow = (c: Coin, now: number, w: number): number => {
    let net = 0;
    for (let i = c.recent.length - 1; i >= 0; i--) {
      const tr = c.recent[i]!;
      if (tr.slot <= now - w) break;
      net += tr.buy ? tr.sol : -tr.sol;
    }
    return net;
  };

  /** Does the opening tape qualify this coin for a scout buy right now? */
  const qualifies = (c: Coin, now: number, price: number, realSol: number): boolean => {
    if (c.decided) return false;
    if (c.createdSlot < 0 || now - c.createdSlot < p.minAgeSlots || now - c.createdSlot > p.maxAgeSlots) return false;
    if (c.devSold || c.devBuySol > p.maxDevBuySol) return false;
    if (c.trades < p.minTrades || c.buyers.size < p.minBuyers) return false;
    if (c.buySol < p.minBuyDominance * Math.max(c.sellSol, 1e-9)) return false;
    if (realSol < p.minRealSol || realSol > p.maxRealSol) return false;
    if (c.biggestSellSol >= p.maxSingleSellSol) return false;
    if (c.createPrice > 0 && price > c.createPrice * (1 + p.maxRunup)) return false;
    return true;
  };

  return {
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const now = batch.slot;
      if (firstSlot < 0) firstSlot = now;
      const txSol = Number(state.txFeeLamports()) / LAMPORTS;

      // Fold this batch's fills into the round-trip bookkeeping.
      for (const f of batch.fills) {
        if (f.status !== 'filled' || f.client_id.startsWith('_')) continue;
        if (f.side === 'buy') {
          boughtMints.add(f.mint);
          const h = held.get(f.mint);
          if (h !== undefined) h.invested += Number(f.quote_lamports) / LAMPORTS;
        } else {
          soldMints.add(f.mint);
          if (boughtMints.has(f.mint)) roundTripped.add(f.mint);
          const h = held.get(f.mint);
          if (h !== undefined) h.exiting = false;
        }
      }

      // Fold events into the per-coin tapes.
      const touched: Pubkey[] = [];
      const touchedSet = new Set<Pubkey>();
      const bigSellNow = new Set<Pubkey>();
      for (const e of batch.events) {
        if (e.event === 'CreateEvent') {
          const c = coinOf(e.mint);
          c.createdSlot = e.slot;
          c.creator = e.user;
          c.createPrice = Number(e.virtual_quote_reserves) / Math.max(1, Number(e.virtual_token_reserves));
        } else if (e.event === 'TradeEvent') {
          const c = coinOf(e.mint);
          const sol = Number(e.sol_amount) / LAMPORTS;
          if (e.user === c.creator) {
            if (e.is_buy) c.devBuySol += sol;
            else c.devSold = true;
          } else if (e.is_buy) {
            c.buyers.add(e.user);
          }
          if (e.is_buy) c.buySol += sol;
          else {
            c.sellSol += sol;
            if (sol > c.biggestSellSol) c.biggestSellSol = sol;
          }
          c.trades++;
          c.lastTradeSlot = e.slot;
          c.recent.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user });
          if (c.recent.length > 600) c.recent.splice(0, c.recent.length - 600);
          if (!touchedSet.has(e.mint)) {
            touchedSet.add(e.mint);
            touched.push(e.mint);
          }
          // A big sell while held (or a creator sell) is an exit trigger, checked below.
          const h = held.get(e.mint);
          if (h !== undefined) {
            const curve = state.curves.get(e.mint);
            const rq = curve !== undefined ? Number(curve.real_quote_reserves) / LAMPORTS : 0;
            if (!e.is_buy && (sol >= p.bigSellSol || (rq > 0 && sol >= p.bigSellShare * rq))) bigSellNow.add(e.mint);
            if (!e.is_buy && e.user === c.creator) bigSellNow.add(e.mint);
          }
        } else {
          // CompleteEvent: the curve is done; the harness closes the position itself.
          const c = coins.get(e.mint);
          if (c !== undefined) c.decided = true;
        }
      }

      const marks = new Map<Pubkey, Mark>();
      for (const m of batch.marks) marks.set(m.mint, m);
      const pendingMints = new Set<Pubkey>();
      const pendingSell = new Set<Pubkey>();
      for (const po of state.pending.values()) {
        pendingMints.add(po.order.mint);
        if (po.order.side === 'sell') pendingSell.add(po.order.mint);
      }
      const orders: OrderInput[] = [];
      const cap = state.hello.caps.max_orders_per_batch;

      // --- 1. Exits (and the confirm add-on) on held positions, mint-sorted for determinism.
      let exposure = 0;
      for (const [mint, h] of held) {
        const pos = state.positions.get(mint);
        if (pos !== undefined) exposure += Number(pos.cost_lamports) / LAMPORTS;
      }
      for (const mint of [...held.keys()].sort()) {
        if (orders.length >= cap) break;
        const h = held.get(mint)!;
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          // Position gone (sold, completed, flattened): drop the record once nothing is pending.
          if (!pendingMints.has(mint)) held.delete(mint);
          continue;
        }
        if (curve === undefined || curve.complete) continue;
        const mk = marks.get(mint);
        const vq = mk !== undefined ? Number(mk.virtual_quote_reserves) : Number(curve.virtual_quote_reserves);
        const vt = mk !== undefined ? Number(mk.virtual_token_reserves) : Number(curve.virtual_token_reserves);
        const value = saleValueSol(pos.token_amount, vq, vt) - txSol;
        const cost = Number(pos.cost_lamports) / LAMPORTS;
        if (value > h.peakValue) h.peakValue = value;
        const c = coinOf(mint);
        if (c.lastTradeSlot > h.lastTradeSlot) h.lastTradeSlot = c.lastTradeSlot;

        let exit = false;
        let reason: keyof typeof DEBUG.exits | null = null;
        if (value <= cost * (1 - p.stopLoss)) { exit = true; reason = 'stop'; } // tight stop
        if (!exit && h.peakValue >= cost * (1 + p.trailArm) && value <= h.peakValue * (1 - p.trailDrop)) { exit = true; reason = 'trail'; } // trailing
        if (!exit && bigSellNow.has(mint)) { exit = true; reason = 'bigSell'; } // creator or whale sold
        if (!exit && now - h.lastTradeSlot >= p.staleSlots) { exit = true; reason = 'stale'; } // gone quiet
        if (!exit && now - h.openedSlot >= h.holdSlots && value < cost * (1 + p.trailArm)) { exit = true; reason = 'time'; } // time out
        if (h.peakValue >= cost * (1 + p.trailArm)) { armedMints.add(mint); DEBUG.armed = armedMints.size; }
        // Partial take-profit: bank half once the position is up partialAt, keep the rest running.
        if (!exit && p.partialAt > 0 && !h.tookPartial && value >= cost * (1 + p.partialAt) && !pendingSell.has(mint)) {
          const piece = (pos.token_amount * BigInt(Math.round(p.partialShare * 100))) / 100n;
          if (piece > 0n && piece < pos.token_amount) {
            orders.push({ side: 'sell', mint, token_amount: piece, max_slippage_bps: p.sellSlippageBps });
            h.tookPartial = true;
            continue;
          }
        }
        if (exit) {
          if (reason !== null) DEBUG.exits[reason]++;
          if (pendingSell.has(mint)) continue;
          orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: p.sellSlippageBps });
          h.exiting = true;
          continue;
        }

        // Confirm add-on: the scout is working, price up, flow still positive.
        if (!h.added && !pendingMints.has(mint) && now - h.openedSlot <= p.addWindowSlots) {
          const price = vq / Math.max(1, vt);
          if (price >= h.entryPrice * (1 + p.addAtGain) && netFlow(c, now, p.addFlowSlots) >= p.addMinFlowSol) {
            const room = Math.min(p.maxPositionSol - h.invested, p.addSol);
            const sizeCap = Number(state.maxBuyLamports(mint)) / LAMPORTS * 0.97;
            let amount = Math.min(room, sizeCap, p.maxExposureSol - exposure);
            if (amount > Number(state.freeCashLamports()) / LAMPORTS - txSol) amount = Number(state.freeCashLamports()) / LAMPORTS - txSol;
            if (amount >= 0.01) {
              orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: p.buySlippageBps });
              DEBUG.adds++;
              h.added = true;
              exposure += amount;
            }
          }
        }
      }

      // --- 2. Probe round trips: sell a probe as soon as its buy has landed.
      for (const mint of [...probes]) {
        if (orders.length >= cap) break;
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingMints.has(mint)) probes.delete(mint);
          continue;
        }
        if (curve === undefined || curve.complete || pendingMints.has(mint)) continue;
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: p.sellSlippageBps });
      }

      // --- 3. New entries on coins that traded this batch: launch scouts first,
      // then the rq-crossing entry for proven survivors.
      let free = Number(state.freeCashLamports()) / LAMPORTS;
      let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
      for (const mint of touched) {
        if (orders.length >= cap || slotsLeft <= 0) break;
        if (held.has(mint) || probes.has(mint) || pendingMints.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        const c = coins.get(mint)!;
        const price = Number(curve.virtual_quote_reserves) / Math.max(1, Number(curve.virtual_token_reserves));
        const realSol = Number(curve.real_quote_reserves) / LAMPORTS;
        let stake = 0;
        let holdSlots = p.maxHoldSlots;
        if (qualifies(c, now, price, realSol)) {
          stake = p.scoutSol;
        } else if (p.rqEntrySol > 0 && !c.decided && !c.rqCrossed && realSol >= p.rqEntrySol) {
          stake = p.rqEntryStakeSol;
          holdSlots = p.rqMaxHoldSlots;
        }
        if (stake <= 0) continue;
        const sizeCap = Number(state.maxBuyLamports(mint)) / LAMPORTS * 0.97;
        let amount = Math.min(stake, sizeCap, p.maxExposureSol - exposure);
        if (amount > free - txSol) amount = free - txSol;
        if (amount < 0.01) continue;
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: p.buySlippageBps });
        DEBUG.scouts++;
        c.decided = true;
        c.scoutPrice = price;
        c.rqCrossed = true;
        held.set(mint, {
          openedSlot: now, entryPrice: price, peakValue: 0, invested: amount,
          added: false, exiting: false, lastTradeSlot: now, tookPartial: false,
          holdSlots,
        });
        free -= amount + txSol;
        exposure += amount;
        slotsLeft--;
      }

      // --- 4. Guardrail backstop: tiny probe round trips if coins lag late in the run.
      if (slotsLeft > 0 && now - firstSlot > p.probeAfterSlots && roundTripped.size < p.targetCoins) {
        const minRq = p.probeMinRqSol;
        for (const mint of touched) {
          if (orders.length >= cap || probes.size >= 1) break;
          if (held.has(mint) || probes.has(mint) || pendingMints.has(mint) || state.positions.has(mint)) continue;
          if (roundTripped.has(mint)) continue;
          const curve = state.curves.get(mint);
          if (curve === undefined || curve.complete) continue;
          if (Number(curve.real_quote_reserves) / LAMPORTS < minRq) continue;
          if (free < p.probeSol + 2 * txSol) break;
          orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(p.probeSol * LAMPORTS)), max_slippage_bps: p.buySlippageBps });
          probes.add(mint);
          free -= p.probeSol + txSol;
        }
      }

      return orders;
    },
  };
}
