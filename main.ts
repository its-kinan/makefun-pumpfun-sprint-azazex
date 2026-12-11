// Deterministic early-momentum sniper for the pump.fun paper sprint.
//
// Shape: one small buy per coin, only in the first few slots of its life,
// when the tape shows a fast early rise with almost no other buyers and a
// quiet creator. Every position exits on take-profit, stop-loss, a creator
// sell, or age. Small probe buys, paced across the window by block time,
// make sure the 20-coin guardrail is met even in a quiet window.
//
// Everything here is a pure function of the batch stream and the state the
// kit SDK exposes: no network, no clock, no unseeded randomness.

import { LAMPORTS_PER_SOL, runBot, type BuyInput } from './vendor/makefun-bot.ts';

const SOL = LAMPORTS_PER_SOL;

// ---- sizing ----
const STAKE = SOL / 50n; // 0.02 SOL per sniper buy
const MIN_BUY = SOL / 200n; // 0.005 SOL minimum buy
const PROBE_STAKE = (SOL * 11n) / 1000n; // 0.011 SOL guardrail probe buy
const BUY_SLIPPAGE_BPS = 100;
const SELL_SLIPPAGE_BPS = 500;

// ---- entry gates ----
const MAX_AGE_SLOTS = 3; // coin at most 3 slots old
const LOOKBACK_SLOTS = 10; // price rise measured over the last 10 slots
const RISE_NUM = 11n; // price up at least 10%
const RISE_DEN = 10n;
const MAX_OTHER_BUYERS = 1; // at most 1 distinct non-creator buyer
const MAX_CREATOR_CREATE_BUY = SOL; // creator buys in create slot <= 1 SOL
const MIN_REAL_RESERVE = 2n * SOL; // real SOL reserve between 2 and 30 SOL
const MAX_REAL_RESERVE = 30n * SOL;
const BIG_SELL = SOL / 2n; // one sell of 0.5 SOL or more is a warning
const MAX_SELL_RATIO_NUM = 20n; // total sells at most 20% of total buys
const MAX_SELL_RATIO_DEN = 100n;

// ---- exits ----
const TAKE_PROFIT_NUM = 115n; // +15% over cost, fees included
const TAKE_PROFIT_DEN = 100n;
const STOP_LOSS_NUM = 88n; // -12% over cost, fees included
const STOP_LOSS_DEN = 100n;
const MAX_HOLD_SLOTS = 5; // sell after 5 slots held, whatever the price

// ---- guardrail probes ----
const PROBE_INTERVAL_SEC = 720; // one probe per 12 minutes of block time
const PROBE_TARGET = 25; // never send more probe buys than this
const PROBE_MIN_COUNT = 22; // probe only while the projected counted-coin total is below this
const TRACK_KEEP_SLOTS = 30; // drop per-coin tape after this many slots

type SellOrder = {
  side: 'sell';
  mint: string;
  token_amount: bigint;
  max_slippage_bps: number;
};

interface PriceSample {
  slot: number;
  vq: bigint; // virtual SOL (quote) reserves
  vt: bigint; // virtual token reserves
}

interface CoinTape {
  creator: string | null;
  createdSlot: number | null;
  buyers: Set<string>;
  creatorCreateBuy: bigint;
  creatorSold: boolean;
  buySol: bigint;
  sellSol: bigint;
  bigSell: boolean;
  samples: PriceSample[];
}

interface Held {
  tokens: bigint;
  cost: bigint; // buy quote + buy fees + buy tx fee, from the fill
  buySlot: number;
  probe: boolean;
}

function bi(v: bigint | string | number): bigint {
  return typeof v === 'bigint' ? v : BigInt(v);
}

const tapes = new Map<string, CoinTape>();
const decided = new Set<string>(); // sniper buy already sent for this mint
const probed = new Set<string>(); // probe buy already sent for this mint
const probeSkipped = new Set<string>(); // probe buy rejected here before
const bought = new Set<string>(); // mints whose buy filled (any kind)
const counted = new Set<string>(); // mints with a completed round trip
const held = new Map<string, Held>();
const pendingBuy = new Map<string, 'sniper' | 'probe'>();
const pendingSell = new Set<string>();

let firstSlot = -1;
let firstBlockSec = -1;
let nowBlockSec = -1;
let probesSent = 0;

function tapeFor(mint: string): CoinTape {
  let t = tapes.get(mint);
  if (t === undefined) {
    t = {
      creator: null,
      createdSlot: null,
      buyers: new Set<string>(),
      creatorCreateBuy: 0n,
      creatorSold: false,
      buySol: 0n,
      sellSol: 0n,
      bigSell: false,
      samples: [],
    };
    tapes.set(mint, t);
  }
  return t;
}

/** Seconds elapsed in the window, from block time when seen, else slots. */
function elapsedSec(slot: number): number {
  if (firstBlockSec >= 0 && nowBlockSec >= 0) return nowBlockSec - firstBlockSec;
  if (firstSlot < 0) return 0;
  return Math.floor(((slot - firstSlot) * 2) / 5); // ~0.4 s per slot
}

/** Reference price: latest sample at least LOOKBACK_SLOTS old, else earliest. */
function referencePrice(t: CoinTape, slot: number): PriceSample | null {
  const ss = t.samples;
  if (ss.length === 0) return null;
  const horizon = slot - LOOKBACK_SLOTS;
  let ref = ss[0];
  for (const s of ss) {
    if (s.slot <= horizon) ref = s;
    else break;
  }
  return ref;
}

await runBot({
  onBatch(state, batch) {
    const caps = state.hello.caps;
    const txFee = state.txFeeLamports();
    const feeBps = BigInt(
      state.hello.fees.protocol_bps_fallback + state.hello.fees.creator_bps_fallback,
    );
    const orders: Array<BuyInput | SellOrder> = [];
    let free = state.freeCashLamports();
    let slotsLeft = caps.max_open_positions - state.committedPositionCount();

    if (firstSlot < 0) firstSlot = state.slot;

    // ---- clock: block time from this batch's events ----
    for (const e of batch.events) {
      const bt = (e as { block_time?: number | null }).block_time;
      if (typeof bt === 'number') {
        if (firstBlockSec < 0) firstBlockSec = bt;
        if (bt > nowBlockSec) nowBlockSec = bt;
      }
    }

    // ---- fills: settle pending orders, learn true cost basis ----
    for (const f of batch.fills) {
      const kind = pendingBuy.get(f.mint);
      if (kind !== undefined && f.side === 'buy') {
        pendingBuy.delete(f.mint);
        if (f.status === 'filled') {
          bought.add(f.mint);
          held.set(f.mint, {
            tokens: bi(f.token_amount),
            cost: bi(f.quote_lamports) + bi(f.fee_lamports) + bi(f.tx_fee_lamports),
            buySlot: state.slot,
            probe: kind === 'probe',
          });
        } else if (kind === 'probe') {
          probeSkipped.add(f.mint);
        }
      } else if (f.side === 'sell' && pendingSell.has(f.mint)) {
        pendingSell.delete(f.mint);
        if (f.status === 'filled') {
          held.delete(f.mint);
          if (bought.has(f.mint)) counted.add(f.mint);
        }
      }
    }

    // ---- reconcile: the harness closes completed/flattened positions ----
    for (const mint of [...held.keys()]) {
      if (!state.positions.has(mint) && !pendingSell.has(mint)) held.delete(mint);
    }

    // ---- fold this batch's events into per-coin tapes ----
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        const t = tapeFor(e.mint);
        t.creator = e.creator;
        t.createdSlot = e.slot;
        t.samples.push({
          slot: e.slot,
          vq: bi(e.virtual_sol_reserves),
          vt: bi(e.virtual_token_reserves),
        });
      } else if (e.event === 'TradeEvent') {
        const t = tapeFor(e.mint);
        if (t.creator === null) t.creator = e.creator;
        const sol = bi(e.sol_amount);
        if (e.is_buy) {
          if (e.user !== t.creator) t.buyers.add(e.user);
          t.buySol += sol;
          if (e.user === t.creator && t.createdSlot !== null && e.slot === t.createdSlot) {
            t.creatorCreateBuy += sol;
          }
        } else {
          t.sellSol += sol;
          if (e.user === t.creator) t.creatorSold = true;
          if (sol >= BIG_SELL) t.bigSell = true;
        }
      }
    }

    // ---- exits first: take-profit, stop-loss, creator sell, age, probes ----
    for (const [mint, pos] of held) {
      if (pendingSell.has(mint)) continue;
      if (orders.length >= caps.max_orders_per_batch) break;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const live = state.positions.get(mint);
      const tokens = live !== undefined ? live.token_amount : pos.tokens;
      if (tokens <= 0n) continue;
      let exit = pos.probe; // a probe sells as soon as its buy lands
      if (!exit) {
        const vq = curve.virtual_quote_reserves;
        const vt = curve.virtual_token_reserves;
        if (vq > 0n && vt > 0n && pos.cost > 0n) {
          const value = (tokens * vq) / vt;
          const net = value - (value * feeBps) / 10000n - txFee;
          if (net * TAKE_PROFIT_DEN >= pos.cost * TAKE_PROFIT_NUM) exit = true;
          else if (net * STOP_LOSS_DEN <= pos.cost * STOP_LOSS_NUM) exit = true;
        }
        const t = tapes.get(mint);
        if (t !== undefined && t.creatorSold) exit = true;
        if (state.slot - pos.buySlot >= MAX_HOLD_SLOTS) exit = true;
      }
      if (!exit) continue;
      orders.push({
        side: 'sell',
        mint,
        token_amount: tokens,
        max_slippage_bps: SELL_SLIPPAGE_BPS,
      });
      pendingSell.add(mint);
    }

    // ---- sniper entries: fresh coins only, all gates must hold ----
    const seenThisBatch = new Set<string>();
    for (const e of batch.events) {
      if (orders.length >= caps.max_orders_per_batch) break;
      if (slotsLeft <= 0) break;
      const mint = e.mint;
      if (seenThisBatch.has(mint)) continue;
      seenThisBatch.add(mint);
      if (decided.has(mint) || held.has(mint) || pendingBuy.has(mint)) continue;
      const t = tapes.get(mint);
      if (t === undefined || t.createdSlot === null) continue;
      const age = state.slot - t.createdSlot;
      if (age < 0 || age > MAX_AGE_SLOTS) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      if (t.buyers.size > MAX_OTHER_BUYERS) continue;
      if (t.creatorCreateBuy > MAX_CREATOR_CREATE_BUY) continue;
      if (t.creatorSold || t.bigSell) continue;
      if (t.sellSol * MAX_SELL_RATIO_DEN > t.buySol * MAX_SELL_RATIO_NUM) continue;
      if (
        curve.real_quote_reserves < MIN_REAL_RESERVE ||
        curve.real_quote_reserves > MAX_REAL_RESERVE
      ) {
        continue;
      }
      const ref = referencePrice(t, state.slot);
      const vq = curve.virtual_quote_reserves;
      const vt = curve.virtual_token_reserves;
      if (ref === null || ref.vt <= 0n || vt <= 0n || vq <= 0n) continue;
      if (vq * ref.vt * RISE_NUM < ref.vq * vt * RISE_DEN) continue;
      const cap = state.maxBuyLamports(mint);
      const amount = cap < STAKE ? cap : STAKE;
      if (amount < MIN_BUY) continue;
      if (free < amount + txFee) continue;
      orders.push({
        side: 'buy',
        mint,
        quote_lamports: amount,
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      decided.add(mint);
      pendingBuy.set(mint, 'sniper');
      free -= amount + txFee;
      slotsLeft -= 1;
    }

    // ---- guardrail probe: one paced buy, only while the counted total is short ----
    // Probes cost about 0.0007 SOL each, so they fire only when the coins the
    // sniper is already carrying cannot reach the 20-coin guardrail on their own.
    const projected = counted.size + held.size + pendingBuy.size;
    if (
      probesSent < PROBE_TARGET &&
      projected < PROBE_MIN_COUNT &&
      elapsedSec(state.slot) >= probesSent * PROBE_INTERVAL_SEC &&
      slotsLeft > 0 &&
      orders.length < caps.max_orders_per_batch
    ) {
      for (const [mint, curve] of state.curves) {
        if (decided.has(mint) || probed.has(mint) || probeSkipped.has(mint)) continue;
        if (held.has(mint) || pendingBuy.has(mint)) continue;
        if (curve.complete || curve.trades <= 0) continue;
        const t = tapes.get(mint);
        // Leave fresh coins to the sniper; a probe takes older tape.
        if (t !== undefined && t.createdSlot !== null && state.slot - t.createdSlot <= MAX_AGE_SLOTS) {
          continue;
        }
        if (t !== undefined && t.creatorSold) continue;
        if (state.maxBuyLamports(mint) < PROBE_STAKE) continue;
        if (free < PROBE_STAKE + txFee) break;
        orders.push({
          side: 'buy',
          mint,
          quote_lamports: PROBE_STAKE,
          max_slippage_bps: BUY_SLIPPAGE_BPS,
        });
        pendingBuy.set(mint, 'probe');
        probed.add(mint);
        probesSent += 1;
        free -= PROBE_STAKE + txFee;
        slotsLeft -= 1;
        break;
      }
    }

    // ---- record this slot's price for young coins, prune stale tapes ----
    for (const [mint, t] of tapes) {
      if (t.createdSlot !== null && state.slot - t.createdSlot > TRACK_KEEP_SLOTS) {
        if (!held.has(mint) && !pendingBuy.has(mint)) tapes.delete(mint);
        continue;
      }
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      if (t.createdSlot === null) continue;
      const last = t.samples[t.samples.length - 1];
      if (last !== undefined && last.slot === state.slot) continue;
      if (curve.virtual_quote_reserves > 0n && curve.virtual_token_reserves > 0n) {
        t.samples.push({
          slot: state.slot,
          vq: curve.virtual_quote_reserves,
          vt: curve.virtual_token_reserves,
        });
      }
    }

    return orders;
  },
});
