import companyConnectionsData from "../data/company-connections.json";

function pruneMap(m: Map<any, any>, max = 1500) {
  while (m.size > max) {
    const firstKey = m.keys().next().value;
    if (firstKey === undefined) break;
    m.delete(firstKey);
  }
}

const CACHE = new Map<string, { ts: number; data: any }>();
const STALE_CACHE = new Map<string, { ts: number; data: any }>();
const INFLIGHT_SWR = new Map<string, Promise<any>>();
const INFLIGHT_COLD = new Map<string, Promise<any>>();

const getCached = (k: string, ttl = 45_000, bypass = false) => {
  if (bypass) return null;
  const h = CACHE.get(k);
  if (h && Date.now() - h.ts < ttl) return h.data;
  return null;
};
const getStaleCached = (k: string) => {
  const s = STALE_CACHE.get(k) || CACHE.get(k);
  return s && s.data != null ? s : null;
};
/** Stamp a cached payload as stale so it is never presented as live.
 * data_as_of/cached_at are when this payload was fetched, not now. */
function flagStalePayload(d: any, ts: number, kind: "stale_fallback" | "stale_revalidating") {
  if (d == null || typeof d !== "object" || Array.isArray(d) || d instanceof Map || d instanceof Set) return d;
  const cachedAt = new Date(ts).toISOString();
  return {
    ...d,
    stale: true,
    [kind]: true,
    cached_at: cachedAt,
    fetched_at: d.fetched_at || cachedAt,
    data_as_of: d.data_as_of || cachedAt,
    stale_age_ms: Math.max(0, Date.now() - ts),
  };
}
const setCached = (k: string, d: any) => {
  const now = Date.now();
  if (d != null && d !== false) {
    // fetched_at (assembly/fetch time) is kept distinct from updated_at,
    // which handlers set to the underlying data-as-of time where known.
    const stored = (typeof d === "object" && !Array.isArray(d) && !(d instanceof Map) && !(d instanceof Set) && !d.fetched_at)
      ? { ...d, fetched_at: new Date(now).toISOString() } : d;
    CACHE.delete(k);
    CACHE.set(k, { ts: now, data: stored });
    STALE_CACHE.delete(k);
    STALE_CACHE.set(k, { ts: now, data: stored });
    pruneMap(CACHE, 1500);
    pruneMap(STALE_CACHE, 1500);
    return stored;
  }
  // A failed refresh must not silently resurrect an ancient payload as if
  // it were current: return it only flagged stale, and only within 24h.
  const stale = STALE_CACHE.get(k);
  if (stale && stale.data != null && now - stale.ts <= 24 * 3600_000) {
    return flagStalePayload(stale.data, stale.ts, "stale_fallback");
  }
  CACHE.delete(k);
  CACHE.set(k, { ts: now, data: d });
  pruneMap(CACHE, 1500);
  return d;
};

/** Stale-While-Revalidating wrapper: returns fresh cache within TTL, revalidates stale cache in background, and falls back to last cached payload if upstream fails. */
async function withSWR<T>(k: string, ttl: number, bypass: boolean, loader: () => Promise<T>): Promise<T> {
  if (!bypass) {
    const fresh = getCached(k, ttl, false);
    if (fresh !== null) return fresh;
    const stale = getStaleCached(k);
    // Revalidate window capped at 2x TTL (was 6x: e.g. 36h for 6h peers).
    if (stale && stale.data != null && Date.now() - stale.ts < ttl * 2) {
      if (!INFLIGHT_SWR.has(k)) {
        const p = loader()
          .then((res) => setCached(k, res))
          .catch((err) => { console.warn("[SWR]", k, err?.message || err); })
          .finally(() => INFLIGHT_SWR.delete(k));
        INFLIGHT_SWR.set(k, p);
      }
      return flagStalePayload(stale.data, stale.ts, "stale_revalidating");
    }
    const cold = INFLIGHT_COLD.get(k);
    if (cold) return cold as Promise<T>;
  }
  const run = (async () => {
    try {
      const res = await loader();
      return setCached(k, res);
    } catch (err) {
      const stale = getStaleCached(k);
      // Flagged stale fallback only within 24h; older payloads are not
      // served at all rather than dressed up as current data.
      if (stale && stale.data != null && Date.now() - stale.ts <= 24 * 3600_000) {
        return flagStalePayload(stale.data, stale.ts, "stale_fallback");
      }
      throw err;
    }
  })();
  if (!bypass) {
    INFLIGHT_COLD.set(k, run);
    run.finally(() => {
      if (INFLIGHT_COLD.get(k) === run) INFLIGHT_COLD.delete(k);
    }).catch(() => {});
  }
  return run;
}

/** Bounded-concurrency map. Briefing scans used to fire every symbol's
 * full analyze (13+ upstream fetches each) at once; the burst rate-limited
 * Yahoo's crumb/QuoteSummary endpoints, fundamentals came back null for
 * every equity, checklist coverage fell to 2/7 and the Top 5 lists
 * filtered to empty (2026-12-18). Throttling keeps the burst survivable. */
async function mapLimit<T, R>(items: T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out: R[] = new Array(items.length);
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length) {
      const i = next++;
      out[i] = await fn(items[i]);
    }
  }));
  return out;
}
const sleepMs = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** NYSE full-day holidays (observed) + early closes, rule-based so it does
 * not expire. TSX holidays differ; this calendar is NYSE only and is
 * labelled as such. Returns {name, earlyClose} or null. */
function nyseHolidayEt(year: number, month: number, day: number): { name: string; earlyClose: boolean } | null {
  const dow = (y: number, m: number, d: number) => new Date(Date.UTC(y, m - 1, d)).getUTCDay();
  const nthWeekday = (y: number, m: number, wd: number, n: number) => {
    const first = dow(y, m, 1);
    return 1 + ((wd - first + 7) % 7) + (n - 1) * 7;
  };
  const lastWeekday = (y: number, m: number, wd: number) => {
    const lastDay = new Date(Date.UTC(y, m, 0)).getUTCDate();
    return lastDay - ((dow(y, m, lastDay) - wd + 7) % 7);
  };
  // Fixed-date holiday observed Fri before / Mon after when on a weekend.
  // Exception (NYSE Rule 7.2): when Jan 1 falls on Saturday (e.g. 2022, 2028),
  // Friday Dec 31 of the prior year is the last business day of the year and remains OPEN.
  const observed = (m: number, d: number): [number, number, number] => {
    const w = dow(year, m, d);
    if (w === 6 && !(m === 1 && d === 1)) {
      const t = new Date(Date.UTC(year, m - 1, d - 1));
      return [t.getUTCFullYear(), t.getUTCMonth() + 1, t.getUTCDate()];
    }
    if (w === 0) {
      const t = new Date(Date.UTC(year, m - 1, d + 1));
      return [t.getUTCFullYear(), t.getUTCMonth() + 1, t.getUTCDate()];
    }
    return [year, m, d];
  };
  const is = (m: number, d: number) => month === m && day === d;
  const fixed: [string, number, number][] = [
    ["New Year's Day", 1, 1], ["Juneteenth", 6, 19],
    ["Independence Day", 7, 4], ["Christmas Day", 12, 25],
  ];
  for (const [name, m, d] of fixed) {
    const [oy, om, od] = observed(m, d);
    if (oy === year && is(om, od)) return { name, earlyClose: false };
  }
  if (is(1, nthWeekday(year, 1, 1, 3))) return { name: "Martin Luther King Jr. Day", earlyClose: false };
  if (is(2, nthWeekday(year, 2, 1, 3))) return { name: "Washington's Birthday", earlyClose: false };
  // Good Friday via Easter computus (Anonymous Gregorian algorithm).
  const a = year % 19, b = Math.floor(year / 100), c = year % 100;
  const dd = Math.floor(b / 4), e = b % 4, f = Math.floor((b + 8) / 25);
  const g = Math.floor((b - f + 1) / 3), h = (19 * a + b - dd - g + 15) % 30;
  const i = Math.floor(c / 4), kk = c % 4, l = (32 + 2 * e + 2 * i - h - kk) % 7;
  const mm = Math.floor((a + 11 * h + 22 * l) / 451);
  const easterMonth = Math.floor((h + l - 7 * mm + 114) / 31);
  const easterDay = ((h + l - 7 * mm + 114) % 31) + 1;
  const gf = new Date(Date.UTC(year, easterMonth - 1, easterDay - 2));
  if (is(gf.getUTCMonth() + 1, gf.getUTCDate())) return { name: "Good Friday", earlyClose: false };
  if (is(5, lastWeekday(year, 5, 1))) return { name: "Memorial Day", earlyClose: false };
  if (is(9, nthWeekday(year, 9, 1, 1))) return { name: "Labor Day", earlyClose: false };
  if (is(11, nthWeekday(year, 11, 4, 4))) return { name: "Thanksgiving Day", earlyClose: false };
  // Early closes (13:00 ET): day after Thanksgiving, Dec 24, Jul 3 (weekdays).
  const wd = dow(year, month, day);
  if (wd >= 1 && wd <= 5) {
    if (is(11, nthWeekday(year, 11, 4, 4) + 1)) return { name: "Day after Thanksgiving", earlyClose: true };
    if (is(12, 24)) return { name: "Christmas Eve", earlyClose: true };
    if (is(7, 3)) return { name: "Independence Day (early close)", earlyClose: true };
  }
  return null;
}

function getMarketHoursET(nowIn?: Date) {
  const now = nowIn || new Date();
  const parts: Record<string, string> = {};
  try {
    new Intl.DateTimeFormat("en-US", {
      timeZone: "America/New_York",
      weekday: "short",
      month: "short",
      day: "numeric",
      // numeric month via a second format below (month:"short" is display)
      year: "numeric",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
    })
      .formatToParts(now)
      .forEach((p) => {
        parts[p.type] = p.value;
      });
  } catch {}
  const wk = parts.weekday || "Mon";
  let etMonth = 0, etDay = 0, etYear = 0;
  try {
    const np: Record<string, string> = {};
    new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", year: "numeric", month: "numeric", day: "numeric" })
      .formatToParts(now).forEach((p) => { np[p.type] = p.value; });
    etMonth = Number(np.month) || 0; etDay = Number(np.day) || 0; etYear = Number(np.year) || 0;
  } catch {}
  const holiday = etYear ? nyseHolidayEt(etYear, etMonth, etDay) : null;
  const hr = Number(parts.hour ?? now.getUTCHours()) % 24;
  const min = Number(parts.minute ?? now.getUTCMinutes());
  const mins = hr * 60 + min;
  const isWeekend = wk === "Sat" || wk === "Sun";
  let status = "Market Closed (Last Close)";
  let code = "CLOSED";
  const closeMins = holiday?.earlyClose ? 780 : 960; // 13:00 ET early close
  if (holiday && !holiday.earlyClose && !isWeekend) {
    status = `Market Closed (NYSE Holiday — ${holiday.name})`;
    code = "HOLIDAY";
  } else if (!isWeekend) {
    if (mins >= 570 && mins < closeMins) {
      status = holiday?.earlyClose ? `Market Open (Live, NYSE early close 1:00 PM ET — ${holiday.name})` : "Market Open (Live)";
      code = "OPEN";
    } else if (mins >= 240 && mins < 570) {
      status = "Pre-Market";
      code = "PRE";
    } else if (mins >= closeMins && mins < 1200) {
      status = holiday?.earlyClose ? "After-Hours (NYSE early close was 1:00 PM ET)" : "After-Hours";
      code = "POST";
    }
  }
  const hhmm = `${String(hr).padStart(2, "0")}:${String(min).padStart(2, "0")} ET`;
  const dateEt = parts.month && parts.day && parts.year ? `${parts.month} ${parts.day}, ${parts.year} ` : "";
  // updated_et is the wall clock when this was computed, NOT a quote time;
  // quote/data-as-of times are carried separately (quote_time/data_as_of).
  return { status, code, clock_et: `${dateEt}${hhmm}`, updated_et: `Updated ${dateEt}${hhmm}`, time_et: hhmm, date_et: dateEt.trim(), weekday: wk, is_open: code === "OPEN", holiday: holiday ? { name: holiday.name, early_close: holiday.earlyClose, calendar: "NYSE (TSX holidays differ)" } : null };
}

const cleanNum = (v: any, d = 2): number | null => {
  if (v == null || typeof v === "boolean" || (typeof v === "string" && v.trim() === "")) return null;
  const n = Number(v);
  return Number.isFinite(n) ? Number(n.toFixed(d)) : null;
};

/** Normalize sub-unit Yahoo quote currencies (GBp/GBX pence, ZAc cents, ILA agorot) to major currency units. */
function normalizeYahooSubunit(rawCurrency: any): { currency: string; div: number } {
  const raw = String(rawCurrency || "").trim();
  if (raw === "GBp" || raw === "GBX") return { currency: "GBP", div: 100 };
  if (raw === "ZAc") return { currency: "ZAR", div: 100 };
  if (raw === "ILA") return { currency: "ILS", div: 100 };
  return { currency: raw ? raw.toUpperCase() : "", div: 1 };
}

/** Calendar date (YYYY-MM-DD) in America/New_York for a timestamp (default now). */
function etDateYmd(tsMs = Date.now()): string {
  try {
    const parts: Record<string, string> = {};
    new Intl.DateTimeFormat("en-CA", { timeZone: "America/New_York", year: "numeric", month: "2-digit", day: "2-digit" })
      .formatToParts(new Date(tsMs)).forEach((x) => { parts[x.type] = x.value; });
    if (parts.year && parts.month && parts.day) return `${parts.year}-${parts.month}-${parts.day}`;
  } catch {}
  return new Date(tsMs).toISOString().slice(0, 10);
}

/** Calendar date (YYYY-MM-DD) in America/Toronto (audit P1-19: Toronto, not UTC). */
function torontoDateYmd(tsMs = Date.now()): string {
  try {
    const parts: Record<string, string> = {};
    new Intl.DateTimeFormat("en-CA", { timeZone: "America/Toronto", year: "numeric", month: "2-digit", day: "2-digit" })
      .formatToParts(new Date(tsMs)).forEach((x) => { parts[x.type] = x.value; });
    if (parts.year && parts.month && parts.day) return `${parts.year}-${parts.month}-${parts.day}`;
  } catch {}
  return etDateYmd(tsMs);
}

/** Display decimals that do not round penny/crypto prices to 0.00 (P1-27). */
function priceDecimals(v: number): number {
  const a = Math.abs(Number(v));
  return !Number.isFinite(a) || a >= 2 ? 2 : a >= 0.1 ? 4 : 6;
}

/** ~30-calendar-day change vs the close closest to 30 days before the last
 * bar (not simply the first bar of a "1mo" range). Null if no bar is within
 * 7 days of that target (P1-21). */
function monthChangeFromBars(bars: { date: string; close: number }[], price: number) {
  if (!bars.length || !(price > 0)) return { month_pct: null as number | null, month_base_date: null as string | null, month_span_days: null as number | null, month_pct_basis: "Unavailable — no price history for a ~30-day base close" };
  const lastMs = Date.parse(bars[bars.length - 1].date + "T00:00:00Z");
  const targetMs = lastMs - 30 * 86_400_000;
  let best: { date: string; close: number } | null = null, bestDiff = Infinity;
  for (const b of bars) {
    const ms = Date.parse(b.date + "T00:00:00Z");
    if (!Number.isFinite(ms) || !(b.close > 0)) continue;
    const diff = Math.abs(ms - targetMs);
    if (diff < bestDiff) { bestDiff = diff; best = b; }
  }
  if (!best || bestDiff > 7 * 86_400_000) return { month_pct: null, month_base_date: null, month_span_days: null, month_pct_basis: "Unavailable — no close within 7 days of 30 days ago in the fetched window" };
  const span = Math.round((lastMs - Date.parse(best.date + "T00:00:00Z")) / 86_400_000);
  return {
    month_pct: cleanNum(((price - best.close) / best.close) * 100, 2),
    month_base_date: best.date,
    month_span_days: span,
    month_pct_basis: `Current price vs close on ${best.date} (${span} calendar days before last bar; ~1 month)`,
  };
}

/** Single macro/futures tone formula shared by regime + futures board
 * (P1-21: the two used to disagree). eqAvg = mean ES/NQ/YM % change of the
 * inputs actually available; missing VIX is null, never a default 18. */
function macroTone(eqAvg: number | null, vix: number | null, inputs: string) {
  const basis = `Tone from ${inputs}${vix == null ? "; VIX unavailable (not defaulted)" : `; VIX ${vix}`}. Up: avg futures >= +0.2% and VIX < 24 (or VIX missing). Cautious: avg <= -0.2% or VIX >= 25.`;
  if (eqAvg == null && vix == null) return { tone: "Macro Tone Unavailable (futures & VIX missing)", badge_cls: "mixed", riskAdj: 0, tone_basis: basis };
  if ((eqAvg != null && eqAvg <= -0.2) || (vix != null && vix >= 25)) return { tone: "Macro Risk-Off — Futures Pulling Back / High Fear", badge_cls: "bear", riskAdj: -6, tone_basis: basis };
  if (eqAvg != null && eqAvg >= 0.2 && (vix == null || vix < 24)) return { tone: "Macro Risk-On — Futures Pointing Up", badge_cls: "bull", riskAdj: 3, tone_basis: basis };
  return { tone: "Mixed Macro Tape", badge_cls: "mixed", riskAdj: 0, tone_basis: basis };
}

const isCaListedSym = (sym: string) => /\.(TO|V|NE|CN)$/.test(String(sym || "").toUpperCase());

/**
 * Single analyst-consensus pipeline (audit P0-6). Every surface (analyze
 * fundamentals, yahoo_plus.analyst_plus, fair value, penny scan) must use
 * this resolver so they can never disagree. Priority, all fields from ONE
 * source (never mixed): 1) Yahoo QuoteSummary, 2) Nasdaq consensus,
 * 3) Nasdaq summary 1Y target, 4) headline wire PT (USD listings only).
 * Currency is verified against the listing currency: Nasdaq targets are
 * USD and are only used for USD listings (fetchers already refuse .TO);
 * a Yahoo target whose stated currency differs from the listing currency
 * is rejected; a headline "$" PT is never assumed to be CAD for .TO.
 * Median/strong-buy/strong-sell are real published values or null.
 */
function resolveAnalystConsensus(opts: {
  symbol: string; nativeCurrency: string; yq?: any; nqTgt?: any; nqFin?: any;
  newsPt?: number | null; price?: number | null;
}) {
  const { symbol, nativeCurrency, yq, nqTgt, nqFin, newsPt, price } = opts;
  const pos = (v: any) => (v != null && Number.isFinite(Number(v)) && Number(v) > 0 ? Number(v) : null);
  const cnt = (v: any) => (v != null && Number.isFinite(Number(v)) && Number(v) >= 0 ? Number(v) : null);
  const yqCur = String(yq?.analyst_plus?.currency || yq?.quote_summary?.currency || "").toUpperCase() || null;
  // Yahoo target for a Canadian listing is only trusted when Yahoo states
  // CAD (or states nothing but the quote currency is CAD); a stated USD
  // target beside a CAD quote is rejected rather than relabelled.
  const yqTarget = pos(yq?.analyst_plus?.target_mean ?? yq?.target_mean_price);
  const yqCurrencyOk = yqTarget != null && (!yqCur || yqCur === nativeCurrency);
  if (yqTarget != null && yqCurrencyOk) {
    const ap = yq.analyst_plus || {};
    return {
      target_mean: yqTarget,
      target_median: pos(ap.target_median),
      target_low: pos(ap.target_low ?? yq.target_low_price),
      target_high: pos(ap.target_high ?? yq.target_high_price),
      analyst_count: cnt(ap.analyst_count ?? yq.analyst_count),
      recommendation_key: ap.recommendation_key || yq.recommendation_key || null,
      recommendation_mean: ap.recommendation_mean ?? null,
      trend: Array.isArray(ap.trend) ? ap.trend : [],
      // Yahoo upgrade/downgrade price targets carry no currency field and
      // for TSX listings are USD-denominated (e.g. SHOP.TO PTs ~US$180
      // beside a CA$240 quote). Showing them as CAD would be wrong, so
      // PT values are suppressed for non-USD listings; firm/action/grade
      // (currency-free) are kept.
      upgrades: Array.isArray(ap.upgrades)
        ? ap.upgrades.map((u: any) => nativeCurrency === "USD"
          ? { ...u, pt_currency: "USD" }
          : { ...u, pt_current: null, pt_prior: null, pt_currency: null, pt_note: "Price target suppressed: Yahoo does not state its currency for this listing (values are USD-denominated for TSX names)" })
        : [],
      consensus_label: ap.recommendation_key || yq.recommendation_key || null,
      source: "Yahoo Finance Analyst Consensus",
      currency: yqCur || nativeCurrency,
      currency_verified: Boolean(yqCur),
    };
  }
  const nqTarget = nativeCurrency === "USD" ? pos(nqTgt?.target_mean) : null;
  if (nqTarget != null) {
    const buy = cnt(nqTgt.buy), hold = cnt(nqTgt.hold), sell = cnt(nqTgt.sell);
    const haveVotes = buy != null && hold != null && sell != null;
    return {
      target_mean: nqTarget,
      target_median: null, // Nasdaq publishes a mean only; median is not the mean
      target_low: pos(nqTgt.target_low),
      target_high: pos(nqTgt.target_high),
      analyst_count: haveVotes ? buy + hold + sell : null,
      recommendation_key: null, // vote counts shown as-is; no invented rating label
      recommendation_mean: null,
      // Nasdaq does not split strong buy/sell: null, never 0.
      trend: haveVotes ? [{ period: "0m", strongBuy: null, buy, hold, sell, strongSell: null }] : [],
      upgrades: [],
      consensus_label: haveVotes ? `${buy} Buy / ${hold} Hold / ${sell} Sell` : null,
      source: "Nasdaq Analyst Consensus",
      currency: "USD",
      currency_verified: true,
    };
  }
  const nqFinTarget = nativeCurrency === "USD" ? pos(nqFin?.target_mean_price) : null;
  if (nqFinTarget != null) {
    return {
      target_mean: nqFinTarget, target_median: null, target_low: null, target_high: null,
      analyst_count: null, recommendation_key: null, recommendation_mean: null,
      trend: [], upgrades: [], consensus_label: null,
      source: "Nasdaq 1Y Target Estimate", currency: "USD", currency_verified: true,
    };
  }
  const wirePt = pos(newsPt);
  if (wirePt != null && nativeCurrency === "USD" && !isCaListedSym(symbol)
    && (!price || (wirePt > price * 0.5 && wirePt < price * 3.5))) {
    return {
      target_mean: wirePt, target_median: null, target_low: null, target_high: null,
      analyst_count: null, recommendation_key: null, recommendation_mean: null,
      trend: [], upgrades: [], consensus_label: null,
      source: "Live Analyst Wire (headline price target, USD)",
      currency: "USD", currency_verified: false,
    };
  }
  return {
    target_mean: null, target_median: null, target_low: null, target_high: null,
    analyst_count: null, recommendation_key: null, recommendation_mean: null,
    trend: [], upgrades: [], consensus_label: null,
    source: "Analyst target unavailable", currency: nativeCurrency, currency_verified: false,
  };
}

/**
 * Date-filtered open-market insider period counts (audit P0-4).
 * 3M = trailing 90 days, 12M = trailing 365 days, by transaction date,
 * non-derivative Form 4 codes P/S only. A period returns null when the
 * fetched filings do not cover the whole window (incomplete sample),
 * never a partial count dressed up as a period total.
 */
function insiderPeriodCounts(txns: any[], coverage: { complete_3m?: boolean; complete_12m?: boolean } = {}, nowMs = Date.now()) {
  const inWin = (t: any, days: number) => {
    if (t.is_derivative || (t.code !== "P" && t.code !== "S")) return false;
    const ts = Date.parse(String(t.tx_date || t.file_date || ""));
    return Number.isFinite(ts) && ts >= nowMs - days * 86_400_000 && ts <= nowMs + 86_400_000;
  };
  const count = (days: number, code: string) => txns.filter((t) => t.code === code && inWin(t, days)).length;
  return {
    buys_3m: coverage.complete_3m ? count(90, "P") : null,
    sells_3m: coverage.complete_3m ? count(90, "S") : null,
    buys_12m: coverage.complete_12m ? count(365, "P") : null,
    sells_12m: coverage.complete_12m ? count(365, "S") : null,
  };
}

/**
 * Amendment dedupe (audit P0-4): a Form 4/A restates the original filing
 * for the same issuer + reporting owner(s) + period of report, so the
 * original's transactions are dropped when an amendment exists; exact
 * duplicate rows (same owner/date/code/shares/price) are also collapsed,
 * keeping the latest filing. Without this, amended trades double-count.
 */
function dedupeForm4Txns(txns: any[]): any[] {
  const amendedGroups = new Set<string>();
  for (const t of txns) {
    if (String(t.form_type || "").toUpperCase() === "4/A") {
      amendedGroups.add(`${t.issuer_cik || t.symbol}|${String(t.insider || "").toUpperCase()}|${t.period_of_report || t.tx_date}`);
    }
  }
  const seen = new Map<string, any>();
  for (const t of txns) {
    const group = `${t.issuer_cik || t.symbol}|${String(t.insider || "").toUpperCase()}|${t.period_of_report || t.tx_date}`;
    if (amendedGroups.has(group) && String(t.form_type || "").toUpperCase() !== "4/A") continue;
    const key = [group, t.code, t.tx_date, t.shares, t.price, t.ownership, t.is_derivative ? "D" : "N"].join("|");
    const prev = seen.get(key);
    if (!prev || String(t.file_date || "") >= String(prev.file_date || "")) seen.set(key, t);
  }
  return Array.from(seen.values());
}

/**
 * Resolve insider period counts from the available sources, labelled by
 * actual period (audit P0-4): Nasdaq published 3M/12M aggregates first,
 * then complete date-filtered SEC Form 4 counts. Yahoo net-share-purchase
 * activity is a 6M figure and is reported only as 6M — never relabelled
 * as 3M or 12M.
 */
function resolveInsiderCounts(nqIns: any, secIns: any, yq: any) {
  const y6 = yq?.net_insider_6m || null;
  const base = {
    buys_6m: y6 ? (y6.buy_count ?? null) : null,
    sells_6m: y6 ? (y6.sell_count ?? null) : null,
    period_6m_source: y6 ? "Yahoo Finance net share purchase activity (6M)" : null,
  };
  if (nqIns && (nqIns.buys_3m != null || nqIns.buys_12m != null)) {
    return {
      ...base,
      buys_3m: nqIns.buys_3m ?? null, sells_3m: nqIns.sells_3m ?? null,
      buys_12m: nqIns.buys_12m ?? null, sells_12m: nqIns.sells_12m ?? null,
      counts_source: "Nasdaq Insider Trades (published 3M/12M open-market counts)",
      counts_note: "3M = trailing 3 months, 12M = trailing 12 months (Nasdaq aggregates).",
    };
  }
  if (secIns?.period_counts && (secIns.period_counts.buys_3m != null || secIns.period_counts.buys_12m != null)) {
    return {
      ...base, ...secIns.period_counts,
      counts_source: "SEC EDGAR Form 4 (date-filtered, amendments deduped)",
      counts_note: "3M = trailing 90 days, 12M = trailing 365 days by transaction date; null where filing coverage is incomplete.",
    };
  }
  return {
    ...base, buys_3m: null, sells_3m: null, buys_12m: null, sells_12m: null,
    counts_source: y6 ? "Yahoo Finance (6M only — no 3M/12M source available)" : null,
    counts_note: y6
      ? "Only Yahoo 6M net insider activity is available; it is shown as 6M, not relabelled 3M/12M."
      : "Insider period counts unavailable from Nasdaq/SEC/Yahoo right now.",
  };
}

const SYM_ALIASES: Record<string, string> = {
  BTC: "BTC-USD", BITCOIN: "BTC-USD",
  ETH: "ETH-USD", ETHEREUM: "ETH-USD",
  SOL: "SOL-USD", SOLANA: "SOL-USD",
  LINK: "LINK-USD", AVAX: "AVAX-USD",
  GOLD: "GC=F", OIL: "CL=F", CRUDE: "CL=F", SILVER: "SI=F",
  COPPER: "HG=F", NATGAS: "NG=F", GAS: "NG=F",
  SP500: "^GSPC", SPX: "^GSPC", VIX: "^VIX",
  ES: "ES=F", SPY_FUT: "ES=F", NQ: "NQ=F", NASDAQ: "NQ=F",
  YM: "YM=F", DOW: "YM=F", RTY: "RTY=F", RUSSELL: "RTY=F",
  ZB: "ZB=F", BONDS: "ZB=F", BTCFUT: "BTC=F",
  CAD: "CAD=X", USDCAD: "CAD=X", "USD/CAD": "CAD=X", LOONIE: "CAD=X",
  SHOPIFY: "SHOP.TO", ENBRIDGE: "ENB.TO", ROYAL: "RY.TO",
  PEPSI: "PEP", VERIZON: "VZ", REALTY: "O", EMERA: "EMA.TO",
  PEMBINA: "PPL.TO", SUNLIFE: "SLF.TO", CHEVRON: "CVX",
};

const FUTURES_CONTRACTS = [
  { symbol: "ES=F", name: "S&P 500 E-Mini", group: "Equity Index Futures", unit: "pts" },
  { symbol: "NQ=F", name: "Nasdaq 100 E-Mini", group: "Equity Index Futures", unit: "pts" },
  { symbol: "YM=F", name: "Dow Jones Futures", group: "Equity Index Futures", unit: "pts" },
  { symbol: "RTY=F", name: "Russell 2000 Futures", group: "Equity Index Futures", unit: "pts" },
  { symbol: "^VIX", name: "CBOE VIX Fear Index", group: "Volatility & Rates", unit: "idx" },
  { symbol: "ZB=F", name: "US 30Y Treasury Bond", group: "Volatility & Rates", unit: "pts" },
  { symbol: "GC=F", name: "Gold Futures (COMEX)", group: "Metals & Energy Futures", unit: "$/oz" },
  { symbol: "SI=F", name: "Silver Futures (COMEX)", group: "Metals & Energy Futures", unit: "$/oz" },
  { symbol: "HG=F", name: "Copper Futures (COMEX)", group: "Metals & Energy Futures", unit: "$/lb" },
  { symbol: "CL=F", name: "WTI Crude Oil Futures", group: "Metals & Energy Futures", unit: "$/bbl" },
  { symbol: "NG=F", name: "Natural Gas Futures", group: "Metals & Energy Futures", unit: "$/MMBtu" },
  { symbol: "BTC=F", name: "CME Bitcoin Futures", group: "Crypto Futures", unit: "$/BTC" },
];

const MACRO_ASSETS = [
  { symbol: "^GSPC", name: "S&P 500", category: "Equities", unit: "pts" },
  { symbol: "ES=F", name: "S&P Futures", category: "Futures", unit: "pts" },
  { symbol: "NQ=F", name: "Nasdaq Futures", category: "Futures", unit: "pts" },
  { symbol: "BTC-USD", name: "Bitcoin", category: "Crypto", unit: "$/BTC" },
  { symbol: "ETH-USD", name: "Ethereum", category: "Crypto", unit: "$/ETH" },
  { symbol: "GC=F", name: "Gold Futures", category: "Precious Metals", unit: "$/oz" },
  { symbol: "CL=F", name: "WTI Oil Futures", category: "Energy", unit: "$/bbl" },
  { symbol: "SI=F", name: "Silver Futures", category: "Precious Metals", unit: "$/oz" },
  { symbol: "SOL-USD", name: "Solana", category: "Crypto", unit: "$/SOL" },
  { symbol: "BZ=F", name: "Brent Crude", category: "Energy", unit: "$/bbl" },
  { symbol: "^VIX", name: "VIX Volatility", category: "Rates", unit: "idx" },
  { symbol: "^TNX", name: "US 10Y Yield", category: "Rates", unit: "%" },
  { symbol: "CAD=X", name: "USD / CAD FX", category: "FX", unit: "CAD" },
];

const OPTIONS_PROXY: Record<string, { proxy: string; label: string }> = {
  "BTC-USD": { proxy: "IBIT", label: "IBIT (BlackRock Spot Bitcoin ETF Options)" },
  "BTC=F": { proxy: "IBIT", label: "IBIT (Bitcoin Spot ETF Proxy Options)" },
  "ETH-USD": { proxy: "ETHA", label: "ETHA (Ethereum Spot ETF Options)" },
  "GC=F": { proxy: "GLD", label: "GLD (SPDR Gold Trust Options)" },
  "SI=F": { proxy: "SLV", label: "SLV (iShares Silver Trust Options)" },
  "CL=F": { proxy: "USO", label: "USO (US Oil Fund Options)" },
  "ES=F": { proxy: "SPY", label: "SPY (S&P 500 ETF Proxy Options)" },
  "^GSPC": { proxy: "SPY", label: "SPY (S&P 500 ETF Proxy Options)" },
  "NQ=F": { proxy: "QQQ", label: "QQQ (Nasdaq 100 ETF Proxy Options)" },
  "YM=F": { proxy: "DIA", label: "DIA (Dow Jones ETF Proxy Options)" },
  "RTY=F": { proxy: "IWM", label: "IWM (Russell 2000 ETF Proxy Options)" },
};

// Verified Canadian TSX -> US cross-listed equity option proxies only (never blind suffix stripping: e.g. T.TO is TELUS/TU not AT&T/T, PPL.TO is PBA not PPL, CNR.TO is CNI not CNR, CCO.TO is CCJ not CCO).
const CA_DUAL_LISTED_US_PROXY: Record<string, string> = {
  "RY.TO": "RY", "TD.TO": "TD", "BMO.TO": "BMO", "BNS.TO": "BNS", "CM.TO": "CM",
  "ENB.TO": "ENB", "TRP.TO": "TRP", "CNQ.TO": "CNQ", "SU.TO": "SU", "CVE.TO": "CVE",
  "PPL.TO": "PBA", "CNR.TO": "CNI", "CP.TO": "CP", "CCO.TO": "CCJ", "T.TO": "TU",
  "BCE.TO": "BCE", "RCI-B.TO": "RCI", "SHOP.TO": "SHOP", "OTEX.TO": "OTEX", "LSPD.TO": "LSPD",
  "BB.TO": "BB", "KXS.TO": "KXS", "AEM.TO": "AEM", "FNV.TO": "FNV", "WPM.TO": "WPM",
  "K.TO": "KGC", "NTR.TO": "NTR", "TECK-B.TO": "TECK", "AGI.TO": "AGI", "PAAS.TO": "PAAS",
  "BN.TO": "BN", "BAM.TO": "BAM", "MFC.TO": "MFC", "SLF.TO": "SLF", "WSP.TO": "WSP",
  "TFII.TO": "TFII", "CAE.TO": "CAE", "QSR.TO": "QSR", "GIL.TO": "GIL", "GIB-A.TO": "GIB",
  "TRI.TO": "TRI", "FTS.TO": "FTS", "STN.TO": "STN", "IMO.TO": "IMO", "BTCC.TO": "IBIT",
  "BITF.TO": "BITF", "HUT.TO": "HUT", "HIVE.TO": "HIVE", "TLRY.TO": "TLRY", "ACB.TO": "ACB",
  "NXE.TO": "NXE", "DML.TO": "DNN",
};

const DISPLAY_NAMES: Record<string, string> = {
  "CL=F": "WTI Crude Oil Futures", "BZ=F": "Brent Crude Oil Futures",
  "GC=F": "Gold Futures (COMEX)", "SI=F": "Silver Futures (COMEX)",
  "HG=F": "Copper Futures (COMEX)", "NG=F": "Natural Gas Futures",
  "ES=F": "S&P 500 E-Mini Futures", "NQ=F": "Nasdaq 100 E-Mini Futures",
  "YM=F": "Dow Jones E-Mini Futures", "RTY=F": "Russell 2000 E-Mini Futures",
  "ZB=F": "US 30Y Treasury Bond Futures", "BTC=F": "CME Bitcoin Futures",
  "^GSPC": "S&P 500 Index", "^VIX": "CBOE Volatility Index (VIX)", "^TNX": "US 10-Year Treasury Yield",
  "CAD=X": "USD / CAD Exchange Rate",
  "BTC-USD": "Bitcoin (Digital Gold)", "ETH-USD": "Ethereum (Smart Contracts & DeFi)",
  "SOL-USD": "Solana (High-Speed L1 & Payments)",
  "LINK-USD": "Chainlink (Decentralized Oracles & RWA)",
  "AVAX-USD": "Avalanche (Institutional Subnets & L1)",
  NVDA: "NVIDIA Corporation", AAPL: "Apple Inc.", MSFT: "Microsoft Corporation",
  GOOGL: "Alphabet Inc.", AMZN: "Amazon.com, Inc.", META: "Meta Platforms, Inc.",
  AVGO: "Broadcom Inc.", AMD: "Advanced Micro Devices, Inc.", COST: "Costco Wholesale Corp.",
  TSLA: "Tesla, Inc.", SPY: "SPDR S&P 500 ETF Trust", QQQ: "Invesco QQQ Trust",
  XOM: "Exxon Mobil Corporation", CVX: "Chevron Corporation",
  NEM: "Newmont Corporation", AEM: "Agnico Eagle Mines", JPM: "JPMorgan Chase & Co.",
  "RY.TO": "Royal Bank of Canada (TSX)", "TD.TO": "Toronto-Dominion Bank (TSX)",
  "SHOP.TO": "Shopify Inc. (TSX)", "ENB.TO": "Enbridge Inc. (TSX)",
  "CNQ.TO": "Canadian Natural Resources (TSX)", "BMO.TO": "Bank of Montreal (TSX)",
  "BNS.TO": "Bank of Nova Scotia (TSX)", "CNR.TO": "Canadian National Railway (TSX)",
  "EMA.TO": "Emera Inc. (TSX)", "PPL.TO": "Pembina Pipeline Corp. (TSX)", "SLF.TO": "Sun Life Financial (TSX)",
  PEP: "PepsiCo, Inc.", VZ: "Verizon Communications", O: "Realty Income Corp.",
  VOO: "Vanguard S&P 500 ETF", SCHD: "Schwab US Dividend Equity ETF",
  JEPI: "JPMorgan Equity Premium Income ETF", JEPQ: "JPMorgan Nasdaq Equity Premium Income ETF",
  SMH: "VanEck Semiconductor ETF", SGOV: "iShares 0-3 Month Treasury Bond ETF",
  BND: "Vanguard Total Bond Market ETF", GLD: "SPDR Gold Shares ETF",
  "BRK-B": "Berkshire Hathaway Inc.", "VDY.TO": "Vanguard FTSE Canadian High Dividend ETF (TSX)",
};

// Qualitative ticker profiles ONLY (sector/industry/moat text). No numeric
// fundamentals live here: P/E, yield, beta, target, CAGR etc. must come from
// a dated live source or be null (honest unavailable), never an undated seed.
const TICKER_PROFILE_DB: Record<string, any> = {
  NVDA: { sector: "AI & Computer Chips", industry: "Semiconductors", moat_rating: "Leading AI GPU & CUDA Software Ecosystem", when_to_sell_rule: "Watch leadership & chip news closely; buy slowly on dips." },
  GOOGL: { sector: "Search, YouTube & Cloud", industry: "Internet Content", moat_rating: "Search, YouTube & Cloud Infrastructure Leader", when_to_sell_rule: "Hold long term. Watch regulatory & AI search shifts closely." },
  MSFT: { sector: "Cloud Software & AI", industry: "Software", moat_rating: "Enterprise Cloud (Azure) & Windows/Office Lock-In", when_to_sell_rule: "Core long-term keeper. Watch cloud growth & valuation." },
  AMZN: { sector: "Cloud & Online Shopping", industry: "Internet Retail", moat_rating: "AWS Cloud Leadership + Global E-Commerce & Logistics", when_to_sell_rule: "Hold long term as AWS and fulfillment margins evolve." },
  META: { sector: "Social Apps & Ads", industry: "Interactive Media", moat_rating: "Global Family of Apps Network Effect & Ad Platform", when_to_sell_rule: "Monitor ad-spend cycles and AI capex discipline." },
  AVGO: { sector: "Custom AI Chips & Software", industry: "Semiconductors", moat_rating: "Custom AI Silicon + Enterprise Infrastructure Software", when_to_sell_rule: "Track semiconductor cycle & software integration." },
  NEM: { sector: "Gold Mining Leader", industry: "Gold Mining", moat_rating: "Major Global Tier-1 Gold Reserves", when_to_sell_rule: "Monitor gold prices, AISC costs, and payout sustainability." },
  AEM: { sector: "Safe-Region Gold Mines", industry: "Gold Mining", moat_rating: "Gold Mines Concentrated in North America & Low-Risk Jurisdictions", when_to_sell_rule: "Track realized gold prices and all-in sustaining costs." },
  XOM: { sector: "Global Oil & Gas", industry: "Oil & Gas", moat_rating: "Integrated Upstream, Refining & Chemical Scale", when_to_sell_rule: "Monitor crude prices and capital return discipline." },
  CVX: { sector: "Global Oil & Gas", industry: "Oil & Gas", moat_rating: "Integrated Energy Producer with Conservative Balance Sheet", when_to_sell_rule: "Monitor free cash flow coverage of dividends." },
  AAPL: { sector: "Phones, Apps & Services", industry: "Consumer Tech", moat_rating: "Global Hardware Ecosystem + High-Margin Services", when_to_sell_rule: "Hold existing shares; watch valuation vs services growth." },
  COST: { sector: "Membership Warehouse Clubs", industry: "Discount Stores", moat_rating: "Membership-Driven Warehouse Club Pricing & Loyalty", when_to_sell_rule: "Monitor comparable store sales & P/E multiple." },
  TSLA: { sector: "EVs, Batteries & AI", industry: "Auto & Robotics", moat_rating: "EV Scale, Supercharger Network & Energy Storage", when_to_sell_rule: "Expect high volatility; watch auto margins & delivery growth." },
  JPM: { sector: "Top US Bank", industry: "Banks", moat_rating: "Fortress US Money-Center Banking & Wealth Scale", when_to_sell_rule: "Monitor net interest income and credit provisions." },
  "RY.TO": { sector: "Top Canadian Bank", industry: "Canadian Banks", moat_rating: "Leading Canadian Banking, Wealth & Capital Markets Scale", when_to_sell_rule: "Monitor credit-loss provisions and dividend growth." },
  "TD.TO": { sector: "Top Canadian Bank", industry: "Canadian Banks", moat_rating: "Broad Canadian & US Retail Banking Network", when_to_sell_rule: "Monitor US compliance/regulatory updates and NIM." },
  "BMO.TO": { sector: "Top Canadian Bank", industry: "Canadian Banks", moat_rating: "Long-Standing North American Commercial & Personal Bank", when_to_sell_rule: "Monitor credit quality and capital ratios." },
  "BNS.TO": { sector: "Top Canadian Bank", industry: "Canadian Banks", moat_rating: "Canadian Banking + Americas International Footprint", when_to_sell_rule: "Monitor dividend payout sustainability and loan losses." },
  "SHOP.TO": { sector: "Online Store Platform", industry: "Software (TSX CAD)", moat_rating: "Global E-Commerce Merchant Infrastructure (TSX)", when_to_sell_rule: "Monitor merchant GMV, free cash flow, and valuation." },
  "ENB.TO": { sector: "Energy Pipelines (Toll Road)", industry: "Energy Pipes (CAD)", moat_rating: "Regulated & Fee-Based Energy Pipeline & Utility Network", when_to_sell_rule: "Monitor leverage and distributable cash flow coverage." },
  "CNQ.TO": { sector: "Canadian Oil & Gas", industry: "Energy Producers (CAD)", moat_rating: "Long-Life Low-Decline Oil Sands & Gas Reserves", when_to_sell_rule: "Monitor WTI/WCS spreads and free cash flow allocation." },
  "CNR.TO": { sector: "Coast-to-Coast Rail", industry: "Railroads (TSX CAD)", moat_rating: "Irreplaceable Tri-Coastal North American Rail Network", when_to_sell_rule: "Classic wide-moat freight rail; monitor freight volumes." },
  "EMA.TO": { sector: "Regulated Electric Utilities", industry: "Utilities (TSX CAD)", moat_rating: "Regulated Electric & Gas Utility Distribution Footprint", when_to_sell_rule: "Monitor interest rates and regulated rate-base growth." },
  "PPL.TO": { sector: "Canadian Energy Pipelines", industry: "Pipelines (TSX CAD)", moat_rating: "Contracted Fee-Based Midstream & Processing Network", when_to_sell_rule: "Monitor counterparty contracts and payout coverage." },
  "SLF.TO": { sector: "Insurance & Wealth Mgmt", industry: "Insurance (TSX CAD)", moat_rating: "Global Insurance & Asset Management Platform", when_to_sell_rule: "Monitor AUM flows and LICAT capital ratios." },
  O: { sector: "Monthly Dividend Real Estate", industry: "Commercial REIT", moat_rating: "Diversified Single-Tenant Net-Lease REIT (Monthly Payouts)", when_to_sell_rule: "Keep US REITs in RRSP to avoid withholding; watch AFFO." },
  PEP: { sector: "Snacks (Frito-Lay) & Drinks", industry: "Consumer Staples", moat_rating: "Global Snack & Beverage Brand Distribution Portfolio", when_to_sell_rule: "Defensive consumer staple; monitor organic volume growth." },
  VZ: { sector: "US Wireless & Fiber Network", industry: "Telecom", moat_rating: "Nationwide US Wireless & Broadband Infrastructure", when_to_sell_rule: "Monitor free cash flow coverage after capex." },
  "BTC-USD": { sector: "Digital Gold (Fixed Cap)", industry: "Crypto Benchmark", moat_rating: "Decentralized Fixed-Cap Network + Spot ETF Adoption", when_to_sell_rule: "Expect sharp drawdowns; size positions conservatively." },
  "ETH-USD": { sector: "Smart Contracts & DeFi", industry: "Crypto Platform", moat_rating: "Leading Smart-Contract & Institutional Settlement Network", when_to_sell_rule: "Monitor network fees, L2 activity, and high volatility." },
  "SOL-USD": { sector: "Fast Payments Blockchain", industry: "Fast Blockchain", moat_rating: "High-Throughput Low-Fee Layer-1 Blockchain", when_to_sell_rule: "High-volatility asset; manage position size strictly." },
  "LINK-USD": { sector: "Real-World Data Oracles", industry: "Crypto Data Bridge", moat_rating: "Decentralized Oracle & Interoperability Infrastructure", when_to_sell_rule: "Monitor protocol adoption and high crypto volatility." },
  "AVAX-USD": { sector: "Custom Institutional Chains", industry: "Smart Contracts", moat_rating: "Subnet-Based Layer-1 Smart Contract Architecture", when_to_sell_rule: "High-volatility crypto; size positions carefully." },
  VOO: { sector: "Large-Cap US Equity Index", industry: "Broad Market ETF", moat_rating: "Vanguard S&P 500 Core Index ETF", when_to_sell_rule: "Core broad-market index tracker." },
  QQQ: { sector: "Nasdaq-100 Tech & AI", industry: "Growth ETF", moat_rating: "Invesco Nasdaq-100 Large-Cap Innovation ETF", when_to_sell_rule: "Growth-heavy index; expect wider swings than S&P 500." },
  SMH: { sector: "AI & Semiconductor Basket", industry: "Semiconductor ETF", moat_rating: "Concentrated Global Semiconductor ETF", when_to_sell_rule: "Cyclical sector ETF; monitor chip demand cycles." },
  SCHD: { sector: "US Quality Dividends", industry: "Dividend ETF", moat_rating: "Schwab US Dividend Equity Index ETF", when_to_sell_rule: "Dividend quality screener ETF; check live yield." },
  JEPI: { sector: "Monthly Covered-Call Income", industry: "Monthly Income ETF", moat_rating: "Defensive US Equities + ELN Covered-Call Overlay", when_to_sell_rule: "Designed for monthly cash flow with capped upside." },
  JEPQ: { sector: "Monthly Tech Income", industry: "Monthly Income ETF", moat_rating: "Nasdaq-100 Equity Exposure + Covered-Call Overlay", when_to_sell_rule: "Tracks Nasdaq-100 volatility with option premium payouts." },
  SGOV: { sector: "US Treasury Bills (Cash Shield)", industry: "Short-Term T-Bills", moat_rating: "Ultra-Short US Treasury Bill Liquidity ETF", when_to_sell_rule: "Cash-equivalent shield; yield moves with Fed T-bill rates." },
  BND: { sector: "Investment-Grade US Bonds", industry: "Core Bond ETF", moat_rating: "Broad US Investment-Grade Fixed Income Index ETF", when_to_sell_rule: "Portfolio ballast; check duration vs rate moves." },
  GLD: { sector: "Physical Gold Bullion", industry: "Inflation & Crisis Shield", moat_rating: "Physically Backed Gold Bullion Trust", when_to_sell_rule: "Portfolio hedge against inflation and geopolitical stress." },
  "BRK-B": { sector: "Conglomerate & Insurance", industry: "Diversified Holdings", moat_rating: "Insurance Float + Diversified Operating Businesses", when_to_sell_rule: "Watch price-to-book and capital allocation." },
  "VDY.TO": { sector: "Canadian High-Yield Equities", industry: "TSX Income ETF", moat_rating: "FTSE Canadian High Dividend Yield ETF", when_to_sell_rule: "Hold in TFSA/RRSP for CAD dividend income." },
};

const STOCKS_SCAN_SYMS = ["NVDA", "GOOGL", "MSFT", "AMZN", "META", "AVGO", "AAPL", "COST", "JPM", "NEM", "AEM", "XOM", "CVX"];
const TSX_SCAN_SYMS = ["RY.TO", "TD.TO", "SHOP.TO", "ENB.TO", "CNQ.TO", "BMO.TO", "CNR.TO"];
const DIV_SCAN_SYMS = ["ENB.TO", "O", "PEP", "VZ", "EMA.TO", "PPL.TO", "SLF.TO", "CVX", "CNQ.TO", "BNS.TO"];
const CRYPTO_SCAN_SYMS = ["BTC-USD", "ETH-USD", "SOL-USD", "LINK-USD", "AVAX-USD"];

const MACRO_EVENTS_SCHEDULE = [
  { event: "US Fed FOMC Rate Decision & Projections", date: "2026-12-09", time_et: "2:00 PM ET", region: "US", importance: "HIGH", source: "Federal Reserve", source_url: "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", note: "Sets US borrowing rates + quarterly SEP projections — lower rates usually boost stocks; surprises cause big swings." },
  { event: "Bank of Canada Policy Rate Decision", date: "2026-12-09", time_et: "9:45 AM ET", region: "CA", importance: "HIGH", source: "Bank of Canada", source_url: "https://www.bankofcanada.ca/core-functions/monetary-policy/key-interest-rate/", note: "Moves Canadian mortgage rates, bank/dividend stocks, and USD/CAD exchange rate." },
  { event: "US Inflation Report (Nov 2026 CPI)", date: "2026-12-10", time_et: "8:30 AM ET", region: "US", importance: "HIGH", source: "U.S. BLS", source_url: "https://www.bls.gov/schedule/news_release/cpi.htm", note: "Official BLS CPI report — cooling inflation supports lower rates and equity multiples." },
  { event: "US Inflation Report (Dec 2026 CPI)", date: "2027-01-13", time_et: "8:30 AM ET", region: "US", importance: "HIGH", source: "U.S. BLS", source_url: "https://www.bls.gov/schedule/news_release/cpi.htm", note: "First BLS inflation release of 2027 at 8:30 AM ET." },
  { event: "Bank of Canada Rate & MPR Report", date: "2027-01-27", time_et: "9:45 AM ET", region: "CA", importance: "HIGH", source: "Bank of Canada", source_url: "https://www.bankofcanada.ca/core-functions/monetary-policy/key-interest-rate/", note: "Sets Canadian policy rate alongside quarterly Monetary Policy Report (MPR)." },
  { event: "US Fed FOMC Interest Rate Decision", date: "2027-01-27", time_et: "2:00 PM ET", region: "US", importance: "HIGH", source: "Federal Reserve", source_url: "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", note: "First US Federal Reserve policy decision of 2027." },
  { event: "US Inflation Report (Jan 2027 CPI)", date: "2027-02-11", time_et: "8:30 AM ET", region: "US", importance: "HIGH", source: "U.S. BLS", source_url: "https://www.bls.gov/schedule/news_release/cpi.htm", note: "January 2027 CPI inflation reading at 8:30 AM ET." },
  { event: "Bank of Canada Policy Rate Decision", date: "2027-03-03", time_et: "9:45 AM ET", region: "CA", importance: "MED", source: "Bank of Canada", source_url: "https://www.bankofcanada.ca/core-functions/monetary-policy/key-interest-rate/", note: "Spring Canadian interest rate decision." },
  { event: "US Inflation Report (Feb 2027 CPI)", date: "2027-03-10", time_et: "8:30 AM ET", region: "US", importance: "HIGH", source: "U.S. BLS", source_url: "https://www.bls.gov/schedule/news_release/cpi.htm", note: "February 2027 BLS CPI inflation release." },
  { event: "US Fed FOMC Rate Decision & Projections", date: "2027-03-17", time_et: "2:00 PM ET", region: "US", importance: "HIGH", source: "Federal Reserve", source_url: "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", note: "Includes updated Fed Dot Plot projections and Chair press conference." },
  { event: "US Inflation Report (Mar 2027 CPI)", date: "2027-04-13", time_et: "8:30 AM ET", region: "US", importance: "HIGH", source: "U.S. BLS", source_url: "https://www.bls.gov/schedule/news_release/cpi.htm", note: "March 2027 BLS CPI inflation release." },
  { event: "Bank of Canada & US FOMC Rate Day", date: "2027-04-28", time_et: "9:45 AM / 2:00 PM ET", region: "CA/US", importance: "HIGH", source: "BoC & Federal Reserve", source_url: "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", note: "BoC announces at 9:45 AM ET (with MPR) and US FOMC announces at 2:00 PM ET — watch USD/CAD!" },
  { event: "US Inflation Report (Apr 2027 CPI)", date: "2027-05-12", time_et: "8:30 AM ET", region: "US", importance: "HIGH", source: "U.S. BLS", source_url: "https://www.bls.gov/schedule/news_release/cpi.htm", note: "April 2027 BLS CPI inflation release." },
  { event: "Bank of Canada Policy Rate Decision", date: "2027-06-02", time_et: "9:45 AM ET", region: "CA", importance: "MED", source: "Bank of Canada", source_url: "https://www.bankofcanada.ca/core-functions/monetary-policy/key-interest-rate/", note: "June Canadian interest rate decision." },
  { event: "US Fed FOMC Rate Decision & Projections", date: "2027-06-09", time_et: "2:00 PM ET", region: "US", importance: "HIGH", source: "Federal Reserve", source_url: "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", note: "Mid-year FOMC rate decision + Summary of Economic Projections." },
  { event: "US Inflation Report (May 2027 CPI)", date: "2027-06-10", time_et: "8:30 AM ET", region: "US", importance: "HIGH", source: "U.S. BLS", source_url: "https://www.bls.gov/schedule/news_release/cpi.htm", note: "May 2027 BLS CPI inflation release." },
  { event: "US Inflation Report (Jun 2027 CPI)", date: "2027-07-14", time_et: "8:30 AM ET", region: "US", importance: "HIGH", source: "U.S. BLS", source_url: "https://www.bls.gov/schedule/news_release/cpi.htm", note: "June 2027 BLS CPI inflation release." },
  { event: "Bank of Canada Rate & MPR Report", date: "2027-07-21", time_et: "9:45 AM ET", region: "CA", importance: "MED", source: "Bank of Canada", source_url: "https://www.bankofcanada.ca/core-functions/monetary-policy/key-interest-rate/", note: "Summer Canadian rate decision + Monetary Policy Report." },
  { event: "US Fed FOMC Interest Rate Decision", date: "2027-07-28", time_et: "2:00 PM ET", region: "US", importance: "HIGH", source: "Federal Reserve", source_url: "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", note: "July 2027 US Federal Reserve rate decision." },
  { event: "Bank of Canada Policy Rate Decision", date: "2027-09-08", time_et: "9:45 AM ET", region: "CA", importance: "MED", source: "Bank of Canada", source_url: "https://www.bankofcanada.ca/core-functions/monetary-policy/key-interest-rate/", note: "September 2027 Canadian interest rate decision." },
  { event: "US Fed FOMC Rate Decision & Projections", date: "2027-09-15", time_et: "2:00 PM ET", region: "US", importance: "HIGH", source: "Federal Reserve", source_url: "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", note: "September 2027 FOMC rate decision + SEP projections." },
  { event: "Bank of Canada Rate & MPR Report", date: "2027-10-27", time_et: "9:45 AM ET", region: "CA", importance: "MED", source: "Bank of Canada", source_url: "https://www.bankofcanada.ca/core-functions/monetary-policy/key-interest-rate/", note: "October 2027 Canadian rate decision + MPR." },
  { event: "US Fed FOMC Interest Rate Decision", date: "2027-11-17", time_et: "2:00 PM ET", region: "US", importance: "HIGH", source: "Federal Reserve", source_url: "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", note: "November 2027 FOMC interest rate decision." },
  { event: "Bank of Canada Policy Rate Decision", date: "2027-12-08", time_et: "9:45 AM ET", region: "CA", importance: "MED", source: "Bank of Canada", source_url: "https://www.bankofcanada.ca/core-functions/monetary-policy/key-interest-rate/", note: "Final scheduled 2027 Bank of Canada decision." },
];

function getUpcomingMacroEvents() {
  const today = torontoDateYmd(); // Toronto calendar date, not UTC (P1-19/21)
  const nowDayMs = Date.parse(today + "T00:00:00Z");
  return MACRO_EVENTS_SCHEDULE
    .filter((x) => x.date >= today)
    .slice(0, 6)
    .map((x) => ({
      ...x,
      days_away: Math.max(0, Math.round((Date.parse(x.date + "T00:00:00Z") - nowDayMs) / 86_400_000)),
    }));
}

const NAS_UA = {
  "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
  "Accept": "application/json",
  "Origin": "https://www.nasdaq.com",
  "Referer": "https://www.nasdaq.com/",
};
let _nqBlockedAt = 0;
let _nqBlockedStatus = 0;
let _nqConsecutiveTimeouts = 0;

/** Shared Nasdaq JSON fetch with host-level 403 / repeated-timeout backoff so bulk scans never stall on blocked datacenter IPs. */
async function fetchNasdaqJson(url: string, timeoutMs = 4500, bypassBackoff = false): Promise<{ ok: boolean; status: number; timedOut: boolean; json: any }> {
  const age = Date.now() - _nqBlockedAt;
  if (_nqBlockedAt > 0 && age < (bypassBackoff ? 15_000 : 90_000)) {
    return { ok: false, status: _nqBlockedStatus, timedOut: _nqBlockedStatus === 0, json: null };
  }
  try {
    const res = await fetch(url, { headers: NAS_UA, signal: AbortSignal.timeout(timeoutMs) });
    if (res.status === 403) {
      _nqBlockedAt = Date.now();
      _nqBlockedStatus = 403;
      return { ok: false, status: 403, timedOut: false, json: null };
    }
    _nqBlockedAt = 0;
    _nqBlockedStatus = 0;
    _nqConsecutiveTimeouts = 0;
    if (!res.ok) {
      if (res.status !== 404) console.warn(`[Nasdaq] HTTP ${res.status} for ${url}`);
      return { ok: false, status: res.status, timedOut: false, json: null };
    }
    const json = await res.json().catch((err) => {
      console.warn(`[Nasdaq] JSON parse error for ${url}:`, err?.message || err);
      return null;
    });
    return { ok: Boolean(json), status: res.status, timedOut: false, json };
  } catch (e: any) {
    const isTimeout = e?.name === "TimeoutError" || e?.name === "AbortError";
    console.warn(`[Nasdaq] Fetch failed (${isTimeout ? "timeout" : e?.message || "error"}) for ${url}`);
    if (isTimeout) {
      _nqConsecutiveTimeouts++;
      if (_nqConsecutiveTimeouts >= 2) {
        _nqBlockedAt = Date.now();
        _nqBlockedStatus = 0;
      }
    }
    return { ok: false, status: 0, timedOut: isTimeout, json: null };
  }
}

async function fetchEarningsInfo(symbol: string, bypass = false) {
  if (!symbol || symbol.endsWith("=F") || symbol.endsWith("-USD") || symbol.startsWith("^") || symbol.endsWith("=X")) return null;
  const isCa = isCaListedSym(symbol);
  // Cache key includes the Toronto date so a cached "days away" can never
  // be served on a later calendar day (P1-19).
  const ck = `earn12h:${symbol}:${torontoDateYmd()}`;
  return withSWR(ck, 12 * 3600_000, bypass, async () => {
    const baseSym = symbol.replace(/\.(TO|V|NE|CN)$/, "");
    try {
      const r = await fetchNasdaqJson(`https://api.nasdaq.com/api/analyst/${encodeURIComponent(baseSym)}/earnings-date`, 3500, bypass);
      if (!r.ok || !r.json) return null;
      const j: any = r.json;
      const ann = String(j?.data?.announcement || "").trim();
      const txt = String(j?.data?.reportText || "").trim();
      const mDate = ann.match(/:\s*([A-Za-z]{3,9}\s+\d{1,2},\s+\d{4})/);
      if (!mDate) return null;
      const parsedMs = Date.parse(mDate[1] + " UTC");
      if (!Number.isFinite(parsedMs)) return null;
      const todayStr = torontoDateYmd();
      const todayMs = Date.parse(todayStr + "T00:00:00Z");
      const daysAway = Math.round((parsedMs - todayMs) / 86_400_000);
      // Past earnings are never shown as upcoming (P1-19).
      if (daysAway < 0 || daysAway > 180) return null;
      const epsM = txt.match(/consensus EPS forecast for the quarter is\s*\$(-?[\d.]+)/i);
      const timing = /after market close/i.test(txt) ? "After Close" : /before market open/i.test(txt) ? "Before Open" : null;
      return {
        date_label: mDate[1],
        iso_date: new Date(parsedMs).toISOString().slice(0, 10),
        days_away: daysAway,
        eps_forecast: epsM ? Number(epsM[1]) : null,
        eps_currency: "USD",
        timing,
        is_imminent: daysAway >= 0 && daysAway <= 14,
        // Nasdaq covers the US listing: for a .TO/.V name this is a US
        // cross-listing proxy, labelled as such, never silently stripped
        // to the US ticker (P1-19). EPS forecast is USD.
        is_us_proxy: isCa,
        proxy_symbol: isCa ? baseSym : null,
        proxy_label: isCa ? `US listing proxy (${baseSym}, Nasdaq) for ${symbol} — date/EPS are the US listing's, EPS in USD; verify the TSX issuer's own release` : null,
        source: isCa ? `Nasdaq earnings calendar (US proxy ${baseSym})` : "Nasdaq earnings calendar",
        as_of_toronto_date: todayStr,
      };
    } catch (_) {
      return null;
    }
  });
}

function formatShortMonthDay(isoDate: string): string {
  try {
    const d = new Date(isoDate + "T12:00:00Z");
    if (!Number.isFinite(d.getTime())) return isoDate;
    return d.toLocaleDateString("en-US", { month: "short", day: "2-digit", timeZone: "UTC" });
  } catch {
    return isoDate;
  }
}

async function fetchExDividendCountdown(symbol: string, yqExDate?: string | null, bypass = false) {
  if (!symbol || symbol.endsWith("=F") || symbol.endsWith("-USD") || symbol.startsWith("^") || symbol.endsWith("=X")) return null;
  const isCa = isCaListedSym(symbol);
  // Cache key includes Toronto date + the Yahoo ex-date input, so a stale
  // countdown / changed Yahoo date cannot be served from cache (P1-19).
  const ck = `exdiv12h:${symbol}:${torontoDateYmd()}:${yqExDate || "none"}`;
  return withSWR(ck, 12 * 3600_000, bypass, async () => {
    const todayStr = torontoDateYmd();
    const todayMs = Date.parse(todayStr + "T00:00:00Z");
    const parseCandidate = (rawStr: string | null | undefined) => {
      if (!rawStr) return null;
      const s = String(rawStr).trim();
      if (!s || s === "N/A" || s === "--") return null;
      const ms = /^\d{4}-\d{2}-\d{2}/.test(s) ? Date.parse(s.slice(0, 10) + "T00:00:00Z") : Date.parse(s + " UTC");
      if (!Number.isFinite(ms)) return null;
      const daysAway = Math.round((ms - todayMs) / 86_400_000);
      if (daysAway < 0 || daysAway > 14) return null;
      const iso = new Date(ms).toISOString().slice(0, 10);
      return { iso_date: iso, date_short: formatShortMonthDay(iso), short_date: formatShortMonthDay(iso), days_away: daysAway };
    };
    const fromYq = parseCandidate(yqExDate);
    if (fromYq) return { ...fromYq, is_us_proxy: false, proxy_label: null, source: `Yahoo Finance ex-dividend date for ${symbol}`, as_of_toronto_date: todayStr };
    const baseSym = symbol.replace(/\.(TO|V|NE|CN)$/, "");
    try {
      const nr = await fetchNasdaqJson(`https://api.nasdaq.com/api/quote/${encodeURIComponent(baseSym)}/dividends?assetclass=stocks`, 3500, bypass);
      if (!nr.ok || !nr.json) return null;
      const j: any = nr.json;
      // Nasdaq dividend dates are the US listing's: label the proxy for
      // Canadian names (TSX ex-dates can differ) instead of stripping
      // .TO silently (P1-19).
      const proxyMeta = {
        is_us_proxy: isCa,
        proxy_symbol: isCa ? baseSym : null,
        proxy_label: isCa ? `US listing proxy (${baseSym}, Nasdaq) for ${symbol} — TSX ex-dividend date may differ; verify with the issuer/TSX` : null,
        source: isCa ? `Nasdaq dividends (US proxy ${baseSym})` : "Nasdaq dividends",
        as_of_toronto_date: todayStr,
      };
      const c1 = parseCandidate(j?.data?.exDividendDate);
      if (c1) return { ...c1, ...proxyMeta };
      const rows = j?.data?.dividends?.rows || [];
      for (const r of rows.slice(0, 3)) {
        const c2 = parseCandidate(r?.exOrEffDate);
        if (c2) return { ...c2, ...proxyMeta };
      }
      return null;
    } catch (_) {
      return null;
    }
  });
}

async function fetchFiveYearDrawdown(symbol: string, bypass = false) {
  const normSym = normSymInput(symbol);
  const ck = `dd5y:${normSym}`;
  return withSWR(ck, 24 * 3600_000, bypass, async () => {
    let rawRes: any = null;
    let usedRange = "5y", usedInterval = "1wk";
    try {
      rawRes = await fetchYahooChartRaw(normSym, "5y", "1wk", false);
    } catch (_) {
      try {
        // Fallback is only ~2y of daily bars: it must be labelled with its
        // actual horizon, never presented under a 5Y title (P1-20).
        rawRes = await fetchYahooChartRaw(normSym, "2y", "1d", false);
        usedRange = "2y"; usedInterval = "1d";
      } catch (err) {
        throw err instanceof Error ? err : new Error(`DRAWDOWN_UNAVAILABLE:${normSym}`);
      }
    }
    const ts: number[] = rawRes?.timestamp || [];
    const q = rawRes?.indicators?.quote?.[0] || {};
    const closes: any[] = q.close || [];
    const lows: any[] = q.low || closes;
    const highs: any[] = q.high || closes;
    const sub = normalizeYahooSubunit(rawRes?.meta?.currency);
    const pts: { ts: number; date: string; high: number; low: number; close: number }[] = [];
    for (let i = 0; i < ts.length; i++) {
      if (!Number.isFinite(Number(ts[i])) || Number(ts[i]) <= 0) continue;
      const cRaw = closes[i] != null ? Number(closes[i]) / sub.div : NaN;
      if (!Number.isFinite(cRaw) || cRaw <= 0) continue;
      const hiRaw = highs[i] != null && Number.isFinite(Number(highs[i])) && Number(highs[i]) > 0 ? Number(highs[i]) / sub.div : cRaw;
      const loRaw = lows[i] != null && Number.isFinite(Number(lows[i])) && Number(lows[i]) > 0 ? Number(lows[i]) / sub.div : cRaw;
      const dStr = new Date(Number(ts[i]) * 1000).toISOString().slice(0, 10);
      pts.push({ ts: Number(ts[i]) * 1000, date: dStr, high: hiRaw, low: loRaw, close: cRaw });
    }
    if (pts.length < 10) return { available: false };
    let peakVal = pts[0].high;
    let peakDate = pts[0].date;
    let maxDd = 0;
    let bestPeakDate = pts[0].date;
    let bestTroughDate = pts[0].date;
    let bestPeakVal = pts[0].high;
    let bestTroughIdx = 0;
    for (let i = 1; i < pts.length; i++) {
      if (pts[i].high > peakVal) {
        peakVal = pts[i].high;
        peakDate = pts[i].date;
      }
      if (peakVal > 0) {
        const dd = ((pts[i].low - peakVal) / peakVal) * 100;
        if (dd < maxDd) {
          maxDd = dd;
          bestPeakDate = peakDate;
          bestTroughDate = pts[i].date;
          bestPeakVal = peakVal;
          bestTroughIdx = i;
        }
      }
    }
    if (!Number.isFinite(maxDd) || maxDd >= 0) return { available: false };
    // No clamp/floor: report the actual high-to-low drop (P1-20).
    const clampedDd = Number(maxDd.toFixed(1));
    const valueFrom1000 = Math.round(1000 * (1 + clampedDd / 100));
    const yearsCovered = Number(((pts[pts.length - 1].ts - pts[0].ts) / (365.25 * 86_400_000)).toFixed(1));
    // "Before recovering" may only be said if price actually got back to
    // the peak after the trough; a trough at the latest bar has not.
    let recoveryDate: string | null = null;
    for (let i = bestTroughIdx + 1; i < pts.length; i++) {
      if (pts[i].high >= bestPeakVal) { recoveryDate = pts[i].date; break; }
    }
    const troughIsLatest = bestTroughIdx === pts.length - 1;
    const ddCurrency = sub.currency || (isCaListedSym(normSym) ? "CAD" : "USD");
    const fmtMonthYear = (iso: string) => {
      try {
        return new Date(iso + "T12:00:00Z").toLocaleDateString("en-US", { month: "short", year: "numeric", timeZone: "UTC" });
      } catch {
        return iso;
      }
    };
    return {
      available: true,
      max_drawdown_pct: clampedDd,
      value_from_1000: valueFrom1000,
      currency: ddCurrency,
      peak_date: bestPeakDate,
      trough_date: bestTroughDate,
      date_range_label: `${fmtMonthYear(bestPeakDate)} – ${fmtMonthYear(bestTroughDate)}`,
      // Actual horizon covered by the bars used (a 2y fallback or a young
      // listing is not "5Y"), with the exact span (P1-20).
      years_covered: yearsCovered,
      horizon_label: `last ~${yearsCovered}y (${pts[0].date} to ${pts[pts.length - 1].date})`,
      span_start_date: pts[0].date,
      span_end_date: pts[pts.length - 1].date,
      requested_range: usedRange,
      bar_interval: usedInterval,
      method_label: usedInterval === "1wk"
        ? "Weekly-bar high-to-low, price-only (dividends excluded; each week's intraday extremes, not close-to-close — overstates a close-based drawdown)"
        : "Daily-bar high-to-low, price-only (dividends excluded; intraday extremes, not close-to-close)",
      recovered: recoveryDate != null,
      recovery_date: recoveryDate,
      trough_is_latest: troughIsLatest,
      recovery_label: recoveryDate
        ? `Price later recovered to the prior peak (by ${recoveryDate}).`
        : troughIsLatest
          ? "The trough is the latest bar — it has not recovered."
          : "Price has not yet recovered to that peak in the data shown.",
    };
  });
}

function normalizeSectorBucket(rawSector: string, symbol: string): string {
  const sym = String(symbol || "").toUpperCase();
  const s = String(rawSector || "").toLowerCase().trim();
  if (sym.endsWith("-USD") || s.includes("crypto") || s.includes("blockchain") || s.includes("digital gold")) return "Crypto";
  if ((!s && ["SPY", "VOO", "QQQ", "QQQM", "VTI", "XEQT.TO", "VEQT.TO", "VFV.TO", "VDY.TO", "SCHD", "JEPI", "JEPQ", "SGOV", "BND", "VWO", "XEM.TO"].includes(sym)) || s.includes("broad market") || s.includes("index") || /\bbond\b/.test(s) || s.includes("treasury")) return "Broad ETFs";
  if (s.includes("communicat") || s.includes("telecom") || s.includes("wireless") || s.includes("media") || s.includes("social") || s.includes("entertainment")) return "Communication";
  if (s.includes("tech") || s.includes("chip") || s.includes("semi") || s.includes("software") || s.includes("cloud") || s.includes("internet") || /\bai\b/.test(s) || s.includes("phone") || s.includes("store platform")) return "Technology";
  if (s.includes("bank") || s.includes("financ") || s.includes("insur") || s.includes("conglomerate") || s.includes("payment")) return "Financials";
  if (s.includes("energy") || s.includes("oil") || /\bgas\b/.test(s) || s.includes("pipeline")) return "Energy";
  if (s.includes("health") || s.includes("pharma") || s.includes("bio") || /\bmed\w*\b/.test(s)) return "Healthcare";
  if (s.includes("utilit") || /\breit\b/.test(s) || s.includes("real estate") || s.includes("realestate")) return "Utilities & Real Estate";
  if (s.includes("gold") || s.includes("mining") || s.includes("material") || s.includes("metal")) return "Materials";
  if (s.includes("rail") || s.includes("industr") || s.includes("aero") || s.includes("defense") || s.includes("auto") || /\bev\b/.test(s)) return "Industrials";
  if (s.includes("consumer") || s.includes("retail") || s.includes("snack") || s.includes("warehouse") || s.includes("drink") || s.includes("staple")) return "Consumer";
  return "Equities";
}

function inferGeography(symbol: string, nativeCurrency: string): string {
  const sym = String(symbol || "").toUpperCase();
  // Listing currency/domicile is NOT economic exposure (P1-24): XEQT/VEQT and
  // other all-in-one global funds are global, CA-listed US-equity wrappers
  // are US exposure, and crypto has no domicile. Unknown names fall back to
  // a listing-based label, which callers must present as inferred.
  if (sym.endsWith("-USD")) return "Crypto / Global (no domicile)";
  if (/^(XEQT|VEQT|XGRO|VGRO|XBAL|VBAL|XCON|VCON|XEQT\.TO|VEQT\.TO|XGRO\.TO|VGRO\.TO|XBAL\.TO|VBAL\.TO)$/.test(sym)) return "Global (incl. Canada & US)";
  if (/^(VFV|ZSP|XUS|VUN|XUU|ZQQ|HXQ|QQC|VSP|XSP|ZUE)\.TO$/.test(sym)) return "US (via CA-listed ETF)";
  if (/^(XEF|VIU|XEC|VEE)\.TO$/.test(sym)) return "International / Emerging (via CA-listed ETF)";
  if (sym.endsWith(".TO") || sym.endsWith(".V") || sym.endsWith(".NE") || sym.endsWith(".CN") || nativeCurrency === "CAD") return "Canada (listing-inferred)";
  if (["VWO", "EEM", "INDA", "EWZ", "MCHI", "BABA", "TSM", "ASML", "NVO", "TM", "MELI", "SE", "NU"].includes(sym)) return "International/Global";
  return "US (listing-inferred)";
}

interface Bar {
  date: string; open: number; high: number; low: number; close: number; volume: number;
  sma20?: number | null; sma50?: number | null; sma200?: number | null; ema20?: number | null; vwap?: number | null;
  atr?: number | null; bb_upper?: number | null; bb_lower?: number | null; rsi?: number | null;
  macd?: number | null; macd_signal?: number | null; macd_hist?: number | null;
}

function normSymInput(symbol: string): string {
  const up = symbol.trim().toUpperCase();
  return SYM_ALIASES[up] || up;
}

async function fetchYahooChartRaw(normSym: string, range: string, interval: string, includePrePost = false) {
  let lastErr: any = null;
  for (const host of ["query1.finance.yahoo.com", "query2.finance.yahoo.com"]) {
    try {
      const ev = interval === "1d" && (range === "2y" || range === "5y" || range === "10y") ? "&events=div,split" : "";
      const qs = `range=${range}&interval=${interval}${includePrePost ? "&includePrePost=true" : ""}${ev}`;
      const res = await fetch(`https://${host}/v8/finance/chart/${encodeURIComponent(normSym)}?${qs}`, {
        headers: { "User-Agent": "Mozilla/5.0" },
        signal: AbortSignal.timeout(7000),
      });
      if (!res.ok) {
        lastErr = new Error(res.status === 404 ? `NOT_FOUND:${normSym}` : `HTTP ${res.status}`);
        if (res.status === 404) break;
        continue;
      }
      const json: any = await res.json();
      const result = json?.chart?.result?.[0];
      if (result) return result;
    } catch (e) {
      lastErr = e;
    }
  }
  throw lastErr || new Error(`NOT_FOUND:${normSym}`);
}

async function fetchRealtimeTick(symbol: string, bypass = false) {
  const normSym = normSymInput(symbol);
  const isCrypto = normSym.endsWith("-USD");
  const ttl = isCrypto ? 15_000 : 40_000;
  const ck = `rt:${normSym}`;
  return withSWR(ck, ttl, bypass, async () => {
    const r = await fetchYahooChartRaw(normSym, "2d", "15m", true);
    const meta = r.meta || {};
    const sub = normalizeYahooSubunit(meta.currency);
    const divScale = sub.div;
    const ts: number[] = r.timestamp || [];
    const closes: any[] = r.indicators?.quote?.[0]?.close || [];
    let lastIntraday: number | null = null;
    let lastTs = 0;
    for (let i = closes.length - 1; i >= 0; i--) {
      if (closes[i] != null && Number.isFinite(Number(closes[i]))) {
        lastIntraday = Number(closes[i]) / divScale;
        lastTs = Number(ts[i] || 0);
        break;
      }
    }
    const regPriceRaw = meta.regularMarketPrice != null && Number.isFinite(Number(meta.regularMarketPrice))
      ? Number(meta.regularMarketPrice) / divScale
      : lastIntraday;
    if (regPriceRaw == null) throw new Error(`NOT_FOUND:${normSym}`);
    const dec = regPriceRaw < 2 ? 4 : 2;
    const regPrice = cleanNum(regPriceRaw, dec) ?? regPriceRaw;
    const fullDayRaw = meta.fulldayPrice != null && Number.isFinite(Number(meta.fulldayPrice)) ? Number(meta.fulldayPrice) / divScale : null;
    const rawExt = fullDayRaw && Math.abs(fullDayRaw - regPrice) > 0.0001 ? fullDayRaw : lastIntraday;
    const extPrice = rawExt != null ? (cleanNum(rawExt, dec) ?? regPrice) : regPrice;

    const tp = meta.currentTradingPeriod || {};
    const nowSec = Math.floor(Date.now() / 1000);
    const mh = getMarketHoursET();
    // Session labels must describe the quote actually shown (audit P0-12):
    // a stale last close is never labelled Pre-Market/Live, and futures are
    // not "24/5 Live" while the futures market is shut for the weekend.
    const quoteDateEt = lastTs ? etDateYmd(lastTs * 1000) : null;
    const todayEt = etDateYmd();
    const quoteIsToday = quoteDateEt != null && quoteDateEt === todayEt;
    let session = mh.status;
    let isCurrentSession = false;
    if (normSym.endsWith("-USD")) {
      session = "24/7 Live";
      isCurrentSession = true;
    } else if (normSym.endsWith("=F") || normSym.endsWith("=X")) {
      // CME-style week: shut Fri ~17:00 ET to Sun ~18:00 ET.
      const wk = mh.weekday;
      const minsEt = Number(mh.time_et.slice(0, 2)) * 60 + Number(mh.time_et.slice(3, 5));
      const futuresShut = wk === "Sat" || (wk === "Sun" && minsEt < 18 * 60) || (wk === "Fri" && minsEt >= 17 * 60);
      const kind = normSym.endsWith("=X") ? "FX" : "Futures";
      session = futuresShut
        ? `${kind} Closed (last price ${quoteDateEt || "date unavailable"})`
        : `${kind} Open (~24/5, delayed)`;
      isCurrentSession = !futuresShut;
    } else if (normSym.startsWith("^")) {
      // Index quotes (e.g. ^VIX) do not trade the equity regular session:
      // never label a pre-market index quote "Market Open (Live)".
      if (mh.code === "PRE") {
        session = quoteIsToday ? "Pre-Market Hours (index quote — regular session not open)" : `Pre-Market Hours — Last Index Quote (${quoteDateEt || "prior session"})`;
        isCurrentSession = quoteIsToday;
      } else if (mh.code === "OPEN") {
        session = quoteIsToday ? "Market Open (Live)" : `Market Open — Last Quote ${quoteDateEt || "stale"}`;
        isCurrentSession = quoteIsToday;
      } else if (mh.code === "POST") {
        session = quoteIsToday ? "After-Hours (index quote)" : `Market Closed (Last Close ${quoteDateEt || "prior session"})`;
        isCurrentSession = quoteIsToday;
      } else {
        session = `Market Closed (Last Close ${quoteDateEt || "prior session"})`;
      }
    } else if (tp.pre && nowSec >= tp.pre.start && nowSec < tp.regular?.start) {
      // Pre-market window: only a quote timestamped inside it is a
      // pre-market price; otherwise the price shown is the last close.
      if (lastTs >= tp.pre.start) { session = "Pre-Market"; isCurrentSession = true; }
      else session = `Pre-Market Hours — Last Close (${quoteDateEt || "prior session"}, no pre-market trade yet)`;
    } else if (tp.post && nowSec >= tp.post.start && nowSec < tp.post.end) {
      if (lastTs >= tp.post.start) { session = "After-Hours"; isCurrentSession = true; }
      else session = `Market Closed (Last Close ${quoteDateEt || "prior session"})`;
    } else if (tp.regular && nowSec >= tp.regular.start && nowSec < tp.regular.end) {
      session = quoteIsToday ? "Market Open (Live)" : `Market Open — Last Quote ${quoteDateEt || "stale"}`;
      isCurrentSession = quoteIsToday;
    } else if (tp.regular || tp.pre || tp.post) {
      session = `Market Closed (Last Close ${quoteDateEt || "prior session"})`;
    } else if (!quoteIsToday) {
      session = `Market Closed (Last Close ${quoteDateEt || "prior session"})`;
    } else {
      isCurrentSession = mh.code === "OPEN" || mh.code === "PRE" || mh.code === "POST";
    }

    const extDiffPct = isCurrentSession && (session === "Pre-Market" || session === "After-Hours") && regPrice > 0 && extPrice !== regPrice
      ? Number((((extPrice - regPrice) / regPrice) * 100).toFixed(2))
      : 0;
    const livePrice = isCurrentSession && (session === "Pre-Market" || session === "After-Hours") && extPrice
      ? extPrice
      : regPrice;

    // Previous close: meta.previousClose only. chartPreviousClose is the
    // close before the whole 2d chart range (~2-day change, the Netlify vs
    // Render ES/NQ divergence); never use it. Fallback: last intraday close
    // from an earlier ET date than the quote; else null (honest unavailable).
    let prevCloseRaw: number | null = meta.previousClose != null && Number(meta.previousClose) > 0 ? Number(meta.previousClose) / divScale : null;
    let prevCloseBasis: string | null = prevCloseRaw != null ? "Yahoo meta.previousClose (previous trading day close)" : null;
    if (prevCloseRaw == null && quoteDateEt) {
      for (let i = closes.length - 1; i >= 0; i--) {
        if (closes[i] != null && Number.isFinite(Number(closes[i])) && ts[i] && etDateYmd(Number(ts[i]) * 1000) < quoteDateEt) {
          prevCloseRaw = Number(closes[i]) / divScale;
          prevCloseBasis = `Last intraday close of the previous trading day in the fetched range (${etDateYmd(Number(ts[i]) * 1000)})`;
          break;
        }
      }
    }
    const nativeCurrency = sub.currency || (normSym.endsWith(".TO") || normSym.endsWith(".V") || normSym.endsWith(".NE") || normSym.endsWith(".CN") ? "CAD" : "USD");

    return {
      symbol: normSym,
      currency: nativeCurrency,
      longName: meta.longName || meta.shortName || null,
      instrumentType: meta.instrumentType || null,
      regPrice,
      regChgPct: meta.regularMarketChangePercent != null ? cleanNum(meta.regularMarketChangePercent, 2) : null,
      extPrice,
      extDiffPct,
      livePrice,
      session,
      is_current_session: isCurrentSession,
      quote_date_et: quoteDateEt,
      change_basis: isCurrentSession
        ? "vs previous close"
        : `last completed session (${quoteDateEt || "prior session"}) vs its previous close — not a current-session move`,
      updated_et: mh.updated_et,
      prevClose: prevCloseRaw != null ? cleanNum(prevCloseRaw, dec) : null,
      prev_close_basis: prevCloseBasis || "Unavailable — no previous-day close in meta or fetched bars (chartPreviousClose is range-start, not previous close)",
      fiftyTwoWeekHigh: meta.fiftyTwoWeekHigh != null && Number.isFinite(Number(meta.fiftyTwoWeekHigh)) ? cleanNum(Number(meta.fiftyTwoWeekHigh) / divScale, dec) : null,
      fiftyTwoWeekLow: meta.fiftyTwoWeekLow != null && Number.isFinite(Number(meta.fiftyTwoWeekLow)) ? cleanNum(Number(meta.fiftyTwoWeekLow) / divScale, dec) : null,
      quoteTimeIso: lastTs ? new Date(lastTs * 1000).toISOString() : new Date().toISOString(),
    };
  });
}

async function fetchFxRate(bypass = false) {
  const ck = "fx:USDCAD";
  const hit = getCached(ck, 45_000, bypass);
  if (hit) return hit;

  try {
    const tick = await fetchRealtimeTick("CAD=X", bypass);
    if (tick?.livePrice > 0.5 && tick?.livePrice < 3) {
      const chgPct = tick.regChgPct != null
        ? tick.regChgPct
        : (tick.prevClose ? cleanNum(((tick.livePrice - tick.prevClose) / tick.prevClose) * 100, 2) || 0 : 0);
      return setCached(ck, {
        pair: "USD/CAD",
        usd_cad: Number(tick.livePrice.toFixed(4)),
        chg_pct: chgPct,
        updated_at: tick.quoteTimeIso || new Date().toISOString(),
        as_of: tick.quoteTimeIso || new Date().toISOString(),
        delay_notice: "Real-time / Market Indicative",
        source: "Yahoo Finance CAD=X",
      });
    }
  } catch (e: any) {
    console.warn("[FX] Yahoo CAD=X failed:", e?.message || e);
  }

  try {
    const res = await fetch("https://open.er-api.com/v6/latest/USD", { signal: AbortSignal.timeout(4500) });
    if (res.ok) {
      const j: any = await res.json();
      const rate = Number(j?.rates?.CAD);
      if (Number.isFinite(rate) && rate > 0.5) {
        return setCached(ck, {
          pair: "USD/CAD",
          usd_cad: Number(rate.toFixed(4)),
          chg_pct: null,
          updated_at: new Date().toISOString(),
          as_of: new Date().toISOString(),
          delay_notice: "Daily Reference Rate",
          source: "ExchangeRate-API",
        });
      }
    }
  } catch (e: any) {
    console.warn("[FX] ExchangeRate-API failed:", e?.message || e);
  }

  const stale = getStaleCached(ck);
  if (stale?.data?.usd_cad) return { ...stale.data, stale_fallback: true, delay_notice: "Cached Fallback", cached_at: new Date(stale.ts).toISOString() };
  return { pair: "USD/CAD", usd_cad: null, chg_pct: null, updated_at: new Date().toISOString(), as_of: null, delay_notice: "FX unavailable (upstream failed; no static rate shown)", source: "Unavailable", stale_fallback: true };
}

async function fetchYahooHistory(symbol: string, range = "2y", bypass = false): Promise<Bar[]> {
  const normSym = normSymInput(symbol);
  const isCrypto = normSym.endsWith("-USD");
  const ttl = isCrypto ? 15_000 : (range === "1mo" ? 35_000 : 60_000);
  const ck = `yf:${normSym}:${range}`;
  return withSWR(ck, ttl, bypass, async () => {
    const r = await fetchYahooChartRaw(normSym, range, "1d", false);
    const ts: number[] = r.timestamp || [];
    const q = r.indicators?.quote?.[0] || {};
    const sub = normalizeYahooSubunit(r?.meta?.currency);
    const divScale = sub.div;
    const bars: Bar[] = [];
    const seen = new Set<string>();
    for (let i = 0; i < ts.length; i++) {
      const rawC = q.close?.[i] != null && Number.isFinite(Number(q.close[i])) ? Number(q.close[i]) / divScale : null;
      if (rawC == null || !Number.isFinite(rawC)) continue;
      const dec = rawC < 2 ? 4 : 2;
      const c = cleanNum(rawC, dec);
      if (c === null) continue;
      const d = new Date(ts[i] * 1000).toISOString().slice(0, 10);
      if (seen.has(d)) continue;
      seen.add(d);
      const oRaw = q.open?.[i] != null && Number.isFinite(Number(q.open[i])) ? Number(q.open[i]) / divScale : null;
      const hRaw = q.high?.[i] != null && Number.isFinite(Number(q.high[i])) ? Number(q.high[i]) / divScale : null;
      const lRaw = q.low?.[i] != null && Number.isFinite(Number(q.low[i])) ? Number(q.low[i]) / divScale : null;
      const o = cleanNum(oRaw, dec) ?? c;
      bars.push({
        date: d,
        open: o,
        high: cleanNum(hRaw, dec) ?? Math.max(o, c),
        low: cleanNum(lRaw, dec) ?? Math.min(o, c),
        close: c,
        volume: Number(q.volume?.[i] || 0),
      });
    }
    if (!bars.length) throw new Error(`NOT_FOUND:${normSym}`);
    try {
      const rawDivs = r.events?.dividends ? Object.values(r.events.dividends) : [];
      const divs = (rawDivs as any[])
        .filter((x) => Number(x?.amount) > 0 && Number(x?.date) > 0)
        .sort((a, b) => Number(b.date) - Number(a.date));
      if (divs.length >= 2) {
        const yrFactor = range === "5y" ? 5 : 2;
        const nowSec = Math.floor(Date.now() / 1000);
        const twoYrCount = divs.filter((d) => Number(d.date) >= nowSec - 740 * 86400).length;
        const freqNum = twoYrCount >= 18 ? 12 : twoYrCount >= 6 ? 4 : twoYrCount >= 3 ? 2 : 1;
        const freqLabel = freqNum === 12 ? "Paid Monthly" : freqNum === 4 ? "Paid Every 3 Mos" : freqNum === 2 ? "Paid Twice/Yr" : "Paid Yearly";
        const lastAmt = Number(divs[0].amount);
        const sliceN = divs.slice(0, freqNum);
        const ttmSum = sliceN.reduce((s, d) => s + Number(d.amount || 0), 0);
        const avgAmt = sliceN.length ? ttmSum / sliceN.length : lastAmt;
        const annualDiv = lastAmt > avgAmt * 1.6 ? Number(ttmSum.toFixed(3)) : Number((lastAmt * freqNum).toFixed(3));
        const yrAgo = divs[freqNum]?.amount ? Number(divs[freqNum].amount) : null;
        const growth1y = yrAgo && yrAgo > 0 ? Number((((lastAmt - yrAgo) / yrAgo) * 100).toFixed(1)) : null;
        const lastExDate = new Date(Number(divs[0].date) * 1000).toISOString().slice(0, 10);
        setCached(`div:${normSym}`, {
          annual_div: annualDiv, last_amt: Number(lastAmt.toFixed(3)), last_ex_date: lastExDate,
          freq_num: freqNum, freq_label: freqLabel, growth_1y_pct: growth1y, events_sampled: divs.length / yrFactor,
        });
      }
    } catch (_) {}
    return bars;
  });
}

/**
 * Wilder RSI(14): seeded with the simple average of the first 14 gains/
 * losses, then Wilder smoothing ((prev*13)+current)/14. Null until 14
 * price changes exist. Flat series (no gains, no losses) = null (no signal, not a fake 50); all gains
 * = 100; all losses = 0. This is the single RSI used by analyze, macro,
 * sector scan, multibagger and penny screens.
 */
function wilderRsi(closes: number[]): number | null {
  if (!Array.isArray(closes) || closes.length < 15) return null;
  let avgG = 0, avgL = 0;
  for (let i = 1; i <= 14; i++) {
    const d = closes[i] - closes[i - 1];
    if (d > 0) avgG += d; else avgL -= d;
  }
  avgG /= 14; avgL /= 14;
  for (let i = 15; i < closes.length; i++) {
    const d = closes[i] - closes[i - 1];
    avgG = (avgG * 13 + (d > 0 ? d : 0)) / 14;
    avgL = (avgL * 13 + (d < 0 ? -d : 0)) / 14;
  }
  if (avgG === 0 && avgL === 0) return null;
  if (avgL === 0) return 100;
  if (avgG === 0) return 0;
  return Number((100 - 100 / (1 + avgG / avgL)).toFixed(2));
}

function computeTechnicals(bars: Bar[]): Bar[] {
  const out = bars.map((b) => ({ ...b }));
  if (!out.length) return out;
  const dec = out[out.length - 1].close < 2 ? 4 : 2;
  let ema20 = out[0].close, ema12 = out[0].close, ema26 = out[0].close, macdSig = 0;
  let avgG = 0, avgL = 0;
  for (let i = 0; i < out.length; i++) {
    const c = out[i].close;
    // Full windows only: a partial-window average is never labelled
    // SMA20/SMA50/SMA200/Bollinger/20D-VWAP. Insufficient bars = null.
    const win = (n: number) => (i + 1 >= n ? out.slice(i + 1 - n, i + 1) : null);
    const s20 = win(20), s50 = win(50), s200 = win(200);
    const smaOf = (w: Bar[] | null) => (w ? w.reduce((sum, x) => sum + x.close, 0) / w.length : null);
    const sma20 = smaOf(s20), sma50 = smaOf(s50), sma200 = smaOf(s200);
    const std20 = s20 && sma20 != null ? Math.sqrt(s20.reduce((sum, x) => sum + (x.close - sma20) ** 2, 0) / s20.length) : null;
    // 20-day rolling VWAP (typical price x volume over the last 20 daily
    // bars) — not an intraday/today VWAP. Null with zero total volume
    // instead of silently substituting the close.
    let vwap: number | null = null;
    if (s20) {
      let tpv = 0, vs = 0;
      for (const x of s20) {
        if (x.volume > 0) { tpv += ((x.high + x.low + x.close) / 3) * x.volume; vs += x.volume; }
      }
      vwap = vs > 0 ? tpv / vs : null;
    }
    // ATR(14): simple mean of the last 14 true ranges; needs 14 prior
    // closes, so null before bar 15 (index 14).
    let atr: number | null = null;
    if (i >= 14) {
      let trS = 0;
      for (let j = i - 13; j <= i; j++) {
        const pc = out[j - 1].close;
        trS += Math.max(out[j].high - out[j].low, Math.abs(out[j].high - pc), Math.abs(out[j].low - pc));
      }
      atr = trS / 14;
    }
    ema20 = i === 0 ? c : c * (2 / 21) + ema20 * (1 - 2 / 21);
    ema12 = i === 0 ? c : c * (2 / 13) + ema12 * (1 - 2 / 13);
    ema26 = i === 0 ? c : c * (2 / 27) + ema26 * (1 - 2 / 27);
    const macd = ema12 - ema26;
    macdSig = i === 0 ? macd : macd * (2 / 10) + macdSig * (1 - 2 / 10);
    // Wilder RSI, seeded at i=14 (see wilderRsi); null before that.
    let rsi: number | null = null;
    if (i >= 1 && i <= 14) {
      const d = c - out[i - 1].close;
      if (d > 0) avgG += d / 14; else avgL -= d / 14;
    } else if (i > 14) {
      const d = c - out[i - 1].close;
      avgG = (avgG * 13 + (d > 0 ? d : 0)) / 14;
      avgL = (avgL * 13 + (d < 0 ? -d : 0)) / 14;
    }
    if (i >= 14) {
      rsi = avgG === 0 && avgL === 0 ? null : avgL === 0 ? 100 : avgG === 0 ? 0 : 100 - 100 / (1 + avgG / avgL);
    }
    out[i].sma20 = sma20 != null ? cleanNum(sma20, dec) : null;
    out[i].sma50 = sma50 != null ? cleanNum(sma50, dec) : null;
    out[i].sma200 = sma200 != null ? cleanNum(sma200, dec) : null;
    out[i].ema20 = cleanNum(ema20, dec);
    out[i].vwap = vwap != null ? cleanNum(vwap, dec) : null;
    out[i].atr = atr != null ? cleanNum(atr, dec) : null;
    out[i].bb_upper = sma20 != null && std20 != null ? cleanNum(sma20 + 2 * std20, dec) : null;
    out[i].bb_lower = sma20 != null && std20 != null ? cleanNum(sma20 - 2 * std20, dec) : null;
    out[i].rsi = rsi != null ? cleanNum(rsi, 2) : null;
    // MACD is a price difference: fixed 3dp rounds penny-stock MACD to
    // 0.000 (P1-17 sweep). Scale decimals to the price magnitude.
    const macdDec = c < 2 ? 6 : c < 20 ? 4 : 3;
    out[i].macd = cleanNum(macd, macdDec);
    out[i].macd_signal = cleanNum(macdSig, macdDec);
    out[i].macd_hist = cleanNum(macd - macdSig, macdDec);
  }
  return out;
}

/** Realized equity Beta vs S&P 500 (SPY) from overlapping daily closing returns (>= 60 trading days). */
function computeRealizedBetaVsSpy(bars: Bar[], spyBars: Bar[]): number | null {
  if (!bars?.length || !spyBars?.length) return null;
  const symRet = new Map<string, number>();
  for (let i = 1; i < bars.length; i++) {
    const p0 = bars[i - 1]?.close, p1 = bars[i]?.close;
    if (p0 > 0 && p1 > 0 && bars[i]?.date) symRet.set(bars[i].date, (p1 - p0) / p0);
  }
  const pairs: { rs: number; rm: number }[] = [];
  for (let i = 1; i < spyBars.length; i++) {
    const p0 = spyBars[i - 1]?.close, p1 = spyBars[i]?.close;
    const d = spyBars[i]?.date;
    if (p0 > 0 && p1 > 0 && d && symRet.has(d)) {
      pairs.push({ rs: symRet.get(d)!, rm: (p1 - p0) / p0 });
    }
  }
  if (pairs.length < 60) return null;
  const n = pairs.length;
  const meanS = pairs.reduce((s, p) => s + p.rs, 0) / n;
  const meanM = pairs.reduce((s, p) => s + p.rm, 0) / n;
  let cov = 0, varM = 0;
  for (const p of pairs) {
    cov += (p.rs - meanS) * (p.rm - meanM);
    varM += (p.rm - meanM) ** 2;
  }
  if (!(varM > 0)) return null;
  return cleanNum(cov / varM, 2);
}

const BULL_WORDS = ["surge", "soar", "rally", "beat", "record", "upgrade", "buy", "growth", "inflow", "boom", "gain", "rise", "jump", "strong", "high", "climb", "boost", "rebound", "defend", "outperform", "overweight", "easing", "steadies", "hyperscaler", "approval", "buyback", "contract", "raise", "rose", "grew"];
const BEAR_WORDS = ["drop", "fall", "plunge", "miss", "downgrade", "underperform", "underweight", "sell", "slump", "crash", "risk", "fear", "warning", "cut", "lower", "lawsuit", "probe", "recall", "decline", "tumble", "tumult", "upheaval", "departure", "exit", "resign", "roil", "liquidation", "crater", "shock", "blockade", "hike", "crisis", "outflow", "selloff", "disappoint", "sink", "slide", "slip", "dip", "weaken", "retreat", "pullback", "down", "fell", "sank", "sunk", "slid"];

function classifyHeadline(text: string, contextTerms?: string[]): { sentiment: "Bullish" | "Bearish" | "Neutral"; tag: string } {
  const low = text.toLowerCase();
  // Keyword-only sentiment with negation handling (P1-22): a bull/bear
  // keyword preceded within 3 words by a negator ("not", "no", "never",
  // "fails to", "without"...) counts for the opposite side, so
  // "not a buy" / "no growth" are not bullish. Still a keyword heuristic,
  // labelled as such wherever the mood is shown.
  const tokens = low.replace(/[^a-z0-9'\- ]/g, " ").split(/\s+/).filter(Boolean);
  const NEGATORS = new Set(["not", "no", "never", "without", "fails", "fail", "failed", "isn't", "isnt", "aren't", "arent", "doesn't", "doesnt", "don't", "dont", "won't", "wont", "cannot", "can't", "cant", "hardly", "barely", "avoids", "avoided", "denies", "denied"]);
  // Inflections: slides/sliding, slipped/slipping (doubled consonant),
  // declines/declining (dropped e), rallied/rallies (y->i).
  const stemHit = (tok: string, w: string) => {
    if (tok === w || tok === w + "s" || tok === w + "es" || tok === w + "ed" || tok === w + "ing" || tok === w + "d") return true;
    if (w.endsWith("e") && (tok === w.slice(0, -1) + "ing" || tok === w.slice(0, -1) + "ed")) return true;
    const last = w[w.length - 1];
    if (/[bcdfgklmnprstz]/.test(last) && (tok === w + last + "ed" || tok === w + last + "ing")) return true;
    if (w.endsWith("y") && (tok === w.slice(0, -1) + "ied" || tok === w.slice(0, -1) + "ies")) return true;
    return false;
  };
  // Price-move verbs outweigh generic words: "TSX gains as Shopify
  // slides" is about Shopify falling, not bullish.
  const BULL_MOVE = ["surge", "soar", "rally", "jump", "climb", "rebound", "rose"];
  const BEAR_MOVE = ["drop", "fall", "plunge", "slump", "crash", "decline", "tumble", "sink", "slide", "slip", "dip", "retreat", "pullback", "fell", "sank", "slid"];
  let bull = 0, bear = 0;
  tokens.forEach((tok, i) => {
    const negated = tokens.slice(Math.max(0, i - 3), i).some((t) => NEGATORS.has(t));
    if (BULL_WORDS.some((w) => stemHit(tok, w))) { const wt = BULL_MOVE.some((w) => stemHit(tok, w)) ? 2 : 1; if (negated) bear += wt; else bull += wt; }
    if (BEAR_WORDS.some((w) => stemHit(tok, w))) { const wt = BEAR_MOVE.some((w) => stemHit(tok, w)) ? 2 : 1; if (negated) bull += wt; else bear += wt; }
  });
  // Ticker-context dominance: in a composite headline ("Index Jumps
  // Nearly 300 Points as Mining Stocks Rally and Shopify Slides") the
  // index/sector words must not outweigh the named company's own move.
  // If a context term (ticker or company name) appears in a clause with
  // a price-move verb, score that clause alone for this ticker.
  let contextDecided = false;
  const terms = (contextTerms || []).map((t) => t.toLowerCase().replace(/[^a-z0-9'\- ]/g, " ").split(/\s+/).filter(Boolean)).filter((t) => t.length);
  if (terms.length) {
    const clauses = low.split(/[,;:|]|\b(?:as|and|but|while|amid|despite|even as)\b/).map((c) => c.trim()).filter(Boolean);
    for (const clause of clauses) {
      const ctoks = clause.replace(/[^a-z0-9'\- ]/g, " ").split(/\s+/).filter(Boolean);
      const mentionAt = ctoks.findIndex((_, i) => terms.some((term) => term.every((w, j) => ctoks[i + j] === w)));
      if (mentionAt < 0) continue;
      // Move verb within 4 tokens after the mention (or 2 before, e.g.
      // "slides hit Shopify"), respecting negation.
      let cBull = 0, cBear = 0;
      ctoks.forEach((tok, i) => {
        if (i < mentionAt - 2 || i > mentionAt + 5) return;
        const negated = ctoks.slice(Math.max(0, i - 3), i).some((t) => NEGATORS.has(t));
        if (BULL_MOVE.some((w) => stemHit(tok, w))) { if (negated) cBear += 2; else cBull += 2; }
        if (BEAR_MOVE.some((w) => stemHit(tok, w))) { if (negated) cBull += 2; else cBear += 2; }
      });
      if (cBull !== cBear) { bull = cBull; bear = cBear; contextDecided = true; break; }
    }
  }
  // Explicit analyst-rating language outranks generic keywords:
  // "Buy Ahead ... (Rating Upgrade)" is bullish, not bearish.
  if (!contextDecided && /\b(upgrad\w*|initiates?\s+(?:with\s+)?buy|reiterates?\s+buy|buy\s+rating|overweight|outperform)\b/.test(low)) bull += 3;
  if (!contextDecided && /\b(downgrad\w*|initiates?\s+(?:with\s+)?sell|sell\s+rating|underweight|underperform)\b/.test(low)) bear += 3;
  // Tag regexes use word boundaries (P1-22): "rate" inside "strategy" /
  // "separate" is not Fed, "sec" inside "second"/"sector" is not crypto.
  let tag = "Market Wire";
  if (/\b(ceo|executive|depart\w*|resign\w*|step\s*down|shakeup|successor|board|lawsuit|probe|recall)\b/.test(low) || /\bsteps?\s+down\b/.test(low)) tag = "Breaking Leadership / Event";
  else if (/\b(downgrad\w*|upgrad\w*|underperform|underweight|initiates?)\b/.test(low) || /\bcuts?\s+to\b/.test(low) || /\bto\s+(hold|sell)\b/.test(low) || /\bprice\s*target\b/.test(low)) tag = "Wall St. Rating / Target";
  else if (/\b(fed|federal reserve|powell|rate|rates|cpi|ppi|inflation|yield|yields|treasury|cad|loonie)\b/.test(low) || /\bbank of canada\b/.test(low)) tag = "Fed & Macro Policy";
  else if (/\b(oil|crude|opec|blockade|tariff|tariffs|sanction|sanctions|gold|commodity|commodities)\b/.test(low)) tag = "Commodities & Geopolitics";
  else if (/\b(etf|etfs|liquidation|bitcoin|crypto|staking|msci|sec)\b/.test(low)) tag = "Institutional / Crypto Flow";
  else if (/\b(earnings|revenue|eps|guidance|quarter|quarterly|forecast)\b/.test(low)) tag = "Earnings & Wall St.";
  const sentiment = bull > bear ? "Bullish" : bear > bull ? "Bearish" : "Neutral";
  return { sentiment, tag };
}

function cleanHtmlEntities(s: string): string {
  return s
    .replace(/<!\[CDATA\[|\]\]>/g, "")
    .replace(/&amp;/g, "&")
    .replace(/&quot;/g, '"')
    .replace(/&#39;|&apos;|&#x27;/g, "'")
    .replace(/&rsquo;|&lsquo;/g, "'")
    .replace(/&ldquo;|&rdquo;/g, '"')
    .replace(/<[^>]+>/g, "")
    .trim();
}

const SEC_UA = {
  "User-Agent": "MarketPulseCloud/27.0 (research@marketpulse.app)",
  "Accept": "application/json, text/xml, */*",
};
let _secNextSlot = 0;
async function secFetch(url: string, timeoutMs = 7000, maxRetries = 2): Promise<Response> {
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    const now = Date.now();
    const waitMs = Math.max(0, _secNextSlot - now);
    _secNextSlot = Math.max(now, _secNextSlot) + 125; // <= 8 req/sec (under SEC 10 req/sec limit)
    if (waitMs > 0) await new Promise((r) => setTimeout(r, waitMs));
    try {
      const res = await fetch(url, { headers: SEC_UA, signal: AbortSignal.timeout(timeoutMs) });
      if ((res.status === 429 || res.status >= 500) && attempt < maxRetries) {
        await new Promise((r) => setTimeout(r, 350 * Math.pow(2, attempt)));
        continue;
      }
      return res;
    } catch (e) {
      if (attempt >= maxRetries) throw e;
      await new Promise((r) => setTimeout(r, 350 * Math.pow(2, attempt)));
    }
  }
  throw new Error("SEC fetch failed");
}
const CUSIP_CACHE = new Map<string, { ticker: string | null; name: string; securityType: string; ts: number }>();

function xmlTag(block: string, tag: string): string {
  const m = block.match(new RegExp(`<(?:[a-zA-Z0-9_]+:)?${tag}(?:\\s(?:[^/>]|/(?!>))*)?>([\\s\\S]*?)<\\/(?:[a-zA-Z0-9_]+:)?${tag}>`, "i"));
  return m ? m[1].trim() : "";
}
function xmlVal(block: string, tag: string): string {
  const inner = xmlTag(block, tag);
  if (!inner) return "";
  return cleanHtmlEntities(xmlTag(inner, "value") || inner);
}
function xmlAll(block: string, tag: string): string[] {
  return block.match(new RegExp(`<(?:[a-zA-Z0-9_]+:)?${tag}(?:\\s(?:[^/>]|/(?!>))*)?>[\\s\\S]*?<\\/(?:[a-zA-Z0-9_]+:)?${tag}>`, "gi")) || [];
}

let _yfCrumbInflight: Promise<{ cookie: string; crumb: string } | null> | null = null;
let _yfCrumbBlockedAt = 0;
const _yqInflight = new Map<string, Promise<any>>();
const YF_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

/** Obtain & cache a Yahoo Finance session cookie + crumb for verified quoteSummary modules (single-flight + negative-backoff locked). */
async function getYahooCrumb(forceRefresh = false): Promise<{ cookie: string; crumb: string } | null> {
  const hit = getCached("yf_crumb_v1", 21_600_000, forceRefresh);
  if (hit) return hit;
  const blockedAge = Date.now() - _yfCrumbBlockedAt;
  if (_yfCrumbBlockedAt > 0 && blockedAge < (forceRefresh ? 15_000 : 90_000)) return null;
  if (_yfCrumbInflight) return _yfCrumbInflight;
  _yfCrumbInflight = (async () => {
    try {
      for (let attempt = 0; attempt < 2; attempt++) {
        try {
          const r1 = await fetch("https://fc.yahoo.com", { headers: { "User-Agent": YF_UA }, redirect: "manual", signal: AbortSignal.timeout(4500) });
          const rawSet = (r1.headers as any).getSetCookie ? (r1.headers as any).getSetCookie() : [r1.headers.get("set-cookie") || ""];
          const cookie = (rawSet as string[]).map((c) => String(c || "").split(";")[0]).filter(Boolean).join("; ");
          if (cookie) {
            const hosts = attempt === 0 ? ["query1.finance.yahoo.com", "query2.finance.yahoo.com"] : ["query2.finance.yahoo.com", "query1.finance.yahoo.com"];
            for (const host of hosts) {
              const r2 = await fetch(`https://${host}/v1/test/getcrumb`, {
                headers: { "User-Agent": YF_UA, Cookie: cookie },
                signal: AbortSignal.timeout(4500),
              }).catch(() => null);
              const crumb = r2 && r2.ok ? (await r2.text()).trim() : "";
              if (crumb && !crumb.includes("<") && crumb.length < 40) {
                _yfCrumbBlockedAt = 0;
                return setCached("yf_crumb_v1", { cookie, crumb });
              }
            }
          }
        } catch { /* retry once below */ }
        if (attempt === 0) await sleepMs(450);
      }
      _yfCrumbBlockedAt = Date.now();
      return null;
    } finally {
      _yfCrumbInflight = null;
    }
  })();
  return _yfCrumbInflight;
}

/** Fetch live fundamental, valuation, ownership, and insider summary from Yahoo Finance v10. */
async function fetchYahooQuoteSummary(symbol: string, bypass = false) {
  const normSym = normSymInput(symbol);
  if (!normSym || normSym.endsWith("=F") || normSym.startsWith("^") || normSym.endsWith("=X") || normSym.endsWith("-USD")) return null;
  const ck = `yqs:${normSym}`;
  const hit = getCached(ck, 21_600_000, bypass);
  if (hit) return hit;
  if (_yfCrumbBlockedAt > 0 && Date.now() - _yfCrumbBlockedAt < (bypass ? 15_000 : 90_000)) return null;
  if (!bypass && _yqInflight.has(ck)) return _yqInflight.get(ck);

  const run = (async () => {
    let forceNewCrumb = false;
    for (let attempt = 0; attempt < 2; attempt++) {
      const auth = await getYahooCrumb(forceNewCrumb);
      if (!auth) break;
      try {
        const mods = "summaryDetail,defaultKeyStatistics,financialData,price,majorHoldersBreakdown,institutionOwnership,fundOwnership,insiderHolders,netSharePurchaseActivity,insiderTransactions,assetProfile,recommendationTrend,earningsTrend,earningsHistory,upgradeDowngradeHistory,calendarEvents,secFilings,topHoldings,fundProfile";
        const host = attempt === 0 ? "query1.finance.yahoo.com" : "query2.finance.yahoo.com";
        const u = `https://${host}/v10/finance/quoteSummary/${encodeURIComponent(normSym)}?modules=${mods}&crumb=${encodeURIComponent(auth.crumb)}`;
        const res = await fetch(u, {
          headers: { "User-Agent": YF_UA, Cookie: auth.cookie },
          signal: AbortSignal.timeout(5500),
        });
        if (res.status === 401 || res.status === 403) {
          if (CACHE.get("yf_crumb_v1")?.data?.crumb === auth.crumb) CACHE.delete("yf_crumb_v1");
          forceNewCrumb = true;
          if (attempt === 0) continue;
          return null;
        }
        if ((res.status === 429 || res.status >= 500) && attempt === 0) {
          forceNewCrumb = false;
          await sleepMs(500);
          continue;
        }
        if (!res.ok) return null;
        const j: any = await res.json();
        const d = j?.quoteSummary?.result?.[0];
        if (!d) return null;
      const sd = d.summaryDetail || {}, ks = d.defaultKeyStatistics || {}, fd = d.financialData || {}, pr = d.price || {};
      const mh = d.majorHoldersBreakdown || {}, np = d.netSharePurchaseActivity || {}, ap = d.assetProfile || {};
      const rawPct = (obj: any) => (obj?.raw != null && Number.isFinite(Number(obj.raw)) ? Number((Number(obj.raw) * 100).toFixed(2)) : null);
      const rawNum = (obj: any, dec = 2) => (obj?.raw != null && Number.isFinite(Number(obj.raw)) ? Number(Number(obj.raw).toFixed(dec)) : null);
      const divRaw = sd.yield?.raw ?? ks.yield?.raw ?? sd.dividendYield?.raw ?? sd.trailingAnnualDividendYield?.raw;
      const out = {
        source: "Yahoo Finance QuoteSummary",
        // Fetch time of this snapshot; cached up to 6h, so consumers must
        // label key stats with this as-of, never as live/current.
        as_of: new Date().toISOString(),
        fetched_at: new Date().toISOString(),
        cache_ttl_hours: 6,
        sector: ap.sector || null,
        industry: ap.industry || null,
        trailing_pe: rawNum(sd.trailingPE, 2),
        forward_pe: rawNum(ks.forwardPE ?? sd.forwardPE, 2),
        beta: rawNum(sd.beta ?? ks.beta ?? ks.beta3Year, 2),
        market_cap: sd.marketCap?.raw ?? null,
        total_assets: sd.totalAssets?.raw ?? null,
        dividend_yield_pct: divRaw != null && Number.isFinite(Number(divRaw)) && Number(divRaw) > 0 ? Number((Number(divRaw) * 100).toFixed(2)) : null,
        profit_margin_pct: rawPct(fd.profitMargins),
        revenue_growth_pct: rawPct(fd.revenueGrowth),
        roe_pct: rawPct(fd.returnOnEquity),
        debt_to_equity: rawNum(fd.debtToEquity, 2),
        target_mean_price: rawNum(fd.targetMeanPrice, 2),
        target_high_price: rawNum(fd.targetHighPrice, 2),
        target_low_price: rawNum(fd.targetLowPrice, 2),
        analyst_count: fd.numberOfAnalystOpinions?.raw ?? null,
        recommendation_key: fd.recommendationKey ? String(fd.recommendationKey).toUpperCase().replace(/_/g, " ") : null,
        insiders_pct_held: rawPct(mh.insidersPercentHeld),
        institutions_pct_held: rawPct(mh.institutionsPercentHeld),
        institutions_float_pct_held: rawPct(mh.institutionsFloatPercentHeld),
        institutions_count: mh.institutionsCount?.raw ?? null,
        institution_holders: (d.institutionOwnership?.ownershipList || []).slice(0, 15).map((h: any) => ({
          organization: String(h.organization || "Institution").trim(),
          shares: h.position?.raw != null && Number.isFinite(Number(h.position.raw)) ? Number(h.position.raw) : null,
          shares_fmt: h.position?.fmt || "",
          pct_held: rawPct(h.pctHeld),
          value: h.value?.raw != null && Number.isFinite(Number(h.value.raw)) ? Number(h.value.raw) : null,
          value_fmt: h.value?.fmt || "",
          pct_change: rawPct(h.pctChange),
          report_date: h.reportDate?.fmt || "",
        })),
        fund_holders: (d.fundOwnership?.ownershipList || []).slice(0, 15).map((h: any) => ({
          organization: String(h.organization || "Mutual Fund").trim(),
          shares: h.position?.raw != null && Number.isFinite(Number(h.position.raw)) ? Number(h.position.raw) : null,
          shares_fmt: h.position?.fmt || "",
          pct_held: rawPct(h.pctHeld),
          value: h.value?.raw != null && Number.isFinite(Number(h.value.raw)) ? Number(h.value.raw) : null,
          value_fmt: h.value?.fmt || "",
          pct_change: rawPct(h.pctChange),
          report_date: h.reportDate?.fmt || "",
        })),
        individual_holders: (d.insiderHolders?.holders || []).slice(0, 15).map((h: any) => {
          const direct = h.positionDirect?.raw != null && Number.isFinite(Number(h.positionDirect.raw)) ? Number(h.positionDirect.raw) : null;
          const indirect = h.positionIndirect?.raw != null && Number.isFinite(Number(h.positionIndirect.raw)) ? Number(h.positionIndirect.raw) : null;
          return {
            name: String(h.name || "Individual").trim(),
            relation: String(h.relation || "Insider / Individual").trim(),
            transaction: String(h.transactionDescription || "").trim(),
            latest_trans_date: h.latestTransDate?.fmt || "",
            shares_direct: direct,
            direct_date: h.positionDirectDate?.fmt || "",
            shares_indirect: indirect,
            indirect_date: h.positionIndirectDate?.fmt || "",
            total_shares: (direct != null || indirect != null) ? ((direct ?? 0) + (indirect ?? 0)) : null,
          };
        }),
        net_insider_6m: np?.netInfoCount?.raw != null ? {
          period: "6M",
          period_label: "Trailing 6 months (Yahoo net share purchase activity)",
          buy_count: np.buyInfoCount?.raw ?? null,
          buy_shares: np.buyInfoShares?.raw ?? null,
          sell_count: np.sellInfoCount?.raw ?? null,
          sell_shares: np.sellInfoShares?.raw ?? null,
          net_shares: np.netInfoShares?.raw ?? null,
          total_insider_shares: np.totalInsiderShares?.raw ?? null,
        } : null,
        insider_transactions: (d.insiderTransactions?.transactions || []).slice(0, 40).map((t: any) => {
          const insiderName = String(t.filerName || "Insider").trim();
          const role = String(t.filerRelation || "Officer/Director").trim();
          const txt = String(t.transactionText || "").trim();
          const low = txt.toLowerCase();
          const isIssuer = /\(issuer\)/i.test(insiderName) || /\bissuer\b/i.test(role);
          const shares = t.shares?.raw != null && Number.isFinite(Number(t.shares.raw)) ? Number(t.shares.raw) : null;
          const val = t.value?.raw != null && Number.isFinite(Number(t.value.raw)) ? Number(t.value.raw) : null;
          const px = shares && shares > 0 && val && val > 0 ? Number((val / shares).toFixed(2)) : null;
          const insCur = String(sd.currency || pr.currency || (isCaListedSym(normSym) ? "CAD" : "USD")).toUpperCase();
          const baseCode = /\bgift\b/i.test(low) ? "G"
            : /\b(tax|withhold)/i.test(low) ? "F"
            : /\b(exercise|conver)/i.test(low) ? "M"
            : low.includes("purchase") || low.includes("buy") ? "P"
            : low.includes("sale") || low.includes("sell") ? "S"
            : low.includes("disposition") ? "D"
            : low.includes("award") || low.includes("grant") ? "A"
            : "M";
          const code = isIssuer ? "I" : baseCode;
          const tx_label = isIssuer
            ? (baseCode === "P" ? "Corporate Buyback (Issuer)" : "Corporate Issuer Event")
            : (FORM4_CODE_LABELS[code] || txt || "Disclosed Trade");
          return {
            insider: insiderName,
            role,
            code,
            tx_label,
            ad: code === "S" || code === "D" || code === "F" ? "D" : "A",
            tx_date: t.startDate?.fmt || "",
            file_date: t.startDate?.fmt || "",
            shares,
            price: px,
            currency: insCur,
            value_local: val,
            value_usd: insCur === "USD" ? val : null,
            post_shares: null,
            is_10b5_1: false,
            text: txt,
            ownership: t.ownership === "I" ? "Indirect" : "Direct",
            source: /\.(TO|V|NE|CN)$/.test(normSym) ? "Yahoo Finance / SEDI (Canadian Disclosures)" : "Yahoo Finance / Disclosures",
            sec_url: null,
          };
        }),
        profile: {
          summary: ap.longBusinessSummary ? String(ap.longBusinessSummary).trim() : null,
          website: ap.website || null,
          phone: ap.phone || null,
          address: [ap.address1, ap.city, ap.state, ap.zip, ap.country].filter(Boolean).join(", ") || null,
          hq: [ap.city, ap.state, ap.country].filter(Boolean).join(", ") || null,
          employees: ap.fullTimeEmployees ?? null,
          sector: ap.sector || null,
          industry: ap.industry || null,
          officers: (ap.companyOfficers || []).slice(0, 8).map((o: any) => ({
            name: String(o.name || "").trim(),
            title: String(o.title || "").trim(),
            age: o.age ?? null,
            year_born: o.yearBorn ?? null,
            pay_fmt: o.totalPay?.fmt || null,
          })),
          governance: ap.overallRisk != null ? {
            overall: Number(ap.overallRisk),
            audit: ap.auditRisk ?? null,
            board: ap.boardRisk ?? null,
            compensation: ap.compensationRisk ?? null,
            shareholder_rights: ap.shareHolderRightsRisk ?? null,
          } : null,
        },
        quote_summary: {
          prev_close: rawNum(sd.previousClose ?? pr.regularMarketPreviousClose, 2),
          open: rawNum(sd.open ?? pr.regularMarketOpen, 2),
          bid: rawNum(sd.bid, 2),
          bid_size: sd.bidSize?.raw ?? null,
          ask: rawNum(sd.ask, 2),
          ask_size: sd.askSize?.raw ?? null,
          day_low: rawNum(sd.dayLow ?? pr.regularMarketDayLow, 2),
          day_high: rawNum(sd.dayHigh ?? pr.regularMarketDayHigh, 2),
          fifty_two_week_low: rawNum(sd.fiftyTwoWeekLow, 2),
          fifty_two_week_high: rawNum(sd.fiftyTwoWeekHigh, 2),
          volume: sd.volume?.raw ?? pr.regularMarketVolume?.raw ?? null,
          avg_volume: sd.averageVolume?.raw ?? null,
          avg_volume_10d: sd.averageVolume10days?.raw ?? null,
          market_cap: sd.marketCap?.raw ?? pr.marketCap?.raw ?? null,
          beta: rawNum(sd.beta ?? ks.beta ?? ks.beta3Year, 2),
          trailing_pe: rawNum(sd.trailingPE, 2),
          trailing_eps: rawNum(ks.trailingEps, 2),
          forward_eps: rawNum(ks.forwardEps, 2),
          book_value: rawNum(ks.bookValue, 2),
          exchange: pr.exchangeName || pr.exchange || null,
          quote_type: pr.quoteType || null,
          currency: sd.currency || pr.currency || null,
        },
        trading_stats: {
          fifty_two_week_chg_pct: rawPct(ks["52WeekChange"]),
          sp500_52w_chg_pct: rawPct(ks.SandP52WeekChange),
          avg_volume_3m: sd.averageVolume?.raw ?? null,
          avg_volume_10d: sd.averageVolume10days?.raw ?? null,
          shares_short_prior: ks.sharesShortPriorMonth?.raw ?? null,
          short_pct_shares_out: rawPct(ks.shortPercentOfSharesOut),
          last_split_factor: ks.lastSplitFactor || null,
          last_split_date: ks.lastSplitDate?.fmt || null,
          most_recent_quarter: ks.mostRecentQuarter?.fmt || null,
          last_fiscal_year_end: ks.lastFiscalYearEnd?.fmt || null,
          next_fiscal_year_end: ks.nextFiscalYearEnd?.fmt || null,
        },
        sec_filings: (d.secFilings?.filings || []).slice(0, 15).map((f: any) => ({
          date: f.date || "",
          type: String(f.type || "").trim(),
          title: String(f.title || "").trim(),
          url: f.edgarUrl || null,
        })),
        valuation: {
          trailing_pe: rawNum(sd.trailingPE, 2),
          forward_pe: rawNum(ks.forwardPE ?? sd.forwardPE, 2),
          peg_ratio: rawNum(ks.pegRatio, 2),
          price_to_sales: rawNum(sd.priceToSalesTrailing12Months, 2),
          price_to_book: rawNum(ks.priceToBook, 2),
          ev_to_revenue: rawNum(ks.enterpriseToRevenue, 2),
          ev_to_ebitda: rawNum(ks.enterpriseToEbitda, 2),
          enterprise_value: ks.enterpriseValue?.raw ?? null,
          fifty_day_avg: rawNum(sd.fiftyDayAverage, 2),
          two_hundred_day_avg: rawNum(sd.twoHundredDayAverage, 2),
          fifty_two_week_low: rawNum(sd.fiftyTwoWeekLow, 2),
          fifty_two_week_high: rawNum(sd.fiftyTwoWeekHigh, 2),
        },
        financial_currency: String(fd.financialCurrency || "").toUpperCase() || null, // reporting currency of statements/FCF (may differ from listing, e.g. SHOP.TO reports USD)
        financial_health: {
          total_cash: fd.totalCash?.raw ?? null,
          total_cash_per_share: rawNum(fd.totalCashPerShare, 2),
          total_debt: fd.totalDebt?.raw ?? null,
          total_revenue: fd.totalRevenue?.raw ?? null,
          revenue_per_share: rawNum(fd.revenuePerShare, 2),
          gross_margin_pct: rawPct(fd.grossMargins),
          operating_margin_pct: rawPct(fd.operatingMargins),
          ebitda_margin_pct: rawPct(fd.ebitdaMargins),
          profit_margin_pct: rawPct(fd.profitMargins),
          roe_pct: rawPct(fd.returnOnEquity),
          roa_pct: rawPct(fd.returnOnAssets),
          free_cash_flow: fd.freeCashflow?.raw ?? null,
          operating_cash_flow: fd.operatingCashflow?.raw ?? null,
          current_ratio: rawNum(fd.currentRatio, 2),
          quick_ratio: rawNum(fd.quickRatio, 2),
          revenue_growth_pct: rawPct(fd.revenueGrowth),
          earnings_growth_pct: rawPct(fd.earningsGrowth),
        },
        short_and_div: {
          shares_outstanding: ks.sharesOutstanding?.raw ?? null,
          float_shares: ks.floatShares?.raw ?? null,
          shares_short: ks.sharesShort?.raw ?? null,
          short_ratio: rawNum(ks.shortRatio, 2),
          short_pct_float: rawPct(ks.shortPercentOfFloat),
          dividend_rate: rawNum(sd.dividendRate, 2),
          payout_ratio_pct: rawPct(sd.payoutRatio),
          five_yr_avg_yield_pct: rawNum(sd.fiveYearAvgDividendYield, 2),
          ex_dividend_date: d.calendarEvents?.exDividendDate?.fmt || sd.exDividendDate?.fmt || null,
          dividend_date: d.calendarEvents?.dividendDate?.fmt || null,
          next_earnings_date: d.calendarEvents?.earnings?.earningsDate?.[0]?.fmt || null,
        },
        analyst_plus: {
          currency: String(sd.currency || pr.currency || (isCaListedSym(normSym) ? "CAD" : "")).toUpperCase() || null, // listing currency only (never financialCurrency)
          target_low: rawNum(fd.targetLowPrice, 2),
          target_mean: rawNum(fd.targetMeanPrice, 2),
          target_median: rawNum(fd.targetMedianPrice, 2),
          target_high: rawNum(fd.targetHighPrice, 2),
          analyst_count: fd.numberOfAnalystOpinions?.raw ?? null,
          recommendation_key: fd.recommendationKey ? String(fd.recommendationKey).toUpperCase().replace(/_/g, " ") : null,
          recommendation_mean: rawNum(fd.recommendationMean, 2),
          trend: (d.recommendationTrend?.trend || []).slice(0, 4).map((t: any) => ({
            period: t.period,
            strongBuy: t.strongBuy != null ? Number(t.strongBuy) : null,
            buy: t.buy != null ? Number(t.buy) : null,
            hold: t.hold != null ? Number(t.hold) : null,
            sell: t.sell != null ? Number(t.sell) : null,
            strongSell: t.strongSell != null ? Number(t.strongSell) : null,
          })),
          upgrades: (d.upgradeDowngradeHistory?.history || []).slice(0, 12).map((u: any) => ({
            date: u.epochGradeDate != null && Number.isFinite(Number(u.epochGradeDate)) && Number(u.epochGradeDate) > 0 ? new Date(Number(u.epochGradeDate) * 1000).toISOString().slice(0, 10) : "",
            firm: String(u.firm || "").trim(),
            action: String(u.action || "").trim(),
            from_grade: String(u.fromGrade || "").trim(),
            to_grade: String(u.toGrade || "").trim(),
            pt_action: String(u.priceTargetAction || "").trim(),
            pt_current: u.currentPriceTarget > 0 ? Number(u.currentPriceTarget) : null,
            pt_prior: u.priorPriceTarget > 0 ? Number(u.priorPriceTarget) : null,
          })),
        },
        earnings_plus: {
          history: (d.earningsHistory?.history || []).slice(0, 4).map((e: any) => ({
            quarter: e.quarter?.fmt || "",
            period: e.period || "",
            eps_actual: rawNum(e.epsActual, 2),
            eps_est: rawNum(e.epsEstimate, 2),
            surprise_pct: rawPct(e.surprisePercent),
          })),
          trend: (d.earningsTrend?.trend || [])
            .filter((t: any) => ["0q", "+1q", "0y", "+1y"].includes(t.period))
            .map((t: any) => ({
              period: t.period,
              end_date: t.endDate || "",
              eps_avg: rawNum(t.earningsEstimate?.avg, 2),
              eps_year_ago: rawNum(t.earningsEstimate?.yearAgoEps, 2),
              eps_growth_pct: rawPct(t.earningsEstimate?.growth ?? t.growth),
              rev_avg: t.revenueEstimate?.avg?.raw ?? null,
              rev_fmt: t.revenueEstimate?.avg?.fmt || null,
              rev_growth_pct: rawPct(t.revenueEstimate?.growth),
              rev_up_30d: t.epsRevisions?.upLast30days?.raw ?? null,
              rev_down_30d: t.epsRevisions?.downLast30days?.raw ?? null,
            })),
        },
        is_etf: pr.quoteType === "ETF" || Boolean(d.fundProfile || (d.topHoldings?.holdings?.length)),
        etf_xray: (pr.quoteType === "ETF" || d.fundProfile || d.topHoldings?.holdings?.length) ? {
          category: d.fundProfile?.categoryName || null,
          family: d.fundProfile?.family || null,
          expense_ratio_pct: rawPct(d.fundProfile?.feesExpensesInvestment?.annualReportExpenseRatio ?? d.fundProfile?.feesExpensesInvestment?.netExpRatio ?? sd.annualReportExpenseRatio),
          yield_pct: divRaw != null && Number.isFinite(Number(divRaw)) && Number(divRaw) > 0 ? Number((Number(divRaw) * 100).toFixed(2)) : null,
          net_assets: sd.totalAssets?.raw ?? ks.totalAssets?.raw ?? null,
          top_holdings: (d.topHoldings?.holdings || []).slice(0, 10).map((h: any) => ({
            symbol: String(h.symbol || "").trim().toUpperCase(),
            name: String(h.holdingName || h.symbol || "Holding").trim(),
            weight_pct: rawPct(h.holdingPercent),
          })),
          sector_weights: (d.topHoldings?.sectorWeightings || []).map((sw: any) => {
            const k = Object.keys(sw || {})[0];
            return k ? { sector: k.replace(/_/g, " ").replace(/\b\w/g, (c) => c.toUpperCase()), weight_pct: rawPct(sw[k]) } : null;
          }).filter((x: any) => x && x.weight_pct != null && x.weight_pct > 0),
        } : null,
      };
        return setCached(ck, out);
      } catch (e: any) {
        if (attempt === 0) { await sleepMs(400); continue; }
        console.warn(`[YahooQuoteSummary] ${normSym} failed:`, e?.message || e);
        return null;
      }
    }
    return null;
  })();
  if (!bypass) {
    _yqInflight.set(ck, run);
    run.finally(() => { if (_yqInflight.get(ck) === run) _yqInflight.delete(ck); }).catch(() => {});
  }
  return run;
}

/** Fetch Annual, Quarterly & TTM Income Statement, Balance Sheet, Share Count & Cash Flow from Yahoo Finance timeseries API (no crumb required). */
async function fetchYahooFinancialsTimeseries(symbol: string, bypass = false) {
  const normSym = normSymInput(symbol);
  if (!normSym || normSym.endsWith("=F") || normSym.startsWith("^") || normSym.endsWith("=X") || normSym.endsWith("-USD")) return null;
  const ck = `yfts_v3:${normSym}`;
  const hit = getCached(ck, 86_400_000, bypass);
  if (hit !== null) return hit;
  try {
    const now = Math.floor(Date.now() / 1000);
    const p1 = now - 86400 * 1650;
    const annualTypes = [
      "annualTotalRevenue", "annualOperatingRevenue", "annualCostOfRevenue", "annualGrossProfit", "annualOperatingIncome", "annualNetIncome",
      "annualTotalAssets", "annualCurrentAssets", "annualCurrentLiabilities", "annualTotalLiabilitiesNetMinorityInterest",
      "annualCashAndCashEquivalents", "annualTotalDebt", "annualLongTermDebt", "annualStockholdersEquity",
      "annualRetainedEarnings", "annualEBIT", "annualInterestExpense", "annualBasicAverageShares", "annualDilutedAverageShares", "annualOrdinarySharesNumber",
      "annualOperatingCashFlow", "annualCapitalExpenditure", "annualFreeCashFlow", "annualCashDividendsPaid",
    ];
    const quarterlyTypes = [
      "quarterlyTotalRevenue", "quarterlyOperatingRevenue", "quarterlyGrossProfit", "quarterlyOperatingIncome", "quarterlyNetIncome",
      "quarterlyTotalAssets", "quarterlyCashAndCashEquivalents", "quarterlyTotalDebt", "quarterlyStockholdersEquity",
      "quarterlyBasicAverageShares", "quarterlyDilutedAverageShares", "quarterlyOrdinarySharesNumber",
      "quarterlyOperatingCashFlow", "quarterlyCapitalExpenditure", "quarterlyFreeCashFlow",
    ];
    const trailingTypes = [
      "trailingTotalRevenue", "trailingOperatingRevenue", "trailingNetIncome", "trailingOperatingCashFlow", "trailingFreeCashFlow",
    ];
    const types = [...annualTypes, ...quarterlyTypes, ...trailingTypes].join(",");
    const res = await fetch(`https://query1.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/${encodeURIComponent(normSym)}?type=${types}&period1=${p1}&period2=${now}`, {
      headers: { "User-Agent": YF_UA },
      signal: AbortSignal.timeout(6000),
    });
    if (!res.ok) return setCached(ck, null);
    const j: any = await res.json();
    const list: any[] = j?.timeseries?.result || [];
    if (!list.length) return setCached(ck, null);

    let reportingCurrency: string | null = null;
    const latestTrailing = (name: string): number | null => {
      const item = list.find((x) => x?.meta?.type?.[0] === `trailing${name}`);
      const pts: any[] = item?.[`trailing${name}`] || [];
      for (let idx = pts.length - 1; idx >= 0; idx--) {
        const p = pts[idx];
        if (!reportingCurrency && p?.currencyCode) reportingCurrency = String(p.currencyCode);
        const v = p?.reportedValue?.raw;
        if (v != null && Number.isFinite(Number(v))) return Number(v);
      }
      return null;
    };

    const buildTable = (prefix: string, fields: string[]) => {
      const byDate = new Map<string, any>();
      for (const item of list) {
        const t = item?.meta?.type?.[0];
        if (!t || !t.startsWith(prefix)) continue;
        const pts: any[] = item[t] || [];
        const key = t.slice(prefix.length);
        for (const p of pts) {
          if (!reportingCurrency && p?.currencyCode && !key.includes("Shares")) reportingCurrency = String(p.currencyCode);
          const dt = String(p?.asOfDate || "").slice(0, 10);
          if (!dt) continue;
          if (!byDate.has(dt)) byDate.set(dt, { date: dt });
          byDate.get(dt)[key] = p?.reportedValue?.raw ?? null;
        }
      }
      const rows = Array.from(byDate.values()).sort((a, b) => b.date.localeCompare(a.date)).slice(0, 5);
      return rows.map((r) => {
        const out: any = { date: r.date };
        for (const f of fields) out[f] = r[f] ?? null;
        out.TotalRevenue = r.TotalRevenue ?? r.OperatingRevenue ?? null;
        out.BasicAverageShares = r.BasicAverageShares ?? r.DilutedAverageShares ?? r.OrdinarySharesNumber ?? null;
        return out;
      });
    };

    const flds = [
      "TotalRevenue", "CostOfRevenue", "GrossProfit", "OperatingIncome", "NetIncome",
      "TotalAssets", "CurrentAssets", "CurrentLiabilities", "TotalLiabilitiesNetMinorityInterest",
      "CashAndCashEquivalents", "TotalDebt", "LongTermDebt", "StockholdersEquity",
      "RetainedEarnings", "EBIT", "InterestExpense", "BasicAverageShares",
      "OperatingCashFlow", "CapitalExpenditure", "FreeCashFlow", "CashDividendsPaid",
    ];
    const annual = buildTable("annual", flds);
    const quarterly = buildTable("quarterly", flds);
    const trailing = {
      TotalRevenue: latestTrailing("TotalRevenue") ?? latestTrailing("OperatingRevenue") ?? annual[0]?.TotalRevenue ?? null,
      NetIncome: latestTrailing("NetIncome") ?? annual[0]?.NetIncome ?? null,
      OperatingCashFlow: latestTrailing("OperatingCashFlow") ?? annual[0]?.OperatingCashFlow ?? null,
      FreeCashFlow: latestTrailing("FreeCashFlow") ?? annual[0]?.FreeCashFlow ?? null,
      Shares: quarterly[0]?.BasicAverageShares ?? annual[0]?.BasicAverageShares ?? null,
    };
    return setCached(ck, {
      reporting_currency: reportingCurrency,
      trailing,
      annual,
      quarterly,
    });
  } catch {
    return setCached(ck, null);
  }
}

/** Derive currency-safe valuation & profitability metrics from verified Yahoo Fundamentals Timeseries when crumb/Nasdaq are unavailable. */
function deriveFundamentalsFromTimeseries(yfts: any, price: number, nativeCurrency: string = "USD", fxUsdCad: number | null = null) {
  if (!yfts) return null;
  const ann0 = yfts.annual?.[0] || {};
  const ann1 = yfts.annual?.[1] || {};
  const t = yfts.trailing || {};
  const stmtCur: string | null = yfts.reporting_currency || null;
  const shares = t.Shares ?? yfts.quarterly?.[0]?.BasicAverageShares ?? ann0.BasicAverageShares ?? null;
  const revCurr = ann0.TotalRevenue ?? null;
  const revPrev = ann1.TotalRevenue ?? null;
  const ttmRev = t.TotalRevenue ?? revCurr ?? null;
  const ttmNet = t.NetIncome ?? ann0.NetIncome ?? null;
  const eq0 = ann0.StockholdersEquity ?? null;
  const debt0 = ann0.TotalDebt ?? ann0.LongTermDebt ?? null;
  const cash0 = ann0.CashAndCashEquivalents ?? null;
  const ocf = t.OperatingCashFlow ?? ann0.OperatingCashFlow ?? null;
  const fcf = t.FreeCashFlow ?? ann0.FreeCashFlow ?? null;
  const gross0 = ann0.GrossProfit ?? null;
  const opInc0 = ann0.OperatingIncome ?? null;
  const curA = ann0.CurrentAssets ?? null;
  const curL = ann0.CurrentLiabilities ?? null;

  const revenue_growth_pct = revCurr != null && revPrev != null && Math.abs(revPrev) >= 500_000
    ? Number((((revCurr - revPrev) / Math.abs(revPrev)) * 100).toFixed(1)) : null;
  const profit_margin_pct = ttmNet != null && ttmRev != null && ttmRev > 0
    ? Number(((ttmNet / ttmRev) * 100).toFixed(2)) : null;
  const gross_margin_pct = gross0 != null && revCurr != null && revCurr > 0
    ? Number(((gross0 / revCurr) * 100).toFixed(2)) : null;
  const operating_margin_pct = opInc0 != null && revCurr != null && revCurr > 0
    ? Number(((opInc0 / revCurr) * 100).toFixed(2)) : null;
  const roe_pct = ttmNet != null && eq0 != null && eq0 > 0
    ? Number(((ttmNet / eq0) * 100).toFixed(2)) : null;
  const debt_to_equity = debt0 != null && eq0 != null && eq0 > 0
    ? Number(((debt0 / eq0) * 100).toFixed(2)) : null;
  const current_ratio = curA != null && curL != null && curL > 0
    ? Number((curA / curL).toFixed(2)) : null;
  const cash_runway_yrs = ocf != null && ocf < 0 && cash0 != null && cash0 > 0
    ? Number((cash0 / Math.abs(ocf)).toFixed(1)) : null;

  const market_cap = Number.isFinite(price) && price > 0 && shares != null && shares > 0
    ? Math.round(price * shares) : null;
  const fxToNative: number | null = stmtCur == null ? null
    : stmtCur === nativeCurrency ? 1
    : stmtCur === "USD" && nativeCurrency === "CAD" && fxUsdCad && fxUsdCad > 0 ? fxUsdCad
    : stmtCur === "CAD" && nativeCurrency === "USD" && fxUsdCad && fxUsdCad > 0 ? 1 / fxUsdCad
    : null;
  const toNative = (v: number | null) => (v != null && fxToNative != null ? v * fxToNative : null);

  const netNative = toNative(ttmNet);
  const revNative = toNative(ttmRev);
  const eqNative = toNative(eq0);
  const trailing_pe = market_cap != null && netNative != null && netNative > 0
    ? Number((market_cap / netNative).toFixed(2)) : null;
  const price_to_sales = market_cap != null && revNative != null && revNative > 0
    ? Number((market_cap / revNative).toFixed(2)) : null;
  const price_to_book = market_cap != null && eqNative != null && eqNative > 0
    ? Number((market_cap / eqNative).toFixed(2)) : null;

  return {
    source: "Yahoo Finance Fundamentals Timeseries",
    reporting_currency: stmtCur,
    market_cap,
    shares_outstanding: shares,
    trailing_pe,
    price_to_sales,
    price_to_book,
    revenue_growth_pct,
    profit_margin_pct,
    gross_margin_pct,
    operating_margin_pct,
    roe_pct,
    debt_to_equity,
    current_ratio,
    cash_m: cash0 != null ? Number((cash0 / 1e6).toFixed(1)) : null,
    debt_m: debt0 != null ? Number((debt0 / 1e6).toFixed(1)) : null,
    operating_cf_m: ocf != null ? Number((ocf / 1e6).toFixed(1)) : null,
    free_cash_flow_m: fcf != null ? Number((fcf / 1e6).toFixed(1)) : null,
    cash_runway_yrs,
    total_cash_native: toNative(cash0),
    total_debt_native: toNative(debt0),
    total_revenue_native: revNative,
    free_cash_flow_native: toNative(fcf),
    operating_cash_flow_native: toNative(ocf),
  };
}

/** Paid-software-grade quantitative scores: 2-Stage DCF Fair Value, Piotroski F-Score (0-9), Altman Z-Score, Dividend Safety (0-100), ROIC, FCF Margin, Interest Coverage, Buyback Trend. Never fabricates numbers. */
function computePaidSoftwareAnalytics(symbol: string, price: number, yq: any, yfts: any, nqFin: any, fundamentals: any, nativeCurrency: string = "USD") {
  const isNonEq = symbol.endsWith("-USD") || symbol.endsWith("=F") || symbol.startsWith("^") || symbol.endsWith("=X") || Boolean(yq?.is_etf);
  if (isNonEq || !Number.isFinite(price) || price <= 0) {
    return { dcf: { available: false }, piotroski: { available: false }, altman: { available: false }, dividend_safety: { available: false }, extra: {} };
  }
  const fh = yq?.financial_health || {};
  const sd = yq?.short_and_div || {};
  const ann0 = yfts?.annual?.[0] || null;
  const ann1 = yfts?.annual?.[1] || null;

  // No Nasdaq fallbacks here: fetchNasdaqFundamentals does not publish
  // free_cash_flow/annual_revenue/cash_and_st_inv/total_debt fields, so
  // those fallbacks were dead code implying a source that does not exist.
  const fcf = fh.free_cash_flow ?? ann0?.FreeCashFlow ?? null;
  const rev = fh.total_revenue ?? ann0?.TotalRevenue ?? null;
  const shares = sd.shares_outstanding ?? ann0?.BasicAverageShares ?? null;
  const totalCash = fh.total_cash ?? ann0?.CashAndCashEquivalents ?? null;
  const totalDebt = fh.total_debt ?? ann0?.TotalDebt ?? null;
  const reportingCurrency: string | null = yq?.financial_currency || yfts?.reporting_currency || null;
  const currencyMismatch = reportingCurrency != null && nativeCurrency !== "PTS" && reportingCurrency !== nativeCurrency;
  const beta = fundamentals?.beta != null && Number.isFinite(Number(fundamentals.beta)) ? Number(fundamentals.beta) : null;

  const sectorIndustry = `${fundamentals?.sector || ""} ${fundamentals?.industry || ""}`;
  const isFinancial = /financial|bank|insurance/i.test(sectorIndustry);
  const isReit = /reit|real estate/i.test(sectorIndustry);

  // 1. 2-Stage Discounted Cash Flow (DCF) Fair Value
  let dcf: any = isFinancial
    ? { available: false, reason: "not_applicable_financial", reason_label: "DCF N/A: 2-stage Enterprise FCF DCF is not applicable to banks/insurers/financials where deposits and funding are operating capital." }
    : { available: false, reason: "insufficient_inputs", reason_label: "DCF N/A: needs positive free cash flow, share count, cash, debt, beta and revenue growth — at least one is unavailable (no defaults are substituted)." };
  if (isFinancial) {
    // Bank/insurer deposit & loan cash flows distort industrial EV FCF models (audit check).
  } else if (currencyMismatch) {
    // FCF/cash/debt are in the reporting currency; fair value per share
    // would be in that currency and must not be compared with a listing-
    // currency price as if they matched (SHOP.TO: USD statements, CAD price).
    dcf = { available: false, reason: "currency_mismatch", reason_label: `DCF N/A: statements are reported in ${reportingCurrency} but this listing trades in ${nativeCurrency}; a ${reportingCurrency} fair value is not shown beside the ${nativeCurrency} price without conversion.`, reporting_currency: reportingCurrency, listing_currency: nativeCurrency };
  } else if (Number.isFinite(fcf) && fcf > 0 && Number.isFinite(shares) && shares > 0 && totalCash != null && totalDebt != null && beta != null && fundamentals?.revenue_growth_pct != null) {
    const rawG = Number(fundamentals.revenue_growth_pct);
    const g5Raw = rawG * 0.85;
    const g5 = Math.max(-5, Math.min(15, g5Raw)) / 100;
    const betaClamped = Math.max(0.6, Math.min(1.6, beta));
    const waccRaw = 4.2 + betaClamped * 5.0;
    const wacc = Math.max(8.5, Math.min(11.5, waccRaw)) / 100;
    const gTerm = 0.025;
    let pvFcf = 0;
    let cf = fcf;
    for (let yr = 1; yr <= 5; yr++) {
      cf *= (1 + g5);
      pvFcf += cf / Math.pow(1 + wacc, yr);
    }
    const termVal = (cf * (1 + gTerm)) / Math.max(0.03, wacc - gTerm);
    const pvTerm = termVal / Math.pow(1 + wacc, 5);
    const equityVal = pvFcf + pvTerm + Number(totalCash) - Number(totalDebt);
    const fairVal = equityVal / shares;
    const assumptions = {
      growth_5y_pct: Number((g5 * 100).toFixed(1)),
      growth_basis: `Latest revenue growth ${rawG}% x 0.85 = ${Number(g5Raw.toFixed(1))}%, clamped to [-5%, +15%]${g5Raw !== g5 * 100 ? " (clamp applied)" : ""}; held flat 5 years, no fade.`,
      discount_rate_pct: Number((wacc * 100).toFixed(1)),
      discount_basis: `CAPM-style cost of equity only (not a debt-weighted WACC): 4.2% + beta ${beta} clamped to [0.6, 1.6] (${betaClamped}) x 5.0% = ${Number(waccRaw.toFixed(1))}%, clamped to [8.5%, 11.5%]${waccRaw !== wacc * 100 ? " (clamp applied)" : ""}.`,
      terminal_growth_pct: 2.5,
      currency: reportingCurrency || nativeCurrency,
      suppression_rule: "Fair values <= 0 or >= 12x the current price are suppressed as implausible rather than shown.",
    };
    if (Number.isFinite(fairVal) && fairVal > 0 && fairVal < price * 12) {
      const mos = Number((((fairVal - price) / fairVal) * 100).toFixed(1));
      const upside = Number((((fairVal - price) / price) * 100).toFixed(1));
      const verdict = mos >= 15 ? "Undervalued" : mos <= -15 ? "Overvalued" : "Fair Value";
      dcf = {
        available: true,
        fair_value: Number(fairVal.toFixed(2)),
        fair_value_currency: reportingCurrency || nativeCurrency,
        current_price: Number(price.toFixed(2)),
        margin_of_safety_pct: mos,
        upside_pct: upside,
        verdict,
        assumptions,
      };
    } else {
      dcf = { available: false, reason: "suppressed_implausible", reason_label: "DCF suppressed: the model output was <= 0 or >= 12x the current price, which is treated as implausible for these inputs/assumptions rather than shown as fair value.", assumptions };
    }
  }

  // 2. Piotroski F-Score (0 to 9) from annual statements
  let piotroski: any = { available: false };
  if (ann0 && ann1 && ann0.TotalAssets > 0 && ann1.TotalAssets > 0) {
    let pts = 0, tested = 0;
    const details: { label: string; pass: boolean }[] = [];
    const roa0 = ann0.NetIncome != null ? ann0.NetIncome / ann0.TotalAssets : null;
    const roa1 = ann1.NetIncome != null ? ann1.NetIncome / ann1.TotalAssets : null;
    if (roa0 != null) { tested++; const p = roa0 > 0; if (p) pts++; details.push({ label: "Positive Net Income (ROA > 0)", pass: p }); }
    if (ann0.OperatingCashFlow != null) { tested++; const p = ann0.OperatingCashFlow > 0; if (p) pts++; details.push({ label: "Positive Operating Cash Flow", pass: p }); }
    if (roa0 != null && roa1 != null) { tested++; const p = roa0 > roa1; if (p) pts++; details.push({ label: "Improving ROA YoY", pass: p }); }
    if (ann0.OperatingCashFlow != null && ann0.NetIncome != null) { tested++; const p = ann0.OperatingCashFlow > ann0.NetIncome; if (p) pts++; details.push({ label: "Cash Flow Exceeds Net Income", pass: p }); }
    const ltd0 = ann0.LongTermDebt ?? ann0.TotalDebt;
    const ltd1 = ann1.LongTermDebt ?? ann1.TotalDebt;
    if (ltd0 != null && ltd1 != null) { tested++; const p = (ltd0 / ann0.TotalAssets) <= (ltd1 / ann1.TotalAssets); if (p) pts++; details.push({ label: "Lower Leverage Ratio YoY", pass: p }); }
    if (ann0.CurrentAssets != null && ann0.CurrentLiabilities > 0 && ann1.CurrentAssets != null && ann1.CurrentLiabilities > 0) {
      tested++; const p = (ann0.CurrentAssets / ann0.CurrentLiabilities) >= (ann1.CurrentAssets / ann1.CurrentLiabilities);
      if (p) pts++; details.push({ label: "Higher Current Ratio YoY", pass: p });
    }
    if (ann0.BasicAverageShares > 0 && ann1.BasicAverageShares > 0) {
      tested++; const p = ann0.BasicAverageShares <= ann1.BasicAverageShares * 1.005;
      if (p) pts++; details.push({ label: "No Share Dilution", pass: p });
    }
    if (ann0.GrossProfit != null && ann0.TotalRevenue > 0 && ann1.GrossProfit != null && ann1.TotalRevenue > 0) {
      tested++; const p = (ann0.GrossProfit / ann0.TotalRevenue) >= (ann1.GrossProfit / ann1.TotalRevenue);
      if (p) pts++; details.push({ label: "Higher Gross Margin YoY", pass: p });
    }
    if (ann0.TotalRevenue != null && ann1.TotalRevenue != null) {
      tested++; const p = (ann0.TotalRevenue / ann0.TotalAssets) >= (ann1.TotalRevenue / ann1.TotalAssets);
      if (p) pts++; details.push({ label: "Higher Asset Turnover YoY", pass: p });
    }
    if (tested >= 7) { // >=70% of 9 tests; never scaled up to /9
      piotroski = {
        available: true,
        score: pts,
        raw_score: pts,
        tested,
        max_tested: 9,
        display: `${pts} / ${tested} tested`,
        label: pts / tested >= 7 / 9 ? "Strong Financial Health" : pts / tested >= 4 / 9 ? "Moderate Health" : "Weak Financial Health",
        details,
      };
    }
  }

  // 3. Altman Z-Score — not applicable to financials/banks/insurers or
  // REITs/real-estate (balance-sheet structure breaks the model), and
  // suppressed when statement currency != listing currency because X4
  // mixes current market cap (listing) with statement liabilities.
  let altman: any = isFinancial
    ? { available: false, reason: "not_applicable_financial", reason_label: "Altman Z not applicable to banks/insurers/financials." }
    : isReit
      ? { available: false, reason: "not_applicable_reit", reason_label: "Altman Z not applicable to REITs/real estate — property debt and depreciation break the model; no score is shown." }
      : currencyMismatch
        ? { available: false, reason: "currency_mismatch", reason_label: `Altman Z N/A: market cap is in ${nativeCurrency} but statement liabilities are in ${reportingCurrency}.` }
        : { available: false, reason: "insufficient_data", reason_label: "Altman Z N/A: insufficient annual statement inputs." };
  if (!isFinancial && !isReit && !currencyMismatch && ann0 && ann0.TotalAssets > 0) {
    const ta = ann0.TotalAssets;
    const wc = (ann0.CurrentAssets != null && ann0.CurrentLiabilities != null) ? (ann0.CurrentAssets - ann0.CurrentLiabilities) : null;
    const re = ann0.RetainedEarnings ?? null;
    const ebit = ann0.EBIT ?? ann0.OperatingIncome ?? null;
    const tl = ann0.TotalLiabilitiesNetMinorityInterest ?? (ann0.TotalAssets && ann0.StockholdersEquity != null ? ann0.TotalAssets - ann0.StockholdersEquity : null);
    const mcap = fundamentals?.market_cap ?? (shares && price ? shares * price : null);
    const sales = ann0.TotalRevenue ?? rev ?? null;
    if (wc != null && re != null && ebit != null && tl != null && tl > 0 && mcap != null && sales != null) {
      const z = 1.2 * (wc / ta) + 1.4 * (re / ta) + 3.3 * (ebit / ta) + 0.6 * (mcap / tl) + 1.0 * (sales / ta);
      if (Number.isFinite(z)) {
        const zVal = Number(z.toFixed(2));
        altman = {
          available: true,
          score: zVal,
          zone: zVal >= 2.99 ? "Safe" : zVal >= 1.81 ? "Caution" : "Distress",
          note: "Original Altman Z (manufacturing calibration); X4 uses current market cap over latest statement liabilities.",
        };
      }
    }
  }

  // 4. Dividend Safety Score (0-100): weighted components, no free base.
  // Applicable components only: debt/equity is excluded for financials
  // (bank leverage is not comparable) and the streak component is excluded
  // when there is no dated streak source (it is not counted as missing
  // data the company failed to provide). Coverage = available/applicable
  // weight; below 70% the score is unavailable with the exact reason —
  // a dividend payer is never described as "non-dividend".
  const dy = fundamentals?.dividend_yield_pct != null ? Number(fundamentals.dividend_yield_pct) : null;
  let dividend_safety: any = dy != null && dy > 0
    ? { available: false, reason: "insufficient_components", reason_label: "Dividend payer, but safety components are insufficient." }
    : { available: false, reason: "no_dividend_yield_data", reason_label: "Dividend Safety N/A: no dividend yield data for this listing (this does not prove the company pays no dividend)." };
  if (dy != null && dy > 0) {
    const earnPayout = sd.payout_ratio_pct != null ? Number(sd.payout_ratio_pct) : null;
    // CashDividendsPaid and FCF are both statement-currency, so their
    // ratio is currency-safe. The dividend_annual x shares fallback mixes
    // listing currency with statement FCF, so it is only used when the
    // currencies are known to match.
    const divPaid = ann0?.CashDividendsPaid != null ? Math.abs(Number(ann0.CashDividendsPaid))
      : (!currencyMismatch && fundamentals?.dividend_annual && shares ? fundamentals.dividend_annual * shares : null);
    const fcfPayout = (divPaid != null && divPaid > 0 && fcf != null && fcf > 0) ? Number(((divPaid / fcf) * 100).toFixed(1)) : null;
    const streakRaw = fundamentals?.dividend_streak;
    const streakMatch = typeof streakRaw === "string"
      ? String(streakRaw).match(/([0-9]+)\+?\s*(?:yrs?|years?)\b/i) : null;
    const streakYrs = typeof streakRaw === "number" && Number.isFinite(streakRaw)
      ? streakRaw : (streakMatch ? Number(streakMatch[1]) : NaN);
    const payoutScore = (v: number) => v < 0 ? 0 : v <= 50 ? 100 : v <= 75 ? 75 : v <= 100 ? 40 : 0;
    const comps: { name: string; w: number; v: number | null; applicable: boolean }[] = [
      { name: "FCF payout", w: 40, v: fcfPayout != null ? payoutScore(fcfPayout) : null, applicable: true },
      { name: "earnings payout", w: 30, v: earnPayout != null ? payoutScore(earnPayout) : null, applicable: true },
      { name: "debt/equity", w: 15, v: fundamentals?.debt_to_equity != null ? (fundamentals.debt_to_equity < 0 ? 0 : fundamentals.debt_to_equity < 60 ? 100 : fundamentals.debt_to_equity < 150 ? 60 : 0) : null, applicable: !isFinancial },
      { name: "dividend streak", w: 15, v: Number.isFinite(streakYrs) ? (streakYrs >= 10 ? 100 : streakYrs >= 5 ? 70 : 40) : null, applicable: Number.isFinite(streakYrs) },
    ];
    const applicableW = comps.filter((c) => c.applicable).reduce((a, c) => a + c.w, 0);
    const availW = comps.filter((c) => c.applicable && c.v != null).reduce((a, c) => a + c.w, 0);
    const coveragePct = applicableW > 0 ? Math.round((availW / applicableW) * 100) : 0;
    const missing = comps.filter((c) => c.applicable && c.v == null).map((c) => c.name);
    if (coveragePct >= 70 && availW > 0) {
      const dScore = Math.round(comps.reduce((a, c) => a + (c.applicable && c.v != null ? c.w * c.v : 0), 0) / availW);
      dividend_safety = {
        available: true,
        score: dScore,
        coverage_pct: coveragePct,
        streak_years: Number.isFinite(streakYrs) ? streakYrs : null,
        label: dScore >= 80 ? "Very Safe" : dScore >= 60 ? "Safe" : dScore >= 40 ? "Borderline" : "At Risk",
        fcf_payout_pct: fcfPayout,
        earnings_payout_pct: earnPayout,
        components_note: `Weighted FCF payout 40 / earnings payout 30${isFinancial ? " (debt/equity excluded for financials)" : " / debt-equity 15"}${Number.isFinite(streakYrs) ? " / streak 15" : " (no dated streak source, streak excluded)"}; renormalized over available applicable weight (${coveragePct}% coverage).`,
      };
    } else {
      dividend_safety = {
        available: false,
        reason: "insufficient_components",
        reason_label: `Dividend payer (${dy}% yield), but only ${coveragePct}% of applicable safety components are available${missing.length ? ` (missing: ${missing.join(", ")})` : ""} — below the 70% gate, so no safety score is shown rather than guessed.`,
        coverage_pct: coveragePct,
        fcf_payout_pct: fcfPayout,
        earnings_payout_pct: earnPayout,
      };
    }
  }

  // 5. Extra institutional ratios
  const fcfMarginPct = (fcf != null && rev != null && rev > 0) ? Number(((fcf / rev) * 100).toFixed(2)) : null;
  const ebit0 = ann0?.EBIT ?? ann0?.OperatingIncome ?? null;
  // Interest expense must be a positive expense as reported. A negative
  // value is net interest income; abs() would fabricate a coverage ratio.
  const intExpRaw = ann0?.InterestExpense != null ? Number(ann0.InterestExpense) : null;
  const intExp0 = intExpRaw != null && intExpRaw > 0 ? intExpRaw : null;
  const interestCoverage = (ebit0 != null && intExp0 != null) ? Number((ebit0 / intExp0).toFixed(2)) : null;
  const interestCoverageNote = intExpRaw != null && intExpRaw <= 0
    ? "Interest coverage N/A: reported interest is zero/negative (net interest income), so no coverage ratio is computed."
    : null;
  const eq0 = ann0?.StockholdersEquity ?? null;
  const investedCap = (eq0 != null && totalDebt != null && totalCash != null) ? (eq0 + totalDebt - Number(totalCash)) : null;
  const roicPct = (ebit0 != null && investedCap != null && investedCap > 0) ? Number((((ebit0 * 0.79) / investedCap) * 100).toFixed(2)) : null;
  const buybackTrendPct = (ann0?.BasicAverageShares > 0 && ann1?.BasicAverageShares > 0)
    ? Number((((ann0.BasicAverageShares - ann1.BasicAverageShares) / ann1.BasicAverageShares) * 100).toFixed(2))
    : null;

  return {
    dcf,
    piotroski,
    altman,
    dividend_safety,
    extra: {
      fcf_margin_pct: fcfMarginPct,
      roic_pct: roicPct,
      roic_tax_assumption_pct: 21,
      roic_note: "ROIC = EBIT x (1 - 21% assumed tax) / (equity + total debt - cash). The 21% tax rate is an assumption applied to all countries, not the company's actual tax rate.",
      interest_coverage: interestCoverage,
      interest_coverage_note: interestCoverageNote,
      buyback_trend_pct: buybackTrendPct,
    },
  };
}

/** Fetch live Nasdaq analyst consensus target & ratings for US-listed tickers. */
async function fetchNasdaqTargetConsensus(symbol: string, bypass = false) {
  const normSym = normSymInput(symbol);
  if (!normSym || /\.(TO|V|NE|CN)$/.test(normSym) || normSym.endsWith("-USD") || normSym.endsWith("=F") || normSym.startsWith("^") || normSym.endsWith("=X")) return null;
  const ck = `nq_tgt:${normSym}`;
  const hit = getCached(ck, 300_000, bypass);
  if (hit !== null) return hit;
  try {
    const qSym = normSym.replace("-", ".");
    const nr = await fetchNasdaqJson(`https://api.nasdaq.com/api/analyst/${encodeURIComponent(qSym)}/targetprice`, 4000, bypass);
    if (!nr.ok || !nr.json) return (nr.timedOut || nr.status === 0 || nr.status === 403 || nr.status === 429 || nr.status >= 500) ? null : setCached(ck, null);
    const j: any = nr.json;
    const ov = j?.data?.consensusOverview;
    if (!ov || !ov.priceTarget) return setCached(ck, null);
    const tgtMean = parseNasdaqNum(ov.priceTarget);
    if (tgtMean == null || tgtMean <= 0) return setCached(ck, null);
    const vote = (v: any) => {
      if (v == null || v === "") return null;
      const n = Number(String(v).replace(/,/g, ""));
      return Number.isFinite(n) ? n : null;
    };
    return setCached(ck, {
      source: "Nasdaq Analyst Consensus",
      currency: "USD",
      target_mean: tgtMean,
      target_high: parseNasdaqNum(ov.highPriceTarget),
      target_low: parseNasdaqNum(ov.lowPriceTarget),
      buy: vote(ov.buy),
      hold: vote(ov.hold),
      sell: vote(ov.sell),
    });
  } catch (e: any) {
    console.warn(`[MultiBagger:${sym}] Scan failed:`, e?.message || e);
    return null;
  }
}

const CA_TO_US_FINVIZ: Record<string, string> = {
  "RY.TO": "RY", "TD.TO": "TD", "SHOP.TO": "SHOP", "BMO.TO": "BMO", "BNS.TO": "BNS",
  "CM.TO": "CM", "ENB.TO": "ENB", "CNQ.TO": "CNQ", "SU.TO": "SU", "CVE.TO": "CVE",
  "TRP.TO": "TRP", "CP.TO": "CP", "CNR.TO": "CNI", "BN.TO": "BN", "BAM.TO": "BAM",
  "NTR.TO": "NTR", "MFC.TO": "MFC", "SLF.TO": "SLF", "BCE.TO": "BCE", "T.TO": "TU",
  "RCI-B.TO": "RCI", "QSR.TO": "QSR", "LSPD.TO": "LSPD", "OTEX.TO": "OTEX", "MG.TO": "MGA",
  "IMO.TO": "IMO", "WPM.TO": "WPM", "AEM.TO": "AEM", "ABX.TO": "GOLD", "FNV.TO": "FNV",
  "TRI.TO": "TRI", "GIB-A.TO": "GIB", "CCJ.TO": "CCJ", "CCO.TO": "CCJ", "PBA.TO": "PBA",
  "PPL.TO": "PBA", "FTS.TO": "FTS", "BIP-UN.TO": "BIP", "BEP-UN.TO": "BEP",
};

function parseFinvizCompactVol(s: string | undefined): number | null {
  if (!s || s === "-") return null;
  const m = String(s).trim().match(/^([\d.,]+)\s*([KMB])?$/i);
  if (!m) return null;
  const n = Number(m[1].replace(/,/g, ""));
  if (!Number.isFinite(n)) return null;
  const unit = (m[2] || "").toUpperCase();
  if (unit === "B") return Math.round(n * 1e9);
  if (unit === "M") return Math.round(n * 1e6);
  if (unit === "K") return Math.round(n * 1e3);
  return Math.round(n);
}

function finvizRecomToKey(rec: number | null): string | null {
  if (rec == null || !Number.isFinite(rec) || rec <= 0) return null;
  if (rec <= 1.5) return "STRONG BUY";
  if (rec <= 2.3) return "BUY";
  if (rec <= 3.3) return "HOLD";
  if (rec <= 4.0) return "UNDERPERFORM";
  return "SELL";
}

/** Fetch real verified public market snapshot from Finviz when Yahoo QuoteSummary & Nasdaq API are blocked/unavailable. */
async function fetchFinvizSnapshot(symbol: string, bypass = false) {
  const normSym = normSymInput(symbol);
  if (!normSym || normSym.endsWith("-USD") || normSym.endsWith("=F") || normSym.startsWith("^") || normSym.endsWith("=X")) return null;
  let fvSym = normSym;
  let isDualCa = false;
  if (/\.(TO|V|NE|CN)$/.test(normSym)) {
    const mapped = CA_TO_US_FINVIZ[normSym];
    if (!mapped) return null;
    fvSym = mapped;
    isDualCa = true;
  } else {
    fvSym = normSym.replace(".", "-");
  }
  const ck = `fv_snap:${fvSym}`;
  const hit = getCached(ck, 21_600_000, bypass);
  if (hit !== null) return hit;
  try {
    const res = await fetch(`https://finviz.com/quote.ashx?t=${encodeURIComponent(fvSym)}`, {
      headers: {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml",
      },
      signal: AbortSignal.timeout(5500),
    });
    if (!res.ok) return null;
    const html = await res.text();
    const map: Record<string, string> = {};
    const re = /class="snapshot-td-label"[^>]*>([\s\S]*?)<\/div><\/td>\s*<td[^>]*><div class="snapshot-td-content"[^>]*>([\s\S]*?)<\/div>/g;
    const strip = (s: string) => s.replace(/<[^>]+>/g, "").replace(/&amp;/g, "&").replace(/\s+/g, " ").trim();
    let m: RegExpExecArray | null;
    while ((m = re.exec(html))) {
      map[strip(m[1])] = strip(m[2]);
    }
    if (!Object.keys(map).length) return null;
    const num = (k: string): number | null => {
      const v = map[k];
      if (!v || v === "-") return null;
      const n = Number(v.replace(/[$,%]/g, "").trim());
      return Number.isFinite(n) ? n : null;
    };
    const target_mean = num("Target Price");
    const recom = num("Recom");
    const debtEqRatio = num("Debt/Eq");
    const out = {
      source: isDualCa ? `Finviz Public Market Snapshot (${fvSym} US listing)` : "Finviz Public Market Snapshot",
      currency: "USD" as const,
      is_dual_ca: isDualCa,
      us_symbol: fvSym,
      fetched_at: new Date().toISOString(),
      target_mean: target_mean != null && target_mean > 0 ? Number(target_mean.toFixed(2)) : null,
      recommendation_mean: recom != null && recom > 0 ? Number(recom.toFixed(2)) : null,
      recommendation_key: finvizRecomToKey(recom),
      trailing_eps: num("EPS (ttm)"),
      trailing_pe: num("P/E"),
      forward_pe: num("Forward P/E"),
      avg_volume: parseFinvizCompactVol(map["Avg Volume"]),
      earnings_date: map["Earnings"] && map["Earnings"] !== "-" ? map["Earnings"] : null,
      roe_pct: num("ROE"),
      profit_margin_pct: num("Profit Margin"),
      debt_to_equity: debtEqRatio != null ? Number((debtEqRatio * 100).toFixed(2)) : null,
      beta: num("Beta"),
    };
    return setCached(ck, out);
  } catch {
    return null;
  }
}

/** Parse dollar/ratio strings from Nasdaq SEC-derived financial tables (values are in $000s). */
function parseNasdaqNum(v: any): number | null {
  if (v == null || v === "--" || v === "N/A" || v === "") return null;
  const s = String(v).trim();
  const isNeg = /^\(.*\)$/.test(s);
  const raw = s.replace(/[()$,%\s]/g, "");
  if (!raw) return null;
  const n = Number(raw);
  return Number.isFinite(n) ? (isNeg ? -Math.abs(n) : n) : null;
}

/** Find a row in a Nasdaq financial statement table by case-insensitive exact label. */
function findNasdaqRow(rows: any[], label: string): any {
  const low = label.toLowerCase();
  return (rows || []).find((r: any) => String(r?.value1 || "").trim().toLowerCase() === low) || null;
}

/** Fetch verified summary, market cap, cash runway, and SEC-derived financials from Nasdaq API. */
async function fetchNasdaqFundamentals(symbol: string, bypass = false) {
  const normSym = normSymInput(symbol);
  if (!normSym || /\.(TO|V|NE|CN)$/.test(normSym) || normSym.endsWith("-USD") || normSym.endsWith("=F") || normSym.startsWith("^") || normSym.endsWith("=X")) {
    return null;
  }
  const ck = `nq_fin:${normSym}`;
  const hit = getCached(ck, 21_600_000, bypass);
  if (hit) return hit;
  try {
    const qSym = normSym.replace("-", ".");
    const [rSum, rFin] = await Promise.all([
      fetchNasdaqJson(`https://api.nasdaq.com/api/quote/${encodeURIComponent(qSym)}/summary?assetclass=stocks`, 4500, bypass),
      fetchNasdaqJson(`https://api.nasdaq.com/api/company/${encodeURIComponent(qSym)}/financials?frequency=1`, 4500, bypass),
    ]);
    const jSum: any = rSum.ok ? rSum.json : null;
    const jFin: any = rFin.ok ? rFin.json : null;
    const sd = jSum?.data?.summaryData || {};
    const fd = jFin?.data || {};
    const inc = fd.incomeStatementTable?.rows || [];
    const bal = fd.balanceSheetTable?.rows || [];
    const cf = fd.cashFlowTable?.rows || [];
    const rat = fd.financialRatiosTable?.rows || [];
    if (!sd.MarketCap && !inc.length && !bal.length) return null;

    const mcap = parseNasdaqNum(sd.MarketCap?.value);
    const revR = findNasdaqRow(inc, "Total Revenue");
    const revCurrK = parseNasdaqNum(revR?.value2);
    const revPrevK = parseNasdaqNum(revR?.value3);
    const earlyRevenue = revPrevK != null && revPrevK < 500;
    const revGrowthPct = revCurrK != null && revPrevK != null && revPrevK >= 500
      ? Number((((revCurrK - revPrevK) / revPrevK) * 100).toFixed(1))
      : null;

    const netIncK = parseNasdaqNum(findNasdaqRow(inc, "Net Income Applicable to Common Shareholders")?.value2 ?? findNasdaqRow(inc, "Net Income")?.value2);
    const c1 = parseNasdaqNum(findNasdaqRow(bal, "Cash and Cash Equivalents")?.value2);
    const c2 = parseNasdaqNum(findNasdaqRow(bal, "Short-Term Investments")?.value2);
    const cashK = (c1 != null || c2 != null) ? ((c1 ?? 0) + (c2 ?? 0)) : null;
    const d1 = parseNasdaqNum(findNasdaqRow(bal, "Short-Term Debt / Current Portion of Long-Term Debt")?.value2);
    const d2 = parseNasdaqNum(findNasdaqRow(bal, "Long-Term Debt")?.value2);
    const debtK = (d1 != null || d2 != null) ? ((d1 ?? 0) + (d2 ?? 0)) : null;
    const equityK = parseNasdaqNum(findNasdaqRow(bal, "Total Equity")?.value2);
    const ocfK = parseNasdaqNum(findNasdaqRow(cf, "Net Cash Flow-Operating")?.value2);

    const trailingPe = mcap != null && mcap > 0 && netIncK != null && netIncK > 0
      ? Number((mcap / (netIncK * 1000)).toFixed(2))
      : null;
    const debtToEquity = debtK != null && debtK >= 0 && equityK != null && equityK > 0
      ? Number(((debtK / equityK) * 100).toFixed(2))
      : null;
    const cashRunwayYrs = ocfK != null && ocfK < 0 && cashK != null && cashK > 0
      ? Number((cashK / Math.abs(ocfK)).toFixed(1))
      : null;

    const divYield = parseNasdaqNum(sd.Yield?.value);
    const oneYrTarget = parseNasdaqNum(sd.OneYrTarget?.value);
    const grossMargin = parseNasdaqNum(findNasdaqRow(rat, "Gross Margin")?.value2);
    const profitMargin = parseNasdaqNum(findNasdaqRow(rat, "Profit Margin")?.value2);
    const roePct = parseNasdaqNum(findNasdaqRow(rat, "After Tax ROE")?.value2);
    const curRatioRaw = findNasdaqRow(rat, "Current Ratio")?.value2;
    const currentRatioPct = parseNasdaqNum(curRatioRaw);
    const currentRatio = currentRatioPct != null
      ? Number((String(curRatioRaw || "").includes("%") ? currentRatioPct / 100 : currentRatioPct).toFixed(2))
      : null;

    // Period labels from the table headers when Nasdaq provides them, so
    // cash runway / revenue growth are dated — never assumed YoY (P1-23).
    const hdr = (t: any) => {
      const hs = t?.headers || [];
      const vals = hs.map((h: any) => String(h?.value || "").trim()).filter(Boolean);
      return vals.length ? vals.join(" | ") : null;
    };
    const finPeriods = {
      income: hdr(fd.incomeStatementTable),
      balance_sheet: hdr(fd.balanceSheetTable),
      cash_flow: hdr(fd.cashFlowTable),
    };
    const out = {
      source: "Nasdaq SEC Financials & Summary",
      financial_periods: finPeriods,
      cash_runway_basis: cashRunwayYrs != null
        ? `Cash + short-term investments (balance sheet: ${finPeriods.balance_sheet || "period not stated by Nasdaq"}) / |operating cash flow| (cash-flow table: ${finPeriods.cash_flow || "period not stated by Nasdaq"}); assumes that burn rate repeats — not a forecast`
        : null,
      revenue_growth_basis: revGrowthPct != null
        ? `Latest income-statement column vs next column (headers: ${finPeriods.income || "not stated by Nasdaq"}; frequency=1 annual table as returned by Nasdaq)`
        : null,
      sector: sd.Sector?.value && sd.Sector.value !== "N/A" ? String(sd.Sector.value) : null,
      industry: sd.Industry?.value && sd.Industry.value !== "N/A" ? String(sd.Industry.value) : null,
      exchange: sd.Exchange?.value && sd.Exchange.value !== "N/A" ? String(sd.Exchange.value) : null,
      market_cap: mcap,
      dividend_yield_pct: divYield != null && divYield > 0 ? Number(divYield.toFixed(2)) : null,
      target_mean_price: oneYrTarget,
      trailing_pe: trailingPe,
      profit_margin_pct: profitMargin != null ? Number(profitMargin.toFixed(2)) : null,
      gross_margin_pct: grossMargin != null ? Number(grossMargin.toFixed(2)) : null,
      revenue_growth_pct: revGrowthPct,
      early_revenue: earlyRevenue,
      roe_pct: roePct != null ? Number(roePct.toFixed(2)) : null,
      debt_to_equity: debtToEquity,
      current_ratio: currentRatio,
      current_ratio_pct: currentRatioPct != null ? Number(currentRatioPct.toFixed(1)) : null,
      revenue_m: revCurrK != null ? Number((revCurrK / 1000).toFixed(1)) : null,
      cash_m: cashK != null ? Number((cashK / 1000).toFixed(1)) : null,
      debt_m: debtK != null ? Number((debtK / 1000).toFixed(1)) : null,
      operating_cf_m: ocfK != null ? Number((ocfK / 1000).toFixed(1)) : null,
      cash_runway_yrs: cashRunwayYrs,
    };
    if (!rFin.ok && rFin.status !== 404) return out;
    return setCached(ck, out);
  } catch (e: any) {
    console.warn(`[MultiBagger:${sym}] Scan failed:`, e?.message || e);
    return null;
  }
}

/** Fetch live Nasdaq insider transaction summary (3M/12M open-market counts) + recent rows. */
async function fetchNasdaqInsiderSummary(symbol: string, bypass = false) {
  const normSym = normSymInput(symbol);
  if (!normSym || /\.(TO|V|NE|CN)$/.test(normSym) || normSym.endsWith("-USD") || normSym.endsWith("=F") || normSym.startsWith("^")) return null;
  const ck = `nq_ins:${normSym}`;
  const hit = getCached(ck, 21_600_000, bypass);
  if (hit !== null) return hit;
  try {
    const qSym = normSym.replace("-", ".");
    const nr = await fetchNasdaqJson(`https://api.nasdaq.com/api/company/${encodeURIComponent(qSym)}/insider-trades`, 4500, bypass);
    if (!nr.ok || !nr.json) return (nr.timedOut || nr.status === 0 || nr.status === 403 || nr.status === 429 || nr.status >= 500) ? null : setCached(ck, null);
    const j: any = nr.json;
    const data = j?.data;
    if (!data) return setCached(ck, null);
    const cntRows: any[] = data.numberOfTrades?.rows || [];
    const shRows: any[] = data.numberOfSharesTraded?.rows || [];
    const pickCnt = (label: string) => cntRows.find((r) => String(r.insiderTrade || "").toLowerCase().includes(label));
    const pickSh = (label: string) => shRows.find((r) => String(r.insiderTrade || "").toLowerCase().includes(label));
    const buyCnt = pickCnt("open market buy");
    const sellCnt = pickCnt("sell");
    const buySh = pickSh("bought");
    const sellSh = pickSh("sold");
    const tableRows: any[] = data.transactionTable?.table?.rows || [];
    const cntOrNull = (v: any) => {
      if (v == null || v === "" || v === "--") return null;
      const n = Number(String(v).replace(/,/g, ""));
      return Number.isFinite(n) ? n : null;
    };
    if (!buyCnt && !sellCnt) return setCached(ck, null);
    return setCached(ck, {
      source: "Nasdaq Insider Trades",
      period_label: "Published trailing 3M / 12M open-market counts (Nasdaq)",
      buys_3m: cntOrNull(buyCnt?.months3),
      buys_12m: cntOrNull(buyCnt?.months12),
      sells_3m: cntOrNull(sellCnt?.months3),
      sells_12m: cntOrNull(sellCnt?.months12),
      shares_bought_3m: cntOrNull(buySh?.months3),
      shares_sold_3m: cntOrNull(sellSh?.months3),
      shares_bought_12m: cntOrNull(buySh?.months12),
      shares_sold_12m: cntOrNull(sellSh?.months12),
      rows: tableRows.slice(0, 30),
    });
  } catch {
    return setCached(ck, null);
  }
}

/** Load & cache the official SEC EDGAR company_tickers.json mapping (Ticker <-> 10-digit CIK). */
async function fetchSecTickersMap(bypass = false): Promise<Map<string, { cik: string; title: string }>> {
  const hit = getCached("sec_tickers_map_v1", 86_400_000, bypass);
  if (hit) return hit;
  const map = new Map<string, { cik: string; title: string }>();
  try {
    const res = await secFetch("https://www.sec.gov/files/company_tickers.json", 8000);
    if (!res.ok) return getStaleCached("sec_tickers_map_v1")?.data || map;
    const j: any = await res.json();
    for (const v of Object.values(j) as any[]) {
      const tk = String(v?.ticker || "").trim().toUpperCase();
      const cikRaw = Number(v?.cik_str);
      if (!tk || !Number.isFinite(cikRaw) || cikRaw <= 0) continue;
      const cik = String(Math.trunc(cikRaw)).padStart(10, "0");
      const title = String(v?.title || "").trim();
      map.set(tk, { cik, title });
      if (tk.includes("-")) map.set(tk.replace("-", "."), { cik, title });
      if (tk.includes(".")) map.set(tk.replace(".", "-"), { cik, title });
    }
    return map.size > 100 ? setCached("sec_tickers_map_v1", map) : (getStaleCached("sec_tickers_map_v1")?.data || map);
  } catch {
    return getStaleCached("sec_tickers_map_v1")?.data || map;
  }
}

const FORM4_CODE_LABELS: Record<string, string> = {
  P: "Open-Market Buy",
  S: "Open-Market Sale",
  A: "Grant / Stock Award",
  M: "Option Exercise",
  F: "Tax Withholding",
  G: "Gift Transfer",
  C: "Derivative Conversion",
  D: "Disposition to Issuer",
  J: "Other Acquisition/Disp.",
};

/** Parse an official SEC EDGAR Form 4 XML document into structured insider transactions. */
function parseForm4Xml(xml: string, fileDate: string, xmlUrl: string, htmlUrl: string, formType = "4", accession = "") {
  const symbol = cleanHtmlEntities(xmlTag(xml, "issuerTradingSymbol")).toUpperCase();
  const issuerName = cleanHtmlEntities(xmlTag(xml, "issuerName"));
  const issuerCik = xmlTag(xml, "issuerCik").replace(/^0+/, "");
  const periodOfReport = xmlTag(xml, "periodOfReport") || fileDate;
  const aff10b5One = xmlTag(xml, "aff10b5One") === "1" || /true/i.test(xmlTag(xml, "aff10b5One"));
  const footnotes = cleanHtmlEntities(xmlTag(xml, "footnotes"));
  const hasPos10b5 = /10b5-1/i.test(footnotes) && !/\bnot\b[^.]{0,40}\b(?:pursuant to|under|intended to satisfy|a)\b[^.]{0,30}10b5-1/i.test(footnotes) && !/\bnon-10b5-1\b/i.test(footnotes);
  const is10b5 = aff10b5One || hasPos10b5;
  const parseXmlNum = (s: string) => {
    const cleaned = String(s || "").replace(/,/g, "").trim();
    if (!cleaned) return NaN;
    const n = Number(cleaned);
    return Number.isFinite(n) ? n : NaN;
  };

  const owners = xmlAll(xml, "reportingOwner");
  const ownerNames = owners.map((o) => cleanHtmlEntities(xmlTag(o, "rptOwnerName"))).filter(Boolean);
  const o0 = owners[0] || "";
  const isDir = xmlTag(o0, "isDirector") === "1" || /true/i.test(xmlTag(o0, "isDirector"));
  const isOff = xmlTag(o0, "isOfficer") === "1" || /true/i.test(xmlTag(o0, "isOfficer"));
  const is10p = xmlTag(o0, "isTenPercentOwner") === "1" || /true/i.test(xmlTag(o0, "isTenPercentOwner"));
  const officerTitle = cleanHtmlEntities(xmlTag(o0, "officerTitle"));
  const role = officerTitle && officerTitle.toLowerCase() !== "see remarks"
    ? officerTitle
    : (isDir && is10p ? "Director & 10% Owner" : isDir ? "Director" : is10p ? "10% Owner" : isOff ? "Officer" : "Insider");

  const txns: any[] = [];
  for (const tx of xmlAll(xml, "nonDerivativeTransaction")) {
    const code = cleanHtmlEntities(xmlTag(xmlTag(tx, "transactionCoding"), "transactionCode")).toUpperCase();
    if (!code) continue;
    const txDate = xmlVal(tx, "transactionDate") || periodOfReport || fileDate;
    const sharesN = parseXmlNum(xmlVal(tx, "transactionShares"));
    const shares = Number.isFinite(sharesN) ? sharesN : 0;
    const priceN = parseXmlNum(xmlVal(tx, "transactionPricePerShare"));
    const price = Number.isFinite(priceN) ? priceN : 0;
    const ad = xmlVal(tx, "transactionAcquiredDisposedCode").toUpperCase();
    const postN = parseXmlNum(xmlVal(tx, "sharesOwnedFollowingTransaction"));
    const postShares = Number.isFinite(postN) ? Math.round(postN) : null;
    const ownership = xmlVal(tx, "directOrIndirectOwnership").toUpperCase() === "I" ? "Indirect" : "Direct";
    const valueUsd = shares > 0 && price > 0 ? Number((shares * price).toFixed(2)) : 0;
    txns.push({
      symbol,
      issuer_name: issuerName,
      issuer_cik: issuerCik,
      insider: ownerNames.join(", ") || "Insider",
      role,
      code,
      tx_label: FORM4_CODE_LABELS[code] || `Form 4 Code ${code}`,
      ad,
      tx_date: txDate,
      file_date: fileDate,
      shares: Math.round(shares * 100) / 100,
      price: price > 0 ? Number(price.toFixed(price < 2 ? 4 : 2)) : 0,
      value_usd: valueUsd,
      post_shares: postShares,
      ownership,
      is_10b5_1: is10b5,
      is_derivative: false,
      form_type: formType,
      period_of_report: periodOfReport,
      accession,
      source: formType === "4/A" ? "SEC EDGAR Form 4/A (amendment)" : "SEC EDGAR Form 4",
      sec_url: htmlUrl || xmlUrl,
      xml_url: xmlUrl,
    });
  }
  // Derivative transactions (options/RSUs etc.) were previously omitted
  // entirely (audit P0-4). They are listed and labelled derivative; they
  // are excluded from open-market P/S period counts.
  for (const tx of xmlAll(xml, "derivativeTransaction")) {
    const code = cleanHtmlEntities(xmlTag(xmlTag(tx, "transactionCoding"), "transactionCode")).toUpperCase();
    if (!code) continue;
    const txDate = xmlVal(tx, "transactionDate") || periodOfReport || fileDate;
    const sharesN = parseXmlNum(xmlVal(tx, "transactionShares"));
    const shares = Number.isFinite(sharesN) ? sharesN : 0;
    const priceN = parseXmlNum(xmlVal(tx, "transactionPricePerShare"));
    const price = Number.isFinite(priceN) ? priceN : 0;
    const convN = parseXmlNum(xmlVal(tx, "conversionOrExercisePrice"));
    const convPrice = Number.isFinite(convN) ? convN : 0;
    const ad = xmlVal(tx, "transactionAcquiredDisposedCode").toUpperCase();
    const postN = parseXmlNum(xmlVal(tx, "sharesOwnedFollowingTransaction"));
    const postShares = Number.isFinite(postN) ? Math.round(postN) : null;
    const ownership = xmlVal(tx, "directOrIndirectOwnership").toUpperCase() === "I" ? "Indirect" : "Direct";
    const securityTitle = cleanHtmlEntities(xmlVal(tx, "securityTitle"));
    txns.push({
      symbol,
      issuer_name: issuerName,
      issuer_cik: issuerCik,
      insider: ownerNames.join(", ") || "Insider",
      role,
      code,
      tx_label: `${FORM4_CODE_LABELS[code] || `Form 4 Code ${code}`} (derivative${securityTitle ? `: ${securityTitle}` : ""})`,
      ad,
      tx_date: txDate,
      file_date: fileDate,
      shares: Math.round(shares * 100) / 100,
      price: price > 0 ? Number(price.toFixed(price < 2 ? 4 : 2)) : 0,
      conversion_price: convPrice > 0 ? convPrice : null,
      value_usd: shares > 0 && price > 0 ? Number((shares * price).toFixed(2)) : 0,
      post_shares: postShares,
      ownership,
      is_10b5_1: is10b5,
      is_derivative: true,
      form_type: formType,
      period_of_report: periodOfReport,
      accession,
      source: formType === "4/A" ? "SEC EDGAR Form 4/A (amendment)" : "SEC EDGAR Form 4",
      sec_url: htmlUrl || xmlUrl,
      xml_url: xmlUrl,
    });
  }
  return txns;
}

/**
 * Fetch official SEC EDGAR Form 4/4A filings covering the trailing 12
 * months (up to maxFilings) so 3M/12M counts can be date-filtered over a
 * complete window (audit P0-4). Coverage flags say whether every filing
 * in each window was actually fetched; incomplete windows yield null
 * period counts instead of partial totals.
 */
async function fetchSecInsidersForSymbol(symbol: string, maxFilings = 100, bypass = false) {
  const normSym = normSymInput(symbol);
  if (!normSym || /\.(TO|V|NE|CN)$/.test(normSym) || normSym.endsWith("-USD") || normSym.endsWith("=F") || normSym.startsWith("^")) return null;
  const ck = `sec_f4_sym_v2:${normSym}:${maxFilings}`;
  const hit = getCached(ck, 21_600_000, bypass);
  if (hit !== null) return hit;

  try {
    const tMap = await fetchSecTickersMap(bypass);
    const info = tMap.get(normSym) || tMap.get(normSym.replace("-", "."));
    if (!info) return tMap.size > 100 ? setCached(ck, null) : null;

    const subRes = await secFetch(`https://data.sec.gov/submissions/CIK${info.cik}.json`, 7000);
    if (!subRes.ok) return subRes.status === 404 ? setCached(ck, null) : null;
    const sub: any = await subRes.json();
    const rec = sub?.filings?.recent;
    const forms: string[] = rec?.form || [];
    const recDates: string[] = rec?.filingDate || [];
    const hasArchiveFiles = Array.isArray(sub?.filings?.files) && sub.filings.files.length > 0;
    const nowMs = Date.now();
    const cut12 = nowMs - 370 * 86_400_000;
    const cut3 = nowMs - 95 * 86_400_000;
    const allIdx: number[] = [];
    for (let i = 0; i < forms.length; i++) {
      if (forms[i] === "4" || forms[i] === "4/A") allIdx.push(i);
    }
    const filedMs = (idx: number) => Date.parse(String(recDates[idx] || ""));
    const oldestRecentMs = recDates.length ? Date.parse(String(recDates[recDates.length - 1] || "")) : NaN;
    const recentCovers12 = !hasArchiveFiles || (Number.isFinite(oldestRecentMs) && oldestRecentMs <= cut12);
    const recentCovers3 = !hasArchiveFiles || (Number.isFinite(oldestRecentMs) && oldestRecentMs <= cut3);
    const in12 = allIdx.filter((idx) => { const ms = filedMs(idx); return Number.isFinite(ms) && ms >= cut12; });
    const in3 = allIdx.filter((idx) => { const ms = filedMs(idx); return Number.isFinite(ms) && ms >= cut3; });
    // Fetch every filing in the 12M window up to the cap; if none, fetch the
    // most recent few so the recent-activity list still shows real filings.
    const indices = (in12.length ? in12 : allIdx.slice(0, 5)).slice(0, maxFilings);
    const complete12 = recentCovers12 && in12.length <= maxFilings;
    const complete3 = recentCovers3 && in3.length <= maxFilings && in3.every((idx) => indices.includes(idx));
    const cikNum = Number(info.cik);
    const txnsRaw: any[] = [];
    let fetchedOk = 0;
    for (let i = 0; i < indices.length; i += 8) {
      const batch = indices.slice(i, i + 8);
      const res = await Promise.all(batch.map(async (idx) => {
        try {
          const accRaw = String(rec.accessionNumber[idx] || "");
          const acc = accRaw.replace(/-/g, "");
          const pDoc = String(rec.primaryDocument[idx] || "");
          const rawXmlDoc = pDoc.replace(/^xsl[^/]+\//, "");
          if (!acc || !rawXmlDoc.toLowerCase().endsWith(".xml")) return null;
          const xmlUrl = `https://www.sec.gov/Archives/edgar/data/${cikNum}/${acc}/${rawXmlDoc}`;
          const htmlUrl = pDoc.includes("/")
            ? `https://www.sec.gov/Archives/edgar/data/${cikNum}/${acc}/${pDoc}`
            : `https://www.sec.gov/Archives/edgar/data/${cikNum}/${acc}/${accRaw}-index.htm`;
          const xr = await secFetch(xmlUrl, 5500);
          if (!xr.ok) return null;
          return parseForm4Xml(await xr.text(), String(rec.filingDate[idx] || ""), xmlUrl, htmlUrl, String(forms[idx]), accRaw);
        } catch {
          return null;
        }
      }));
      for (const arr of res) if (arr) { fetchedOk++; txnsRaw.push(...arr); }
    }
    const txns = dedupeForm4Txns(txnsRaw);
    txns.sort((a, b) => (b.tx_date || b.file_date).localeCompare(a.tx_date || a.file_date) || b.value_usd - a.value_usd);
    const allFetched = fetchedOk === indices.length;
    const coverage = {
      complete_3m: complete3 && allFetched,
      complete_12m: complete12 && allFetched,
      filings_in_3m_window: in3.length,
      filings_in_12m_window: in12.length,
      filings_fetched: fetchedOk,
      filings_attempted: indices.length,
      oldest_filing_checked: indices.length ? String(rec.filingDate[indices[indices.length - 1]] || "") : null,
    };
    return setCached(ck, {
      symbol: normSym,
      cik: info.cik,
      entity_name: sub?.name || info.title || normSym,
      filings_checked: fetchedOk,
      coverage,
      period_counts: insiderPeriodCounts(txns, coverage),
      period_counts_note: "Date-filtered non-derivative Form 4 P/S counts (3M = 90d, 12M = 365d), amendments deduped; null when window coverage is incomplete.",
      sec_submissions_url: `https://www.sec.gov/edgar/browse/?CIK=${info.cik}`,
      transactions: txns,
    });
  } catch (e: any) {
    console.warn(`[MultiBagger:${sym}] Scan failed:`, e?.message || e);
    return null;
  }
}

/** Batch-resolve 13F CUSIP/CINS codes to public stock/ETF tickers via OpenFIGI + Yahoo Search fallback. */
async function resolveCusipsToTickers(entries: { cusip: string; name: string }[]): Promise<Map<string, { ticker: string | null; name: string; securityType: string; ts: number }>> {
  const now = Date.now();
  for (const [cKey, val] of CUSIP_CACHE.entries()) {
    const ttl = val.ticker ? 7 * 86_400_000 : 6 * 3600_000;
    if (now - (val.ts || 0) > ttl) CUSIP_CACHE.delete(cKey);
  }
  const missing = entries.filter((e) => e.cusip && !CUSIP_CACHE.has(e.cusip));
  let figiOk = missing.length === 0;
  for (let i = 0; i < missing.length; i += 10) {
    const chunk = missing.slice(i, i + 10);
    try {
      const jobs = chunk.map((e) => ({
        idType: /^[A-Z]/.test(e.cusip) ? "ID_CINS" : "ID_CUSIP",
        idValue: e.cusip,
        exchCode: "US",
      }));
      const res = await fetch("https://api.openfigi.com/v3/mapping", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(jobs),
        signal: AbortSignal.timeout(7000),
      });
      if (res.status === 429) { figiOk = false; break; }
      if (res.ok) {
        figiOk = true;
        const arr: any[] = await res.json();
        chunk.forEach((e, idx) => {
          const data: any[] = arr[idx]?.data || [];
          const pref = data.find((x) => x.securityType === "Common Stock" || x.securityType === "ETP" || x.securityType === "ADR" || x.securityType === "REIT") || data[0];
          if (pref?.ticker) {
            CUSIP_CACHE.set(e.cusip, {
              ticker: String(pref.ticker).toUpperCase().replace("/", "-"),
              name: String(pref.name || e.name).trim(),
              securityType: String(pref.securityType || "Equity"),
              ts: Date.now(),
            });
          }
        });
      }
    } catch {}
  }

  // Fallback via Yahoo Finance search for any unresolved international/CINS CUSIPs
  const stillMissing = entries.filter((e) => e.cusip && !CUSIP_CACHE.has(e.cusip)).slice(0, 10);
  if (stillMissing.length) {
    await Promise.all(stillMissing.map(async (e) => {
      try {
        const q = e.name.replace(/\b(INC|CORP|CO|LTD|PLC|HLDGS|HLDNGS|COM|NEW|CL [AB])\b\.?/gi, "").trim();
        const r = await fetch(`https://query1.finance.yahoo.com/v1/finance/search?q=${encodeURIComponent(q)}&quotesCount=3&newsCount=0`, {
          headers: { "User-Agent": "Mozilla/5.0" },
          signal: AbortSignal.timeout(4000),
        });
        if (!r.ok) return;
        const j: any = await r.json();
        const eq = (j?.quotes || []).find((x: any) => x.quoteType === "EQUITY" || x.quoteType === "ETF");
        if (eq?.symbol || figiOk) {
          CUSIP_CACHE.set(e.cusip, {
            ticker: eq?.symbol ? String(eq.symbol).toUpperCase() : null,
            name: cleanHtmlEntities(e.name),
            securityType: eq?.quoteType || "Unlisted / Foreign",
            ts: Date.now(),
          });
        }
      } catch {}
    }));
  }

  if (figiOk) {
    for (const e of entries) {
      if (e.cusip && !CUSIP_CACHE.has(e.cusip)) {
        CUSIP_CACHE.set(e.cusip, { ticker: null, name: cleanHtmlEntities(e.name), securityType: "Unlisted / Foreign", ts: Date.now() });
      }
    }
  }
  pruneMap(CUSIP_CACHE, 2000);
  return CUSIP_CACHE;
}

function formatAge(tsMs: number): string {
  const mins = Math.max(0, Math.floor((Date.now() - tsMs) / 60_000));
  if (mins < 2) return "just now";
  if (mins < 60) return `${mins}m ago`;
  const hrs = Math.floor(mins / 60);
  if (hrs < 48) return `${hrs}h ago`;
  return `${Math.floor(hrs / 24)}d ago`;
}

async function fetchYahooSearchNews(query: string, count = 10) {
  try {
    const res = await fetch(`https://query1.finance.yahoo.com/v1/finance/search?q=${encodeURIComponent(query)}&newsCount=${count}`, {
      headers: { "User-Agent": "Mozilla/5.0" },
      signal: AbortSignal.timeout(5500),
    });
    if (!res.ok) return [];
    const j: any = await res.json();
    return (j?.news || []).map((n: any) => ({
      title: String(n.title || "").trim(),
      publisher: String(n.publisher || "Yahoo Finance").trim(),
      url: String(n.link || "#"),
      tsMs: Number(n.providerPublishTime || 0) * 1000,
    })).filter((x: any) => x.title && x.tsMs > 0);
  } catch (e: any) {
    console.warn(`[YahooNews] Query "${query}" failed:`, e?.message || e);
    return [];
  }
}

async function fetchGoogleNewsRss(query: string, maxItems = 12) {
  try {
    const res = await fetch(`https://news.google.com/rss/search?q=${encodeURIComponent(query)}&hl=en-US&gl=US&ceid=US:en`, {
      headers: { "User-Agent": "Mozilla/5.0" },
      signal: AbortSignal.timeout(5500),
    });
    if (!res.ok) {
      console.warn(`[GoogleNews] HTTP ${res.status} for query "${query}"`);
      return [];
    }
    const xml = await res.text();
    const out: any[] = [];
    for (const itemXml of (xml.match(/<item>([\s\S]*?)<\/item>/g) || []).slice(0, maxItems)) {
      const rawTitle = cleanHtmlEntities(itemXml.match(/<title>([\s\S]*?)<\/title>/)?.[1] || "");
      if (!rawTitle) continue;
      const parts = rawTitle.split(" - ");
      const source = parts.length > 1 ? parts.pop()!.trim() : "News";
      const cleanTitle = parts.join(" - ").trim();
      const pubRaw = itemXml.match(/<pubDate>([\s\S]*?)<\/pubDate>/)?.[1] || "";
      const parsedMs = Date.parse(pubRaw);
      if (!Number.isFinite(parsedMs)) continue; // undated story: never guess its age
      out.push({
        title: cleanTitle,
        publisher: source,
        url: (itemXml.match(/<link>([\s\S]*?)<\/link>/)?.[1] || "#").trim(),
        tsMs: parsedMs,
      });
    }
    return out;
  } catch (e: any) {
    console.warn(`[GoogleNews] Query "${query}" failed:`, e?.message || e);
    return [];
  }
}

function summarizeArticles(rawArticles: any[], opts?: { symbol?: string; nativeCurrency?: string; name?: string }) {
  const seen = new Set<string>();
  const now = Date.now();
  const sorted = rawArticles
    .filter((a) => a.title && Number.isFinite(a.tsMs) && now - a.tsMs <= 48 * 3600_000 && a.tsMs <= now + 3600_000)
    .sort((a, b) => (b.tsMs || 0) - (a.tsMs || 0))
    .filter((a) => {
      const key = a.title.toLowerCase().replace(/[^a-z0-9]/g, "").slice(0, 48);
      if (!key || seen.has(key)) return false;
      seen.add(key);
      return true;
    })
    .slice(0, 12);

  let bull = 0, bear = 0, rBull = 0, rBear = 0, rCount = 0;
  let downgradeCount = 0, upgradeCount = 0, leadershipCount = 0;
  let latestStreetPt: number | null = null;
  let latestStreetPtCurrency: string | null = null;
  let latestRatingNote: string | null = null;

  const articles = sorted.map((a) => {
    const ctxTerms: string[] = [];
    if (opts?.symbol) {
      const base = opts.symbol.replace(/\.(TO|V|NE|CN)$/, "").replace(/-USD$/, "").replace(/[^A-Za-z0-9]/g, "");
      if (base.length >= 2) ctxTerms.push(base);
      const nm = String(opts.name || DISPLAY_NAMES[opts.symbol] || "").replace(/\s*\([^)]*\)/g, "").replace(/\b(inc|corp|corporation|company|co|ltd|limited|plc|trust|etf)\.?\b/gi, "").trim();
      if (nm) { ctxTerms.push(nm); const first = nm.split(/\s+/)[0]; if (first && first.length >= 3) ctxTerms.push(first); }
    }
    const { sentiment, tag } = classifyHeadline(a.title, ctxTerms);
    const tsMs = a.tsMs || now;
    const isRecent = now - tsMs <= 24 * 3600_000;
    if (sentiment === "Bullish") { bull++; if (isRecent) rBull++; }
    else if (sentiment === "Bearish") { bear++; if (isRecent) rBear++; }
    if (isRecent) rCount++;

    const low = a.title.toLowerCase();
    if (isRecent || (now - tsMs <= 48 * 3600_000)) {
      if (/\b(downgrad\w*|underperform|underweight)\b/.test(low) || /\bcuts?\s+(?:to|pt|target)\b/.test(low) || /\blower(?:s|ed)?\s+target\b/.test(low) || /\bto\s+(hold|sell)\b/.test(low)) {
        downgradeCount++;
        if (!latestRatingNote) latestRatingNote = a.title.slice(0, 88);
      }
      if (/\b(upgrad\w*|outperform|overweight)\b/.test(low) || /\braises?\s+(?:to|pt|target)\b/.test(low) || /\binitiates?\s+buy\b/.test(low)) {
        upgradeCount++;
        if (!latestRatingNote) latestRatingNote = a.title.slice(0, 88);
      }
      if (tag === "Breaking Leadership / Event") leadershipCount++;
      if (!latestStreetPt && opts?.symbol) {
        // Headline price target only with a ticker + currency check
        // (P1-22): the headline must name this ticker (base symbol), and
        // a bare "$" is USD only for a USD listing — never assumed CAD
        // for .TO (explicit CA$/CAD required there, and vice versa).
        const base = opts.symbol.replace(/\.(TO|V|NE|CN)$/, "").replace(/-USD$/, "");
        const mentionsTicker = new RegExp(`\\b${base.replace(/[.*+?^${"{}"}()|[\]\\]/g, "\\$&")}\\b`, "i").test(a.title);
        const ptM = mentionsTicker ? (a.title.match(/(CA\$|CAD\s*\$?|US\$|USD\s*\$?|\$)\s*([\d,]{1,6}(?:\.\d+)?)(?!\s*(?:million|billion|trillion|[KMBT])\b)\s*(?:price\s*target|\bpt\b|target)/i)
          || a.title.match(/(?:price\s*target|target)(?:\s+(?:raised|lowered|cut|hiked|lifted|set|of|at|to)){0,3}\s*(CA\$|CAD\s*\$?|US\$|USD\s*\$?|\$)\s*([\d,]{1,6}(?:\.\d+)?)(?!\s*(?:million|billion|trillion|[KMBT])\b)/i)) : null;
        if (ptM) {
          const curMark = String(ptM[1] || "").toUpperCase();
          const ptCurrency = /CA|CAD/.test(curMark) ? "CAD" : curMark ? "USD" : null;
          const listingCur = opts.nativeCurrency || (isCaListedSym(opts.symbol) ? "CAD" : "USD");
          const parsedPt = Number(String(ptM[2]).replace(/,/g, ""));
          if (ptCurrency != null && ptCurrency === listingCur && Number.isFinite(parsedPt) && parsedPt > 1) {
            latestStreetPt = parsedPt;
            latestStreetPtCurrency = ptCurrency;
          }
        }
      }
    }

    return {
      title: a.title,
      publisher: a.publisher,
      url: a.url,
      published_at: new Date(tsMs).toISOString(),
      age: formatAge(tsMs),
      sentiment,
      tag,
    };
  });

  const tot = articles.length || 1;
  const bullish_pct = articles.length ? Math.round((bull / tot) * 100) : null;
  const bearish_pct = articles.length ? Math.round((bear / tot) * 100) : null;
  const neutral_pct = articles.length ? Math.max(0, 100 - (bullish_pct || 0) - (bearish_pct || 0)) : null;
  const recent_bull_pct = rCount ? Math.round((rBull / rCount) * 100) : null;
  const recent_bear_pct = rCount ? Math.round((rBear / rCount) * 100) : null;
  const has_downgrade = downgradeCount > 0;
  const has_upgrade = upgradeCount > 0;
  const has_leadership_event = leadershipCount > 0;

  let overall_mood = !articles.length
    ? "News unavailable (no stories in last 48h)"
    : (bullish_pct || 0) >= (bearish_pct || 0) + 15 ? "Bullish" : (bearish_pct || 0) > (bullish_pct || 0) + 10 ? "Cautious / Bearish" : "Mixed / Active";
  if (articles.length && (has_leadership_event || has_downgrade)) {
    overall_mood = (recent_bear_pct || 0) >= 30 ? "High-Alert / Mixed-Bearish" : "Breaking Catalyst / Watch";
  } else if (articles.length && (recent_bull_pct || 0) >= 55 && !has_downgrade) {
    overall_mood = "Bullish Momentum";
  }

  const breakingTag = articles.find((a) => a.tag === "Breaking Leadership / Event")?.tag
    || articles.find((a) => a.tag === "Wall St. Rating / Target")?.tag
    || articles[0]?.tag || "Market Wire";

  // No catalyst_score_adj: it was computed but never used anywhere, so
  // it is removed rather than shipped as a dead number (P1-22).

  return {
    bullish_pct, bearish_pct, neutral_pct, recent_bull_pct, recent_bear_pct,
    overall_mood, breaking_tag: breakingTag,
    has_downgrade, has_upgrade, has_leadership_event,
    latest_street_pt: latestStreetPt, latest_street_pt_currency: latestStreetPtCurrency,
    latest_street_pt_basis: latestStreetPt != null ? `Headline PT naming ${opts?.symbol || "the ticker"}, currency-checked as ${latestStreetPtCurrency}` : "No currency-checked headline PT naming this ticker in the last 48h",
    latest_rating_note: latestRatingNote,
    sentiment_method: "Keyword-only headline sentiment (bull/bear word lists with negation handling) — not a model/NLP score; percentages are shares of classified dated stories in the window",
    article_count: articles.length,
    newest_at: articles[0]?.published_at || null,
    oldest_at: articles.length ? articles[articles.length - 1].published_at : null,
    window: "last 48h",
    top_headline: articles[0] || null, articles,
  };
}

async function handleNews(symbol: string, bypass = false) {
  symbol = normSymInput(symbol);
  const ck = `news:${symbol}`;
  const hit = getCached(ck, 45_000, bypass);
  if (hit) return hit;

  const qMap: Record<string, { yq: string; gq: string }> = {
    "BTC-USD": { yq: "Bitcoin", gq: "Bitcoin BTC crypto price ETF when:2d" },
    "BTC=F": { yq: "Bitcoin", gq: "Bitcoin futures CME BTC when:2d" },
    "ETH-USD": { yq: "Ethereum", gq: "Ethereum ETH crypto ETF when:2d" },
    "SOL-USD": { yq: "Solana", gq: "Solana SOL crypto when:2d" },
    "CL=F": { yq: "Crude Oil", gq: "WTI crude oil futures OPEC prices when:2d" },
    "BZ=F": { yq: "Crude Oil", gq: "Brent crude oil prices when:2d" },
    "GC=F": { yq: "Gold", gq: "Gold price futures bullion when:2d" },
    "SI=F": { yq: "Silver", gq: "Silver price futures metals when:2d" },
    "ES=F": { yq: "SPY", gq: "S&P 500 futures stock market today when:2d" },
    "NQ=F": { yq: "QQQ", gq: "Nasdaq futures tech stocks today when:2d" },
    "YM=F": { yq: "SPY", gq: "Dow Jones futures stock market today when:2d" },
    "RTY=F": { yq: "IWM", gq: "Russell 2000 small cap futures when:2d" },
    "^VIX": { yq: "SPY", gq: "VIX volatility market fear today when:2d" },
    "^GSPC": { yq: "SPY", gq: "S&P 500 stock market today when:2d" },
    "CAD=X": { yq: "USDCAD", gq: "USD CAD Canadian dollar exchange rate Bank of Canada when:2d" },
    "RY.TO": { yq: "RY", gq: "Royal Bank of Canada RY stock TSX when:2d" },
    "SHOP.TO": { yq: "SHOP", gq: "Shopify SHOP stock TSX earnings when:2d" },
    "ENB.TO": { yq: "ENB", gq: "Enbridge ENB stock dividend TSX when:2d" },
  };
  const baseSym = symbol.replace(/\.(TO|V|NE|CN)$/, "");
  const cleanName = String(DISPLAY_NAMES[symbol] || "").replace(/\s*\([^)]*\)/g, "").trim();
  const cfg = qMap[symbol] || { yq: baseSym, gq: `${baseSym} ${cleanName} stock news when:2d`.trim() };
  const [yList, gList] = await Promise.all([
    fetchYahooSearchNews(cfg.yq, 8),
    fetchGoogleNewsRss(cfg.gq, 8),
  ]);
  // Same 48h window for every symbol incl. TSX (P1-22): queries use
  // when:2d and summarizeArticles keeps only the last 48h — no 7d fetch
  // silently discarded down to 48h.
  const summary = summarizeArticles([...yList, ...gList], { symbol, name: cleanName, nativeCurrency: isCaListedSym(symbol) ? "CAD" : "USD" });
  const payload = {
    symbol,
    fetched_at: new Date().toISOString(),
    updated_at: new Date().toISOString(),
    updated_et: getMarketHoursET().updated_et,
    source: "Yahoo Finance Search & Google News RSS",
    delay_notice: "Live financial headlines (last 48h window; source URL attached per article)",
    ...summary,
  };
  if (!summary.article_count) {
    const stale = getStaleCached(ck);
    if (stale?.data?.article_count) return flagStalePayload(stale.data, stale.ts, "stale_fallback");
    CACHE.set(ck, { ts: Date.now() - 25_000, data: payload });
    return payload;
  }
  return setCached(ck, payload);
}

async function fetchMacroRegime(bypass = false) {
  const ck = "macro_regime_v1";
  const hit = getCached(ck, 20_000, bypass);
  if (hit) return hit;

  const logMac = (sym: string) => (e: any) => { console.warn(`[MacroRegime] ${sym} failed:`, e?.message || e); return null; };
  const [es, nq, ym, vix, gold, oil, btc, fx] = await Promise.all([
    fetchRealtimeTick("ES=F", bypass).catch(logMac("ES=F")),
    fetchRealtimeTick("NQ=F", bypass).catch(logMac("NQ=F")),
    fetchRealtimeTick("YM=F", bypass).catch(logMac("YM=F")),
    fetchRealtimeTick("^VIX", bypass).catch(logMac("^VIX")),
    fetchRealtimeTick("GC=F", bypass).catch(logMac("GC=F")),
    fetchRealtimeTick("CL=F", bypass).catch(logMac("CL=F")),
    fetchRealtimeTick("BTC-USD", bypass).catch(logMac("BTC-USD")),
    fetchFxRate(bypass),
  ]);
  // Missing inputs are null, never 0% / VIX 18 (P1-21).
  const pctMove = (t: any): number | null => (t?.regChgPct != null ? t.regChgPct : (t?.prevClose && t?.livePrice != null ? Number((((t.livePrice - t.prevClose) / t.prevClose) * 100).toFixed(2)) : null));
  const esChg = pctMove(es), nqChg = pctMove(nq), ymChg = pctMove(ym), vixVal = vix?.livePrice ?? null;
  const goldChg = pctMove(gold), oilChg = pctMove(oil), btcChg = pctMove(btc);
  const eqInputs = [esChg, nqChg, ymChg].filter((v): v is number => v != null);
  const eqAvg = eqInputs.length ? Number((eqInputs.reduce((a, b) => a + b, 0) / eqInputs.length).toFixed(2)) : null;
  // Same tone formula as the futures board (macroTone), same ES/NQ/YM+VIX inputs.
  const tone = macroTone(eqAvg, vixVal, `ES/NQ/YM futures avg ${eqAvg == null ? "unavailable" : eqAvg + "%"} (${eqInputs.length}/3 available)`);

  const payload = {
    esPrice: es?.livePrice ?? null, esChg, nqPrice: nq?.livePrice ?? null, nqChg,
    ymPrice: ym?.livePrice ?? null, ymChg, equity_avg_pct: eqAvg,
    vix: vixVal, vixChg: pctMove(vix), goldPrice: gold?.livePrice ?? null, goldChg,
    oilPrice: oil?.livePrice ?? null, oilChg, btcPrice: btc?.livePrice ?? null, btcChg,
    fx, riskTone: tone.tone, riskAdj: tone.riskAdj, tone_basis: tone.tone_basis,
  };
  if (eqInputs.length === 0 && vixVal == null && goldChg == null && oilChg == null && btcChg == null) {
    const stale = getStaleCached(ck);
    if (stale?.data) return flagStalePayload(stale.data, stale.ts, "stale_fallback");
    CACHE.set(ck, { ts: Date.now() - 10_000, data: payload });
    return payload;
  }
  return setCached(ck, payload);
}

async function fetchMarketEventsNews(bypass = false) {
  const ck = "market_events_wire_v1";
  const hit = getCached(ck, 45_000, bypass);
  if (hit) return hit;
  const [spyNews, oilNews, btcNews, fedNews] = await Promise.all([
    fetchYahooSearchNews("SPY", 6),
    fetchYahooSearchNews("Crude Oil", 4),
    fetchGoogleNewsRss("Bitcoin crypto market ETF liquidation when:2d", 4),
    fetchGoogleNewsRss("stock market futures federal reserve inflation earnings when:2d", 6),
  ]);
  const summary = summarizeArticles([...spyNews, ...fedNews, ...oilNews, ...btcNews]);
  if (!summary.article_count) {
    const stale = getStaleCached(ck);
    if (stale?.data?.article_count) return flagStalePayload(stale.data, stale.ts, "stale_fallback");
    CACHE.set(ck, { ts: Date.now() - 25_000, data: summary });
    return summary;
  }
  return setCached(ck, summary);
}

async function fetchCboeOptions(optSym: string): Promise<any> {
  const candidates = Array.from(new Set([optSym, optSym.replace("-", ".")]));
  let failReason = "no_chain";
  let failDetail = "CBOE returned no options chain for this symbol";
  let sawRateLimit = false;
  for (const sym of candidates) {
    try {
      const res = await fetch(`https://cdn.cboe.com/api/global/delayed_quotes/options/${encodeURIComponent(sym)}.json`, {
        headers: { "User-Agent": "Mozilla/5.0" },
        signal: AbortSignal.timeout(7000),
      });
      if (!res.ok) {
        if (res.status === 429) { sawRateLimit = true; failReason = "rate_limited"; failDetail = "CBOE rate-limited the request (HTTP 429)"; }
        else if (!sawRateLimit && res.status === 404) { failReason = "no_chain"; failDetail = "CBOE has no listed chain for this symbol (HTTP 404)"; }
        else if (!sawRateLimit) { failReason = "provider_error"; failDetail = `CBOE returned HTTP ${res.status}`; }
        continue;
      }
      const json: any = await res.json();
      const opts: any[] = json?.data?.options || [];
      if (!opts.length) { failReason = "no_chain"; failDetail = "CBOE returned an empty options chain for this symbol"; continue; }

      const parsedAll: any[] = [];
      let stdCount = 0;
      for (const o of opts) {
        const m = String(o.option || "").match(/^([A-Z0-9.-]+?)(\d{6})([CP])(\d{8})$/);
        if (!m) continue;
        const root = m[1], exp = m[2], cp = m[3], strike = Number(m[4]) / 1000;
        const oi = Number(o.open_interest || 0), vol = Number(o.volume || 0), iv = Number(o.iv || 0);
        const bid = Number(o.bid || 0), ask = Number(o.ask || 0);
        const liveMid = bid > 0 && ask > 0 ? (bid + ask) / 2 : 0;
        if (root === sym) stdCount++;
        parsedAll.push({ root, exp, cp, strike, oi, vol, iv, bid, ask, liveMid });
      }
      const rootFiltered = stdCount > 10 ? parsedAll.filter((x) => x.root === sym) : parsedAll;
      // Expired expiries are excluded from every total/ratio (audit P0-5).
      // "Today" is the ET calendar date, not UTC.
      const todayYmd = etDateYmd().slice(2).replace(/-/g, "");
      const filtered = rootFiltered.filter((x) => x.exp >= todayYmd);
      const expiredExcluded = rootFiltered.length - filtered.length;
      if (!filtered.length) { failReason = "no_chain"; failDetail = "CBOE chain contained only expired contracts"; continue; }

      const spot = Number(json?.data?.current_price || 0);
      let cOI = 0, pOI = 0, cVol = 0, pVol = 0;
      const callStrikes = new Map<number, { oi: number; vol: number }>();
      const putStrikes = new Map<number, { oi: number; vol: number }>();
      const byExp = new Map<string, { cOI: number; pOI: number; cVol: number; pVol: number; bestCall: any; bestPut: any; atmCallIv: any; atmPutIv: any }>();
      const unusualList: any[] = [];

      for (const x of filtered) {
        const eb = byExp.get(x.exp) || { cOI: 0, pOI: 0, cVol: 0, pVol: 0, bestCall: null, bestPut: null, atmCallIv: null, atmPutIv: null };
        const dist = spot > 0 ? Math.abs(x.strike - spot) : Infinity;
        if (x.cp === "C") {
          cOI += x.oi; cVol += x.vol; eb.cOI += x.oi; eb.cVol += x.vol;
          const prev = callStrikes.get(x.strike) || { oi: 0, vol: 0 };
          callStrikes.set(x.strike, { oi: prev.oi + x.oi, vol: prev.vol + x.vol });
          if (spot > 0 && x.liveMid > 0 && x.strike >= spot * 0.96) {
            if (!eb.bestCall || dist < eb.bestCall.dist) eb.bestCall = { dist, mid: x.liveMid };
          }
          if (spot > 0 && x.iv > 0 && x.iv < 5 && (!eb.atmCallIv || dist < eb.atmCallIv.dist)) {
            eb.atmCallIv = { dist, iv: x.iv * 100 };
          }
        } else {
          pOI += x.oi; pVol += x.vol; eb.pOI += x.oi; eb.pVol += x.vol;
          const prev = putStrikes.get(x.strike) || { oi: 0, vol: 0 };
          putStrikes.set(x.strike, { oi: prev.oi + x.oi, vol: prev.vol + x.vol });
          if (spot > 0 && x.liveMid > 0 && x.strike <= spot * 1.04) {
            if (!eb.bestPut || dist < eb.bestPut.dist) eb.bestPut = { dist, mid: x.liveMid };
          }
          if (spot > 0 && x.iv > 0 && x.iv < 5 && (!eb.atmPutIv || dist < eb.atmPutIv.dist)) {
            eb.atmPutIv = { dist, iv: x.iv * 100 };
          }
        }
        byExp.set(x.exp, eb);
        if (x.vol >= 300 && x.vol > Math.max(50, x.oi * 1.15) && (spot <= 0 || Math.abs(x.strike - spot) / spot <= 0.35)) {
          unusualList.push({
            cp: x.cp === "C" ? "CALL" : "PUT",
            strike: x.strike,
            strike_currency: "USD",
            exp: `20${x.exp.slice(0, 2)}-${x.exp.slice(2, 4)}-${x.exp.slice(4, 6)}`,
            vol: Math.round(x.vol),
            oi: Math.round(x.oi),
            vol_oi: Number((x.vol / Math.max(1, x.oi)).toFixed(1)),
            iv_pct: x.iv > 0 && x.iv < 5 ? Number((x.iv * 100).toFixed(1)) : null,
          });
        }
      }
      const expKeys = Array.from(byExp.keys()).sort();
      const frontKey = expKeys[0] || "";
      const front = byExp.get(frontKey) || { cOI: 0, pOI: 0, cVol: 0, pVol: 0, bestCall: null, bestPut: null, atmCallIv: null, atmPutIv: null };
      // ATM IV = nearest-expiry at-the-money IV (closest call + put to spot),
      // not an average across all expiries (audit P0-5).
      const atmIvOf = (eb: any): number | null => {
        const ivs = [eb?.atmCallIv?.iv, eb?.atmPutIv?.iv].filter((v) => v != null && Number.isFinite(v));
        return ivs.length ? Number((ivs.reduce((a, b) => a + b, 0) / ivs.length).toFixed(1)) : null;
      };
      const frontAtmIv = atmIvOf(front);

      const expiries = expKeys.slice(0, 4).map((k) => {
        const eb = byExp.get(k)!;
        const iso = `20${k.slice(0, 2)}-${k.slice(2, 4)}-${k.slice(4, 6)}`;
        const dteExact = Math.max(0.35, (Date.parse(`${iso}T21:00:00Z`) - Date.now()) / 86_400_000);
        const expIv = atmIvOf(eb);
        let moveUsd: number | null = null;
        let moveMethod: string | null = null;
        if (spot > 0 && eb.bestCall && eb.bestPut && eb.bestCall.dist / spot <= 0.04 && eb.bestPut.dist / spot <= 0.04) {
          // Disclosed convention: 0.85 x ATM straddle mid (approx. 1-sigma
          // expected move); the factor is stated, not hidden (audit P0-5).
          moveUsd = Number(((eb.bestCall.mid + eb.bestPut.mid) * 0.85).toFixed(2));
          moveMethod = "0.85 × ATM straddle mid (nearest call+put to spot)";
        } else if (spot > 0 && expIv != null && expIv > 0) {
          moveUsd = Number((spot * (expIv / 100) * Math.sqrt(dteExact / 365)).toFixed(2));
          moveMethod = "Spot × ATM IV × √(DTE/365) for this expiry";
        }
        const movePct = moveUsd && spot > 0 ? Number(((moveUsd / spot) * 100).toFixed(1)) : null;
        const cV = Math.round(eb.cVol), pV = Math.round(eb.pVol), cO = Math.round(eb.cOI), pO = Math.round(eb.pOI);
        const winner = (cV + pV > 0 ? cV >= pV : cO >= pO) ? "MORE CALLS" : "MORE PUTS";
        return {
          date: iso,
          dte: Math.max(0, Math.round(dteExact)),
          calls_oi: cO,
          puts_oi: pO,
          calls_vol: cV,
          puts_vol: pV,
          // No sentinel ratios: undefined (0 calls) is null (audit P0-5).
          pc_vol_ratio: cV > 0 ? Number((pV / cV).toFixed(2)) : null,
          pc_oi_ratio: cO > 0 ? Number((pO / cO).toFixed(2)) : null,
          winner,
          exp_move_usd: moveUsd,
          exp_move_pct: movePct,
          exp_move_method: moveMethod,
          atm_iv_pct: expIv,
        };
      });
      const weeklyExp = expiries.find((e) => e.dte >= 1 && e.exp_move_usd) || expiries.find((e) => e.exp_move_usd) || null;
      const topCalls = Array.from(callStrikes.entries()).map(([strike, v]) => ({ strike, strike_currency: "USD", ...v })).sort((a, b) => b.oi - a.oi).slice(0, 3);
      const topPuts = Array.from(putStrikes.entries()).map(([strike, v]) => ({ strike, strike_currency: "USD", ...v })).sort((a, b) => b.oi - a.oi).slice(0, 3);
      unusualList.sort((a, b) => b.vol - a.vol);

      // Compute Max Pain strike for nearest expiry (frontKey)
      let maxPainStrike: number | null = null;
      const frontContracts = filtered.filter((x) => x.exp === frontKey && x.oi > 0);
      if (frontContracts.length >= 4) {
        const strikeSet = Array.from(new Set(frontContracts.map((x) => x.strike))).sort((a, b) => a - b);
        let bestPain = Infinity;
        for (const k of strikeSet) {
          let pain = 0;
          for (const c of frontContracts) {
            if (c.cp === "C" && k > c.strike) pain += (k - c.strike) * c.oi;
            else if (c.cp === "P" && k < c.strike) pain += (c.strike - k) * c.oi;
          }
          if (pain < bestPain) {
            bestPain = pain;
            maxPainStrike = k;
          }
        }
      }

      // Chain sample without low-strike bias (audit P0-5): for each of the
      // nearest 2 expiries take the calls and puts whose strikes are
      // closest to spot (symmetric around spot), then sort for display.
      // Previously sort-by-strike + slice(0,80) showed only low strikes.
      const chainPool = filtered.filter((x) => expKeys.slice(0, 2).includes(x.exp) && (spot <= 0 || Math.abs(x.strike - spot) / spot <= 0.2));
      const chainPicked: any[] = [];
      for (const k of expKeys.slice(0, 2)) {
        for (const cp of ["C", "P"]) {
          const side = chainPool
            .filter((x) => x.exp === k && x.cp === cp)
            .sort((a, b) => Math.abs(a.strike - spot) - Math.abs(b.strike - spot))
            .slice(0, 20);
          chainPicked.push(...side);
        }
      }
      const chain = chainPicked
        .map((x) => ({
          cp: x.cp === "C" ? "CALL" : "PUT",
          exp: `20${x.exp.slice(0, 2)}-${x.exp.slice(2, 4)}-${x.exp.slice(4, 6)}`,
          strike: x.strike,
          strike_currency: "USD",
          bid: x.bid > 0 ? Number(x.bid.toFixed(2)) : null,
          ask: x.ask > 0 ? Number(x.ask.toFixed(2)) : null,
          vol: Math.round(x.vol),
          oi: Math.round(x.oi),
          iv_pct: x.iv > 0 && x.iv < 5 ? Number((x.iv * 100).toFixed(1)) : null,
        }))
        .sort((a, b) => a.exp.localeCompare(b.exp) || a.strike - b.strike || a.cp.localeCompare(b.cp));

      return {
        source: "CBOE Delayed Options Chain",
        delay_notice: "15-min delayed (CBOE delayed quotes feed)",
        currency: "USD",
        currency_symbol: "US$",
        feed_time: json?.timestamp || new Date().toISOString(),
        spot,
        spot_currency: "USD",
        contracts_count: filtered.length,
        expired_contracts_excluded: expiredExcluded,
        total_call_oi: Math.round(cOI),
        total_put_oi: Math.round(pOI),
        total_call_vol: Math.round(cVol),
        total_put_vol: Math.round(pVol),
        totals_note: "Totals cover all unexpired contracts in the CBOE delayed feed for this symbol.",
        nearest_expiry: frontKey ? `20${frontKey.slice(0, 2)}-${frontKey.slice(2, 4)}-${frontKey.slice(4, 6)}` : null,
        nearest_call_oi: Math.round(front.cOI),
        nearest_put_oi: Math.round(front.pOI),
        nearest_call_vol: Math.round(front.cVol),
        nearest_put_vol: Math.round(front.pVol),
        atm_iv_pct: frontAtmIv,
        atm_iv_expiry: frontKey ? `20${frontKey.slice(0, 2)}-${frontKey.slice(2, 4)}-${frontKey.slice(4, 6)}` : null,
        atm_iv_method: "Nearest-expiry at-the-money IV (closest call + put strikes to spot)",
        avg_atm_iv_pct: frontAtmIv, // legacy field name; value is nearest-expiry ATM IV, not a cross-expiry average
        max_pain_strike: maxPainStrike,
        max_pain_currency: "USD",
        expected_move: weeklyExp ? { date: weeklyExp.date, dte: weeklyExp.dte, move_usd: weeklyExp.exp_move_usd, move_pct: weeklyExp.exp_move_pct, method: weeklyExp.exp_move_method, currency: "USD" } : null,
        expiries,
        unusual_flow: unusualList.slice(0, 6),
        top_call_strikes: topCalls,
        top_put_strikes: topPuts,
        chain,
        chain_shown: chain.length,
        chain_pool_count: chainPool.length,
        chain_note: `Showing ${chain.length} of ${chainPool.length} contracts within ±20% of spot in the nearest 2 expiries — the calls/puts with strikes closest to spot (symmetric sample, not lowest strikes). Strikes/premiums in USD.`,
      };
    } catch (e: any) {
      failReason = "provider_unavailable";
      failDetail = `CBOE request failed (${e?.name === "TimeoutError" ? "timeout" : "network error"})`;
    }
  }
  return { __unavailable_reason: failReason, __unavailable_detail: failDetail };
}

async function fetchNasdaqOptions(optSym: string): Promise<any> {
  try {
    const nr = await fetchNasdaqJson(`https://api.nasdaq.com/api/quote/${encodeURIComponent(optSym)}/option-chain?assetclass=stocks&limit=600&money=all`, 5000, false);
    if (!nr.ok) {
      if (nr.timedOut) {
        return { __unavailable_reason: "provider_unavailable", __unavailable_detail: "Nasdaq request failed (timeout)" };
      }
      return { __unavailable_reason: nr.status === 429 ? "rate_limited" : nr.status === 404 ? "no_chain" : "provider_error",
        __unavailable_detail: nr.status === 429 ? "Nasdaq rate-limited the request (HTTP 429)" : nr.status === 404 ? "Nasdaq has no listed chain for this symbol (HTTP 404)" : `Nasdaq returned HTTP ${nr.status}` };
    }
    const j: any = nr.json;
    const rows: any[] = j?.data?.table?.rows || [];
    if (!rows.length) return { __unavailable_reason: "no_chain", __unavailable_detail: "Nasdaq returned an empty options chain for this symbol" };
    let cOI = 0, pOI = 0, cVol = 0, pVol = 0, count = 0, expiredExcluded = 0;
    const callStrikes = new Map<number, { oi: number; vol: number }>();
    const putStrikes = new Map<number, { oi: number; vol: number }>();
    const expiriesSet = new Set<string>();
    const chainRows: any[] = [];
    const parseN = (v: any) => { const n = Number(String(v || "").replace(/,/g, "")); return Number.isFinite(n) ? n : 0; };
    const parsePx = (v: any) => { const s = String(v || "").replace(/,/g, "").trim(); if (!s || s === "--") return null; const n = Number(s); return Number.isFinite(n) ? n : null; };
    const todayEt = etDateYmd();
    let groupExpYmd = "";
    for (const r of rows) {
      if (r.expirygroup) {
        const gTs = Date.parse(`${String(r.expirygroup).trim()} 12:00:00 UTC`);
        if (Number.isFinite(gTs)) groupExpYmd = etDateYmd(gTs);
      }
      const strike = parseN(r.strike);
      if (!strike) continue;
      // Resolve full YYYY-MM-DD expiry: Nasdaq data rows omit year ("Dec 21"), so
      // extract YYMMDD from drillDownURL or inherit from the enclosing expirygroup
      // header — never let yearless Date.parse default to 2001.
      const ddMatch = String(r.drillDownURL || "").match(/--(\d{2})(\d{2})(\d{2})[cp]/i);
      const expRaw = String(r.expiryDate || r.expirationDate || r.expiry || "").trim();
      let rowExpYmd = "";
      if (ddMatch) {
        rowExpYmd = `20${ddMatch[1]}-${ddMatch[2]}-${ddMatch[3]}`;
      } else if (/^\d{4}-\d{2}-\d{2}$/.test(expRaw)) {
        rowExpYmd = expRaw;
      } else if (/\b\d{4}\b/.test(expRaw)) {
        const expTs = Date.parse(`${expRaw} 12:00:00 UTC`);
        if (Number.isFinite(expTs)) rowExpYmd = etDateYmd(expTs);
      } else if (groupExpYmd) {
        rowExpYmd = groupExpYmd;
      }
      if (rowExpYmd && rowExpYmd < todayEt) { expiredExcluded++; continue; }
      count++;
      if (rowExpYmd) expiriesSet.add(rowExpYmd);
      const co = parseN(r.c_Openinterest), cv = parseN(r.c_Volume);
      const po = parseN(r.p_Openinterest), pv = parseN(r.p_Volume);
      cOI += co; cVol += cv; pOI += po; pVol += pv;
      callStrikes.set(strike, { oi: (callStrikes.get(strike)?.oi || 0) + co, vol: (callStrikes.get(strike)?.vol || 0) + cv });
      putStrikes.set(strike, { oi: (putStrikes.get(strike)?.oi || 0) + po, vol: (putStrikes.get(strike)?.vol || 0) + pv });
      if (chainRows.length < 160 && (co > 0 || cv > 0 || po > 0 || pv > 0)) {
        const expLbl = rowExpYmd || expRaw || "--";
        if (co > 0 || cv > 0) chainRows.push({ cp: "CALL", exp: expLbl, strike, bid: parsePx(r.c_Bid), ask: parsePx(r.c_Ask), vol: cv, oi: co, iv_pct: null });
        if (po > 0 || pv > 0) chainRows.push({ cp: "PUT", exp: expLbl, strike, bid: parsePx(r.p_Bid), ask: parsePx(r.p_Ask), vol: pv, oi: po, iv_pct: null });
      }
    }
    if (!count) return { __unavailable_reason: "no_chain", __unavailable_detail: "Nasdaq chain contained only expired/unparseable rows" };
    const sortedExpiries = Array.from(expiriesSet).sort();
    const sortedChain = chainRows.sort((a, b) => (b.vol * 3 + b.oi) - (a.vol * 3 + a.oi)).slice(0, 40);
    return {
      source: "Nasdaq Option Chain (delayed)",
      delay_notice: "Delayed (Nasdaq option chain; provider does not state the delay — not labelled 15-min)",
      currency: "USD",
      currency_symbol: "US$",
      feed_time: new Date().toISOString(),
      spot: null,
      spot_currency: "USD",
      contracts_count: count,
      expired_contracts_excluded: expiredExcluded,
      total_call_oi: Math.round(cOI),
      total_put_oi: Math.round(pOI),
      total_call_vol: Math.round(cVol),
      total_put_vol: Math.round(pVol),
      totals_note: `Totals cover the ${count} strike rows returned by Nasdaq (limit=600 sample), not necessarily the full chain.`,
      nearest_expiry: sortedExpiries[0] || null,
      nearest_call_oi: null,
      nearest_put_oi: null,
      nearest_call_vol: null,
      nearest_put_vol: null,
      atm_iv_pct: null,
      atm_iv_expiry: null,
      atm_iv_method: null,
      avg_atm_iv_pct: null,
      max_pain_strike: null,
      max_pain_currency: "USD",
      expected_move: null,
      expiries: sortedExpiries.slice(0, 12),
      unusual_flow: [],
      top_call_strikes: Array.from(callStrikes.entries()).map(([strike, v]) => ({ strike, strike_currency: "USD", ...v })).sort((a, b) => b.oi - a.oi).slice(0, 3),
      top_put_strikes: Array.from(putStrikes.entries()).map(([strike, v]) => ({ strike, strike_currency: "USD", ...v })).sort((a, b) => b.oi - a.oi).slice(0, 3),
      chain: sortedChain,
      chain_shown: sortedChain.length,
      chain_pool_count: count,
      chain_note: sortedChain.length
        ? `Showing top ${sortedChain.length} active contracts from Nasdaq's limit=600 sample (IV/Max Pain omitted when provider does not supply Greeks). Strikes/premiums in USD.`
        : "Contract-level chain unavailable from the Nasdaq fallback; totals are for the returned sample rows. Strikes in USD.",
    };
  } catch (e: any) {
    return { __unavailable_reason: "provider_unavailable", __unavailable_detail: `Nasdaq request failed (${e?.name === "TimeoutError" ? "timeout" : "network error"})` };
  }
}

async function handleOptions(symbol: string, bypass = false) {
  const normSym = normSymInput(symbol);
  const ck = `opts_v2:${normSym}`;
  const hit = getCached(ck, 30_000, bypass);
  if (hit) return hit;

  const caUsProxy = isCaListedSym(normSym) ? CA_DUAL_LISTED_US_PROXY[normSym] : undefined;
  const proxyInfo = OPTIONS_PROXY[normSym] || (caUsProxy
    ? { proxy: caUsProxy, label: `${caUsProxy} (Verified US Cross-Listed Options Proxy — strikes in USD)` }
    : null);
  const isUnmappedNonUsOpt = !proxyInfo && (isCaListedSym(normSym) || normSym.endsWith("=F") || normSym.endsWith("-USD") || normSym.startsWith("^") || normSym.endsWith("=X"));
  if (isUnmappedNonUsOpt) {
    return setCached(ck, {
      symbol: normSym,
      requested_symbol: normSym,
      options_symbol: null,
      is_proxy: false,
      proxy_label: null,
      warning: null,
      currency: "USD",
      available: false,
      unavailable_reason: "no_chain",
      unavailable_detail: `${normSym} trades without a verified US-listed equity/ETF options chain or proxy.`,
      message: `No US-listed options chain or verified US proxy mapped for ${normSym}.`,
    });
  }
  const optSym = proxyInfo ? proxyInfo.proxy : normSym;
  const cboe = await fetchCboeOptions(optSym);
  const nasdaq = cboe?.__unavailable_reason ? await fetchNasdaqOptions(optSym) : null;
  const raw = !cboe?.__unavailable_reason ? cboe : nasdaq && !nasdaq.__unavailable_reason ? nasdaq : null;
  if (!raw || (raw.total_call_oi + raw.total_put_oi === 0 && raw.total_call_vol + raw.total_put_vol === 0)) {
    const reasons = [cboe, nasdaq].filter((x) => x?.__unavailable_reason);
    const reason = raw ? "no_chain"
      : reasons.some((x) => x.__unavailable_reason === "rate_limited") ? "rate_limited"
      : reasons.length && reasons.every((x) => x.__unavailable_reason === "no_chain") ? "no_chain"
      : "provider_unavailable";
    const detail = reasons.map((x) => x.__unavailable_detail).filter(Boolean).join("; ");
    const message = reason === "rate_limited"
      ? `Options provider rate-limited right now for ${normSym} (${detail}). This does not mean the stock has no listed options — try Refresh in a few minutes.`
      : reason === "no_chain"
        ? `No listed options chain found for ${optSym} from CBOE/Nasdaq (${detail}).`
        : `Options data unavailable from provider right now for ${normSym} (${detail || "provider error"}). This does not mean the stock has no listed options — try Refresh in a few minutes.`;
    return setCached(ck, {
      symbol: normSym,
      requested_symbol: normSym,
      options_symbol: optSym,
      is_proxy: Boolean(proxyInfo),
      proxy_label: proxyInfo ? proxyInfo.label : null,
      // Proxy warning is shown even when the chain is unavailable, so a
      // .TO user knows any chain that does load is the USD US listing.
      warning: proxyInfo ? (isCaListedSym(normSym)
        ? `Proxy warning: ${normSym} is TSX-listed in CAD, but ${optSym} options are US-listed in USD (US$) — strikes/premiums are not CAD.`
        : `Proxy warning: ${proxyInfo.label} options are in USD (US$), not options on ${normSym} itself.`) : null,
      currency: "USD",
      available: false,
      unavailable_reason: reason,
      unavailable_detail: detail || null,
      message,
    });
  }

  const totOI = raw.total_call_oi + raw.total_put_oi;
  const totVol = raw.total_call_vol + raw.total_put_vol;
  const callOiPct = totOI > 0 ? Number(((raw.total_call_oi / totOI) * 100).toFixed(1)) : null;
  const putOiPct = callOiPct != null ? Number((100 - callOiPct).toFixed(1)) : null;
  const callVolPct = totVol > 0 ? Number(((raw.total_call_vol / totVol) * 100).toFixed(1)) : null;
  const putVolPct = callVolPct != null ? Number((100 - callVolPct).toFixed(1)) : null;
  // Undefined ratios are null, never 0 or a sentinel (audit P0-5).
  const pcOiRatio = raw.total_call_oi > 0 ? Number((raw.total_put_oi / raw.total_call_oi).toFixed(2)) : null;
  const pcVolRatio = raw.total_call_vol > 0 ? Number((raw.total_put_vol / raw.total_call_vol).toFixed(2)) : null;

  const oiWinner = raw.total_call_oi >= raw.total_put_oi ? "CALLS" : "PUTS";
  const volWinner = raw.total_call_vol >= raw.total_put_vol ? "CALLS" : "PUTS";
  let verdict = "BALANCED OPTIONS BETS", tone = "neutral";
  if (oiWinner === "CALLS" && volWinner === "CALLS") {
    verdict = "MORE CALLS — More People Betting It Goes UP";
    tone = "bullish";
  } else if (oiWinner === "PUTS" && volWinner === "PUTS") {
    verdict = "MORE PUTS — More People Buying Drop Protection";
    tone = "bearish";
  } else {
    verdict = oiWinner === "CALLS"
      ? "MIXED — More Up Bets Held, More Protection Bought Today"
      : "MIXED — More Protection Held, More Up Bets Bought Today";
    tone = "mixed";
  }

  // Proxy/currency warning (audit P0-5): TSX names use the US cross-listing;
  // strikes and premiums are USD and must not be read beside the CAD quote
  // as if they were CAD.
  const warning = proxyInfo
    ? isCaListedSym(normSym)
      ? `Proxy warning: ${normSym} is TSX-listed in CAD, but these are ${optSym} US-listed options — all strikes, premiums, max pain and expected move are in USD (US$), not CAD. Do not compare them directly with the CA$ quote without converting.`
      : `Proxy warning: these are ${proxyInfo.label} options in USD (US$), not options on ${normSym} itself.`
    : null;
  const topCallStr = raw.top_call_strikes.slice(0, 2).map((x: any) => `US$${x.strike}`).join(" & ");
  const topPutStr = raw.top_put_strikes.slice(0, 2).map((x: any) => `US$${x.strike}`).join(" & ");
  const plain = `${proxyInfo ? `${proxyInfo.label}: ` : `${optSym} options in plain English: `}Traders currently hold ${raw.total_call_oi.toLocaleString()} Call contracts betting the price goes UP (${callOiPct}%) vs ${raw.total_put_oi.toLocaleString()} Put contracts protecting against a drop (${putOiPct}%). Today, ${raw.total_call_vol.toLocaleString()} Calls vs ${raw.total_put_vol.toLocaleString()} Puts traded. Biggest UP target prices sit at ${topCallStr || "higher prices"}; main safety floors sit at ${topPutStr || "lower prices"}.${warning ? ` ${warning}` : ""}`;

  return setCached(ck, {
    symbol: normSym,
    requested_symbol: normSym,
    options_symbol: optSym,
    is_proxy: Boolean(proxyInfo),
    proxy_label: proxyInfo ? proxyInfo.label : null,
    warning,
    available: true,
    ...raw,
    call_oi_pct: callOiPct,
    put_oi_pct: putOiPct,
    call_vol_pct: callVolPct,
    put_vol_pct: putVolPct,
    put_call_oi_ratio: pcOiRatio,
    put_call_vol_ratio: pcVolRatio,
    oi_winner: oiWinner,
    vol_winner: volWinner,
    verdict,
    tone,
    plain_english: plain,
  });
}

async function handleFutures(bypass = false) {
  return withSWR("futures_board_v4", 35_000, bypass, async () => {
    const [fx, contracts] = await Promise.all([
      fetchFxRate(bypass),
      Promise.all(FUTURES_CONTRACTS.map(async (item) => {
        try {
          const [bars, tick] = await Promise.all([
            fetchYahooHistory(item.symbol, "1mo", bypass),
            fetchRealtimeTick(item.symbol, bypass),
          ]);
          const closes = bars.map((b) => b.close), dates = bars.map((b) => b.date);
          const futRsi: number | null = wilderRsi(closes); // same Wilder RSI as analyze
          const price = tick.livePrice;
          // Previous close/settle from the quote itself. bars[-2] is the
          // wrong base before today's bar exists (pre-open/weekend), which
          // turned the last completed session's move into a fake current
          // move (audit P0-12).
          const prevSettle = tick.prevClose && tick.prevClose > 0 ? tick.prevClose : null; // no bars[-2] substitute: wrong base pre-open/weekend
          const dec = priceDecimals(price);
          const change = prevSettle != null ? cleanNum(price - prevSettle, dec) : null;
          const change_pct = prevSettle ? cleanNum(((price - prevSettle) / prevSettle) * 100, 2) : null;
          const month = monthChangeFromBars(bars, price);
          let signal = change_pct == null ? "Unavailable" : change_pct > 0.25 ? "Rising (Positive)" : change_pct < -0.25 ? "Slipping (Dip)" : "Quiet / Flat";
          if (item.symbol === "^VIX") {
            signal = price >= 24 ? "High Market Fear (>24)" : change_pct != null && change_pct <= -2 ? "Calm Market (Good)" : change_pct != null && change_pct >= 5 ? "Nervousness Rising" : "Normal Calm Range";
          }
          return {
            ...item, native_currency: item.unit.startsWith("$") ? "USD" : "PTS", available: true,
            price, prev_settle: prevSettle, change, change_pct, ...month, signal,
            session: tick.session, is_current_session: tick.is_current_session,
            quote_date_et: tick.quote_date_et, change_basis: tick.change_basis,
            quote_time: tick.quoteTimeIso,
            // Highest/lowest daily CLOSE in the window (incl. current
            // price), not intraday high/low (P1-21).
            high_1m: Math.max(...closes, price), low_1m: Math.min(...closes, price),
            high_1m_close: Math.max(...closes, price), low_1m_close: Math.min(...closes, price),
            high_low_basis: "Highest/lowest daily close over the ~1mo window incl. current price — not intraday high/low",
            rsi: futRsi,
            sparkline: closes.slice(-20), dates: dates.slice(-20),
          };
        } catch (e: any) {
          console.warn(`[Futures] ${item.symbol} failed:`, e?.message || e);
          // Failed row = unavailable with nulls, never price/change 0 (P1-21).
          return { ...item, native_currency: item.unit.startsWith("$") ? "USD" : "PTS", available: false, price: null, prev_settle: null, change: null, change_pct: null, month_pct: null, month_base_date: null, month_span_days: null, month_pct_basis: "Unavailable — quote fetch failed", signal: "Unavailable", session: null, is_current_session: null, quote_date_et: null, change_basis: null, quote_time: null, high_1m: null, low_1m: null, high_1m_close: null, low_1m_close: null, high_low_basis: null, rsi: null, sparkline: [], dates: [] };
        }
      })),
    ]);

    const fMap: Record<string, any> = {};
    for (const c of contracts) fMap[c.symbol] = c;
    const es = fMap["ES=F"], nq = fMap["NQ=F"], ym = fMap["YM=F"];
    const vix = fMap["^VIX"]; // missing VIX stays null — no default 18 (P1-21)
    const eqInputs = [es?.change_pct, nq?.change_pct, ym?.change_pct].filter((v: any) => v != null && Number.isFinite(Number(v))).map(Number);
    const eqAvg: number | null = eqInputs.length ? Number((eqInputs.reduce((a: number, b: number) => a + b, 0) / eqInputs.length).toFixed(2)) : null;
    const toneObj = macroTone(eqAvg, vix?.price ?? null, `ES/NQ/YM futures avg ${eqAvg == null ? "unavailable" : eqAvg + "%"} (${eqInputs.length}/3 available)`);
    const tone = toneObj.tone, badge_cls = toneObj.badge_cls;
    const mh = getMarketHoursET();
    const quoteTimes = contracts.map((c: any) => c.quote_time).filter(Boolean).sort();
    const dataAsOf = quoteTimes.length ? quoteTimes[quoteTimes.length - 1] : null;
    return {
      updated_at: dataAsOf,
      data_as_of: dataAsOf,
      updated_et: mh.updated_et,
      market_hours: mh,
      data_freshness: {
        as_of: dataAsOf,
        updated_et: mh.updated_et,
        delay_notice: "Futures ~10-15 min delayed (Yahoo Finance CME/COMEX/CBOE)",
        source: "Yahoo Finance Futures & Volatility Feed",
      },
      fx,
      tone,
      badge_cls,
      tone_basis: toneObj.tone_basis,
      equity_avg_pct: eqAvg,
      vix_level: vix?.price > 0 ? Number(vix.price) : null,
      contracts,
    };
  });
}

function buildTradePlan(
  symbol: string,
  price: number,
  latest: Bar,
  prev: Bar,
  support_20d: number,
  resistance_20d: number,
  checklistScore: number | null,
  targetMeanPrice: number | null,
  newsSummary?: any,
  optionsSummary?: any,
  macroRegime?: any,
  tick?: any,
  nativeCurrency: string = "USD",
  realizedCagrPct: number | null = null
) {
  const dec = price < 2 ? 4 : 2;
  const pSym = nativeCurrency === "CAD" ? "CA$" : nativeCurrency === "PTS" ? "" : "$";
  const pxF = (v: number) => Number(v.toFixed(dec));
  // Missing indicators stay null/unavailable — never RSI 50, SMA = price,
  // VWAP = price, or ATR = 2.2% of price (audit P1-15).
  const rsi: number | null = latest.rsi ?? null;
  const sma20: number | null = latest.sma20 ?? null;
  const sma50: number | null = latest.sma50 ?? null;
  const vwap: number | null = latest.vwap ?? null; // 20-day rolling VWAP
  const atr: number | null = latest.atr ?? null;
  const bbUpper: number | null = latest.bb_upper ?? null;
  const macdHist: number | null = latest.macd_hist ?? null;
  const prevMacdHist: number | null = prev.macd_hist ?? null;
  const fmt = (v: number | null) => (v != null ? `${pSym}${v.toFixed(dec)}` : "unavailable");
  const isCrypto = symbol.endsWith("-USD") || /^(BTC|ETH|SOL|LINK|AVAX|DOGE|XRP|ADA|DOT)(-USD|=F)?$/.test(symbol);
  const topNews = newsSummary?.top_headline;
  const extPct = Number(tick?.extDiffPct || 0);
  const hasShock = Boolean(
    newsSummary?.has_leadership_event
    || (newsSummary?.has_downgrade && (newsSummary?.recent_bear_pct || 0) >= 20)
    || (newsSummary?.recent_bear_pct || 0) >= 45
  );
  const optTone = optionsSummary?.available ? optionsSummary.tone : null;
  const optIv = optionsSummary?.available ? optionsSummary.avg_atm_iv_pct : null;
  const optNote = optionsSummary?.available
    ? `${optionsSummary.vol_winner === "CALLS" ? "More UP Bets (Calls)" : "More Drop Protection (Puts)"} (${optionsSummary.call_vol_pct}% Calls / ${optionsSummary.put_vol_pct}% Puts${optIv ? `, ATM IV ${optIv}%` : ""}${optionsSummary.is_proxy ? `; ${optionsSummary.options_symbol} US proxy options in USD` : ""})`
    : optionsSummary?.message || "Options data unavailable from provider right now";
  const esChg: number | null = macroRegime?.esChg != null && Number.isFinite(Number(macroRegime.esChg)) ? Number(macroRegime.esChg) : null;
  const esTxt = esChg != null ? `S&P Futures ${esChg >= 0 ? "+" : ""}${esChg}%` : "S&P Futures unavailable";

  const indicators_explained = [
    {
      name: "1. Is Price On Sale? (RSI 14 Meter)",
      value: rsi != null ? `RSI ${rsi} (0–100 scale, Wilder)` : "RSI unavailable (needs 15+ daily bars)",
      verdict: rsi == null ? "NO DATA" : rsi <= 35 ? (isCrypto ? "RARE BARGAIN DIP" : "STRONG BUY DIP") : rsi >= 68 ? "HOLD / TOO HOT NOW" : rsi >= 50 ? "BUY STEADILY" : "WAIT FOR DIP",
      simple_explanation: rsi == null
        ? "Not enough price history for a Wilder RSI(14) — no RSI is shown rather than a default 50."
        : rsi <= 35
          ? `Score is ${rsi} (under 35 means the stock is on sale vs recent months — often a good entry spot).`
          : rsi >= 68
            ? `Score is ${rsi} (over 68 means price jumped quickly and may cool off — hold what you own, wait for a dip before adding more).`
            : `Score is ${rsi} (normal healthy zone — not overheated, fine for steady buying).`,
    },
    {
      name: "2. Price Trend Direction (20 & 50-Day Avg)",
      value: sma20 != null || sma50 != null ? `20-Day Avg ${fmt(sma20)} / 50-Day Avg ${fmt(sma50)}` : "Moving averages unavailable (insufficient bars)",
      verdict: sma20 == null || sma50 == null ? "NO DATA" : price > sma20 && sma20 > sma50 ? "HEALTHY UPTREND" : price > sma50 || price > sma20 ? "BUY STEADILY" : rsi != null && rsi <= 35 ? "BUY DIP" : "HOLD",
      simple_explanation: sma20 == null || sma50 == null
        ? "Not enough bars for full 20/50-day averages — partial-window averages are not labelled as 20D/50D."
        : price > sma20 && sma20 > sma50
          ? `Price (${pSym}${price.toFixed(dec)}) is above both its 1-month (${fmt(sma20)}) and ~2.5-month (${fmt(sma50)}) averages — buyers are in control.`
          : `Price is resting near recent averages (${fmt(sma20)} / ${fmt(sma50)}) — ${rsi != null && rsi <= 35 ? "selling has cooled into a discount zone." : "normal sideways breather."}`,
    },
    {
      name: "3. Big-Buyer Fair Price (20D Rolling VWAP)",
      value: vwap != null ? `${fmt(vwap)} (20-day rolling VWAP, not today's intraday VWAP)` : "20D rolling VWAP unavailable",
      verdict: vwap == null ? "NO DATA" : price >= vwap * 1.065 ? "HOLD SHARES" : price >= vwap ? "BUY STEADILY" : rsi != null && rsi <= 35 ? "BELOW BIG-BUYER AVG" : "HOLD",
      simple_explanation: vwap == null
        ? "Not enough bars/volume for a 20-day rolling VWAP — none is shown rather than substituting the current price."
        : price >= vwap
          ? `Staying above ${fmt(vwap)} (volume-weighted average price over the last 20 trading days) — recent buyers are still in profit on average.`
          : `Trading below the 20-day rolling VWAP (${fmt(vwap)}) — cheaper than the volume-weighted average of the last 20 trading days.`,
    },
    {
      name: "4. Buying Energy (MACD Momentum)",
      value: macdHist != null ? `Strength ${macdHist >= 0 ? "+" : ""}${macdHist.toFixed(Math.abs(macdHist) < 0.01 ? 4 : 2)}` : "MACD unavailable",
      verdict: macdHist == null ? "NO DATA" : macdHist > 0 && prevMacdHist != null && prevMacdHist <= 0 ? "TURNING UP" : macdHist > 0 ? "POSITIVE ENERGY" : "COOLING DOWN",
      simple_explanation: macdHist == null ? "MACD unavailable for this history." : macdHist > 0 ? "Upward buying energy is positive (+), meaning buyers are pushing price higher." : "Short-term buying momentum is cooling (-), often giving patient buyers better prices.",
    },
    {
      name: "5. Live News, Options & Market Mood",
      value: optionsSummary?.available ? `${optTone === "bullish" ? "MORE BETS UP" : optTone === "bearish" ? "MORE DROP PROTECTION" : "MIXED BETS"} • ${newsSummary?.overall_mood || "Active"}` : `${newsSummary?.overall_mood || "Active"} • Fear Meter ${macroRegime?.vix ?? "unavailable"}`,
      verdict: hasShock ? "BIG NEWS WATCH" : optTone === "bullish" ? "TRADERS BETTING UP" : optTone === "bearish" ? "TRADERS BUYING SAFETY" : "BALANCED",
      simple_explanation: `Latest news (${topNews?.age || "today"}): "${topNews?.title || "Quiet normal news"}" • Options: ${optNote}. ${esTxt}.`,
    },
  ];

  const vwapDiffPct = vwap ? ((price - vwap) / vwap) * 100 : null;
  const nearCeiling = price >= resistance_20d * 0.985 || (bbUpper != null && price >= bbUpper * 0.995);
  // No fixed confidence (74/80/84/88/91): confidence is the checklist
  // score itself when it exists, otherwise null. The basis is stated.
  const confidence: number | null = checklistScore != null ? Math.round(checklistScore) : null;
  const confidence_basis = checklistScore != null
    ? "Checklist score (passed/applicable pillars); no separate fixed confidence is invented."
    : "Unavailable — checklist has insufficient data, so no confidence number is shown.";
  let action = "INSUFFICIENT DATA", headline = "", plain_summary = "", if_new_buyer = "", if_holder = "";
  const liveCtx = `Options show ${optNote}; ${esTxt} (Fear gauge VIX ${macroRegime?.vix ?? "unavailable"}).`;

  if (hasShock) {
    action = newsSummary?.has_leadership_event || newsSummary?.has_downgrade ? "WATCH NEWS / SCALE SLOWLY" : "HOLD / MONITOR NEWS";
    headline = `Breaking News Alert: ${topNews?.title || "Big news is moving the price right now"}`;
    plain_summary = `${symbol} is moving fast on fresh news (${topNews?.publisher || "Live News"} • ${topNews?.age || "today"}${newsSummary?.latest_street_pt && nativeCurrency === "USD" ? `, Wall St. headline target US$${newsSummary.latest_street_pt}` : ""}). ${extPct ? `${tick?.session || "After-hours"} price is ${extPct > 0 ? "+" : ""}${extPct}%. ` : ""}${liveCtx}`;
    if_new_buyer = `GO SLOW — Wait for the price to calm down above its ${pSym}${support_20d.toFixed(dec)} floor, or only buy a small 25%–33% starter piece at a time.`;
    if_holder = `STAY CALM & CHECK THE NEWS — Do not panic-sell if the company is still strong. Watch the safety floor at ${pSym}${support_20d.toFixed(dec)}${vwap != null ? ` and 20D rolling VWAP ${fmt(vwap)}` : ""}.`;
  } else if ((rsi != null && rsi >= 69) || (nearCeiling && rsi != null && rsi >= 62) || (vwapDiffPct != null && vwapDiffPct >= 8.0)) {
    action = "HOLD / WAIT FOR DIP";
    headline = "Price Stretched Too High Right Now — Keep What You Own & Wait for a Sale";
    plain_summary = `${symbol} jumped to ${pSym}${price.toFixed(dec)}, very close to its 20-day ceiling (${pSym}${resistance_20d.toFixed(dec)})${rsi != null ? `, with a hot speed score (RSI ${rsi})` : ""}. ${liveCtx}`;
    if_new_buyer = `WAIT FOR A BETTER PRICE — Instead of chasing today's jump, wait for a dip${vwap != null && sma20 != null ? ` closer to ${fmt(vwap)}–${fmt(sma20)}` : ""}.`;
    if_holder = `KEEP YOUR SHARES — Good company, just a bit pricey right now. Let it grow without adding extra at the top.`;
  } else if (checklistScore != null && ((rsi != null && rsi <= 36 && checklistScore >= 60) || (sma20 != null && sma50 != null && vwap != null && macdHist != null && price > sma20 && sma20 > sma50 && price >= vwap && macdHist > 0 && rsi != null && rsi >= 44 && rsi <= 65 && optTone !== "bearish"))) {
    action = "STRONG BUY";
    headline = rsi != null && rsi <= 36
      ? `On Sale Now (Speed Score RSI ${rsi}) — Great Time for Long-Term Buyers`
      : `Healthy Uptrend + Good Live Signals (${topNews?.age || "live"} news) — Good Time to Buy & Hold`;
    plain_summary = `${rsi != null && rsi <= 36 ? `Price cooled down to an oversold bargain (RSI ${rsi}) near its ${pSym}${support_20d.toFixed(dec)} safety floor` : `Price is climbing steadily above its 20-day (${fmt(sma20)}) and 50-day (${fmt(sma50)}) averages`}. ${extPct ? `After-hours move ${extPct > 0 ? "+" : ""}${extPct}%. ` : ""}${liveCtx}`;
    if_new_buyer = `BUY FOR THE LONG TERM — Good entry zone between ${pSym}${support_20d.toFixed(dec)} and ${pSym}${price.toFixed(dec)} if you plan to hold 3–5+ years.`;
    if_holder = `KEEP & ADD ON RED DAYS — Both the chart trend and live trader bets look healthy.`;
  } else if (checklistScore == null) {
    // Never default to ACCUMULATE when the checklist could not be scored.
    action = "INSUFFICIENT DATA";
    headline = "Not Enough Verified Data to Score — No Buy/Accumulate Call";
    plain_summary = `${symbol} could not be checklist-scored (insufficient verified fundamentals), so no accumulate/buy action or confidence is shown. Price ${pSym}${price.toFixed(dec)} sits between its ${pSym}${support_20d.toFixed(dec)} 20-day floor and ${pSym}${resistance_20d.toFixed(dec)} ceiling${rsi != null ? ` (RSI ${rsi})` : " (RSI unavailable)"}. ${liveCtx}`;
    if_new_buyer = `WAIT FOR DATA — Do not treat this as an accumulate signal; check the checklist inputs that are missing first.`;
    if_holder = `HOLD & MONITOR — Watch breaking news and upcoming quarterly profit reports; no scored signal is available.`;
  } else {
    action = optTone === "bearish" || (macroRegime?.riskAdj || 0) < 0 ? "ACCUMULATE (PHASED DCA)" : "ACCUMULATE";
    headline = `Solid Long-Term Pick — ${optTone === "bearish" ? "Some Traders Are Buying Safety Puts, So Buy Slowly in Small Pieces" : "Good to Buy a Little Each Month"}`;
    plain_summary = `${symbol} is trading calmly between its ${pSym}${support_20d.toFixed(dec)} floor and ${pSym}${resistance_20d.toFixed(dec)} ceiling${rsi != null ? ` (RSI ${rsi})` : " (RSI unavailable)"}. ${liveCtx}`;
    if_new_buyer = `SPLIT YOUR BUY IN TWO — Put half in around ${pSym}${price.toFixed(dec)} and save the other half in case it dips toward ${pSym}${support_20d.toFixed(dec)}.`;
    if_holder = `HOLD & LET IT GROW — Watch breaking news and upcoming quarterly profit reports.`;
  }

  const buyHigh = pxF(price);
  let buyLow: number | null = atr != null ? pxF(Math.max(support_20d, price - 0.85 * atr)) : pxF(support_20d);
  if (buyLow != null && buyLow > buyHigh) buyLow = null; // support above price: no honest buy zone
  // Stop = lower of 20D support and 8% below price; label says which one
  // it actually is, and stop_loss_pct is computed from that same price.
  const stopLoss = pxF(Math.min(support_20d, price * 0.92));
  const stop_loss_label = support_20d <= price * 0.92
    ? "20-day support floor"
    : "8% below current price (20-day support is closer than 8%, so the -8% rule sets this stop — it is not the support floor)";
  // A target at/below price is not a take-profit: suppress it as TP and
  // disclose it as an analyst target below price instead.
  const analystTarget = targetMeanPrice != null && targetMeanPrice > 0 ? pxF(targetMeanPrice) : null;
  const tp1 = analystTarget != null && analystTarget > price ? analystTarget : null;
  const take_profit_note = analystTarget == null
    ? "No analyst target available — no take-profit shown."
    : tp1 == null
      ? `Analyst target ${fmt(analystTarget)} is at/below the current price ${fmt(pxF(price))} (${Number((((analystTarget - price) / price) * 100).toFixed(1))}%) — not shown as a take-profit.`
      : `Analyst consensus target ${fmt(tp1)} (+${Number((((tp1 - price) / price) * 100).toFixed(1))}% vs price).`;
  const riskReward = tp1 != null && stopLoss < price
    ? Number(((tp1 - price) / (price - stopLoss)).toFixed(2))
    : null;

  return {
    action, confidence, confidence_basis, headline, plain_summary, if_new_buyer, if_holder,
    buy_zone: buyLow != null ? `${pSym}${buyLow.toFixed(dec)} – ${pSym}${buyHigh.toFixed(dec)}` : "Unavailable (20-day support is above current price)",
    buy_low: buyLow, buy_high: buyHigh,
    sma20: sma20 != null ? pxF(sma20) : null, sma50: sma50 != null ? pxF(sma50) : null,
    vwap: vwap != null ? pxF(vwap) : null, vwap_label: "20-day rolling VWAP (not intraday/today VWAP)",
    rsi, atr: atr != null ? pxF(atr) : null,
    analyst_target: analystTarget,
    take_profit_1: tp1, take_profit_1_pct: tp1 != null && price > 0 ? Number((((tp1 - price) / price) * 100).toFixed(1)) : null,
    take_profit_note,
    take_profit_2: null, take_profit_2_pct: null,
    target_5y: null,
    stop_loss: stopLoss, stop_loss_pct: Number((((stopLoss - price) / price) * 100).toFixed(1)), stop_loss_label,
    // Real risk/reward from TP and stop, or null — never CAGR text.
    risk_reward_ratio: riskReward,
    risk_reward_label: riskReward != null ? `${riskReward}x (target upside / stop distance)` : "Unavailable (needs an analyst target above price and a stop below price)",
    realized_cagr_pct: realizedCagrPct,
    indicators_explained,
  };
}

async function handleMacro(bypass = false) {
  return withSWR("macro_overview_stocks_crypto_v6", 45_000, bypass, async () => {
    const lp: Record<string, number> = {};
    const [fx, assets] = await Promise.all([
      fetchFxRate(bypass),
      Promise.all(MACRO_ASSETS.map(async (item) => {
        try {
          const [bars, tick] = await Promise.all([
            fetchYahooHistory(item.symbol, "1mo", bypass),
            fetchRealtimeTick(item.symbol, bypass),
          ]);
          const closes = bars.map((b) => b.close), dates = bars.map((b) => b.date);
          const futRsi: number | null = wilderRsi(closes); // same Wilder RSI as analyze
          const price = tick.livePrice;
          // Quote previous close is the base; bars[-2] mislabels the last
          // completed session's change as a current (e.g. pre-market) move
          // when today's bar does not exist yet (audit P0-12, ^GSPC case).
          const prev = tick.prevClose && tick.prevClose > 0 ? tick.prevClose : null; // no bars[-2] substitute: wrong base pre-open/weekend
          const dec = item.symbol === "CAD=X" ? 4 : priceDecimals(price);
          const change = prev != null ? cleanNum(price - prev, dec) : null;
          const change_pct = prev ? cleanNum(((price - prev) / prev) * 100, 2) : null;
          lp[item.symbol] = price;
          return {
            ...item, native_currency: item.unit.startsWith("$") ? "USD" : (item.symbol === "CAD=X" ? "CAD" : "PTS"), available: true,
            price, change, change_pct, session: tick.session,
            is_current_session: tick.is_current_session, quote_date_et: tick.quote_date_et,
            change_basis: tick.change_basis, quote_time: tick.quoteTimeIso,
            ...monthChangeFromBars(bars, price),
            high_1m: Math.max(...closes, price), low_1m: Math.min(...closes, price),
            high_1m_close: Math.max(...closes, price), low_1m_close: Math.min(...closes, price),
            high_low_basis: "Highest/lowest daily close over the ~1mo window incl. current price — not intraday high/low",
            rsi: futRsi,
            sparkline: closes.slice(-20), dates: dates.slice(-20),
          };
        } catch (e: any) {
          console.warn(`[Macro] ${item.symbol} failed:`, e?.message || e);
          return { ...item, native_currency: item.unit.startsWith("$") ? "USD" : (item.symbol === "CAD=X" ? "CAD" : "PTS"), available: false, price: null, change: null, change_pct: null, session: null, is_current_session: null, quote_date_et: null, change_basis: null, quote_time: null, month_pct: null, month_base_date: null, month_span_days: null, month_pct_basis: "Unavailable — quote fetch failed", high_1m: null, low_1m: null, high_1m_close: null, low_1m_close: null, high_low_basis: null, rsi: null, sparkline: [], dates: [] };
        }
      })),
    ]);
    const gold = lp["GC=F"], wti = lp["CL=F"], brent = lp["BZ=F"], silver = lp["SI=F"], sp = lp["^GSPC"];
    const btc = lp["BTC-USD"], eth = lp["ETH-USD"], cad = lp["CAD=X"] || fx.usd_cad;
    const ratios = [];
    if (cad) ratios.push({ id: "usd_cad", name: "USD / CAD Exchange Rate", value: Number(cad.toFixed(4)), unit: "CAD", benchmark: "1.34–1.44", signal: cad >= 1.40 ? "US Dollar Expensive vs CAD" : "Normal Range", description: "How many Canadian Dollars $1 US Dollar costs — higher means US stocks cost more in CAD." });
    if (btc && gold) ratios.push({ id: "btc_gold", name: "Bitcoin vs. Gold", value: Number((btc / gold).toFixed(2)), unit: "oz Gold", benchmark: "18x–35x", signal: btc / gold > 28 ? "Bitcoin Leading Gold" : "Gold Holding Strong", description: "How many ounces of gold 1 Bitcoin can buy — shows investor appetite for risk vs safety." });
    if (eth && btc) ratios.push({ id: "eth_btc", name: "Ethereum vs. Bitcoin", value: Number((eth / btc).toFixed(4)), unit: "BTC", benchmark: "0.03–0.06", signal: eth / btc < 0.035 ? "ETH Cheap vs BTC" : "ETH Gaining Strength", description: "Whether smaller crypto (ETH) is beating or trailing Bitcoin." });
    if (gold && wti) ratios.push({ id: "gold_oil", name: "Gold vs. Oil Price", value: Number((gold / wti).toFixed(2)), unit: "bbl", benchmark: "Avg ~25x–45x", signal: gold / wti > 40 ? "Gold Leading Oil" : "Balanced Energy", description: "Barrels of oil per ounce of gold — high numbers often mean investors want safety over booming growth." });
    if (gold && silver) ratios.push({ id: "gold_silver", name: "Gold vs. Silver", value: Number((gold / silver).toFixed(2)), unit: "oz", benchmark: "Avg ~65x–85x", signal: gold / silver > 80 ? "Silver Cheap vs Gold" : "Normal Range", description: "Ounces of silver to buy 1 oz gold — above 80 means silver is historically cheap." });
    if (brent && wti) ratios.push({ id: "brent_wti", name: "Global vs. US Oil Gap", value: Number((brent - wti).toFixed(2)), unit: "$/bbl", benchmark: "$3–$6", signal: brent - wti > 6 ? "Big Global Gap" : "Normal Shipping Gap", description: "Extra price global oil costs over US oil — widens during overseas supply scares." });
    if (sp && gold) ratios.push({ id: "sp500_gold", name: "Stocks vs. Gold", value: Number((sp / gold).toFixed(2)), unit: "x", benchmark: "1.8x–2.5x", signal: sp / gold > 2.2 ? "Stocks Ahead" : "Gold Keeping Pace", description: "S&P 500 stock market measured in gold ounces instead of paper dollars." });
    const mh = getMarketHoursET();
    const mQuoteTimes = assets.map((a: any) => a.quote_time).filter(Boolean).sort();
    const mDataAsOf = mQuoteTimes.length ? mQuoteTimes[mQuoteTimes.length - 1] : null;
    // Ratio "benchmarks"/signals are static hardcoded heuristic ranges,
    // disclosed as such — not live historical percentiles (P1-21).
    for (const r of ratios as any[]) r.signal_basis = "Static hardcoded heuristic range in the app (undated; not a live historical percentile or backtested signal)";
    return { fetched_at: new Date().toISOString(), updated_at: mDataAsOf, data_as_of: mDataAsOf, updated_et: mh.updated_et, source: "Yahoo Finance, Federal Reserve, Bank of Canada, U.S. BLS", delay_notice: "Market quotes ~10-15 min delayed; upcoming calendar dates reflect official published Fed/BoC/BLS schedules", market_hours: mh, fx, assets, ratios, ratios_note: "Ratio values are live; benchmark ranges/signals are static hardcoded heuristics (undated), not historical percentiles.", upcoming_events: getUpcomingMacroEvents() };
  });
}

async function handleAnalyze(symbol: string, period: string, bypass = false, withOptions = true, withInsider = false) {
  symbol = normSymInput(symbol);
  const isCryptoSym = symbol.endsWith("-USD");
  const ttl = isCryptoSym ? 15_000 : 40_000;
  const ck = `analyze_v12:${symbol}:${period}:${withOptions ? "o" : "s"}:${withInsider ? "i" : "n"}`;
  return withSWR(ck, ttl, bypass, async () => {
    const pMap: Record<string, number> = { "1d": 2, "5d": 5, "1mo": 22, "3mo": 66, "6mo": 126, ytd: 180, "1y": 252, "2y": 504, "5y": 1260, max: 3000 };
    const histRange = period === "max" ? "10y" : (period === "5y" || period === "2y" ? "5y" : "2y");
    const logP = (op: string) => (e: any) => { console.warn(`[Analyze:${symbol}] ${op} failed:`, e?.message || e); return null; };
    const [raw, spyRaw, tick, newsSummary, macroRegime, optionsSummary, earningsInfo, yq, yfts, nqTgt, secIns, nqIns, drawdown5y] = await Promise.all([
      fetchYahooHistory(symbol, histRange, bypass),
      symbol === "SPY" ? Promise.resolve(null) : fetchYahooHistory("SPY", histRange, false).catch(logP("spy_history")),
      fetchRealtimeTick(symbol, bypass).catch(logP("tick")),
      handleNews(symbol, bypass).catch(logP("news")),
      fetchMacroRegime(bypass),
      withOptions ? handleOptions(symbol, bypass).catch(logP("options")) : Promise.resolve(getCached(`opts_v2:${symbol}`, 180_000, false)),
      fetchEarningsInfo(symbol, bypass).catch(logP("earnings")),
      fetchYahooQuoteSummary(symbol, bypass).catch(logP("quote_summary")),
      withInsider ? fetchYahooFinancialsTimeseries(symbol, bypass).catch(logP("timeseries")) : Promise.resolve(null),
      fetchNasdaqTargetConsensus(symbol, bypass).catch(logP("nasdaq_target")),
      withInsider ? fetchSecInsidersForSymbol(symbol, 100, bypass).catch(logP("sec_insiders")) : Promise.resolve(null),
      withInsider ? fetchNasdaqInsiderSummary(symbol, bypass).catch(logP("nasdaq_insiders")) : Promise.resolve(null),
      fetchFiveYearDrawdown(symbol, bypass).catch((e: any) => { console.warn(`[Analyze:${symbol}] drawdown5y failed:`, e?.message || e); return { available: false }; }),
    ]);
    const exDivInfo = await fetchExDividendCountdown(symbol, yq?.short_and_div?.ex_dividend_date, bypass).catch(logP("ex_div"));
  const needNqFin = !yq || yq.market_cap == null || yq.trailing_pe == null || yq.revenue_growth_pct == null || yq.profit_margin_pct == null;
  const isEqOrEtf = !symbol.endsWith("-USD") && !symbol.endsWith("=F") && !symbol.startsWith("^") && symbol !== "CAD=X";
  const needYfts = isEqOrEtf && !yfts && (!yq || yq.trailing_pe == null || yq.revenue_growth_pct == null || yq.profit_margin_pct == null);
  const needFv = isEqOrEtf && (!yq || yq.target_mean_price == null || yq.quote_summary?.trailing_eps == null);
  const [nqFin, yftsFallback, fvSnap] = await Promise.all([
    needNqFin ? fetchNasdaqFundamentals(symbol, bypass).catch(logP("nasdaq_fundamentals")) : Promise.resolve(null),
    needYfts ? fetchYahooFinancialsTimeseries(symbol, bypass).catch(logP("timeseries_fallback")) : Promise.resolve(null),
    needFv ? fetchFinvizSnapshot(symbol, bypass).catch(logP("finviz_snapshot")) : Promise.resolve(null),
  ]);
  const yftsEff = yfts || yftsFallback;

  const curEtYear = etDateYmd().slice(0, 4);
  const all = computeTechnicals(raw);
  const records = period === "ytd"
    ? (() => { const ytdBars = all.filter((b) => b.date >= `${curEtYear}-01-01`); return ytdBars.length >= 2 ? ytdBars : all.slice(-2); })()
    : all.slice(-(pMap[period] || 126));
  const latest = records[records.length - 1], prev = records.length > 1 ? records[records.length - 2] : latest, first = records[0];
  const price = tick?.livePrice ?? latest.close;
  const dec = price < 2 || symbol === "CAD=X" ? 4 : 2;
  const basePrev = tick?.prevClose && tick.prevClose > 0 ? tick.prevClose : prev?.close ?? null;
  const change = basePrev != null ? Number((price - basePrev).toFixed(dec)) : null;
  const change_pct = basePrev && basePrev > 0 ? Number((((price - basePrev) / basePrev) * 100).toFixed(2)) : null;
  const period_return_pct = first?.close && first.close > 0 ? Number((((price - first.close) / first.close) * 100).toFixed(2)) : null;
  const s1y = all.slice(-252);
  const high_52w = tick?.fiftyTwoWeekHigh || Math.max(...s1y.map((b) => b.high));
  const low_52w = tick?.fiftyTwoWeekLow || Math.min(...s1y.map((b) => b.low));
  const swH = Math.max(...records.map((b) => b.high)), swL = Math.min(...records.map((b) => b.low)), fSpan = Math.max(0.01, swH - swL);
  const fibonacci_levels = [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1].map((r) => ({
    ratio: `${(r * 100).toFixed(1)}%`, label: `${(r * 100).toFixed(1)}%`, price: Number((swH - r * fSpan).toFixed(dec)),
  }));
  const rets: number[] = []; let peak = records[0].close, maxDd = 0;
  for (let i = 1; i < records.length; i++) {
    rets.push((records[i].close - records[i - 1].close) / records[i - 1].close);
    if (records[i].close > peak) peak = records[i].close;
    const dd = ((records[i].close - peak) / peak) * 100;
    if (dd < maxDd) maxDd = dd;
  }
  const mR = rets.reduce((a, b) => a + b, 0) / (rets.length || 1);
  const stdR = Math.sqrt(rets.reduce((a, b) => a + (b - mR) ** 2, 0) / (rets.length || 1));
  const ann_volatility_pct = Number((stdR * Math.sqrt(252) * 100).toFixed(2));
  const max_drawdown_pct = Number(maxDd.toFixed(2));
  const rec20 = records.slice(-20);
  const support_20d = Math.min(...rec20.map((b) => b.low)), resistance_20d = Math.max(...rec20.map((b) => b.high));
  const dbF = TICKER_PROFILE_DB[symbol] || {};
  const displayName = DISPLAY_NAMES[symbol] || tick?.longName || symbol;

  const isCrypto = symbol.endsWith("-USD") || /^(BTC|ETH|SOL|LINK|AVAX|DOGE|XRP|ADA|DOT)(-USD|=F)?$/.test(symbol);
  const isPointFuture = (symbol.endsWith("=F") && !["GC=F", "SI=F", "HG=F", "CL=F", "NG=F", "BZ=F", "BTC=F"].includes(symbol)) || symbol.startsWith("^");
  const isFuture = symbol.endsWith("=F") || symbol.startsWith("^");
  const nativeCurrency = isPointFuture ? "PTS" : (tick?.currency === "CAD" || symbol.endsWith(".TO") || symbol.endsWith(".V") || symbol.endsWith(".NE") || symbol === "CAD=X" ? "CAD" : "USD");

  // Realized compound growth over actual calendar span (works fairly for 252d stocks and 365d crypto).
  const spanDays = all.length > 1
    ? Math.max(1, (Date.parse(all[all.length - 1].date + "T12:00:00Z") - Date.parse(all[0].date + "T12:00:00Z")) / 86_400_000)
    : 0;
  const yrsSpan = spanDays > 0 ? Math.max(0.5, spanDays / 365.25) : Math.max(0.5, all.length / 252);
  const realizedCagr = all[0]?.close > 0 && price > 0
    ? Number(((Math.pow(price / all[0].close, 1 / yrsSpan) - 1) * 100).toFixed(1))
    : null;
  // Single analyst pipeline (audit P0-6): fundamentals, analyst_plus and
  // fair value below all read from this one resolver result, in one
  // currency verified against the listing. No duplicate Nasdaq-first vs
  // Yahoo-first pipelines, no USD target assumed to be CAD for .TO.
  const analystBase = resolveAnalystConsensus({
    symbol, nativeCurrency, yq, nqTgt, nqFin,
    newsPt: newsSummary?.latest_street_pt ?? null, price,
  });
  const liveUsdCad = macroRegime?.fx?.usd_cad != null && Number.isFinite(Number(macroRegime.fx.usd_cad)) && Number(macroRegime.fx.usd_cad) > 0 ? Number(macroRegime.fx.usd_cad) : null;
  const fvTargetConverted = fvSnap?.target_mean != null
    ? (nativeCurrency === "CAD" ? (liveUsdCad != null ? Number((fvSnap.target_mean * liveUsdCad).toFixed(dec)) : null) : Number(fvSnap.target_mean.toFixed(dec)))
    : null;
  const analyst = {
    ...analystBase,
    target_mean: analystBase.target_mean ?? fvTargetConverted,
    currency: analystBase.target_mean != null ? analystBase.currency : (fvTargetConverted != null ? nativeCurrency : analystBase.currency),
    source: analystBase.target_mean != null
      ? analystBase.source
      : (fvTargetConverted != null ? (nativeCurrency === "CAD" ? `${fvSnap.source} (FX-converted)` : fvSnap.source) : analystBase.source),
    recommendation_key: analystBase.recommendation_key ?? fvSnap?.recommendation_key ?? null,
    recommendation_mean: analystBase.recommendation_mean ?? fvSnap?.recommendation_mean ?? null,
    consensus_label: analystBase.consensus_label ?? fvSnap?.recommendation_key ?? null,
  };
  const targetSource = analyst.source;
  const effTarget: number | null = analyst.target_mean != null ? Number(analyst.target_mean.toFixed(dec)) : null;

  const divInfo = !isCrypto && !isFuture ? getCached(`div:${symbol}`, 180_000, false) : null;
  const liveDivYield = !isCrypto && !isFuture
    ? (divInfo?.annual_div > 0 && price > 0 ? Number(((divInfo.annual_div / price) * 100).toFixed(2)) : (yq?.dividend_yield_pct ?? nqFin?.dividend_yield_pct ?? null))
    : null; // crypto/futures: no dividend yield (staking yield is not a dividend)

  let effBeta: number | null = yq?.beta != null && Number.isFinite(Number(yq.beta)) ? Number(yq.beta) : (fvSnap?.beta != null && Number.isFinite(Number(fvSnap.beta)) ? Number(fvSnap.beta) : null);
  let betaSource: string | null = yq?.beta != null ? "Yahoo Finance" : (fvSnap?.beta != null ? fvSnap.source : null);
  if (effBeta == null && symbol !== "CAD=X" && all.length >= 65) {
    const spyRef = symbol === "SPY" ? all : (Array.isArray(spyRaw) && spyRaw.length >= 65 ? spyRaw : await fetchYahooHistory("SPY", "2y", false).catch(() => []));
    const rb = computeRealizedBetaVsSpy(all.slice(-504), (spyRef || []).slice(-504));
    if (rb != null) {
      effBeta = rb;
      betaSource = "2Y Realized vs SPY";
    }
  }

  const tsFin = yftsEff ? deriveFundamentalsFromTimeseries(yftsEff, price, nativeCurrency, liveUsdCad) : null;
  const fvEpsConverted = fvSnap?.trailing_eps != null
    ? (nativeCurrency === "CAD" ? (liveUsdCad != null ? Number((fvSnap.trailing_eps * liveUsdCad).toFixed(2)) : null) : Number(fvSnap.trailing_eps.toFixed(2)))
    : null;

  const trailingPeSource = yq?.trailing_pe != null ? "Yahoo Finance QuoteSummary" : nqFin?.trailing_pe != null ? "Nasdaq SEC Financials" : tsFin?.trailing_pe != null ? "Yahoo Finance Financials" : fvSnap?.trailing_pe != null ? fvSnap.source : null;
  const trailingPeDate = yq?.trailing_pe != null ? (yq.as_of?.slice(0, 10) || etDateYmd()) : nqFin?.trailing_pe != null ? etDateYmd() : tsFin?.trailing_pe != null ? etDateYmd() : fvSnap?.trailing_pe != null ? (fvSnap.fetched_at?.slice(0, 10) || etDateYmd()) : null;
  const forwardPeSource = yq?.forward_pe != null ? "Yahoo Finance QuoteSummary" : fvSnap?.forward_pe != null ? fvSnap.source : null;
  const forwardPeDate = yq?.forward_pe != null ? (yq.as_of?.slice(0, 10) || etDateYmd()) : fvSnap?.forward_pe != null ? (fvSnap.fetched_at?.slice(0, 10) || etDateYmd()) : null;

  const fundamentals = {
    name: displayName, symbol,
    quote_type: isCrypto ? "CRYPTO" : isFuture ? "FUTURES" : symbol === "CAD=X" ? "FX" : "EQUITY",
    sector: yq?.sector || nqFin?.sector || dbF.sector || (isCrypto ? "Cryptocurrency" : isFuture ? "Global Futures / Index" : nativeCurrency === "CAD" ? "Canadian Stocks (TSX)" : "US Stocks"),
    industry: yq?.industry || nqFin?.industry || dbF.industry || (nativeCurrency === "CAD" ? "TSX Blue-Chip" : "Global Markets"),
    trailing_pe: yq?.trailing_pe ?? nqFin?.trailing_pe ?? tsFin?.trailing_pe ?? fvSnap?.trailing_pe ?? null,
    trailing_pe_source: trailingPeSource,
    trailing_pe_date: trailingPeDate,
    forward_pe: yq?.forward_pe ?? fvSnap?.forward_pe ?? null,
    forward_pe_source: forwardPeSource,
    forward_pe_date: forwardPeDate,
    trailing_eps: yq?.quote_summary?.trailing_eps ?? fvEpsConverted ?? null,
    beta: effBeta,
    beta_source: betaSource,
    market_cap: yq?.market_cap ?? nqFin?.market_cap ?? tsFin?.market_cap ?? null,
    dividend_yield_pct: liveDivYield,
    dividend_annual: divInfo?.annual_div ?? null,
    dividend_currency: divInfo?.annual_div != null ? nativeCurrency : null,
    dividend_source: divInfo?.annual_div != null ? "Yahoo dividend events for this listing (annualized last payment x frequency, listing currency)" : null,
    dividend_freq: divInfo?.freq_label ?? null,
    dividend_last_date: divInfo?.last_ex_date ?? null,
    dividend_last_amt: divInfo?.last_amt ?? null,
    dividend_growth_1y_pct: divInfo?.growth_1y_pct ?? null,
    dividend_streak: null, // no dated live source; never an undated seed
    cagr_5y: realizedCagr, // legacy field name; value is realized chart-span CAGR below
    realized_cagr_pct: realizedCagr,
    realized_cagr_years: Number(yrsSpan.toFixed(1)),
    realized_cagr_label: realizedCagr != null ? `${realizedCagr}%/yr realized over ~${yrsSpan.toFixed(1)}y chart history` : "Growth data unavailable",
    moat_rating: dbF.moat_rating ?? ((yq?.industry || nqFin?.industry) ? `${yq?.sector || nqFin?.sector || "Sector"} • ${yq?.industry || nqFin?.industry}` : (isCrypto ? "Digital Network" : isFuture ? "Futures Contract" : "Public Equity")),
    when_to_sell_rule: dbF.when_to_sell_rule ?? "Hold 3–5+ years and buy slowly on dips when RSI drops under 35.",
    profit_margin_pct: yq?.profit_margin_pct ?? nqFin?.profit_margin_pct ?? tsFin?.profit_margin_pct ?? fvSnap?.profit_margin_pct ?? null,
    revenue_growth_pct: yq?.revenue_growth_pct ?? nqFin?.revenue_growth_pct ?? tsFin?.revenue_growth_pct ?? null,
    roe_pct: yq?.roe_pct ?? nqFin?.roe_pct ?? tsFin?.roe_pct ?? fvSnap?.roe_pct ?? null,
    debt_to_equity: yq?.debt_to_equity ?? nqFin?.debt_to_equity ?? tsFin?.debt_to_equity ?? fvSnap?.debt_to_equity ?? null,
    target_mean_price: effTarget,
    target_median_price: analyst.target_median,
    target_low_price: analyst.target_low,
    target_high_price: analyst.target_high,
    target_currency: analyst.currency,
    analyst_count: analyst.analyst_count,
    analyst_consensus: analyst.consensus_label,
    target_source: targetSource,
    fundamentals_source: yq ? `Yahoo Finance QuoteSummary (key stats as of ${yq.as_of || "unknown"}, cached up to 6h — not live)` : nqFin ? "Nasdaq SEC Financials & Summary" : (tsFin && fvSnap) ? "Yahoo Finance Fundamentals Timeseries & Finviz Snapshot" : tsFin ? "Yahoo Finance Fundamentals Timeseries" : fvSnap ? fvSnap.source : "Chart Technicals & Dividend Events",
    quote_summary_as_of: yq?.as_of || fvSnap?.fetched_at || null,
    recommendation: yq?.recommendation_key ?? analyst.recommendation_key ?? null,
  };

  // Compute DCF & quant analytics before checklist so valuation (DCF margin of safety) genuinely affects the score.
  const paid_analytics = computePaidSoftwareAnalytics(symbol, price, yq, yftsEff, nqFin, fundamentals, nativeCurrency);
  const dcfMarginPct: number | null = paid_analytics?.dcf?.available && Number.isFinite(Number(paid_analytics.dcf.margin_of_safety_pct))
    ? Number(paid_analytics.dcf.margin_of_safety_pct)
    : null;
  const dcfVerdict: string | null = paid_analytics?.dcf?.available ? (paid_analytics.dcf.verdict || null) : null;

  // Checklist score: granular 0-100 weighted scoring (no free points; missing earns 0;
  // below 70% coverage score is null). Valuation includes both P/E and DCF margin of safety
  // so overvalued stocks cannot saturate at 100/100.
  const checks: any[] = [];
  let passed = 0, available = 0, applicable = 0;
  let earnedPts = 0, maxPts = 0;
  const scoreStrengths: string[] = [];
  const scoreDrags: string[] = [];
  const rsiVal = latest.rsi ?? null;
  const cSym = nativeCurrency === "CAD" ? "CA$" : nativeCurrency === "PTS" ? "" : "US$";
  const newsShock = Boolean(newsSummary?.has_leadership_event || (newsSummary?.has_downgrade && ((newsSummary?.recent_bear_pct ?? newsSummary?.bearish_pct ?? 0) >= 20)));
  const newsBull48 = newsSummary?.bullish_pct ?? newsSummary?.recent_bull_pct ?? null;
  const newsBear48 = newsSummary?.bearish_pct ?? newsSummary?.recent_bear_pct ?? null;
  const newsAvail = newsBull48 != null && newsBear48 != null;
  const pillar = (name: string, ok: boolean | null, passStatus: string, failStatus: string, detail: string) => {
    applicable++;
    if (ok == null) { checks.push({ pillar: name, status: "NO DATA", detail: `${detail} (unavailable — earns 0 points)` }); return; }
    available++;
    if (ok) passed++;
    checks.push({ pillar: name, status: ok ? passStatus : failStatus, detail });
  };
  let score: number | null = null;
  let scoreExplanation: string | null = null;
  if (isCrypto || isFuture || symbol === "CAD=X") {
    checks.push({ pillar: "What Makes It Strong", status: "INFO", detail: fundamentals.moat_rating });
    pillar("1. 50-Day Avg Trend", latest.sma50 != null ? price >= latest.sma50 * 0.96 : null, "PASS", "PULLBACK", `${cSym}${price} vs 50D avg ${latest.sma50 != null ? cSym + latest.sma50 : "unavailable"}`);
    pillar("2. Multi-Month Move", period_return_pct >= 0, "PASS", "DIP", `${period.toUpperCase()} move: ${period_return_pct >= 0 ? "+" : ""}${period_return_pct}%`);
    pillar("3. Live News Mood (last 48h)", newsAvail ? (newsBull48 >= newsBear48 && !newsShock) : null, "PASS", "ALERT", newsAvail ? `${newsSummary.overall_mood} — bull ${newsBull48}% vs bear ${newsBear48}% in last 48h (tie passes) (${newsSummary.top_headline?.age || "live"})` : "No classified news in last 48h");
    pillar("4. Is It On Sale? (RSI)", rsiVal != null ? rsiVal <= 65 : null, rsiVal != null && rsiVal < 35 ? "ON SALE NOW" : "GOOD PRICE", "RAN UP FAST", rsiVal != null ? `RSI ${rsiVal} (Wilder 14; pass <= 65, on-sale < 35)` : "RSI unavailable (needs 15+ non-flat daily bars)");
    pillar("5. 20-Day Avg Trend", latest.sma20 != null ? price >= latest.sma20 : null, "PASS", "PULLBACK", `${cSym}${price} vs 20D avg ${latest.sma20 != null ? cSym + latest.sma20 : "unavailable"}`);
    pillar("6. Momentum (MACD)", latest.macd_hist != null ? latest.macd_hist >= 0 : null, "PASS", "COOLING", latest.macd_hist != null ? `MACD histogram ${latest.macd_hist >= 0 ? "+" : ""}${latest.macd_hist} (pass >= 0)` : "MACD unavailable");
    pillar("7. Options / Fear Check (crypto/futures only)", optionsSummary?.available ? optionsSummary.tone === "bullish" : null, "MORE BETS UP", "MIXED / PROTECTION", optionsSummary?.available ? `${optionsSummary.call_vol_pct}% Bets Up (Calls) • Ratio ${optionsSummary.put_call_vol_ratio}` : "Options data unavailable");
    const cov = applicable ? Math.round((available / applicable) * 100) : 0;
    score = cov >= 70 ? Math.round((passed / applicable) * 100) : null;
    scoreExplanation = score != null ? `${passed}/${applicable} trend, momentum, and sentiment checks passed.` : `Insufficient data (${available}/${applicable} inputs).`;
  } else {
    const fpe = fundamentals.forward_pe ?? fundamentals.trailing_pe;
    const usesFwdPe = fundamentals.forward_pe != null;
    const peParts: string[] = [];
    if (fundamentals.forward_pe != null) {
      peParts.push(`Forward P/E (Next 12M Est.) ${fundamentals.forward_pe}x (${forwardPeSource || "Market estimate"}${forwardPeDate ? `, ${forwardPeDate}` : ""})`);
    }
    if (fundamentals.trailing_pe != null) {
      peParts.push(`Trailing P/E (Past 12M) ${fundamentals.trailing_pe}x (${trailingPeSource || "Reported financials"}${trailingPeDate ? `, ${trailingPeDate}` : ""})`);
    }
    // 1. Valuation (25 pts max): P/E (15 pts) + DCF Margin of Safety (10 pts, with overvaluation penalty)
    maxPts += 25;
    let valPts = 0;
    const valHasInput = fpe != null || dcfMarginPct != null;
    if (fpe != null) {
      if (fpe > 0 && fpe <= 15) valPts += 15;
      else if (fpe > 0 && fpe <= 22) valPts += 12;
      else if (fpe > 0 && fpe <= 28) valPts += 9;
      else if (fpe > 0 && fpe <= 38) valPts += 5;
      else if (fpe > 0 && fpe <= 55) valPts += 2;
    }
    if (dcfMarginPct != null) {
      if (dcfMarginPct >= 20) valPts += 10;
      else if (dcfMarginPct >= 0) valPts += 7;
      else if (dcfMarginPct >= -20) valPts += 4;
      else if (dcfMarginPct >= -50) valPts += 1;
      else valPts = Math.max(0, valPts - 8);
    }
    earnedPts += valPts;
    const valOk = !valHasInput ? null : (valPts >= 14 && (dcfMarginPct == null || dcfMarginPct > -30));
    const valDetail = `${peParts.length ? peParts.join(" · ") : "P/E unavailable"}${dcfMarginPct != null ? ` • DCF ${dcfVerdict || "model"} (${dcfMarginPct > 0 ? "+" : ""}${dcfMarginPct}% margin)` : " • DCF unavailable"} (${valPts}/25 pts)`;
    pillar("1. Fair Price & Valuation (P/E + DCF)", valOk, "GOOD VALUE", dcfMarginPct != null && dcfMarginPct < -30 ? "OVERVALUED" : "PRICEY", valDetail);
    if (valPts >= 18) scoreStrengths.push(`reasonable valuation (${fpe != null ? `${usesFwdPe ? "Forward" : "Trailing"} P/E ${fpe}x` : "DCF fair"})`);
    else if (dcfMarginPct != null && dcfMarginPct < -30) scoreDrags.push(dcfMarginPct < -200 ? `DCF shows deeply Overvalued` : `DCF shows ${dcfVerdict || "Overvalued"} (${dcfMarginPct}% margin)`);
    else if (fpe != null && fpe > 30) scoreDrags.push(`pricey ${usesFwdPe ? "Forward" : "Trailing"} P/E (${fpe}x)`);
    else if (!valHasInput) scoreDrags.push("valuation data missing (0 pts)");

    // 2. Sales Growth YoY (15 pts max)
    maxPts += 15;
    const rg = fundamentals.revenue_growth_pct;
    let rgPts = 0;
    if (rg != null) {
      if (rg >= 20) rgPts = 15;
      else if (rg >= 12) rgPts = 12;
      else if (rg >= 8) rgPts = 9;
      else if (rg >= 3) rgPts = 5;
      else if (rg > 0) rgPts = 2;
    }
    earnedPts += rgPts;
    pillar("2. Sales Growth (Yearly)", rg != null ? rg >= 8 : null, "PASS", "STEADY", rg != null ? `${rg}% yearly sales growth (${rgPts}/15 pts)` : "Revenue growth unavailable");
    if (rgPts >= 12) scoreStrengths.push(`strong sales growth (${rg}%)`);
    else if (rg != null && rg < 5) scoreDrags.push(`slower sales growth (${rg}%)`);
    else if (rg == null) scoreDrags.push("sales growth missing (0 pts)");

    // 3. Profit Margin (15 pts max)
    maxPts += 15;
    const pm = fundamentals.profit_margin_pct;
    let pmPts = 0;
    if (pm != null) {
      if (pm >= 25) pmPts = 15;
      else if (pm >= 15) pmPts = 12;
      else if (pm >= 10) pmPts = 8;
      else if (pm >= 5) pmPts = 4;
      else if (pm > 0) pmPts = 1;
    }
    earnedPts += pmPts;
    pillar("3. Profit Kept Per Dollar", pm != null ? pm >= 12 : null, "STRONG", "MODERATE", pm != null ? `Keeps ${pm}% net profit (${pmPts}/15 pts)` : "Profit margin unavailable");
    if (pmPts >= 12) scoreStrengths.push(`high profit margin (${pm}%)`);
    else if (pm != null && pm < 8) scoreDrags.push(`thin profit margin (${pm}%)`);

    // 4. ROE (15 pts max)
    maxPts += 15;
    const roe = fundamentals.roe_pct;
    let roePts = 0;
    if (roe != null) {
      if (roe >= 25) roePts = 15;
      else if (roe >= 15) roePts = 12;
      else if (roe >= 10) roePts = 8;
      else if (roe >= 5) roePts = 4;
    }
    earnedPts += roePts;
    pillar("4. Money Efficiency (ROE)", roe != null ? roe >= 12 : null, "STRONG", "WATCH", roe != null ? `${roe}% return on equity (${roePts}/15 pts)` : "ROE unavailable");
    if (roePts >= 12) scoreStrengths.push(`strong ROE (${roe}%)`);
    else if (roe != null && roe < 10) scoreDrags.push(`modest ROE (${roe}%)`);

    // 5. Debt Safety (10 pts max; excluded for banks/insurers)
    const isFinancialSector = /financial|bank|insurance/i.test(String(fundamentals.sector || ""));
    if (isFinancialSector) {
      checks.push({ pillar: "Debt Safety Check (not scored)", status: "N/A", detail: "Debt/equity not applicable to banks/insurers — excluded from denominator" });
    } else {
      maxPts += 10;
      const de = fundamentals.debt_to_equity;
      let dePts = 0;
      if (de != null) {
        if (de < 30) dePts = 10;
        else if (de < 60) dePts = 8;
        else if (de < 100) dePts = 5;
        else if (de < 150) dePts = 2;
      }
      earnedPts += dePts;
      pillar("5. Debt Safety Check", de != null ? de < 80 : null, "SAFE", "WATCH", de != null ? `Debt ratio ${de}% (under 80% = healthy; ${dePts}/10 pts)` : "Debt/equity unavailable");
      if (de != null && de >= 100) scoreDrags.push(`elevated debt (${de}%)`);
    }

    if ((liveDivYield || 0) >= 2.5) {
      checks.push({ pillar: "Cash Dividend Payout", status: `${liveDivYield}%/YR`, detail: `${divInfo?.annual_div ? `${cSym}${divInfo.annual_div}/sh yr` : `${liveDivYield}% yield`} • ${divInfo?.freq_label || "Cash payer"} (info only, not scored)` });
    }

    // 6. Price Timing / RSI (10 pts max)
    const rsiPillarNo = isFinancialSector ? 5 : 6;
    maxPts += 10;
    let rsiPts = 0;
    if (rsiVal != null) {
      if (rsiVal <= 35) rsiPts = 10;
      else if (rsiVal <= 50) rsiPts = 8;
      else if (rsiVal <= 60) rsiPts = 6;
      else if (rsiVal <= 68) rsiPts = 3;
    }
    earnedPts += rsiPts;
    pillar(`${rsiPillarNo}. Is It On Sale? (RSI)`, rsiVal != null ? rsiVal <= 65 : null, rsiVal != null && rsiVal < 35 ? "ON SALE NOW" : "GOOD PRICE", "RAN UP FAST", rsiVal != null ? `RSI ${rsiVal} (Wilder 14; ${rsiPts}/10 pts)${latest.vwap != null ? ` • 20D rolling VWAP ${cSym}${latest.vwap}` : ""}` : "RSI unavailable (needs 15+ daily bars)");
    if (rsiVal != null && rsiVal > 65) scoreDrags.push(`hot RSI (${rsiVal})`);
    else if (rsiVal != null && rsiVal <= 38) scoreStrengths.push(`oversold RSI (${rsiVal})`);

    // 7. Live News Mood 48h (10 pts max)
    maxPts += 10;
    let newsPts = 0;
    if (newsAvail) {
      if (newsShock) newsPts = 0;
      else if (newsBull48 - newsBear48 >= 20) newsPts = 10;
      else if (newsBull48 >= newsBear48) newsPts = 7;
      else newsPts = 3;
    }
    earnedPts += newsPts;
    pillar(`${rsiPillarNo + 1}. Live News Mood (last 48h)`, newsAvail ? (!newsShock && newsBull48 >= newsBear48) : null, "POSITIVE", newsShock ? "BIG NEWS WATCH" : "CAUTIOUS", newsAvail ? `${newsSummary.overall_mood} — bull ${newsBull48}% vs bear ${newsBear48}% (${newsPts}/10 pts)` : "No classified news in last 48h");
    if (newsShock) scoreDrags.push("recent negative news shock");

    const cov = applicable ? Math.round((available / applicable) * 100) : 0;
    score = cov >= 70 && maxPts > 0 ? Math.min(100, Math.max(0, Math.round((earnedPts / maxPts) * 100))) : null;
    if (score == null) {
      scoreExplanation = `Insufficient verified data (${available}/${applicable} inputs, ${cov}% coverage) — no score shown.`;
    } else {
      const posTxt = scoreStrengths.length ? `Helped by ${scoreStrengths.slice(0, 2).join(" & ")}` : "Mixed fundamentals";
      const negTxt = scoreDrags.length ? `; trimmed by ${scoreDrags.slice(0, 2).join(" & ")}` : "";
      scoreExplanation = `${posTxt}${negTxt}.`;
    }
  }
  const coveragePct = applicable ? Math.round((available / applicable) * 100) : 0;
  const verdict = score == null
    ? `Insufficient data (${available}/${applicable} inputs, ${coveragePct}% coverage) — no score`
    : newsShock
      ? "Big News Moving Price — Wait for Calm & Watch Floor"
      : score >= 75 && rsiVal != null && rsiVal <= 36
        ? "Strong Company Currently On Sale"
        : score >= 75 ? "Strong Business + Healthy Live Signals" : "Steady Watch — Check Valuation, News & Price Floor";
  const trade_plan = buildTradePlan(symbol, price, latest, prev, support_20d, resistance_20d, score, effTarget, newsSummary, optionsSummary, macroRegime, tick, nativeCurrency, realizedCagr);
  if (earningsInfo?.is_imminent) {
    const whenTxt = earningsInfo.days_away === 0 ? "TODAY" : `in ${earningsInfo.days_away} day${earningsInfo.days_away === 1 ? "" : "s"}`;
    trade_plan.plain_summary = `Earnings Report ${earningsInfo.date_label} (${whenTxt}${earningsInfo.eps_forecast != null ? `, Profit Est US$${earningsInfo.eps_forecast}/sh` : ""}${earningsInfo.is_us_proxy ? `; ${earningsInfo.proxy_label}` : ""}) — stocks often swing big around earnings day. ${trade_plan.plain_summary}`;
  }

  const verified_sources: { name: string; detail: string; url?: string }[] = [
    { name: "Yahoo Finance Live Chart & FX", detail: `Live quote & technicals (${tick?.quoteTimeIso?.slice(0, 16).replace("T", " ") || "real-time"})` },
  ];
  if (yq) verified_sources.push({ name: "Yahoo Finance QuoteSummary", detail: `P/E, margins, ROE, Beta, analyst target & ownership as of ${yq.as_of || "unknown"} (cached up to 6h)` });
  if (nqFin) verified_sources.push({ name: "Nasdaq SEC Financials & Summary", detail: "Live Market Cap, P/E, Revenue YoY, Margins, ROE & Debt/Equity" });
  if (tsFin && !yq && !nqFin) verified_sources.push({ name: "Yahoo Finance Fundamentals Timeseries", detail: `Reported financial statements (${tsFin.reporting_currency || nativeCurrency}) for P/E, Revenue Growth, Margins, ROE & Debt/Equity` });
  if (fvSnap) verified_sources.push({ name: fvSnap.source, detail: `Analyst 1Y target, consensus rating, trailing EPS, avg volume & earnings date (fetched ${fvSnap.fetched_at.slice(0, 10)})` });
  if (analyst.target_mean != null) verified_sources.push({ name: analyst.source, detail: `${analyst.currency} ${analyst.target_mean} avg target${analyst.analyst_count != null ? ` (${analyst.analyst_count} analysts)` : ""}` });
  if (earningsInfo) verified_sources.push({ name: earningsInfo.source || "Nasdaq Earnings Calendar", detail: `${earningsInfo.date_label}${earningsInfo.proxy_label ? ` — ${earningsInfo.proxy_label}` : ""}` });
  else if (fvSnap?.earnings_date) verified_sources.push({ name: fvSnap.source, detail: `Earnings: ${fvSnap.earnings_date}` });
  if (optionsSummary?.available) verified_sources.push({ name: optionsSummary.source || "Delayed Options Chain", detail: `${optionsSummary.contracts_count || 0} unexpired contracts${optionsSummary.is_proxy ? ` (${optionsSummary.options_symbol} US proxy, strikes in USD)` : ""} · ${optionsSummary.delay_notice || "delayed"}` });
  if (secIns) verified_sources.push({ name: "SEC EDGAR Form 4", detail: `${secIns.transactions.length} insider transactions (amendments deduped, ${secIns.filings_checked} filings checked)`, url: secIns.sec_submissions_url });
  else if (nqIns) verified_sources.push({ name: "Nasdaq Insider Trades", detail: `${nqIns.buys_12m ?? "N/A"} buys / ${nqIns.sells_12m ?? "N/A"} sells (12M)` });

  const spyRecords = Array.isArray(spyRaw) && spyRaw.length
    ? spyRaw.slice(-(pMap[period] || 126)).map((b) => ({ date: b.date, close: b.close }))
    : records.map((b) => ({ date: b.date, close: b.close }));

  const saleMeterLabel = ((rsiVal != null && rsiVal >= 68) || (price >= resistance_20d * 0.985 && (rsiVal == null || rsiVal > 45)))
    ? "Pricey"
    : ((rsiVal != null && rsiVal <= 38) || (price <= support_20d * 1.02 && price < resistance_20d * 0.98))
      ? "On Sale"
      : "Fair Price";
  const saleMeterTone = saleMeterLabel === "On Sale" ? "up" : saleMeterLabel === "Pricey" ? "dn" : "bl";
  const upsidePct = effTarget != null && effTarget > 0 && price > 0 ? Number((((effTarget - price) / price) * 100).toFixed(1)) : null;
  const bottomLine = saleMeterLabel === "On Sale"
    ? `${displayName} (${symbol}) is currently On Sale near its 20-day low (${cSym}${support_20d.toFixed(dec)}) with ${score != null ? `a ${score}/100 Safety Score (${coveragePct}% data coverage)` : "insufficient data for a Safety Score"}${upsidePct != null ? ` and ${upsidePct >= 0 ? "+" : ""}${upsidePct}% to the analyst 1-year target` : " (no analyst target available)"}.`
    : saleMeterLabel === "Pricey"
      ? `${displayName} (${symbol}) has rallied rapidly near its recent high (${cSym}${resistance_20d.toFixed(dec)}) with ${score != null ? `a ${score}/100 Safety Score` : "insufficient data for a Safety Score"} — hold existing shares and wait for a dip closer to ${cSym}${(latest.sma20 ?? price).toFixed(dec)}.`
      : `${displayName} (${symbol}) is trading at a Fair Price with ${score != null ? `a ${score}/100 Safety Score` : "insufficient data for a Safety Score"}, sitting between its ${cSym}${support_20d.toFixed(dec)} bargain floor and ${cSym}${resistance_20d.toFixed(dec)} 20-day ceiling${effTarget != null ? ` (analyst 1-year target ${cSym}${effTarget.toFixed(dec)})` : " (no analyst target available)"}.`;
  const mh = getMarketHoursET();

  return {
    symbol, period, native_currency: nativeCurrency, fx: macroRegime.fx,
    price, reg_price: tick?.regPrice ?? latest.close, ext_price: tick?.extPrice ?? null,
    ext_diff_pct: tick?.extDiffPct ?? null, market_session: isCrypto ? "24/7 Live" : (tick?.session || mh.status),
    is_current_session: tick?.is_current_session ?? null, quote_date_et: tick?.quote_date_et ?? null,
    change_basis: tick?.change_basis ?? null,
    market_hours: mh,
    // updated_at/data_as_of are the quote time, not response time.
    updated_at: tick?.quoteTimeIso || null,
    data_as_of: tick?.quoteTimeIso || null,
    updated_et: mh.updated_et,
    quote_time: tick?.quoteTimeIso || null,
    change, change_pct, period_return_pct,
    period_return_basis: `Current price vs close on ${first.date} (first of ${records.length} bars returned for period "${period}", ${first.date} to ${latest.date}; price-only, dividends excluded)`,
    history_span: { requested_period: period, bars_returned: records.length, start_date: first.date, end_date: latest.date, fetched_range: histRange, note: records.length < (pMap[period] || 126) ? `Only ${records.length} bars available for "${period}" — actual span is ${first.date} to ${latest.date}, shorter than the period label` : `Actual span ${first.date} to ${latest.date}` },
    high_52w, low_52w,
    ann_volatility_pct, max_drawdown_pct, support_20d, resistance_20d,
    latest_rsi: latest.rsi, latest_macd: latest.macd, latest_sma20: latest.sma20, latest_sma50: latest.sma50, latest_sma200: latest.sma200 ?? null,
    latest_vwap: latest.vwap, latest_atr: latest.atr, fibonacci_levels,
    sale_meter: { label: saleMeterLabel, tone: saleMeterTone, rsi: rsiVal },
    bottom_line: bottomLine,
    spy_history: spyRecords,
    overall_technical_signal: trade_plan.action.includes("BUY") ? "Bullish" : (trade_plan.action.includes("WATCH") || trade_plan.action.includes("WAIT")) ? "Caution" : "Neutral",
    live_news_summary: newsSummary ? {
      overall_mood: newsSummary.overall_mood, article_count: newsSummary.article_count ?? 0, bullish_pct: newsSummary.bullish_pct, bearish_pct: newsSummary.bearish_pct,
      breaking_tag: newsSummary.breaking_tag, has_downgrade: newsSummary.has_downgrade, has_upgrade: newsSummary.has_upgrade,
      has_leadership_event: newsSummary.has_leadership_event, latest_street_pt: newsSummary.latest_street_pt,
      latest_rating_note: newsSummary.latest_rating_note, top_headline: newsSummary.top_headline,
    } : null,
    live_options_summary: optionsSummary && !optionsSummary.available ? {
      // Unavailable chain still carries reason + proxy warning so the UI
      // can distinguish rate-limited vs no chain and warn .TO users.
      available: false,
      symbol: optionsSummary.symbol || symbol, options_symbol: optionsSummary.options_symbol || null,
      is_proxy: Boolean(optionsSummary.is_proxy), proxy_label: optionsSummary.proxy_label || null,
      warning: optionsSummary.warning || null,
      currency: optionsSummary.currency || "USD",
      unavailable_reason: optionsSummary.unavailable_reason || "provider_unavailable",
      unavailable_detail: optionsSummary.unavailable_detail || null,
      message: optionsSummary.message || "Options data unavailable from provider right now.",
    } : optionsSummary?.available ? {
      available: true,
      source: optionsSummary.source || "Delayed Options Chain",
      delay_notice: optionsSummary.delay_notice || "Delayed options chain",
      as_of: optionsSummary.feed_time || new Date().toISOString(),
      symbol: optionsSummary.symbol, options_symbol: optionsSummary.options_symbol,
      is_proxy: Boolean(optionsSummary.is_proxy), proxy_label: optionsSummary.proxy_label || null,
      warning: optionsSummary.warning || null,
      currency: optionsSummary.currency || "USD", currency_symbol: optionsSummary.currency_symbol || "US$",
      spot: optionsSummary.spot ?? null, spot_currency: optionsSummary.spot_currency || "USD",
      contracts_count: optionsSummary.contracts_count ?? null,
      expired_contracts_excluded: optionsSummary.expired_contracts_excluded ?? null,
      totals_note: optionsSummary.totals_note || null,
      verdict: optionsSummary.verdict, tone: optionsSummary.tone,
      oi_winner: optionsSummary.oi_winner, vol_winner: optionsSummary.vol_winner,
      call_vol_pct: optionsSummary.call_vol_pct, put_vol_pct: optionsSummary.put_vol_pct,
      call_oi_pct: optionsSummary.call_oi_pct, put_oi_pct: optionsSummary.put_oi_pct,
      put_call_vol_ratio: optionsSummary.put_call_vol_ratio,
      put_call_oi_ratio: optionsSummary.put_call_oi_ratio,
      atm_iv_pct: optionsSummary.atm_iv_pct ?? null,
      atm_iv_expiry: optionsSummary.atm_iv_expiry ?? null,
      atm_iv_method: optionsSummary.atm_iv_method ?? null,
      avg_atm_iv_pct: optionsSummary.avg_atm_iv_pct,
      max_pain_strike: optionsSummary.max_pain_strike ?? null,
      max_pain_currency: optionsSummary.max_pain_currency || "USD",
      nearest_expiry: optionsSummary.nearest_expiry ?? null,
      expected_move: optionsSummary.expected_move || null,
      expiries: optionsSummary.expiries || [],
      unusual_flow: optionsSummary.unusual_flow || [],
      top_call_strikes: optionsSummary.top_call_strikes || [],
      top_put_strikes: optionsSummary.top_put_strikes || [],
      chain: optionsSummary.chain || [],
      chain_shown: optionsSummary.chain_shown ?? null,
      chain_pool_count: optionsSummary.chain_pool_count ?? null,
      chain_note: optionsSummary.chain_note || null,
      plain_english: optionsSummary.plain_english || null,
    } : null,
    ownership: yq ? {
      insiders_pct_held: yq.insiders_pct_held,
      institutions_pct_held: yq.institutions_pct_held,
      institutions_float_pct_held: yq.institutions_float_pct_held,
      institutions_count: yq.institutions_count,
      net_insider_6m: yq.net_insider_6m,
      institution_holders: yq.institution_holders || [],
      fund_holders: yq.fund_holders || [],
      individual_holders: yq.individual_holders || [],
    } : null,
    insider_summary: (() => {
      const allTx = secIns?.transactions || yq?.insider_transactions || [];
      const txList = allTx.slice(0, 25);
      const counts = resolveInsiderCounts(nqIns, secIns, yq);
      if (!secIns && !nqIns && !txList.length && counts.buys_6m == null) return null;
      const cut30 = Date.now() - 30 * 86_400_000;
      const buyNames30 = new Set<string>();
      for (const t of allTx) {
        if (t.code === "P" && !t.is_derivative && t.tx_date && Date.parse(t.tx_date) >= cut30) {
          buyNames30.add(String(t.insider || "").toUpperCase());
        }
      }
      return {
        sec_url: secIns?.sec_submissions_url || null,
        ...counts,
        coverage: secIns?.coverage || null,
        cluster_buy: buyNames30.size >= 2,
        cluster_buy_count: buyNames30.size,
        recent: txList,
      };
    })(),
    paid_analytics,
    is_etf: Boolean(yq?.is_etf || ETF_STRUCTURAL_META[symbol] || /^(SPY|QQQ|VOO|VTI|SCHD|VGT|XLK|GLD|SLV|IBIT|ETHA|DIA|IWM|TLT|HYG|ARKK|SMH|SOXX|XLF|XLE|XLV|XEQT\.TO|VEQT\.TO|VFV\.TO|XIU\.TO|XIC\.TO|ZSP\.TO|VDY\.TO|XEI\.TO|ZEB\.TO|CASH\.TO)$/i.test(symbol)),
    etf_xray: (() => {
      const meta = ETF_STRUCTURAL_META[symbol];
      if (!yq?.etf_xray && !meta) return null;
      const yx = yq?.etf_xray;
      const holdings = yx?.top_holdings?.length ? yx.top_holdings : [];
      const sectors = yx?.sector_weights?.length ? yx.sector_weights : [];
      return {
        category: yx?.category || meta?.category || fundamentals.sector || "Exchange-Traded Fund",
        family: yx?.family || null,
        expense_ratio_pct: yx?.expense_ratio_pct ?? null,
        yield_pct: yx?.yield_pct ?? liveDivYield ?? null,
        net_assets: yx?.net_assets ?? yq?.total_assets ?? fundamentals.market_cap ?? null,
        top_holdings: holdings,
        sector_weights: sectors,
        source: yx?.top_holdings?.length || yx?.sector_weights?.length
          ? "Yahoo Finance FundProfile (live fund holdings/sectors)"
          : "ETF look-through holdings/sectors/MER unavailable from live Yahoo Finance feed",
      };
    })(),
    verified_sources,
    yahoo_plus: (yq || yftsEff || nqFin || nqTgt || fvSnap || analyst.target_mean != null) ? {
      profile: yq?.profile || (fundamentals?.sector ? {
        summary: null, website: null, phone: null, address: null, hq: null,
        employees: null, sector: fundamentals.sector, industry: null, officers: [], governance: null,
      } : null),
      quote_summary: (() => {
        const calcVol = (bars: any[]) => {
          const vs = bars.map((b) => Number(b?.volume)).filter((v) => Number.isFinite(v) && v > 0);
          return vs.length >= 5 ? Math.round(vs.reduce((a, b) => a + b, 0) / vs.length) : null;
        };
        const chartAvgVol3m = calcVol(all.slice(-63));
        const chartAvgVol10d = calcVol(all.slice(-10));
        const qs = yq?.quote_summary;
        return {
          prev_close: qs?.prev_close ?? (basePrev ? Number(basePrev.toFixed(dec)) : null),
          open: qs?.open ?? (latest?.open ? Number(latest.open.toFixed(dec)) : null),
          bid: qs?.bid ?? null, bid_size: qs?.bid_size ?? null, ask: qs?.ask ?? null, ask_size: qs?.ask_size ?? null,
          day_low: qs?.day_low ?? (latest?.low ? Number(latest.low.toFixed(dec)) : null),
          day_high: qs?.day_high ?? (latest?.high ? Number(latest.high.toFixed(dec)) : null),
          fifty_two_week_low: qs?.fifty_two_week_low ?? Number(low_52w.toFixed(dec)),
          fifty_two_week_high: qs?.fifty_two_week_high ?? Number(high_52w.toFixed(dec)),
          volume: qs?.volume ?? latest?.volume ?? null,
          avg_volume: qs?.avg_volume ?? fvSnap?.avg_volume ?? chartAvgVol3m ?? null,
          avg_volume_10d: qs?.avg_volume_10d ?? chartAvgVol10d ?? null,
          market_cap: qs?.market_cap ?? fundamentals?.market_cap ?? null,
          beta: qs?.beta ?? fundamentals?.beta ?? null,
          trailing_pe: qs?.trailing_pe ?? fundamentals?.trailing_pe ?? null,
          trailing_eps: qs?.trailing_eps ?? fundamentals?.trailing_eps ?? null,
          forward_eps: qs?.forward_eps ?? null, book_value: qs?.book_value ?? null,
          exchange: qs?.exchange ?? null, quote_type: qs?.quote_type ?? null, currency: qs?.currency ?? nativeCurrency,
        };
      })(),
      valuation: yq?.valuation || {
        trailing_pe: fundamentals?.trailing_pe ?? null,
        forward_pe: fundamentals?.forward_pe ?? null,
        peg_ratio: null,
        price_to_sales: tsFin?.price_to_sales ?? null,
        price_to_book: tsFin?.price_to_book ?? null,
        ev_to_revenue: null, ev_to_ebitda: null, enterprise_value: null,
        fifty_day_avg: latest?.sma50 != null ? Number(latest.sma50.toFixed(dec)) : null,
        two_hundred_day_avg: latest?.sma200 ?? null,
        fifty_two_week_low: Number(low_52w.toFixed(dec)),
        fifty_two_week_high: Number(high_52w.toFixed(dec)),
      },
      trading_stats: yq?.trading_stats || null,
      financial_health: yq?.financial_health || ((nqFin || tsFin) ? {
        total_cash: nqFin?.cash_and_st_inv ?? tsFin?.total_cash_native ?? null,
        total_cash_per_share: null,
        total_debt: nqFin?.total_debt ?? tsFin?.total_debt_native ?? null,
        total_revenue: nqFin?.annual_revenue ?? tsFin?.total_revenue_native ?? null,
        revenue_per_share: null,
        gross_margin_pct: nqFin?.gross_margin_pct ?? tsFin?.gross_margin_pct ?? null,
        operating_margin_pct: tsFin?.operating_margin_pct ?? null,
        ebitda_margin_pct: null,
        profit_margin_pct: fundamentals?.profit_margin_pct ?? null,
        roe_pct: fundamentals?.roe_pct ?? null, roa_pct: null,
        free_cash_flow: nqFin?.free_cash_flow ?? tsFin?.free_cash_flow_native ?? null,
        operating_cash_flow: nqFin?.operating_cash_flow ?? tsFin?.operating_cash_flow_native ?? null,
        current_ratio: nqFin?.current_ratio ?? tsFin?.current_ratio ?? null,
        quick_ratio: null,
        revenue_growth_pct: fundamentals?.revenue_growth_pct ?? null,
        earnings_growth_pct: null,
      } : null),
      // Dividend amount unified to the dividend-events source in listing
      // currency: Yahoo summaryDetail dividendRate for TD.TO is the USD
      // ADR rate (~$3.10) and must not be shown as CA$ beside the CA$4.48
      // events-based annual dividend.
      short_and_div: yq?.short_and_div ? {
        ...yq.short_and_div,
        dividend_rate: fundamentals?.dividend_annual ?? null,
        dividend_rate_currency: fundamentals?.dividend_currency ?? null,
        dividend_rate_source: fundamentals?.dividend_source ?? null,
        next_earnings_date: yq.short_and_div.next_earnings_date ?? earningsInfo?.iso_date ?? fvSnap?.earnings_date ?? null,
      } : {
        shares_outstanding: tsFin?.shares_outstanding ?? null, float_shares: null, shares_short: null,
        short_ratio: null, short_pct_float: null,
        dividend_rate: fundamentals?.dividend_annual ?? null,
        payout_ratio_pct: null, five_yr_avg_yield_pct: null,
        ex_dividend_date: fundamentals?.dividend_last_date ?? null,
        dividend_date: null,
        next_earnings_date: earningsInfo?.iso_date ?? fvSnap?.earnings_date ?? null,
      },
      // Same single-source resolver as fundamentals (audit P0-6): median
      // and strong buy/sell are published values or null, never fabricated.
      analyst_plus: analyst.target_mean != null || analyst.trend.length || analyst.recommendation_key != null ? {
        target_low: analyst.target_low,
        target_mean: analyst.target_mean,
        target_median: analyst.target_median,
        target_high: analyst.target_high,
        analyst_count: analyst.analyst_count,
        recommendation_key: analyst.recommendation_key,
        recommendation_mean: analyst.recommendation_mean,
        trend: analyst.trend,
        upgrades: analyst.upgrades,
        source: analyst.source,
        currency: analyst.currency,
      } : null,
      earnings_plus: yq?.earnings_plus || null,
      financial_statements: yftsEff || null,
      sec_filings: yq?.sec_filings || [],
      fair_value: (() => {
        const tgt = effTarget;
        const upside = price > 0 && tgt != null && tgt > 0 ? Number((((tgt - price) / price) * 100).toFixed(1)) : null;
        const status = upside == null ? null : upside >= 12 ? "Undervalued (On Sale)" : upside <= -8 ? "Overvalued (Pricey)" : "Near Fair Value";
        return { target_price: tgt, target_currency: analyst.currency, target_source: analyst.source, upside_pct: upside, status };
      })(),
    } : null,
    earnings_info: earningsInfo || (fvSnap?.earnings_date ? { date_label: fvSnap.earnings_date, source: fvSnap.source, is_imminent: false } : null),
    ex_div_info: exDivInfo || null,
    drawdown_5y: drawdown5y || { available: false },
    return_1y_pct: s1y[0]?.close > 0 ? Number((((price - s1y[0].close) / s1y[0].close) * 100).toFixed(2)) : period_return_pct,
    top_headline: newsSummary?.top_headline || newsSummary?.articles?.[0] || null,
    sector_bucket: normalizeSectorBucket(fundamentals.sector, symbol),
    geography: inferGeography(symbol, nativeCurrency),
    exchange_name: yq?.quote_summary?.exchange || (nativeCurrency === "CAD" ? "TSX" : isCrypto ? "CRYPTO" : isFuture ? "FUTURES" : "US"),
    data_freshness: {
      fetched_at: new Date().toISOString(),
      as_of: tick?.quoteTimeIso || null,
      quote_as_of: tick?.quoteTimeIso || null,
      quote_summary_as_of: yq?.as_of || fvSnap?.fetched_at || null,
      quote_summary_note: yq ? "Key stats (P/E, beta, yield, targets) are a QuoteSummary snapshot cached up to 6h; see quote_summary_as_of." : fvSnap ? "Analyst target, consensus, EPS & avg volume supplemented by Finviz public market snapshot (cached up to 6h)." : null,
      updated_et: mh.updated_et,
      delay_notice: isCrypto ? "24/7 Real-Time Feed" : isFuture ? "Delayed Futures Feed (~10-15m)" : (nativeCurrency === "CAD" ? "15-min delayed (TSX)" : "Real-time / 15-min delayed (Yahoo Finance)"),
      source: yq ? "Yahoo Finance Quote & QuoteSummary" : fvSnap ? "Yahoo Finance Chart & Finviz Snapshot" : "Yahoo Finance Chart Feed",
      fx_source: macroRegime.fx?.source || "Yahoo Finance CAD=X",
      options_source: optionsSummary?.available ? (optionsSummary.source || "Delayed Options Chain") : null,
      options_delay_notice: optionsSummary?.available ? (optionsSummary.delay_notice || "Delayed options chain") : null,
    },
    macro_regime: { riskTone: macroRegime.riskTone, esChg: macroRegime.esChg, vix: macroRegime.vix },
    trade_plan, fundamentals,
    checklist: { score, passed, total: applicable, available, coverage_pct: coveragePct, insufficient_data: score == null, verdict, score_explanation: scoreExplanation, items: checks }, history: records,
  };
  });
}

async function scanSymbols(syms: string[], bypass = false) {
  const macro = await fetchMacroRegime(bypass);
  const list = await mapLimit(syms, 5, async (sym) => {
    try {
      const d = await handleAnalyze(sym, "6mo", bypass, false);
      const f = TICKER_PROFILE_DB[sym] || {}, tp = d.trade_plan, rsi = d.latest_rsi ?? null, vwap = d.latest_vwap ?? null, sma50 = d.latest_sma50 ?? null; // missing stays null, never = price
      const score = d.checklist?.score ?? null;
      const effT = d.fundamentals.target_mean_price ?? null;
      const upPct = effT != null && d.price > 0 ? Number((((effT - d.price) / d.price) * 100).toFixed(1)) : null;
      const nSum = d.live_news_summary;
      const topNews = nSum?.top_headline;
      const isBreakingShakeup = Boolean(nSum?.has_leadership_event || (nSum?.has_downgrade && (d.change_pct <= -1.5 || (nSum?.bearish_pct || 0) >= 20)));
      const optSum = d.live_options_summary;

      // Conviction = checklist score + small timing adjustment only.
      // No bucket bonuses (+35/+33/+24), no hardcoded ticker bonuses, and
      // null checklist (insufficient data) means null conviction.
      let conv: number | null = score;
      let setup_tag = f.moat_rating || "—", why_buy_today = "";
      const pSym = d.native_currency === "CAD" ? "CA$" : "US$";
      if (score == null) {
        setup_tag = "Insufficient Data";
        why_buy_today = `Not enough verified fundamentals to score (${d.checklist?.available ?? 0}/${d.checklist?.total ?? 0} inputs). No conviction score shown.`;
      } else if (isBreakingShakeup) {
        conv = score - 14;
        setup_tag = nSum?.has_downgrade ? "Big Rating / News Move" : "Big News Today";
        why_buy_today = `${topNews?.title || `${d.fundamentals.name} moving on fresh news`} (${topNews?.age || "recent"}${rsi != null ? ` • RSI ${rsi}` : ""}). Let price steady above ${pSym}${d.support_20d.toFixed(2)}.`;
      } else if (rsi != null && rsi >= 68) {
        conv = score - 12; setup_tag = "Hold Shares — Wait for Dip";
        why_buy_today = `Ran up fast to ${pSym}${d.price.toFixed(2)} near its recent high (${pSym}${d.resistance_20d.toFixed(2)}). Own it? Hold.${vwap != null ? ` Buying? Wait for ~${pSym}${vwap.toFixed(2)} (20D rolling VWAP).` : " Buying? Wait for a dip (20D rolling VWAP unavailable)."}`;
      } else if (rsi != null && rsi <= 36 && score >= 60) {
        conv = score + 8;
        why_buy_today = `${topNews ? `News (${topNews.age}): ${topNews.title.slice(0, 62)} — ` : ""}On sale right now (RSI ${rsi}) near its ${pSym}${d.support_20d.toFixed(2)} safety floor.`;
      } else if (vwap != null && sma50 != null && d.price >= vwap && d.price >= sma50 && rsi != null && rsi >= 44 && rsi <= 65) {
        conv = score + 5;
        why_buy_today = `${topNews ? `News (${topNews.age}): ${topNews.title.slice(0, 62)} — ` : ""}Steady uptrend above its 20D rolling VWAP (${pSym}${vwap.toFixed(2)}) & 50-day avg (${pSym}${sma50.toFixed(2)}).`;
      } else {
        why_buy_today = effT != null && upPct != null
          ? `${topNews ? `News (${topNews.age}): ${topNews.title.slice(0, 65)} — ` : ""}${upPct >= 0 ? "+" : ""}${upPct}% to average analyst 1-year target (${pSym}${effT.toFixed(2)}).`
          : `${topNews ? `News (${topNews.age}): ${topNews.title.slice(0, 65)}` : "No analyst 1-year target available for this ticker."}`;
      }
      // Analyst upside only counts with a real consensus behind it.
      if (conv != null && upPct != null && upPct > 20 && (d.fundamentals.analyst_count ?? 0) >= 3 && (rsi == null || rsi < 68) && !isBreakingShakeup) conv += 3;

      const conviction_score = conv != null ? Math.min(100, Math.max(0, Math.round(conv))) : null;
      const cagr = d.fundamentals.cagr_5y ?? null;
      const action = conviction_score == null
        ? "INSUFFICIENT DATA"
        : isBreakingShakeup
          ? "WATCH NEWS / SCALE SLOWLY"
          : conviction_score >= 83 && rsi != null && rsi < 68
            ? "STRONG BUY"
            : tp.action;

      return {
        symbol: sym, native_currency: d.native_currency, name: d.fundamentals.name, sector: f.sector || d.fundamentals.sector,
        price: d.price, reg_price: d.reg_price, ext_price: d.ext_price, ext_diff_pct: d.ext_diff_pct,
        market_session: d.market_session, change: d.change, change_pct: d.change_pct,
        conviction_score, checklist_score: score,
        score_explanation: d.checklist?.score_explanation || null,
        rsi: d.latest_rsi ?? null,
        sale_meter: d.sale_meter || { label: rsi != null && rsi <= 38 ? "On Sale" : rsi != null && rsi >= 68 ? "Pricey" : "Fair Price", tone: rsi != null && rsi <= 38 ? "up" : rsi != null && rsi >= 68 ? "dn" : "bl", rsi },
        bottom_line: d.bottom_line || why_buy_today,
        setup_tag, moat_rating: f.moat_rating || null,
        div_yield: d.fundamentals.dividend_yield_pct ?? null,
        div_annual: d.fundamentals.dividend_annual || null,
        div_freq: d.fundamentals.dividend_freq || null,
        div_streak: d.fundamentals.dividend_streak ?? null,
        div_last_date: d.fundamentals.dividend_last_date || null,
        div_growth_1y: d.fundamentals.dividend_growth_1y_pct ?? null,
        cagr_5y: cagr,
        realized_cagr_pct: d.fundamentals.realized_cagr_pct ?? cagr,
        realized_cagr_years: d.fundamentals.realized_cagr_years ?? null,
        quote_time: d.quote_time || null,
        forward_pe: d.fundamentals.forward_pe ?? d.fundamentals.trailing_pe ?? "—",
        trailing_pe: d.fundamentals.trailing_pe ?? null,
        beta: d.fundamentals.beta ?? null,
        revenue_growth_pct: d.fundamentals.revenue_growth_pct ?? null,
        profit_margin_pct: d.fundamentals.profit_margin_pct ?? null,
        roe_pct: d.fundamentals.roe_pct ?? null,
        ann_volatility_pct: d.ann_volatility_pct ?? null,
        max_drawdown_pct: d.max_drawdown_pct ?? null,
        when_to_sell_rule: f.when_to_sell_rule || "Hold 3–5+ years and buy dips.",
        action, why_buy_today,
        live_news_mood: nSum?.overall_mood || "News unavailable",
        live_catalyst: isBreakingShakeup ? (nSum?.latest_rating_note || topNews?.title || null) : null,
        live_options_tag: optSum?.available && optSum.call_vol_pct != null ? `${optSum.vol_winner === "CALLS" ? "More Calls" : "More Puts"} (${optSum.call_vol_pct}%)` : null,
        live_options_summary: optSum || null,
        earnings_info: d.earnings_info || null,
        ex_div_info: d.ex_div_info || null,
        drawdown_5y: d.drawdown_5y || null,
        sector_bucket: d.sector_bucket || normalizeSectorBucket(f.sector || d.fundamentals.sector, sym),
        geography: d.geography || inferGeography(sym, d.native_currency),
        exchange_name: d.exchange_name || (d.native_currency === "CAD" ? "TSX" : "US"),
        top_headline: topNews || null,
        buy_low: tp.buy_low, buy_high: tp.buy_high, buy_zone: tp.buy_zone,
        support_20d: d.support_20d,
        take_profit_1: tp.take_profit_1 ?? null, take_profit_1_pct: tp.take_profit_1_pct ?? null, analyst_target: effT, analyst_upside_pct: upPct, analyst_target_source: d.fundamentals.target_source ?? null, analyst_target_note: effT != null ? (d.fundamentals.target_source ?? null) : "No analyst target from Yahoo QuoteSummary, Nasdaq consensus/summary, or wire PT right now — shown N/A, never invented",
        stop_loss: tp.stop_loss, stop_loss_pct: tp.stop_loss_pct, stop_loss_label: tp.stop_loss_label, risk_reward_ratio: tp.risk_reward_ratio ?? null, risk_reward_label: tp.risk_reward_label ?? null, take_profit_note: tp.take_profit_note ?? null,
      };
    } catch (_) { return null; }
  });
  return list.filter(Boolean) as any[];
}

async function handleDailyBriefing(bypass = false) {
  const result: any = await withSWR("daily_briefing_rt_v7", 45_000, bypass, async () => {
    const [macro, futures, wire] = await Promise.all([
      handleMacro(bypass),
      handleFutures(bypass),
      fetchMarketEventsNews(bypass),
    ]);
    // Deduplicate symbols across all 4 briefing lists and scan once
    // with bounded concurrency (<=5) to avoid duplicate upstream work.
    const uniqueBriefingSyms = Array.from(new Set([...STOCKS_SCAN_SYMS, ...TSX_SCAN_SYMS, ...DIV_SCAN_SYMS, ...CRYPTO_SCAN_SYMS]));
    const allScanned = await scanSymbols(uniqueBriefingSyms, bypass);
    const bySym = new Map(allScanned.map((x) => [x.symbol, x]));
    const stocksList = STOCKS_SCAN_SYMS.map((s) => bySym.get(normSymInput(s))).filter(Boolean) as any[];
    const tsxList = TSX_SCAN_SYMS.map((s) => bySym.get(normSymInput(s))).filter(Boolean) as any[];
    const divList = DIV_SCAN_SYMS.map((s) => bySym.get(normSymInput(s))).filter(Boolean) as any[];
    const cryptoList = CRYPTO_SCAN_SYMS.map((s) => bySym.get(normSymInput(s))).filter(Boolean) as any[];

    const mMap: Record<string, any> = {};
    for (const a of macro.assets || []) mMap[a.symbol] = a;
    for (const c of futures.contracts || []) mMap[c.symbol] = c;

    // Conviction first (monotonic with displayed score); WAIT/WATCH only
    // breaks ties at equal conviction, as rank_basis states.
    const rankByAction = (a: any, b: any) =>
      Number(a.conviction_score == null) - Number(b.conviction_score == null) ||
      (b.conviction_score ?? -1) - (a.conviction_score ?? -1) ||
      Number(a.action.includes("WAIT") || a.action.includes("WATCH")) - Number(b.action.includes("WAIT") || b.action.includes("WATCH"));

    // Rank score is exposed and is the score the UI displays, so rank and
    // displayed score can never disagree (P1-14 sweep): conviction lists
    // rank/display conviction; dividends rank/display the dividend rank
    // score. Null yield/checklist/conviction never counts as 0.
    const divRankScore = (x: any) => x.div_yield != null && x.conviction_score != null
      ? Number((x.div_yield * 9 + x.conviction_score * 0.55 - (x.action.includes("WAIT") ? 12 : 0)).toFixed(1)) : null;
    const top_5_must_buys = stocksList.filter((x) => x.conviction_score != null).sort(rankByAction).slice(0, 5).map((x, i) => ({ ...x, rank: i + 1, rank_score: x.conviction_score, rank_basis: "Conviction score (checklist + timing adjustment); WAIT/WATCH demoted below non-WAIT at equal conviction" }));
    const top_5_canadian = tsxList.filter((x) => x.conviction_score != null).sort(rankByAction).slice(0, 5).map((x, i) => ({ ...x, rank: i + 1, rank_score: x.conviction_score, rank_basis: "Conviction score (checklist + timing adjustment); WAIT/WATCH demoted below non-WAIT at equal conviction" }));
    const top_5_dividends = [...divList]
      .filter((x) => x.div_yield != null && x.div_yield >= 2.5 && x.checklist_score != null && x.checklist_score >= 55 && divRankScore(x) != null)
      .sort((a, b) => (divRankScore(b) ?? -Infinity) - (divRankScore(a) ?? -Infinity))
      .slice(0, 5)
      .map((x, i) => ({ ...x, rank: i + 1, rank_score: divRankScore(x), rank_basis: "Dividend rank score = yield x9 + conviction x0.55 - 12 if WAIT (not the checklist/conviction score)" }));
    const top_5_crypto = cryptoList.filter((x) => x.conviction_score != null)
      .sort(rankByAction)
      .slice(0, 5)
      .map((x, i) => ({ ...x, rank: i + 1, rank_score: x.conviction_score, rank_basis: "Conviction score (checklist + timing adjustment); WAIT/WATCH demoted below non-WAIT at equal conviction" }));
    const topStockSet = new Set(top_5_must_buys.map((x) => x.symbol));
    const wait_or_watch_list = stocksList.filter((x) => !topStockSet.has(x.symbol)).slice(0, 6);

    // Missing macro rows stay null/unavailable, never price/change 0 (P1-21).
    const blank = { price: null, change_pct: null };
    const es = mMap["ES=F"] || blank, nq = mMap["NQ=F"] || blank;
    const vix = mMap["^VIX"] || blank;
    const wti = mMap["CL=F"] || blank, gold = mMap["GC=F"] || blank;
    const btc = mMap["BTC-USD"] || blank, eth = mMap["ETH-USD"] || blank;
    const pxTxt = (v: any, pre = "") => v != null && Number.isFinite(Number(v)) ? `${pre}${Number(v).toLocaleString()}` : "unavailable";
    const pctTxt = (v: any) => v != null && Number.isFinite(Number(v)) ? `${Number(v) >= 0 ? "+" : ""}${v}%` : "unavailable";
    const fx = futures.fx?.usd_cad ? futures.fx : macro.fx?.usd_cad ? macro.fx : { pair: "USD/CAD", usd_cad: null, chg_pct: null };

    const sector_money_flow = [
      { sector: "US Market Futures (Early View)", tickers: "ES=F • NQ=F • YM=F", flow_status: futures.tone, day_change_pct: futures.equity_avg_pct, plain_english: `S&P Futures at ${pxTxt(es.price)} (${pctTxt(es.change_pct)}), Nasdaq Futures ${pctTxt(nq.change_pct)}. Fear Meter (VIX) at ${vix.price ?? "unavailable"}${vix.price != null ? " (under 20 is calm)" : ""}.` },
      { sector: "Crypto Market (24/7 Live)", tickers: "BTC-USD • ETH-USD • SOL-USD", flow_status: btc.change_pct == null ? "UNAVAILABLE" : btc.change_pct >= 0 ? "BUYERS ACTIVE" : "PULLBACK / SWING", day_change_pct: btc.change_pct != null && eth.change_pct != null ? Number(((btc.change_pct + eth.change_pct) / 2).toFixed(2)) : (btc.change_pct ?? eth.change_pct ?? null), plain_english: `Live Bitcoin ${pxTxt(btc.price, "$")} (${pctTxt(btc.change_pct)}), Ethereum ${pxTxt(eth.price, "$")}.` },
      { sector: "Gold (Inflation Safety)", tickers: "GC=F • SI=F • NEM • AEM", flow_status: gold.change_pct == null ? "UNAVAILABLE" : gold.change_pct >= 0 ? "BUYERS WANT SAFETY" : "HOLDING STEADY", day_change_pct: gold.change_pct ?? null, plain_english: `Gold trading at ${pxTxt(gold.price, "$")}/oz (${pctTxt(gold.change_pct)}). Gold tends to hold value during worries.` },
      { sector: "US / Canadian Dollar & Oil", tickers: "CAD=X • CL=F • RY.TO • ENB.TO", flow_status: fx.usd_cad ? `USD/CAD ${fx.usd_cad}` : "USD/CAD unavailable", day_change_pct: fx.chg_pct ?? null, plain_english: fx.usd_cad ? `1 USD = ${fx.usd_cad} CAD (${pctTxt(fx.chg_pct)}). WTI Oil at ${pxTxt(wti.price, "$")}/bbl.` : `USD/CAD rate unavailable right now. WTI Oil at ${pxTxt(wti.price, "$")}/bbl.` },
    ];

    const liveEventCards = (wire.articles || []).slice(0, 6).map((a: any) => ({
      event: a.title,
      date: `${a.publisher} • ${a.age}`,
      status: a.sentiment === "Bearish" ? "WATCH" : "SAFE",
      badge: `${a.sentiment === "Bullish" ? "Good News" : a.sentiment === "Bearish" ? "Caution News" : "Mixed News"} • ${a.tag}`,
      url: a.url,
      impact: `Headline tone looks ${a.sentiment.toLowerCase()} — updated automatically from live financial news.`,
    }));
    const mh = getMarketHoursET();
    // Auto-record top quantitative factor screen candidates into the persistent signal log (non-blocking)
    recordSignalsToLog(
      top_5_must_buys.slice(0, 3).map((x) => ({
        symbol: x.symbol,
        screener: "Quantitative Factor Screen",
        signal: x.action || "Factor Screen",
        score: x.conviction_score ?? x.checklist_score,
        price: x.price,
        currency: x.native_currency || "USD",
      }))
    ).catch((e: any) => console.warn("[SignalLog] Auto-record failed:", e?.message || e));

    const bDataAsOf = [macro.data_as_of, futures.data_as_of].filter(Boolean).sort().pop() || null;
    const bFetchedAt = new Date().toISOString();
    return {
      fetched_at: bFetchedAt,
      updated_at: bDataAsOf,
      data_as_of: bDataAsOf,
      updated_et: mh.updated_et,
      market_hours: mh,
      data_freshness: {
        fetched_at: bFetchedAt,
        as_of: bDataAsOf,
        updated_et: mh.updated_et,
        delay_notice: "Equities: Real-time / 15-min delayed (TSX 15m) | Crypto: 24/7 Real-time",
        source: "Yahoo Finance, Nasdaq & Google News RSS",
      },
      methodology: SCORING_METHODOLOGIES.factor,
      fx,
      futures_summary: {
        tone: futures.tone,
        badge_cls: futures.badge_cls,
        es: { price: es.price, change_pct: es.change_pct, session: es.session || null, change_basis: es.change_basis || null, quote_date_et: es.quote_date_et || null },
        nq: { price: nq.price, change_pct: nq.change_pct, session: nq.session || null, change_basis: nq.change_basis || null, quote_date_et: nq.quote_date_et || null },
        vix: { price: vix.price, change_pct: vix.change_pct, session: vix.session || null, change_basis: vix.change_basis || null, quote_date_et: vix.quote_date_et || null },
        gold: { price: gold.price, change_pct: gold.change_pct, session: gold.session || null, change_basis: gold.change_basis || null, quote_date_et: gold.quote_date_et || null },
        oil: { price: wti.price, change_pct: wti.change_pct, session: wti.session || null, change_basis: wti.change_basis || null, quote_date_et: wti.quote_date_et || null },
      },
      breaking_wire: wire.articles || [],
      what_is_happening: {
        headline: wire.top_headline?.title || "Live Market, Dividend, Futures & News Feed",
        headline_url: wire.top_headline?.url || null,
        headline_publisher: wire.top_headline?.publisher || null,
        plain_english_overview: `Right now: S&P Futures ${pctTxt(es.change_pct)} | Nasdaq ${pctTxt(nq.change_pct)} | Gold ${pxTxt(gold.price, "$")} | Bitcoin ${pxTxt(btc.price, "$")} | ${fx.usd_cad ? `1 USD = ${fx.usd_cad} CAD` : "USD/CAD unavailable"}`,
      },
      upcoming_events: getUpcomingMacroEvents(),
      top_5_must_buys, top_5_canadian, top_5_dividends, top_5_crypto, wait_or_watch_list, sector_money_flow,
      // Honest scan accounting so an empty Top 5 says why (insufficient
      // verified fundamentals vs genuinely nothing qualifying), instead
      // of a generic "no instruments" that reads like an empty market.
      scan_status: {
        us: { scanned: stocksList.length, scored: stocksList.filter((x) => x.conviction_score != null).length },
        tsx: { scanned: tsxList.length, scored: tsxList.filter((x) => x.conviction_score != null).length },
        dividends: { scanned: divList.length, scored: divList.filter((x) => x.conviction_score != null).length },
        crypto: { scanned: cryptoList.length, scored: cryptoList.filter((x) => x.conviction_score != null).length },
        note: "Top 5 lists only include names with a checklist score (>=70% verified-input coverage). Empty = fundamentals feed unavailable/insufficient for the scanned names right now, not an empty market.",
      },
      macro_danger_calendar: liveEventCards,
      total_scanned: new Set([...STOCKS_SCAN_SYMS, ...TSX_SCAN_SYMS, ...DIV_SCAN_SYMS, ...CRYPTO_SCAN_SYMS]).size,
    };
  });
  // An all-empty equity briefing is a feed failure, not data: keep a brief
  // 15s backoff in cache (so concurrent tabs do not stampede upstream)
  // before retrying the scan cleanly.
  if (!result?.top_5_must_buys?.length && !result?.top_5_canadian?.length && !result?.top_5_dividends?.length) {
    const ent = CACHE.get("daily_briefing_rt_v7");
    if (ent) ent.ts = Date.now() - 30_000;
  }
  return result;
}

async function handleWatchlistScan(symbolsParam: string, bypass = false) {
  const syms = Array.from(new Set(
    String(symbolsParam || "")
      .split(",")
      .map((s) => normSymInput(s))
      .filter(Boolean)
  )).slice(0, 50);
  const [fx, rows] = await Promise.all([
    fetchFxRate(bypass),
    mapLimit(syms, 5, async (sym) => {
      try {
        const d = await handleAnalyze(sym, "3mo", bypass, true);
        const f = TICKER_PROFILE_DB[sym] || d.fundamentals || {};
        const nSum = d.live_news_summary;
        const opt = d.live_options_summary;
        const hasCatalyst = Boolean(nSum?.has_leadership_event || nSum?.has_downgrade || nSum?.has_upgrade || (nSum?.bearish_pct || 0) >= 35);
        return {
          symbol: d.symbol,
          name: d.fundamentals?.name || f.name || sym,
          native_currency: d.native_currency,
          price: d.price,
          change_pct: d.change_pct,
          rsi: d.latest_rsi,
          support_20d: d.support_20d,
          target: d.trade_plan?.take_profit_1,
          stop_loss: d.trade_plan?.stop_loss,
          sector: d.fundamentals?.sector || f.sector || "Global Markets",
          sector_bucket: d.sector_bucket || normalizeSectorBucket(d.fundamentals?.sector || f.sector || "", sym),
          geography: d.geography || inferGeography(sym, d.native_currency),
          beta: d.fundamentals?.beta ?? null, // unknown beta is null, never 1.0
          beta_source: d.fundamentals?.beta_source ?? null,
          div_yield: d.fundamentals?.dividend_yield_pct ?? null, // unknown yield is null, never 0
          dividend_freq: d.fundamentals?.dividend_freq ?? null,
          dividend_annual: d.fundamentals?.dividend_annual ?? null,
          dividend_last_date: d.fundamentals?.dividend_last_date ?? null,
          action: d.trade_plan?.action,
          earnings_info: d.earnings_info || null,
          ex_div_info: d.ex_div_info || null,
          exchange_name: d.exchange_name || (d.native_currency === "CAD" ? "TSX" : "US"),
          is_etf: Boolean(d.is_etf || ETF_STRUCTURAL_META[sym]),
          etf_domicile: ETF_STRUCTURAL_META[sym]?.domicile ?? null,
          etf_domicile_basis: ETF_STRUCTURAL_META[sym] ? "Structural ETF domicile classification (non-numeric)" : "Unknown — listing currency is not domicile/exposure",
          holds_us_equities: ETF_STRUCTURAL_META[sym] ? Boolean(ETF_STRUCTURAL_META[sym].holds_us_equities) : null,
          us_weight_pct: null,
          geography_basis: "Inferred from listing/structural classification; live weight unavailable unless provided by Yahoo Finance",
          options: opt || null,
          live_news_mood: nSum?.overall_mood || null,
          has_catalyst: hasCatalyst,
          top_headline: nSum?.top_headline || null,
        };
      } catch (e: any) {
        console.warn(`[WatchlistScan] ${sym} failed:`, e?.message || e);
        // Honest unavailable row: never drop the symbol silently and never
        // let the UI fall back to cost basis as if it were a live price.
        return {
          symbol: sym, name: sym, native_currency: isCaListedSym(sym) ? "CAD" : "USD",
          price: null, change_pct: null, rsi: null, support_20d: null, target: null, stop_loss: null,
          sector: null, sector_bucket: null, geography: null, beta: null, beta_source: null, div_yield: null,
          dividend_freq: null, dividend_annual: null, dividend_last_date: null,
          etf_domicile: null, holds_us_equities: null, us_weight_pct: null,
          action: null, earnings_info: null, ex_div_info: null, exchange_name: null,
          is_etf: false, options: null, live_news_mood: null, has_catalyst: false,
          top_headline: null, quote_unavailable: true,
        };
      }
    }),
  ]);
  return { updated_at: new Date().toISOString(), fx, items: rows.filter(Boolean) };
}

const SYNC_STORE = new Map<string, { ts: number; data: any }>();
const ALERT_STORE = new Map<string, { rules: any[]; webhookUrl?: string; tgBotToken?: string; tgChatId?: string; ntfyTopic?: string; digestSchedule?: string; updatedAt: string }>();

export interface SignalLogEntry {
  id: string;
  symbol: string;
  screener: string;
  signal: string;
  score: number | null;
  entry_date: string; // YYYY-MM-DD
  recorded_at: string;
  entry_price: number;
  currency: string;
  spy_entry_price: number | null;
  xiu_entry_price: number | null;
}
let SIGNAL_LOG: SignalLogEntry[] = [];

const SCORING_METHODOLOGIES = {
  factor: {
    id: "factor",
    title: "Quantitative Factor & Safety Score (0-100)",
    summary: "Rule-based checklist score for equities: valuation, growth, profitability, capital efficiency, leverage, RSI timing and 48h news mood. Options skew is NOT part of the equity checklist (options tone is only a pillar for crypto/futures, whose 7 pillars are listed below). Outputs are informational quantitative screens only.",
    formula: "Equity score = round((Passed Pillars / Applicable Pillars) * 100); 7 pillars, or 6 for banks/insurers (debt/equity excluded). Missing inputs earn 0 and lower coverage; below 70% coverage the score is null (insufficient data). Dividend yield >=2.5% is an info row, not scored. Conviction (briefing) = checklist + timing adjustment only: -14 breaking shakeup, -12 RSI>=68, +8 RSI<=36 & score>=60, +5 uptrend (price>=20D rolling VWAP & 50D SMA, RSI 44-65), +3 analyst upside >20% with >=3 analysts; clamped 0-100; null checklist = null conviction. Dividend-payer rank = yield*9 + conviction*0.55 - 12 if WAIT/WATCH. Sector score is a different formula (trend 50 + RSI timing 30 + yield 10 + near-support 10) and is not the Safety/checklist score. Quant report-card grades average fixed-denominator pillars (missing inputs count 0, overall needs >=4/5 pillars) \u2014 see the report card.",
    components: [
      { metric: "Valuation (Forward / Trailing P/E)", threshold: "0 < P/E <= 28x", weight: "1 Pillar" },
      { metric: "YoY Revenue Growth", threshold: ">= 8%", weight: "1 Pillar" },
      { metric: "Net Profit Margin", threshold: ">= 12%", weight: "1 Pillar" },
      { metric: "Return on Equity (ROE)", threshold: ">= 12%", weight: "1 Pillar" },
      { metric: "Debt-to-Equity Leverage", threshold: "< 80% (excluded for banks/insurers)", weight: "1 Pillar or excluded" },
      { metric: "Dividend Yield (info only)", threshold: ">= 2.5% shown, not scored", weight: "Not scored" },
      { metric: "Technical RSI(14, Wilder)", threshold: "Pass RSI <= 65; 'on sale' label < 35 (no support-floor test in this pillar)", weight: "1 Pillar" },
      { metric: "News Sentiment (last 48h)", threshold: "Bull % >= bear % of classified dated stories in last 48h (tie passes); leadership/downgrade shock fails", weight: "1 Pillar" },
      { metric: "Crypto/Futures Pillars (instead of equity pillars)", threshold: "1) Price >= 50D SMA x 0.96  2) Period return >= 0  3) 48h news bull% >= bear%, no shock  4) RSI <= 65  5) Price >= 20D SMA  6) MACD histogram >= 0  7) Options tone bullish (unavailable = no points)", weight: "7 Pillars" },
      { metric: "Coverage Gate", threshold: ">= 70% of applicable pillars have data", weight: "Below: score null (insufficient data)" },
      { metric: "Conviction (briefing lists)", threshold: "Checklist -14 shakeup / -12 RSI>=68 / +8 RSI<=36 & score>=60 / +5 uptrend / +3 upside>20% (>=3 analysts), clamp 0-100", weight: "Derived; null if checklist null" },
      { metric: "Dividend-Payer Rank", threshold: "Yield x 9 + conviction x 0.55 - 12 if WAIT/WATCH", weight: "Ranking only" },
      { metric: "Sector Score (screener, not Safety)", threshold: "Trend 50 (price>50D 30 + price>20D 20) + RSI timing 30 + yield 10 + near 20D support 10", weight: "0-100, separate formula" },
      { metric: "Quant Report Card (quote page)", threshold: "Value/Growth/Profit/Momentum/Safety pillars, fixed denominators (missing = 0), overall = mean over 5 pillars, needs >=4 pillars present", weight: "Grades A+..F; snowflake plots the same scores with no floor" },
    ],
  },
  compounder: {
    id: "compounder",
    title: "High-Growth Compounder Screen Score (0-100, or insufficient data)",
    summary: "Growth & technical pullback screen across 2x Compounders, 3x High-Growth Disruptors, and Early-Stage Speculative Growth tiers. No free base score and no clamp. 2x/3x year figures are hypothetical scenarios that repeat the stock's realized growth over its past ~2y chart — not forecasts, and no projected CAGR is invented.",
    formula: "Score = round((Trend(0-20, full 50D/200D SMAs only) + Wilder RSI Pullback(0-16, unclamped; missing RSI = no score) + 52W Discount(0-12) + Live Revenue Growth(0-22)) / 70 * 100). Without live revenue growth the score is null (insufficient data). Buy zone = price within 5% above the 20-day support low. Dividend yield = trailing-365-day dividends / price. Years to 2x/3x = ln(multiple) / ln(1 + realized chart CAGR), shown only when realized CAGR > 0; fastest sort puts null years last.",
    components: [
      { metric: "Long/Medium Trend (Price > 200D & 50D SMA)", threshold: ">200D (+12), >50D (+8)", weight: "0 to 20 pts" },
      { metric: "RSI(14) Pullback Zone", threshold: "<38 (+16), 38-55 (+12), 56-74 (+5), >74 (0)", weight: "0 to 16 pts" },
      { metric: "Pullback from 52-Week High", threshold: ">=20% (+12), >=10% (+8), else 0", weight: "0 to 12 pts" },
      { metric: "Live YoY Revenue Growth (required)", threshold: ">=40% (+22), >=28% (+18), >=15% (+12), >=0% (+6), <0% (0)", weight: "0 to 22 pts; missing = score null" },
      { metric: "2x/3x Year Scenario Basis", threshold: "Realized CAGR over past ~2y chart, repeated hypothetically", weight: "Not a forecast; -- when realized CAGR <= 0 or unavailable" },
    ],
  },
  penny: {
    id: "penny",
    title: "Small-Cap & Penny Stock Screen Score (0-100, or insufficient data)",
    summary: "Sub-$10 screen (US names SEC-filed; Canadian .TO/.V names via Yahoo/SEDI, not SEC) weighting balance-sheet cash runway, consensus target spread, revenue trajectory, insider activity, dollar liquidity, and technical support positioning. No free base and no clamp; missing inputs earn 0 and lower coverage.",
    formula: "Score = (CashRunway(0-22) + TargetSpread(0-22) + RevenueGrowth(0-18) + Insiders(0-10) + Liquidity(0-10) + Technicals(0-18)) / applicable weight x 100, shown only at >=70% applicable coverage; below that the score is null. Canadian listings: cash+insiders (32) are not applicable (no Nasdaq/Section 16 feed), so applicable weight is 68 and CA names can score. Zero/missing volume earns no liquidity points or coverage; missing RSI/SMA50 earns no technical points/coverage. Cash runway is dated by the Nasdaq statement periods in cash_runway_basis. Buy zone = within 5% above 20D support.",
    components: [
      { metric: "Cash Runway / Positive Operating Cash Flow", threshold: "OCF>0 or Cash>=85% MCap (+22), >=3y (+18)", weight: "0 to 22 pts" },
      { metric: "Wall St. Consensus Target Spread", threshold: ">=100% (+22), >=40% (+18), >=15% (+13)", weight: "0 to 22 pts" },
      { metric: "YoY Revenue Growth", threshold: ">=50% (+18), >=20% (+14), >=5% (+9)", weight: "0 to 18 pts" },
      { metric: "Recent SEC Form 4 / Insider Buying", threshold: "3M buys (+10), 12M buys (+6)", weight: "0 to 10 pts" },
      { metric: "Average Daily Dollar Volume Liquidity", threshold: ">=$10M/d (+10), >=$2M/d (+7), >=$0.5M/d (+4), else 0", weight: "0 to 10 pts" },
      { metric: "Technical Support (Wilder RSI & > 50D SMA)", threshold: "RSI<42 (+12), 42-58 (+9), >58 (+4); >50D (+6); missing RSI/SMA50 = 0 pts and no coverage", weight: "0 to 18 pts" },
    ],
  },
};

async function recordSignalsToLog(items: { symbol: string; screener: string; signal: string; score: number | null; price: number; currency: string }[]) {
  if (!items.length) return;
  await ensurePersistLoaded();
  if (!SIGNAL_LOG.length) {
    const kv = await kvMirror("mp:signal_log_v1");
    if (Array.isArray(kv) && kv.length) SIGNAL_LOG = kv;
  }
  const today = torontoDateYmd();
  const existingKeys = new Set(SIGNAL_LOG.map((e) => `${e.symbol}|${e.screener}|${e.entry_date}`));
  const toAdd = items.filter((it) => it.symbol && Number.isFinite(it.price) && it.price > 0 && !existingKeys.has(`${it.symbol}|${it.screener}|${today}`));
  if (!toAdd.length) return;
  const [spyTick, xiuTick] = await Promise.all([
    fetchRealtimeTick("SPY", false).catch(() => null),
    fetchRealtimeTick("XIU.TO", false).catch(() => null),
  ]);
  const spyPx = spyTick?.livePrice && Number.isFinite(spyTick.livePrice) ? Number(spyTick.livePrice.toFixed(2)) : null;
  const xiuPx = xiuTick?.livePrice && Number.isFinite(xiuTick.livePrice) ? Number(xiuTick.livePrice.toFixed(2)) : null;
  const nowIso = new Date().toISOString();
  for (const it of toAdd) {
    SIGNAL_LOG.unshift({
      id: `${today}-${it.symbol}-${it.screener.slice(0, 6).replace(/\s+/g, "")}`,
      symbol: it.symbol,
      screener: it.screener,
      signal: it.signal,
      score: it.score != null && Number.isFinite(Number(it.score)) ? Math.round(Number(it.score)) : null,
      entry_date: today,
      recorded_at: nowIso,
      entry_price: Number(it.price.toFixed(priceDecimals(it.price))),
      currency: it.currency || "USD",
      spy_entry_price: spyPx,
      xiu_entry_price: xiuPx,
    });
  }
  if (SIGNAL_LOG.length > 120) SIGNAL_LOG = SIGNAL_LOG.slice(0, 120);
  await savePersistStore();
  await kvMirror("mp:signal_log_v1", SIGNAL_LOG);
}

async function handleSignalLog(bypass = false) {
  await ensurePersistLoaded();
  if (!SIGNAL_LOG.length) {
    const kv = await kvMirror("mp:signal_log_v1");
    if (Array.isArray(kv) && kv.length) SIGNAL_LOG = kv;
  }
  const mh = getMarketHoursET();
  const entries = SIGNAL_LOG.filter((e) => e.entry_price > 0).slice(0, 50);
  const syms = Array.from(new Set([...entries.map((e) => e.symbol), "SPY", "XIU.TO"]));
  const priceMap = new Map<string, number>();
  await Promise.all(syms.map(async (s) => {
    try {
      const tk = await fetchRealtimeTick(s, bypass);
      if (tk?.livePrice && Number.isFinite(tk.livePrice)) priceMap.set(s, Number(tk.livePrice));
    } catch {}
  }));
  const spyNow = priceMap.get("SPY") ?? null;
  const xiuNow = priceMap.get("XIU.TO") ?? null;
  const enriched = entries.map((e) => {
    const curPx = priceMap.get(e.symbol) ?? null;
    const assetRet = curPx != null && e.entry_price > 0 ? Number((((curPx - e.entry_price) / e.entry_price) * 100).toFixed(2)) : null;
    const spyRet = spyNow != null && e.spy_entry_price && e.spy_entry_price > 0 ? Number((((spyNow - e.spy_entry_price) / e.spy_entry_price) * 100).toFixed(2)) : null;
    const xiuRet = xiuNow != null && e.xiu_entry_price && e.xiu_entry_price > 0 ? Number((((xiuNow - e.xiu_entry_price) / e.xiu_entry_price) * 100).toFixed(2)) : null;
    // Currency-matched benchmark (P1-28): CAD entries vs XIU.TO (CAD),
    // USD entries vs SPY (USD). Cross-currency "alpha" is not shown.
    const isCad = String(e.currency || "").toUpperCase() === "CAD" || isCaListedSym(e.symbol);
    const benchRet = isCad ? xiuRet : spyRet;
    return {
      ...e,
      score: e.score ?? null,
      current_price: curPx != null ? Number(curPx.toFixed(priceDecimals(curPx))) : null,
      asset_return_pct: assetRet,
      spy_return_pct: spyRet,
      xiu_return_pct: xiuRet,
      benchmark_symbol: isCad ? "XIU.TO" : "SPY",
      benchmark_currency: isCad ? "CAD" : "USD",
      benchmark_return_pct: benchRet,
      alpha_vs_benchmark_pct: assetRet != null && benchRet != null ? Number((assetRet - benchRet).toFixed(2)) : null,
      alpha_vs_spy_pct: !isCad && assetRet != null && spyRet != null ? Number((assetRet - spyRet).toFixed(2)) : null,
      alpha_vs_xiu_pct: isCad && assetRet != null && xiuRet != null ? Number((assetRet - xiuRet).toFixed(2)) : null,
    };
  });
  const withRet = enriched.filter((e) => e.asset_return_pct != null);
  return {
    ok: true,
    updated_at: new Date().toISOString(),
    updated_et: mh.updated_et,
    benchmarks: { spy_current: spyNow, xiu_current: xiuNow },
    methodologies: SCORING_METHODOLOGIES,
    // Not a backtest (P1-28): selection bias + missing pieces disclosed.
    is_backtest: false,
    disclaimer: "Signal log, NOT a backtest: only the top 2-3 screened candidates per run are recorded (selection bias — losers that never screened top are absent, and entries are not a tradable portfolio). Returns are price-only from the recorded entry price to now: no fees, slippage, taxes, or dividends (asset or benchmark), no position sizing, and no win-rate is computed. Benchmark is currency-matched (CAD vs XIU.TO, USD vs SPY); cross-currency alpha is not shown. Past logged returns do not predict future results.",
    selection_note: "Top 2-3 candidates per screener run only (briefing top-3, compounder/penny top-2), deduplicated per symbol/screener/Toronto day, capped at the latest 120 entries (50 shown).",
    summary: {
      entries_shown: enriched.length,
      entries_with_return: withRet.length,
      win_rate_pct: null,
      win_rate_note: "Win rate intentionally not computed — selected top candidates over mixed holding periods would be misleading",
      fees_dividends_note: "Fees/slippage/taxes/dividends excluded (price-only)",
    },
    entries: enriched,
  };
}

let persistLoaded = false;
function getRuntimeEnv(key: string): string {
  try {
    const nEnv = (globalThis as any)?.Netlify?.env?.get;
    if (typeof nEnv === "function") {
      const v = nEnv(key);
      if (v) return String(v);
    }
  } catch {}
  try {
    if (typeof Bun !== "undefined" && Bun.env?.[key]) return String(Bun.env[key]);
  } catch {}
  try {
    if (typeof process !== "undefined" && process.env?.[key]) return String(process.env[key]);
  } catch {}
  return "";
}

async function getPersistPath() {
  const envPath = getRuntimeEnv("MP_PERSIST_FILE");
  if (envPath) return envPath;
  return "/tmp/mp_persist.json";
}

type ExternalKvAdapter = {
  provider: string;
  get: (key: string) => Promise<any>;
  set: (key: string, value: any) => Promise<void>;
};
let externalKvAdapter: ExternalKvAdapter | null = null;
function setExternalKvAdapter(adapter: ExternalKvAdapter | null) {
  externalKvAdapter = adapter;
}

async function kvMirror(key: string, value?: any) {
  try {
    const url = getRuntimeEnv("UPSTASH_REDIS_REST_URL") || getRuntimeEnv("SYNC_KV_URL");
    const tok = getRuntimeEnv("UPSTASH_REDIS_REST_TOKEN") || getRuntimeEnv("SYNC_KV_TOKEN");
    if (url && tok) {
      if (value === undefined) {
        const r = await fetch(`${url.replace(/\/+$/, "")}/get/${encodeURIComponent(key)}`, {
          headers: { Authorization: `Bearer ${tok}` },
          signal: AbortSignal.timeout(3500),
        });
        if (!r.ok) return null;
        const j: any = await r.json();
        return j?.result ? JSON.parse(j.result) : null;
      }
      await fetch(`${url.replace(/\/+$/, "")}/set/${encodeURIComponent(key)}`, {
        method: "POST",
        headers: { Authorization: `Bearer ${tok}`, "Content-Type": "application/json" },
        body: JSON.stringify(value),
        signal: AbortSignal.timeout(3500),
      });
      return null;
    }
    if (externalKvAdapter) {
      if (value === undefined) return await externalKvAdapter.get(key);
      await externalKvAdapter.set(key, value);
      return null;
    }
  } catch {}
  return null;
}

async function ensurePersistLoaded() {
  if (persistLoaded) return;
  persistLoaded = true;
  try {
    const envPath = getRuntimeEnv("MP_PERSIST_FILE");
    const paths = envPath ? [envPath, "./data/mp_persist.json"] : ["./data/mp_persist.json", await getPersistPath()];
    for (const p of paths) {
      try {
        let raw: any = null;
        if (typeof Bun !== "undefined") {
          const f = Bun.file(p);
          if (await f.exists()) raw = await f.json();
        } else {
          const fs = await import("node:fs/promises");
          const txt = await fs.readFile(p, "utf8");
          raw = JSON.parse(txt);
        }
        if (raw) {
          if (raw?.sync && typeof raw.sync === "object") {
            for (const [k, v] of Object.entries(raw.sync)) SYNC_STORE.set(k, v as any);
          }
          if (raw?.alerts && typeof raw.alerts === "object") {
            for (const [k, v] of Object.entries(raw.alerts)) ALERT_STORE.set(k, v as any);
          }
          if (Array.isArray(raw?.signalLog)) {
            SIGNAL_LOG = raw.signalLog.slice(0, 120);
          }
          return;
        }
      } catch {}
    }
  } catch {}
}

async function savePersistStore() {
  try {
    const payload = JSON.stringify({
      sync: Object.fromEntries(SYNC_STORE.entries()),
      alerts: Object.fromEntries(ALERT_STORE.entries()),
      signalLog: SIGNAL_LOG.slice(0, 120),
      savedAt: new Date().toISOString(),
    });
    const envPath = getRuntimeEnv("MP_PERSIST_FILE");
    const paths = envPath
      ? [envPath]
      : (typeof Bun !== "undefined" ? ["./data/mp_persist.json", await getPersistPath()] : [await getPersistPath()]);
    for (const p of paths) {
      try {
        if (typeof Bun !== "undefined") {
          await Bun.write(p, payload);
        } else {
          const fs = await import("node:fs/promises");
          await fs.writeFile(p, payload, "utf8");
        }
        return;
      } catch {}
    }
  } catch {}
}

function getStorageStatus() {
  const url = getRuntimeEnv("UPSTASH_REDIS_REST_URL") || getRuntimeEnv("SYNC_KV_URL");
  const tok = getRuntimeEnv("UPSTASH_REDIS_REST_TOKEN") || getRuntimeEnv("SYNC_KV_TOKEN");
  if (url && tok) {
    return { durable: true, provider: "Upstash Redis REST", warning: null };
  }
  if (externalKvAdapter) {
    return { durable: true, provider: externalKvAdapter.provider, warning: null };
  }
  return {
    durable: false,
    provider: "Ephemeral Local Disk",
    warning: "External KV not configured (UPSTASH_REDIS_REST_URL/TOKEN). Data may reset on container spin-down/redeploy.",
  };
}

const SYNC_RL = new Map<string, number[]>();
function checkSyncRateLimit(clientIp: string, maxPerMin = 15) {
  const ip = String(clientIp || "unknown").slice(0, 64);
  const now = Date.now();
  const cutoff = now - 60_000;
  const arr = (SYNC_RL.get(ip) || []).filter((t) => t > cutoff);
  if (arr.length >= maxPerMin) {
    throw new Error("RATE_LIMITED:Too many sync requests. Please wait a minute and retry.");
  }
  arr.push(now);
  SYNC_RL.set(ip, arr);
  if (SYNC_RL.size > 2000) {
    const oldest = SYNC_RL.keys().next().value;
    if (oldest) SYNC_RL.delete(oldest);
  }
}

function generateSecureSyncToken(): string {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function normalizeAndValidateSyncToken(raw: string | null | undefined): string | null {
  if (!raw) return null;
  const cleaned = String(raw).trim().replace(/[\s-]+/g, "");
  // Accept >= 32 hex chars (128+ bits) or >= 24 mixed URL-safe chars (~128+ bits)
  const isHex128 = /^[a-fA-F0-9]{32,128}$/.test(cleaned);
  const isHighEntropyStr = /^[A-Za-z0-9_]{24,128}$/.test(cleaned) && new Set(cleaned.toLowerCase()).size >= 8;
  if (!isHex128 && !isHighEntropyStr) return null;
  if (new Set(cleaned.toLowerCase()).size < 6) return null;
  return cleaned.toLowerCase();
}

async function handleSync(codeParam: string | null, method: string, bodyText?: string, clientIp = "unknown") {
  checkSyncRateLimit(clientIp, 15);
  await ensurePersistLoaded();
  const storage = getStorageStatus();
  if (method === "POST") {
    if (!bodyText || bodyText.length > 131_072) throw new Error("SYNC_ERROR:Sync request invalid.");
    let parsed: any;
    try { parsed = JSON.parse(bodyText); } catch { throw new Error("SYNC_ERROR:Sync request invalid."); }
    const rawInput = codeParam || parsed?.code || "";
    const token = rawInput ? normalizeAndValidateSyncToken(rawInput) : generateSecureSyncToken();
    if (!token) {
      throw new Error("SYNC_ERROR:Sync token must be at least 128 bits (32+ hex characters or 24+ random characters). Generate a secure token and retry.");
    }
    if (SYNC_STORE.size >= 500) {
      const oldestKey = SYNC_STORE.keys().next().value;
      if (oldestKey) SYNC_STORE.delete(oldestKey);
    }
    const holdings = Array.isArray(parsed?.holdings) ? parsed.holdings.slice(0, 120) : (Array.isArray(parsed?.activeTrades) ? parsed.activeTrades.slice(0, 120) : []);
    const alerts = Array.isArray(parsed?.alerts) ? parsed.alerts.slice(0, 60) : (Array.isArray(parsed?.alertRules) ? parsed.alertRules.slice(0, 60) : []);
    const payload = {
      holdings,
      activeTrades: holdings,
      watchlist: Array.isArray(parsed?.watchlist) ? parsed.watchlist.slice(0, 100) : [],
      alerts,
      alertRules: alerts,
      marginTxns: Array.isArray(parsed?.marginTxns) ? parsed.marginTxns.slice(0, 300) : [],
      dtJournal: Array.isArray(parsed?.dtJournal) ? parsed.dtJournal.slice(0, 200) : [],
      rebalanceTargets: parsed?.rebalanceTargets && typeof parsed.rebalanceTargets === "object" ? parsed.rebalanceTargets : null,
      craRoom: parsed?.craRoom && typeof parsed.craRoom === "object" ? parsed.craRoom : null,
      currency: parsed?.currency === "CAD" ? "CAD" : "USD",
      budget: Number(parsed?.budget) || 2500,
      notes: parsed?.notes && typeof parsed.notes === "object" ? parsed.notes : {},
      folders: Array.isArray(parsed?.folders) ? parsed.folders.slice(0, 20) : ["Long-Term", "Dividends", "Waiting for Dip"],
      folderMap: parsed?.folderMap && typeof parsed.folderMap === "object" ? parsed.folderMap : {},
      screenerPresets: Array.isArray(parsed?.screenerPresets) ? parsed.screenerPresets.slice(0, 20) : [],
      ntfyTopic: typeof parsed?.ntfyTopic === "string" ? parsed.ntfyTopic.trim().slice(0, 64) : "",
      savedAt: new Date().toISOString(),
    };
    SYNC_STORE.set(token, { ts: Date.now(), data: payload });
    await savePersistStore();
    await kvMirror(`mp:sync:${token}`, payload);
    return { ok: true, code: token, savedAt: payload.savedAt, persisted: true, storage };
  }
  const token = normalizeAndValidateSyncToken(codeParam);
  if (!token) throw new Error("SYNC_NOT_FOUND:Sync token invalid or unavailable.");
  let hit = SYNC_STORE.get(token);
  if (storage.durable || !hit) {
    const kvHit = await kvMirror(`mp:sync:${token}`);
    if (kvHit) {
      hit = { ts: Date.now(), data: kvHit };
      SYNC_STORE.set(token, hit);
    }
  }
  if (!hit) throw new Error("SYNC_NOT_FOUND:Sync token invalid or unavailable.");
  return { ok: true, data: hit.data, storage };
}

async function handleFx(bypass = false) {
  return fetchFxRate(bypass);
}

/** Historical USD/CAD FX lookup for a given YYYY-MM-DD date (24h SWR cache). Uses Bank of Canada Valet API with Yahoo CAD=X fallback. */
async function handleFxHistory(dateParam = "", bypass = false) {
  const m = String(dateParam || "").trim().match(/^(\d{4}-\d{2}-\d{2})$/);
  if (!m) return { ok: false, error: "Invalid date format (expected YYYY-MM-DD)" };
  const targetDate = m[1];
  const targetMs = Date.parse(`${targetDate}T12:00:00Z`);
  if (!Number.isFinite(targetMs)) return { ok: false, error: "Invalid calendar date" };
  const ck = `fx_hist_v1:${targetDate}`;
  return withSWR(ck, 86_400_000, bypass, async () => {
    const startDate = new Date(targetMs - 7 * 86_400_000).toISOString().slice(0, 10);
    // 1. Primary: Bank of Canada Valet API (official daily FXUSDCAD noon/closing rate)
    try {
      const u = `https://www.bankofcanada.ca/valet/observations/FXUSDCAD/json?start_date=${startDate}&end_date=${targetDate}`;
      const res = await fetch(u, { headers: { Accept: "application/json" }, signal: AbortSignal.timeout(5500) });
      if (res.ok) {
        const j: any = await res.json();
        const obs: any[] = Array.isArray(j?.observations) ? j.observations : [];
        for (let i = obs.length - 1; i >= 0; i--) {
          const v = Number(obs[i]?.FXUSDCAD?.v);
          if (Number.isFinite(v) && v > 0.5 && v < 3) {
            return {
              ok: true,
              requested_date: targetDate,
              effective_date: String(obs[i].d || targetDate),
              usd_cad: Number(v.toFixed(4)),
              source: "Bank of Canada Valet (FXUSDCAD)",
            };
          }
        }
      }
    } catch {}

    // 2. Fallback: Yahoo Finance CAD=X historical daily bar
    try {
      const p1 = Math.floor((targetMs - 10 * 86_400_000) / 1000);
      const p2 = Math.floor((targetMs + 86_400_000) / 1000);
      const u = `https://query1.finance.yahoo.com/v8/finance/chart/CAD=X?period1=${p1}&period2=${p2}&interval=1d`;
      const res = await fetch(u, { headers: { "User-Agent": YF_UA }, signal: AbortSignal.timeout(5500) });
      if (res.ok) {
        const j: any = await res.json();
        const r = j?.chart?.result?.[0];
        const ts: number[] = r?.timestamp || [];
        const closes: any[] = r?.indicators?.quote?.[0]?.close || [];
        for (let i = ts.length - 1; i >= 0; i--) {
          const dStr = new Date(ts[i] * 1000).toISOString().slice(0, 10);
          const v = Number(closes[i]);
          if (dStr <= targetDate && Number.isFinite(v) && v > 0.5 && v < 3) {
            return {
              ok: true,
              requested_date: targetDate,
              effective_date: dStr,
              usd_cad: Number(v.toFixed(4)),
              source: "Yahoo Finance CAD=X History",
            };
          }
        }
      }
    } catch {}

    return { ok: false, requested_date: targetDate, error: "Historical USD/CAD rate unavailable for this date; please enter manually." };
  });
}

const SECTOR_DEFS = "ETFS|ETFs & Index Funds|ETFs;TECH|Technology & AI|Tech & AI;FIN|Banks & Finance|Banks & Finance;ENERGY|Energy, Oil & Gas|Energy & Oil;HEALTH|Healthcare & Biotech|Healthcare;CONSUMER|Consumer & Retail|Consumer;IND|Industrials & Rail|Industrials;MAT|Gold, Mining & Materials|Gold & Mining;UTIL_REIT|Utilities, Telecom & REITs|Utilities & REITs".split(";").map((x) => { const [key, label, short] = x.split("|"); return { key, label, short }; });

const EXCH_UNIVERSE: Record<string, { label: string; note: string; sectors: Record<string, string> }> = {
  NASDAQ: {
    label: "NASDAQ", note: "US Tech, Growth & ETFs (USD)",
    sectors: {
      ETFS: "QQQ,QQQM,SOXX,SMH,TLT,BND,JEPQ,IBIT,VXUS,BNDX",
      TECH: "NVDA,AAPL,MSFT,GOOGL,META,AVGO,AMD,ADBE,CSCO,NFLX",
      FIN: "COIN,PYPL,HOOD,NDAQ,HBAN,CINF,ACGL,TROW,SOFI,IBKR",
      ENERGY: "FANG,BKR,APA,CHRD,VNOM,ENPH,FSLR,CEG,EXE,CLNE",
      HEALTH: "ISRG,AMGN,GILD,VRTX,REGN,DXCM,IDXX,BIIB,ILMN,MRNA",
      CONSUMER: "AMZN,COST,TSLA,PEP,SBUX,BKNG,MAR,MDLZ,MNST,ORLY",
      IND: "HON,CSX,CTAS,PCAR,ODFL,FAST,AXON,CPRT,VRSK,JBHT",
      MAT: "LIN,STLD,RGLD,IOSP,SSRM,USLM,HWKN,KALU,UFPI,CENX",
      UTIL_REIT: "AEP,EXC,XEL,LNT,EVRG,EQIX,SBAC,REG,GLPI,TMUS",
    },
  },
  TSX: {
    label: "Toronto (TSX)", note: "Canadian Blue-Chips & CAD ETFs",
    sectors: {
      ETFS: "XIU.TO,XIC.TO,VFV.TO,XEQT.TO,VEQT.TO,ZEB.TO,VDY.TO,XEI.TO,ZDV.TO,CASH.TO",
      TECH: "SHOP.TO,CSU.TO,CLS.TO,GIB-A.TO,OTEX.TO,DSG.TO,KXS.TO,LSPD.TO,BB.TO,ENGH.TO",
      FIN: "RY.TO,TD.TO,BMO.TO,BNS.TO,CM.TO,NA.TO,BN.TO,BAM.TO,MFC.TO,SLF.TO",
      ENERGY: "ENB.TO,CNQ.TO,SU.TO,TRP.TO,IMO.TO,CVE.TO,PPL.TO,TOU.TO,ARX.TO,KEY.TO",
      HEALTH: "SIA.TO,CSH-UN.TO,WELL.TO,DR.TO,BHC.TO,TLRY.TO,HLS.TO,EXE.TO,VHI.TO,GUD.TO",
      CONSUMER: "ATD.TO,L.TO,DOL.TO,QSR.TO,MRU.TO,EMP-A.TO,WN.TO,CTC-A.TO,GIL.TO,ATZ.TO",
      IND: "CNR.TO,CP.TO,WSP.TO,TFII.TO,TIH.TO,STN.TO,ATRL.TO,CAE.TO,BBD-B.TO,AC.TO",
      MAT: "AEM.TO,ABX.TO,FNV.TO,WPM.TO,K.TO,NTR.TO,TECK-B.TO,CCO.TO,AGI.TO,FM.TO",
      UTIL_REIT: "FTS.TO,EMA.TO,H.TO,CU.TO,T.TO,BCE.TO,RCI-B.TO,REI-UN.TO,CAR-UN.TO,SRU-UN.TO",
    },
  },
  NYSE: {
    label: "New York (NYSE)", note: "US Blue-Chips & ETFs (USD)",
    sectors: {
      ETFS: "SPY,VOO,VTI,IVV,DIA,IWM,XLF,XLE,GLD,SCHD",
      TECH: "TSM,ORCL,CRM,IBM,NOW,SAP,UBER,ANET,ACN,SNOW",
      FIN: "JPM,BRK-B,V,MA,BAC,GS,MS,WFC,AXP,BLK",
      ENERGY: "XOM,CVX,COP,SLB,EOG,OXY,MPC,PSX,VLO,KMI",
      HEALTH: "LLY,UNH,JNJ,ABBV,MRK,TMO,ABT,PFE,BMY,SYK",
      CONSUMER: "HD,PG,KO,MCD,LOW,NKE,TGT,TJX,PM,MO",
      IND: "GE,CAT,RTX,LMT,UNP,BA,DE,ETN,UPS,WM",
      MAT: "NEM,FCX,SCCO,APD,SHW,ECL,NUE,CLF,RIO,BHP",
      UTIL_REIT: "O,NEE,SO,DUK,PLD,AMT,PSA,VZ,T,SPG",
    },
  },
};

const secCache = new Map<string, { ts: number; data: any }>();

async function scanSectorSym(sym: string, ex: string, sec: string, bypass = false) {
  const ck = `${sym}|${ex}|${sec}`, hit = secCache.get(ck);
  if (!bypass && hit && Date.now() - hit.ts < 60000) return hit.data;
  const r2 = (n: number) => Math.round(n * 100) / 100;
  try {
    const row: any = await fetchYahooChartRaw(sym, "2y", "1d", true);
    const m = row?.meta, q = row?.indicators?.quote?.[0];
    const num = (a: any[]) => (a || []).filter((v) => typeof v === "number" && isFinite(v));
    const cl = num(q?.close), lo = num(q?.low);
    if (!m || cl.length < 20) return null;
    const px = typeof m.regularMarketPrice === "number" ? m.regularMarketPrice : cl[cl.length - 1];
    const prev = typeof m.previousClose === "number" && m.previousClose > 0 ? m.previousClose : (cl.length >= 2 ? cl[cl.length - 2] : px);
    const chg = typeof m.regularMarketChangePercent === "number" && isFinite(m.regularMarketChangePercent) ? m.regularMarketChangePercent : (prev > 0 ? ((px - prev) / prev) * 100 : 0);
    const avg = (a: number[]) => a.reduce((s, v) => s + v, 0) / a.length;
    const sma20 = avg(cl.slice(-20)), sma50 = avg(cl.slice(-Math.min(50, cl.length)));
    const rsi = wilderRsi(cl); // same Wilder RSI as analyze; cl>=20 so non-null
    const sup = Math.min(...(lo.length >= 20 ? lo : cl).slice(-20));
    const dSum = Object.values(row?.events?.dividends || {}).filter((d: any) => d?.amount > 0 && d.date >= Date.now() / 1000 - 31536000).reduce((s: number, d: any) => s + Number(d.amount || 0), 0);
    // No dividend events in the fetched window = yield unknown (null),
    // not a verified 0% (P1-29). It earns no yield points in the sector
    // score, and that is disclosed in the methodology text.
    const dy: number | null = px > 0 && dSum > 0 ? Math.min(25, r2((dSum / px) * 100)) : null;
    const risky = /^(TQQQ|SQQQ|SOXL|SOXS|UVXY|TSLL|NVDL|SPXL|SPXS|UPRO)$/.test(sym);
    // No free base: trend 50 + RSI timing 30 + dividend 10 + support 10 = 100.
    const sc = Math.round(
      (px > sma50 ? 30 : 0) + (px > sma20 ? 20 : 0) +
      (rsi != null && rsi < 33 ? 30 : rsi != null && rsi <= 54 ? 22 : rsi != null && rsi <= 72 ? 12 : 0) +
      (dy != null && dy >= 3.5 ? 10 : dy != null && dy >= 1.5 ? 5 : 0) +
      (sup > 0 && (px - sup) / sup < 0.045 ? 10 : 0)
    );
    const sig = risky ? "HIGH RISK" : rsi != null && rsi > 72 ? "WAIT FOR DIP" : sc >= 70 ? "BUY NOW" : sc >= 50 ? "BUY SLOWLY" : "HOLD";
    const bLo = r2(Math.min(px * 0.99, sup));
    const secObj = SECTOR_DEFS.find((s) => s.key === sec) || { key: sec, label: sec === "EM_STOCK" ? "Emerging Markets Equity" : SECTOR_DEFS[0].label, short: sec === "EM_STOCK" ? "EM Equity" : SECTOR_DEFS[0].short };
    const out = {
      symbol: sym, name: String(m.shortName || m.longName || sym), exchange: ex, sector: sec, sector_label: secObj.label,
      native_currency: isCaListedSym(sym) || m.currency === "CAD" ? "CAD" : "USD",
      price: r2(px), change_pct: r2(chg), rsi: rsi != null ? Math.round(rsi) : null, support_20d: r2(sup), buy_low: bLo,
      buy_high: Math.max(bLo, r2(Math.min(px, Math.max(bLo * 1.02, sma20 * 0.995)))),
      div_yield: dy, conviction_score: sc, sector_score: sc,
      sector_score_methodology: "Sector score (not the checklist Safety Score): trend 50 (price>50D SMA 30 + price>20D SMA 20) + RSI timing 30 (<33:30, <=54:22, <=72:12) + dividend yield 10 (>=3.5%:10, >=1.5%:5; unknown yield is null and earns 0) + near 20D support 10 (within 4.5%).",
      signal: sig,
      reason_plain: risky ? "Leveraged fund. Very risky, not for beginners." : `${secObj.short}: ${px > sma50 ? "uptrend" : "below 50D avg"}, ${rsi != null && rsi < 35 ? "on sale (low RSI)" : rsi != null && rsi > 70 ? "running hot" : "steady"}${dy != null && dy >= 2 ? ` + ${dy}%/yr` : ""}.`,
    };
    secCache.set(ck, { ts: Date.now(), data: out });
    pruneMap(secCache, 1200);
    return out;
  } catch {}
  return null;
}

async function handleSectorTop(exchange = "NASDAQ", sector = "TECH", sort = "score", q = "", limit = 10, bypass = false) {
  const exP = String(exchange || "NASDAQ").toUpperCase(), secP = String(sector || "TECH").toUpperCase();
  const sortP = String(sort || "score").toLowerCase(), query = String(q || "").trim().toLowerCase();
  const exKeys = exP === "ALL" ? ["NASDAQ", "TSX", "NYSE"] : [EXCH_UNIVERSE[exP] ? exP : "NASDAQ"];
  const hits = query && secP === "ALL" ? SECTOR_DEFS.filter((s) => s.label.toLowerCase().includes(query)).map((s) => s.key) : [];
  const secKeys = secP === "ALL" ? (hits.length ? hits.concat(SECTOR_DEFS.map((s) => s.key).filter((k) => !hits.includes(k))) : SECTOR_DEFS.map((s) => s.key)) : [SECTOR_DEFS.some((s) => s.key === secP) ? secP : "ETFS"];
  const per = secP === "ALL" ? (hits.length ? 8 : exKeys.length > 1 ? 2 : 3) : 20;
  const targets: { sym: string; ex: string; sec: string }[] = [], seen = new Set<string>();
  for (const ek of exKeys) for (const sk of secKeys) {
    const syms = (EXCH_UNIVERSE[ek].sectors[sk] || "").split(",").filter(Boolean);
    for (const s of (query ? syms.filter((x) => x.toLowerCase().includes(query)).concat(syms).slice(0, secP === "ALL" ? 4 : 20) : syms.slice(0, per))) {
      if (!seen.has(s)) { seen.add(s); targets.push({ sym: s, ex: ek, sec: sk }); }
    }
  }
  if (query && /^[a-z0-9.-]{1,10}$/i.test(query) && !seen.has(query.toUpperCase())) targets.unshift({ sym: query.toUpperCase(), ex: query.toUpperCase().endsWith(".TO") ? "TSX" : exKeys[0], sec: secKeys[0] });
  const fx = await handleFx(bypass), capped = targets.slice(0, 42), scanned: any[] = [];
  for (let i = 0; i < capped.length; i += 14) for (const it of await Promise.all(capped.slice(i, i + 14).map((t) => scanSectorSym(t.sym, t.ex, t.sec, bypass)))) if (it) scanned.push(it);
  const filtered = query ? scanned.filter((it) => `${it.symbol} ${it.name} ${it.sector_label} ${it.exchange} ${it.reason_plain}`.toLowerCase().includes(query)) : scanned;
  filtered.sort((a, b) => sortP === "dividend" ? ((b.div_yield ?? -999) - (a.div_yield ?? -999)) || ((b.conviction_score ?? -1) - (a.conviction_score ?? -1)) : sortP === "dip" ? ((a.rsi ?? 999) - (b.rsi ?? 999)) || ((b.conviction_score ?? -1) - (a.conviction_score ?? -1)) : sortP === "gainers" ? ((b.change_pct ?? -999) - (a.change_pct ?? -999)) || ((b.conviction_score ?? -1) - (a.conviction_score ?? -1)) : ((b.conviction_score ?? -1) - (a.conviction_score ?? -1)) || ((b.change_pct ?? -999) - (a.change_pct ?? -999)));
  const maxOut = Math.max(1, Math.min(30, Number(limit) || (exKeys.length === 1 && secKeys.length === 1 ? 10 : 24)));
  return {
    updated_at: new Date().toISOString(), fx, exchange: exP, sector: secP, sort: sortP,
    score_methodology: "Sector score (not the checklist Safety Score): trend 50 (price>50D SMA 30 + price>20D SMA 20) + Wilder RSI timing 30 (<33:30, <=54:22, <=72:12) + dividend yield 10 (>=3.5%:10, >=1.5%:5; unknown yield is null and earns 0) + near 20D support 10 (within 4.5%).",
    categories: SECTOR_DEFS.map((s) => ({ ...s, count: exKeys.reduce((sum, ek) => sum + (EXCH_UNIVERSE[ek].sectors[s.key]?.split(",").filter(Boolean).length || 0), 0) })),
    items: filtered.slice(0, maxOut),
  };
}

const searchCache = new Map<string, { ts: number; data: any }>();
const SEC_KW: Record<string, string> = {
  ETFS: "etf index fund basket vanguard ishares qqq spy vfv",
  TECH: "tech technology ai chip semiconductor software cloud",
  FIN: "bank banks finance financial insurance card payment",
  ENERGY: "energy oil gas pipeline power solar",
  HEALTH: "health healthcare pharma biotech medical drug",
  CONSUMER: "consumer retail food grocery auto",
  IND: "industrial industrials rail defense aerospace",
  MAT: "gold mining materials silver copper steel",
  UTIL_REIT: "utility utilities reit telecom wireless dividend",
};
const CURATED_SYM: Record<string, { ex: string; sec: string; secLabel: string }> = {};
for (const ek of Object.keys(EXCH_UNIVERSE)) {
  for (const sk of Object.keys(EXCH_UNIVERSE[ek].sectors)) {
    const sl = SECTOR_DEFS.find((s) => s.key === sk)?.short || sk;
    for (const sym of EXCH_UNIVERSE[ek].sectors[sk].split(",").filter(Boolean)) CURATED_SYM[sym] = { ex: ek, sec: sk, secLabel: sl };
  }
}

async function handleSearch(qParam = "") {
  const q = String(qParam || "").trim(), ql = q.toLowerCase();
  const sectors = SECTOR_DEFS.filter((s) => !ql || `${s.key} ${s.short} ${s.label} ${SEC_KW[s.key] || ""}`.toLowerCase().includes(ql)).map((s) => ({
    key: s.key, short: s.short, label: s.label,
    count: Object.keys(EXCH_UNIVERSE).reduce((sum, ek) => sum + (EXCH_UNIVERSE[ek].sectors[s.key]?.split(",").filter(Boolean).length || 0), 0),
  }));
  if (!ql) {
    return {
      q: "", sectors,
      quotes: [
        { symbol: "NVDA", name: "NVIDIA Corporation", exchange: "NASDAQ", type: "EQUITY", sector: "Tech & AI" },
        { symbol: "AAPL", name: "Apple Inc.", exchange: "NASDAQ", type: "EQUITY", sector: "Tech & AI" },
        { symbol: "RY.TO", name: "Royal Bank of Canada", exchange: "TSX", type: "EQUITY", sector: "Banks & Finance" },
        { symbol: "ENB.TO", name: "Enbridge Inc.", exchange: "TSX", type: "EQUITY", sector: "Energy & Oil" },
        { symbol: "VFV.TO", name: "Vanguard S&P 500 Index ETF", exchange: "TSX", type: "ETF", sector: "ETFs" },
        { symbol: "BTC-USD", name: "Bitcoin USD", exchange: "Crypto", type: "CRYPTOCURRENCY", sector: "Crypto" },
      ],
    };
  }
  const hit = searchCache.get(ql);
  if (hit && Date.now() - hit.ts < 300000) return { q, sectors, quotes: hit.data };
  let quotes: any[] = [];
  let fetchOk = false;
  try {
    const res = await fetch(`https://query1.finance.yahoo.com/v1/finance/search?q=${encodeURIComponent(q)}&quotesCount=8&newsCount=0`, {
      headers: { "User-Agent": "Mozilla/5.0" },
      signal: AbortSignal.timeout(4000),
    });
    if (res.ok) {
      fetchOk = true;
      const j: any = await res.json();
      quotes = (j?.quotes || [])
        .filter((x: any) => x?.symbol && /^(EQUITY|ETF|CRYPTOCURRENCY|FUTURE|INDEX)$/.test(String(x.quoteType || "")))
        .slice(0, 8)
        .map((x: any) => {
          const sym = String(x.symbol), cur = CURATED_SYM[sym];
          return {
            symbol: sym,
            name: String(x.longname || x.shortname || sym),
            exchange: cur?.ex || String(x.exchDisp || x.exchange || ""),
            type: String(x.quoteType || "EQUITY"),
            sector: cur?.secLabel || String(x.sectorDisp || x.sector || ""),
          };
        });
    }
  } catch {}
  if (fetchOk) {
    searchCache.set(ql, { ts: Date.now(), data: quotes });
    pruneMap(searchCache, 500);
  }
  return { q, sectors, quotes };
}

const EM_REGIONS: Record<string, { label: string; badge: string; tip: string; risk: string; etfs: { sym: string; why: string }[]; stocks: { sym: string; why: string }[] }> = {
  BROAD_EM: {
    label: "Broad Emerging Markets", badge: "All-in-One",
    tip: "Easiest starter exposure: one ETF holds 1,000+ companies across India, Taiwan, China, Korea, and Brazil.",
    risk: "Swings more than S&P 500; currency shifts vs USD/CAD affect returns.",
    etfs: [
      { sym: "VWO", why: "Vanguard EM ETF (fee not shown — check current MER/expense ratio with the issuer; no static fee claim)" },
      { sym: "IEMG", why: "iShares Core MSCI Emerging Markets ETF" },
      { sym: "EEM", why: "Most liquid EM benchmark ETF" },
      { sym: "XEM.TO", why: "Canadian-listed CAD Emerging Markets ETF (TSX)" },
      { sym: "ZEM.TO", why: "BMO MSCI Emerging Markets Index ETF (TSX)" },
    ],
    stocks: [],
  },
  INDIA: {
    label: "India", badge: "Fastest Major Growth",
    tip: "Strong domestic banking, IT outsourcing, and digital consumer growth.",
    risk: "Higher valuations; Indian rupee sensitivity.",
    etfs: [
      { sym: "INDA", why: "iShares MSCI India Large-Cap ETF" },
      { sym: "SMIN", why: "iShares India Small-Cap Growth ETF" },
      { sym: "EPI", why: "WisdomTree India Earnings ETF" },
      { sym: "XID.TO", why: "iShares India Index ETF in CAD (TSX)" },
    ],
    stocks: [
      { sym: "HDB", why: "HDFC Bank — India's largest private bank (ADR)" },
      { sym: "IBN", why: "ICICI Bank — fast-growing retail & corporate bank (ADR)" },
      { sym: "INFY", why: "Infosys — global IT & AI services leader + dividend" },
      { sym: "RDY", why: "Dr. Reddy's Labs — major pharma exporter (ADR)" },
    ],
  },
  CHINA: {
    label: "China & Hong Kong", badge: "Deep Value / Stimulus",
    tip: "Cheap valuations and big tech buybacks; sensitive to Beijing stimulus news.",
    risk: "Policy/tariff headlines can cause sharp 5-10% swings.",
    etfs: [
      { sym: "MCHI", why: "Broad iShares MSCI China ETF" },
      { sym: "KWEB", why: "China Internet & E-Commerce ETF" },
      { sym: "FXI", why: "China Large-Cap 50 ETF" },
      { sym: "XCH.TO", why: "iShares China Index ETF in CAD (TSX)" },
    ],
    stocks: [
      { sym: "BABA", why: "Alibaba — e-commerce + cloud, big buybacks (ADR)" },
      { sym: "PDD", why: "PDD Holdings (Temu/Pinduoduo) — rapid growth" },
      { sym: "JD", why: "JD.com — logistics & retail value play (ADR)" },
      { sym: "BIDU", why: "Baidu — search, cloud & autonomous driving (ADR)" },
    ],
  },
  TAIWAN_KR: {
    label: "Taiwan & South Korea", badge: "AI Chips & Memory",
    tip: "Backbone of global AI chips, foundries, and memory semiconductors.",
    risk: "Semiconductor cycle & geopolitical headlines.",
    etfs: [
      { sym: "EWT", why: "iShares MSCI Taiwan ETF (heavy TSMC weight)" },
      { sym: "EWY", why: "iShares MSCI South Korea ETF (Samsung/SK Hynix)" },
      { sym: "SMH", why: "Global Semiconductor ETF w/ major Taiwan exposure" },
    ],
    stocks: [
      { sym: "TSM", why: "TSMC — world's #1 AI chip manufacturer (ADR)" },
      { sym: "UMC", why: "United Microelectronics — high-dividend chip foundry" },
      { sym: "ASX", why: "ASE Technology — global chip packaging leader" },
      { sym: "KB", why: "KB Financial — top Korean bank w/ dividend (ADR)" },
    ],
  },
  BRAZIL: {
    label: "Brazil", badge: "High Dividends & Commodities",
    tip: "Resource-rich economy (oil, iron ore, agriculture) with high dividend yields.",
    risk: "Real currency swings & local interest-rate shifts.",
    etfs: [
      { sym: "EWZ", why: "iShares MSCI Brazil ETF — high dividend yield" },
      { sym: "EWZS", why: "iShares MSCI Brazil Small-Cap ETF" },
    ],
    stocks: [
      { sym: "NU", why: "Nu Holdings (Nubank) — massive Latin fintech growth" },
      { sym: "VALE", why: "Vale — global iron ore & copper giant + big dividend" },
      { sym: "PBR", why: "Petrobras — major oil producer with high yield (ADR)" },
      { sym: "ITUB", why: "Itau Unibanco — Brazil's largest private bank (ADR)" },
    ],
  },
  LATAM_SEA: {
    label: "Latin America & Southeast Asia", badge: "Nearshoring & Young Demographics",
    tip: "Supply-chain winners (Mexico) and fast-growing digital economies (SEA).",
    risk: "Smaller market liquidity; US trade policy sensitivity.",
    etfs: [
      { sym: "EWW", why: "iShares MSCI Mexico ETF — nearshoring beneficiary" },
      { sym: "ILF", why: "iShares Latin America 40 ETF" },
      { sym: "THD", why: "iShares MSCI Thailand ETF" },
      { sym: "EIDO", why: "iShares MSCI Indonesia ETF" },
    ],
    stocks: [
      { sym: "MELI", why: "MercadoLibre — Latin America's Amazon + fintech" },
      { sym: "SE", why: "Sea Limited — Southeast Asia e-commerce & gaming" },
      { sym: "GRAB", why: "Grab Holdings — Southeast Asia super-app" },
      { sym: "AMX", why: "America Movil — LatAm telecom giant (ADR)" },
    ],
  },
};

async function handleEmergingMarkets(region = "ALL", assetType = "ALL", sort = "score", q = "", bypass = false) {
  const regP = String(region || "ALL").toUpperCase();
  const typeP = String(assetType || "ALL").toUpperCase();
  const sortP = String(sort || "score").toLowerCase();
  const ql = String(q || "").trim().toLowerCase();
  const regKeys = regP !== "ALL" && EM_REGIONS[regP] ? [regP] : Object.keys(EM_REGIONS);
  const targets: { sym: string; reg: string; regLabel: string; kind: "ETF" | "STOCK"; why: string }[] = [];
  const seen = new Set<string>();
  for (const rk of regKeys) {
    const r = EM_REGIONS[rk];
    if (typeP === "ALL" || typeP === "ETF") {
      for (const e of r.etfs) if (!seen.has(e.sym)) { seen.add(e.sym); targets.push({ sym: e.sym, reg: rk, regLabel: r.label, kind: "ETF", why: e.why }); }
    }
    if (typeP === "ALL" || typeP === "STOCK") {
      for (const s of r.stocks) if (!seen.has(s.sym)) { seen.add(s.sym); targets.push({ sym: s.sym, reg: rk, regLabel: r.label, kind: "STOCK", why: s.why }); }
    }
  }
  const fx = await handleFx(bypass);
  const scanned: any[] = [];
  for (let i = 0; i < targets.length; i += 12) {
    const batch = targets.slice(i, i + 12);
    const res = await Promise.all(batch.map(async (t) => {
      const it = await scanSectorSym(t.sym, t.regLabel, t.kind === "ETF" ? "ETFS" : "EM_STOCK", bypass);
      if (!it) return null;
      return { ...it, em_region: t.reg, em_region_label: t.regLabel, asset_kind: t.kind, exposure_note: t.why };
    }));
    for (const r of res) if (r) scanned.push(r);
  }
  const filtered = ql ? scanned.filter((it) => `${it.symbol} ${it.name} ${it.em_region_label} ${it.exposure_note} ${it.asset_kind}`.toLowerCase().includes(ql)) : scanned;
  filtered.sort((a, b) => sortP === "dividend" ? ((b.div_yield ?? -999) - (a.div_yield ?? -999)) || ((b.conviction_score ?? -1) - (a.conviction_score ?? -1)) : sortP === "dip" ? ((a.rsi ?? 999) - (b.rsi ?? 999)) || ((b.conviction_score ?? -1) - (a.conviction_score ?? -1)) : sortP === "gainers" ? ((b.change_pct ?? -999) - (a.change_pct ?? -999)) || ((b.conviction_score ?? -1) - (a.conviction_score ?? -1)) : ((b.conviction_score ?? -1) - (a.conviction_score ?? -1)) || ((b.change_pct ?? -999) - (a.change_pct ?? -999)));
  return {
    updated_at: new Date().toISOString(), fx, region: regP, assetType: typeP,
    methodology_note: "EM rows reuse the sector scanner score (trend/RSI/yield/support — not the Safety/checklist score). Exposure notes are static descriptions; no static fee/MER claims are shown — verify current fees with the issuer.",
    regions: Object.entries(EM_REGIONS).map(([key, v]) => ({ key, label: v.label, badge: v.badge, tip: v.tip, risk: v.risk, count: v.etfs.length + v.stocks.length })),
    items: filtered,
  };
}

interface MultiBaggerSeed {
  sym: string;
  tier: "2X" | "3X" | "100X";
  theme: string;
  catalyst: string;
  mcapBucket: string;
}

const MULTIBAGGER_UNIVERSE: MultiBaggerSeed[] = [
  // 2X Tier: High-Conviction Compounders (2-5 Yr Horizon)
  { sym: "NVDA", tier: "2X", theme: "AI Compute Monopoly", catalyst: "Blackwell & Rubin AI data-center supercycle + sovereign AI demand", mcapBucket: "Mega Cap" },
  { sym: "AVGO", tier: "2X", theme: "Custom AI Silicon & Cloud", catalyst: "Hyperscaler custom XPU AI accelerators + high-margin VMware software", mcapBucket: "Mega Cap" },
  { sym: "META", tier: "2X", theme: "AI Advertising & Social", catalyst: "3.3B daily users + Llama AI ad ranking driving higher conversions", mcapBucket: "Mega Cap" },
  { sym: "AMZN", tier: "2X", theme: "AWS Cloud + Robotics", catalyst: "AWS AI cloud re-acceleration + warehouse robotics boosting retail margins", mcapBucket: "Mega Cap" },
  { sym: "TSM", tier: "2X", theme: "Global AI Chip Foundry", catalyst: "CoWoS advanced packaging bottleneck + 2nm node pricing power", mcapBucket: "Mega Cap" },
  { sym: "SHOP.TO", tier: "2X", theme: "Global E-Commerce OS (TSX)", catalyst: "Enterprise retail migration, B2B checkout & Shop Pay fintech expansion", mcapBucket: "Large Cap (CAD)" },
  { sym: "ANET", tier: "2X", theme: "AI Data Center Networking", catalyst: "Ultra-fast 800G Ethernet switching replacing legacy cluster fabrics", mcapBucket: "Large Cap" },
  { sym: "MELI", tier: "2X", theme: "LatAm E-Commerce & Fintech", catalyst: "Mercado Pago digital banking + dominant logistics across Brazil & Mexico", mcapBucket: "Large Cap" },
  { sym: "NFLX", tier: "2X", theme: "Global Streaming & Live Ads", catalyst: "Ad-supported tier scaling + live sports events & password-sharing monetization", mcapBucket: "Large Cap" },
  { sym: "BTC-USD", tier: "2X", theme: "Digital Gold & Institutional ETFs", catalyst: "Fixed 21M supply + spot ETF inflows & corporate/sovereign treasury adoption", mcapBucket: "Crypto Major" },

  // 3X Tier: High-Growth Disruptors (3-6 Yr Horizon)
  { sym: "PLTR", tier: "3X", theme: "Enterprise & Defense AI OS", catalyst: "Rapid US commercial AIP bootcamps + high-margin defense software contracts", mcapBucket: "Large Cap Growth" },
  { sym: "APP", tier: "3X", theme: "AI Ad-Tech Engine", catalyst: "AXON 2.0 machine-learning ad engine expanding into e-commerce with 70%+ margins", mcapBucket: "Large Cap Growth" },
  { sym: "CRWD", tier: "3X", theme: "AI Cybersecurity Platform", catalyst: "Charlotte AI security consolidation across 28+ cloud falcon modules", mcapBucket: "Large Cap Growth" },
  { sym: "AMD", tier: "3X", theme: "AI GPUs & Server CPUs", catalyst: "Instinct MI325/MI350/MI400 AI accelerator ramp + EPYC server market share gains", mcapBucket: "Large Cap Growth" },
  { sym: "ARM", tier: "3X", theme: "AI Edge & Cloud Architecture", catalyst: "Armv9 double royalty rates + cloud data center & AI smartphone adoption", mcapBucket: "Large Cap Growth" },
  { sym: "NU", tier: "3X", theme: "Digital Banking Hypergrowth", catalyst: "100M+ customers across Brazil, Mexico & Colombia with low cost-to-serve", mcapBucket: "Mid/Large Cap" },
  { sym: "SE", tier: "3X", theme: "Southeast Asia Super-Ecosystem", catalyst: "Shopee e-commerce profitability + SeaMoney digital credit & Garena gaming", mcapBucket: "Mid/Large Cap" },
  { sym: "HIMS", tier: "3X", theme: "Personalized Digital Healthcare", catalyst: "2M+ recurring subscribers across dermatology, weight-loss & personalized care", mcapBucket: "Mid Cap Growth" },
  { sym: "SOFI", tier: "3X", theme: "Next-Gen Digital Bank", catalyst: "Rapid member growth, GAAP profitability & financial services fee expansion", mcapBucket: "Mid Cap Growth" },
  { sym: "VST", tier: "3X", theme: "Nuclear & AI Baseload Power", catalyst: "24/7 zero-carbon nuclear & gas power fleets supplying hyperscale AI data centers", mcapBucket: "Mid/Large Cap" },
  { sym: "HOOD", tier: "3X", theme: "Retail Brokerage & Crypto Super-App", catalyst: "24-hour equities, index options, Gold subscribers & international expansion", mcapBucket: "Mid/Large Cap" },
  { sym: "SOL-USD", tier: "3X", theme: "High-Speed L1 Blockchain", catalyst: "Firedancer upgrade, low-fee DeFi/payments volume & developer adoption", mcapBucket: "Crypto Growth" },

  // 100X Tier: 10x-100x Asymmetric Moonshots (5-12+ Yr Venture Horizon)
  { sym: "RKLB", tier: "100X", theme: "Orbital Launch & Space Systems", catalyst: "Electron #2 global launch frequency + medium-lift Neutron rocket & satellite constellations", mcapBucket: "Small/Mid Cap Moonshot" },
  { sym: "ASTS", tier: "100X", theme: "Space-Based Cellular Broadband", catalyst: "Direct-to-smartphone 5G satellite constellation backed by AT&T, Verizon & Vodafone", mcapBucket: "Small/Mid Cap Moonshot" },
  { sym: "IONQ", tier: "100X", theme: "Trapped-Ion Quantum Computing", catalyst: "Enterprise & defense quantum networking + Tempo/Forte enterprise rack deployments", mcapBucket: "Small/Mid Cap Moonshot" },
  { sym: "OKLO", tier: "100X", theme: "Next-Gen Fast Fission Micro-Reactors", catalyst: "Aurora compact nuclear powerhouses built directly for AI data center campuses", mcapBucket: "Small Cap Moonshot" },
  { sym: "SMR", tier: "100X", theme: "Small Modular Nuclear Reactors", catalyst: "First NRC-certified SMR design targeting data center & industrial clean baseload", mcapBucket: "Small Cap Moonshot" },
  { sym: "SOUN", tier: "100X", theme: "Conversational Voice AI", catalyst: "Voice AI embedded in automakers, drive-thru restaurants & enterprise customer agents", mcapBucket: "Small Cap Moonshot" },
  { sym: "JOBY", tier: "100X", theme: "Electric Air Taxis (eVTOL)", catalyst: "FAA certification progress, Toyota manufacturing partnership & Dubai/US air-taxi launch", mcapBucket: "Small/Mid Cap Moonshot" },
  { sym: "ACHR", tier: "100X", theme: "Urban Air Mobility & Defense eVTOL", catalyst: "Midnight eVTOL aircraft + Stellantis production backing & Anduril defense partnership", mcapBucket: "Small Cap Moonshot" },
  { sym: "CRSP", tier: "100X", theme: "CRISPR Gene-Editing Medicine", catalyst: "Commercial rollout of Casgevy + in-vivo gene-editing pipeline for cardiovascular & oncology", mcapBucket: "Small/Mid Cap Biotech" },
  { sym: "RXRX", tier: "100X", theme: "AI Supercomputer Drug Discovery", catalyst: "NVIDIA-backed BioHive-2 phenomics platform decoding biology for pharma partnerships", mcapBucket: "Small Cap AI Biotech" },
  { sym: "RGTI", tier: "100X", theme: "Superconducting Quantum Chips", catalyst: "Ankaa-3 modular quantum processor architecture & national lab research contracts", mcapBucket: "Small Cap Moonshot" },
  { sym: "LINK-USD", tier: "100X", theme: "Global Bank Tokenization & Oracles", catalyst: "CCIP cross-chain standard connecting SWIFT, global banks & tokenized real-world assets", mcapBucket: "Crypto Infrastructure" },
];

const mbCache = new Map<string, { ts: number; data: any }>();

async function scanMultiBaggerSym(seed: MultiBaggerSeed, bypass = false) {
  const sym = normSymInput(seed.sym);
  const ck = `mb:${sym}:${seed.tier}`;
  const hit = mbCache.get(ck);
  if (!bypass && hit && Date.now() - hit.ts < 60_000) return hit.data;
  const r2 = (n: number) => Math.round(n * 100) / 100;

  try {
    const isCa = isCaListedSym(sym);
    const logMb = (op: string) => (e: any) => { console.warn(`[MultiBagger:${sym}] ${op} failed:`, e?.message || e); return null; };
    const [row, yq]: any[] = await Promise.all([
      fetchYahooChartRaw(sym, "2y", "1d", true),
      fetchYahooQuoteSummary(sym, bypass).catch(logMb("quote_summary")),
    ]);
    const [nqFin, yfts] = (!yq && !sym.endsWith("-USD"))
      ? await Promise.all([
          !isCa ? fetchNasdaqFundamentals(sym, bypass).catch(logMb("nasdaq_fundamentals")) : Promise.resolve(null),
          fetchYahooFinancialsTimeseries(sym, bypass).catch(logMb("timeseries")),
        ])
      : [null, null];
    const m = row?.meta, q = row?.indicators?.quote?.[0], tsArr: any[] = row?.timestamp || [];
    const sub = normalizeYahooSubunit(m?.currency);
    const divScale = sub.div;
    const cl: number[] = [], hi: number[] = [], lo: number[] = [], clTs: number[] = [];
    for (let i = 0; i < (q?.close?.length || 0); i++) {
      const cRaw = q.close[i];
      if (typeof cRaw !== "number" || !isFinite(cRaw)) continue;
      const cVal = cRaw / divScale;
      cl.push(cVal);
      if (typeof tsArr[i] === "number" && isFinite(tsArr[i])) clTs.push(tsArr[i]);
      const hRaw = q.high?.[i], lRaw = q.low?.[i];
      hi.push(typeof hRaw === "number" && isFinite(hRaw) ? hRaw / divScale : cVal);
      lo.push(typeof lRaw === "number" && isFinite(lRaw) ? lRaw / divScale : cVal);
    }
    if (!m || cl.length < 20) return null;

    const px = typeof m.regularMarketPrice === "number" && m.regularMarketPrice > 0 ? m.regularMarketPrice / divScale : cl[cl.length - 1];
    const mbNativeCur = sub.currency || (isCa ? "CAD" : "USD");
    const tsFin = yfts ? deriveFundamentalsFromTimeseries(yfts, px, mbNativeCur, null) : null;
    const prev = typeof m.previousClose === "number" && m.previousClose > 0 ? m.previousClose / divScale : (cl.length >= 2 ? cl[cl.length - 2] : null);
    const chg: number | null = typeof m.regularMarketChangePercent === "number" && isFinite(m.regularMarketChangePercent)
      ? m.regularMarketChangePercent
      : (prev != null && prev > 0 ? ((px - prev) / prev) * 100 : null);

    const avg = (a: number[]) => a.reduce((s, v) => s + v, 0) / a.length;
    const sma20 = cl.length >= 20 ? avg(cl.slice(-20)) : null;
    const sma50 = cl.length >= 50 ? avg(cl.slice(-50)) : null;
    const sma200 = cl.length >= 200 ? avg(cl.slice(-200)) : null;

    const rsi = wilderRsi(cl); // same Wilder RSI as analyze, unclamped (flat=50, all-gains=100)
    const sup = Math.min(...lo.slice(-20));
    const slice1y = cl.slice(-Math.min(252, cl.length));
    const high52w = Math.max(...hi.slice(-Math.min(252, hi.length)), px);
    const low52w = Math.min(...lo.slice(-Math.min(252, lo.length)), px);
    const discountFromHighPct = high52w > 0 ? Math.max(0, r2(((high52w - px) / high52w) * 100)) : 0;

    const px1yAgo = slice1y[0] ?? null;
    const ret1yPct = px1yAgo != null && px1yAgo > 0 ? r2(((px - px1yAgo) / px1yAgo) * 100) : null;
    const pxStart = cl[0] || px;
    const calSpanDays = clTs.length >= 2 ? Math.max(1, (clTs[clTs.length - 1] - clTs[0]) / 86_400) : 0;
    const yrsSpan = calSpanDays > 0 ? Math.max(0.5, calSpanDays / 365.25) : Math.max(0.5, cl.length / 252);
    const histTotalMultiple = pxStart > 0 ? px / pxStart : 1;
    const histCagrPct = histTotalMultiple > 0 ? r2((Math.pow(histTotalMultiple, 1 / yrsSpan) - 1) * 100) : null;
    // Trailing-365-day dividend yield (was a 370-day window, P1-23).
    const hasDivEvents = row?.events?.dividends != null;
    const dSum = Object.values(row?.events?.dividends || {}).filter((d: any) => d?.amount > 0 && d.date >= Date.now() / 1000 - 365 * 86400).reduce((s: number, d: any) => s + Number(d.amount || 0), 0);
    const liveDivY: number | null = px > 0 && hasDivEvents ? r2((dSum / px) * 100) : (yq?.dividend_yield_pct ?? null);

    const liveRevG = yq?.revenue_growth_pct ?? nqFin?.revenue_growth_pct ?? tsFin?.revenue_growth_pct ?? null; // signed, unclamped
    // No seed/hardcoded CAGR, no tier floors. Projected CAGR is not invented:
    // scenario years below use only realized chart CAGR, labelled as such.
    const blendedCagr: number | null = null;

    // Honest buy zone (P1-23): within 5% above the 20-day support low.
    // The old zone (high up to 1.01x price / SMA20, or RSI<42, or >=15%
    // discount) was near-always true.
    const dec = px < 2 ? 4 : 2;
    const bLo = Number(sup.toFixed(dec));
    const bHi = Number((sup * 1.05).toFixed(dec));
    const inBuyZone = px <= bHi;

    // Score from real inputs only, no free base. Growth component (22/70)
    // requires live revenue growth; without it coverage is 69% -> null score.
    const trendPts = (sma200 != null && px > sma200 ? 12 : 0) + (sma50 != null && px > sma50 ? 8 : 0);
    const dipPts: number | null = rsi == null ? null : rsi < 38 ? 16 : rsi <= 55 ? 12 : rsi > 74 ? 0 : 5;
    const discountPts = discountFromHighPct >= 20 ? 12 : discountFromHighPct >= 10 ? 8 : 0;
    const growthPts = liveRevG == null ? null : liveRevG >= 40 ? 22 : liveRevG >= 28 ? 18 : liveRevG >= 15 ? 12 : liveRevG >= 0 ? 6 : 0;
    const mbCoverage = Math.round((((growthPts != null ? 22 : 0) + (dipPts != null ? 16 : 0) + 20 + 12) / 70) * 100);
    const mbScore: number | null = growthPts == null || dipPts == null ? null : Math.round(((trendPts + dipPts + discountPts + growthPts) / 70) * 100);

    const fmtTarget = (mult: number) => Number((px * mult).toFixed(dec));
    const calcYrs = (mult: number) => histCagrPct != null && histCagrPct > 0 ? Number((Math.log(mult) / Math.log(1 + histCagrPct / 100)).toFixed(1)) : null;

    const signal = rsi != null && rsi < 38
      ? "OVERSOLD SUPPORT"
      : inBuyZone
      ? "IN SUPPORT RANGE (within 5% of 20D support)"
      : rsi != null && rsi > 72
      ? "EXTENDED / OVERBOUGHT"
      : "NEUTRAL TREND";

    const riskLevel = seed.tier === "2X"
      ? "MODERATE (LARGE-CAP COMPOUNDER)"
      : seed.tier === "3X"
      ? "ELEVATED (HIGH-GROWTH VOLATILE)"
      : "HIGH RISK (EARLY-STAGE SPECULATIVE)";

    const out = {
      symbol: sym,
      name: DISPLAY_NAMES[sym] || String(m.shortName || m.longName || sym),
      tier: seed.tier,
      tier_label: seed.tier === "2X" ? "2x Compounder" : seed.tier === "3X" ? "3x High-Growth" : "Early-Stage Speculative Growth",
      theme: seed.theme,
      catalyst: seed.catalyst,
      mcap_bucket: seed.mcapBucket,
      native_currency: mbNativeCur,
      price: Number(px.toFixed(dec)),
      change_pct: chg != null ? r2(chg) : null,
      rsi: rsi != null ? Math.round(rsi) : null,
      high_52w: Number(high52w.toFixed(dec)),
      low_52w: Number(low52w.toFixed(dec)),
      discount_from_high_pct: discountFromHighPct,
      return_1y_pct: ret1yPct,
      hist_cagr_pct: histCagrPct,
      hist_cagr_years: Number(yrsSpan.toFixed(1)),
      scenario_basis: histCagrPct != null && histCagrPct > 0 ? `Hypothetical: repeats realized ${histCagrPct}%/yr growth over past ~${yrsSpan.toFixed(1)}y chart — not a forecast` : "Insufficient data: no positive realized chart growth to repeat",
      proj_cagr_pct: blendedCagr,
      score_coverage_pct: mbCoverage,
      support_20d: Number(sup.toFixed(dec)),
      buy_low: bLo,
      buy_high: bHi,
      in_buy_zone: inBuyZone,
      buy_zone_basis: "Price within 5% above the 20-day support low (buy_low = 20D low, buy_high = 20D low x 1.05)",
      rsi_basis: "Wilder RSI(14), unclamped (flat = 50, all gains = 100, all losses = 0); null until 15 closes",
      multibagger_score: mbScore,
      conviction_score: mbScore,
      signal,
      risk_level: riskLevel,
      div_yield: liveDivY,
      div_yield_basis: hasDivEvents ? "Dividends with ex-dates in the trailing 365 days / current price" : (yq?.dividend_yield_pct != null ? "Yahoo QuoteSummary dividend yield (trailing)" : "Unavailable — no dividend events/Yahoo yield"),
      revenue_growth_pct: liveRevG,
      analyst_target: resolveAnalystConsensus({ symbol: sym, nativeCurrency: mbNativeCur, yq, price: px }).target_mean,
      verified_source: yq ? "Yahoo Finance Chart & QuoteSummary" : nqFin ? "Yahoo Finance Chart & Nasdaq SEC Financials" : tsFin ? "Yahoo Finance 2Y Chart & Timeseries" : "Yahoo Finance 2Y Chart",
      scenario_note: "Years shown only if realized chart CAGR repeated — hypothetical, not a forecast. No projected CAGR is invented.",
      targets: {
        price_2x: fmtTarget(2),
        years_2x: calcYrs(2),
        price_3x: fmtTarget(3),
        years_3x: calcYrs(3),
        price_10x: fmtTarget(10),
        years_10x: calcYrs(10),
        price_100x: fmtTarget(100),
        years_100x: calcYrs(100),
      },
    };
    mbCache.set(ck, { ts: Date.now(), data: out });
    return out;
  } catch (e: any) {
    console.warn(`[MultiBagger:${sym}] Scan failed:`, e?.message || e);
    return null;
  }
}

async function handleMultiBagger(tierParam = "ALL", sortParam = "score", qParam = "", customSymParam = "", bypass = false) {
  const tierP = String(tierParam || "ALL").toUpperCase();
  const sortP = String(sortParam || "score").toLowerCase();
  const ql = String(qParam || "").trim().toLowerCase();
  const customRaw = String(customSymParam || "").trim().toUpperCase();

  const fx = await handleFx(bypass);
  const seeds = MULTIBAGGER_UNIVERSE.filter((s) => tierP === "ALL" || s.tier === tierP);

  let customItem: any = null;
  if (customRaw) {
    const normC = normSymInput(customRaw);
    const existingSeed = MULTIBAGGER_UNIVERSE.find((s) => normSymInput(s.sym) === normC);
    const customSeed: MultiBaggerSeed = existingSeed || {
      sym: normC,
      tier: "3X",
      theme: TICKER_PROFILE_DB[normC]?.sector || "Custom Analyzed Ticker",
      catalyst: TICKER_PROFILE_DB[normC]?.moat_rating || "Live technical & multi-year compound trajectory scan",
      mcapBucket: "Custom Selection",
    };
    customItem = await scanMultiBaggerSym(customSeed, bypass);
  }

  const scanned: any[] = [];
  for (let i = 0; i < seeds.length; i += 12) {
    const batch = seeds.slice(i, i + 12);
    const res = await Promise.all(batch.map((s) => scanMultiBaggerSym(s, bypass)));
    for (const r of res) if (r) scanned.push(r);
  }

  let filtered = ql
    ? scanned.filter((it) => `${it.symbol} ${it.name} ${it.theme} ${it.catalyst} ${it.tier_label} ${it.mcap_bucket}`.toLowerCase().includes(ql))
    : scanned;

  filtered.sort((a, b) => {
    // Null years (no positive realized CAGR) sort last, never first (P1-23).
    if (sortP === "fastest") return ((a.targets.years_2x ?? Infinity) - (b.targets.years_2x ?? Infinity)) || ((b.multibagger_score ?? -1) - (a.multibagger_score ?? -1));
    if (sortP === "dip") return (b.discount_from_high_pct - a.discount_from_high_pct) || ((a.rsi ?? 999) - (b.rsi ?? 999));
    if (sortP === "momentum") return (b.return_1y_pct - a.return_1y_pct) || ((b.multibagger_score ?? -1) - (a.multibagger_score ?? -1));
    return ((b.multibagger_score ?? -1) - (a.multibagger_score ?? -1)) || ((b.hist_cagr_pct ?? -999) - (a.hist_cagr_pct ?? -999));
  });

  const summary = {
    total_scanned: scanned.length,
    count_2x: scanned.filter((x) => x.tier === "2X").length,
    count_3x: scanned.filter((x) => x.tier === "3X").length,
    count_100x: scanned.filter((x) => x.tier === "100X").length,
    in_buy_zone_count: scanned.filter((x) => x.in_buy_zone).length,
  };

  const mh = getMarketHoursET();
  recordSignalsToLog(
    filtered.slice(0, 2).map((x) => ({
      symbol: x.symbol,
      screener: "High-Growth Compounder Screen",
      signal: x.signal || x.tier_label || "Compounder Screen",
      score: x.multibagger_score ?? null,
      price: x.price,
      currency: x.native_currency || "USD",
    }))
  ).catch((e: any) => console.warn("[MultiBagger] SignalLog auto-record failed:", e?.message || e));

  return {
    updated_at: new Date().toISOString(),
    updated_et: mh.updated_et,
    data_freshness: {
      as_of: new Date().toISOString(),
      updated_et: mh.updated_et,
      delay_notice: "Equities: Real-time / 15-min delayed | Crypto: 24/7 Real-time",
      source: "Yahoo Finance 2Y Chart & QuoteSummary",
    },
    methodology: SCORING_METHODOLOGIES.compounder,
    fx,
    tier: tierP,
    sort: sortP,
    summary,
    custom_analyzed: customItem,
    items: filtered,
  };
}

interface PennySeed {
  sym: string;
  cat: "AI_ROBOTICS" | "CLEAN_NUCLEAR" | "SPACE_QUANTUM" | "BIO_CANADA";
  theme: string;
  catalyst: string;
  riskNote: string;
  isCustom?: boolean;
}

const PENNY_CAT_LABELS: Record<PennySeed["cat"], string> = {
  AI_ROBOTICS: "AI, Robotics & Defense Drones",
  CLEAN_NUCLEAR: "Nuclear, Batteries & Critical Metals",
  SPACE_QUANTUM: "Space, Air Taxis & Quantum",
  BIO_CANADA: "AI Biotech, Turnarounds & Canada .TO/.V",
};

const PENNY_UNIVERSE: PennySeed[] = [
  // AI, Robotics & Defense Drones
  { sym: "SOUN", cat: "AI_ROBOTICS", theme: "Conversational Voice AI", catalyst: "Voice AI deployed across Stellantis/Hyundai fleets, drive-thru QSRs & enterprise agents.", riskNote: "Cash burn & rich valuation vs legacy software; watch gross margin expansion." },
  { sym: "BBAI", cat: "AI_ROBOTICS", theme: "Defense & Biometrics AI", catalyst: "US defense intelligence analytics, airport biometric screening & supply-chain contracts.", riskNote: "Lumpy federal contract timing & negative YoY revenue swings." },
  { sym: "SERV", cat: "AI_ROBOTICS", theme: "Autonomous Delivery Robots", catalyst: "NVIDIA-backed sidewalk delivery robot fleet scaling across US cities with Uber Eats.", riskNote: "Micro-cap capital intensity; cash > market cap provides buffer if scaling stays disciplined." },
  { sym: "ONDS", cat: "AI_ROBOTICS", theme: "Autonomous Drones & Rail RF", catalyst: "NDAA-compliant counter-UAS / autonomous commercial drones & private mission-critical wireless.", riskNote: "Rapid revenue ramp from small base; watch working-capital execution." },
  { sym: "RCAT", cat: "AI_ROBOTICS", theme: "Military Tactical ISR Drones", catalyst: "Short-range reconnaissance & FPV tactical drone contracts for US & allied forces.", riskNote: "Production scaling & defense budget award cadence." },
  { sym: "POET", cat: "AI_ROBOTICS", theme: "AI Data Center Optical Engines", catalyst: "Wafer-scale optical interposer chiplets for 800G/1.6T AI cluster interconnects.", riskNote: "Pre-volume manufacturing stage; customer qualification milestones drive volatility." },

  // Nuclear, Batteries & Critical Metals
  { sym: "SMR", cat: "CLEAN_NUCLEAR", theme: "Small Modular Nuclear (SMR)", catalyst: "First NRC-certified SMR design targeting 24/7 zero-carbon AI data center baseload power.", riskNote: "Multi-year construction timeline before first commercial plant revenue." },
  { sym: "DNN", cat: "CLEAN_NUCLEAR", theme: "High-Grade Athabasca Uranium", catalyst: "Wheeler River ISR uranium project supplying western nuclear utility fuel cycles.", riskNote: "Commodity uranium spot swings & permitting milestones." },
  { sym: "QS", cat: "CLEAN_NUCLEAR", theme: "Solid-State EV Batteries", catalyst: "Cobra separator production w/ VW PowerCo targeting faster-charging safer EV cells.", riskNote: "Zero commercial mass revenue yet; high capex pre-production runway." },
  { sym: "ENVX", cat: "CLEAN_NUCLEAR", theme: "3D Silicon-Anode Batteries", catalyst: "High-energy-density smartphone & AI smart-glasses battery fab qualification in Malaysia.", riskNote: "Fab yield ramp execution & competitive Li-ion pricing." },
  { sym: "EOSE", cat: "CLEAN_NUCLEAR", theme: "US Grid Zinc Energy Storage", catalyst: "Made-in-USA non-flammable zinc batteries for utility grids & AI hyperscale backup.", riskNote: "High manufacturing losses; factory automation throughput critical." },
  { sym: "LAC", cat: "CLEAN_NUCLEAR", theme: "Thacker Pass US Lithium", catalyst: "Largest measured US lithium resource backed by GM investment & U.S. DOE ATVM loan.", riskNote: "Lithium carbonate price cycles & multi-year mine construction." },

  // Space, Air Taxis & Quantum Computing
  { sym: "ACHR", cat: "SPACE_QUANTUM", theme: "Midnight Electric Air Taxi", catalyst: "Stellantis-partnered eVTOL aircraft + United Airlines routes & Anduril defense variant.", riskNote: "FAA Type Certification timeline & high cash burn before passenger launch." },
  { sym: "JOBY", cat: "SPACE_QUANTUM", theme: "Toyota-Backed eVTOL Fleet", catalyst: "Vertically integrated FAA-certifying electric air taxi targeting US & Dubai commercial ops.", riskNote: "Heavy capital burn (~$500M/yr) & regulatory flight certification risk." },
  { sym: "LAES", cat: "SPACE_QUANTUM", theme: "Post-Quantum Security Chips", catalyst: "Hardware post-quantum cryptography semiconductors for defense, IoT & satellites.", riskNote: "Small revenue base ($10M–$30M range); reliant on PQC mandate adoption." },
  { sym: "RDW", cat: "SPACE_QUANTUM", theme: "Orbital Space Infrastructure", catalyst: "Roll-out solar arrays, avionics & space manufacturing hardware across commercial/defense missions.", riskNote: "Graduated >$5 tier; project-milestone margin swings." },
  { sym: "QBTS", cat: "SPACE_QUANTUM", theme: "Commercial Quantum Cloud", catalyst: "Advantage2 annealing & gate-model quantum computing contracts with enterprise & govt labs.", riskNote: "Graduated >$5 tier; speculative quantum multiples (40x+ sales)." },
  { sym: "RGTI", cat: "SPACE_QUANTUM", theme: "Superconducting Quantum CPUs", catalyst: "Modular multi-chip quantum processors & UK/US national quantum research awards.", riskNote: "Graduated >$5 tier; early commercial revenue & high beta." },

  // AI Biotech, Turnarounds & Canada TSX/TSX-V
  { sym: "RXRX", cat: "BIO_CANADA", theme: "NVIDIA AI Drug Discovery", catalyst: "BioHive-2 AI phenomics supercomputer + Roche/Sanofi clinical drug pipeline.", riskNote: "Clinical trial failures & multi-year biotech cash burn." },
  { sym: "PACB", cat: "BIO_CANADA", theme: "HiFi Genomic Sequencing", catalyst: "Vega & Revio long-read sequencers adopted by clinical & rare-disease labs.", riskNote: "Academic/NIH funding sensitivity & operating losses." },
  { sym: "CLOV", cat: "BIO_CANADA", theme: "Counterpart AI Healthcare", catalyst: "AI clinical decision SaaS improving Medicare Advantage medical cost ratios (+YoY growth).", riskNote: "CMS Star Rating & Medicare reimbursement policy changes." },
  { sym: "OPEN", cat: "BIO_CANADA", theme: "Digital Real Estate Turnaround", catalyst: "Asset-light fee & marketplace pivot as housing turnover recovers (+CF & high liquidity).", riskNote: "Mortgage rate sensitivity & thin housing resale margins." },
  { sym: "PNG.V", cat: "BIO_CANADA", theme: "Subsea Defense & LiDAR (TSX-V)", catalyst: "Kraken Robotics synthetic-aperture sonar & SeaPower pressure batteries for allied navies.", riskNote: "TSX-V Canadian CAD listing; defense procurement timing." },
  { sym: "HIVE.TO", cat: "BIO_CANADA", theme: "Green Hydro AI Cloud & BTC (TSX)", catalyst: "Canadian hydro-powered BUZZ HPC GPU clusters + low-cost Bitcoin mining.", riskNote: "High BTC correlation & GPU hosting capex." },
];

const pennyCache = new Map<string, { ts: number; data: any }>();

/** Scan a single penny / sub-$10 stock using live Yahoo chart, Nasdaq SEC financials/consensus/insiders & SEC EDGAR CIK. */
async function scanPennySym(seed: PennySeed, secMap: Map<string, { cik: string; title: string }>, bypass = false) {
  const sym = normSymInput(seed.sym);
  const ck = `penny:${sym}:${seed.cat}`;
  const hit = pennyCache.get(ck);
  if (!bypass && hit && Date.now() - hit.ts < 120_000) return hit.data;
  const r2 = (n: number) => Math.round(n * 100) / 100;
  const isCa = isCaListedSym(sym);

  try {
    const logPen = (op: string) => (e: any) => { console.warn(`[Penny:${sym}] ${op} failed:`, e?.message || e); return null; };
    const [row, nqFin, nqTgt, nqIns, yqInitial, fxData] = await Promise.all([
      fetchYahooChartRaw(sym, "2y", "1d", true),
      isCa ? Promise.resolve(null) : fetchNasdaqFundamentals(sym, bypass).catch(logPen("nasdaq_fundamentals")),
      isCa ? Promise.resolve(null) : fetchNasdaqTargetConsensus(sym, bypass).catch(logPen("nasdaq_target")),
      isCa ? Promise.resolve(null) : fetchNasdaqInsiderSummary(sym, bypass).catch(logPen("nasdaq_insiders")),
      isCa ? fetchYahooQuoteSummary(sym, bypass).catch(logPen("quote_summary")) : Promise.resolve(null),
      fetchFxRate(false).catch(logPen("fx")),
    ]);
    const yq = yqInitial || (!nqFin ? await fetchYahooQuoteSummary(sym, bypass).catch(logPen("quote_summary_fallback")) : null);
    const needTs = (!nqFin || nqFin.cash_m == null || nqFin.revenue_growth_pct == null) && (!yq || yq.revenue_growth_pct == null || yq.financial_health?.total_cash == null);
    const yfts = needTs ? await fetchYahooFinancialsTimeseries(sym, bypass).catch(logPen("timeseries")) : null;
    const m = row?.meta, q = row?.indicators?.quote?.[0];
    const sub = normalizeYahooSubunit(m?.currency);
    const divScale = sub.div;
    const scaleArr = (a: any[]) => (a || []).filter((v) => typeof v === "number" && isFinite(v)).map((v) => v / divScale);
    const num = (a: any[]) => (a || []).filter((v) => typeof v === "number" && isFinite(v));
    const cl = scaleArr(q?.close), hi = scaleArr(q?.high), lo = scaleArr(q?.low), vol = num(q?.volume);
    if (!m || cl.length < 15) return null;

    const px = typeof m.regularMarketPrice === "number" && m.regularMarketPrice > 0 ? m.regularMarketPrice / divScale : cl[cl.length - 1];
    const nativeCur = sub.currency || (isCa ? "CAD" : "USD");
    const tsFin = yfts ? deriveFundamentalsFromTimeseries(yfts, px, nativeCur, fxData?.usd_cad ?? null) : null;
    const prev = typeof m.previousClose === "number" && m.previousClose > 0 ? m.previousClose / divScale : (cl.length >= 2 ? cl[cl.length - 2] : null);
    const chg: number | null = typeof m.regularMarketChangePercent === "number" && isFinite(m.regularMarketChangePercent)
      ? m.regularMarketChangePercent
      : (prev != null && prev > 0 ? ((px - prev) / prev) * 100 : null);

    const avg = (a: number[]) => a.reduce((s, v) => s + v, 0) / (a.length || 1);
    const sma20 = cl.length >= 20 ? avg(cl.slice(-20)) : null;
    const sma50 = cl.length >= 50 ? avg(cl.slice(-50)) : null;
    const rsi = wilderRsi(cl); // same Wilder RSI as analyze, unclamped (flat=50, all-gains=100)
    const sup = Math.min(...(lo.length >= 20 ? lo : cl).slice(-20));
    const slice1y = cl.slice(-Math.min(252, cl.length));
    const high52w = Math.max(...(hi.length >= 20 ? hi.slice(-Math.min(252, hi.length)) : slice1y), px);
    const low52w = Math.min(...(lo.length >= 20 ? lo.slice(-Math.min(252, lo.length)) : slice1y), px);
    const discountFromHighPct = high52w > 0 ? Math.max(0, r2(((high52w - px) / high52w) * 100)) : 0;
    const px1yAgo = slice1y[0] ?? null;
    const ret1yPct = px1yAgo != null && px1yAgo > 0 ? r2(((px - px1yAgo) / px1yAgo) * 100) : null;
    const avgVol20 = vol.length ? avg(vol.slice(-20)) : 0;
    const hasVolumeData = vol.length >= 5 && avgVol20 > 0;
    const avgDollarVolM = r2((avgVol20 * px) / 1e6);
    const liquidityLabel = !hasVolumeData ? "Volume unavailable / zero — no liquidity points" : avgDollarVolM >= 5 ? "High Liquidity" : avgDollarVolM >= 1 ? "Moderate Vol" : "Thin Volume (<$1M/d)";

    const mcap = nqFin?.market_cap ?? yq?.market_cap ?? tsFin?.market_cap ?? null;
    const mcapM = mcap != null ? Math.round(mcap / 1e6) : null;
    const yqStmtMatch = !yq?.financial_currency || yq.financial_currency === nativeCur;
    const yqCashNative = yq?.financial_health?.total_cash != null && yqStmtMatch ? Number(yq.financial_health.total_cash) : null;
    const yqOcfNative = yq?.financial_health?.operating_cash_flow != null && yqStmtMatch ? Number(yq.financial_health.operating_cash_flow) : null;
    const yqRevNative = yq?.financial_health?.total_revenue != null && yqStmtMatch ? Number(yq.financial_health.total_revenue) : null;
    const cashM = nqFin?.cash_m
      ?? (tsFin?.total_cash_native != null ? Number((tsFin.total_cash_native / 1e6).toFixed(1)) : null)
      ?? (yqCashNative != null ? Number((yqCashNative / 1e6).toFixed(1)) : null);
    const ocfM = nqFin?.operating_cf_m
      ?? (tsFin?.operating_cash_flow_native != null ? Number((tsFin.operating_cash_flow_native / 1e6).toFixed(1)) : null)
      ?? (yqOcfNative != null ? Number((yqOcfNative / 1e6).toFixed(1)) : null);
    const yqRunwayYrs = yq?.financial_health?.operating_cash_flow != null && yq.financial_health.operating_cash_flow < 0 && yq?.financial_health?.total_cash > 0
      ? Number((yq.financial_health.total_cash / Math.abs(yq.financial_health.operating_cash_flow)).toFixed(1))
      : null;
    const runwayYrs = nqFin?.cash_runway_yrs ?? tsFin?.cash_runway_yrs ?? yqRunwayYrs ?? null;
    const revG = nqFin?.revenue_growth_pct ?? yq?.revenue_growth_pct ?? tsFin?.revenue_growth_pct ?? null;
    const analystRes = resolveAnalystConsensus({
      symbol: sym, nativeCurrency: nativeCur,
      yq, nqTgt, nqFin, price: px,
    });
    const analystTarget = analystRes.target_mean;
    const analystUpsidePct = analystTarget && px > 0 ? Math.round(((analystTarget - px) / px) * 100) : null;
    const analystConsensus = analystRes.consensus_label;
    const analystCount = analystRes.analyst_count;

    let cashStatus: string | null = null;
    if (cashM != null && mcapM != null && mcapM > 0 && cashM >= mcapM * 0.9) cashStatus = "Cash ≈ Market Cap";
    else if (ocfM != null && ocfM > 0) cashStatus = "Cash-Flow Positive";
    else if (runwayYrs != null && runwayYrs >= 3) cashStatus = `Strong (${runwayYrs >= 10 ? "10+" : runwayYrs}y Runway)`;
    else if (runwayYrs != null && runwayYrs >= 1.5) cashStatus = `Adequate (${runwayYrs}y Runway)`;
    else if (runwayYrs != null) cashStatus = `Dilution Watch (${runwayYrs}y Runway)`;

    const buys3m = nqIns?.buys_3m ?? null;
    const buys12m = nqIns?.buys_12m ?? null;
    const sells3m = nqIns?.sells_3m ?? null;
    const sells12m = nqIns?.sells_12m ?? null;
    const insiderSignal = buys3m != null
      ? (buys3m > 0 && buys3m >= (sells3m || 0) ? "Net Insider Buys" : buys3m > 0 ? "Insider Buying Present" : (sells3m || 0) > 0 ? "Insider Sales" : "Quiet / Holding")
      : (isCa ? "Canada SEDI (.TO/.V)" : null);

    // Missing data earns 0 points and lowers coverage; <70% coverage -> null.
    const cashAvail = (cashM != null && mcapM != null) || ocfM != null || runwayYrs != null;
    const cashPts = !cashAvail ? 0 : (cashM != null && mcapM && cashM >= mcapM * 0.85) || (ocfM != null && ocfM > 0)
      ? 22 : runwayYrs != null && runwayYrs >= 3 ? 18 : runwayYrs != null && runwayYrs >= 1.5 ? 11 : 2;
    const targetPts = analystUpsidePct != null
      ? (analystUpsidePct >= 100 ? 22 : analystUpsidePct >= 40 ? 18 : analystUpsidePct >= 15 ? 13 : analystUpsidePct >= 0 ? 6 : 0)
      : 0;
    const growthPts = revG != null
      ? (revG >= 50 ? 18 : revG >= 20 ? 14 : revG >= 5 ? 9 : revG >= 0 ? 4 : 0)
      : 0;
    const insAvail = buys3m != null || buys12m != null;
    const insPts = !insAvail ? 0 : (buys3m || 0) > 0 ? 10 : (buys12m || 0) > 0 ? 6 : 0;
    // Zero/missing volume earns no liquidity points and no coverage
    // (was: liquidity+technicals always granted 28 coverage points, P1-23).
    const liqPts = !hasVolumeData ? 0 : avgDollarVolM >= 10 ? 10 : avgDollarVolM >= 2 ? 7 : avgDollarVolM >= 0.5 ? 4 : 0;
    const rsiAvail = rsi != null;
    const sma50Avail = sma50 != null;
    const techPts = (rsiAvail ? (rsi! < 42 ? 12 : rsi! <= 58 ? 9 : 4) : 0) + (sma50Avail && px > sma50! ? 6 : 0);
    // Applicable denominator (P1-23): Canadian listings have no Nasdaq
    // financials / Section 16 insider feed here, so cash (22) + insiders
    // (10) are not applicable — a CA name is scored out of 68 applicable
    // points (scaled to 100), instead of being capped at 68/100 and
    // never reaching the 70 coverage gate. Missing applicable inputs
    // still earn 0. Coverage = available applicable / applicable weight.
    const cashApplicable = !isCa || cashAvail;
    const insApplicable = !isCa || insAvail;
    const applicableWeight = 100 - (cashApplicable ? 0 : 22) - (insApplicable ? 0 : 10);
    const availWeight = (cashApplicable && cashAvail ? 22 : 0) + (analystUpsidePct != null ? 22 : 0) + (revG != null ? 18 : 0)
      + (insApplicable && insAvail ? 10 : 0) + (hasVolumeData ? 10 : 0) + (rsiAvail ? 12 : 0) + (sma50Avail ? 6 : 0);
    const pennyCoverage = Math.min(100, Math.round((availWeight / applicableWeight) * 100));
    const rawPts = (cashApplicable ? cashPts : 0) + targetPts + growthPts + (insApplicable ? insPts : 0) + liqPts + techPts;
    const pennyScore: number | null = pennyCoverage >= 70
      ? Math.min(100, Math.round((rawPts / applicableWeight) * 100))
      : null;

    const dec = px < 2 ? 4 : 2;
    // Same honest buy zone as multibagger: within 5% above 20D support.
    const bLo = Number(sup.toFixed(dec));
    const bHi = Number((sup * 1.05).toFixed(dec));
    const inBuyZone = px <= bHi;

    const priceTier = px < 2.5 ? "UNDER2" : px < 5 ? "UNDER5" : px <= 10.5 ? "5TO10" : "ABOVE10";
    const priceTierLabel = priceTier === "UNDER2"
      ? (isCa ? "Under CA$2.50 Canadian Micro" : "Under $2.50 Micro")
      : priceTier === "UNDER5"
      ? (isCa ? "Under CA$5 Canadian Small-Cap" : "Under $5 SEC Penny")
      : priceTier === "5TO10"
      ? (isCa ? "CA$5–CA$10 Canadian Graduated" : "$5–$10 Graduated")
      : (isCa ? ">CA$10 Canadian Graduated" : ">$10 Graduated");

    const signal = runwayYrs != null && runwayYrs < 1.2 && !(ocfM && ocfM > 0) && !(mcapM && cashM && cashM >= mcapM * 0.85)
      ? "HIGH DILUTION RISK"
      : rsi != null && rsi < 40 && (analystUpsidePct == null || analystUpsidePct >= 30)
      ? "OVERSOLD + CATALYST"
      : inBuyZone
      ? "IN SUPPORT RANGE (within 5% of 20D support)"
      : sma50 != null && px > sma50 && chg >= 0
      ? "POSITIVE MOMENTUM"
      : "EXTENDED / WATCH";

    const cikInfo = !isCa ? secMap.get(sym) : undefined;
    const secUrl = cikInfo ? `https://www.sec.gov/edgar/browse/?CIK=${cikInfo.cik}` : (isCa ? "https://www.sedi.ca/" : null);
    const verified_sources: { name: string; detail: string; url?: string }[] = [
      { name: "Yahoo Finance 2Y Chart", detail: `Live price, RSI, 52W range & ${isCa ? "CA$" : "$"}${avgDollarVolM}M/d vol` },
    ];
    if (nqFin) verified_sources.push({ name: "Nasdaq SEC Financials", detail: `${cashM != null ? `$${cashM}M Cash` : "Live Balance Sheet"}${revG != null ? ` • ${revG}% Rev YoY` : ""}` });
    if (analystTarget != null) verified_sources.push({ name: analystRes.source, detail: `${analystRes.currency} ${analystTarget} target${analystConsensus ? ` (${analystConsensus})` : ""}` });
    if (nqIns) verified_sources.push({ name: "Nasdaq Section 16 Insiders", detail: `3M: ${buys3m}B/${sells3m}S • 12M: ${buys12m}B/${sells12m}S` });
    if (secUrl) verified_sources.push({ name: isCa ? "Canada SEDI Portal (.TO/.V)" : "SEC EDGAR Filings", detail: isCa ? "SEDI insider & NCIB disclosures" : `CIK ${cikInfo?.cik || ""}`, url: secUrl });

    const out = {
      symbol: sym,
      name: DISPLAY_NAMES[sym] || cikInfo?.title || String(m.shortName || m.longName || sym),
      cat: seed.cat,
      cat_label: seed.isCustom ? (isCa ? "Canada .TO / .V Scan" : "Custom Live Scan") : (PENNY_CAT_LABELS[seed.cat] || seed.theme),
      theme: seed.theme,
      catalyst: seed.catalyst,
      risk_note: seed.riskNote,
      native_currency: nativeCur,
      is_canada: isCa,
      price: Number(px.toFixed(dec)),
      change_pct: chg != null ? r2(chg) : null,
      price_tier: priceTier,
      price_tier_label: priceTierLabel,
      market_cap_m: mcapM,
      avg_dollar_vol_m: avgDollarVolM,
      liquidity_label: liquidityLabel,
      rsi: rsi != null ? Math.round(rsi) : null,
      high_52w: Number(high52w.toFixed(dec)),
      low_52w: Number(low52w.toFixed(dec)),
      discount_from_high_pct: discountFromHighPct,
      return_1y_pct: ret1yPct,
      support_20d: Number(sup.toFixed(dec)),
      buy_low: bLo,
      buy_high: bHi,
      in_buy_zone: inBuyZone,
      buy_zone_basis: "Price within 5% above the 20-day support low (buy_low = 20D low, buy_high = 20D low x 1.05)",
      cash_m: cashM,
      operating_cf_m: ocfM,
      cash_runway_yrs: runwayYrs,
      cash_runway_basis: nqFin?.cash_runway_basis ?? (tsFin && runwayYrs != null ? `Yahoo Timeseries (${tsFin.reporting_currency || nativeCur}) cash / |operating CF|` : (isCa && runwayYrs == null ? "Unavailable for Canadian listings when balance-sheet/OCF timeseries absent (no Nasdaq financials feed)" : null)),
      financial_periods: nqFin?.financial_periods ?? null,
      cash_status: cashStatus,
      revenue_m: nqFin?.revenue_m ?? (tsFin?.total_revenue_native != null ? Number((tsFin.total_revenue_native / 1e6).toFixed(1)) : null) ?? (yqRevNative != null ? Number((yqRevNative / 1e6).toFixed(1)) : null),
      revenue_growth_pct: revG,
      early_revenue: Boolean(nqFin?.early_revenue),
      profit_margin_pct: nqFin?.profit_margin_pct ?? yq?.profit_margin_pct ?? tsFin?.profit_margin_pct ?? null,
      debt_to_equity: nqFin?.debt_to_equity ?? yq?.debt_to_equity ?? tsFin?.debt_to_equity ?? null,
      analyst_target: analystTarget != null ? Number(Number(analystTarget).toFixed(dec)) : null,
      analyst_upside_pct: analystUpsidePct,
      analyst_consensus: analystConsensus,
      analyst_target_source: analystRes.source,
      analyst_target_currency: analystRes.currency,
      analyst_count: analystCount,
      insiders_buys_3m: buys3m,
      insiders_sells_3m: sells3m,
      insiders_buys_12m: buys12m,
      insiders_sells_12m: sells12m,
      insider_signal: insiderSignal,
      sec_url: secUrl,
      verified_sources,
      penny_score: pennyScore,
      score_coverage_pct: pennyCoverage,
      score_applicable_weight: applicableWeight,
      score_basis: isCa
        ? `Scored out of ${applicableWeight} applicable points (${!cashApplicable ? "cash-runway 22 + " : ""}insiders 10 not applicable to Canadian listings), scaled to 100; missing applicable inputs earn 0; >=70% applicable coverage required`
        : "Scored out of 100 applicable points; missing inputs earn 0 (zero/missing volume earns no liquidity points/coverage); >=70% coverage required",
      signal,
    };
    pennyCache.set(ck, { ts: Date.now(), data: out });
    pruneMap(pennyCache, 500);
    return out;
  } catch (e: any) {
    console.error("scanPennySym error:", sym, e?.message || e);
    return null;
  }
}

/** Screen and rank verified Under-$5 SEC penny stocks & Sub-$10 future-growth leaders. */
async function handlePennyStocks(tierParam = "ALL", catParam = "ALL", sortParam = "score", qParam = "", customSymParam = "", bypass = false) {
  const tierP = String(tierParam || "ALL").toUpperCase();
  const catP = String(catParam || "ALL").toUpperCase();
  const sortP = String(sortParam || "score").toLowerCase();
  const ql = String(qParam || "").trim().toLowerCase();
  const customRaw = String(customSymParam || "").trim().toUpperCase();

  const [fx, secMap] = await Promise.all([
    handleFx(bypass),
    fetchSecTickersMap(bypass).catch(() => new Map<string, { cik: string; title: string }>()),
  ]);

  let customItem: any = null;
  if (customRaw) {
    const normC = normSymInput(customRaw);
    const existingSeed = PENNY_UNIVERSE.find((s) => normSymInput(s.sym) === normC);
    const customSeed: PennySeed = existingSeed || {
      sym: normC,
      cat: normC.endsWith(".TO") || normC.endsWith(".V") ? "BIO_CANADA" : "AI_ROBOTICS",
      theme: TICKER_PROFILE_DB[normC]?.sector || "Custom Penny / Small-Cap Scan",
      catalyst: TICKER_PROFILE_DB[normC]?.moat_rating || "Live Yahoo chart, Nasdaq SEC financials, cash runway, Wall St. consensus & insider activity.",
      riskNote: "Verify SEC filings, cash runway & share count dilution carefully on small-cap names.",
      isCustom: true,
    };
    customItem = await scanPennySym(customSeed, secMap, bypass);
  }

  const baseSeeds = catP !== "ALL" ? PENNY_UNIVERSE.filter((s) => s.cat === catP) : PENNY_UNIVERSE;
  const scanned: any[] = [];
  for (let i = 0; i < baseSeeds.length; i += 8) {
    const batch = baseSeeds.slice(i, i + 8);
    const res = await Promise.all(batch.map((s) => scanPennySym(s, secMap, bypass)));
    for (const r of res) if (r) scanned.push(r);
  }

  let filtered = scanned.filter((it) => {
    if (tierP === "UNDER2" && !(it.price < 2.5)) return false;
    if (tierP === "UNDER5" && !(it.price < 5)) return false;
    if (tierP === "5TO10" && !(it.price >= 5 && it.price <= 10.5)) return false;
    if (tierP === "CANADA" && !it.is_canada) return false;
    if (ql) {
      const hay = `${it.symbol} ${it.name} ${it.theme} ${it.catalyst} ${it.cat_label}`.toLowerCase();
      if (!hay.includes(ql)) return false;
    }
    return true;
  });

  filtered.sort((a, b) => {
    if (sortP === "upside") return (b.analyst_upside_pct ?? -999) - (a.analyst_upside_pct ?? -999) || ((b.penny_score ?? -1) - (a.penny_score ?? -1));
    if (sortP === "runway") return (b.operating_cf_m != null && b.operating_cf_m > 0 ? 99 : (b.cash_runway_yrs ?? -1)) - (a.operating_cf_m != null && a.operating_cf_m > 0 ? 99 : (a.cash_runway_yrs ?? -1)) || ((b.penny_score ?? -1) - (a.penny_score ?? -1));
    if (sortP === "cheapest") return (a.price - b.price) || ((b.penny_score ?? -1) - (a.penny_score ?? -1));
    if (sortP === "volume") return (b.avg_dollar_vol_m - a.avg_dollar_vol_m) || ((b.penny_score ?? -1) - (a.penny_score ?? -1));
    if (sortP === "dip") return (b.discount_from_high_pct - a.discount_from_high_pct) || ((a.rsi ?? 999) - (b.rsi ?? 999));
    return ((b.penny_score ?? -1) - (a.penny_score ?? -1)) || (b.avg_dollar_vol_m - a.avg_dollar_vol_m);
  });

  const summary = {
    total_scanned: scanned.length,
    count_under2: scanned.filter((x) => x.price < 2.5).length,
    count_under5: scanned.filter((x) => x.price < 5).length,
    count_5to10: scanned.filter((x) => x.price >= 5 && x.price <= 10.5).length,
    count_canada: scanned.filter((x) => x.is_canada).length,
    in_buy_zone_count: scanned.filter((x) => x.in_buy_zone).length,
    insider_buying_count: scanned.filter((x) => (x.insiders_buys_3m || 0) > 0).length,
  };

  const mh = getMarketHoursET();
  recordSignalsToLog(
    filtered.slice(0, 2).map((x) => ({
      symbol: x.symbol,
      screener: "Small-Cap & Penny Screen",
      signal: x.signal || "Penny Screen",
      score: x.penny_score ?? null,
      price: x.price,
      currency: x.native_currency || "USD",
    }))
  ).catch(() => {});

  return {
    updated_at: new Date().toISOString(),
    updated_et: mh.updated_et,
    data_freshness: {
      as_of: new Date().toISOString(),
      updated_et: mh.updated_et,
      delay_notice: "Equities: Real-time / 15-min delayed | US SEC filings / Canada SEDI: as filed",
      source: "Yahoo Finance; US names: Nasdaq Financials & SEC EDGAR; Canadian (.TO/.V) names: Yahoo Finance & Canada SEDI (not SEC)",
    },
    methodology: SCORING_METHODOLOGIES.penny,
    fx,
    tier: tierP,
    cat: catP,
    sort: sortP,
    summary,
    custom_analyzed: customItem,
    items: filtered,
  };
}

function isPrivateOrReservedIp(ipRaw: string): boolean {
  const ip = String(ipRaw || "").trim().toLowerCase().split("%")[0];
  if (!ip) return true;
  if (ip === "::" || ip === "::1") return true;
  if (ip.startsWith("fc") || ip.startsWith("fd") || ip.startsWith("fe80:") || ip.startsWith("ff")) return true;
  if (ip.startsWith("::ffff:")) return isPrivateOrReservedIp(ip.slice(7));
  const m = ip.match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (!m) return ip.includes(":");
  const [a, b] = [Number(m[1]), Number(m[2])];
  if (a === 0 || a === 10 || a === 127) return true;
  if (a === 169 && b === 254) return true;
  if (a === 172 && b >= 16 && b <= 31) return true;
  if (a === 192 && b === 168) return true;
  if (a === 100 && b >= 64 && b <= 127) return true;
  if (a >= 224) return true;
  return false;
}

async function isSafePublicWebhookUrl(rawUrl: string): Promise<boolean> {
  try {
    const u = new URL(String(rawUrl || "").trim());
    if (u.protocol !== "https:") return false;
    if (u.username || u.password) return false;
    const host = u.hostname.replace(/^\[|\]$/g, "").toLowerCase();
    if (!host || host === "localhost" || host.endsWith(".localhost") || host.endsWith(".local") || host.endsWith(".internal")) return false;
    if (/^(\d{1,3}\.){3}\d{1,3}$/.test(host) || host.includes(":")) {
      return !isPrivateOrReservedIp(host);
    }
    try {
      const dnsMod = await import("node:dns/promises");
      const addrs = await Promise.race([
        dnsMod.lookup(host, { all: true }),
        new Promise<never>((_, rej) => setTimeout(() => rej(new Error("DNS_TIMEOUT")), 2500)),
      ]);
      if (!Array.isArray(addrs) || !addrs.length) return false;
      if (addrs.some((a: any) => isPrivateOrReservedIp(a?.address))) return false;
    } catch (e: any) {
      if (e?.code !== "ERR_MODULE_NOT_FOUND") return false;
    }
    return true;
  } catch {
    return false;
  }
}

async function deliverWebhookAlert(cfg: { webhookUrl?: string; tgBotToken?: string; tgChatId?: string; ntfyTopic?: string }, title: string, body: string) {
  const sent: string[] = [];
  if (cfg.ntfyTopic) {
    const topic = String(cfg.ntfyTopic).trim().replace(/[^a-zA-Z0-9_-]/g, "");
    if (topic) {
      try {
        const res = await fetch(`https://ntfy.sh/${encodeURIComponent(topic)}`, {
          method: "POST", headers: { "Title": title },
          body,
          redirect: "error",
          signal: AbortSignal.timeout(5000),
        });
        if (res.ok) sent.push("ntfy.sh");
      } catch {}
    }
  }
  if (cfg.tgBotToken && cfg.tgChatId) {
    try {
      const res = await fetch(`https://api.telegram.org/bot${encodeURIComponent(cfg.tgBotToken)}/sendMessage`, {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ chat_id: cfg.tgChatId, text: `${title}\n${body}` }),
        redirect: "error",
        signal: AbortSignal.timeout(5000),
      });
      if (res.ok) sent.push("Telegram");
    } catch {}
  }
  if (cfg.webhookUrl && /^https:\/\//i.test(cfg.webhookUrl.trim()) && await isSafePublicWebhookUrl(cfg.webhookUrl)) {
    try {
      const res = await fetch(cfg.webhookUrl.trim(), {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ content: `**${title}**\n${body}`, text: `${title}\n${body}`, title, message: body }),
        redirect: "error",
        signal: AbortSignal.timeout(5000),
      });
      if (res.ok) sent.push("Webhook");
    } catch {}
  }
  return sent;
}

async function evaluateAlertRulesForEntry(entry: { rules: any[]; webhookUrl?: string; tgBotToken?: string; tgChatId?: string; ntfyTopic?: string }) {
  const active = (entry.rules || []).filter((r) => r && r.enabled !== false && !r.triggeredAt);
  if (!active.length) return [];
  const syms = [...new Set(active.map((r) => String(r.symbol || "").toUpperCase()).filter(Boolean))]; // evaluate every alert symbol, not just the first 15
  const hasChannel = Boolean(entry.webhookUrl || entry.ntfyTopic || (entry.tgBotToken && entry.tgChatId));
  const triggered: any[] = [];
  await Promise.all(syms.map(async (sym) => {
    try {
      const it = await scanSectorSym(sym, isCaListedSym(sym) ? "TSX" : "US", "ETFS", false);
      if (!it || !(it.price > 0)) return;
      for (const r of active) {
        if (String(r.symbol).toUpperCase() !== sym) continue;
        const tgt = Number(r.targetPrice ?? r.price ?? 0);
        const cond = String(r.condition || (r.dir === "below" ? "BELOW" : r.dir === "above" ? "ABOVE" : "")).toUpperCase();
        let hit = false;
        let reason = "";
        if (cond === "BELOW" && tgt > 0 && it.price <= tgt) { hit = true; reason = `dropped to ${it.price} (<= ${tgt})`; }
        else if (cond === "ABOVE" && tgt > 0 && it.price >= tgt) { hit = true; reason = `rose to ${it.price} (>= ${tgt})`; }
        else if (cond === "BUYZONE" && it.buy_high > 0 && it.price <= it.buy_high) { hit = true; reason = `entered Technical Support Range (${it.price} <= ${it.buy_high})`; }
        if (hit) {
          const title = `MarketPulse Alert: ${sym}`;
          const curSym = it.native_currency === "CAD" ? "CA$" : "$";
          const msg = `${sym} (${it.name}) ${reason} (${curSym}). Signal: ${it.signal ?? "N/A"}, Score: ${it.conviction_score != null ? `${it.conviction_score}/100` : "N/A"}.`;
          const channels = await deliverWebhookAlert(entry, title, msg);
          if (!hasChannel || channels.length > 0) {
            r.triggeredAt = new Date().toISOString();
            r.triggeredPrice = it.price;
            triggered.push({ id: r.id || `${sym}-${cond}-${tgt}`, symbol: sym, price: it.price, message: msg, channels, triggeredAt: r.triggeredAt });
          }
        }
      }
    } catch {}
  }));
  return triggered;
}

async function handleAlerts(codeParam: string | null, method: string, bodyText?: string, action = "") {
  checkSyncRateLimit(String(codeParam || "alerts"), 30);
  await ensurePersistLoaded();
  const code = String(codeParam || "LOCAL").trim().toUpperCase().replace(/[^A-Z0-9]/g, "") || "LOCAL";
  if (method === "POST") {
    let parsed: any = {};
    if (bodyText) {
      try { parsed = JSON.parse(bodyText); } catch { throw new Error("ALERT_ERROR:Invalid JSON payload."); }
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("ALERT_ERROR:Invalid alert payload.");
    }
    if (action === "test") {
      if (parsed.webhookUrl && !(await isSafePublicWebhookUrl(parsed.webhookUrl))) {
        throw new Error("ALERT_ERROR:Webhook URL must be a public HTTPS endpoint (private/local hosts blocked).");
      }
      const sent = await deliverWebhookAlert({ webhookUrl: parsed.webhookUrl, tgBotToken: parsed.tgBotToken, tgChatId: parsed.tgChatId, ntfyTopic: parsed.ntfyTopic }, "MarketPulse Test Alert", "Your background price alert connection is working!");
      return { ok: true, sent };
    }
    if (typeof parsed.webhookUrl === "string" && parsed.webhookUrl.trim() && !(await isSafePublicWebhookUrl(parsed.webhookUrl))) {
      throw new Error("ALERT_ERROR:Webhook URL must be a public HTTPS endpoint (private/local hosts blocked).");
    }
    let existing = ALERT_STORE.get(code);
    if (!existing) {
      const kvExisting = await kvMirror(`mp:alert:${code}`);
      if (kvExisting && typeof kvExisting === "object") { existing = kvExisting; ALERT_STORE.set(code, kvExisting); }
    }
    existing = existing || { rules: [], updatedAt: new Date().toISOString() };
    const entry = {
      rules: Array.isArray(parsed.rules) ? parsed.rules.slice(0, 40) : existing.rules,
      webhookUrl: typeof parsed.webhookUrl === "string" ? parsed.webhookUrl.trim() : existing.webhookUrl,
      tgBotToken: typeof parsed.tgBotToken === "string" ? parsed.tgBotToken.trim() : existing.tgBotToken,
      tgChatId: typeof parsed.tgChatId === "string" ? parsed.tgChatId.trim() : existing.tgChatId,
      ntfyTopic: typeof parsed.ntfyTopic === "string" ? parsed.ntfyTopic.trim() : existing.ntfyTopic,
      digestSchedule: typeof parsed.digestSchedule === "string" ? parsed.digestSchedule.trim() : (existing.digestSchedule || "off"),
      lastDigestSentDate: existing.lastDigestSentDate || "",
      updatedAt: new Date().toISOString(),
    };
    ALERT_STORE.set(code, entry);
    pruneMap(ALERT_STORE, 1000);
    await savePersistStore();
    await kvMirror(`mp:alert:${code}`, entry);
    const kvCodes = await kvMirror("mp:alert_codes_v1");
    const knownCodes = Array.from(new Set([...(Array.isArray(kvCodes) ? kvCodes : []), ...ALERT_STORE.keys()])).slice(0, 500);
    await kvMirror("mp:alert_codes_v1", knownCodes);
    const triggered = await evaluateAlertRulesForEntry(entry);
    if (triggered.length) {
      await savePersistStore();
      await kvMirror(`mp:alert:${code}`, entry);
    }
    return { ok: true, code, rules: entry.rules, digestSchedule: entry.digestSchedule, triggered, storage: getStorageStatus() };
  }
  let entry = ALERT_STORE.get(code);
  if (getStorageStatus().durable || !entry) {
    const kvHit = await kvMirror(`mp:alert:${code}`);
    if (kvHit) { entry = kvHit; ALERT_STORE.set(code, kvHit); }
  }
  entry = entry || { rules: [], digestSchedule: "off", updatedAt: new Date().toISOString() };
  const triggered = action === "check" ? await evaluateAlertRulesForEntry(entry) : [];
  if (triggered.length) {
    await savePersistStore();
    await kvMirror(`mp:alert:${code}`, entry);
  }
  return { ok: true, code, rules: entry.rules, digestSchedule: entry.digestSchedule || "off", hasWebhook: Boolean(entry.webhookUrl), hasTelegram: Boolean(entry.tgBotToken && entry.tgChatId), hasNtfy: Boolean(entry.ntfyTopic), triggered, storage: getStorageStatus() };
}

/** Stateless cron runner for external schedulers (Render Cron Job, GitHub Actions) decoupled from web timers. */
async function handleCronRunAlerts(modeParam = "all") {
  await ensurePersistLoaded();
  const mode = ["alerts", "digest", "all"].includes(String(modeParam).toLowerCase()) ? String(modeParam).toLowerCase() : "all";
  const kvCodes = await kvMirror("mp:alert_codes_v1");
  const allCodes = Array.from(new Set([
    ...ALERT_STORE.keys(),
    ...(Array.isArray(kvCodes) ? kvCodes.map((c: any) => String(c || "").trim()).filter(Boolean) : []),
  ])).slice(0, 200);

  let accountsChecked = 0;
  let alertsTriggered = 0;
  let digestsSent = 0;
  const details: any[] = [];
  const todayStr = torontoDateYmd();

  for (const code of allCodes) {
    let entry: any = ALERT_STORE.get(code);
    if (!entry) {
      const kvEntry = await kvMirror(`mp:alert:${code}`);
      if (kvEntry) {
        entry = kvEntry;
        ALERT_STORE.set(code, kvEntry);
      }
    }
    if (!entry) continue;
    accountsChecked++;
    if (mode === "alerts" || mode === "all") {
      const trig = await evaluateAlertRulesForEntry(entry);
      if (trig.length) {
        alertsTriggered += trig.length;
        await kvMirror(`mp:alert:${code}`, entry);
        details.push({ code_prefix: code.slice(0, 4) + "...", triggered: trig.length });
      }
    }
    const digestDue = (() => {
      if (entry.lastDigestSentDate === todayStr) return false;
      const sched = String(entry.digestSchedule || "off").toLowerCase();
      if (sched === "off" || sched === "none" || sched === "") return false;
      if (sched === "daily") return true;
      if (sched === "weekly") return new Date().getUTCDay() === 1; // Mondays UTC
      if (sched === "weekdays") { const d = new Date().getUTCDay(); return d >= 1 && d <= 5; }
      return false; // unknown schedule: do not send
    })();
    if ((mode === "digest" || mode === "all") && digestDue && (entry.webhookUrl || entry.ntfyTopic || (entry.tgBotToken && entry.tgChatId))) {
      try {
        const res = await handleDigest(code, "POST", JSON.stringify({}), "send");
        if (res?.sent?.length) {
          digestsSent++;
          entry.lastDigestSentDate = todayStr;
          await kvMirror(`mp:alert:${code}`, entry);
        }
      } catch {}
    }
  }
  if (alertsTriggered > 0 || digestsSent > 0) await savePersistStore();
  return {
    ok: true,
    mode,
    ran_at: new Date().toISOString(),
    storage: getStorageStatus(),
    accounts_checked: accountsChecked,
    alerts_triggered: alertsTriggered,
    digests_sent: digestsSent,
    details,
  };
}

function pearsonCorr(xs: number[], ys: number[]): number | null {
  const n = Math.min(xs.length, ys.length);
  if (n < 10) return null;
  let sx = 0, sy = 0;
  for (let i = 0; i < n; i++) { sx += xs[i]; sy += ys[i]; }
  const mx = sx / n, my = sy / n;
  let num = 0, dx2 = 0, dy2 = 0;
  for (let i = 0; i < n; i++) {
    const dx = xs[i] - mx, dy = ys[i] - my;
    num += dx * dy; dx2 += dx * dx; dy2 += dy * dy;
  }
  const den = Math.sqrt(dx2 * dy2);
  return den > 0 ? Math.round((num / den) * 100) / 100 : null;
}

function pearsonCorrByDates(dates: string[], mapA: Map<string, number>, mapB: Map<string, number>): number | null {
  const xs: number[] = [], ys: number[] = [];
  let prevA: number | null = null, prevB: number | null = null;
  for (const d of dates) {
    const a = mapA.get(d), b = mapB.get(d);
    if (a != null && a > 0 && b != null && b > 0) {
      if (prevA != null && prevB != null) {
        xs.push((a - prevA) / prevA);
        ys.push((b - prevB) / prevB);
      }
      prevA = a;
      prevB = b;
    }
  }
  return pearsonCorr(xs, ys);
}

async function handlePortfolioBench(symbolsParam: string, weightsParam = "", period = "3mo", bypass = false) {
  // P1-24: duplicates are aggregated with their weights aligned (the old
  // code deduped symbols but kept positional weights, misaligning them);
  // weights are market values supplied by the caller (not shares x avg
  // cost); >8 holdings are handled (cap 25, truncation disclosed);
  // CAD holdings are converted to USD with daily USD/CAD history when
  // available, otherwise excluded with a note — never mixed at par and
  // never converted at a seed rate. Returns are price-only.
  const rawSyms = String(symbolsParam || "").split(",").map((x) => normSymInput(x)).filter(Boolean);
  const rawW = String(weightsParam || "").split(",").map((n) => Number(n));
  const hasWeights = String(weightsParam || "").trim().length > 0;
  const agg = new Map<string, number>();
  const invalidWeightSyms: string[] = [];
  rawSyms.forEach((sym, i) => {
    if (!hasWeights) { agg.set(sym, (agg.get(sym) || 0) + 1); return; }
    const w = rawW[i];
    if (!Number.isFinite(w) || w <= 0) { if (!invalidWeightSyms.includes(sym)) invalidWeightSyms.push(sym); return; }
    agg.set(sym, (agg.get(sym) || 0) + w);
  });
  const MAX_BENCH_HOLDINGS = 25;
  const allAggSyms = Array.from(agg.keys());
  const syms = allAggSyms.slice(0, MAX_BENCH_HOLDINGS);
  const truncatedSyms = allAggSyms.slice(MAX_BENCH_HOLDINGS);
  if (!syms.length) return { ok: false, error: "No holdings with a usable market-value weight", excluded: invalidWeightSyms };
  const inputWeightTotal = syms.reduce((a, sym) => a + (agg.get(sym) || 0), 0) || 1;
  const weights = new Map(syms.map((sym) => [sym, (agg.get(sym) || 0) / inputWeightTotal]));
  const isCad = (sym: string) => /\.(TO|V|NE|CN)$/.test(sym);
  const hasCad = syms.some(isCad);

  const range = period === "6mo" ? "6mo" : period === "1y" ? "1y" : "3mo";
  const allSyms = [...new Set([...syms, "SPY", "QQQ", ...(hasCad ? ["CAD=X"] : [])])];
  const histMap = new Map<string, Bar[]>();
  await Promise.all(allSyms.map(async (sym) => {
    try {
      const bars = await fetchYahooHistory(sym, range, bypass);
      if (bars && bars.length > 5) histMap.set(sym, bars);
    } catch {}
  }));

  const spyBars = histMap.get("SPY") || [];
  const qqqBars = histMap.get("QQQ") || [];
  if (spyBars.length < 5) return { ok: false, error: "Benchmark (SPY) history unavailable" };
  const fxBars = histMap.get("CAD=X") || [];
  const fxByDate = new Map(fxBars.map((b) => [b.date, b.close]));
  const fxAvailable = !hasCad || fxBars.length > 5;

  const dates = spyBars.map((b) => b.date);
  // Convert a CAD close series to USD with the same-day USD/CAD close
  // (forward-filled across FX holidays). Null when conversion impossible.
  const convertedCloses = (sym: string, bars: Bar[]): Map<string, number> | null => {
    const byDate = new Map(bars.map((b) => [b.date, b.close]));
    if (!isCad(sym)) return byDate;
    if (!fxAvailable) return null;
    const out = new Map<string, number>();
    let lastFx: number | null = null;
    for (const d of dates) {
      const fx = fxByDate.get(d);
      if (fx && fx > 0) lastFx = fx;
      const c = byDate.get(d);
      if (c != null && lastFx) out.set(d, c / lastFx);
    }
    return out.size > 5 ? out : null;
  };
  const buildSeries = (byDate: Map<string, number>) => {
    let last: number | null = null;
    for (const d of dates) { const v = byDate.get(d); if (v && v > 0) { last = v; break; } }
    if (last == null) return dates.map(() => null as number | null);
    const base = last;
    let cur = base;
    return dates.map((d) => {
      const v = byDate.get(d);
      if (v && v > 0) cur = v;
      return Math.round((((cur - base) / base) * 100) * 100) / 100;
    });
  };

  const spySeries = buildSeries(new Map(spyBars.map((b) => [b.date, b.close])));
  // Missing QQQ is unavailable (null), never a flat 0% series.
  const qqqAvailable = qqqBars.length > 5;
  const qqqSeries = qqqAvailable ? buildSeries(new Map(qqqBars.map((b) => [b.date, b.close]))) : null;

  const excluded: { symbol: string; reason: string }[] = [
    ...invalidWeightSyms.map((symbol) => ({ symbol, reason: "missing/invalid market-value weight" })),
    ...truncatedSyms.map((symbol) => ({ symbol, reason: `beyond ${MAX_BENCH_HOLDINGS}-holding benchmark cap` })),
  ];
  const activeSyms: string[] = [];
  const symSeries = new Map<string, (number | null)[]>();
  const symCloseMaps = new Map<string, Map<string, number>>();
  const minOverlap = Math.min(10, Math.floor(dates.length * 0.5));
  for (const sym of syms) {
    const bars = histMap.get(sym);
    if (!bars) { excluded.push({ symbol: sym, reason: "price history unavailable" }); continue; }
    const closes = convertedCloses(sym, bars);
    if (!closes) { excluded.push({ symbol: sym, reason: "CAD holding excluded — daily USD/CAD history unavailable for currency conversion (not mixed at par)" }); continue; }
    const overlapCnt = dates.reduce((cnt, d) => cnt + (closes.has(d) ? 1 : 0), 0);
    if (overlapCnt < minOverlap) { excluded.push({ symbol: sym, reason: `insufficient overlapping trading days (${overlapCnt}/${dates.length})` }); continue; }
    activeSyms.push(sym);
    symSeries.set(sym, buildSeries(closes));
    symCloseMaps.set(sym, closes);
  }
  if (!activeSyms.length) return { ok: false, error: "No holdings could be benchmarked (history/FX unavailable)", excluded };

  const activeWTotal = activeSyms.reduce((a, sym) => a + (weights.get(sym) || 0), 0) || 1;
  const weightCoveragePct = Number(((activeWTotal) * 100).toFixed(1));
  const portSeries = dates.map((_, idx) => {
    let val = 0;
    for (const sym of activeSyms) {
      const w = (weights.get(sym) || 0) / activeWTotal;
      val += (symSeries.get(sym)?.[idx] ?? 0) * w;
    }
    return Math.round(val * 100) / 100;
  });

  const corrRows = activeSyms.map((s1) => ({
    symbol: s1,
    values: activeSyms.map((s2) => s1 === s2 ? 1 : pearsonCorrByDates(dates, symCloseMaps.get(s1)!, symCloseMaps.get(s2)!)),
  }));
  let corrSum = 0, corrCnt = 0;
  for (let i = 0; i < activeSyms.length; i++) {
    for (let j = i + 1; j < activeSyms.length; j++) {
      const cv = corrRows[i].values[j];
      if (cv != null && Number.isFinite(cv)) { corrSum += cv; corrCnt++; }
    }
  }
  const avgCorr = corrCnt > 0 ? Math.round((corrSum / corrCnt) * 100) / 100 : null;
  const portReturn = portSeries[portSeries.length - 1] ?? null;
  const spyReturn = spySeries[spySeries.length - 1] ?? null;
  const qqqReturn = qqqSeries ? (qqqSeries[qqqSeries.length - 1] ?? null) : null;
  const alphaVsSpy = portReturn != null && spyReturn != null ? Math.round((portReturn - spyReturn) * 100) / 100 : null;
  const diversificationVerdict = activeSyms.length < 2 || avgCorr == null
    ? "Add 2+ benchmarked stocks to measure correlation"
    : avgCorr >= 0.68 ? "High Overlap (Stocks move together)"
    : avgCorr >= 0.42 ? "Moderate Diversification"
    : "Well Diversified (Low Overlap)";

  return {
    ok: true,
    period: range,
    dates,
    portfolio: portSeries,
    spy: spySeries,
    qqq: qqqSeries,
    qqq_available: qqqAvailable,
    portReturn,
    spyReturn,
    qqqReturn,
    alphaVsSpy,
    avgCorr,
    diversificationVerdict,
    corrMatrix: { labels: activeSyms, rows: corrRows },
    holdings_input: rawSyms.length,
    holdings_benchmarked: activeSyms,
    excluded,
    weight_coverage_pct: weightCoveragePct,
    weights_basis: hasWeights
      ? "Caller-supplied market values (price x shares, converted to one currency), duplicates aggregated; renormalized over benchmarked holdings only"
      : "Equal weight (no market-value weights supplied), duplicates aggregated",
    return_basis: hasCad && fxAvailable
      ? "Price-only return (dividends excluded), CAD holdings converted to USD at daily USD/CAD closes; SPY/QQQ in USD. Fixed start-of-period weights, no rebalancing/fees/taxes."
      : "Price-only return (dividends excluded) in USD; SPY/QQQ in USD. Fixed start-of-period weights, no rebalancing/fees/taxes.",
    currency: "USD",
  };
}

async function handleDigest(codeParam: string | null, method: string, bodyText?: string, action = "") {
  checkSyncRateLimit(String(codeParam || "digest"), 30);
  await ensurePersistLoaded();
  const code = String(codeParam || "LOCAL").trim().toUpperCase().replace(/[^A-Z0-9]/g, "") || "LOCAL";
  const syncToken = code.toLowerCase();
  let parsed: any = {};
  if (method === "POST" && bodyText) {
    try { parsed = JSON.parse(bodyText); } catch { throw new Error("DIGEST_ERROR:Invalid JSON payload."); }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) parsed = {};
  }
  let alertEntry = ALERT_STORE.get(code);
  if (!alertEntry) {
    const kvA = await kvMirror(`mp:alert:${code}`);
    if (kvA && typeof kvA === "object") { alertEntry = kvA; ALERT_STORE.set(code, kvA); }
  }
  alertEntry = alertEntry || { rules: [], updatedAt: "" };
  let syncEntry = SYNC_STORE.get(syncToken)?.data || SYNC_STORE.get(code)?.data;
  if (!syncEntry && normalizeAndValidateSyncToken(syncToken)) {
    const kvS = await kvMirror(`mp:sync:${syncToken}`);
    if (kvS) { syncEntry = kvS; SYNC_STORE.set(syncToken, { ts: Date.now(), data: kvS }); }
  }
  const rawSyms: string[] = Array.isArray(parsed.symbols) && parsed.symbols.length
    ? parsed.symbols
    : [
        ...((syncEntry?.activeTrades || []).map((t: any) => t.symbol)),
        ...((syncEntry?.watchlist || []).map((w: any) => w.symbol)),
        ...((alertEntry.rules || []).map((r: any) => r.symbol)),
      ];
  // No invented default holdings: with nothing tracked the digest says so
  // instead of reporting NVDA/AAPL/... as if the user held them.
  const targetSyms = [...new Set(rawSyms.map((s) => String(s || "").trim().toUpperCase()).filter(Boolean))].slice(0, 10);
  const title = `MarketPulse Daily Digest (${torontoDateYmd()})`;
  if (!targetSyms.length) {
    const lines = ["No holdings, watchlist, or alert tickers are tracked for this code yet, so there is nothing to digest. Add holdings or alerts first."];
    return { ok: true, title, summary: lines.join("\n"), lines, count: 0, sent: [] as string[], empty: true };
  }

  const items = (await Promise.all(targetSyms.map((s) => scanSectorSym(s, isCaListedSym(s) ? "TSX" : "US", "ETFS", false).catch(() => null)))).filter(Boolean) as any[];
  if (!items.length) {
    const lines = [`Tracked ${targetSyms.length} ticker(s) (${targetSyms.join(", ")}), but live quotes were unavailable from upstream feeds right now.`];
    return { ok: false, error: "Upstream quotes unavailable for tracked tickers right now", title, summary: lines.join("\n"), lines, count: 0, sent: [] as string[] };
  }
  const sorted = [...items].sort((a, b) => (b.change_pct ?? -Infinity) - (a.change_pct ?? -Infinity));
  const topGainer = sorted[0];
  const topDrop = sorted[sorted.length - 1];
  const money = (it: any) => `${it.native_currency === "CAD" ? "CA$" : "$"}${it.price}`;
  const buyZones = items.filter((it) => (it.buy_high > 0 && it.price <= it.buy_high) || (it.rsi != null && it.rsi > 0 && it.rsi < 38));
  const lines: string[] = [];
  if (topGainer) lines.push(`Top Mover: ${topGainer.symbol} ${topGainer.change_pct >= 0 ? "+" : ""}${topGainer.change_pct}% (${money(topGainer)})`);
  if (topDrop && topDrop.symbol !== topGainer?.symbol) lines.push(`Biggest Dip: ${topDrop.symbol} ${topDrop.change_pct >= 0 ? "+" : ""}${topDrop.change_pct}% (${money(topDrop)})`);
  if (buyZones.length) lines.push(`Buy Zone / Oversold: ${buyZones.map((x) => `${x.symbol} (RSI ${x.rsi ?? "--"})`).join(", ")}`);
  else lines.push("No holdings currently flashing Buy-Zone / RSI < 38.");
  const scored = items.filter((x) => x.conviction_score != null);
  if (scored.length) {
    const avgTech = Math.round(scored.reduce((s, x) => s + x.conviction_score, 0) / scored.length);
    lines.push(`Avg Sector Technical Score: ${avgTech}/100 across ${scored.length} ticker(s) of ${items.length} fetched.`);
  } else {
    lines.push(`Avg Sector Technical Score: N/A (no scored tickers among ${items.length} fetched).`);
  }

  const summary = lines.join("\n");
  let sent: string[] = [];
  if (action === "send") {
    const cfg = {
      ntfyTopic: parsed.ntfyTopic || alertEntry.ntfyTopic || syncEntry?.ntfyTopic,
      webhookUrl: parsed.webhookUrl || alertEntry.webhookUrl,
      tgBotToken: parsed.tgBotToken || alertEntry.tgBotToken,
      tgChatId: parsed.tgChatId || alertEntry.tgChatId,
    };
    if (cfg.webhookUrl && !(await isSafePublicWebhookUrl(cfg.webhookUrl))) {
      cfg.webhookUrl = undefined;
    }
    sent = await deliverWebhookAlert(cfg, title, summary);
  }
  return { ok: true, title, summary, lines, count: items.length, sent };
}

async function handleAllocate(amountParam = "5000", horizonParam = "long", riskParam = "balanced", currencyParam = "USD", bypass = false, styleParam = "balanced") {
  const amount = Math.min(100_000_000, Math.max(10, Number(amountParam) || 5000));
  const horizon = horizonParam === "short" || horizonParam === "blend" ? horizonParam : "long";
  const risk = riskParam === "conservative" || riskParam === "aggressive" ? riskParam : "balanced";
  const currency = currencyParam === "CAD" ? "CAD" : "USD";
  const style = styleParam === "income" || styleParam === "growth" || styleParam === "preservation" ? styleParam : "balanced";
  const cacheKey = `allocate_v2_${style}_${horizon}_${risk}_${currency}`;
  const cachedBase = getCached(cacheKey, 45_000, bypass);

  let base: any = cachedBase;
  if (!base) {
    const extraSyms =
      style === "income"
        ? (currency === "CAD" ? ["SCHD", "JEPI", "JEPQ", "VDY.TO", "VOO"] : ["SCHD", "JEPI", "JEPQ", "VOO"])
        : style === "growth"
          ? ["QQQ", "VOO", "SMH", "BRK-B"]
          : style === "preservation"
            ? (currency === "CAD" ? ["SGOV", "BND", "GLD", "BRK-B", "VOO", "SCHD", "VDY.TO"] : ["SGOV", "BND", "GLD", "BRK-B", "VOO", "SCHD"])
            : ["VOO", "QQQ", "SCHD", "SGOV"];

    const [briefing, etfList] = await Promise.all([
      handleDailyBriefing(bypass),
      scanSymbols(extraSyms, bypass),
    ]);
    const usdCad = briefing?.fx?.usd_cad != null ? Number(briefing.fx.usd_cad) : null; // no invented FX rate

    const tagged = new Map<string, any>();
    const classifyExtra = (sym: string) => {
      if (sym === "SGOV" || sym === "BND") return "Bond / Cash ETF";
      if (sym === "GLD") return "Gold ETF";
      if (sym === "JEPI" || sym === "JEPQ" || sym === "SCHD" || sym === "VDY.TO") return "Income ETF";
      if (sym === "BRK-B") return "Fortress Equity";
      return "ETF";
    };
    const addPool = (arr: any[], defaultClass: string, useExtraClassifier = false) => {
      for (const x of arr || []) {
        if (!x?.symbol) continue;
        if (!tagged.has(x.symbol)) {
          tagged.set(x.symbol, { ...x, asset_class: useExtraClassifier ? classifyExtra(x.symbol) : defaultClass });
        }
      }
    };
    addPool(etfList, "ETF", true);
    addPool(briefing?.top_5_must_buys, "Stock");
    addPool(briefing?.wait_or_watch_list, "Stock");
    addPool(briefing?.top_5_dividends, "Dividend");
    addPool(briefing?.top_5_canadian, "Canadian");
    addPool(briefing?.top_5_crypto, "Crypto");

    const BOND_SYMS = new Set(["SGOV", "BND"]);

    const candidates = Array.from(tagged.values()).map((x) => {
      // No defaults: missing conviction/checklist/CAGR/beta/growth stays null
      // and the candidate is excluded below rather than scored on invented data.
      const upside = x.analyst_upside_pct != null ? Number(x.analyst_upside_pct) : null;
      const cagr = x.cagr_5y != null ? Number(x.cagr_5y) : null; // realized chart CAGR, signed
      const cagrYears = x.realized_cagr_years != null ? Number(x.realized_cagr_years) : null;
      const isCryptoSym = x.asset_class === "Crypto" || String(x.symbol).endsWith("-USD");
      // Crypto staking yield is not a dividend and is never counted as one;
      // a missing yield stays null (unknown), never 0.
      const divY = isCryptoSym ? null : (x.div_yield != null ? Number(x.div_yield) : null);
      // For scoring only: crypto's dividend term is genuinely nil, while a
      // stock/ETF with unknown yield cannot be scored on yield at all.
      const yieldForScore = isCryptoSym ? 0 : divY;
      const conv = x.conviction_score != null ? Number(x.conviction_score) : null;
      const chk = x.checklist_score != null ? Number(x.checklist_score) : null;
      const beta = x.beta != null ? Number(x.beta) : null;
      const revGrowth = x.revenue_growth_pct != null ? Number(x.revenue_growth_pct) : null;
      const annVol = x.ann_volatility_pct != null ? Number(x.ann_volatility_pct) : null;
      const maxDd = x.max_drawdown_pct != null ? Number(x.max_drawdown_pct) : null;
      const stopPct = x.stop_loss_pct != null ? Math.max(2, Math.abs(Number(x.stop_loss_pct))) : null;
      const inBuyZone = Boolean(x.buy_high && x.price && x.price <= x.buy_high);
      const isStrongBuy = String(x.action || "").includes("STRONG BUY");
      const isWait = String(x.action || "").includes("WAIT") || String(x.action || "").includes("WATCH");
      const isAnyEtf = x.asset_class.includes("ETF") || ETF_STRUCTURAL_META[x.symbol] != null;
      const isIncomeEtf = x.asset_class === "Income ETF";
      const isDiv = x.asset_class === "Dividend" || isIncomeEtf || (divY != null && divY >= 2.5);
      const isCrypto = isCryptoSym;
      const rrRatio = upside != null && stopPct != null ? Number((Math.max(0, upside) / stopPct).toFixed(2)) : null;
      const cadBonus = currency === "CAD" && x.native_currency === "CAD" ? 7 : 0;
      const needsYield = style === "income" || style === "preservation" || horizon !== "short";
      const hasQualityScores = conv != null && chk != null;
      const qualityPts = hasQualityScores ? chk! * 0.55 + conv! * 0.4 : (isAnyEtf ? Math.max(0, 30 - (annVol ?? 30)) * 2.2 + (inBuyZone ? 10 : 0) : 0);
      const eligible = (isAnyEtf || hasQualityScores) && beta != null && annVol != null && maxDd != null
        && (!needsYield || yieldForScore != null)
        && (style !== "income" || divY != null)
        && (horizon === "short" && style === "balanced" ? upside != null : cagr != null)
        && (style !== "growth" || revGrowth != null);

      const shortScore = !eligible || upside == null ? null :
        upside * 1.45 + (conv ?? (isAnyEtf ? Math.max(0, 30 - annVol) * 1.8 : 0)) * 0.65 + (rrRatio ?? 0) * 6 +
        (inBuyZone ? 14 : 0) + (isStrongBuy ? 10 : 0) - (isWait ? 14 : 0) + cadBonus;

      const longScore = !eligible || cagr == null || yieldForScore == null ? null :
        cagr * 2.2 + yieldForScore * 2.4 + qualityPts +
        (isAnyEtf ? (risk === "conservative" ? 24 : risk === "balanced" ? 14 : 6) : 0) +
        (isDiv && risk !== "aggressive" ? 8 : 0) -
        (BOND_SYMS.has(x.symbol) && style !== "preservation" ? 35 : 0) -
        (isCrypto && risk === "conservative" ? 999 : isCrypto && risk === "balanced" ? 12 : 0) + cadBonus;

      const effDiv = divY == null ? null : Math.min(8.5, divY) + Math.max(0, divY - 8.5) * 0.3;
      const incomeScore = !eligible || cagr == null || effDiv == null ? null :
        effDiv * 11.5 + qualityPts +
        Math.max(-18, (1.15 - beta) * 16) +
        Math.max(-12, (26 - annVol) * 0.45) +
        (inBuyZone ? 10 : 0) + (isIncomeEtf ? 16 : 0) +
        (horizon === "short" ? (upside ?? 0) * 0.45 + (inBuyZone ? 8 : 0) : cagr * 0.85) + cadBonus;

      const growthScore = !eligible || cagr == null || revGrowth == null ? null :
        cagr * 2.75 + revGrowth * 0.35 + (upside ?? 0) * 1.15 + (conv ?? (isAnyEtf ? Math.max(0, 35 - annVol) * 1.5 : 0)) * 0.5 +
        (inBuyZone ? 11 : 0) +
        (horizon === "short" ? (upside ?? 0) * 0.85 : cagr * 0.6) -
        (isCrypto && risk !== "aggressive" ? 999 : 0) + cadBonus;

      const preservationScore = !eligible || yieldForScore == null ? null :
        (chk != null ? chk * 0.6 : (isAnyEtf ? Math.max(0, 30 - annVol) * 1.5 : 0)) +
        Math.max(-25, (1.0 - beta) * 32) +
        Math.max(-20, (24 - annVol) * 0.85) +
        Math.max(-20, (20 + maxDd) * 0.75) +
        yieldForScore * 3.8 +
        (BOND_SYMS.has(x.symbol) ? (risk === "conservative" ? 34 : 22) : 0) +
        (horizon === "long" && cagr != null ? cagr * 0.9 : 0) + cadBonus;

      const blendScore = shortScore != null && longScore != null ? shortScore * 0.45 + longScore * 0.55 : longScore ?? shortScore;
      let activeScore = horizon === "short" ? shortScore : horizon === "long" ? longScore : blendScore;
      if (style === "income") activeScore = incomeScore;
      else if (style === "growth") activeScore = growthScore;
      else if (style === "preservation") activeScore = preservationScore;

      return {
        ...x,
        eligible,
        upside_clamped: upside != null ? Number(upside.toFixed(1)) : null,
        cagr_clamped: cagr != null ? Number(cagr.toFixed(1)) : null,
        realized_cagr_years: cagrYears,
        div_yield_clamped: divY != null ? Number(divY.toFixed(2)) : null,
        beta: beta != null ? Number(beta.toFixed(2)) : null,
        ann_volatility_pct: annVol != null ? Number(annVol.toFixed(1)) : null,
        max_drawdown_pct: maxDd != null ? Number(maxDd.toFixed(1)) : null,
        is_bond: BOND_SYMS.has(x.symbol),
        is_income_etf: isIncomeEtf || ["JEPI", "JEPQ", "SCHD", "VDY.TO"].includes(x.symbol),
        in_buy_zone: inBuyZone,
        rr_ratio: rrRatio,
        short_score: shortScore != null ? Number(shortScore.toFixed(1)) : null,
        long_score: longScore != null ? Number(longScore.toFixed(1)) : null,
        active_score: activeScore != null ? Number(activeScore.toFixed(1)) : null,
      };
    });

    const filtered = candidates.filter((c) => {
      if (!c.eligible || c.active_score == null) return false;
      if (style === "income") {
        if (c.asset_class === "Crypto" || c.is_bond || c.symbol === "GLD") return false;
        return c.div_yield_clamped != null && c.div_yield_clamped >= 2.2;
      }
      if (style === "growth") {
        if (c.is_bond || c.symbol === "GLD" || c.symbol === "JEPI" || c.symbol === "VZ" || c.symbol === "O" || c.symbol === "EMA.TO") return false;
        if (risk !== "aggressive" && c.asset_class === "Crypto") return false;
        if (risk === "conservative" && c.beta > 1.35) return false;
        return true;
      }
      if (style === "preservation") {
        if (c.asset_class === "Crypto") return false;
        const etfOk = c.asset_class.includes("ETF") || ETF_STRUCTURAL_META[c.symbol] != null;
        return c.beta <= 0.85 && (etfOk || (c.checklist_score || 0) >= 65);
      }
      if (risk === "conservative") return c.asset_class !== "Crypto" && !c.is_bond && ((c.asset_class.includes("ETF") || ETF_STRUCTURAL_META[c.symbol] != null) || (c.checklist_score || 0) >= 60);
      if (risk === "balanced") return (!c.is_bond && c.asset_class !== "Crypto") || c.symbol === "BTC-USD";
      return !c.is_bond;
    });

    filtered.sort((a, b) => b.active_score - a.active_score);

    const picks: any[] = [];
    const seen = new Set<string>();
    const addPick = (c: any, role: string) => {
      if (!c || seen.has(c.symbol)) return false;
      seen.add(c.symbol);
      picks.push({ ...c, role });
      return true;
    };

    // No forced picks: selection is purely by active_score below.
    for (const c of filtered) {
      if (picks.length >= 5) break;
      if (c.asset_class === "Crypto" && picks.some((p) => p.asset_class === "Crypto")) continue;
      if (currency === "USD" && style === "income" && c.native_currency === "CAD" && picks.filter((p) => p.native_currency === "CAD").length >= 1) continue;
      const role =
        style === "income"
          ? c.native_currency === "CAD"
            ? "Canadian TFSA Cash Payer"
            : (c.div_yield_clamped ?? 0) >= 5
              ? "High-Yield Cash Engine"
              : "Dividend King Compounder"
          : style === "growth"
            ? c.asset_class === "Crypto"
              ? "Asymmetric Growth Sleeve"
              : c.in_buy_zone
                ? "Discounted Growth Entry"
                : "High-CAGR Compounder"
            : style === "preservation"
              ? "Low-Volatility Safety Anchor"
              : horizon === "short"
                ? c.in_buy_zone
                  ? "Buy-Zone Bounce"
                  : "High-Upside Swing"
                : horizon === "blend"
                  ? c.long_score >= c.short_score
                    ? "Long-Term Compounder"
                    : "Tactical Upside"
                  : (c.div_yield_clamped ?? 0) >= 3
                    ? "Dividend Compounder"
                    : "High-CAGR Growth";
      addPick(c, role);
    }

    // Assign weights tailored to style + risk, normalized to 100%
    let pcts: number[] = [];
    if (style === "preservation") {
      const presetByRisk: Record<string, number[]> = {
        conservative: [30, 25, 15, 15, 15],
        balanced: [20, 15, 15, 25, 25],
        aggressive: [15, 10, 15, 35, 25],
      };
      const tpl = presetByRisk[risk] || presetByRisk.balanced;
      pcts = picks.map((_, i) => tpl[i] ?? 10);
      const s = pcts.reduce((a, b) => a + b, 0) || 100;
      pcts = pcts.map((w) => Math.max(5, Math.round((w / s) * 100)));
      pcts[0] += 100 - pcts.reduce((a, b) => a + b, 0);
    } else {
      const rawWeights = picks.map((p, idx) => {
        const spread = Math.max(0, p.active_score - (filtered[Math.min(filtered.length - 1, 6)]?.active_score || 0));
        let w = style === "income" ? Math.min(34, 18 + Math.sqrt(spread) * 2.1) : Math.max(12, spread + 25);
        if (p.asset_class === "Crypto") w = Math.min(w, risk === "aggressive" ? 20 : 10);
        if (idx === 0) w *= 1.08;
        return w;
      });
      const wSum = rawWeights.reduce((s, w) => s + w, 0) || 1;
      pcts = rawWeights.map((w) => Math.max(10, Math.round((w / wSum) * 100)));
      const diff = 100 - pcts.reduce((s, p) => s + p, 0);
      if (pcts.length) pcts[0] += diff;
    }

    const pickQuoteTimes = picks.map((pk: any) => pk.quote_time).filter(Boolean).sort();
    base = {
      updated_at: pickQuoteTimes.length ? pickQuoteTimes[0] : null,
      data_as_of: pickQuoteTimes.length ? pickQuoteTimes[0] : null,
      usd_cad: usdCad,
      picks: picks.map((p, i) => ({ ...p, weight_pct: pcts[i] })),
    };
    setCached(cacheKey, base);
  }

  const usdCad = base.usd_cad != null ? Number(base.usd_cad) : null;
  const picks = (base.picks || []).map((p: any) => {
    const allocUser = Number(((amount * p.weight_pct) / 100).toFixed(2));
    const nativeCurr = p.native_currency === "CAD" ? "CAD" : "USD";
    let allocInNative: number | null = allocUser;
    if (currency !== nativeCurr) allocInNative = usdCad != null && usdCad > 0 ? (currency === "USD" ? allocUser * usdCad : allocUser / usdCad) : null;

    const estShares = allocInNative != null && p.price > 0 ? Number((allocInNative / p.price).toFixed(3)) : null;
    // Hypothetical scenario only, never a forecast: the realized CAGR over
    // its actual (~2y) chart span is repeated unchanged. Yield is NOT
    // added (price CAGR already reflects reinvestment in adj. terms and
    // adding yield/2 double-counted); dividend income is shown separately.
    // Short horizon uses the analyst-target upside as-is, no haircut blend.
    const cagrPct = p.cagr_clamped != null && p.cagr_clamped > -100 ? p.cagr_clamped : null;
    const est1yPct = horizon === "short"
      ? (p.upside_clamped != null && p.upside_clamped > -100 ? p.upside_clamped : null)
      : cagrPct;
    const estAnnualCagr = cagrPct;
    const compound = (pct: number | null, years: number) =>
      pct != null && 1 + pct / 100 > 0 ? Number((allocUser * Math.pow(1 + pct / 100, years)).toFixed(2)) : null;
    const proj1y = compound(est1yPct, 1);
    const proj5y = compound(estAnnualCagr, 5);
    const proj10y = compound(estAnnualCagr, 10);
    const isCryptoPick = p.asset_class === "Crypto" || String(p.symbol).endsWith("-USD");
    const annualDiv = isCryptoPick ? 0
      : p.div_yield_clamped != null ? Number(((allocUser * p.div_yield_clamped) / 100).toFixed(2)) : null;

    const qNote = p.checklist_score != null ? `Quality ${p.checklist_score}/100` : "ETF diversified basket";
    const convNote = p.conviction_score != null ? `Conviction ${p.conviction_score}/100` : "ETF basket";
    const whyHere =
      style === "income"
        ? `${p.role}: Pays ~${p.div_yield_clamped}% annual cash yield (est. ${currency === "CAD" ? "CA$" : "$"}${(annualDiv ?? 0).toFixed(2)}/yr on this slice) • Beta ${p.beta}x • ${qNote}.`
        : style === "preservation"
          ? `${p.role}: Defensive Beta ${p.beta}x with ~${p.ann_volatility_pct}% volatility (max dip ${p.max_drawdown_pct}%)${(p.div_yield_clamped ?? 0) > 0 ? ` + ${p.div_yield_clamped}% cash yield` : ""}.`
          : style === "growth"
            ? `${p.role}: ${p.cagr_clamped}%/yr realized over ~${p.realized_cagr_years ?? "?"}y chart history (past growth, not a forecast)${(p.upside_clamped ?? 0) > 0 ? ` + ${p.upside_clamped}% 1Y analyst upside` : ""}${p.in_buy_zone ? " • Inside Buy Zone!" : ""} • ${convNote}.`
            : horizon === "short"
              ? `${p.role}: ${p.in_buy_zone ? "Currently inside its Buy Zone" : `${(p.upside_clamped ?? 0) >= 0 ? "+" : ""}${p.upside_clamped ?? "N/A"}% 1Y analyst-target upside`} • ${convNote} • Risk/Reward ${p.rr_ratio ?? "N/A"}x.`
              : `${p.role}: ${p.cagr_clamped}%/yr realized over ~${p.realized_cagr_years ?? "?"}y chart history (past growth, not a forecast)${(p.div_yield_clamped ?? 0) > 0 ? ` + ${p.div_yield_clamped}% dividend yield` : isCryptoPick ? " • No dividend (staking yield not counted)" : ""} • ${qNote}.`;

    return {
      symbol: p.symbol,
      name: p.name,
      asset_class: p.asset_class,
      role: p.role,
      native_currency: nativeCurr,
      price: p.price,
      change_pct: p.change_pct,
      weight_pct: p.weight_pct,
      alloc_amount: allocUser,
      est_shares: estShares,
      action: p.action,
      buy_low: p.buy_low,
      buy_high: p.buy_high,
      stop_loss: p.stop_loss,
      stop_loss_pct: p.stop_loss_pct,
      conviction_score: p.conviction_score,
      checklist_score: p.checklist_score,
      div_yield: p.div_yield_clamped,
      realized_cagr_pct: p.cagr_clamped,
      realized_cagr_years: p.realized_cagr_years ?? null,
      scenario_basis: horizon === "short"
        ? "1Y value repeats analyst-target upside; 5Y/10Y repeat realized chart CAGR — hypothetical, not a forecast"
        : `Repeats ${p.cagr_clamped}%/yr realized over ~${p.realized_cagr_years ?? "?"}y chart history — hypothetical, not a forecast`,
      beta: p.beta,
      ann_volatility_pct: p.ann_volatility_pct,
      max_drawdown_pct: p.max_drawdown_pct,
      est_1y_roi_pct: est1yPct,
      est_annual_cagr_pct: estAnnualCagr,
      projected_1y: proj1y,
      projected_5y: proj5y,
      projected_10y: proj10y,
      annual_dividend: annualDiv,
      why_here: whyHere,
    };
  });

  const sumOrNull = (k: string) => picks.length && picks.every((x: any) => x[k] != null) ? Number(picks.reduce((s: number, x: any) => s + x[k], 0).toFixed(2)) : null;
  const tot1y = sumOrNull("projected_1y");
  const tot5y = sumOrNull("projected_5y");
  const tot10y = sumOrNull("projected_10y");
  const totDiv = picks.length && picks.every((x: any) => x.annual_dividend != null)
    ? Number(picks.reduce((s: number, x: any) => s + x.annual_dividend, 0).toFixed(2)) : null;
  const monthlyDiv = totDiv != null ? Number((totDiv / 12).toFixed(2)) : null;
  const portYieldPct = picks.length && picks.every((x: any) => x.annual_dividend != null)
    ? Number(picks.reduce((s: number, x: any) => s + ((x.div_yield ?? 0) * x.weight_pct) / 100, 0).toFixed(2)) : null;
  const portBeta = picks.length && picks.every((x: any) => x.beta != null) ? Number(picks.reduce((s: number, x: any) => s + (x.beta * x.weight_pct) / 100, 0).toFixed(2)) : null;
  const portVolPct = picks.length && picks.every((x: any) => x.ann_volatility_pct != null) ? Number(picks.reduce((s: number, x: any) => s + (x.ann_volatility_pct * x.weight_pct) / 100, 0).toFixed(1)) : null;
  const portMaxDdPct = picks.length && picks.every((x: any) => x.max_drawdown_pct != null) ? Number(picks.reduce((s: number, x: any) => s + (x.max_drawdown_pct * x.weight_pct) / 100, 0).toFixed(1)) : null;

  const styleLabels: Record<string, string> = {
    income: "Income & Cash Flow",
    growth: "Growth & Compounding",
    preservation: "Wealth Preservation",
    balanced: "Balanced All-Rounder",
  };

  const insufficient = picks.length < 5;
  const insufficientReason = picks.length === 0
    ? `No candidates met the ${styleLabels[style] || style} (${horizon}, ${risk} risk) criteria with verified data right now, so no allocation is shown rather than filling the plan with mismatched picks. Try a different style/risk or refresh later.`
    : insufficient
      ? `Only ${picks.length} of 5 slots could be filled with candidates meeting the ${styleLabels[style] || style} criteria with verified data; weights are normalized over those ${picks.length} and the shortfall is disclosed rather than padded with mismatched picks.`
      : null;
  const strategySummary = picks.length === 0 ? insufficientReason :
    style === "income"
      ? `Income Style (${horizon}, ${risk} risk): Targets monthly & quarterly cash flow (${portYieldPct != null ? `~${portYieldPct}% portfolio yield` : "portfolio yield unavailable"}${monthlyDiv != null ? `, ~${currency === "CAD" ? "CA$" : "$"}${monthlyDiv.toFixed(2)}/mo` : ""}) from dividend ETFs, REITs, pipelines & blue chips.`
      : style === "growth"
        ? `Growth Style (${horizon}, ${risk} risk): Maximizes long-term compounding & upside across Nasdaq/semiconductor ETFs and high-CAGR AI/cloud leaders (Portfolio Beta ${portBeta != null ? `${portBeta}x` : "unavailable"}).`
        : style === "preservation"
          ? `Wealth Preservation Style (${horizon}, ${risk} risk): Aims to protect principal using US T-Bills (SGOV), Bonds (BND), Gold (GLD) & blue chips (Beta ${portBeta != null ? `${portBeta}x` : "unavailable"} • weighted-avg max dip ${portMaxDdPct != null ? `${portMaxDdPct}%` : "unavailable"}, ignoring correlation).`
          : horizon === "short"
            ? `Balanced Blend — Short-Term ROI (${risk} risk): Prioritizes buy-zone entries, analyst 1-year upside, and tight stop-loss risk/reward ratios.`
            : horizon === "blend"
              ? `Balanced Blend — Short + Long ROI (${risk} risk): Pairs a core long-term compounding sleeve with high-conviction 1–12 month upside setups.`
              : `Balanced Blend — Long-Term (${risk} risk): Multi-year scenario repeating realized ~2y chart CAGR (not a forecast), plus quality/moat and ETF diversification.`;

  return {
    ok: true,
    updated_at: base.updated_at ?? null,
    data_as_of: base.data_as_of ?? null,
    amount,
    currency,
    usd_cad: usdCad,
    style,
    requested_style: styleParam,
    style_label: styleLabels[style] || styleLabels.balanced,
    insufficient_data: insufficient,
    insufficient_reason: insufficientReason,
    picks_count: picks.length,
    picks_target: 5,
    horizon,
    risk,
    strategy_summary: strategySummary,
    totals: {
      invested: amount,
      projected_1y: tot1y,
      roi_1y_pct: tot1y != null ? Number((((tot1y - amount) / amount) * 100).toFixed(1)) : null,
      projected_5y: tot5y,
      roi_5y_pct: tot5y != null ? Number((((tot5y - amount) / amount) * 100).toFixed(1)) : null,
      projected_10y: tot10y,
      roi_10y_pct: tot10y != null ? Number((((tot10y - amount) / amount) * 100).toFixed(1)) : null,
      annual_dividend: totDiv,
      monthly_dividend: monthlyDiv,
      portfolio_yield_pct: portYieldPct,
      portfolio_beta: portBeta,
      est_volatility_pct: portVolPct,
      weighted_avg_volatility_pct: portVolPct,
      weighted_6m_max_dd_pct: portMaxDdPct,
      weighted_avg_max_dd_pct: portMaxDdPct,
      risk_note: "Volatility and max drawdown are simple weight-averages of each pick's own figures, ignoring correlation between holdings — they are NOT the portfolio's actual volatility or drawdown (diversification usually makes the real figures lower, and in a crash correlations rise).",
    },
    picks,
    scenario_note: "1Y/5Y/10Y values are hypothetical scenarios that repeat each pick's realized CAGR over its actual ~2y chart span (short horizon: analyst-target upside). Past growth repeating is not a forecast; yield is shown separately and is not compounded into the scenario. Crypto staking yield is not counted as a dividend.",
    disclaimer: "Educational planning scenarios based on current prices, realized ~2y chart growth, analyst targets, volatility/beta, and dividend yields. Not a forecast and not personalized financial advice.",
  };
}

const GURU_MANAGERS = [
  { id: "buffett", name: "Warren Buffett", fund: "Berkshire Hathaway Inc.", cik: "0001067983", style: "MOAT", styleBadge: "Wide-Moat Value & Blue-Chip Compounders", philosophy: "Buy durable competitive moats with strong cash flow and pricing power, and hold across multi-decade market cycles.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001067983" },
  { id: "ackman", name: "Bill Ackman", fund: "Pershing Square Inc.", cik: "0002026053", style: "GROWTH", styleBadge: "Concentrated Free-Cash-Flow Compounders", philosophy: "Concentrate capital in 8–12 simple, predictable, free-cash-flow generative market leaders with high barriers to entry.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0002026053" },
  { id: "druckenmiller", name: "Stanley Druckenmiller", fund: "Duquesne Family Office LLC", cik: "0001536411", style: "GROWTH", styleBadge: "Secular Inflections, Biotech & AI Tech", philosophy: "Identify multi-quarter macro and technology inflection points early, concentrate into winners, and rotate decisively.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001536411" },
  { id: "lilu", name: "Li Lu", fund: "Himalaya Capital Management LLC", cik: "0001709323", style: "MOAT", styleBadge: "Ultra-Concentrated Value Monopolies", philosophy: "Wait patiently for rare mispricings in dominant global businesses, then hold a concentrated 6–10 stock portfolio.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001709323" },
  { id: "gerstner", name: "Brad Gerstner", fund: "Altimeter Capital Management, LP", cik: "0001541617", style: "GROWTH", styleBadge: "AI Compute, Software & Digital Platforms", philosophy: "Back category-defining cloud software, AI infrastructure, and digital consumer franchises with expanding operating leverage.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001541617" },
  { id: "akre", name: "Chuck Akre", fund: "Akre Capital Management LLC", cik: "0001112520", style: "MOAT", styleBadge: "Three-Legged Stool High-ROE Compounders", philosophy: "Focus on extraordinary businesses earning high returns on capital with long reinvestment runways and trustworthy leadership.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001112520" },
  { id: "smith", name: "Terry Smith", fund: "Fundsmith LLP", cik: "0001569205", style: "MOAT", styleBadge: "High-ROCE Global Quality Compounders", philosophy: "Buy resilient global businesses earning high cash returns on capital, don't overpay, and minimize portfolio turnover.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001569205" },
  { id: "dalio", name: "Bridgewater Associates", fund: "Bridgewater Associates, LP (Ray Dalio Founded)", cik: "0001350694", style: "MACRO", styleBadge: "All-Weather Diversified Global Equities", philosophy: "Spread risk across broad equity indices, technology leaders, healthcare, and inflation hedges rather than betting on one outcome.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001350694" },
  { id: "tepper", name: "David Tepper", fund: "Appaloosa LP", cik: "0001656456", style: "MACRO", styleBadge: "Catalyst Macro, Memory & Tech Contrarian", philosophy: "Combine top-down liquidity analysis with high-conviction positions in cyclical AI hardware, semiconductors, and global tech.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001656456" },
  { id: "klarman", name: "Seth Klarman", fund: "Baupost Group LLC", cik: "0001061768", style: "MOAT", styleBadge: "Margin-of-Safety Value Investing", philosophy: "Protect downside first by buying cash-generative businesses and special situations well below conservative intrinsic value.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001061768" },
  { id: "cpp", name: "CPP Investments", fund: "Canada Pension Plan Investment Board", cik: "0001283718", style: "MACRO", styleBadge: "Canadian National Pension 13F Equities", philosophy: "Canada's national pension manager investing globally across institutional core technology, financials, healthcare, and real assets.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001283718" },
  { id: "burry", name: "Michael Burry", fund: "Scion Asset Management, LLC", cik: "0001649339", style: "MACRO", styleBadge: "Deep-Value Contrarian (Archived Last 13F)", philosophy: "Buy out-of-favor contrarian turnarounds trading at depressed multiples; shown with last official SEC 13F report date.", source_url: "https://www.sec.gov/edgar/browse/?CIK=0001649339", archived: true },
];

function parse13fInfoTable(xml: string) {
  const rows = xmlAll(xml, "infoTable");
  const byCusip = new Map<string, { cusip: string; name: string; value: number; shares: number }>();
  let optionsCount = 0;
  let optionsValueRaw = 0;
  let principalCount = 0;
  for (const r of rows) {
    const putCall = xmlTag(r, "putCall").toUpperCase();
    const valN = Number(String(xmlTag(r, "value") || "0").replace(/,/g, "")) || 0;
    if (putCall) { optionsCount++; optionsValueRaw += valN; continue; }
    if (xmlTag(r, "sshPrnamtType").toUpperCase() === "PRN") principalCount++;
    const cusip = cleanHtmlEntities(xmlTag(r, "cusip")).toUpperCase();
    if (!cusip) continue;
    const name = cleanHtmlEntities(xmlTag(r, "nameOfIssuer"));
    const val = valN;
    const shrs = Number(String(xmlTag(r, "sshPrnamt") || "0").replace(/,/g, "")) || 0;
    const prev = byCusip.get(cusip);
    if (prev) { prev.value += val; prev.shares += shrs; }
    else byCusip.set(cusip, { cusip, name, value: val, shares: shrs });
  }
  const items = Array.from(byCusip.values()).sort((a, b) => b.value - a.value);
  const ratios = items.slice(0, 10).filter((x) => x.shares > 0).map((x) => x.value / x.shares).sort((a, b) => a - b);
  const medRatio = ratios.length ? ratios[Math.floor(ratios.length / 2)] : null;
  // Value-unit heuristic, disclosed (P1-25): 13F "value" was reported in
  // $ thousands pre-2023 and in dollars since; if the median implied
  // price (value/shares, top-10) is < $1.50 the filing is treated as
  // $ thousands (x1000). This can misfire for penny/bond-heavy books, so
  // handleGurus re-validates against live prices and reports the check.
  const mult = medRatio != null && medRatio < 1.5 ? 1000 : 1;
  const totalVal = items.reduce((s, x) => s + x.value * mult, 0);
  return {
    items, totalVal, mult, optionsCount, optionsValueRaw, principalCount,
    median_implied_price_raw: medRatio != null ? Number(medRatio.toFixed(4)) : null,
    value_unit_basis: medRatio == null
      ? "Value unit unvalidated — no top-10 holding with shares to infer $ vs $ thousands; treated as dollars"
      : `Median implied price of top-10 holdings (raw value/shares) = ${medRatio.toFixed(4)}; ${mult === 1000 ? "< 1.5 so values treated as $ thousands (x1000)" : ">= 1.5 so values treated as dollars"}. Heuristic — re-validated against live prices where possible.`,
    denominator_basis: `Weights/total cover non-option holdings only: ${optionsCount} put/call row(s) excluded from the denominator${optionsCount ? ` (raw option value ${optionsValueRaw} in filing units, excluded)` : ""}${principalCount ? `; ${principalCount} principal-amount (PRN, e.g. bond) row(s) included at reported value, share counts are principal not shares` : ""}.`,
  };
}

async function fetchOneGuru13F(g: typeof GURU_MANAGERS[number], bypass = false) {
  const ck = `guru_13f:${g.cik}`;
  const hit = getCached(ck, 21_600_000, bypass);
  if (hit) return hit;

  try {
    const subRes = await fetch(`https://data.sec.gov/submissions/CIK${g.cik}.json`, { headers: SEC_UA, signal: AbortSignal.timeout(8000) });
    if (!subRes.ok) return null;
    const sub: any = await subRes.json();
    const rec = sub?.filings?.recent;
    const forms: string[] = rec?.form || [];
    // Amendments handled (P1-25): 13F-HR/A for a period supersedes the
    // original 13F-HR for that same report period. Pick, per distinct
    // report period (newest first), the latest-filed HR or HR/A.
    const byPeriod = new Map<string, number>();
    for (let i = 0; i < forms.length; i++) {
      if (forms[i] !== "13F-HR" && forms[i] !== "13F-HR/A") continue;
      const period = String(rec.reportDate?.[i] || "");
      if (!period) continue;
      const existing = byPeriod.get(period);
      if (existing == null || String(rec.filingDate?.[i] || "") > String(rec.filingDate?.[existing] || "")) byPeriod.set(period, i);
    }
    const idxList = Array.from(byPeriod.entries()).sort((a, b) => b[0].localeCompare(a[0])).slice(0, 2).map(([, i]) => i);
    if (!idxList.length) return null;

    const cikNum = Number(g.cik);
    const loadXml = async (idx: number) => {
      const accRaw = String(rec.accessionNumber[idx] || "");
      const acc = accRaw.replace(/-/g, "");
      const dirRes = await fetch(`https://www.sec.gov/Archives/edgar/data/${cikNum}/${acc}/index.json`, { headers: SEC_UA, signal: AbortSignal.timeout(7000) });
      if (!dirRes.ok) return null;
      const dir: any = await dirRes.json();
      const dirNames: string[] = (dir?.directory?.item || []).map((x: any) => String(x.name || ""));
      const xmlFile = dirNames.find((n: string) => /infotable/i.test(n) && n.toLowerCase().endsWith(".xml"))
        || dirNames.find((n: string) => n.toLowerCase().endsWith(".xml") && !/primary|xsl|filingsummary/i.test(n))
        || dirNames.find((n: string) => n.toLowerCase().endsWith(".xml") && !n.toLowerCase().includes("primary"));
      if (!xmlFile) return null;
      const xmlRes = await fetch(`https://www.sec.gov/Archives/edgar/data/${cikNum}/${acc}/${xmlFile}`, { headers: SEC_UA, signal: AbortSignal.timeout(9000) });
      if (!xmlRes.ok) return null;
      const parsed = parse13fInfoTable(await xmlRes.text());
      return {
        ...parsed,
        filed: String(rec.filingDate[idx] || ""),
        period: String(rec.reportDate[idx] || ""),
        form_type: String(rec.form[idx] || "13F-HR"),
        is_amendment: String(rec.form[idx] || "") === "13F-HR/A",
        accRaw,
        filingUrl: `https://www.sec.gov/Archives/edgar/data/${cikNum}/${acc}/${accRaw}-index.htm`,
      };
    };

    const [cur, prev] = await Promise.all([
      loadXml(idxList[0]),
      idxList[1] != null ? loadXml(idxList[1]).catch(() => null) : Promise.resolve(null),
    ]);
    if (!cur || !cur.items.length) return null;

    const prevMap = new Map<string, number>();
    if (prev) prev.items.forEach((x) => prevMap.set(x.cusip, x.shares));

    const gapMonths = prev?.period && cur.period
      ? Math.round((Date.parse(cur.period + "T00:00:00Z") - Date.parse(prev.period + "T00:00:00Z")) / (30.44 * 86_400_000))
      : null;
    const comparisonLabel = !prev
      ? "No earlier 13F period found — no quarter-over-quarter comparison"
      : gapMonths != null && Math.abs(gapMonths - 3) <= 1
        ? `Share change vs previous quarter (${prev.period} to ${cur.period}); unadjusted for stock splits between periods, so a split can look like a buy/trim`
        : `Share change vs ${prev.period} (${gapMonths ?? "?"} months earlier — NOT a consecutive quarter; gap may reflect missing/late filings). Unadjusted for stock splits between periods.`;
    const topHoldings = cur.items.slice(0, 8).map((x) => {
      const prevSh = prevMap.get(x.cusip) ?? 0;
      let move = "HOLD", qoqPct: number | null = null;
      if (!prev) move = "REPORTED";
      else if (prevSh === 0 && x.shares > 0) move = "NEW BUY";
      else if (prevSh > 0) {
        qoqPct = Number((((x.shares - prevSh) / prevSh) * 100).toFixed(1));
        if (qoqPct >= 5) move = `ADDED +${qoqPct}%`;
        else if (qoqPct <= -5) move = `TRIMMED ${qoqPct}%`;
        else move = "CORE HOLD";
      }
      const usdVal = x.value * cur.mult;
      return {
        cusip: x.cusip,
        issuer_name: x.name,
        shares: Math.round(x.shares),
        prev_shares: Math.round(prevSh),
        value_usd: Math.round(usdVal),
        raw_value: x.value,
        weight_pct: Number(((usdVal / (cur.totalVal || 1)) * 100).toFixed(2)),
        move,
        qoq_pct: qoqPct,
      };
    });

    return setCached(ck, {
      ...g,
      entity_name: sub?.name || g.fund,
      filed_date: cur.filed,
      period_date: cur.period,
      form_type: cur.form_type,
      is_amendment: cur.is_amendment,
      amendment_note: cur.is_amendment ? "Latest filing for this period is a 13F-HR/A amendment, which supersedes the original 13F-HR for the same period" : "Original 13F-HR (no later amendment for this period found in recent filings)",
      prev_period_date: prev?.period || null,
      prev_form_type: prev?.form_type || null,
      comparison_label: comparisonLabel,
      comparison_gap_months: gapMonths,
      filing_url: cur.filingUrl,
      holdings_count: cur.items.length,
      options_count: cur.optionsCount,
      denominator_basis: cur.denominator_basis,
      value_unit_basis: cur.value_unit_basis,
      median_implied_price_raw: cur.median_implied_price_raw,
      total_value_usd: Math.round(cur.totalVal),
      total_value_basis: "Sum of non-option holdings at reported value (options excluded from denominator); see value_unit_basis/denominator_basis",
      mult: cur.mult,
      holdings: topHoldings,
    });
  } catch (e: any) {
    console.warn(`[MultiBagger:${sym}] Scan failed:`, e?.message || e);
    return null;
  }
}

/** Verified SEC EDGAR 13F-HR Superinvestor Portfolios + Live Short-Term Market Pulse. */
async function handleGurus(bypass = false) {
  const ck = "gurus_live_v1";
  const hit = getCached(ck, 60_000, bypass);
  if (hit) return hit;

  // Fetch managers in polite pools of 3 (SEC rate-limit friendly; individual 13Fs are cached 6h)
  const rawGurus: any[] = [];
  for (let i = 0; i < GURU_MANAGERS.length; i += 3) {
    const res = await Promise.all(GURU_MANAGERS.slice(i, i + 3).map((g) => fetchOneGuru13F(g, bypass)));
    for (const r of res) if (r) rawGurus.push(r);
  }

  // Batch-resolve all top CUSIPs to exchange tickers via OpenFIGI + Yahoo search fallback
  const cusipEntries: { cusip: string; name: string }[] = [];
  const seenC = new Set<string>();
  for (const g of rawGurus) {
    for (const h of g.holdings || []) {
      if (!seenC.has(h.cusip)) { seenC.add(h.cusip); cusipEntries.push({ cusip: h.cusip, name: h.issuer_name }); }
    }
  }
  const cMap = await resolveCusipsToTickers(cusipEntries);

  // Gather all unique tradable tickers + short-term macro indicators (ES=F, NQ=F, ^VIX, GC=F)
  const symSet = new Set<string>(["ES=F", "NQ=F", "^VIX", "GC=F"]);
  for (const g of rawGurus) {
    for (const h of g.holdings || []) {
      const m = cMap.get(h.cusip);
      if (m?.ticker) symSet.add(m.ticker);
    }
  }

  // Fetch live quotes + 20D/RSI technicals in batched parallel calls
  const allSyms = Array.from(symSet);
  const quotesMap: Record<string, any> = {};
  const [fx] = await Promise.all([
    fetchFxRate(bypass),
    (async () => {
      for (let i = 0; i < allSyms.length; i += 14) {
        const batch = allSyms.slice(i, i + 14);
        await Promise.all(batch.map(async (sym) => {
          try {
            const it = await scanSectorSym(sym, sym.endsWith(".TO") ? "TSX" : "US", "EQUITY", bypass);
            if (it) quotesMap[sym] = it;
            else {
              const t = await fetchRealtimeTick(sym, bypass);
              quotesMap[sym] = {
                symbol: sym, name: DISPLAY_NAMES[sym] || t.longName || sym, native_currency: t.currency || "USD",
                price: t.livePrice, change_pct: t.regChgPct ?? null, rsi: null, support_20d: null, div_yield: null,
              };
            }
          } catch {}
        }));
      }
    })(),
  ]);

  // Attach resolved tickers & re-verify 13F multiplier against live market price
  const managers = rawGurus.map((g) => {
    const hs = (g.holdings || []).map((h: any) => {
      const info = cMap.get(h.cusip);
      const ticker = info?.ticker || null;
      const q = ticker ? quotesMap[ticker] : null;
      return {
        ...h,
        sym: ticker || h.issuer_name.split(" ")[0],
        ticker,
        security_type: info?.securityType || "Equity",
        live_price: q?.price ?? null,
        change_pct: q?.change_pct ?? null,
        rsi: q?.rsi ?? null,
        support_20d: q?.support_20d ?? null,
        div_yield: q?.div_yield ?? null,
        native_currency: q?.native_currency || "USD",
      };
    });

    // Double check AUM scale vs live stock price, and disclose the check
    // (P1-25): corrected / consistent / not enough live prices to validate.
    let correctedTotalUsd = g.total_value_usd;
    let valueUnitValidation = "Not validated against live prices (fewer than 2 top holdings with a live price > $2) — heuristic unit only";
    const priceChecked = hs.filter((x: any) => x.live_price > 2 && x.shares > 0 && x.raw_value > 0);
    if (priceChecked.length >= 2) {
      const ratios = priceChecked.map((x: any) => (x.raw_value / x.shares) / x.live_price).sort((a: number, b: number) => a - b);
      const med = ratios[Math.floor(ratios.length / 2)];
      if (med < 0.01 && g.mult === 1) {
        correctedTotalUsd = g.total_value_usd * 1000;
        hs.forEach((x: any) => { x.value_usd *= 1000; });
        valueUnitValidation = `Corrected x1000 after live-price check (${priceChecked.length} holdings; median implied/live price ratio ${med.toFixed(4)})`;
      } else if (med > 100 && g.mult === 1000) {
        correctedTotalUsd = Math.round(g.total_value_usd / 1000);
        hs.forEach((x: any) => { x.value_usd = Math.round(x.value_usd / 1000); });
        valueUnitValidation = `Corrected /1000 after live-price check (${priceChecked.length} holdings; median implied/live price ratio ${med.toFixed(1)})`;
      } else {
        valueUnitValidation = `Consistent with live prices (${priceChecked.length} holdings checked; median implied/live price ratio ${med.toFixed(3)}; period-end vs current prices differ, so this is a scale check only)`;
      }
    }

    const topSumW = hs.reduce((s: number, x: any) => s + (x.weight_pct || 0), 0) || 1;
    const finalHoldings = hs.map((x: any) => ({
      ...x,
      copy_weight_pct: Number(((x.weight_pct / topSumW) * 100).toFixed(1)),
    }));
    return {
      ...g,
      total_value_usd: correctedTotalUsd,
      value_unit_validation: valueUnitValidation,
      top8_coverage_pct: Number(topSumW.toFixed(1)),
      // Copy weights renormalize the top 8 to 100% — disclosed, with the
      // top-8 share of the reported (non-option) total alongside (P1-25).
      copy_weight_basis: `copy_weight_pct renormalizes only the top 8 holdings to 100%; those top 8 are ${Number(topSumW.toFixed(1))}% of the reported non-option 13F total (weight_pct). Copying them is not copying the full portfolio.`,
      holdings: finalHoldings,
    };
  });

  // Compute Consensus Most-Owned Verified Tickers across active (non-archived) 13F managers
  const consensusMap = new Map<string, { sym: string; name: string; count: number; owners: string[] }>();
  const qoqMoves: any[] = [];
  for (const m of managers) {
    if (m.archived) continue;
    for (const h of m.holdings || []) {
      if (h.ticker && quotesMap[h.ticker]) {
        const cur = consensusMap.get(h.ticker) || { sym: h.ticker, name: quotesMap[h.ticker].name || h.issuer_name, count: 0, owners: [] };
        if (!cur.owners.includes(m.name)) { cur.count++; cur.owners.push(m.name); }
        consensusMap.set(h.ticker, cur);
      }
      if (h.move === "NEW BUY" || String(h.move).startsWith("ADDED") || String(h.move).startsWith("TRIMMED")) {
        qoqMoves.push({
          guru: m.name,
          fund: m.fund,
          filed_date: m.filed_date,
          filing_url: m.filing_url,
          sym: h.ticker || h.issuer_name,
          ticker: h.ticker,
          issuer_name: h.issuer_name,
          action: h.move,
          weight_pct: h.weight_pct,
          value_usd: h.value_usd,
          qoq_pct: h.qoq_pct,
          priority: h.move === "NEW BUY" ? 3 : h.move.startsWith("ADDED") ? 2 : 1,
        });
      }
    }
  }
  const consensus = Array.from(consensusMap.values()).sort((a, b) => b.count - a.count).slice(0, 10);
  qoqMoves.sort((a, b) => b.priority - a.priority || b.weight_pct - a.weight_pct);

  return setCached(ck, {
    ok: true,
    updated_at: new Date().toISOString(),
    source: "SEC EDGAR Official Form 13F-HR/HR-A & OpenFIGI + Yahoo Finance Live Quotes",
    methodology_note: "13F is a delayed quarter-end snapshot of long US-listed positions only (no shorts, cash, bonds outside 13F, or non-US holdings). Weights exclude put/call rows from the denominator. Amendments (13F-HR/A) supersede the original for the same period. Share changes are vs the previous found period (labelled per manager; may not be consecutive) and are unadjusted for splits. Value unit ($ vs $ thousands) is a disclosed heuristic re-validated against live prices where possible.",
    fx,
    macro_tape: {
      es: quotesMap["ES=F"] || null,
      nq: quotesMap["NQ=F"] || null,
      vix: quotesMap["^VIX"] || null,
      gold: quotesMap["GC=F"] || null,
    },
    quotes: quotesMap,
    consensus,
    recent_13f_moves: qoqMoves.slice(0, 8),
    managers,
  });
}

/** Verified Legal Insider Trading Tracker (SEC EDGAR Form 4 + Nasdaq + Yahoo Ownership/SEDI). */
async function handleInsider(symbolParam = "", modeParam = "all", bypass = false) {
  const sym = normSymInput(symbolParam || "NVDA") || "NVDA";
  const mode = String(modeParam || "all").toLowerCase();

  // Market-wide Form 4 stream + mega-cap insider leaders (cached 8m)
  const marketCacheKey = "insider_market_sample_v2";
  const loadMarketRadar = async () => {
    const hit = getCached(marketCacheKey, 480_000, bypass);
    if (hit) return hit;

    const today = new Date().toISOString().slice(0, 10);
    const past4d = new Date(Date.now() - 4 * 86_400_000).toISOString().slice(0, 10);
    let eftsHits: any[] = [];
    try {
      const rE = await fetch(`https://efts.sec.gov/LATEST/search-index?forms=4&dateRange=custom&startdt=${past4d}&enddt=${today}`, {
        headers: SEC_UA,
        signal: AbortSignal.timeout(7500),
      });
      if (rE.ok) {
        const jE: any = await rE.json();
        eftsHits = (jE?.hits?.hits || []).slice(0, 80);
      }
    } catch {}

    // Deduplicate by accession prefix/issuer so we sample diverse companies quickly
    const chosen: any[] = [];
    const seenIssuers = new Set<string>();
    for (const h of eftsHits) {
      const src = h._source || {};
      const ciks: string[] = src.ciks || [];
      const issuerKey = ciks[ciks.length - 1] || src.adsh || h._id;
      if (seenIssuers.has(issuerKey)) continue;
      seenIssuers.add(issuerKey);
      chosen.push(h);
      if (chosen.length >= 30) break;
    }

    const parsedTxns: any[] = [];
    for (let i = 0; i < chosen.length; i += 6) {
      const res = await Promise.all(chosen.slice(i, i + 6).map(async (h) => {
        try {
          const src = h._source || {};
          const [adsh, fname] = String(h._id || "").split(":");
          const issuerCikNum = Number(src.ciks?.[src.ciks.length - 1] || src.ciks?.[0] || 0);
          if (!issuerCikNum || !adsh || !fname) return [];
          const acc = adsh.replace(/-/g, "");
          const rawFname = fname.replace(/^xsl[^/]+\//, "");
          const xmlUrl = `https://www.sec.gov/Archives/edgar/data/${issuerCikNum}/${acc}/${rawFname}`;
          const htmlUrl = src.xsl
            ? `https://www.sec.gov/Archives/edgar/data/${issuerCikNum}/${acc}/${src.xsl}/${rawFname}`
            : `https://www.sec.gov/Archives/edgar/data/${issuerCikNum}/${acc}/${adsh}-index.htm`;
          const xr = await fetch(xmlUrl, { headers: SEC_UA, signal: AbortSignal.timeout(5000) });
          if (!xr.ok) return [];
          return parseForm4Xml(await xr.text(), String(src.file_date || ""), xmlUrl, htmlUrl, String(src.form || "4"), adsh);
        } catch {
          return [];
        }
      }));
      for (const a of res) parsedTxns.push(...a);
    }

    const dedupedTxns = dedupeForm4Txns(parsedTxns);
    // Same $ threshold for buys and sales (was asymmetric $2k/$10k).
    const buys = dedupedTxns.filter((t) => t.code === "P" && !t.is_derivative && t.symbol && t.shares > 0 && t.value_usd >= 10000)
      .sort((a, b) => b.file_date.localeCompare(a.file_date) || b.value_usd - a.value_usd)
      .slice(0, 12);
    const sales = dedupedTxns.filter((t) => t.code === "S" && !t.is_derivative && t.symbol && t.shares > 0 && t.value_usd >= 10000)
      .sort((a, b) => b.file_date.localeCompare(a.file_date) || b.value_usd - a.value_usd)
      .slice(0, 12);

    // Enrich top buys & sales with live quotes so users see Insider Cost vs Current Price
    const topTickers = Array.from(new Set([...buys.slice(0, 8), ...sales.slice(0, 8)].map((x) => x.symbol))).slice(0, 14);
    const livePx: Record<string, { price: number; change_pct: number | null }> = {};
    await Promise.all(topTickers.map(async (tk) => {
      try {
        const q = await fetchRealtimeTick(tk, false);
        if (q?.livePrice) livePx[tk] = { price: q.livePrice, change_pct: q.regChgPct ?? null };
      } catch {}
    }));
    const attachLive = (arr: any[]) => arr.map((t) => {
      const q = livePx[t.symbol];
      return {
        ...t,
        live_price: q?.price ?? null,
        live_chg_pct: q?.change_pct ?? null,
        vs_insider_pct: q?.price && t.price > 0 ? Number((((q.price - t.price) / t.price) * 100).toFixed(1)) : null,
      };
    });

    // Also pull 3M/12M official Nasdaq open-market insider counts across major market leaders
    const LEADERS = ["NVDA", "AAPL", "MSFT", "AMZN", "META", "TSLA", "GOOGL", "OXY", "INTC", "JPM"];
    const leaders = (await Promise.all(LEADERS.map(async (tk) => {
      const [nq, q] = await Promise.all([
        fetchNasdaqInsiderSummary(tk, false).catch((e: any) => { console.warn(`[InsiderRadar:${tk}] Nasdaq failed:`, e?.message || e); return null; }),
        fetchRealtimeTick(tk, false).catch((e: any) => { console.warn(`[InsiderRadar:${tk}] Tick failed:`, e?.message || e); return null; }),
      ]);
      if (!nq) return null;
      return {
        symbol: tk,
        price: q?.livePrice ?? null,
        change_pct: q?.regChgPct ?? null,
        buys_3m: nq.buys_3m,
        sells_3m: nq.sells_3m,
        buys_12m: nq.buys_12m,
        sells_12m: nq.sells_12m,
        shares_bought_12m: nq.shares_bought_12m,
        shares_sold_12m: nq.shares_sold_12m,
        counts_source: "Nasdaq Insider Trades (published 3M/12M)",
        top_recent: nq.rows?.[0] || null,
      };
    }))).filter(Boolean);

    return setCached(marketCacheKey, {
      scanned_filings: chosen.length,
      efts_hits_sampled: eftsHits.length,
      window: `${past4d} to ${today}`,
      sample_note: `Sample only — not market-wide complete: up to 80 SEC EFTS Form 4 hits from ${past4d} to ${today}, one filing per issuer, max 30 issuers (${chosen.length} scanned). Buys/sales shown are non-derivative open-market trades >= US$10,000 in that sample, amendments deduped.`,
      market_buys: attachLive(buys),
      market_sales: attachLive(sales),
      recent_filings: dedupedTxns.filter((t) => t.symbol && t.shares > 0).slice(0, 20),
      leaders,
    });
  };

  // Searched Ticker Deep SEC Form 4 + Nasdaq + Yahoo Ownership/SEDI + Live Quote
  const [secData, nqData, yqData, tick, radar] = await Promise.all([
    fetchSecInsidersForSymbol(sym, 100, bypass),
    fetchNasdaqInsiderSummary(sym, bypass),
    fetchYahooQuoteSummary(sym, bypass),
    fetchRealtimeTick(sym, bypass).catch((e: any) => { console.warn(`[Insider:${sym}] Tick failed:`, e?.message || e); return null; }),
    loadMarketRadar(),
  ]);

  const isCa = isCaListedSym(sym);
  let txns: any[] = [];
  let dataSource = isCa ? "Canada SEDI / Yahoo Finance (.TO)" : "SEC EDGAR Official Form 4";
  if (secData?.transactions?.length) {
    txns = secData.transactions;
  } else if (yqData?.insider_transactions?.length) {
    dataSource = isCa ? "Yahoo Finance / SEDI (Canadian Disclosures)" : "Yahoo Finance Insider Disclosures";
    txns = yqData.insider_transactions.map((t: any) => ({
      ...t,
      symbol: sym,
      issuer_name: DISPLAY_NAMES[sym] || sym,
      source: t.source || dataSource,
    }));
  }

  const livePrice = tick?.livePrice ?? null;
  const enrichedTxns = txns.map((t) => ({
    ...t,
    vs_insider_pct: livePrice && t.price > 0 ? Number((((livePrice - t.price) / t.price) * 100).toFixed(1)) : null,
  }));

  const cut90 = Date.now() - 90 * 86_400_000;
  const in90 = (t: any) => { const ts = Date.parse(String(t.tx_date || t.file_date || "")); return Number.isFinite(ts) && ts >= cut90; };
  const pBuysAll = enrichedTxns.filter((t) => t.code === "P" && !t.is_derivative);
  const sSalesAll = enrichedTxns.filter((t) => t.code === "S" && !t.is_derivative);
  const pBuys = pBuysAll.filter(in90);
  const sSales = sSalesAll.filter(in90);
  const iBuybacks = enrichedTxns.filter((t) => t.code === "I");
  const sPlanSales = sSales.filter((t) => t.is_10b5_1);
  const sDiscSales = sSales.filter((t) => !t.is_10b5_1);
  const isInsiderUnavailable = !secData && !nqData && !(yqData?.insider_transactions?.length);
  const buysLocal = Number(pBuys.reduce((s, x) => s + (x.value_local ?? x.value_usd ?? 0), 0).toFixed(2));
  const sellsLocal = Number(sSales.reduce((s, x) => s + (x.value_local ?? x.value_usd ?? 0), 0).toFixed(2));
  const buysUsd = Number(pBuys.reduce((s, x) => s + (x.value_usd ?? 0), 0).toFixed(2));
  const sellsUsd = Number(sSales.reduce((s, x) => s + (x.value_usd ?? 0), 0).toFixed(2));
  const buybackUsd = Number(iBuybacks.reduce((s, x) => s + (x.value_local ?? x.value_usd ?? 0), 0).toFixed(2));
  const execBuys = pBuys.filter((t) => /ceo|chief executive|cfo|chief financial|president|chair/i.test(t.role || "")).length;
  const insValPrefix = isCa ? "CA$" : "$";
  const dispBuys = isCa ? buysLocal : buysUsd;
  const dispSells = isCa ? sellsLocal : sellsUsd;

  let signal = isInsiderUnavailable ? "INSIDER DATA UNAVAILABLE" : "NEUTRAL / GRANTS & ROUTINE";
  let signalTone = "nt";
  let signalDetail = isInsiderUnavailable
    ? "SEC EDGAR, Nasdaq and Yahoo insider disclosure feeds returned no records right now."
    : "Recent disclosures are mostly scheduled equity awards, option exercises, or routine tax withholdings.";
  if (isInsiderUnavailable) {
    // keep unavailable status without falling back to NEUTRAL or 0-count narrative
  } else if (pBuys.length >= 2 && dispBuys > dispSells * 0.5) {
    signal = "STRONG CLUSTER INSIDER BUYING";
    signalTone = "up";
    signalDetail = `${pBuys.length} open-market cash purchases in the last 90 days (${insValPrefix}${dispBuys.toLocaleString()})${execBuys ? ` including ${execBuys} C-Suite buy(s)` : ""} — strong conviction signal.`;
  } else if (pBuys.length >= 1 && pBuys.length >= sDiscSales.length) {
    signal = "NET INSIDER CASH BUYING";
    signalTone = "up";
    signalDetail = `${pBuys.length} open-market cash buy(s) in the last 90 days totaling ${insValPrefix}${dispBuys.toLocaleString()} outpacing discretionary sales.`;
  } else if (sDiscSales.length >= 2 && dispSells > dispBuys * 3) {
    signal = "DISCRETIONARY INSIDER SELLING";
    signalTone = "dn";
    signalDetail = `${sDiscSales.length} unscheduled open-market sales in the last 90 days totaling ${insValPrefix}${Math.round(sDiscSales.reduce((s, x) => s + (x.value_local ?? x.value_usd ?? 0), 0)).toLocaleString()} vs ${pBuys.length} open buys.`;
  } else if (sPlanSales.length >= 1 && sSales.length > 0) {
    signal = "SCHEDULED 10b5-1 PLAN SELLING";
    signalTone = "am";
    signalDetail = `${sPlanSales.length} of ${sSales.length} open-market sales in the last 90 days were executed under pre-scheduled Rule 10b5-1 trading plans (often automated diversification/taxes).`;
  } else if (sSales.length > 0 && pBuys.length === 0) {
    signal = "MODERATE INSIDER SELLING";
    signalTone = "am";
    signalDetail = `${sSales.length} open-market sale(s) in the last 90 days (${insValPrefix}${dispSells.toLocaleString()}) with no open-market buys in that window.`;
  } else if (iBuybacks.length > 0) {
    signal = "CORPORATE SHARE BUYBACKS (ISSUER)";
    signalTone = "bl";
    signalDetail = `${iBuybacks.length} corporate issuer repurchase disclosures (${buybackUsd ? insValPrefix + Math.round(buybackUsd).toLocaleString() : "NCIB"}; e.g., TSX normal-course issuer bid) — verify executive trades on Canada SEDI.`;
  } else if (isCa) {
    signal = "CANADA SEDI DISCLOSURES (.TO)";
    signalTone = "bl";
    signalDetail = "Canadian TSX companies file executive & director insider trades on SEDI (sedi.ca) rather than US SEC Form 4.";
  }

  const filteredTxns = mode === "buys"
    ? enrichedTxns.filter((t) => t.code === "P")
    : mode === "sells"
      ? enrichedTxns.filter((t) => t.code === "S")
      : enrichedTxns;

  return {
    ok: true,
    fetched_at: new Date().toISOString(),
    updated_at: new Date().toISOString(),
    updated_et: getMarketHoursET().updated_et,
    symbol: sym,
    entity_name: secData?.entity_name || tick?.longName || DISPLAY_NAMES[sym] || sym,
    live_price: livePrice,
    live_chg_pct: tick?.regChgPct ?? null,
    native_currency: sym.endsWith(".TO") || tick?.currency === "CAD" ? "CAD" : "USD",
    data_source: dataSource,
    source: dataSource,
    delay_notice: "SEC EDGAR Form 4 (official filings) & Nasdaq 3M/12M summaries; live quote ~15m delayed",
    sec_submissions_url: secData?.sec_submissions_url || null,
    ownership: yqData ? {
      insiders_pct_held: yqData.insiders_pct_held,
      institutions_pct_held: yqData.institutions_pct_held,
      institutions_float_pct_held: yqData.institutions_float_pct_held,
      institutions_count: yqData.institutions_count,
      institution_holders: yqData.institution_holders || [],
      fund_holders: yqData.fund_holders || [],
      individual_holders: yqData.individual_holders || [],
    } : null,
    summary: {
      unavailable: isInsiderUnavailable,
      signal,
      signal_tone: signalTone,
      signal_detail: signalDetail,
      signal_window: "Trailing 90 days by transaction date (non-derivative open-market P/S)",
      recent_open_buys_90d: isInsiderUnavailable ? null : pBuys.length,
      recent_open_sales_90d: isInsiderUnavailable ? null : sSales.length,
      recent_open_buys: isInsiderUnavailable ? null : pBuys.length,
      recent_open_sales: isInsiderUnavailable ? null : sSales.length,
      sales_10b5_1: isInsiderUnavailable ? null : sPlanSales.length,
      sales_discretionary: isInsiderUnavailable ? null : sDiscSales.length,
      buys_usd_90d: isInsiderUnavailable || isCa ? null : buysUsd,
      sells_usd_90d: isInsiderUnavailable || isCa ? null : sellsUsd,
      buys_local_90d: isInsiderUnavailable ? null : buysLocal,
      sells_local_90d: isInsiderUnavailable ? null : sellsLocal,
      buys_usd: isInsiderUnavailable || isCa ? null : buysUsd,
      sells_usd: isInsiderUnavailable || isCa ? null : sellsUsd,
      ...resolveInsiderCounts(nqData, secData, yqData),
      coverage: secData?.coverage || null,
      shares_bought_12m: nqData?.shares_bought_12m ?? null,
      shares_sold_12m: nqData?.shares_sold_12m ?? null,
    },
    transactions: filteredTxns.slice(0, 35),
    all_transactions_count: enrichedTxns.length,
    market_radar: radar,
  };
}

/** Live Major Holders, Institutional, Mutual Fund & Individual Holders (Yahoo Finance QuoteSummary). */
async function handleHolders(symbolParam = "NVDA", bypass = false) {
  const sym = normSymInput(symbolParam || "NVDA") || "NVDA";
  const yq = await fetchYahooQuoteSummary(sym, bypass).catch((e: any) => { console.warn(`[Holders:${sym}] QuoteSummary failed:`, e?.message || e); return null; });
  return {
    symbol: sym,
    fetched_at: new Date().toISOString(),
    as_of: yq?.as_of || null,
    updated_et: getMarketHoursET().updated_et,
    source: yq ? "Yahoo Finance QuoteSummary (SEC 13F / N-PORT / Form 4)" : "Unavailable",
    delay_notice: "Institutional 13F & fund ownership filings (quarterly lag per SEC/Yahoo snapshot)",
    insiders_pct_held: yq?.insiders_pct_held ?? null,
    institutions_pct_held: yq?.institutions_pct_held ?? null,
    institutions_float_pct_held: yq?.institutions_float_pct_held ?? null,
    institutions_count: yq?.institutions_count ?? null,
    institution_holders: yq?.institution_holders || [],
    fund_holders: yq?.fund_holders || [],
    individual_holders: yq?.individual_holders || [],
  };
}

/** Automated same-sector peer comparison (cached 6h via SWR). */
const PEER_MAP: Record<string, string[]> = {
  NVDA: ["AMD", "AVGO", "TSM", "QCOM"],
  AMD: ["NVDA", "INTC", "AVGO", "QCOM"],
  AAPL: ["MSFT", "GOOGL", "AMZN", "META"],
  MSFT: ["AAPL", "GOOGL", "AMZN", "ORCL"],
  GOOGL: ["MSFT", "META", "AMZN", "AAPL"],
  AMZN: ["MSFT", "WMT", "GOOGL", "SHOP"],
  META: ["GOOGL", "NFLX", "SNAP", "MSFT"],
  TSLA: ["GM", "F", "TM", "RIVN"],
  "SHOP.TO": ["CSU.TO", "OTEX.TO", "AMZN", "CRM"],
  "TD.TO": ["RY.TO", "BNS.TO", "BMO.TO", "CM.TO"],
  "RY.TO": ["TD.TO", "BMO.TO", "BNS.TO", "CM.TO"],
  "ENB.TO": ["TRP.TO", "PPL.TO", "CNQ.TO", "SU.TO"],
  "CNQ.TO": ["SU.TO", "CVE.TO", "ENB.TO", "XOM"],
  "BCE.TO": ["T.TO", "RCI-B.TO", "VZ", "T"],
  SPY: ["VOO", "QQQ", "VTI", "XEQT.TO"],
  QQQ: ["SPY", "VGT", "XLK", "VOO"],
  "XEQT.TO": ["VEQT.TO", "VFV.TO", "XIU.TO", "SPY"],
  "VFV.TO": ["XEQT.TO", "VOO", "SPY", "XIU.TO"],
  "BTC-USD": ["ETH-USD", "SOL-USD", "COIN", "IBIT"],
  "ETH-USD": ["BTC-USD", "SOL-USD", "LINK-USD", "AVAX-USD"],
};
const SECTOR_PEER_FALLBACK: Record<string, string[]> = {
  Technology: ["AAPL", "MSFT", "NVDA", "GOOGL"],
  Financials: ["JPM", "RY.TO", "TD.TO", "BRK-B"],
  Energy: ["XOM", "CVX", "CNQ.TO", "ENB.TO"],
  Healthcare: ["LLY", "UNH", "JNJ", "ABBV"],
  Consumer: ["AMZN", "WMT", "COST", "KO"],
  Industrials: ["CAT", "HON", "GE", "CNR.TO"],
  Communication: ["GOOGL", "META", "NFLX", "DIS"],
  Utilities: ["NEE", "DUK", "FTS.TO", "EMA.TO"],
  "Utilities & Real Estate": ["NEE", "O", "FTS.TO", "REI-UN.TO"],
  "Real Estate": ["O", "AMT", "PLD", "REI-UN.TO"],
  Materials: ["LIN", "FCX", "AEM.TO", "NTR.TO"],
  "Broad ETFs": ["SPY", "VOO", "QQQ", "XEQT.TO"],
  Crypto: ["BTC-USD", "ETH-USD", "SOL-USD", "LINK-USD"],
};

async function handlePeers(symbolParam = "NVDA", bypass = false) {
  const sym = normSymInput(symbolParam || "NVDA") || "NVDA";
  const ck = `peers_v1:${sym}`;
  return withSWR(ck, 21_600_000, bypass, async () => {
    const baseYq = await fetchYahooQuoteSummary(sym, false).catch((e: any) => { console.warn(`[Peers:${sym}] QuoteSummary failed:`, e?.message || e); return null; });
    const secBucket = normalizeSectorBucket(baseYq?.sector || TICKER_PROFILE_DB[sym]?.sector || "", sym);
    const rawPeers = PEER_MAP[sym] || SECTOR_PEER_FALLBACK[secBucket] || ["AAPL", "MSFT", "NVDA", "SPY"];
    const peerSyms = [sym, ...rawPeers.filter((s) => s !== sym)].slice(0, 5);
    const rows = await Promise.all(peerSyms.map(async (s) => {
      const [tk, yq] = await Promise.all([
        fetchRealtimeTick(s, false).catch((e: any) => { console.warn(`[Peers:${sym}->${s}] Tick failed:`, e?.message || e); return null; }),
        fetchYahooQuoteSummary(s, false).catch((e: any) => { console.warn(`[Peers:${sym}->${s}] QuoteSummary failed:`, e?.message || e); return null; }),
      ]);
      const px = tk?.livePrice ?? null;
      const pe = yq?.trailing_pe ?? yq?.forward_pe ?? null;
      const peType = yq?.trailing_pe != null ? "trailing" : yq?.forward_pe != null ? "forward" : null;
      const revG = yq?.revenue_growth_pct ?? null;
      const pm = yq?.profit_margin_pct ?? null;
      const dy = yq?.dividend_yield_pct ?? null; // no static DB yield
      const dte = yq?.debt_to_equity ?? null;
      // Weighted components, no base 50; >=3/4 inputs (75% coverage) required.
      const comps: { w: number; v: number | null }[] = [
        { w: 30, v: pm != null ? (pm >= 15 ? 100 : pm >= 5 ? 60 : 0) : null },
        { w: 25, v: revG != null ? (revG >= 8 ? 100 : revG >= 0 ? 55 : 0) : null },
        { w: 20, v: dte != null ? (dte < 80 ? 100 : dte < 150 ? 55 : 0) : null },
        { w: 25, v: pe != null ? (pe > 0 && pe <= 30 ? 100 : pe > 30 && pe <= 50 ? 55 : 0) : null },
      ];
      const availW = comps.filter((c) => c.v != null).reduce((a, c) => a + c.w, 0);
      // Renormalize over AVAILABLE weight only (coverage gate >=70):
      // dividing by 100 penalized missing data as if it scored 0 (P1-29).
      const sc: number | null = availW >= 70
        ? Math.round(comps.reduce((a, c) => a + (c.v != null ? c.w * c.v : 0), 0) / availW)
        : null;
      return {
        symbol: s,
        name: DISPLAY_NAMES[s] || tk?.longName || s,
        is_target: s === sym,
        price: px != null ? Number(px.toFixed(px < 2 ? 4 : 2)) : null,
        change_pct: tk?.regChgPct != null ? Number(tk.regChgPct.toFixed(2)) : (tk?.prevClose && px != null ? Number((((px - tk.prevClose) / tk.prevClose) * 100).toFixed(2)) : null),
        session: tk?.session || null,
        change_basis: tk?.change_basis || null,
        currency: tk?.currency || (/\.(TO|V|NE|CN)$/.test(s) ? "CAD" : "USD"),
        pe: pe,
        pe_type: peType,
        data_source: "Yahoo Finance (quote + QuoteSummary)",
        revenue_growth_pct: revG,
        profit_margin_pct: pm,
        dividend_yield_pct: dy,
        safety_score: sc,
        score_coverage_pct: availW,
        safety_basis: sc != null
          ? `Weighted margin/growth/leverage/P-E components renormalized over available inputs (${availW}% coverage; >=70% required) — missing inputs are excluded, not scored 0`
          : `Insufficient data (${availW}% coverage; >=70% required) — no safety score`,
      };
    }));
    if (rows.every((r) => r.price == null && r.pe == null && r.revenue_growth_pct == null && r.profit_margin_pct == null)) {
      throw new Error(`PEERS_UNAVAILABLE:${sym}`);
    }
    return { symbol: sym, sector: secBucket, peers: rows, as_of: new Date().toISOString() };
  });
}

/** Historical OHLCV, Dividends & Stock Splits table endpoint (cached 15m via SWR). */
async function handleHistory(symbolParam = "NVDA", periodParam = "1y", bypass = false) {
  const sym = normSymInput(symbolParam || "NVDA") || "NVDA";
  const rangeMap: Record<string, string> = { "1mo": "1mo", "3mo": "3mo", "6mo": "6mo", ytd: "ytd", "1y": "1y", "2y": "2y", "5y": "5y", max: "10y" };
  const range = rangeMap[periodParam] || "1y";
  const interval = (range === "5y" || range === "10y") ? "1wk" : "1d";
  const ck = `hist_v1:${sym}:${range}`;
  return withSWR(ck, 900_000, bypass, async () => {
    const u = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(sym)}?range=${range}&interval=${interval}&events=div%2Csplit`;
    const res = await fetch(u, { headers: { "User-Agent": YF_UA }, signal: AbortSignal.timeout(7000) });
    if (!res.ok) throw new Error(`HISTORY_HTTP_${res.status}:${sym}`);
    const j: any = await res.json();
    const r = j?.chart?.result?.[0];
    if (!r) throw new Error(`HISTORY_EMPTY:${sym}`);
    const ts: number[] = r.timestamp || [];
    const q = r.indicators?.quote?.[0] || {};
    const adj = r.indicators?.adjclose?.[0]?.adjclose || [];
    const sub = normalizeYahooSubunit(r?.meta?.currency);
    const divScale = sub.div;
    const ohlcv: any[] = [];
    for (let i = ts.length - 1; i >= 0; i--) {
      if (!Number.isFinite(Number(ts[i])) || Number(ts[i]) <= 0) continue;
      if (q.close?.[i] == null || !Number.isFinite(Number(q.close[i]))) continue;
      const c = Number(q.close[i]) / divScale;
      if (!Number.isFinite(c)) continue;
      const dec = priceDecimals(c); // penny/crypto precision, not fixed 2dp (P1-27)
      const adjRaw = adj[i] != null && Number.isFinite(Number(adj[i])) ? Number(adj[i]) / divScale : null;
      const oRaw = q.open?.[i] != null && Number.isFinite(Number(q.open[i])) ? Number(q.open[i]) / divScale : null;
      const hRaw = q.high?.[i] != null && Number.isFinite(Number(q.high[i])) ? Number(q.high[i]) / divScale : null;
      const lRaw = q.low?.[i] != null && Number.isFinite(Number(q.low[i])) ? Number(q.low[i]) / divScale : null;
      ohlcv.push({
        date: new Date(Number(ts[i]) * 1000).toISOString().slice(0, 10),
        open: oRaw != null ? Number(oRaw.toFixed(dec)) : Number(c.toFixed(dec)),
        high: hRaw != null ? Number(hRaw.toFixed(dec)) : Number(c.toFixed(dec)),
        low: lRaw != null ? Number(lRaw.toFixed(dec)) : Number(c.toFixed(dec)),
        close: Number(c.toFixed(dec)),
        // Missing adjclose is null, never silently = close (P1-27).
        adj_close: adjRaw != null ? Number(adjRaw.toFixed(priceDecimals(adjRaw))) : null,
        volume: q.volume?.[i] != null && Number.isFinite(Number(q.volume[i])) ? Math.round(Number(q.volume[i])) : null,
      });
    }
    const divObj = r.events?.dividends || {};
    const dividends = Object.values(divObj)
      .map((d: any) => ({
        date: d.date ? new Date(Number(d.date) * 1000).toISOString().slice(0, 10) : "",
        amount: Number.isFinite(Number(d.amount)) ? Number(Number(d.amount).toFixed(4)) : 0,
      }))
      .filter((d) => d.date && d.amount > 0)
      .sort((a, b) => b.date.localeCompare(a.date));
    const splObj = r.events?.splits || {};
    const splits = Object.values(splObj)
      .map((s: any) => ({
        date: s.date ? new Date(Number(s.date) * 1000).toISOString().slice(0, 10) : "",
        ratio: s.splitRatio || `${s.numerator}:${s.denominator}`,
      }))
      .filter((s) => s.date)
      .sort((a, b) => b.date.localeCompare(a.date));
    const cap = range === "5y" || range === "10y" ? 600 : 300;
    const returned = ohlcv.slice(0, cap);
    return {
      symbol: sym,
      range,
      interval,
      currency: sub.currency || (isCaListedSym(sym) ? "CAD" : "USD"),
      fetched_at: new Date().toISOString(),
      source: "Yahoo Finance Chart API",
      delay_notice: isCaListedSym(sym) ? "TSX daily/weekly history (EOD / 15-min delayed)" : "Historical market bars (Yahoo Finance)",
      ohlcv: returned,
      // Actual span returned (P1-27): a 2y daily history sliced to 300
      // bars is ~14 months, not 2 years — say so.
      bars_total: ohlcv.length,
      bars_returned: returned.length,
      truncated: ohlcv.length > returned.length,
      span_start_date: returned.length ? returned[returned.length - 1].date : null,
      span_end_date: returned.length ? returned[0].date : null,
      span_label: returned.length
        ? `${returned.length} ${interval === "1wk" ? "weekly" : "daily"} bars, ${returned[returned.length - 1].date} to ${returned[0].date}${ohlcv.length > returned.length ? ` (truncated from ${ohlcv.length} bars fetched for range "${range}" — returned span is shorter than the range label)` : ""}`
        : "No bars returned",
      adj_close_available_bars: returned.filter((b) => b.adj_close != null).length,
      adj_close_note: returned.some((b) => b.adj_close == null)
        ? "adj_close is null where Yahoo did not provide it (not substituted with close); total-return math must skip those bars"
        : "adj_close provided by Yahoo for all returned bars",
      dividends,
      splits,
    };
  });
}

/**
 * Structural non-numeric ETF classification only (category, domicile, holds_us_equities flag).
 * No hardcoded MER/expense ratio, top holdings, sector weights, or country weights live here:
 * numeric look-through data must come from live Yahoo Finance FundProfile or remain null/unavailable.
 */
interface EtfMetaInfo {
  category: string;
  domicile: "US" | "CA";
  holds_us_equities: boolean;
}

const ETF_STRUCTURAL_META: Record<string, EtfMetaInfo> = {
  SPY: { category: "US Large-Cap Blend (S&P 500)", domicile: "US", holds_us_equities: true },
  VOO: { category: "US Large-Cap Blend (S&P 500)", domicile: "US", holds_us_equities: true },
  VTI: { category: "US Total Stock Market", domicile: "US", holds_us_equities: true },
  QQQ: { category: "US Large-Cap Growth (Nasdaq-100)", domicile: "US", holds_us_equities: true },
  SCHD: { category: "US Dividend Equity", domicile: "US", holds_us_equities: true },
  "VFV.TO": { category: "Canadian-Listed S&P 500 ETF", domicile: "CA", holds_us_equities: true },
  "ZSP.TO": { category: "Canadian-Listed BMO S&P 500 ETF", domicile: "CA", holds_us_equities: true },
  "XUS.TO": { category: "Canadian-Listed iShares S&P 500 ETF", domicile: "CA", holds_us_equities: true },
  "VUN.TO": { category: "Canadian-Listed Vanguard US Total Market ETF", domicile: "CA", holds_us_equities: true },
  "XUU.TO": { category: "Canadian-Listed iShares US Total Market ETF", domicile: "CA", holds_us_equities: true },
  "ZQQ.TO": { category: "Canadian-Listed BMO Nasdaq-100 Hedged ETF", domicile: "CA", holds_us_equities: true },
  "VSP.TO": { category: "Canadian-Listed Vanguard S&P 500 Hedged ETF", domicile: "CA", holds_us_equities: true },
  "XSP.TO": { category: "Canadian-Listed iShares S&P 500 Hedged ETF", domicile: "CA", holds_us_equities: true },
  "ZUE.TO": { category: "Canadian-Listed BMO S&P 500 Hedged ETF", domicile: "CA", holds_us_equities: true },
  "HXQ.TO": { category: "Canadian-Listed Nasdaq-100 ETF", domicile: "CA", holds_us_equities: true },
  "QQC.TO": { category: "Canadian-Listed Invesco Nasdaq-100 ETF", domicile: "CA", holds_us_equities: true },
  "XEQT.TO": { category: "All-Equity Global Asset Allocation (TSX)", domicile: "CA", holds_us_equities: true },
  "VEQT.TO": { category: "All-Equity Global Asset Allocation (TSX)", domicile: "CA", holds_us_equities: true },
  "XGRO.TO": { category: "Growth Asset Allocation (TSX)", domicile: "CA", holds_us_equities: true },
  "VGRO.TO": { category: "Growth Asset Allocation (TSX)", domicile: "CA", holds_us_equities: true },
  "XBAL.TO": { category: "Balanced Asset Allocation (TSX)", domicile: "CA", holds_us_equities: true },
  "VBAL.TO": { category: "Balanced Asset Allocation (TSX)", domicile: "CA", holds_us_equities: true },
  "XIU.TO": { category: "Canadian Large-Cap (S&P/TSX 60)", domicile: "CA", holds_us_equities: false },
  "XIC.TO": { category: "Canadian Broad Market (S&P/TSX Capped)", domicile: "CA", holds_us_equities: false },
  "VDY.TO": { category: "Canadian High Dividend Yield ETF", domicile: "CA", holds_us_equities: false },
  "XEI.TO": { category: "Canadian High Dividend ETF (Capped)", domicile: "CA", holds_us_equities: false },
  "ZEB.TO": { category: "Equal Weight Canadian Banks ETF", domicile: "CA", holds_us_equities: false },
  "CASH.TO": { category: "Canadian High Interest Savings ETF", domicile: "CA", holds_us_equities: false },
  SMH: { category: "Semiconductor Sector ETF", domicile: "US", holds_us_equities: true },
  JEPI: { category: "US Equity Premium Income ETF", domicile: "US", holds_us_equities: true },
  JEPQ: { category: "Nasdaq Equity Premium Income ETF", domicile: "US", holds_us_equities: true },
  GLD: { category: "Physical Gold Bullion ETF", domicile: "US", holds_us_equities: false },
  IBIT: { category: "Spot Bitcoin ETF", domicile: "US", holds_us_equities: false },
};

async function getEtfLookthrough(symbol: string, bypass = false) {
  const sym = normSymInput(symbol);
  const meta = ETF_STRUCTURAL_META[sym] || null;
  const yq = await fetchYahooQuoteSummary(sym, bypass).catch((e: any) => { console.warn(`[XRay:${sym}] QuoteSummary failed:`, e?.message || e); return null; });
  const isEtf = Boolean(yq?.is_etf || meta);
  if (!isEtf) {
    const isCrypto = sym.endsWith("-USD");
    return {
      symbol: sym,
      is_etf: false,
      mer_pct: 0, // direct holding: no fund fee (not an unknown MER)
      fee_pct: 0,
      fee_label: "No fund fee (direct holding)",
      sector: isCrypto ? "Crypto" : normalizeSectorBucket(yq?.sector || TICKER_PROFILE_DB[sym]?.sector || "", sym),
      country: isCrypto ? "Crypto / Global (no domicile)" : inferGeography(sym, /\.(TO|V|NE|CN)$/.test(sym) ? "CAD" : "USD"),
      country_basis: isCrypto ? "Crypto asset — no domicile; quoted in USD" : "Listing-inferred domicile, not verified revenue/holdings exposure",
      currency: /\.(TO|V|NE|CN)$/.test(sym) ? "CAD" : "USD",
      currency_basis: isCrypto ? "Quote currency only" : "Listing currency",
      source: yq ? "Yahoo Finance QuoteSummary" : "Direct Equity",
    };
  }
  const yHoldings = yq?.etf_xray?.top_holdings || [];
  const ySectors = yq?.etf_xray?.sector_weights || [];
  const yMer = yq?.etf_xray?.expense_ratio_pct;

  const topHoldings = yHoldings.length ? yHoldings : [];
  const sectorMap: Record<string, number> = {};
  if (ySectors.length) {
    for (const s of ySectors) sectorMap[normalizeSectorBucket(s.sector, "")] = (sectorMap[normalizeSectorBucket(s.sector, "")] || 0) + Number(s.weight_pct || 0);
  }
  const merPct = yMer != null && Number.isFinite(Number(yMer)) ? Number(yMer) : null;
  const feeLabel = merPct != null ? "Expense ratio (Yahoo Finance)" : "Fee unavailable from live source";
  const source = yHoldings.length || ySectors.length
    ? "Yahoo Finance FundProfile (live top holdings/sectors)"
    : "Look-through holdings/sectors unavailable from live Yahoo Finance feed";

  return {
    symbol: sym,
    is_etf: true,
    mer_pct: merPct,
    fee_pct: merPct,
    fee_label: feeLabel,
    category: yq?.etf_xray?.category || meta?.category || "Exchange-Traded Fund",
    domicile: meta?.domicile ?? null,
    domicile_basis: meta ? "Structural ETF domicile classification (non-numeric)" : "Unknown — listing exchange is not domicile",
    holds_us_equities: meta ? meta.holds_us_equities : null,
    top_holdings: topHoldings,
    sectors: sectorMap,
    countries: {},
    currencies: {},
    source,
  };
}

/** Portfolio-Wide ETF Overlap, Look-Through Exposure & MER Fee Drag endpoint. */
async function handlePortfolioXray(bodyText?: string, bypass = false) {
  let parsed: any = {};
  try { parsed = bodyText ? JSON.parse(bodyText) : {}; } catch { throw new Error("Invalid portfolio X-Ray payload"); }
  const inputHoldings: any[] = Array.isArray(parsed?.holdings) ? parsed.holdings : [];
  const rawHoldings: any[] = inputHoldings.slice(0, 80);
  const truncatedCount = Math.max(0, inputHoldings.length - rawHoldings.length);
  const payloadCurrency = parsed?.currency === "CAD" || parsed?.currency === "USD" ? parsed.currency : null;
  const emptyXray = {
    ok: true,
    total_value: 0,
    currency: payloadCurrency,
    top_underlying: [],
    overlaps: [],
    sectors: [],
    countries: [],
    currencies: [],
    fee_drag: { weighted_fee_pct: null, weighted_mer_pct: null, est_annual_fee: null, fee_coverage_pct: null, unknown_fee_value: null, etf_breakdown: [], fee_basis: "No holdings — fee unavailable, not 0%" },
    etfs_analyzed: 0,
    holdings_input: inputHoldings.length,
    holdings_truncated: truncatedCount,
    note: "Values must be market values already converted to a single currency by the caller; this endpoint does not convert currencies.",
  };
  if (!rawHoldings.length) return emptyXray;

  const normalized = rawHoldings
    .map((h) => ({
      symbol: normSymInput(String(h.symbol || "")),
      value: Number(h.value || 0),
    }))
    .filter((h) => h.symbol && Number.isFinite(h.value) && h.value > 0);

  // Merge duplicate sleeves for same ticker before look-through
  const byTicker = new Map<string, number>();
  for (const h of normalized) byTicker.set(h.symbol, (byTicker.get(h.symbol) || 0) + h.value);
  const totalValue = Array.from(byTicker.values()).reduce((a, b) => a + b, 0);
  if (totalValue <= 0) return emptyXray;

  const syms = Array.from(byTicker.keys());
  const metaList = await Promise.all(syms.map((s) => getEtfLookthrough(s, bypass)));

  // Underlying map: underlyingSym -> { symbol, name, totalVal, sleeves: [{ source, val, pctOfPort }] }
  const underlyingMap = new Map<string, { symbol: string; name: string; totalVal: number; sleeves: { source: string; val: number; pct: number }[] }>();
  const sectorTotals: Record<string, number> = {};
  const countryTotals: Record<string, number> = {};
  const currencyTotals: Record<string, number> = {};
  let weightedMerNum = 0;
  let merKnownValue = 0;
  let etfKnownFeeValue = 0;
  let etfUnknownFeeValue = 0;
  const etfBreakdown: any[] = [];

  const addBucket = (map: Record<string, number>, key: string, val: number) => {
    const k = String(key || "Other").trim() || "Other";
    map[k] = (map[k] || 0) + val;
  };
  const addUnderlying = (uSym: string, uName: string, val: number, sourceLabel: string) => {
    const key = normSymInput(uSym) || uSym.toUpperCase();
    const cur = underlyingMap.get(key) || { symbol: key, name: uName || key, totalVal: 0, sleeves: [] };
    cur.totalVal += val;
    const existingSleeve = cur.sleeves.find((sl) => sl.source === sourceLabel);
    if (existingSleeve) {
      existingSleeve.val += val;
      existingSleeve.pct = Number(((existingSleeve.val / totalValue) * 100).toFixed(2));
    } else {
      cur.sleeves.push({ source: sourceLabel, val, pct: Number(((val / totalValue) * 100).toFixed(2)) });
    }
    underlyingMap.set(key, cur);
  };

  for (const m of metaList) {
    const sleeveVal = byTicker.get(m.symbol) || 0;
    if (sleeveVal <= 0) continue;
    if (!m.is_etf) {
      merKnownValue += sleeveVal; // 0.00% MER for direct equities
      addUnderlying(m.symbol, DISPLAY_NAMES[m.symbol] || m.symbol, sleeveVal, "Direct");
      addBucket(sectorTotals, (m as any).sector || "Unknown", sleeveVal);
      addBucket(countryTotals, (m as any).country || "Unknown", sleeveVal);
      addBucket(currencyTotals, (m as any).currency || "Unknown", sleeveVal);
    } else {
      const em = m as any;
      if (em.mer_pct != null && Number.isFinite(em.mer_pct)) {
        weightedMerNum += sleeveVal * em.mer_pct;
        merKnownValue += sleeveVal;
        etfKnownFeeValue += sleeveVal;
      } else {
        etfUnknownFeeValue += sleeveVal;
      }
      etfBreakdown.push({
        symbol: em.symbol,
        category: em.category,
        weight_pct: Number(((sleeveVal / totalValue) * 100).toFixed(2)),
        mer_pct: em.mer_pct,
        fee_pct: em.fee_pct ?? em.mer_pct,
        fee_label: em.fee_label || "Fee unavailable",
        est_annual_fee: em.mer_pct != null ? Number(((sleeveVal * em.mer_pct) / 100).toFixed(2)) : null,
        source: em.source,
        holdings_count: (em.top_holdings || []).length,
      });

      let unpackedPct = 0;
      for (const h of (em.top_holdings || [])) {
        const w = Number(h.weight_pct || 0);
        if (w <= 0 || !h.symbol) continue;
        unpackedPct += w;
        addUnderlying(h.symbol, h.name || h.symbol, sleeveVal * (w / 100), em.symbol);
      }
      if (unpackedPct === 0) {
        addUnderlying(em.symbol, `${em.symbol} (look-through holdings unavailable)`, sleeveVal, em.symbol);
      } else if (unpackedPct < 100) {
        // Residual/unknown is shown explicitly so underlying weights sum
        // to 100% instead of silently dropping the unlisted remainder
        // (top-10 lists often cover only ~35% of a fund).
        addUnderlying("UNKNOWN-RESIDUAL", "Other / residual (holdings beyond the published top list, or unknown)", sleeveVal * ((100 - unpackedPct) / 100), em.symbol);
      }

      // Distribute the ACTUAL published percentages; any remainder (or a
      // missing breakdown) goes to an explicit Unknown bucket so each
      // allocation sums to 100% without renormalizing partial data into
      // a false complete picture. Sums over 100 are scaled down.
      const distribute = (target: Record<string, number>, srcMap: Record<string, number>) => {
        const entries = Object.entries(srcMap || {}).filter(([, v]) => Number(v) > 0);
        const sum = entries.reduce((a, [, v]) => a + Number(v), 0);
        if (sum <= 0) { addBucket(target, "Unknown", sleeveVal); return; }
        const scale = sum > 100 ? 100 / sum : 1;
        let placed = 0;
        for (const [k, v] of entries) { const val = sleeveVal * (Number(v) * scale) / 100; placed += val; addBucket(target, k, val); }
        if (sleeveVal - placed > 0.005) addBucket(target, "Unknown", sleeveVal - placed);
      };
      distribute(sectorTotals, em.sectors);
      distribute(countryTotals, em.countries);
      distribute(currencyTotals, em.currencies);
    }
  }

  const toPctArray = (rec: Record<string, number>) =>
    Object.entries(rec)
      .map(([label, value]) => ({ label, value: Number(value.toFixed(2)), pct: Number(((value / totalValue) * 100).toFixed(2)) }))
      .filter((x) => x.pct > 0)
      .sort((a, b) => b.pct - a.pct);

  const allUnderlying = Array.from(underlyingMap.values())
    .map((u) => ({
      symbol: u.symbol,
      name: u.name,
      value: Number(u.totalVal.toFixed(2)),
      pct: Number(((u.totalVal / totalValue) * 100).toFixed(2)),
      sleeves: u.sleeves.sort((a, b) => b.val - a.val),
    }))
    .sort((a, b) => b.value - a.value);

  const overlaps = allUnderlying
    .filter((u) => u.symbol !== "UNKNOWN-RESIDUAL" && u.sleeves.length >= 2)
    .map((u) => {
      // Duplicate overlap = exposure beyond the single largest sleeve, plus total combined exposure
      const largestSleeveVal = u.sleeves[0]?.val || 0;
      const duplicateVal = Math.max(0, u.value - largestSleeveVal);
      return {
        symbol: u.symbol,
        name: u.name,
        combined_value: u.value,
        combined_pct: u.pct,
        overlap_value: Number(duplicateVal.toFixed(2)),
        overlap_pct: Number(((duplicateVal / totalValue) * 100).toFixed(2)),
        sleeves: u.sleeves,
      };
    })
    .sort((a, b) => b.combined_value - a.combined_value)
    .slice(0, 15);

  // Fee math over KNOWN-fee value only: the weighted fee is not applied
  // to the whole portfolio when some ETF fees are unknown, and the
  // estimated annual fee is the sum over known-fee sleeves. Coverage is
  // disclosed; unknown-fee value is shown, never assumed 0% or average.
  // If ETF holdings exist but no ETF fee is known, the blended fee is
  // unavailable — direct holdings at 0% must not make it read 0.00%
  // while the actual fund fee is missing.
  const etfFeeUnknownOnly = etfUnknownFeeValue > 0 && etfKnownFeeValue <= 0;
  // No ETFs held: there is no fund fee to average — show N/A, not
  // 0.00% / CA$0 drag (direct holdings simply have no fund fee).
  const noEtfHeld = etfBreakdown.length === 0;
  const weightedFeePct = !noEtfHeld && !etfFeeUnknownOnly && merKnownValue > 0 ? Number((weightedMerNum / merKnownValue).toFixed(3)) : null;
  const estAnnualFee = !noEtfHeld && !etfFeeUnknownOnly && merKnownValue > 0 ? Number((weightedMerNum / 100).toFixed(2)) : null;
  const feeCoveragePct = noEtfHeld ? null : Number(((merKnownValue / totalValue) * 100).toFixed(1));
  const unknownFeeValue = Number((totalValue - merKnownValue).toFixed(2));
  const underlyingTotalPct = Number((allUnderlying.reduce((a, u) => a + u.pct, 0)).toFixed(2));
  const residualPct = Number((allUnderlying.find((u) => u.symbol === "UNKNOWN-RESIDUAL")?.pct || 0).toFixed(2));
  const namedUnderlying = allUnderlying.filter((u) => u.symbol !== "UNKNOWN-RESIDUAL");

  return {
    ok: true,
    as_of: new Date().toISOString(),
    total_value: Number(totalValue.toFixed(2)),
    etfs_analyzed: etfBreakdown.length,
    top_underlying: namedUnderlying.slice(0, 15),
    overlaps,
    sectors: toPctArray(sectorTotals),
    countries: toPctArray(countryTotals),
    currencies: toPctArray(currencyTotals),
    currency: payloadCurrency,
    holdings_input: inputHoldings.length,
    holdings_truncated: truncatedCount,
    underlying_total_pct: underlyingTotalPct,
    residual_unknown_pct: residualPct,
    allocation_basis: "Sector/country/currency buckets include an explicit Unknown remainder and sum to ~100% (rounding). Country for direct holdings is listing-inferred; ETF breakdowns come from Yahoo top holdings/sectors or the static undated reference table — see per-ETF source.",
    fee_drag: {
      weighted_fee_pct: weightedFeePct,
      weighted_mer_pct: weightedFeePct, // legacy alias; see fee_label per ETF — Yahoo figure is an expense ratio, not MER
      est_annual_fee: estAnnualFee,
      fee_coverage_pct: feeCoveragePct,
      unknown_fee_value: unknownFeeValue,
      fee_basis: noEtfHeld
        ? "No ETFs held — no fund fee on direct holdings, so no weighted-average fund fee or fee drag is shown (not 0.00%)"
        : etfFeeUnknownOnly
        ? "Blended fund fee unavailable — ETF fee/MER data is missing for the ETF holding(s), so no blended fee is shown rather than 0.00% (direct holdings have no fund fee)"
        : feeCoveragePct >= 100
        ? "Weighted fund fee over all holdings (direct holdings = no fund fee); estimated annual fee = sum of sleeve value x fee"
        : `Weighted fund fee over the ${feeCoveragePct}% of value with a known fee only; estimated annual fee covers known-fee sleeves only and excludes ${unknownFeeValue} of unknown-fee value (not assumed 0% or average)`,
      etf_breakdown: etfBreakdown,
    },
  };
}

// =========================================================================
// MONEY FLOW, SECTOR ROTATION (11 US GICS + TSX) & HIGH-RVOL ACCUMULATION
// =========================================================================
const US_SECTOR_ETFS = [
  { symbol: "XLK", sector: "Technology", style: "Risk-On" },
  { symbol: "XLF", sector: "Financials", style: "Risk-On" },
  { symbol: "XLE", sector: "Energy", style: "Cyclical" },
  { symbol: "XLV", sector: "Healthcare", style: "Defensive" },
  { symbol: "XLI", sector: "Industrials", style: "Risk-On" },
  { symbol: "XLY", sector: "Consumer Discretionary", style: "Risk-On" },
  { symbol: "XLP", sector: "Consumer Staples", style: "Defensive" },
  { symbol: "XLU", sector: "Utilities", style: "Defensive" },
  { symbol: "XLB", sector: "Materials", style: "Cyclical" },
  { symbol: "XLRE", sector: "Real Estate", style: "Defensive" },
  { symbol: "XLC", sector: "Communication Services", style: "Risk-On" },
];

const CA_SECTOR_ETFS = [
  { symbol: "ZEB.TO", sector: "Canadian Banks", style: "Risk-On" },
  { symbol: "XEG.TO", sector: "Canadian Energy", style: "Cyclical" },
  { symbol: "XIT.TO", sector: "Canadian Tech", style: "Risk-On" },
  { symbol: "XGD.TO", sector: "Gold Miners", style: "Defensive" },
  { symbol: "XRE.TO", sector: "Canadian REITs", style: "Defensive" },
  { symbol: "XUT.TO", sector: "Canadian Utilities", style: "Defensive" },
  { symbol: "XMA.TO", sector: "Canadian Materials", style: "Cyclical" },
];

const RVOL_UNIVERSE = [
  { symbol: "NVDA", name: "NVIDIA Corp.", sector: "Technology", country: "US" },
  { symbol: "AAPL", name: "Apple Inc.", sector: "Technology", country: "US" },
  { symbol: "MSFT", name: "Microsoft Corp.", sector: "Technology", country: "US" },
  { symbol: "AMZN", name: "Amazon.com Inc.", sector: "Consumer Discretionary", country: "US" },
  { symbol: "META", name: "Meta Platforms", sector: "Communication Services", country: "US" },
  { symbol: "GOOGL", name: "Alphabet Inc.", sector: "Communication Services", country: "US" },
  { symbol: "AVGO", name: "Broadcom Inc.", sector: "Technology", country: "US" },
  { symbol: "AMD", name: "Advanced Micro Devices", sector: "Technology", country: "US" },
  { symbol: "TSLA", name: "Tesla Inc.", sector: "Consumer Discretionary", country: "US" },
  { symbol: "PLTR", name: "Palantir Technologies", sector: "Technology", country: "US" },
  { symbol: "JPM", name: "JPMorgan Chase", sector: "Financials", country: "US" },
  { symbol: "GS", name: "Goldman Sachs", sector: "Financials", country: "US" },
  { symbol: "LLY", name: "Eli Lilly & Co.", sector: "Healthcare", country: "US" },
  { symbol: "UNH", name: "UnitedHealth Group", sector: "Healthcare", country: "US" },
  { symbol: "XOM", name: "Exxon Mobil", sector: "Energy", country: "US" },
  { symbol: "CVX", name: "Chevron Corp.", sector: "Energy", country: "US" },
  { symbol: "CAT", name: "Caterpillar Inc.", sector: "Industrials", country: "US" },
  { symbol: "GE", name: "GE Aerospace", sector: "Industrials", country: "US" },
  { symbol: "LMT", name: "Lockheed Martin", sector: "Industrials", country: "US" },
  { symbol: "RTX", name: "RTX Corp.", sector: "Industrials", country: "US" },
  { symbol: "COST", name: "Costco Wholesale", sector: "Consumer Staples", country: "US" },
  { symbol: "WMT", name: "Walmart Inc.", sector: "Consumer Staples", country: "US" },
  { symbol: "NFLX", name: "Netflix Inc.", sector: "Communication Services", country: "US" },
  { symbol: "ORCL", name: "Oracle Corp.", sector: "Technology", country: "US" },
  { symbol: "SHOP.TO", name: "Shopify Inc.", sector: "Canadian Tech", country: "CA" },
  { symbol: "RY.TO", name: "Royal Bank of Canada", sector: "Canadian Banks", country: "CA" },
  { symbol: "TD.TO", name: "Toronto-Dominion Bank", sector: "Canadian Banks", country: "CA" },
  { symbol: "ENB.TO", name: "Enbridge Inc.", sector: "Canadian Energy", country: "CA" },
  { symbol: "CNQ.TO", name: "Canadian Natural Res.", sector: "Canadian Energy", country: "CA" },
  { symbol: "BN.TO", name: "Brookfield Corp.", sector: "Financials", country: "CA" },
  { symbol: "AEM.TO", name: "Agnico Eagle Mines", sector: "Gold Miners", country: "CA" },
  { symbol: "CCO.TO", name: "Cameco Corp.", sector: "Canadian Materials", country: "CA" },
  { symbol: "CSU.TO", name: "Constellation Software", sector: "Canadian Tech", country: "CA" },
  { symbol: "WSP.TO", name: "WSP Global Inc.", sector: "Industrials", country: "CA" },
];

function computeBarMetrics(bars: Bar[]) {
  if (!bars || bars.length < 6) return null;
  const n = bars.length;
  const last = bars[n - 1];
  const prev1 = bars[n - 2] || last;
  const prev5 = bars[Math.max(0, n - 6)];
  const prev21 = bars[Math.max(0, n - 22)];
  const first = bars[0];
  const pct = (a: number, b: number) => (b > 0 ? Number((((a - b) / b) * 100).toFixed(2)) : null);
  const volSlice = bars.slice(Math.max(0, n - 21), n - 1).map((b) => b.volume).filter((v) => v > 0);
  const avgVol20 = volSlice.length ? volSlice.reduce((s, v) => s + v, 0) / volSlice.length : 0;
  const latestVol = last.volume > 0 ? last.volume : 0;
  // Unknown RVOL is null, never a neutral-looking 1.0.
  const rvol = avgVol20 > 0 && latestVol > 0 ? Number((latestVol / avgVol20).toFixed(2)) : null;
  // Partial-bar labelling: today's bar during market hours is incomplete,
  // so its volume/RVOL (vs full-day averages) understates the full day
  // and 1D/1W returns are intraday-to-date, not closed-bar returns.
  const mh = getMarketHoursET();
  const partialBar = Boolean(mh.is_open && last.date === etDateYmd());
  return {
    bar_date: last.date,
    partial_bar: partialBar,
    bar_basis: partialBar
      ? "Latest bar is today's PARTIAL (incomplete) bar: returns are intraday-to-date and RVOL compares partial-day volume to full-day 20D average volume, so RVOL is understated until the close"
      : "Latest bar is a completed daily bar",
    price: Number(last.close.toFixed(priceDecimals(last.close))),
    ret_1d: pct(last.close, prev1.close),
    ret_1w: pct(last.close, prev5.close),
    ret_1m: pct(last.close, prev21.close),
    ret_3m: pct(last.close, first.close),
    latest_vol: Math.round(latestVol),
    avg_vol_20d: Math.round(avgVol20),
    rvol,
    dollar_vol: Math.round(last.close * latestVol),
  };
}

async function handleMoneyFlow(bypass = false) {
  return withSWR("money_flow_rotation_v1", 90_000, bypass, async () => {
    const fetchMetrics = async (sym: string) => {
      try {
        const bars = await fetchYahooHistory(sym, "3mo", bypass);
        return computeBarMetrics(bars);
      } catch (e: any) {
        console.warn(`[RuleBreakers] Chart 3Y fetch failed for ${sym}:`, e?.message || e);
        return null;
      }
    };

    const [fx, spyM, xiuM, usRaw, caRaw] = await Promise.all([
      fetchFxRate(bypass),
      fetchMetrics("SPY"),
      fetchMetrics("XIU.TO"),
      Promise.all(US_SECTOR_ETFS.map(async (s) => ({ ...s, m: await fetchMetrics(s.symbol) }))),
      Promise.all(CA_SECTOR_ETFS.map(async (s) => ({ ...s, m: await fetchMetrics(s.symbol) }))),
    ]);

    const scoreSector = (item: any, bench: any, cur: "USD" | "CAD") => {
      const m = item.m;
      if (!m) return null;
      if (!bench || m.ret_1w == null || m.ret_1m == null || bench.ret_1w == null || bench.ret_1m == null) return { symbol: item.symbol, sector: item.sector, style: item.style, native_currency: cur, price: m.price, ret_1d: m.ret_1d, ret_1w: m.ret_1w, ret_1m: m.ret_1m, ret_3m: m.ret_3m, rs_1w: null, rs_1m: null, rvol: m.rvol, dollar_vol: m.dollar_vol, quadrant: "Insufficient data", flow_score: null, raw_flow_score: null, bar_date: m.bar_date, partial_bar: m.partial_bar, bar_basis: m.bar_basis };
      const rs1w = Number((m.ret_1w - bench.ret_1w).toFixed(2));
      const rs1m = Number((m.ret_1m - bench.ret_1m).toFixed(2));
      const quadrant = rs1m >= 0 && rs1w >= 0
        ? "Leading"
        : rs1m < 0 && rs1w >= 0
          ? "Improving"
          : rs1m >= 0 && rs1w < 0
            ? "Weakening"
            : "Lagging";
      const rawFlow = m.rvol != null ? rs1m * 3.2 + rs1w * 4.5 + (m.rvol - 1) * 12 : null;
      const flowScore = rawFlow != null ? Math.round(50 + 50 * Math.tanh(rawFlow / 50)) : null; // smooth squash, no 99 pile-up; null RVOL = no score
      return {
        symbol: item.symbol,
        sector: item.sector,
        style: item.style,
        native_currency: cur,
        price: m.price,
        ret_1d: m.ret_1d,
        ret_1w: m.ret_1w,
        ret_1m: m.ret_1m,
        ret_3m: m.ret_3m,
        rs_1w: rs1w,
        rs_1m: rs1m,
        rvol: m.rvol,
        dollar_vol: m.dollar_vol,
        quadrant,
        flow_score: flowScore,
        raw_flow_score: rawFlow != null ? Number(rawFlow.toFixed(1)) : null,
        bar_date: m.bar_date,
        partial_bar: m.partial_bar,
        bar_basis: m.bar_basis,
      };
    };

    const usSectors = usRaw.map((x) => scoreSector(x, spyM, "USD")).filter(Boolean).sort((a: any, b: any) => (b.flow_score ?? -1) - (a.flow_score ?? -1));
    const caSectors = caRaw.map((x) => scoreSector(x, xiuM, "CAD")).filter(Boolean).sort((a: any, b: any) => (b.flow_score ?? -1) - (a.flow_score ?? -1));
    if (!spyM && !xiuM && !usSectors.length && !caSectors.length) {
      throw new Error("MONEY_FLOW_UNAVAILABLE");
    }

    // Stock-level High-RVOL Institutional Accumulation / Distribution scan (batched concurrency 8)
    const stockFlows: any[] = [];
    for (let i = 0; i < RVOL_UNIVERSE.length; i += 8) {
      const chunk = RVOL_UNIVERSE.slice(i, i + 8);
      const res = await Promise.all(chunk.map(async (s) => ({ ...s, m: await fetchMetrics(s.symbol) })));
      for (const r of res) {
        if (!r.m) continue;
        const m = r.m;
        const cur = r.country === "CA" ? "CAD" : "USD";
        let flowSignal = "Neutral";
        if (m.rvol == null || m.ret_1d == null || m.ret_1w == null) flowSignal = "Insufficient data";
        else if ((m.rvol >= 1.3 && m.ret_1d > 0.4) || (m.ret_1w >= 3.0 && m.rvol >= 1.1)) flowSignal = "Strong Accumulation";
        else if (m.ret_1d > 0.2 && m.rvol >= 1.0) flowSignal = "Accumulation";
        else if ((m.rvol >= 1.3 && m.ret_1d < -0.4) || (m.ret_1w <= -3.5 && m.rvol >= 1.1)) flowSignal = "Distribution";
        else if (m.ret_1d < -0.5 && m.rvol >= 1.0) flowSignal = "Mild Outflow";

        const rawFlow = m.rvol != null && m.ret_1d != null && m.ret_1w != null ? m.ret_1d * 4 + m.ret_1w * 1.8 + (m.rvol - 1) * (m.ret_1d >= 0 ? 18 : -18) : null;
        const flowScore = rawFlow != null ? Math.round(50 + 50 * Math.tanh(rawFlow / 50)) : null;
        stockFlows.push({
          symbol: r.symbol,
          name: r.name,
          sector: r.sector,
          country: r.country,
          native_currency: cur,
          price: m.price,
          ret_1d: m.ret_1d,
          ret_1w: m.ret_1w,
          ret_1m: m.ret_1m,
          rvol: m.rvol,
          latest_vol: m.latest_vol,
          avg_vol_20d: m.avg_vol_20d,
          dollar_vol: m.dollar_vol,
          flow_signal: flowSignal,
          flow_score: flowScore,
          raw_flow_score: rawFlow != null ? Number(rawFlow.toFixed(1)) : null,
          bar_date: m.bar_date,
          partial_bar: m.partial_bar,
          bar_basis: m.bar_basis,
        });
      }
    }
    stockFlows.sort((a, b) => (b.rvol ?? -1) - (a.rvol ?? -1) || (b.flow_score ?? -1) - (a.flow_score ?? -1));

    const avgRet1m = (rows: any[]) => {
      const vals = rows.map((x) => x.ret_1m).filter((v: any) => v != null);
      return vals.length ? vals.reduce((a: number, v: number) => a + v, 0) / vals.length : null;
    };
    const riskOnAvg = avgRet1m(usSectors.filter((s: any) => s.style === "Risk-On"));
    const defAvg = avgRet1m(usSectors.filter((s: any) => s.style === "Defensive"));
    const spread = riskOnAvg != null && defAvg != null ? Number((riskOnAvg - defAvg).toFixed(2)) : null;
    const regime = spread == null ? "Insufficient data" : spread >= 1.0 ? "Risk-On Growth Rotation" : spread <= -1.0 ? "Defensive / Safe-Haven Rotation" : "Balanced / Selective Rotation";
    const anyPartial = [...usSectors, ...caSectors, ...stockFlows].some((x: any) => x.partial_bar);

    return {
      ok: true,
      fetched_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
      updated_et: getMarketHoursET().updated_et,
      source: "Yahoo Finance Daily History (OHLCV + Volume)",
      delay_notice: "Equities ~15-min delayed (TSX 15m); partial intraday bar flagged when market open",
      fx,
      benchmarks: {
        spy: spyM,
        xiu: xiuM,
      },
      partial_bar: anyPartial,
      bar_basis: anyPartial
        ? "Latest daily bar is today's PARTIAL bar (market open): 1D/1W returns are intraday-to-date and RVOL compares partial-day volume with full-day 20D average volume (understated until the close)"
        : "Latest daily bars are completed bars",
      regime: {
        label: regime,
        risk_on_1m_pct: riskOnAvg != null ? Number(riskOnAvg.toFixed(2)) : null,
        defensive_1m_pct: defAvg != null ? Number(defAvg.toFixed(2)) : null,
        spread_pct: spread,
      },
      us_sectors: usSectors,
      ca_sectors: caSectors,
      stock_flows: stockFlows,
    };
  });
}

async function handleIntraday(symbolParam = "NVDA", intervalParam = "5m", bypass = false, live = false) {
  const sym = normSymInput(symbolParam || "NVDA") || "NVDA";
  const cfgMap: Record<string, { range: string; interval: string; ttl: number }> = {
    "1m": { range: "1d", interval: "1m", ttl: 45_000 },
    "5m": { range: "5d", interval: "5m", ttl: 60_000 },
    "15m": { range: "5d", interval: "15m", ttl: 90_000 },
    "30m": { range: "1mo", interval: "30m", ttl: 180_000 },
    "1h": { range: "1mo", interval: "60m", ttl: 300_000 },
    "1d": { range: "6mo", interval: "1d", ttl: 600_000 },
  };
  const ivKey = cfgMap[intervalParam] ? intervalParam : "5m";
  const cfg = cfgMap[ivKey];
  const ttl = live ? 4_000 : cfg.ttl;
  const ck = `intraday_v1:${sym}:${ivKey}${live ? ":live" : ""}`;
  return withSWR(ck, ttl, bypass, async () => {
    const u = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(sym)}?range=${cfg.range}&interval=${cfg.interval}&includePrePost=false`;
    const res = await fetch(u, { headers: { "User-Agent": YF_UA }, signal: AbortSignal.timeout(8000) });
    if (!res.ok) throw new Error(`INTRADAY_HTTP_${res.status}:${sym}`);
    const j: any = await res.json();
    const r = j?.chart?.result?.[0];
    if (!r) throw new Error(`INTRADAY_EMPTY:${sym}`);
    const ts: number[] = r.timestamp || [];
    const q = r.indicators?.quote?.[0] || {};
    const sub = normalizeYahooSubunit(r?.meta?.currency);
    const divScale = sub.div;
    const bars: any[] = [];
    for (let i = 0; i < ts.length; i++) {
      if (!Number.isFinite(Number(ts[i])) || Number(ts[i]) <= 0) continue;
      if (q.close?.[i] == null || !Number.isFinite(Number(q.close[i]))) continue;
      const c = Number(q.close[i]) / divScale;
      if (!Number.isFinite(c)) continue;
      const o = q.open?.[i] != null && Number.isFinite(Number(q.open[i])) ? Number(q.open[i]) / divScale : c;
      const h = q.high?.[i] != null && Number.isFinite(Number(q.high[i])) ? Number(q.high[i]) / divScale : Math.max(o, c);
      const l = q.low?.[i] != null && Number.isFinite(Number(q.low[i])) ? Number(q.low[i]) / divScale : Math.min(o, c);
      const v = q.volume?.[i] != null && Number.isFinite(Number(q.volume[i])) ? Math.max(0, Math.round(Number(q.volume[i]))) : 0;
      const dec = priceDecimals(c);
      bars.push({
        t: Number(ts[i]) * 1000,
        o: Number(o.toFixed(dec)),
        h: Number(h.toFixed(dec)),
        l: Number(l.toFixed(dec)),
        c: Number(c.toFixed(dec)),
        v,
      });
    }
    const sliced = bars.slice(-180);
    const meta = r.meta || {};
    const liveReg = meta.regularMarketPrice != null && Number.isFinite(Number(meta.regularMarketPrice)) ? Number(meta.regularMarketPrice) / divScale : NaN;
    const quoteTimeMs = Number(meta.regularMarketTime) > 0 ? Number(meta.regularMarketTime) * 1000 : null;
    let liveOverwrite: any = null;
    if (sliced.length && Number.isFinite(liveReg) && liveReg > 0 && live) {
      const lb = sliced[sliced.length - 1];
      // Live price overwrites the last bar's close: timestamp both the
      // bar and the quote so the bar is not read as a closed bar (P1-27).
      liveOverwrite = { applied: true, price: Number(liveReg.toFixed(priceDecimals(liveReg))), bar_time: new Date(lb.t).toISOString(), quote_time: quoteTimeMs ? new Date(quoteTimeMs).toISOString() : null, note: "Last bar close overwritten with the live regular-market price; bar time is the bar start, quote_time is the price time" };
      lb.c = liveOverwrite.price;
      if (lb.c > lb.h) lb.h = lb.c;
      if (lb.c < lb.l) lb.l = lb.c;
      lb.live_overwrite = true;
    }
    const lastPxRaw = sliced.length ? sliced[sliced.length - 1].c : (Number.isFinite(liveReg) && liveReg > 0 ? liveReg : null);
    // Change vs the PREVIOUS TRADING DAY's close (P1-27), not vs the
    // range-start close (chartPreviousClose is the close before the whole
    // fetched range — for 5m/5d that made "change" a 5-day change).
    let prevClose: number | null = meta.previousClose != null && Number(meta.previousClose) > 0 ? Number(meta.previousClose) / divScale : null;
    let prevCloseBasis = prevClose != null ? "Yahoo meta.previousClose (previous trading day close)" : null;
    if (prevClose == null && bars.length) {
      const lastDayEt = etDateYmd(bars[bars.length - 1].t);
      const prior = [...bars].reverse().find((b) => etDateYmd(b.t) < lastDayEt);
      if (prior) { prevClose = prior.c; prevCloseBasis = `Last bar close of the previous trading day in the fetched range (${etDateYmd(prior.t)})`; }
    }
    const chgPct = lastPxRaw != null && prevClose != null && prevClose > 0 ? Number((((lastPxRaw - prevClose) / prevClose) * 100).toFixed(2)) : null;
    const rangeOpen = sliced.length ? sliced[0].o : null;
    return {
      ok: true,
      fetched_at: new Date().toISOString(),
      source: "Yahoo Finance Chart Intraday Feed",
      delay_notice: sym.endsWith("-USD") ? "24/7 Real-Time Feed" : "Intraday feed (~1-15m exchange delay)",
      symbol: sym,
      interval: ivKey,
      range: cfg.range,
      currency: meta.currency || (/\.(TO|V|NE|CN)$/.test(sym) ? "CAD" : "USD"),
      price: lastPxRaw != null ? Number(lastPxRaw.toFixed(priceDecimals(lastPxRaw))) : null,
      prev_close: prevClose != null ? Number(prevClose.toFixed(priceDecimals(prevClose))) : null,
      prev_close_basis: prevCloseBasis || "Unavailable — no previous-day close in meta or fetched bars; change_pct is null, not vs range start",
      change_pct: chgPct,
      change_basis: chgPct != null ? "vs previous trading day close" : "Unavailable (no previous-day close)",
      range_change_pct: lastPxRaw != null && rangeOpen ? Number((((lastPxRaw - rangeOpen) / rangeOpen) * 100).toFixed(2)) : null,
      range_change_basis: sliced.length ? `vs first returned bar open (${new Date(sliced[0].t).toISOString()}); ${sliced.length} of ${bars.length} bars returned (last 180)` : null,
      bars_total: bars.length,
      bars_returned: sliced.length,
      live_overwrite: liveOverwrite,
      data_as_of: quoteTimeMs ? new Date(quoteTimeMs).toISOString() : (sliced.length ? new Date(sliced[sliced.length - 1].t).toISOString() : null),
      updated_et: getMarketHoursET().updated_et,
      server_ts: Date.now(),
      bars: sliced,
    };
  });
}

// ============================================================================
// WORLD AFFAIRS & STOCK IMPACT ANALYZER (100% LIVE NEWS + CLEAR COMPANY NAMES)
// ============================================================================
interface WorldStockRef {
  symbol: string;
  name: string;
  sector: string;
}

const WORLD_DIRECT_MENTIONS: { re: RegExp; stock: WorldStockRef }[] = [
  { re: /\bnvidia\b/i, stock: { symbol: "NVDA", name: "NVIDIA", sector: "Semiconductors" } },
  { re: /\bapple\b/i, stock: { symbol: "AAPL", name: "Apple", sector: "Technology" } },
  { re: /\bmicrosoft\b/i, stock: { symbol: "MSFT", name: "Microsoft", sector: "Technology" } },
  { re: /\bamazon\b/i, stock: { symbol: "AMZN", name: "Amazon", sector: "Consumer/Cloud" } },
  { re: /\bgoogle\b|\balphabet\b/i, stock: { symbol: "GOOGL", name: "Alphabet (Google)", sector: "Technology" } },
  { re: /\bmeta\b|\bfacebook\b/i, stock: { symbol: "META", name: "Meta Platforms", sector: "Technology" } },
  { re: /\btesla\b/i, stock: { symbol: "TSLA", name: "Tesla", sector: "EV / Auto" } },
  { re: /\bamd\b/i, stock: { symbol: "AMD", name: "AMD", sector: "Semiconductors" } },
  { re: /\bintel\b/i, stock: { symbol: "INTC", name: "Intel", sector: "Semiconductors" } },
  { re: /\btsmc\b|\btaiwan semi/i, stock: { symbol: "TSM", name: "TSMC", sector: "Semiconductors" } },
  { re: /\bboeing\b/i, stock: { symbol: "BA", name: "Boeing", sector: "Aerospace" } },
  { re: /\blockheed\b/i, stock: { symbol: "LMT", name: "Lockheed Martin", sector: "Defense" } },
  { re: /\bexxon/i, stock: { symbol: "XOM", name: "ExxonMobil", sector: "Energy" } },
  { re: /\bchevron\b/i, stock: { symbol: "CVX", name: "Chevron", sector: "Energy" } },
  { re: /\bwalmart\b/i, stock: { symbol: "WMT", name: "Walmart", sector: "Consumer Staples" } },
  { re: /\bcostco\b/i, stock: { symbol: "COST", name: "Costco", sector: "Consumer Staples" } },
  { re: /\bjpmorgan\b|\bjp morgan\b/i, stock: { symbol: "JPM", name: "JPMorgan Chase", sector: "Financials" } },
  { re: /\bshopify\b/i, stock: { symbol: "SHOP.TO", name: "Shopify", sector: "Canadian Tech" } },
  { re: /\broyal bank\b|\brbc\b/i, stock: { symbol: "RY.TO", name: "Royal Bank of Canada", sector: "Canadian Banks" } },
  { re: /\btd bank\b|\btoronto-dominion\b/i, stock: { symbol: "TD.TO", name: "TD Bank", sector: "Canadian Banks" } },
  { re: /\bair canada\b/i, stock: { symbol: "AC.TO", name: "Air Canada", sector: "Airlines" } },
  { re: /\bsuncor\b/i, stock: { symbol: "SU.TO", name: "Suncor Energy", sector: "Canadian Energy" } },
  { re: /\benbridge\b/i, stock: { symbol: "ENB.TO", name: "Enbridge", sector: "Pipelines" } },
  { re: /\bbarrick\b/i, stock: { symbol: "ABX.TO", name: "Barrick Gold", sector: "Gold Mining" } },
  { re: /\bcameco\b/i, stock: { symbol: "CCO.TO", name: "Cameco", sector: "Uranium" } },
  { re: /\bbitcoin\b|\bcrypto\b/i, stock: { symbol: "BTC-USD", name: "Bitcoin", sector: "Crypto" } },
  { re: /\bcoinbase\b/i, stock: { symbol: "COIN", name: "Coinbase", sector: "Crypto" } },
  { re: /\bpalantir\b/i, stock: { symbol: "PLTR", name: "Palantir", sector: "AI / Defense" } },
  { re: /\bbroadcom\b/i, stock: { symbol: "AVGO", name: "Broadcom", sector: "Semiconductors" } },
  { re: /\beli lilly\b/i, stock: { symbol: "LLY", name: "Eli Lilly", sector: "Healthcare" } },
  { re: /\bford\b/i, stock: { symbol: "F", name: "Ford Motor", sector: "Auto" } },
  { re: /\bgeneral motors\b/i, stock: { symbol: "GM", name: "General Motors", sector: "Auto" } },
  { re: /\balibaba\b/i, stock: { symbol: "BABA", name: "Alibaba", sector: "China Tech" } },
];

function classifyWorldHeadline(title: string, fallbackTheme: string) {
  const t = String(title || "");
  const low = t.toLowerCase();
  const isNeg = /\b(fall|drop|plunge|crash|slump|cut|ban|restrict|warn|fear|risk|escalat(?:e[sd]?|ing|ion)|strike|attack|sanctions?|tariffs?|hike|hotter|surge in inflation|recession|default|lawsuit|antitrust|probe)\b/.test(low);
  const isPos = /\b(deal|truce|ceasefire|pause|cool|easing|cut rate|rate cut|boom|surge|rally|record|approve|boost|stimulus|agreement|peace|rebound)\b/.test(low);

  let theme = fallbackTheme || "Global Macro";
  let market_impact: "Bullish / Risk-On" | "Cautious / Risk-Off" | "Sector Rotation" = "Sector Rotation";
  let kid_why = "Global headlines shift where big investors put their money—often helping one industry while putting pressure on another.";
  let helps: WorldStockRef[] = [];
  let hurts: WorldStockRef[] = [];

  if (/\b(war|missile|attack|nato|military|defense|defence|middle east|iran|israel|ukraine|russia|conflict|pentagon|sanctions?)\b/.test(low)) {
    theme = "Geopolitics & Conflicts";
    if (/\b(ceasefire|peace|truce|de-escalat(?:e[sd]?|ing|ion)|talks)\b/.test(low)) {
      market_impact = "Bullish / Risk-On";
      kid_why = "Peace talks calm nervous markets and usually cool down oil prices—helping airlines, travel, and everyday stocks rally.";
      helps = [
        { symbol: "SPY", name: "S&P 500 ETF", sector: "Broad Market" },
        { symbol: "DAL", name: "Delta Air Lines", sector: "Airlines" },
        { symbol: "AC.TO", name: "Air Canada", sector: "Canadian Airlines" },
        { symbol: "CCL", name: "Carnival Cruise", sector: "Travel" },
      ];
      hurts = [
        { symbol: "LMT", name: "Lockheed Martin", sector: "Defense" },
        { symbol: "RTX", name: "RTX Corp", sector: "Defense" },
        { symbol: "GLD", name: "SPDR Gold ETF", sector: "Safe Haven" },
      ];
    } else {
      market_impact = "Cautious / Risk-Off";
      kid_why = "When countries clash, governments buy more defense gear and oil supply gets risky—helping defense, oil & gold stocks while higher fuel costs hurt airlines.";
      helps = [
        { symbol: "LMT", name: "Lockheed Martin", sector: "Defense" },
        { symbol: "RTX", name: "RTX Corp", sector: "Defense" },
        { symbol: "XOM", name: "ExxonMobil", sector: "Energy" },
        { symbol: "CNQ.TO", name: "Canadian Natural Resources", sector: "Canadian Energy" },
        { symbol: "GLD", name: "SPDR Gold ETF", sector: "Safe Haven" },
      ];
      hurts = [
        { symbol: "DAL", name: "Delta Air Lines", sector: "Airlines" },
        { symbol: "AC.TO", name: "Air Canada", sector: "Canadian Airlines" },
        { symbol: "CCL", name: "Carnival Cruise", sector: "Travel" },
      ];
    }
  } else if (/\b(tariffs?|trade war|customs|import duty|export ban|retaliat(?:e[sd]?|ing|ion|ory)|usmca|nafta)\b/.test(low)) {
    theme = "Tariffs & Trade Wars";
    if (/\b(deal|pause|exempt|lift|agree|ease|drop tariff)\b/.test(low)) {
      market_impact = "Bullish / Risk-On";
      kid_why = "Lowering trade taxes makes it cheaper for companies to build and ship products across borders—boosting tech, autos, and railways.";
      helps = [
        { symbol: "AAPL", name: "Apple", sector: "Global Tech" },
        { symbol: "NVDA", name: "NVIDIA", sector: "Semiconductors" },
        { symbol: "CNR.TO", name: "CN Rail", sector: "Canadian Rail" },
        { symbol: "CAT", name: "Caterpillar", sector: "Industrials" },
        { symbol: "BABA", name: "Alibaba", sector: "China Tech" },
      ];
      hurts = [
        { symbol: "GLD", name: "SPDR Gold ETF", sector: "Safe Haven" },
      ];
    } else {
      market_impact = "Cautious / Risk-Off";
      kid_why = "Tariffs are extra taxes on imported goods—making parts pricier for global brands (phones, cars, railways) while helping domestic producers and discount stores.";
      helps = [
        { symbol: "NUE", name: "Nucor Steel", sector: "US Steel" },
        { symbol: "WMT", name: "Walmart", sector: "Discount Retail" },
        { symbol: "COST", name: "Costco", sector: "Consumer Staples" },
        { symbol: "GLD", name: "SPDR Gold ETF", sector: "Safe Haven" },
      ];
      hurts = [
        { symbol: "AAPL", name: "Apple", sector: "Global Supply Chain" },
        { symbol: "TSLA", name: "Tesla", sector: "Global Auto" },
        { symbol: "F", name: "Ford Motor", sector: "Auto" },
        { symbol: "CNR.TO", name: "CN Rail", sector: "Cross-Border Freight" },
        { symbol: "BABA", name: "Alibaba", sector: "China Tech" },
      ];
    }
  } else if (/\b(fed|fomc|powell|bank of canada|boc|interest rate|inflation|cpi|ppi|treasury yield|rate cut|rate hike)\b/.test(low)) {
    theme = "Central Banks & Inflation";
    if (/\b(cut|cool|ease|lower rate|dovish|slowing inflation|disinflation)\b/.test(low)) {
      market_impact = "Bullish / Risk-On";
      kid_why = "Lower interest rates make loans and mortgages cheaper—like giving the whole economy a boost! Tech, real estate, and dividend stocks usually love rate cuts.";
      helps = [
        { symbol: "QQQ", name: "Nasdaq 100 ETF", sector: "Growth Tech" },
        { symbol: "MSFT", name: "Microsoft", sector: "Big Tech" },
        { symbol: "SHOP.TO", name: "Shopify", sector: "Canadian Tech" },
        { symbol: "ENB.TO", name: "Enbridge", sector: "High-Yield Pipelines" },
        { symbol: "TD.TO", name: "TD Bank", sector: "Canadian Banks" },
      ];
      hurts = [
        { symbol: "BIL", name: "Short-Term T-Bill ETF", sector: "Cash Yields" },
      ];
    } else {
      market_impact = "Cautious / Risk-Off";
      kid_why = "Stubborn inflation keeps borrowing rates high—which squeezes expensive growth stocks and mortgages, while big banks & defensive grocers hold up better.";
      helps = [
        { symbol: "JPM", name: "JPMorgan Chase", sector: "US Banks" },
        { symbol: "BRK-B", name: "Berkshire Hathaway", sector: "Value / Insurance" },
        { symbol: "WMT", name: "Walmart", sector: "Consumer Staples" },
        { symbol: "XOM", name: "ExxonMobil", sector: "Inflation Hedge" },
      ];
      hurts = [
        { symbol: "TSLA", name: "Tesla", sector: "Rate-Sensitive Auto" },
        { symbol: "SHOP.TO", name: "Shopify", sector: "High-Multiple Tech" },
        { symbol: "QQQ", name: "Nasdaq 100 ETF", sector: "Growth Tech" },
      ];
    }
  } else if (/\b(oil|crude|opec|brent|wti|pipeline|natural gas|lng|refiner)\b/.test(low)) {
    theme = "Oil, Gold & Energy";
    if (/\b(drop|fall|slump|glut|surplus|sink|lower|slide)\b/.test(low)) {
      market_impact = "Sector Rotation";
      kid_why = "Cheaper oil means cheaper jet fuel and gas at the pump—giving airlines, shipping, and shoppers extra cash while trimming oil producer profits.";
      helps = [
        { symbol: "DAL", name: "Delta Air Lines", sector: "Airlines" },
        { symbol: "AC.TO", name: "Air Canada", sector: "Canadian Airlines" },
        { symbol: "AMZN", name: "Amazon", sector: "Shipping / Retail" },
        { symbol: "WMT", name: "Walmart", sector: "Retail" },
      ];
      hurts = [
        { symbol: "XOM", name: "ExxonMobil", sector: "Oil Producer" },
        { symbol: "CNQ.TO", name: "Canadian Natural Resources", sector: "Canadian Oil" },
        { symbol: "SU.TO", name: "Suncor Energy", sector: "Canadian Oil" },
      ];
    } else {
      market_impact = "Sector Rotation";
      kid_why = "Higher crude oil prices directly boost oil & pipeline company profits (especially in Canada's TSX!), while raising fuel bills for airlines and delivery companies.";
      helps = [
        { symbol: "XOM", name: "ExxonMobil", sector: "Oil & Gas" },
        { symbol: "CVX", name: "Chevron", sector: "Oil & Gas" },
        { symbol: "CNQ.TO", name: "Canadian Natural Resources", sector: "Canadian Oil" },
        { symbol: "SU.TO", name: "Suncor Energy", sector: "Canadian Oil" },
        { symbol: "ENB.TO", name: "Enbridge", sector: "Pipelines" },
      ];
      hurts = [
        { symbol: "DAL", name: "Delta Air Lines", sector: "Airlines" },
        { symbol: "AC.TO", name: "Air Canada", sector: "Canadian Airlines" },
        { symbol: "UPS", name: "UPS", sector: "Logistics" },
      ];
    }
  } else if (/\b(gold|silver|copper|uranium|lithium|mining|mineral|commodity)\b/.test(low)) {
    theme = "Oil, Gold & Energy";
    market_impact = "Sector Rotation";
    kid_why = "When investors buy gold for safety or copper/uranium for AI power grids, Canadian & US mining companies earn much bigger profit margins.";
    helps = [
      { symbol: "ABX.TO", name: "Barrick Gold", sector: "Gold Mining" },
      { symbol: "AEM.TO", name: "Agnico Eagle Mines", sector: "Gold Mining" },
      { symbol: "CCO.TO", name: "Cameco", sector: "Uranium / Nuclear" },
      { symbol: "FCX", name: "Freeport-McMoRan", sector: "Copper Mining" },
      { symbol: "GLD", name: "SPDR Gold ETF", sector: "Precious Metals" },
    ];
    hurts = [
      { symbol: "TSLA", name: "Tesla", sector: "Battery Input Costs" },
    ];
  } else if (/\b(ai|artificial intelligence|chip|semiconductor|data center|gpu|antitrust|export control|nvidia|tsmc|openai)\b/.test(low)) {
    theme = "AI & Tech Regulation";
    if (/\b(ban|restrict|export control|antitrust|lawsuit|fine|probe|crackdown)\b/.test(low)) {
      market_impact = "Cautious / Risk-Off";
      kid_why = "Government chip bans or antitrust lawsuits can block sales in huge markets like China—putting pressure on big chipmakers and mega-tech platforms.";
      helps = [
        { symbol: "INTC", name: "Intel", sector: "US Domestic Fabs" },
        { symbol: "TXN", name: "Texas Instruments", sector: "Analog Chips" },
      ];
      hurts = [
        { symbol: "NVDA", name: "NVIDIA", sector: "AI Chips" },
        { symbol: "AMD", name: "AMD", sector: "AI Chips" },
        { symbol: "ASML", name: "ASML", sector: "Chip Equipment" },
        { symbol: "GOOGL", name: "Alphabet (Google)", sector: "Big Tech" },
      ];
    } else {
      market_impact = "Bullish / Risk-On";
      kid_why = "Massive AI data center spending sends billions straight to chip designers, cloud giants, and nuclear/electric power companies running the servers!";
      helps = [
        { symbol: "NVDA", name: "NVIDIA", sector: "AI Chips" },
        { symbol: "MSFT", name: "Microsoft", sector: "Cloud & AI" },
        { symbol: "AVGO", name: "Broadcom", sector: "AI Networking" },
        { symbol: "TSM", name: "TSMC", sector: "Chip Manufacturing" },
        { symbol: "CCO.TO", name: "Cameco", sector: "Nuclear Power Fuel" },
      ];
      hurts = [];
    }
  } else if (/\b(canada|canadian|tsx|loonie|ottawa|housing|mortgage|toronto|alberta)\b/.test(low)) {
    theme = "Canada & Economy";
    market_impact = isNeg && !isPos ? "Cautious / Risk-Off" : "Sector Rotation";
    kid_why = "Canadian economic news directly moves TSX banks, railways, energy exporters, and the Canadian dollar (Loonie).";
    helps = [
      { symbol: "RY.TO", name: "Royal Bank of Canada", sector: "Canadian Banks" },
      { symbol: "TD.TO", name: "TD Bank", sector: "Canadian Banks" },
      { symbol: "SHOP.TO", name: "Shopify", sector: "Canadian Tech" },
      { symbol: "CSU.TO", name: "Constellation Software", sector: "Canadian Tech" },
    ];
    hurts = [
      { symbol: "CNR.TO", name: "CN Rail", sector: "Trade Sensitivity" },
    ];
  } else if (/\b(recession|layoff|unemployment|credit|bank failure|debt ceiling|shutdown|gdp slowdown)\b/.test(low)) {
    theme = "Central Banks & Inflation";
    market_impact = "Cautious / Risk-Off";
    kid_why = "When shoppers tighten their belts, people still buy groceries and medicine (helping defensive staples) but cut back on new cars, vacations, and luxury items.";
    helps = [
      { symbol: "WMT", name: "Walmart", sector: "Defensive Retail" },
      { symbol: "COST", name: "Costco", sector: "Consumer Staples" },
      { symbol: "JNJ", name: "Johnson & Johnson", sector: "Healthcare" },
      { symbol: "L.TO", name: "Loblaw", sector: "Canadian Grocer" },
      { symbol: "GLD", name: "SPDR Gold ETF", sector: "Safe Haven" },
    ];
    hurts = [
      { symbol: "DAL", name: "Delta Air Lines", sector: "Travel" },
      { symbol: "F", name: "Ford Motor", sector: "Autos" },
      { symbol: "JPM", name: "JPMorgan Chase", sector: "Cyclical Banks" },
    ];
  } else {
    market_impact = isPos && !isNeg ? "Bullish / Risk-On" : isNeg && !isPos ? "Cautious / Risk-Off" : "Sector Rotation";
    kid_why = "Broad market headlines sway overall investor confidence—moving major US & Canadian index ETFs first.";
    helps = [
      { symbol: "SPY", name: "S&P 500 ETF", sector: "US Broad Market" },
      { symbol: "XIU.TO", name: "iShares TSX 60 ETF", sector: "Canada Broad Market" },
    ];
    hurts = [];
  }

  // Prepend any directly named companies from the live headline!
  for (const m of WORLD_DIRECT_MENTIONS) {
    if (m.re.test(t)) {
      const targetArr = (isNeg && !isPos) ? hurts : helps;
      if (!targetArr.some((x) => x.symbol === m.stock.symbol) && !helps.some((x) => x.symbol === m.stock.symbol) && !hurts.some((x) => x.symbol === m.stock.symbol)) {
        targetArr.unshift(m.stock);
      }
    }
  }

  return {
    theme,
    market_impact,
    kid_why,
    helps: helps.slice(0, 5),
    hurts: hurts.slice(0, 4),
  };
}

async function handleWorldAffairs(bypass = false) {
  const ck = "world_affairs_v1";
  return withSWR(ck, 60_000, bypass, async () => {
    const queries = [
      { q: "geopolitics war defense sanctions oil stock market when:2d", theme: "Geopolitics & Conflicts" },
      { q: "tariffs trade war US China Canada stock market when:2d", theme: "Tariffs & Trade Wars" },
      { q: "Federal Reserve Bank of Canada interest rates inflation CPI when:2d", theme: "Central Banks & Inflation" },
      { q: "OPEC crude oil gold copper commodities market when:2d", theme: "Oil, Gold & Energy" },
      { q: "AI chips semiconductor export controls big tech antitrust when:2d", theme: "AI & Tech Regulation" },
      { q: "Canada economy TSX banks housing oil loonie when:2d", theme: "Canada & Economy" },
    ];

    const batches = await Promise.all(
      queries.map(async (item) => {
        try {
          const rows = await fetchGoogleNewsRss(item.q, 6);
          return rows.map((r) => ({ ...r, seedTheme: item.theme }));
        } catch (e: any) {
          console.warn(`[WorldAffairs] RSS query "${item.q}" failed:`, e?.message || e);
          return [];
        }
      })
    );

    const nowMs = Date.now();
    const seen = new Set<string>();
    const items: any[] = [];
    for (const batch of batches) {
      for (const r of batch) {
        const key = String(r.title || "").toLowerCase().replace(/[^a-z0-9]/g, "").slice(0, 52);
        if (!key || seen.has(key)) continue;
        seen.add(key);
        const tsMs = Number(r.tsMs);
        if (!Number.isFinite(tsMs) || nowMs - tsMs > 48 * 3600_000 || tsMs > nowMs + 3600_000) continue;
        const hrs = Math.max(0, Math.round((nowMs - tsMs) / 3600_000));
        const ageText = hrs < 1 ? "Just now" : hrs < 24 ? `${hrs}h ago` : `${Math.round(hrs / 24)}d ago`;
        const analysis = classifyWorldHeadline(r.title, r.seedTheme);
        items.push({
          title: r.title,
          publisher: r.publisher || "Global News",
          link: r.url || "",
          published_at: new Date(tsMs).toISOString(),
          age_text: ageText,
          ...analysis,
        });
      }
    }

    // Sort newest first
    items.sort((a, b) => Date.parse(b.published_at || "") - Date.parse(a.published_at || ""));
    if (!items.length) throw new Error("WORLD_AFFAIRS_UNAVAILABLE");

    // Aggregate top helped & top at-risk stocks across all live headlines
    const helpCounts = new Map<string, { symbol: string; name: string; sector: string; count: number }>();
    const hurtCounts = new Map<string, { symbol: string; name: string; sector: string; count: number }>();
    const themeCounts = new Map<string, number>();
    let bullN = 0, bearN = 0;

    for (const it of items) {
      themeCounts.set(it.theme, (themeCounts.get(it.theme) || 0) + 1);
      if (it.market_impact === "Bullish / Risk-On") bullN++;
      else if (it.market_impact === "Cautious / Risk-Off") bearN++;
      for (const s of it.helps) {
        const cur = helpCounts.get(s.symbol) || { ...s, count: 0 };
        cur.count++;
        helpCounts.set(s.symbol, cur);
      }
      for (const s of it.hurts) {
        const cur = hurtCounts.get(s.symbol) || { ...s, count: 0 };
        cur.count++;
        hurtCounts.set(s.symbol, cur);
      }
    }

    const topTheme = Array.from(themeCounts.entries()).sort((a, b) => b[1] - a[1])[0]?.[0] || "Global Macro";
    const overallMood = bullN > bearN + 2 ? "Risk-On / Constructive" : bearN > bullN + 2 ? "Cautious / Risk-Off" : "Mixed / Sector Rotation";

    return {
      ok: true,
      updated_at: new Date().toISOString(),
      updated_et: getMarketHoursET().updated_et,
      source: "Google News RSS (publisher shown per story; last 48h only)",
      analysis_note: "Theme and helped/at-risk lists are a rule-based keyword mapping from each headline, not a forecast.",
      summary: {
        total_headlines: items.length,
        window: "last 48h",
        newest_at: items[0]?.published_at || null,
        oldest_at: items.length ? items[items.length - 1].published_at : null,
        overall_mood: overallMood,
        bullish_count: bullN,
        cautious_count: bearN,
        top_theme: topTheme,
        top_beneficiaries: Array.from(helpCounts.values()).sort((a, b) => b.count - a.count).slice(0, 6),
        top_at_risk: Array.from(hurtCounts.values()).sort((a, b) => b.count - a.count).slice(0, 6),
      },
      items: items.slice(0, 36),
    };
  });
}

// ============================================================================
// RULE BREAKERS & STARTER STOCKS (6-TRAIT MOAT SCORECARD VS S&P 500)
// Missing inputs stay null and earn no trait; no invented benchmark/defaults.
// ============================================================================
async function handleRuleBreakers(bypass = false) {
  const ck = "rule_breakers_v1";
  return withSWR(ck, 600_000, bypass, async () => {
    const UNIVERSE = [
      // Starter Stocks (Core Foundation Anchors — qualitative moats only)
      { symbol: "MSFT", name: "Microsoft", tier: "Starter Stock", moat_note: "Enterprise cloud (Azure) & Office software lock-in" },
      { symbol: "AAPL", name: "Apple", tier: "Starter Stock", moat_note: "Global active device ecosystem & high-margin services" },
      { symbol: "COST", name: "Costco", tier: "Starter Stock", moat_note: "Membership-driven warehouse scale & recurring fee moat" },
      { symbol: "V", name: "Visa", tier: "Starter Stock", moat_note: "Global card payment network tollbooth with asset-light scale" },
      { symbol: "BRK-B", name: "Berkshire Hathaway", tier: "Starter Stock", moat_note: "Fortress liquidity balance sheet & diversified operating assets" },
      { symbol: "RY.TO", name: "Royal Bank of Canada", tier: "Starter Stock", moat_note: "Canada's largest bank with diversified wealth & retail earnings" },
      { symbol: "CSU.TO", name: "Constellation Software", tier: "Starter Stock", moat_note: "Disciplined Canadian acquirer of mission-critical vertical software" },
      { symbol: "CNR.TO", name: "CN Rail", tier: "Starter Stock", moat_note: "Irreplaceable tri-coastal North American rail network" },
      // Rule Breakers (High-Growth Disruptors — qualitative moats only)
      { symbol: "NVDA", name: "NVIDIA", tier: "Rule Breaker", moat_note: "Dominant AI GPU & CUDA software platform" },
      { symbol: "AMZN", name: "Amazon", tier: "Rule Breaker", moat_note: "AWS cloud leader + global e-commerce & logistics network" },
      { symbol: "META", name: "Meta Platforms", tier: "Rule Breaker", moat_note: "Massive global social app network effect & digital ad platform" },
      { symbol: "AVGO", name: "Broadcom", tier: "Rule Breaker", moat_note: "Custom AI silicon + sticky enterprise infrastructure software" },
      { symbol: "SHOP.TO", name: "Shopify", tier: "Rule Breaker", moat_note: "Core e-commerce commerce infrastructure for merchants globally" },
      { symbol: "PLTR", name: "Palantir", tier: "Rule Breaker", moat_note: "Embedded AI & data operating platform for defense & enterprise" },
      { symbol: "ISRG", name: "Intuitive Surgical", tier: "Rule Breaker", moat_note: "da Vinci surgical robotics installed base & recurring instruments" },
      { symbol: "NFLX", name: "Netflix", tier: "Rule Breaker", moat_note: "Global streaming subscriber scale & free cash flow engine" },
    ];

    const fetchPerf3y = async (sym: string) => {
      try {
        const raw = await fetchYahooChartRaw(sym, "3y", "1wk", false);
        const sub = normalizeYahooSubunit(raw?.meta?.currency);
        const divScale = sub.div;
        const tsArr: any[] = raw?.timestamp || [];
        const rawCloses: any[] = raw?.indicators?.quote?.[0]?.close || [];
        const validPts: { ts: number; c: number }[] = [];
        for (let i = 0; i < rawCloses.length; i++) {
          if (rawCloses[i] == null) continue;
          const v = Number(rawCloses[i]) / divScale;
          const t = Number(tsArr[i]);
          if (Number.isFinite(v) && v > 0 && Number.isFinite(t) && t > 0) validPts.push({ ts: t * 1000, c: v });
        }
        if (validPts.length < 10) return null;
        const lastPt = validPts[validPts.length - 1];
        const last = lastPt.c;
        const prevWk = validPts[validPts.length - 2]?.c ?? null;
        const findPointNearDaysAgo = (days: number) => {
          const target = lastPt.ts - days * 86_400_000;
          let best: { ts: number; c: number } | null = null;
          let bestDiff = Infinity;
          for (const p of validPts) {
            const diff = Math.abs(p.ts - target);
            if (diff < bestDiff) { bestDiff = diff; best = p; }
          }
          return best && bestDiff <= 25 * 86_400_000 ? best.c : null;
        };
        const p1y = findPointNearDaysAgo(365);
        const p3y = findPointNearDaysAgo(3 * 365);
        const ret1y = p1y != null && p1y > 0 ? ((last - p1y) / p1y) * 100 : null;
        const ret3y = p3y != null && p3y > 0 ? ((last - p3y) / p3y) * 100 : null;
        const chg1w = prevWk != null && prevWk > 0 ? ((last - prevWk) / prevWk) * 100 : null;
        return {
          price: Number(last.toFixed(priceDecimals(last))),
          currency: sub.currency || (isCaListedSym(sym) ? "CAD" : "USD"),
          ret_1y: ret1y != null ? Number(ret1y.toFixed(1)) : null,
          ret_3y: ret3y != null ? Number(ret3y.toFixed(1)) : null,
          ret_1w: chg1w != null ? Number(chg1w.toFixed(2)) : null, // weekly-bar change
        };
      } catch (e: any) {
        console.warn(`[RuleBreakers] Chart 3Y fetch failed for ${sym}:`, e?.message || e);
        return null;
      }
    };

    const spyPerf = await fetchPerf3y("SPY"); // null when unavailable: alpha/beat stay null, never invented 12%/35%

    const items: any[] = [];
    for (let i = 0; i < UNIVERSE.length; i += 4) {
      const batch = await Promise.all(
        UNIVERSE.slice(i, i + 4).map(async (u) => {
          const [perf, yq] = await Promise.all([
            fetchPerf3y(u.symbol),
            fetchYahooQuoteSummary(u.symbol, bypass).catch((e: any) => { console.warn(`[RuleBreakers:${u.symbol}] QuoteSummary failed:`, e?.message || e); return null; }),
          ]);
          if (!perf) return null;
          const f = yq || {}; // quote-summary fields are flat on yq
          const roe = f.roe_pct != null && Number.isFinite(Number(f.roe_pct)) ? Number(f.roe_pct) : null;
          const pm = f.profit_margin_pct != null && Number.isFinite(Number(f.profit_margin_pct)) ? Number(f.profit_margin_pct) : null;
          const revG = f.revenue_growth_pct != null && Number.isFinite(Number(f.revenue_growth_pct)) ? Number(f.revenue_growth_pct) : null;
          const fpe = f.forward_pe != null && Number.isFinite(Number(f.forward_pe)) ? Number(f.forward_pe) : null;
          const tpe = f.trailing_pe != null && Number.isFinite(Number(f.trailing_pe)) ? Number(f.trailing_pe) : null;
          const beta = f.beta != null && Number.isFinite(Number(f.beta)) ? Number(f.beta) : null;
          const dte = f.debt_to_equity != null && Number.isFinite(Number(f.debt_to_equity)) ? Number(f.debt_to_equity) : null;
          const dy = f.dividend_yield_pct != null && Number.isFinite(Number(f.dividend_yield_pct)) ? Number(f.dividend_yield_pct) : null;

          // 6 traits, each earned only from present data (curated-leader trait
          // is the disclosed universe selection, not a data claim). Missing
          // margin/ROE/growth/D-E/benchmark earns nothing.
          const traitChecks: (boolean | null)[] = [
            true, // curated leader (universe selection)
            pm != null ? pm >= 12 : null,
            roe != null ? roe >= 15 : null,
            revG != null ? revG >= 8 : null,
            perf.ret_3y != null && spyPerf?.ret_3y != null ? perf.ret_3y >= spyPerf.ret_3y : null,
            dte != null ? dte < 150 : null,
          ];
          const traits = traitChecks.filter((t) => t === true).length;
          const traitsTested = traitChecks.filter((t) => t != null).length;

          const riskStyle = beta == null ? "N/A" : beta < 0.95 ? "Cautious" : beta <= 1.35 ? "Moderate" : "Aggressive";
          const alpha1y = perf.ret_1y != null && spyPerf?.ret_1y != null ? Number((perf.ret_1y - spyPerf.ret_1y).toFixed(1)) : null;
          const alpha3y = perf.ret_3y != null && spyPerf?.ret_3y != null ? Number((perf.ret_3y - spyPerf.ret_3y).toFixed(1)) : null;

          const bullParts: string[] = [u.moat_note];
          if (roe != null && roe >= 18) bullParts.push(`strong ${roe.toFixed(0)}% ROE`);
          if (revG != null && revG >= 10) bullParts.push(`+${revG.toFixed(0)}% sales growth`);
          if (alpha3y != null && alpha3y > 0) bullParts.push(`beat S&P 500 by +${alpha3y.toFixed(0)}% over 3Y${perf.currency === "CAD" ? " (CAD return vs USD SPY, not FX-adjusted)" : ""}`);

          const bearParts: string[] = [];
          if (fpe != null && fpe > 35) bearParts.push(`pricey ${fpe.toFixed(0)}x forward P/E leaves less room for mistakes`);
          if (beta != null && beta > 1.4) bearParts.push(`bouncy ${beta.toFixed(2)} Beta means bigger short-term drops`);
          if (dte != null && dte > 150) bearParts.push(`higher debt load (${dte.toFixed(0)}% D/E)`);
          if (!bearParts.length) bearParts.push("slower growth if economy cools; requires a patient 5-year hold");

          return {
            symbol: u.symbol,
            name: u.name,
            tier: u.tier,
            country: u.symbol.endsWith(".TO") ? "CA" : "US",
            currency: perf.currency,
            price: perf.price,
            ret_1y: perf.ret_1y,
            ret_3y: perf.ret_3y,
            alpha_1y: alpha1y,
            alpha_3y: alpha3y,
            moat_traits: traits,
            moat_traits_tested: traitsTested,
            risk_style: riskStyle,
            beta: beta != null ? Number(beta.toFixed(2)) : null,
            forward_pe: fpe != null ? Number(fpe.toFixed(1)) : null,
            trailing_pe: tpe != null ? Number(tpe.toFixed(1)) : null,
            roe_pct: roe != null ? Number(roe.toFixed(1)) : null,
            rev_growth_pct: revG != null ? Number(revG.toFixed(1)) : null,
            div_yield_pct: dy != null ? Number(dy.toFixed(2)) : null,
            bull_case: bullParts.slice(0, 2).join(" · "),
            bear_case: bearParts.slice(0, 2).join(" · "),
          };
        })
      );
      for (const r of batch) if (r) items.push(r);
    }

    const avgOf = (vals: (number | null)[]) => {
      const present = vals.filter((v): v is number => v != null);
      return present.length ? Number((present.reduce((a, b) => a + b, 0) / present.length).toFixed(1)) : null;
    };
    const avg1y = avgOf(items.map((x) => x.ret_1y));
    const avg3y = avgOf(items.map((x) => x.ret_3y));
    const alpha3yItems = items.filter((x) => x.alpha_3y != null);
    const beat3yCount = alpha3yItems.filter((x) => x.alpha_3y > 0).length;

    return {
      ok: true,
      fetched_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
      updated_et: getMarketHoursET().updated_et,
      source: "Yahoo Finance 3Y Weekly History & QuoteSummary",
      delay_notice: "Prices delayed ~15m (TSX 15m); returns computed vs SPY weekly close baseline",
      benchmark: spyPerf
        ? { symbol: "SPY", currency: "USD", ret_1y: spyPerf.ret_1y, ret_3y: spyPerf.ret_3y, available: true }
        : { symbol: "SPY", currency: "USD", ret_1y: null, ret_3y: null, available: false },
      benchmark_note: "CAD (.TO) returns are in CAD vs USD SPY and are not FX-adjusted; averages mix CAD and USD returns.",
      summary: {
        total: items.length,
        avg_ret_1y: avg1y,
        avg_ret_3y: avg3y,
        avg_alpha_3y: avg3y != null && spyPerf?.ret_3y != null ? Number((avg3y - spyPerf.ret_3y).toFixed(1)) : null,
        beat_spy_3y_count: alpha3yItems.length ? beat3yCount : null,
        beat_spy_3y_pct: alpha3yItems.length ? Math.round((beat3yCount / alpha3yItems.length) * 100) : null,
        beat_spy_3y_tested: alpha3yItems.length,
      },
      items,
    };
  });
}

// ============================================================================
// MOTLEY FOOL SUGGESTED STOCKS (PUBLIC FREE ARTICLES ONLY — NO PAYWALL SCRAPING)
// Sources:
//   - Canada (TSX/TSXV): https://www.fool.ca/feed/ (official public RSS, robots-allowed)
//   - US (NYSE/NASDAQ):  https://www.fool.com/news-sitemap.xml (official public news sitemap, robots-allowed)
// Quotes: enriched exclusively via MarketPulse's existing fetchRealtimeTick pipeline.
// Caching: 30m SWR TTL + 5m minimum upstream cooldown so Fool's site is never hammered.
// ============================================================================
let lastMotleyFoolUpstreamTs = 0;
const MOTLEY_FOOL_TTL_MS = 30 * 60_000;
const MOTLEY_FOOL_MIN_COOLDOWN_MS = 5 * 60_000;
const MOTLEY_FOOL_UA = "MarketPulse/1.0 (+https://market-pulse-cloud.onrender.com)";

function decodeXmlEntities(input: string): string {
  if (!input) return "";
  return input
    .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, "$1")
    .replace(/&#x([0-9a-fA-F]+);/g, (_, hex) => {
      const code = parseInt(hex, 16);
      return Number.isFinite(code) ? String.fromCodePoint(code) : "";
    })
    .replace(/&#(\d+);/g, (_, dec) => {
      const code = parseInt(dec, 10);
      return Number.isFinite(code) ? String.fromCodePoint(code) : "";
    })
    .replace(/&amp;/g, "&")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&rsquo;/g, "\u2019")
    .replace(/&lsquo;/g, "\u2018")
    .replace(/&rdquo;/g, "\u201D")
    .replace(/&ldquo;/g, "\u201C")
    .replace(/&ndash;/g, "\u2013")
    .replace(/&mdash;/g, "\u2014")
    .replace(/&nbsp;/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function isMotleyFoolPickTitle(title: string): boolean {
  const t = String(title || "").trim();
  if (!t || t.includes("?")) return false;
  if (
    /\b(tsx today|what to watch|how much to invest|better buy|versus|vs\.?|avoid|sell|forget|skip|instead of|warning|crash|plunge|isn['’]t the only|history says|should you|could .* reach|why .* (fell|dropped|sank|plunged|tumbled)|earnings|q[1-4]\b|transcript|takeaways)\b/i.test(
      t
    ) ||
    /(?:^|[.!?]\s+)Not\s+[A-Z]/m.test(t)
  ) {
    return false;
  }
  return /\b(stocks? to buy|best .*stocks?|top .*stocks?|smart buys?|shopping list|buy and hold|buy right now|buy now|buy in 202\d|buy for 202\d|no-brainer|stocks? i['’]d buy|stocks? to own|top picks?|favorite .*stocks?|great .*stocks?|compelling .*stocks?|strong buy|dividend stocks?.*growth|growth stocks?.*long)\b/i.test(
    t
  );
}

function extractUrlDateYmd(url: string): string | null {
  const m = String(url || "").match(/\/(20\d{2})\/(\d{2})\/(\d{2})\//);
  if (!m) return null;
  const yr = Number(m[1]);
  const mo = Number(m[2]);
  const da = Number(m[3]);
  if (yr < 2000 || yr > 2100 || mo < 1 || mo > 12 || da < 1 || da > 31) return null;
  return `${m[1]}-${m[2]}-${m[3]}`;
}

function resolveMotleyFoolDates(parsedMs: number, articleUrl: string): {
  published_date: string | null;
  updated_date: string | null;
  date_source: "published" | "fetched";
} {
  const urlDate = extractUrlDateYmd(articleUrl);
  const feedDateEt = Number.isFinite(parsedMs) ? torontoDateYmd(parsedMs) : null;
  if (urlDate) {
    if (feedDateEt && feedDateEt > urlDate) {
      return { published_date: urlDate, updated_date: feedDateEt, date_source: "published" };
    }
    if (feedDateEt && feedDateEt < urlDate) {
      return { published_date: feedDateEt, updated_date: null, date_source: "published" };
    }
    return { published_date: urlDate, updated_date: null, date_source: "published" };
  }
  if (feedDateEt) {
    return { published_date: feedDateEt, updated_date: null, date_source: "published" };
  }
  return { published_date: null, updated_date: null, date_source: "fetched" };
}

function buildFoolPlainReason(title: string, region: "CA" | "US"): string {
  // Derive strictly from the actual article title (never noisy feed <category> tags,
  // never copied article body text) so the description always matches the linked article.
  const t = String(title || "").trim();
  const low = t.toLowerCase();
  const prefix = region === "CA" ? "Canadian" : "US";

  const themes: string[] = [];
  if (/\bmagnificent\s+(seven|7)\b/.test(low)) themes.push('"Magnificent Seven"');
  if (/\b(\bai\b|artificial intelligence)\b/.test(low)) themes.push("AI");
  else if (/\b(tech|technology|chip|semiconductor|software|cloud|cybersecurity)\b/.test(low)) themes.push("tech");
  if (/\b(dividend|passive income|high[- ]yield|monthly income|income stocks?)\b/.test(low)) themes.push("dividend");
  if (/\b(capital growth|growth stocks?|growth)\b/.test(low)) themes.push("growth");
  if (/\b(value|undervalued|cheap|bargain|beaten[- ]down|oversold)\b/.test(low)) themes.push("value");
  if (/\b(consumer|retail)\b/.test(low)) themes.push("consumer");
  if (/\b(energy|oil|gas|pipeline|utilit(?:y|ies)|renewable)\b/.test(low)) themes.push("energy/utility");
  if (/\b(bank|banking|financial|fintech)\b/.test(low)) themes.push("financial");
  if (/\b(healthcare|health care|biotech|pharma)\b/.test(low)) themes.push("healthcare");
  if (/\b(reit|real estate)\b/.test(low)) themes.push("real estate");
  if (/\b(gold|mining|miner|silver|copper|metals?)\b/.test(low)) themes.push("mining/metals");
  if (/\b(space|aerospace|defen[cs]e)\b/.test(low)) themes.push("aerospace/defense");
  if (/\b(etf|index fund)\b/.test(low)) themes.push("ETF");

  const qualifiers: string[] = [];
  if (/\bsanta claus rally\b/.test(low)) qualifiers.push("ahead of a year-end rally");
  else if (/\b(pullback|market fell|crash|dip|correction)\b/.test(low)) qualifiers.push("for market pullbacks");
  if (/\b(tfsa|rrsp|retire|retirement)\b/.test(low)) qualifiers.push("for registered/retirement accounts");
  else if (/\bbeginners?\b/.test(low)) qualifiers.push("for beginners");
  if (/\b(coming decade|next decade|decade)\b/.test(low)) qualifiers.push("for the coming decade");
  else if (/\b(long haul|long[- ]term|forever|buy and hold)\b/.test(low)) qualifiers.push("for long-term holding");
  const yrMatch = t.match(/\b(202[6-9]|203\d)\b/);
  if (yrMatch && !qualifiers.some((q) => q.includes(yrMatch[1]))) {
    qualifiers.push(/\band beyond\b/.test(low) ? `for ${yrMatch[1]} and beyond` : `for ${yrMatch[1]}`);
  }

  const qualStr = qualifiers.length ? ` ${qualifiers.slice(0, 2).join(" ")}` : "";
  if (themes.length) {
    const themeStr = themes.length === 1 ? themes[0] : `${themes.slice(0, 2).join(" & ")}`;
    if (themes[0] === '"Magnificent Seven"') {
      return `Ranked among ${themeStr} stocks${qualStr}.`;
    }
    const lead = region === "CA" ? `Canadian ${themeStr}` : `${themeStr.charAt(0).toUpperCase()}${themeStr.slice(1)}`;
    return `${lead} stock idea${qualStr}.`;
  }
  if (/\bshopping list\b/.test(low)) {
    return `${prefix} shopping-list stock idea${qualStr}.`;
  }
  if (qualStr) {
    return `${prefix} stock idea${qualStr}.`;
  }
  return `General ${prefix} stock-ideas article — see linked title.`;
}

function normalizeUsTicker(rawExchange: string, rawTicker: string): { exchange: string; display: string; yahoo: string; dedupeKey: string } | null {
  const exUp = rawExchange.toUpperCase().trim();
  const tkUp = rawTicker.toUpperCase().trim();
  if (!tkUp || !/^[A-Z0-9.\-]{1,10}$/.test(tkUp)) return null;
  const allowedUs = new Set(["NASDAQ", "NYSE", "NYSEMKT", "NYSEAMERICAN", "AMEX", "TXSE"]);
  if (!allowedUs.has(exUp)) return null;

  let display = tkUp;
  let yahoo = tkUp.replace(/\./g, "-");
  if (tkUp === "BRKA" || tkUp === "BRK.A") { display = "BRK-A"; yahoo = "BRK-A"; }
  else if (tkUp === "BRKB" || tkUp === "BRK.B") { display = "BRK-B"; yahoo = "BRK-B"; }
  else if (tkUp === "BFA" || tkUp === "BF.A") { display = "BF-A"; yahoo = "BF-A"; }
  else if (tkUp === "BFB" || tkUp === "BF.B") { display = "BF-B"; yahoo = "BF-B"; }

  const exchange = exUp === "NYSEMKT" || exUp === "NYSEAMERICAN" ? "NYSE American" : exUp === "TXSE" ? "NYSE" : exUp;
  // Dedupe dual-class pairs (e.g. GOOG/GOOGL, BRK-A/BRK-B) so one company isn't listed twice.
  let dedupeKey = yahoo;
  if (yahoo === "GOOG" || yahoo === "GOOGL") dedupeKey = "GOOG_CLASS";
  else if (yahoo === "BRK-A" || yahoo === "BRK-B") dedupeKey = "BRK_CLASS";
  return { exchange, display, yahoo, dedupeKey };
}

async function fetchFoolCaPublicPicks(): Promise<{
  ok: boolean;
  source_url: string;
  fetched_at: string;
  error?: string;
  picks: any[];
}> {
  const sourceUrl = "https://www.fool.ca/feed/";
  const fetchedAt = new Date().toISOString();
  try {
    const res = await fetch(sourceUrl, {
      headers: { "User-Agent": MOTLEY_FOOL_UA, Accept: "application/rss+xml, application/xml, text/xml" },
      signal: AbortSignal.timeout(10_000),
    });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const xml = await res.text();
    const items = xml.match(/<item>[\s\S]*?<\/item>/g) || [];
    const rawPicks: any[] = [];

    for (const it of items) {
      const titleRaw = (it.match(/<title>([\s\S]*?)<\/title>/) || [])[1] || "";
      const linkRaw = (it.match(/<link>([\s\S]*?)<\/link>/) || [])[1] || "";
      const pubDateRaw = (it.match(/<pubDate>([\s\S]*?)<\/pubDate>/) || [])[1] || "";
      const creatorRaw = (it.match(/<dc:creator>([\s\S]*?)<\/dc:creator>/) || [])[1] || "";
      const contentRaw = (it.match(/<content:encoded>([\s\S]*?)<\/content:encoded>/) || [])[1] || "";

      const title = decodeXmlEntities(titleRaw);
      const url = decodeXmlEntities(linkRaw);
      if (!url.startsWith("https://www.fool.ca/")) continue;
      if (!isMotleyFoolPickTitle(title)) continue;

      const parsedMs = Date.parse(decodeXmlEntities(pubDateRaw));
      const dates = resolveMotleyFoolDates(parsedMs, url);
      const publishedIso = Number.isFinite(parsedMs) ? new Date(parsedMs).toISOString() : null;
      const sortMs = Number.isFinite(parsedMs) ? parsedMs : (dates.published_date ? Date.parse(`${dates.published_date}T12:00:00Z`) : 0);
      const author = decodeXmlEntities(creatorRaw) || null;

      // Extract only exchange:ticker tags from RSS content; never copy or store article body text.
      const stripped = decodeXmlEntities(contentRaw).replace(/<[^>]+>/g, " ");
      const matches = [...stripped.matchAll(/\b(TSX|TSXV)\s*:\s*([A-Z0-9.\-]{1,10})\b/g)];
      const seenInArticle = new Set<string>();
      for (const m of matches) {
        const ex = m[1].toUpperCase();
        const tk = m[2].toUpperCase().replace(/[.,;:\)]+$/, "");
        if (!tk || !/^[A-Z0-9.\-]{1,10}$/.test(tk)) continue;
        const suffix = ex === "TSXV" ? ".V" : ".TO";
        const yahoo = `${tk.replace(/\./g, "-")}${suffix}`;
        if (seenInArticle.has(yahoo)) continue;
        seenInArticle.add(yahoo);
        rawPicks.push({
          ticker: tk,
          yahoo_symbol: yahoo,
          exchange: ex,
          currency: "CAD",
          region: "CA",
          dedupe_key: yahoo,
          published_at: publishedIso,
          published_date: dates.published_date,
          updated_date: dates.updated_date,
          date_source: dates.date_source,
          published_ms: sortMs,
          reason: buildFoolPlainReason(title, "CA"),
          article_title: title,
          article_url: url,
          author,
          publication: "The Motley Fool Canada",
        });
      }
    }

    rawPicks.sort((a, b) => b.published_ms - a.published_ms);
    const deduped: any[] = [];
    const seen = new Set<string>();
    for (const p of rawPicks) {
      if (seen.has(p.dedupe_key)) continue;
      seen.add(p.dedupe_key);
      deduped.push(p);
      if (deduped.length >= 10) break;
    }

    return { ok: true, source_url: sourceUrl, fetched_at: fetchedAt, picks: deduped };
  } catch (e: any) {
    console.warn("[MotleyFool:CA] feed fetch failed:", e?.message || e);
    return { ok: false, source_url: sourceUrl, fetched_at: fetchedAt, error: String(e?.message || "Fetch failed"), picks: [] };
  }
}

async function fetchFoolUsPublicPicks(): Promise<{
  ok: boolean;
  source_url: string;
  fetched_at: string;
  error?: string;
  picks: any[];
}> {
  const sourceUrl = "https://www.fool.com/news-sitemap.xml";
  const fetchedAt = new Date().toISOString();
  try {
    const res = await fetch(sourceUrl, {
      headers: { "User-Agent": MOTLEY_FOOL_UA, Accept: "application/xml, text/xml" },
      signal: AbortSignal.timeout(10_000),
    });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const xml = await res.text();
    const urls = xml.match(/<url>[\s\S]*?<\/url>/g) || [];
    const rawPicks: any[] = [];

    for (const u of urls) {
      const loc = decodeXmlEntities((u.match(/<loc>([\s\S]*?)<\/loc>/) || [])[1] || "");
      if (!loc.startsWith("https://www.fool.com/investing/")) continue;
      const dtRaw = decodeXmlEntities((u.match(/<news:publication_date>([\s\S]*?)<\/news:publication_date>/) || [])[1] || "");
      const title = decodeXmlEntities((u.match(/<news:title>([\s\S]*?)<\/news:title>/) || [])[1] || "");
      const tickersRaw = decodeXmlEntities((u.match(/<news:stock_tickers>([\s\S]*?)<\/news:stock_tickers>/) || [])[1] || "");
      if (!tickersRaw || !isMotleyFoolPickTitle(title)) continue;

      const parsedMs = Date.parse(dtRaw);
      const dates = resolveMotleyFoolDates(parsedMs, loc);
      const publishedIso = Number.isFinite(parsedMs) ? new Date(parsedMs).toISOString() : null;
      const sortMs = Number.isFinite(parsedMs) ? parsedMs : (dates.published_date ? Date.parse(`${dates.published_date}T12:00:00Z`) : 0);

      // Prefer GOOGL over GOOG and BRK-B over BRK-A when both appear in the same article.
      const entries = tickersRaw
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean)
        .map((s) => {
          const parts = s.split(":");
          return parts.length === 2 ? normalizeUsTicker(parts[0], parts[1]) : null;
        })
        .filter((x): x is NonNullable<typeof x> => x !== null)
        .sort((a, b) => {
          if (a.dedupeKey === b.dedupeKey) {
            if (a.yahoo === "GOOGL" || a.yahoo === "BRK-B") return -1;
            if (b.yahoo === "GOOGL" || b.yahoo === "BRK-B") return 1;
          }
          return 0;
        });

      const seenInArticle = new Set<string>();
      for (const norm of entries) {
        if (seenInArticle.has(norm.dedupeKey)) continue;
        seenInArticle.add(norm.dedupeKey);
        rawPicks.push({
          ticker: norm.display,
          yahoo_symbol: norm.yahoo,
          exchange: norm.exchange,
          currency: "USD",
          region: "US",
          dedupe_key: norm.dedupeKey,
          published_at: publishedIso,
          published_date: dates.published_date,
          updated_date: dates.updated_date,
          date_source: dates.date_source,
          published_ms: sortMs,
          reason: buildFoolPlainReason(title, "US"),
          article_title: title,
          article_url: loc,
          author: null, // Sitemap XML does not publish author; never scrape per-article pages.
          publication: "The Motley Fool",
        });
      }
    }

    rawPicks.sort((a, b) => b.published_ms - a.published_ms);
    const deduped: any[] = [];
    const seen = new Set<string>();
    for (const p of rawPicks) {
      if (seen.has(p.dedupe_key)) continue;
      seen.add(p.dedupe_key);
      deduped.push(p);
      if (deduped.length >= 10) break;
    }

    return { ok: true, source_url: sourceUrl, fetched_at: fetchedAt, picks: deduped };
  } catch (e: any) {
    console.warn("[MotleyFool:US] sitemap fetch failed:", e?.message || e);
    return { ok: false, source_url: sourceUrl, fetched_at: fetchedAt, error: String(e?.message || "Fetch failed"), picks: [] };
  }
}

async function handleMotleyFool(bypass = false) {
  const ck = "motley_fool_public_picks_v2";
  // Respect rate limits: even when bypass=true, never hit Fool's feeds more than once every 5 minutes.
  const effectiveBypass = bypass && Date.now() - lastMotleyFoolUpstreamTs >= MOTLEY_FOOL_MIN_COOLDOWN_MS;
  return withSWR(ck, MOTLEY_FOOL_TTL_MS, effectiveBypass, async () => {
    lastMotleyFoolUpstreamTs = Date.now();
    const [caRes, usRes] = await Promise.all([fetchFoolCaPublicPicks(), fetchFoolUsPublicPicks()]);

    // If both upstream feeds failed and we have a recent stale snapshot, let withSWR fall back
    // with stale:true so stale picks are explicitly labelled with their date (never labelled live).
    if (!caRes.ok && !usRes.ok && getStaleCached(ck)) {
      throw new Error("Both Motley Fool public feeds temporarily unavailable");
    }

    const allRaw = [...caRes.picks, ...usRes.picks];
    const quoteMap = new Map<string, any>();
    await mapLimit(allRaw, 4, async (p) => {
      try {
        const tick = await fetchRealtimeTick(p.yahoo_symbol, false);
        if (tick) quoteMap.set(p.yahoo_symbol, tick);
      } catch (e: any) {
        console.warn(`[MotleyFool:${p.yahoo_symbol}] quote unavailable:`, e?.message || e);
      }
    });

    const enrich = (list: any[]) =>
      list.map((p) => {
        const q = quoteMap.get(p.yahoo_symbol);
        const price = q && (q.livePrice != null || q.regPrice != null) ? Number(q.livePrice ?? q.regPrice) : null;
        const chgPct = q && q.regChgPct != null && Number.isFinite(Number(q.regChgPct)) ? Number(q.regChgPct) : null;
        return {
          ticker: p.ticker,
          yahoo_symbol: p.yahoo_symbol,
          company_name: (q?.longName && String(q.longName).trim()) || p.ticker,
          exchange: p.exchange,
          currency: p.currency,
          region: p.region,
          published_at: p.published_at,
          published_date: p.published_date,
          updated_date: p.updated_date || null,
          date_source: p.date_source || (p.published_date ? "published" : "fetched"),
          reason: p.reason,
          article_title: p.article_title,
          article_url: p.article_url,
          author: p.author,
          publication: p.publication,
          price_available: price != null && Number.isFinite(price),
          price: price != null && Number.isFinite(price) ? price : null,
          change_pct: chgPct,
          quote_currency: q?.currency || p.currency,
          quote_session: q?.session || null,
          quote_date_et: q?.quote_date_et || null,
          change_basis: q?.change_basis || null,
        };
      });

    const nowIso = new Date().toISOString();
    return {
      ok: caRes.ok || usRes.ok,
      fetched_at: nowIso,
      fetched_date_et: torontoDateYmd(),
      data_as_of: nowIso,
      updated_et: getMarketHoursET().updated_et,
      cache_ttl_min: 30,
      disclaimer:
        "Education only, not financial advice. These are publicly published Motley Fool opinions, not MarketPulse's and not personal recommendations. Past picks do not guarantee future returns.",
      sources: {
        ca: {
          ok: caRes.ok,
          label: "The Motley Fool Canada (public RSS)",
          url: "https://www.fool.ca/",
          feed_url: caRes.source_url,
          fetched_at: caRes.fetched_at,
          count: caRes.picks.length,
          error: caRes.error || null,
        },
        us: {
          ok: usRes.ok,
          label: "The Motley Fool US (public news feed)",
          url: "https://www.fool.com/",
          feed_url: usRes.source_url,
          fetched_at: usRes.fetched_at,
          count: usRes.picks.length,
          error: usRes.error || null,
        },
      },
      ca: enrich(caRes.picks),
      us: enrich(usRes.picks),
    };
  });
}

function handleCompanyConnections(symbol = "", q = "") {
  const dataset = companyConnectionsData as any;
  const companies: any[] = Array.isArray(dataset?.companies) ? dataset.companies : [];
  const directory = companies.map((c) => ({
    symbol: c.symbol,
    name: c.name,
    short_name: c.short_name || c.name,
    exchange: c.exchange,
    country: c.country,
    sector: c.sector,
    aliases: Array.isArray(c.aliases) ? c.aliases : [],
    connection_count: Array.isArray(c.connections) ? c.connections.length : 0,
  }));

  const norm = (s: string) => String(s || "").trim().toLowerCase().replace(/[^a-z0-9.]+/g, " ").trim();
  const symQuery = String(symbol || "").trim();
  const searchQuery = String(q || "").trim();

  if (symQuery) {
    const qUpper = symQuery.toUpperCase();
    const qNorm = norm(symQuery);
    const exact = companies.find((c) => {
      if (String(c.symbol).toUpperCase() === qUpper) return true;
      if (String(c.symbol).toUpperCase().replace(/\.TO$|\.V$/i, "") === qUpper.replace(/\.TO$|\.V$/i, "")) return true;
      if (Array.isArray(c.aliases) && c.aliases.some((a: string) => norm(a) === qNorm || String(a).toUpperCase() === qUpper)) return true;
      if (norm(c.name) === qNorm) return true;
      return false;
    });

    const partial = exact || companies.find((c) => {
      const nName = norm(c.name);
      return (qNorm.length >= 2 && nName.includes(qNorm)) ||
        (Array.isArray(c.aliases) && c.aliases.some((a: string) => qNorm.length >= 2 && norm(a).includes(qNorm)));
    });

    if (partial) {
      return {
        found: true,
        company: partial,
        directory,
        disclaimer: dataset.disclaimer,
        updated_at: dataset.updated_at,
      };
    }

    return {
      found: false,
      symbol: symQuery.toUpperCase(),
      message: "No verified data yet.",
      directory,
      disclaimer: dataset.disclaimer,
      updated_at: dataset.updated_at,
    };
  }

  if (searchQuery) {
    const qNorm = norm(searchQuery);
    const matches = directory.filter((d) =>
      norm(d.symbol).includes(qNorm) ||
      norm(d.name).includes(qNorm) ||
      d.aliases.some((a: string) => norm(a).includes(qNorm))
    );
    return {
      found: matches.length > 0,
      matches,
      directory,
      disclaimer: dataset.disclaimer,
      updated_at: dataset.updated_at,
    };
  }

  return {
    found: true,
    directory,
    matches: directory,
    disclaimer: dataset.disclaimer,
    updated_at: dataset.updated_at,
  };
}

export { getMarketHoursET, nyseHolidayEt, computePaidSoftwareAnalytics, flagStalePayload, handleDailyBriefing, handleMacro, handleAnalyze, handleNews, handleFutures, handleOptions, handleFx, handleFxHistory, handleWatchlistScan, handleSync, handleSectorTop, handleSearch, handleEmergingMarkets, handleMultiBagger, handlePennyStocks, handleAlerts, handlePortfolioBench, handleDigest, handleAllocate, handleGurus, handleInsider, handleHolders, handlePeers, handleHistory, handleSignalLog, handleCronRunAlerts, getStorageStatus, setExternalKvAdapter, handlePortfolioXray, handleMoneyFlow, handleIntraday, handleWorldAffairs, handleRuleBreakers, handleMotleyFool, handleCompanyConnections };
export { resolveAnalystConsensus, insiderPeriodCounts, dedupeForm4Txns, resolveInsiderCounts, parseForm4Xml, fetchCboeOptions, classifyHeadline, summarizeArticles, macroTone, monthChangeFromBars, torontoDateYmd, parse13fInfoTable, priceDecimals, resolveMotleyFoolDates, buildFoolPlainReason };
