# MarketPulse Audit Map (Low-Token Architecture Index)

> **For AI Agents & Reviewers:** Run `bun run scripts/audit-quick.mjs` first (takes <1s, prints build tag parity, API route parity, JS syntax, zero-emoji, secret safety, ELI5 count, and exact handler line numbers). Only read specific line ranges below instead of scanning the full 17,000+ lines.

## 1. Fast Automated Audit Commands
```bash
bun run scripts/audit-quick.mjs
bun run scripts/audit-quick.mjs --live https://market-pulse-cloud.netlify.app
bun run scripts/audit-quick.mjs --live https://market-pulse-cloud.onrender.com
bun run scripts/build-netlify.mjs
```

## 2. Repository Architecture
| File | Role |
| :--- | :--- |
| `src/backend.ts` | Single shared TypeScript API & quantitative engine (Yahoo Finance, Nasdaq, CBOE, SEC EDGAR, BoC, ExchangeRate-API, Google News RSS). Zero `Math.random()` market data. |
| `src/server.ts` | Bun HTTP server (Render / local). Serves `src/index.html`, `/health`, `/api/*`, `/data/*`, and CRON alert runner (`timingSafeEqual` on `CRON_SECRET`). |
| `netlify/functions/api.mts` | Netlify Functions v2 adapter wrapping `src/backend.ts` with durable `Netlify Blobs (Strong)` KV storage via `setExternalKvAdapter`. |
| `src/index.html` | Single-file responsive SPA (light theme, zero emojis, Lucide-style inline SVGs, HiDPI Canvas Pro Chart Desk, 127 interactive `ELI5_DICTIONARY` tooltips). |
| `scripts/build-netlify.mjs` | Copies `src/index.html` + `data/*.json` into `public/` for Netlify deploys. |
| `scripts/fetch-gov-signals.mjs` | Daily GitHub Action (`.github/workflows/update-gov-signals.yml`) fetching US (USAspending.gov v2) & Canada (Open Gov Canada CKAN) awards into `data/gov-signals-*.json`. |
| `data/ticker-map.json` | Curated mapping of 45+ US/Canadian public companies & subsidiaries to tickers/sectors for Government Money Signals. |

## 3. Verified External Data Sources (Zero Fabricated Market Data)
- **Quotes, Charts, Intraday (`1m`–`1D`), Futures, Money Flow, Rule Breakers, Screeners:** Yahoo Finance (`query1/query2.finance.yahoo.com` v8 chart + v10 quoteSummary + fundamentals-timeseries).
- **Real-Time Sub-Second Ticks:** Coinbase Public WebSocket (`wss://ws-feed.exchange.coinbase.com`) for Crypto; optional user-supplied free Finnhub WebSocket (`wss://ws.finnhub.io`, browser-local only) for US stocks.
- **Earnings, Dividends, Targets, Financials, Insiders:** Nasdaq API (`api.nasdaq.com`) + Yahoo Finance.
- **Options Chains:** CBOE Delayed Quotes (`cdn.cboe.com`) with Nasdaq Option Chain fallback.
- **13F Gurus & Form 4 Insiders:** SEC EDGAR (`data.sec.gov`, `www.sec.gov/Archives/edgar`, `efts.sec.gov`) + OpenFIGI (`api.openfigi.com`).
- **FX Rates:** Yahoo `CAD=X` -> ExchangeRate-API (`open.er-api.com`) -> Bank of Canada Valet API (historical dates).
- **World Affairs & News:** Google News RSS (`news.google.com/rss`) + Yahoo Finance Search News.
- **Government Contracts/Grants:** USAspending.gov API v2 + Open Government Canada CKAN.

### Real-Data Honesty Guarantees (PRs #5–#15 + `v47-real-data-audit`)
- **Zero Static Numeric Multiples / FX Fallbacks:** `FUNDAMENTALS_DB` holds descriptive moat/sell-rule text only; `USD/CAD` returns `null` when live FX feeds fail (zero `1.39`/`1.42` fallbacks).
- **Fixed-Denominator & Coverage Gating:** Checklist scores (`>=70%` coverage), Quant A+–F grades (`>=4/5` pillars), Safety Score, Technical Levels, Trade Plan, Rebalancer, Stress-Test, and Rule Breakers (`null` on missing SPY or `yq`) never invent missing metrics or award free base points.
- **Realized Equity Beta & Black-Scholes Theta:** ETFs/TSX/crypto lacking Yahoo `beta` use `computeRealizedBetaVsSpy()` (`>=60` overlapping daily returns vs `SPY` over a 2Y window); Options Payoff Calculator uses numerical Black-Scholes implied volatility inversion + exact daily Theta.
- **Verified Ex-Dividend Calendar:** Portfolio cash-flow bars map real reported dividend frequencies anchored to verified ex-dividend months and list unconfirmed cadences separately.

### Explicitly Labeled Static / Reference / Educational Items
1. `ETF_LOOKTHROUGH_REF` (`src/backend.ts`): Published ETF fact-sheet fallback ONLY when Yahoo omits `topHoldings`/MER.
2. `MACRO_CALENDAR` (`src/backend.ts`): Official 2026–2027 FOMC / BoC / BLS release dates linked to `.gov`/`.ca` URLs.
3. `SAMPLE_HOLDINGS` (`src/index.html`): Starter sample portfolio for first-time empty state (badged with 1-click `Clear Sample Data`; prices fetched live).
4. Day Trading `6. Chart Drill`, Options `6. Practice Drill`, and `$100` Example Option Chain (`src/index.html`): Clearly labeled educational practice exercises.

## 4. API Routes (Parity Enforced Across `server.ts` & `netlify/functions/api.mts`)
- **Core:** `/health`, `/api/daily-briefing`, `/api/analyze`, `/api/history`, `/api/intraday`, `/api/search`, `/api/news`, `/api/fx`, `/api/fx-history`
- **Market & Macro:** `/api/macro`, `/api/futures`, `/api/money-flow`, `/api/world-affairs`, `/api/sector-top`, `/api/options`, `/api/holders`, `/api/peers`
- **Ideas & Signals:** `/api/rule-breakers`, `/api/multibagger`, `/api/penny-stocks`, `/api/emerging-markets`, `/api/gurus`, `/api/insider`, `/api/signal-log`, `/api/allocate`
- **Portfolio & Sync:** `/api/watchlist-scan`, `/api/portfolio-bench`, `/api/portfolio-xray`, `/api/sync`, `/api/alerts`, `/api/digest`

## 5. Frontend Workspaces & `localStorage` Keys (`src/index.html`)
- **Workspaces:** `#ws-overview` (Indices, Visual Market Heat Map, Top 5s, Finviz Pro Presets Screener + CSV, Breaking Wire), `#ws-quote` (Quant Report Card A+–F, 5-Axis Snowflake, Bull/Bear Case, Stock Battle, 1Y/3Y/5Y Time Machine, Analyst Consensus & Target Bar, 4Q Earnings Beat/Miss, Charts, Financials, Options, Insiders, News), `#ws-ideas` (Multibagger, Penny, Money Flow, World Affairs, Rule Breakers, Signal Log, Emerging, Gurus, Insiders, Allocator, Day Trader 7-Tab Academy + Pro Chart Desk TV Pro, Options 6-Tab ELI5 Academy), `#ws-macro`, `#ws-gov`, `#ws-portfolio` (X-Ray, 12-Month Dividend Forecaster, Earnings/Ex-Div Countdown, Crash Stress-Test, Canadian FIRE Calculator, CRA Room, Holdings + Tax Audit, Buy-Only Rebalancer, ETF Look-Through, Margin ACB & 30-Day Superficial Loss, Alerts & Cloud Sync).
- **Client Persistence (`localStorage`):** `mp_v27_holdings`, `mp_v27_wl`, `mp_v27_alerts`, `mp_v27_mode`, `mp_v27_cur`, `mp_v31_sync_token`, `mp_v34_margin_txns`, `mp_v35_rebalance_targets`, `mp_v35_cra_room`, `mp_v38_dt_chk`, `mp_v38_dt_journal`, `mp_v42_finnhub_key`.
- **Cloud Sync Payload (`/api/sync`):** Syncs `holdings`, `watchlist`, `alerts`, `marginTxns`, `rebalanceTargets`, `craRoom`, `dtJournal`, and `currency`.

## 6. Deployment Targets
- **Netlify (Primary, durable `Netlify Blobs (Strong)`):** `https://market-pulse-cloud.netlify.app`
- **Render (Mirror, auto-deploys from `origin/main`):** `https://market-pulse-cloud.onrender.com`
