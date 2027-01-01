# Company Connections Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a verified, beginner-friendly **Company Connections** workspace and Quote & Research sub-tab to MarketPulse showing Suppliers, Customers, Partners/JVs, Competitors, Subsidiaries, and Major Shareholders for 20+ major US and Canadian companies with clickable tickers and real public source citations.

**Architecture:** A curated, audited JSON dataset (`data/company-connections.json`) is served via `/data/company-connections.json` and `/api/connections` (in `src/backend.ts`, `src/server.ts`, and `netlify/functions/api.mts`). The frontend (`src/index.html`) adds a top-level **Company Connections** workspace (`#ws-connections`) and a matching Quote & Research sub-tab (`#sub-connections`) that render a compact visual connection map and mobile-friendly grouped cards using existing CSS variables and `loadQuote(sym)` ticker navigation.

**Tech Stack:** Bun (`bun:test`, `Bun.serve`), TypeScript (`src/backend.ts`, `src/server.ts`), Vanilla HTML/CSS/JS (`src/index.html`), JSON data snapshots (`data/`).

**Spec:** [docs/superpowers/specs/2026-12-31-company-connections-design.md](../specs/2026-12-31-company-connections-design.md)

## Global Constraints

- **No hallucinations:** Every connection must be backed by a real, verified public source (SEC EDGAR filing, SEDAR+/official Annual Report, official IR release, or reputable news) with `source_url` (`https://...`), `source_name`, and `source_date`.
- **Honest empty state:** Uncovered companies or empty categories must display `"No verified data yet."` — never invent or guess coverage.
- **Minimum coverage:** At least 20 major US and Canadian companies (including Tesla, Apple, Nvidia, Shopify, Royal Bank of Canada, and 15+ more).
- **UI colours untouched:** Use only existing `:root` CSS variables (`--bg`, `--surface`, `--border`, `--text`, `--muted`, `--indigo`, `--indigo-soft`, `--blue`, `--green`, `--green-bg`, `--amber`, `--amber-bg`, `--red`, `--red-bg`) and existing `.card` / `.pill` / `.book-hint` classes.
- **Mobile-first layout:** Zero horizontal scrolling on phone viewports (`375px` width).
- **Educational disclaimer & hints:** Include plain-English relationship hints (e.g., `"Supplier = company Tesla buys parts from."`) and `"Education only, not financial advice."`.
- **Single PR against `main`:** Branch `feat/company-connections` off `main`, open one PR against `main`, merge, and verify live on Render (`https://market-pulse-cloud.onrender.com/`). Do not claim Netlify is updated (paused until Jan 13, 2027).

## Review Focus

1. **Dual-listed US/CA ticker aliases:** Searching `RY` or `Royal Bank` must resolve to `RY.TO`, and `SHOP` or `Shopify` to `SHOP.TO`, rather than returning "No verified data yet." -> Tested in Task 1 & Task 2.
2. **Uncovered or invalid ticker input:** Searching an unknown ticker (e.g., `ZZZZZ`) or XSS-like string (`<script>`) must safely escape output and show `"No verified data yet."` -> Tested in Task 2 & Task 3.
3. **Private / non-listed entities vs. clickable public tickers:** Public connections must have clickable tickers calling `loadQuote(ticker)` with Yahoo-compatible symbols; private or wholly-owned subsidiaries without a standalone ticker must display a non-clickable `"Private / Wholly owned"` badge rather than a broken quote link -> Tested in Task 1 & Task 3.
4. **Source link safety & date format:** Every `source_url` must be `https://` (reject `javascript:` or empty URLs) and open with `target="_blank" rel="noopener noreferrer"`, accompanied by a real `source_date` -> Tested in Task 1 & Task 3.
5. **Mobile overflow & existing sections regression:** At `375px` viewport width, `document.documentElement.scrollWidth <= window.innerWidth`, and existing sections (Top 5, Fundamentals, Motley Fool picks, `book-hint` callouts) continue to load cleanly -> Verified in Task 4.

---

### Task 1: Curated, Source-Verified Dataset & Schema Tests

**Files:**
- Create: `data/company-connections.json`
- Create: `tests/company-connections.test.ts`

**Interfaces:**
- Produces: `data/company-connections.json` with top-level shape:
  ```ts
  type ConnectionType = "supplier" | "customer" | "partner" | "competitor" | "subsidiary" | "shareholder";
  interface ConnectionEntry {
    name: string;
    ticker: string | null; // Yahoo-compatible ticker (e.g. "TSM", "6752.T", "RY.TO") or null if private/wholly-owned
    exchange: string;      // e.g. "NYSE", "NASDAQ", "TSX", "TSE", "KRX", "Private"
    type: ConnectionType;
    role: string;          // Plain-English description of what it supplies/buys/does
    source_name: string;
    source_url: string;    // Verified https:// URL
    source_date: string;   // YYYY-MM-DD or YYYY-MM
  }
  interface CompanyConnectionsRecord {
    symbol: string;        // Canonical MarketPulse ticker (e.g. "TSLA", "RY.TO")
    aliases: string[];     // Dual-listed tickers & common names (e.g. ["RY", "RBC", "Royal Bank"])
    name: string;
    exchange: string;
    country: "US" | "CA";
    sector: string;
    summary: string;
    last_verified: string; // YYYY-MM-DD
    connections: ConnectionEntry[];
  }
  ```

- [ ] **Step 1: Write failing dataset integrity tests in `tests/company-connections.test.ts`**

Assertions to include:
- File `data/company-connections.json` exists and parses as valid JSON with `version`, `updated_at`, `disclaimer`, and `companies` array.
- `companies.length >= 20`, with at least 12 `country === "US"` and at least 7 `country === "CA"` companies.
- Required anchor companies exist: `TSLA`, `AAPL`, `NVDA`, `SHOP.TO`, `RY.TO`.
- Every company has non-empty `symbol`, `name`, `exchange`, `country`, `sector`, `summary`, `last_verified`, and `connections.length >= 4`.
- Every connection has valid `type` in `["supplier", "customer", "partner", "competitor", "subsidiary", "shareholder"]`, non-empty `name`, `exchange`, `role`, `source_name`, `source_url` matching `/^https:\/\//`, and `source_date` matching `/^\d{4}-\d{2}(-\d{2})?$/`.
- No duplicate `(name, type)` pairs within a company.
- Public connections (`exchange !== "Private"`) have non-empty `ticker`; `exchange === "Private"` has `ticker === null`.

- [ ] **Step 2: Run test to verify it fails**

Run: `bun test tests/company-connections.test.ts`
Expected: FAIL (file `data/company-connections.json` not found).

- [ ] **Step 3: Research & author verified `data/company-connections.json`**

Use web search (`google_search`) as needed to verify real SEC EDGAR 10-K/DEF 14A/annual report URLs, SEDAR+/investor-relations annual report URLs, and reputable press-release/news URLs + dates for 22 major US & Canadian companies:
- **US (14):** `TSLA`, `AAPL`, `NVDA`, `MSFT`, `AMZN`, `GOOGL`, `META`, `AMD`, `AVGO`, `WMT`, `COST`, `BA`, `F`, `LLY`
- **Canada (8):** `SHOP.TO`, `RY.TO`, `TD.TO`, `ENB.TO`, `CNR.TO`, `BN.TO`, `BMO.TO`, `CSU.TO`

Write `data/company-connections.json` with verified, real-world connections only.

- [ ] **Step 4: Run test to verify it passes**

Run: `bun test tests/company-connections.test.ts`
Expected: PASS (all dataset integrity checks green).

- [ ] **Step 5: Commit**

```bash
git add data/company-connections.json tests/company-connections.test.ts
git commit -m "feat: add verified company connections dataset and schema tests"
```

---

### Task 2: Backend Handler, API Routes & Build Sync

**Files:**
- Modify: `src/backend.ts` (add `handleCompanyConnections`)
- Modify: `src/server.ts` (serve `/data/company-connections.json`, wire `/api/connections`, bump `BUILD_TAG` to `v57-company-connections`)
- Modify: `netlify/functions/api.mts` (wire `/api/connections` to stay in sync with `src/server.ts`)
- Modify: `scripts/build-netlify.mjs` (copy `company-connections.json` to `public/data/`)
- Modify: `render.yaml` (bump `BUILD_TAG` to `v57-company-connections`)
- Modify: `tests/company-connections.test.ts` (add handler tests)

**Interfaces:**
- Consumes: `data/company-connections.json` from Task 1.
- Produces: `handleCompanyConnections(symbol?: string, q?: string)` exported from `src/backend.ts`, returning:
  - When `symbol` provided and found (exact symbol, alias, or case-insensitive company name match): `{ found: true, company, directory, disclaimer, updated_at }`
  - When `symbol` provided and NOT found: `{ found: false, symbol, message: "No verified data yet.", suggestions, directory, disclaimer, updated_at }`
  - When neither `symbol` nor `q` provided (or `q` search): `{ found: true, directory, matches, disclaimer, updated_at }`

- [ ] **Step 1: Add failing backend handler tests to `tests/company-connections.test.ts`**

Test cases:
- `handleCompanyConnections("TSLA")` returns `found: true`, `company.symbol === "TSLA"`, with verified suppliers/competitors/shareholders.
- `handleCompanyConnections("RY")` and `handleCompanyConnections("Royal Bank")` resolve to `company.symbol === "RY.TO"`.
- `handleCompanyConnections("SHOP")` and `handleCompanyConnections("Shopify")` resolve to `company.symbol === "SHOP.TO"`.
- `handleCompanyConnections("ZZZZZ")` returns `found: false` and `message === "No verified data yet."`.
- `handleCompanyConnections("", "tesla")` returns matching directory entry for `TSLA`.

- [ ] **Step 2: Run test to verify it fails**

Run: `bun test tests/company-connections.test.ts`
Expected: FAIL (`handleCompanyConnections` is not exported).

- [ ] **Step 3: Implement `handleCompanyConnections` in `src/backend.ts` and wire routes**

- Load `data/company-connections.json` lazily with in-memory caching (resolving relative to `import.meta.dir` / `process.cwd()` so both Bun server and Netlify bundle work).
- Export `handleCompanyConnections(symbol = "", q = "")` in `src/backend.ts`.
- Add `/data/company-connections.json` static route and `/api/connections` route in `src/server.ts`, plus bump `BUILD_TAG` to `v57-company-connections` in `src/server.ts` and `render.yaml`.
- Add `/api/connections` to `netlify/functions/api.mts` and add `company-connections.json` to `scripts/build-netlify.mjs`.

- [ ] **Step 4: Run tests and Netlify build script**

Run: `bun test tests/company-connections.test.ts && node scripts/build-netlify.mjs`
Expected: All tests PASS and `public/data/company-connections.json` is copied cleanly.

- [ ] **Step 5: Commit**

```bash
git add src/backend.ts src/server.ts netlify/functions/api.mts scripts/build-netlify.mjs render.yaml tests/company-connections.test.ts
git commit -m "feat: add /api/connections endpoint and serve company-connections dataset"
```

---

### Task 3: Frontend UI — Company Connections Workspace & Quote Sub-Tab

**Files:**
- Modify: `src/index.html`

**Interfaces:**
- Consumes: `/api/connections` (or `/data/company-connections.json`), existing `loadQuote(sym)`, `switchWorkspace(ws)`, `switchSubTab(sub)`, `esc(s)`, existing CSS variables in `:root`.
- Produces:
  - Top-level nav button `<button class="nav-tab" data-ws="connections" type="button">Company Connections</button>`
  - Workspace panel `<section id="ws-connections" class="ws-panel">`
  - Quote & Research sub-tab button `<button class="yf-sub-btn" data-sub="connections" type="button">Company Connections</button>` and `<div id="sub-connections" class="sub-panel">`
  - JS functions: `loadConnectionsDirectory()`, `selectConnectionsCompany(query)`, `renderConnectionsView(containerEl, data, opts)`, `renderSubConnections()`

- [ ] **Step 1: Add responsive CSS for Company Connections in `src/index.html`**

Use ONLY existing `:root` CSS variables. Include:
- `.conn-search-row`, `.conn-chip-group`, `.conn-chip` (active state uses `var(--indigo-soft)` / `var(--indigo)`).
- `.conn-glossary` (compact plain-English hints strip).
- `.conn-map` (responsive visual hub-and-spoke summary: centered selected-company hub card + clean 2x3 / 1-col mobile spoke cards showing category counts & top tickers).
- `.conn-group-grid` (responsive card grid: 2 columns desktop, 1 column on mobile `<= 640px`, `min-width: 0`, `overflow-wrap: anywhere` so zero horizontal overflow).
- `.conn-card`, `.conn-ticker-btn`, `.conn-source-link`.

- [ ] **Step 2: Add HTML markup for `#ws-connections` and `#sub-connections` in `src/index.html`**

- Add `Company Connections` button to `.nav-inner` (preserving existing tabs).
- Add `#ws-connections` panel with:
  - `book-hint` callout (`data-hint-id="connections-fisher-lynch"`) with plain-English guidance + `"Education only, not financial advice."`
  - Search input + Search button + live quick-filter dropdown/chips for US & Canadian covered companies.
  - Plain-English relationship glossary (e.g. `"Supplier = company it buys parts from"`).
  - Container `#conn-workspace-body` for the visual map, category filter pills, and grouped connection cards.
- Add `Company Connections` sub-tab button to `.yf-left` in `#ws-quote` (visible in both Simple and Pro modes so beginners can discover it immediately) and `<div id="sub-connections" class="sub-panel"></div>`.

- [ ] **Step 3: Implement JS logic in `src/index.html`**

- Wire `switchWorkspace("connections")` -> `initConnectionsWorkspace()` (defaults to `TSLA` on first open if none selected).
- Wire `switchSubTab("connections")` -> `renderSubConnections()` (renders connections for active `st.sym`, or honest `"No verified data yet."` if `st.sym` is not covered, with a button to browse covered companies in `#ws-connections`).
- Render visual hub-and-spoke map + category filter pills + grouped cards (Suppliers, Customers, Partners / Joint Ventures, Competitors, Subsidiaries, Major Shareholders).
- Every public ticker renders as a button with `data-open-sym="${esc(c.ticker)}"` (existing delegated click handler calls `loadQuote(sym)` and opens Quote & Research).
- Every connection shows: company name, ticker + exchange badge, connection type badge, plain-English role/product, and source link (`target="_blank" rel="noopener noreferrer"`) + date.
- Unknown ticker search renders an honest `"No verified data yet."` card with quick-pick buttons for covered companies.
- Add explicit `"Education only, not financial advice."` footer note inside the section.

- [ ] **Step 4: Run local Bun server & smoke test**

Run: `bun test` and start `bun run src/server.ts` locally to verify `/`, `/health`, `/api/connections?symbol=TSLA`, `/api/connections?symbol=AAPL`, `/api/connections?symbol=RY.TO`, `/api/connections?symbol=SHOP.TO`, and `/api/connections?symbol=UNKNOWN`.

- [ ] **Step 5: Commit**

```bash
git add src/index.html
git commit -m "feat: add Company Connections workspace and Quote sub-tab UI"
```

---

### Task 4: Browser Verification, PR Against `main`, Merge & Live Render Verification

**Files:**
- None (verification & deployment)

- [ ] **Step 1: Verify locally in browser (desktop & 375px mobile)**

Check:
- Search Tesla (`TSLA`), Apple (`AAPL`), Shopify (`SHOP.TO`), Royal Bank (`RY.TO`), and an unknown ticker (`ZZZZZ`).
- Click a supplier ticker (e.g., `TSM` or `6752.T`) and confirm it opens Quote & Research.
- Confirm source links have valid `https://` URLs and dates.
- Confirm mobile (`375px`) has zero horizontal overflow (`scrollWidth <= innerWidth`).
- Confirm existing sections (Top 5, Investing Fundamentals, Motley Fool picks, `book-hint` callouts) still render cleanly.

- [ ] **Step 2: Push `feat/company-connections` and open a single PR against `main`**

```bash
git push -u origin feat/company-connections
gh pr create --base main --head feat/company-connections --title "feat: add Company Connections section with verified US & Canadian supply-chain data" --body "..."
```

- [ ] **Step 3: Merge PR into `main` and wait for Render deploy**

```bash
gh pr merge --squash --delete-branch
```
Poll `https://market-pulse-cloud.onrender.com/health` until `build === "v57-company-connections"`.

- [ ] **Step 4: Verify live on Render (`https://market-pulse-cloud.onrender.com/`)**

Using the browser subagent on `https://market-pulse-cloud.onrender.com/`:
- Search Tesla, Apple, and a Canadian company (Shopify and/or Royal Bank).
- Click connected tickers and confirm Quote & Research loads.
- Verify source links and dates are present and valid.
- Verify mobile layout (`375px`) has zero horizontal overflow.
- Verify existing sections (Top 5, Fundamentals, Motley Fool picks, hints) still work.
- Report live verification evidence clearly (noting Netlify is paused until Jan 13, 2027 and not claimed updated).
