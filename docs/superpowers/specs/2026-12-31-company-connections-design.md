# Company Connections — Short Design

**Date:** 2026-12-31
**Status:** Approved

## Intent & Why
Give MarketPulse users a beginner-friendly **Company Connections** view where searching or selecting a public company (e.g., Tesla, Apple, Nvidia, Shopify, Royal Bank) shows its verified real-world business ecosystem in plain words: **Suppliers, Customers, Partners / Joint Ventures, Competitors, Subsidiaries, and Major Shareholders**. Clicking any connected company's ticker opens its Quote & Research page in MarketPulse.

## Goals, Non-Goals, Anti-Goals
- **Goals:**
  - Verified, real-world relationship data for at least 20 major US and Canadian companies, with source URL, source title, and verification/filing date on every connection.
  - Each connection displays company name, clickable ticker (opening Quote & Research), exchange, connection type, plain-English role/product, and source link + date.
  - Honest empty state (*"No verified data yet."*) for uncovered companies or empty categories — zero invented or guessed connections.
  - Plain-English hints (e.g., *"Supplier = company Tesla buys parts from."*) matching existing `book-hint` styling, plus an explicit *"Education only, not financial advice."* disclaimer.
  - Compact visual hub-and-spoke summary map plus grouped cards (Suppliers / Customers / Partners / Competitors / Subsidiaries / Major Shareholders) that render cleanly on mobile with zero horizontal overflow.
  - Easy-to-extend JSON data structure in `data/company-connections.json`.
- **Non-Goals:**
  - Automated scraping of unverified web sources or AI-generated speculative supply chains.
  - Changing the site's existing colour palette or breaking existing tabs (Top 5, Fundamentals, Motley Fool picks, hints).
  - Deploying to Netlify (paused until Jan 13, 2027).
- **Anti-Goals:**
  - Hallucinating a supplier, ticker, exchange, or source link.
  - Horizontal scrolling or cramped tables on mobile screens.

## Constraints
- Preserve existing CSS colour variables (`:root` in `src/index.html`) untouched.
- Every connection must have a real, verified public source URL (SEC EDGAR, SEDAR+, official investor relations / annual report, or reputable news) and a date.
- One pull request against `main` directly (never a stacked branch); merge and verify live on Render (`https://market-pulse-cloud.onrender.com/`).

## Approaches Considered
1. **Curated, source-verified JSON dataset (`data/company-connections.json`) served via `/data/company-connections.json` + `/api/connections` (Chosen):**
   - *Pros:* Zero hallucination risk; every relationship is audited with a real source URL and date; instant load; trivial to extend by adding a company object; matches existing `data/gov-signals-*.json` pattern in `src/server.ts`, `Dockerfile`, and `scripts/build-netlify.mjs`.
   - *Cons:* Coverage is bounded to verified companies until more are added (explicitly desired: honest *"No verified data yet."* for uncovered tickers).
2. **Live scraping / third-party API lookup on demand (Rejected):**
   - *Trade-off:* Free public APIs do not provide structured, verified supply-chain/customer/partner graphs with filing citations, creating high risk of broken scrapes or hallucinated relationships.

## UI & Integration Decisions
- **Top-level workspace:** Add a **Company Connections** tab (`data-ws="connections"`, `#ws-connections`) with search input (matching ticker, company name, or alias, e.g., `TSLA` / `Tesla`, `RY.TO` / `Royal Bank`), quick-pick chips grouped by US & Canada, a plain-English `book-hint` + legend, a compact responsive visual connection map (SVG/CSS hub-and-spoke summary), and grouped cards per relationship category.
- **Quote & Research integration:** Add a **Connections** sub-tab (`data-sub="connections"`, `#sub-connections`) inside Quote & Research reusing the same renderer for the active `st.sym`.
- **Ticker navigation:** Clicking any connected public ticker calls `loadQuote(ticker)` to open its Quote & Research page in MarketPulse. Private/non-listed entities (if ever included) or non-Yahoo symbols are clearly labeled without broken links; all listed connections use Yahoo-compatible tickers (e.g., `RY.TO`, `SHOP.TO`, `TSM`, `6752.T`).
- **Verification:** Automated data-integrity test suite + local Bun server test + live verification on Render after PR merge to `main` (checking Tesla, Apple, and a Canadian company such as Shopify or Royal Bank, ticker clicks, source links, mobile layout, and existing sections).
