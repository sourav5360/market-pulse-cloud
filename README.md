# MarketPulse Cloud

Live web app & PWA for tracking Stocks, Emerging Markets, ETFs, Dividends, Futures, Options, Crypto, Buy Zones, and 24/7 Price Alerts.

- **Live URL:** https://market-pulse-cloud-production.up.railway.app/
- **Railway Project:** `market-pulse` (`82fba0eb-9a98-46e0-8dd5-48c836ab307c`)
- **Railway Service:** `market-pulse-cloud` (`de131050-db4f-4653-8078-b528ffcf3eb0`)
- **Environment:** `production` (`5048b077-7ea7-48ea-82db-324112272d36`)

## Project Structure

```text
market-pulse-cloud/
├── src/
│   ├── index.html      # Full frontend UI (HTML + CSS + JS)
│   ├── backend.ts      # TypeScript API handlers (Yahoo/CBOE/FX/Sectors/Emerging Markets/Alerts)
│   └── server.ts       # Standalone Bun HTTP server (for local run or Docker/GitHub deploy)
├── scripts/
│   └── build-railway-function.ps1  # Packs src/ into dist/mp_b1..4.txt + dist/server_railway.ts
├── Dockerfile          # Container build for standard Railway/Docker deployments
├── railway.toml        # Railway Docker deploy config
├── package.json        # Bun scripts (start / dev)
├── AGENTS.md           # Instructions for Antigravity AI sessions
└── README.md
```

## Editing & Deploying from Antigravity

### Option A: Open in Antigravity on this PC
1. In Antigravity, open `C:\Users\sharish\.gemini\antigravity\scratch\market-pulse-cloud` as your workspace.
2. Ask Antigravity to make any change to `src/index.html` or `src/backend.ts`.
3. Antigravity runs `.\scripts\build-railway-function.ps1` and updates Railway via `railway_mcp`.

### Option B: Access from ANY Computer (via GitHub + Free Render Hosting)
1. Clone `https://github.com/sourav5360/market-pulse-cloud.git` and open it in Antigravity on any machine.
2. Deploy for free on **Render** (auto-deploys on every push to `main` using `render.yaml` + `Dockerfile`):
   https://render.com/deploy?repo=https://github.com/sourav5360/market-pulse-cloud
