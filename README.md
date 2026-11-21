# MarketPulse Cloud

Institutional-grade financial dashboard & PWA for tracking Stocks, Canadian TSX Leaders, Emerging Markets, ETFs, Dividends, Futures, Options Flow, SEC EDGAR Form 4 Insiders, Crypto, and 24/7 Price Alerts — designed with a Dual-Mode experience (**Simple Mode** for effortless plain-English investing and **Pro Mode** for full institutional analytics).

- **Live Render URL:** https://market-pulse-cloud.onrender.com/
- **GitHub Repository:** `https://github.com/sourav5360/market-pulse-cloud.git`
- **Build Version:** `v24-institutional-dual-mode`

## Project Structure

```text
market-pulse-cloud/
├── src/
│   ├── index.html      # Full frontend UI (HTML + CSS + JS, Simple/Pro Dual-Mode, Dark Slate Theme)
│   ├── backend.ts      # TypeScript API handlers (Yahoo/CBOE/FX/SEC EDGAR/Sectors/Alerts + TTL Cache)
│   └── server.ts       # Standalone Bun HTTP server (Port 8000 / $PORT)
├── Dockerfile          # Container build for Render (oven/bun:1.2-alpine)
├── render.yaml         # Render Web Service blueprint (auto-deploys on push to main)
├── package.json        # Bun scripts (start / dev)
├── AGENTS.md           # Instructions for Antigravity AI sessions
└── README.md
```

## Deploying to Render

MarketPulse Cloud is deployed exclusively on **Render** (`https://market-pulse-cloud.onrender.com/`):

1. Edit `src/index.html`, `src/backend.ts`, or `src/server.ts` in `C:\Users\sharish\.gemini\antigravity\scratch\market-pulse-cloud`.
2. Commit and push to `origin/main` (`https://github.com/sourav5360/market-pulse-cloud.git`).
3. Render automatically builds `Dockerfile` and deploys the updated container, verifying `/health`.
