# Antigravity Agent Instructions — MarketPulse Cloud

This workspace contains the complete, editable source code for the live **MarketPulse** app (`https://market-pulse-cloud-production.up.railway.app/`).

## Source Files
- **Frontend:** `src/index.html` (vanilla HTML/CSS/JS, light theme, responsive + PWA)
- **Backend:** `src/backend.ts` (TypeScript handlers for `/api/fx`, `/api/daily-briefing`, `/api/macro`, `/api/futures`, `/api/options`, `/api/analyze`, `/api/news`, `/api/watchlist-scan`, `/api/sector-top`, `/api/emerging-markets`, `/api/alerts`, `/api/search`, `/api/sync`)
- **Server:** `src/server.ts` (standalone Bun entrypoint on port `8000` / `Bun.env.PORT`)

## Live Railway Target
- `projectId`: `82fba0eb-9a98-46e0-8dd5-48c836ab307c` (`market-pulse`)
- `environmentId`: `5048b077-7ea7-48ea-82db-324112272d36` (`production`)
- `serviceId`: `de131050-db4f-4653-8078-b528ffcf3eb0` (`market-pulse-cloud`)
- Live URL: `https://market-pulse-cloud-production.up.railway.app/`

## How to Redeploy After Editing `src/index.html` or `src/backend.ts`

Currently `market-pulse-cloud` runs as a **Railway Function** (`ghcr.io/railwayapp/function-bun:1.4.4`) with the GZip+Base85 bundle stored across `MP_B1`..`MP_B4` env vars (to stay well below Railway's 40KB function-source limit).

To deploy changes:
1. Run the packager from the repo root:
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\build-railway-function.ps1 -BuildTag "v9-my-change"
   ```
2. Use `railway_mcp:set-variables` (`skipDeploys: true`) to update `MP_B1`, `MP_B2`, `MP_B3`, `MP_B4` from `dist/mp_b1.txt`..`dist/mp_b4.txt`.
3. Use `railway_mcp:update-function-source-code` (`code`) with the contents of `dist/server_railway.ts`.
4. Poll `railway_mcp:get-status` until `SUCCESS`, then verify `/health` and the live UI in the browser.

*(If the user connects this repo to Railway via GitHub using `Dockerfile`, `railway.toml` + `src/server.ts` will build and run directly without needing `build-railway-function.ps1`.)*
