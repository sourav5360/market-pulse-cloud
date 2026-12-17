# Antigravity Agent Instructions — MarketPulse Cloud

This workspace contains the complete source code for the live **MarketPulse Cloud** application, hosted on **Render** (primary) and **Netlify** (mirror) (`https://market-pulse-cloud.onrender.com/`).

## Source Files
- **Frontend:** `src/index.html` (vanilla HTML/CSS/JS, institutional dark-slate theme, Simple Mode vs. Pro Mode dual experience, responsive + PWA)
- **Backend:** `src/backend.ts` (TypeScript handlers for `/api/fx`, `/api/daily-briefing`, `/api/macro`, `/api/futures`, `/api/options`, `/api/analyze`, `/api/gurus`, `/api/insider`, `/api/news`, `/api/watchlist-scan`, `/api/sector-top`, `/api/emerging-markets`, `/api/multibagger`, `/api/penny-stocks`, `/api/alerts`, `/api/search`, `/api/sync`, `/api/portfolio-bench`, `/api/digest`, `/api/allocate`, `/api/holders` with in-memory TTL caching and stale-while-revalidating fallback)
- **Server:** `src/server.ts` (standalone Bun HTTP server entrypoint on port `8000` / `Bun.env.PORT`)

## Live Render Target
- **Live URL:** `https://market-pulse-cloud.onrender.com/`
- **Health Check:** `https://market-pulse-cloud.onrender.com/health`
- **GitHub Remote (`origin`):** `https://github.com/sourav5360/market-pulse-cloud.git` (`main` branch)
- **Render Blueprint:** `render.yaml` + `Dockerfile` (`oven/bun:1.2-alpine`)

## How to Deploy After Editing `src/index.html`, `src/backend.ts`, or `src/server.ts`

1. Update `BUILD_TAG` in `src/server.ts` and `render.yaml` if bumping the build tag.
2. Commit and push directly to GitHub `origin/main`:
   ```powershell
   git add -A
   git commit -m "feat: description of changes"
   git push origin main
   ```
3. Render automatically detects the push to `main`, builds the Docker container from `Dockerfile`, and deploys it live to `https://market-pulse-cloud.onrender.com/`.
4. Poll `https://market-pulse-cloud.onrender.com/health` until the new `build` tag is active, then verify in the browser.

## Netlify Mirror
- Netlify also deploys this repo via `netlify.toml`: build `node scripts/build-netlify.mjs`, publish `public/`, API in `netlify/functions/api.mts` (same `src/backend.ts`, Netlify Blobs persistence).
- Keep the `api.mts` route table in sync with `src/server.ts` whenever endpoints change, and verify the function bundles (esbuild, Node target) before merging.
- Merges to `main` auto-deploy to Netlify too if the site is Git-connected. `CRON_SECRET` must be set in Netlify env vars separately for the cron endpoint there.
