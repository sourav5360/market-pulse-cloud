import { readFileSync } from "node:fs";
import { join } from "node:path";
import { timingSafeEqual } from "node:crypto";
import * as a from "./backend";

const HTML_STR = readFileSync(join(import.meta.dir, "index.html"), "utf8");

const SVG_ICON =
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0%" stop-color="#059669"/><stop offset="100%" stop-color="#047857"/></linearGradient></defs><rect width="512" height="512" rx="112" fill="url(#g)"/><path d="M96 340 L186 250 L248 296 L380 160" fill="none" stroke="#ffffff" stroke-width="38" stroke-linecap="round" stroke-linejoin="round"/><path d="M312 160 H380 V228" fill="none" stroke="#ffffff" stroke-width="38" stroke-linecap="round" stroke-linejoin="round"/></svg>';

const MANIFEST = JSON.stringify({
  name: "MarketPulse Live",
  short_name: "MarketPulse",
  description: "Yahoo Finance-Style Institutional Analytics & Beginner-Friendly Investing Platform",
  start_url: "/",
  display: "standalone",
  background_color: "#FFFFFF",
  theme_color: "#6001D2",
  icons: [{ src: "/icon.svg", sizes: "any", type: "image/svg+xml", purpose: "any maskable" }],
});

const SW_JS =
  'self.addEventListener("install",e=>self.skipWaiting());self.addEventListener("activate",e=>e.waitUntil(self.clients.claim()));self.addEventListener("fetch",e=>{if(e.request.method==="GET"&&!e.request.url.includes("/api/"))e.respondWith(fetch(e.request).catch(()=>caches.match(e.request)));});';

const BUILD_TAG = "v59-currency-data-scoring-mobile";

function verifyCronSecret(req: Request): { ok: boolean; status: number; error?: string } {
  const expected = String(Bun.env.CRON_SECRET || "").trim();
  if (!expected) {
    return { ok: false, status: 503, error: "Cron runner not configured (CRON_SECRET missing)" };
  }
  const auth = req.headers.get("authorization") || "";
  const bearer = auth.toLowerCase().startsWith("bearer ") ? auth.slice(7).trim() : "";
  const hdr = (req.headers.get("x-cron-secret") || "").trim();
  const provided = bearer || hdr;
  if (!provided || provided.length !== expected.length) {
    return { ok: false, status: 401, error: "Unauthorized" };
  }
  try {
    const ok = timingSafeEqual(Buffer.from(provided, "utf8"), Buffer.from(expected, "utf8"));
    return ok ? { ok: true, status: 200 } : { ok: false, status: 401, error: "Unauthorized" };
  } catch {
    return { ok: false, status: 401, error: "Unauthorized" };
  }
}

function getClientIp(req: Request, server?: any): string {
  const xff = req.headers.get("x-forwarded-for");
  if (xff) return xff.split(",")[0].trim();
  const realIp = req.headers.get("x-real-ip") || req.headers.get("cf-connecting-ip");
  if (realIp) return realIp.trim();
  try {
    const addr = server?.requestIP?.(req)?.address;
    if (addr) return String(addr);
  } catch {}
  return "unknown";
}

// CORS allowlist: the app is served same-origin, so cross-origin browsers only need access from our own deployments (or local dev).
const ALLOWED_ORIGINS = new Set(["https://market-pulse-cloud.netlify.app", "https://market-pulse-cloud.onrender.com"]);
const isAllowedOrigin = (o: string) => ALLOWED_ORIGINS.has(o) || /^http:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/.test(o);

const srv = Bun.serve({
  hostname: "0.0.0.0",
  port: Number(Bun.env.PORT || 8000),
  idleTimeout: 120,
  async fetch(req) {
    const u = new URL(req.url);
    const p = u.pathname;
    const q = u.searchParams;
    const f = q.get("fresh") === "1";
    const g = (k: string, d = "") => q.get(k) || d;
    const origin = req.headers.get("origin") || "";
    const cors: Record<string, string> = isAllowedOrigin(origin)
      ? { "Access-Control-Allow-Origin": origin, Vary: "Origin" }
      : { Vary: "Origin" };
    const h = {
      ...cors,
      "Content-Type": "application/json",
      "Cache-Control": "no-store",
    };
    const j = (d: any, s = 200) => new Response(JSON.stringify(d), { status: s, headers: h });

    try {
      if (p === "/manifest.webmanifest") {
        return new Response(MANIFEST, {
          headers: { "Content-Type": "application/manifest+json", "Cache-Control": "no-store" },
        });
      }
      if (p === "/sw.js") {
        return new Response(SW_JS, {
          headers: { "Content-Type": "application/javascript", "Cache-Control": "no-store" },
        });
      }
      if (p === "/icon.svg") {
        return new Response(SVG_ICON, {
          headers: { "Content-Type": "image/svg+xml", "Cache-Control": "public, max-age=86400" },
        });
      }
      if (p === "/data/gov-signals-us.json" || p === "/data/gov-signals-ca.json" || p === "/data/ticker-map.json" || p === "/data/company-connections.json") {
        const fname = p.slice(6);
        try {
          const jsonStr = readFileSync(join(import.meta.dir, "..", "data", fname), "utf8");
          return new Response(jsonStr, {
            headers: {
              ...cors,
              "Content-Type": "application/json; charset=utf-8",
              "Cache-Control": "public, max-age=300",
            },
          });
        } catch {
          return j({ error: `Snapshot ${fname} not found` }, 404);
        }
      }

      if (p === "/api/cron/run-alerts") {
        if (req.method !== "POST") return j({ error: "Method not allowed" }, 405);
        const authCheck = verifyCronSecret(req);
        if (!authCheck.ok) return j({ error: authCheck.error }, authCheck.status);
        return j(await a.handleCronRunAlerts(g("mode", "all")));
      }

      const clientIp = getClientIp(req, srv);

      const routes: Record<string, () => any> = {
        "/health": () => ({ ok: true, ts: Date.now(), build: BUILD_TAG, storage: a.getStorageStatus() }),
        "/api/fx": () => a.handleFx(f),
        "/api/fx-history": () => a.handleFxHistory(g("date"), f),
        "/api/daily-briefing": () => a.handleDailyBriefing(f),
        "/api/macro": () => a.handleMacro(f),
        "/api/futures": () => a.handleFutures(f),
        "/api/options": () => a.handleOptions(g("symbol", "NVDA"), f),
        "/api/analyze": () => a.handleAnalyze(g("symbol", "NVDA"), g("period", "6mo"), f, true, true),
        "/api/gurus": () => a.handleGurus(f),
        "/api/insider": () => a.handleInsider(g("symbol", "NVDA"), g("mode", "all"), f),
        "/api/news": () => a.handleNews(g("symbol", "NVDA"), f),
        "/api/watchlist-scan": () => a.handleWatchlistScan(g("symbols"), f),
        "/api/sector-top": () =>
          a.handleSectorTop(
            g("exchange", "NASDAQ"),
            g("sector", "ETFS"),
            g("sort", "score"),
            g("q"),
            Number(g("limit", "0")),
            f
          ),
        "/api/emerging-markets": () =>
          a.handleEmergingMarkets(g("region", "ALL"), g("type", "ALL"), g("sort", "score"), g("q"), f),
        "/api/multibagger": () =>
          a.handleMultiBagger(g("tier", "ALL"), g("sort", "score"), g("q"), g("symbol"), f),
        "/api/penny-stocks": () =>
          a.handlePennyStocks(g("tier", "ALL"), g("cat", "ALL"), g("sort", "score"), g("q"), g("symbol"), f),
        "/api/alerts": async () =>
          a.handleAlerts(
            q.get("code"),
            req.method,
            req.method === "POST" ? await req.text() : undefined,
            g("action")
          ),
        "/api/search": () => a.handleSearch(g("q")),
        "/api/sync": async () =>
          a.handleSync(
            q.get("code"),
            req.method,
            req.method === "POST" ? await req.text() : undefined,
            clientIp
          ),
        "/api/portfolio-bench": () =>
          a.handlePortfolioBench(g("symbols"), g("weights"), g("period", "3mo"), f),
        "/api/portfolio-xray": async () =>
          a.handlePortfolioXray(req.method === "POST" ? await req.text() : undefined, f),
        "/api/digest": async () =>
          a.handleDigest(
            q.get("code"),
            req.method,
            req.method === "POST" ? await req.text() : undefined,
            g("action")
          ),
        "/api/allocate": () =>
          a.handleAllocate(
            g("amount", "5000"),
            g("horizon", "long"),
            g("risk", "balanced"),
            g("currency", "USD"),
            f,
            g("style", "balanced")
          ),
        "/api/holders": () => a.handleHolders(g("symbol", "NVDA"), f),
        "/api/peers": () => a.handlePeers(g("symbol", "NVDA"), f),
        "/api/history": () => a.handleHistory(g("symbol", "NVDA"), g("period", "1y"), f),
        "/api/signal-log": () => a.handleSignalLog(f),
        "/api/money-flow": () => a.handleMoneyFlow(f),
        "/api/intraday": () => a.handleIntraday(g("symbol", "NVDA"), g("interval", "5m"), f, g("live") === "1"),
        "/api/world-affairs": () => a.handleWorldAffairs(f),
        "/api/rule-breakers": () => a.handleRuleBreakers(f),
        "/api/motley-fool": () => a.handleMotleyFool(f),
        "/api/connections": () => a.handleCompanyConnections(g("symbol"), g("q")),
      };

      if (routes[p]) return j(await routes[p]());
      if (p.startsWith("/api/")) return j({ error: `Unknown endpoint: ${p}` }, 404);
      return new Response(HTML_STR, {
        headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" },
      });
    } catch (e: any) {
      const m = String(e?.message || "Server error");
      if (m.startsWith("RATE_LIMITED:")) return j({ error: m.slice(13) }, 429);
      if (m.startsWith("SYNC_NOT_FOUND:")) return j({ error: "Sync token invalid or unavailable." }, 404);
      if (m.startsWith("SYNC_ERROR:")) return j({ error: m.slice(11) }, 400);
      if (m.startsWith("ALERT_ERROR:")) return j({ error: m.slice(12) }, 400);
      if (m.startsWith("DIGEST_ERROR:")) return j({ error: m.slice(13) }, 400);
      if (m.startsWith("XRAY_ERROR:") || m === "Invalid portfolio X-Ray payload") return j({ error: m.startsWith("XRAY_ERROR:") ? m.slice(11) : m }, 400);
      return j({ error: m }, m.startsWith("NOT_FOUND:") || m.includes("No data") ? 404 : 500);
    }
  },
});

console.log(`MarketPulse ${BUILD_TAG} listening on ${srv.hostname}:${srv.port}`);
