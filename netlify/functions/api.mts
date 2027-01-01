import { timingSafeEqual } from "node:crypto";
import { getStore } from "@netlify/blobs";
import * as a from "../../src/backend.ts";

const BUILD_TAG = "v50-zero-hallucination-audit-netlify";

function initNetlifyBlobsAdapter(context: any) {
  try {
    const isProd = String(context?.deploy?.context || "production") === "production";
    const storeName = isProd ? "marketpulse-sync-prod" : "marketpulse-sync-preview";
    const store = getStore({ name: storeName, consistency: "strong" });
    const safeKey = (k: string) => String(k || "").replace(/[^A-Za-z0-9._-]/g, "_").slice(0, 240);
    a.setExternalKvAdapter({
      provider: "Netlify Blobs (Strong)",
      get: async (key: string) => {
        const res = await store.get(safeKey(key), { type: "json", consistency: "strong" });
        return res === null ? null : res;
      },
      set: async (key: string, value: any) => {
        await store.setJSON(safeKey(key), value);
      },
    });
  } catch (err) {
    console.error("Netlify Blobs init error:", err);
  }
}

function getEnv(key: string): string {
  try {
    const nEnv = (globalThis as any)?.Netlify?.env?.get;
    if (typeof nEnv === "function") {
      const v = nEnv(key);
      if (v) return String(v);
    }
  } catch {}
  try {
    if (typeof process !== "undefined" && process.env?.[key]) return String(process.env[key]);
  } catch {}
  return "";
}

function verifyCronSecret(req: Request): { ok: boolean; status: number; error?: string } {
  const expected = getEnv("CRON_SECRET").trim();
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

function getClientIp(req: Request, context?: any): string {
  if (context?.ip) return String(context.ip);
  const xff = req.headers.get("x-forwarded-for");
  if (xff) return xff.split(",")[0].trim();
  const nfIp = req.headers.get("x-nf-client-connection-ip") || req.headers.get("x-real-ip");
  if (nfIp) return nfIp.trim();
  return "unknown";
}

export default async (req: Request, context: any) => {
  initNetlifyBlobsAdapter(context);
  const u = new URL(req.url);
  const p = u.pathname;
  const q = u.searchParams;
  const f = q.get("fresh") === "1";
  const g = (k: string, d = "") => q.get(k) || d;
  const headers = {
    "Content-Type": "application/json",
    "Cache-Control": "no-store",
  };
  const j = (d: any, s = 200) => new Response(JSON.stringify(d), { status: s, headers });

  try {
    if (p === "/api/cron/run-alerts") {
      if (req.method !== "POST") return j({ error: "Method not allowed" }, 405);
      const authCheck = verifyCronSecret(req);
      if (!authCheck.ok) return j({ error: authCheck.error }, authCheck.status);
      return j(await a.handleCronRunAlerts(g("mode", "all")));
    }

    const clientIp = getClientIp(req, context);

    const routes: Record<string, () => any> = {
      "/health": () => ({
        ok: true,
        ts: Date.now(),
        build: BUILD_TAG,
        platform: "netlify",
        storage: a.getStorageStatus(),
      }),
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
    return j({ error: `Unknown endpoint: ${p}` }, 404);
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
};

export const config = {
  path: ["/api/*", "/health"],
};
