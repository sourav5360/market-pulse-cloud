/**
 * Standalone stateless MarketPulse alert & digest worker.
 * Suitable for Render Cron Jobs, GitHub Actions, or any external scheduler.
 *
 * Usage:
 *   Mode 1 (Direct in-process against Upstash Redis / local store):
 *     bun run scripts/run-alerts-worker.ts [alerts|digest|all]
 *
 *   Mode 2 (Remote HTTP trigger against deployed Render web service):
 *     MARKETPULSE_BASE_URL=https://market-pulse-cloud.onrender.com \
 *     CRON_SECRET=... \
 *     bun run scripts/run-alerts-worker.ts [alerts|digest|all] --remote
 */
import { handleCronRunAlerts } from "../src/backend";

const mode = (Bun.argv[2] && !Bun.argv[2].startsWith("--") ? Bun.argv[2] : "all").toLowerCase();
const useRemote = Bun.argv.includes("--remote") || Boolean(Bun.env.MARKETPULSE_REMOTE_CRON === "1");

async function main() {
  if (useRemote) {
    const baseUrl = (Bun.env.MARKETPULSE_BASE_URL || "https://market-pulse-cloud.onrender.com").replace(/\/+$/, "");
    const secret = Bun.env.CRON_SECRET || "";
    if (!secret) {
      console.error("ERROR: CRON_SECRET is required when running in --remote mode.");
      process.exit(1);
    }
    const res = await fetch(`${baseUrl}/api/cron/run-alerts?mode=${encodeURIComponent(mode)}`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${secret}`,
        "Content-Type": "application/json",
      },
      signal: AbortSignal.timeout(45_000),
    });
    const text = await res.text();
    if (!res.ok) {
      console.error(`Remote cron failed (${res.status}): ${text}`);
      process.exit(1);
    }
    console.log("Remote cron result:", text);
    return;
  }

  const result = await handleCronRunAlerts(mode);
  console.log(JSON.stringify(result, null, 2));
}

main().catch((err) => {
  console.error("Alert worker error:", err?.message || err);
  process.exit(1);
});
