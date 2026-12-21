#!/usr/bin/env bun
/**
 * MarketPulse Zero-Token Automated Auditor
 * Run: bun run scripts/audit-quick.mjs [--live https://market-pulse-cloud.netlify.app]
 * Prints a compact (<40 lines) integrity, parity, security, and line-index report
 * so any human or AI auditor can inspect the entire project without reading 17,000+ lines.
 */
import { readFileSync, existsSync } from "fs";
import { resolve } from "path";

const root = resolve(import.meta.dir, "..");
const read = (rel) => readFileSync(resolve(root, rel), "utf8");

const html = read("src/index.html");
const backend = read("src/backend.ts");
const server = read("src/server.ts");
const netlifyApi = read("netlify/functions/api.mts");
const renderYaml = read("render.yaml");

const issues = [];

// 1. Build tag parity
const srvTag = server.match(/BUILD_TAG\s*=\s*"([^"]+)"/)?.[1] || "MISSING";
const netTag = netlifyApi.match(/BUILD_TAG\s*=\s*"([^"]+)"/)?.[1] || "MISSING";
const renTag = renderYaml.match(/BUILD_TAG[\r\n]+\s+value:\s*(\S+)/)?.[1] || "MISSING";
if (srvTag !== renTag || !netTag.startsWith(srvTag)) {
  issues.push(`BUILD_TAG mismatch: server=${srvTag}, netlify=${netTag}, render=${renTag}`);
}

// 2. API route parity between Bun server.ts and Netlify api.mts
const extractRoutes = (src) =>
  Array.from(new Set((src.match(/"\/api\/[a-z0-9/-]+"/g) || []).map((s) => s.slice(1, -1)))).sort();
const srvRoutes = extractRoutes(server);
const netRoutes = extractRoutes(netlifyApi);
const missingInNetlify = srvRoutes.filter((r) => !netRoutes.includes(r));
const missingInServer = netRoutes.filter((r) => !srvRoutes.includes(r));
if (missingInNetlify.length) issues.push(`Routes missing in Netlify api.mts: ${missingInNetlify.join(", ")}`);
if (missingInServer.length) issues.push(`Routes missing in server.ts: ${missingInServer.join(", ")}`);

// 3. Inline JS syntax check
let jsOk = false;
const mScript = html.match(/<script>([\s\S]*?)<\/script>\s*<\/body>/);
if (mScript) {
  try {
    new Function(mScript[1]);
    jsOk = true;
  } catch (e) {
    issues.push(`Inline JS syntax error: ${e.message}`);
  }
} else {
  issues.push("Inline <script> block not found in src/index.html");
}

// 4. Zero-emoji check
const emojiRe = /[\u{1F300}-\u{1FAFF}\u{2600}-\u{26FF}\u{2700}-\u{27BF}]/gu;
const htmlEmojis = (html.match(emojiRe) || []).length;
const backEmojis = (backend.match(emojiRe) || []).length;
if (htmlEmojis > 0) issues.push(`Found ${htmlEmojis} emoji(s) in src/index.html`);
if (backEmojis > 0) issues.push(`Found ${backEmojis} emoji(s) in src/backend.ts`);

// 5. Data honesty & secret safety checks
const govFetch = existsSync(resolve(root, "scripts/fetch-gov-signals.mjs")) ? read("scripts/fetch-gov-signals.mjs") : "";
const backRandom = (backend.match(/Math\.random\(/g) || []).length;
const htmlRandom = (html.match(/Math\.random\(/g) || []).length;
const govRandom = (govFetch.match(/Math\.random\(/g) || []).length;
if (backRandom > 0) issues.push(`Found ${backRandom} Math.random() call(s) in src/backend.ts`);
if (htmlRandom > 0) issues.push(`Found ${htmlRandom} Math.random() call(s) in src/index.html`);
if (govRandom > 0) issues.push(`Found ${govRandom} Math.random() call(s) in scripts/fetch-gov-signals.mjs`);
const hasSampleHoldings = /\bSAMPLE_HOLDINGS\b/.test(html);
const hasStaticEtfWeights = /\bETF_LOOKTHROUGH_REF\b/.test(backend) || /\bCA_WRAPPER_US_WEIGHTS\b/.test(html);
if (hasSampleHoldings) issues.push("Auto-seeded SAMPLE_HOLDINGS found in src/index.html");
if (hasStaticEtfWeights) issues.push("Hardcoded ETF weight lookup table found (ETF_LOOKTHROUGH_REF or CA_WRAPPER_US_WEIGHTS)");
const secretLeak = /(sk-[a-zA-Z0-9]{20,}|ghp_[a-zA-Z0-9]{20,}|AIza[0-9A-Za-z_-]{30,})/.test(html + backend);
if (secretLeak) issues.push("Potential hardcoded API secret detected");

// 5b. Public-repo hygiene: no wildcard CORS, runtime persist file must be git-ignored
if (/Access-Control-Allow-Origin"\s*:\s*"\*"/.test(server)) issues.push('Wildcard CORS ("*") found in src/server.ts');
const gitignore = existsSync(resolve(root, ".gitignore")) ? read(".gitignore") : "";
if (!/data\/mp_persist\.json/.test(gitignore)) issues.push("data/mp_persist.json is not in .gitignore (would leak Cloud Sync codes)");

// 5c. Real-data honesty checks (no invented FX/SPY/VIX/Theta/dividend fallbacks or static P/E seeds)
const fundBlock = backend.match(/const FUNDAMENTALS_DB[\s\S]*?\n\};/)?.[0] || "";
const staticFundNums = /(pe|beta|target_mean|cagr_5y|dividend_yield_pct)\s*:\s*\d/.test(fundBlock);
const fxFallback = /\?\?\s*1\.(39|42)\b|\|\|\s*1\.(39|42)\b/.test(html + backend);
const spyFallback = /\[\s*"AAPL",\s*"MSFT",\s*"NVDA",\s*"AMZN",\s*"GOOGL",\s*"META"\s*\][\s\S]{0,120}\b(12|35)\b/.test(backend);
const vixFallback = /fMap\["\^VIX"\]\s*\|\|\s*\{\s*price\s*:/.test(backend);
const thetaHeuristic = /prem\s*\*\s*mult\s*\*\s*0\.45/.test(html);
const divModuloFake = /const\s+cycle\s*=\s*idx\s*%\s*3/.test(html);
const sriOk = /chart\.umd\.min\.js[^>]*integrity="sha384-/.test(html);
const bucketOver100 = /REB_BUCKETS\.forEach\(\(b\)\s*=>\s*\{\s*r\.bucketWeights\[b\]\s*=\s*25/.test(html);
const corrNullZero = /corrEl\.innerHTML[\s\S]{0,400}\$\{Number\(v\)\.toFixed\(2\)\}/.test(html);
const badErrorParity = !/ALERT_ERROR:/.test(server) || !/ALERT_ERROR:/.test(netlifyApi);
if (staticFundNums) issues.push("Static numeric P/E/beta/target/CAGR/yield found inside FUNDAMENTALS_DB");
if (fxFallback) issues.push("Static FX rate fallback (1.39/1.42) found in source");
if (spyFallback) issues.push("Hardcoded SPY benchmark fallback found in Rule Breakers");
if (vixFallback) issues.push("Hardcoded VIX fallback found in handleFutures");
if (thetaHeuristic) issues.push("Fake linear Theta heuristic (prem*mult*0.45) found in Options Calculator");
if (divModuloFake) issues.push("Artificial modulo-3 dividend month distribution found in Portfolio");
if (!sriOk) issues.push("Chart.js script tag missing SHA-384 integrity attribute");
if (bucketOver100) issues.push("Bucket equal-weight assigns 25% to all 6 buckets (150% bug)");
if (corrNullZero) issues.push("Correlation matrix formats null overlap with Number(v).toFixed(2) -> 0.00");
if (badErrorParity) issues.push("server.ts or netlify api.mts missing ALERT_ERROR 400 mapping");
const honestyOk = !(staticFundNums || fxFallback || spyFallback || vixFallback || thetaHeuristic || divModuloFake || !sriOk || bucketOver100 || corrNullZero || badErrorParity);

// 6. ELI5 dictionary count & Gov Signals JSON freshness
const eli5Block = html.match(/const ELI5_DICTIONARY = \{([\s\S]*?)\n    \};/)?.[1] || "";
const eli5Count = (eli5Block.match(/^\s+[a-z0-9_]+:\s*\{/gm) || []).length;
const usGovOk = existsSync(resolve(root, "data/gov-signals-us.json"));
const caGovOk = existsSync(resolve(root, "data/gov-signals-ca.json"));
if (!usGovOk || !caGovOk) issues.push("Missing static Gov Signals JSON data file(s)");

// 7. Key handler line index in src/backend.ts
const handlers = {};
backend.split(/\r?\n/).forEach((line, idx) => {
  const m = line.match(/^async function (handle[A-Za-z0-9_]+)\(/);
  if (m) handlers[m[1]] = idx + 1;
});

const report = {
  status: issues.length === 0 ? "PASS" : "FAIL",
  build_tags: { server: srvTag, netlify: netTag, render: renTag },
  lines: { index_html: html.split(/\r?\n/).length, backend_ts: backend.split(/\r?\n/).length },
  checks: {
    js_syntax: jsOk,
    html_emojis: htmlEmojis,
    backend_emojis: backEmojis,
    backend_math_random: backRandom,
    secret_leak: secretLeak,
    real_data_honesty: honestyOk,
    route_count: srvRoutes.length,
    route_parity_ok: missingInNetlify.length === 0 && missingInServer.length === 0,
    eli5_terms: eli5Count,
    gov_json_present: usGovOk && caGovOk,
  },
  issues,
  backend_handler_lines: handlers,
};

// Optional live ping: --live https://market-pulse-cloud.netlify.app
const liveIdx = process.argv.indexOf("--live");
if (liveIdx !== -1 && process.argv[liveIdx + 1]) {
  const base = process.argv[liveIdx + 1].replace(/\/+$/, "");
  const probes = ["/health", "/api/daily-briefing", "/api/intraday?symbol=NVDA&interval=5m", "/api/world-affairs", "/api/rule-breakers"];
  const live = {};
  for (const p of probes) {
    try {
      const r = await fetch(base + p, { signal: AbortSignal.timeout(15000) });
      live[p] = r.status;
    } catch (e) {
      live[p] = `ERR:${e.message}`;
    }
  }
  report.live_probe = { host: base, results: live };
}

console.log(JSON.stringify(report, null, 2));
process.exit(issues.length === 0 ? 0 : 1);
