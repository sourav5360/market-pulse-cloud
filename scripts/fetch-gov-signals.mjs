/**
 * MarketPulse — Government Money Signals Ingestion & Normalization Pipeline
 *
 * Fetches recent US (USAspending.gov API v2 + optional SAM.gov hook) and
 * Canadian (Open Government Canada / CanadaBuys CKAN API + optional ProcureData REST API)
 * contracts, grants, and loans; matches recipients against data/ticker-map.json;
 * computes rule-based Signal Strength (High / Medium / Watch); and writes:
 *   - data/gov-signals-us.json
 *   - data/gov-signals-ca.json
 *
 * Error-handling guarantee: if an upstream API fails or returns zero valid records,
 * the previous valid JSON file is preserved untouched.
 */

import { readFileSync, writeFileSync, existsSync, mkdirSync } from "node:fs";
import { createHash } from "node:crypto";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..");
const DATA_DIR = join(ROOT, "data");
mkdirSync(DATA_DIR, { recursive: true });

const LOOKBACK_DAYS = Math.max(30, Number(process.env.GOV_LOOKBACK_DAYS || 90));
const US_MIN_USD = Math.max(100_000, Number(process.env.GOV_US_MIN_USD || 10_000_000));
const CA_MIN_CAD = Math.max(25_000, Number(process.env.GOV_CA_MIN_CAD || 1_000_000));
const SAM_GOV_API_KEY = String(process.env.SAM_GOV_API_KEY || "").trim();
const PROCUREDATA_API_KEY = String(process.env.PROCUREDATA_API_KEY || "").trim();

const TODAY = new Date();
const END_DATE = TODAY.toISOString().slice(0, 10);
const START_DATE = new Date(TODAY.getTime() - LOOKBACK_DAYS * 86_400_000).toISOString().slice(0, 10);

const TICKER_MAP = JSON.parse(readFileSync(join(DATA_DIR, "ticker-map.json"), "utf8"));
const COMPANIES = Array.isArray(TICKER_MAP?.companies) ? TICKER_MAP.companies : [];

function normName(s) {
  return String(s || "")
    .toUpperCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/[^A-Z0-9&\s]/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

// Pre-index ticker map for fast, accurate UEI + alias matching
const UEI_INDEX = new Map();
const ALIAS_RULES = [];
for (const c of COMPANIES) {
  for (const u of c.ueis || []) {
    if (u) UEI_INDEX.set(String(u).toUpperCase().trim(), c);
  }
  const aliasSet = new Set([c.name, ...(c.aliases || [])]);
  for (const rawAlias of aliasSet) {
    const clean = normName(rawAlias);
    if (clean.length >= 4) {
      ALIAS_RULES.push({ alias: clean, company: c });
    }
  }
}
// Match longer, more specific subsidiary aliases first
ALIAS_RULES.sort((a, b) => b.alias.length - a.alias.length);

function matchPublicCompany(recipientName, uei = "") {
  const cleanUei = String(uei || "").toUpperCase().trim();
  if (cleanUei && UEI_INDEX.has(cleanUei)) {
    const c = UEI_INDEX.get(cleanUei);
    return { is_public: true, ticker: c.ticker, company_name: c.name, exchange: c.exchange, sector: c.sector, match_type: "UEI" };
  }
  const n = ` ${normName(recipientName)} `;
  if (n.length < 4) {
    return { is_public: false, ticker: null, company_name: null, exchange: null, sector: "Unclassified", match_type: "Unmatched" };
  }
  for (const rule of ALIAS_RULES) {
    if (n.includes(` ${rule.alias} `) || n.startsWith(` ${rule.alias} `)) {
      const c = rule.company;
      return { is_public: true, ticker: c.ticker, company_name: c.name, exchange: c.exchange, sector: c.sector, match_type: "Alias" };
    }
  }
  return { is_public: false, ticker: null, company_name: null, exchange: null, sector: "Unclassified", match_type: "Unmatched" };
}

function inferSectorFromText(text, fallback = "General Government") {
  const t = String(text || "").toLowerCase();
  if (/defense|defence|army|navy|air force|missile|aerospace|space|aviation|military|coast guard|ship/.test(t)) return "Defense & Aerospace";
  if (/semiconductor|chips|microelectronics|wafer|foundry/.test(t)) return "Semiconductors";
  if (/health|medical|pharma|vaccine|hospital|veterans|biomedical/.test(t)) return "Healthcare";
  if (/energy|nuclear|grid|solar|wind|pipeline|fuel|hydro|power|battery/.test(t)) return "Energy";
  if (/mineral|mining|lithium|uranium|copper|rare earth|cobalt|nickel/.test(t)) return "Critical Minerals";
  if (/telecom|broadband|5g|wireless|spectrum|network|fibre|fiber/.test(t)) return "Telecom";
  if (/cloud|cyber|software|information technology|shared services|data|digital|ai /.test(t)) return "Tech & Cloud";
  if (/infrastructure|transport|transit|bridge|highway|construction|engineering|rail|port/.test(t)) return "Infrastructure";
  return fallback;
}

function cleanAgency(raw) {
  const s = String(raw || "").trim();
  if (!s) return "Federal Agency";
  // Open Canada titles are bilingual "English | French" — keep concise English label
  return s.includes("|") ? s.split("|")[0].trim() : s;
}

function clampDate(d) {
  const s = String(d || "").trim().slice(0, 10);
  return /^\d{4}-\d{2}-\d{2}$/.test(s) ? s : END_DATE;
}

function stableShortHash(parts) {
  return createHash("sha256").update(parts.map((p) => String(p ?? "")).join("|")).digest("hex").slice(0, 12);
}

/**
 * Transparent rule-based Signal Strength scoring (High / Medium / Watch):
 *   1. Award Size (USD vs CAD scaled tiers)
 *   2. 30-day Cluster Velocity (multiple awards to the same parent ticker within +-30d)
 *   3. Funding Type (Grant = non-dilutive capital, Loan = subsidized financing, Contract = revenue)
 */
function applySignalStrength(awards) {
  // Group public ticker dates for 30-day cluster calculation
  const byTicker = new Map();
  for (const a of awards) {
    if (!a.is_public || !a.ticker) continue;
    const ms = Date.parse(`${a.action_date}T12:00:00Z`) || Date.now();
    const list = byTicker.get(a.ticker) || [];
    list.push({ id: a.id, ms });
    byTicker.set(a.ticker, list);
  }

  const THIRTY_DAYS = 30 * 86_400_000;
  return awards.map((a) => {
    const reasons = [];
    let score = 0;
    const amt = Number(a.amount) || 0;
    const isCad = a.currency === "CAD";

    // 1. Award Size score
    if (!isCad) {
      if (amt >= 250_000_000) { score += 50; reasons.push(`Mega US award ($${(amt / 1e6).toFixed(1)}M USD)`); }
      else if (amt >= 100_000_000) { score += 42; reasons.push(`Major US award ($${(amt / 1e6).toFixed(1)}M USD)`); }
      else if (amt >= 50_000_000) { score += 32; reasons.push(`Large US award ($${(amt / 1e6).toFixed(1)}M USD)`); }
      else if (amt >= 25_000_000) { score += 22; reasons.push(`Notable US award ($${(amt / 1e6).toFixed(1)}M USD)`); }
      else { score += 12; reasons.push(`Above $10M US threshold ($${(amt / 1e6).toFixed(1)}M USD)`); }
    } else {
      if (amt >= 50_000_000) { score += 50; reasons.push(`Mega Canadian award (CA$${(amt / 1e6).toFixed(1)}M)`); }
      else if (amt >= 20_000_000) { score += 42; reasons.push(`Major Canadian award (CA$${(amt / 1e6).toFixed(1)}M)`); }
      else if (amt >= 10_000_000) { score += 32; reasons.push(`Large Canadian award (CA$${(amt / 1e6).toFixed(1)}M)`); }
      else if (amt >= 5_000_000) { score += 22; reasons.push(`Notable Canadian award (CA$${(amt / 1e6).toFixed(1)}M)`); }
      else { score += 12; reasons.push(`Above CA$1M threshold (CA$${(amt / 1e6).toFixed(2)}M)`); }
    }

    // 2. 30-day Cluster Velocity (public tickers only)
    let clusterCount = 1;
    if (a.is_public && a.ticker) {
      const ms = Date.parse(`${a.action_date}T12:00:00Z`) || Date.now();
      const peers = byTicker.get(a.ticker) || [];
      clusterCount = peers.filter((p) => Math.abs(p.ms - ms) <= THIRTY_DAYS).length;
      if (clusterCount >= 4) { score += 30; reasons.push(`High velocity cluster: ${clusterCount} awards to ${a.ticker} within 30d`); }
      else if (clusterCount === 3) { score += 24; reasons.push(`Cluster velocity: 3 awards to ${a.ticker} within 30d`); }
      else if (clusterCount === 2) { score += 15; reasons.push(`Repeat velocity: 2 awards to ${a.ticker} within 30d`); }
    }

    // 3. Funding Type weight
    if (a.funding_type === "Grant") {
      score += 20;
      reasons.push("Grant (non-dilutive capital)");
    } else if (a.funding_type === "Loan") {
      score += 15;
      reasons.push("Loan / Guarantee (subsidized financing)");
    } else {
      score += 10;
      reasons.push("Contract (direct revenue obligation)");
    }

    score = Math.min(100, score);
    const signal_strength = !a.is_public
      ? "Watch"
      : score >= 65
        ? "High"
        : score >= 40
          ? "Medium"
          : "Watch";

    return {
      ...a,
      signal_strength,
      signal_score: score,
      signal_reasons: reasons,
      cluster_30d_count: clusterCount,
    };
  });
}

async function postJson(url, body, timeoutMs = 25_000) {
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json", "User-Agent": "MarketPulse-GovSignals/1.0" },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!res.ok) throw new Error(`HTTP ${res.status} from ${url}`);
  return res.json();
}

async function getJson(url, headers = {}, timeoutMs = 25_000) {
  const res = await fetch(url, {
    headers: { "User-Agent": "MarketPulse-GovSignals/1.0", ...headers },
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!res.ok) throw new Error(`HTTP ${res.status} from ${url}`);
  return res.json();
}

/**
 * Optional SAM.gov API hook (24-hour award notices vs USAspending 2-4 week lag).
 * Activate by setting SAM_GOV_API_KEY in GitHub Secrets / Netlify Env Vars.
 */
async function fetchSamGovFastNotices() {
  if (!SAM_GOV_API_KEY) return [];
  try {
    const mmddyyyy = (iso) => {
      const [y, m, d] = iso.split("-");
      return `${m}/${d}/${y}`;
    };
    const url = `https://api.sam.gov/opportunities/v2/search?api_key=${encodeURIComponent(SAM_GOV_API_KEY)}&ptype=a&postedFrom=${encodeURIComponent(mmddyyyy(START_DATE))}&postedTo=${encodeURIComponent(mmddyyyy(END_DATE))}&limit=50`;
    const data = await getJson(url, {}, 20_000);
    const rows = Array.isArray(data?.opportunitiesData) ? data.opportunitiesData : [];
    return rows
      .filter((r) => Number(r?.award?.amount || 0) >= US_MIN_USD)
      .map((r) => {
        const recip = r?.award?.awardee?.name || r?.title || "Unknown Recipient";
        const uei = r?.award?.awardee?.ueiSAM || "";
        const m = matchPublicCompany(recip, uei);
        const agency = cleanAgency(r?.fullParentPathName?.split(".")?.[0] || "US Federal Agency");
        const subAgency = cleanAgency(r?.fullParentPathName?.split(".")?.[1] || agency);
        return {
          id: `SAM-${r.noticeId || stableShortHash([recip, r?.award?.number, r?.award?.amount, r?.postedDate])}`,
          award_id: String(r?.award?.number || r?.solicitationNumber || r?.noticeId || "SAM-NOTICE"),
          country: "US",
          currency: "USD",
          recipient_name: recip,
          ...m,
          sector: m.is_public ? m.sector : inferSectorFromText(`${agency} ${r.title || ""}`),
          funding_type: "Contract",
          raw_award_type: "SAM.gov Award Notice",
          amount: Number(r.award.amount),
          agency,
          sub_agency: subAgency,
          action_date: clampDate(r?.award?.date || r?.postedDate),
          start_date: clampDate(r?.award?.date || r?.postedDate),
          end_date: "",
          description: String(r?.title || "").slice(0, 220),
          source_url: r?.uiLink || `https://sam.gov/opp/${encodeURIComponent(r.noticeId || "")}/view`,
          source_name: "SAM.gov (Fast 24h Notice)",
        };
      });
  } catch (e) {
    console.warn("[SAM.gov] Optional hook skipped due to error:", e.message);
    return [];
  }
}

async function fetchUsSignals() {
  const endpoint = "https://api.usaspending.gov/api/v2/search/spending_by_award/";
  const fields = [
    "Award ID",
    "Recipient Name",
    "Start Date",
    "End Date",
    "Last Modified Date",
    "Award Amount",
    "Awarding Agency",
    "Awarding Sub Agency",
    "Award Type",
    "Description",
    "Recipient UEI",
    "generated_internal_id",
  ];
  const loanFields = [
    "Award ID",
    "Recipient Name",
    "Start Date",
    "End Date",
    "Last Modified Date",
    "Loan Value",
    "Awarding Agency",
    "Awarding Sub Agency",
    "Description",
    "Recipient UEI",
    "generated_internal_id",
  ];

  const batches = [
    { fundingType: "Contract", codes: ["A", "B", "C", "D"], limit: 100, pages: 2, sortField: "Award Amount", reqFields: fields },
    { fundingType: "Grant", codes: ["02", "03", "04", "05"], limit: 60, pages: 1, sortField: "Award Amount", reqFields: fields },
    { fundingType: "Loan", codes: ["07", "08"], limit: 50, pages: 1, sortField: "Loan Value", reqFields: loanFields },
  ];

  // Also run targeted queries for top US public contractors so recent awards above threshold are never missed
  const publicSearchGroups = [
    ["LOCKHEED MARTIN", "RAYTHEON", "NORTHROP GRUMMAN", "GENERAL DYNAMICS", "BOEING", "L3HARRIS", "HUNTINGTON INGALLS"],
    ["LEIDOS", "BOOZ ALLEN", "PALANTIR", "MICROSOFT", "AMAZON WEB SERVICES", "ORACLE", "IBM", "INTEL"],
    ["HONEYWELL", "FLUOR", "JACOBS", "AECOM", "MCKESSON", "MODERNA", "PFIZER", "TEXTRON", "OSHKOSH", "KRATOS", "ROCKET LAB"],
  ];

  const dedup = new Map();
  const pushRow = (r, fundingType) => {
    const amt = Number(r?.["Award Amount"] ?? r?.["Loan Value"] ?? 0);
    if (!Number.isFinite(amt) || amt < US_MIN_USD) return;
    const recip = String(r?.["Recipient Name"] || "").trim();
    if (!recip) return;
    const genId = String(r?.generated_internal_id || "").trim();
    const awardId = String(r?.["Award ID"] || genId || "").trim();
    const key = genId || `${awardId}|${recip}`;
    if (dedup.has(key)) return;

    const uei = String(r?.["Recipient UEI"] || "").trim();
    const m = matchPublicCompany(recip, uei);
    const agency = cleanAgency(r?.["Awarding Agency"]);
    const subAgency = cleanAgency(r?.["Awarding Sub Agency"] || agency);
    const desc = String(r?.Description || "").trim().slice(0, 220);
    const startDt = clampDate(r?.["Start Date"]);
    const modDt = r?.["Last Modified Date"] ? clampDate(r["Last Modified Date"]) : "";
    const endDt = r?.["End Date"] ? clampDate(r["End Date"]) : "";
    // Prefer Start Date when inside the 90d window; else use official Last Modified Date
    const actionDt = (startDt >= START_DATE && startDt <= END_DATE)
      ? startDt
      : (modDt && modDt >= START_DATE && modDt <= END_DATE ? modDt : END_DATE);

    dedup.set(key, {
      id: `US-${key.replace(/[^A-Za-z0-9_-]/g, "").slice(0, 48)}`,
      award_id: awardId || "N/A",
      country: "US",
      currency: "USD",
      recipient_name: recip,
      ...m,
      sector: m.is_public ? m.sector : inferSectorFromText(`${agency} ${subAgency} ${desc}`),
      funding_type: fundingType,
      raw_award_type: String(r?.["Award Type"] || fundingType),
      amount: Math.round(amt),
      agency,
      sub_agency: subAgency,
      action_date: actionDt,
      start_date: startDt,
      end_date: endDt,
      description: desc || `${fundingType} obligation via ${agency}`,
      source_url: genId
        ? `https://www.usaspending.gov/award/${encodeURIComponent(genId)}`
        : `https://www.usaspending.gov/search`,
      source_name: "USAspending.gov API v2",
    });
  };

  const usErrors = [];
  for (const b of batches) {
    for (let page = 1; page <= b.pages; page++) {
      try {
        const filters = {
          time_period: [{ start_date: START_DATE, end_date: END_DATE }],
          award_type_codes: b.codes,
        };
        if (b.fundingType !== "Loan") filters.award_amounts = [{ lower_bound: US_MIN_USD }];
        const res = await postJson(endpoint, {
          fields: b.reqFields,
          filters,
          limit: b.limit,
          page,
          sort: b.sortField,
          order: "desc",
        });
        for (const r of res?.results || []) pushRow(r, b.fundingType);
      } catch (e) {
        const msg = `USAspending batch ${b.fundingType} p${page}: ${e.message}`;
        usErrors.push(msg);
        console.error(`[ERROR] ${msg}`);
      }
    }
  }

  // Targeted pass for public company contracts & grants (captures fresh awards even below mega-agency top-200)
  for (const names of publicSearchGroups) {
    for (const [fType, codes] of [["Contract", ["A", "B", "C", "D"]], ["Grant", ["02", "03", "04", "05"]]]) {
      try {
        const res = await postJson(endpoint, {
          fields,
          filters: {
            time_period: [{ start_date: START_DATE, end_date: END_DATE }],
            award_type_codes: codes,
            award_amounts: [{ lower_bound: US_MIN_USD }],
            recipient_search_text: names,
          },
          limit: 60,
          page: 1,
          sort: "Start Date",
          order: "desc",
        });
        for (const r of res?.results || []) pushRow(r, fType);
      } catch (e) {
        const msg = `USAspending targeted ${fType}: ${e.message}`;
        usErrors.push(msg);
        console.error(`[ERROR] ${msg}`);
      }
    }
  }

  const samRows = await fetchSamGovFastNotices();
  for (const r of samRows) {
    if (!dedup.has(r.id)) dedup.set(r.id, r);
  }

  const scored = applySignalStrength(Array.from(dedup.values()))
    .sort((a, b) => (b.is_public ? 1 : 0) - (a.is_public ? 1 : 0) || b.signal_score - a.signal_score || b.amount - a.amount)
    .slice(0, 260);

  if (scored.length === 0) {
    throw new Error("USAspending returned 0 valid awards; aborting overwrite.");
  }

  const pub = scored.filter((x) => x.is_public);
  return {
    country: "US",
    currency: "USD",
    generated_at: new Date().toISOString(),
    lookback_days: LOOKBACK_DAYS,
    date_range: { start: START_DATE, end: END_DATE },
    min_threshold: US_MIN_USD,
    sources: SAM_GOV_API_KEY ? ["USAspending.gov API v2", "SAM.gov API v2"] : ["USAspending.gov API v2"],
    sam_gov_enabled: Boolean(SAM_GOV_API_KEY),
    lag_notice: "USAspending.gov federal award records typically lag actual contract announcements by 2 to 4 weeks.",
    partial_warnings: usErrors.length ? usErrors : undefined,
    stats: {
      total_records: scored.length,
      public_records: pub.length,
      total_obligated: scored.reduce((s, x) => s + x.amount, 0),
      public_obligated: pub.reduce((s, x) => s + x.amount, 0),
    },
    awards: scored,
  };
}

/**
 * Optional ProcureData REST API hook (CanadaBuys / Canadian procurement intelligence).
 * Set PROCUREDATA_API_KEY in GitHub Secrets / Netlify Env Vars — never exposed client-side.
 */
async function fetchProcureDataCanada() {
  if (!PROCUREDATA_API_KEY) return [];
  try {
    const url = `https://api.procuredata.ca/v1/awards?start_date=${encodeURIComponent(START_DATE)}&min_value=${CA_MIN_CAD}&limit=100`;
    const data = await getJson(url, { Authorization: `Bearer ${PROCUREDATA_API_KEY}` }, 20_000);
    const rows = Array.isArray(data?.results || data?.awards || data) ? (data.results || data.awards || data) : [];
    return rows.map((r) => {
      const amt = Number(r.amount || r.contract_value || 0);
      const recip = String(r.vendor_name || r.recipient_name || "").trim();
      const m = matchPublicCompany(recip);
      const agency = cleanAgency(r.agency || r.organization || "Government of Canada");
      return {
        id: `PD-${String(r.id || r.reference_number || stableShortHash([recip, amt, r.award_date, agency])).replace(/[^A-Za-z0-9_-]/g, "")}`,
        award_id: String(r.reference_number || r.procurement_id || r.id || "CA-AWD"),
        country: "CA",
        currency: "CAD",
        recipient_name: recip,
        ...m,
        sector: m.is_public ? m.sector : inferSectorFromText(`${agency} ${r.description || ""}`),
        funding_type: /grant/i.test(String(r.type || "")) ? "Grant" : /loan/i.test(String(r.type || "")) ? "Loan" : "Contract",
        raw_award_type: String(r.type || "ProcureData Federal Award"),
        amount: Math.round(amt),
        agency,
        sub_agency: agency,
        action_date: clampDate(r.award_date || r.contract_date),
        start_date: clampDate(r.start_date || r.contract_date),
        end_date: r.end_date ? clampDate(r.end_date) : "",
        description: String(r.description || "").slice(0, 220),
        source_url: r.source_url || "https://canadabuys.canada.ca/en/tender-opportunities",
        source_name: "ProcureData (CanadaBuys)",
      };
    }).filter((x) => x.amount >= CA_MIN_CAD && x.recipient_name);
  } catch (e) {
    console.warn("[ProcureData] Optional hook skipped due to error:", e.message);
    return [];
  }
}

async function fetchCanadaSignals() {
  const CKAN_SQL = "https://open.canada.ca/data/en/api/3/action/datastore_search_sql?sql=";
  const CONTRACTS_RES = "fac950c0-00d5-4ec1-a4d3-9cbebf98a305";
  const GRANTS_RES = "1d15a62f-5656-49ad-8c88-f40ce689d831";

  // Open Canada proactive disclosure is published quarterly, so query a slightly wider window if needed,
  // while preferring records within LOOKBACK_DAYS and labeling exact action_date honestly.
  const caWindowStart = new Date(TODAY.getTime() - Math.max(LOOKBACK_DAYS, 180) * 86_400_000).toISOString().slice(0, 10);

  const dedup = new Map();
  const pushCaContract = (r) => {
    const amt = Number(String(r?.contract_value || "").replace(/[^0-9.-]/g, ""));
    if (!Number.isFinite(amt) || amt < CA_MIN_CAD) return;
    const rawRecip = String(r?.vendor_name || "").trim();
    const recip = rawRecip.includes("|") ? rawRecip.split("|")[0].trim() : rawRecip;
    if (!recip || /^batch report/i.test(recip)) return;
    const ref = String(r?.reference_number || r?.procurement_id || r?._id || "").trim();
    const org = String(r?.owner_org || "").trim();
    const key = `${org}|${ref}|${recip}`;
    if (dedup.has(key)) return;

    const m = matchPublicCompany(recip);
    const agency = cleanAgency(r?.owner_org_title || org);
    const desc = String(r?.description_en || r?.comments_en || "").trim().slice(0, 220);
    const dt = clampDate(r?.contract_date || r?.contract_period_start);
    const startDt = clampDate(r?.contract_period_start || r?.contract_date);
    const endDt = r?.delivery_date ? clampDate(r.delivery_date) : "";

    dedup.set(key, {
      id: `CA-C-${ref.replace(/[^A-Za-z0-9_-]/g, "").slice(0, 36) || stableShortHash([org, recip, amt, dt])}`,
      award_id: ref || String(r?.procurement_id || "CA-CONT"),
      country: "CA",
      currency: "CAD",
      recipient_name: recip,
      ...m,
      sector: m.is_public ? m.sector : inferSectorFromText(`${agency} ${desc}`),
      funding_type: "Contract",
      raw_award_type: r?.instrument_type === "A" ? "Contract Amendment" : "Federal Contract",
      amount: Math.round(amt),
      agency,
      sub_agency: agency,
      action_date: dt,
      start_date: startDt,
      end_date: endDt,
      description: desc || `Government of Canada contract via ${agency}`,
      source_url: org && ref
        ? `https://search.open.canada.ca/contracts/record/${encodeURIComponent(`${org},${ref}`)}`
        : "https://search.open.canada.ca/contracts/",
      source_name: "Open Government Canada (Proactive Disclosure)",
    });
  };

  const pushCaGrant = (r) => {
    const amt = Number(String(r?.agreement_value || "").replace(/[^0-9.-]/g, ""));
    if (!Number.isFinite(amt) || amt < CA_MIN_CAD) return;
    const rawRecip = String(r?.recipient_legal_name || r?.recipient_operating_name || "").trim();
    const recip = rawRecip.includes("|") ? rawRecip.split("|")[0].trim() : rawRecip;
    if (!recip || /^batch report/i.test(recip)) return;
    const ref = String(r?.ref_number || r?.agreement_number || r?._id || "").trim();
    const org = String(r?.owner_org || "").trim();
    const key = `G|${org}|${ref}|${recip}`;
    if (dedup.has(key)) return;

    const m = matchPublicCompany(recip);
    const agency = cleanAgency(r?.owner_org_title || org);
    const desc = String(r?.agreement_title_en || r?.prog_name_en || r?.description_en || "").trim().slice(0, 220);
    const isLoan = /repayable|loan|guarantee|financing/i.test(`${r?.agreement_type || ""} ${desc} ${r?.prog_purpose_en || ""}`);
    const fType = isLoan ? "Loan" : "Grant";
    const dt = clampDate(r?.agreement_start_date);
    const endDt = r?.agreement_end_date ? clampDate(r.agreement_end_date) : "";

    dedup.set(key, {
      id: `CA-G-${ref.replace(/[^A-Za-z0-9_-]/g, "").slice(0, 36) || stableShortHash([org, recip, amt, dt])}`,
      award_id: ref || "CA-GRANT",
      country: "CA",
      currency: "CAD",
      recipient_name: recip,
      ...m,
      sector: m.is_public ? m.sector : inferSectorFromText(`${agency} ${desc}`),
      funding_type: fType,
      raw_award_type: r?.agreement_type === "C" ? "Federal Contribution" : "Federal Grant",
      amount: Math.round(amt),
      agency,
      sub_agency: agency,
      action_date: dt,
      start_date: dt,
      end_date: endDt,
      description: desc || `Government of Canada ${fType.toLowerCase()} via ${agency}`,
      source_url: org && ref
        ? `https://search.open.canada.ca/grants/record/${encodeURIComponent(`${org},${ref}`)}`
        : "https://search.open.canada.ca/grants/",
      source_name: "Open Government Canada (Grants & Contributions)",
    });
  };

  // 1. Optional ProcureData API
  const pdRows = await fetchProcureDataCanada();
  for (const r of pdRows) dedup.set(r.id, r);

  // 2. Fast indexed Open Government Canada CKAN datastore_search queries using fiscal reporting periods
  //    (Canadian federal fiscal year runs Apr 1 - Mar 31: Q1 Apr-Jun, Q2 Jul-Sep, Q3 Oct-Dec, Q4 Jan-Mar)
  const CKAN_SEARCH = "https://open.canada.ca/data/en/api/3/action/datastore_search";
  const y = TODAY.getUTCFullYear();
  const mo = TODAY.getUTCMonth() + 1;
  const fyStart = mo >= 4 ? y : y - 1;
  const recentQuarters = mo >= 4
    ? [
        `${fyStart}-${fyStart + 1}-Q3`,
        `${fyStart}-${fyStart + 1}-Q2`,
        `${fyStart}-${fyStart + 1}-Q1`,
        `${fyStart - 1}-${fyStart}-Q4`,
      ]
    : [
        `${fyStart}-${fyStart + 1}-Q4`,
        `${fyStart}-${fyStart + 1}-Q3`,
        `${fyStart}-${fyStart + 1}-Q2`,
        `${fyStart}-${fyStart + 1}-Q1`,
      ];

  // Fetch up to 3,000 recent contracts per active quarter (fast indexed filter)
  const caErrors = [];
  for (const qtr of recentQuarters) {
    const fParam = encodeURIComponent(JSON.stringify({ reporting_period: qtr }));
    const pages = qtr.endsWith("-Q2") || qtr.endsWith("-Q3") ? [0, 1000, 2000, 3000] : [0, 1000];
    await Promise.all(pages.map(async (offset) => {
      try {
        const url = `${CKAN_SEARCH}?resource_id=${CONTRACTS_RES}&filters=${fParam}&limit=1000&offset=${offset}&sort=${encodeURIComponent("contract_date desc")}`;
        const res = await getJson(url, {}, 25_000);
        for (const r of res?.result?.records || []) {
          const dt = clampDate(r?.contract_date || r?.contract_period_start);
          if (dt <= END_DATE) pushCaContract(r);
        }
      } catch (e) {
        const msg = `OpenCanada Contracts ${qtr} off=${offset}: ${e.message}`;
        caErrors.push(msg);
        console.error(`[ERROR] ${msg}`);
      }
    }));
  }

  // Fetch recent for-profit business Grants & Contributions (recipient_type = 'F')
  const fGrantParam = encodeURIComponent(JSON.stringify({ recipient_type: "F" }));
  await Promise.all([0, 1000, 2000].map(async (offset) => {
    try {
      const url = `${CKAN_SEARCH}?resource_id=${GRANTS_RES}&filters=${fGrantParam}&limit=1000&offset=${offset}&sort=${encodeURIComponent("agreement_start_date desc")}`;
      const res = await getJson(url, {}, 25_000);
      for (const r of res?.result?.records || []) {
        const dt = clampDate(r?.agreement_start_date);
        if (dt >= caWindowStart && dt <= END_DATE) pushCaGrant(r);
      }
    } catch (e) {
      const msg = `OpenCanada Grants F off=${offset}: ${e.message}`;
      caErrors.push(msg);
      console.error(`[ERROR] ${msg}`);
    }
  }));

  const scored = applySignalStrength(Array.from(dedup.values()))
    .sort((a, b) => (b.is_public ? 1 : 0) - (a.is_public ? 1 : 0) || b.signal_score - a.signal_score || b.amount - a.amount)
    .slice(0, 220);

  if (scored.length === 0) {
    throw new Error("Open Government Canada returned 0 valid awards; aborting overwrite.");
  }

  const pub = scored.filter((x) => x.is_public);
  return {
    country: "CA",
    currency: "CAD",
    generated_at: new Date().toISOString(),
    lookback_days: LOOKBACK_DAYS,
    date_range: { start: caWindowStart, end: END_DATE },
    min_threshold: CA_MIN_CAD,
    sources: PROCUREDATA_API_KEY
      ? ["ProcureData REST API (CanadaBuys)", "Open Government Canada (Contracts & Grants)"]
      : ["Open Government Canada (Proactive Disclosure Contracts & Grants)"],
    procuredata_enabled: Boolean(PROCUREDATA_API_KEY),
    lag_notice: "Open Government Canada proactive disclosures are published on a rolling/quarterly cycle; dates reflect official federal contract/grant start dates.",
    partial_warnings: caErrors.length ? caErrors : undefined,
    stats: {
      total_records: scored.length,
      public_records: pub.length,
      total_obligated: scored.reduce((s, x) => s + x.amount, 0),
      public_obligated: pub.reduce((s, x) => s + x.amount, 0),
    },
    awards: scored,
  };
}

function safeWriteJson(filePath, data, label) {
  writeFileSync(filePath, JSON.stringify(data, null, 2) + "\n", "utf8");
  console.log(`[OK] Wrote ${label}: ${data.stats.total_records} total awards (${data.stats.public_records} matched public tickers) -> ${filePath}`);
}

async function main() {
  const usPath = join(DATA_DIR, "gov-signals-us.json");
  const caPath = join(DATA_DIR, "gov-signals-ca.json");

  let failures = 0;

  try {
    const usData = await fetchUsSignals();
    safeWriteJson(usPath, usData, "US Gov Signals");
  } catch (e) {
    failures++;
    console.error(`[ERROR] US Gov Signals fetch failed (${e.message}). Preserving previous ${existsSync(usPath) ? "valid file" : "(no prior file)"}.`);
  }

  try {
    const caData = await fetchCanadaSignals();
    safeWriteJson(caPath, caData, "Canada Gov Signals");
  } catch (e) {
    failures++;
    console.error(`[ERROR] Canada Gov Signals fetch failed (${e.message}). Preserving previous ${existsSync(caPath) ? "valid file" : "(no prior file)"}.`);
  }

  // Exit non-zero whenever any primary ingestion pipeline failed so scheduled CI alerts loudly.
  if (failures > 0) {
    process.exitCode = 1;
  }
}

main();
