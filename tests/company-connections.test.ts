import { describe, expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";

const DATA_PATH = join(import.meta.dir, "..", "data", "company-connections.json");
const VALID_TYPES = new Set([
  "supplier",
  "customer",
  "partner",
  "competitor",
  "subsidiary",
  "shareholder",
]);

describe("company-connections.json dataset integrity", () => {
  test("file exists and parses with required top-level metadata", () => {
    expect(existsSync(DATA_PATH)).toBe(true);
    const raw = JSON.parse(readFileSync(DATA_PATH, "utf8"));
    expect(typeof raw.version).toBe("string");
    expect(typeof raw.updated_at).toBe("string");
    expect(raw.updated_at).toMatch(/^\d{4}-\d{2}-\d{2}$/);
    expect(typeof raw.disclaimer).toBe("string");
    expect(raw.disclaimer.toLowerCase()).toContain("education");
    expect(raw.disclaimer.toLowerCase()).toContain("not financial advice");
    expect(Array.isArray(raw.companies)).toBe(true);
  });

  test("covers at least 20 major US and Canadian companies including anchor tickers", () => {
    const raw = JSON.parse(readFileSync(DATA_PATH, "utf8"));
    expect(raw.companies.length).toBeGreaterThanOrEqual(20);
    const usCount = raw.companies.filter((c: any) => c.country === "US").length;
    const caCount = raw.companies.filter((c: any) => c.country === "CA").length;
    expect(usCount).toBeGreaterThanOrEqual(12);
    expect(caCount).toBeGreaterThanOrEqual(7);

    const symbols = new Set(raw.companies.map((c: any) => c.symbol));
    for (const anchor of ["TSLA", "AAPL", "NVDA", "SHOP.TO", "RY.TO"]) {
      expect(symbols.has(anchor)).toBe(true);
    }
  });

  test("every company and connection has verified fields, https source URL, and valid date", () => {
    const raw = JSON.parse(readFileSync(DATA_PATH, "utf8"));
    const seenSymbols = new Set<string>();

    for (const co of raw.companies) {
      expect(typeof co.symbol).toBe("string");
      expect(co.symbol.length).toBeGreaterThan(0);
      expect(seenSymbols.has(co.symbol)).toBe(false);
      seenSymbols.add(co.symbol);

      expect(typeof co.name).toBe("string");
      expect(co.name.length).toBeGreaterThan(0);
      expect(typeof co.exchange).toBe("string");
      expect(["US", "CA"]).toContain(co.country);
      expect(typeof co.sector).toBe("string");
      expect(typeof co.summary).toBe("string");
      expect(co.last_verified).toMatch(/^\d{4}-\d{2}-\d{2}$/);
      expect(Array.isArray(co.aliases)).toBe(true);
      expect(Array.isArray(co.connections)).toBe(true);
      expect(co.connections.length).toBeGreaterThanOrEqual(4);

      const seenPairs = new Set<string>();
      for (const conn of co.connections) {
        expect(typeof conn.name).toBe("string");
        expect(conn.name.trim().length).toBeGreaterThan(0);
        expect(VALID_TYPES.has(conn.type)).toBe(true);
        expect(typeof conn.exchange).toBe("string");
        expect(conn.exchange.trim().length).toBeGreaterThan(0);
        if (conn.exchange === "Private") {
          expect(conn.ticker).toBeNull();
        } else {
          expect(typeof conn.ticker).toBe("string");
          expect(conn.ticker.trim().length).toBeGreaterThan(0);
        }
        expect(typeof conn.role).toBe("string");
        expect(conn.role.trim().length).toBeGreaterThan(8);
        expect(typeof conn.source_name).toBe("string");
        expect(conn.source_name.trim().length).toBeGreaterThan(3);
        expect(typeof conn.source_url).toBe("string");
        expect(conn.source_url).toMatch(/^https:\/\//);
        expect(typeof conn.source_date).toBe("string");
        expect(conn.source_date).toMatch(/^\d{4}-\d{2}(-\d{2})?$/);

        const pairKey = `${conn.type}::${conn.name.toLowerCase()}`;
        expect(seenPairs.has(pairKey)).toBe(false);
        seenPairs.add(pairKey);
      }
    }
  });
});
