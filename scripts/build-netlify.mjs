import { mkdirSync, copyFileSync, writeFileSync, existsSync } from "node:fs";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const pub = join(root, "public");
const pubData = join(pub, "data");
mkdirSync(pubData, { recursive: true });

copyFileSync(join(root, "src", "index.html"), join(pub, "index.html"));

for (const fname of ["gov-signals-us.json", "gov-signals-ca.json", "ticker-map.json", "company-connections.json"]) {
  const srcFile = join(root, "data", fname);
  if (existsSync(srcFile)) {
    copyFileSync(srcFile, join(pubData, fname));
  }
}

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
}, null, 2);

const SW_JS =
  'self.addEventListener("install",e=>self.skipWaiting());self.addEventListener("activate",e=>e.waitUntil(self.clients.claim()));self.addEventListener("fetch",e=>{if(e.request.method==="GET"&&!e.request.url.includes("/api/"))e.respondWith(fetch(e.request).catch(()=>caches.match(e.request)));});';

writeFileSync(join(pub, "icon.svg"), SVG_ICON, "utf8");
writeFileSync(join(pub, "manifest.webmanifest"), MANIFEST, "utf8");
writeFileSync(join(pub, "sw.js"), SW_JS, "utf8");

console.log("Built Netlify public/ assets from src/index.html");
