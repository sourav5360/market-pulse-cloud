param(
  [string]$BuildTag = "v12-roi-multibagger"
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$htmlPath = Join-Path $root "src\index.html"
$backendPath = Join-Path $root "src\backend.ts"
$distDir = Join-Path $root "dist"
New-Item -ItemType Directory -Force -Path $distDir | Out-Null

$html = [System.IO.File]::ReadAllText($htmlPath, [System.Text.UTF8Encoding]::new($false))
$backend = [System.IO.File]::ReadAllText($backendPath, [System.Text.UTF8Encoding]::new($false))
# Strip trailing ES module export line so backend runs inside new Function(...)
$backend = [System.Text.RegularExpressions.Regex]::Replace($backend, '\s*export\s*\{[^}]*\};\s*$', "`n")

$marker = "`n/*__MP_SPLIT_V5__*/`n"
$rawBytes = [System.Text.UTF8Encoding]::new($false).GetBytes($html + $marker + $backend)

$ms = New-Object System.IO.MemoryStream
$gz = New-Object System.IO.Compression.GZipStream($ms, [System.IO.Compression.CompressionLevel]::Optimal, $true)
$gz.Write($rawBytes, 0, $rawBytes.Length)
$gz.Close()
$gzBytes = $ms.ToArray()
$gzLen = $gzBytes.Length

# Encode with exact 85-char alphabet used by server_railway.ts
$a85 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz!#%()*+,-.:;=?@[]^_{|}~"
$sb = New-Object System.Text.StringBuilder
for ($i = 0; $i -lt $gzLen; $i += 4) {
  $b0 = [uint64]$gzBytes[$i]
  $b1 = if ($i + 1 -lt $gzLen) { [uint64]$gzBytes[$i + 1] } else { [uint64]0 }
  $b2 = if ($i + 2 -lt $gzLen) { [uint64]$gzBytes[$i + 2] } else { [uint64]0 }
  $b3 = if ($i + 3 -lt $gzLen) { [uint64]$gzBytes[$i + 3] } else { [uint64]0 }
  $v = ($b0 * 16777216) + ($b1 * 65536) + ($b2 * 256) + $b3
  $c4 = $v % 85; $v = [math]::Floor($v / 85)
  $c3 = $v % 85; $v = [math]::Floor($v / 85)
  $c2 = $v % 85; $v = [math]::Floor($v / 85)
  $c1 = $v % 85; $v = [math]::Floor($v / 85)
  $c0 = $v % 85
  [void]$sb.Append($a85[[int]$c0]).Append($a85[[int]$c1]).Append($a85[[int]$c2]).Append($a85[[int]$c3]).Append($a85[[int]$c4])
}
$s85 = $sb.ToString()

# Split evenly into 36 env var chunks (MP_B1..MP_B36) so each stays ~3.7KB (safe for MCP tool serialization)
$chunkSize = [int][math]::Ceiling($s85.Length / 36.0)
for ($k = 0; $k -lt 36; $k++) {
  $start = $k * $chunkSize
  $len = [math]::Min($chunkSize, [math]::Max(0, $s85.Length - $start))
  $part = if ($len -gt 0) { $s85.Substring($start, $len) } else { "" }
  [System.IO.File]::WriteAllText((Join-Path $distDir "mp_b$($k+1).txt"), $part, [System.Text.UTF8Encoding]::new($false))
}

$srvCode = @"
// build: $BuildTag
const M = "\n/*__MP_SPLIT_V5__*/\n";
const A85 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz!#%()*+,-.:;=?@[]^_{|}~";
const M85 = new Int16Array(128).fill(-1);
for (let i = 0; i < 85; i++) M85[A85.charCodeAt(i)] = i;
const _mpParts = Array.from({length: 36}, (_, i) => Bun.env["MP_B" + (i + 1)] || "");
console.log("MP_B lens:", _mpParts.map(p => p.length).join(","));
const s85 = _mpParts.join("").replace(/\s+/g, "");
const gzOut = new Uint8Array($gzLen);
for (let i = 0, oi = 0; i < s85.length; i += 5) {
  const v = (((M85[s85.charCodeAt(i)] * 85 + M85[s85.charCodeAt(i + 1)]) * 85 + M85[s85.charCodeAt(i + 2)]) * 85 + M85[s85.charCodeAt(i + 3)]) * 85 + M85[s85.charCodeAt(i + 4)];
  if (oi < $gzLen) gzOut[oi++] = Math.floor(v / 16777216) & 255;
  if (oi < $gzLen) gzOut[oi++] = Math.floor(v / 65536) & 255;
  if (oi < $gzLen) gzOut[oi++] = Math.floor(v / 256) & 255;
  if (oi < $gzLen) gzOut[oi++] = v & 255;
}
const raw = Buffer.from(Bun.gunzipSync(gzOut)).toString("utf8");
const splitIdx = raw.indexOf(M);
if (splitIdx < 0) throw new Error("Bundle split failed");
const HTML_STR=raw.slice(0,splitIdx),BACKEND_JS=new Bun.Transpiler({loader:"ts"}).transformSync(raw.slice(splitIdx+M.length));
const a=new Function(BACKEND_JS+"\nreturn {handleDailyBriefing,handleMacro,handleAnalyze,handleNews,handleFutures,handleOptions,handleFx,handleWatchlistScan,handleSync,handleSectorTop,handleSearch,handleEmergingMarkets,handleMultiBagger,handleAlerts,handlePortfolioBench,handleDigest,handleAllocate,handleSentimentSuggest};")();
const SVG_ICON='<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0%" stop-color="#059669"/><stop offset="100%" stop-color="#047857"/></linearGradient></defs><rect width="512" height="512" rx="112" fill="url(#g)"/><path d="M96 340 L186 250 L248 296 L380 160" fill="none" stroke="#ffffff" stroke-width="38" stroke-linecap="round" stroke-linejoin="round"/><path d="M312 160 H380 V228" fill="none" stroke="#ffffff" stroke-width="38" stroke-linecap="round" stroke-linejoin="round"/></svg>';
const MANIFEST=JSON.stringify({name:"MarketPulse Live",short_name:"MarketPulse",description:"Live Stocks, Emerging Markets, ETFs, Dividend & Buy-Zone Tracker",start_url:"/",display:"standalone",background_color:"#f8fafc",theme_color:"#059669",icons:[{src:"/icon.svg",sizes:"any",type:"image/svg+xml",purpose:"any maskable"}]});
const SW_JS='self.addEventListener("install",e=>self.skipWaiting());self.addEventListener("activate",e=>e.waitUntil(self.clients.claim()));self.addEventListener("fetch",e=>{if(e.request.method==="GET"&&!e.request.url.includes("/api/"))e.respondWith(fetch(e.request).catch(()=>caches.match(e.request)));});';
Bun.serve({port:Number(Bun.env.PORT||8000),async fetch(req){
const u=new URL(req.url),p=u.pathname,q=u.searchParams,f=q.get("fresh")==="1",g=(k:string,d="")=>q.get(k)||d;
const h={"Access-Control-Allow-Origin":"*","Content-Type":"application/json","Cache-Control":"no-store"};
const j=(d:any,s=200)=>new Response(JSON.stringify(d),{status:s,headers:h});
try{
if(p==="/manifest.webmanifest")return new Response(MANIFEST,{headers:{"Content-Type":"application/manifest+json","Cache-Control":"no-store"}});
if(p==="/sw.js")return new Response(SW_JS,{headers:{"Content-Type":"application/javascript","Cache-Control":"no-store"}});
if(p==="/icon.svg")return new Response(SVG_ICON,{headers:{"Content-Type":"image/svg+xml","Cache-Control":"public, max-age=86400"}});
const r:any={"/health":()=>({ok:true,ts:Date.now(),build:"$BuildTag"}),"/api/fx":()=>a.handleFx(f),"/api/daily-briefing":()=>a.handleDailyBriefing(f),"/api/macro":()=>a.handleMacro(f),"/api/futures":()=>a.handleFutures(f),"/api/options":()=>a.handleOptions(g("symbol","NVDA"),f),"/api/analyze":()=>a.handleAnalyze(g("symbol","NVDA"),g("period","6mo"),f),"/api/news":()=>a.handleNews(g("symbol","NVDA"),f),"/api/watchlist-scan":()=>a.handleWatchlistScan(g("symbols"),f),"/api/sector-top":()=>a.handleSectorTop(g("exchange","NASDAQ"),g("sector","ETFS"),g("sort","score"),g("q"),Number(g("limit","0")),f),"/api/emerging-markets":()=>a.handleEmergingMarkets(g("region","ALL"),g("type","ALL"),g("sort","score"),g("q"),f),"/api/multibagger":()=>a.handleMultiBagger(g("tier","ALL"),g("sort","score"),g("q"),g("symbol"),f),"/api/alerts":async()=>a.handleAlerts(q.get("code"),req.method,req.method==="POST"?await req.text():undefined,g("action")),"/api/search":()=>a.handleSearch(g("q")),"/api/sync":async()=>a.handleSync(q.get("code"),req.method,req.method==="POST"?await req.text():undefined),"/api/portfolio-bench":()=>a.handlePortfolioBench(g("symbols"),g("weights"),g("period","3mo"),f),"/api/digest":async()=>a.handleDigest(q.get("code"),req.method,req.method==="POST"?await req.text():undefined,g("action")),"/api/allocate":()=>a.handleAllocate(g("amount","5000"),g("horizon","long"),g("risk","balanced"),g("currency","USD"),f),"/api/sentiment-suggest":()=>a.handleSentimentSuggest(g("amount","2500"),g("currency","USD"),f)};
if(r[p])return j(await r[p]());
return new Response(HTML_STR,{headers:{"Content-Type":"text/html; charset=utf-8","Cache-Control":"no-store"}});
}catch(e:any){const m=String(e?.message||"Server error");return j({error:m},m.startsWith("NOT_FOUND:")||m.includes("No data")?404:500);}
}});
"@

[System.IO.File]::WriteAllText((Join-Path $distDir "server_railway.ts"), $srvCode, [System.Text.UTF8Encoding]::new($false))
Write-Output ("Built Railway Function bundle: raw=" + $rawBytes.Length + " gz=" + $gzLen + " s85=" + $s85.Length + " srv=" + $srvCode.Length)
