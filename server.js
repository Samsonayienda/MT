// Price relay: keeps ONE Twelve Data websocket open on the server and fans the
// ticks out to browsers over Server-Sent Events. Also proxies/caches history.
import http from "node:http";
import fs from "node:fs";
import WebSocket from "ws";

const PORT = process.env.PORT || 3000;
const API_KEY = process.env.TWELVE_DATA_API_KEY;
// Comma-separated list, e.g. "http://localhost:3000,https://yoursite.vercel.app"  (or "*" while testing)
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGIN || "*").split(",").map((o) => o.trim()).filter(Boolean);
// Map: our display symbol -> Twelve Data's symbol format
const SYMBOLS = { XAUUSD: "XAU/USD", BTCUSD: "BTC/USD" };
const TD_TO_DISPLAY = Object.fromEntries(Object.entries(SYMBOLS).map(([k, v]) => [v, k]));
const TD_SYMBOLS = Object.values(SYMBOLS).join(",");
const INTERVALS = new Set(["1min", "5min", "15min", "30min", "1h", "4h", "1day"]);

if (!API_KEY) {
  console.error("Missing TWELVE_DATA_API_KEY environment variable");
  process.exit(1);
}

const lastTicks = {};           // display symbol -> { price, ts, receivedAt }
const clients = new Set();      // open SSE responses
let upstream = null;
let hb = null;

const LOCK_FILE = "/tmp/mt5_primary_device.txt";
let primaryDeviceId = null;
const blankOpens = [];
try {
  primaryDeviceId = fs.readFileSync(LOCK_FILE, "utf8").trim() || null;
} catch {
  primaryDeviceId = null;
}
// ---------- upstream: Twelve Data websocket ----------
function connectUpstream() {
  upstream = new WebSocket(`wss://ws.twelvedata.com/v1/quotes/price?apikey=${API_KEY}`);

  upstream.on("open", () => {
    console.log("upstream connected");
    upstream.send(JSON.stringify({ action: "subscribe", params: { symbols: TD_SYMBOLS } }));
    hb = setInterval(() => {
      if (upstream.readyState === WebSocket.OPEN) {
        upstream.send(JSON.stringify({ action: "heartbeat" }));
      }
    }, 10000);
  });

  upstream.on("message", (raw) => {
    let d;
    try { d = JSON.parse(raw); } catch { return; }

    if (d.event === "price") {
      const price = parseFloat(d.price);
      const display = TD_TO_DISPLAY[d.symbol];
      if (!Number.isFinite(price) || !display) return;
      const tick = { symbol: display, price, ts: d.timestamp, receivedAt: Date.now() };
      lastTicks[display] = tick;
      const line = `data: ${JSON.stringify(tick)}\n\n`;
      for (const res of clients) {
        if (!res.wantedSymbols || res.wantedSymbols.has(display)) res.write(line);
      }
    } else if (d.event === "subscribe-status") {
      // This is where the REAL reason shows up if your plan can't stream a symbol
      console.log("subscribe-status:", JSON.stringify(d));
    }
  });

  upstream.on("close", (code, reason) => {
    console.warn("upstream closed:", code, reason?.toString() || "");
    clearInterval(hb);
    setTimeout(connectUpstream, 2000);
  });

  upstream.on("error", (err) => console.error("upstream error:", err.message));
}
connectUpstream();

// Watchdog: if the feed goes silent on a weekday, force a reconnect
setInterval(() => {
  const day = new Date().getUTCDay();
  if (day === 0 || day === 6) return;
  const stale = Object.values(SYMBOLS).length &&
    Object.keys(SYMBOLS).some((sym) => {
      const t = lastTicks[sym];
      return t && Date.now() - t.receivedAt > 30000;
    });
  if (stale && upstream?.readyState === WebSocket.OPEN) {
    console.warn("no ticks for 30s on at least one symbol, reconnecting");
    upstream.terminate();
  }
}, 10000);

// Keep SSE connections alive through proxies
setInterval(() => { for (const res of clients) res.write(": ping\n\n"); }, 15000);

// ---------- HTTP ----------
const corsFor = (req) => {
  const origin = req.headers.origin;
  const allow = ALLOWED_ORIGINS.includes("*")
    ? "*"
    : ALLOWED_ORIGINS.includes(origin) ? origin : ALLOWED_ORIGINS[0];
  return {
    "Access-Control-Allow-Origin": allow,
    "Vary": "Origin",
    "Access-Control-Allow-Methods": "GET, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
  };
};
const historyCache = new Map();   // interval -> { at, body }

const server = http.createServer(async (req, res) => {
  const cors = corsFor(req);
  const url = new URL(req.url, `http://${req.headers.host}`);

  if (req.method === "OPTIONS") { res.writeHead(204, cors); return res.end(); }


if (url.pathname === "/device-lock") {
  const deviceId = url.searchParams.get("deviceId") || "";
  const resetToken = url.searchParams.get("reset") || "";
  res.writeHead(200, { ...cors, "Content-Type": "application/json" });

 if (resetToken) {
      if (resetToken === process.env.RESET_TOKEN) {
        primaryDeviceId = null;
        try { fs.unlinkSync(LOCK_FILE); } catch {}
        return res.end(JSON.stringify({ reset: true }));
      }
      return res.end(JSON.stringify({ reset: false, error: "bad token" }));
    }

if (!primaryDeviceId) {
      if (!deviceId) {
        return res.end(JSON.stringify({
          locked: false, isPrimary: false, error: "missing deviceId",
        }));
      }
      primaryDeviceId = deviceId;
      try { fs.writeFileSync(LOCK_FILE, primaryDeviceId); } catch {}
      return res.end(JSON.stringify({ locked: true, isPrimary: true }));
    }

    return res.end(JSON.stringify({
      locked: true,
      isPrimary: deviceId === primaryDeviceId,
    }));
  }

if (url.pathname === "/blank-open") {
  const deviceId = url.searchParams.get("deviceId") || "unknown";
  const ts = new Date().toISOString();
  blankOpens.push({ deviceId, ts });
  console.log(JSON.stringify({ event: "blank_apk_opened", deviceId, ts }));
  res.writeHead(200, { ...cors, "Content-Type": "application/json" });
  return res.end(JSON.stringify({ ok: true }));
}
  
if (url.pathname === "/blank-opens") {
  res.writeHead(200, { ...cors, "Content-Type": "application/json" });
  return res.end(JSON.stringify({ count: blankOpens.length, opens: blankOpens }));
}
  if (url.pathname === "/stream") {
    // ?symbol=XAUUSD or ?symbol=XAUUSD,BTCUSD restricts the stream; omit it to get every symbol
    const requested = url.searchParams.get("symbol");
    res.wantedSymbols = requested
      ? new Set(requested.split(",").map((s) => s.trim()).filter((s) => SYMBOLS[s]))
      : null;

    res.writeHead(200, {
      ...cors,
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    });
    res.write("retry: 1000\n\n");
    for (const [sym, tick] of Object.entries(lastTicks)) {
      if (res.wantedSymbols && !res.wantedSymbols.has(sym)) continue;
      res.write(`data: ${JSON.stringify({ ...tick, ageMs: Date.now() - tick.receivedAt })}\n\n`);
    }
    clients.add(res);
    req.on("close", () => clients.delete(res));
    return;
  }

  if (url.pathname === "/history") {
    const interval = url.searchParams.get("interval") || "15min";
    const symbol = url.searchParams.get("symbol") || "XAUUSD";
    if (!INTERVALS.has(interval)) { res.writeHead(400, cors); return res.end("bad interval"); }
    if (!SYMBOLS[symbol]) { res.writeHead(400, cors); return res.end("bad symbol"); }

    const cacheKey = `${symbol}:${interval}`;
    const cached = historyCache.get(cacheKey);
    if (cached && Date.now() - cached.at < 10000) {
      res.writeHead(200, { ...cors, "Content-Type": "application/json" });
      return res.end(cached.body);
    }
    try {
      const r = await fetch(`https://api.twelvedata.com/time_series?symbol=${SYMBOLS[symbol]}&interval=${interval}&outputsize=100&timezone=UTC&apikey=${API_KEY}`);
      const body = await r.text();
      if (body.includes('"values"')) historyCache.set(cacheKey, { at: Date.now(), body });
      res.writeHead(200, { ...cors, "Content-Type": "application/json" });
      return res.end(body);
    } catch {
      res.writeHead(502, { ...cors, "Content-Type": "application/json" });
      return res.end(JSON.stringify({ message: "history fetch failed" }));
    }
  }

  res.writeHead(404, cors);
  res.end("not found");
});

server.listen(PORT, "0.0.0.0", () => console.log("price relay listening on", PORT));