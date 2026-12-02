// Price relay: keeps ONE Twelve Data websocket open on the server and fans the
// ticks out to browsers over Server-Sent Events. Also proxies/caches history.
import http from "node:http";
import WebSocket from "ws";

const PORT = process.env.PORT || 3000;
const API_KEY = process.env.TWELVE_DATA_API_KEY;
// Comma-separated list, e.g. "http://localhost:3000,https://yoursite.vercel.app"  (or "*" while testing)
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGIN || "*").split(",").map((o) => o.trim()).filter(Boolean);
const SYMBOL = "XAU/USD";
const INTERVALS = new Set(["1min", "5min", "15min", "30min", "1h", "4h", "1day"]);

if (!API_KEY) {
  console.error("Missing TWELVE_DATA_API_KEY environment variable");
  process.exit(1);
}

let lastTick = null;            // { price, ts, receivedAt }
const clients = new Set();      // open SSE responses
let upstream = null;
let hb = null;

// ---------- upstream: Twelve Data websocket ----------
function connectUpstream() {
  upstream = new WebSocket(`wss://ws.twelvedata.com/v1/quotes/price?apikey=${API_KEY}`);

  upstream.on("open", () => {
    console.log("upstream connected");
    upstream.send(JSON.stringify({ action: "subscribe", params: { symbols: SYMBOL } }));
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
      if (!Number.isFinite(price)) return;
      lastTick = { price, ts: d.timestamp, receivedAt: Date.now() };
      const line = `data: ${JSON.stringify(lastTick)}\n\n`;
      for (const res of clients) res.write(line);
    } else if (d.event === "subscribe-status") {
      // This is where the REAL reason shows up if your plan can't stream XAU/USD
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
  if (lastTick && Date.now() - lastTick.receivedAt > 30000 && upstream?.readyState === WebSocket.OPEN) {
    console.warn("no ticks for 30s, reconnecting");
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

  if (url.pathname === "/health") {
    res.writeHead(200, { ...cors, "Content-Type": "application/json" });
    return res.end(JSON.stringify({
      ok: true,
      upstreamOpen: upstream?.readyState === WebSocket.OPEN,
      lastTickAgeMs: lastTick ? Date.now() - lastTick.receivedAt : null,
      clients: clients.size,
    }));
  }

  if (url.pathname === "/stream") {
    res.writeHead(200, {
      ...cors,
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    });
    res.write("retry: 1000\n\n");
    if (lastTick) res.write(`data: ${JSON.stringify({ ...lastTick, ageMs: Date.now() - lastTick.receivedAt })}\n\n`);
    clients.add(res);
    req.on("close", () => clients.delete(res));
    return;
  }

  if (url.pathname === "/history") {
    const interval = url.searchParams.get("interval") || "15min";
    if (!INTERVALS.has(interval)) { res.writeHead(400, cors); return res.end("bad interval"); }

    const cached = historyCache.get(interval);
    if (cached && Date.now() - cached.at < 10000) {
      res.writeHead(200, { ...cors, "Content-Type": "application/json" });
      return res.end(cached.body);
    }
    try {
      const r = await fetch(`https://api.twelvedata.com/time_series?symbol=${SYMBOL}&interval=${interval}&outputsize=100&timezone=UTC&apikey=${API_KEY}`);
      const body = await r.text();
      if (body.includes('"values"')) historyCache.set(interval, { at: Date.now(), body });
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