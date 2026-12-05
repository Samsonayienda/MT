import http from "node:http";
import WebSocket from "ws";

const PORT = process.env.PORT || 3000;
const API_KEY = process.env.TWELVE_DATA_API_KEY;
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGIN || "*").split(",").map((o) => o.trim()).filter(Boolean);

// Map frontend names to Twelve Data names
const SYMBOL_MAP = { "XAUUSD": "XAU/USD", "BTCUSD": "BTC/USD" };
const ALLOWED_SYMBOLS = Object.values(SYMBOL_MAP);

if (!API_KEY) { console.error("Missing API KEY"); process.exit(1); }

let lastTicks = {}; 
const clients = new Map(); // Map<Response, Symbol>
const activeSubscriptions = new Set(); // Track what we are currently subscribed to
let upstream = null;
let hb = null;

function connectUpstream() {
  upstream = new WebSocket(`wss://ws.twelvedata.com/v1/quotes/price?apikey=${API_KEY}`);

  upstream.on("open", () => {
    console.log("upstream connected");
    // Don't subscribe to everything at once. Wait for clients to connect.
    hb = setInterval(() => {
      if (upstream.readyState === WebSocket.OPEN) {
        upstream.send(JSON.stringify({ action: "heartbeat" }));
      }
    }, 10000);
    
    // Re-subscribe to any active symbols if we just reconnected
    if (activeSubscriptions.size > 0) {
      console.log("Re-subscribing to:", [...activeSubscriptions]);
      upstream.send(JSON.stringify({ action: "subscribe", params: { symbols: [...activeSubscriptions].join(",") } }));
    }
  });

  upstream.on("message", (raw) => {
    let d;
    try { d = JSON.parse(raw); } catch { return; }

    if (d.event === "price") {
      const price = parseFloat(d.price);
      if (!Number.isFinite(price)) return;
      
      const sym = d.symbol; 
      lastTicks[sym] = { price, ts: d.timestamp, receivedAt: Date.now() };
      
      const line = `data: ${JSON.stringify({ symbol: sym, ...lastTicks[sym] })}\n\n`;
      
      // Only send to clients listening to this specific symbol
      for (const [res, clientSym] of clients.entries()) {
        if (clientSym === sym) res.write(line);
      }
    } else if (d.event === "subscribe-status") {
      console.log("subscribe-status:", JSON.stringify(d));
    }
  });

  upstream.on("close", () => { clearInterval(hb); setTimeout(connectUpstream, 2000); });
  upstream.on("error", (err) => console.error("upstream error:", err.message));
}
connectUpstream();

// Helper to manage upstream subscriptions based on active clients
function updateUpstreamSubscriptions() {
  if (!upstream || upstream.readyState !== WebSocket.OPEN) return;

  // What symbols do our current clients actually need?
  const neededSymbols = new Set(clients.values());

  // Subscribe to new ones
  const toSubscribe = [...neededSymbols].filter((s) => !activeSubscriptions.has(s));
  if (toSubscribe.length > 0) {
    console.log("Subscribing to:", toSubscribe);
    upstream.send(JSON.stringify({ action: "subscribe", params: { symbols: toSubscribe.join(",") } }));
    toSubscribe.forEach((s) => activeSubscriptions.add(s));
  }

  // Unsubscribe from ones no one is watching anymore
  const toUnsubscribe = [...activeSubscriptions].filter((s) => !neededSymbols.has(s));
  if (toUnsubscribe.length > 0) {
    console.log("Unsubscribing from:", toUnsubscribe);
    upstream.send(JSON.stringify({ action: "unsubscribe", params: { symbols: toUnsubscribe.join(",") } }));
    toUnsubscribe.forEach((s) => activeSubscriptions.delete(s));
  }
}

const server = http.createServer(async (req, res) => {
  const cors = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
  };
  const url = new URL(req.url, `http://${req.headers.host}`);

  if (req.method === "OPTIONS") { res.writeHead(204, cors); return res.end(); }

  if (url.pathname === "/stream") {
    const reqSym = url.searchParams.get("symbol") || "XAU/USD";
    
    if (!ALLOWED_SYMBOLS.includes(reqSym)) {
        res.writeHead(400, cors); return res.end("invalid symbol");
    }

    res.writeHead(200, { ...cors, "Content-Type": "text/event-stream", "Cache-Control": "no-cache", Connection: "keep-alive" });
    res.write("retry: 1000\n\n");
    
    if (lastTicks[reqSym]) {
      res.write(`data: ${JSON.stringify({ symbol: reqSym, ...lastTicks[reqSym] })}\n\n`);
    }
    
    clients.set(res, reqSym);
    updateUpstreamSubscriptions(); // Tell Twelve Data we need this symbol now

    req.on("close", () => {
      clients.delete(res);
      updateUpstreamSubscriptions(); // Check if we can free up the slot
    });
    return;
  }

  if (url.pathname === "/history") {
    const interval = url.searchParams.get("interval") || "15min";
    const reqSym = url.searchParams.get("symbol") || "XAUUSD"; 
    const twelveSym = SYMBOL_MAP[reqSym] || "XAU/USD"; 

    try {
      const r = await fetch(`https://api.twelvedata.com/time_series?symbol=${twelveSym}&interval=${interval}&outputsize=100&timezone=UTC&apikey=${API_KEY}`);
      const body = await r.text();
      res.writeHead(200, { ...cors, "Content-Type": "application/json" });
      return res.end(body);
    } catch {
      res.writeHead(502, { ...cors });
      return res.end(JSON.stringify({ message: "history fetch failed" }));
    }
  }

  res.writeHead(404, cors);
  res.end("not found");
});

server.listen(PORT, "0.0.0.0", () => console.log("relay listening on", PORT));