/**
 * Headless Protected Real-Time Market Data API Server (v3.0 — App-Only, No Web UI)
 * Instruments: XAUUSD (GOLD/USD), BTCUSD (BTC/USD), ETHUSD (ETH/USD)
 *
 * Security:
 * - No public web UI (GET / returns 403 Forbidden)
 * - Mandatory x-api-key header (timing-safe verification)
 * - HMAC-SHA256 request signing (x-timestamp + x-signature, 60s replay protection)
 * - Optional x-app-id lock (e.g. com.lihov.tradingapp)
 * - Single-use 30s WebSocket tokens via POST /api/v1/auth/ws-token
 * - No rate limit by default (RATE_LIMIT_PER_MIN=0)
 *
 * Protected Endpoints:
 *   GET  /health                              -> Minimal { "ok": true } for cloud health checks
 *   POST /api/v1/auth/ws-token                -> Issue 30s single-use WebSocket token
 *   GET  /api/v1/status                       -> Detailed server/upstream health (protected)
 *   GET  /api/v1/symbols                      -> Supported symbols & timeframes
 *   GET  /api/v1/watchlist                    -> Enriched live watchlist (24h range, vol, change)
 *   GET  /api/v1/prices                       -> Instant live prices snapshot (< 5ms)
 *   GET  /api/v1/price/:symbol                -> Single live price (aliases: GOLD, BTC, ETH)
 *   GET  /api/v1/candles/:symbol              -> OHLCV candles (?interval=5m&limit=300)
 *   WS   /ws                                  -> Protected real-time tick & candle stream
 */
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import zlib from 'node:zlib';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { SimpleWebSocketServer } from './lib/wsServer.js';
import { ApiProtector } from './lib/auth.js';
import {
  MarketEngine,
  SYMBOLS,
  INTERVALS,
  normalizeSymbol,
  normalizeInterval,
} from './lib/marketEngine.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function loadEnvFile() {
  const envPath = path.join(__dirname, '.env');
  if (!fs.existsSync(envPath)) return;
  const lines = fs.readFileSync(envPath, 'utf8').split(/\r?\n/);
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;
    const eq = trimmed.indexOf('=');
    if (eq === -1) continue;
    const key = trimmed.slice(0, eq).trim();
    let val = trimmed.slice(eq + 1).trim();
    if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
      val = val.slice(1, -1);
    }
    if (!(key in process.env)) {
      process.env[key] = val;
    }
  }
}

loadEnvFile();

export function createMarketServer(customConfig = {}) {
  let apiKey = customConfig.apiKey ?? process.env.API_KEY ?? '';
  let apiSecret = customConfig.apiSecret ?? process.env.API_SECRET ?? '';

  // Fail-closed: never start unprotected; generate ephemeral credentials if omitted
  if (!apiKey) {
    apiKey = 'mk_live_' + crypto.randomBytes(24).toString('hex');
    apiSecret = apiSecret || 'ms_live_' + crypto.randomBytes(32).toString('hex');
    console.warn('[Security] WARNING: API_KEY was not set. Generated temporary credentials for this run:');
    console.warn(`           API_KEY=${apiKey}`);
    console.warn(`           API_SECRET=${apiSecret}`);
  }
  if (!apiSecret) apiSecret = apiKey;

  const config = {
    port: Number(customConfig.port ?? process.env.PORT ?? 3000),
    host: customConfig.host ?? process.env.HOST ?? '0.0.0.0',
    apiKey,
    apiSecret,
    appId: customConfig.appId ?? process.env.APP_ID ?? '',
    requireSignature:
      customConfig.requireSignature !== undefined
        ? Boolean(customConfig.requireSignature)
        : (process.env.REQUIRE_SIGNATURE ?? 'true') !== 'false',
    demoMode: customConfig.demoMode ?? process.env.DEMO_MODE === 'true',
    twelveDataKey: customConfig.twelveDataKey ?? process.env.TWELVEDATA_API_KEY ?? '',
    rateLimitPerMin: Number(customConfig.rateLimitPerMin ?? process.env.RATE_LIMIT_PER_MIN ?? 0),
    allowedOrigins: (customConfig.allowedOrigins ?? process.env.ALLOWED_ORIGINS ?? '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean),
  };

  const protector = new ApiProtector({
    apiKey: config.apiKey,
    apiSecret: config.apiSecret,
    appId: config.appId,
    requireSignature: config.requireSignature,
  });

  const engine = new MarketEngine({
    demoMode: config.demoMode,
    twelveDataKey: config.twelveDataKey,
  });

  const wss = new SimpleWebSocketServer({ path: '/ws', heartbeatMs: 25000 });

  // Optional per-IP rate limiter (0 = unlimited / no rate limit)
  const rateBuckets = new Map();
  const rateCleanup = setInterval(() => {
    const cutoff = Date.now() - 60000;
    for (const [ip, hits] of rateBuckets.entries()) {
      const kept = hits.filter((t) => t > cutoff);
      if (kept.length === 0) rateBuckets.delete(ip);
      else rateBuckets.set(ip, kept);
    }
  }, 30000);
  rateCleanup.unref();

  function checkRateLimit(req) {
    if (config.rateLimitPerMin <= 0) return true;
    const ip =
      (req.headers['x-forwarded-for'] || '').split(',')[0].trim() ||
      req.socket.remoteAddress ||
      'unknown';
    const now = Date.now();
    const cutoff = now - 60000;
    const hits = (rateBuckets.get(ip) || []).filter((t) => t > cutoff);
    if (hits.length >= config.rateLimitPerMin) return false;
    hits.push(now);
    rateBuckets.set(ip, hits);
    return true;
  }

  function securityHeaders(req) {
    const h = {
      'X-Content-Type-Options': 'nosniff',
      'X-Frame-Options': 'DENY',
      'Referrer-Policy': 'no-referrer',
      'Cache-Control': 'no-store',
    };
    const origin = req.headers.origin;
    if (origin && (config.allowedOrigins.includes('*') || config.allowedOrigins.includes(origin))) {
      h['Access-Control-Allow-Origin'] = origin;
      h['Access-Control-Allow-Methods'] = 'GET, POST, OPTIONS';
      h['Access-Control-Allow-Headers'] = 'Content-Type, x-api-key, x-timestamp, x-signature, x-app-id';
    }
    return h;
  }

  function sendJSON(req, res, status, data) {
    const raw = Buffer.from(JSON.stringify(data), 'utf8');
    const acceptEnc = String(req.headers['accept-encoding'] || '');
    const useGzip = raw.length > 1024 && acceptEnc.includes('gzip');
    const body = useGzip ? zlib.gzipSync(raw, { level: 4 }) : raw;

    const headers = {
      'Content-Type': 'application/json; charset=utf-8',
      'Content-Length': String(body.length),
      ...securityHeaders(req),
    };
    if (useGzip) headers['Content-Encoding'] = 'gzip';

    res.writeHead(status, headers);
    res.end(body);
  }

  function buildWatchlist() {
    return engine.getPricesSnapshot().map((p) => {
      const range = (p.high24h || 0) - (p.low24h || 0);
      const rangePct24h =
        range > 0 && p.price != null
          ? Math.max(0, Math.min(100, Math.round(((p.price - p.low24h) / range) * 1000) / 10))
          : 50;
      return {
        ...p,
        type: SYMBOLS[p.symbol]?.type || 'crypto',
        decimals: SYMBOLS[p.symbol]?.decimals ?? 2,
        rangePct24h,
      };
    });
  }

  // Fan out live ticks & candles to authenticated WebSocket clients
  engine.on('tick', (tick) => {
    wss.broadcast(
      { type: 'tick', data: tick },
      (client) => client.subscriptions.has(tick.symbol)
    );
  });

  engine.on('candles', ({ symbol, candles, ts }) => {
    for (const client of wss.clients) {
      if (client.closed) continue;
      if (!client.subscriptions.has(symbol)) continue;
      const bar = candles[client.candleInterval];
      if (!bar) continue;
      client.sendJSON({
        type: 'candle',
        symbol,
        interval: client.candleInterval,
        data: bar,
        ts,
      });
    }
  });

  wss.on('connection', (client, req, url) => {
    const qSymbols = url.searchParams.get('symbols');
    if (qSymbols) {
      const parsed = qSymbols.split(',').map((s) => normalizeSymbol(s)).filter(Boolean);
      if (parsed.length > 0) client.subscriptions = new Set(parsed);
    }
    const qInterval = normalizeInterval(url.searchParams.get('interval'));
    if (qInterval) client.candleInterval = qInterval;

    client.sendJSON({
      type: 'snapshot',
      provider: engine.activeProvider,
      xauProvider: engine.xauProvider,
      interval: client.candleInterval,
      watchlist: buildWatchlist(),
      ts: Date.now(),
    });

    client.on('message', (raw) => {
      try {
        const msg = JSON.parse(raw);
        if (msg.action === 'ping') {
          client.sendJSON({ type: 'pong', ts: Date.now() });
          return;
        }
        if (msg.action === 'subscribe') {
          if (Array.isArray(msg.symbols)) {
            const valid = msg.symbols.map(normalizeSymbol).filter(Boolean);
            if (valid.length > 0) client.subscriptions = new Set(valid);
          }
          if (msg.interval) {
            const iv = normalizeInterval(msg.interval);
            if (iv) client.candleInterval = iv;
          }
          client.sendJSON({
            type: 'subscribed',
            symbols: Array.from(client.subscriptions),
            interval: client.candleInterval,
            ts: Date.now(),
          });
          return;
        }
        if (msg.action === 'unsubscribe' && Array.isArray(msg.symbols)) {
          for (const s of msg.symbols) {
            const sym = normalizeSymbol(s);
            if (sym) client.subscriptions.delete(sym);
          }
          client.sendJSON({
            type: 'subscribed',
            symbols: Array.from(client.subscriptions),
            interval: client.candleInterval,
            ts: Date.now(),
          });
        }
      } catch {
        client.sendJSON({ type: 'error', error: 'Invalid JSON payload' });
      }
    });
  });

  const server = http.createServer((req, res) => {
    const startMs = Date.now();
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    const pathname = url.pathname.replace(/\/+$/, '') || '/';

    if (req.method === 'OPTIONS') {
      res.writeHead(204, securityHeaders(req));
      res.end();
      return;
    }

    // Minimal public health check for Render / UptimeRobot (leaks zero internal data)
    if (req.method === 'GET' && pathname === '/health') {
      sendJSON(req, res, 200, { ok: true });
      return;
    }

    // No public web UI — block root & non-API paths
    if (!pathname.startsWith('/api/v1/')) {
      sendJSON(req, res, 403, { error: 'Forbidden' });
      return;
    }

    // Optional rate limit
    if (!checkRateLimit(req)) {
      sendJSON(req, res, 429, { error: 'Rate limit exceeded' });
      return;
    }

    // Strict API protection (API Key + HMAC-SHA256 + optional App ID)
    const auth = protector.verifyRequest(req, url, { allowWsToken: false });
    if (!auth.ok) {
      sendJSON(req, res, auth.status, { error: auth.error });
      return;
    }

    // POST /api/v1/auth/ws-token -> single-use 30s WebSocket token
    if (req.method === 'POST' && pathname === '/api/v1/auth/ws-token') {
      const tok = protector.issueWsToken(30000);
      sendJSON(req, res, 200, { ...tok, ts: Date.now() });
      return;
    }

    if (req.method !== 'GET') {
      sendJSON(req, res, 405, { error: 'Method Not Allowed' });
      return;
    }

    // GET /api/v1/status (protected detailed health)
    if (pathname === '/api/v1/status') {
      sendJSON(req, res, 200, {
        ...engine.getHealth(),
        wsClients: wss.clients.size,
        authMode: config.requireSignature ? 'api-key+hmac-sha256' : 'api-key',
        appIdLocked: Boolean(config.appId),
        latencyMs: Date.now() - startMs,
        ts: Date.now(),
      });
      return;
    }

    // GET /api/v1/symbols
    if (pathname === '/api/v1/symbols') {
      sendJSON(req, res, 200, {
        symbols: Object.values(SYMBOLS).map(({ symbol, name, shortName, type, decimals }) => ({
          symbol,
          name,
          shortName,
          type,
          decimals,
        })),
        intervals: Object.keys(INTERVALS),
        ts: Date.now(),
      });
      return;
    }

    // GET /api/v1/watchlist
    if (pathname === '/api/v1/watchlist') {
      sendJSON(req, res, 200, {
        provider: engine.activeProvider,
        xauProvider: engine.xauProvider,
        count: 3,
        watchlist: buildWatchlist(),
        latencyMs: Date.now() - startMs,
        ts: Date.now(),
      });
      return;
    }

    // GET /api/v1/prices
    if (pathname === '/api/v1/prices') {
      sendJSON(req, res, 200, {
        provider: engine.activeProvider,
        xauProvider: engine.xauProvider,
        count: 3,
        data: engine.getPricesSnapshot(),
        latencyMs: Date.now() - startMs,
        ts: Date.now(),
      });
      return;
    }

    // GET /api/v1/price/:symbol
    if (pathname.startsWith('/api/v1/price/')) {
      const rawSym = decodeURIComponent(pathname.slice('/api/v1/price/'.length));
      const price = engine.getPrice(rawSym);
      if (!price) {
        sendJSON(req, res, 404, { error: `Unsupported symbol '${rawSym}'`, supported: Object.keys(SYMBOLS) });
        return;
      }
      sendJSON(req, res, 200, { data: price, latencyMs: Date.now() - startMs, ts: Date.now() });
      return;
    }

    // GET /api/v1/candles/:symbol?interval=5m&limit=300
    if (pathname.startsWith('/api/v1/candles/')) {
      const rawSym = decodeURIComponent(pathname.slice('/api/v1/candles/'.length));
      const sym = normalizeSymbol(rawSym);
      if (!sym) {
        sendJSON(req, res, 404, { error: `Unsupported symbol '${rawSym}'`, supported: Object.keys(SYMBOLS) });
        return;
      }
      const rawIv = url.searchParams.get('interval') || '5m';
      const iv = normalizeInterval(rawIv);
      if (!iv) {
        sendJSON(req, res, 400, { error: `Unsupported interval '${rawIv}'`, supported: Object.keys(INTERVALS) });
        return;
      }
      const limit = Number(url.searchParams.get('limit') || 300);
      const candles = engine.getCandles(sym, iv, limit);
      sendJSON(req, res, 200, {
        symbol: sym,
        interval: iv,
        count: candles.length,
        latest: engine.getPrice(sym),
        candles,
        latencyMs: Date.now() - startMs,
        ts: Date.now(),
      });
      return;
    }

    sendJSON(req, res, 404, { error: 'Not Found' });
  });

  server.keepAliveTimeout = 65000;
  server.headersTimeout = 66000;

  // Authenticate WebSocket BEFORE completing handshake (rejects unauthorized sockets immediately)
  server.on('upgrade', (req, socket, head) => {
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    const auth = protector.verifyRequest(req, url, { allowWsToken: true });
    if (!auth.ok) {
      const statusText = auth.status === 403 ? 'Forbidden' : 'Unauthorized';
      socket.write(
        `HTTP/1.1 ${auth.status} ${statusText}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n${JSON.stringify({ error: auth.error })}`
      );
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head);
  });

  async function start() {
    await engine.start();
    await new Promise((resolve) => server.listen(config.port, config.host, resolve));
    const addr = server.address();
    console.log(
      `[Server] Protected Headless Market API v3.0 running on http://${config.host}:${addr.port} (provider=${engine.activeProvider}, hmac=${config.requireSignature})`
    );
    return { port: addr.port, host: config.host };
  }

  async function stop() {
    clearInterval(rateCleanup);
    protector.shutdown();
    engine.stop();
    wss.shutdown();
    await new Promise((resolve) => server.close(resolve));
  }

  return { server, engine, wss, protector, start, stop, config };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const app = createMarketServer();
  app.start().catch((err) => {
    console.error('[Server] Fatal startup error:', err);
    process.exit(1);
  });

  const graceful = async () => {
    console.log('\n[Server] Shutting down...');
    await app.stop();
    process.exit(0);
  };
  process.on('SIGINT', graceful);
  process.on('SIGTERM', graceful);
}
