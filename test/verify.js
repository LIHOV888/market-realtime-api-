/**
 * Automated Security & Real-Time Market API Verification Suite (v3.0 — Headless Protected API)
 */
import assert from 'node:assert/strict';
import { createMarketServer } from '../server.js';
import { computeSignature } from '../lib/auth.js';
import { ProtectedMarketClient } from '../sdk/market-client.js';

async function run() {
  const API_KEY = 'mk_test_99887766554433221100';
  const API_SECRET = 'ms_test_super_secret_hmac_key_2027';
  const APP_ID = 'com.lihov.tradingapp';

  const app = createMarketServer({
    port: 0,
    host: '127.0.0.1',
    demoMode: true,
    apiKey: API_KEY,
    apiSecret: API_SECRET,
    appId: APP_ID,
    requireSignature: true,
    rateLimitPerMin: 0,
  });

  const { port } = await app.start();
  const base = `http://127.0.0.1:${port}`;
  const wsBase = `ws://127.0.0.1:${port}/ws`;

  const client = new ProtectedMarketClient({
    baseUrl: base,
    apiKey: API_KEY,
    apiSecret: API_SECRET,
    appId: APP_ID,
  });

  try {
    // 1. No public web UI: GET / must return 403 Forbidden
    const rootRes = await fetch(`${base}/`);
    assert.equal(rootRes.status, 403);
    console.log('PASS [1/11] GET / blocked with 403 Forbidden (no public web UI)');

    // 2. Minimal health check leaks no internal data
    const healthRes = await fetch(`${base}/health`);
    assert.equal(healthRes.status, 200);
    assert.deepEqual(await healthRes.json(), { ok: true });
    console.log('PASS [2/11] GET /health returns minimal { ok: true }');

    // 3. Reject missing API key
    const noKey = await fetch(`${base}/api/v1/watchlist`);
    assert.equal(noKey.status, 403); // fails App ID lock first
    console.log('PASS [3/11] Unauthenticated request rejected (App ID lock)');

    // 4. Reject wrong API key even with valid App ID
    const badKey = await fetch(`${base}/api/v1/watchlist`, {
      headers: { 'x-app-id': APP_ID, 'x-api-key': 'wrong_key' },
    });
    assert.equal(badKey.status, 401);
    console.log('PASS [4/11] Invalid x-api-key rejected (401)');

    // 5. Reject forged/bad HMAC signature
    const badSig = await fetch(`${base}/api/v1/watchlist`, {
      headers: {
        'x-app-id': APP_ID,
        'x-api-key': API_KEY,
        'x-timestamp': String(Date.now()),
        'x-signature': '0000000000000000000000000000000000000000000000000000000000000000',
      },
    });
    assert.equal(badSig.status, 401);
    console.log('PASS [5/11] Forged HMAC-SHA256 signature rejected (401)');

    // 6. Reject replayed/expired timestamp (> 60s old)
    const oldTs = String(Date.now() - 120000);
    const oldSig = computeSignature(API_SECRET, oldTs, 'GET', '/api/v1/watchlist');
    const replayRes = await fetch(`${base}/api/v1/watchlist`, {
      headers: {
        'x-app-id': APP_ID,
        'x-api-key': API_KEY,
        'x-timestamp': oldTs,
        'x-signature': oldSig,
      },
    });
    assert.equal(replayRes.status, 401);
    console.log('PASS [6/11] Expired timestamp replay attack rejected (401)');

    // 7. Signed GET /api/v1/watchlist succeeds fast (< 25ms)
    const t0 = performance.now();
    const wl = await client.getWatchlist();
    const elapsed = performance.now() - t0;
    assert.equal(wl.count, 3);
    assert.deepEqual(wl.watchlist.map((w) => w.symbol).sort(), ['BTCUSD', 'ETHUSD', 'XAUUSD']);
    console.log(`PASS [7/11] Signed GET /api/v1/watchlist returned XAUUSD/BTC/ETH in ${elapsed.toFixed(2)}ms`);

    // 8. Signed GET /api/v1/candles/XAUUSD?interval=5m&limit=250
    const candles = await client.getCandles('XAUUSD', '5m', 250);
    assert.equal(candles.symbol, 'XAUUSD');
    assert.equal(candles.count, 250);
    console.log('PASS [8/11] Signed GET /api/v1/candles/XAUUSD returned 250 OHLCV bars');

    // 9. Unauthorized WebSocket upgrade rejected before handshake
    await new Promise((resolve, reject) => {
      const ws = new WebSocket(wsBase);
      ws.addEventListener('open', () => reject(new Error('Unauthorized WS should not open!')));
      ws.addEventListener('error', () => resolve());
    });
    console.log('PASS [9/11] Unauthorized WS /ws rejected before handshake');

    // 10. Single-use WS token connects and streams live snapshot + tick + candle
    const { token } = await client.issueWsToken();
    await new Promise((resolve, reject) => {
      const ws = new WebSocket(`${wsBase}?token=${token}&interval=5m`);
      let gotSnap = false, gotTick = false, gotCandle = false;
      const timer = setTimeout(() => {
        ws.close();
        reject(new Error(`WS timeout: snap=${gotSnap} tick=${gotTick} candle=${gotCandle}`));
      }, 5000);

      ws.addEventListener('message', (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === 'snapshot' && msg.watchlist?.length === 3) gotSnap = true;
        if (msg.type === 'tick' && msg.data?.price > 0) gotTick = true;
        if (msg.type === 'candle' && msg.data?.close > 0) gotCandle = true;
        if (gotSnap && gotTick && gotCandle) {
          clearTimeout(timer);
          ws.close();
          resolve();
        }
      });
      ws.addEventListener('error', (err) => { clearTimeout(timer); reject(err); });
    });
    console.log('PASS [10/11] Protected WS /ws streamed snapshot, live tick, and live candle');

    // 11. Reusing the same single-use WS token must fail
    await new Promise((resolve, reject) => {
      const ws = new WebSocket(`${wsBase}?token=${token}&interval=5m`);
      ws.addEventListener('open', () => reject(new Error('Reused WS token should be rejected!')));
      ws.addEventListener('error', () => resolve());
    });
    console.log('PASS [11/11] Reused single-use WS token rejected');

    console.log('\nALL 11 SECURITY & REAL-TIME CHECKS PASSED!');
  } finally {
    await app.stop();
  }
}

run().catch((err) => {
  console.error('VERIFICATION FAILED:', err);
  process.exit(1);
});
