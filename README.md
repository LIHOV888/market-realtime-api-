# Protected Headless Real-Time Market API (XAUUSD GOLD · BTC · ETH)

A **$0 free-tier, zero-dependency, app-only** real-time REST + WebSocket Market Data API server with **multi-layer API protection** and **no public website**.

## Built-In API Protection
1. **No Public Web UI**: Visiting `/` in a browser returns `403 Forbidden`.
2. **Mandatory API Key (`x-api-key`)**: Verified with timing-safe comparison (`crypto.timingSafeEqual`).
3. **HMAC-SHA256 Request Signing (`x-timestamp` + `x-signature`)**:
   - Signature formula: `HMAC_SHA256(API_SECRET, "${timestamp}:${METHOD}:${pathWithQuery}")`
   - Automatic **60-second replay protection** — stolen requests expire immediately.
4. **App ID Lock (`x-app-id`)**: Optionally restrict access strictly to your app's package ID (e.g. `com.lihov.tradingapp`).
5. **Protected WebSocket (`/ws`)**: Authenticated **before** handshake completes, via signed headers (Android OkHttp) or **30-second single-use tokens** (`POST /api/v1/auth/ws-token`).
6. **No Rate Limit By Default**: `RATE_LIMIT_PER_MIN=0` (unlimited) + single upstream WebSocket fan-out from **Binance → Bybit → OKX**.

---

## Protected API Endpoints
- `GET  /health` — Minimal `{ "ok": true }` for Render / UptimeRobot keep-alive.
- `POST /api/v1/auth/ws-token` — Issue a 30s single-use WebSocket token.
- `GET  /api/v1/status` — Protected server health, provider, WS client count.
- `GET  /api/v1/symbols` — Supported symbols (`XAUUSD`, `BTCUSD`, `ETHUSD`) and timeframes.
- `GET  /api/v1/watchlist` — Enriched live watchlist with 24h change, high/low, volume, and 24h range %.
- `GET  /api/v1/prices` — Instant live snapshot of all 3 assets.
- `GET  /api/v1/price/:symbol` — Single live price (aliases: `GOLD`, `XAU`, `BTC`, `ETH`).
- `GET  /api/v1/candles/:symbol?interval=5m&limit=300` — TradingView-ready OHLCV JSON (`1m`, `5m`, `15m`, `30m`, `1h`, `4h`, `1d`).
- `WS   /ws` — Real-time `snapshot`, `tick`, and `candle` stream.

---

## Easy Integration Into Your Android App (Code on the Go)
Everything you need is inside **`android-app-kit/`**:
1. Copy `android-app-kit/MarketApiClient.kt` into your app — handles **HMAC-SHA256 signing**, `x-api-key`, `x-app-id`, REST watchlist/candles, and live WebSocket streaming automatically.
2. Copy `android-app-kit/local_chart.html` into `app/src/main/assets/local_chart.html` — renders a **TradingView-style candlestick chart + volume + EMA 20** locally inside your app's `WebView` with **zero public website** on your server.
3. Follow `android-app-kit/MainActivityExample.kt` to connect them in ~30 lines of Kotlin.

For JS / React Native / Node apps, use `sdk/market-client.js` (`ProtectedMarketClient`).

---

## Deploy Free From Your Phone (Render.com)
1. Upload this folder to a **private GitHub repo**.
2. Open **render.com** → **New +** → **Web Service** → connect your repo.
3. `render.yaml` automatically configures Node 22, Free plan, `REQUIRE_SIGNATURE=true`, `RATE_LIMIT_PER_MIN=0`, and **auto-generates strong `API_KEY` and `API_SECRET` values**.
4. Copy `API_KEY` and `API_SECRET` from Render's **Environment** tab into your app's `MarketApiClient`.
5. *(Recommended for 24/7 instant load)* Ping `https://your-app.onrender.com/health` every 5–10 minutes with free **UptimeRobot** so Render never sleeps.
