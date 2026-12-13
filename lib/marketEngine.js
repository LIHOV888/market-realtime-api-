/**
 * Real-Time Market Data Engine for XAUUSD (GOLD), BTCUSD, and ETHUSD
 *
 * Features:
 * - In-memory OHLCV ring buffer across 7 timeframes (1m, 5m, 15m, 30m, 1h, 4h, 1d)
 *   for < 5ms REST responses (fast-load like TradingView)
 * - Automatic upstream failover: Binance -> Bybit -> OKX (100% free, zero API keys)
 * - Optional Twelve Data upgrade for true Forex Spot XAU/USD (set TWELVEDATA_API_KEY)
 * - Built-in DEMO_MODE for offline/sandbox testing
 * - Live multi-timeframe candle aggregation from every real-time tick
 */
import { EventEmitter } from 'node:events';

export const SYMBOLS = {
  XAUUSD: {
    symbol: 'XAUUSD',
    name: 'Gold / US Dollar',
    shortName: 'GOLD',
    type: 'commodity',
    decimals: 2,
    binance: 'PAXGUSDT',
    bybit: 'PAXGUSDT',
    okx: 'PAXG-USDT',
    twelveData: 'XAU/USD',
  },
  BTCUSD: {
    symbol: 'BTCUSD',
    name: 'Bitcoin / US Dollar',
    shortName: 'BTC',
    type: 'crypto',
    decimals: 2,
    binance: 'BTCUSDT',
    bybit: 'BTCUSDT',
    okx: 'BTC-USDT',
  },
  ETHUSD: {
    symbol: 'ETHUSD',
    name: 'Ethereum / US Dollar',
    shortName: 'ETH',
    type: 'crypto',
    decimals: 2,
    binance: 'ETHUSDT',
    bybit: 'ETHUSDT',
    okx: 'ETH-USDT',
  },
};

export const SYMBOL_ALIASES = {
  XAUUSD: 'XAUUSD',
  XAU: 'XAUUSD',
  GOLD: 'XAUUSD',
  'XAU/USD': 'XAUUSD',
  PAXGUSDT: 'XAUUSD',
  BTCUSD: 'BTCUSD',
  BTC: 'BTCUSD',
  BTCUSDT: 'BTCUSD',
  'BTC/USD': 'BTCUSD',
  ETHUSD: 'ETHUSD',
  ETH: 'ETHUSD',
  ETHUSDT: 'ETHUSD',
  'ETH/USD': 'ETHUSD',
};

export const INTERVALS = {
  '1m': { sec: 60, binance: '1m', bybit: '1', okx: '1m', td: '1min' },
  '5m': { sec: 300, binance: '5m', bybit: '5', okx: '5m', td: '5min' },
  '15m': { sec: 900, binance: '15m', bybit: '15', okx: '15m', td: '15min' },
  '30m': { sec: 1800, binance: '30m', bybit: '30', okx: '30m', td: '30min' },
  '1h': { sec: 3600, binance: '1h', bybit: '60', okx: '1H', td: '1h' },
  '4h': { sec: 14400, binance: '4h', bybit: '240', okx: '4H', td: '4h' },
  '1d': { sec: 86400, binance: '1d', bybit: 'D', okx: '1D', td: '1day' },
};

const MAX_CANDLES = 500;

export function normalizeSymbol(input) {
  if (!input) return null;
  const key = String(input).trim().toUpperCase();
  return SYMBOL_ALIASES[key] || null;
}

export function normalizeInterval(input) {
  if (!input) return '5m';
  const key = String(input).trim().toLowerCase();
  return INTERVALS[key] ? key : null;
}

function roundPrice(val, decimals = 2) {
  const f = 10 ** decimals;
  return Math.round(val * f) / f;
}

export class MarketEngine extends EventEmitter {
  constructor(options = {}) {
    super();
    this.demoMode = Boolean(options.demoMode);
    this.twelveDataKey = options.twelveDataKey || '';
    this.activeProvider = this.demoMode ? 'DEMO_SIMULATOR' : 'CONNECTING';
    this.xauProvider = this.twelveDataKey ? 'TWELVEDATA_SPOT' : 'AUTO';
    this.upstreamConnected = false;
    this.startedAt = Date.now();
    this.tickCount = 0;

    // Latest ticker snapshot per symbol
    this.prices = {};
    // candles[symbol][interval] = Array<{ time, open, high, low, close, volume }>
    this.candles = {};

    for (const sym of Object.keys(SYMBOLS)) {
      this.prices[sym] = {
        symbol: sym,
        name: SYMBOLS[sym].name,
        shortName: SYMBOLS[sym].shortName,
        price: null,
        open24h: null,
        high24h: null,
        low24h: null,
        change24h: 0,
        changePct24h: 0,
        volume24h: 0,
        source: 'INITIALIZING',
        ts: Date.now(),
      };
      this.candles[sym] = {};
      for (const iv of Object.keys(INTERVALS)) {
        this.candles[sym][iv] = [];
      }
    }

    this._ws = null;
    this._tdWs = null;
    this._reconnectTimer = null;
    this._demoTimer = null;
    this._reconnectAttempt = 0;
    this._stopped = false;
  }

  async start() {
    this._stopped = false;
    if (this.demoMode) {
      this._initDemoData();
      this._startDemoTicker();
      return;
    }

    // 1. Seed historical candles across Binance -> Bybit -> OKX
    const provider = await this._bootstrapHistory();
    this.activeProvider = provider;

    // 2. If user supplied a free Twelve Data API key, load true Forex spot XAU/USD
    if (this.twelveDataKey) {
      await this._bootstrapTwelveDataXAU();
      this._connectTwelveDataWS();
    }

    // 3. Connect live upstream WebSocket for real-time ticks
    this._connectUpstreamWS(provider);
  }

  stop() {
    this._stopped = true;
    clearTimeout(this._reconnectTimer);
    clearInterval(this._demoTimer);
    if (this._ws) {
      try { this._ws.close(); } catch {}
    }
    if (this._tdWs) {
      try { this._tdWs.close(); } catch {}
    }
  }

  getPricesSnapshot() {
    return Object.values(this.prices);
  }

  getPrice(symbol) {
    const sym = normalizeSymbol(symbol);
    return sym ? this.prices[sym] : null;
  }

  getCandles(symbol, interval = '5m', limit = 300) {
    const sym = normalizeSymbol(symbol);
    const iv = normalizeInterval(interval);
    if (!sym || !iv) return null;
    const arr = this.candles[sym][iv] || [];
    const safeLimit = Math.max(1, Math.min(Number(limit) || 300, MAX_CANDLES));
    return arr.slice(-safeLimit);
  }

  getHealth() {
    return {
      status: this.upstreamConnected ? 'ok' : 'degraded',
      demoMode: this.demoMode,
      provider: this.activeProvider,
      xauProvider: this.xauProvider,
      upstreamConnected: this.upstreamConnected,
      uptimeSec: Math.floor((Date.now() - this.startedAt) / 1000),
      tickCount: this.tickCount,
      symbols: Object.keys(SYMBOLS),
      intervals: Object.keys(INTERVALS),
      cachedCandles5m: {
        XAUUSD: this.candles.XAUUSD['5m'].length,
        BTCUSD: this.candles.BTCUSD['5m'].length,
        ETHUSD: this.candles.ETHUSD['5m'].length,
      },
    };
  }

  /**
   * Apply a live price tick: updates ticker snapshot AND aggregates
   * into every timeframe's live candle in RAM, then emits 'tick' & 'candle'.
   */
  _applyTick(symbol, price, { volumeDelta = 0, high24h, low24h, open24h, volume24h, source, ts } = {}) {
    if (!SYMBOLS[symbol] || !Number.isFinite(price) || price <= 0) return;

    const nowMs = ts || Date.now();
    const nowSec = Math.floor(nowMs / 1000);
    const decimals = SYMBOLS[symbol].decimals;
    const p = roundPrice(price, decimals);

    const state = this.prices[symbol];
    const prevPrice = state.price;
    state.price = p;
    if (Number.isFinite(open24h) && open24h > 0) state.open24h = roundPrice(open24h, decimals);
    if (!state.open24h) state.open24h = p;
    if (Number.isFinite(high24h) && high24h > 0) {
      state.high24h = roundPrice(high24h, decimals);
    } else {
      state.high24h = state.high24h ? Math.max(state.high24h, p) : p;
    }
    if (Number.isFinite(low24h) && low24h > 0) {
      state.low24h = roundPrice(low24h, decimals);
    } else {
      state.low24h = state.low24h ? Math.min(state.low24h, p) : p;
    }
    if (Number.isFinite(volume24h) && volume24h >= 0) {
      state.volume24h = Math.round(volume24h * 100) / 100;
    } else if (volumeDelta > 0) {
      state.volume24h = Math.round((state.volume24h + volumeDelta) * 100) / 100;
    }

    state.change24h = roundPrice(p - state.open24h, decimals);
    state.changePct24h = state.open24h > 0
      ? Math.round(((p - state.open24h) / state.open24h) * 10000) / 100
      : 0;
    if (source) state.source = source;
    state.ts = nowMs;

    this.tickCount++;

    // Update live candles across ALL intervals in RAM
    const updatedCandles = {};
    for (const [iv, cfg] of Object.entries(INTERVALS)) {
      const bucketTime = Math.floor(nowSec / cfg.sec) * cfg.sec;
      const list = this.candles[symbol][iv];
      const last = list[list.length - 1];

      let bar;
      if (last && last.time === bucketTime) {
        last.high = Math.max(last.high, p);
        last.low = Math.min(last.low, p);
        last.close = p;
        last.volume = Math.round((last.volume + volumeDelta) * 1000) / 1000;
        bar = last;
      } else {
        bar = {
          time: bucketTime,
          open: last ? last.close : p,
          high: p,
          low: p,
          close: p,
          volume: Math.round(volumeDelta * 1000) / 1000,
        };
        list.push(bar);
        if (list.length > MAX_CANDLES) {
          list.shift();
        }
      }
      updatedCandles[iv] = bar;
    }

    const direction = prevPrice == null ? 'flat' : p > prevPrice ? 'up' : p < prevPrice ? 'down' : 'flat';
    this.emit('tick', { ...state, direction });
    this.emit('candles', { symbol, candles: updatedCandles, ts: nowMs });
  }

  /* =====================================================================
   * HISTORICAL BOOTSTRAP WITH AUTO-FAILOVER (Binance -> Bybit -> OKX)
   * ===================================================================== */
  async _bootstrapHistory() {
    const providers = ['BINANCE', 'BYBIT', 'OKX'];
    for (const provider of providers) {
      try {
        console.log(`[MarketEngine] Bootstrapping historical candles from ${provider}...`);
        const ok = await this._fetchAllHistory(provider);
        if (ok) {
          console.log(`[MarketEngine] Successfully loaded history from ${provider}`);
          if (!this.twelveDataKey) {
            this.xauProvider = `${provider}_PAXG_PROXY`;
          }
          return provider;
        }
      } catch (err) {
        console.warn(`[MarketEngine] ${provider} history failed: ${err.message}`);
      }
    }
    console.error('[MarketEngine] All upstream REST providers unreachable; falling back to DEMO simulator.');
    this.demoMode = true;
    this.activeProvider = 'DEMO_FALLBACK';
    this.xauProvider = 'DEMO_SIMULATOR';
    this._initDemoData();
    this._startDemoTicker();
    return 'DEMO_FALLBACK';
  }

  async _fetchAllHistory(provider) {
    const symbolsToLoad = Object.keys(SYMBOLS);
    const intervalsToLoad = Object.keys(INTERVALS);

    // Quick probe on BTCUSD 5m first so we fail fast if geo-blocked
    const probe = await this._fetchKlines(provider, 'BTCUSD', '5m', 250);
    if (!probe || probe.length < 10) return false;
    this.candles.BTCUSD['5m'] = probe;

    // Load remaining symbol/interval pairs concurrently in batches
    const tasks = [];
    for (const sym of symbolsToLoad) {
      for (const iv of intervalsToLoad) {
        if (sym === 'BTCUSD' && iv === '5m') continue;
        tasks.push(async () => {
          const bars = await this._fetchKlines(provider, sym, iv, 250);
          if (bars && bars.length > 0) {
            this.candles[sym][iv] = bars;
          }
        });
      }
    }

    // Run with concurrency = 6
    const concurrency = 6;
    let idx = 0;
    const workers = Array.from({ length: concurrency }, async () => {
      while (idx < tasks.length) {
        const cur = idx++;
        await tasks[cur]();
      }
    });
    await Promise.all(workers);

    // Seed initial price snapshots from 1d + 5m candles
    for (const sym of symbolsToLoad) {
      const m5 = this.candles[sym]['5m'];
      const d1 = this.candles[sym]['1d'];
      const latest = m5[m5.length - 1];
      const today = d1[d1.length - 1];
      if (latest) {
        this._applyTick(sym, latest.close, {
          open24h: today ? today.open : latest.open,
          high24h: today ? today.high : latest.high,
          low24h: today ? today.low : latest.low,
          volume24h: today ? today.volume : latest.volume,
          source: sym === 'XAUUSD' ? `${provider}_PAXG_PROXY` : provider,
        });
      }
    }
    return true;
  }

  async _fetchKlines(provider, sym, iv, limit = 250) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 8000);
    try {
      if (provider === 'BINANCE') {
        const pair = SYMBOLS[sym].binance;
        const binIv = INTERVALS[iv].binance;
        const url = `https://api.binance.com/api/v3/klines?symbol=${pair}&interval=${binIv}&limit=${limit}`;
        const res = await fetch(url, { signal: controller.signal });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const data = await res.json();
        return data.map((k) => ({
          time: Math.floor(k[0] / 1000),
          open: Number(k[1]),
          high: Number(k[2]),
          low: Number(k[3]),
          close: Number(k[4]),
          volume: Number(k[5]),
        }));
      }

      if (provider === 'BYBIT') {
        const pair = SYMBOLS[sym].bybit;
        const byIv = INTERVALS[iv].bybit;
        const url = `https://api.bybit.com/v5/market/kline?category=spot&symbol=${pair}&interval=${byIv}&limit=${limit}`;
        const res = await fetch(url, { signal: controller.signal });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const json = await res.json();
        if (json.retCode !== 0 || !json.result?.list) throw new Error(json.retMsg || 'Bybit error');
        return json.result.list
          .map((k) => ({
            time: Math.floor(Number(k[0]) / 1000),
            open: Number(k[1]),
            high: Number(k[2]),
            low: Number(k[3]),
            close: Number(k[4]),
            volume: Number(k[5]),
          }))
          .reverse();
      }

      if (provider === 'OKX') {
        const pair = SYMBOLS[sym].okx;
        const okxIv = INTERVALS[iv].okx;
        const url = `https://www.okx.com/api/v5/market/candles?instId=${pair}&bar=${okxIv}&limit=${Math.min(limit, 300)}`;
        const res = await fetch(url, { signal: controller.signal });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const json = await res.json();
        if (json.code !== '0' || !json.data) throw new Error(json.msg || 'OKX error');
        return json.data
          .map((k) => ({
            time: Math.floor(Number(k[0]) / 1000),
            open: Number(k[1]),
            high: Number(k[2]),
            low: Number(k[3]),
            close: Number(k[4]),
            volume: Number(k[5]),
          }))
          .reverse();
      }
      return [];
    } finally {
      clearTimeout(timer);
    }
  }

  /* =====================================================================
   * LIVE UPSTREAM WEBSOCKET CONNECTIONS
   * ===================================================================== */
  _connectUpstreamWS(provider) {
    if (this._stopped || provider === 'DEMO_FALLBACK') return;

    let wsUrl;
    if (provider === 'BINANCE') {
      const streams = ['paxgusdt@ticker', 'btcusdt@ticker', 'ethusdt@ticker'].join('/');
      wsUrl = `wss://stream.binance.com:9443/stream?streams=${streams}`;
    } else if (provider === 'BYBIT') {
      wsUrl = 'wss://stream.bybit.com/v5/public/spot';
    } else if (provider === 'OKX') {
      wsUrl = 'wss://ws.okx.com:8443/ws/v5/public';
    } else {
      return;
    }

    console.log(`[MarketEngine] Connecting live WebSocket (${provider})...`);
    const ws = new WebSocket(wsUrl);
    this._ws = ws;

    ws.addEventListener('open', () => {
      console.log(`[MarketEngine] Live WebSocket connected (${provider})`);
      this.upstreamConnected = true;
      this._reconnectAttempt = 0;

      if (provider === 'BYBIT') {
        ws.send(JSON.stringify({
          op: 'subscribe',
          args: ['tickers.PAXGUSDT', 'tickers.BTCUSDT', 'tickers.ETHUSDT'],
        }));
      } else if (provider === 'OKX') {
        ws.send(JSON.stringify({
          op: 'subscribe',
          args: [
            { channel: 'tickers', instId: 'PAXG-USDT' },
            { channel: 'tickers', instId: 'BTC-USDT' },
            { channel: 'tickers', instId: 'ETH-USDT' },
          ],
        }));
      }
    });

    ws.addEventListener('message', (event) => {
      try {
        const msg = JSON.parse(event.data);
        if (provider === 'BINANCE' && msg.data) {
          const d = msg.data;
          const sym = normalizeSymbol(d.s);
          if (!sym) return;
          if (sym === 'XAUUSD' && this.twelveDataKey) return; // Twelve Data handles XAUUSD
          this._applyTick(sym, Number(d.c), {
            open24h: Number(d.o),
            high24h: Number(d.h),
            low24h: Number(d.l),
            volume24h: Number(d.v),
            source: sym === 'XAUUSD' ? 'BINANCE_PAXG_PROXY' : 'BINANCE',
            ts: d.E || Date.now(),
          });
        } else if (provider === 'BYBIT' && msg.topic?.startsWith('tickers.') && msg.data) {
          const d = msg.data;
          const sym = normalizeSymbol(d.symbol);
          if (!sym) return;
          if (sym === 'XAUUSD' && this.twelveDataKey) return;
          this._applyTick(sym, Number(d.lastPrice), {
            open24h: Number(d.prevPrice24h),
            high24h: Number(d.highPrice24h),
            low24h: Number(d.lowPrice24h),
            volume24h: Number(d.volume24h),
            source: sym === 'XAUUSD' ? 'BYBIT_PAXG_PROXY' : 'BYBIT',
            ts: msg.ts || Date.now(),
          });
        } else if (provider === 'OKX' && msg.arg?.channel === 'tickers' && msg.data?.[0]) {
          const d = msg.data[0];
          const raw = d.instId.replace('-', '');
          const sym = normalizeSymbol(raw);
          if (!sym) return;
          if (sym === 'XAUUSD' && this.twelveDataKey) return;
          this._applyTick(sym, Number(d.last), {
            open24h: Number(d.open24h),
            high24h: Number(d.high24h),
            low24h: Number(d.low24h),
            volume24h: Number(d.vol24h),
            source: sym === 'XAUUSD' ? 'OKX_PAXG_PROXY' : 'OKX',
            ts: Number(d.ts) || Date.now(),
          });
        }
      } catch {
        // Ignore malformed upstream message
      }
    });

    const scheduleReconnect = () => {
      if (this._stopped) return;
      this.upstreamConnected = false;
      this._reconnectAttempt++;
      const delay = Math.min(30000, 1000 * 2 ** Math.min(this._reconnectAttempt, 5));
      console.warn(`[MarketEngine] Upstream WS closed. Reconnecting in ${delay}ms...`);
      clearTimeout(this._reconnectTimer);
      this._reconnectTimer = setTimeout(() => this._connectUpstreamWS(provider), delay);
    };

    ws.addEventListener('close', scheduleReconnect);
    ws.addEventListener('error', () => {
      try { ws.close(); } catch {}
    });
  }

  /* =====================================================================
   * OPTIONAL: TWELVE DATA TRUE FOREX SPOT XAU/USD (FREE API KEY)
   * ===================================================================== */
  async _bootstrapTwelveDataXAU() {
    try {
      const ivs = ['1m', '5m', '15m', '30m', '1h', '4h', '1d'];
      for (const iv of ivs) {
        const tdIv = INTERVALS[iv].td;
        const url = `https://api.twelvedata.com/time_series?symbol=XAU/USD&interval=${tdIv}&outputsize=200&apikey=${encodeURIComponent(this.twelveDataKey)}`;
        const res = await fetch(url);
        const json = await res.json();
        if (json.values && Array.isArray(json.values)) {
          this.candles.XAUUSD[iv] = json.values
            .map((v) => ({
              time: Math.floor(new Date(v.datetime.replace(' ', 'T') + 'Z').getTime() / 1000),
              open: Number(v.open),
              high: Number(v.high),
              low: Number(v.low),
              close: Number(v.close),
              volume: Number(v.volume || 0),
            }))
            .reverse();
        }
      }
      const m5 = this.candles.XAUUSD['5m'];
      if (m5.length > 0) {
        const latest = m5[m5.length - 1];
        this._applyTick('XAUUSD', latest.close, { source: 'TWELVEDATA_SPOT' });
      }
      this.xauProvider = 'TWELVEDATA_SPOT';
      console.log('[MarketEngine] Loaded True Forex Spot XAU/USD from Twelve Data');
    } catch (err) {
      console.warn(`[MarketEngine] Twelve Data XAU/USD bootstrap failed: ${err.message}`);
    }
  }

  _connectTwelveDataWS() {
    if (this._stopped || !this.twelveDataKey) return;
    const url = `wss://ws.twelvedata.com/v1/quotes/price?apikey=${encodeURIComponent(this.twelveDataKey)}`;
    const ws = new WebSocket(url);
    this._tdWs = ws;

    ws.addEventListener('open', () => {
      ws.send(JSON.stringify({ action: 'subscribe', params: { symbols: 'XAU/USD' } }));
    });

    ws.addEventListener('message', (event) => {
      try {
        const msg = JSON.parse(event.data);
        if (msg.event === 'price' && msg.symbol === 'XAU/USD' && msg.price) {
          this._applyTick('XAUUSD', Number(msg.price), {
            source: 'TWELVEDATA_SPOT',
            ts: msg.timestamp ? msg.timestamp * 1000 : Date.now(),
          });
        }
      } catch {}
    });

    ws.addEventListener('close', () => {
      if (!this._stopped) {
        setTimeout(() => this._connectTwelveDataWS(), 5000);
      }
    });
  }

  /* =====================================================================
   * BUILT-IN DEMO / SIMULATION MODE (FOR OFFLINE / SANDBOX TESTING)
   * ===================================================================== */
  _initDemoData() {
    const seeds = {
      XAUUSD: { price: 2745.5, vol: 0.00055, baseVol: 180 },
      BTCUSD: { price: 98450.0, vol: 0.0012, baseVol: 42 },
      ETHUSD: { price: 3680.0, vol: 0.0014, baseVol: 650 },
    };

    const nowSec = Math.floor(Date.now() / 1000);

    for (const [sym, cfg] of Object.entries(seeds)) {
      for (const [iv, ivCfg] of Object.entries(INTERVALS)) {
        const count = 250;
        const bars = [];
        const latestBucket = Math.floor(nowSec / ivCfg.sec) * ivCfg.sec;
        let cur = cfg.price * (1 - 0.012);
        const stepVol = cfg.vol * Math.sqrt(ivCfg.sec / 60);

        for (let i = count - 1; i >= 0; i--) {
          const t = latestBucket - i * ivCfg.sec;
          const open = cur;
          const drift = (Math.random() - 0.492) * stepVol * open;
          const close = roundPrice(Math.max(open * 0.5, open + drift), 2);
          const wickUp = Math.abs((Math.random() * 0.8) * stepVol * open);
          const wickDn = Math.abs((Math.random() * 0.8) * stepVol * open);
          const high = roundPrice(Math.max(open, close) + wickUp, 2);
          const low = roundPrice(Math.min(open, close) - wickDn, 2);
          const volume = Math.round(cfg.baseVol * (0.4 + Math.random() * 1.6) * (ivCfg.sec / 300) * 100) / 100;
          bars.push({ time: t, open: roundPrice(open, 2), high, low, close, volume });
          cur = close;
        }
        this.candles[sym][iv] = bars;
      }

      const m5 = this.candles[sym]['5m'];
      const d1 = this.candles[sym]['1d'];
      const last = m5[m5.length - 1];
      const day = d1[d1.length - 1];
      this._applyTick(sym, last.close, {
        open24h: day.open,
        high24h: day.high,
        low24h: day.low,
        volume24h: day.volume,
        source: 'DEMO_SIMULATOR',
      });
    }

    this.upstreamConnected = true;
  }

  _startDemoTicker() {
    const vols = { XAUUSD: 0.00018, BTCUSD: 0.00032, ETHUSD: 0.00038 };
    this._demoTimer = setInterval(() => {
      for (const sym of Object.keys(SYMBOLS)) {
        const cur = this.prices[sym].price;
        const delta = (Math.random() - 0.498) * vols[sym] * cur;
        const next = Math.max(1, cur + delta);
        this._applyTick(sym, next, {
          volumeDelta: Math.random() * 2.5,
          source: 'DEMO_SIMULATOR',
        });
      }
    }, 650);
    this._demoTimer.unref();
  }
}
