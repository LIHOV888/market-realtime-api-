/**
 * Protected Real-Time Market API Client SDK (Node.js 22+ / React Native / Backend-for-App)
 * Uses HMAC-SHA256 request signing + single-use WebSocket tokens.
 */
import crypto from 'node:crypto';

export class ProtectedMarketClient {
  constructor({ baseUrl, apiKey, apiSecret, appId = '' }) {
    this.baseUrl = String(baseUrl).replace(/\/+$/, '');
    this.apiKey = apiKey;
    this.apiSecret = apiSecret || apiKey;
    this.appId = appId;
    this._ws = null;
  }

  _signHeaders(method, pathWithQuery) {
    const ts = String(Date.now());
    const sig = crypto
      .createHmac('sha256', this.apiSecret)
      .update(`${ts}:${method.toUpperCase()}:${pathWithQuery}`)
      .digest('hex');
    const headers = {
      'x-api-key': this.apiKey,
      'x-timestamp': ts,
      'x-signature': sig,
    };
    if (this.appId) headers['x-app-id'] = this.appId;
    return headers;
  }

  async _request(method, pathWithQuery) {
    const res = await fetch(`${this.baseUrl}${pathWithQuery}`, {
      method,
      headers: this._signHeaders(method, pathWithQuery),
    });
    if (!res.ok) throw new Error(`HTTP ${res.status}: ${await res.text()}`);
    return res.json();
  }

  getStatus() { return this._request('GET', '/api/v1/status'); }
  getWatchlist() { return this._request('GET', '/api/v1/watchlist'); }
  getPrices() { return this._request('GET', '/api/v1/prices'); }
  getPrice(symbol) { return this._request('GET', `/api/v1/price/${encodeURIComponent(symbol)}`); }
  getCandles(symbol, interval = '5m', limit = 300) {
    return this._request('GET', `/api/v1/candles/${encodeURIComponent(symbol)}?interval=${encodeURIComponent(interval)}&limit=${limit}`);
  }
  issueWsToken() { return this._request('POST', '/api/v1/auth/ws-token'); }

  /**
   * Connect to protected /ws using a short-lived single-use token (never exposes API_KEY in URL).
   */
  async connectStream({ symbols = ['XAUUSD', 'BTCUSD', 'ETHUSD'], interval = '5m', onSnapshot, onTick, onCandle } = {}) {
    const { token } = await this.issueWsToken();
    const wsOrigin = this.baseUrl.replace(/^http/i, 'ws');
    const wsUrl = `${wsOrigin}/ws?token=${encodeURIComponent(token)}&symbols=${symbols.join(',')}&interval=${encodeURIComponent(interval)}`;
    const ws = new WebSocket(wsUrl);
    this._ws = ws;

    ws.addEventListener('message', (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.type === 'snapshot' && onSnapshot) onSnapshot(msg);
      if (msg.type === 'tick' && onTick) onTick(msg.data);
      if (msg.type === 'candle' && onCandle) onCandle(msg);
    });
    return ws;
  }

  disconnect() {
    if (this._ws) {
      try { this._ws.close(); } catch {}
      this._ws = null;
    }
  }
}
