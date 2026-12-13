/**
 * API Security & Protection Module (Zero Dependencies)
 *
 * Protection Layers:
 * 1. Mandatory API Key (x-api-key) with timing-safe comparison
 * 2. HMAC-SHA256 Request Signing (x-timestamp + x-signature) with 60s replay protection
 * 3. Short-lived Single-Use WebSocket Auth Tokens (POST /api/v1/auth/ws-token)
 * 4. Optional App ID Lock (x-app-id, e.g. com.yourname.app)
 */
import crypto from 'node:crypto';

function timingSafeEqualStr(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

export function computeSignature(secret, timestamp, method, pathWithQuery) {
  const payload = `${timestamp}:${method.toUpperCase()}:${pathWithQuery}`;
  return crypto.createHmac('sha256', secret).update(payload).digest('hex');
}

export class ApiProtector {
  constructor({ apiKey, apiSecret, appId = '', requireSignature = true, maxSkewMs = 60000 } = {}) {
    if (!apiKey) {
      throw new Error('API_KEY is required! Set API_KEY in .env or environment variables.');
    }
    this.apiKey = apiKey;
    this.apiSecret = apiSecret || apiKey;
    this.appId = appId;
    this.requireSignature = Boolean(requireSignature);
    this.maxSkewMs = maxSkewMs;

    // One-time WebSocket tokens: token -> expiresAtMs
    this._wsTokens = new Map();
    this._cleanup = setInterval(() => {
      const now = Date.now();
      for (const [tok, exp] of this._wsTokens.entries()) {
        if (exp <= now) this._wsTokens.delete(tok);
      }
    }, 15000);
    this._cleanup.unref();
  }

  /**
   * Issue a 30-second, single-use WebSocket token (for clients that cannot set WS headers).
   */
  issueWsToken(ttlMs = 30000) {
    const token = crypto.randomBytes(24).toString('hex');
    const expiresAt = Date.now() + ttlMs;
    this._wsTokens.set(token, expiresAt);
    return { token, expiresAt, ttlSec: Math.floor(ttlMs / 1000) };
  }

  consumeWsToken(token) {
    if (!token) return false;
    const exp = this._wsTokens.get(token);
    if (!exp) return false;
    this._wsTokens.delete(token); // single-use
    return exp > Date.now();
  }

  /**
   * Verify an incoming HTTP request (REST or WS upgrade).
   */
  verifyRequest(req, url, { allowWsToken = false } = {}) {
    // 1. Optional single-use WS token (already authenticated via POST /api/v1/auth/ws-token)
    if (allowWsToken) {
      const wsTok = url.searchParams.get('token');
      if (wsTok) {
        if (this.consumeWsToken(wsTok)) return { ok: true, mode: 'ws-token' };
        return { ok: false, status: 401, error: 'Invalid or expired WebSocket token' };
      }
    }

    // 2. Optional App ID lock
    if (this.appId) {
      const gotAppId = String(req.headers['x-app-id'] || '');
      if (!timingSafeEqualStr(gotAppId, this.appId)) {
        return { ok: false, status: 403, error: 'Forbidden: invalid App ID' };
      }
    }

    // 3. Mandatory API Key (header only for security; no query string leaks!)
    const gotKey = String(req.headers['x-api-key'] || '');
    if (!gotKey || !timingSafeEqualStr(gotKey, this.apiKey)) {
      return { ok: false, status: 401, error: 'Unauthorized: missing or invalid x-api-key' };
    }

    // 4. Optional/Default HMAC-SHA256 Request Signature + Replay Window
    if (this.requireSignature) {
      const tsHeader = String(req.headers['x-timestamp'] || '');
      const sigHeader = String(req.headers['x-signature'] || '');
      const tsNum = Number(tsHeader);

      if (!tsHeader || !sigHeader || !Number.isFinite(tsNum)) {
        return {
          ok: false,
          status: 401,
          error: 'Unauthorized: missing x-timestamp or x-signature',
        };
      }

      if (Math.abs(Date.now() - tsNum) > this.maxSkewMs) {
        return {
          ok: false,
          status: 401,
          error: 'Unauthorized: request timestamp expired (replay protection)',
        };
      }

      const pathWithQuery = url.pathname + url.search;
      const expected = computeSignature(this.apiSecret, tsHeader, req.method || 'GET', pathWithQuery);
      if (!timingSafeEqualStr(sigHeader.toLowerCase(), expected)) {
        return { ok: false, status: 401, error: 'Unauthorized: invalid HMAC signature' };
      }
    }

    return { ok: true, mode: this.requireSignature ? 'hmac' : 'api-key' };
  }

  shutdown() {
    clearInterval(this._cleanup);
    this._wsTokens.clear();
  }
}
