/**
 * Zero-dependency RFC 6455 WebSocket Server for Node.js
 * Supports text frames, ping/pong heartbeats, close handshakes,
 * 7/16/64-bit payload lengths, and backpressure protection.
 */
import crypto from 'node:crypto';
import { EventEmitter } from 'node:events';

const WS_MAGIC = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

export class WebSocketClient extends EventEmitter {
  constructor(socket, req) {
    super();
    this.socket = socket;
    this.req = req;
    this.id = crypto.randomUUID();
    this.isAlive = true;
    this.closed = false;
    this.buffer = Buffer.alloc(0);
    this.subscriptions = new Set(['XAUUSD', 'BTCUSD', 'ETHUSD']);
    this.candleInterval = '5m';

    socket.setNoDelay(true);
    socket.on('data', (chunk) => this._onData(chunk));
    socket.on('close', () => this._handleClose());
    socket.on('error', () => this._handleClose());
  }

  _handleClose() {
    if (this.closed) return;
    this.closed = true;
    this.emit('close');
  }

  _onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);

    while (this.buffer.length >= 2) {
      const byte1 = this.buffer[0];
      const byte2 = this.buffer[1];

      const opcode = byte1 & 0x0f;
      const masked = (byte2 & 0x80) !== 0;
      let payloadLen = byte2 & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (this.buffer.length < 4) return;
        payloadLen = this.buffer.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (this.buffer.length < 10) return;
        const bigLen = this.buffer.readBigUInt64BE(2);
        if (bigLen > 1024n * 1024n) {
          this.close(1009, 'Payload too large');
          return;
        }
        payloadLen = Number(bigLen);
        offset = 10;
      }

      const maskBytes = masked ? 4 : 0;
      const frameLen = offset + maskBytes + payloadLen;
      if (this.buffer.length < frameLen) return;

      let payload = this.buffer.subarray(offset + maskBytes, frameLen);
      if (masked) {
        const mask = this.buffer.subarray(offset, offset + 4);
        const unmasked = Buffer.allocUnsafe(payloadLen);
        for (let i = 0; i < payloadLen; i++) {
          unmasked[i] = payload[i] ^ mask[i & 3];
        }
        payload = unmasked;
      }

      this.buffer = this.buffer.subarray(frameLen);

      if (opcode === 0x8) {
        // Close frame
        this.close(1000, 'Normal closure');
        return;
      } else if (opcode === 0x9) {
        // Ping -> reply with Pong
        this._sendFrame(0x0a, payload);
      } else if (opcode === 0x0a) {
        // Pong
        this.isAlive = true;
      } else if (opcode === 0x1) {
        // Text frame
        this.isAlive = true;
        this.emit('message', payload.toString('utf8'));
      }
    }
  }

  _sendFrame(opcode, payloadBuf) {
    if (this.closed || this.socket.destroyed) return false;
    // Drop non-control frames if client is severely backed up (> 512KB)
    if (opcode === 0x1 && this.socket.writableLength > 512 * 1024) {
      return false;
    }

    const len = payloadBuf.length;
    let header;
    if (len < 126) {
      header = Buffer.allocUnsafe(2);
      header[0] = 0x80 | opcode;
      header[1] = len;
    } else if (len < 65536) {
      header = Buffer.allocUnsafe(4);
      header[0] = 0x80 | opcode;
      header[1] = 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.allocUnsafe(10);
      header[0] = 0x80 | opcode;
      header[1] = 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }

    try {
      this.socket.write(Buffer.concat([header, payloadBuf]));
      return true;
    } catch {
      this._handleClose();
      return false;
    }
  }

  sendJSON(obj) {
    return this.send(JSON.stringify(obj));
  }

  send(text) {
    return this._sendFrame(0x1, Buffer.from(text, 'utf8'));
  }

  ping() {
    this._sendFrame(0x9, Buffer.alloc(0));
  }

  close(code = 1000, reason = '') {
    if (this.closed) return;
    const reasonBuf = Buffer.from(reason, 'utf8');
    const payload = Buffer.allocUnsafe(2 + reasonBuf.length);
    payload.writeUInt16BE(code, 0);
    reasonBuf.copy(payload, 2);
    this._sendFrame(0x8, payload);
    this.closed = true;
    try {
      this.socket.end();
    } catch {
      // ignore
    }
    this.emit('close');
  }
}

export class SimpleWebSocketServer extends EventEmitter {
  constructor({ path = '/ws', heartbeatMs = 25000 } = {}) {
    super();
    this.path = path;
    this.clients = new Set();
    this._heartbeatTimer = setInterval(() => {
      for (const client of this.clients) {
        if (!client.isAlive) {
          client.close(1001, 'Heartbeat timeout');
          this.clients.delete(client);
          continue;
        }
        client.isAlive = false;
        client.ping();
      }
    }, heartbeatMs);
    this._heartbeatTimer.unref();
  }

  handleUpgrade(req, socket, head) {
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    if (url.pathname !== this.path) {
      socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }

    const key = req.headers['sec-websocket-key'];
    const upgrade = (req.headers.upgrade || '').toLowerCase();
    if (!key || upgrade !== 'websocket') {
      socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }

    const accept = crypto
      .createHash('sha1')
      .update(key + WS_MAGIC)
      .digest('base64');

    const headers = [
      'HTTP/1.1 101 Switching Protocols',
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Accept: ${accept}`,
      '\r\n',
    ].join('\r\n');

    socket.write(headers);

    const client = new WebSocketClient(socket, req);
    this.clients.add(client);
    client.on('close', () => this.clients.delete(client));

    if (head && head.length > 0) {
      client._onData(head);
    }

    this.emit('connection', client, req, url);
  }

  broadcast(payloadObj, filterFn = null) {
    const text = JSON.stringify(payloadObj);
    for (const client of this.clients) {
      if (client.closed) continue;
      if (filterFn && !filterFn(client)) continue;
      client.send(text);
    }
  }

  shutdown() {
    clearInterval(this._heartbeatTimer);
    for (const client of this.clients) {
      client.close(1001, 'Server shutting down');
    }
    this.clients.clear();
  }
}
