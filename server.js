#!/usr/bin/env node
/**
 * Slovotron Kick — Zero-dependency server & Kick Centrifugo realtime chat relay.
 *
 * Why a lightweight server is included:
 * Since October 2026, Kick migrated live chat from Pusher to Centrifugo
 * (wss://realtime.<region>.platform.kick.com/connection/websocket) and requires
 * `Origin: https://kick.com` on both the auth endpoints and the WebSocket handshake.
 * Browsers block spoofing `Origin` from third-party pages, so this built-in Node.js
 * server serves the Slovotron UI (including OBS Browser Source) AND relays Kick's
 * live chat over Server-Sent Events (SSE) with zero npm dependencies (Node 18+).
 */

const http = require('node:http');
const https = require('node:https');
const tls = require('node:tls');
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const { URL } = require('node:url');

const PORT = Number(process.env.PORT) || 3000;
const HOST = process.env.HOST || '0.0.0.0';
const PUBLIC_ROOT = __dirname;

const KICK_ORIGIN = 'https://kick.com';
// Kick's security policy blocks spoofed full Chrome UAs from non-browser TLS fingerprints,
// while 'Mozilla/5.0' passes cleanly on kick.com/api/v2 and web.kick.com.
const KICK_UA = 'Mozilla/5.0';

const MIME_TYPES = {
    '.html': 'text/html; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.js': 'application/javascript; charset=utf-8',
    '.json': 'application/json; charset=utf-8',
    '.ico': 'image/x-icon',
    '.png': 'image/png',
    '.jpg': 'image/jpeg',
    '.jpeg': 'image/jpeg',
    '.gif': 'image/gif',
    '.svg': 'image/svg+xml',
    '.webp': 'image/webp',
    '.avif': 'image/avif',
    '.mp3': 'audio/mpeg',
    '.wav': 'audio/wav',
    '.ogg': 'audio/ogg'
};

// --- Minimal HTTPS JSON helper (zero external deps, works on Node 18+) -------

function httpsRequest(urlString, { method = 'GET', headers = {}, body = null, timeoutMs = 10000 } = {}) {
    return new Promise((resolve, reject) => {
        const url = new URL(urlString);
        const payload = body ? (typeof body === 'string' ? body : JSON.stringify(body)) : null;
        const reqHeaders = {
            'User-Agent': KICK_UA,
            'Accept': 'application/json',
            ...headers
        };
        if (payload) {
            reqHeaders['Content-Length'] = Buffer.byteLength(payload);
        }

        const req = https.request(
            {
                protocol: url.protocol,
                hostname: url.hostname,
                port: url.port || 443,
                path: url.pathname + url.search,
                method,
                headers: reqHeaders
            },
            (res) => {
                const chunks = [];
                res.on('data', (chunk) => chunks.push(chunk));
                res.on('end', () => {
                    const text = Buffer.concat(chunks).toString('utf8');
                    resolve({ status: res.statusCode || 0, headers: res.headers, text });
                });
            }
        );

        req.setTimeout(timeoutMs, () => {
            req.destroy(new Error(`Request timeout (${timeoutMs}ms): ${urlString}`));
        });
        req.on('error', reject);
        if (payload) req.write(payload);
        req.end();
    });
}

// --- Minimal RFC-6455 TLS WebSocket Client (zero npm dependencies!) ----------

class SimpleTlsWebSocket {
    constructor(urlString, { headers = {} } = {}) {
        this.url = new URL(urlString);
        this.headers = headers;
        this.socket = null;
        this.readyState = 0; // 0=CONNECTING, 1=OPEN, 2=CLOSING, 3=CLOSED
        this._buffer = Buffer.alloc(0);
        this._fragments = [];
        this._fragOpcode = 0;

        this.onopen = null;
        this.onmessage = null;
        this.onerror = null;
        this.onclose = null;

        this._connect();
    }

    _connect() {
        const port = Number(this.url.port) || 443;
        const host = this.url.hostname;
        const wsKey = crypto.randomBytes(16).toString('base64');
        const expectedAccept = crypto
            .createHash('sha1')
            .update(wsKey + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
            .digest('base64');

        const socket = tls.connect({ host, port, servername: host }, () => {
            const pathWithQuery = (this.url.pathname || '/') + (this.url.search || '');
            const lines = [
                `GET ${pathWithQuery} HTTP/1.1`,
                `Host: ${host}`,
                'Upgrade: websocket',
                'Connection: Upgrade',
                `Sec-WebSocket-Key: ${wsKey}`,
                'Sec-WebSocket-Version: 13'
            ];
            for (const [k, v] of Object.entries(this.headers)) {
                lines.push(`${k}: ${v}`);
            }
            lines.push('', '');
            socket.write(lines.join('\r\n'));
        });

        this.socket = socket;
        let upgraded = false;

        socket.on('data', (chunk) => {
            this._buffer = Buffer.concat([this._buffer, chunk]);

            if (!upgraded) {
                const headerEnd = this._buffer.indexOf('\r\n\r\n');
                if (headerEnd === -1) return;

                const headerText = this._buffer.subarray(0, headerEnd).toString('utf8');
                this._buffer = this._buffer.subarray(headerEnd + 4);

                const statusLine = headerText.split('\r\n')[0] || '';
                const statusMatch = statusLine.match(/^HTTP\/1\.[01]\s+(\d+)/);
                const statusCode = statusMatch ? Number(statusMatch[1]) : 0;
                const acceptMatch = headerText.match(/sec-websocket-accept:\s*([^\r\n]+)/i);
                const acceptVal = acceptMatch ? acceptMatch[1].trim() : '';

                if (statusCode !== 101 || acceptVal !== expectedAccept) {
                    const err = new Error(`WebSocket handshake rejected (HTTP ${statusCode})`);
                    if (this.onerror) this.onerror(err);
                    this._cleanup(1002, `HTTP ${statusCode}`);
                    return;
                }

                upgraded = true;
                this.readyState = 1;
                if (this.onopen) this.onopen();
            }

            if (upgraded) {
                this._readFrames();
            }
        });

        socket.on('error', (err) => {
            if (this.onerror) this.onerror(err);
        });

        socket.on('close', () => {
            this._cleanup(1006, 'Socket closed');
        });
    }

    _readFrames() {
        while (this._buffer.length >= 2) {
            const firstByte = this._buffer[0];
            const secondByte = this._buffer[1];
            const fin = (firstByte & 0x80) !== 0;
            const opcode = firstByte & 0x0f;
            const masked = (secondByte & 0x80) !== 0;
            let payloadLen = secondByte & 0x7f;
            let offset = 2;

            if (payloadLen === 126) {
                if (this._buffer.length < 4) return;
                payloadLen = this._buffer.readUInt16BE(2);
                offset = 4;
            } else if (payloadLen === 127) {
                if (this._buffer.length < 10) return;
                const bigLen = this._buffer.readBigUInt64BE(2);
                payloadLen = Number(bigLen);
                offset = 10;
            }

            const maskBytes = masked ? 4 : 0;
            if (this._buffer.length < offset + maskBytes + payloadLen) return;

            let payload = this._buffer.subarray(offset + maskBytes, offset + maskBytes + payloadLen);
            if (masked) {
                const mask = this._buffer.subarray(offset, offset + 4);
                payload = Buffer.from(payload);
                for (let i = 0; i < payload.length; i++) {
                    payload[i] ^= mask[i & 3];
                }
            }
            this._buffer = this._buffer.subarray(offset + maskBytes + payloadLen);

            // Control frames (ping=0x9, pong=0xA, close=0x8)
            if (opcode === 0x8) {
                let code = 1000;
                let reason = '';
                if (payload.length >= 2) {
                    code = payload.readUInt16BE(0);
                    reason = payload.subarray(2).toString('utf8');
                }
                this._sendFrame(0x8, Buffer.alloc(0));
                this._cleanup(code, reason);
                return;
            } else if (opcode === 0x9) {
                this._sendFrame(0xa, payload);
            } else if (opcode === 0xa) {
                // pong
            } else if (opcode === 0x1 || opcode === 0x2 || opcode === 0x0) {
                if (opcode !== 0x0) {
                    this._fragOpcode = opcode;
                    this._fragments = [Buffer.from(payload)];
                } else {
                    this._fragments.push(Buffer.from(payload));
                }
                if (fin) {
                    const full = Buffer.concat(this._fragments);
                    this._fragments = [];
                    if (this._fragOpcode === 0x1 && this.onmessage) {
                        this.onmessage({ data: full.toString('utf8') });
                    }
                }
            }
        }
    }

    _sendFrame(opcode, payloadBuffer) {
        if (!this.socket || this.socket.destroyed) return;
        const len = payloadBuffer.length;
        let headerLen = 2;
        if (len >= 126 && len < 65536) headerLen = 4;
        else if (len >= 65536) headerLen = 10;

        const mask = crypto.randomBytes(4);
        const frame = Buffer.allocUnsafe(headerLen + 4 + len);
        frame[0] = 0x80 | (opcode & 0x0f);

        if (len < 126) {
            frame[1] = 0x80 | len;
            mask.copy(frame, 2);
        } else if (len < 65536) {
            frame[1] = 0x80 | 126;
            frame.writeUInt16BE(len, 2);
            mask.copy(frame, 4);
        } else {
            frame[1] = 0x80 | 127;
            frame.writeBigUInt64BE(BigInt(len), 2);
            mask.copy(frame, 10);
        }

        const dataStart = headerLen + 4;
        for (let i = 0; i < len; i++) {
            frame[dataStart + i] = payloadBuffer[i] ^ mask[i & 3];
        }
        try {
            this.socket.write(frame);
        } catch {
            // ignore write error on closing socket
        }
    }

    send(text) {
        if (this.readyState !== 1) return;
        this._sendFrame(0x1, Buffer.from(String(text), 'utf8'));
    }

    close() {
        if (this.readyState >= 2) return;
        this.readyState = 2;
        this._sendFrame(0x8, Buffer.alloc(0));
        this._cleanup(1000, 'Normal closure');
    }

    _cleanup(code, reason) {
        if (this.readyState === 3) return;
        this.readyState = 3;
        if (this.socket && !this.socket.destroyed) {
            this.socket.destroy();
        }
        if (this.onclose) {
            const cb = this.onclose;
            this.onclose = null;
            cb({ code, reason });
        }
    }
}

// --- Kick Channel Info Cache & Lookup ----------------------------------------

const channelCache = new Map();
const CHANNEL_CACHE_TTL_MS = 30 * 1000;

function normalizeKickSlug(raw = '') {
    let s = String(raw || '').trim();
    if (s.includes('kick.com/')) {
        s = s.split('kick.com/')[1].split('/')[0].split('?')[0];
    }
    return s.replace(/^@+/, '').trim().toLowerCase();
}

async function fetchKickChannelInfo(rawSlug) {
    const slug = normalizeKickSlug(rawSlug);
    if (!slug) return null;

    const cached = channelCache.get(slug);
    if (cached && Date.now() - cached.ts < CHANNEL_CACHE_TTL_MS) {
        return cached.data;
    }

    const candidates = [slug];
    if (slug.includes('_')) candidates.push(slug.replace(/_/g, '-'));

    for (const candidate of candidates) {
        const res = await httpsRequest(`https://kick.com/api/v2/channels/${encodeURIComponent(candidate)}`);
        if (res.status === 404) continue;
        if (res.status !== 200) {
            throw new Error(`Kick channel lookup HTTP ${res.status}`);
        }
        let ch;
        try {
            ch = JSON.parse(res.text);
        } catch {
            throw new Error('Kick API returned invalid JSON');
        }
        if (!ch || !ch.id) continue;

        const info = {
            id: String(ch.user_id || ch.user?.id || ch.id),
            channelId: Number(ch.id),
            chatroomId: Number(ch.chatroom?.id || ch.id),
            login: String(ch.slug || candidate).toLowerCase(),
            displayName: String(ch.user?.username || ch.slug || candidate),
            logo: ch.user?.profile_pic || '',
            followers: Number(ch.followers_count) || 0,
            isLive: Boolean(ch.livestream),
            viewers: Number(ch.livestream?.viewer_count) || 0
        };
        channelCache.set(slug, { ts: Date.now(), data: info });
        channelCache.set(info.login, { ts: Date.now(), data: info });
        return info;
    }

    return null;
}

// --- Kick Centrifugo Realtime Session Hub ------------------------------------

async function negotiateKickCentrifugo(channelId, clientId) {
    const headers = {
        'Content-Type': 'application/json',
        'Accept': 'application/json',
        'Origin': KICK_ORIGIN,
        'Referer': `${KICK_ORIGIN}/`,
        'User-Agent': KICK_UA
    };

    const [connRes, tokRes] = await Promise.all([
        httpsRequest(`https://web.kick.com/api/v1/realtime/channels/${channelId}/chat/connection`, {
            method: 'POST',
            headers,
            body: {
                client: { id: clientId, type: 'web' },
                capabilities: { accepted_providers: [{ provider: 'centrifugo' }] }
            }
        }),
        httpsRequest('https://web.kick.com/api/v1/realtime/auth/connection', {
            method: 'POST',
            headers,
            body: { client_id: clientId }
        })
    ]);

    if (connRes.status !== 200) {
        throw new Error(`Kick realtime connection HTTP ${connRes.status}`);
    }
    if (tokRes.status !== 200) {
        throw new Error(`Kick realtime auth HTTP ${tokRes.status}`);
    }

    const connData = JSON.parse(connRes.text);
    const tokData = JSON.parse(tokRes.text);
    const centrifugoConn = (connData?.data?.connections || []).find((c) => c.provider === 'centrifugo');
    const wsUrl = centrifugoConn?.credentials?.url;
    const token = tokData?.data?.token;

    if (!wsUrl || !token) {
        throw new Error('Kick did not return Centrifugo URL or guest token');
    }

    return { wsUrl, token };
}

async function fetchKickGuestToken(clientId) {
    const res = await httpsRequest('https://web.kick.com/api/v1/realtime/auth/connection', {
        method: 'POST',
        headers: {
            'Content-Type': 'application/json',
            'Accept': 'application/json',
            'Origin': KICK_ORIGIN,
            'Referer': `${KICK_ORIGIN}/`,
            'User-Agent': KICK_UA
        },
        body: { client_id: clientId }
    });
    if (res.status !== 200) throw new Error(`Token refresh HTTP ${res.status}`);
    const parsed = JSON.parse(res.text);
    return parsed?.data?.token || '';
}

class KickChannelStream {
    constructor(slug) {
        this.slug = slug;
        this.subscribers = new Set();
        this.ws = null;
        this.clientId = crypto.randomUUID();
        this.cmdId = 1;
        this.reconnectTimer = null;
        this.refreshTimer = null;
        this.silenceTimer = null;
        this.cleanupTimer = null;
        this.backoffMs = 1500;
        this.state = 'idle';
        this.channelInfo = null;
        this.destroyed = false;
    }

    addSubscriber(res) {
        clearTimeout(this.cleanupTimer);
        this.cleanupTimer = null;
        this.subscribers.add(res);

        // Immediately send current status to the newly joined SSE client
        this._sendSse(res, 'status', {
            state: this.state === 'connected' ? 'connected' : 'connecting',
            channel: this.slug,
            chatroomId: this.channelInfo?.chatroomId || null
        });

        if (this.state === 'idle') {
            this.start();
        }
    }

    removeSubscriber(res) {
        this.subscribers.delete(res);
        if (this.subscribers.size === 0 && !this.cleanupTimer) {
            // Keep upstream warm for 15s across quick page reloads
            this.cleanupTimer = setTimeout(() => {
                if (this.subscribers.size === 0) {
                    this.destroy();
                }
            }, 15000);
        }
    }

    _sendSse(res, event, payload) {
        try {
            res.write(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`);
        } catch {
            // client disconnected
        }
    }

    broadcast(event, payload) {
        for (const res of this.subscribers) {
            this._sendSse(res, event, payload);
        }
    }

    _resetSilenceWatchdog(pingSec = 25) {
        clearTimeout(this.silenceTimer);
        const timeoutMs = Math.max(20000, pingSec * 1000 + 20000);
        this.silenceTimer = setTimeout(() => {
            if (this.ws) this.ws.close();
        }, timeoutMs);
    }

    async start() {
        if (this.destroyed) return;
        this.state = 'connecting';
        this.broadcast('status', { state: 'connecting', channel: this.slug });

        try {
            const info = await fetchKickChannelInfo(this.slug);
            if (this.destroyed) return;
            if (!info) {
                this.state = 'error';
                this.broadcast('status', { state: 'not_found', channel: this.slug, message: 'Канал на Kick не найден' });
                return;
            }
            this.channelInfo = info;

            const { wsUrl, token } = await negotiateKickCentrifugo(info.channelId, this.clientId);
            if (this.destroyed) return;

            this._openCentrifugoSocket(wsUrl, token, info);
        } catch (err) {
            console.warn(`[KickRelay:${this.slug}] connect failed:`, err.message);
            this._scheduleReconnect();
        }
    }

    _openCentrifugoSocket(wsUrl, token, info) {
        this._clearTimers();
        const ws = new SimpleTlsWebSocket(wsUrl, {
            headers: {
                'Origin': KICK_ORIGIN,
                'User-Agent': KICK_UA
            }
        });
        this.ws = ws;
        this.cmdId = 1;
        const feedName = `chatrooms.${info.chatroomId}.v2`;
        let pingIntervalSec = 25;

        ws.onopen = () => {
            if (ws !== this.ws || this.destroyed) return;
            this._resetSilenceWatchdog(pingIntervalSec);
            ws.send(JSON.stringify({ id: 1, connect: { token, name: 'js' } }));
        };

        ws.onmessage = (evt) => {
            if (ws !== this.ws || this.destroyed) return;
            this._resetSilenceWatchdog(pingIntervalSec);

            const lines = String(evt.data || '').split('\n');
            for (const line of lines) {
                const trimmed = line.trim();
                if (!trimmed) continue;

                // Centrifugo empty-object ping -> reply '{}'
                if (trimmed === '{}') {
                    ws.send('{}');
                    continue;
                }

                let frame;
                try {
                    frame = JSON.parse(trimmed);
                } catch {
                    continue;
                }

                // 1) Connect acknowledgement
                if (frame.id === 1 && frame.connect) {
                    if (typeof frame.connect.ping === 'number' && frame.connect.ping > 0) {
                        pingIntervalSec = frame.connect.ping;
                        this._resetSilenceWatchdog(pingIntervalSec);
                    }
                    if (frame.connect.expires && typeof frame.connect.ttl === 'number') {
                        const refreshMs = Math.max(60000, (frame.connect.ttl - 120) * 1000);
                        clearTimeout(this.refreshTimer);
                        this.refreshTimer = setTimeout(() => this._refreshToken(), refreshMs);
                    }
                    ws.send(JSON.stringify({ id: ++this.cmdId, subscribe: { channel: feedName } }));
                    continue;
                }

                // 2) Subscribe acknowledgement
                if (frame.subscribe && frame.id >= 2) {
                    this.state = 'connected';
                    this.backoffMs = 1500;
                    this.broadcast('status', {
                        state: 'connected',
                        channel: info.login,
                        chatroomId: info.chatroomId
                    });
                    continue;
                }

                // 3) Protocol error on connect/subscribe
                if (frame.error) {
                    console.warn(`[KickRelay:${this.slug}] Centrifugo error:`, frame.error);
                    if (frame.error.code === 101 || frame.error.code === 109) {
                        this.clientId = crypto.randomUUID();
                    }
                    ws.close();
                    return;
                }

                // 4) Push frames (chat publications, unsub, disconnect)
                if (frame.push) {
                    if (frame.push.disconnect) {
                        const code = Number(frame.push.disconnect.code) || 0;
                        if ((code >= 3500 && code <= 3999) || (code >= 4500 && code <= 4999)) {
                            this.clientId = crypto.randomUUID();
                        }
                        ws.close();
                        return;
                    }
                    if (frame.push.unsub && frame.push.channel === feedName) {
                        const code = Number(frame.push.unsub.code) || 0;
                        if (code >= 2500 && code <= 2999) {
                            ws.send(JSON.stringify({ id: ++this.cmdId, subscribe: { channel: feedName } }));
                        }
                        continue;
                    }
                    const pubData = frame.push.pub?.data;
                    if (pubData) {
                        this._handleKickEvent(pubData);
                    }
                }
            }
        };

        ws.onerror = (err) => {
            if (ws !== this.ws || this.destroyed) return;
            console.warn(`[KickRelay:${this.slug}] socket error:`, err.message);
        };

        ws.onclose = ({ code } = {}) => {
            if (ws !== this.ws || this.destroyed) return;
            if ((code >= 3500 && code <= 3999) || (code >= 4500 && code <= 4999)) {
                this.clientId = crypto.randomUUID();
            }
            this._scheduleReconnect();
        };
    }

    async _refreshToken() {
        if (this.destroyed || !this.ws || this.ws.readyState !== 1) return;
        try {
            const newToken = await fetchKickGuestToken(this.clientId);
            if (!newToken || this.destroyed || !this.ws || this.ws.readyState !== 1) return;
            this.ws.send(JSON.stringify({ id: ++this.cmdId, refresh: { token: newToken } }));
            this.refreshTimer = setTimeout(() => this._refreshToken(), 40 * 60 * 1000);
        } catch (err) {
            console.warn(`[KickRelay:${this.slug}] token refresh failed:`, err.message);
        }
    }

    _handleKickEvent(envelope) {
        const eventName = String(envelope.event || '');
        if (!eventName.endsWith('ChatMessageEvent')) return;

        let payload = envelope.data;
        if (typeof payload === 'string') {
            try {
                payload = JSON.parse(payload);
            } catch {
                return;
            }
        }
        if (!payload || typeof payload !== 'object') return;

        const sender = payload.sender || {};
        const identity = sender.identity || {};
        const badgesArr = Array.isArray(identity.badges) ? identity.badges : [];
        const badges = {};
        for (const b of badgesArr) {
            const kind = String(b?.type || b?.kind || '').toLowerCase();
            if (kind) badges[kind] = true;
        }

        this.broadcast('chat', {
            id: payload.id || '',
            content: String(payload.content || ''),
            createdAt: payload.created_at || '',
            sender: {
                id: sender.id != null ? String(sender.id) : '',
                username: String(sender.slug || sender.username || '').toLowerCase(),
                displayName: String(sender.username || sender.slug || 'Viewer'),
                color: identity.color || '#53FC18',
                badges,
                mod: Boolean(badges.moderator || badges.broadcaster || badges.lead_moderator)
            }
        });
    }

    _scheduleReconnect() {
        if (this.destroyed) return;
        this._clearTimers();
        this.state = 'reconnecting';
        this.broadcast('status', { state: 'reconnecting', channel: this.slug });
        const delay = this.backoffMs;
        this.backoffMs = Math.min(30000, Math.round(this.backoffMs * 1.8));
        this.reconnectTimer = setTimeout(() => this.start(), delay);
    }

    _clearTimers() {
        clearTimeout(this.reconnectTimer);
        clearTimeout(this.refreshTimer);
        clearTimeout(this.silenceTimer);
        this.reconnectTimer = null;
        this.refreshTimer = null;
        this.silenceTimer = null;
    }

    destroy() {
        this.destroyed = true;
        this._clearTimers();
        clearTimeout(this.cleanupTimer);
        if (this.ws) {
            const prev = this.ws;
            this.ws = null;
            prev.close();
        }
        activeStreams.delete(this.slug);
    }
}

const activeStreams = new Map();

function getOrCreateStream(rawSlug) {
    const slug = normalizeKickSlug(rawSlug);
    if (!slug) return null;
    let stream = activeStreams.get(slug);
    if (!stream) {
        stream = new KickChannelStream(slug);
        activeStreams.set(slug, stream);
    }
    return stream;
}

// --- HTTP Server (Static + Kick API + SSE) -----------------------------------

function setCors(res) {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Accept');
}

const server = http.createServer(async (req, res) => {
    setCors(res);

    if (req.method === 'OPTIONS') {
        res.writeHead(204);
        res.end();
        return;
    }

    const reqUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    const pathname = decodeURIComponent(reqUrl.pathname);

    // 1. Health check
    if (pathname === '/api/health') {
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ status: 'ok', platform: 'kick', activeChannels: activeStreams.size }));
        return;
    }

    // 2. Kick channel info endpoint: GET /api/kick/channel/:slug
    if (pathname.startsWith('/api/kick/channel/')) {
        const slug = pathname.slice('/api/kick/channel/'.length);
        try {
            const info = await fetchKickChannelInfo(slug);
            if (!info) {
                res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
                res.end(JSON.stringify({ error: 'Channel not found' }));
                return;
            }
            res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify(info));
        } catch (err) {
            res.writeHead(502, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify({ error: err.message }));
        }
        return;
    }

    // 3. Kick live chat SSE stream: GET /api/kick/events?channel=<slug>
    if (pathname === '/api/kick/events') {
        const rawChannel = reqUrl.searchParams.get('channel') || '';
        const stream = getOrCreateStream(rawChannel);
        if (!stream) {
            res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify({ error: 'Missing channel query parameter' }));
            return;
        }

        res.writeHead(200, {
            'Content-Type': 'text/event-stream; charset=utf-8',
            'Cache-Control': 'no-cache, no-transform',
            'Connection': 'keep-alive',
            'X-Accel-Buffering': 'no'
        });
        res.write(': connected\n\n');

        stream.addSubscriber(res);

        const keepAlive = setInterval(() => {
            try {
                res.write(': keepalive\n\n');
            } catch {
                clearInterval(keepAlive);
            }
        }, 15000);

        req.on('close', () => {
            clearInterval(keepAlive);
            stream.removeSubscriber(res);
        });
        return;
    }

    // 4. Static files
    let relPath = pathname === '/' ? '/index.html' : pathname;
    const safePath = path.normalize(relPath).replace(/^(\.\.[/\\])+/, '');
    const fullPath = path.join(PUBLIC_ROOT, safePath);

    // Block sensitive or server files from static serving
    const blockedNames = new Set(['server.js', 'package.json', 'Dockerfile', 'start.bat', 'start.sh']);
    if (
        !fullPath.startsWith(PUBLIC_ROOT) ||
        blockedNames.has(path.basename(fullPath)) ||
        safePath.startsWith('/tests')
    ) {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Not Found');
        return;
    }

    fs.stat(fullPath, (err, stats) => {
        if (err || !stats.isFile()) {
            res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
            res.end('Not Found');
            return;
        }

        const ext = path.extname(fullPath).toLowerCase();
        const contentType = MIME_TYPES[ext] || 'application/octet-stream';
        res.writeHead(200, { 'Content-Type': contentType });
        fs.createReadStream(fullPath).pipe(res);
    });
});

if (require.main === module) {
    server.listen(PORT, HOST, () => {
        console.log(`\n🟢 Словотрон (Kick Edition) запущен!`);
        console.log(`👉 Откройте в браузере: http://localhost:${PORT}`);
        console.log(`🎥 Ссылка для OBS Browser Source генерируется прямо в настройках (⚙️)\n`);
    });
}

module.exports = {
    server,
    normalizeKickSlug,
    fetchKickChannelInfo,
    SimpleTlsWebSocket
};
