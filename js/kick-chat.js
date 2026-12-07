/**
 * KickChatClient — Browser client for Kick.com live chat (Slovotron Kick Edition).
 *
 * Emits events compatible with Slovotron's chat pipeline:
 *   client.on('message', (channel, user, message, self) => ...)
 *   client.on('status', ({ state, channel, message }) => ...)
 *
 * Transport strategy:
 * 1. Connects via Server-Sent Events (SSE) to `/api/kick/events?channel=<slug>`
 *    (served by the built-in `server.js` or custom `kick_proxy_url`), which sets
 *    `Origin: https://kick.com` required by Kick's Centrifugo server (Oct 2026+).
 * 2. Automatically falls back to direct browser Centrifugo WebSocket negotiation
 *    if `/api/kick/events` is unavailable (e.g. when running inside a Kick extension
 *    or userscript context on kick.com).
 */

const KICK_EMOTE_REGEX = /\[emote:\d+:[^\]]*\]/gi;

function stripKickEmotes(text = '') {
    if (typeof text !== 'string') return '';
    return text.replace(KICK_EMOTE_REGEX, ' ').replace(/\s+/g, ' ').trim();
}

function extractKickSlug(raw = '') {
    let value = String(raw || '').trim();
    if (value.includes('kick.com/')) {
        const parts = value.split('kick.com/');
        if (parts.length > 1) {
            value = parts[1].split('/')[0].split('?')[0].split('#')[0];
        }
    }
    return value.replace(/^@+/, '').trim().toLowerCase();
}

function mapKickSenderToUser(sender = {}) {
    const rawBadges = sender.badges;
    const badges = {};
    if (Array.isArray(rawBadges)) {
        for (const b of rawBadges) {
            const kind = String(b?.type || b?.kind || '').toLowerCase();
            if (kind) badges[kind] = true;
        }
    } else if (rawBadges && typeof rawBadges === 'object') {
        for (const [k, v] of Object.entries(rawBadges)) {
            if (v) badges[k.toLowerCase()] = true;
        }
    }

    const displayName = String(sender.displayName || sender.username || sender.slug || 'Viewer');
    const login = String(sender.username || sender.slug || displayName).toLowerCase();
    const userId = sender.id != null ? String(sender.id) : '';
    const color = sender.color || sender.identity?.color || '#53FC18';
    const isMod = Boolean(
        sender.mod ||
        badges.moderator ||
        badges.broadcaster ||
        badges.lead_moderator
    );

    return {
        username: login,
        'display-name': displayName,
        'user-id': userId,
        color,
        badges,
        mod: isMod
    };
}

function getKickRelayBaseUrl() {
    if (typeof kick_proxy_url === 'string' && kick_proxy_url.trim()) {
        return kick_proxy_url.trim().replace(/\/+$/, '');
    }
    return '';
}

function shouldTrySseRelay() {
    if (typeof kick_proxy_url === 'string' && kick_proxy_url.trim()) return true;
    if (typeof window === 'undefined' || !window.location) return false;
    const host = window.location.hostname || '';
    return host === 'localhost' || host === '127.0.0.1';
}

class KickChatClient {
    constructor({ channels = [] } = {}) {
        const first = Array.isArray(channels) && channels.length > 0 ? channels[0] : '';
        this.channel = extractKickSlug(first);
        this._listeners = {};
        this._es = null;
        this._ws = null;
        this._pollTimer = null;
        this._seenIds = new Set();
        this._seenOrder = [];
        this._destroyed = false;
        this._reconnectTimer = null;
    }

    on(event, callback) {
        if (!this._listeners[event]) this._listeners[event] = [];
        this._listeners[event].push(callback);
        return this;
    }

    _emit(event, ...args) {
        for (const cb of this._listeners[event] || []) {
            try {
                cb(...args);
            } catch (err) {
                console.error(`KickChatClient listener error (${event}):`, err);
            }
        }
    }

    _rememberMsgId(id) {
        if (!id) return false;
        if (this._seenIds.has(id)) return false;
        this._seenIds.add(id);
        this._seenOrder.push(id);
        if (this._seenOrder.length > 600) {
            const oldest = this._seenOrder.shift();
            this._seenIds.delete(oldest);
        }
        return true;
    }

    async connect() {
        this._destroyed = false;
        if (!this.channel) {
            throw new Error('Не указан канал Kick');
        }

        // On localhost (server.js) or when kick_proxy_url is configured, try SSE relay first
        if (typeof EventSource !== 'undefined' && shouldTrySseRelay()) {
            const base = getKickRelayBaseUrl();
            const sseUrl = `${base}/api/kick/events?channel=${encodeURIComponent(this.channel)}`;
            return this._connectSse(sseUrl);
        }

        // On GitHub Pages / static hosting, connect directly via Kick's CORS-enabled Live Chat API
        return this._connectDirectKickPolling();
    }

    _connectSse(sseUrl) {
        return new Promise((resolve) => {
            let settled = false;
            const finish = () => {
                if (!settled) {
                    settled = true;
                    resolve();
                }
            };

            this._emit('status', { state: 'connecting', channel: this.channel });
            const es = new EventSource(sseUrl);
            this._es = es;

            es.addEventListener('status', (evt) => {
                if (this._destroyed || es !== this._es) return;
                try {
                    const data = JSON.parse(evt.data);
                    this._emit('status', data);
                    if (data.state === 'connected' || data.state === 'not_found') {
                        finish();
                    }
                } catch {
                    // ignore malformed status frame
                }
            });

            es.addEventListener('chat', (evt) => {
                if (this._destroyed || es !== this._es) return;
                let data;
                try {
                    data = JSON.parse(evt.data);
                } catch {
                    return;
                }
                if (data?.id && !this._rememberMsgId(data.id)) return;
                this._dispatchChatPayload(data);
            });

            es.onerror = async () => {
                if (this._destroyed || es !== this._es) return;
                // If EventSource closed (e.g. static HTTP server without server.js), fall back seamlessly to direct Kick API polling!
                if (es.readyState === EventSource.CLOSED) {
                    es.close();
                    this._es = null;
                    try {
                        await this._connectDirectKickPolling();
                    } catch (err) {
                        this._emit('status', {
                            state: 'not_found',
                            channel: this.channel,
                            message: err?.message || 'Не удалось подключиться к чату Kick'
                        });
                    }
                    finish();
                } else {
                    this._emit('status', { state: 'reconnecting', channel: this.channel });
                }
            };

            setTimeout(finish, 4000);
        });
    }

    async _resolveKickChannel() {
        const candidates = [this.channel];
        if (this.channel.includes('_')) {
            candidates.push(this.channel.replace(/_/g, '-'));
        }
        for (const slug of candidates) {
            const res = await fetch(`https://kick.com/api/v2/channels/${encodeURIComponent(slug)}`, {
                headers: { 'Accept': 'application/json' }
            });
            if (res.status === 404) continue;
            if (!res.ok) {
                throw new Error(`Ошибка ответа Kick API (HTTP ${res.status})`);
            }
            const ch = await res.json();
            if (ch && ch.id) return ch;
        }
        return null;
    }

    async _connectDirectKickPolling() {
        if (this._destroyed) return;
        this._emit('status', { state: 'connecting', channel: this.channel });

        const ch = await this._resolveKickChannel();
        if (this._destroyed) return;

        if (!ch) {
            this._emit('status', {
                state: 'not_found',
                channel: this.channel,
                message: 'Канал на Kick не найден'
            });
            return;
        }

        const channelId = ch.id;
        const chatroomId = ch.chatroom?.id || ch.id;
        const canonicalSlug = String(ch.slug || this.channel).toLowerCase();
        const pollIntervalMs = 1400;
        let isInitialSeed = true;

        const pollOnce = async () => {
            if (this._destroyed) return;
            try {
                const res = await fetch(
                    `https://kick.com/api/v2/channels/${encodeURIComponent(channelId)}/messages?_=${Date.now()}`,
                    { headers: { 'Accept': 'application/json' }, cache: 'no-store' }
                );
                if (!res.ok || this._destroyed) return;

                const json = await res.json();
                const messages = Array.isArray(json?.data?.messages) ? json.data.messages : [];

                if (isInitialSeed) {
                    // Seed already-existing chat messages so history before game start isn't replayed
                    for (const m of messages) {
                        if (m?.id) this._rememberMsgId(m.id);
                    }
                    isInitialSeed = false;
                    this._emit('status', {
                        state: 'connected',
                        mode: 'direct',
                        channel: canonicalSlug,
                        chatroomId
                    });
                    return;
                }

                // Kick returns messages newest-first; iterate oldest-to-newest for chronological guesses
                const fresh = [];
                for (let i = messages.length - 1; i >= 0; i--) {
                    const m = messages[i];
                    if (m && m.id && this._rememberMsgId(m.id)) {
                        fresh.push(m);
                    }
                }

                for (const m of fresh) {
                    const s = m.sender || {};
                    const identity = s.identity || {};
                    this._dispatchChatPayload({
                        id: m.id,
                        content: String(m.content || ''),
                        createdAt: m.created_at || '',
                        sender: {
                            id: s.id != null ? String(s.id) : '',
                            username: String(s.slug || s.username || '').toLowerCase(),
                            displayName: String(s.username || s.slug || 'Viewer'),
                            color: identity.color || '#53FC18',
                            badges: Array.isArray(identity.badges) ? identity.badges : []
                        }
                    });
                }
            } catch (err) {
                console.warn('Kick chat poll error:', err);
            } finally {
                if (!this._destroyed) {
                    this._pollTimer = setTimeout(pollOnce, pollIntervalMs);
                }
            }
        };

        await pollOnce();
    }

    _dispatchChatPayload(data) {
        if (!data) return;
        const cleanText = stripKickEmotes(data.content || '');
        if (!cleanText) return;
        const user = mapKickSenderToUser(data.sender || {});
        this._emit('message', this.channel, user, cleanText, false);
    }

    async disconnect() {
        this._destroyed = true;
        clearTimeout(this._reconnectTimer);
        clearTimeout(this._pollTimer);
        this._reconnectTimer = null;
        this._pollTimer = null;
        if (this._es) {
            this._es.close();
            this._es = null;
        }
        if (this._ws) {
            try { this._ws.close(); } catch {}
            this._ws = null;
        }
    }
}

if (typeof module !== 'undefined' && module.exports) {
    module.exports = {
        KickChatClient,
        stripKickEmotes,
        extractKickSlug,
        mapKickSenderToUser
    };
}
