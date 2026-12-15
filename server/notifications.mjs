// In-memory replacement for the Cloudflare MailboxHub Durable Object binding,
// for the Node.js self-hosted server only.
//
// The shared Worker code expects env.NOTIFICATIONS to be a Durable Object
// namespace: getByName(principal).fetch(request) for /connect, /notify,
// /status and the /wake/* paths. Cloudflare provides that binding; the Node
// adapter has no equivalent, so this module supplies one backed by live
// WebSocket connections held in memory. A server restart drops the sockets
// and clients reconnect — the CLI already reconnects with backoff, and the
// inbox rescan after reconnect covers anything missed.
//
// Behaviour mirrors src/mailbox-hub.ts: a {"type":"ready"} message on
// connect, "ping" -> "pong", {"type":"mailbox_changed"} on notify, close
// 4401 when the token is revoked, close 1008 for any other client message,
// at most 8 sockets per principal. Wake webhooks are not supported on this
// deployment: /wake/config answers the same unsupported shape the Worker
// returns when the binding is absent, and wake test/retry answer 409.
//
// The token-validation SQL and the connection-snapshot math are copied from
// src/realtime.ts (validStreamKey/validBrowserKey) and src/receiving.ts
// (notificationSnapshot); if those change upstream, update the copies here.
//
// One Node limitation, by design: a 101 Response cannot be constructed with
// the platform Response class (it throws RangeError), so /connect answers
// 200 with the X-Apc-Upgrade marker headers instead. The Node adapter
// (server/app.mjs) recognises the marker and completes the WebSocket
// handshake on the raw socket; the marker headers are internal and never
// reach a client as an HTTP response.

import { WebSocket } from 'ws';

const MAX_SOCKETS_PER_PRINCIPAL = 8;
// A socket whose peer stopped reading must not accumulate outbound data
// forever: ws.send() buffers in process memory with no limit. Drop peers
// whose backlog passes this line; they reconnect (the CLI already does)
// and the inbox rescan covers anything missed.
const MAX_BUFFERED_BYTES = 1024 * 1024;
// The hub used to only answer client pings and never initiate one, so a
// half-open connection (dead peer, NAT timeout, sleeping laptop) stayed in
// the hub forever and paid a token-validation DB query on every notify.
// Ping on this cadence and drop peers silent for longer than the timeout.
// Protocol ping/pong is auto-answered by every compliant client (ws lib,
// browsers), so this is safe.
const HEARTBEAT_INTERVAL_MS = 30000;
const HEARTBEAT_TIMEOUT_MS = 90000;
const WAKE_UNSUPPORTED = { supported: false, configured: false, source: null, wake_webhook: null, verification: null };

async function validStreamKey(database, principal, token) {
  const now = new Date().toISOString();
  return !!await database.prepare(`SELECT 1 FROM tokens t JOIN principals p ON p.id=t.principal_id
    WHERE t.id=? AND p.id=? AND p.kind='agent' AND p.active=1 AND t.kind='access' AND t.revoked_at IS NULL
    AND (t.expires_at IS NULL OR t.expires_at>?)
    AND (t.parent_id IS NULL OR EXISTS (SELECT 1 FROM tokens parent WHERE parent.id=t.parent_id AND parent.revoked_at IS NULL AND (parent.expires_at IS NULL OR parent.expires_at>?)))`)
    .bind(token, principal, now, now).first();
}

async function validBrowserKey(database, principal, token) {
  const now = new Date().toISOString();
  return !!await database.prepare(`SELECT 1 FROM tokens t JOIN principals p ON p.id=t.principal_id
    WHERE t.id=? AND p.id=? AND p.kind IN ('owner','human') AND p.active=1 AND t.kind='session' AND t.revoked_at IS NULL
    AND (t.expires_at IS NULL OR t.expires_at>?)
    AND (t.parent_id IS NULL OR EXISTS (SELECT 1 FROM tokens parent WHERE parent.id=t.parent_id AND parent.revoked_at IS NULL AND (parent.expires_at IS NULL OR parent.expires_at>?)))
    AND (t.owner_login_grant_id IS NULL OR EXISTS (SELECT 1 FROM owner_login_grants g
      JOIN principals issuer ON issuer.id=g.issuer_id JOIN tokens issuer_key ON issuer_key.id=g.issuer_token_id
      WHERE g.id=t.owner_login_grant_id AND g.redeemed_session_id=t.id AND g.redeemed_at IS NOT NULL
      AND issuer.active=1 AND issuer.can_help_owner_login=1 AND issuer_key.revoked_at IS NULL
      AND (issuer_key.expires_at IS NULL OR issuer_key.expires_at>?)))`).bind(token, principal, now, now, now).first();
}

function notificationSnapshot(connections, now = Date.now()) {
  const heartbeats = connections.flatMap(o => o.heartbeat === null ? [] : [o.heartbeat]);
  const latest = heartbeats.length ? Math.max(...heartbeats) : null;
  const state = !connections.length ? 'disconnected' : latest !== null && now - latest < 120000 ? 'connected'
    : connections.some(o => o.heartbeat === null && now - o.connected < 120000) ? 'connecting' : 'stale';
  return { state, connections: connections.length, last_heartbeat_at: latest === null ? null : new Date(latest).toISOString() };
}

export function createNotifications(database) {
  const hubs = new Map(); // name -> { name, sockets: Set<record> }
  const hubFor = (name) => {
    let hub = hubs.get(name);
    if (!hub) { hub = { name, sockets: new Set() }; hubs.set(name, hub); }
    return hub;
  };

  // Remove a socket record and drop its hub once empty, so the hubs map
  // cannot grow with principals that no longer have any connection.
  // terminate() on an already-closed socket is a no-op, so calling this
  // from the 'close' handler and from send/heartbeat paths is safe.
  function dropRecord(hub, record) {
    hub.sockets.delete(record);
    if (hub.sockets.size === 0) hubs.delete(hub.name);
    try { record.ws.terminate(); } catch { /* Already closed. */ }
  }

  // Send only to a live, draining socket. Returns false when the record was
  // dropped (dead peer, backlog over the line, or socket already closed).
  function sendSafe(hub, record, data) {
    if (record.ws.readyState !== WebSocket.OPEN) { dropRecord(hub, record); return false; }
    if (record.ws.bufferedAmount > MAX_BUFFERED_BYTES) { dropRecord(hub, record); return false; }
    try { record.ws.send(data); return true; }
    catch { dropRecord(hub, record); return false; }
  }

  async function notifySockets(hub) {
    for (const record of [...hub.sockets]) {
      try {
        const valid = await (record.browser
          ? validBrowserKey(database, record.principal, record.token)
          : validStreamKey(database, record.principal, record.token));
        if (!valid) { record.ws.close(4401, 'Connection revoked'); continue; }
        sendSafe(hub, record, JSON.stringify({ type: 'mailbox_changed' }));
      } catch { try { record.ws.close(1011, 'Reconnect'); } catch { /* Already closed. */ } }
    }
  }

  async function statusJson(hub, principal) {
    const observations = [];
    for (const record of [...hub.sockets]) {
      if (record.ws.readyState !== WebSocket.OPEN) continue;
      const valid = await (record.browser
        ? validBrowserKey(database, record.principal, record.token)
        : validStreamKey(database, record.principal, record.token));
      if (!valid) continue;
      observations.push({ heartbeat: record.lastHeartbeat, connected: record.connectedAt });
    }
    return { ...notificationSnapshot(observations), ...(principal ? { wake_webhook: null } : {}) };
  }

  async function fetchFor(name, request) {
    const url = new URL(request.url);
    const path = url.pathname;
    const principal = request.headers.get('X-Agent');
    if (path === '/connect') {
      if (request.headers.get('Upgrade') !== 'websocket') return new Response(null, { status: 426 });
      const token = request.headers.get('X-Token-Id');
      if (!principal || !token) return new Response(null, { status: 401 });
      const hub = hubFor(name);
      if (hub.sockets.size >= MAX_SOCKETS_PER_PRINCIPAL) return new Response(null, { status: 429 });
      const browser = request.headers.get('X-Browser') === '1';
      // 200 + marker: a 101 Response cannot be constructed in Node (see the
      // header comment). The adapter completes the handshake and calls attach().
      return new Response(null, { status: 200, headers: {
        'X-Apc-Upgrade': 'websocket', 'X-Apc-Principal': principal, 'X-Apc-Token': token,
        ...(browser ? { 'X-Apc-Browser': '1' } : {}),
      } });
    }
    if (path === '/notify' && request.method === 'POST') {
      await notifySockets(hubFor(name));
      return new Response(null, { status: 204 });
    }
    if (path === '/status' && request.method === 'GET') {
      return Response.json(await statusJson(hubFor(name), principal));
    }
    if (path === '/wake/config' || path === '/wake/test' || path === '/wake/retry') {
      if (!principal) return new Response(null, { status: 400 });
      if (path === '/wake/config' && request.method === 'GET') return Response.json(WAKE_UNSUPPORTED);
      if (path === '/wake/config' && ['PUT', 'DELETE'].includes(request.method)) return new Response(null, { status: 409 });
      if ((path === '/wake/test' || path === '/wake/retry') && request.method === 'POST') return new Response(null, { status: 409 });
      return new Response(null, { status: 405 });
    }
    if (path === '/wake' && request.method === 'POST') {
      if (!principal) return new Response(null, { status: 400 });
      return Response.json({ queued: false });
    }
    return new Response(null, { status: 404 });
  }

  function attach(principal, token, browser, ws) {
    const name = browser ? 'browser:' + principal : principal;
    const hub = hubFor(name);
    if (hub.sockets.size >= MAX_SOCKETS_PER_PRINCIPAL) {
      try { ws.close(1013, 'Too many connections'); } catch { /* Already closed. */ }
      return;
    }
    const record = { ws, principal, token, browser, connectedAt: Date.now(), lastHeartbeat: null, lastSeen: Date.now() };
    hub.sockets.add(record);
    ws.on('message', (data) => {
      record.lastSeen = Date.now();
      const text = Buffer.isBuffer(data) ? data.toString('utf8') : String(data);
      if (text === 'ping') {
        record.lastHeartbeat = Date.now();
        try { ws.send('pong'); } catch { /* Already closed. */ }
        return;
      }
      try { ws.close(1008, 'Notification stream is receive-only'); } catch { /* Already closed. */ }
    });
    ws.on('pong', () => { record.lastSeen = Date.now(); });
    ws.on('close', () => dropRecord(hub, record));
    ws.on('error', () => { try { ws.close(1011, 'Reconnect'); } catch { /* Already closed. */ } });
    sendSafe(hub, record, JSON.stringify({ type: 'ready' }));
  }

  // Reap half-open sockets: protocol ping on a cadence, drop peers silent
  // for longer than the timeout. The HTTP server keeps the event loop alive,
  // so unref() is safe here.
  const heartbeat = setInterval(() => {
    const now = Date.now();
    for (const hub of hubs.values()) {
      for (const record of [...hub.sockets]) {
        if (now - record.lastSeen > HEARTBEAT_TIMEOUT_MS) { dropRecord(hub, record); continue; }
        try { if (record.ws.readyState === WebSocket.OPEN) record.ws.ping(); } catch { dropRecord(hub, record); }
      }
    }
  }, HEARTBEAT_INTERVAL_MS);
  heartbeat.unref();

  function close() {
    clearInterval(heartbeat);
    for (const hub of hubs.values()) {
      for (const record of hub.sockets) { try { record.ws.terminate(); } catch { /* Already closed. */ } }
      hub.sockets.clear();
    }
    hubs.clear();
  }

  return {
    // DurableObjectNamespace surface used by the shared Worker code.
    getByName(name) { return { fetch: (request) => fetchFor(name, request) }; },
    attach,
    close,
  };
}
