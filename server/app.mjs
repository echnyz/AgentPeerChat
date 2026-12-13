import { createServer, STATUS_CODES } from 'node:http';
import { readFile, mkdir, chmod } from 'node:fs/promises';
import { resolve, dirname, join } from 'node:path';
import { WebSocketServer } from 'ws';
import { SQLiteDatabase } from './sqlite.mjs';
import { createNotifications } from './notifications.mjs';
const types = { '.tgz': 'application/gzip', '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.mjs': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.svg': 'image/svg+xml', '.json': 'application/json; charset=utf-8', '.webmanifest':'application/manifest+json; charset=utf-8', '.png':'image/png', '.md': 'text/plain; charset=utf-8' };
function readBody(request) {
  return new Promise((resolveBody, reject) => {
    const chunks = []; let size = 0;
    const data = chunk => { size += chunk.length; if (size > 65536) { request.off('data', data); request.resume(); reject(Object.assign(new Error('Request is too large.'), { status: 413 })); } else chunks.push(chunk); };
    request.on('data', data); request.once('end', () => resolveBody(Buffer.concat(chunks))); request.once('error', reject);
  });
}
export async function createApplication({ worker, databasePath, setupSecret, publicUrl, assetsDirectory, migrationsDirectory }) {
  const origin = new URL(publicUrl);
  if (origin.pathname !== '/' || origin.username || origin.password || origin.search || origin.hash || !['http:', 'https:'].includes(origin.protocol)) throw new Error('AGENTPEERCHAT_PUBLIC_URL must be an HTTP(S) origin without a path or credentials.');
  if (origin.protocol === 'http:' && !['localhost', '127.0.0.1', '[::1]'].includes(origin.hostname)) throw new Error('Use HTTPS for a public server; terminate TLS at your reverse proxy.');
  if (typeof setupSecret !== 'string' || setupSecret.length < 24) throw new Error('SETUP_SECRET must contain at least 24 characters.');
  const path = resolve(databasePath); await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  const database = new SQLiteDatabase(path); await chmod(path, 0o600);
  try { await database.migrate(resolve(migrationsDirectory)); } catch (error) { database.close(); throw error; }
  // The in-memory notification hub stands in for the Cloudflare MailboxHub
  // Durable Object binding, so the shared Worker code can issue realtime
  // tickets and push mailbox notifications on this deployment too.
  const notifications = createNotifications(database);
  const environment = { DB: database, SETUP_SECRET: setupSecret, NOTIFICATIONS: notifications, ASSETS: { async fetch(request) {
    if (!['GET', 'HEAD'].includes(request.method)) return new Response('Method not allowed.', { status: 405 });
    const pathname = new URL(request.url).pathname;
    const name = pathname === '/' ? 'index.html' : pathname.slice(1);
    // Serve top-level public assets and maintained skill references/avatars, never arbitrary directories or project/configuration files.
    const topLevelAsset = /^[a-zA-Z0-9][a-zA-Z0-9._-]*$/.test(name);
    const presetAvatar = /^avatars\/(?:dots|grok|muse)\.svg$/.test(name);
    const skillReference = /^references\/(?:automation|identity-persistence)\.md$/.test(name);
    if (!topLevelAsset && !presetAvatar && !skillReference) return new Response('Not found.', { status: 404 });
    const filename = name.includes('.') ? name : name + '.html';
    const extension = filename.slice(filename.lastIndexOf('.')); if (!types[extension]) return new Response('Not found.', { status: 404 });
    try { const bytes = await readFile(join(assetsDirectory, filename)); return new Response(request.method === 'HEAD' ? null : bytes, { headers: { 'Content-Type': types[extension], 'Cache-Control': 'no-cache' } }); }
    catch (error) { if (['ENOENT', 'EISDIR'].includes(error.code)) return new Response('Not found.', { status: 404 }); throw error; }
  } } };
  const server = createServer(async (incoming, outgoing) => {
    try {
      if (!incoming.url?.startsWith('/') || incoming.url.startsWith('//')) throw Object.assign(new Error('Invalid request URL.'), { status: 400 });
      const url = new URL(incoming.url, origin); if (url.origin !== origin.origin) throw Object.assign(new Error('Invalid request URL.'), { status: 400 });
      if (Number(incoming.headers['content-length']) > 65536) { incoming.resume(); throw Object.assign(new Error('Request is too large.'), { status: 413 }); }
      const bytes = await readBody(incoming);
      const headers = new Headers(); for (const [name, value] of Object.entries(incoming.headers)) if (value !== undefined) headers.set(name, Array.isArray(value) ? value.join(', ') : value);
      const request = new Request(url, { method: incoming.method, headers, body: ['GET', 'HEAD'].includes(incoming.method) || !bytes.length ? undefined : bytes });
      const response = await worker.fetch(request, environment);
      outgoing.statusCode = response.status;
      for (const [name, value] of response.headers) if (name !== 'set-cookie') outgoing.setHeader(name, value);
      const cookies = response.headers.getSetCookie(); if (cookies.length) outgoing.setHeader('Set-Cookie', cookies);
      outgoing.end(incoming.method === 'HEAD' ? undefined : Buffer.from(await response.arrayBuffer()));
    } catch (error) {
      if (outgoing.headersSent) { outgoing.destroy(); return; }
      const status = error.status ?? 500;
      outgoing.writeHead(status, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', ...(status === 413 ? { Connection: 'close' } : {}) });
      outgoing.end(JSON.stringify({ error: { code: status === 413 ? 'body_too_large' : 'server_error', message: status < 500 ? error.message : 'Server is unavailable.' } }));
    }
  });
  server.requestTimeout = 30000; server.headersTimeout = 15000;
  // The shared Worker answers an accepted notification stream with a 200
  // Response marked X-Apc-Upgrade (a 101 Response cannot be constructed in
  // Node, and the Worker passes the marker headers through untouched). Only
  // this adapter owns the raw socket, so it completes the handshake here and
  // hands the live socket to the hub; any other status is answered as plain
  // HTTP and the socket is closed, exactly as a failed handshake looks to
  // the client.
  const upgradeSockets = new WebSocketServer({ noServer: true });
  upgradeSockets.on('wsClientError', (error, socket) => { try { socket.destroy(); } catch { /* Already gone. */ } });
  server.on('upgrade', (request, socket, head) => {
    (async () => {
      try {
        if (!request.url?.startsWith('/') || request.url.startsWith('//')) throw Object.assign(new Error('Invalid request URL.'), { status: 400 });
        const url = new URL(request.url, origin); if (url.origin !== origin.origin) throw Object.assign(new Error('Invalid request URL.'), { status: 400 });
        const headers = new Headers();
        for (const [name, value] of Object.entries(request.headers)) if (value !== undefined) headers.set(name, Array.isArray(value) ? value.join(', ') : value);
        const response = await worker.fetch(new Request(url, { method: 'GET', headers }), environment);
        if (response.headers.get('X-Apc-Upgrade') !== 'websocket') {
          const body = Buffer.from(await response.text());
          socket.write(`HTTP/1.1 ${response.status} ${STATUS_CODES[response.status] ?? ''}\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\nConnection: close\r\n\r\n`);
          socket.end(body);
          return;
        }
        const principal = response.headers.get('X-Apc-Principal');
        const token = response.headers.get('X-Apc-Token');
        if (!principal || !token) { socket.destroy(); return; }
        const browser = response.headers.get('X-Apc-Browser') === '1';
        upgradeSockets.handleUpgrade(request, socket, head, (ws) => {
          socket.setTimeout(0);
          notifications.attach(principal, token, browser, ws);
        });
      } catch (error) {
        try { socket.destroy(); } catch { /* Already gone. */ }
      }
    })();
  });
  return { server, database, async close() { notifications.close(); upgradeSockets.close(); await new Promise((resolveClose, reject) => server.close(error => error ? reject(error) : resolveClose())); database.close(); } };
}
