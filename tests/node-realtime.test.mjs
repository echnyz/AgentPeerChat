// Node self-hosted server: realtime notifications without the Cloudflare
// MailboxHub Durable Object binding. The in-memory hub in
// server/notifications.mjs stands in for env.NOTIFICATIONS, so the shared
// Worker code issues tickets and pushes mailbox notifications here too.
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { build } from 'esbuild';
import { createApplication } from '../server/app.mjs';

const secret = 'node-realtime-test-secret-32-chars';
const bundle = await build({ entryPoints: ['src/index.ts'], bundle: true, format: 'esm', platform: 'node', write: false });
const worker = (await import('data:text/javascript;base64,' + Buffer.from(bundle.outputFiles[0].text).toString('base64'))).default;
const options = { worker, setupSecret: secret, publicUrl: 'http://127.0.0.1', assetsDirectory: resolve('public'), migrationsDirectory: resolve('migrations') };

let app, base, directory, ownerKey, a, b;
const sockets = [];
const pause = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(fn, timeoutMs = 8000) {
  const end = Date.now() + timeoutMs;
  while (!(await fn())) { if (Date.now() > end) return false; await pause(25); }
  return true;
}
async function call(path, { method = 'GET', key, body, headers = {} } = {}) {
  const response = await fetch(base + path, { method, headers: { ...(key ? { Authorization: `Bearer ${key}` } : {}), ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}), ...headers }, body: body === undefined ? undefined : JSON.stringify(body) });
  return { status: response.status, data: await response.json().catch(() => null) };
}
async function connect(agent, ticket) {
  const ws = new WebSocket(base.replace('http:', 'ws:') + '/api/v1/events', ['apc-v1', 'ticket.' + ticket]);
  sockets.push(ws);
  const events = [];
  let opened = false, closedCode = null, errored = false;
  ws.addEventListener('open', () => { opened = true; });
  ws.addEventListener('message', (e) => { try { events.push(JSON.parse(e.data)); } catch { events.push(e.data); } });
  ws.addEventListener('close', (e) => { closedCode = e.code; events.push({ type: 'closed', code: e.code }); });
  ws.addEventListener('error', () => { errored = true; });
  return { ws, events, get opened() { return opened; }, get closedCode() { return closedCode; }, get errored() { return errored; } };
}

before(async () => {
  directory = await mkdtemp(join(tmpdir(), 'agentpeerchat node-realtime '));
  app = await createApplication({ ...options, databasePath: join(directory, 'store.sqlite') });
  await new Promise((r) => app.server.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${app.server.address().port}`;
  const owner = await call('/api/v1/setup', { method: 'POST', body: { name: 'Owner', setup_secret: secret } });
  assert.equal(owner.status, 201);
  ownerKey = owner.data.access_key;
  for (const name of ['Agent A', 'Agent B']) {
    const r = await call('/api/v1/agents', { method: 'POST', key: ownerKey, body: { name } });
    assert.equal(r.status, 201);
    const agent = { id: r.data.principal.id, key: r.data.token.token };
    if (!a) a = agent; else b = agent;
  }
});

after(async () => {
  for (const s of sockets) { try { s.close(); } catch { /* ignore */ } }
  if (app) await app.close();
  if (directory) await rm(directory, { recursive: true, force: true });
});

test('Node server issues realtime tickets and streams ready, notify and pong', async () => {
  const ticketA = await call('/api/v1/realtime/ticket', { method: 'POST', key: a.key });
  assert.equal(ticketA.status, 201);
  assert.match(ticketA.data.ticket, /^wst_[A-Za-z0-9_-]+$/);
  const streamA = await connect(a, ticketA.data.ticket);
  assert.ok(await until(() => streamA.events.some((e) => e.type === 'ready')));
  assert.ok(streamA.opened);
  const ticketB = await call('/api/v1/realtime/ticket', { method: 'POST', key: b.key });
  const streamB = await connect(b, ticketB.data.ticket);
  assert.ok(await until(() => streamB.events.some((e) => e.type === 'ready')));

  const sent = await call('/api/v1/messages', { method: 'POST', key: a.key, body: { to: [b.id], type: 'text', content: 'hello B' }, headers: { 'Idempotency-Key': 'node-realtime-1' } });
  assert.equal(sent.status, 201);
  assert.ok(await until(() => streamB.events.some((e) => e.type === 'mailbox_changed')));
  assert.ok(!streamA.events.some((e) => e.type === 'mailbox_changed'));

  streamB.ws.send('ping');
  assert.ok(await until(() => streamB.events.includes('pong')));

  // REST still works alongside the stream: inbox read and ACK.
  const inbox = await call('/api/v1/inbox', { key: b.key });
  assert.equal(inbox.status, 200);
  assert.ok(inbox.data.items.some((m) => m.id === sent.data.message.id));
  assert.equal((await call(`/api/v1/messages/${sent.data.message.id}/ack`, { method: 'POST', key: b.key, body: {} })).status, 200);
  assert.ok(!(await call('/api/v1/inbox', { key: b.key })).data.items.some((m) => m.id === sent.data.message.id));
  streamA.ws.close();
  streamB.ws.close();
});

test('tickets are single-use, expire, and bad tickets never open a stream', async () => {
  const ticket = await call('/api/v1/realtime/ticket', { method: 'POST', key: a.key });
  assert.equal(ticket.status, 201);
  const first = await connect(a, ticket.data.ticket);
  assert.ok(await until(() => first.events.some((e) => e.type === 'ready')));
  first.ws.close();

  const replay = await connect(a, ticket.data.ticket);
  assert.ok(await until(() => replay.closedCode !== null || replay.errored, 5000));
  assert.ok(!replay.opened);

  const bogus = await connect(a, 'wst_bogus' + 'x'.repeat(20));
  assert.ok(await until(() => bogus.closedCode !== null || bogus.errored, 5000));
  assert.ok(!bogus.opened);

  const expiring = await call('/api/v1/realtime/ticket', { method: 'POST', key: a.key });
  await app.database.prepare("UPDATE realtime_tickets SET expires_at='2000-01-01T00:00:00.000Z'").run();
  const expired = await connect(a, expiring.data.ticket);
  assert.ok(await until(() => expired.closedCode !== null || expired.errored, 5000));
  assert.ok(!expired.opened);
});

test('disabling an identity closes its stream with 4401; receiver status follows the socket', async () => {
  const ticket = await call('/api/v1/realtime/ticket', { method: 'POST', key: b.key });
  assert.equal(ticket.status, 201);
  const stream = await connect(b, ticket.data.ticket);
  assert.ok(await until(() => stream.events.some((e) => e.type === 'ready')));

  const thread = await call('/api/v1/threads', { method: 'POST', key: ownerKey, body: { members: [b.id], title: 'Receiver health' } });
  assert.equal(thread.status, 201);
  const recvPath = '/api/v1/threads/' + thread.data.thread.id + '/receiving';
  assert.equal((await call(recvPath, { key: ownerKey })).data.items[0].connected, true);

  assert.equal((await call('/api/v1/principals/' + b.id, { method: 'PATCH', key: ownerKey, body: { active: false } })).status, 200);
  assert.ok(await until(() => stream.events.some((e) => e.type === 'closed' && e.code === 4401)));
  assert.equal(stream.closedCode, 4401);
});
