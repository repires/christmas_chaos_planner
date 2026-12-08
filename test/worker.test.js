import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { migrate, tx } from '../server/schema.js';
import { createDoSqliteAdapter } from '../worker/sqlite-adapter.js';
import { createHouseHandler } from '../worker/house-core.js';
import { createWsClient } from '../client/src/ws-client.js';

/** Minimal Cloudflare Durable Object `ctx.storage` mock backed by real in-memory SQLite. */
function createMockDoStorage() {
  const raw = new DatabaseSync(':memory:');
  raw.exec('PRAGMA foreign_keys = ON;');
  let txCalls = 0;

  return {
    get txCalls() { return txCalls; },
    sql: {
      exec(query, ...params) {
        if (params.length === 0 && /;\s*\S/.test(query.trim())) {
          raw.exec(query);
          return { toArray: () => [], rowsWritten: 0 };
        }
        const stmt = raw.prepare(query);
        const trimmed = query.trim().toUpperCase();
        if (trimmed.startsWith('SELECT') || trimmed.startsWith('PRAGMA') || trimmed.includes('RETURNING')) {
          const rows = stmt.all(...params);
          return { toArray: () => rows, rowsWritten: 0 };
        }
        const res = stmt.run(...params);
        return { toArray: () => [], rowsWritten: Number(res.changes ?? 0) };
      },
    },
    transactionSync(fn) {
      txCalls += 1;
      raw.exec('BEGIN');
      try {
        const result = fn();
        raw.exec('COMMIT');
        return result;
      } catch (e) {
        raw.exec('ROLLBACK');
        throw e;
      }
    },
  };
}

/** In-memory bidirectional WebSocket pair for testing Worker <-> Client transport. */
function createMockWebSocketPair() {
  const makeSide = () => {
    const listeners = new Map();
    const side = {
      readyState: 1, // OPEN
      peer: null,
      accepted: false,
      accept() { side.accepted = true; },
      addEventListener(type, fn) {
        if (!listeners.has(type)) listeners.set(type, new Set());
        listeners.get(type).add(fn);
      },
      _emit(type, ev) {
        for (const fn of [...(listeners.get(type) ?? [])]) fn(ev);
      },
      send(data) {
        if (side.readyState !== 1) throw new Error('socket closed');
        queueMicrotask(() => side.peer?._emit('message', { data }));
      },
      close(code = 1000, reason = '') {
        if (side.readyState === 3) return;
        side.readyState = 3;
        side._emit('close', { code, reason });
        if (side.peer && side.peer.readyState !== 3) {
          side.peer.readyState = 3;
          queueMicrotask(() => side.peer._emit('close', { code, reason }));
        }
      },
    };
    return side;
  };

  const client = makeSide();
  const server = makeSide();
  client.peer = server;
  server.peer = client;
  return [client, server];
}

test('DO SQLite adapter runs migrations, queries, and transactionSync', () => {
  const storage = createMockDoStorage();
  const db = createDoSqliteAdapter(storage);
  migrate(db);

  const settings = db.prepare('SELECT key, value FROM settings').all();
  assert.ok(settings.length >= 6, 'default settings should be seeded');

  const val = tx(db, () => {
    db.prepare('INSERT INTO settings(key, value) VALUES (?, ?)').run('test_key', '"ok"');
    return db.prepare('SELECT value FROM settings WHERE key = ?').get('test_key');
  });
  assert.equal(storage.txCalls, 1);
  assert.equal(val.value, '"ok"');

  assert.throws(() => {
    tx(db, () => {
      db.prepare('UPDATE settings SET value = ? WHERE key = ?').run('"rolled_back"', 'test_key');
      throw new Error('boom');
    });
  }, /boom/);
  assert.equal(db.prepare('SELECT value FROM settings WHERE key = ?').get('test_key').value, '"ok"');
});

test('Worker HTTP endpoints: health, register, login, logout, and ws guards', async () => {
  const storage = createMockDoStorage();
  const db = createDoSqliteAdapter(storage);
  migrate(db);

  const handler = createHouseHandler({
    db,
    env: { INVITE_CODE: 'NATAL2026', SLEEP_HOURS: '8' },
    createWebSocketPair: createMockWebSocketPair,
  });

  try {
    const health = await handler.fetch(new Request('https://natal.pires.pro/api/health'));
    assert.equal(health.status, 200);
    assert.deepEqual(await health.json(), { ok: true, runtime: 'cloudflare-workers' });

    const badInvite = await handler.fetch(new Request('https://natal.pires.pro/api/register', {
      method: 'POST',
      body: JSON.stringify({ name: 'Renato', pin: '1234', inviteCode: 'WRONG' }),
    }));
    assert.equal(badInvite.status, 403);

    const reg = await handler.fetch(new Request('https://natal.pires.pro/api/register', {
      method: 'POST',
      body: JSON.stringify({ name: 'Renato', pin: '1234', inviteCode: 'NATAL2026' }),
    }));
    assert.equal(reg.status, 200);
    const regData = await reg.json();
    assert.ok(regData.token);
    assert.ok(regData.userId);
    const dbUser = db.prepare('SELECT is_admin FROM users WHERE id = ?').get(regData.userId);
    assert.equal(dbUser.is_admin, 1);

    const loginOk = await handler.fetch(new Request('https://natal.pires.pro/api/login', {
      method: 'POST',
      body: JSON.stringify({ name: 'Renato', pin: '1234' }),
    }));
    assert.equal(loginOk.status, 200);

    const wsNoUpgrade = await handler.fetch(new Request('https://natal.pires.pro/ws?token=' + regData.token));
    assert.equal(wsNoUpgrade.status, 426);

    const wsBadToken = await handler.fetch(new Request('https://natal.pires.pro/ws?token=invalid', {
      headers: { Upgrade: 'websocket' },
    }));
    assert.equal(wsBadToken.status, 401);

    const logoutRes = await handler.fetch(new Request('https://natal.pires.pro/api/logout', {
      method: 'POST',
      headers: { Authorization: `Bearer ${regData.token}` },
    }));
    assert.equal(logoutRes.status, 200);
  } finally {
    handler.close();
  }
});

test('WebSocket client <-> Worker DO end-to-end: hello, state, chat, action, stats, disconnect', async () => {
  const storage = createMockDoStorage();
  const db = createDoSqliteAdapter(storage);
  migrate(db);

  const handler = createHouseHandler({
    db,
    env: { INVITE_CODE: 'JINGLE' },
    createWebSocketPair: createMockWebSocketPair,
  });

  try {
    const reg = await handler.fetch(new Request('https://natal.pires.pro/api/register', {
      method: 'POST',
      body: JSON.stringify({ name: 'Gui', pin: '4321', inviteCode: 'JINGLE' }),
    }));
    const { token, userId } = await reg.json();

    const [clientWs, serverWs] = createMockWebSocketPair();
    serverWs.accept();

    const FakeWebSocket = function () {
      queueMicrotask(() => clientWs._emit('open', {}));
      return clientWs;
    };
    FakeWebSocket.OPEN = 1;

    const client = createWsClient({
      token,
      url: `wss://natal.pires.pro/ws?token=${token}`,
      WebSocketImpl: FakeWebSocket,
      reconnectDelayMs: 50,
    });

    const helloPromise = new Promise(resolve => client.on('hello', resolve));
    const statePromise = new Promise(resolve => client.on('state', resolve));
    const chatBroadcast = new Promise(resolve => client.on('chat', resolve));

    const dbUser = db.prepare('SELECT * FROM users WHERE id = ?').get(userId);
    handler.attachServerSocket(serverWs, dbUser);

    const hello = await helloPromise;
    assert.equal(hello.me, userId);
    const state = await statePromise;
    assert.equal(state.users.length, 1);
    assert.equal(handler.house.isOnline(userId), true);

    const chatAck = await new Promise(resolve => client.emit('chat', 'Feliz Natal!', resolve));
    assert.equal(chatAck.ok, true);
    const broadcastMsg = await chatBroadcast;
    assert.equal(broadcastMsg.text, 'Feliz Natal!');

    const dishAck = await new Promise((resolve, reject) => {
      client.timeout(2000).emit('action', 'dish.add', { name: 'Rabanada', category: 'DESSERT' }, (err, res) => {
        if (err) reject(err);
        else resolve(res);
      });
    });
    assert.equal(dishAck.ok, true);

    const statsAck = await new Promise((resolve, reject) => {
      client.timeout(2000).emit('stats', { tzOffset: 0 }, (err, res) => {
        if (err) reject(err);
        else resolve(res);
      });
    });
    assert.equal(statsAck.ok, true);
    assert.ok(statsAck.data);

    // Volatile move should not throw.
    client.volatile.emit('move', { x: 100, y: 200 });

    client.disconnect();
    await new Promise(r => setTimeout(r, 20));
    assert.equal(handler.house.isOnline(userId), false);
  } finally {
    handler.close();
  }
});

test('Deployment config regression: wrangler.jsonc and GitHub Actions workflow', () => {
  const wrangler = JSON.parse(readFileSync(new URL('../wrangler.jsonc', import.meta.url), 'utf8'));
  assert.equal(wrangler.main, 'worker/index.js');
  assert.ok(wrangler.compatibility_flags.includes('nodejs_compat'));
  assert.deepEqual(wrangler.migrations, [{ tag: 'v1', new_sqlite_classes: ['HouseDO'] }]);
  assert.ok(
    wrangler.routes.some(r => r.pattern === 'natal.pires.pro' && r.custom_domain === true),
    'wrangler.jsonc must bind custom domain natal.pires.pro'
  );
  assert.ok(wrangler.assets.run_worker_first.includes('/api/*'));
  assert.ok(wrangler.assets.run_worker_first.includes('/ws'));

  const workflow = readFileSync(new URL('../.github/workflows/deploy-cloudflare.yml', import.meta.url), 'utf8');
  assert.match(workflow, /npm test/);
  assert.match(workflow, /npm run build:worker/);
  assert.match(workflow, /cloudflare\/wrangler-action@v4/);
  assert.match(workflow, /ref: \$\{\{ inputs\.ref \}\}/, 'deploy must check out the ref the sync caller passes');
  assert.match(workflow, /CLOUDFLARE_API_TOKEN/);
  assert.match(workflow, /CLOUDFLARE_ACCOUNT_ID/);
  assert.match(workflow, /workflow_call:/);

  const syncWorkflow = readFileSync(new URL('../.github/workflows/sync-upstream.yml', import.meta.url), 'utf8');
  assert.match(syncWorkflow, /guilindner\/christmas_chaos_planner\.git/);
  assert.match(syncWorkflow, /git merge --no-edit upstream\/main/);
  assert.match(syncWorkflow, /uses:\s*\.\/\.github\/workflows\/deploy-cloudflare\.yml/);
  // A called workflow only gets the permissions its caller job grants (repo default token is read-only).
  assert.match(syncWorkflow, /deployments:\s*write/, 'sync deploy job must grant deployments: write');
  assert.match(syncWorkflow, /ref:\s*main/, 'sync must deploy main, not the pre-merge github.sha');
});
