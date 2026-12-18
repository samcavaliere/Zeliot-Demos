const test = require('node:test');
const assert = require('node:assert');
const { spawn } = require('child_process');
const http = require('http');
const zlib = require('zlib');
const path = require('path');
const { routes, setLatestForTest } = require('../index');

const get = (port, p) => new Promise((resolve, reject) => {
  http.get({ host: '127.0.0.1', port, path: p, agent: false, headers: { Connection: 'close' } }, (r) => {
    const chunks = [];
    r.on('data', (d) => chunks.push(d));
    r.on('end', () => resolve({ status: r.statusCode, headers: r.headers, body: Buffer.concat(chunks) }));
  }).on('error', reject);
});

const fakeRes = () => {
  const r = { status: null, headers: {}, body: null, writeHead(s, h) { this.status = s; Object.assign(this.headers, h); }, end(b) { this.body = b; } };
  return r;
};

test('/feed answers 503 until something has been scored, so the page keeps its recorded snapshot', async () => {
  setLatestForTest(null);
  const res = fakeRes();
  assert.strictEqual(await routes({ method: 'GET', url: '/feed?t=1' }, res), true);
  assert.strictEqual(res.status, 503);
});

test('other methods are not handled', async () => {
  assert.strictEqual(await routes({ method: 'POST', url: '/feed' }, fakeRes()), false);
});

test('REPLAY_FILE mode serves the snapshot as a fresh /feed and the gzipped page at /', async (t) => {
  const port = 18090 + Math.floor(Math.random() * 500);
  const snap = path.join(__dirname, '..', '..', '..', 'page', 'data', 'snapshot.json');
  const child = spawn(process.execPath, ['index.js'], { cwd: path.join(__dirname, '..'), env: { ...process.env, HTTP_PORT: String(port), REPLAY_FILE: snap }, stdio: 'ignore' });
  t.after(() => child.kill());
  let up = false;
  for (let i = 0; i < 50 && !up; i++) { try { await get(port, '/health'); up = true; } catch (_) { await new Promise((r) => setTimeout(r, 100)); } }
  assert.ok(up, 'app did not start');

  const h = JSON.parse((await get(port, '/health')).body);
  assert.strictEqual(h.ok, true);
  assert.strictEqual(h.mode, 'replay-file');

  const f = await get(port, '/feed?x=1');
  assert.strictEqual(f.status, 200);
  assert.strictEqual(f.headers['cache-control'], 'no-store');
  assert.strictEqual(f.headers['access-control-allow-origin'], '*');
  const feed = JSON.parse(f.body);
  assert.strictEqual(feed.corridors.length, 15);
  assert.ok(Date.now() - Date.parse(feed.taken) < 5000, 'taken is fresh, so the page shows LIVE');

  for (const p of ['/', '/anything', '/?replay']) {
    const r = await get(port, p);
    assert.strictEqual(r.status, 200, p);
    assert.strictEqual(r.headers['content-type'], 'text/html; charset=utf-8');
    assert.strictEqual(r.headers['content-encoding'], 'gzip');
    const html = zlib.gunzipSync(r.body).toString();
    assert.ok(html.includes('<title>') && html.includes('SNAPSHOT'), p);
  }
});
