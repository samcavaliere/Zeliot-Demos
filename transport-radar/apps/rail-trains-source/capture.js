// Save trimmed real samples of both feeds for tests: npm run capture
// The full Amtrak feed is about 1 MB, so this keeps a handful of Active Amtrak trains (latest, middle and earliest
// by delay, plus other providers and states) and a few VIA trains. Station lists are shortened.
const fs = require('fs');
const path = require('path');
const { getJson } = require('./lib/http');
(async () => {
  const dir = path.join(__dirname, 'test', 'fixtures');
  fs.mkdirSync(dir, { recursive: true });

  const am = await getJson('https://api-v3.amtraker.com/v3/trains', { timeoutMs: 40000 });
  const trains = Object.values(am).flat();
  const take = [];
  const active = trains.filter((t) => t.trainState === 'Active' && t.provider === 'Amtrak');
  take.push(...active.slice(0, 3));
  for (const [p, s] of [['Via', 'Active'], ['Brightline', 'Active'], ['Amtrak', 'Predeparture'], ['Amtrak', 'Completed']]) {
    const t = trains.find((x) => x.provider === p && x.trainState === s);
    if (t) take.push(t);
  }
  const out = {};
  for (const t of take) {
    const c = { ...t, stations: (t.stations || []).slice(0, 6) };
    delete c.alerts;
    (out[c.trainNum] ||= []).push(c);
  }
  fs.writeFileSync(path.join(dir, 'amtrak-capture.json'), JSON.stringify(out, null, 1));

  const via = await getJson('https://tsimobile.viarail.ca/data/allData.json', { timeoutMs: 40000 });
  const v = {};
  for (const [k, t] of Object.entries(via).slice(0, 5)) {
    const c = { ...t, times: (t.times || []).slice(0, 4) };
    delete c.alerts;
    v[k] = c;
  }
  fs.writeFileSync(path.join(dir, 'via-capture.json'), JSON.stringify(v, null, 1));
  console.log('saved amtrak-capture.json and via-capture.json');
})().catch((e) => { console.error(e.message); process.exit(1); });
