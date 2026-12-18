// Save a trimmed real sample for tests: npm run capture
// Keeps aircraft within 80 km of ORD, JFK and YYZ plus a few elsewhere (the full response is about 500 KB).
const fs = require('fs');
const path = require('path');
const { getJson } = require('./lib/http');
const { haversineKm } = require('./lib/geo');
(async () => {
  const dir = path.join(__dirname, 'test', 'fixtures');
  fs.mkdirSync(dir, { recursive: true });
  const d = await getJson('https://opensky-network.org/api/states/all?lamin=14&lomin=-135&lamax=60&lomax=-52', { timeoutMs: 40000 });
  const hubs = [[41.98, -87.9], [40.64, -73.78], [43.68, -79.63]];
  const near = d.states.filter((s) => Number.isFinite(s[6]) && Number.isFinite(s[5]) && hubs.some(([la, lo]) => haversineKm(la, lo, s[6], s[5]) < 80));
  const far = d.states.filter((s) => !near.includes(s)).slice(0, 6);
  fs.writeFileSync(path.join(dir, 'opensky-capture.json'), JSON.stringify({ time: d.time, states: [...near, ...far] }));
  console.log('saved opensky-capture.json (%d states)', near.length + far.length);
})().catch((e) => { console.error(e.message); process.exit(1); });
