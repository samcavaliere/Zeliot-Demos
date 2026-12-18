// Save small real samples for tests: npm run capture
// Keeps a handful of Maryland (WZDx 4.1) and DriveBC (Open511) records. The WZDx 3.x fixture is hand-written
// because no feed on the list serves 3.x any more, and is not touched here.
const fs = require('fs');
const path = require('path');
const { getJson } = require('./lib/http');
(async () => {
  const dir = path.join(__dirname, 'test', 'fixtures');
  fs.mkdirSync(dir, { recursive: true });
  const md = await getJson('https://filter.ritis.org/wzdx_v4.1/mdot.geojson', { timeoutMs: 40000 });
  md.features = md.features.slice(0, 8);
  fs.writeFileSync(path.join(dir, 'wzdx-41-capture.json'), JSON.stringify(md, null, 1));
  const bc = await getJson('https://api.open511.gov.bc.ca/events?format=json&status=ACTIVE&limit=500', { timeoutMs: 40000 });
  bc.events = bc.events.slice(0, 8);
  fs.writeFileSync(path.join(dir, 'open511-capture.json'), JSON.stringify(bc, null, 1));
  console.log('saved wzdx-41-capture.json and open511-capture.json');
})().catch((e) => { console.error(e.message); process.exit(1); });
