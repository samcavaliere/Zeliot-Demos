// Save small real samples for tests: npm run capture
// Keeps a few Environment Canada alerts and the head of the SMN index. The SMN CAP fixtures are large
// (up to 340 KB, with thousands of polygon points), so smn-cap-518.xml is a hand-trimmed copy and is not overwritten.
const fs = require('fs');
const path = require('path');
const { getJson, getText } = require('./lib/http');
(async () => {
  const dir = path.join(__dirname, 'test', 'fixtures');
  fs.mkdirSync(dir, { recursive: true });
  const ec = await getJson('https://api.weather.gc.ca/collections/weather-alerts/items?f=json&limit=500', { timeoutMs: 40000 });
  ec.features = ec.features.slice(0, 6);
  fs.writeFileSync(path.join(dir, 'ec-capture.json'), JSON.stringify(ec, null, 1));
  const atom = await getText('https://smn.conagua.gob.mx/tools/PHP/feedsmn/cap.php', { timeoutMs: 30000 });
  const head = atom.split('<entry>')[0];
  const entries = (atom.match(/<entry>[\s\S]*?<\/entry>/g) || []).slice(0, 3);
  fs.writeFileSync(path.join(dir, 'smn-atom-capture.xml'), head + entries.join('') + '</feed>\n');
  console.log('saved ec-capture.json and smn-atom-capture.xml');
})().catch((e) => { console.error(e.message); process.exit(1); });
