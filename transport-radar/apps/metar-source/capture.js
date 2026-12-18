// Save a small real sample of the feed for tests: npm run capture
const fs = require('fs');
const path = require('path');
const { getText } = require('./lib/http');
(async () => {
  const dir = path.join(__dirname, 'test', 'fixtures');
  fs.mkdirSync(dir, { recursive: true });
  const text = await getText('https://aviationweather.gov/api/data/metar?format=json&hours=2&ids=KJFK,KORD,KDEN,CYYZ');
  fs.writeFileSync(path.join(dir, 'metar-sample.json'), text);
  console.log('saved metar-sample.json (%d bytes)', text.length);
})().catch((e) => { console.error(e.message); process.exit(1); });
