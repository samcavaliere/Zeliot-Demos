// Save the live FAA feed for tests: npm run capture
// (test/fixtures/faa-sample.xml is hand-written to cover all four program types and is not overwritten.)
const fs = require('fs');
const path = require('path');
const { getText } = require('./lib/http');
(async () => {
  const dir = path.join(__dirname, 'test', 'fixtures');
  fs.mkdirSync(dir, { recursive: true });
  const text = await getText('https://nasstatus.faa.gov/api/airport-status-information');
  fs.writeFileSync(path.join(dir, 'faa-live.xml'), text);
  console.log('saved faa-live.xml (%d bytes)', text.length);
})().catch((e) => { console.error(e.message); process.exit(1); });
