// Copy the built page into the corridor-radar app so its Docker build includes it.
const fs = require("fs");
const path = require("path");
const from = path.join(__dirname, "..", "page", "corridor-radar.html.gz");
const dir = path.join(__dirname, "..", "apps", "corridor-radar");
if (!fs.existsSync(dir)) { console.log("apps/corridor-radar does not exist yet, nothing to sync"); process.exit(0); }
fs.copyFileSync(from, path.join(dir, "corridor-radar.html.gz"));
console.log("synced page into apps/corridor-radar");
