// Copy the built page and corridors.json into the corridor-radar app so its Docker build includes them.
// (corridors.json is the fallback when CORRIDORS_URL cannot be reached.)
const fs = require("fs");
const path = require("path");
const root = path.join(__dirname, "..");
const dir = path.join(root, "apps", "corridor-radar");
if (!fs.existsSync(dir)) { console.log("apps/corridor-radar does not exist yet, nothing to sync"); process.exit(0); }
for (const [from, to] of [["page/corridor-radar.html.gz", "corridor-radar.html.gz"], ["corridors.json", "corridors.json"]]) {
  fs.copyFileSync(path.join(root, from), path.join(dir, to));
  console.log("synced %s into apps/corridor-radar", from);
}
