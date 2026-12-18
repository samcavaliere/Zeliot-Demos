// Copy apps/lib/*.js into every apps/<name>/lib so each app builds from its own folder.
const fs = require("fs");
const path = require("path");
const apps = path.join(__dirname, "..", "apps");
const src = path.join(apps, "lib");
const files = fs.readdirSync(src).filter((f) => f.endsWith(".js"));
let n = 0;
for (const d of fs.readdirSync(apps, { withFileTypes: true })) {
  if (!d.isDirectory() || d.name === "lib") continue;
  const dest = path.join(apps, d.name, "lib");
  fs.mkdirSync(dest, { recursive: true });
  for (const f of files) fs.copyFileSync(path.join(src, f), path.join(dest, f));
  console.log("synced lib into apps/%s/lib (%d files)", d.name, files.length);
  n++;
}
if (!n) console.log("no apps to sync yet");
