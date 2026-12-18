// Run node --test in every app that has a test folder.
const fs = require("fs");
const path = require("path");
const { spawnSync } = require("child_process");
const apps = path.join(__dirname, "..", "apps");
let failed = 0;
for (const d of fs.readdirSync(apps, { withFileTypes: true })) {
  if (!d.isDirectory()) continue;
  const dir = path.join(apps, d.name);
  const t = path.join(dir, "test");
  if (!fs.existsSync(t) || !fs.readdirSync(t).some((f) => f.endsWith(".js"))) { console.log("== %s: no tests yet", d.name); continue; }
  console.log("== %s", d.name);
  const r = spawnSync(process.execPath, ["--test"], { cwd: dir, stdio: "inherit" });
  if (r.status !== 0) failed++;
}
process.exit(failed ? 1 : 0);
