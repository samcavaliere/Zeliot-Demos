// Run node --test in solver/ and in every app that has a test folder.
const fs = require("fs");
const path = require("path");
const { spawnSync } = require("child_process");
const root = path.join(__dirname, "..");
let failed = 0;

function runIn(dir, label) {
  console.log("== %s", label);
  const r = spawnSync(process.execPath, ["--test"], { cwd: dir, stdio: "inherit" });
  if (r.status !== 0) failed++;
}

const solverDir = path.join(root, "solver");
if (fs.existsSync(path.join(solverDir, "test"))) runIn(solverDir, "solver");

const apps = path.join(root, "apps");
for (const d of fs.readdirSync(apps, { withFileTypes: true })) {
  if (!d.isDirectory() || d.name === "lib") continue;
  const dir = path.join(apps, d.name);
  const t = path.join(dir, "test");
  if (!fs.existsSync(t) || !fs.readdirSync(t).some((f) => f.endsWith(".js"))) {
    console.log("== %s: no tests yet", d.name);
    continue;
  }
  runIn(dir, d.name);
}
process.exit(failed ? 1 : 0);
