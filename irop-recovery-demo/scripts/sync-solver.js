// Copy solver/*.js (the dual-horizon model, not its own node_modules or tests) into
// apps/irop-recovery/solver, so the transform's Docker build has it without a workspace reference.
const fs = require("fs");
const path = require("path");
const root = path.join(__dirname, "..");
const src = path.join(root, "solver");
const dest = path.join(root, "apps", "irop-recovery", "solver");
fs.mkdirSync(dest, { recursive: true });
const files = fs.readdirSync(src).filter((f) => f.endsWith(".js"));
for (const f of files) fs.copyFileSync(path.join(src, f), path.join(dest, f));
console.log("synced solver into apps/irop-recovery/solver (%d files)", files.length);
