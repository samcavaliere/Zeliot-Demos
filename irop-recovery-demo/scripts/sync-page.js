// Copy the dashboard page into the irop-recovery app so its Docker build includes it.
const fs = require("fs");
const path = require("path");
const root = path.join(__dirname, "..");
const dest = path.join(root, "apps", "irop-recovery", "page");
fs.mkdirSync(dest, { recursive: true });
fs.copyFileSync(path.join(root, "page", "dashboard.html"), path.join(dest, "dashboard.html"));
console.log("synced page/dashboard.html into apps/irop-recovery/page");
