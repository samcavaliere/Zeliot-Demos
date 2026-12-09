// Precompute the sample portfolio for the risk-radar app: same seed as the page,
// plus each policy's county FIPS and FEMA flood zone, so the server can score without a map library.
// Run from radar/: npm i d3-geo topojson-client && node make_portfolio.js
const fs = require("fs"), vm = require("vm"), d3 = require("d3-geo"), topojson = require("topojson-client");
const ctx = {}; vm.createContext(ctx);
vm.runInContext(fs.readFileSync(__dirname + "/data/portfolio.js", "utf8") + ";this.buildPortfolio=buildPortfolio", ctx);
vm.runInContext(fs.readFileSync(__dirname + "/data/snapshot.js", "utf8").replace("window.SNAP", "this.SNAP"), ctx);
const topo = JSON.parse(fs.readFileSync(__dirname + "/data/counties-10m.json"));
const counties = topojson.feature(topo, topo.objects.counties).features; counties.forEach(c => c.bb = d3.geoBounds(c));
const countyOf = (lon, lat) => { for (const c of counties) { const b = c.bb; if (lon < b[0][0] || lon > b[1][0] || lat < b[0][1] || lat > b[1][1]) continue; if (d3.geoContains(c, [lon, lat])) return c; } return null; };
const Z = (ctx.SNAP.zones || "").split(",");
const pf = ctx.buildPortfolio().map((p, i) => ({ ...p, zone: Z[i] || "N" })).filter(p => p.zone !== "W")
  .map(p => { const c = countyOf(p.lon, p.lat); return { ...p, fips: c ? c.id : null, county: c ? c.properties.name : null }; });
fs.writeFileSync(__dirname + "/../risk-radar/portfolio.json", JSON.stringify(pf));
console.log(pf.length, "policies,", pf.filter(p => !p.fips).length, "without county");
