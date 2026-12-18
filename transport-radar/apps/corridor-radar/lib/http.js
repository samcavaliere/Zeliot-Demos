// Tiny HTTP server (health, optional extra routes) and a GET helper with the demo User-Agent.
const http = require("http");

const USER_AGENT = "condense-transport-radar-demo";

// opts.port: default HTTP_PORT or 8080
// opts.health: () => object merged into the /health body
// opts.routes: async (req, res) => true when it handled the request
function startServer(opts = {}) {
  const port = Number(opts.port || process.env.HTTP_PORT || 8080);
  const server = http.createServer(async (req, res) => {
    res.setHeader("Access-Control-Allow-Origin", "*");
    try {
      const path = (req.url || "/").split("?")[0];
      if (req.method === "GET" && path === "/health") {
        let extra = {};
        try { extra = (opts.health && opts.health()) || {}; } catch (e) { console.error("[http] health callback failed:", e.message); }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true, ...extra }));
        return;
      }
      if (opts.routes && (await opts.routes(req, res))) return;
      res.writeHead(404, { "Content-Type": "application/json" });
      res.end('{"error":"not found"}');
    } catch (e) {
      console.error("[http] request failed:", e.message);
      if (!res.headersSent) res.writeHead(500, { "Content-Type": "application/json" });
      res.end('{"error":"server error"}');
    }
  });
  server.on("error", (e) => console.error("[http] server error:", e.message));
  server.listen(port, () => console.log("[http] listening on %d", port));
  return server;
}

// GET with a timeout. Returns the Response; throws on network error, timeout or non-2xx.
async function httpGet(url, { timeoutMs = 20000, headers = {} } = {}) {
  const res = await fetch(url, {
    headers: { "User-Agent": USER_AGENT, ...headers },
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!res.ok) throw new Error(`HTTP ${res.status} for ${url}`);
  return res;
}

const getJson = async (url, o) => (await httpGet(url, o)).json();
const getText = async (url, o) => (await httpGet(url, o)).text();

module.exports = { startServer, httpGet, getJson, getText, USER_AGENT };
