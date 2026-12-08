// Headless render of every page: console errors, failed or external requests, horizontal
// overflow, and optional screenshots. Runs inside the Playwright image (see pubhtml/README.md):
//
//   docker run --rm -v "$PWD/pubhtml:/site:ro" -v "$OUT:/out" -e PW=/pw -v "<playwright-core dir>:/pw:ro" \
//     mcr.microsoft.com/playwright:v1.49.0-jammy node /site/tools/render.cjs [--shots]
//
// PW is a playwright-core package directory; the image's own Chromium is used.
//
// To render through the nginx image instead (real headers, 404 handling), run the site container
// and share its network namespace so the origin is localhost:
//   docker run -d --name docs sanzu-docs && docker run --rm --network container:docs \
//     -e BASE=http://localhost/ ... node /site/tools/render.cjs
"use strict";
const http = require("http");
const fs = require("fs");
const path = require("path");
const { chromium } = require(process.env.PW || "playwright-core");

const SITE = "/site";
const OUT = "/out";
const SHOTS = process.argv.includes("--shots");
const cfg = JSON.parse(fs.readFileSync(path.join(SITE, "tools/site.json"), "utf8"));
const allPages = cfg.sections.flatMap((s) => s.pages.map((p) => p[0])).concat(cfg.extra_pages || []);
const pages = process.env.ONLY ? process.env.ONLY.split(",") : allPages; // ONLY=index.html,... for a quick look
const TYPES = { ".html": "text/html; charset=utf-8", ".css": "text/css", ".js": "text/javascript", ".json": "application/json",
  ".svg": "image/svg+xml", ".png": "image/png", ".woff2": "font/woff2", ".xml": "application/xml", ".txt": "text/plain" };

const server = http.createServer((req, res) => {
  let p = decodeURIComponent(req.url.split("?")[0].split("#")[0]);
  if (p.endsWith("/")) p += "index.html";
  const f = path.join(SITE, path.normalize(p));
  if (!f.startsWith(SITE) || !fs.existsSync(f) || fs.statSync(f).isDirectory()) {
    res.writeHead(404, { "content-type": TYPES[".html"] });
    return res.end(fs.readFileSync(path.join(SITE, "404.html")));
  }
  res.writeHead(200, { "content-type": TYPES[path.extname(f)] || "application/octet-stream" });
  res.end(fs.readFileSync(f));
});

const SHOT_PAGES = process.env.ONLY ? pages : ["index.html", "learn/flow-telemetry.html", "releases/index.html", "architecture/index.html"];
const VIEWPORTS = { desktop: { width: 1440, height: 900 }, mobile: { width: 390, height: 844 } };

(async () => {
  // BASE=http://host:port/ renders a running server (for example the nginx image) instead of /site
  if (!process.env.BASE) await new Promise((r) => server.listen(8099, "127.0.0.1", r));
  const base = process.env.BASE || "http://127.0.0.1:8099/";
  const browser = await chromium.launch({ executablePath: process.env.CHROME || undefined });
  const problems = [];
  for (const scheme of ["light", "dark"]) {
    for (const [vname, vp] of Object.entries(VIEWPORTS)) {
      const ctx = await browser.newContext({ viewport: vp, colorScheme: scheme, deviceScaleFactor: vname === "mobile" ? 2 : 1 });
      for (const p of pages) {
        const page = await ctx.newPage();
        const where = `${p} [${scheme} ${vname}]`;
        page.on("console", (m) => {
          // the 404 page is served with status 404 by nginx; that load is the point, not a fault
          if (p === "404.html" && /status of 404/.test(m.text()) && m.location().url === base + p) return;
          if (m.type() === "error" || m.type() === "warning") problems.push(`${where}: console ${m.type()}: ${m.text()}`);
        });
        page.on("pageerror", (e) => problems.push(`${where}: page error: ${e.message}`));
        page.on("requestfailed", (r) => problems.push(`${where}: request failed: ${r.url()}`));
        page.on("request", (r) => { if (!r.url().startsWith(base) && !r.url().startsWith("data:")) problems.push(`${where}: external request ${r.url()}`); });
        const resp = await page.goto(base + p, { waitUntil: "networkidle" });
        if (p !== "404.html" && resp.status() !== 200) problems.push(`${where}: HTTP ${resp.status()}`);
        const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
        if (overflow > 1) problems.push(`${where}: page scrolls horizontally by ${overflow}px`);
        if (scheme === "light" && vname === "desktop") {
          // exercise search once per run
          if (p === "index.html") {
            await page.fill("#search-input", "dlq");
            await page.waitForSelector(".search-result", { timeout: 3000 }).catch(() => problems.push(`${where}: search returned nothing for "dlq"`));
            await page.keyboard.press("Escape");
          }
        }
        if (SHOTS && SHOT_PAGES.includes(p)) {
          await page.evaluate(() => document.fonts.ready);
          await page.addStyleTag({ content: "*{animation:none!important;transition:none!important}" });
          const name = `${p.replace(/\//g, "_").replace(".html", "")}-${scheme}-${vname}.png`;
          await page.screenshot({ path: path.join(OUT, name), fullPage: vname === "mobile" ? false : true });
        }
        await page.close();
      }
      await ctx.close();
    }
  }
  await browser.close();
  if (!process.env.BASE) server.close();
  if (problems.length) {
    problems.forEach((p) => console.log("FAIL " + p));
    console.log(`render: ${problems.length} problem(s)`);
    process.exit(1);
  }
  console.log(`render: OK (${pages.length} pages x light/dark x desktop/mobile, no console errors, no external requests, no horizontal scroll)`);
})().catch((e) => { console.error(e); process.exit(2); });
