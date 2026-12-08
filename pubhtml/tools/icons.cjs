// Renders the raster icons and the Open Graph card from their SVG/HTML sources:
//   assets/favicon-32.png, assets/apple-touch-icon.png  <- favicon.svg (copy of docs/assets/sanzu-mark.svg)
//   assets/og-card.png                                   <- tools/og-card.html
// Run in the Playwright image the same way as tools/render.cjs (writes into /site, so mount it rw).
"use strict";
const path = require("path");
const { chromium } = require(process.env.PW || "playwright-core");
(async () => {
  const browser = await chromium.launch({ executablePath: process.env.CHROME || undefined });
  const page = await browser.newPage();
  for (const [size, out] of [[32, "assets/favicon-32.png"], [180, "assets/apple-touch-icon.png"]]) {
    await page.setViewportSize({ width: size, height: size });
    await page.goto("file:///site/favicon.svg");
    await page.evaluate((s) => { const svg = document.documentElement; svg.setAttribute("width", s); svg.setAttribute("height", s); }, size);
    await page.screenshot({ path: path.join("/site", out), omitBackground: true });
  }
  await page.setViewportSize({ width: 1200, height: 630 });
  await page.goto("file:///site/tools/og-card.html");
  await page.evaluate(() => document.fonts.ready);
  await page.screenshot({ path: "/site/assets/og-card.png" });
  await browser.close();
  console.log("icons: wrote assets/favicon-32.png, assets/apple-touch-icon.png, assets/og-card.png");
})().catch((e) => { console.error(e); process.exit(1); });
