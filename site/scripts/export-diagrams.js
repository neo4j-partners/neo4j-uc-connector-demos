#!/usr/bin/env node

/**
 * Export every SVG diagram in modules/ROOT/images/ to a PNG next to it.
 * Renders with headless Chrome (puppeteer) at 2x for crisp output.
 *
 * Usage: cd site && npm run export-diagrams
 */

const fs = require('fs');
const path = require('path');
const puppeteer = require('puppeteer');

const IMAGES_DIR = path.join(__dirname, '..', 'modules', 'ROOT', 'images');
const SCALE = 2;

async function main() {
  const svgFiles = fs.readdirSync(IMAGES_DIR).filter((f) => f.endsWith('.svg'));
  if (svgFiles.length === 0) {
    console.log(`No .svg files found in ${IMAGES_DIR}`);
    return;
  }

  const browser = await puppeteer.launch();
  try {
    const page = await browser.newPage();
    for (const file of svgFiles) {
      const svg = fs.readFileSync(path.join(IMAGES_DIR, file), 'utf8');
      await page.setContent(
        `<!DOCTYPE html><html><body style="margin:0">${svg}</body></html>`,
      );
      const { width, height } = await page.$eval('svg', (el) => {
        const box = el.getBoundingClientRect();
        return { width: Math.ceil(box.width), height: Math.ceil(box.height) };
      });
      await page.setViewport({ width, height, deviceScaleFactor: SCALE });
      const out = path.join(IMAGES_DIR, file.replace(/\.svg$/, '.png'));
      await page.screenshot({ path: out, clip: { x: 0, y: 0, width, height } });
      console.log(`${file} -> ${path.basename(out)} (${width * SCALE}x${height * SCALE})`);
    }
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
