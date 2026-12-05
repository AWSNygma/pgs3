// Dump the current Jira page: URL, title, visible form fields, buttons, and a screenshot.
import { chromium } from 'playwright';
const base = process.env.JIRA || 'http://host.docker.internal:18081';
const path = process.argv[2] || '/';
const b = await chromium.launch();
const p = await b.newPage({ viewport: { width: 1280, height: 900 } });
await p.goto(base + path, { waitUntil: 'load', timeout: 600000 });
console.log('url', p.url(), 'title', await p.title());
const fields = await p.$$eval('input, select, textarea, button', els => els
  .filter(e => e.offsetParent !== null || e.type === 'hidden')
  .map(e => `${e.tagName.toLowerCase()} type=${e.type || ''} name=${e.name || ''} id=${e.id || ''} value=${(e.value || '').slice(0, 30)} text=${(e.innerText || '').slice(0, 30)}`));
console.log(fields.join('\n'));
await p.waitForTimeout(3000);
await p.screenshot({ path: '/e2e/out/probe.png' });
await b.close();
