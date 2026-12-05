// Print license expiry, and optionally install a new license (env NEW_LICENSE=1 uses license.txt).
import { chromium } from 'playwright';
import fs from 'node:fs';
const base = process.env.JIRA || 'http://localhost:8080';
const pass = process.env.ADMIN_PASS || 'admin-pgs3-test';
const b = await chromium.launch();
const ctx = await b.newContext();
const host = new URL(base).host;
await ctx.route('**/*', r => (new URL(r.request().url()).host === host ? r.continue() : r.abort()));
const p = await ctx.newPage();
p.setDefaultTimeout(120000);
await p.goto(base + '/login.jsp', { waitUntil: 'load' });
await p.getByLabel('Username').fill('admin');
await p.getByLabel('Password', { exact: false }).first().fill(pass);
await Promise.all([p.waitForURL(u => !String(u).includes('login.jsp')), p.getByRole('button', { name: 'Log in' }).click()]);
await p.goto(base + '/plugins/servlet/applications/versions-licenses', { waitUntil: 'load' });
const pw = p.locator('input[type=password]:visible').first();
if (await pw.count()) { await pw.fill(pass); await Promise.all([p.waitForLoadState('load'), p.locator('button[type=submit]:visible, input[type=submit]:visible').first().click()]); }
await p.waitForTimeout(5000);
const txt = (await p.locator('body').innerText()).replace(/\s+/g, ' ');
console.log('license page:', (txt.match(/.{0,80}(expire|Expir|Maintenance|Support).{0,120}/g) || []).slice(0, 4).join(' | '));
if (process.env.NEW_LICENSE) {
  const key = fs.readFileSync('/e2e/license.txt', 'utf8').replace(/\s+/g, '');
  await p.locator('a:has-text("Edit"), button[aria-label*="Edit"], .edit-license-link').first().click().catch(() => {});
  await p.waitForTimeout(2000);
  await p.locator('textarea:visible').first().fill(key);
  await p.locator('button:has-text("Update"):visible, button:has-text("Save"):visible, input[type=submit]:visible').first().click();
  await p.waitForTimeout(8000);
  const t2 = (await p.locator('body').innerText()).replace(/\s+/g, ' ');
  console.log('after update:', (t2.match(/.{0,80}(expire|Expir|invalid|updated).{0,120}/g) || []).slice(0, 4).join(' | '));
}
await p.screenshot({ path: '/e2e/out/license.png', fullPage: true });
await b.close();
