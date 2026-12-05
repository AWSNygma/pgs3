// Drive Jira's setup wizard. Env: JIRA (base url), LICENSE, ADMIN_PASS.
import { chromium } from 'playwright';
import fs from 'node:fs';
const base = process.env.JIRA || 'http://host.docker.internal:18081';
const license = (process.env.LICENSE || fs.readFileSync('/e2e/license.txt', 'utf8')).replace(/\s+/g, '');
const adminPass = process.env.ADMIN_PASS || 'admin-pgs3-test';
const b = await chromium.launch();
const p = await b.newPage({ viewport: { width: 1280, height: 900 } });
p.setDefaultTimeout(600000);
let step = 0;
const shot = async (n) => p.screenshot({ path: `/e2e/out/setup-${String(++step).padStart(2, '0')}-${n}.png` });
const t0 = Date.now();
p.setDefaultNavigationTimeout(1800000);
const submit = () => p.locator('#jira-setupwizard-submit:visible, button[type=submit]:visible, input[type=submit]:visible').first().click();
const log = (...a) => console.log(`[${((Date.now() - t0) / 1000).toFixed(1)}s]`, ...a);

// Start at / so Jira routes through SetupDatabase, which imports the default data.
await p.goto(base + (process.env.START || '/'), { waitUntil: 'load', timeout: 1800000 });
for (let i = 0; i < 12; i++) {
  const url = p.url();
  log('page', url.replace(base, ''));
  await shot(url.split('/').pop().split('!')[0].split('?')[0] || 'root');
  if (url.includes('SetupApplicationProperties')) {
    await p.fill('input[name=title]', 'pgs3 Jira');
    await p.check('#jira-setupwizard-mode-private');
    await p.fill('input[name=baseURL]', base);
    await Promise.all([p.waitForURL(u => !String(u).includes('SetupApplicationProperties')), submit()]);
  } else if (url.includes('SetupLicense')) {
    await p.waitForSelector('textarea[name=setupLicenseKey], #licenseKey, textarea', { state: 'visible' });
    await p.locator('textarea:visible').first().fill(license);
    const before = p.url();
    await submit();
    // License install triggers a long server-side step (plugins restart).
    for (let k = 0; k < 600 && p.url() === before; k++) {
      await p.waitForTimeout(1000);
      const err = await p.locator('.error:visible, .aui-message-error:visible').first().innerText({ timeout: 100 }).catch(() => null);
      if (err) { log('license error:', err.trim()); await shot('license-error'); await b.close(); process.exit(2); }
    }
    await p.waitForLoadState('networkidle');
  } else if (url.includes('SetupAdminAccount')) {
    await p.fill('input[name=fullname]', 'pgs3 Admin');
    await p.fill('input[name=email]', 'admin@example.com');
    await p.fill('input[name=username]', 'admin');
    await p.fill('input[name=password]', adminPass);
    await p.fill('input[name=confirm]', adminPass);
    await submit();
    for (let k = 0; k < 600; k++) {
      await p.waitForTimeout(1000);
      if (!p.url().includes('SetupAdminAccount')) break;
      const err = await p.locator('.error:visible, .aui-message-error:visible').first().innerText({ timeout: 100 }).catch(() => null);
      if (err) { log('admin error:', err.trim()); await shot('admin-error'); await b.close(); process.exit(3); }
    }
  } else if (url.includes('SetupMailNotifications')) {
    await p.check('input[name=noemail][value=true]').catch(() => {});
    await Promise.all([p.waitForURL(u => !String(u).includes('SetupMailNotifications')), submit()]);
  } else if (url.includes('Setup')) {
    log('unexpected setup page; fields:', await p.$$eval('input,textarea,select,button', es => es.map(e => e.name || e.id).join(',')));
    await submit().catch(() => {});
    await p.waitForLoadState('networkidle');
  } else {
    log('setup finished at', url);
    break;
  }
}
await shot('final');
await b.close();
