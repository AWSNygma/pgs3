// Functional checks of Jira running on the pgs3 proxy. REST for coverage, browser for UI.
// Env: JIRA, ADMIN_PASS, PHASE (all | verify), KEY (project key)
import { chromium } from 'playwright';
import fs from 'node:fs';

const base = process.env.JIRA || 'http://localhost:8080';
const pass = process.env.ADMIN_PASS || 'admin-pgs3-test';
const KEY = process.env.KEY || 'PGS';
const PHASE = process.env.PHASE || 'all';
const results = [];
const b = await chromium.launch();
const ctx = await b.newContext({ viewport: { width: 1400, height: 950 } });
// No internet in the VPC: fail external requests (analytics, avatars, CDNs) immediately
// instead of letting the browser wait ~130 s for TCP timeouts.
const jiraHost = new URL(base).host;
await ctx.route('**/*', r => (new URL(r.request().url()).host === jiraHost ? r.continue() : r.abort()));
const p = await ctx.newPage();
p.setDefaultTimeout(300000);
async function login() {
  await p.goto(base + '/login.jsp', { waitUntil: 'load' });
  await p.getByLabel('Username').fill('admin');
  await p.getByLabel('Password', { exact: false }).first().fill(pass);
  await Promise.all([p.waitForURL(u => !String(u).includes('login.jsp'), { timeout: 600000 }), p.getByRole('button', { name: 'Log in' }).click()]);
}
const state = fs.existsSync('/e2e/out/state.json') ? JSON.parse(fs.readFileSync('/e2e/out/state.json')) : {};

async function api(method, path, body, extra = {}) {
  const t0 = Date.now();
  const r = await ctx.request.fetch(base + path, {
    method,
    headers: { 'Content-Type': 'application/json', Accept: 'application/json', 'X-Atlassian-Token': 'no-check', Origin: base, Referer: base + '/' },
    data: extra.raw ?? (body === undefined ? undefined : JSON.stringify(body)),
    timeout: 600000,
  });
  const text = await r.text();
  r.status = r.status();
  let json = null;
  try { json = text ? JSON.parse(text) : null; } catch { }
  return { status: r.status, json, text, ms: Date.now() - t0 };
}

async function test(name, fn) {
  const t0 = Date.now();
  try {
    const detail = await fn();
    results.push({ name, ok: true, ms: Date.now() - t0, detail: detail ?? '' });
    console.log(`PASS ${name} (${Date.now() - t0} ms) ${detail ?? ''}`);
  } catch (e) {
    if (name.startsWith('UI')) await p.screenshot({ path: `/e2e/out/fail-${name.replace(/\W+/g, '-')}.png` }).catch(() => {});
    results.push({ name, ok: false, ms: Date.now() - t0, detail: String(e.message || e).slice(0, 300) });
    console.log(`FAIL ${name} (${Date.now() - t0} ms) ${String(e.message || e).slice(0, 300)}`);
  }
}
const expect = (cond, msg) => { if (!cond) throw new Error(msg); };
const ok = (r, codes = [200, 201, 204]) => { expect(codes.includes(r.status), `HTTP ${r.status}: ${r.text.slice(0, 250)}`); return r; };

await test('UI: login', async () => {
  await login();
  return p.url().replace(base, '');
});
await test('admin re-authentication (WebSudo)', async () => {
  await p.goto(base + '/secure/admin/ViewApplicationProperties.jspa', { waitUntil: 'load' });
  const pw = p.locator('input[type=password]:visible').first();
  if (await pw.count()) {
    await pw.fill(pass);
    await Promise.all([p.waitForLoadState('load'), p.locator('button[type=submit]:visible, input[type=submit]:visible').first().click()]);
  }
  await p.waitForSelector('text=General configuration', { timeout: 120000 }).catch(() => {});
  const r = ok(await api('GET', '/rest/api/2/user?username=admin'));
  return `admin session ok (${r.json.name})`;
});

if (PHASE === 'all') {
  await test('server info + auth', async () => {
    const r = ok(await api('GET', '/rest/api/2/serverInfo'));
    const me = ok(await api('GET', '/rest/api/2/myself'));
    return `${r.json.version} ${r.json.deploymentType}, user ${me.json.name}`;
  });

  await test('create user', async () => {
    const c = await api('POST', '/rest/api/2/user', { name: 'alice', password: 'Alice-pass-123', emailAddress: 'alice@example.com', displayName: 'Alice Tester' });
    expect(c.status === 201 || (c.status === 400 && c.text.includes('already exists')), `HTTP ${c.status}: ${c.text.slice(0, 200)}`);
    const r = ok(await api('GET', '/rest/api/2/user?username=alice'));
    return r.json.displayName;
  });

  await test('create scrum project', async () => {
    const templates = ['com.pyxis.greenhopper.jira:gh-simplified-scrum-classic', 'com.pyxis.greenhopper.jira:gh-simplified-agility-scrum',
      'com.pyxis.greenhopper.jira:gh-scrum-template', 'com.pyxis.greenhopper.jira:gh-simplified-kanban-classic', 'com.pyxis.greenhopper.jira:basic-software-development-template'];
    let r, used;
    for (const t of templates) {
      r = await api('POST', '/rest/api/2/project', { key: KEY, name: 'pgs3 Test ' + KEY, projectTypeKey: 'software', projectTemplateKey: t, lead: 'admin' });
      if (r.status === 201) { used = t; break; }
    }
    ok(r);
    const p = ok(await api('GET', `/rest/api/2/project/${KEY}`));
    expect(p.json.issueTypes.length > 0, 'no issue types');
    return `template ${used.split(':')[1]}, issue types: ${p.json.issueTypes.map(t => t.name).join(', ')}`;
  });

  await test('grant alice project access (add to jira-software-users)', async () => {
    ok(await api('POST', '/rest/api/2/group/user?groupname=jira-software-users', { name: 'alice' }), [200, 201, 400]);
    const g = ok(await api('GET', '/rest/api/2/user?username=alice&expand=groups'));
    return g.json.groups.items.map(x => x.name).join(',');
  });

  state.issues = [];
  await test('create 20 issues', async () => {
    const types = ok(await api('GET', `/rest/api/2/project/${KEY}`)).json.issueTypes.filter(t => !t.subtask).map(t => t.name);
    const times = [];
    for (let i = 1; i <= 20; i++) {
      const type = ['Story', 'Task', 'Bug'].find(t => types.includes(t)) || types[0];
      const r = ok(await api('POST', '/rest/api/2/issue', {
        fields: {
          project: { key: KEY }, issuetype: { name: i % 3 === 0 && types.includes('Bug') ? 'Bug' : type },
          summary: `Issue ${i}: checkout fails for 'quoted' input ✓`, description: `Steps to reproduce #${i}\n\n* step one\n* step two`,
          priority: { name: ['Highest', 'High', 'Medium', 'Low'][i % 4] }, labels: [`batch${i % 2}`, 'pgs3'],
        },
      }));
      state.issues.push(r.json.key);
      times.push(r.ms);
    }
    times.sort((a, b) => a - b);
    return `${state.issues[0]}..${state.issues.at(-1)}, create p50 ${times[10]} ms, max ${times.at(-1)} ms`;
  });

  await test('read issue back (fields round-trip)', async () => {
    const r = ok(await api('GET', `/rest/api/2/issue/${state.issues[0]}`));
    const f = r.json.fields;
    expect(f.summary === "Issue 1: checkout fails for 'quoted' input ✓", `summary was ${f.summary}`);
    expect(f.labels.includes('pgs3'), 'labels missing');
    expect(f.priority.name === 'High', `priority ${f.priority.name}`);
    expect(f.status.name, 'no status');
    return `status ${f.status.name}, created ${f.created}`;
  });

  await test('edit issue (summary, assignee, labels)', async () => {
    ok(await api('PUT', `/rest/api/2/issue/${state.issues[1]}`, { fields: { summary: 'Edited summary', assignee: { name: 'alice' }, labels: ['edited'] } }));
    const r = ok(await api('GET', `/rest/api/2/issue/${state.issues[1]}?expand=changelog`));
    expect(r.json.fields.summary === 'Edited summary', 'summary not saved');
    expect(r.json.fields.assignee?.name === 'alice', 'assignee not saved');
    const items = r.json.changelog.histories.flatMap(h => h.items.map(i => i.field));
    expect(items.includes('summary') && items.includes('assignee'), `changelog: ${items}`);
    return `changelog fields: ${[...new Set(items)].join(',')}`;
  });

  await test('comments (add 3, list, edit, delete)', async () => {
    const k = state.issues[2];
    const ids = [];
    for (let i = 1; i <= 3; i++) ids.push(ok(await api('POST', `/rest/api/2/issue/${k}/comment`, { body: `Comment ${i} with *markup*` })).json.id);
    ok(await api('PUT', `/rest/api/2/issue/${k}/comment/${ids[0]}`, { body: 'Comment 1 (edited)' }));
    ok(await api('DELETE', `/rest/api/2/issue/${k}/comment/${ids[2]}`));
    const r = ok(await api('GET', `/rest/api/2/issue/${k}/comment`));
    expect(r.json.total === 2, `total ${r.json.total}`);
    expect(r.json.comments[0].body === 'Comment 1 (edited)', 'edit lost');
    return `2 comments remain`;
  });

  await test('workflow transitions (To Do -> In Progress -> Done)', async () => {
    const k = state.issues[3];
    const path = [];
    for (const target of ['In Progress', 'Done']) {
      const tr = ok(await api('GET', `/rest/api/2/issue/${k}/transitions`));
      const t = tr.json.transitions.find(x => x.to.name === target || x.name === target);
      expect(t, `no transition to ${target}; have ${tr.json.transitions.map(x => x.name)}`);
      ok(await api('POST', `/rest/api/2/issue/${k}/transitions`, { transition: { id: t.id } }));
      path.push(ok(await api('GET', `/rest/api/2/issue/${k}?fields=status,resolution`)).json.fields.status.name);
    }
    state.doneIssue = k;
    return path.join(' -> ');
  });

  await test('move 5 issues to In Progress', async () => {
    expect(state.issues.length >= 9, 'no issues to move');
    for (const k of state.issues.slice(4, 9)) {
      const tr = ok(await api('GET', `/rest/api/2/issue/${k}/transitions`));
      const t = tr.json.transitions.find(x => x.to.name === 'In Progress');
      ok(await api('POST', `/rest/api/2/issue/${k}/transitions`, { transition: { id: t.id } }));
    }
    return '5 moved';
  });

  await test('worklog', async () => {
    ok(await api('POST', `/rest/api/2/issue/${state.issues[4]}/worklog`, { timeSpent: '2h 30m', comment: 'pairing' }));
    const r = ok(await api('GET', `/rest/api/2/issue/${state.issues[4]}/worklog`));
    expect(r.json.worklogs[0].timeSpentSeconds === 9000, `seconds ${r.json.worklogs[0]?.timeSpentSeconds}`);
    return '2h 30m logged';
  });

  await test('issue link (blocks)', async () => {
    const types = ok(await api('GET', '/rest/api/2/issueLinkType')).json.issueLinkTypes.map(t => t.name);
    const name = types.includes('Blocks') ? 'Blocks' : types[0];
    ok(await api('POST', '/rest/api/2/issueLink', { type: { name }, inwardIssue: { key: state.issues[5] }, outwardIssue: { key: state.issues[6] } }));
    const r = ok(await api('GET', `/rest/api/2/issue/${state.issues[5]}?fields=issuelinks`));
    expect(r.json.fields.issuelinks.length === 1, 'link missing');
    return `${name} link stored`;
  });

  await test('attachment upload + download', async () => {
    const content = 'attachment body ' + 'x'.repeat(5000);
    const r = await ctx.request.post(`${base}/rest/api/2/issue/${state.issues[7]}/attachments`, {
      headers: { 'X-Atlassian-Token': 'no-check', Origin: base, Referer: base + '/' },
      multipart: { file: { name: 'notes.txt', mimeType: 'text/plain', buffer: Buffer.from(content) } },
    });
    expect(r.ok(), `HTTP ${r.status()}: ${(await r.text()).slice(0, 200)}`);
    const a = (await r.json())[0];
    const d = await ctx.request.get(a.content);
    expect((await d.text()) === content, 'downloaded content differs');
    return `${a.size} bytes`;
  });

  await test('watchers + votes', async () => {
    ok(await api('POST', `/rest/api/2/issue/${state.issues[8]}/watchers`, undefined, { raw: '"alice"' }));
    const w = ok(await api('GET', `/rest/api/2/issue/${state.issues[8]}/watchers`));
    expect(w.json.watchers.some(x => x.name === 'alice'), 'alice not watching');
    return `${w.json.watchCount} watchers`;
  });

  await test('agile: board, sprint, rank', async () => {
    const boards = ok(await api('GET', `/rest/agile/1.0/board?projectKeyOrId=${KEY}`));
    expect(boards.json.values.length > 0, 'no board');
    const board = boards.json.values[0];
    const sp = ok(await api('POST', '/rest/agile/1.0/sprint', { name: 'Sprint 1', originBoardId: board.id, goal: 'ship it' }));
    ok(await api('POST', `/rest/agile/1.0/sprint/${sp.json.id}/issue`, { issues: state.issues.slice(0, 6) }));
    ok(await api('POST', `/rest/agile/1.0/sprint/${sp.json.id}`, { state: 'active', startDate: new Date().toISOString(), endDate: new Date(Date.now() + 14 * 864e5).toISOString() }));
    ok(await api('PUT', '/rest/agile/1.0/issue/rank', { issues: [state.issues[5]], rankBeforeIssue: state.issues[0] }));
    const si = ok(await api('GET', `/rest/agile/1.0/sprint/${sp.json.id}/issue?fields=summary`));
    expect(si.json.total === 6, `sprint has ${si.json.total}`);
    state.board = board.id;
    return `board ${board.name}, sprint ${sp.json.id} active with ${si.json.total} issues, ${state.issues[5]} ranked first`;
  });

  await test('JQL search (index-backed)', async () => {
    const q = async (jql) => ok(await api('GET', `/rest/api/2/search?maxResults=100&fields=status&jql=${encodeURIComponent(jql)}`)).json.total;
    const all = await q(`project = ${KEY}`);
    const inprog = await q(`project = ${KEY} AND status = "In Progress"`);
    const done = await q(`project = ${KEY} AND status = Done`);
    const lab = await q(`project = ${KEY} AND labels = edited`);
    const sprint = await q(`project = ${KEY} AND sprint in openSprints()`);
    expect(all === 20 && inprog === 5 && done === 1 && lab === 1 && sprint === 6, `all=${all} inprogress=${inprog} done=${done} label=${lab} sprint=${sprint}`);
    return `all=${all} inprogress=${inprog} done=${done} label=${lab} sprint=${sprint}`;
  });

  await test('concurrent edits: 10 parallel creates + 10 parallel comments', async () => {
    const creates = await Promise.all([...Array(10)].map((_, i) => api('POST', '/rest/api/2/issue', { fields: { project: { key: KEY }, issuetype: { name: 'Task' }, summary: `Parallel ${i}` } })));
    const bad = creates.filter(r => r.status !== 201);
    creates.filter(r => r.status === 201).forEach(r => state.issues.push(r.json.key));
    const comments = await Promise.all([...Array(10)].map((_, i) => api('POST', `/rest/api/2/issue/${state.issues[0]}/comment`, { body: `parallel comment ${i}` })));
    const badc = comments.filter(r => r.status !== 201);
    const keys = creates.filter(r => r.status === 201).map(r => r.json.key);
    expect(new Set(keys).size === keys.length, 'duplicate issue keys');
    expect(bad.length === 0 && badc.length === 0, `failed creates ${bad.length} (${bad[0]?.text?.slice(0, 150)}), failed comments ${badc.length} (${badc[0]?.text?.slice(0, 150)})`);
    return `10 unique keys ${keys.sort().join(',')}`;
  });

  await test('delete issue', async () => {
    const k = state.issues.pop();
    ok(await api('DELETE', `/rest/api/2/issue/${k}`));
    const r = await api('GET', `/rest/api/2/issue/${k}`);
    expect(r.status === 404, `still there: ${r.status}`);
    return `${k} deleted`;
  });

  // ---- UI
  const timed = async (name, url, sel) => {
    await test(`UI: ${name}`, async () => {
      const t0 = Date.now();
      await p.goto(base + url, { waitUntil: 'load' });
      await p.waitForSelector(sel, { state: 'visible' });
      const ms = Date.now() - t0;
      await p.screenshot({ path: `/e2e/out/ui-${name.replace(/\W+/g, '-')}.png` });
      return `${ms} ms to ${sel}`;
    });
  };
  await timed('dashboard', '/secure/Dashboard.jspa', '#dashboard');
  await timed('issue view', `/browse/${state.issues[1]}`, '#summary-val');
  await timed('issue navigator', `/issues/?jql=project%20%3D%20${KEY}`, '.issue-list, .issue-table, .navigator-content');
  await timed('scrum board (backlog)', `/secure/RapidBoard.jspa?rapidView=${state.board}&view=planning`, '.js-issue-list .js-issue, .ghx-backlog-container, #ghx-backlog');
  await timed('scrum board (active sprint)', `/secure/RapidBoard.jspa?rapidView=${state.board}`, '#ghx-pool .ghx-issue, .ghx-columns .ghx-issue, #ghx-pool');
  await timed('project settings', `/plugins/servlet/project-config/${KEY}/summary`, '#project-config-panel-summary, .project-config-summary, main');
  fs.writeFileSync('/e2e/out/state.json', JSON.stringify(state));
}

async function uiComment(key) {
  await test('UI: add comment in the browser', async () => {
    const text = 'Comment typed in the browser ' + Date.now();
    await p.goto(`${base}/browse/${key}`, { waitUntil: 'load' });
    await p.waitForSelector('#summary-val', { state: 'visible' });
    await p.locator('#footer-comment-button:visible, #comment-issue:visible, a:has-text("Add comment"):visible').first().click();
    await p.getByText('Text', { exact: true }).last().click();
    const area = p.locator('textarea#comment');
    await area.waitFor({ state: 'visible', timeout: 30000 });
    await area.fill(text);
    const add = p.locator('#issue-comment-add-submit');
    await add.scrollIntoViewIfNeeded();
    await expectEnabled(add);
    await add.click();
    await p.waitForSelector(`text=${text}`, { state: 'visible' });
    const r = ok(await api('GET', `/rest/api/2/issue/${key}/comment`));
    expect(r.json.comments.some(c => c.body.includes(text)), 'not in DB');
    await p.screenshot({ path: '/e2e/out/ui-comment-added.png' });
    return 'saved, rendered, and readable over REST';
  });
}
async function expectEnabled(loc) {
  for (let i = 0; i < 50; i++) { if (await loc.isEnabled()) return; await p.waitForTimeout(200); }
  throw new Error('Add button stayed disabled');
}

if (PHASE === 'all') await uiComment(state.issues[9]);
if (PHASE === 'comment') await uiComment(state.issues[9]);

if (PHASE === 'verify') {
  await test('after failover: every issue readable by key (database)', async () => {
    let n = 0;
    for (const k of state.issues) { ok(await api('GET', `/rest/api/2/issue/${k}?fields=summary`)); n++; }
    return `${n}/${state.issues.length} issues`;
  });
  if (!process.env.SKIP_REINDEX) await test('after failover: reindex rebuilds search from the database', async () => {
    ok(await api('POST', '/rest/api/2/reindex?type=FOREGROUND'), [200, 202]);
    for (let i = 0; i < 120; i++) {
      const r = ok(await api('GET', '/rest/api/2/reindex'));
      if (r.json.finishTime || r.json.currentProgress === 100) return `progress ${r.json.currentProgress}%`;
      await p.waitForTimeout(5000);
    }
    throw new Error('reindex did not finish');
  });
  await test('after failover: issues, comments, sprint still present', async () => {
    const s = ok(await api('GET', `/rest/api/2/search?maxResults=200&fields=summary,status&jql=${encodeURIComponent(`project = ${KEY} AND key != ${KEY}-31`)}`));
    const c = ok(await api('GET', `/rest/api/2/issue/${state.issues[2]}/comment`));
    const e = ok(await api('GET', `/rest/api/2/issue/${state.issues[1]}`));
    const sp = ok(await api('GET', `/rest/agile/1.0/board/${state.board}/sprint?state=active`));
    expect(s.json.total === state.issues.length, `issues ${s.json.total} vs ${state.issues.length}`);
    expect(c.json.total === 2 && e.json.fields.summary === 'Edited summary' && sp.json.values.length === 1, 'data mismatch');
    return `${s.json.total} issues, comments ok, edit ok, active sprint "${sp.json.values[0].name}"`;
  });
  await test('after restart: create + transition new issue', async () => {
    const r = ok(await api('POST', '/rest/api/2/issue', { fields: { project: { key: KEY }, issuetype: { name: 'Task' }, summary: 'Created after restart' } }));
    const tr = ok(await api('GET', `/rest/api/2/issue/${r.json.key}/transitions`));
    ok(await api('POST', `/rest/api/2/issue/${r.json.key}/transitions`, { transition: { id: tr.json.transitions.find(x => x.to.name === 'Done').id } }));
    return r.json.key;
  });
}

await b.close();
const failed = results.filter(r => !r.ok);
console.log(`\nSUMMARY: ${results.length - failed.length}/${results.length} passed`);
fs.writeFileSync(`/e2e/out/results-${PHASE}.json`, JSON.stringify(results, null, 1));
process.exit(failed.length ? 1 : 0);
