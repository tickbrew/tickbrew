import fs from 'node:fs';
import path from 'node:path';
import { expect, test } from '@playwright/test';
import { CT, SIM1, SIM2, mock, nsUrl, open, placeBuy, reset, rightClick, rows, shot, submits, tb } from './helpers.ts';

test('right-click, Buy limit, states progress Sending to Filled (one gesture, one request)', async ({ page, request }) => {
  await reset(request, 'manual', { postDelayMs: 1200 });
  await open(page);

  await rightClick(page);
  const menu = page.locator('#menu');
  const buy = await menu.locator('button[data-side="buy"]').innerText();
  const sell = await menu.locator('button[data-side="sell"]').innerText();
  expect(buy).toMatch(/^Buy limit 1 @ \d+\.(00|25|50|75)$/);
  expect(sell).toMatch(/^Sell limit 1 @ \d+\.(00|25|50|75)$/);
  const price = buy.split('@ ')[1]!;
  expect(sell).toBe(`Sell limit 1 @ ${price}`);
  await shot(page, '0-menu');

  await menu.locator('button[data-side="buy"]').click();
  await expect(menu).toBeHidden();

  // Sending: client-local, dashed and faint
  await expect(rows(page)).toHaveCount(1);
  await expect(rows(page).first()).toHaveAttribute('data-state', 'sending');
  expect((await tb(page)).lines[0]).toMatchObject({ kind: 'dashed-faint', price });
  await shot(page, '1-sending');

  // POST answered: forwarded, dashed
  await expect(rows(page).first()).toHaveAttribute('data-state', 'forwarded');
  expect((await tb(page)).lines[0]!.kind).toBe('dashed');
  await shot(page, '2-forwarded');

  await mock(request, 'advance', { state: 'submitted' });
  await expect(rows(page).first()).toHaveAttribute('data-state', 'submitted');
  expect((await tb(page)).lines[0]!.kind).toBe('dashed');
  await shot(page, '3-submitted');

  await mock(request, 'advance', { state: 'accepted' });
  await expect(rows(page).first()).toHaveAttribute('data-state', 'accepted');
  expect((await tb(page)).lines[0]!.kind).toBe('solid');
  await shot(page, '4-accepted');

  await mock(request, 'advance', { state: 'filled' });
  await expect(rows(page).first()).toHaveAttribute('data-state', 'filled');
  const t = await tb(page);
  expect(t.lines).toHaveLength(0); // line removed
  expect(t.markers).toHaveLength(1);
  expect(t.markers[0]!.price).toBe(price);
  await expect(rows(page).first()).toContainText(`fill 1 @ ${price}`);
  await shot(page, '5-filled');

  // exactly one request, with bearer auth and a uuid command_id; websockets use subprotocols and no query token
  const log = await submits(request);
  expect(log.submits).toHaveLength(1);
  expect(log.submits[0]).toMatchObject({ op: 'submit', instrument: 'cfd/SYN', side: 'buy', order_type: 'limit', quantity: '1', price, account: SIM1, authorization: 'Bearer dev-alice' });
  expect(log.submits[0]).not.toHaveProperty('symbol');
  expect(log.submits[0]!['command_id']).toMatch(/^[0-9a-f-]{36}$/);
  expect(log.upgrade.protocols).toEqual(expect.arrayContaining(['tickbrew.v1', 'bearer.dev-alice']));
  expect(log.upgrade.url).not.toContain('token');
});

test('denied order is terminal red and shows the engine reason', async ({ page, request }) => {
  await reset(request, 'denied', { stepDelayMs: 150 });
  await open(page);
  await placeBuy(page);
  await expect(rows(page).first()).toHaveAttribute('data-state', 'denied');
  await expect(page.getByTestId('order-reason')).toContainText('CUM_NOTIONAL_EXCEEDS_MAX_NOTIONAL');
  expect((await tb(page)).lines[0]!.kind).toBe('red');
  await shot(page, '6-denied');
});

test('unknown after engine_link_lost, then a late event resolves it with a late mark; nothing is resent', async ({ page, request }) => {
  await reset(request, 'unknown', { stepDelayMs: 150 });
  await open(page);
  await placeBuy(page);
  await expect(rows(page).first()).toHaveAttribute('data-state', 'unknown');
  await expect(page.getByTestId('order-reason')).toContainText('Outcome unknown — not resent');
  await expect(page.getByTestId('order-reason')).toContainText('engine_link_lost');
  expect((await tb(page)).lines[0]!.kind).toBe('amber');
  await shot(page, '7-unknown');

  await mock(request, 'advance', { state: 'accepted', late: true });
  await expect(rows(page).first()).toHaveAttribute('data-state', 'accepted');
  await expect(page.getByTestId('late')).toBeVisible();
  expect((await tb(page)).lines[0]!.label).toContain('(late)');
  await shot(page, '8-late');

  await page.waitForTimeout(1500);
  expect((await submits(request)).submits).toHaveLength(1);
});

test('a POST that fails without a response becomes Unknown (client-side) and is never resent', async ({ page, request }) => {
  await reset(request, 'post_failure');
  // count the POSTs the application itself issues
  await page.addInitScript(() => {
    const w = window as unknown as { __posts: number };
    w.__posts = 0;
    const orig = window.fetch.bind(window);
    window.fetch = (input, init) => { if (init?.method === 'POST') w.__posts++; return orig(input, init); };
  });
  await open(page);
  await placeBuy(page);
  await expect(rows(page).first()).toHaveAttribute('data-state', 'unknown');
  await expect(page.getByTestId('order-reason')).toContainText('Outcome unknown — not resent');
  await expect(page.getByTestId('order-reason')).toContainText('no response from server');
  await page.waitForTimeout(2000);
  // the application issued exactly one fetch. (Chromium itself may replay a request on a reused connection that
  // dies before any response byte; it carries the same command_id, so the Gateway deduplicates it.)
  expect(await page.evaluate(() => (window as unknown as { __posts: number }).__posts)).toBe(1);
  expect(new Set((await submits(request)).submits.map((x) => x['command_id'])).size).toBe(1);
  await shot(page, '9-post-failed-unknown');
});

test('revoking the grant shows that access was revoked', async ({ page, request }) => {
  await reset(request, 'manual');
  // alice grants bob read on SIM-001 through the contract
  const g = await request.post(nsUrl(SIM1), { headers: { Authorization: 'Bearer dev-alice' }, data: { op: 'grant', user: 'bob', rights: ['read'] } });
  expect(g.ok()).toBeTruthy();
  await open(page, 'dev-bob');
  await page.selectOption('#account', SIM1);
  await expect(page.locator('#banner')).toBeHidden();
  await request.post(nsUrl(SIM1), { headers: { Authorization: 'Bearer dev-alice' }, data: { op: 'revoke', user: 'bob' } });
  await expect(page.locator('#banner')).toContainText('revoked');
  await shot(page, 'a-revoked');
});

test('switching account while a submit is in flight does not leak the order into the new account', async ({ page, request }) => {
  await reset(request, 'manual', { postDelayMs: 1500 });
  // bob lets alice read SIM-002, so alice can switch to it
  const g = await request.post(nsUrl(SIM2), { headers: { Authorization: 'Bearer dev-bob' }, data: { op: 'grant', user: 'alice', rights: ['read'] } });
  expect(g.ok()).toBeTruthy();
  await open(page);
  await placeBuy(page);
  await expect(rows(page).first()).toHaveAttribute('data-state', 'sending');
  await page.selectOption('#account', SIM2);
  await expect(rows(page)).toHaveCount(0);
  await page.waitForTimeout(2500); // the SIM-001 response and its later updates arrive now
  await expect(rows(page)).toHaveCount(0);
  expect((await tb(page)).lines).toHaveLength(0);
  await page.selectOption('#account', SIM1); // the order exists on SIM-001, delivered by its watch
  await expect(rows(page)).toHaveCount(1);
  await expect(rows(page).first()).toHaveAttribute('data-state', 'forwarded');
});

test('a slow connect for the previous user cannot overwrite the newly selected user', async ({ page, request }) => {
  await reset(request, 'manual');
  await page.route(/\/v1\/ns\/search\?.*kind=account/, async (route) => {
    if (route.request().headers()['authorization'] === 'Bearer dev-alice') await new Promise((r) => setTimeout(r, 1500));
    await route.continue();
  });
  await page.goto('/');
  await page.selectOption('#user', 'dev-bob'); // while alice's account list is still in flight
  await expect(page.locator('#account')).toHaveValue(SIM2);
  await page.waitForTimeout(2000); // alice's stale answer arrives
  await expect(page.locator('#account')).toHaveValue(SIM2);
  await expect(page.locator('#account option')).toHaveCount(1);
  await expect(page.getByTestId('conn')).toHaveText('connected');
  await expect(page.locator('#banner')).toBeHidden();
});

test('partial fill: partial label and one marker per fill, then filled', async ({ page, request }) => {
  await reset(request, 'manual');
  await open(page);
  await placeBuy(page);
  const row = rows(page).first();
  await expect(row).toHaveAttribute('data-state', 'forwarded');
  await mock(request, 'advance', { state: 'accepted', quantity: '10' });
  await expect(row).toHaveAttribute('data-state', 'accepted');
  await mock(request, 'advance', { state: 'partially_filled', fills: [{ price: '99.75', quantity: '5', ts_event: Date.now() * 1e6 }], filled_quantity: '5' });
  await expect(row).toHaveAttribute('data-state', 'partially_filled');
  await expect(row.getByTestId('order-state')).toHaveText('Partially filled 5/10');
  let t = await tb(page);
  expect(t.lines).toHaveLength(1); // still working
  expect(t.lines[0]!.label).toContain('Partially filled 5/10');
  expect(t.markers).toHaveLength(1);
  await expect(row.getByTestId('fill-entry')).toHaveCount(1);
  await shot(page, '6-partially-filled');

  await mock(request, 'advance', {
    state: 'filled', filled_quantity: '10',
    fills: [{ price: '99.75', quantity: '5', ts_event: Date.now() * 1e6 }, { price: '99.75', quantity: '5', ts_event: Date.now() * 1e6 + 1 }],
  });
  await expect(row).toHaveAttribute('data-state', 'filled');
  t = await tb(page);
  expect(t.lines).toHaveLength(0);
  expect(t.markers).toHaveLength(2);
  expect(new Set(t.markers.map((m) => m.id)).size).toBe(2);
  await expect(row.getByTestId('fill-entry')).toHaveCount(2);
});

test('a market order adds no chart line in any state', async ({ page, request }) => {
  await reset(request, 'manual');
  await open(page);
  await placeBuy(page);
  const row = rows(page).first();
  await expect(row).toHaveAttribute('data-state', 'forwarded');
  expect((await tb(page)).lines).toHaveLength(1);
  await mock(request, 'advance', { state: 'accepted', order_type: 'market', price: null, trigger_price: null });
  await expect(row).toHaveAttribute('data-state', 'accepted');
  expect((await tb(page)).lines).toHaveLength(0);
  await mock(request, 'advance', { state: 'denied', reason: 'mock risk limit' });
  await expect(row).toHaveAttribute('data-state', 'denied');
  expect((await tb(page)).lines).toHaveLength(0);
  await mock(request, 'advance', { state: 'unknown', unknown_reason: 'engine_link_lost' });
  await expect(row).toHaveAttribute('data-state', 'unknown');
  expect((await tb(page)).lines).toHaveLength(0);
});

test('v1 states and order types render without breaking', async ({ page, request }) => {
  await reset(request, 'manual');
  await open(page);
  await placeBuy(page);
  const row = rows(page).first();
  await expect(row).toHaveAttribute('data-state', 'forwarded');
  await mock(request, 'advance', { state: 'accepted', order_type: 'stop_limit', price: '100.50', trigger_price: '100.75' });
  await expect(row).toHaveAttribute('data-state', 'accepted');
  await expect(row.locator('td').first()).toHaveText(/stop-limit 1 trigger 100\.75 limit 100\.50/);
  expect((await tb(page)).lines[0]!.label).toContain('stop-limit trigger 100.75 limit 100.50');
  await mock(request, 'advance', { state: 'pending_update' });
  await expect(row.getByTestId('order-state')).toHaveText('Pending update');
  await mock(request, 'advance', { state: 'halted_by_venue' }); // a future state: neutral, no crash
  await expect(row.getByTestId('order-state')).toHaveText('Halted by venue');
  await mock(request, 'advance', { state: 'canceled' });
  await expect(row).toHaveAttribute('data-state', 'canceled');
  expect((await tb(page)).lines).toHaveLength(0);
});

test('measure: bundle size and Chromium memory during the run', async ({ page, request, browser }) => {
  await reset(request, 'fill', { stepDelayMs: 200 });
  await open(page);
  await placeBuy(page);
  await expect(rows(page).first()).toHaveAttribute('data-state', 'filled');
  await page.waitForTimeout(3000);
  const cdp = await page.context().newCDPSession(page);
  await cdp.send('Performance.enable');
  const metrics = Object.fromEntries((await cdp.send('Performance.getMetrics')).metrics.map((m) => [m.name, m.value]));
  const perfMem = await page.evaluate(() => (performance as unknown as { memory?: { usedJSHeapSize: number; totalJSHeapSize: number } }).memory ?? null);
  // process PSS of this run's Chromium processes (renderer/gpu/browser), from /proc
  const pss: Record<string, number> = {};
  for (const pid of fs.readdirSync('/proc').filter((d) => /^\d+$/.test(d))) {
    try {
      const cmd = fs.readFileSync(`/proc/${pid}/cmdline`, 'utf8');
      if (!cmd.includes('chromium') && !cmd.includes('headless_shell')) continue;
      const kind = /--type=([a-z-]+)/.exec(cmd)?.[1] ?? 'browser';
      const m = /^Pss:\s+(\d+) kB/m.exec(fs.readFileSync(`/proc/${pid}/smaps_rollup`, 'utf8'));
      if (m) pss[`${kind}:${pid}`] = Number(m[1]);
    } catch { /* process gone */ }
  }
  const dist = path.resolve('dist/assets');
  const bundle = fs.readdirSync(dist).map((f) => ({ file: f, bytes: fs.statSync(path.join(dist, f)).size }));
  const out = { jsHeapUsedMB: metrics['JSHeapUsedSize']! / 1048576, perfMemory: perfMem, pssKB: pss, bundle };
  fs.mkdirSync('test-results', { recursive: true });
  fs.writeFileSync('test-results/measure.json', JSON.stringify(out, null, 2));
  console.log('MEASURE ' + JSON.stringify(out));
  expect(out.jsHeapUsedMB).toBeGreaterThan(0);
  void browser;
});

test('search an instrument by partial text, choose it, and its quotes feed the chart', async ({ page, request }) => {
  await reset(request, 'manual');
  await open(page); // SIM-001, SYN
  const box = page.getByTestId('symbol');
  await box.fill('syn');
  await expect(page.getByTestId('symbol-result')).toHaveCount(1);
  await box.fill('');
  await box.fill('usd'); // the selected account trades only SYN: nothing to show
  await expect(page.getByTestId('symbol-result')).toHaveCount(0);

  // the cTrader-like account trades EURUSD and GBPUSD; the search only offers what that account's adapter returns
  await page.selectOption('#account', CT);
  await expect(page.getByTestId('quote-symbol')).toHaveText('EURUSD');
  await box.fill('gbp');
  const hit = page.getByTestId('symbol-result');
  await expect(hit).toHaveCount(1);
  await expect(hit.first()).toContainText('GBPUSD');
  await expect(hit.first()).toContainText('British Pound vs US Dollar');
  await expect(hit.first()).toContainText('cTrader');
  await expect(hit.first()).toContainText('Fusion Markets'); // decoded, never Fusion%20Markets
  await expect(hit.first()).toContainText('demo');
  await shot(page, 'b-search');
  await hit.first().click();
  await expect(page.getByTestId('quote-symbol')).toHaveText('GBPUSD');
  await expect(page.getByTestId('quote-bid')).toHaveText(/^1\.2\d{4}$/);
  await expect(page.locator('#chart canvas').first()).toBeVisible();
  await expect(page.getByTestId('symbol-result')).toHaveCount(0); // the list closes after a choice
  const up = await page.evaluate(async () => (await fetch('/__mock/requests')).json()) as { upgrade: { url: string } };
  expect(up.upgrade.url).toBe('/v1/ns/adapter/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/GBPUSD/quotes');
  await shot(page, 'c-gbpusd');
});

test('a search lists every match of the selected account, ties in path order', async ({ page, request }) => {
  await reset(request, 'manual');
  await open(page);
  await page.selectOption('#account', CT);
  await expect(page.getByTestId('quote-symbol')).toHaveText('EURUSD');
  await page.getByTestId('symbol').fill('usd');
  await expect(page.getByTestId('symbol-result')).toHaveCount(2);
  await expect(page.getByTestId('symbol-result').nth(0)).toContainText('EURUSD');
  await expect(page.getByTestId('symbol-result').nth(1)).toContainText('GBPUSD');
  await page.getByTestId('symbol').fill('gbpusd'); // an exact match ranks first and is the only one
  await expect(page.getByTestId('symbol-result')).toHaveCount(1);
});

test('the cTrader-like account shows EURUSD with 5 digits and a dash for the sizes it does not provide', async ({ page, request }) => {
  await reset(request, 'manual');
  await page.goto('/');
  await expect(page.getByTestId('conn')).toHaveText('connected');
  await expect(page.locator('#account option')).toHaveCount(2);
  await expect(page.locator('#account option').first()).toHaveText('cTrader · Fusion Markets · demo · 10161651');
  await expect(page.locator('#account option').nth(1)).toHaveText('sim · TickBrew · sim · SIM-001');
  await page.selectOption('#account', CT);
  await expect(page.getByTestId('quote-symbol')).toHaveText('EURUSD');
  await expect(page.getByTestId('quote-bid')).toHaveText(/^1\.\d{5}$/);
  await expect(page.getByTestId('quote-ask')).toHaveText(/^1\.\d{5}$/);
  await expect(page.getByTestId('quote-bid-size')).toHaveText('—');
  await expect(page.getByTestId('quote-ask-size')).toHaveText('—');
  await page.waitForSelector('#chart canvas', { timeout: 20_000 });
  await shot(page, 'd-ctrader');
  // a simulated account still shows its sizes
  await page.selectOption('#account', SIM1);
  await expect(page.getByTestId('quote-symbol')).toHaveText('SYN');
  await expect(page.getByTestId('quote-bid-size')).toHaveText('10');
});

test('the order gesture is not offered where the instrument tick is not a whole number of hundredths', async ({ page, request }) => {
  await reset(request, 'manual');
  await open(page);
  await page.selectOption('#account', CT);
  await expect(page.getByTestId('quote-symbol')).toHaveText('EURUSD');
  const box = (await page.locator('#chart').boundingBox())!;
  await page.mouse.move(box.x + box.width * 0.45, box.y + box.height * 0.45);
  await page.mouse.click(box.x + box.width * 0.45, box.y + box.height * 0.45, { button: 'right' });
  await page.waitForTimeout(500);
  await expect(page.locator('#menu')).toBeHidden();
  expect((await submits(request)).submits).toHaveLength(0);
});

test('renaming the selected account is followed: new name selected, watches re-opened, never shown as a revocation', async ({ page, request }) => {
  await reset(request, 'manual');
  await open(page);
  const NEW = 'adapter:/sim/TickBrew/sim/SIM-777';
  await mock(request, 'rename', { account: SIM1, to: NEW });
  await expect(page.locator('#account')).toHaveValue(NEW);
  await expect(page.locator('#banner')).toContainText('renamed');
  await expect(page.locator('#banner')).not.toContainText('revoked');
  await expect(page.getByTestId('conn')).toHaveText('connected');
  await expect(page.getByTestId('quote-symbol')).toHaveText('SYN');
  await expect(page.getByTestId('quote-bid')).toHaveText(/^\d+\.\d{2}$/);
  await placeBuy(page); // the orders watch and the order gesture work on the new name
  await expect(rows(page)).toHaveCount(1);
  expect((await submits(request)).submits[0]).toMatchObject({ account: NEW });
});

test('the page chrome is Vela dark (#151619) by default', async ({ page, request }) => {
  await reset(request, 'manual');
  await open(page);
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark');
  expect(await page.evaluate(() => getComputedStyle(document.body).backgroundColor)).toBe('rgb(21, 22, 25)');
});
