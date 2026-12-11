import { randomUUID } from 'node:crypto';
import { expect, test } from '@playwright/test';
import { NORMAL_COMMAND_LOG, NORMAL_URL } from './env.ts';
import {
  cliExit, commandLog, formatTs, grant, openApp, orders, ordersReady, placeBuy, rowIds, rowOf, revoke, Scope, shot,
  submitBody, tb, tryWatch, type Order,
} from './helpers.ts';

test.describe.configure({ mode: 'serial' });

const SUBMIT_FIELDS = { op: 'submit', symbol: 'SYN', side: 'buy', order_type: 'limit', quantity: '1', price: '100.50' };
const commands = () => commandLog(NORMAL_COMMAND_LOG).length;

test('AC6a: without a grant bob is refused 403 on watch and exec over /accounts/SIM-001, and the engine gets 0 commands', async () => {
  const scope = new Scope();
  try {
    const bob = await scope.api(NORMAL_URL, 'dev-bob');
    const anon = await scope.api(NORMAL_URL, null);
    const baseline = commands();

    // watch: the handshake is refused before any module sees it. (`/accounts/SIM-001` itself is not watchable: the
    // account module answers 404 "only /orders can be watched" to everybody, before authorization; /orders is the watch.)
    expect(await tryWatch(NORMAL_URL, 'accounts/SIM-001/orders', 'dev-bob')).toEqual({ status: 403, opened: false });
    // exec: submit, with a valid body and with a malformed one (authorization comes before parsing), and grant
    expect((await bob.post('/v1/ns/accounts/SIM-001/orders', { data: { ...SUBMIT_FIELDS, command_id: randomUUID() } })).status()).toBe(403);
    expect((await bob.post('/v1/ns/accounts/SIM-001/orders', { data: { op: 'submit' } })).status()).toBe(403);
    expect((await bob.post('/v1/ns/accounts/SIM-001', { data: { op: 'grant', user: 'bob', rights: ['read'] } })).status()).toBe(403);
    // read is refused too
    expect((await bob.get('/v1/ns/accounts/SIM-001/orders')).status()).toBe(403);
    // no token: 401 on every operation
    expect((await anon.get('/v1/whoami')).status()).toBe(401);
    expect((await anon.get('/v1/ns/accounts/SIM-001/orders')).status()).toBe(401);
    expect((await anon.post('/v1/ns/accounts/SIM-001/orders', { data: { ...SUBMIT_FIELDS, command_id: randomUUID() } })).status()).toBe(401);
    expect(await tryWatch(NORMAL_URL, 'accounts/SIM-001/orders', null)).toEqual({ status: 401, opened: false });

    expect(commands()).toBe(baseline); // 0 commands reached the engine
  } finally {
    await scope.close();
  }
});

test('AC6b, AC6c and AC7: a read grant shares live order events (browser and CLI), exec stays 403, revoke closes within 1 s', async ({ browser }) => {
  const scope = new Scope();
  try {
    const aliceApi = await scope.api(NORMAL_URL, 'dev-alice');
    const bobApi = await scope.api(NORMAL_URL, 'dev-bob');
    const a = await scope.user(browser);
    const b = await scope.user(browser);
    const baseline = commands();

    // alice grants bob `read` through the contract (the UI has no grant control); the grant is revoked best-effort
    // afterwards, so a failure half way never leaves bob with access for the next test
    const g = await grant(aliceApi, 'bob');
    expect(g.status()).toBe(200);
    scope.add(() => revoke(aliceApi, 'bob'));

    // AC6b: bob can read and watch alice's account now; exec submit stays 403 (valid or malformed body)
    expect((await bobApi.get('/v1/ns/accounts/SIM-001/orders')).status()).toBe(200);
    expect(await tryWatch(NORMAL_URL, 'accounts/SIM-001/orders', 'dev-bob')).toEqual({ status: 101, opened: true });
    expect((await bobApi.post('/v1/ns/accounts/SIM-001/orders', { data: { ...SUBMIT_FIELDS, command_id: randomUUID() } })).status()).toBe(403);
    expect((await bobApi.post('/v1/ns/accounts/SIM-001/orders', { data: { op: 'submit' } })).status()).toBe(403);
    expect(commands()).toBe(baseline);

    // bob's browser, in its own context, looks at alice's account; AC7: the CLI watches the same path as bob
    await openApp(a.page, NORMAL_URL, 'dev-alice');
    await openApp(b.page, NORMAL_URL, 'dev-bob');
    await b.page.selectOption('#account', 'SIM-001');
    await expect(b.page.locator('#account')).toHaveValue('SIM-001');
    await expect(b.page.locator('#banner')).toBeHidden();
    await ordersReady(a.page);
    await ordersReady(b.page);
    const cli = scope.cli(NORMAL_URL, 'dev-bob', ['watch', 'accounts/SIM-001/orders']);
    await expect.poll(() => cli.lines.some((l) => l.json?.['type'] === 'snapshot'), { timeout: 10_000, message: 'CLI snapshot' }).toBe(true);

    // alice places an order through the chart; bob's page and bob's CLI see its events live
    const before = await rowIds(a.page);
    const price = await placeBuy(a.page);
    let commandId = '';
    await expect.poll(async () => {
      const fresh = (await rowIds(a.page)).filter((id) => !before.includes(id));
      commandId = fresh[0] ?? '';
      return fresh.length;
    }).toBe(1);
    const aliceRow = rowOf(a.page, commandId);
    const bobRow = rowOf(b.page, commandId);
    await expect(aliceRow).toHaveAttribute('data-state', 'filled', { timeout: 20_000 });
    await expect(bobRow).toHaveAttribute('data-state', 'filled', { timeout: 10_000 });
    await expect(bobRow.locator('td').nth(0)).toHaveText(`Buy limit 1 @ ${price}`);
    expect(await bobRow.locator('td.hist').innerText()).toBe(await aliceRow.locator('td.hist').innerText());
    const final = (await orders(aliceApi)).find((o) => o.command_id === commandId)!;
    expect(final.state).toBe('filled');
    for (const p of [a.page, b.page]) {
      const t = await tb(p);
      const ms = t.markers.filter((m) => m.orderId === commandId);
      expect(ms.map((m) => m.price)).toEqual(final.fills.map((f) => f.price));
      ms.forEach((m, i) => expect(m.label).toContain(final.fills[i]!.price));
      expect(t.lines.filter((l) => l.id === commandId)).toHaveLength(0);
    }
    await shot(b.page, 'ac6b-bob-sees-alice-order');
    await shot(a.page, 'ac6b-alice-order');

    // AC7: the CLI printed the same order events the browser shows
    await expect.poll(() => cli.lines.some((l) => l.json?.['type'] === 'order_update' && (l.json['order'] as Order).command_id === commandId
      && (l.json['order'] as Order).state === 'filled'), { timeout: 10_000, message: 'CLI filled update' }).toBe(true);
    const updates = cli.lines
      .filter((l) => l.json?.['type'] === 'order_update' && (l.json['order'] as Order).command_id === commandId)
      .map((l) => (l.json!['order'] as Order));
    const states = updates.map((o) => o.state);
    expect(states.indexOf('submitted')).toBeGreaterThanOrEqual(0);
    expect(states.indexOf('accepted')).toBeGreaterThan(states.indexOf('submitted'));
    expect(states.indexOf('filled')).toBeGreaterThan(states.indexOf('accepted'));
    const cliFilled = updates[updates.length - 1]!;
    expect(cliFilled).toEqual(final);
    await expect(bobRow.locator('td.hist')).toContainText(`fill ${cliFilled.fills[0]!.quantity} @ ${cliFilled.fills[0]!.price} ${formatTs(cliFilled.fills[0]!.ts_event)}`);
    for (const h of cliFilled.history) {
      if (h.ts_event != null) await expect(bobRow.locator('td.hist')).toContainText(`${h.state} ${formatTs(h.ts_event)}`);
    }

    // bob still cannot exec; the engine received alice's one command and nothing else
    expect((await bobApi.post('/v1/ns/accounts/SIM-001/orders', { data: { ...submitBody('100.50', randomUUID()) } })).status()).toBe(403);
    expect(commands()).toBe(baseline + 1);

    // AC6c: revoke closes bob's watches with grant_revoked within 1 s (browser and CLI)
    const t0 = Date.now();
    const r = await revoke(aliceApi, 'bob');
    expect(r.status()).toBe(200);
    await expect(b.page.locator('#banner')).toContainText('revoked', { timeout: 1_000 });
    await shot(b.page, 'ac6c-bob-revoked');
    const code = await cliExit(cli);
    const closed = cli.lines[cli.lines.length - 1]!;
    expect(closed.json).toEqual({ type: 'closed', reason: 'grant_revoked' });
    expect(closed.at - t0).toBeLessThan(1_000);
    expect(code).toBe(3); // refused: the grant is gone
    // and the access is really gone
    expect((await bobApi.get('/v1/ns/accounts/SIM-001/orders')).status()).toBe(403);
    expect(await tryWatch(NORMAL_URL, 'accounts/SIM-001/orders', 'dev-bob')).toEqual({ status: 403, opened: false });
    expect(commands()).toBe(baseline + 1);
  } finally {
    await scope.close();
  }
});
