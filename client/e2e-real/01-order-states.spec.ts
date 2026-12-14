import { randomUUID } from 'node:crypto';
import { expect, test } from '@playwright/test';
import { NORMAL_COMMAND_LOG, NORMAL_URL } from './env.ts';
import {
  commandLog, formatTs, nsPath, openApp, orders, ordersReady, placeBuy, rowIds, rowOf, Scope, shot, SIM1, submitBody, tb, type Order,
} from './helpers.ts';

// Real Gateway, real engine, one normal instance shared by the specs of this project (serial, in file order).
test.describe.configure({ mode: 'serial' });

test('AC3: right-click Buy limit shows Submitted, Accepted and Filled, each from an authoritative engine event', async ({ browser }) => {
  const scope = new Scope();
  try {
    const { page } = await scope.user(browser);
    const alice = await scope.api(NORMAL_URL, 'dev-alice');

    // The real engine answers within milliseconds, faster than a browser can be observed. The orders watch is therefore
    // proxied: frames pass untouched, except that the test holds each `order_update` and delivers them one at a time,
    // so the page shows (and a screenshot captures) every state the engine produced. Nothing is invented or reordered.
    const held: string[] = [];
    let holding = false;
    let deliver: (frame: string) => void = () => { throw new Error('orders watch not routed yet'); };
    await page.routeWebSocket(/\/v1\/ns\/adapter\/sim\/TickBrew\/sim\/SIM-001\/orders$/, (ws) => {
      const server = ws.connectToServer();
      deliver = (frame) => ws.send(frame);
      ws.onMessage((m) => server.send(m));
      server.onMessage((m) => {
        if (holding && typeof m === 'string' && (JSON.parse(m) as { type?: string }).type === 'order_update') held.push(m);
        else ws.send(m);
      });
    });

    await openApp(page, NORMAL_URL, 'dev-alice');
    await ordersReady(page); // snapshot first, so the order's every state arrives as a live frame
    const before = await rowIds(page);
    const logBefore = commandLog(NORMAL_COMMAND_LOG).length;
    holding = true;
    const price = await placeBuy(page);
    await shot(page, 'ac3-0-menu-chosen');

    let commandId = '';
    await expect.poll(async () => {
      const fresh = (await rowIds(page)).filter((id) => !before.includes(id));
      commandId = fresh[0] ?? '';
      return fresh.length;
    }).toBe(1);
    const row = rowOf(page, commandId);

    const seen: string[] = [];
    for (let n = 1; n <= 8; n++) {
      await expect.poll(() => held.length, { timeout: 20_000, message: 'waiting for the next engine update' }).toBeGreaterThan(0);
      const frame = held.shift()!;
      const order = (JSON.parse(frame) as { order: Order }).order;
      expect(order.command_id).toBe(commandId);
      deliver(frame);
      const state = order.state;
      seen.push(state);
      await expect(row).toHaveAttribute('data-state', state);

      if (state === 'submitted' || state === 'accepted' || state === 'filled') {
        // authoritative: the history entry carries the engine's ts_event (integer ns) and the panel shows it
        const ts = order.history[order.history.length - 1]!.ts_event!;
        expect(order.history[order.history.length - 1]!.state).toBe(state);
        expect(Number.isInteger(ts) && ts > 1e18).toBe(true);
        await expect(row.locator('td.hist')).toContainText(`${state} ${formatTs(ts)}`);
      }
      if (state === 'submitted') expect((await tb(page)).lines.find((l) => l.id === commandId)!.kind).toBe('dashed');
      if (state === 'accepted') expect((await tb(page)).lines.find((l) => l.id === commandId)!.kind).toBe('solid');
      await shot(page, `ac3-${n}-${state}`);

      if (state === 'filled') {
        expect(order.fills.length).toBeGreaterThan(0);
        const fill = order.fills[0]!;
        expect(Number.isInteger(fill.ts_event)).toBe(true);
        expect(Number(fill.price)).toBeLessThanOrEqual(Number(price));
        for (const fl of order.fills) await expect(row.locator('td.hist')).toContainText(`fill ${fl.quantity} @ ${fl.price} ${formatTs(fl.ts_event)}`);
        const t = await tb(page);
        expect(t.lines.filter((l) => l.id === commandId)).toHaveLength(0); // working line removed
        expect(t.markers.filter((m) => m.orderId === commandId).map((m) => m.price)).toEqual(order.fills.map((f) => f.price)); // one marker per fill, at the engine's fill price
        break;
      }
    }
    holding = false;

    // the sequence is the engine's: submitted, then accepted, then filled (the Gateway adds forwarded/received)
    const i = (s: string) => seen.indexOf(s);
    expect(i('submitted')).toBeGreaterThanOrEqual(0);
    expect(i('accepted')).toBeGreaterThan(i('submitted'));
    expect(i('filled')).toBeGreaterThan(i('accepted'));

    // the Gateway's own read agrees with what the page showed, and the engine received exactly this one command
    const [mine] = (await orders(alice)).filter((o) => o.command_id === commandId);
    expect(mine!.state).toBe('filled');
    expect(mine!.price).toBe(price);
    const log = commandLog(NORMAL_COMMAND_LOG);
    expect(log.length).toBe(logBefore + 1);
    expect(log[log.length - 1]).toMatchObject({ type: 'submit_order', command_id: commandId, account: 'SIM-001', side: 'buy', price });
  } finally {
    await scope.close();
  }
});

test('AC4: an order denied by the engine shows the engine\'s reason', async ({ browser }) => {
  const scope = new Scope();
  try {
    const { page } = await scope.user(browser);
    const alice = await scope.api(NORMAL_URL, 'dev-alice');
    await openApp(page, NORMAL_URL, 'dev-alice');
    await ordersReady(page);

    // The menu only offers small orders, so the denial is provoked through the contract: a quantity far beyond the
    // account's free balance, which NautilusTrader's risk engine denies. The page watches the same account.
    const commandId = randomUUID();
    const r = await alice.post(`${nsPath(SIM1)}/orders`, { data: { ...submitBody('99.75', commandId), quantity: '100000000' } });
    expect(r.status()).toBe(202);

    const row = rowOf(page, commandId);
    await expect(row).toHaveAttribute('data-state', 'denied');
    const denied = (await orders(alice)).find((o) => o.command_id === commandId)!;
    expect(denied.state).toBe('denied');
    expect(denied.reason).toContain('NOTIONAL_EXCEEDS_FREE_BALANCE');
    await expect(row.getByTestId('order-reason')).toHaveText(denied.reason!);
    await expect(row).toHaveAttribute('data-tone', 'terminal-red');
    expect((await tb(page)).lines.find((l) => l.id === commandId)!.kind).toBe('red');
    await shot(page, 'ac4-denied');
  } finally {
    await scope.close();
  }
});
