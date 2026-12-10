import { expect, test } from '@playwright/test';
import { FAULT_COMMAND_LOG, FAULT_URL } from './env.ts';
import { commandLog, openApp, openBuyMenu, orders, ordersReady, rowIds, rowOf, Scope, shot, tb } from './helpers.ts';

test('AC5: after the engine dies post-forward the order ends Unknown in the client and the engine logged one submit', async ({ browser }) => {
  const scope = new Scope();
  try {
    const { page } = await scope.user(browser);
    const alice = await scope.api(FAULT_URL, 'dev-alice');
    await openApp(page, FAULT_URL, 'dev-alice');
    await ordersReady(page);

    const price = await openBuyMenu(page, null); // any price: the engine exits before it dispatches the order
    await shot(page, 'ac5-0-menu');
    await page.locator('#menu button[data-side="buy"]').click();

    let commandId = '';
    await expect.poll(async () => { commandId = (await rowIds(page))[0] ?? ''; return commandId; }).not.toBe('');
    const row = rowOf(page, commandId);
    // Gateway forwarded it, then lost the engine: Unknown, never resent (Gateway deadline 3 s)
    await expect(row).toHaveAttribute('data-state', 'unknown', { timeout: 15_000 });
    await expect(row.getByTestId('order-reason')).toContainText('Outcome unknown — not resent');
    await expect(row.getByTestId('order-reason')).toContainText(/engine_link_lost|deadline_expired/);
    expect((await tb(page)).lines.find((l) => l.id === commandId)!.kind).toBe('amber');
    await shot(page, 'ac5-1-unknown');

    // the Gateway agrees, and the engine log shows exactly one submit even if the browser replayed the POST
    const [order] = (await orders(alice)).filter((o) => o.command_id === commandId);
    expect(order!.state).toBe('unknown');
    expect(order!.late).toBe(false);
    expect(order!.unknown_reason).toMatch(/^(engine_link_lost|deadline_expired)$/);
    const log = commandLog(FAULT_COMMAND_LOG);
    expect(log).toHaveLength(1);
    expect(log[0]).toMatchObject({ type: 'submit_order', command_id: commandId, account: 'SIM-001', side: 'buy', price });
  } finally {
    await scope.close();
  }
});
