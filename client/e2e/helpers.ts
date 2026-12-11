import fs from 'node:fs';
import path from 'node:path';
import { expect, type APIRequestContext, type Page } from '@playwright/test';

export const SHOTS = path.resolve('e2e/screenshots');
fs.mkdirSync(SHOTS, { recursive: true });

export async function mock(request: APIRequestContext, p: string, body: object = {}) {
  const r = await request.post(`/__mock/${p}`, { data: body });
  expect(r.ok()).toBeTruthy();
  return r.json();
}

export async function reset(request: APIRequestContext, scenario: string, extra: object = {}) {
  await mock(request, 'reset');
  await mock(request, 'scenario', { name: scenario, ...extra });
}

export async function submits(request: APIRequestContext): Promise<{ submits: Array<Record<string, string>>; upgrade: { protocols: string[]; url: string } }> {
  return (await request.get('/__mock/requests')).json();
}

/** Open the app and wait until candles are on screen and the orders watch is live. */
export async function open(page: Page, user: 'dev-alice' | 'dev-bob' = 'dev-alice') {
  await page.goto('/');
  if (user !== 'dev-alice') await page.selectOption('#user', user);
  await expect(page.getByTestId('conn')).toHaveText('connected');
  await page.waitForSelector('#chart canvas', { timeout: 20_000 });
  await page.waitForTimeout(1500); // let a couple of candles form
}

/** Right-click in the middle of the plot and return the menu. */
export async function rightClick(page: Page) {
  const box = (await page.locator('#chart').boundingBox())!;
  const x = box.x + box.width * 0.45, y = box.y + box.height * 0.45;
  await page.mouse.move(x, y);
  await page.waitForTimeout(250);
  await page.mouse.click(x, y, { button: 'right' });
  await expect(page.locator('#menu')).toBeVisible();
}

export async function placeBuy(page: Page) {
  await rightClick(page);
  await page.locator('#menu button[data-side="buy"]').click();
}

export const rows = (page: Page) => page.getByTestId('order-row');
export const shot = (page: Page, name: string) => page.screenshot({ path: path.join(SHOTS, `${name}.png`) });
export const tb = (page: Page) => page.evaluate(() => (window as unknown as { __tickbrew: { lines: Array<{ kind: string; price: string; label: string }>; markers: Array<{ id: string; price: string; label: string }> } }).__tickbrew);
