import { randomUUID } from 'node:crypto';
import { test, expect, openView, watchErrors } from './fixtures.mjs';
import { cleanup, del, get, track } from '../lib/api.mjs';

const hosts = '/api/platform/git-http-hosts';
const choices = '/api/git-http-hosts';

test.afterAll(cleanup);

test('platform admin authorizes and revokes a Git HTTP host', async ({ page }) => {
  const host = `e2e-auto-git-${randomUUID()}.invalid:8080`;
  const address = `http://${host}`;
  const path = `${hosts}/${encodeURIComponent(host)}`;
  const errors = watchErrors(page);
  const card = page.locator('#platformHTTPHostTrustCard');
  const add = card.getByRole('button', { name: '添加 HTTP 主机', exact: true });
  const row = card.locator('[data-git-host-entry]').filter({ hasText: address });
  const findChoice = async () => (await get(choices)).find(entry => entry.host === address);

  async function openTrustTab() {
    await page.locator('#platformTab-gitHostTrust').click();
    await expect(add).toBeEnabled();
  }

  await openView(page, 'platform');
  await openTrustTab();
  await expect(row).toHaveCount(0);
  await add.click();
  await card.getByRole('textbox', { name: 'HTTP 实例地址' }).fill(address);

  track(`Git HTTP host ${host}`, async () => {
    const entry = (await get(hosts)).find(item => item.host === host);
    if (entry) await del(path, { expect: 204, headers: { 'If-Match': JSON.stringify(entry.revision) } });
  });

  const [created] = await Promise.all([
    page.waitForResponse(response => response.request().method() === 'POST' && new URL(response.url()).pathname === hosts),
    card.getByRole('button', { name: '授权', exact: true }).click(),
  ]);
  expect(created.status()).toBe(201);
  expect(await created.json()).toMatchObject({ host, revision: expect.any(String) });
  await expect(row.getByText(address, { exact: true })).toBeVisible();
  expect(await findChoice()).toEqual({ host: address, platform: 'other' });

  await page.reload();
  await openTrustTab();
  await expect(row).toBeVisible();
  await row.getByRole('button', { name: '撤销授权', exact: true }).click();
  const confirmation = page.getByRole('dialog', { name: '撤销 HTTP 主机授权' });
  await expect(confirmation).toContainText(address);

  const [revoked] = await Promise.all([
    page.waitForResponse(response =>
      response.request().method() === 'DELETE' && decodeURIComponent(new URL(response.url()).pathname) === `${hosts}/${host}`),
    confirmation.getByRole('button', { name: '撤销授权', exact: true }).click(),
  ]);
  expect(revoked.status()).toBe(204);
  await expect(row).toHaveCount(0);
  expect(await findChoice()).toBeUndefined();
  expect(errors).toEqual([]);
});
