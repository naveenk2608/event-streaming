import { expect, test } from '@playwright/test';

test('dashboard shows brokers and partition health', async ({ page }) => {
  await page.route('**/api/cluster', async (route) => {
    await route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify({
        controllerId: 1,
        controllerEpoch: 3,
        brokers: [
          { brokerId: 1, host: '127.0.0.1', port: 9091 },
          { brokerId: 2, host: '127.0.0.1', port: 9092 },
        ],
        underReplicated: 1,
        offline: 0,
      }),
    });
  });
  await page.route('**/api/topics', async (route) => {
    await route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify([
        {
          name: 'orders',
          errorCode: 0,
          partitions: [
            {
              partition: 0,
              leader: 1,
              replicas: [1, 2, 3],
              isr: [1, 2],
            },
          ],
        },
      ]),
    });
  });

  await page.goto('/');
  await expect(page.getByRole('heading', { name: 'Cluster operations' })).toBeVisible();
  await expect(page.getByText('Broker 1')).toBeVisible();
  await expect(page.getByText('Controller')).toBeVisible();
  await expect(page.getByText('orders')).toBeVisible();
  await expect(page.getByText('ISR 1, 2')).toBeVisible();
});
