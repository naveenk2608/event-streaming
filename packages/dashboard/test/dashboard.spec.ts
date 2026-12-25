import { expect, test, type Page } from '@playwright/test';

function snapshot(options: { brokerDown?: boolean } = {}) {
  const down = options.brokerDown ?? false;
  return {
    at: 1,
    cluster: {
      controllerId: 1,
      controllerEpoch: 3,
      brokers: [
        { brokerId: 1, host: '127.0.0.1', port: 9091, controller: true, live: true },
        { brokerId: 2, host: '127.0.0.1', port: 9092, controller: false, live: true },
        { brokerId: 3, host: '127.0.0.1', port: 9093, controller: false, live: !down },
      ],
      topics: 1,
      partitions: 2,
      underReplicated: down ? 2 : 0,
      offline: 0,
    },
    topics: [
      {
        name: 'orders',
        partitions: 2,
        replicationFactor: 3,
        config: { 'retention.ms': 60000 },
        underReplicated: down ? 2 : 0,
        offline: 0,
        placement: [
          { partition: 0, leader: 1, replicas: [1, 2, 3], isr: down ? [1, 2] : [1, 2, 3] },
          { partition: 1, leader: 2, replicas: [2, 3, 1], isr: [2, 1] },
        ],
      },
    ],
    groups: [
      {
        groupId: 'billing',
        state: 'Stable',
        generation: 4,
        members: [
          {
            memberId: 'member-1',
            clientId: 'billing-app',
            assignment: [{ topic: 'orders', partitions: [0, 1] }],
          },
        ],
      },
    ],
  };
}

/** Serves one snapshot on the event stream; EventSource reconnects, so the snapshot keeps coming. */
async function mockApi(page: Page, options: { brokerDown?: boolean } = {}): Promise<void> {
  await page.route('**/api/events', (route) =>
    route.fulfill({
      status: 200,
      headers: { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' },
      body: `retry: 200\nevent: snapshot\ndata: ${JSON.stringify(snapshot(options))}\n\n`,
    }),
  );
  await page.route('**/api/topics/orders/partitions', (route) =>
    route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify([
        {
          partition: 0,
          leader: 1,
          leaderEpoch: 2,
          replicas: [1, 2, 3],
          isr: [1, 2, 3],
          logStartOffset: 0,
          highWatermark: 42,
        },
        {
          partition: 1,
          leader: 2,
          leaderEpoch: 2,
          replicas: [2, 3, 1],
          isr: [2, 1],
          logStartOffset: 5,
          highWatermark: 17,
        },
      ]),
    }),
  );
  await page.route('**/api/groups/billing/lag', (route) =>
    route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify([
        { topic: 'orders', partition: 0, committed: 40, highWatermark: 42, lag: 2 },
        { topic: 'orders', partition: 1, committed: 17, highWatermark: 17, lag: 0 },
      ]),
    }),
  );
  await page.route('**/api/topics/orders/messages', (route) => {
    expect(route.request().method()).toBe('POST');
    expect(route.request().postDataJSON()).toEqual({ key: 'user-42', value: '{"total":1299}', partition: 1 });
    return route.fulfill({
      status: 201,
      contentType: 'application/json',
      body: JSON.stringify({ topic: 'orders', partition: 1, offset: 5 }),
    });
  });
  await page.route('**/api/topics', (route) => {
    expect(route.request().method()).toBe('POST');
    const body = route.request().postDataJSON() as { name: string };
    if (body.name === 'orders') {
      return route.fulfill({
        status: 409,
        contentType: 'application/json',
        body: JSON.stringify({ error: 'topic orders already exists' }),
      });
    }
    expect(body).toEqual({
      name: 'payments',
      partitions: 6,
      replicationFactor: 3,
      config: { 'cleanup.policy': 'compact', 'retention.ms': '86400000' },
    });
    return route.fulfill({ status: 201, contentType: 'application/json', body: '{"name":"payments"}' });
  });
  await page.route('**/api/topics/payments/partitions', (route) =>
    route.fulfill({ contentType: 'application/json', body: '[]' }),
  );
  await page.route('**/api/topics/orders/messages?*', (route) => {
    const url = new URL(route.request().url());
    expect(url.searchParams.get('partition')).toBe('1');
    expect(url.searchParams.get('offset')).toBe('5');
    return route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify([
        {
          partition: 1,
          offset: 5,
          timestamp: Date.UTC(2026, 0, 2),
          key: { encoding: 'utf8', data: 'user-42' },
          value: { encoding: 'json', data: { total: 1299 } },
          headers: [{ key: 'source', value: { encoding: 'utf8', data: 'web' } }],
        },
        {
          partition: 1,
          offset: 6,
          timestamp: Date.UTC(2026, 0, 2),
          key: null,
          value: { encoding: 'utf8', data: '<script>alert(1)</script>' },
          headers: [],
        },
      ]),
    });
  });
}

test('cluster overview shows brokers, the controller and partition health', async ({ page }) => {
  await mockApi(page);
  await page.goto('/');
  await expect(page.getByRole('heading', { name: 'Cluster overview' })).toBeVisible();
  await expect(page.locator('#status')).toHaveText('Live');
  await expect(page.locator('#live-brokers')).toHaveText('3 / 3');
  await expect(page.locator('#controller')).toHaveText('Broker 1');
  await expect(page.locator('[data-broker="1"] .state')).toHaveText('Controller');
  await expect(page.locator('#under-replicated')).toHaveText('0');
  await expect(page.getByRole('link', { name: 'orders' })).toBeVisible();
});

test('a stopped broker shows as down, with its partitions under-replicated', async ({ page }) => {
  await mockApi(page, { brokerDown: true });
  await page.goto('/');
  await expect(page.locator('[data-broker="3"] .state')).toHaveText('Down');
  await expect(page.locator('#live-brokers')).toHaveText('2 / 3');
  await expect(page.locator('#under-replicated')).toHaveText('2');
});

test('topic detail lists partitions with leader, ISR and offsets', async ({ page }) => {
  await mockApi(page);
  await page.goto('/#/topics/orders');
  await expect(page.getByRole('heading', { name: 'Topic orders' })).toBeVisible();
  await expect(page.getByText('retention.ms=60000')).toBeVisible();
  const p1 = page.locator('[data-partition="1"]');
  await expect(p1).toContainText('2, 1');
  await expect(p1).toContainText('17');
  await expect(p1).toContainText('Under-replicated');
  await expect(page.locator('[data-partition="0"]')).toContainText('In sync');
});

test('consumer groups show members, assignment and lag', async ({ page }) => {
  await mockApi(page);
  await page.goto('/#/groups');
  const group = page.locator('[data-group="billing"]');
  await expect(group.getByRole('heading', { name: 'billing' })).toBeVisible();
  await expect(group).toContainText('Stable');
  await expect(group).toContainText('generation 4, 1 member');
  await expect(group).toContainText('orders [0, 1]');
  await expect(group.locator('.total-lag')).toHaveText('2');
});

test('the message browser reads a partition from an offset and escapes record contents', async ({ page }) => {
  await mockApi(page);
  await page.goto('/#/messages/orders');
  await expect(page.getByRole('heading', { name: 'Message browser' })).toBeVisible();
  await page.locator('#browse input[name="partition"]').fill('1');
  await page.locator('#browse input[name="offset"]').fill('5');
  await page.getByRole('button', { name: 'Load' }).click();
  await expect(page).toHaveURL(/#\/messages\/orders\?partition=1&offset=5&limit=50$/);
  const rows = page.locator('#messages tbody tr');
  await expect(rows).toHaveCount(2);
  await expect(rows.nth(0)).toContainText('user-42');
  await expect(rows.nth(0)).toContainText('{"total":1299}');
  await expect(rows.nth(0)).toContainText('source=web');
  await expect(rows.nth(1)).toContainText('<script>alert(1)</script>');
});

test('the replica map shows where each partition lives and which copies lag', async ({ page }) => {
  await mockApi(page, { brokerDown: true });
  await page.goto('/');
  const map = page.locator('table.map');
  const row = (name: string) => map.locator('tbody tr', { has: page.getByRole('rowheader', { name }) });
  await expect(row('orders-0').locator('td')).toHaveText(['Leader', 'In sync', 'Down']);
  await expect(row('orders-1').locator('td')).toHaveText(['In sync', 'Leader', 'Down']);
});

test('a bookmarked message browser position loads straight away', async ({ page }) => {
  await mockApi(page);
  await page.goto('/#/messages/orders?partition=1&offset=5');
  await expect(page.locator('#messages tbody tr')).toHaveCount(2);
  await expect(page.locator('#browse input[name="offset"]')).toHaveValue('5');
});

test('a test record can be sent from the message browser and is shown at its offset', async ({ page }) => {
  await mockApi(page);
  await page.goto('/#/messages/orders');
  await page.getByText('Send a test record').click();
  const form = page.locator('#produce');
  await form.locator('input[name="key"]').fill('user-42');
  await form.locator('input[name="partition"]').fill('1');
  await form.locator('textarea[name="value"]').fill('{"total":1299}');
  await form.getByRole('button', { name: 'Send record' }).click();
  await expect(form).toContainText('Written to orders-1 at offset 5.');
  await expect(page.locator('#messages tbody tr').first()).toContainText('user-42');
});

test('topics can be created from the overview, and a clash is reported in place', async ({ page }) => {
  await mockApi(page);
  await page.goto('/');
  await page.getByText('Create a topic').click();
  const form = page.locator('#create-topic');
  await expect(form.locator('input[name="replicationFactor"]')).toHaveValue('3');
  await form.locator('input[name="name"]').fill('orders');
  await form.getByRole('button', { name: 'Create topic' }).click();
  await expect(form).toContainText('topic orders already exists');
  await form.locator('input[name="name"]').fill('payments');
  await form.locator('input[name="partitions"]').fill('6');
  await form.locator('select[name="cleanup"]').selectOption('compact');
  await form.locator('input[name="retentionHours"]').fill('24');
  await form.getByRole('button', { name: 'Create topic' }).click();
  await expect(page).toHaveURL(/#\/topics\/payments$/);
  await expect(page.getByRole('heading', { name: 'Topic payments' })).toBeVisible();
});

test('deleting a topic asks once more before it goes', async ({ page }) => {
  await mockApi(page);
  let deleted = false;
  await page.route('**/api/topics/orders', (route) => {
    expect(route.request().method()).toBe('DELETE');
    deleted = true;
    return route.fulfill({ status: 204 });
  });
  await page.goto('/#/topics/orders');
  await page.getByRole('button', { name: 'Delete orders' }).click();
  await page.getByRole('button', { name: 'Keep it' }).click();
  expect(deleted).toBe(false);
  await page.getByRole('button', { name: 'Delete orders', exact: true }).click();
  await page.getByRole('button', { name: 'Delete orders and its records' }).click();
  await expect(page).toHaveURL(/#\/$/);
  expect(deleted).toBe(true);
});
