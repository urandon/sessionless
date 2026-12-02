import AxeBuilder from '@axe-core/playwright';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { CanonicalApiFixture, expect, test } from '../e2e/fixtures/canonical-api';

const sessionId = 'session-web-search';
const sessionPath = `/sessions/${sessionId}`;
const eventsPath = `/api/web/v1/sessions/${sessionId}/events`;
const heading = 'Search excerpts referenced by this answer';
const answer = 'Two excerpts, not two fetched pages.';
const exactAnswer = `  ${answer}\nexact whitespace  `;
const titles = ['Compiler <reference> & second excerpt', 'Compiler <reference> & first excerpt'];

test('produced citations survive reload and disappear when the history read is denied', async ({
  baseURL,
  page,
}) => {
  const directory = process.env.SESSIONLESS_CITATION_BROWSER_BUNDLE;
  if (!directory || !baseURL) throw new Error('Run the produced-citation browser target');
  const [history, refreshed, denied] = await Promise.all(
    ['history.json', 'refreshed.json', 'denied.json'].map((name) =>
      readFile(join(directory, name)),
    ),
  );
  expect(refreshed.equals(history)).toBe(true);
  const { items } = JSON.parse(history.toString('utf8')) as {
    items: {
      kind: string;
      content: { citations?: { sources: { source_id: string; retrieved_at: string }[] } };
    }[];
  };
  const sources = items.at(-1)?.content.citations?.sources;
  expect(items).toHaveLength(6);
  expect(items.at(-1)?.kind).toBe('assistant_message');
  if (!sources) throw new Error('Public event has no citation manifest');
  expect(sources).toHaveLength(titles.length);
  expect(new Set(sources.map((source) => source.source_id)).size).toBe(titles.length);

  const external: string[] = [];
  const writes: string[] = [];
  const origin = new URL(baseURL).origin;
  await page.context().route('**/*', async (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) {
      return route.abort();
    }
    return route.continue();
  });
  const fixture = new CanonicalApiFixture(page, sessionId);
  await fixture.install();
  let phase: 'initial' | 'refreshed' | 'denied' = 'initial';
  await page.route(
    (url) => url.origin === origin && url.pathname === eventsPath,
    async (route) => {
      const request = route.request();
      if (request.method() !== 'GET') return route.abort();
      if (phase === 'denied') {
        return route.fulfill({ status: 401, contentType: 'application/json', body: denied });
      }
      if (new URL(request.url()).searchParams.has('after_sequence')) {
        return route.fulfill({ json: { items: [] } });
      }
      return route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: phase === 'initial' ? history : refreshed,
      });
    },
  );
  page.on('request', (request) => {
    const url = new URL(request.url());
    if (url.origin !== origin) external.push(url.origin);
    if (url.pathname.startsWith('/api/web/v1/') && request.method() !== 'GET') {
      writes.push(request.method());
    }
  });

  const citations = page.getByRole('region', { name: heading });
  const assertCitations = async () => {
    const renderedAnswer = page.getByText(answer, { exact: false });
    await expect(renderedAnswer).toBeVisible();
    expect(await renderedAnswer.textContent()).toBe(exactAnswer);
    await expect(citations).toBeVisible();
    await expect(
      citations.getByText('These links do not establish', { exact: false }),
    ).toBeVisible();
    const links = citations.getByRole('link');
    await expect(links).toHaveCount(titles.length);
    for (const [index, title] of titles.entries()) {
      const source = sources[index];
      if (!source) throw new Error(`Public citation ${index + 1} is missing`);
      const link = links.nth(index);
      await expect(link).toHaveAccessibleName(`Source ${index + 1}: ${title} (opens in a new tab)`);
      await expect(link).toHaveText(title);
      await expect(link).toHaveAttribute('href', 'https://example.org/compiler');
      await expect(link).toHaveAttribute('target', '_blank');
      await expect(link).toHaveAttribute('rel', 'external noopener noreferrer');
      await expect(link).toHaveAttribute('referrerpolicy', 'no-referrer');
      await expect(link).toHaveAttribute('data-sveltekit-preload-data', 'off');
      await expect(link).toHaveAttribute('data-sveltekit-preload-code', 'off');
      await expect(citations.locator('time').nth(index)).toHaveAttribute(
        'datetime',
        source.retrieved_at,
      );
    }
  };
  await page.goto(sessionPath);
  await assertCitations();
  const report = await new AxeBuilder({ page }).analyze();
  expect(
    report.violations.filter(({ impact }) => impact === 'serious' || impact === 'critical'),
  ).toEqual([]);

  phase = 'refreshed';
  await page.reload();
  await assertCitations();

  const denial = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return (
      url.pathname === eventsPath &&
      url.searchParams.get('after_sequence') === '6' &&
      response.status() === 401
    );
  });
  phase = 'denied';
  await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
  expect((await (await denial).body()).equals(denied)).toBe(true);
  await expect(page.getByRole('heading', { name: 'Continue to this conversation' })).toBeVisible();
  await expect(page.getByText(answer, { exact: false })).toHaveCount(0);
  await expect(citations).toHaveCount(0);
  await expect(page).toHaveURL(new URL(sessionPath, origin).href);
  expect(external).toEqual([]);
  expect(writes).toEqual([]);
});
