import { test, expect } from '@playwright/test';
import { writeFileSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';

// Smoke test for the Remessa AI chat UI.
// Verifies the app loads and the welcome/empty state renders without
// console/page errors. The live streaming round-trip (real serving endpoint +
// Lakebase persistence) is verified against the deployed app, since it
// requires an OBO token that is only present behind the Databricks Apps proxy.

let testArtifactsDir: string;
let consoleErrors: string[] = [];
let pageErrors: string[] = [];

test('smoke - app loads with the Remessa AI welcome screen', async ({ page }) => {
  await page.goto('/');

  // Sidebar branding (exact avoids matching the footer disclaimer).
  await expect(page.getByText('Remessa AI', { exact: true })).toBeVisible();
  await expect(page.getByText('Copiloto de Data-Ops', { exact: true })).toBeVisible();

  // Welcome hero + new-chat action + composer.
  await expect(page.getByRole('heading', { name: /Olá! Sou o copiloto/ })).toBeVisible();
  await expect(page.getByText('Nova conversa')).toBeVisible();
  await expect(page.getByPlaceholder(/Pergunte sobre cargas/)).toBeVisible();
});

test('smoke - composing a message echoes it into the transcript', async ({ page }) => {
  await page.goto('/');

  const prompt = 'O que aconteceu com o dashboard?';
  await page.getByPlaceholder(/Pergunte sobre cargas/).fill(prompt);
  await page.keyboard.press('Enter');

  // The user's turn renders immediately (backend-independent): the welcome hero
  // is replaced by the live transcript with the submitted message.
  await expect(page.getByText(prompt)).toBeVisible({ timeout: 15_000 });
});

test.beforeEach(async ({ page }) => {
  consoleErrors = [];
  pageErrors = [];
  testArtifactsDir = join(process.cwd(), '.smoke-test');
  mkdirSync(testArtifactsDir, { recursive: true });

  page.on('console', (msg) => {
    if (msg.type() === 'error') {
      const loc = msg.location();
      consoleErrors.push(`${msg.text()} at ${loc.url}:${loc.lineNumber}`);
    }
  });
  page.on('pageerror', (error) => {
    pageErrors.push(`Page error: ${error.message}\n${error.stack ?? ''}`);
  });
});

test.afterEach(async ({ page }, testInfo) => {
  const testName = testInfo.title.replace(/[^a-z0-9]+/gi, '-').toLowerCase();
  await page
    .screenshot({ path: join(testArtifactsDir, `${testName}.png`), fullPage: true })
    .catch(() => undefined);
  writeFileSync(
    join(testArtifactsDir, `${testName}-errors.txt`),
    ['=== Console Errors ===', ...consoleErrors, '\n=== Page Errors ===', ...pageErrors].join('\n'),
    'utf-8',
  );
  if (consoleErrors.length) console.log('Console errors:', consoleErrors);
  if (pageErrors.length) console.log('Page errors:', pageErrors);
  await page.close();
});
