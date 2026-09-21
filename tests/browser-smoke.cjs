const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

async function run() {
  const base = process.env.TEST_BASE_URL || 'http://localhost:8080';
  const key = fs.readFileSync('.local/portfolio-key', 'utf8').trim();
  const headers = { Authorization:`Bearer ${key}`, 'Content-Type':'application/json' };
  const saved = await fetch(base + '/portfolio', { headers }).then(r => r.json());
  assert.ok(saved.portfolio, 'Seed a portfolio before the browser smoke test');
  assert.equal((await fetch(base + '/portfolio')).status, 401);
  const invalid = structuredClone(saved.portfolio);
  invalid.holdings[0].weight_pct = 100;
  assert.equal((await fetch(base + '/portfolio', { method:'PUT', headers, body:JSON.stringify({ revision:saved.revision, portfolio:invalid }) })).status, 422);
  assert.equal((await fetch(base + '/portfolio', { method:'PUT', headers, body:JSON.stringify({ revision:saved.revision + 999, portfolio:saved.portfolio }) })).status, 409);

  fs.mkdirSync('test-results', { recursive:true });
  const browser = await chromium.launch({ headless:true, executablePath:process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE || undefined });
  try {
    const page = await browser.newPage({ viewport:{ width:1440, height:1000 } });
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.goto(base + '/#access=' + encodeURIComponent(key));
    await page.getByText('TOTAL EQUITIES', { exact:true }).waitFor();
    assert.ok(!page.url().includes(key), 'Access fragment must be removed');
    assert.ok(await page.locator('.brand-mark svg').count(), 'Lucide asset rendered');
    await page.screenshot({ path:'test-results/overview-desktop.png', fullPage:true });
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));

    await page.getByRole('link', { name:'Scenarios', exact:true }).click();
    await page.locator('#core-trim').fill('7');
    await page.getByText('2.5 pp', { exact:true }).waitFor();
    await page.selectOption('#scenario-preset', 'recovery');
    await page.getByText('-1.8 pp', { exact:true }).waitFor();
    await page.locator('#all-cash').check();
    assert.equal(await page.locator('[data-after="cash"]').textContent(), '100.0%');
    await page.screenshot({ path:'test-results/scenarios-desktop.png', fullPage:true });

    await page.getByRole('link', { name:'Portfolio', exact:true }).click();
    await page.locator('[data-holding]').first().waitFor();
    assert.equal(await page.locator('[data-holding]').count(), saved.portfolio.holdings.length);
    // Exercise saving without changing the user's persisted snapshot.
    let intercepted;
    await page.route('**/portfolio', async route => {
      if (route.request().method() !== 'PUT') return route.continue();
      intercepted = route.request().postDataJSON();
      await route.fulfill({ json:{ portfolio:intercepted.portfolio, revision:saved.revision + 1, updated_at:new Date().toISOString() } });
    });
    await page.locator('[name="employer.vested_usd"]').fill('12345');
    await page.getByRole('button', { name:'Save snapshot' }).click();
    await page.getByText('Portfolio snapshot saved.', { exact:true }).waitFor();
    assert.equal(intercepted.portfolio.employer.vested_usd, 12345);
    assert.equal(intercepted.portfolio.equity_floor_pct, 0);
    await page.screenshot({ path:'test-results/portfolio-desktop.png', fullPage:true });
    await page.unroute('**/portfolio');

    await page.getByRole('link', { name:'Data Quality', exact:true }).click();
    await page.locator('.quality-table tbody tr').first().waitFor();
    assert.equal(await page.locator('.quality-table tbody tr').count(), 17);
    await page.screenshot({ path:'test-results/quality-desktop.png', fullPage:true });
    for (const view of ['overview', 'portfolio', 'scenarios', 'quality']) {
      await page.setViewportSize({ width:390, height:844 });
      await page.goto(base + '/#' + view);
      await page.locator('main h2').first().waitFor();
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), `${view} overflows mobile viewport`);
      await page.screenshot({ path:`test-results/${view}-mobile.png`, fullPage:true });
    }

    await page.getByRole('button', { name:'Lock portfolio', exact:true }).click();
    await page.getByText('Private portfolio locked', { exact:true }).waitFor();
    assert.equal(await page.locator('[data-holding]').count(), 0);
    await page.reload();
    await page.getByText('Private portfolio locked', { exact:true }).waitFor();

    // Empty evidence must remain visibly incomplete and not become zero scores.
    await page.route('**/evidence', route => route.fulfill({ status:503, json:{ detail:'Test outage' } }));
    await page.goto(base + '/#overview');
    await page.getByText('Evidence refresh failed', { exact:true }).waitFor();
    await page.unroute('**/evidence');

    await page.setViewportSize({ width:1440, height:1000 });
    await page.goto(base + '/market#euphoria');
    await page.locator('.hero-score').waitFor({ timeout:30000 });
    assert.ok((await page.locator('.hero-score').textContent()).includes('/ 100'));
    await page.screenshot({ path:'test-results/market-desktop.png', fullPage:true });
    await page.getByRole('button', { name:'Fundamental Disconnect Index' }).click();
    await page.getByText('Earnings Yield minus 10Y Yield', { exact:false }).first().waitFor();
    await page.getByRole('button', { name:'Crypto Regime' }).click();
    await page.getByText('Legacy trend rule', { exact:true }).waitFor();
    assert.deepEqual(errors, []);
    const final = await fetch(base + '/portfolio', { headers }).then(r => r.json());
    assert.equal(final.revision, saved.revision, 'Smoke test must not modify live portfolio');
    console.log('PASS: API auth/validation/conflicts; desktop/mobile views; scenario math; edit/save; locking; outage state; legacy charts.');
    console.log('Screenshots:', path.resolve('test-results'));
  } finally { await browser.close(); }
}
run().catch(error => { console.error(error); process.exitCode = 1; });
