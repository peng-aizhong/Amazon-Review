const { chromium } = require('playwright');
(async () => {
  const b = await chromium.launch();
  for (const [path, name] of [['/clusters','clusters'], ['/explainability','explain']]) {
    const p = await b.newPage({ viewport: { width: 1300, height: 900 } });
    const errors = [];
    p.on('pageerror', e => errors.push(e.message));
    await p.goto('http://localhost:5173' + path, { waitUntil: 'networkidle', timeout: 60000 });
    await p.waitForTimeout(2500);
    const info = await p.evaluate(() => ({
      h2: document.querySelector('h2')?.textContent,
      panels: document.querySelectorAll('.panel').length,
      canvases: document.querySelectorAll('canvas').length,
      text: document.body.innerText.slice(0, 350)
    }));
    console.log('===', name, JSON.stringify(info), 'errors', errors);
    await p.screenshot({ path: 'D:/AmazonReviews/data/pg-' + name + '.png', fullPage: true });
    await p.close();
  }
  await b.close();
})().catch(e => { console.error(e); process.exit(1); });
