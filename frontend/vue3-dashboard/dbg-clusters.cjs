const { chromium } = require('playwright');
(async () => {
  const b = await chromium.launch();
  const p = await b.newPage({ viewport: { width: 1300, height: 900 } });
  const logs = [];
  p.on('console', m => logs.push(m.type()+': '+m.text().slice(0,200)));
  p.on('pageerror', e => logs.push('PAGEERR: '+e.message.slice(0,200)));
  p.on('requestfailed', r => logs.push('FAIL: '+r.url().slice(-60)+' '+(r.failure()?.errorText||'')));
  await p.goto('http://localhost:5173/clusters', { waitUntil: 'networkidle', timeout: 60000 });
  await p.waitForTimeout(3000);
  console.log(JSON.stringify(logs, null, 2));
  await b.close();
})().catch(e => { console.error(e); process.exit(1); });
