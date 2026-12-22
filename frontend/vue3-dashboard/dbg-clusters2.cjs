const { chromium } = require('playwright');
(async () => {
  const b = await chromium.launch();
  const p = await b.newPage({ viewport: { width: 1300, height: 900 } });
  await p.goto('http://localhost:5173/clusters', { waitUntil: 'networkidle', timeout: 60000 });
  await p.waitForTimeout(3000);
  const info = await p.evaluate(async () => {
    const res = await fetch('/api/data/clusters/metrics');
    const j = await res.json();
    return {
      api: j,
      cardText: [...document.querySelectorAll('.card')].map(c => c.innerText),
      kChart: !!document.querySelector('canvas'),
      tableRows: document.querySelectorAll('tbody tr').length
    };
  });
  console.log(JSON.stringify(info, null, 2));
  await b.close();
})().catch(e => { console.error(e); process.exit(1); });
