const {chromium}=require('playwright');
const {pathToFileURL}=require('url');
const path=require('path');
const fs=require('node:fs');
const assert=require('node:assert/strict');

(async()=>{
  const browser=await chromium.launch({headless:true});
  const file=path.resolve(process.argv[2]||'reports/labor.html');
  const evidence=path.resolve(process.argv[3]||'dist');
  fs.mkdirSync(evidence,{recursive:true});
  try {
    for(const width of [1440,390]){
      const page=await browser.newPage({viewport:{width,height:900}}), errors=[];
      page.on('pageerror',e=>errors.push(e.message));
      await page.route(/^https?:/,route=>route.abort());
      await page.goto(pathToFileURL(file).href);
      const simulated=await page.evaluate(()=>DATA.source_kind==='SIMULATED');
      if(simulated)assert.match(await page.locator('#simulation').innerText(),/SIMULATED/);
      assert.equal(await page.locator('html').getAttribute('lang'),'en');
      assert.equal(await page.locator('#annual-title').textContent(),'Labour and earnings by country');
      await page.click('#language');
      await page.reload();
      assert.equal(await page.locator('html').getAttribute('lang'),'zh-CN');
      if(width<=800){
        assert.equal(await page.locator('#reportControls').isVisible(),false);
        assert.ok((await page.locator('#country-comparison svg').boundingBox()).y<1000);
        await page.click('#toggleControls');
        assert.equal(await page.locator('#reportControls').isVisible(),true);
      }
      const countryCount=await page.locator('#annual-country-select option').count();
      if(simulated)assert.equal(countryCount,5);
      else assert.ok(countryCount>100);
      assert.equal(await page.locator('#country-comparison svg').count(),1);
      const countryLine=code=>page.locator('#country-comparison path[data-country="'+code+'"]');
      assert.equal(await countryLine('CHN').getAttribute('stroke'),'#41d9ff');
      assert.equal(await countryLine('USA').getAttribute('stroke'),'#ffbe70');
      assert.notEqual(await countryLine('CHN').getAttribute('stroke-dasharray'),
                      await countryLine('USA').getAttribute('stroke-dasharray'));
      const china=page.locator('button[data-highlight="CHN"]');
      await china.click();
      assert.equal(await china.getAttribute('aria-pressed'),'true');
      assert.equal(await page.locator('g[data-trace="USA"]').getAttribute('opacity'),'0.18');
      assert.equal(await page.locator('g[data-trace="CHN"]').getAttribute('opacity'),'1');
      await china.press('Enter');
      assert.equal(await china.getAttribute('aria-pressed'),'false');
      assert.equal(await page.locator('g[data-trace="USA"]').getAttribute('opacity'),'1');
      assert.equal(await page.locator('#single-country-details').getAttribute('open'),null);
      for(const basis of ['raw','currency','svu']){
        await page.locator('#comparison-basis').selectOption(basis);
        assert.equal(await page.locator('#country-comparison svg').count(),1);
        assert.equal(await page.locator('#country-comparison svg').getAttribute('data-comparison-basis'),basis);
        assert.equal(await page.locator('#country-comparison path[data-country]').count(),2);
      }
      await page.locator('#single-country-summary').click();
      // Changing details or comparison membership must not rebase the window.
      await page.locator('[data-years="3"]').click();
      const chosenWindow=await page.locator('#windowLabel').textContent();
      await page.locator('#annual-country-select').selectOption('USA');
      assert.equal(await page.locator('#windowLabel').textContent(),chosenWindow);
      await page.locator('input[data-country="JPN"]').check();
      assert.equal(await page.locator('#windowLabel').textContent(),chosenWindow);
      await page.locator('input[data-country="JPN"]').uncheck();
      assert.equal(await page.locator('#windowLabel').textContent(),chosenWindow);
      await page.locator('#allHistory').click();
      assert.notEqual(await page.locator('#windowLabel').textContent(),chosenWindow);
      await page.locator('#countries-none').click();
      for(const code of ['USA','RUS','HKG'])await page.locator('input[data-country="'+code+'"]').check();
      assert.equal(await page.locator('#country-comparison path[data-country="HKG"]').count(),0);
      assert.ok(await page.locator('[data-country-status="HKG"]').evaluate(el=>el.classList.contains('warning')));
      assert.notEqual(await page.locator('#country-comparison path[data-country="USA"]').getAttribute('d'),await page.locator('#country-comparison path[data-country="RUS"]').getAttribute('d'));
      const usColor=await page.locator('#country-comparison path[data-country="USA"]').getAttribute('stroke');
      await page.locator('input[data-country="JPN"]').check();
      assert.equal(await page.locator('#country-comparison path[data-country="USA"]').getAttribute('stroke'),usColor);
      await page.locator('input[data-country="RUS"]').uncheck();
      assert.equal(await countryLine('USA').getAttribute('stroke'),usColor);
      await page.locator('input[data-country="RUS"]').check();
      const strokes=await page.locator('#country-comparison path[data-country]').evaluateAll(paths=>paths.map(p=>p.getAttribute('stroke')));
      assert.equal(new Set(strokes).size,strokes.length);
      await page.locator('#comparison-basis').selectOption('raw');
      assert.equal(await page.locator('#country-comparison path[data-country="HKG"]').count(),1);
      assert.notEqual(await page.locator('#country-comparison path[data-country="HKG"]').getAttribute('d'),await page.locator('#country-comparison path[data-country="USA"]').getAttribute('d'));
      await page.locator('#comparison-basis').selectOption('svu');
      await page.locator('#countries-none').click();
      for(const code of ['CHN','USA'])await page.locator('input[data-country="'+code+'"]').check();
      await page.locator('#country-search').fill('JPN');
      await page.locator('input[data-country="JPN"]').check();
      assert.equal(await page.locator('svg[data-comparison-basis="svu"] path[data-country]').count(),3);
      await page.locator('input[data-country="JPN"]').uncheck();
      assert.equal(await page.locator('svg[data-comparison-basis="svu"] path[data-country]').count(),2);
      await page.locator('#country-search').fill('');
      await page.locator('#countries-none').click();
      assert.equal(await page.locator('#country-comparison svg').count(),0);
      for(const code of ['CHN','USA'])await page.locator('input[data-country="'+code+'"]').check();
      await page.locator('#language').click();
      assert.equal(await page.locator('#annual-title').textContent(),'Labour and earnings by country');
      assert.equal(await page.locator('#title').textContent(),'United States monthly tracker');
      assert.ok(!/[\u3400-\u9fff]/u.test(await page.locator('body').innerText()),'Chinese text in English view');
      await page.locator('#dataset').selectOption('monthly');
      await page.locator('[data-years="5"]').click();
      assert.ok(await page.locator('#rows tr').count()>0);
      await page.locator('#dataset').selectOption('annual');
      await page.locator('#annual-country-select').selectOption('CHN');
      await page.locator('#annual-metric-select').selectOption('hourly');
      assert.equal(await page.locator('#annual-latest').textContent(),'—');
      assert.equal(await page.locator('#annual-rows tr').count(),0);
      await page.locator('#annual-metric-select').selectOption('monthly');
      assert.ok(await page.locator('#annual-rows tr').count()>0);
      assert.ok(await page.locator('#annual-benchmark strong').count()===2);
      await page.locator('#annual-benchmark svg').focus();
      await page.keyboard.press('ArrowRight');
      assert.ok(await page.locator('#annual-benchmark .chart-tip').isVisible());
      await page.locator('#none').click();
      assert.equal(await page.locator('#annual-benchmark svg').isVisible(),false);
      await page.locator('#all').click();
      assert.equal(await page.locator('#annual-benchmark svg').isVisible(),true);
      await page.locator('#annual-country-select').selectOption('USA');
      const fixedAmount=await page.locator('#annual-benchmark strong').first().textContent();
      await page.locator('[data-years="3"]').click();
      assert.equal(await page.locator('#annual-benchmark strong').first().textContent(),fixedAmount);
      assert.ok(await page.locator('#annual-rows tr').count()<=3);
      await page.locator('#reset').click();
      // Exercise every country's default survey, including missing indicators.
      const countries=await page.locator('#annual-country-select option').evaluateAll(os=>os.map(o=>o.value));
      for(const country of countries){
        await page.locator('#annual-country-select').selectOption(country);
        // Coverage checks explicitly request full history; country changes now
        // correctly preserve the user's previous (possibly empty) window.
        await page.locator('#allHistory').click();
        const available=await page.locator('#annual-survey-select option').count();
        assert.equal(await page.locator('#annual-rows tr').count()>0,available>0);
      }
      await page.locator('#annual-country-select').selectOption('USA');
      await page.locator('#annual-metric-select').selectOption('monthly');
      assert.ok(await page.locator('#annual-rows tr').count()>0);
      await page.locator('#language').click();
      assert.equal(await page.locator('#annual-title').textContent(),'各国劳动与收入');
      assert.ok(!(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth)),'Horizontal page overflow');
      await page.screenshot({path:path.join(evidence,'labor-benchmarks-'+width+'.png'),fullPage:true});
      const target=await page.locator('#home').getAttribute('href');
      assert.equal(target,simulated?'./svu_daily.html':'./index.html');
      await page.locator('#home').click();
      await page.waitForSelector('#chart svg');
      await page.locator('[data-i18n="laborLink"]').waitFor({state:'visible'});
      assert.equal(await page.locator('html').getAttribute('lang'),'zh-CN');
      await page.locator('[data-i18n="laborLink"]').click();
      await page.locator('#country-comparison svg').waitFor({state:'visible'});
      for(const module of ['currency','energy','monetary_hedge','equity_index']){
        await page.locator('#nav-'+module).click();
        await page.locator('#laborLink').waitFor({state:'visible'});
        await page.locator('#laborLink').click();
        await page.locator('#country-comparison svg').waitFor({state:'visible'});
      }
      await page.goto(pathToFileURL(path.resolve(path.dirname(file),target)).href);
      await page.locator('[data-i18n="laborLink"]').waitFor({state:'visible'});
      await page.locator('[data-i18n="laborLink"]').click();
      await page.locator('#country-comparison svg').waitFor({state:'visible'});
      if(width<=800)await page.click('#toggleControls');
      assert.equal(await page.locator('#dataset').isVisible(),true);
      await page.addInitScript(()=>Object.defineProperty(window,'localStorage',{
        get(){throw new DOMException('Storage disabled','SecurityError')}
      }));
      await page.reload();
      assert.equal(await page.locator('html').getAttribute('lang'),'en');
      // Independent labour downloads must work before the first market publication.
      await page.evaluate(()=>{
        DATA.benchmarks={available:false};
        for(const group of DATA.ilo.series)for(const row of group.rows)row.conversion=null;
        render();
      });
      assert.equal(await page.locator('#comparison-basis').inputValue(),'raw');
      assert.equal(await page.locator('#comparison-basis option').count(),1);
      assert.equal(await page.locator('#country-comparison svg path[data-country]').count(),2);
      assert.match(await page.locator('#missing-basket').textContent(),/No usable published/);
      assert.ok(await page.locator('[data-series="svu"]').isDisabled());
      await page.click('#language');
      assert.match(await page.locator('#missing-basket').textContent(),/暂无可用/);
      assert.equal(await page.locator('#annual-title').textContent(),'各国劳动与收入');
      assert.deepEqual(errors,[]);
      await page.close();
    }
    console.log('Country selection, missing data, bilingual desktop/mobile layout and console checks passed');
  } finally {await browser.close()}
})().catch(e=>{console.error(e);process.exit(1)});
