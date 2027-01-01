// Reports must work offline, including file URLs with storage disabled.
let language = 'en';
try {
  if (localStorage.getItem('svu-language') === 'zh') language = 'zh';
} catch { /* Use the default for this page. */ }
document.documentElement.lang = language === 'en' ? 'en' : 'zh-CN';

function bindLanguage(renderPage) {
  const button = document.getElementById('language');
  const controls = document.querySelector('.layout > .controls');
  const toggle = document.createElement('button');
  const compact = matchMedia('(max-width: 800px)');
  controls.id = 'reportControls';
  toggle.type = 'button';
  toggle.id = 'toggleControls';
  toggle.setAttribute('aria-controls', controls.id);
  toggle.style.cssText = 'width:100%;padding:10px;margin-bottom:10px;position:sticky;top:0;z-index:5';
  controls.parentElement.before(toggle);
  let expanded = false;
  function updateControls() {
    toggle.hidden = !compact.matches;
    controls.hidden = compact.matches && !expanded;
    toggle.setAttribute('aria-expanded', String(!controls.hidden));
    toggle.textContent = language === 'en'
      ? (expanded ? 'Hide chart controls −' : 'Show chart controls +')
      : (expanded ? '收起图表设置 −' : '展开图表设置 +');
  }
  toggle.addEventListener('click', () => {
    expanded = !expanded;
    updateControls();
    if (!expanded) toggle.scrollIntoView({block: 'nearest'});
  });
  compact.addEventListener('change', updateControls);
  function update() {
    document.documentElement.lang = language === 'en' ? 'en' : 'zh-CN';
    button.textContent = language === 'en' ? 'ZH' : 'EN';
    button.setAttribute('aria-label', language === 'en' ? 'Switch to Chinese' : '切换到英文');
    const simulation = document.getElementById('simulation');
    if (simulation) simulation.textContent = language === 'en'
      ? 'SIMULATED · All values are fictional examples for offline exploration.'
      : '模拟数据 · 全部数值均为虚构示例，仅供离线体验。';
    updateControls();
    renderPage();
  }
  button.addEventListener('click', () => {
    language = language === 'en' ? 'zh' : 'en';
    try { localStorage.setItem('svu-language', language); } catch { /* In-memory switching still works. */ }
    update();
  });
  update();
}

function showBasketRevision() {
  const revision = DATA.basket_revision;
  const note = document.getElementById('basketRevision');
  note.hidden = !revision?.id;
  if (!revision?.id) return;
  const simulated = DATA.source_kind === 'SIMULATED';
  const label = language === 'en'
    ? (simulated ? 'Simulated observations only' : 'Actual observations only')
    : (simulated ? '仅使用模拟数据' : '仅使用真实报价');
  note.textContent = revision.id + ' · ' + label
    + (language === 'en' ? ' · No live quotes' : ' · 非实时行情');
  const removed = revision.removed_members || [];
  note.title = (language === 'en' ? 'Independently recalculated history' : '独立重算历史数据')
    + (removed.length ? (language === 'en' ? ' · Removed ' : ' · 已移除 ') + removed.join(', ') : '');
}
