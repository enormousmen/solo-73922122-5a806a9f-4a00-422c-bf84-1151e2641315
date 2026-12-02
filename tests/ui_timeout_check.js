/* 等锁超时的前端链路验证（jsdom）：真实页面 + 真实 app.js + 真实后端。
 *
 * 覆盖：
 *   1. 事务卡片的修改表单上有「最长等锁秒数」输入框；填写后排队，等待框显示截止时间；
 *   2. 到期后（页面轮询 + 后端后台计时）卡片恢复「进行中」，队列清空，日志出现超时事件与截止时间；
 *   3. 留空时不设超时，等待不会到期；
 *   4. 诊断面板：环内等待超时后，确认旧建议被拒，横幅提示「环内等待已超时…重新诊断」。
 *
 * 运行：NODE_PATH=<jsdom node_modules> node tests/ui_timeout_check.js http://127.0.0.1:8000
 */

const BASE = process.argv[2] || 'http://127.0.0.1:8000';

async function main() {
  let JSDOM;
  try { ({ JSDOM } = require('jsdom')); } catch (e) {
    console.error('未找到 jsdom：请先 npm install jsdom 并用 NODE_PATH 指向其 node_modules。');
    process.exit(2);
  }
  const failures = [];
  let checks = 0;
  const check = (c, label) => { checks++; console.log(`  [${c ? 'PASS' : 'FAIL'}] ${label}`); if (!c) failures.push(label); };
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  async function waitFor(pred, timeout, label) {
    const t0 = Date.now();
    while (Date.now() - t0 < timeout) {
      let v; try { v = await pred(); } catch (_) { v = false; }
      if (v) return true;
      await sleep(100);
    }
    console.log(`  [FAIL] 等待超时：${label}`);
    failures.push('timeout ' + label);
    return false;
  }
  const req = (method, path, body) => fetch(BASE + path, {
    method,
    headers: body ? { 'Content-Type': 'application/json' } : {},
    body: body ? JSON.stringify(body) : undefined,
  }).then(async (r) => ({ status: r.status, json: await r.json().catch(() => null) }));
  const apiState = async () => (await req('GET', '/api/state')).json.state;
  const apiTx = async (tid) => (await apiState()).transactions.find((t) => t.id === tid);
  const apiRow = async (rid) => (await apiState()).rows.find((r) => r.row_id === rid);

  async function boot(dom, opts) {
    const { window } = dom;
    window.confirm = () => true;
    window.alert = () => {};
    window.CSS = window.CSS || {};
    window.CSS.escape = window.CSS.escape || ((s) => String(s).replace(/[^a-zA-Z0-9_-]/g, '\\$&'));
    window.fetch = (p, opts2) => fetch(new URL(p, BASE + '/').toString(), opts2);
    if (opts && opts.poll === false) {
      // 关闭轮询：用于复现“页面未刷新时用户点了旧诊断的确认”。
      window.setInterval = () => 0;
    }
    window.eval(await (await fetch(BASE + '/static/app.js')).text());
    window.document.dispatchEvent(new window.Event('DOMContentLoaded'));
    return window.document;
  }

  // ---------------- 1) 填了超时：等待框显示截止时间，到期恢复 ----------------
  await req('POST', '/api/reset');
  await req('POST', '/api/transactions', {});              // T1
  await req('POST', '/api/transactions', {});              // T2
  await req('POST', '/api/transactions/T1/modify', { row_id: 'R1', delta: 10 });

  const html = await (await fetch(BASE + '/')).text();
  const dom = new JSDOM(html, { url: BASE + '/', runScripts: 'outside-only' });
  const doc = await boot(dom);
  const window = dom.window;
  const card = (id) => doc.querySelector(`.tx-card[data-tx-card="${id}"]`);

  await waitFor(() => card('T2') && card('T2').querySelector('form.modify-form'), 6000, 'T2 表单渲染');
  const form = card('T2').querySelector('form.modify-form');
  check(!!form.elements.wait_seconds, '修改表单有「最长等锁秒数」输入框');
  check(form.elements.wait_seconds.placeholder.includes('留空'), '输入框提示留空则一直等');

  form.elements.row_id.value = 'R1';
  form.elements.delta.value = '-2';
  form.elements.wait_seconds.value = '0.6';
  form.dispatchEvent(new window.Event('submit', { bubbles: true, cancelable: true }));

  await waitFor(() => {
    const w = card('T2') && card('T2').querySelector('.wait-box');
    return w && w.textContent.includes('截止');
  }, 6000, '等待框显示截止时间');
  const waitBox = card('T2').querySelector('.wait-box');
  check(waitBox.textContent.includes('最长等'), '等待框显示最长等锁秒数');
  check(waitBox.textContent.includes('截止'), '等待框显示本次等待的截止时间');
  let t2 = await apiTx('T2');
  check(t2.status === 'waiting' && !!t2.pending.deadline_wall, '服务端 T2 等待中且带截止时间');

  // 到期：只靠页面轮询（1.2s）+ 后端后台计时，无需任何点击
  await waitFor(() => {
    const c = card('T2');
    return c && !c.querySelector('.wait-box') && c.querySelector('form.modify-form');
  }, 8000, '到期后 T2 卡片恢复可编辑');
  t2 = await apiTx('T2');
  check(t2.status === 'active' && t2.pending === null, '到期后 T2 恢复进行中');
  check((await apiRow('R1')).queue.length === 0, 'R1 队列已清空');
  const logText = doc.querySelector('#event-log').textContent;
  check(logText.includes('超时') && logText.includes('截止') && logText.includes('T2'),
    '刷新后事件日志可见超时请求及其截止时间');

  // 超时后原事务继续可用：卡片能再次提交
  check(!!card('T2').querySelector('button[data-act="commit"]'), '超时后 T2 仍有提交按钮');
  card('T2').querySelector('button[data-act="commit"]').click();
  await waitFor(async () => (await apiTx('T2')).status === 'committed', 6000, 'T2 提交成功');
  check((await apiTx('T2')).status === 'committed', '超时后事务可正常提交');

  // ---------------- 2) 留空：照常排队，不会到期 ----------------
  await req('POST', '/api/reset');
  await req('POST', '/api/transactions', {});              // T1
  await req('POST', '/api/transactions', {});              // T2
  await req('POST', '/api/transactions/T1/modify', { row_id: 'R1', delta: 10 });
  await req('POST', '/api/transactions/T2/modify', { row_id: 'R1', delta: -1 });  // 空 = 不设超时
  await sleep(1500);
  t2 = await apiTx('T2');
  check(t2.status === 'waiting', '留空等锁秒数时 1.5 秒后仍在排队（不会到期）');
  check(!t2.pending.deadline_wall, '留空时等待请求没有截止时间');

  // ---------------- 3) 环内等待超时后确认旧建议 -> 提示重新诊断 ----------------
  // 构造环：T1 持 R1 等 R2（2.5 秒截止），T2 持 R2 等 R1。
  await req('POST', '/api/reset');
  await req('POST', '/api/transactions', {});              // T1
  await req('POST', '/api/transactions', {});              // T2
  await req('POST', '/api/transactions/T1/modify', { row_id: 'R1', delta: 10 });
  await req('POST', '/api/transactions/T2/modify', { row_id: 'R2', delta: 5 });
  await req('POST', '/api/transactions/T1/modify', { row_id: 'R2', delta: -2, wait_seconds: 2.5 });
  await req('POST', '/api/transactions/T2/modify', { row_id: 'R1', delta: -3 });

  // 关掉页面轮询，模拟“用户停留在旧诊断界面、直到环内等待已超时才点确认”：
  // 此时页面上的确认按钮还在，服务端必须复核并拒绝，前端横幅提示重新诊断。
  const dom2 = new JSDOM(html, { url: BASE + '/', runScripts: 'outside-only' });
  const doc2 = await boot(dom2, { poll: false });
  const card2 = (id) => doc2.querySelector(`.tx-card[data-tx-card="${id}"]`);
  await waitFor(() => card2('T2') && card2('T2').querySelector('.wait-box'), 6000, '无轮询页面渲染 T2 等待卡');
  doc2.querySelector('#btn-rediagnose').click();
  await waitFor(() => {
    const c = doc2.querySelector('#diagnosis .cycle-card');
    return c && c.querySelector('button[data-act="confirm"]');
  }, 4000, '无轮询页面诊断出环卡与确认按钮');
  const confirmBtn = doc2.querySelector('#diagnosis .cycle-card button[data-act="confirm"]');
  check(!!confirmBtn, '诊断卡提供确认按钮');

  // 直接查询服务端（不经页面）直到环内 T1 的等待到期
  await waitFor(async () => {
    const t1 = await apiTx('T1');
    return t1.status === 'active' && t1.pending === null;
  }, 6000, '环内 T1 等待到期');

  confirmBtn.click();  // 用旧快照确认
  await waitFor(() => {
    const b = doc2.querySelector('#diag-banner');
    return b && b.textContent.includes('超时');
  }, 6000, '确认后横幅提示环内等待超时');
  const banner = doc2.querySelector('#diag-banner').textContent;
  check(banner.includes('重新诊断'), '横幅提示重新诊断');
  check(banner.includes('环内等待已超时'), '横幅明确是环内等待超时');
  const st = await apiState();
  check(st.inventory.R1 === 100 && st.inventory.R2 === 80, '确认被拒后公共库存原样');
  check(st.transactions.find((t) => t.id === 'T2').status === 'waiting',
    '确认被拒未回滚 T2（仍在等待 R1，R1 锁由 T1 持有）');

  console.log(`\njsdom 等锁超时验证完成：${checks} 项检查，失败 ${failures.length} 项`);
  if (failures.length) { console.log('失败：' + failures.join('；')); process.exit(1); }
  console.log('RESULT: UI TIMEOUT CHECKS PASSED ✅');
  process.exit(0);
}
main().catch((e) => { console.error(e); process.exit(1); });
