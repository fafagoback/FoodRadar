// Price-history date formatting and table/chart ordering checks.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const t3 = '2026-10-20T01:03:44+08:00';
const t4 = '2026-10-20T23:13:43+08:00';

const appUi = fs.readFileSync('web/app-ui.js', 'utf8');
const appHistory = fs.readFileSync('web/app-history.js', 'utf8');
const start = appUi.indexOf('function formatBatchDate(');
assert.ok(start >= 0);
const open = appUi.indexOf('{', start);
let level = 0, end = open;
for (; end < appUi.length; end++) {
  if (appUi[end] === '{') level++;
  else if (appUi[end] === '}' && --level === 0) break;
}
assert.ok(end < appUi.length);
const ctx = vm.createContext({});
vm.runInContext(appUi.slice(start, end + 1), ctx);
assert.equal(ctx.formatBatchDate(t3), '2026/10/20 01:03');
assert.equal(ctx.formatBatchDate(t4), '2026/10/20 23:13');
assert.equal(ctx.formatBatchDate('20261020010344'), '2026/10/20 01:03');
assert.equal(ctx.formatBatchDate('2026-10-20T15:13:43Z'), '2026/10/20 23:13');
assert.ok(appHistory.includes('const rowsHtml = [...history].reverse().map(h =>'),
  'history table newest first');
assert.ok(appHistory.includes('const uniqueHistory = new Map()'),
  'table and graph share a deduplicated set');
assert.ok(appHistory.includes('const dayKey = value => formatBatchDate(value)'),
  'chart labels use formatted Taiwan dates');
console.log('Price history date formatting and table order: PASS');
