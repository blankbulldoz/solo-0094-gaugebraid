import {byId, request, setText, tableRows} from './http.js';

const form = byId('reconcile-form');
const COMBINED_LABELS = {
  sealed: '可核对 · 已封',
  sealed_empty: '已封空窗',
  open: '仍在打开',
  evicted: '已淘汰 · 无法核对',
};
const SIDE_LABELS = {sealed: '已封', open: '打开中', evicted: '已淘汰'};

function operationSummary(side) {
  if (side.state === 'evicted') return '—';
  if (!side.observed) return '空窗（未观测）';
  const names = {read: '读', write: '写', flush: '刷'};
  return Object.entries(side.operations)
    .map(([name, dist]) => `${names[name] ?? name} ${dist.samples}`)
    .join(' / ') || '空窗（未观测）';
}

function sideLabel(side) {
  const base = SIDE_LABELS[side.state] ?? side.state;
  return side.state === 'evicted' ? base : `${base}${side.observed ? ' · 有分布' : ' · 空'}`;
}

export function populateReconcile(probes) {
  const fields = [form.elements.left, form.elements.right];
  if (fields[0].options.length) return;
  for (const select of fields) {
    select.replaceChildren(...probes.map(name => new Option(name, name)));
  }
  if (probes.length > 1) fields[1].selectedIndex = 1;
}

export function attachReconcile() {
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const left = form.elements.left.value;
    const right = form.elements.right.value;
    const start = form.elements.start.valueAsNumber;
    const span = form.elements.span.valueAsNumber;
    setText('reconcile-status', '核对中…');
    try {
      const report = await request(
        `/reconcile?left=${encodeURIComponent(left)}&right=${encodeURIComponent(right)}`
        + `&start=${start}&span=${span}`);
      const counts = report.windows.reduce((acc, row) => {
        acc[row.combined] = (acc[row.combined] ?? 0) + 1;
        return acc;
      }, {});
      const summary = Object.entries(counts)
        .map(([state, count]) => `${COMBINED_LABELS[state] ?? state} ${count}`).join(' · ');
      setText('reconcile-status',
        `服务时点 ${report.served_ns} · 区间 [${report.start}, ${report.end}) · ${summary}`);
      tableRows('reconcile-rows', report.windows.map(row => [
        `[${row.start}, ${row.end})`,
        COMBINED_LABELS[row.combined] ?? row.combined,
        sideLabel(row.sides[0]),
        sideLabel(row.sides[1]),
        `${operationSummary(row.sides[0])} ｜ ${operationSummary(row.sides[1])}`,
      ]), 5, '该区间暂无拍窗数据');
    } catch (error) {
      setText('reconcile-status', `核对失败 · ${error.message}`);
    }
  });
}
