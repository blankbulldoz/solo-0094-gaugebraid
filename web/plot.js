import {byId, setText} from './http.js';

function emptyPlot(message) {
  const label = document.createElement('p');
  label.textContent = message;
  byId('plot').replaceChildren(label);
  byId('plot').setAttribute('aria-label', message);
}

export function drawWindows(state) {
  setText('watermark', `封线 ${state.frontier} · 最早保留 ${state.earliest_retained}`);
  setText('receipt', state.last ? `最近接纳 #${state.last.sequence} · 代次 ${state.last.revision}` : '尚未接收批段');
  const selector = byId('window');
  const oldChoice = selector.dataset.probe === state.probe ? selector.value : '';
  const windows = [...state.windows].reverse();
  selector.replaceChildren(...windows.map(row => new Option(`[${row.start}, ${row.end})`, row.start)));
  selector.dataset.probe = state.probe;
  if (windows.some(row => String(row.start) === oldChoice)) selector.value = oldChoice;
  selector.disabled = windows.length === 0;
  drawWindow(state);
}

export function drawWindow(state) {
  const selected = state?.windows.find(row => String(row.start) === byId('window').value);
  const distribution = selected?.operations[byId('operation').value];
  setText('window-state', selected ? (selected.sealed ? '已封窗' : '开放中') : '');
  setText('distribution', distribution ? `${distribution.samples} 个样本 · ${distribution.min_us}–${distribution.max_us} µs` : '暂无统计');
  if (!distribution) {
    emptyPlot(selected ? '此拍窗未观测到该类操作' : '此探针尚未形成拍窗');
    return;
  }
  const plot = byId('plot');
  const group = document.createElement('div');
  group.className = 'histogram';
  const maximum = Math.max(...distribution.counts);
  const labels = [...state.upper_us.map(value => `≤${value}`), `>${state.upper_us.at(-1)}`];
  group.replaceChildren(...labels.map((label, index) => {
    const column = document.createElement('div');
    column.className = 'bar-column';
    const bar = document.createElement('span');
    const value = distribution.counts[index];
    bar.className = 'bar';
    bar.style.height = value > 0 ? `max(14px, ${100 * value / maximum}%)` : '0';
    bar.textContent = value || '';
    const title = document.createElement('span');
    title.textContent = label;
    column.title = `${label} µs · ${value} 个样本`;
    column.append(bar, title);
    return column;
  }));
  plot.setAttribute('aria-label', `延迟桶（微秒） ${labels.map((label, index) => `${label} 有 ${distribution.counts[index]} 个`).join('，')}`);
  plot.replaceChildren(group);
}
