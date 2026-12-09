import {byId, request, setText, tableRows} from './http.js';

const stateText = {running: '进行中', halted: '已停写（等待关闭）', stopped: '已关闭', idle: '未开启'};
const reasonText = {
  completed: '等齐关闭', operator_cancel: '中途取消', medium_full: '候选介质满', candidate_io_error: '候选介质写入失败',
};
let currentSession = null;
let busy = false;

function rangesText(ranges) {
  if (!ranges.length) return '无缺口';
  return ranges.map(([start, end]) => (start === end ? `${start}` : `${start}–${end}`)).join('，');
}

async function call(path, body, note) {
  if (busy) return;
  busy = true;
  try {
    const result = await request(path, body);
    setText('observation-note', `${note}：场次 ${result.session} · ${reasonText[result.stop_reason] || result.stop_reason || '进行中'}`);
    await draw();
  } catch (error) {
    setText('observation-note', error.message);
  } finally {
    busy = false;
  }
}

export async function draw() {
  const report = await request('/observation');
  currentSession = report.session;
  const state = report.state || 'idle';
  setText('observation-summary', state === 'idle'
    ? '对正式接纳的批段按候选档位单独写证，不影响接单与正式留证'
    : `场次 ${report.session} · ${stateText[state] || state} · 候选档位 ${report.candidate_mode}`
      + ` · 候选帧 ${report.candidate_frames} · 同步 ${report.fsyncs} 次`
      + ` · 写证耗时 ${report.write_elapsed_ms} ms · ${reasonText[report.stop_reason] || ''}`);
  byId('observation-start').disabled = state === 'running';
  byId('observation-finish').disabled = state !== 'running';
  byId('observation-cancel').disabled = state !== 'running';
  const ledgers = report.probes ? Object.entries(report.probes) : [];
  tableRows('observation-ledgers', ledgers.map(([name, row]) => [
    name, row.attempted, row.completed, row.original_samples, rangesText(row.missing_ranges),
  ]), 5, '当前场次还没有进入对照的批段');
}

byId('observation-form').addEventListener('submit', event => {
  event.preventDefault();
  const form = event.target;
  call('/observation/start', {
    candidate_mode: form.elements.candidate_mode.value,
    budget_kib: form.elements.budget_kib.valueAsNumber,
  }, '对照已开启');
});
byId('observation-finish').addEventListener('click', () =>
  call('/observation/stop', {mode: 'finish'}, '对照已等齐关闭'));
byId('observation-cancel').addEventListener('click', () =>
  call('/observation/stop', {mode: 'cancel'}, '对照已中途取消'));
