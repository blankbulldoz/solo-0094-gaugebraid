import {byId, request, setText, tableRows} from './http.js';

const form = byId('retention');
let expected;
let saving = false;

function formatKib(value) {
  return `${(value / 1024).toFixed(1)} KiB`;
}

export async function refreshMedium() {
  const medium = await request('/medium');
  expected = medium.retention_revision;
  if (!saving) form.elements.kib.value = medium.retention_budget / 1024;
  setText('written', `${formatKib(medium.bytes_written)} 累计`);
  setText('frames', `${medium.frames_written} 帧 · ${medium.segments} 个保留片段`);
  if (!medium.writable) {
    setText('medium', '留证介质不可写');
    return;
  }
  const range = medium.first_retained_frame === null
    ? '尚无留证帧'
    : `可读帧 #${medium.first_retained_frame}–#${medium.frames_written} · 已轮出至 #${medium.frames_evicted}`;
  setText('medium', `保留上限 ${formatKib(medium.retention_budget)} · 实际占用 ${formatKib(medium.bytes_retained)} · ${range}`);
}

export async function refreshEvidence() {
  const result = await request('/evidence?limit=8');
  tableRows('evidence', result.frames.reverse().map(row => [row.frame, row.probe, row.sequence, row.revision, row.samples.length]), 5,
    '保留片段中暂无留证');
}

form.addEventListener('submit', async event => {
  event.preventDefault();
  if (saving) return;
  saving = true;
  form.querySelector('button').disabled = true;
  try {
    const result = await request('/medium/retention', {expected, kib: form.elements.kib.valueAsNumber});
    expected = result.retention_revision;
    setText('retention-note', `保留量已调整为 ${result.retention_budget / 1024} KiB，实际占用 ${formatKib(result.bytes_retained)}`);
    await refreshMedium();
    await refreshEvidence();
  } catch (error) {
    setText('retention-note', error.message);
  } finally {
    saving = false;
    form.querySelector('button').disabled = false;
  }
});
