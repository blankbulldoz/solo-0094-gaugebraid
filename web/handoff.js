import {byId, request, setText, tableRows} from './http.js';

const verdicts = {accepted: '已接纳', conflict: '同序异内容', unknown: '证据不足',
                  awaited: '待接纳', ahead: '序号跳跃'};
const basis = {receipt: '最近回执', receipt_conflict: '最近回执', retained_frame: '原始留证帧',
               retained_conflict: '原始留证帧', frame_rotated: '留证已轮出',
               no_raw_frame: '没有原始帧', out_of_scope: '超出已知范围',
               frame_unreadable: '原始帧不可读', not_observed: '没有记录',
               awaited: '等待下一笔', ahead: '尚未到达'};

export function attachHandoff() {
  const form = byId('handoff');
  form.addEventListener('submit', async event => {
    event.preventDefault();
    let samples;
    try {
      samples = JSON.parse(form.elements.samples.value);
    } catch {
      setText('handoff-note', '样本须为 JSON 数组');
      return;
    }
    const probe = form.elements.probe.value.trim();
    const sequence = form.elements.sequence.valueAsNumber;
    const button = form.querySelector('button');
    button.disabled = true;
    try {
      const body = await request(`/probes/${encodeURIComponent(probe)}/handoff`,
                                 {sequence, samples});
      show(body);
    } catch (error) {
      setText('handoff-note', error.message);
      tableRows('handoff-result', [], 5, '核验未完成');
    } finally {
      button.disabled = false;
    }
  });
}

function show(body) {
  const evidence = body.evidence;
  setText('handoff-note', `${body.probe} #${body.sequence} · ${verdicts[body.verdict] || body.verdict}`);
  const retained = evidence.retained_frames ? `帧 ${evidence.retained_frames[0]}–${evidence.retained_frames[1]}` : '无';
  const known = evidence.known_sequences ? `序号 ${evidence.known_sequences[0]}–${evidence.known_sequences[1]}` : '无';
  tableRows('handoff-result', [[verdicts[body.verdict] || body.verdict,
    basis[body.basis] || body.basis, body.next_sequence,
    evidence.frame === null ? (evidence.state === 'never_written' ? '未留证' : '—') : `#${evidence.frame} · ${evidence.state}`,
    retained + ' · ' + known]], 5, '暂无核验');
  byId('handoff-result').firstChild.dataset.verdict = body.verdict;
}
