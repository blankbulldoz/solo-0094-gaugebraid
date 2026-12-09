import {byId, request, setText, tableRows} from './http.js';

const positionLabel = {before: '前置', slow: '慢点', after: '后置'};
const gapLabel = {
  quiet: 'quiet 无采样',
  rotated: '留证片已轮出',
  boundary: '提交边界',
  read_budget: '读取预算截断',
  lineage_pruned: '账目证据不足',
};

export function attachContext() {
  const form = byId('context-form');
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const data = new FormData(form);
    const probe = encodeURIComponent(data.get('probe'));
    const query = new URLSearchParams({
      sequence: data.get('sequence'),
      index: data.get('index'),
      before: data.get('before'),
      after: data.get('after'),
    });
    setText('context-status', '正在查阅原始留证…');
    byId('context-gaps').replaceChildren();
    try {
      const result = await request(`/probes/${probe}/context?${query}`);
      tableRows('context-rows', result.samples.map(row => [
        positionLabel[row.position] || row.position,
        row.sequence, row.index, row.frame, row.tick, row.operation, row.micros,
      ]), 7, '没有可显示的原始样本');
      const notes = [];
      for (const item of result.gaps) {
        notes.push(`${gapLabel[item.gap] || item.gap}：缺 ${item.missing} 条（${item.reason}）`);
      }
      notes.push(`读取 ${result.read.bytes} / ${result.read.budget_bytes} 字节 · ${result.read.frames_read} 帧 · ${result.read.segments_read} 片 · 上限 ${result.limits.max_samples_per_slow} 条`);
      byId('context-gaps').replaceChildren(...notes.map(text => {
        const li = document.createElement('li');
        li.textContent = text;
        return li;
      }));
      setText('context-status', `慢点 批段 ${result.slow.sequence} 下标 ${result.slow.index} · 帧 ${result.slow.frame}`);
    } catch (error) {
      tableRows('context-rows', [], 7, '本次查阅没有返回原始样本');
      setText('context-status', `查阅失败：${error.message}`);
    }
  });
  tableRows('context-rows', [], 7, '输入慢操作身份后查阅原始上下文');
}
