import {byId, modes, setText, tableRows} from './http.js';

export function drawLive(state) {
  const runtime = state.process;
  const stats = runtime.linux;
  const edition = state.edition;
  setText('identity', `进程 ${runtime.pid} · 实例 ${runtime.instance.slice(0, 12)}`);
  setText('revision', edition.revision);
  setText('current-mode', modes[edition.profile.mode]);
  setText('inflight', state.active.length);
  setText('admission', `接纳上限 ${edition.profile.max_inflight} 批`);
  setText('rss', stats.available ? `${(stats.rss_bytes / 1048576).toFixed(1)} MiB` : '–');
  setText('sysio', stats.available ? `写系统调用 ${stats.io.syscw.toLocaleString()}` : 'Linux 采样不可用');
  const select = byId('probe');
  if (select.options.length === 0) select.replaceChildren(...state.probes.map(name => new Option(name, name)));
  tableRows('active', state.active.map(row => [row.probe, row.sequence, row.revision, `${(row.age_us / 1000).toFixed(1)} ms`]), 4, '当前没有在途批段');
  byId('recent-editions').replaceChildren(...state.history.slice(0, 3).map(row => {
    const item = document.createElement('li');
    const actions = {startup: '启动', publish: '发布', restore: '复原'};
    item.textContent = `代次 ${row.revision} · ${actions[row.action]} · ${modes[row.profile.mode]}`;
    return item;
  }));
}
