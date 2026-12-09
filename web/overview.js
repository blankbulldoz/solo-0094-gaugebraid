import {byId, modes, setText, tableRows} from './http.js';

const actions = {startup: '启动', publish: '发布', restore: '复原'};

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
    item.textContent = `代次 ${row.revision} · ${actions[row.action]} · ${modes[row.profile.mode]}`;
    return item;
  }));
  drawCutovers(state.cutovers || []);
}

function drawCutovers(rows) {
  const target = byId('cutovers');
  if (!rows.length) {
    const tr = document.createElement('tr');
    const td = tr.insertCell();
    td.colSpan = 8;
    td.textContent = '本进程尚未发生实际策略切换';
    target.replaceChildren(tr);
    return;
  }
  target.replaceChildren(...rows.map(row => {
    const tr = document.createElement('tr');
    const stateCell = document.createElement('td');
    if (row.state === 'draining') {
      const badge = document.createElement('span');
      badge.className = 'cutover-badge draining';
      badge.textContent = `排空中（剩余 ${row.remaining}）`;
      stateCell.append(badge);
    } else {
      const badge = document.createElement('span');
      badge.className = 'cutover-badge settled';
      badge.textContent = '已确定';
      stateCell.append(badge);
    }
    const values = [
      `代次 ${row.revision}`,
      actions[row.action] || row.action,
      `${modes[row.from_mode] || row.from_mode} → ${modes[row.mode] || row.mode}`,
      null,
      `${row.old_inflight} / ${row.remaining}`,
      `${row.finished} / ${row.failed}`,
      row.last_old_frame === null ? '无写证（空边界）' : `#${row.last_old_frame}`,
      row.state === 'settled' ? `已确定 ${row.settled_age_ms} ms 前` : '—'
    ];
    for (const value of values) {
      if (value === null) { tr.append(stateCell); continue; }
      tr.insertCell().textContent = value;
    }
    tr.title = row.state === 'settled'
      ? `旧代次 ${row.from_revision} 的在途接单全部结束，最终帧边界 ${row.last_old_frame === null ? '为空' : '#' + row.last_old_frame}，此后不会再出现旧档位留证帧`
      : `旧代次 ${row.from_revision} 仍有 ${row.remaining} 笔在途，完成前最终帧边界尚未确定`;
    return tr;
  }));
}
