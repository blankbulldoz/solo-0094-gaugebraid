import {byId, request, setText, tableRows} from './http.js';
import {drawLive} from './overview.js';
import {drawWindow, drawWindows} from './plot.js';
import {attachOperations, showProfile} from './operations.js';
import {refreshMedium, refreshEvidence} from './evidence.js';
import {attachReconcile, populateReconcile} from './reconcile.js';

let windows;
let selectionVersion = 0;
let running = false;

async function probeView() {
  const name = byId('probe').value;
  if (!name) return;
  const version = ++selectionVersion;
  const result = await request(`/probes/${encodeURIComponent(name)}`);
  if (version !== selectionVersion) return;
  windows = result;
  drawWindows(result);
}

function connection(error) {
  byId('connection').toggleAttribute('data-down', Boolean(error));
  setText('connection', error ? `观测请求失败 · ${error.message}` : '● 在线');
}

async function refresh() {
  if (running) return;
  running = true;
  try {
    const state = await request('/live');
    drawLive(state);
    showProfile(state.edition, state.history.length > 1);
    populateReconcile(state.probes);
    connection();
    await Promise.all([probeView(), refreshMedium()]);
  } catch (error) {
    connection(error);
  } finally {
    running = false;
  }
}

attachOperations(refresh);
attachReconcile();
byId('probe').addEventListener('change', () => probeView().catch(connection));
for (const control of ['window', 'operation']) byId(control).addEventListener('change', () => drawWindow(windows));
byId('reload').addEventListener('click', refresh);
byId('fetch-evidence').addEventListener('click', () => refreshEvidence().catch(connection));
tableRows('evidence', [], 5, '点击读取留证，查看目前保留的帧');
refresh();
setInterval(refresh, 1600);
