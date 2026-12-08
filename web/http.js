export const modes = {quiet: '关闭留证', bundle: '合批留证', forensic: '分段留证'};
export const byId = id => document.getElementById(id);
export const setText = (id, text) => { byId(id).textContent = text; };

export async function request(path, data) {
  const options = {signal: AbortSignal.timeout(5000)};
  if (data !== undefined) {
    options.method = 'POST';
    options.headers = {'Content-Type': 'application/json'};
    options.body = JSON.stringify(data);
  }
  const response = await fetch(`/pulse/v1${path}`, options);
  const result = await response.json();
  if (!response.ok) throw new Error(result.detail || `请求返回 ${response.status}`);
  return result;
}

export function tableRows(id, rows, width, empty) {
  const target = byId(id);
  if (rows.length === 0) {
    const tr = document.createElement('tr');
    const td = tr.insertCell();
    td.colSpan = width;
    td.textContent = empty;
    target.replaceChildren(tr);
    return;
  }
  target.replaceChildren(...rows.map(row => {
    const tr = document.createElement('tr');
    for (const value of row) tr.insertCell().textContent = value;
    return tr;
  }));
}
