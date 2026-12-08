import {request, setText, tableRows} from './http.js';

export async function refreshMedium() {
  const medium = await request('/medium');
  setText('written', `${(medium.bytes_written / 1024).toFixed(1)} KiB`);
  setText('frames', `${medium.frames_written} 帧 · ${medium.segments} 个保留片段`);
  setText('medium', medium.writable ? `每片上限 ${medium.segment_budget / 1024} KiB` : '留证介质不可写');
}

export async function refreshEvidence() {
  const result = await request('/evidence?limit=8');
  tableRows('evidence', result.frames.reverse().map(row => [row.frame, row.probe, row.sequence, row.revision, row.samples.length]), 5,
    '保留片段中暂无留证');
}
