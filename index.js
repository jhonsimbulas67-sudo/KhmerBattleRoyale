const { WebSocketServer } = require('ws');
const wss = new WebSocketServer({ port: process.env.PORT || 10000, maxPayload: 2048 });
let queue = [], timer = null, next = 1;
const send = (c, m) => c.readyState === 1 && c.send(JSON.stringify(m));
function launch() {
  clearTimeout(timer); timer = null;
  const room = queue.filter(c => c.readyState === 1); queue = [];
  const ids = room.map(c => c.id);
  for (const c of room) { c.room = room; send(c, { t: 'start', id: c.id, ids }); }
}
wss.on('connection', c => {
  c.id = next++; queue.push(c);
  timer ||= setTimeout(launch, 60000);
  for (const p of queue) send(p, { t: 'wait', n: queue.length });
  if (queue.length >= 10) launch();
  c.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || !c.room) return;
    m.from = c.id;
    for (const p of c.room) if (p !== c) send(p, m);
  });
  c.on('close', () => {
    queue = queue.filter(p => p !== c);
    for (const p of c.room || []) if (p !== c) send(p, { t: 'left', from: c.id });
  });
});
