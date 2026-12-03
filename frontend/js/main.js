// Whiteboard page: connects the board, the canvas, the tools and the node.
import { applyCommitted, board, loadSnapshot, settle } from './board.js';
import * as connection from './connection.js';
import { requestRender, resizeCanvas } from './render.js';
import * as sidebar from './sidebar.js';
import { boardId, me, saveUser, ui } from './state.js';
import { setTool } from './tools.js';
import { $ } from './util.js';

board.send = connection.send;
board.onPending = () => sidebar.setPending(board.pending.size);
board.tooLarge = () => sidebar.showBanner('That change is too large to send', 4000);
board.onChange = () => {
  if (ui.selectedId && !board.objects.has(ui.selectedId)) ui.selectedId = null;
  requestRender();
};

connection.onState((text, cls, lost) => {
  sidebar.setConnState(text, cls);
  if (lost) sidebar.showBanner('Lost connection to node - trying the next node…');
});

connection.onMessage((msg) => {
  switch (msg.t) {
    case 'welcome':
      loadSnapshot(msg.objects);
      sidebar.showWelcome(msg);
      sidebar.hideBanner();
      break;
    case 'applied':
      applyCommitted(msg.op);
      sidebar.showApplied(msg.index);
      break;
    case 'ack':
      settle(msg.op_id, true);
      if (msg.latency_ms != null) sidebar.showLatency(msg.latency_ms);
      break;
    case 'nack':
      settle(msg.op_id, false);
      sidebar.showBanner('Operation rejected: ' + msg.reason, 4000);
      break;
    case 'status':
      sidebar.renderStatus(msg);
      break;
    case 'presence':
      sidebar.renderUsers(msg.users);
      break;
    case 'cursor':
      if (msg.user !== me.id) {
        ui.remoteCursors.set(msg.user, { x: msg.x, y: msg.y, name: msg.name, color: msg.color, ts: Date.now() });
        requestRender();
      }
      break;
  }
});

$('myName').value = me.name;
$('myColor').style.background = me.color;
$('boardName').textContent = boardId;
$('myName').addEventListener('change', () => {
  me.name = $('myName').value.trim().slice(0, 40) || me.name;
  saveUser();
  connection.sayHello();      // the node answers with a fresh snapshot
});

window.addEventListener('resize', resizeCanvas);
setInterval(() => { if (ui.remoteCursors.size) requestRender(); }, 1000);     // lets stale cursors fade
resizeCanvas();
setTool('pen');
connection.start();
