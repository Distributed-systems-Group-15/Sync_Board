// The WebSocket to one node of the cluster, and moving to another node when it fails.
import { boardId, me } from './state.js';

const CONNECT_TIMEOUT = 3000;
const SILENCE_LIMIT = 5000;     // a node pushes its status every second

const conn = {
  onMessage: () => {},    // (message) from the node we are connected to
  onState: () => {},      // (text, cssClass, lost) for the sidebar and the banner
};

let ws = null;
let nodeUrls = [];        // http base URLs of the cluster members
let nodeIndex = 0;
let homeNode = null;      // id of the node that served this page
let connectedNode = null;
let lastMessageAt = 0;

export function onMessage(handler) { conn.onMessage = handler; }
export function onState(handler) { conn.onState = handler; }

export function send(message) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(message));
}

export function sayHello() {
  send({ t: 'hello', board: boardId, user: me.id, name: me.name, color: me.color });
}

function currentBase() {
  return nodeUrls.length ? nodeUrls[nodeIndex % nodeUrls.length] : location.origin;
}

/** Takes the member list from a "welcome" or "cluster" message. */
export function updateNodeList(info) {
  if (!info || !info.nodes || !info.nodes.length) return;
  const current = currentBase();
  // The node that served the page is reached through the address in the
  // address bar, which may differ from what it advertises (localhost, NAT).
  nodeUrls = info.nodes.map((n) => (n.id === homeNode ? location.origin : n.url));
  const index = nodeUrls.indexOf(current);
  if (index >= 0) nodeIndex = index;

  // Our node was removed from the cluster: it gets no more updates, move on.
  if (connectedNode && !info.nodes.some((n) => n.id === connectedNode)) dropAndMoveOn(ws, true);
}

function dropAndMoveOn(socket, wasOpen) {
  if (ws !== socket) return;
  socket.onopen = socket.onmessage = socket.onclose = null;
  try { socket.close(); } catch (e) { /* already gone */ }
  ws = null;
  connectedNode = null;
  conn.onState('disconnected - failing over', 'state-bad', true);
  nodeIndex = (nodeIndex + 1) % Math.max(nodeUrls.length, 1);
  setTimeout(connect, wasOpen ? 200 : 800);
}

function connect() {
  const base = currentBase();
  const socket = new WebSocket(base.replace(/^http/, 'ws') + '/ws');
  ws = socket;
  let opened = false;
  conn.onState('connecting to ' + base.replace(/^https?:\/\//, '') + '…', 'state-warn', false);
  const timeout = setTimeout(() => { if (!opened) dropAndMoveOn(socket, false); }, CONNECT_TIMEOUT);

  socket.onopen = () => {
    opened = true;
    clearTimeout(timeout);
    lastMessageAt = Date.now();
    sayHello();
  };
  socket.onmessage = (event) => {
    if (ws !== socket) return;
    lastMessageAt = Date.now();
    let message;
    try { message = JSON.parse(event.data); } catch (e) { return; }
    if (message.t === 'welcome') {
      connectedNode = message.node;
      updateNodeList(message.cluster);
      if (ws !== socket) return;      // the list told us to leave
      conn.onState('connected', 'state-ok', false);
    } else if (message.t === 'cluster') {
      updateNodeList(message.cluster);
      return;
    }
    conn.onMessage(message);
  };
  socket.onclose = () => {
    clearTimeout(timeout);
    dropAndMoveOn(socket, opened);
  };
}

// A node that is frozen or cut off does not close the socket. Without this
// the page would sit on a dead connection instead of trying the next node.
setInterval(() => {
  if (ws && ws.readyState === WebSocket.OPEN && Date.now() - lastMessageAt > SILENCE_LIMIT) {
    dropAndMoveOn(ws, true);
  }
}, 1000);

export async function start() {
  try {
    const res = await fetch(location.origin + '/api/cluster', { cache: 'no-store' });
    const info = await res.json();
    homeNode = info.node || null;
    updateNodeList(info);
  } catch (e) { /* this node is unreachable; connect() falls back to the page's origin */ }
  const own = nodeUrls.indexOf(location.origin);
  if (own >= 0) nodeIndex = own;
  connect();
}
